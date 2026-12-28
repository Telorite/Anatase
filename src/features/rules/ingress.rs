//! Local, operator-bound ingress. The observer never consumes an update or sends a request.
use super::{
    loader::ScopeRuleRouter,
    plan::{Grant, NormalizedEvent, ScopePolicy},
    store::{PgRuleStore, RuleStore},
};
use crate::{
    features::jobs::worker::{WorkerId, WorkerSupervisor},
    state::AppState,
    telegram::router::Handler,
};
use serde::Deserialize;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use telorite::{
    dispatching::event_ops,
    types::{Update, UpdateKind},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub bot_id: i64,
    pub chat_id: i64,
    pub directory: PathBuf,
    pub responsible_admin: String,
    pub grants: Vec<String>,
    pub admin_confirmed: bool,
    #[serde(default)]
    pub bot_admin: bool,
}
impl Binding {
    /// The effective policy for this binding. `admin_confirmed=false` in the
    /// file yields an unconfirmed (revoked) policy; a confirmed binding
    /// reconfirms its responsible admin.
    pub fn policy(&self) -> anyhow::Result<ScopePolicy> {
        // The responsible admin is a Telegram *user id*: demotion
        // revocation compares it numerically, so a username here would
        // silently never fire. Reject anything else at bind time.
        let admin_id: i64 =
            self.responsible_admin.trim().parse().map_err(|_| {
                anyhow::anyhow!("responsible_admin must be a numeric Telegram user id")
            })?;
        anyhow::ensure!(admin_id != 0, "responsible_admin must be a numeric user id");
        let mut policy = ScopePolicy::new(self.bot_id, self.chat_id, &self.responsible_admin);
        policy.bot_admin = self.bot_admin;
        if self.admin_confirmed {
            policy.reconfirm_admin(admin_id.to_string());
        }
        for name in &self.grants {
            policy
                .grants
                .insert(Grant::parse(name).ok_or_else(|| anyhow::anyhow!("unknown grant"))?);
        }
        Ok(policy)
    }

    pub fn router(&self) -> anyhow::Result<ScopeRuleRouter> {
        anyhow::ensure!(self.admin_confirmed, "operator confirmation required");
        Ok(ScopeRuleRouter::new(self.policy()?, &self.directory).with_bot_admin(self.bot_admin))
    }
}

/// Bounded bindings read (operator file, but never unbounded in a worker).
async fn read_bindings(path: &PathBuf) -> Option<Vec<Binding>> {
    use tokio::io::AsyncReadExt;
    let file = tokio::fs::File::open(path).await.ok()?;
    let mut bytes = Vec::new();
    file.take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() > 1024 * 1024 {
        tracing::warn!("rule bindings too large");
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

pub fn normalize(update: &Update, bot: i64, received: i64) -> Option<NormalizedEvent> {
    let n = event_ops::NormalizedEvent::from_update(update, &bot.to_string(), received)?;
    let mut event = NormalizedEvent {
        bot_id: bot,
        chat_id: n.chat_id.parse().ok()?,
        origin: "telegram".into(),
        causation_id: None,
        event_kind: n.event_kind.into(),
        event_id: n.event_id,
        topic_id: n.topic_id,
        message_id: n.message_id,
        message_author: None,
        reply_message_id: n.reply_message_id,
        occurred_at: n.revision.unwrap_or(n.occurred_at),
        received_at: received,
        revision: n.revision,
        actor: n.actor,
        actor_via_sender_chat: n.actor_via_sender_chat,
        actor_is_admin: None,
        target: n.target,
        text: n.text,
        caption: n.caption,
        is_sticker: false,
        old_reactions: vec![],
        new_reactions: vec![],
        is_anonymous_reaction_count: false,
        quiz_round: None,
        quiz_answer: None,
        blocked: false,
        timer_job_key: None,
        timer_generation: None,
        timer_rule_id: None,
    };
    match &update.kind {
        UpdateKind::Message(m) | UpdateKind::EditedMessage(m) => {
            event.is_sticker = m.sticker().is_some();
            if m.sender_chat.is_some() {
                event.actor = None;
                event.actor_via_sender_chat = true;
            }
            if m.reply_to_message()
                .is_some_and(|r| r.sender_chat.is_some() || r.chat.id != m.chat.id)
            {
                event.target = None;
            }
        }
        UpdateKind::MessageReaction(r) => {
            event.old_reactions = r
                .old_reaction
                .iter()
                .filter_map(|r| r.emoji().cloned())
                .collect();
            event.new_reactions = r
                .new_reaction
                .iter()
                .filter_map(|r| r.emoji().cloned())
                .collect();
        }
        UpdateKind::MessageReactionCount(_) => event.is_anonymous_reaction_count = true,
        UpdateKind::ChatMember(_) => {}
        _ => return None,
    }
    Some(event)
}

/// Builds the `timer.fired` event for a due generic (non-preset) timer.
pub(super) fn timer_event(timer: &super::store::DueTimer, now: i64) -> NormalizedEvent {
    NormalizedEvent {
        event_kind: "timer.fired".into(),
        bot_id: timer.bot_id,
        chat_id: timer.chat_id,
        topic_id: None,
        event_id: format!(
            "timer:{}:{}:{}",
            timer.rule_id, timer.job_key, timer.generation
        ),
        causation_id: None,
        origin: "timer".into(),
        message_id: None,
        message_author: None,
        reply_message_id: None,
        occurred_at: timer.due_at,
        received_at: now,
        revision: None,
        actor: None,
        actor_via_sender_chat: false,
        actor_is_admin: None,
        target: None,
        text: None,
        caption: None,
        is_sticker: false,
        old_reactions: Vec::new(),
        new_reactions: Vec::new(),
        is_anonymous_reaction_count: false,
        quiz_round: None,
        quiz_answer: None,
        blocked: false,
        timer_generation: Some(timer.generation),
        timer_rule_id: Some(timer.rule_id.clone()),
        timer_job_key: Some(timer.job_key.clone()),
    }
}

// Keep admission and the currently owned event distinct: closing the
// receiver stops new sends, but must not drop an in-flight event or the
// already accepted FIFO. WorkerSupervisor still owns the shutdown deadline.
async fn wait_for_shutdown(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|requested| *requested).await;
}

async fn run_ordered_queue<T, Process, Processing>(
    mut rx: tokio::sync::mpsc::Receiver<T>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    mut process: Process,
) where
    Process: FnMut(T) -> Processing,
    Processing: std::future::Future<Output = ()>,
{
    let mut draining = false;
    loop {
        let next = if draining {
            rx.recv().await
        } else {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    rx.close();
                    draining = true;
                    rx.recv().await
                }
                next = rx.recv() => next,
            }
        };
        let Some(event) = next else {
            // As before, a closed ingress while running is not a request
            // to stop the other scope services.
            if !draining {
                wait_for_shutdown(&mut shutdown).await;
            }
            return;
        };
        let current = process(event);
        tokio::pin!(current);
        if draining {
            current.await;
        } else {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    rx.close();
                    draining = true;
                    current.await;
                }
                _ = &mut current => {}
            }
        }
    }
}

async fn run_scope_worker<T, Process, Processing>(
    shutdown: tokio::sync::watch::Receiver<bool>,
    rx: tokio::sync::mpsc::Receiver<T>,
    process: Process,
    watcher: impl std::future::Future<Output = ()>,
    timers: impl std::future::Future<Output = ()>,
) where
    Process: FnMut(T) -> Processing,
    Processing: std::future::Future<Output = ()>,
{
    let mut stop = shutdown.clone();
    let queue = run_ordered_queue(rx, shutdown, process);
    tokio::pin!(queue);
    let drain = tokio::select! {
        biased;
        _ = wait_for_shutdown(&mut stop) => true,
        _ = &mut queue => false,
        _ = watcher => false,
        _ = timers => false,
    };
    if drain {
        // The watcher/timer futures have been cancelled. Retain the same
        // queue future, including any in-flight processing or retry.
        queue.await;
    }
}

pub async fn attach(
    handler: Handler,
    workers: &mut WorkerSupervisor,
    state: &AppState,
    bot: i64,
) -> Handler {
    let Some(path) = std::env::var_os("ANATASE_RULE_BINDINGS") else {
        return handler;
    };
    let bindings_path = PathBuf::from(path);
    let Some(bindings) = read_bindings(&bindings_path).await else {
        tracing::warn!("rule bindings unavailable or invalid");
        return handler;
    };
    #[cfg(feature = "rules-djs")]
    let engine = std::env::var("ANATASE_DJS_WASM")
        .ok()
        .and_then(|path| super::djs::load_engine_from_path(&path).ok());
    let mut scopes = BTreeMap::new();
    let mut reconcilers: Vec<(i64, PathBuf, Arc<ScopeRuleRouter>)> = Vec::new();
    let mut binding_counts = BTreeMap::new();
    for binding in &bindings {
        *binding_counts
            .entry((binding.bot_id, binding.chat_id))
            .or_insert(0usize) += 1;
    }
    for binding in bindings {
        let chat = binding.chat_id;
        if binding.bot_id != bot
            || state.config.chat_by_id(chat).is_none()
            || binding_counts.get(&(bot, chat)) != Some(&1)
            || scopes.contains_key(&chat)
        {
            tracing::warn!("unmanaged or duplicate rule scope");
            continue;
        }
        let Ok(router) = binding.router() else {
            tracing::warn!("invalid rule authority");
            continue;
        };
        #[cfg(feature = "rules-djs")]
        let router = match &engine {
            Some(vm) => router.with_engine(vm.clone()),
            None => router,
        };
        let router = Arc::new(router);
        let db = PgRuleStore::new(state.pool.clone());
        if router.startup_load(&db).await.is_err() {
            tracing::warn!("no active rules for scope");
        }
        let (tx, rx) =
            tokio::sync::mpsc::channel::<(Arc<super::loader::LoadedRevision>, NormalizedEvent)>(32);
        scopes.insert(chat, (router.clone(), tx));
        reconcilers.push((chat, binding.directory.clone(), router.clone()));
        workers.spawn(WorkerId::Rules, move |shutdown| async move {
            let timers = async {
                let mut tick = tokio::time::interval(Duration::from_secs(1));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    if !router.policy().enabled {
                        continue;
                    }
                    let now = chrono::Utc::now().timestamp();
                    let Ok(due) = db.due_timers(bot, chat, now, 128).await else {
                        tracing::warn!("rule timers unavailable");
                        continue;
                    };
                    for timer in due
                        .into_iter()
                        .filter(|t| t.bot_id == bot && t.chat_id == chat)
                    {
                        if timer.rule_id == "game" {
                            // The game preset owns its payload shape and
                            // deletion grant; generic dispatch below would
                            // not construct its violation event identically.
                            if router.policy().allows(Grant::Delete)
                                && super::scenarios::fire_game_timer(
                                    &db,
                                    &router.policy(),
                                    &timer,
                                    now,
                                )
                                .await
                                .is_err()
                            {
                                tracing::warn!("rule timer failed");
                            }
                        } else {
                            // Generic timer.fired rules (JSON/TS) execute
                            // through the pinned snapshot like any event;
                            // the commit path CASes pending->fired.
                            let event = timer_event(&timer, now);
                            let snapshot = router.pin_snapshot().await;
                            if router.execute_snapshot(&db, snapshot, event).await.is_err() {
                                tracing::warn!("rule timer failed");
                            }
                        }
                    }
                }
            };
            let event_router = &router;
            let event_db = &db;
            let process = move |(snapshot, event): (
                Arc<super::loader::LoadedRevision>,
                NormalizedEvent,
            )| async move {
                // The ordered head remains owned until completion or explicit
                // policy revocation. This is backpressure and bounded graceful
                // draining, not durable ingress across process crashes.
                let mut backoff = Duration::from_millis(100);
                loop {
                    if !event_router.policy().authorized() {
                        break;
                    }
                    let mut attempt_event = event.clone();
                    let result = match event_db.event_facts(&mut attempt_event).await {
                        Ok(()) => event_router
                            .execute_snapshot(event_db, snapshot.clone(), attempt_event)
                            .await
                            .map(|_| ()),
                        Err(e) => Err(e),
                    };
                    if result.is_ok() {
                        break;
                    }
                    tracing::warn!("rule event failed; retaining ordered head for retry");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            };
            run_scope_worker(
                shutdown,
                rx,
                process,
                router.watch(&db, Duration::from_secs(5)),
                timers,
            )
            .await;
        });
    }
    if scopes.is_empty() {
        return handler;
    }
    // Live binding reconciliation for the scopes created above: editing
    // grants / admin_confirmed / responsible_admin (or removing a scope)
    // takes effect within one tick without a restart. A demotion revocation
    // for the *same* responsible admin is never undone by re-reading the
    // file; only rotating the responsible admin re-enables the scope.
    // Directory changes and brand-new scopes still require a restart.
    {
        let bindings_path = bindings_path.clone();
        workers.spawn(WorkerId::Rules, move |mut shutdown| async move {
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = tick.tick() => {}
                }
                let bindings = read_bindings(&bindings_path).await;
                for (chat, directory, router) in &reconcilers {
                    let current = router.policy();
                    let mut matching = bindings
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .filter(|b| (b.bot_id, b.chat_id) == (bot, *chat));
                    let first = matching.next();
                    let valid =
                        first.filter(|b| matching.next().is_none() && b.directory == *directory);
                    let next = match valid.and_then(|binding| binding.policy().ok()) {
                        Some(mut policy) => {
                            if current.responsible_admin == policy.responsible_admin
                                && !current.admin_confirmed
                            {
                                policy.revoke_admin();
                            }
                            policy
                        }
                        None => {
                            let mut revoked = current.clone();
                            revoked.revoke_admin();
                            revoked.bot_admin = false;
                            revoked
                        }
                    };
                    let unchanged = next.responsible_admin == current.responsible_admin
                        && next.admin_confirmed == current.admin_confirmed
                        && next.enabled == current.enabled
                        && next.grants == current.grants
                        && next.bot_admin == current.bot_admin;
                    if !unchanged && router.reconcile_policy(&current, next).await.is_err() {
                        tracing::warn!("rule binding reconcile failed");
                    }
                }
            }
        });
    }
    let scopes = Arc::new(scopes);
    // The pinned fork and Telorite have separate Update types. Use their typed
    // Serde implementations at the version boundary; reject unsupported shapes.
    teloxide::dptree::inspect_async(move |update: teloxide::types::Update| {
        let scopes = scopes.clone();
        async move {
            let Some((router, tx)) = update.chat().and_then(|c| scopes.get(&c.id.0)) else {
                return;
            };
            let Ok(update) =
                serde_json::to_value(&update).and_then(serde_json::from_value::<Update>)
            else {
                tracing::warn!("incompatible rule update");
                return;
            };
            if let UpdateKind::ChatMember(m) | UpdateKind::MyChatMember(m) = &update.kind {
                let member = &m.new_chat_member;
                router
                    .observe_member_rights(
                        member.user.id.0 as i64,
                        member.is_privileged(),
                        member.kind.can_delete_messages(),
                        member.kind.can_restrict_members(),
                    )
                    .await;
            }
            let Some(event) = normalize(&update, bot, chrono::Utc::now().timestamp()) else {
                return;
            };
            let snapshot = router.pin_snapshot().await;
            // Await capacity instead of accepting and silently losing a full
            // queue. Closed means shutdown/failure and remains observable.
            if tx.send((snapshot, event)).await.is_err() {
                tracing::error!("rule queue closed before event handoff");
            }
        }
    })
    .chain(handler)
}

#[cfg(test)]
mod timer_event_tests {
    use super::super::store::DueTimer;
    use super::*;

    #[test]
    fn generic_timer_has_no_message_or_actor_identity() {
        let timer = DueTimer {
            bot_id: 9,
            chat_id: -1,
            rule_id: "synthetic".into(),
            job_key: "job".into(),
            generation: 3,
            rule_revision: 10,
            due_at: 20,
            payload: serde_json::json!({}),
        };
        let event = timer_event(&timer, 21);
        assert_eq!(event.event_id, "timer:synthetic:job:3");
        assert_eq!((event.occurred_at, event.received_at), (20, 21));
        assert_eq!(event.timer_generation, Some(3));
        assert_eq!(event.timer_job_key.as_deref(), Some("job"));
        assert_eq!(event.timer_rule_id.as_deref(), Some("synthetic"));
        assert_eq!((event.message_id, event.reply_message_id), (None, None));
        assert!(event.actor.is_none() && event.actor_is_admin.is_none());
        assert!(
            event.topic_id.is_none() && event.target.is_none() && event.message_author.is_none()
        );
        assert!(event.text.is_none() && event.caption.is_none() && event.revision.is_none());
    }
}

#[cfg(test)]
mod scope_worker_tests {
    use super::*;
    use std::future::pending;
    use tokio::sync::{Notify, mpsc, watch};

    #[tokio::test(start_paused = true)]
    async fn graceful_shutdown_drains_active_and_buffered_events() {
        let (tx, rx) = mpsc::channel(2);
        let (stop, shutdown) = watch::channel(false);
        let (starts, mut started) = mpsc::unbounded_channel();
        let (ends, mut ended) = mpsc::unbounded_channel();
        let release = Arc::new(Notify::new());
        let release_worker = release.clone();
        let worker = tokio::spawn(run_scope_worker(
            shutdown,
            rx,
            move |id| {
                let starts = starts.clone();
                let ends = ends.clone();
                let release = release_worker.clone();
                async move {
                    starts.send(id).unwrap();
                    if id == 1 {
                        release.notified().await;
                    }
                    ends.send(id).unwrap();
                }
            },
            pending(),
            pending(),
        ));

        tokio::time::timeout(Duration::from_secs(2), async {
            tx.send(1).await.unwrap();
            assert_eq!(started.recv().await, Some(1));
            tx.send(2).await.unwrap();
            tx.send(3).await.unwrap();
            stop.send_replace(true);

            // The currently owned event is still waiting: admission closes
            // now, not only after that event eventually completes.
            tx.closed().await;
            assert!(tx.send(4).await.is_err());
            assert!(ended.try_recv().is_err());
            assert!(!worker.is_finished());

            release.notify_one();
            assert_eq!(started.recv().await, Some(2));
            assert_eq!(started.recv().await, Some(3));
            assert_eq!(ended.recv().await, Some(1));
            assert_eq!(ended.recv().await, Some(2));
            assert_eq!(ended.recv().await, Some(3));
            worker.await.unwrap();
            assert_eq!(started.recv().await, None);
            assert_eq!(ended.recv().await, None);
        })
        .await
        .expect("graceful drain must complete without waiting for sender drop");
    }

    #[tokio::test(start_paused = true)]
    async fn graceful_shutdown_with_idle_queue_and_live_sender() {
        let (tx, rx) = mpsc::channel::<i64>(1);
        let (stop, shutdown) = watch::channel(false);
        let worker = tokio::spawn(run_scope_worker(
            shutdown,
            rx,
            |_| async { panic!("empty queue cannot execute an event") },
            pending(),
            pending(),
        ));
        stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .expect("idle shutdown must not wait for sender drop")
            .unwrap();
        assert!(tx.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn graceful_shutdown_stalled_head_remains_supervisor_bounded() {
        let (tx, rx) = mpsc::channel(1);
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let mut workers = WorkerSupervisor::new();
        workers.spawn(WorkerId::Rules, move |shutdown| {
            run_scope_worker(
                shutdown,
                rx,
                move |id| {
                    let started_tx = started_tx.clone();
                    async move {
                        started_tx.send(id).unwrap();
                        pending::<()>().await;
                    }
                },
                pending(),
                pending(),
            )
        });
        tx.send(1).await.unwrap();
        assert_eq!(started_rx.recv().await, Some(1));
        tx.send(2).await.unwrap();
        let started_at = tokio::time::Instant::now();
        workers.shutdown_and_drain().await;
        let elapsed = started_at.elapsed();
        let deadline = crate::features::jobs::worker::WORKER_DRAIN_TIMEOUT;
        assert!(elapsed >= deadline && elapsed < deadline + Duration::from_secs(1));
        assert!(tx.is_closed());
        assert_eq!(started_rx.recv().await, None);
    }
}
