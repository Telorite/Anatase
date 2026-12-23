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
fn timer_event(timer: &super::store::DueTimer, now: i64) -> NormalizedEvent {
    let mut event = NormalizedEvent::message(
        timer.bot_id,
        timer.chat_id,
        format!(
            "timer:{}:{}:{}",
            timer.rule_id, timer.job_key, timer.generation
        ),
        "",
        None,
    );
    event.origin = "timer".into();
    event.event_kind = "timer.fired".into();
    event.actor = None;
    event.topic_id = None;
    event.occurred_at = timer.due_at;
    event.received_at = now;
    event.timer_generation = Some(timer.generation);
    event.timer_rule_id = Some(timer.rule_id.clone());
    event.timer_job_key = Some(timer.job_key.clone());
    event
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
    let mut reconcilers: Vec<(i64, Arc<ScopeRuleRouter>)> = Vec::new();
    for binding in bindings {
        let chat = binding.chat_id;
        if binding.bot_id != bot
            || state.config.chat_by_id(chat).is_none()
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
        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<(Arc<super::loader::LoadedRevision>, NormalizedEvent)>(32);
        scopes.insert(chat, (router.clone(), tx));
        reconcilers.push((chat, router.clone()));
        workers.spawn(WorkerId::Rules,move|mut shutdown|async move{
            let timers=async {
                let mut tick=tokio::time::interval(Duration::from_secs(1));tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop{
                    tick.tick().await;
                    if !router.policy().enabled {continue;}
                    let now=chrono::Utc::now().timestamp();
                    let Ok(due)=db.due_timers(bot,chat,now,128).await else{tracing::warn!("rule timers unavailable");continue;};
                    for timer in due.into_iter().filter(|t|t.bot_id==bot && t.chat_id==chat){
                        if timer.rule_id=="game" {
                            // The game preset owns its payload shape and
                            // deletion grant; generic dispatch below would
                            // not construct its violation event identically.
                            if router.policy().allows(Grant::Delete)
                                && super::scenarios::fire_game_timer(&db,&router.policy(),&timer,now).await.is_err(){tracing::warn!("rule timer failed");}
                        } else {
                            // Generic timer.fired rules (JSON/TS) execute
                            // through the pinned snapshot like any event;
                            // the commit path CASes pending->fired.
                            let event=timer_event(&timer,now);
                            let snapshot=router.pin_snapshot().await;
                            if router.execute_snapshot(&db,snapshot,event).await.is_err(){tracing::warn!("rule timer failed");}
                        }
                    }
                }
            };
            let process=async {
                while let Some((snapshot,mut event))=rx.recv().await {
                    if !router.policy().enabled || !router.policy().admin_confirmed {continue;}
                    if db.event_facts(&mut event).await.is_err(){tracing::warn!("rule facts unavailable");continue;}
                    // Transient store errors retry the same pinned event;
                    // per-rule dedup makes re-execution safe.
                    for attempt in 0..3 {
                        match router.execute_snapshot(&db,snapshot.clone(),event.clone()).await {
                            Ok(_)=>break,
                            Err(_e) if attempt<2=>{
                                tracing::warn!("rule event failed; retrying");
                                tokio::time::sleep(Duration::from_millis(100*(attempt+1))).await;
                            }
                            Err(_e)=>{tracing::warn!("rule event failed after retries");}
                        }
                    }
                }
                std::future::pending::<()>().await
            };
            tokio::select!{_=shutdown.changed()=>{},_=router.watch(&db,Duration::from_secs(5))=>{},_=process=>{},_=timers=>{}}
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
                let Some(bindings) = read_bindings(&bindings_path).await else {
                    continue;
                };
                for (chat, router) in &reconcilers {
                    let current = router.policy();
                    let next = match bindings.iter().find(|b| b.chat_id == *chat) {
                        Some(binding) => match binding.policy() {
                            Ok(mut policy) => {
                                if current.responsible_admin == policy.responsible_admin
                                    && !current.admin_confirmed
                                {
                                    policy.revoke_admin();
                                }
                                policy
                            }
                            Err(_) => continue,
                        },
                        None => {
                            let mut revoked = current.clone();
                            revoked.revoke_admin();
                            revoked
                        }
                    };
                    let unchanged = next.responsible_admin == current.responsible_admin
                        && next.admin_confirmed == current.admin_confirmed
                        && next.enabled == current.enabled
                        && next.grants == current.grants;
                    if !unchanged && router.reconcile_policy(next).is_err() {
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
                let mut policy = router.policy();
                if (m.new_chat_member.user.id.0.to_string() == policy.responsible_admin
                    || m.new_chat_member.user.id.0.to_string() == bot.to_string())
                    && !m.new_chat_member.is_privileged()
                {
                    policy.revoke_admin();
                    let _ = router.set_policy(policy);
                }
            }
            let Some(event) = normalize(&update, bot, chrono::Utc::now().timestamp()) else {
                return;
            };
            let snapshot = router.pin_snapshot().await;
            if tx.try_send((snapshot, event)).is_err() {
                tracing::warn!("rule queue full or closed");
            }
        }
    })
    .chain(handler)
}
