//! Only explicitly public, confirmed sends are eligible. No sender, transport
//! or retry handle is available here. A persistence failure must not resend.
use std::{
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use sqlx::PgPool;
use teloxide::types::{ChatId, Message};
use tokio::sync::mpsc;

use crate::{
    config::Config,
    features::{
        health::{self, WorkerOutcome},
        jobs::worker::{WorkerId, WorkerSupervisor},
    },
    state::AppState,
    telegram::service_messages::MessageAudience,
};

fn public_candidate(sent: &Message, audience: MessageAudience) -> bool {
    matches!(audience, MessageAudience::Public)
        && sent.ephemeral_message_id.is_none()
        && !sent.chat.is_private()
}

pub(crate) fn eligible(
    sent: &Message,
    expected_chat: i64,
    bot: Option<i64>,
    audience: MessageAudience,
) -> bool {
    public_candidate(sent, audience)
        && sent.chat.id.0 == expected_chat
        && sent.id.0 > 0
        && sent.from.as_ref().is_some_and(|user| {
            user.is_bot && bot.is_some_and(|id| i64::try_from(user.id.0) == Ok(id))
        })
}

type Reply = (Box<Message>, Option<String>);
struct Pending {
    sent: Box<Message>,
    reply: Option<Reply>,
    saved: bool,
    // Health-lane records report through HealthArchive only; counting them
    // in OutgoingArchive would mask unsaved scope-lane writes.
    report_outgoing: bool,
}
impl Pending {
    fn capture(
        sent: &Message,
        chat: ChatId,
        bot: Option<i64>,
        audience: MessageAudience,
    ) -> Option<Self> {
        if eligible(sent, chat.0, bot, audience) {
            Some(Self {
                sent: Box::new(sent.clone()),
                reply: REPLY.try_with(Clone::clone).ok(),
                saved: false,
                report_outgoing: true,
            })
        } else {
            if public_candidate(sent, audience) {
                tracing::warn!(
                    chat_id = chat.0,
                    message_id = sent.id.0,
                    "unverified outgoing identity"
                );
            }
            None
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if !self.saved && self.report_outgoing {
            health::worker_polled(
                WorkerId::OutgoingArchive.as_str(),
                WorkerOutcome::Failed,
                Duration::ZERO,
            );
            tracing::error!(
                chat_id = self.sent.chat.id.0,
                message_id = self.sent.id.0,
                "confirmed delivery was not archived or was cancelled, reconcile storage only"
            );
        }
    }
}

enum Write {
    Message(Pending),
    #[cfg(any(
        feature = "auto-comment",
        feature = "ask",
        feature = "voice",
        feature = "turso-ops",
        test
    ))]
    Fence(tokio::sync::oneshot::Sender<bool>),
    Unverified,
}

const WRITE_BUDGET: Duration = Duration::from_secs(2);

#[cfg(test)]
pub(crate) mod probe;

// Only durable job transitions need a commit acknowledgement. Report pages
// can continue sending while earlier writes complete.
#[cfg(any(
    feature = "auto-comment",
    feature = "ask",
    feature = "voice",
    feature = "turso-ops",
    test
))]
pub(crate) async fn committed() -> bool {
    let Ok((_, _, writer)) = OUTBOX.try_with(Clone::clone) else {
        return false;
    };
    let (ack, wait) = tokio::sync::oneshot::channel();
    writer.send(Write::Fence(ack)).await.is_ok() && wait.await.unwrap_or(false)
}

tokio::task_local! {
    static OUTBOX: (Option<i64>, bool, mpsc::Sender<Write>);
    static REPLY: Reply;
}

// Each update/job owns its writer. No detached tasks. On a send error the
// consumer still drains every prior confirmation before returning the error.
pub(crate) async fn scope<T>(state: &AppState, work: impl Future<Output = T> + Send) -> T {
    let work: std::pin::Pin<Box<dyn Future<Output = T> + Send + '_>> = Box::pin(work);
    let (tx, mut rx) = mpsc::channel::<Write>(32);
    let native = state.archive_ingress.is_native();
    let send = async move { OUTBOX.scope((state.archive_bot_id, native, tx), work).await };
    let store = async {
        let mut budget = WRITE_BUDGET;
        let mut ok = true;
        #[cfg(any(
            feature = "auto-comment",
            feature = "ask",
            feature = "voice",
            feature = "turso-ops",
            test
        ))]
        let mut confirmed = false;
        while let Some(write) = rx.recv().await {
            match write {
                #[cfg(any(
                    feature = "auto-comment",
                    feature = "ask",
                    feature = "voice",
                    feature = "turso-ops",
                    test
                ))]
                Write::Fence(ack) => {
                    let successful = ok && (!native || confirmed);
                    #[cfg(test)]
                    probe::record(probe::Event::Fence {
                        successful,
                        native,
                        confirmed,
                        remaining_ms: budget.as_millis(),
                    });
                    let _ = ack.send(successful);
                    confirmed = false;
                }
                Write::Unverified => {
                    #[cfg(test)]
                    probe::record(probe::Event::ArchiveUnverified);
                    ok = false;
                }
                Write::Message(pending) => {
                    #[cfg(test)]
                    let document = pending.sent.document().is_some();
                    // Charge DB time, never Telegram latency. Once exhausted,
                    // Pending::drop diagnoses every remaining confirmation.
                    if budget.is_zero() {
                        #[cfg(test)]
                        probe::record(probe::Event::ArchiveSkippedBudget { document });
                        ok = false;
                        continue;
                    }
                    let started = tokio::time::Instant::now();
                    let store = store_pending(ArchiveWriteTarget::State(state), pending);
                    #[cfg(test)]
                    let store = async {
                        if probe::take_document_delay(document) {
                            probe::record(probe::Event::InjectDocumentDelay);
                            // The actual existing timeout must expire before
                            // the confirmed document can be persisted.
                            tokio::time::sleep(WRITE_BUDGET + Duration::from_secs(1)).await;
                        }
                        store.await
                    };
                    let stored = tokio::time::timeout(budget, store).await;
                    let elapsed = started.elapsed();
                    budget = budget.saturating_sub(elapsed);
                    if stored.is_err() {
                        tracing::error!("outgoing archive scope exhausted its write budget");
                        budget = Duration::ZERO;
                    }
                    #[cfg(test)]
                    probe::record(probe::Event::ArchiveWrite {
                        document,
                        elapsed_ms: elapsed.as_millis(),
                        remaining_ms: budget.as_millis(),
                        outcome: match &stored {
                            Ok(true) => probe::WriteOutcome::Stored,
                            Ok(false) => probe::WriteOutcome::Failed,
                            Err(_) => probe::WriteOutcome::Timeout,
                        },
                    });
                    let stored = stored.unwrap_or(false);
                    ok &= stored;
                    #[cfg(any(
                        feature = "auto-comment",
                        feature = "ask",
                        feature = "voice",
                        feature = "turso-ops",
                        test
                    ))]
                    {
                        confirmed |= stored;
                    }
                }
            }
        }
        if !ok {
            tracing::warn!("one or more confirmed sends need archive reconciliation");
        }
    };
    tokio::join!(send, store).0
}

// Retries keep the same backend selected for the confirmed send. Native
// persistence does not need a PostgreSQL handle, even as a placeholder.
enum ArchiveWriteTarget<'a> {
    State(&'a AppState),
    Postgres {
        pool: &'a PgPool,
        config: &'a Config,
    },
}

async fn store_pending(target: ArchiveWriteTarget<'_>, mut pending: Pending) -> bool {
    for attempt in 1..=2 {
        match persist(&target, &pending).await {
            Ok(()) => {
                pending.saved = true;
                if pending.report_outgoing {
                    health::worker_polled(
                        WorkerId::OutgoingArchive.as_str(),
                        WorkerOutcome::Processed,
                        Duration::ZERO,
                    );
                }
                return true;
            }
            Err(error) => {
                crate::engine::diagnose("outgoing_archive", &error);
                tracing::warn!(
                    attempt,
                    message_id = pending.sent.id.0,
                    "outgoing archive write failed"
                );
            }
        }
    }
    false
}

async fn persist(target: &ArchiveWriteTarget<'_>, pending: &Pending) -> anyhow::Result<()> {
    let sent = &pending.sent;
    let (pool, config) = match target {
        ArchiveWriteTarget::State(state) => {
            #[cfg(feature = "turso-ops")]
            if state.archive_ingress.is_native() {
                return state
                    .archive_ingress
                    .confirm_text(
                        &state.inbox,
                        state.archive_bot_id,
                        sent,
                        &state.config,
                        pending
                            .reply
                            .as_ref()
                            .map(|(command, text)| (command.as_ref(), text.as_deref())),
                    )
                    .await;
            }
            (
                state
                    .archive_ingress
                    .postgres_pool()
                    .ok_or_else(|| anyhow::anyhow!("PostgreSQL archive backend not selected"))?,
                state.config.as_ref(),
            )
        }
        ArchiveWriteTarget::Postgres { pool, config } => (*pool, *config),
    };
    if config.chat_allows(sent.chat.id.0, |c| c.ingest) {
        crate::db::telegram::save_confirmed(
            pool,
            sent,
            config,
            pending
                .reply
                .as_ref()
                .map(|(command, text)| (command.as_ref(), text.as_deref())),
        )
        .await?;
    }
    Ok(())
}

// A supervisor-owned, best-effort lane for confirmed public health replies.
// Acquisition, writes and retry are bounded together per item. One stalled
// database must not stop the next /ping in the chat's sequential dispatcher.
const HEALTH_ARCHIVE_CAPACITY: usize = 32;
const HEALTH_ARCHIVE_WRITE_BUDGET: Duration = Duration::from_secs(2);

#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualHealthConfirmation {
    // Constructor is restricted to this module's confirmed local wire
    // path, using the original Pending capture/eligibility predicate.
    request: crate::db::ActualHealthArchiveRequest,
    pending: Pending,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualHealthConfirmation {
    pub(crate) fn into_parts(self) -> (crate::db::ActualHealthArchiveRequest, Box<Message>) {
        (self.request, self.pending.sent.clone())
    }
}
enum HealthWrite {
    Confirmation(Pending),
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualConfirmation {
        confirmation: ActualHealthConfirmation,
        completed: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    NativeCommand(Box<Message>),
}
#[cfg(test)]
impl HealthWrite {
    fn into_test_confirmation(self) -> Pending {
        match self {
            Self::Confirmation(pending) => pending,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualConfirmation { .. } => panic!("expected ordinary health confirmation"),
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::NativeCommand(_) => panic!("expected health confirmation"),
        }
    }
}
enum HealthSink {
    Postgres {
        pool: PgPool,
        config: Arc<Config>,
    },
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    Native(Box<AppState>),
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualSynthetic(Box<AppState>),
}
#[derive(Clone)]
pub(crate) struct HealthArchive {
    tx: mpsc::Sender<HealthWrite>,
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    native_owner: Option<crate::db::telegram::ingress_store::ArchiveIngressStore>,
}

impl HealthArchive {
    pub(crate) fn spawn(workers: &mut WorkerSupervisor, pool: PgPool, config: Arc<Config>) -> Self {
        Self::spawn_sink(workers, HealthSink::Postgres { pool, config })
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn spawn_selected_staged(
        workers: &mut WorkerSupervisor,
        state: &AppState,
    ) -> anyhow::Result<Self> {
        state.archive_ingress.staged_health_owner(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
        )?;
        anyhow::ensure!(
            state.health_archive.is_none(),
            "native health archive already registered"
        );
        // Clone before installing lane sender so consumer never owns its
        // own queue. All persistence uses the existing selected owner.
        Ok(Self::spawn_sink(
            workers,
            HealthSink::Native(Box::new(state.clone())),
        ))
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn require_selected_staged(&self, state: &AppState) -> anyhow::Result<()> {
        state.archive_ingress.staged_health_owner(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
        )?;
        anyhow::ensure!(
            !self.tx.is_closed()
                && self
                    .native_owner
                    .as_ref()
                    .is_some_and(|owner| owner.same_selected_owner(&state.archive_ingress)),
            "native health queue closed or belongs to a different owner"
        );
        Ok(())
    }
    fn spawn_sink(workers: &mut WorkerSupervisor, sink: HealthSink) -> Self {
        let (tx, mut rx) = mpsc::channel(HEALTH_ARCHIVE_CAPACITY);
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        let native_owner = match &sink {
            HealthSink::Native(state) => Some(state.archive_ingress.clone()),
            _ => None,
        };
        workers.spawn(WorkerId::HealthArchive, move |mut shutdown| async move {
            health::worker_polled(
                WorkerId::HealthArchive.as_str(),
                WorkerOutcome::Idle,
                Duration::ZERO,
            );
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        rx.close();
                        break;
                    }
                    next = rx.recv() => {
                        let Some(pending) = next else { return };
                        store_health(&sink,pending).await;
                    }
                }
            }
            // No new producers after close; each admitted record has its own
            // budget and the supervisor also bounds the overall drain.
            while let Some(pending) = rx.recv().await {
                store_health(&sink, pending).await;
            }
        });
        Self {
            tx,
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            native_owner,
        }
    }

    fn enqueue(&self, mut pending: Pending) {
        let chat_id = pending.sent.chat.id.0;
        let message_id = pending.sent.id.0;
        pending.report_outgoing = false;
        if let Err(error) = self.tx.try_send(HealthWrite::Confirmation(pending)) {
            health::worker_polled(
                WorkerId::HealthArchive.as_str(),
                WorkerOutcome::Failed,
                Duration::ZERO,
            );
            let reason = match &error {
                mpsc::error::TrySendError::Full(_) => "full",
                mpsc::error::TrySendError::Closed(_) => "closed",
            };
            tracing::warn!(
                reason,
                chat_id,
                message_id,
                "confirmed health reply could not enter its bounded archive queue"
            );
            // Its Pending value logs the unarchived confirmation on drop.
        }
    }

    /// Keep native /ping command ingestion best effort after the real
    /// response, but use the existing bounded owned lane rather than a
    /// detached native ingest task that could outlive supervisor shutdown.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn enqueue_selected_command(
        &self,
        state: &AppState,
        message: &Message,
    ) -> anyhow::Result<()> {
        self.require_selected_staged(state)?;
        anyhow::ensure!(
            state.config.chat_allows(message.chat.id.0, |c| c.ingest)
                && !message.chat.is_private()
                && message.ephemeral_message_id.is_none(),
            "native health command outside public managed scope"
        );
        if self
            .tx
            .try_send(HealthWrite::NativeCommand(Box::new(message.clone())))
            .is_err()
        {
            health::worker_polled(
                WorkerId::HealthArchive.as_str(),
                WorkerOutcome::Failed,
                Duration::ZERO,
            );
            tracing::warn!("native health command could not enter bounded archive queue");
        }
        Ok(())
    }
}

/// Actual owner lane is private and deliberately not installed in ordinary
/// AppState, listener or public /ping. It uses the real bounded HealthArchive
/// worker/sink and caller-controlled fixed loopback authored fixture only.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualSyntheticHealthArchive {
    lane: HealthArchive,
    owner: Arc<crate::db::ActualSyntheticRuntimeOwner>,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualSyntheticHealthArchive {
    pub(crate) fn spawn(workers: &mut WorkerSupervisor, state: &AppState) -> anyhow::Result<Self> {
        let owner = state.actual_receipt_owner()?.clone();
        let identity = owner.verify_state_binding(&state.config)?;
        anyhow::ensure!(
            identity == (123456, -1004242)
                && state.health_archive.is_none()
                && workers.registered_count(WorkerId::HealthArchive) == 0,
            "actual synthetic health archive binding differs"
        );
        Ok(Self {
            lane: HealthArchive::spawn_sink(
                workers,
                HealthSink::ActualSynthetic(Box::new(state.clone())),
            ),
            owner,
        })
    }
    /// No arbitrary request future or API URL can supply a confirmation.
    /// The ticket owns the actual pre-send checkpoint and is consumed by
    /// the real queue or poisoned by Drop on uncertain send, failed enqueue
    /// or canceled write. The completion signal is local bookkeeping only.
    pub(crate) async fn send_fixture(
        &self,
        state: &AppState,
        port: u16,
        wire_date: i64,
    ) -> anyhow::Result<()> {
        use teloxide::{payloads::SendMessageSetters, prelude::Requester};
        anyhow::ensure!(
            Arc::ptr_eq(state.actual_receipt_owner()?, &self.owner)
                && port > 0
                && !self.lane.tx.is_closed(),
            "actual synthetic health sender binding differs"
        );
        let request = self
            .owner
            .prepare_actual_health_archive(&state.config, wire_date)
            .await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()?;
        let bot = teloxide::Bot::with_client("123456:offline", client)
            .set_api_url(format!("http://127.0.0.1:{port}/").parse()?);
        let sent = bot
            .send_message("synthetic health archive confirmation")
            .chat_id(ChatId(-1004242))
            .await?;
        request.require_matching_confirmation(&sent)?;
        let mut pending =
            capture_public_health(state, ChatId(-1004242), &sent).ok_or_else(|| {
                anyhow::anyhow!("actual synthetic health response not public confirmed")
            })?;
        anyhow::ensure!(
            pending.reply.is_none(),
            "actual synthetic health confirmation has reply metadata"
        );
        pending.report_outgoing = false;
        let (completed, wait) = tokio::sync::oneshot::channel();
        self.lane
            .tx
            .try_send(HealthWrite::ActualConfirmation {
                confirmation: ActualHealthConfirmation { request, pending },
                completed,
            })
            .map_err(|_| anyhow::anyhow!("actual synthetic confirmed health queue unavailable"))?;
        wait.await.map_err(|_| {
            anyhow::anyhow!("actual synthetic confirmed health worker canceled or timed out")
        })?
    }
}

async fn store_health(sink: &HealthSink, write: HealthWrite) {
    let ids = match &write {
        HealthWrite::Confirmation(pending) => (pending.sent.chat.id.0, pending.sent.id.0),
        #[cfg(all(feature = "turso-origin-audit", unix))]
        HealthWrite::ActualConfirmation { confirmation, .. } => (
            confirmation.pending.sent.chat.id.0,
            confirmation.pending.sent.id.0,
        ),
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        HealthWrite::NativeCommand(message) => (message.chat.id.0, message.id.0),
    };
    let started = Instant::now();
    let result = tokio::time::timeout(HEALTH_ARCHIVE_WRITE_BUDGET, async {
        match (sink, write) {
            (HealthSink::Postgres { pool, config }, HealthWrite::Confirmation(pending)) => {
                store_pending(ArchiveWriteTarget::Postgres { pool, config }, pending).await
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            (
                HealthSink::ActualSynthetic(state),
                HealthWrite::ActualConfirmation {
                    confirmation,
                    completed,
                },
            ) => {
                let result = match state.actual_receipt_owner() {
                    Ok(owner) => {
                        owner
                            .commit_actual_health_confirmation(confirmation, &state.config)
                            .await
                    }
                    Err(_) => Err(anyhow::anyhow!(
                        "actual synthetic health queue owner differs"
                    )),
                };
                let ok = result.is_ok();
                let _ = completed.send(result);
                ok
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            (_, HealthWrite::ActualConfirmation { .. })
            | (HealthSink::ActualSynthetic(_), HealthWrite::Confirmation(_)) => false,
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            (HealthSink::Native(state), HealthWrite::Confirmation(pending)) => {
                store_pending(ArchiveWriteTarget::State(state), pending).await
            }
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            (HealthSink::Native(state), HealthWrite::NativeCommand(msg)) => {
                state
                    .archive_ingress
                    .check_staged_profile(&state.config)
                    .is_ok()
                    && state
                        .archive_ingress
                        .ingest_message(&msg, &state.config, None)
                        .await
                        .is_ok()
            }
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            (_, HealthWrite::NativeCommand(_)) => false,
        }
    })
    .await;
    let outcome = match result {
        Ok(true) => WorkerOutcome::Processed,
        Ok(false) => WorkerOutcome::Failed,
        Err(_) => {
            tracing::warn!(
                chat_id = ids.0,
                message_id = ids.1,
                "health reply archive write timed out"
            );
            WorkerOutcome::Failed
        }
    };
    health::worker_polled(WorkerId::HealthArchive.as_str(), outcome, started.elapsed());
}

/// The original public-health capture gate is shared with the strictly
/// separate authored local confirmation path; neither can accept a private
/// or unverified sent message.
fn capture_public_health(state: &AppState, chat: ChatId, sent: &Message) -> Option<Pending> {
    if state.config.chat_allows(chat.0, |c| c.ingest) {
        Pending::capture(sent, chat, state.archive_bot_id, MessageAudience::Public)
    } else {
        None
    }
}

/// Same privacy/identity filter as ordinary delivery, but never waits on Pg.
pub(crate) async fn public_health<E>(
    state: &AppState,
    chat: ChatId,
    request: impl Future<Output = Result<Message, E>>,
) -> Result<Message, E> {
    let sent = request.await?;
    if let Some(pending) = capture_public_health(state, chat, &sent) {
        if let Some(archive) = &state.health_archive {
            archive.enqueue(pending);
        } else {
            tracing::error!(
                chat_id = chat.0,
                message_id = sent.id.0,
                "missing health reply archive queue"
            );
        }
    }
    Ok(sent)
}

#[cfg(feature = "ask")]
pub(crate) async fn reply<T>(
    command: &Message,
    text: Option<&str>,
    work: impl Future<Output = T>,
) -> T {
    REPLY
        .scope((Box::new(command.clone()), text.map(str::to_owned)), work)
        .await
}

pub(crate) async fn deliver<E>(
    chat: ChatId,
    audience: MessageAudience,
    request: impl Future<Output = Result<Message, E>>,
) -> Result<Message, E> {
    let sent = request.await?;
    match OUTBOX.try_with(Clone::clone) {
        Ok((bot, native, tx)) if native || public_candidate(&sent, audience) => {
            if let Some(pending) = Pending::capture(&sent, chat, bot, audience) {
                // Dropping a failed enqueue also runs Pending's diagnostic.
                let _ = tx.send(Write::Message(pending)).await;
            } else {
                let _ = tx.send(Write::Unverified).await;
            }
        }
        Err(_) if public_candidate(&sent, audience) => tracing::error!(
            chat_id = chat.0,
            message_id = sent.id.0,
            "missing outgoing archive scope"
        ),
        _ => {}
    }
    Ok(sent)
}

pub(crate) async fn public<E>(
    chat: ChatId,
    request: impl Future<Output = Result<Message, E>>,
) -> Result<Message, E> {
    deliver(chat, MessageAudience::Public, request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use teloxide::types::UserId;

    #[test]
    fn only_expected_public_group_bot_response_is_archivable() {
        let mut sent:Message=serde_json::from_value(serde_json::json!({
            "chat":{"id":-10042,"type":"supergroup","title":"fixture"},"message_id":19,"date":1700000000,
            "from":{"id":77,"is_bot":true,"first_name":"fixture"},"text":"😀",
            "entities":[{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"123"}]
        })).unwrap();
        let public = MessageAudience::Public;
        assert!(eligible(&sent, -10042, Some(77), public));
        assert!(!eligible(&sent, -10042, None, public));
        assert!(!eligible(&sent, -10042, Some(66), public));
        assert!(!eligible(&sent, -10041, Some(77), public));
        assert!(!eligible(
            &sent,
            -10042,
            Some(77),
            MessageAudience::Ephemeral {
                receiver_user_id: UserId(123),
                message_thread_id: None
            }
        ));
        sent.ephemeral_message_id = Some(5);
        assert!(!eligible(&sent, -10042, Some(77), public));
        sent.ephemeral_message_id = None;
        sent.chat = serde_json::from_value(
            serde_json::json!({"id":22,"type":"private","first_name":"fixture"}),
        )
        .unwrap();
        assert!(!eligible(&sent, 22, Some(77), public));
    }
    fn fixture(id: i32, text: &str, edit: Option<i64>) -> Message {
        let mut wire = serde_json::json!({
            "chat":{"id":-1002,"type":"supergroup","title":"fixture"},"message_id":id,"date":1700000000,
            "from":{"id":777001,"is_bot":true,"first_name":"fixture"},"text":text,
            "entities":[{"type":"date_time","offset":3,"length":5,"unix_time":1700000000,"date_time_format":"t"}]
        });
        if let Some(t) = edit {
            wire["edit_date"] = t.into();
        }
        serde_json::from_value(wire).unwrap()
    }

    #[tokio::test]
    async fn stalled_writes_share_one_budget_and_fail_the_commit_fence() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(30))
            .connect_lazy(&format!(
                "postgres://unused@{}/unused",
                listener.local_addr().unwrap()
            ))
            .unwrap();
        let mut state = AppState::new(pool, crate::config::test_config());
        state.archive_bot_id = Some(777001);
        assert!(state.config.chat_allows(-1002, |c| c.ingest));
        tokio::time::timeout(
            Duration::from_secs(4),
            scope(&state, async {
                for id in 1..=40 {
                    let sent = public(ChatId(-1002), async {
                        Ok::<_, ()>(fixture(id, "confirmed", None))
                    })
                    .await
                    .unwrap();
                    assert_eq!(sent.id.0, id);
                }
                assert!(!committed().await);
            }),
        )
        .await
        .expect("one stalled DB must not multiply the budget by page count");
    }

    #[tokio::test]
    async fn storage_failure_does_not_repeat_a_send_or_mask_transport_errors() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .unwrap();
        pool.close().await;
        let mut state = AppState::new(pool, crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let mut sends = 0;
        let result = scope(&state, async {
            for id in 1..=3 {
                public(ChatId(-1002), async {
                    sends += 1;
                    if id == 3 {
                        Err("rejected")
                    } else {
                        Ok(fixture(id, "😀 22:13", None))
                    }
                })
                .await?;
            }
            Ok(())
        })
        .await;
        assert_eq!(sends, 3);
        assert_eq!(result, Err("rejected"));
    }

    #[test]
    fn consecutive_same_chat_ping_replies_do_not_wait_for_archive() -> anyhow::Result<()> {
        // Use the same stack budget as the existing end-to-end typed command
        // tests; debug builds can overflow a 2 MiB harness stack before I/O.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(check_consecutive_same_chat_ping_replies())
            })?
            .join()
            .expect("health command fixture panicked")
    }

    async fn check_consecutive_same_chat_ping_replies() -> anyhow::Result<()> {
        use axum::{Json, Router, routing::post};
        use std::sync::atomic::{AtomicI32, Ordering};
        use teloxide::{prelude::RequesterExt, types::ParseMode, utils::command::BotCommands};

        // No consumer can drain the full queue while the two handlers run.
        // If /ping is accidentally routed through the ordinary scoped writer,
        // its DB acquire also exceeds the shared deadline below.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(10))
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")?;
        let mut state = AppState::new(pool, crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let (tx, mut stalled_rx) = mpsc::channel(1);
        state.health_archive = Some(HealthArchive {
            tx,
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            native_owner: None,
        });

        let calls = Arc::new(AtomicI32::new(0));
        let sent = Arc::clone(&calls);
        let app = Router::new().fallback(post(move |uri:axum::http::Uri| {
            let sent = Arc::clone(&sent);
            async move {
                let edit=uri.path().to_ascii_lowercase().contains("edit");
                let id = if edit { 1700000302 } else {1700000300 + sent.fetch_add(1, Ordering::SeqCst)};
                Json(serde_json::json!({"ok": true, "result": fixture(id, "😀 22:13", edit.then_some(1700000010))}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let bot = teloxide::Bot::new("777001:fixture")
            .set_api_url(format!("http://{}/", listener.local_addr()?).parse()?)
            .parse_mode(ParseMode::Html);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let handlers = tokio::time::timeout(Duration::from_secs(3), async {
            for id in [81, 82] {
                let text = "/ping invalid";
                let command = crate::telegram::commands::Command::parse(text, "fixture").unwrap();
                // Await the first update before taking the second, just like
                // the default Teloxide dispatcher does for a single chat.
                crate::telegram::command_handler::handle_command(
                    bot.clone(),
                    serde_json::from_value(serde_json::json!({
                        "chat": {"id": -1002, "type": "supergroup", "title": "fixture"},
                        "message_id": id, "date": 1700000000, "text": text,
                        "from": {"id": 777002, "is_bot": false, "first_name": "fixture"}
                    }))
                    .unwrap(),
                    command,
                    state.clone(),
                )
                .await?;
            }
            Ok::<_, teloxide::RequestError>(())
        })
        .await;
        handlers.expect("health handler waited for a saturated archive")?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let mut first = stalled_rx.try_recv()?.into_test_confirmation();
        assert_eq!(first.sent.id.0, 1700000300);
        first.saved = true;
        assert!(matches!(
            stalled_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let valid = serde_json::from_value(serde_json::json!({
            "chat":{"id":-1002,"type":"supergroup","title":"fixture"},
            "message_id":83,"date":1700000000,"text":"/ping",
            "from":{"id":777002,"is_bot":false,"first_name":"fixture"}
        }))?;
        tokio::time::timeout(
            Duration::from_secs(10),
            crate::telegram::command_handler::handle_command(
                bot,
                valid,
                crate::telegram::commands::Command::parse("/ping", "fixture").unwrap(),
                state,
            ),
        )
        .await??;
        server.abort();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let mut final_edit = stalled_rx.try_recv()?.into_test_confirmation();
        assert_eq!(final_edit.sent.id.0, 1700000302);
        assert!(final_edit.sent.edit_date().is_some());
        final_edit.saved = true;
        assert!(stalled_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn health_worker_shutdown_bounds_queued_storage_waits() -> anyhow::Result<()> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(20))
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")?;
        let mut workers = WorkerSupervisor::new();
        let archive =
            HealthArchive::spawn(&mut workers, pool, Arc::new(crate::config::test_config()));
        for id in [83, 84] {
            archive.enqueue(
                Pending::capture(
                    &fixture(id, "health", None),
                    ChatId(-1002),
                    Some(777001),
                    MessageAudience::Public,
                )
                .unwrap(),
            );
        }
        tokio::time::timeout(Duration::from_secs(8), workers.shutdown_and_drain()).await?;
        assert!(archive.tx.is_closed());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn confirmed_pages_and_edits_survive_later_failure() -> anyhow::Result<()> {
        use teloxide::types::MessageEntityKind;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL")?)
            .await?;
        let mut state = AppState::new(pool.clone(), crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let chat = ChatId(-1002);
        let id = 1700000111;
        let original = fixture(id, "😀 22:13", None);
        assert!(matches!(
            original.entities().unwrap()[0].kind,
            MessageEntityKind::DateTime {
                unix_time: Some(1700000000),
                ..
            }
        ));
        let conn = pool.acquire().await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            scope(&state, async {
                for msg in [
                    original.clone(),
                    original.clone(),
                    fixture(id, "📅 22:13", Some(1700000100)),
                    original,
                    fixture(id + 1, "😀 22:13", None),
                ] {
                    public(chat, async { Ok::<_, &str>(msg) }).await?;
                    tokio::task::yield_now().await;
                }
                deliver(
                    chat,
                    MessageAudience::Ephemeral {
                        receiver_user_id: UserId(79),
                        message_thread_id: None,
                    },
                    async { Ok::<_, &str>(fixture(id + 2, "😀 22:13", None)) },
                )
                .await?;
                // No connection is available until after all pages are confirmed.
                drop(conn);
                assert!(committed().await);
                let visible:i64=sqlx::query_scalar("select count(*) from telegram_messages where chat_id=-1002 and message_id between $1 and $2")
                    .bind(id).bind(id+1).fetch_one(&pool).await.unwrap();
                assert_eq!(visible,2,"a successful fence must expose committed rows");
                public(chat, async { Err("next page rejected") })
                    .await
                    .map(|_| ())
            }),
        )
        .await?;
        assert_eq!(result, Err("next page rejected"));
        let rows:Vec<(i32,String,serde_json::Value)>=sqlx::query_as("select message_id,text,raw_json from telegram_messages where chat_id=-1002 and message_id between $1 and $2 order by message_id")
            .bind(id).bind(id+2).fetch_all(&pool).await?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, "📅 22:13");
        assert_eq!(rows[1].0, id + 1);
        assert_eq!(rows[0].2["entities"][0]["unix_time"], 1700000000);
        sqlx::query(
            "delete from telegram_messages where chat_id=-1002 and message_id between $1 and $2",
        )
        .bind(id)
        .bind(id + 1)
        .execute(&pool)
        .await?;
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn stats_aliases_cross_the_wire_and_archive_only_confirmed_public_results()
    -> anyhow::Result<()> {
        use crate::telegram::commands::Command;
        use axum::{Json, Router, http::Uri, routing::post};
        use std::sync::{
            Arc,
            atomic::{AtomicI32, Ordering},
        };
        use teloxide::{prelude::RequesterExt, types::ParseMode, utils::command::BotCommands};
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL")?)
            .await?;
        let mut state = AppState::new(pool.clone(), crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let id = 1700000200;
        let calls = Arc::new(AtomicI32::new(0));
        let sent = calls.clone();
        let server=Router::new().fallback(post(move |uri:Uri,body:axum::body::Bytes|{
            let sent=sent.clone();
            async move {
                let method=uri.path().to_ascii_lowercase();
                let reject=||Json(serde_json::json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}));
                if !method.ends_with("sendmessage") && !method.ends_with("sendrichmessage"){return reject();}
                let idx=sent.fetch_add(1,Ordering::SeqCst);
                let body=std::str::from_utf8(&body).unwrap();
                // Rich requests can use multipart even without attachments.
                if let Ok(payload)=serde_json::from_str::<serde_json::Value>(body){
                    assert_eq!(payload["chat_id"],-1002);
                    assert_eq!(payload.get("ephemeral_message_parameters").is_some(),idx==4);
                } else {
                    assert!(method.ends_with("sendrichmessage"));
                    assert!(body.contains("name=\"chat_id\"\r\n\r\n-1002\r\n"));
                    assert!(!body.contains("ephemeral_message_parameters"));
                }
                assert_eq!(method.ends_with("sendrichmessage"),matches!(idx,0|2));
                if idx==2 {return reject();}
                let mut result=fixture(id+idx,"😀 22:13",None);
                // idx 4 is the ephemeral send; Telegram confirms it
                // with ephemeral_message_id (enforced by the transport).
                if idx==4 {result.ephemeral_message_id=Some(id+idx);}
                Json(serde_json::json!({"ok":true,"result":result}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        let bot = teloxide::Bot::new("777001:fixture")
            .set_api_url(format!("http://{address}/").parse()?)
            .parse_mode(ParseMode::Html);
        for (i, text) in ["/userstats", "/userstatus -p", "/me", "/me -p -e"]
            .iter()
            .enumerate()
        {
            let msg: Message = serde_json::from_value(serde_json::json!({
                "chat":{"id":-1002,"type":"supergroup","title":"fixture"},"message_id":id+10+i as i32,"date":1700000000,
                "from":{"id":777002,"is_bot":false,"first_name":"reader"},"text":text
            }))?;
            crate::telegram::command_handler::handle_command(
                bot.clone(),
                msg,
                Command::parse(text, "fixture")?,
                state.clone(),
            )
            .await?;
        }
        server.abort();
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        let ids:Vec<i32>=sqlx::query_scalar("select message_id from telegram_messages where chat_id=-1002 and message_id between $1 and $2 and raw_json->'entities'->0->>'type'='date_time' order by message_id")
            .bind(id).bind(id+4).fetch_all(&pool).await?;
        assert_eq!(ids, [id, id + 1, id + 3]);
        sqlx::query(
            "delete from telegram_messages where chat_id=-1002 and message_id between $1 and $2",
        )
        .bind(id)
        .bind(id + 13)
        .execute(&pool)
        .await?;
        Ok(())
    }
}
