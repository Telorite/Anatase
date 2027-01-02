//! Shared lifecycle for long-lived application workers.
//!
//! Domain workers retain ownership of their claims and durable transitions. This
//! module only tracks their tasks, signals shutdown, bounds draining, and
//! centralizes the idle/error polling cadence.

use std::{
    collections::HashMap,
    future::Future,
    time::{Duration, Instant},
};

use tokio::{
    sync::watch,
    task::{Id, JoinError, JoinSet},
    time::sleep,
};

use super::policy::WorkerPollPolicy;
use crate::features::health::{self, WorkerOutcome};

pub const WORKER_DRAIN_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerId {
    AskMemoryExpiry,
    SpamReputationSync,
    LinkedChatRefresh,
    UrlFeedRefresh,
    QrEvidence,
    QrShadowRefresh,
    DecisionAudit,
    ProfileRefresh,
    ProfileRefreshReconciler,
    SpammerAvatarEmbedding,
    StickerEmbedding,
    NewUserAudit,
    RiskCaptchaLifecycle,
    SpamReviewDelivery,
    ReportDelivery,
    FirstComment,
    PostHistory,
    ChatRetrievalEmbedding,
    VoiceTranscription,
    HealthArchive,
    PollInbox,
    OutgoingArchive,
    UpdateInboxPrune,
    #[cfg(feature = "rules")]
    Rules,
    Unknown,
}

impl WorkerId {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AskMemoryExpiry => "ask_memory_expiry",
            Self::SpamReputationSync => "spam_reputation_sync",
            Self::LinkedChatRefresh => "linked_chat_refresh",
            Self::UrlFeedRefresh => "url_feed_refresh",
            Self::QrEvidence => "qr_evidence",
            Self::QrShadowRefresh => "qr_shadow_refresh",
            Self::DecisionAudit => "decision_audit",
            Self::ProfileRefresh => "profile_refresh",
            Self::ProfileRefreshReconciler => "profile_refresh_reconciler",
            Self::SpammerAvatarEmbedding => "spammer_avatar_embedding",
            Self::StickerEmbedding => "sticker_embedding",
            Self::NewUserAudit => "new_user_audit",
            Self::RiskCaptchaLifecycle => "risk_captcha_lifecycle",
            Self::SpamReviewDelivery => "spam_review_delivery",
            Self::ReportDelivery => "report_delivery",
            Self::FirstComment => "first_comment",
            Self::PostHistory => "post_history",
            Self::ChatRetrievalEmbedding => "chat_retrieval_embedding",
            Self::VoiceTranscription => "voice_transcription",
            Self::PollInbox => "poll_inbox",
            Self::OutgoingArchive => "outgoing_archive",
            Self::UpdateInboxPrune => "update_inbox_prune",
            #[cfg(feature = "rules")]
            Self::Rules => "rules",
            Self::HealthArchive => "health_archive",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct WorkerSpec {
    pub id: WorkerId,
    pub poll: WorkerPollPolicy,
}

impl WorkerSpec {
    pub const fn new(id: WorkerId, poll: WorkerPollPolicy) -> Self {
        Self { id, poll }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollOutcome {
    Processed,
    Idle,
    Failed(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerTaskExit {
    Completed,
    Panicked,
    Aborted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerFailure {
    pub worker: WorkerId,
    pub exit: WorkerTaskExit,
}

impl std::fmt::Display for WorkerFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "background worker {} exited unexpectedly ({:?}); process restart required",
            self.worker.as_str(),
            self.exit
        )
    }
}

impl std::error::Error for WorkerFailure {}

pub struct WorkerSupervisor {
    shutdown: watch::Sender<bool>,
    tasks: JoinSet<WorkerId>,
    worker_ids: HashMap<Id, WorkerId>,
    drain_timeout: Duration,
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    selected_abnormal_exits: usize,
}

impl Default for WorkerSupervisor {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerSupervisor {
    pub fn new() -> Self {
        let (shutdown, _) = watch::channel(false);
        Self {
            shutdown,
            tasks: JoinSet::new(),
            worker_ids: HashMap::new(),
            drain_timeout: WORKER_DRAIN_TIMEOUT,
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            selected_abnormal_exits: 0,
        }
    }

    #[cfg(test)]
    fn with_drain_timeout(drain_timeout: Duration) -> Self {
        Self {
            drain_timeout,
            ..Self::new()
        }
    }

    pub fn spawn<F, Fut>(&mut self, id: WorkerId, worker: F)
    where
        F: FnOnce(watch::Receiver<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        health::worker_registered(id.as_str());
        let shutdown = self.shutdown.subscribe();
        let handle = self.tasks.spawn(async move {
            worker(shutdown).await;
            id
        });
        self.worker_ids.insert(handle.id(), id);
    }

    /// Runs the foreground service while observing unexpected worker exits.
    /// A long-lived worker exiting unexpectedly is fatal: after draining sibling
    /// workers, return an error so the process supervisor can restart the service.
    pub async fn supervise_until<F>(&mut self, foreground: F) -> Result<(), WorkerFailure>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(foreground);
        let mut failure = None;
        loop {
            tokio::select! {
                _ = &mut foreground => break,
                joined = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    if let Some(joined) = joined {
                        failure = self.record_exit(joined);
                        if failure.is_some() {
                            break;
                        }
                    }
                }
            }
        }
        self.shutdown_and_drain().await;
        failure.map_or(Ok(()), Err)
    }

    /// Native owner lifecycle phase. Observe an already-ready worker exit
    /// before starting/restarting intake. Keep successful phases alive for
    /// the next phase; on refusal release the owned future before signalling
    /// and draining siblings. This is not a physical process or ACK fence,
    /// and does not change ordinary production supervision.
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) async fn supervise_selected_phase<F, T>(&mut self, future: F) -> anyhow::Result<T>
    where
        F: Future<Output = T>,
    {
        let result = {
            // Move the future into this scope: dropping a Pin<&mut F> alone
            // would leave the underlying future alive during worker drain.
            let future = future;
            tokio::pin!(future);
            let mut stop = self.shutdown.subscribe();
            loop {
                if *stop.borrow() {
                    break Err(anyhow::anyhow!("selected lifecycle already stopping"));
                }
                tokio::select! {
                    biased;
                    joined=self.tasks.join_next_with_id(),if !self.tasks.is_empty()=>{
                        if let Some(joined)=joined && let Some(failure)=self.record_exit(joined) {
                            break Err(failure.into());
                        }
                    }
                    _=stop.changed()=>break Err(anyhow::anyhow!("selected lifecycle stopped")),
                    value=&mut future=>{
                        // A worker can become ready as the foreground returns.
                        // Recheck the actually observable ready queue before
                        // handing a successful phase to the next owner step.
                        let mut failure=None;
                        while let Some(joined)=self.tasks.try_join_next_with_id() {
                            if let Some(exit)=self.record_exit(joined) { failure=Some(exit); break; }
                        }
                        if let Some(failure)=failure { break Err(failure.into()); }
                        if *stop.borrow() { break Err(anyhow::anyhow!("selected lifecycle stopped")); }
                        break Ok(value);
                    }
                }
            }
        };
        if result.is_err() {
            self.shutdown_and_drain().await;
        }
        result
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn supervise_selected_foreground<F>(
        &mut self,
        foreground: F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()>,
    {
        self.supervise_selected_phase(foreground).await?;
        self.shutdown_and_drain().await;
        Ok(())
    }

    /// Requests shutdown of all spawned workers without draining.
    /// `shutdown_and_drain` remains the bounded terminal path used by
    /// `supervise_until`; this is the shared cancellation signal for
    /// long-lived tasks owned by the same composition root.
    pub fn shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    pub async fn shutdown_and_drain(&mut self) {
        health::mark_shutdown();
        self.shutdown();
        let drain_timeout = self.drain_timeout;
        let drain = async {
            while let Some(joined) = self.tasks.join_next_with_id().await {
                self.record_exit(joined);
            }
        };
        if tokio::time::timeout(drain_timeout, drain).await.is_err() {
            let abandoned = self.tasks.len();
            self.tasks.abort_all();
            while let Some(joined) = self.tasks.join_next_with_id().await {
                self.record_exit(joined);
            }
            tracing::warn!(
                abandoned,
                drain_timeout_ms = self.drain_timeout.as_millis() as u64,
                "aborted background workers after bounded shutdown drain"
            );
        }
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso", feature = "voice"))]
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) fn selected_registration_fresh(&self) -> bool {
        self.worker_ids.is_empty() && self.tasks.is_empty() && !*self.shutdown.borrow()
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) fn selected_registered_total(&self) -> usize {
        self.worker_ids.len()
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn selected_drained_cleanly(&self) -> bool {
        *self.shutdown.borrow()
            && self.worker_ids.is_empty()
            && self.tasks.is_empty()
            && self.selected_abnormal_exits == 0
    }
    #[cfg(feature = "turso-ops")]
    pub(crate) fn is_stopping(&self) -> bool {
        *self.shutdown.borrow()
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) fn registered_count(&self, id: WorkerId) -> usize {
        self.worker_ids
            .values()
            .filter(|&&worker| worker == id)
            .count()
    }

    /// Exact worker census for the existing Cursed native composition.
    /// This validates registrations only: its caller must independently
    /// validate the current owner, immutable profile and live queue identities.
    /// In particular it cannot authorize an actual source or listener.
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) fn require_cursed_native_worker_census(
        &self,
        voice_enabled: bool,
        profile_refresh_concurrency: usize,
    ) -> anyhow::Result<()> {
        for id in [
            WorkerId::HealthArchive,
            WorkerId::PollInbox,
            WorkerId::PostHistory,
            WorkerId::ChatRetrievalEmbedding,
            WorkerId::ProfileRefreshReconciler,
        ] {
            anyhow::ensure!(
                self.registered_count(id) == 1,
                "selected startup missing or duplicate lane {}",
                id.as_str()
            );
        }
        anyhow::ensure!(
            cfg!(feature = "voice")
                && voice_enabled
                && self.registered_count(WorkerId::VoiceTranscription) == 1,
            "selected startup requires voice lane"
        );
        anyhow::ensure!(
            self.registered_count(WorkerId::ProfileRefresh) == profile_refresh_concurrency
                && profile_refresh_concurrency > 0
                && self.registered_count(WorkerId::UpdateInboxPrune) == 0,
            "selected startup profile worker count or retention mismatch"
        );
        anyhow::ensure!(
            profile_refresh_concurrency.checked_add(6) == Some(self.selected_registered_total()),
            "selected startup has unrelated worker lanes"
        );
        Ok(())
    }

    #[cfg(test)]
    async fn reap_finished(&mut self) -> Vec<(WorkerId, WorkerTaskExit)> {
        let mut exits = Vec::new();
        while let Some(joined) = self.tasks.try_join_next_with_id() {
            exits.push(self.classify_join(joined));
        }
        exits
    }

    #[cfg(test)]
    fn abort_all(&mut self) {
        self.tasks.abort_all();
    }

    fn classify_join(
        &mut self,
        joined: Result<(Id, WorkerId), JoinError>,
    ) -> (WorkerId, WorkerTaskExit) {
        match joined {
            Ok((id, worker)) => {
                self.worker_ids.remove(&id);
                (worker, WorkerTaskExit::Completed)
            }
            Err(error) => {
                let worker = self.worker_ids.remove(&error.id()).unwrap_or_else(|| {
                    tracing::error!(task_id = ?error.id(), "worker task exited without a registered worker ID");
                    WorkerId::Unknown
                });
                let exit = if error.is_panic() {
                    WorkerTaskExit::Panicked
                } else {
                    WorkerTaskExit::Aborted
                };
                (worker, exit)
            }
        }
    }

    fn record_exit(&mut self, joined: Result<(Id, WorkerId), JoinError>) -> Option<WorkerFailure> {
        let shutting_down = *self.shutdown.borrow();
        let (worker, exit) = self.classify_join(joined);
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        if exit != WorkerTaskExit::Completed {
            self.selected_abnormal_exits += 1;
        }
        health::worker_exited(worker.as_str());
        match exit {
            WorkerTaskExit::Completed if shutting_down => {
                tracing::info!(worker = worker.as_str(), "background worker stopped");
            }
            WorkerTaskExit::Completed => {
                tracing::error!(
                    worker = worker.as_str(),
                    "background worker exited unexpectedly"
                );
            }
            WorkerTaskExit::Panicked => {
                tracing::error!(
                    worker = worker.as_str(),
                    "background worker panicked; its lease will recover on restart"
                );
            }
            WorkerTaskExit::Aborted => {
                tracing::warn!(
                    worker = worker.as_str(),
                    "background worker task was aborted"
                );
            }
        }
        (!shutting_down).then_some(WorkerFailure { worker, exit })
    }
}

/// Terminal watch state is checked before starting work, not only after
/// `changed()`: a new subscriber may already have seen the stop, and a
/// dropped supervisor has no future signal to wait for.
pub(crate) fn shutdown_requested(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

pub async fn run_poll_worker<F, Fut>(
    spec: WorkerSpec,
    mut shutdown: watch::Receiver<bool>,
    mut poll: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = PollOutcome>,
{
    loop {
        if shutdown_requested(&shutdown) {
            return;
        }

        let poll_started = Instant::now();
        let outcome = poll().await;
        let kind = match &outcome {
            PollOutcome::Processed => WorkerOutcome::Processed,
            PollOutcome::Idle => WorkerOutcome::Idle,
            PollOutcome::Failed(_) => WorkerOutcome::Failed,
        };
        health::worker_polled(spec.id.as_str(), kind, poll_started.elapsed());
        let delay_seconds = match outcome {
            PollOutcome::Processed => continue,
            PollOutcome::Idle => spec.poll.idle_seconds(),
            PollOutcome::Failed(error_kind) => {
                tracing::warn!(
                    worker = spec.id.as_str(),
                    error_kind,
                    "background worker iteration failed"
                );
                spec.poll.error_seconds()
            }
        };

        tokio::select! {
            _ = sleep(Duration::from_secs(delay_seconds)) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || shutdown_requested(&shutdown) {
                    return;
                }
            }
        }
    }
}

pub async fn run_interval_worker<F, Fut>(
    id: WorkerId,
    mut shutdown: watch::Receiver<bool>,
    period: Duration,
    skip_missed_ticks: bool,
    delay_first_tick: bool,
    mut operation: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<&'static str>>,
{
    if shutdown_requested(&shutdown) {
        return;
    }
    let mut interval = tokio::time::interval(period);
    if skip_missed_ticks {
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    }
    if delay_first_tick {
        tokio::select! {
            _ = interval.tick() => {}
            changed = shutdown.changed() => {
                if changed.is_err() || shutdown_requested(&shutdown) {
                    return;
                }
            }
        }
    }
    loop {
        if shutdown_requested(&shutdown) {
            return;
        }
        tokio::select! {
            _ = interval.tick() => {
                if shutdown_requested(&shutdown) {
                    return;
                }
                let started = Instant::now();
                let error = operation().await;
                health::worker_polled(id.as_str(), if error.is_some() { WorkerOutcome::Failed } else { WorkerOutcome::Processed }, started.elapsed());
                if let Some(error_kind) = error {
                    tracing::warn!(worker = id.as_str(), error_kind, "periodic worker operation failed");
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || shutdown_requested(&shutdown) {
                    return;
                }
            }
        }
    }
}

pub async fn run_fixed_delay_worker<F, Fut>(
    id: WorkerId,
    mut shutdown: watch::Receiver<bool>,
    delay: Duration,
    mut operation: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<&'static str>>,
{
    loop {
        if shutdown_requested(&shutdown) {
            return;
        }
        let started = Instant::now();
        let error = operation().await;
        health::worker_polled(
            id.as_str(),
            if error.is_some() {
                WorkerOutcome::Failed
            } else {
                WorkerOutcome::Processed
            },
            started.elapsed(),
        );
        if let Some(error_kind) = error {
            tracing::warn!(
                worker = id.as_str(),
                error_kind,
                "periodic worker operation failed"
            );
        }
        tokio::select! {
            _ = sleep(delay) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || shutdown_requested(&shutdown) {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::policy::WorkerPollPolicy;
    use super::run_interval_worker;
    use super::{
        PollOutcome, WorkerFailure, WorkerId, WorkerSpec, WorkerSupervisor, WorkerTaskExit,
        run_poll_worker,
    };
    use std::{
        io::{self, Write},
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    #[derive(Clone)]
    struct CaptureLogs(Arc<Mutex<Vec<u8>>>);

    impl Write for CaptureLogs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .expect("capture mutex")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureLogs {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    fn capture_logs(operation: impl FnOnce()) -> String {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(CaptureLogs(Arc::clone(&bytes)))
            .finish();
        tracing::subscriber::with_default(subscriber, operation);
        String::from_utf8(bytes.lock().expect("capture mutex").clone())
            .expect("tracing output is UTF-8")
    }

    async fn supervise_pending(supervisor: &mut WorkerSupervisor) -> Result<(), WorkerFailure> {
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            supervisor.supervise_until(std::future::pending::<()>()),
        )
        .await
        .expect(
            "supervision must terminate after an unexpected worker exit instead of waiting forever",
        )
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[tokio::test]
    async fn selected_drained_cleanly_distinguishes_panics_during_shutdown() {
        let mut clean = WorkerSupervisor::new();
        clean.spawn(WorkerId::ChatRetrievalEmbedding, |mut stop| async move {
            if !*stop.borrow() {
                stop.changed().await.unwrap();
            }
        });
        clean.shutdown_and_drain().await;
        assert!(clean.selected_drained_cleanly());
        let mut abnormal = WorkerSupervisor::new();
        abnormal.spawn(WorkerId::ChatRetrievalEmbedding, |mut stop| async move {
            if !*stop.borrow() {
                stop.changed().await.unwrap();
            }
            panic!("expected selected drain test panic");
        });
        abnormal.shutdown_and_drain().await;
        assert_eq!(abnormal.selected_registered_total(), 0);
        assert!(!abnormal.selected_drained_cleanly());
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    struct SelectedDrop(Arc<std::sync::atomic::AtomicBool>);
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    impl Drop for SelectedDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[tokio::test]
    async fn selected_phase_ready_worker_refuses_before_foreground_first_poll() {
        use std::sync::atomic::AtomicBool;
        let mut supervisor = WorkerSupervisor::new();
        let (exited, observed) = tokio::sync::oneshot::channel();
        supervisor.spawn(WorkerId::PollInbox, move |_| async move {
            exited.send(()).unwrap();
        });
        // Current-thread runtime: send and return occur in the same worker poll.
        observed.await.unwrap();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = SelectedDrop(dropped.clone());
        let f_polled = polled.clone();
        let result = supervisor
            .supervise_selected_phase(async move {
                let _guard = guard;
                f_polled.store(true, Ordering::SeqCst);
                7
            })
            .await;
        let err = result.unwrap_err();
        assert_eq!(
            err.downcast_ref::<WorkerFailure>(),
            Some(&WorkerFailure {
                worker: WorkerId::PollInbox,
                exit: WorkerTaskExit::Completed
            })
        );
        assert!(!polled.load(Ordering::SeqCst) && dropped.load(Ordering::SeqCst));
        assert!(
            supervisor.tasks.is_empty()
                && supervisor.worker_ids.is_empty()
                && *supervisor.shutdown.borrow()
        );
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[tokio::test]
    async fn selected_phase_fatal_drops_pending_foreground_before_sibling_shutdown() {
        use std::sync::atomic::AtomicBool;
        let mut supervisor = WorkerSupervisor::new();
        let (release, wait) = tokio::sync::oneshot::channel();
        supervisor.spawn(WorkerId::PostHistory, move |_| async move {
            wait.await.unwrap();
        });
        let dropped = Arc::new(AtomicBool::new(false));
        let sibling_observed = Arc::new(AtomicBool::new(false));
        let (d, seen) = (dropped.clone(), sibling_observed.clone());
        supervisor.spawn(WorkerId::ProfileRefresh, move |mut stop| async move {
            if !*stop.borrow() {
                stop.changed().await.unwrap();
            }
            seen.store(d.load(Ordering::SeqCst), Ordering::SeqCst);
        });
        let guard = SelectedDrop(dropped.clone());
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            supervisor.supervise_selected_phase(async move {
                let _guard = guard;
                release.send(()).unwrap();
                std::future::pending::<()>().await;
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            result.unwrap_err().downcast_ref::<WorkerFailure>(),
            Some(&WorkerFailure {
                worker: WorkerId::PostHistory,
                exit: WorkerTaskExit::Completed
            })
        );
        assert!(dropped.load(Ordering::SeqCst) && sibling_observed.load(Ordering::SeqCst));
        assert!(supervisor.tasks.is_empty() && supervisor.worker_ids.is_empty());
        let polled = AtomicBool::new(false);
        assert!(
            supervisor
                .supervise_selected_phase(async { polled.store(true, Ordering::SeqCst) })
                .await
                .is_err()
        );
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[tokio::test]
    async fn selected_phase_success_keeps_workers_but_fatal_between_phases_refuses_intake() {
        use std::sync::atomic::AtomicBool;
        let mut supervisor = WorkerSupervisor::new();
        let (release, wait) = tokio::sync::oneshot::channel();
        let (exited, observed) = tokio::sync::oneshot::channel();
        supervisor.spawn(WorkerId::ChatRetrievalEmbedding, move |_| async move {
            wait.await.unwrap();
            exited.send(()).unwrap();
        });
        assert_eq!(
            supervisor
                .supervise_selected_phase(async { 17 })
                .await
                .unwrap(),
            17
        );
        assert_eq!(
            supervisor.registered_count(WorkerId::ChatRetrievalEmbedding),
            1
        );
        assert!(!*supervisor.shutdown.borrow());
        release.send(()).unwrap();
        observed.await.unwrap();
        let intake = AtomicBool::new(false);
        let err = supervisor
            .supervise_selected_foreground(async { intake.store(true, Ordering::SeqCst) })
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<WorkerFailure>(),
            Some(&WorkerFailure {
                worker: WorkerId::ChatRetrievalEmbedding,
                exit: WorkerTaskExit::Completed
            })
        );
        assert!(!intake.load(Ordering::SeqCst) && supervisor.tasks.is_empty());
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    #[tokio::test]
    async fn selected_foreground_normal_end_drops_before_shutdown_and_preexisting_stop_refuses() {
        use std::sync::atomic::AtomicBool;
        let mut supervisor = WorkerSupervisor::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let sibling_observed = Arc::new(AtomicBool::new(false));
        let (d, seen) = (dropped.clone(), sibling_observed.clone());
        supervisor.spawn(WorkerId::HealthArchive, move |mut stop| async move {
            if !*stop.borrow() {
                stop.changed().await.unwrap();
            }
            seen.store(d.load(Ordering::SeqCst), Ordering::SeqCst);
        });
        let guard = SelectedDrop(dropped.clone());
        supervisor
            .supervise_selected_foreground(async move {
                let _guard = guard;
            })
            .await
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst) && sibling_observed.load(Ordering::SeqCst));
        let started = AtomicBool::new(false);
        assert!(
            supervisor
                .supervise_selected_phase(async { started.store(true, Ordering::SeqCst) })
                .await
                .is_err()
        );
        assert!(!started.load(Ordering::SeqCst) && supervisor.tasks.is_empty());
    }

    #[cfg(all(feature = "turso-ops", feature = "search-turso", feature = "voice"))]
    #[tokio::test]
    async fn cursed_native_worker_census_refuses_partial_duplicate_and_unrelated_lanes() {
        async fn wait_for_shutdown(mut stop: tokio::sync::watch::Receiver<bool>) {
            if !*stop.borrow() {
                let _ = stop.changed().await;
            }
        }
        let mut supervisor = WorkerSupervisor::new();
        assert!(supervisor.selected_registration_fresh());
        assert!(
            supervisor
                .require_cursed_native_worker_census(true, 2)
                .is_err()
        );
        for id in [
            WorkerId::HealthArchive,
            WorkerId::PollInbox,
            WorkerId::PostHistory,
            WorkerId::ChatRetrievalEmbedding,
            WorkerId::ProfileRefreshReconciler,
            WorkerId::VoiceTranscription,
            WorkerId::ProfileRefresh,
            WorkerId::ProfileRefresh,
        ] {
            supervisor.spawn(id, wait_for_shutdown);
        }
        assert!(!supervisor.selected_registration_fresh());
        assert!(
            supervisor
                .require_cursed_native_worker_census(true, 2)
                .is_ok()
        );
        assert!(
            supervisor
                .require_cursed_native_worker_census(false, 2)
                .is_err()
        );
        assert!(
            supervisor
                .require_cursed_native_worker_census(true, 1)
                .is_err()
        );
        supervisor.spawn(WorkerId::PollInbox, wait_for_shutdown);
        assert!(
            supervisor
                .require_cursed_native_worker_census(true, 2)
                .is_err()
        );
        supervisor.shutdown_and_drain().await;
        assert!(supervisor.selected_drained_cleanly());

        for extra in [WorkerId::UpdateInboxPrune, WorkerId::QrEvidence] {
            let mut supervisor = WorkerSupervisor::new();
            for id in [
                WorkerId::HealthArchive,
                WorkerId::PollInbox,
                WorkerId::PostHistory,
                WorkerId::ChatRetrievalEmbedding,
                WorkerId::ProfileRefreshReconciler,
                WorkerId::VoiceTranscription,
                WorkerId::ProfileRefresh,
                extra,
            ] {
                supervisor.spawn(id, wait_for_shutdown);
            }
            assert!(
                supervisor
                    .require_cursed_native_worker_census(true, 1)
                    .is_err()
            );
            supervisor.shutdown_and_drain().await;
            assert!(supervisor.selected_drained_cleanly());
        }
    }

    #[tokio::test]
    async fn record_exit_logs_graceful_and_unexpected_completion_differently() {
        // Tracing's callsite interest and max-level caches are process-wide.
        // Other tests may install/drop scoped subscribers concurrently. Run
        // these actual log assertions in an isolated test process rather than
        // relaxing the assertions or serializing the entire test suite.
        const CHILD: &str = "ANATASE_TEST_WORKER_LOG_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
            command
                .env_clear()
                .env(CHILD, "1")
                .args([
                    "features::jobs::worker::tests::record_exit_logs_graceful_and_unexpected_completion_differently",
                    "--exact",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .kill_on_drop(true);
            let output = tokio::time::timeout(std::time::Duration::from_secs(10), command.output())
                .await
                .expect("isolated log test timed out")
                .expect("run isolated log test");
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout)
                        .contains("worker log assertions passed"),
                "isolated log test failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let mut supervisor = WorkerSupervisor::new();
        supervisor.spawn(WorkerId::ProfileRefresh, |_| async {});
        tokio::task::yield_now().await;
        let joined = supervisor
            .tasks
            .join_next_with_id()
            .await
            .expect("completed worker must be joined");
        let mut fatal = None;
        let unexpected = capture_logs(|| fatal = supervisor.record_exit(joined));
        assert_eq!(
            fatal,
            Some(WorkerFailure {
                worker: WorkerId::ProfileRefresh,
                exit: WorkerTaskExit::Completed,
            })
        );
        assert!(unexpected.contains("exited unexpectedly"));
        assert!(!unexpected.contains("background worker stopped"));

        supervisor.shutdown.send_replace(true);
        supervisor.spawn(WorkerId::ProfileRefresh, |_| async {});
        tokio::task::yield_now().await;
        let joined = supervisor
            .tasks
            .join_next_with_id()
            .await
            .expect("stopped worker must be joined");
        let graceful = capture_logs(|| {
            assert_eq!(supervisor.record_exit(joined), None);
        });
        assert!(graceful.contains("background worker stopped"));
        assert!(!graceful.contains("exited unexpectedly"));
        println!("worker log assertions passed");
    }

    #[tokio::test(start_paused = true)]
    async fn poll_worker_uses_idle_policy_and_stops_during_backoff() {
        let supervisor = WorkerSupervisor::new();
        let shutdown = supervisor.shutdown.subscribe();
        let calls = Arc::new(AtomicUsize::new(0));
        let worker_calls = calls.clone();
        let worker = tokio::spawn(async move {
            run_poll_worker(
                WorkerSpec::new(WorkerId::QrEvidence, WorkerPollPolicy::new(5, 9)),
                shutdown.clone(),
                move || {
                    worker_calls.fetch_add(1, Ordering::SeqCst);
                    async { PollOutcome::Idle }
                },
            )
            .await;
        });
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(std::time::Duration::from_secs(4)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        supervisor.shutdown.send_replace(true);
        worker.await.expect("worker should stop after cancellation");
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_interval_worker_stops_before_first_operation() {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let calls = Arc::new(AtomicUsize::new(0));
        let worker_calls = calls.clone();
        let worker = tokio::spawn(async move {
            run_interval_worker(
                WorkerId::LinkedChatRefresh,
                shutdown_rx,
                std::time::Duration::from_secs(60),
                true,
                true,
                move || {
                    worker_calls.fetch_add(1, Ordering::SeqCst);
                    async { None }
                },
            )
            .await;
        });
        tokio::task::yield_now().await;
        shutdown_tx.send_replace(true);
        worker.await.expect("worker should stop on cancellation");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_signal_prevents_all_periodic_workers_starting() {
        use std::time::Duration;
        for closed in [false, true] {
            let (sender, receiver) = tokio::sync::watch::channel(!closed);
            let _retained = if closed {
                drop(sender);
                None
            } else {
                Some(sender)
            };
            let calls = AtomicUsize::new(0);
            for delayed in [false, true] {
                tokio::time::timeout(
                    Duration::from_millis(100),
                    run_interval_worker(
                        WorkerId::LinkedChatRefresh,
                        receiver.clone(),
                        Duration::from_secs(3600),
                        true,
                        delayed,
                        || {
                            calls.fetch_add(1, Ordering::SeqCst);
                            async { None }
                        },
                    ),
                )
                .await
                .expect("terminal interval worker must stop without waiting for a tick");
            }
            tokio::time::timeout(
                Duration::from_millis(100),
                run_poll_worker(
                    WorkerSpec::new(WorkerId::PostHistory, WorkerPollPolicy::new(3600, 3600)),
                    receiver.clone(),
                    || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        async { PollOutcome::Idle }
                    },
                ),
            )
            .await
            .expect("terminal poll worker must stop without starting a poll");
            tokio::time::timeout(
                Duration::from_millis(100),
                super::run_fixed_delay_worker(
                    WorkerId::HealthArchive,
                    receiver,
                    Duration::from_secs(3600),
                    || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        async { None }
                    },
                ),
            )
            .await
            .expect("terminal delay worker must stop without starting an operation");
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn shutdown_signal_reaches_spawned_workers() {
        let mut supervisor = WorkerSupervisor::new();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        supervisor.spawn(WorkerId::DecisionAudit, move |mut shutdown| async move {
            let _ = shutdown.changed().await;
            let _ = done_tx.send(());
        });
        supervisor.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(5), done_rx)
            .await
            .expect("worker must observe shutdown signal")
            .expect("worker must report shutdown observation");
        supervisor.shutdown_and_drain().await;
    }

    #[tokio::test]
    async fn shutdown_waits_for_current_poll_to_finish() {
        let mut supervisor = WorkerSupervisor::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let completed = Arc::new(AtomicUsize::new(0));
        let worker_completed = completed.clone();
        supervisor.spawn(WorkerId::DecisionAudit, move |shutdown| async move {
            let mut first = Some(started_tx);
            let mut finish = Some(finish_rx);
            run_poll_worker(
                WorkerSpec::new(WorkerId::DecisionAudit, WorkerPollPolicy::new(1, 1)),
                shutdown,
                move || {
                    let started = first.take();
                    let finishing = finish.take();
                    let completed = worker_completed.clone();
                    async move {
                        if let Some(started) = started {
                            let _ = started.send(());
                            let _ = finishing.expect("first poll receiver").await;
                            completed.fetch_add(1, Ordering::SeqCst);
                            PollOutcome::Processed
                        } else {
                            PollOutcome::Idle
                        }
                    }
                },
            )
            .await;
        });
        started_rx.await.expect("first poll must start");
        supervisor.shutdown.send_replace(true);
        finish_tx
            .send(())
            .expect("in-flight poll must still be running");
        supervisor.shutdown_and_drain().await;
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn supervisor_reports_panics_and_aborts() {
        let mut supervisor = WorkerSupervisor::new();
        supervisor.spawn(WorkerId::NewUserAudit, |_| async {
            panic!("synthetic worker panic");
        });
        tokio::task::yield_now().await;
        assert_eq!(
            supervisor.reap_finished().await,
            vec![(WorkerId::NewUserAudit, WorkerTaskExit::Panicked)]
        );

        supervisor.spawn(WorkerId::QrEvidence, |_| async {
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        supervisor.abort_all();
        let aborted = supervisor
            .tasks
            .join_next_with_id()
            .await
            .expect("aborted worker should be joined");
        assert_eq!(
            supervisor.classify_join(aborted),
            (WorkerId::QrEvidence, WorkerTaskExit::Aborted)
        );
    }

    #[tokio::test]
    async fn unexpected_worker_panic_fails_foreground_supervision() {
        let mut supervisor = WorkerSupervisor::new();
        let sibling_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sibling_stopped_by_worker = Arc::clone(&sibling_stopped);
        supervisor.spawn(WorkerId::ProfileRefresh, move |mut shutdown| async move {
            let _ = shutdown.changed().await;
            sibling_stopped_by_worker.store(true, Ordering::SeqCst);
        });
        supervisor.spawn(WorkerId::DecisionAudit, |_| async {
            panic!("synthetic critical worker panic");
        });

        let result = supervise_pending(&mut supervisor).await;

        assert_eq!(
            result.unwrap_err(),
            WorkerFailure {
                worker: WorkerId::DecisionAudit,
                exit: WorkerTaskExit::Panicked,
            }
        );
        assert!(sibling_stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn unexpected_worker_completion_fails_foreground_supervision() {
        let mut supervisor = WorkerSupervisor::new();
        let sibling_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sibling_stopped_by_worker = Arc::clone(&sibling_stopped);
        supervisor.spawn(WorkerId::ProfileRefresh, move |mut shutdown| async move {
            let _ = shutdown.changed().await;
            sibling_stopped_by_worker.store(true, Ordering::SeqCst);
        });
        supervisor.spawn(WorkerId::DecisionAudit, |_| async {});

        let result = supervise_pending(&mut supervisor).await;

        assert_eq!(
            result.unwrap_err(),
            WorkerFailure {
                worker: WorkerId::DecisionAudit,
                exit: WorkerTaskExit::Completed,
            }
        );
        assert!(sibling_stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn unexpected_worker_abort_fails_foreground_supervision() {
        let mut supervisor = WorkerSupervisor::new();
        supervisor.spawn(WorkerId::DecisionAudit, |_| async {
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        supervisor.abort_all();

        let result = supervise_pending(&mut supervisor).await;

        assert_eq!(
            result.unwrap_err(),
            WorkerFailure {
                worker: WorkerId::DecisionAudit,
                exit: WorkerTaskExit::Aborted,
            }
        );
    }

    #[tokio::test]
    async fn completed_foreground_drains_workers_without_fatal_error() {
        let mut supervisor = WorkerSupervisor::new();
        supervisor.spawn(WorkerId::ProfileRefresh, move |mut shutdown| async move {
            let _ = shutdown.changed().await;
        });

        assert!(supervisor.supervise_until(async {}).await.is_ok());
        assert!(supervisor.tasks.is_empty());
    }

    #[tokio::test]
    async fn drain_timeout_aborts_and_drops_stuck_workers() {
        struct ObserveDrop(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for ObserveDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut supervisor =
            WorkerSupervisor::with_drain_timeout(std::time::Duration::from_millis(10));
        let worker_dropped = Arc::clone(&dropped);
        supervisor.spawn(WorkerId::QrEvidence, move |_| async move {
            let _observe_drop = ObserveDrop(worker_dropped);
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;

        supervisor.shutdown_and_drain().await;

        assert!(dropped.load(Ordering::SeqCst));
        assert!(supervisor.tasks.is_empty());
    }
}
