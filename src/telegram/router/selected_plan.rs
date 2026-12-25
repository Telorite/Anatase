//! Private selected V11/V12 route classifier and V12 local fixture adapter.
//! Classification alone does not authorize effects or durable ACK. The
//! explicit V12 adapter reuses actual receipt-backed kernels; no production
//! listener or ordinary startup is enabled.
use crate::{
    db::inbox::{PendingUpdate, TextClaimStage},
    features::user_profiles::enrichment::ProfileRefreshQueue,
    state::AppState,
    telegram::commands::Command,
};
use teloxide::types::{Me, Update, UpdateKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plan {
    /// Shape and owner agree with the existing atomic V11 archive kernel.
    ArchiveV11(&'static str),
    /// V12 owns the archive effect through its exclusive receipt.
    ArchiveV12(&'static str),
    /// V12 stats intent owns the command receipt.
    StatsV12,
    /// Existing intent key is valid, but the owner receipt contract must
    /// gain a sole-terminal command binding before this can run.
    StatsAwaitingOwnership,
    /// Same healthy-store key qualification; DB-offline liveness remains
    /// independently unresolved, even if terminal ownership is added.
    HealthAwaitingOwnership,
    /// Ping cannot obtain its existing healthy-store key (including
    /// unauthorized actors or variants); not an admitted health route.
    HealthUnavailable,
    PollNeedsDisposition,
    CallbackNeedsDisposition,
    MembershipNeedsDisposition,
    Unsupported,
    OwnerMismatch,
    ReplayMismatch,
}

fn authenticated_names(me: &Me) -> Vec<String> {
    me.username_opt()
        .into_iter()
        .chain(me.active_usernames.iter().flatten().map(String::as_str))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

/// This is a dry route plan only; mutable durable checks must still run
/// under the actual delivery/transaction gates when a route is admitted.
pub(crate) fn classify(
    state: &AppState,
    queue: &ProfileRefreshQueue,
    stage: &TextClaimStage,
    me: &Me,
    update: &Update,
) -> Plan {
    let names = authenticated_names(me);
    if AppState::verified_bot_id(me.id.0).ok() != state.archive_bot_id
        || names.as_slice() != state.command_usernames.as_ref()
        || state
            .archive_ingress
            .require_selected_route_plan_owner(state, queue, stage, update)
            .is_err()
    {
        return Plan::OwnerMismatch;
    }
    if let UpdateKind::Message(msg) = &update.kind {
        if let Some(cmd) =
            super::parse_bot_command_with_usernames(msg, names.iter().map(String::as_str))
        {
            if !matches!(&cmd, Command::Transcribe) {
                let key_ok = state.native_topword.as_ref().is_some_and(|stats| {
                    stats.key(state, msg, &cmd, i64::from(update.id.0)).is_ok()
                });
                return match (&cmd, key_ok) {
                    (Command::Ping(_), true) => Plan::HealthAwaitingOwnership,
                    // Unsupported ping variants or actors are not promoted to
                    // a health route; no fallback to legacy PG handling.
                    (Command::Ping(_), false) => Plan::HealthUnavailable,
                    (_, true) if stage.is_selected_mixed_v12() => Plan::StatsV12,
                    (_, true) => Plan::StatsAwaitingOwnership,
                    _ => Plan::Unsupported,
                };
            }
        }
    }
    match &update.kind {
        UpdateKind::Message(_)
        | UpdateKind::EditedMessage(_)
        | UpdateKind::MessageReaction(_)
        | UpdateKind::MessageReactionCount(_)
        | UpdateKind::ChatMember(_) => state
            .archive_ingress
            .selected_archive_plan_kind(state, queue, stage, update)
            .map(|kind| {
                if stage.is_selected_mixed_v12() {
                    Plan::ArchiveV12(kind)
                } else {
                    Plan::ArchiveV11(kind)
                }
            })
            .unwrap_or(Plan::Unsupported),
        UpdateKind::Poll(_) | UpdateKind::PollAnswer(_) => Plan::PollNeedsDisposition,
        UpdateKind::CallbackQuery(_) => Plan::CallbackNeedsDisposition,
        UpdateKind::MyChatMember(_) => Plan::MembershipNeedsDisposition,
        _ => Plan::Unsupported,
    }
}

/// Startup replay must agree on canonical update identity and existing
/// inbox kind before asking the same classifier. This does not read or
/// change the inbox or adopt a legacy row.
pub(crate) fn classify_replay(
    state: &AppState,
    queue: &ProfileRefreshQueue,
    stage: &TextClaimStage,
    me: &Me,
    row: &PendingUpdate,
) -> Plan {
    let Ok(update) = serde_json::from_value::<Update>(row.payload.clone()) else {
        return Plan::ReplayMismatch;
    };
    let kind = match &update.kind {
        UpdateKind::Message(_) => "message",
        UpdateKind::EditedMessage(_) => "edited_message",
        UpdateKind::MessageReaction(_) => "message_reaction",
        UpdateKind::MessageReactionCount(_) => "message_reaction_count",
        UpdateKind::ChatMember(_) => "chat_member",
        _ => return Plan::ReplayMismatch,
    };
    if row.kind != kind || row.update_id != i64::from(update.id.0) {
        return Plan::ReplayMismatch;
    }
    classify(state, queue, stage, me, &update)
}

/// Bounded private dispatcher dependency. No admission hook or production
/// listener can construct this; ordinary graph registration remains intact.
#[derive(Clone)]
pub(crate) struct SelectedV12Intake {
    stage: std::sync::Arc<TextClaimStage>,
    fault: std::sync::Arc<std::sync::atomic::AtomicBool>,
    failed: std::sync::Arc<tokio::sync::Notify>,
}
struct PoisonOnIncomplete<'a>(&'a SelectedV12Intake, bool);
impl Drop for PoisonOnIncomplete<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.fail();
        }
    }
}

impl SelectedV12Intake {
    pub(crate) fn new(stage: std::sync::Arc<TextClaimStage>) -> anyhow::Result<Self> {
        stage.claim_v12_adapter_fixture()?;
        Ok(Self {
            stage,
            fault: Default::default(),
            failed: Default::default(),
        })
    }

    pub(crate) fn stage(&self) -> &std::sync::Arc<TextClaimStage> {
        &self.stage
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.fault.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn fail(&self) {
        self.fault.store(true, std::sync::atomic::Ordering::Release);
        self.failed.notify_one();
    }

    /// The caller's owned foreground dispatch future must be dropped when
    /// this resolves, then the existing supervisor drains its workers.
    pub(crate) async fn wait_failed(&self) {
        loop {
            let notified = self.failed.notified();
            if self.is_failed() {
                return;
            }
            notified.await;
        }
    }

    /// Includes early startup preflight and cancellation before replay can
    /// take its own guard. The caller still owns worker shutdown/drain.
    pub(crate) async fn protect_startup<F, T>(&self, future: F) -> anyhow::Result<T>
    where
        F: std::future::Future<Output = anyhow::Result<T>>,
    {
        let mut failure = PoisonOnIncomplete(self, true);
        let result = future.await;
        failure.1 = result.is_err();
        result
    }

    pub(crate) async fn execute(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        state: &AppState,
        queue: &ProfileRefreshQueue,
        me: &Me,
        update: &Update,
    ) -> anyhow::Result<()> {
        // Cancellation of the actual selected operation poisons the local
        // foreground too; the inner guard sets fault before delivery unlock.
        let mut failure = PoisonOnIncomplete(self, true);
        let result = state
            .archive_ingress
            .execute_selected_v12(state, queue, self, bot, me, update)
            .await;
        failure.1 = result.is_err();
        result
    }

    pub(crate) async fn pending(
        &self,
        state: &AppState,
    ) -> anyhow::Result<(bool, Vec<PendingUpdate>)> {
        let stats = state
            .native_topword
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing selected stats"))?;
        self.stage.selected_v12_pending(stats).await
    }

    /// Startup must reject unmarked legacy pending rows before changing
    /// *any* marker. The direct marked replay below is only a local test
    /// seam, never a successful common startup on the old pinned fixture.
    pub(crate) async fn replay_startup(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        state: &AppState,
        queue: &ProfileRefreshQueue,
        me: &Me,
    ) -> anyhow::Result<usize> {
        let mut failure = PoisonOnIncomplete(self, true);
        let result = async {
            let (legacy_pending, _) = self.pending(state).await?;
            anyhow::ensure!(!legacy_pending, "unqualified legacy pending inbox");
            self.replay_marked_fixture(bot, state, queue, me).await
        }
        .await;
        failure.1 = result.is_err();
        result
    }

    pub(crate) async fn replay_marked_fixture(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        state: &AppState,
        queue: &ProfileRefreshQueue,
        me: &Me,
    ) -> anyhow::Result<usize> {
        let mut failure = PoisonOnIncomplete(self, true);
        let result = async {
            anyhow::ensure!(!self.is_failed(), "selected intake already failed");
            let (_, rows) = self.pending(state).await?;
            let count = rows.len();
            for row in rows {
                anyhow::ensure!(
                    matches!(
                        classify_replay(state, queue, &self.stage, me, &row),
                        Plan::ArchiveV12(_) | Plan::StatsV12
                    ),
                    "unqualified marked replay route"
                );
                let update = serde_json::from_value(row.payload)?;
                self.execute(bot, state, queue, me, &update).await?;
            }
            let (_, remaining) = self.pending(state).await?;
            anyhow::ensure!(remaining.is_empty(), "selected marked replay incomplete");
            anyhow::ensure!(!self.is_failed(), "selected intake already failed");
            Ok(count)
        }
        .await;
        failure.1 = result.is_err();
        result
    }

    pub(crate) async fn endpoint(
        bot: teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        state: AppState,
        queue: ProfileRefreshQueue,
        me: Me,
        update: Update,
        intake: SelectedV12Intake,
    ) -> teloxide::prelude::ResponseResult<()> {
        intake
            .execute(&bot, &state, &queue, &me, &update)
            .await
            .map_err(|_| {
                teloxide::RequestError::Io(
                    std::io::Error::other("selected V12 intake refused").into(),
                )
            })
    }
}
