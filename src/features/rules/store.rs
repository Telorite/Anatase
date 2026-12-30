//! Transactional state, deduplication, rewards, generation-fenced timers,
//! outbox, and T10 authoritative queries (PostgreSQL production backend +
//! real SQLite test backend + isolated DryRun overlay).

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::{PgPool, SqlitePool};

use super::plan::{CommitOutcome, PlanRejection, RuleAction, ScopePolicy, VersionedValue};

/// Maximum optimistic-concurrency recompute attempts before reporting exhaustion.
pub const MAX_CONFLICT_RETRIES: u32 = 5;

#[derive(Debug)]
pub enum StoreError {
    /// One or more keys in the read-set changed between read and commit.
    Conflict,
    /// Underlying database/system failure (stops rule loop; caller retries event).
    System(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict => f.write_str("optimistic concurrency conflict"),
            Self::System(msg) => write!(f, "store error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

/// Request to commit a single rule's plan atomically.
#[derive(Clone, Debug)]
pub struct CommitRequest<'a> {
    pub policy: &'a ScopePolicy,
    pub revision_id: i64,
    pub event_id: &'a str,
    pub rule_id: &'a str,
    pub is_stop: bool,
    pub now: i64,
    /// `(state_key, observed_version)` where missing key = 0.
    pub read_set: &'a [(String, i64)],
    pub plan: &'a [RuleAction],
    pub timer_job_key: Option<&'a str>,
    pub timer_generation: Option<i64>,
}

/// A delayed event must carry both halves of its generation fence.
pub(super) fn valid_timer_fence(key: Option<&str>, generation: Option<i64>) -> bool {
    match (key, generation) {
        (None, None) => true,
        (Some(key), Some(generation)) => !key.is_empty() && key.len() <= 256 && generation > 0,
        _ => false,
    }
}

impl CommitRequest<'_> {
    pub(super) fn validate(&self) -> Result<(), PlanRejection> {
        if !valid_timer_fence(self.timer_job_key, self.timer_generation) {
            return Err(PlanRejection::InvalidAction(
                "incomplete timer fence".into(),
            ));
        }
        validate_plan(self.policy, self.plan)
    }
}

/// Validates policy & every single action before any DB write.
/// If any action is denied or invalid, the whole plan is rejected.
pub fn validate_plan(policy: &ScopePolicy, plan: &[RuleAction]) -> Result<(), PlanRejection> {
    if !policy.authorized() {
        return Err(PlanRejection::DisabledOrUnconfirmed);
    }
    if plan.len() > 32 || serde_json::to_vec(plan).map_or(true, |bytes| bytes.len() > 65536) {
        return Err(PlanRejection::InvalidAction("plan limit".into()));
    }
    for action in plan {
        let needed = action.required_grant();
        if !policy.allows(needed) {
            return Err(PlanRejection::PermissionDenied(needed));
        }
        match action {
            RuleAction::StatePut { key, .. }
                if key.is_empty() || key.len() > 256 || key.contains("..") =>
            {
                return Err(PlanRejection::InvalidAction("invalid state key".into()));
            }
            // Bounds below are the store-level security boundary: every
            // caller (declarative, TS, native presets) funnels through
            // commit_plan, so range invariants live here, not only in
            // upstream parsers. Business keys are deliberately scope-global
            // (bot/chat), not per-rule: an authorized correction rule may
            // compensate another rule's award by its business key.
            RuleAction::Points {
                user_id,
                delta,
                business_key,
                ..
            } if user_id.is_empty()
                || user_id.len() > 128
                || business_key.is_empty()
                || business_key.len() > 256
                || *delta == 0
                || delta.unsigned_abs() > 1_000_000 =>
            {
                return Err(PlanRejection::InvalidAction(
                    "points requires bounded non-empty user_id/business_key and delta".into(),
                ));
            }
            RuleAction::PointsCompensate {
                original_business_key,
                ..
            } if original_business_key.is_empty() || original_business_key.len() > 256 => {
                return Err(PlanRejection::InvalidAction(
                    "compensate requires bounded original_business_key".into(),
                ));
            }
            RuleAction::Mute { user_id, seconds }
                if user_id.is_empty() || user_id.len() > 128 || !(1..=86_400).contains(seconds) =>
            {
                return Err(PlanRejection::InvalidAction(
                    "mute requires bounded user_id and seconds in 1..=86400".into(),
                ));
            }
            RuleAction::Schedule {
                job_key,
                after_seconds,
                ..
            } if job_key.is_empty()
                || job_key.len() > 256
                || !(0..=2_592_000).contains(after_seconds) =>
            {
                return Err(PlanRejection::InvalidAction(
                    "schedule requires bounded job_key and after_seconds within 30 days".into(),
                ));
            }
            RuleAction::Cancel { job_key } if job_key.is_empty() || job_key.len() > 256 => {
                return Err(PlanRejection::InvalidAction(
                    "cancel requires bounded job_key".into(),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// One pending outbox record ready for delivery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxRow {
    pub id: i64,
    pub bot_id: i64,
    pub chat_id: i64,
    pub rule_id: String,
    pub revision_id: i64,
    pub event_id: String,
    pub action_index: i32,
    pub idempotency_key: String,
    pub action: RuleAction,
    pub timer_job_key: Option<String>,
    pub timer_generation: Option<i64>,
    pub attempts: i32,
    pub status: String,
}

/// One due timer record lifted for firing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueTimer {
    pub bot_id: i64,
    pub chat_id: i64,
    pub rule_id: String,
    pub job_key: String,
    pub generation: i64,
    pub rule_revision: i64,
    pub due_at: i64,
    pub payload: Value,
}

/// Stored rule revision snapshot for restart recovery and rollback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRevision {
    pub revision_id: i64,
    pub content_hash: String,
    pub snapshot_json: Value,
    pub is_pinned: bool,
    pub is_active: bool,
}

/// Stored execution audit record.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct AuditEntry {
    pub event_id: String,
    pub rule_id: String,
    pub revision_id: i64,
    pub outcome: String,
    pub reason: Option<String>,
    pub trace_json: Value,
    pub fuel_used: Option<i64>,
    pub duration_us: Option<i64>,
}

#[derive(serde::Serialize, sqlx::FromRow)]
pub struct RevisionInfo {
    pub revision_id: i64,
    pub content_hash: String,
    pub is_active: bool,
    pub is_pinned: bool,
}

/// Diagnostics deliberately exclude stored source, message text and effect payload.
#[derive(serde::Serialize, sqlx::FromRow)]
pub struct DeliveryInfo {
    pub rule_id: String,
    pub revision_id: i64,
    pub action_index: i32,
    pub effect_kind: String,
    pub status: String,
    pub attempts: i32,
    pub last_error_kind: Option<String>,
}

/// Storage port for rules execution. Preview uses a separate in-memory overlay.
#[async_trait]
pub trait RuleStore: Send + Sync {
    async fn revision_info(
        &self,
        bot: i64,
        chat: i64,
        limit: i64,
    ) -> Result<Vec<RevisionInfo>, StoreError>;
    async fn diagnostics(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
    ) -> Result<(Vec<AuditEntry>, Vec<DeliveryInfo>), StoreError>;
    async fn pin_event(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
        revision: i64,
    ) -> Result<(i64, bool), StoreError>;
    async fn revision(
        &self,
        bot: i64,
        chat: i64,
        revision: i64,
    ) -> Result<(String, Value), StoreError>;
    async fn claim_send(&self, row: &OutboxRow, now: i64) -> Result<bool, StoreError>;
    async fn read_state(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        key: &str,
    ) -> Result<VersionedValue, StoreError>;

    async fn commit_plan(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError>;

    async fn mark_event_completed(
        &self,
        bot_id: i64,
        chat_id: i64,
        event_id: &str,
        revision_id: i64,
    ) -> Result<(), StoreError>;

    async fn timer_is_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        job_key: &str,
        generation: i64,
    ) -> Result<bool, StoreError>;

    async fn cancel_timers_for_rule(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
    ) -> Result<u64, StoreError>;

    async fn due_timers(
        &self,
        bot: i64,
        chat: i64,
        now: i64,
        limit: i64,
    ) -> Result<Vec<DueTimer>, StoreError>;

    async fn pending_outbox(&self, now: i64, limit: i64) -> Result<Vec<OutboxRow>, StoreError>;

    async fn update_outbox_status(
        &self,
        id: i64,
        status: &str,
        next_attempt_at: i64,
        error_kind: Option<&str>,
        fence: i32,
    ) -> Result<(), StoreError>;

    async fn reward_balance(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
    ) -> Result<i64, StoreError>;

    async fn apply_reaction(
        &self,
        bot_id: i64,
        chat_id: i64,
        message_id: i64,
        user_id: &str,
        liked: bool,
        event_id: &str,
    ) -> Result<i64, StoreError>;

    async fn record_flood_message(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        message_id: i64,
        occurred_at: i64,
    ) -> Result<(), StoreError>;

    async fn flood_count_24h(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        now: i64,
    ) -> Result<i64, StoreError>;

    async fn save_revision(
        &self,
        bot_id: i64,
        chat_id: i64,
        revision_id: i64,
        content_hash: &str,
        snapshot_json: &Value,
        pin: bool,
    ) -> Result<(), StoreError> {
        let expected = self
            .load_active_revision(bot_id, chat_id)
            .await?
            .map(|row| (row.revision_id, row.is_pinned));
        self.save_revision_if_current(
            bot_id,
            chat_id,
            expected,
            revision_id,
            content_hash,
            snapshot_json,
            pin,
        )
        .await
    }

    /// Publish only if the active predecessor still matches, in the same
    /// write transaction as cancellation and replacement of the revision.
    #[allow(
        clippy::too_many_arguments,
        reason = "Preserve the public RuleStore CAS signature; explicit predecessor and replacement fields are one atomic operation."
    )]
    async fn save_revision_if_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        expected_active: Option<(i64, bool)>,
        revision_id: i64,
        content_hash: &str,
        snapshot_json: &Value,
        pin: bool,
    ) -> Result<(), StoreError>;

    async fn load_active_revision(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Option<StoredRevision>, StoreError>;

    async fn append_audit(
        &self,
        bot_id: i64,
        chat_id: i64,
        entry: &AuditEntry,
    ) -> Result<(), StoreError>;
}

/// Retries an optimistic-concurrency commit loop up to [`MAX_CONFLICT_RETRIES`]
/// times with the same logical timestamp/seed, recomputing from fresh reads
/// on every conflict.
pub async fn run_with_conflict_retry<F, Fut>(mut attempt: F) -> Result<CommitOutcome, StoreError>
where
    F: FnMut(u32) -> Fut,
    Fut: std::future::Future<Output = Result<CommitOutcome, StoreError>>,
{
    for idx in 1..=MAX_CONFLICT_RETRIES {
        match attempt(idx).await {
            Err(StoreError::Conflict) if idx < MAX_CONFLICT_RETRIES => continue,
            Err(StoreError::Conflict) => {
                return Ok(CommitOutcome::Rejected(PlanRejection::ConflictExhausted {
                    attempts: idx,
                }));
            }
            other => return other,
        }
    }
    Ok(CommitOutcome::Rejected(PlanRejection::ConflictExhausted {
        attempts: MAX_CONFLICT_RETRIES,
    }))
}

fn sys_err(e: impl std::fmt::Display) -> StoreError {
    StoreError::System(e.to_string())
}

// ============================================================================
// PostgreSQL implementation (production backend)
// ============================================================================

#[derive(Clone)]
pub struct PgRuleStore {
    pool: PgPool,
}

impl PgRuleStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn event_facts(
        &self,
        event: &mut super::plan::NormalizedEvent,
    ) -> Result<(), StoreError> {
        if let Some(user) = event.actor.as_deref().and_then(|u| u.parse::<i64>().ok()) {
            let role:Option<bool>=sqlx::query_scalar("select is_admin and is_present from public.telegram_chat_member_snapshots where chat_id=$1 and telegram_user_id=$2").bind(event.chat_id).bind(user).fetch_optional(&self.pool).await.map_err(sys_err)?;
            event.actor_is_admin = role;
        }
        if event.event_kind == "reaction.changed"
            && let Some(message) = event.message_id.and_then(|m| i32::try_from(m).ok())
        {
            let author:Option<i64>=sqlx::query_scalar("select user_id from public.telegram_messages where chat_id=$1 and message_id=$2 and not (raw_json ? 'sender_chat')").bind(event.chat_id).bind(message).fetch_optional(&self.pool).await.map_err(sys_err)?.flatten();
            event.message_author = author.map(|v| v.to_string());
        }
        Ok(())
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        let sql = include_str!("../../../migrations/20261223200000_rules_engine.sql");
        sqlx::raw_sql(sql)
            .execute(&self.pool)
            .await
            .map_err(sys_err)?;
        Ok(())
    }
}

#[async_trait]
impl RuleStore for PgRuleStore {
    async fn revision_info(
        &self,
        bot: i64,
        chat: i64,
        limit: i64,
    ) -> Result<Vec<RevisionInfo>, StoreError> {
        sqlx::query_as("select revision_id,content_hash,is_active,is_pinned from public.rule_revisions where bot_id=$1 and chat_id=$2 order by revision_id desc limit $3")
            .bind(bot).bind(chat).bind(limit.clamp(1,1024)).fetch_all(&self.pool).await.map_err(sys_err)
    }

    async fn diagnostics(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
    ) -> Result<(Vec<AuditEntry>, Vec<DeliveryInfo>), StoreError> {
        let audit=sqlx::query_as("select event_id,rule_id,revision_id,outcome,reason,trace_json,fuel_used,duration_us from public.rule_audit_log where bot_id=$1 and chat_id=$2 and event_id=$3 order by id limit 1024")
            .bind(bot).bind(chat).bind(event).fetch_all(&self.pool).await.map_err(sys_err)?;
        let delivery=sqlx::query_as("select rule_id,revision_id,action_index,effect_kind,status,attempts,last_error_kind from public.rule_outbox where bot_id=$1 and chat_id=$2 and event_id=$3 order by id limit 1024")
            .bind(bot).bind(chat).bind(event).fetch_all(&self.pool).await.map_err(sys_err)?;
        Ok((audit, delivery))
    }
    async fn pin_event(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
        revision: i64,
    ) -> Result<(i64, bool), StoreError> {
        let (revision,status):(i64,String)=sqlx::query_as("insert into public.rule_event_progress(bot_id,chat_id,event_id,revision_id,status) values($1,$2,$3,$4,'running') on conflict(bot_id,chat_id,event_id) do update set event_id=excluded.event_id returning revision_id,status").bind(bot).bind(chat).bind(event).bind(revision).fetch_one(&self.pool).await.map_err(sys_err)?;
        Ok((revision, status == "completed"))
    }
    async fn revision(
        &self,
        bot: i64,
        chat: i64,
        revision: i64,
    ) -> Result<(String, Value), StoreError> {
        let (hash,json):(String,String)=sqlx::query_as("select content_hash,cast(snapshot_json as text) from public.rule_revisions where bot_id=$1 and chat_id=$2 and revision_id=$3").bind(bot).bind(chat).bind(revision).fetch_one(&self.pool).await.map_err(sys_err)?;
        Ok((hash, serde_json::from_str(&json).map_err(sys_err)?))
    }
    async fn claim_send(&self, row: &OutboxRow, now: i64) -> Result<bool, StoreError> {
        // Pre-mark unknown: a crash/cancellation after this CAS can never cause a blind resend.
        let res=sqlx::query("update public.rule_outbox set status='unknown',attempts=attempts+1,last_error_kind='attempt_started' where id=$1 and attempts=$2 and next_attempt_at<=$3 and bot_id=$4 and chat_id=$5 and status in ('pending','retry_wait')").bind(row.id).bind(row.attempts).bind(now).bind(row.bot_id).bind(row.chat_id).execute(&self.pool).await.map_err(sys_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn read_state(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        key: &str,
    ) -> Result<VersionedValue, StoreError> {
        let row: Option<(Option<Value>, i64)> = sqlx::query_as(
            "select value_json, version from public.rule_scope_state \
             where bot_id = $1 and chat_id = $2 and rule_id = $3 and state_key = $4",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(rule_id)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(match row {
            Some((value, version)) => VersionedValue {
                key: key.to_owned(),
                value,
                version,
            },
            None => VersionedValue {
                key: key.to_owned(),
                value: None,
                version: 0,
            },
        })
    }

    async fn commit_plan(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError> {
        let bot_id = req.policy.bot_id;
        let chat_id = req.policy.chat_id;

        if let Err(rejection) = req.validate() {
            return Ok(CommitOutcome::Rejected(rejection));
        }

        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        // Row locks cannot fence an absent state key. Serialize only the short
        // write phase for this scope; no transaction spans evaluation or IO.
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(chat_id.to_string())
            .bind(bot_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;

        // Lock or create event progress row to serialize concurrent redelivery
        // and preserve stop-after-commit.
        sqlx::query(
            "insert into public.rule_event_progress (bot_id, chat_id, event_id, revision_id, status) \
             values ($1, $2, $3, $4, 'running') \
             on conflict (bot_id, chat_id, event_id) do nothing",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.revision_id)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;

        let stopped_by: Option<Option<String>> = sqlx::query_scalar(
            "select stopped_by_rule_id from public.rule_event_progress \
             where bot_id = $1 and chat_id = $2 and event_id = $3 for update",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sys_err)?;

        // Per-rule dedup check first (redelivery of the stopping rule itself
        // returns Duplicate instead of SkippedAfterStop).
        let already: Option<(i32,)> = sqlx::query_as(
            "select 1 from public.rule_event_dedup \
             where bot_id = $1 and chat_id = $2 and event_id = $3 and rule_id = $4",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.rule_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sys_err)?;
        if already.is_some() {
            tx.rollback().await.map_err(sys_err)?;
            return Ok(CommitOutcome::Duplicate);
        }

        if let Some(Some(rule)) = stopped_by {
            tx.rollback().await.map_err(sys_err)?;
            return Ok(CommitOutcome::SkippedAfterStop { stopped_by: rule });
        }

        // Verify read-set versions (missing key = 0).
        let progress:(i64,String)=sqlx::query_as("select revision_id,status from public.rule_event_progress where bot_id=$1 and chat_id=$2 and event_id=$3").bind(bot_id).bind(chat_id).bind(req.event_id).fetch_one(&mut *tx).await.map_err(sys_err)?;
        if progress.0 != req.revision_id || progress.1 == "completed" {
            return Ok(CommitOutcome::Duplicate);
        }
        if req.plan.iter().any(|a| {
            matches!(
                a,
                RuleAction::Schedule { .. }
                    | RuleAction::Cancel { .. }
                    | RuleAction::Mute { .. }
                    | RuleAction::Delete { .. }
            )
        }) {
            let active:Option<i64>=sqlx::query_scalar("select revision_id from public.rule_revisions where bot_id=$1 and chat_id=$2 and is_active").bind(bot_id).bind(chat_id).fetch_optional(&mut *tx).await.map_err(sys_err)?;
            if active.is_some_and(|rev| rev != req.revision_id) {
                return Ok(CommitOutcome::Rejected(PlanRejection::InvalidAction(
                    "stale sanction".into(),
                )));
            }
        }
        if let (Some(key), Some(generation)) = (req.timer_job_key, req.timer_generation) {
            let fired=sqlx::query("update public.rule_timers set status='fired' where bot_id=$1 and chat_id=$2 and rule_id=$3 and job_key=$4 and generation=$5 and rule_revision=$6 and status='pending' and due_at<=$7").bind(bot_id).bind(chat_id).bind(req.rule_id).bind(key).bind(generation).bind(req.revision_id).bind(req.now).execute(&mut *tx).await.map_err(sys_err)?;
            if fired.rows_affected() != 1 {
                return Ok(CommitOutcome::Duplicate);
            }
        }
        for (key, expected_ver) in req.read_set {
            let current_ver: Option<i64> = sqlx::query_scalar(
                "select version from public.rule_scope_state \
                 where bot_id = $1 and chat_id = $2 and rule_id = $3 and state_key = $4 for update",
            )
            .bind(bot_id)
            .bind(chat_id)
            .bind(req.rule_id)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sys_err)?;
            if current_ver.unwrap_or(0) != *expected_ver {
                tx.rollback().await.map_err(sys_err)?;
                return Err(StoreError::Conflict);
            }
        }

        let mut outbox_ids = Vec::new();
        for (idx, action) in req.plan.iter().enumerate() {
            match action {
                RuleAction::ClaimFirst {
                    user_id,
                    message_id,
                } => {
                    let claimed=sqlx::query("insert into public.rule_first_text_claims(bot_id,chat_id,user_id,message_id,claimed_at) values($1,$2,$3,$4,$5) on conflict do nothing").bind(bot_id).bind(chat_id).bind(user_id).bind(message_id).bind(req.now).execute(&mut *tx).await.map_err(sys_err)?;
                    if claimed.rows_affected() == 0 {
                        return Ok(CommitOutcome::Duplicate);
                    }
                }
                RuleAction::StatePut { key, value } => {
                    sqlx::query(
                        "insert into public.rule_scope_state (bot_id, chat_id, rule_id, state_key, value_json, version) \
                         values ($1, $2, $3, $4, $5, 1) \
                         on conflict (bot_id, chat_id, rule_id, state_key) do update \
                         set value_json = excluded.value_json, version = rule_scope_state.version + 1, updated_at = now()",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(key)
                    .bind(value)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                }
                RuleAction::Points {
                    user_id,
                    delta,
                    business_key,
                    reason,
                } => {
                    sqlx::query(
                        "insert into public.rule_rewards (bot_id, chat_id, rule_id, user_id, delta, business_key, reason) \
                         values ($1, $2, $3, $4, $5, $6, $7) \
                         on conflict (bot_id, chat_id, business_key) do nothing",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(user_id)
                    .bind(*delta)
                    .bind(business_key)
                    .bind(reason)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                }
                RuleAction::PointsCompensate {
                    original_business_key,
                    reason,
                } => {
                    let orig: Option<(i64, String, i64, String)> = sqlx::query_as(
                        "select id, user_id, delta, rule_id from public.rule_rewards \
                         where bot_id = $1 and chat_id = $2 and business_key = $3",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(original_business_key)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                    if let Some((orig_id, user_id, delta, rule_id)) = orig {
                        let comp_key = format!("compensate:{original_business_key}");
                        sqlx::query(
                            "insert into public.rule_rewards \
                             (bot_id, chat_id, rule_id, user_id, delta, business_key, reason, compensates_id) \
                             values ($1, $2, $3, $4, $5, $6, $7, $8) \
                             on conflict (bot_id, chat_id, business_key) do nothing",
                        )
                        .bind(bot_id)
                        .bind(chat_id)
                        .bind(rule_id)
                        .bind(user_id)
                        .bind(-delta)
                        .bind(comp_key)
                        .bind(reason)
                        .bind(orig_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(sys_err)?;
                    }
                }
                RuleAction::Schedule {
                    job_key,
                    after_seconds,
                    payload,
                } => {
                    let due_at = req.now.saturating_add(*after_seconds);
                    sqlx::query(
                        "insert into public.rule_timers \
                         (bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_json, status) \
                         values ($1, $2, $3, $4, 1, $5, $6, $7, 'pending') \
                         on conflict (bot_id, chat_id, rule_id, job_key) do update \
                         set generation = rule_timers.generation + 1, \
                             rule_revision = excluded.rule_revision, \
                             due_at = excluded.due_at, \
                             payload_json = excluded.payload_json, \
                             status = 'pending', updated_at = now()",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(job_key)
                    .bind(req.revision_id)
                    .bind(due_at)
                    .bind(payload)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                }
                RuleAction::Cancel { job_key } => {
                    sqlx::query(
                        "update public.rule_timers \
                         set status = 'cancelled', generation = generation + 1, updated_at = now() \
                         where bot_id = $1 and chat_id = $2 and rule_id = $3 and job_key = $4",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(job_key)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                }
                external if external.is_external() => {
                    let idem = serde_json::to_string(&(req.event_id, req.rule_id, idx))
                        .map_err(sys_err)?;
                    let payload = serde_json::to_value(external).map_err(sys_err)?;
                    let id: Option<i64> = sqlx::query_scalar(
                        "insert into public.rule_outbox \
                         (bot_id, chat_id, rule_id, revision_id, event_id, action_index, idempotency_key, \
                          effect_kind, payload_json, timer_job_key, timer_generation, next_attempt_at) \
                         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
                         on conflict (bot_id, chat_id, idempotency_key) do nothing \
                         returning id",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(req.revision_id)
                    .bind(req.event_id)
                    .bind(idx as i32)
                    .bind(idem)
                    .bind(external.required_grant().as_str())
                    .bind(payload)
                    .bind(req.timer_job_key)
                    .bind(req.timer_generation)
                    .bind(req.now)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                    if let Some(id) = id {
                        outbox_ids.push(id);
                    }
                }
                _ => {}
            }
        }

        sqlx::query(
            "insert into public.rule_event_dedup (bot_id, chat_id, event_id, rule_id, revision_id, outcome) \
             values ($1, $2, $3, $4, $5, 'committed')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.rule_id)
        .bind(req.revision_id)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;

        if req.is_stop {
            sqlx::query(
                "update public.rule_event_progress \
                 set stopped_by_rule_id = $4, status = 'completed', updated_at = now() \
                 where bot_id = $1 and chat_id = $2 and event_id = $3",
            )
            .bind(bot_id)
            .bind(chat_id)
            .bind(req.event_id)
            .bind(req.rule_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;
        }

        if !req.policy.authorized() {
            return Ok(CommitOutcome::Rejected(
                PlanRejection::DisabledOrUnconfirmed,
            ));
        }
        tx.commit().await.map_err(sys_err)?;
        Ok(CommitOutcome::Committed { outbox_ids })
    }

    async fn mark_event_completed(
        &self,
        bot_id: i64,
        chat_id: i64,
        event_id: &str,
        revision_id: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "insert into public.rule_event_progress (bot_id, chat_id, event_id, revision_id, status) \
             values ($1, $2, $3, $4, 'completed') \
             on conflict (bot_id, chat_id, event_id) do update \
             set status = 'completed', updated_at = now()",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(event_id)
        .bind(revision_id)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(())
    }

    async fn timer_is_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        job_key: &str,
        generation: i64,
    ) -> Result<bool, StoreError> {
        let ok: Option<(i32,)> = sqlx::query_as(
            "select 1 from public.rule_timers \
             where bot_id = $1 and chat_id = $2 and rule_id = $3 and job_key = $4 \
               and generation = $5 and status in ('pending','fired')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(rule_id)
        .bind(job_key)
        .bind(generation)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(ok.is_some())
    }

    async fn cancel_timers_for_rule(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
    ) -> Result<u64, StoreError> {
        let res = sqlx::query(
            "update public.rule_timers \
             set status = 'cancelled', generation = generation + 1, updated_at = now() \
             where bot_id = $1 and chat_id = $2 and rule_id = $3 and status in ('pending','fired')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(rule_id)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(res.rows_affected())
    }

    async fn due_timers(
        &self,
        bot: i64,
        chat: i64,
        now: i64,
        limit: i64,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        let rows: Vec<(i64, i64, String, String, i64, i64, i64, Value)> = sqlx::query_as(
            "select bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_json \
             from public.rule_timers \
             where bot_id=$1 and chat_id=$2 and status = 'pending' and due_at <= $3 \
             order by due_at, job_key limit $4 for update skip locked",
        )
        .bind(bot).bind(chat).bind(now)
        .bind(limit.clamp(1,1024))
        .fetch_all(&mut *tx)
        .await
        .map_err(sys_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for (bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload) in rows
        {
            // The generation CAS happens atomically with the effect in commit_plan.
            out.push(DueTimer {
                bot_id,
                chat_id,
                rule_id,
                job_key,
                generation,
                rule_revision,
                due_at,
                payload,
            });
        }
        tx.commit().await.map_err(sys_err)?;
        Ok(out)
    }

    async fn pending_outbox(&self, now: i64, limit: i64) -> Result<Vec<OutboxRow>, StoreError> {
        let rows: Vec<(i64, i64, i64, String, i64, String, i32, String, Value, Option<String>, Option<i64>, i32, String)> =
            sqlx::query_as(
                "select id, bot_id, chat_id, rule_id, revision_id, event_id, action_index, \
                        idempotency_key, payload_json, timer_job_key, timer_generation, attempts, status \
                 from public.rule_outbox \
                 where status in ('pending', 'retry_wait') and next_attempt_at <= $1 \
                 order by next_attempt_at, id limit $2",
            )
            .bind(now)
            .bind(limit.clamp(1,1024))
            .fetch_all(&self.pool)
            .await
            .map_err(sys_err)?;
        // A corrupt/schema-evolved payload quarantines its own row instead
        // of aborting the whole drain (head-of-line poison).
        let mut out = Vec::with_capacity(rows.len());
        for (
            id,
            bot_id,
            chat_id,
            rule_id,
            revision_id,
            event_id,
            action_index,
            idempotency_key,
            payload,
            timer_job_key,
            timer_generation,
            attempts,
            status,
        ) in rows
        {
            match serde_json::from_value::<RuleAction>(payload) {
                Ok(action) => out.push(OutboxRow {
                    id,
                    bot_id,
                    chat_id,
                    rule_id,
                    revision_id,
                    event_id,
                    action_index,
                    idempotency_key,
                    action,
                    timer_job_key,
                    timer_generation,
                    attempts,
                    status,
                }),
                Err(_) => {
                    tracing::warn!("rule outbox payload undecodable; quarantined");
                    let _ = sqlx::query(
                        "update public.rule_outbox set status='unknown',last_error_kind='payload_decode' \
                         where id=$1 and status in ('pending','retry_wait')",
                    )
                    .bind(id)
                    .execute(&self.pool)
                    .await;
                }
            }
        }
        Ok(out)
    }

    async fn update_outbox_status(
        &self,
        id: i64,
        status: &str,
        next_attempt_at: i64,
        error_kind: Option<&str>,
        fence: i32,
    ) -> Result<(), StoreError> {
        let res=sqlx::query("update public.rule_outbox set status=$1,next_attempt_at=$2,last_error_kind=$3 where id=$4 and attempts=$5 and status='unknown' and last_error_kind='attempt_started'").bind(status).bind(next_attempt_at).bind(error_kind).bind(id).bind(fence).execute(&self.pool).await.map_err(sys_err)?;
        if res.rows_affected() != 1 {
            return Err(StoreError::Conflict);
        }
        Ok(())
    }

    async fn reward_balance(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
    ) -> Result<i64, StoreError> {
        let sum: i64 = sqlx::query_scalar(
            "select coalesce(sum(delta), 0)::bigint from public.rule_rewards \
             where bot_id = $1 and chat_id = $2 and user_id = $3",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .fetch_one(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(sum)
    }

    async fn apply_reaction(
        &self,
        bot_id: i64,
        chat_id: i64,
        message_id: i64,
        user_id: &str,
        liked: bool,
        event_id: &str,
    ) -> Result<i64, StoreError> {
        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(chat_id.to_string())
            .bind(bot_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;
        let fresh=sqlx::query("insert into public.rule_reaction_events(bot_id,chat_id,event_id) values($1,$2,$3) on conflict do nothing").bind(bot_id).bind(chat_id).bind(event_id).execute(&mut *tx).await.map_err(sys_err)?;
        if fresh.rows_affected() > 0 {
            if liked {
                sqlx::query(
                    "insert into public.rule_message_likes (bot_id, chat_id, message_id, user_id) \
                 values ($1, $2, $3, $4) on conflict do nothing",
                )
                .bind(bot_id)
                .bind(chat_id)
                .bind(message_id)
                .bind(user_id)
                .execute(&mut *tx)
                .await
                .map_err(sys_err)?;
            } else {
                sqlx::query(
                    "delete from public.rule_message_likes \
                 where bot_id = $1 and chat_id = $2 and message_id = $3 and user_id = $4",
                )
                .bind(bot_id)
                .bind(chat_id)
                .bind(message_id)
                .bind(user_id)
                .execute(&mut *tx)
                .await
                .map_err(sys_err)?;
            }
        }
        let count: i64 = sqlx::query_scalar(
            "select count(*)::bigint from public.rule_message_likes \
             where bot_id = $1 and chat_id = $2 and message_id = $3",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(message_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(sys_err)?;
        tx.commit().await.map_err(sys_err)?;
        Ok(count)
    }

    async fn record_flood_message(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        message_id: i64,
        occurred_at: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "insert into public.rule_flood_events (bot_id, chat_id, user_id, message_id, occurred_at) \
             values ($1, $2, $3, $4, $5) on conflict (bot_id, chat_id, message_id) do nothing",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .bind(message_id)
        .bind(occurred_at)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        // Retention uses this scope only: another bot/chat has its own event clock.
        sqlx::query("delete from public.rule_flood_events where bot_id=$1 and chat_id=$2 and occurred_at <= $3")
            .bind(bot_id)
            .bind(chat_id)
            .bind(occurred_at.saturating_sub(172_800))
            .execute(&self.pool)
            .await
            .map_err(sys_err)?;
        Ok(())
    }

    async fn flood_count_24h(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        now: i64,
    ) -> Result<i64, StoreError> {
        let lower = now.saturating_sub(86_400);
        let count: i64 = sqlx::query_scalar(
            "select count(*)::bigint from public.rule_flood_events \
             where bot_id = $1 and chat_id = $2 and user_id = $3 \
               and occurred_at > $4 and occurred_at <= $5",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .bind(lower)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(count)
    }

    async fn save_revision_if_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        expected_active: Option<(i64, bool)>,
        revision_id: i64,
        content_hash: &str,
        snapshot_json: &Value,
        pin: bool,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        // Row locks cannot fence an absent state key. Serialize only the short
        // write phase for this scope; no transaction spans evaluation or IO.
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(chat_id.to_string())
            .bind(bot_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;
        let current: Option<(i64,bool)> = sqlx::query_as(
            "select revision_id,is_pinned from public.rule_revisions where bot_id=$1 and chat_id=$2 and is_active order by revision_id desc limit 1",
        ).bind(bot_id).bind(chat_id).fetch_optional(&mut *tx).await.map_err(sys_err)?;
        if current != expected_active || current.is_some_and(|(id, _)| revision_id <= id) {
            tx.rollback().await.map_err(sys_err)?;
            return Err(StoreError::Conflict);
        }
        sqlx::query("update public.rule_timers set status='cancelled',generation=generation+1 where bot_id=$1 and chat_id=$2 and status in ('pending','fired') and rule_revision<>$3").bind(bot_id).bind(chat_id).bind(revision_id).execute(&mut *tx).await.map_err(sys_err)?;
        sqlx::query("update public.rule_scope_state set value_json=null,version=version+1 where bot_id=$1 and chat_id=$2 and rule_id='game' and state_key like 'pending/%'").bind(bot_id).bind(chat_id).execute(&mut *tx).await.map_err(sys_err)?;
        sqlx::query(
            "update public.rule_revisions set is_active = false where bot_id = $1 and chat_id = $2",
        )
        .bind(bot_id)
        .bind(chat_id)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;
        sqlx::query(
            "insert into public.rule_revisions \
             (bot_id, chat_id, revision_id, content_hash, snapshot_json, is_pinned, is_active) \
             values ($1, $2, $3, $4, $5, $6, true)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(revision_id)
        .bind(content_hash)
        .bind(snapshot_json)
        .bind(pin)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;
        tx.commit().await.map_err(sys_err)?;
        Ok(())
    }

    async fn load_active_revision(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Option<StoredRevision>, StoreError> {
        let row: Option<(i64, String, Value, bool, bool)> = sqlx::query_as(
            "select revision_id, content_hash, snapshot_json, is_pinned, is_active \
             from public.rule_revisions \
             where bot_id = $1 and chat_id = $2 and is_active \
             order by revision_id desc limit 1",
        )
        .bind(bot_id)
        .bind(chat_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(row.map(
            |(revision_id, content_hash, snapshot_json, is_pinned, is_active)| StoredRevision {
                revision_id,
                content_hash,
                snapshot_json,
                is_pinned,
                is_active,
            },
        ))
    }

    async fn append_audit(
        &self,
        bot_id: i64,
        chat_id: i64,
        entry: &AuditEntry,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "insert into public.rule_audit_log \
             (bot_id, chat_id, event_id, rule_id, revision_id, outcome, reason, trace_json, fuel_used, duration_us) \
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(&entry.event_id)
        .bind(&entry.rule_id)
        .bind(entry.revision_id)
        .bind(&entry.outcome)
        .bind(&entry.reason)
        .bind(&entry.trace_json)
        .bind(entry.fuel_used)
        .bind(entry.duration_us)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(())
    }
}

// ============================================================================
// SQLite implementation (real SQL transactional store for local tests)
// ============================================================================

#[derive(Clone)]
pub struct SqliteRuleStore {
    #[cfg(test)]
    pub(super) pause_read: Option<std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    #[cfg(test)]
    pub(super) fail_rule_commits: Option<(String, std::sync::Arc<std::sync::atomic::AtomicU32>)>,
    pool: SqlitePool,
    layout: super::embedded_schema::Layout,
}

impl SqliteRuleStore {
    /// Run a whole directory (including TS and presets) in a private database.
    /// There is deliberately no production store or transport argument.
    pub async fn simulate(
        router: &super::loader::ScopeRuleRouter,
        events: &[super::plan::NormalizedEvent],
        initial: &[StateSeed],
    ) -> anyhow::Result<Value> {
        let db = Self::in_memory().await?;
        let policy = router.policy();
        let (bot, chat) = (policy.bot_id, policy.chat_id);
        anyhow::ensure!(
            events.len() <= 1024 && initial.len() <= 4096,
            "simulation input limit"
        );
        router.reload(&db).await?;
        for seed in initial {
            let value = serde_json::to_string(&seed.value)?;
            anyhow::ensure!(
                seed.key.len() <= 256 && value.len() <= 65536,
                "state seed limit"
            );
            sqlx::query("insert into rule_scope_state(bot_id,chat_id,rule_id,state_key,value_json,version) values(?,?,?,?,?,1)")
                .bind(bot).bind(chat).bind(&seed.rule_id).bind(&seed.key).bind(value).execute(&db.pool).await?;
        }
        let mut results = Vec::new();
        for (i, event) in events.iter().enumerate() {
            anyhow::ensure!(
                (bot, chat) == (event.bot_id, event.chat_id),
                "event outside binding"
            );
            let mut input = event.clone();
            input.origin = "dry_run".into();
            // Deliberate testing of the same sample is not redelivery.
            input.event_id = format!("preview:{i}");
            router.dispatch_event(&db, input.clone()).await?;
            let audit = db.list_audit(bot, chat, &input.event_id).await?;
            let planned:Vec<String>=sqlx::query_scalar("select payload_json from rule_outbox where bot_id=? and chat_id=? and event_id=? order by id limit 1024")
                .bind(bot).bind(chat).bind(&input.event_id).fetch_all(&db.pool).await?;
            let effects = planned
                .iter()
                .map(|s| serde_json::from_str::<RuleAction>(s).map(|a| a.to_compact_json()))
                .collect::<Result<Vec<_>, _>>()?;
            results.push(
                serde_json::json!({"event":event.event_id,"audit":audit,"planned_effects":effects}),
            );
        }
        let rows:Vec<(String,String,Option<Value>)>=sqlx::query_as("select rule_id,state_key,value_json from rule_scope_state where bot_id=? and chat_id=? order by rule_id,state_key")
            .bind(bot).bind(chat).fetch_all(&db.pool).await?;
        let diff: Vec<_> = rows
            .into_iter()
            .filter(|(r, k, v)| {
                !initial
                    .iter()
                    .any(|s| s.rule_id == *r && s.key == *k && Some(&s.value) == v.as_ref())
            })
            .collect();
        Ok(serde_json::json!({
            "from":events.iter().map(|e|e.occurred_at).min(),"to":events.iter().map(|e|e.occurred_at).max(),
            "missing":["unobserved updates","state not included in seed","prior statistics","timer worker","delivery"],
            "results":results,"state_diff":diff,"rewards":db.reward_rows(bot,chat).await?
        }))
    }

    pub async fn in_memory() -> Result<Self, StoreError> {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .map_err(sys_err)?;
        let layout = Self::initialize(&pool).await?;
        let store = Self {
            pool,
            layout,
            #[cfg(test)]
            pause_read: None,
            #[cfg(test)]
            fail_rule_commits: None,
        };
        Ok(store)
    }

    pub async fn open(url: &str) -> Result<Self, StoreError> {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await
            .map_err(sys_err)?;
        let layout = Self::initialize(&pool).await?;
        let store = Self {
            pool,
            layout,
            #[cfg(test)]
            pause_read: None,
            #[cfg(test)]
            fail_rule_commits: None,
        };
        Ok(store)
    }

    async fn initialize(pool: &SqlitePool) -> Result<super::embedded_schema::Layout, StoreError> {
        use super::embedded_schema::{Layout, TABLE_CLOCKS};
        use sqlx::Row;
        let mut tx = pool.begin().await.map_err(sys_err)?;
        let (mut tables, mut clocks) = (0, 0);
        for (table, expected) in TABLE_CLOCKS {
            let rows = sqlx::query(*table)
                .fetch_all(&mut *tx)
                .await
                .map_err(sys_err)?;
            if !rows.is_empty() {
                tables += 1;
            }
            for row in rows {
                let name: String = row.try_get(1).map_err(sys_err)?;
                if expected.contains(&name.as_str()) {
                    let ty: String = row.try_get(2).map_err(sys_err)?;
                    let required: i64 = row.try_get(3).map_err(sys_err)?;
                    if !ty.eq_ignore_ascii_case("TEXT") || required != 1 {
                        return Err(StoreError::System(
                            "invalid rules clock column shape".into(),
                        ));
                    }
                    clocks += 1;
                }
            }
        }
        let layout = Layout::classify(tables, clocks)?;
        for s in include_str!("embedded.sql")
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sqlx::query(s).execute(&mut *tx).await.map_err(sys_err)?;
        }
        tx.commit().await.map_err(sys_err)?;
        Ok(layout.after_migrate())
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        if Self::initialize(&self.pool).await? != self.layout {
            return Err(StoreError::System(
                "rules clock layout changed; reopen store".into(),
            ));
        }
        Ok(())
    }

    pub async fn list_audit(
        &self,
        bot_id: i64,
        chat_id: i64,
        event_id: &str,
    ) -> Result<Vec<AuditEntry>, StoreError> {
        sqlx::query_as(
                "select event_id, rule_id, revision_id, outcome, reason, trace_json, fuel_used, duration_us \
                 from rule_audit_log where bot_id = ? and chat_id = ? and event_id = ? order by id limit 1024",
            )
            .bind(bot_id)
            .bind(chat_id)
            .bind(event_id)
            .fetch_all(&self.pool)
            .await
            .map_err(sys_err)
    }

    pub async fn reward_rows(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Vec<(String, i64, String, Option<i64>)>, StoreError> {
        sqlx::query_as(
            "select user_id, delta, business_key, compensates_id from rule_rewards \
             where bot_id = ? and chat_id = ? order by id",
        )
        .bind(bot_id)
        .bind(chat_id)
        .fetch_all(&self.pool)
        .await
        .map_err(sys_err)
    }

    pub async fn list_revisions(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Vec<StoredRevision>, StoreError> {
        let rows: Vec<(i64, String, String, i64, i64)> = sqlx::query_as(
            "select revision_id, content_hash, snapshot_json, is_pinned, is_active \
             from rule_revisions where bot_id = ? and chat_id = ? order by revision_id",
        )
        .bind(bot_id)
        .bind(chat_id)
        .fetch_all(&self.pool)
        .await
        .map_err(sys_err)?;
        rows.into_iter()
            .map(|(revision_id, content_hash, snap, pin, active)| {
                Ok(StoredRevision {
                    revision_id,
                    content_hash,
                    snapshot_json: serde_json::from_str(&snap).map_err(sys_err)?,
                    is_pinned: pin != 0,
                    is_active: active != 0,
                })
            })
            .collect()
    }
}

#[async_trait]
impl RuleStore for SqliteRuleStore {
    async fn revision_info(
        &self,
        bot: i64,
        chat: i64,
        limit: i64,
    ) -> Result<Vec<RevisionInfo>, StoreError> {
        sqlx::query_as("select revision_id,content_hash,is_active,is_pinned from rule_revisions where bot_id=? and chat_id=? order by revision_id desc limit ?")
            .bind(bot).bind(chat).bind(limit.clamp(1,1024)).fetch_all(&self.pool).await.map_err(sys_err)
    }

    async fn diagnostics(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
    ) -> Result<(Vec<AuditEntry>, Vec<DeliveryInfo>), StoreError> {
        let audit = self.list_audit(bot, chat, event).await?;
        let delivery=sqlx::query_as("select rule_id,revision_id,action_index,effect_kind,status,attempts,last_error_kind from rule_outbox where bot_id=? and chat_id=? and event_id=? order by id limit 1024")
            .bind(bot).bind(chat).bind(event).fetch_all(&self.pool).await.map_err(sys_err)?;
        Ok((audit, delivery))
    }
    async fn pin_event(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
        revision: i64,
    ) -> Result<(i64, bool), StoreError> {
        let (revision,status):(i64,String)=sqlx::query_as("insert into rule_event_progress(bot_id,chat_id,event_id,revision_id,status) values(?,?,?,?,'running') on conflict(bot_id,chat_id,event_id) do update set event_id=excluded.event_id returning revision_id,status").bind(bot).bind(chat).bind(event).bind(revision).fetch_one(&self.pool).await.map_err(sys_err)?;
        Ok((revision, status == "completed"))
    }
    async fn revision(
        &self,
        bot: i64,
        chat: i64,
        revision: i64,
    ) -> Result<(String, Value), StoreError> {
        let (hash,json):(String,String)=sqlx::query_as("select content_hash,cast(snapshot_json as text) from rule_revisions where bot_id=? and chat_id=? and revision_id=?").bind(bot).bind(chat).bind(revision).fetch_one(&self.pool).await.map_err(sys_err)?;
        Ok((hash, serde_json::from_str(&json).map_err(sys_err)?))
    }
    async fn claim_send(&self, row: &OutboxRow, now: i64) -> Result<bool, StoreError> {
        // Pre-mark unknown: a crash/cancellation after this CAS can never cause a blind resend.
        let res=sqlx::query("update rule_outbox set status='unknown',attempts=attempts+1,last_error_kind='attempt_started' where id=? and attempts=? and next_attempt_at<=? and bot_id=? and chat_id=? and status in ('pending','retry_wait')").bind(row.id).bind(row.attempts).bind(now).bind(row.bot_id).bind(row.chat_id).execute(&self.pool).await.map_err(sys_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn read_state(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        key: &str,
    ) -> Result<VersionedValue, StoreError> {
        #[cfg(test)]
        if let Some(pause) = &self.pause_read {
            pause.0.notify_one();
            pause.1.notified().await;
        }
        let row: Option<(Option<String>, i64)> = sqlx::query_as(
            "select value_json, version from rule_scope_state \
             where bot_id = ? and chat_id = ? and rule_id = ? and state_key = ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(rule_id)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(match row {
            Some((Some(v), version)) => VersionedValue {
                key: key.to_owned(),
                value: Some(serde_json::from_str(&v).map_err(sys_err)?),
                version,
            },
            Some((None, version)) => VersionedValue {
                key: key.to_owned(),
                value: None,
                version,
            },
            None => VersionedValue {
                key: key.to_owned(),
                value: None,
                version: 0,
            },
        })
    }

    async fn commit_plan(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError> {
        #[cfg(test)]
        if let Some((rule, remaining)) = &self.fail_rule_commits
            && req.rule_id == rule
            && remaining
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok()
        {
            return Err(StoreError::Conflict);
        }
        let bot_id = req.policy.bot_id;
        let chat_id = req.policy.chat_id;

        if let Err(rejection) = req.validate() {
            return Ok(CommitOutcome::Rejected(rejection));
        }

        let mut tx = self.pool.begin().await.map_err(sys_err)?;

        sqlx::query(
            "insert or ignore into rule_event_progress (bot_id, chat_id, event_id, revision_id, status) \
             values (?, ?, ?, ?, 'running')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.revision_id)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;

        let already: Option<(i32,)> = sqlx::query_as(
            "select 1 from rule_event_dedup \
             where bot_id = ? and chat_id = ? and event_id = ? and rule_id = ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.rule_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sys_err)?;
        if already.is_some() {
            tx.rollback().await.map_err(sys_err)?;
            return Ok(CommitOutcome::Duplicate);
        }

        let stopped_by: Option<Option<String>> = sqlx::query_scalar(
            "select stopped_by_rule_id from rule_event_progress \
             where bot_id = ? and chat_id = ? and event_id = ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sys_err)?;
        if let Some(Some(rule)) = stopped_by {
            tx.rollback().await.map_err(sys_err)?;
            return Ok(CommitOutcome::SkippedAfterStop { stopped_by: rule });
        }

        let progress:(i64,String)=sqlx::query_as("select revision_id,status from rule_event_progress where bot_id=? and chat_id=? and event_id=?").bind(bot_id).bind(chat_id).bind(req.event_id).fetch_one(&mut *tx).await.map_err(sys_err)?;
        if progress.0 != req.revision_id || progress.1 == "completed" {
            return Ok(CommitOutcome::Duplicate);
        }
        if req.plan.iter().any(|a| {
            matches!(
                a,
                RuleAction::Schedule { .. }
                    | RuleAction::Cancel { .. }
                    | RuleAction::Mute { .. }
                    | RuleAction::Delete { .. }
            )
        }) {
            let active: Option<i64> = sqlx::query_scalar(
                "select revision_id from rule_revisions where bot_id=? and chat_id=? and is_active",
            )
            .bind(bot_id)
            .bind(chat_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sys_err)?;
            if active.is_some_and(|rev| rev != req.revision_id) {
                return Ok(CommitOutcome::Rejected(PlanRejection::InvalidAction(
                    "stale sanction".into(),
                )));
            }
        }
        if let (Some(key), Some(generation)) = (req.timer_job_key, req.timer_generation) {
            let fired=sqlx::query("update rule_timers set status='fired' where bot_id=? and chat_id=? and rule_id=? and job_key=? and generation=? and rule_revision=? and status='pending' and due_at<=?").bind(bot_id).bind(chat_id).bind(req.rule_id).bind(key).bind(generation).bind(req.revision_id).bind(req.now).execute(&mut *tx).await.map_err(sys_err)?;
            if fired.rows_affected() != 1 {
                return Ok(CommitOutcome::Duplicate);
            }
        }
        for (key, expected_ver) in req.read_set {
            let current_ver: Option<i64> = sqlx::query_scalar(
                "select version from rule_scope_state \
                 where bot_id = ? and chat_id = ? and rule_id = ? and state_key = ?",
            )
            .bind(bot_id)
            .bind(chat_id)
            .bind(req.rule_id)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sys_err)?;
            if current_ver.unwrap_or(0) != *expected_ver {
                tx.rollback().await.map_err(sys_err)?;
                return Err(StoreError::Conflict);
            }
        }

        let mut outbox_ids = Vec::new();
        for (idx, action) in req.plan.iter().enumerate() {
            match action {
                RuleAction::ClaimFirst {
                    user_id,
                    message_id,
                } => {
                    let claimed=sqlx::query("insert into rule_first_text_claims(bot_id,chat_id,user_id,message_id,claimed_at) values(?,?,?,?,?) on conflict do nothing").bind(bot_id).bind(chat_id).bind(user_id).bind(message_id).bind(req.now).execute(&mut *tx).await.map_err(sys_err)?;
                    if claimed.rows_affected() == 0 {
                        return Ok(CommitOutcome::Duplicate);
                    }
                }
                RuleAction::StatePut { key, value } => {
                    let v = serde_json::to_string(value).map_err(sys_err)?;
                    sqlx::query(self.layout.queries().state_put)
                        .bind(bot_id)
                        .bind(chat_id)
                        .bind(req.rule_id)
                        .bind(key)
                        .bind(v)
                        .execute(&mut *tx)
                        .await
                        .map_err(sys_err)?;
                }
                RuleAction::Points {
                    user_id,
                    delta,
                    business_key,
                    reason,
                } => {
                    sqlx::query(
                        "insert or ignore into rule_rewards \
                         (bot_id, chat_id, rule_id, user_id, delta, business_key, reason) \
                         values (?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(user_id)
                    .bind(*delta)
                    .bind(business_key)
                    .bind(reason)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                }
                RuleAction::PointsCompensate {
                    original_business_key,
                    reason,
                } => {
                    let orig: Option<(i64, String, i64, String)> = sqlx::query_as(
                        "select id, user_id, delta, rule_id from rule_rewards \
                         where bot_id = ? and chat_id = ? and business_key = ?",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(original_business_key)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                    if let Some((orig_id, user_id, delta, rule_id)) = orig {
                        let comp_key = format!("compensate:{original_business_key}");
                        sqlx::query(
                            "insert or ignore into rule_rewards \
                             (bot_id, chat_id, rule_id, user_id, delta, business_key, reason, compensates_id) \
                             values (?, ?, ?, ?, ?, ?, ?, ?)",
                        )
                        .bind(bot_id)
                        .bind(chat_id)
                        .bind(rule_id)
                        .bind(user_id)
                        .bind(-delta)
                        .bind(comp_key)
                        .bind(reason)
                        .bind(orig_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(sys_err)?;
                    }
                }
                RuleAction::Schedule {
                    job_key,
                    after_seconds,
                    payload,
                } => {
                    let due_at = req.now.saturating_add(*after_seconds);
                    let p = serde_json::to_string(payload).map_err(sys_err)?;
                    sqlx::query(self.layout.queries().timer_schedule)
                        .bind(bot_id)
                        .bind(chat_id)
                        .bind(req.rule_id)
                        .bind(job_key)
                        .bind(req.revision_id)
                        .bind(due_at)
                        .bind(p)
                        .execute(&mut *tx)
                        .await
                        .map_err(sys_err)?;
                }
                RuleAction::Cancel { job_key } => {
                    sqlx::query(self.layout.queries().timer_cancel)
                        .bind(bot_id)
                        .bind(chat_id)
                        .bind(req.rule_id)
                        .bind(job_key)
                        .execute(&mut *tx)
                        .await
                        .map_err(sys_err)?;
                }
                external if external.is_external() => {
                    let idem = serde_json::to_string(&(req.event_id, req.rule_id, idx))
                        .map_err(sys_err)?;
                    let p = serde_json::to_string(external).map_err(sys_err)?;
                    let res = sqlx::query(
                        "insert or ignore into rule_outbox \
                         (bot_id, chat_id, rule_id, revision_id, event_id, action_index, idempotency_key, \
                          effect_kind, payload_json, timer_job_key, timer_generation, next_attempt_at) \
                         values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .bind(req.rule_id)
                    .bind(req.revision_id)
                    .bind(req.event_id)
                    .bind(idx as i32)
                    .bind(idem)
                    .bind(external.required_grant().as_str())
                    .bind(p)
                    .bind(req.timer_job_key)
                    .bind(req.timer_generation)
                    .bind(req.now)
                    .execute(&mut *tx)
                    .await
                    .map_err(sys_err)?;
                    if res.rows_affected() > 0 {
                        outbox_ids.push(res.last_insert_rowid());
                    }
                }
                _ => {}
            }
        }

        sqlx::query(
            "insert into rule_event_dedup (bot_id, chat_id, event_id, rule_id, revision_id, outcome) \
             values (?, ?, ?, ?, ?, 'committed')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(req.event_id)
        .bind(req.rule_id)
        .bind(req.revision_id)
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;

        if req.is_stop {
            sqlx::query(self.layout.queries().stop_event)
                .bind(req.rule_id)
                .bind(bot_id)
                .bind(chat_id)
                .bind(req.event_id)
                .execute(&mut *tx)
                .await
                .map_err(sys_err)?;
        }

        if !req.policy.authorized() {
            return Ok(CommitOutcome::Rejected(
                PlanRejection::DisabledOrUnconfirmed,
            ));
        }
        tx.commit().await.map_err(sys_err)?;
        Ok(CommitOutcome::Committed { outbox_ids })
    }

    async fn mark_event_completed(
        &self,
        bot_id: i64,
        chat_id: i64,
        event_id: &str,
        revision_id: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(self.layout.queries().complete_event)
            .bind(bot_id)
            .bind(chat_id)
            .bind(event_id)
            .bind(revision_id)
            .execute(&self.pool)
            .await
            .map_err(sys_err)?;
        Ok(())
    }

    async fn timer_is_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        job_key: &str,
        generation: i64,
    ) -> Result<bool, StoreError> {
        let ok: Option<(i32,)> = sqlx::query_as(
            "select 1 from rule_timers \
             where bot_id = ? and chat_id = ? and rule_id = ? and job_key = ? \
               and generation = ? and status in ('pending','fired')",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(rule_id)
        .bind(job_key)
        .bind(generation)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(ok.is_some())
    }

    async fn cancel_timers_for_rule(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
    ) -> Result<u64, StoreError> {
        let res = sqlx::query(self.layout.queries().cancel_rule_timers)
            .bind(bot_id)
            .bind(chat_id)
            .bind(rule_id)
            .execute(&self.pool)
            .await
            .map_err(sys_err)?;
        Ok(res.rows_affected())
    }

    async fn due_timers(
        &self,
        bot: i64,
        chat: i64,
        now: i64,
        limit: i64,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        let rows: Vec<(i64, i64, String, String, i64, i64, i64, String)> = sqlx::query_as(
            "select bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_json \
             from rule_timers where bot_id=? and chat_id=? and status = 'pending' and due_at <= ? order by due_at, job_key limit ?",
        )
        .bind(bot).bind(chat).bind(now)
        .bind(limit.clamp(1,1024))
        .fetch_all(&mut *tx)
        .await
        .map_err(sys_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for (bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_s) in
            rows
        {
            // The generation CAS happens atomically with the effect in commit_plan.
            out.push(DueTimer {
                bot_id,
                chat_id,
                rule_id,
                job_key,
                generation,
                rule_revision,
                due_at,
                payload: serde_json::from_str(&payload_s).map_err(sys_err)?,
            });
        }
        tx.commit().await.map_err(sys_err)?;
        Ok(out)
    }

    async fn pending_outbox(&self, now: i64, limit: i64) -> Result<Vec<OutboxRow>, StoreError> {
        let rows: Vec<(i64, i64, i64, String, i64, String, i32, String, String, Option<String>, Option<i64>, i32, String)> =
            sqlx::query_as(
                "select id, bot_id, chat_id, rule_id, revision_id, event_id, action_index, \
                        idempotency_key, payload_json, timer_job_key, timer_generation, attempts, status \
                 from rule_outbox where status in ('pending','retry_wait') and next_attempt_at <= ? \
                 order by next_attempt_at, id limit ?",
            )
            .bind(now)
            .bind(limit.clamp(1,1024))
            .fetch_all(&self.pool)
            .await
            .map_err(sys_err)?;
        // A corrupt/schema-evolved payload quarantines its own row instead
        // of aborting the whole drain (head-of-line poison).
        let mut out = Vec::with_capacity(rows.len());
        for (
            id,
            bot_id,
            chat_id,
            rule_id,
            revision_id,
            event_id,
            action_index,
            idempotency_key,
            p,
            timer_job_key,
            timer_generation,
            attempts,
            status,
        ) in rows
        {
            match serde_json::from_str::<RuleAction>(&p) {
                Ok(action) => out.push(OutboxRow {
                    id,
                    bot_id,
                    chat_id,
                    rule_id,
                    revision_id,
                    event_id,
                    action_index,
                    idempotency_key,
                    action,
                    timer_job_key,
                    timer_generation,
                    attempts,
                    status,
                }),
                Err(_) => {
                    tracing::warn!("rule outbox payload undecodable; quarantined");
                    let _ = sqlx::query(
                        "update rule_outbox set status='unknown',last_error_kind='payload_decode' \
                         where id=? and status in ('pending','retry_wait')",
                    )
                    .bind(id)
                    .execute(&self.pool)
                    .await;
                }
            }
        }
        Ok(out)
    }

    async fn update_outbox_status(
        &self,
        id: i64,
        status: &str,
        next_attempt_at: i64,
        error_kind: Option<&str>,
        fence: i32,
    ) -> Result<(), StoreError> {
        let res=sqlx::query("update rule_outbox set status=?,next_attempt_at=?,last_error_kind=? where id=? and attempts=? and status='unknown' and last_error_kind='attempt_started'").bind(status).bind(next_attempt_at).bind(error_kind).bind(id).bind(fence).execute(&self.pool).await.map_err(sys_err)?;
        if res.rows_affected() != 1 {
            return Err(StoreError::Conflict);
        }
        Ok(())
    }

    async fn reward_balance(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
    ) -> Result<i64, StoreError> {
        let sum: i64 = sqlx::query_scalar(
            "select coalesce(sum(delta), 0) from rule_rewards \
             where bot_id = ? and chat_id = ? and user_id = ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .fetch_one(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(sum)
    }

    async fn apply_reaction(
        &self,
        bot_id: i64,
        chat_id: i64,
        message_id: i64,
        user_id: &str,
        liked: bool,
        event_id: &str,
    ) -> Result<i64, StoreError> {
        let mut tx = self.pool.begin().await.map_err(sys_err)?;
        let fresh=sqlx::query("insert into rule_reaction_events(bot_id,chat_id,event_id) values(?,?,?) on conflict do nothing").bind(bot_id).bind(chat_id).bind(event_id).execute(&mut *tx).await.map_err(sys_err)?;
        if fresh.rows_affected() > 0 {
            if liked {
                sqlx::query(
                "insert or ignore into rule_message_likes (bot_id, chat_id, message_id, user_id) \
                 values (?, ?, ?, ?)",
            )
            .bind(bot_id)
            .bind(chat_id)
            .bind(message_id)
            .bind(user_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;
            } else {
                sqlx::query(
                    "delete from rule_message_likes \
                 where bot_id = ? and chat_id = ? and message_id = ? and user_id = ?",
                )
                .bind(bot_id)
                .bind(chat_id)
                .bind(message_id)
                .bind(user_id)
                .execute(&mut *tx)
                .await
                .map_err(sys_err)?;
            }
        }
        let count: i64 = sqlx::query_scalar(
            "select count(*) from rule_message_likes where bot_id = ? and chat_id = ? and message_id = ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(message_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(sys_err)?;
        tx.commit().await.map_err(sys_err)?;
        Ok(count)
    }

    async fn record_flood_message(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        message_id: i64,
        occurred_at: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "insert or ignore into rule_flood_events (bot_id, chat_id, user_id, message_id, occurred_at) \
             values (?, ?, ?, ?, ?)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .bind(message_id)
        .bind(occurred_at)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        // Retention uses this scope only: another bot/chat has its own event clock.
        sqlx::query(
            "delete from rule_flood_events where bot_id=? and chat_id=? and occurred_at <= ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(occurred_at.saturating_sub(172_800))
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(())
    }

    async fn flood_count_24h(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        now: i64,
    ) -> Result<i64, StoreError> {
        let lower = now.saturating_sub(86_400);
        let count: i64 = sqlx::query_scalar(
            "select count(*) from rule_flood_events \
             where bot_id = ? and chat_id = ? and user_id = ? and occurred_at > ? and occurred_at <= ?",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(user_id)
        .bind(lower)
        .bind(now)
        .fetch_one(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(count)
    }

    async fn save_revision_if_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        expected_active: Option<(i64, bool)>,
        revision_id: i64,
        content_hash: &str,
        snapshot_json: &Value,
        pin: bool,
    ) -> Result<(), StoreError> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(sys_err)?;
        let raw_current: Option<(i64,i64)> = sqlx::query_as(
            "select revision_id,is_pinned from rule_revisions where bot_id=? and chat_id=? and is_active=1 order by revision_id desc limit 1",
        ).bind(bot_id).bind(chat_id).fetch_optional(&mut *tx).await.map_err(sys_err)?;
        let current = raw_current.map(|(id, pinned)| (id, pinned != 0));
        if current != expected_active || current.is_some_and(|(id, _)| revision_id <= id) {
            tx.rollback().await.map_err(sys_err)?;
            return Err(StoreError::Conflict);
        }
        sqlx::query("update rule_timers set status='cancelled',generation=generation+1 where bot_id=? and chat_id=? and status in ('pending','fired') and rule_revision<>?").bind(bot_id).bind(chat_id).bind(revision_id).execute(&mut *tx).await.map_err(sys_err)?;
        sqlx::query("update rule_scope_state set value_json=null,version=version+1 where bot_id=? and chat_id=? and rule_id='game' and state_key like 'pending/%'").bind(bot_id).bind(chat_id).execute(&mut *tx).await.map_err(sys_err)?;
        sqlx::query("update rule_revisions set is_active = 0 where bot_id = ? and chat_id = ?")
            .bind(bot_id)
            .bind(chat_id)
            .execute(&mut *tx)
            .await
            .map_err(sys_err)?;
        let snap = serde_json::to_string(snapshot_json).map_err(sys_err)?;
        sqlx::query(
            "insert into rule_revisions \
             (bot_id, chat_id, revision_id, content_hash, snapshot_json, is_pinned, is_active) \
             values (?, ?, ?, ?, ?, ?, 1)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(revision_id)
        .bind(content_hash)
        .bind(snap)
        .bind(if pin { 1i64 } else { 0i64 })
        .execute(&mut *tx)
        .await
        .map_err(sys_err)?;
        tx.commit().await.map_err(sys_err)?;
        Ok(())
    }

    async fn load_active_revision(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Option<StoredRevision>, StoreError> {
        let row: Option<(i64, String, String, i64, i64)> = sqlx::query_as(
            "select revision_id, content_hash, snapshot_json, is_pinned, is_active \
             from rule_revisions where bot_id = ? and chat_id = ? and is_active = 1 \
             order by revision_id desc limit 1",
        )
        .bind(bot_id)
        .bind(chat_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sys_err)?;
        match row {
            Some((revision_id, content_hash, snap, pin, active)) => Ok(Some(StoredRevision {
                revision_id,
                content_hash,
                snapshot_json: serde_json::from_str(&snap).map_err(sys_err)?,
                is_pinned: pin != 0,
                is_active: active != 0,
            })),
            None => Ok(None),
        }
    }

    async fn append_audit(
        &self,
        bot_id: i64,
        chat_id: i64,
        entry: &AuditEntry,
    ) -> Result<(), StoreError> {
        let trace_s = serde_json::to_string(&entry.trace_json).map_err(sys_err)?;
        sqlx::query(
            "insert into rule_audit_log \
             (bot_id, chat_id, event_id, rule_id, revision_id, outcome, reason, trace_json, fuel_used, duration_us) \
             values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .bind(&entry.event_id)
        .bind(&entry.rule_id)
        .bind(entry.revision_id)
        .bind(&entry.outcome)
        .bind(&entry.reason)
        .bind(trace_s)
        .bind(entry.fuel_used)
        .bind(entry.duration_us)
        .execute(&self.pool)
        .await
        .map_err(sys_err)?;
        Ok(())
    }
}

// ============================================================================
// Isolated DryRun overlay (zero writes to working DB, zero external sends)
// ============================================================================

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateSeed {
    pub rule_id: String,
    pub key: String,
    pub value: Value,
}

#[derive(Default)]
pub struct DryRunOverlay {
    pub state: BTreeMap<(i64, i64, String, String), Value>,
}
impl DryRunOverlay {
    pub fn diff_json(&self) -> Value {
        Value::Array(self.state.iter().map(|((b,c,r,k),v)|serde_json::json!({"bot_id":b,"chat_id":c,"rule_id":r,"key":k,"value":v})).collect())
    }
}
