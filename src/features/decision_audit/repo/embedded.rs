//! Native Decision storage. PostgreSQL remains the selected production
//! backend. The explicit shared shadow worker may use this store only with
//! a verified source and exact shadow config; no action executor here.
//! Generation claims require a separately verified
//! same-file source closure; the three-table imported artifact alone is
//! storage-only. Missing source evidence never becomes a positive Decision.
use super::*;
use crate::{
    db::{
        turso_native::require_native_identity,
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::decision_audit::{
        client::{POLICY_VERSION, QUESTIONS},
        service::configuration_hash,
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, Duration};
use std::{collections::BTreeSet, path::Path, sync::Arc};
use tokio::sync::Mutex;
use turso::{Connection, transaction::TransactionBehavior};

#[cfg(test)]
pub(crate) mod profile_staged;
pub(crate) mod revocation;
pub mod risk;
mod source;
pub(crate) use source::{
    CONTENT as NATIVE_AUTHORED_CONTENT_SQL, NATIVE_SPAM_LABEL_EVENTS_DDL, authored_age_seconds,
};
pub use source::{DecisionSourceFloors, NativeObservationInputs};

/// Verified actual storage-only migration contract c4a8748e.
pub const NATIVE_DECISION_SCHEMA: &str = include_str!("native_schema.sql");

const JOB_COLUMNS: &str = "id,instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,source_edited_at,label_event_id,question_version,normalization_version,policy_version,model,input_json,avatar_file_id,avatar_unique_id,status,attempts,fence,next_attempt_at,lease_expires_at,error_kind,assessment_json,shadow_verdict,api_latency_ms,created_at,completed_at,action_status,action_attempts,action_fence,action_next_attempt_at,action_lease_expires_at,action_error_kind,metrics_json";
const READY: &str = "((status IN ('pending','retry_wait') AND next_attempt_at<=?2) OR (status='processing' AND lease_expires_at<=?2))";

/// Private queue provenance, never an external authorization. The independently
/// fenced action lease is kept intact; no successful action is synthesized.
#[derive(Debug, Clone)]
pub struct NativeDecisionRecord {
    pub job: DecisionJob,
    pub next_attempt_at: DateTime<Utc>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub error_kind: Option<String>,
    pub assessment_json: Option<Value>,
    pub shadow_verdict: Option<String>,
    pub api_latency_ms: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub action_status: DecisionActionStatus,
    pub action_attempts: i32,
    pub action_fence: i64,
    pub action_next_attempt_at: DateTime<Utc>,
    pub action_lease_expires_at: Option<DateTime<Utc>>,
    pub action_error_kind: Option<String>,
    pub metrics_json: Option<Value>,
}

/// Source-linked observation persisted by the PostgreSQL observer. Native
/// observation production is not wired; this accessor only preserves imported
/// metadata rather than fabricating eligibility or sending an external request.
#[derive(Debug, Clone)]
pub struct NativeDecisionObservation {
    pub user_id: i64,
    pub source_hash: String,
    pub eligible: bool,
    pub reason: String,
    pub local_candidate: bool,
    pub features: Value,
    pub observed_at: DateTime<Utc>,
}

/// Deliberately distinguishes no observation from local-only observation and
/// exact queue disposition. No external delivery authority.
#[derive(Debug, Clone, Copy)]
pub enum NativeObservationOutcome {
    Skipped,
    Observed(Option<EnqueueResult>),
}

pub struct TursoDecisionRepository {
    db: turso::Database,
    gate: Mutex<()>,
    instance_id: String,
    chats: BTreeSet<i64>,
    observation_chats: BTreeSet<i64>,
    scope_json: String,
    model: String,
    question_version: String,
    configuration_hash: String,
    enabled: bool,
    max_pending_jobs: i64,
    max_calls_per_hour: i32,
    job_floor: i64,
    source_floors: Option<DecisionSourceFloors>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl TursoDecisionRepository {
    /// Source floors must come from an independently verified import, not
    /// be guessed from retained max IDs. None allows storage-only operations
    /// and blocks generation claim/completion before any transaction mutation.
    pub async fn open(
        path: &Path,
        config: &Config,
        job_floor: i64,
        source_floors: Option<DecisionSourceFloors>,
    ) -> Result<Self> {
        Self::open_with_clock(path, config, job_floor, source_floors, Utc::now).await
    }

    pub async fn open_with_clock(
        path: &Path,
        config: &Config,
        job_floor: i64,
        source_floors: Option<DecisionSourceFloors>,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            path.is_file(),
            "native Decision file must be imported/verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 Decision path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database_with_clock(db, config, job_floor, source_floors, clock).await
    }

    /// The caller supplies its existing, separately qualified database.
    /// This binds storage and configuration, not process admission.
    pub(in crate::features::decision_audit) async fn from_database_with_clock(
        db: turso::Database,
        config: &Config,
        job_floor: i64,
        source_floors: Option<DecisionSourceFloors>,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        let d = &config.community.moderation.decision;
        let chats: BTreeSet<i64> = config
            .community
            .chats
            .values()
            .filter(|chat| enabled_for_chat(config, chat.id))
            .map(|chat| chat.id)
            .collect();
        let observation_chats = config
            .community
            .chats
            .values()
            .filter(|chat| {
                config.community.moderation.enabled
                    && config.chat_allows(chat.id, |c| c.ingest && c.moderation)
                    && (enabled_for_chat(config, chat.id)
                        || config.community.moderation.local_cascade.mode
                            != crate::config_file::LocalCascadeMode::Disabled)
            })
            .map(|chat| chat.id)
            .collect();
        let repo = Self {
            db,
            gate: Mutex::new(()),
            instance_id: config.community.instance.id.clone(),
            scope_json: serde_json::to_string(&chats)?,
            chats,
            observation_chats,
            model: d.model.clone(),
            question_version: hash_bytes(QUESTIONS.as_bytes()),
            configuration_hash: configuration_hash(config),
            enabled: config.community.moderation.enabled
                && d.enabled
                && d.external_processing_allowed,
            max_pending_jobs: d.max_pending_jobs,
            max_calls_per_hour: d.max_calls_per_hour,
            job_floor,
            source_floors,
            clock: Arc::new(clock),
        };
        ensure!(
            !repo.instance_id.is_empty(),
            "Decision instance requires explicit identity"
        );
        let c = repo.connect()?;
        repo.require_layout(&c).await?;
        validate_rows(&c).await?;
        if let Some(floors) = repo.source_floors {
            source::require_layout(&c, floors).await?;
            source::validate_rows(&c).await?;
        }
        Ok(repo)
    }

    /// Bind the ordinary profile observer to an already selected database
    /// and independently supplied allocator floors. It is still a data
    /// repository, not a worker registration or an action capability.
    pub(crate) async fn bind_profile_shadow_observer(
        db: turso::Database,
        config: &Config,
        job_floor: i64,
        source_floors: DecisionSourceFloors,
    ) -> Result<Self> {
        let repo =
            Self::from_database_with_clock(db, config, job_floor, Some(source_floors), Utc::now)
                .await?;
        repo.require_shadow_worker_config(config)?;
        ensure!(
            config.community.moderation.decision.avatar_enabled,
            "Decision profile observation disabled"
        );
        Ok(repo)
    }

    pub(crate) fn require_profile_shadow_binding(&self, config: &Config, chat: i64) -> Result<()> {
        self.require_shadow_worker_config(config)?;
        ensure!(
            config.community.moderation.decision.avatar_enabled && self.chats.contains(&chat),
            "Decision profile observer scope mismatch"
        );
        Ok(())
    }

    /// The native assessment worker has no action executor. Refuse a
    /// score-captcha profile and storage-only or mismatched bindings before
    /// client construction, registration, claim, or provider traffic.
    pub(in crate::features::decision_audit) fn require_shadow_worker_config(
        &self,
        config: &Config,
    ) -> Result<()> {
        let d = &config.community.moderation.decision;
        let chats: BTreeSet<_> = config
            .community
            .chats
            .values()
            .filter(|chat| enabled_for_chat(config, chat.id))
            .map(|chat| chat.id)
            .collect();
        ensure!(
            self.source_floors.is_some()
                && self.enabled
                && config.community.moderation.enabled
                && d.enabled
                && d.external_processing_allowed
                && d.mode == crate::config_file::DecisionMode::Shadow
                && self.instance_id == config.community.instance.id
                && self.model == d.model
                && !chats.is_empty()
                && self.chats == chats
                && self.configuration_hash == configuration_hash(config),
            "native Decision shadow worker requires exact enabled source/config without action mode"
        );
        Ok(())
    }

    fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(c)
    }

    async fn require_layout(&self, c: &Connection) -> Result<()> {
        let sql: String = NATIVE_DECISION_SCHEMA
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut indexes = BTreeSet::new();
        for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            let words: Vec<_> = statement.split_whitespace().collect();
            let name = words[2];
            match (words[1], name) {
                ("TABLE", "moderation_decision_jobs") => {
                    require_native_identity(c, name, statement, self.job_floor).await?
                }
                ("TABLE", "moderation_decision_budget" | "moderation_text_observations") => {
                    require_definition(c, "table", name, statement).await?
                }
                (
                    "INDEX",
                    "moderation_decision_ready_idx" | "moderation_decision_action_ready_idx",
                ) => {
                    require_definition(c, "index", name, statement).await?;
                    indexes.insert(name);
                }
                _ => anyhow::bail!("unexpected native Decision schema object"),
            }
        }
        let mut rows = c.query("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL AND tbl_name IN ('moderation_decision_jobs','moderation_decision_budget','moderation_text_observations')", ()).await?;
        while let Some(row) = rows.next().await? {
            let name = row.get::<String>(0)?;
            ensure!(
                indexes.remove(name.as_str()),
                "unexpected native Decision index"
            );
        }
        ensure!(indexes.is_empty(), "missing native Decision index");
        let mut rows = c.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('moderation_decision_jobs','moderation_decision_budget','moderation_text_observations') LIMIT 1", ()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected native Decision trigger"
        );
        Ok(())
    }

    fn now(&self) -> Result<DateTime<Utc>> {
        let now = DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("invalid Decision clock")?;
        ensure!(
            (0..=9999).contains(&now.year()),
            "Decision clock outside supported canonical range"
        );
        Ok(now)
    }

    fn owns(&self, job: &DecisionJob) -> bool {
        job.instance_id == self.instance_id && self.chats.contains(&job.chat_id)
    }

    async fn require_source(&self, c: &Connection) -> Result<()> {
        let floors = self
            .source_floors
            .context("Decision source closure unavailable; storage-only artifact")?;
        source::require_layout(c, floors).await
    }
}

pub(crate) use crate::db::turso_native::require_native_definition as require_definition;

fn parse_time(s: &str) -> Result<DateTime<Utc>> {
    parse_canonical_timestamp(s).context("invalid canonical Decision timestamp")
}
fn optional_time(row: &turso::Row, i: usize) -> Result<Option<DateTime<Utc>>> {
    row.get::<Option<String>>(i)?
        .as_deref()
        .map(parse_time)
        .transpose()
}
fn optional_json(row: &turso::Row, i: usize) -> Result<Option<Value>> {
    Ok(row
        .get::<Option<String>>(i)?
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?)
}
fn after(now: DateTime<Utc>, seconds: i64) -> Result<String> {
    let t = now
        .checked_add_signed(Duration::seconds(seconds))
        .context("Decision deadline overflow")?;
    ensure!(
        (0..=9999).contains(&t.year()),
        "Decision deadline outside canonical range"
    );
    Ok(canonical_timestamp(t))
}
fn record(row: &turso::Row) -> Result<NativeDecisionRecord> {
    let job = DecisionJob {
        id: row.get(0)?,
        instance_id: row.get(1)?,
        chat_id: row.get(2)?,
        message_id: i32::try_from(row.get::<i64>(3)?)?,
        user_id: row.get(4)?,
        snapshot_hash: row.get(5)?,
        source_hash: row.get(6)?,
        source_edited_at: optional_time(row, 7)?,
        label_event_id: row.get(8)?,
        question_version: row.get(9)?,
        normalization_version: row.get(10)?,
        policy_version: row.get(11)?,
        model: row.get(12)?,
        input_json: serde_json::from_str(&row.get::<String>(13)?)?,
        avatar_file_id: row.get(14)?,
        avatar_unique_id: row.get(15)?,
        status: row.get::<String>(16)?.try_into()?,
        attempts: i32::try_from(row.get::<i64>(17)?)?,
        fence: row.get(18)?,
    };
    Ok(NativeDecisionRecord {
        job,
        next_attempt_at: parse_time(&row.get::<String>(19)?)?,
        lease_expires_at: optional_time(row, 20)?,
        error_kind: row.get(21)?,
        assessment_json: optional_json(row, 22)?,
        shadow_verdict: row.get(23)?,
        api_latency_ms: row.get(24)?,
        created_at: parse_time(&row.get::<String>(25)?)?,
        completed_at: optional_time(row, 26)?,
        action_status: row.get::<String>(27)?.try_into()?,
        action_attempts: i32::try_from(row.get::<i64>(28)?)?,
        action_fence: row.get(29)?,
        action_next_attempt_at: parse_time(&row.get::<String>(30)?)?,
        action_lease_expires_at: optional_time(row, 31)?,
        action_error_kind: row.get(32)?,
        metrics_json: optional_json(row, 33)?,
    })
}

async fn validate_rows(c: &Connection) -> Result<()> {
    // All imported temporal comparisons use canonical text. Do not silently
    // reorder non-canonical legacy time values or accept malformed JSON.
    let mut rows = c
        .query(
            &format!("SELECT {JOB_COLUMNS} FROM moderation_decision_jobs"),
            (),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let r = record(&row)?;
        ensure!(
            r.job.fence >= 0 && r.action_fence >= 0,
            "negative imported Decision fence"
        );
    }
    drop(rows);
    for query in [
        "SELECT window_start FROM moderation_decision_budget",
        "SELECT observed_at FROM moderation_text_observations",
    ] {
        let mut rows = c.query(query, ()).await?;
        while let Some(row) = rows.next().await? {
            parse_time(&row.get::<String>(0)?)?;
        }
    }
    Ok(())
}

macro_rules! write_tx {
    ($repo:expr, |$tx:ident,$instant:ident,$now:ident| $body:block) => {{
        let _guard = $repo.gate.lock().await;
        let mut c = $repo.connect()?;
        let $tx = c.transaction_with_behavior(TransactionBehavior::Immediate).await?;
        $repo.require_layout(&$tx).await?;
        let $instant = $repo.now()?;
        let $now = canonical_timestamp($instant);
        let result: Result<_> = (async $body).await;
        match result {
            Ok(value) => { $tx.commit().await?; Ok(value) }
            Err(error) => {
                if let Err(rollback) = $tx.rollback().await {
                    return Err(error.context(format!("Decision rollback failed: {rollback}")));
                }
                Err(error)
            }
        }
    }};
}

impl TursoDecisionRepository {
    /// Scope and queue limit are fixed at open. Equivalent PG backlog check
    /// precedes dedup; no provider call or source eligibility inference here.
    pub async fn enqueue(&self, job: &DecisionJob) -> Result<EnqueueResult> {
        if !self.enabled || !self.chats.contains(&job.chat_id) {
            return Ok(EnqueueResult::Disabled);
        }
        if job.instance_id != self.instance_id {
            return Ok(EnqueueResult::ForeignInstance);
        }
        write_tx!(self, |tx, _instant, now| {
            self.enqueue_in_tx(&tx, job, &now).await
        })
    }

    async fn enqueue_in_tx(
        &self,
        c: &Connection,
        job: &DecisionJob,
        now: &str,
    ) -> Result<EnqueueResult> {
        let mut rows=c.query("SELECT count(*) FROM moderation_decision_jobs WHERE instance_id=? AND status IN ('pending','retry_wait','processing')", (self.instance_id.as_str(),)).await?;
        let pending = rows
            .next()
            .await?
            .context("Decision backlog count absent")?
            .get::<i64>(0)?;
        drop(rows);
        if pending >= self.max_pending_jobs {
            return Ok(EnqueueResult::BacklogFull);
        }
        let edited = job.source_edited_at.map(canonical_timestamp);
        let input = serde_json::to_string(&job.input_json)?;
        let changed=c.execute("INSERT INTO moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,source_edited_at,label_event_id,question_version,normalization_version,policy_version,model,input_json,avatar_file_id,avatar_unique_id,next_attempt_at,created_at,action_next_attempt_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?16,?16) ON CONFLICT(instance_id,chat_id,message_id,snapshot_hash) DO NOTHING", turso::params![job.instance_id.as_str(),job.chat_id,i64::from(job.message_id),job.user_id,job.snapshot_hash.as_str(),job.source_hash.as_str(),edited,job.label_event_id,job.question_version.as_str(),job.normalization_version.as_str(),job.policy_version.as_str(),job.model.as_str(),input,job.avatar_file_id.as_deref(),job.avatar_unique_id.as_deref(),now]).await?;
        ensure!(changed <= 1, "nonunique Decision enqueue");
        Ok(if changed == 1 {
            EnqueueResult::Queued
        } else {
            EnqueueResult::Duplicate
        })
    }

    /// Staged local observer. Compared to the PG observer's success path,
    /// the native transaction deliberately commits the observation, queue
    /// attempt and diagnostic together; failures leave all three unchanged.
    /// It does not launch a provider, sticker worker, or moderation action.
    pub async fn observe_archived_message(
        &self,
        config: &Config,
        chat: i64,
        message: i32,
    ) -> Result<NativeObservationOutcome> {
        if !self.observation_chats.contains(&chat) {
            return Ok(NativeObservationOutcome::Skipped);
        }
        self.require_observer_config(config, chat)?;
        write_tx!(self, |tx, instant, now| {
            self.require_source(&tx).await?;
            self.observe_message_in_tx(&tx, config, chat, message, instant, &now)
                .await
        })
    }

    /// The ordinary profile refresh also revisits only the author's latest
    /// archived message. Match the PG query including its tie breaker and
    /// refusal to fall back past an ineligible newest message. Source and
    /// selection are checked in the same transaction. No provider is called.
    pub async fn observe_latest_author_message(
        &self,
        config: &Config,
        chat: i64,
        user: i64,
    ) -> Result<NativeObservationOutcome> {
        if !enabled_for_chat(config, chat) || !config.community.moderation.decision.avatar_enabled {
            return Ok(NativeObservationOutcome::Skipped);
        }
        ensure!(
            user > 0 && self.observation_chats.contains(&chat),
            "native Decision profile subject/scope mismatch"
        );
        self.require_observer_config(config, chat)?;
        write_tx!(self, |tx, instant, now| {
            self.require_source(&tx).await?;
            let mut rows = tx.query(
                "SELECT message_id FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND source_channel_id IS NULL ORDER BY created_at DESC,message_id DESC LIMIT 1",
                (chat, user)
            ).await?;
            let message = rows
                .next()
                .await?
                .map(|row| row.get::<i64>(0))
                .transpose()?;
            drop(rows);
            match message {
                Some(message) => {
                    self.observe_message_in_tx(
                        &tx,
                        config,
                        chat,
                        i32::try_from(message)?,
                        instant,
                        &now,
                    )
                    .await
                }
                None => Ok(NativeObservationOutcome::Skipped),
            }
        })
    }

    fn require_observer_config(&self, config: &Config, chat: i64) -> Result<()> {
        ensure!(
            config.community.instance.id == self.instance_id
                && configuration_hash(config) == self.configuration_hash
                && config.community.moderation.enabled
                && config.chat_allows(chat, |c| c.ingest && c.moderation)
                && (enabled_for_chat(config, chat)
                    || config.community.moderation.local_cascade.mode
                        != crate::config_file::LocalCascadeMode::Disabled)
                && self.chats.contains(&chat) == enabled_for_chat(config, chat),
            "native Decision observer config drift"
        );
        Ok(())
    }

    async fn observe_message_in_tx(
        &self,
        tx: &Connection,
        config: &Config,
        chat: i64,
        message: i32,
        instant: DateTime<Utc>,
        now: &str,
    ) -> Result<NativeObservationOutcome> {
        use crate::features::decision_audit::{contacts, examples, service, topics};
        let Some(input) = source::load_observation_inputs(tx, chat, message, instant).await? else {
            return Ok(NativeObservationOutcome::Skipped);
        };
        let allowed = !input.normal_veto && !input.trusted;
        let prior_ids = if allowed
            && self.chats.contains(&chat)
            && crate::features::decision_audit::repeated_offer::matches(&input.text)
        {
            source::prior_offer_ids(
                tx,
                chat,
                input.user_id,
                message,
                &input.text,
                input.created_at,
                false,
            )
            .await?
        } else {
            Vec::new()
        };
        if !service::observation_eligible(&input, &prior_ids) {
            return Ok(NativeObservationOutcome::Skipped);
        }
        // Sticker ingestion is a separate staged lane: do not claim a
        // successful observer while a configured sticker side-effect is lost.
        ensure!(
            !(self.chats.contains(&chat)
                && config
                    .community
                    .moderation
                    .decision
                    .sticker_embeddings_enabled
                && input
                    .sticker_obj
                    .as_ref()
                    .and_then(crate::features::sticker_embeddings::sticker_ref_from_object)
                    .is_some()),
            "native Decision sticker observation requires separate storage writer"
        );
        let contacts = contacts::extract_native(
            tx,
            chat,
            input.user_id,
            &input.text,
            &input.entities,
            instant,
        )
        .await?;
        let draft = service::prepare_observation(config, &input, contacts, prior_ids)
            .context("eligible native observation draft absent")?;
        let requires_job = draft.requires_job(config, &input, chat);
        let source_hash = draft.source_hash.clone();
        let reason = draft.reason;
        let local_candidate = draft.local_candidate;
        let mut observation = draft.observation.clone();
        let user_id = input.user_id;
        let outcome = if requires_job {
            let post = topics::load_native(tx, config, chat, message).await?;
            let examples = examples::load_native(tx, chat, user_id).await?;
            let job = service::prepare_job(config, chat, message, input, draft, post, examples)?;
            let queued = self.enqueue_in_tx(tx, &job, now).await?;
            observation["decision_enqueue"] = serde_json::to_value(queued)?;
            NativeObservationOutcome::Observed(Some(queued))
        } else {
            NativeObservationOutcome::Observed(None)
        };
        let changed=tx.execute("INSERT INTO moderation_text_observations(instance_id,chat_id,message_id,user_id,source_hash,eligible,reason,local_candidate,features,observed_at) VALUES(?1,?2,?3,?4,?5,1,?6,?7,?8,?9) ON CONFLICT(instance_id,chat_id,message_id) DO UPDATE SET source_hash=excluded.source_hash,eligible=excluded.eligible,reason=excluded.reason,local_candidate=excluded.local_candidate,features=excluded.features,observed_at=excluded.observed_at",turso::params![self.instance_id.as_str(),chat,i64::from(message),user_id,source_hash,reason,i64::from(local_candidate),serde_json::to_string(&observation)?,now]).await?;
        changed_one(changed)?;
        Ok(outcome)
    }

    /// Scoped inspection on imported jobs, including the independent action
    /// state/fence. This never grants a generation or action lease.
    pub async fn inspect(&self, id: i64) -> Result<Option<NativeDecisionRecord>> {
        let _guard = self.gate.lock().await;
        let c = self.connect()?;
        self.require_layout(&c).await?;
        fetch_scoped(&c, id, &self.instance_id, &self.scope_json).await
    }

    /// Staged native equivalent of the PG observer's source load, within
    /// the configured local-or-external observation scope. This is I/O-only
    /// source inspection, not a persisted observation or external enqueue.
    pub async fn inspect_observation_inputs(
        &self,
        chat: i64,
        message: i32,
    ) -> Result<Option<NativeObservationInputs>> {
        if !self.observation_chats.contains(&chat) {
            return Ok(None);
        }
        write_tx!(self, |tx, instant, _now| {
            self.require_source(&tx).await?;
            source::load_observation_inputs(&tx, chat, message, instant).await
        })
    }

    /// Staged contact classification for an archived message, using the
    /// same native source snapshot and shared pure classifier. No provider.
    pub async fn inspect_observation_contacts(
        &self,
        chat: i64,
        message: i32,
    ) -> Result<Option<crate::features::decision_audit::contacts::ContactFeatures>> {
        if !self.observation_chats.contains(&chat) {
            return Ok(None);
        }
        write_tx!(self, |tx, instant, _now| {
            self.require_source(&tx).await?;
            let Some(input) = source::load_observation_inputs(&tx, chat, message, instant).await?
            else {
                return Ok(None);
            };
            Ok(Some(
                crate::features::decision_audit::contacts::extract_native(
                    &tx,
                    chat,
                    input.user_id,
                    &input.text,
                    &input.entities,
                    instant,
                )
                .await?,
            ))
        })
    }

    /// Staged source-current query for an already stored challenge. This
    /// does not grant authorization, acquire any lease, change metrics, or
    /// deliver a challenge. Full profile/CAPTCHA closure is still required.
    pub async fn inspect_challenge_source(&self, id: i64, chat: i64, user: i64) -> Result<bool> {
        if !self.enabled || !self.chats.contains(&chat) {
            return Ok(false);
        }
        // A single snapshot for scoped lookup and all source predicates.
        write_tx!(self, |tx, _instant, _now| {
            self.require_source(&tx).await?;
            let Some(r) = fetch_scoped(&tx, id, &self.instance_id, &self.scope_json).await? else {
                return Ok(false);
            };
            if r.job.chat_id != chat || r.job.user_id != user {
                return Ok(false);
            }
            source::captcha_current(&tx, &r).await
        })
    }

    pub async fn inspect_observation(
        &self,
        chat: i64,
        message: i32,
    ) -> Result<Option<NativeDecisionObservation>> {
        if !self.observation_chats.contains(&chat) {
            return Ok(None);
        }
        let _guard = self.gate.lock().await;
        let c = self.connect()?;
        self.require_layout(&c).await?;
        let mut rows=c.query("SELECT user_id,source_hash,eligible,reason,local_candidate,features,observed_at FROM moderation_text_observations WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3",turso::params![self.instance_id.as_str(),chat,i64::from(message)]).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let eligible = row.get::<i64>(2)? == 1;
        let local_candidate = row.get::<i64>(4)? == 1;
        let result = NativeDecisionObservation {
            user_id: row.get(0)?,
            source_hash: row.get(1)?,
            eligible,
            reason: row.get(3)?,
            local_candidate,
            features: serde_json::from_str(&row.get::<String>(5)?)?,
            observed_at: parse_time(&row.get::<String>(6)?)?,
        };
        ensure!(
            rows.next().await?.is_none(),
            "nonunique Decision observation"
        );
        Ok(Some(result))
    }

    /// Actual generation lease and budget reservation. Source validation is
    /// part of the same BEGIN IMMEDIATE transaction. A three-table artifact
    /// alone blocks before version pruning or claiming any work.
    pub async fn claim(&self) -> Result<Option<DecisionJob>> {
        if !self.enabled {
            return Ok(None);
        }
        write_tx!(self, |tx, instant, now| {
            self.require_source(&tx).await?;
            let cutoff = after(instant, -24 * 3600)?;
            tx.execute("UPDATE moderation_decision_jobs SET status='stale',completed_at=?2,lease_expires_at=NULL,error_kind='obsolete_version' WHERE instance_id=?1 AND status IN ('pending','retry_wait','processing') AND (chat_id NOT IN (SELECT value FROM json_each(?3)) OR model<>?4 OR question_version<>?5 OR policy_version<>?6 OR json_extract(input_json,'$.configuration_hash') IS NOT ?7 OR normalization_version<>?8 OR created_at<?9)",turso::params![self.instance_id.as_str(),now.as_str(),self.scope_json.as_str(),self.model.as_str(),self.question_version.as_str(),POLICY_VERSION,self.configuration_hash.as_str(),teloxide_antispam::preprocess::PREPROCESSING_VERSION,cutoff]).await?;
            let query = format!(
                "SELECT {JOB_COLUMNS} FROM moderation_decision_jobs WHERE instance_id=?1 AND {READY} AND chat_id IN (SELECT value FROM json_each(?3)) AND model=?4 AND question_version=?5 AND policy_version=?6 AND json_extract(input_json,'$.configuration_hash')=?7 AND normalization_version=?8 ORDER BY next_attempt_at,id LIMIT 1"
            );
            let mut rows = tx
                .query(
                    &query,
                    turso::params![
                        self.instance_id.as_str(),
                        now.as_str(),
                        self.scope_json.as_str(),
                        self.model.as_str(),
                        self.question_version.as_str(),
                        POLICY_VERSION,
                        self.configuration_hash.as_str(),
                        teloxide_antispam::preprocess::PREPROCESSING_VERSION
                    ],
                )
                .await?;
            let Some(r) = rows.next().await? else {
                return Ok(None);
            };
            let mut job = record(&r)?.job;
            drop(rows);
            if job.attempts >= MAX_ATTEMPTS || !source::current(&tx, &job, instant).await? {
                let (status, error) = if job.attempts >= MAX_ATTEMPTS {
                    ("failed", "retry_exhausted")
                } else {
                    ("stale", "expired_or_changed")
                };
                changed_one(tx.execute("UPDATE moderation_decision_jobs SET status=?2,error_kind=?3,completed_at=?4,lease_expires_at=NULL WHERE id=?1",turso::params![job.id,status,error,now.as_str()]).await?)?;
                return Ok(None);
            }
            let hours = instant.timestamp().div_euclid(3600) * 3600;
            let hour =
                DateTime::<Utc>::from_timestamp(hours, 0).context("Decision hour overflow")?;
            let hour_text = canonical_timestamp(hour);
            let mut rows=tx.query("INSERT INTO moderation_decision_budget(instance_id,window_start,calls) VALUES(?1,?2,1) ON CONFLICT(instance_id,window_start) DO UPDATE SET calls=calls+1 WHERE calls<?3 RETURNING calls",turso::params![self.instance_id.as_str(),hour_text,i64::from(self.max_calls_per_hour)]).await?;
            let reserved = rows.next().await?.is_some();
            ensure!(
                rows.next().await?.is_none(),
                "nonunique Decision budget reservation"
            );
            drop(rows);
            if !reserved {
                let next = after(hour, 3600)?;
                changed_one(tx.execute("UPDATE moderation_decision_jobs SET status='retry_wait',next_attempt_at=?2,lease_expires_at=NULL,error_kind='budget' WHERE id=?1",turso::params![job.id,next]).await?)?;
                return Ok(None);
            }
            job.attempts = job
                .attempts
                .checked_add(1)
                .context("Decision attempt overflow")?;
            job.fence = job
                .fence
                .checked_add(1)
                .context("Decision fence overflow")?;
            job.status = DecisionJobStatus::Processing;
            let lease = after(instant, EXTERNAL_REQUEST_LEASE.seconds())?;
            changed_one(tx.execute("UPDATE moderation_decision_jobs SET status='processing',attempts=?2,fence=?3,lease_expires_at=?4,error_kind=NULL WHERE id=?1",turso::params![job.id,i64::from(job.attempts),job.fence,lease]).await?)?;
            Ok(Some(job))
        })
    }

    /// Retry/failure of an already owned generation lease (no external call).
    /// Same fenced CAS as PG; action fields are never touched.
    pub async fn fail(&self, job: &DecisionJob, error: Failure) -> Result<bool> {
        if !self.owns(job) {
            return Ok(false);
        }
        write_tx!(self, |tx, instant, now| {
            let Some(current) =
                fetch_scoped(&tx, job.id, &self.instance_id, &self.scope_json).await?
            else {
                return Ok(false);
            };
            if !lease_matches(&current, job, instant) {
                return Ok(false);
            }
            let delay = error
                .retryable()
                .then(|| ANALYSIS_RETRY.delay_seconds(current.job.attempts, None))
                .flatten();
            let next = after(instant, delay.unwrap_or_default())?;
            let status = if delay.is_some() {
                "retry_wait"
            } else {
                "failed"
            };
            let completed = if delay.is_none() {
                Some(now.as_str())
            } else {
                None
            };
            changed_one(tx.execute("UPDATE moderation_decision_jobs SET status=?2,error_kind=?3,next_attempt_at=?4,lease_expires_at=NULL,completed_at=?5 WHERE id=?1",turso::params![job.id,status,error.kind(),next,completed]).await?)?;
            Ok(true)
        })
    }

    /// Validated model result persistence only. An action pending state is a
    /// durable handoff, never successful execution. No action worker attaches.
    pub async fn complete(
        &self,
        job: &DecisionJob,
        assessment: &DecisionAssessment,
        latency_ms: u64,
    ) -> Result<bool> {
        assessment
            .validate()
            .map_err(|_| anyhow::anyhow!("invalid Decision assessment"))?;
        if !self.owns(job) {
            return Ok(false);
        }
        let latency = i64::try_from(latency_ms)?;
        write_tx!(self, |tx, instant, now| {
            let Some(stored) =
                fetch_scoped(&tx, job.id, &self.instance_id, &self.scope_json).await?
            else {
                return Ok(false);
            };
            if !lease_matches(&stored, job, instant) {
                return Ok(false);
            }
            self.require_source(&tx).await?;
            let current = source::current(&tx, &stored.job, instant).await?;
            let score_captcha = stored.job.input_json["score_captcha"] == true;
            let verdict = serde_json::to_value(if score_captcha {
                assessment.captcha_verdict_for_input(&stored.job.input_json)
            } else {
                assessment.verdict()
            })?;
            let verdict = verdict
                .as_str()
                .context("invalid Decision verdict serialization")?;
            let assessment_json = serde_json::to_string(assessment)?;
            let status = if current { "succeeded" } else { "stale" };
            let error = if current {
                None
            } else {
                Some("source_or_label_changed")
            };
            let action = if current && score_captcha {
                "pending"
            } else {
                "not_requested"
            };
            changed_one(tx.execute("UPDATE moderation_decision_jobs SET status=?2,assessment_json=?3,shadow_verdict=?4,api_latency_ms=?5,completed_at=?6,lease_expires_at=NULL,error_kind=?7,action_status=?8 WHERE id=?1",turso::params![job.id,status,assessment_json,verdict,latency,now,error,action]).await?)?;
            Ok(current)
        })
    }
}

/// Checked persisted identity; callers cannot manufacture another lease by
/// changing input, attempts, or snapshot identity on a public DecisionJob.
fn lease_matches(
    stored: &NativeDecisionRecord,
    requested: &DecisionJob,
    now: DateTime<Utc>,
) -> bool {
    let j = &stored.job;
    j.id == requested.id
        && j.instance_id == requested.instance_id
        && j.chat_id == requested.chat_id
        && j.message_id == requested.message_id
        && j.user_id == requested.user_id
        && j.snapshot_hash == requested.snapshot_hash
        && j.source_hash == requested.source_hash
        && j.status == DecisionJobStatus::Processing
        && j.fence == requested.fence
        && j.attempts == requested.attempts
        && stored.lease_expires_at.is_some_and(|end| end > now)
}
async fn fetch_scoped(
    c: &Connection,
    id: i64,
    instance: &str,
    scope: &str,
) -> Result<Option<NativeDecisionRecord>> {
    let sql = format!(
        "SELECT {JOB_COLUMNS} FROM moderation_decision_jobs WHERE id=?1 AND instance_id=?2 AND chat_id IN (SELECT value FROM json_each(?3))"
    );
    let mut rows = c.query(&sql, turso::params![id, instance, scope]).await?;
    let result = rows.next().await?.map(|row| record(&row)).transpose()?;
    ensure!(rows.next().await?.is_none(), "nonunique Decision job");
    Ok(result)
}
fn changed_one(count: u64) -> Result<()> {
    ensure!(
        count == 1,
        "native Decision transition changed an unexpected number of rows"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
