//! Native durable generation and replay storage for existing legacy audits.
//! The caller supplies the selected instance's database, audited ID floor
//! and managed-chat configuration. This adapter does not enqueue source
//! observations, materialize scores/reviews, call providers or enforce actions.
//! The runtime must qualify those services separately before scheduling.
use super::*;
use crate::{
    config::Config,
    db::{
        turso_native::require_native_identity,
        turso_time::{canonical_pg_timestamp, parse_canonical_timestamp},
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use std::{collections::BTreeSet, sync::Arc};
use turso::{Connection, transaction::TransactionBehavior};

const DDL: &str = include_str!("../../decision_audit/repo/embedded/audit_job_native.sql");
const COLUMNS: &str = "id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,avatar_file_id,avatar_file_unique_id,assessment_json,review_threshold,attempts,status,materialization_status,materialization_attempts,generation_fence,materialization_fence,audit_generation";
const READY_GENERATION: &str = "(assessment_json IS NULL AND ((status IN ('pending','retry_wait') AND next_attempt_at<=?1) OR (status='processing' AND lease_expires_at<=?1)))";
const READY_REPLAY: &str = "(status='succeeded' AND assessment_json IS NOT NULL AND materialization_version=?2 AND ((materialization_status IN ('pending','retry_wait') AND materialization_next_attempt_at<=?1) OR (materialization_status='processing' AND materialization_lease_expires_at<=?1)))";

/// Ordinary scoped storage, not a runtime-owner or moderation capability.
#[allow(dead_code)] // Not registered until the complete native audit service is available.
pub(crate) struct NativeAuditQueue {
    db: turso::Database,
    chats: BTreeSet<i64>,
    scope: String,
    floor: i64,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

fn plus(now: DateTime<Utc>, seconds: i64) -> Result<String> {
    let delay = TimeDelta::try_seconds(seconds).context("audit delay overflow")?;
    canonical_pg_timestamp(
        now.checked_add_signed(delay)
            .context("audit time overflow")?,
    )
}

fn job_from_row(row: &turso::Row, replay: bool) -> Result<NewUserAuditJob> {
    let assessment_json = row
        .get::<Option<String>>(8)?
        .map(|s| serde_json::from_str(&s))
        .transpose()?;
    let job = NewUserAuditJob {
        id: row.get(0)?,
        chat_id: row.get(1)?,
        telegram_user_id: row.get(2)?,
        snapshot_hash: row.get(3)?,
        prompt_version: row.get(4)?,
        input_json: serde_json::from_str(&row.get::<String>(5)?)?,
        avatar_file_id: row.get(6)?,
        avatar_file_unique_id: row.get(7)?,
        assessment_json,
        review_threshold: i32::try_from(row.get::<i64>(9)?)?,
        attempts: i32::try_from(row.get::<i64>(10)?)?,
        status: row.get::<String>(11)?.as_str().try_into()?,
        materialization_status: row.get::<String>(12)?.as_str().try_into()?,
        materialization_attempts: i32::try_from(row.get::<i64>(13)?)?,
        generation_fence: row.get(14)?,
        materialization_fence: row.get(15)?,
        audit_generation: row.get(16)?,
        is_materialization_replay: replay,
    };
    ensure!(
        job.id > 0
            && job.telegram_user_id > 0
            && job.attempts >= 0
            && job.materialization_attempts >= 0
            && job.generation_fence >= 0
            && job.materialization_fence >= 0
            && job.audit_generation >= 0,
        "invalid audit job identity or counters"
    );
    Ok(job)
}

#[allow(dead_code)] // Compiled storage; no native audit/materialization worker is selected yet.
impl NativeAuditQueue {
    pub(crate) async fn from_database(
        db: turso::Database,
        config: &Config,
        floor: i64,
    ) -> Result<Self> {
        ensure!(
            config.new_user_audit_enabled && config.community.moderation.enabled,
            "native audit is disabled"
        );
        let chats: BTreeSet<_> = config
            .managed_chat_ids()
            .filter(|&chat| config.chat_allows(chat, |c| c.ingest && c.moderation))
            .collect();
        ensure!(!chats.is_empty(), "no configured audit chat");
        let scope = serde_json::to_string(&chats)?;
        let this = Self {
            db,
            chats,
            scope,
            floor,
            clock: Arc::new(Utc::now),
        };
        let mut conn = this.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        this.require_layout(&tx).await?;
        tx.rollback().await?;
        Ok(this)
    }

    fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(conn)
    }

    async fn require_layout(&self, conn: &Connection) -> Result<()> {
        require_native_identity(conn, "new_user_audit_jobs", DDL, self.floor).await?;
        Ok(())
    }

    fn require_scope(&self, job: &NewUserAuditJob, replay: bool) -> Result<()> {
        ensure!(
            self.chats.contains(&job.chat_id)
                && job.id > 0
                && job.telegram_user_id > 0
                && job.is_materialization_replay == replay,
            "native audit claim scope or phase mismatch"
        );
        if replay {
            ensure!(
                job.status == NewUserAuditStatus::Succeeded
                    && job.assessment_json.is_some()
                    && job.materialization_status == MaterializationStatus::Processing
                    && job.materialization_attempts > 0
                    && job.materialization_fence > 0,
                "invalid native audit replay claim"
            );
        } else {
            ensure!(
                job.status == NewUserAuditStatus::Processing
                    && job.assessment_json.is_none()
                    && job.attempts > 0
                    && job.generation_fence > 0,
                "invalid native audit generation claim"
            );
        }
        Ok(())
    }

    /// The two phases share the exact source ordering: generation first,
    /// then replay, scheduled ready time, then ID. A successful assessment
    /// is never returned as a generation claim.
    pub(crate) async fn claim(&self) -> Result<Option<NewUserAuditJob>> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        // Imported and newly written scheduling values use canonical UTC.
        // Validate candidates' typed deadlines before the SQL lexical range
        // comparison can invisibly omit a malformed ready row.
        let mut times = tx.query("SELECT next_attempt_at,lease_expires_at,materialization_next_attempt_at,materialization_lease_expires_at FROM new_user_audit_jobs WHERE chat_id IN (SELECT value FROM json_each(?1)) AND ((assessment_json IS NULL AND status IN ('pending','retry_wait','processing')) OR (status='succeeded' AND assessment_json IS NOT NULL AND materialization_version=?2 AND materialization_status IN ('pending','retry_wait','processing')))", (self.scope.as_str(),CURRENT_MATERIALIZATION_VERSION)).await?;
        while let Some(row) = times.next().await? {
            for i in [0, 2] {
                ensure!(
                    parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                    "invalid audit scheduled timestamp"
                );
            }
            for i in [1, 3] {
                if let Some(value) = row.get::<Option<String>>(i)? {
                    ensure!(
                        parse_canonical_timestamp(&value).is_some(),
                        "invalid audit lease timestamp"
                    );
                }
            }
        }
        drop(times);
        // Sample only after acquiring and validating this write snapshot.
        let now = (self.clock)();
        let cutoff = canonical_pg_timestamp(now)?;
        let lease = plus(now, EXTERNAL_REQUEST_LEASE.seconds())?;
        let sql = format!(
            "SELECT id,assessment_json IS NOT NULL FROM new_user_audit_jobs WHERE chat_id IN (SELECT value FROM json_each(?3)) AND ({READY_GENERATION} OR {READY_REPLAY}) ORDER BY (assessment_json IS NOT NULL),CASE WHEN assessment_json IS NOT NULL THEN materialization_next_attempt_at ELSE next_attempt_at END,id LIMIT 1"
        );
        let mut rows = tx
            .query(
                &sql,
                (
                    cutoff.as_str(),
                    CURRENT_MATERIALIZATION_VERSION,
                    self.scope.as_str(),
                ),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.rollback().await?;
            return Ok(None);
        };
        let id = row.get::<i64>(0)?;
        let replay = match row.get::<i64>(1)? {
            0 => false,
            1 => true,
            _ => anyhow::bail!("invalid audit claim phase"),
        };
        drop(rows);
        let sql = if replay {
            format!(
                "UPDATE new_user_audit_jobs SET materialization_status='processing',materialization_attempts=materialization_attempts+1,materialization_fence=materialization_fence+1,materialization_processing_started_at=?1,materialization_lease_expires_at=?4,updated_at=?1 WHERE id=?5 AND chat_id IN (SELECT value FROM json_each(?3)) AND {READY_REPLAY} AND materialization_fence<9223372036854775807 AND materialization_attempts<2147483647 RETURNING {COLUMNS}"
            )
        } else {
            // ?2 is reserved in this branch to preserve one fixed bind shape.
            format!(
                "UPDATE new_user_audit_jobs SET status='processing',attempts=attempts+1,generation_fence=generation_fence+1,processing_started_at=?1,lease_expires_at=?4,updated_at=?1 WHERE id=?5 AND chat_id IN (SELECT value FROM json_each(?3)) AND ?2 IS NOT NULL AND {READY_GENERATION} AND generation_fence<9223372036854775807 AND attempts<2147483647 RETURNING {COLUMNS}"
            )
        };
        let mut rows = tx
            .query(
                &sql,
                (
                    cutoff.as_str(),
                    CURRENT_MATERIALIZATION_VERSION,
                    self.scope.as_str(),
                    lease.as_str(),
                    id,
                ),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("audit candidate changed or counter exhausted")?;
        let job = job_from_row(&row, replay)?;
        ensure!(rows.next().await?.is_none(), "nonunique audit claim");
        drop(rows);
        self.require_scope(&job, replay)?;
        tx.commit().await?;
        Ok(Some(job))
    }

    /// Durable generation boundary only. No score, review, label or Telegram
    /// side effects are stored by this method.
    pub(crate) async fn finalize(
        &self,
        job: &NewUserAuditJob,
        outcome: NewUserAuditOutcome<'_>,
    ) -> Result<CasResult> {
        self.require_scope(job, false)?;
        let assessment = serde_json::to_string(outcome.assessment_json)?;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = canonical_pg_timestamp((self.clock)())?;
        let changed=tx.execute("UPDATE new_user_audit_jobs SET status='succeeded',assessment_json=?1,provider=?2,model=?3,materialization_version=?4,completed_at=?5,error_kind=NULL,processing_started_at=NULL,lease_expires_at=NULL,materialization_status='pending',materialization_attempts=0,materialization_next_attempt_at=?5,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL,materialization_error_kind=NULL,materialized_at=NULL,updated_at=?5 WHERE id=?6 AND chat_id=?7 AND telegram_user_id=?8 AND attempts=?9 AND generation_fence=?10 AND status='processing' AND lease_expires_at>?5",
            turso::params![assessment,outcome.provider,outcome.model,CURRENT_MATERIALIZATION_VERSION,now,job.id,job.chat_id,job.telegram_user_id,i64::from(job.attempts),job.generation_fence]).await?;
        let result = CasResult::from_rows_affected(changed)?;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn generation_retry(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
        retry_after: Option<i64>,
    ) -> Result<CasResult> {
        self.require_scope(job, false)?;
        let retry = ANALYSIS_RETRY.delay_seconds(job.attempts, retry_after);
        self.generation_failure(job, error_kind, retry).await
    }

    pub(crate) async fn generation_failed(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
    ) -> Result<CasResult> {
        self.require_scope(job, false)?;
        self.generation_failure(job, error_kind, None).await
    }

    async fn generation_failure(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
        delay: Option<i64>,
    ) -> Result<CasResult> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = (self.clock)();
        let at = canonical_pg_timestamp(now)?;
        // As in the PG error paths, matching unreclaimed claim ownership is
        // enough for a retry/failure; successful finalize additionally
        // requires a non-expired lease.
        let changed = if let Some(delay) = delay {
            let retry = plus(now, delay)?;
            tx.execute("UPDATE new_user_audit_jobs SET status='retry_wait',error_kind=?1,next_attempt_at=?2,lease_expires_at=NULL,updated_at=?3 WHERE id=?4 AND chat_id=?5 AND telegram_user_id=?6 AND attempts=?7 AND generation_fence=?8 AND status='processing'",
                turso::params![error_kind,retry,at,job.id,job.chat_id,job.telegram_user_id,i64::from(job.attempts),job.generation_fence]).await?
        } else {
            tx.execute("UPDATE new_user_audit_jobs SET status='failed',error_kind=?1,completed_at=?2,lease_expires_at=NULL,updated_at=?2 WHERE id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND attempts=?6 AND generation_fence=?7 AND status='processing'",
                turso::params![error_kind,at,job.id,job.chat_id,job.telegram_user_id,i64::from(job.attempts),job.generation_fence]).await?
        };
        let result = CasResult::from_rows_affected(changed)?;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn replay_retry(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
    ) -> Result<CasResult> {
        self.require_scope(job, true)?;
        match MATERIALIZATION_RETRY.delay_seconds(job.materialization_attempts, None) {
            Some(delay) => self.replay_failure(job, error_kind, Some(delay)).await,
            None => self.replay_failure(job, "retry_exhausted", None).await,
        }
    }

    pub(crate) async fn replay_stale(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
    ) -> Result<CasResult> {
        self.require_scope(job, true)?;
        self.replay_failure(job, error_kind, None).await
    }

    async fn replay_failure(
        &self,
        job: &NewUserAuditJob,
        error_kind: &str,
        delay: Option<i64>,
    ) -> Result<CasResult> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = (self.clock)();
        let at = canonical_pg_timestamp(now)?;
        let changed = if let Some(delay) = delay {
            let retry = plus(now, delay)?;
            tx.execute("UPDATE new_user_audit_jobs SET materialization_status='retry_wait',materialization_error_kind=?1,materialization_next_attempt_at=?2,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL,updated_at=?3 WHERE id=?4 AND chat_id=?5 AND telegram_user_id=?6 AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_status='processing' AND materialization_attempts=?7 AND materialization_version=?8 AND materialization_fence=?9",
                turso::params![error_kind,retry,at,job.id,job.chat_id,job.telegram_user_id,i64::from(job.materialization_attempts),CURRENT_MATERIALIZATION_VERSION,job.materialization_fence]).await?
        } else {
            tx.execute("UPDATE new_user_audit_jobs SET materialization_status='stale',materialized_at=?1,materialization_error_kind=?2,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL,updated_at=?1 WHERE id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_status='processing' AND materialization_attempts=?6 AND materialization_version=?7 AND materialization_fence=?8",
                turso::params![at,error_kind,job.id,job.chat_id,job.telegram_user_id,i64::from(job.materialization_attempts),CURRENT_MATERIALIZATION_VERSION,job.materialization_fence]).await?
        };
        let result = CasResult::from_rows_affected(changed)?;
        tx.commit().await?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
