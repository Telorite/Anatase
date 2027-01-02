//! Storage half of an already authorized audit planner decision. No policy
//! choice, baseline score, review, label, provider, or moderation effect is
//! computed/applied here. The runtime still owns those separate obligations.
use super::enqueue::{AuditBaselineWitness, nullable_string, object};
use super::*;
use turso::transaction::Transaction;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PreparedJobDisposition {
    Reused(i64),
    Enqueued(i64),
    NoCompatibleGeneration,
    LocalOnly {
        reopened_materializer: bool,
        superseded: u64,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PreparedJobReceipt {
    pub generation: i64,
    pub target_job_id: Option<i64>,
    pub disposition: PreparedJobDisposition,
}

async fn target_job(
    tx: &Transaction<'_>,
    params: NewUserAuditJobParams<'_>,
) -> Result<Option<(i64, i64)>> {
    let mut rows=tx.query("SELECT id,audit_generation FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2 AND snapshot_hash=?3 AND prompt_version=?4",(params.chat_id,params.telegram_user_id,params.snapshot_hash,params.prompt_version)).await?;
    let result = if let Some(row) = rows.next().await? {
        let id = row.get::<i64>(0)?;
        let generation = row.get::<i64>(1)?;
        ensure!(
            id > 0 && generation >= 0 && rows.next().await?.is_none(),
            "invalid prepared audit target"
        );
        Some((id, generation))
    } else {
        None
    };
    Ok(result)
}

async fn reuse_in_flight(
    tx: &Transaction<'_>,
    params: NewUserAuditJobParams<'_>,
    previous_generation: i64,
    at: &str,
) -> Result<Option<i64>> {
    // The existing source does not reuse when a target key already exists.
    if target_job(tx, params).await?.is_some() {
        return Ok(None);
    }
    let input = serde_json::to_string(params.input_json)?;
    let fields = object(&input)?;
    let Some(fingerprint) = nullable_string(fields.get("audit_trigger_fingerprint").copied())?
    else {
        return Ok(None);
    };
    let campaign = nullable_string(fields.get("deterministic_campaign_rule").copied())?;
    let mut rows=tx.query(
        "SELECT id,updated_at,input_json,audit_generation
         FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2 AND prompt_version=?3
          AND snapshot_hash<>?4 AND status IN ('pending','retry_wait','processing') AND assessment_json IS NULL",
        (params.chat_id,params.telegram_user_id,params.prompt_version,params.snapshot_hash)
    ).await?;
    let mut latest: Option<(DateTime<Utc>, i64)> = None;
    while let Some(row) = rows.next().await? {
        let old_input = row.get::<String>(2)?;
        let old_fields = object(&old_input)?;
        if nullable_string(old_fields.get("audit_trigger_fingerprint").copied())?.as_deref()
            != Some(fingerprint.as_str())
            || nullable_string(old_fields.get("deterministic_campaign_rule").copied())? != campaign
        {
            continue;
        }
        let updated = parse_canonical_timestamp(&row.get::<String>(1)?)
            .context("invalid in-flight audit timestamp")?;
        let id = row.get::<i64>(0)?;
        let candidate_generation = row.get::<i64>(3)?;
        ensure!(
            id > 0 && (0..=previous_generation).contains(&candidate_generation),
            "invalid compatible audit generation"
        );
        let candidate = (updated, id);
        if latest.is_none_or(|old| (updated, id) > (old.0, old.1)) {
            latest = Some(candidate);
        }
    }
    drop(rows);
    let Some((_, id)) = latest else {
        return Ok(None);
    };
    ensure!(tx.execute("UPDATE new_user_audit_jobs SET snapshot_hash=?1,input_json=?2,avatar_file_id=?3,avatar_file_unique_id=?4,review_threshold=?5,updated_at=?6 WHERE id=?7 AND chat_id=?8 AND telegram_user_id=?9 AND prompt_version=?10 AND snapshot_hash<>?1 AND status IN ('pending','retry_wait','processing') AND assessment_json IS NULL",
        turso::params![params.snapshot_hash,input.as_str(),params.avatar_file_id,params.avatar_file_unique_id,params.review_threshold,at,id,params.chat_id,params.telegram_user_id,params.prompt_version]).await?==1,"compatible in-flight snapshot changed");
    Ok(Some(id))
}

async fn local_only(
    tx: &Transaction<'_>,
    params: NewUserAuditJobParams<'_>,
    at: &str,
) -> Result<PreparedJobDisposition> {
    let mut rows = tx
        .query(
            "SELECT id,materialization_fence FROM new_user_audit_jobs
         WHERE chat_id=?1 AND telegram_user_id=?2 AND snapshot_hash=?3 AND prompt_version=?4
           AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_version<>?5",
            (
                params.chat_id,
                params.telegram_user_id,
                params.snapshot_hash,
                params.prompt_version,
                CURRENT_MATERIALIZATION_VERSION,
            ),
        )
        .await?;
    let candidate = if let Some(row) = rows.next().await? {
        let id = row.get::<i64>(0)?;
        let fence = row.get::<i64>(1)?;
        ensure!(
            id > 0 && (0..i64::MAX).contains(&fence) && rows.next().await?.is_none(),
            "obsolete audit materialization fence exhausted"
        );
        Some(id)
    } else {
        None
    };
    drop(rows);
    if let Some(id) = candidate {
        ensure!(tx.execute("UPDATE new_user_audit_jobs SET materialization_version=?1,materialization_status='pending',materialization_attempts=0,materialization_fence=materialization_fence+1,materialization_next_attempt_at=?2,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL,materialization_error_kind=NULL,materialized_at=NULL,updated_at=?2 WHERE id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_version<>?1",
            (CURRENT_MATERIALIZATION_VERSION,at,id,params.chat_id,params.telegram_user_id)).await?==1,"obsolete audit materializer changed");
    }
    let superseded=tx.execute("UPDATE new_user_audit_jobs SET status='failed',error_kind='audit_not_required',completed_at=?1,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?1 WHERE chat_id=?2 AND telegram_user_id=?3 AND status IN ('pending','retry_wait','processing') AND assessment_json IS NULL",
        (at,params.chat_id,params.telegram_user_id)).await?;
    Ok(PreparedJobDisposition::LocalOnly {
        reopened_materializer: candidate.is_some(),
        superseded,
    })
}

impl NativeAuditQueue {
    /// Persist the job-side branch of a prepared planner result, with
    /// generation/hash witnessed from the same existing ordinary baseline.
    /// No caller is allowed to treat this receipt as an action permission
    /// or as completion of other required score/review/URL writes.
    #[allow(dead_code)]
    pub(crate) async fn apply_prepared_job_plan(
        &self,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
        plan: PreparedJobPlan,
    ) -> Result<PreparedJobReceipt> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let at = canonical_pg_timestamp((self.clock)())?;
        let receipt = self
            .apply_prepared_job_plan_on(&tx, params, baseline, plan, &at)
            .await?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub(super) async fn apply_prepared_job_plan_on(
        &self,
        tx: &Transaction<'_>,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
        plan: PreparedJobPlan,
        at: &str,
    ) -> Result<PreparedJobReceipt> {
        let generation = self.checked_plan_generation(params, baseline)?;
        self.require_plan_baseline(tx, params, baseline).await?;
        let disposition = match plan {
            PreparedJobPlan::Generate | PreparedJobPlan::ReuseOnly => {
                if let Some(id) = reuse_in_flight(tx, params, baseline.generation, at).await? {
                    PreparedJobDisposition::Reused(id)
                } else if plan == PreparedJobPlan::Generate {
                    let receipt = self
                        .enqueue_job_on(tx, params, baseline, generation, at)
                        .await?;
                    PreparedJobDisposition::Enqueued(receipt.job_id)
                } else {
                    PreparedJobDisposition::NoCompatibleGeneration
                }
            }
            PreparedJobPlan::LocalOnly => local_only(tx, params, at).await?,
        };
        // All branches, including a local-only snapshot that has no job,
        // advance the same baseline exactly like the existing source flow.
        let target = target_job(tx, params).await?;
        if let Some((_, previous)) = target {
            let valid = if matches!(disposition, PreparedJobDisposition::Enqueued(_)) {
                previous == generation
            } else {
                previous <= baseline.generation
            };
            ensure!(valid, "prepared target audit generation inconsistent");
        }
        self.advance_plan_baseline(tx, params, baseline, generation)
            .await?;
        if let Some((id, previous)) = target {
            ensure!(tx.execute("UPDATE new_user_audit_jobs SET audit_generation=?1 WHERE id=?2 AND chat_id=?3 AND telegram_user_id=?4 AND snapshot_hash=?5 AND prompt_version=?6 AND audit_generation=?7",turso::params![generation,id,params.chat_id,params.telegram_user_id,params.snapshot_hash,params.prompt_version,previous]).await?==1,"prepared target audit generation changed");
        }
        Ok(PreparedJobReceipt {
            generation,
            target_job_id: target.map(|(id, _)| id),
            disposition,
        })
    }

    /// The baseline snapshot predicate used before a generation/materializer
    /// runs. A matching baseline is NOT proof of a still-held lease, correct
    /// owner, human authorization, or permission to call a provider.
    #[allow(dead_code)]
    pub(crate) async fn is_current_job_snapshot(&self, job: &NewUserAuditJob) -> Result<bool> {
        self.require_scope(job, job.is_materialization_replay)?;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_baseline_layout(&tx).await?;
        let mut rows=tx.query("SELECT unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(job.chat_id,job.telegram_user_id)).await?;
        let current = if let Some(row) = rows.next().await? {
            let generation = row.get::<i64>(0)?;
            ensure!(
                generation >= 0 && rows.next().await?.is_none(),
                "invalid current audit baseline"
            );
            generation == job.audit_generation
                && row.get::<Option<String>>(1)?.as_deref() == Some(job.snapshot_hash.as_str())
        } else {
            false
        };
        drop(rows);
        tx.commit().await?;
        Ok(current)
    }
}
