//! Persistence of an already planned, scoped new-user assessment snapshot.
//! Does not choose whether to audit, compute risk, change labels/reviews,
//! call providers, apply sanctions, or grant a native runtime admission.
use super::*;
use crate::db::turso_native::require_native_definition;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

const BASELINE: &str = "telegram_new_user_profile_audits";
pub(super) const BASELINE_SCHEMA: &str = include_str!(
    "../../../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
);

pub(super) fn baseline_ddl() -> Result<&'static str> {
    BASELINE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|sql| sql.starts_with("CREATE TABLE telegram_new_user_profile_audits ("))
        .context("missing authored native audit baseline")
}

/// Previous persisted baseline identity, sampled by the caller when it
/// planned the snapshot. Do not silently overwrite a racing newer baseline.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AuditBaselineWitness<'a> {
    pub generation: i64,
    pub snapshot_hash: Option<&'a str>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NativeAuditSnapshotReceipt {
    pub job_id: i64,
    pub audit_generation: i64,
    pub generation_reset: bool,
    pub materialization_reset: bool,
}

pub(super) type RawObject<'a> = BTreeMap<String, &'a RawValue>;

pub(super) fn object(raw: &str) -> Result<RawObject<'_>> {
    serde_json::from_str(raw).context("invalid audit input object")
}

pub(super) fn nullable_string(raw: Option<&RawValue>) -> Result<Option<String>> {
    match raw.map(RawValue::get) {
        None | Some("null") => Ok(None),
        Some(s) => Ok(Some(
            serde_json::from_str::<String>(s).context("invalid audit input string")?,
        )),
    }
}

// JSONB uses numeric equality, not f64 or JSON lexical equality. Compare
// finite JSON decimal significands without converting them to binary floats.
// RawValue preserves the stored digits even when the imported value extends
// beyond f64/integer precision. Zero ignores sign and exponent.
fn normalized_decimal(raw: &str) -> Result<(bool, String, i64)> {
    let (negative, raw) = raw.strip_prefix('-').map_or((false, raw), |s| (true, s));
    let (mantissa, exponent) = match raw.find(['e', 'E']) {
        Some(i) => (
            &raw[..i],
            raw[i + 1..]
                .parse::<i64>()
                .context("invalid audit JSON exponent")?,
        ),
        None => (raw, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = String::with_capacity(whole.len() + fraction.len());
    digits.push_str(whole);
    digits.push_str(fraction);
    ensure!(
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        "invalid audit JSON number"
    );
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok((false, "0".into(), 0));
    }
    let significant = digits.trim_end_matches('0');
    let exponent = exponent
        .checked_sub(i64::try_from(fraction.len())?)
        .and_then(|e| e.checked_add(i64::try_from(digits.len() - significant.len()).ok()?))
        .context("audit JSON decimal scale overflow")?;
    Ok((negative, significant.into(), exponent))
}

pub(super) fn jsonb_equal(a: Option<&RawValue>, b: Option<&RawValue>, depth: u8) -> Result<bool> {
    ensure!(depth <= 64, "audit JSON comparison depth");
    let (Some(a), Some(b)) = (a, b) else {
        return Ok(a.is_none() && b.is_none());
    };
    let (a, b) = (a.get(), b.get());
    // Each raw value was validated by serde_json. Its first byte determines
    // JSON type. Missing differs from an explicit null at the caller boundary.
    match (a.as_bytes().first(), b.as_bytes().first()) {
        (Some(b'{'), Some(b'{')) => {
            let (a, b) = (object(a)?, object(b)?);
            if a.len() != b.len() {
                return Ok(false);
            }
            for (key, value) in a {
                if !jsonb_equal(Some(value), b.get(&key).copied(), depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Some(b'['), Some(b'[')) => {
            let a: Vec<&RawValue> = serde_json::from_str(a)?;
            let b: Vec<&RawValue> = serde_json::from_str(b)?;
            if a.len() != b.len() {
                return Ok(false);
            }
            for (left, right) in a.into_iter().zip(b) {
                if !jsonb_equal(Some(left), Some(right), depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Some(b'"'), Some(b'"')) => {
            Ok(serde_json::from_str::<String>(a)? == serde_json::from_str::<String>(b)?)
        }
        (Some(b'-' | b'0'..=b'9'), Some(b'-' | b'0'..=b'9')) => {
            Ok(normalized_decimal(a)? == normalized_decimal(b)?)
        }
        _ => Ok(a == b),
    }
}

struct PreparedInput {
    json: String,
    generation_reset: bool,
    materialization_reset: bool,
}

fn prepare_input(old: Option<(&str, Option<&str>, &str)>, input: &Value) -> Result<PreparedInput> {
    let fresh = serde_json::to_string(input)?;
    let fields = object(&fresh)?;
    let new_trigger = nullable_string(fields.get("audit_trigger_fingerprint").copied())?;
    let new_campaign = nullable_string(fields.get("deterministic_campaign_rule").copied())?;
    let Some((old, error, materialization_version)) = old else {
        return Ok(PreparedInput {
            json: fresh,
            generation_reset: false,
            materialization_reset: false,
        });
    };
    let old_fields = object(old)?;
    let old_trigger = nullable_string(old_fields.get("audit_trigger_fingerprint").copied())?;
    let old_campaign = nullable_string(old_fields.get("deterministic_campaign_rule").copied())?;
    let generation_reset = !jsonb_equal(
        old_fields.get("text").copied(),
        fields.get("text").copied(),
        0,
    )? || old_trigger != new_trigger
        || old_campaign.as_ref() != new_campaign.as_ref().or(old_campaign.as_ref())
        || error == Some("audit_not_required");
    let materialization_reset =
        generation_reset || materialization_version != CURRENT_MATERIALIZATION_VERSION;
    let json = if new_campaign.is_none() {
        if let Some(old_campaign) = old_campaign {
            let mut merged = input.clone();
            merged
                .as_object_mut()
                .context("missing incoming audit object")?
                .insert(
                    "deterministic_campaign_rule".into(),
                    Value::String(old_campaign),
                );
            serde_json::to_string(&merged)?
        } else {
            fresh
        }
    } else {
        fresh
    };
    Ok(PreparedInput {
        json,
        generation_reset,
        materialization_reset,
    })
}

impl NativeAuditQueue {
    pub(super) fn checked_plan_generation(
        &self,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
    ) -> Result<i64> {
        ensure!(
            self.chats.contains(&params.chat_id)
                && params.telegram_user_id > 0
                && !params.snapshot_hash.is_empty()
                && !params.prompt_version.is_empty()
                && baseline.generation >= 0,
            "native prepared audit scope or snapshot mismatch"
        );
        baseline
            .generation
            .checked_add(1)
            .context("audit baseline generation exhausted")
    }

    pub(super) async fn require_baseline_layout(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> Result<()> {
        self.require_layout(tx).await?;
        require_native_definition(tx, "table", BASELINE, baseline_ddl()?).await?;
        let mut triggers = tx
            .query(
                "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1 LIMIT 1",
                (BASELINE,),
            )
            .await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected native audit baseline trigger"
        );
        drop(triggers);
        Ok(())
    }

    pub(super) async fn require_plan_baseline(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
    ) -> Result<()> {
        self.require_baseline_layout(tx).await?;
        let mut rows=tx.query("SELECT unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(params.chat_id,params.telegram_user_id)).await?;
        let row = rows
            .next()
            .await?
            .context("missing prepared audit baseline")?;
        ensure!(
            row.get::<i64>(0)? == baseline.generation
                && row.get::<Option<String>>(1)?.as_deref() == baseline.snapshot_hash
                && rows.next().await?.is_none(),
            "stale or duplicate prepared audit baseline"
        );
        drop(rows);
        Ok(())
    }

    pub(super) async fn advance_plan_baseline(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
        generation: i64,
    ) -> Result<()> {
        ensure!(tx.execute("UPDATE telegram_new_user_profile_audits SET unified_audit_snapshot_hash=?3,unified_audit_generation=?4 WHERE chat_id=?1 AND telegram_user_id=?2 AND unified_audit_generation=?5 AND unified_audit_snapshot_hash IS ?6",
            turso::params![params.chat_id,params.telegram_user_id,params.snapshot_hash,generation,baseline.generation,baseline.snapshot_hash]).await?==1,"prepared audit baseline changed");
        Ok(())
    }

    pub(super) async fn enqueue_job_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
        generation: i64,
        at: &str,
    ) -> Result<NativeAuditSnapshotReceipt> {
        let mut prior=tx.query("SELECT input_json,error_kind,materialization_version,generation_fence,materialization_fence,audit_generation FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2 AND snapshot_hash=?3 AND prompt_version=?4",(params.chat_id,params.telegram_user_id,params.snapshot_hash,params.prompt_version)).await?;
        let prepared = if let Some(row) = prior.next().await? {
            let input = row.get::<String>(0)?;
            let error = row.get::<Option<String>>(1)?;
            let version = row.get::<String>(2)?;
            let prepared = prepare_input(
                Some((&input, error.as_deref(), &version)),
                params.input_json,
            )?;
            let generation_fence = row.get::<i64>(3)?;
            let materialization_fence = row.get::<i64>(4)?;
            let previous_generation = row.get::<i64>(5)?;
            ensure!(
                generation_fence >= 0
                    && (!prepared.generation_reset || generation_fence < i64::MAX)
                    && materialization_fence >= 0
                    && (!prepared.materialization_reset || materialization_fence < i64::MAX)
                    && (0..=baseline.generation).contains(&previous_generation)
                    && prior.next().await?.is_none(),
                "native audit fence exhausted or baseline generation inconsistent"
            );
            prepared
        } else {
            prepare_input(None, params.input_json)?
        };
        drop(prior);
        let mut rows=tx.query(
            "INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,
                    avatar_file_id,avatar_file_unique_id,review_threshold,materialization_version,
                    next_attempt_at,materialization_next_attempt_at,created_at,updated_at,audit_generation)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?10,?10,?11)
             ON CONFLICT(chat_id,telegram_user_id,snapshot_hash,prompt_version) DO UPDATE SET
                 status=CASE WHEN ?12 THEN 'pending' ELSE status END,
                 generation_fence=generation_fence+?12,
                 attempts=CASE WHEN ?12 THEN 0 ELSE attempts END,
                 next_attempt_at=CASE WHEN ?12 THEN ?10 ELSE next_attempt_at END,
                 processing_started_at=CASE WHEN ?12 THEN NULL ELSE processing_started_at END,
                 lease_expires_at=CASE WHEN ?12 THEN NULL ELSE lease_expires_at END,
                 error_kind=CASE WHEN ?12 THEN NULL ELSE error_kind END,
                 assessment_json=CASE WHEN ?12 THEN NULL ELSE assessment_json END,
                 provider=CASE WHEN ?12 THEN NULL ELSE provider END,
                 model=CASE WHEN ?12 THEN NULL ELSE model END,
                 completed_at=CASE WHEN ?12 THEN NULL ELSE completed_at END,
                 input_json=excluded.input_json,
                 avatar_file_id=excluded.avatar_file_id,
                 avatar_file_unique_id=excluded.avatar_file_unique_id,
                 review_threshold=excluded.review_threshold,
                 materialization_version=excluded.materialization_version,
                 materialization_status=CASE WHEN ?13 THEN 'pending' ELSE materialization_status END,
                 materialization_fence=materialization_fence+?13,
                 materialization_attempts=CASE WHEN ?13 THEN 0 ELSE materialization_attempts END,
                 materialization_next_attempt_at=CASE WHEN ?13 THEN ?10 ELSE materialization_next_attempt_at END,
                 materialization_processing_started_at=CASE WHEN ?13 THEN NULL ELSE materialization_processing_started_at END,
                 materialization_lease_expires_at=CASE WHEN ?13 THEN NULL ELSE materialization_lease_expires_at END,
                 materialization_error_kind=CASE WHEN ?13 THEN NULL ELSE materialization_error_kind END,
                 materialized_at=CASE WHEN ?13 THEN NULL ELSE materialized_at END,
                 audit_generation=excluded.audit_generation,
                 updated_at=excluded.updated_at
             RETURNING id",
            turso::params![params.chat_id,params.telegram_user_id,params.snapshot_hash,params.prompt_version,
                prepared.json.as_str(),params.avatar_file_id,params.avatar_file_unique_id,params.review_threshold,
                CURRENT_MATERIALIZATION_VERSION,at,generation,i64::from(prepared.generation_reset),i64::from(prepared.materialization_reset)],
        ).await?;
        let job_id = rows
            .next()
            .await?
            .context("prepared audit job missing")?
            .get::<i64>(0)?;
        ensure!(
            job_id > 0 && rows.next().await?.is_none(),
            "invalid prepared audit job ID"
        );
        drop(rows);
        Ok(NativeAuditSnapshotReceipt {
            job_id,
            audit_generation: generation,
            generation_reset: prepared.generation_reset,
            materialization_reset: prepared.materialization_reset,
        })
    }

    /// Store the queued job and advance its existing profile baseline
    /// generation atomically. The caller must supply a previously planned
    /// snapshot and the exact still-current baseline witness. Unlike the
    /// legacy helper, an absent/stale baseline is refused rather than
    /// leaving an orphan generation-zero job.
    #[allow(dead_code)] // Not registered as a full native audit planner.
    pub(crate) async fn enqueue_prepared_snapshot(
        &self,
        params: NewUserAuditJobParams<'_>,
        baseline: AuditBaselineWitness<'_>,
    ) -> Result<NativeAuditSnapshotReceipt> {
        let generation = self.checked_plan_generation(params, baseline)?;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_plan_baseline(&tx, params, baseline).await?;
        let at = canonical_pg_timestamp((self.clock)())?;
        let result = self
            .enqueue_job_on(&tx, params, baseline, generation, &at)
            .await?;
        self.advance_plan_baseline(&tx, params, baseline, generation)
            .await?;
        tx.commit().await?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
