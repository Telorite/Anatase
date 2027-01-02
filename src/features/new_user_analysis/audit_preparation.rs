//! Shared backend-neutral preparation of the existing audit plan. This
//! builds data and fingerprints only; no provider, write, admission, or
//! sanction is triggered by constructing a prepared value.
use super::*;
use chrono::{DateTime, Utc};

#[derive(Debug, Default, Clone)]
pub(crate) struct AuditPriorFacts {
    pub previous_avatar_file_unique_id: Option<String>,
    pub previous_trigger: Option<(String, NewUserAuditStatus, bool)>,
    pub previous_link_message_id: Option<i32>,
    pub first_message_materialized: bool,
}
pub(crate) struct PreparedProfileAudit<'a> {
    pub features: &'a NewUserFeatures,
    pub risk: RiskAnalysis,
    pub analysis_config: NewUserAnalysisConfig,
    pub avatar_changed: bool,
    pub run_audit_job: bool,
    pub job_plan: PreparedJobPlan,
    pub trigger_fingerprint: Option<String>,
    pub input_json: Value,
    pub snapshot_hash: String,
    pub campaign_present: bool,
}

pub(crate) fn prepare_profile_audit<'a>(
    features: &'a NewUserFeatures,
    membership_context: MembershipContext,
    config: &Config,
    snapshot_now: DateTime<Utc>,
    latest_link_evidence: Option<&(i32, Option<String>)>,
    latest_long_message_evidence: Option<&(i32, Option<String>)>,
    prior: &AuditPriorFacts,
) -> anyhow::Result<PreparedProfileAudit<'a>> {
    let analysis_config =
        audit_planner::analysis_config_from_runtime_at(config, snapshot_now.date_naive());
    let is_old_active_user = features.message_count >= analysis_config.old_user_message_threshold;
    let risk = analyze_risk(
        &profile_context::features_for_baseline(features),
        &analysis_config,
        is_old_active_user,
    );
    let avatar_changed = prior.previous_avatar_file_unique_id.as_deref()
        != features.profile_photo_file_unique_id.as_deref();
    let trigger_fingerprint = FingerprintCalculator::trigger(
        features,
        latest_link_evidence,
        latest_long_message_evidence,
    );
    let link_evidence_changed =
        latest_link_evidence.is_some_and(|(id, _)| Some(*id) != prior.previous_link_message_id);
    let fresh_content_changed = trigger_fingerprint
        .as_ref()
        .is_some_and(|fingerprint| match prior.previous_trigger.as_ref() {
            Some((previous, status, has_assessment)) if previous == fingerprint => {
                *status == NewUserAuditStatus::Succeeded && !has_assessment
            }
            _ => true,
        });
    let campaign = deterministic_campaign_from_features(features);
    let plan = AuditPlanner::plan(
        features,
        &risk,
        is_old_active_user,
        avatar_changed,
        fresh_content_changed,
        link_evidence_changed,
        !prior.first_message_materialized && !is_old_active_user,
        trigger_fingerprint.as_deref(),
        prior.previous_trigger.as_ref(),
        campaign.is_some(),
    );
    let job_plan = PreparedJobPlan::from_flags(plan.run_audit_job, plan.same_fingerprint_in_flight);
    let mut input_json = FingerprintCalculator::snapshot(features, &risk, &analysis_config);
    input_json["membership"]["context"] = serde_json::to_value(membership_context)?;
    input_json["audit_trigger_fingerprint"] = trigger_fingerprint
        .clone()
        .map(Value::String)
        .unwrap_or(Value::Null);
    input_json["latest_link_message_id"] = latest_link_evidence
        .map(|(id, _)| Value::from(*id))
        .unwrap_or(Value::Null);
    input_json["latest_long_message_id"] = latest_long_message_evidence
        .map(|(id, _)| Value::from(*id))
        .unwrap_or(Value::Null);
    record_campaign_snapshot(&mut input_json, campaign.as_ref());
    let mut material_revision =
        FingerprintCalculator::material_revision(features, &analysis_config);
    material_revision["membership"]["context"] = serde_json::to_value(membership_context)?;
    let snapshot_hash = FingerprintCalculator::digest(&serde_json::to_vec(&material_revision)?);
    Ok(PreparedProfileAudit {
        features,
        risk,
        analysis_config,
        avatar_changed,
        run_audit_job: plan.run_audit_job,
        job_plan,
        trigger_fingerprint,
        input_json,
        snapshot_hash,
        campaign_present: campaign.is_some(),
    })
}

/// Keep the profile-audit fingerprint distinct from the ordinary link-refresh
/// fingerprint. Both backends use this exact projection of the current state.
pub(crate) fn project_profile_audit_url_observation(
    trigger: Option<&str>,
    latest_link: Option<&(i32, Option<String>)>,
    relationships: &Value,
    promotional: bool,
) -> anyhow::Result<LinkShadowObservation> {
    let analysis = crate::features::url_shadow_projection::UrlShadowProjection::project(
        relationships,
        promotional,
    );
    let material = serde_json::to_vec(&(
        trigger,
        latest_link,
        &relationships["feed_snapshot"]["revision"],
        relationships,
    ))?;
    Ok(LinkShadowObservation {
        source_fingerprint: FingerprintCalculator::digest(&material),
        shadow_score: analysis.suggested_delta,
        analysis: serde_json::to_value(&analysis)?,
    })
}

#[cfg(all(test, feature = "turso-ops"))]
impl PreparedProfileAudit<'_> {
    pub(crate) fn test_projection(&self) -> Value {
        json!({
            "risk_score":self.risk.score,"risk_level":self.risk.level,
            "risk_primary_class":self.risk.primary_class,"risk_class_scores":self.risk.class_scores,
            "risk_labels":self.risk.labels,"risk_reasons":self.risk.reasons,"risk_signals":self.risk.signals,
            "risk_profile":self.analysis_config.risk_profile,"risk_profile_version":self.analysis_config.risk_profile_version,
            "avatar_changed":self.avatar_changed,"run_audit_job":self.run_audit_job,
            "job_plan":format!("{:?}",self.job_plan),"trigger_fingerprint":self.trigger_fingerprint,
            "input":self.input_json,"snapshot_hash":self.snapshot_hash,"campaign_present":self.campaign_present,
        })
    }
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn pg_preparation_for_test(
    pool: &PgPool,
    chat: i64,
    user: i64,
    config: &Config,
    prior: &AuditPriorFacts,
) -> anyhow::Result<Option<(DateTime<Utc>, Value)>> {
    let Some(snapshot) =
        SnapshotLoader::load(pool, chat, user, &config.community.instance.id).await?
    else {
        return Ok(None);
    };
    let latest_link = load_latest_link_evidence(pool, chat, user).await?;
    let latest_long = load_latest_long_message_evidence(pool, chat, user).await?;
    let result = prepare_profile_audit(
        &snapshot.features,
        snapshot.membership_context,
        config,
        snapshot.snapshot_now,
        latest_link.as_ref(),
        latest_long.as_ref(),
        prior,
    )?;
    Ok(Some((snapshot.snapshot_now, result.test_projection())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_url_fingerprint_preserves_existing_wire_tuple() {
        // SHA-256 of the historical exact serialized tuple:
        // ["trigger",[42,"link"],"feed",{"feed_snapshot":{"revision":"feed"},"unique_external_url_count":3,"verified_threat_feed_hit":true}]
        let relationships = json!({
            "feed_snapshot": {"revision":"feed"},
            "unique_external_url_count":3,
            "verified_threat_feed_hit":true,
        });
        let latest = (42, Some("link".to_owned()));
        let projection = project_profile_audit_url_observation(
            Some("trigger"),
            Some(&latest),
            &relationships,
            true,
        )
        .unwrap();
        assert_eq!(
            projection.source_fingerprint,
            "52f6352cbcd47cfc9baeca1eac467001a36040af4c77d43d1cc6d717bba096be"
        );
        assert_eq!(projection.shadow_score, 32);
        let empty = project_profile_audit_url_observation(None, None, &json!({}), false).unwrap();
        assert_eq!(empty.shadow_score, 0);
        assert_ne!(projection.source_fingerprint, empty.source_fingerprint);
    }
}
