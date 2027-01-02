//! Ordinary scoped audit input, using one archive read snapshot.
//! Does not create assessments, authorize actions, or select a runtime owner.
use super::*;
use crate::features::new_user_analysis::{
    audit_activity_native::{AuthoredAuditActivity, authored_activity_on, latest_long_evidence_on},
    audit_profile_native::{AuditProfileFacts, profile_facts_on},
};

const PROFILE_SCHEMA: &str = include_str!(
    "../../../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
);
const PROFILE_FACT_TABLES: &[&str] = &[
    "telegram_profile_identity_observations",
    "shared_spam_reputation",
    "telegram_chat_member_events",
    "telegram_chat_member_snapshots",
];
async fn require_profile_fact_tables(conn: &Connection) -> anyhow::Result<()> {
    for table in PROFILE_FACT_TABLES {
        let prefix = format!("CREATE TABLE {table} (");
        let expected = PROFILE_SCHEMA
            .split(';')
            .map(str::trim)
            .find(|s| s.starts_with(&prefix))
            .context("missing authored audit profile fact table")?;
        let mut rows = conn
            .query(
                "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?1",
                (*table,),
            )
            .await?;
        let actual = rows
            .next()
            .await?
            .context("missing ordinary audit profile fact table")?
            .get::<String>(0)?;
        ensure!(
            rows.next().await?.is_none() && norm_ddl(expected) == norm_ddl(&actual),
            "incompatible audit profile fact table: {table}"
        );
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
pub(crate) struct OrdinaryAuditSource {
    pub activity: AuthoredAuditActivity,
    pub profile: AuditProfileFacts,
    pub latest_link: Option<(i32, Option<String>)>,
    pub latest_long: Option<(i32, Option<String>)>,
}

impl TursoArchiveRepository {
    #[allow(dead_code)] // Ordinary worker composition is separate from this input.
    pub(crate) async fn ordinary_audit_source(
        &self,
        config: &Config,
        user: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<OrdinaryAuditSource>> {
        ensure!(
            user > 0
                && config.managed_chat_ids().eq(std::iter::once(self.chat_id))
                && config.new_user_audit_enabled
                && config.community.moderation.enabled
                && config.chat_allows(self.chat_id, |c| c.ingest && c.moderation)
                && self.personal_words.is_none()
                && self.url_evidence,
            "ordinary audit source scope mismatch"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "selected archive requires its own audit source gate"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        self.require_archive_triggers(&tx).await?;
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(&tx).await?,
            "missing audit URL evidence layout"
        );
        let Some(activity) = authored_activity_on(&tx, self.chat_id, user, now).await? else {
            tx.commit().await?;
            return Ok(None);
        };
        require_profile_fact_tables(&tx).await?;
        let profile =
            profile_facts_on(&tx, self.chat_id, user, &config.community.instance.id, now).await?;
        let latest_link =
            derived_workers::latest_shadow_link_evidence(&tx, self.chat_id, user, now).await?;
        let latest_long = latest_long_evidence_on(&tx, self.chat_id, user, now).await?;
        tx.commit().await?;
        Ok(Some(OrdinaryAuditSource {
            activity,
            profile,
            latest_link,
            latest_long,
        }))
    }
}
