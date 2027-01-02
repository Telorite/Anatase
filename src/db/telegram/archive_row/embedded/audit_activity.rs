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
    pub chat_id: i64,
    pub telegram_user_id: i64,
    pub snapshot_now: DateTime<Utc>,
    pub instance_id: String,
    pub activity: AuthoredAuditActivity,
    pub profile: AuditProfileFacts,
    pub latest_link: Option<(i32, Option<String>)>,
    pub latest_long: Option<(i32, Option<String>)>,
}

impl TursoArchiveRepository {
    fn require_ordinary_audit_scope(&self, config: &Config, user: i64) -> anyhow::Result<()> {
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
        Ok(())
    }

    #[allow(dead_code)] // Ordinary typed storage; owner admission remains separate.
    pub(crate) async fn ordinary_audit_source(
        &self,
        config: &Config,
        user: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<OrdinaryAuditSource>> {
        self.require_ordinary_audit_scope(config, user)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let result = self
            .ordinary_audit_source_on(&tx, config, user, now)
            .await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn ordinary_audit_source_on(
        &self,
        conn: &Connection,
        config: &Config,
        user: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<OrdinaryAuditSource>> {
        self.require_ordinary_audit_scope(config, user)?;
        self.require_layout(conn).await?;
        self.require_archive_triggers(conn).await?;
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(conn).await?,
            "missing audit URL evidence layout"
        );
        read_ordinary_audit_source_on(conn, config, self.chat_id, user, now).await
    }
}

async fn read_ordinary_audit_source_on(
    conn: &Connection,
    config: &Config,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<OrdinaryAuditSource>> {
    let Some(activity) = authored_activity_on(conn, chat, user, now).await? else {
        return Ok(None);
    };
    require_profile_fact_tables(conn).await?;
    let profile = profile_facts_on(conn, chat, user, &config.community.instance.id, now).await?;
    let latest_link = derived_workers::latest_shadow_link_evidence(conn, chat, user, now).await?;
    let latest_long = latest_long_evidence_on(conn, chat, user, now).await?;
    Ok(Some(OrdinaryAuditSource {
        chat_id: chat,
        telegram_user_id: user,
        snapshot_now: now,
        instance_id: config.community.instance.id.clone(),
        activity,
        profile,
        latest_link,
        latest_long,
    }))
}

/// Audit storage alone owns only the four audit data obligations. It reads
/// an exact ordinary archive but is not an archive writer, cannot ingest
/// updates, and must never be treated as an admitted runtime owner.
#[derive(Clone, Copy)]
#[allow(dead_code)]
pub(crate) struct OrdinaryAuditFloors {
    pub message: i64,
    pub edits: i64,
    pub jobs: i64,
    pub reviews: i64,
}
#[allow(dead_code)]
pub(crate) struct OrdinaryProfileAuditStore {
    db: turso::Database,
    chat: i64,
    instance: String,
    floors: OrdinaryAuditFloors,
    decision_profile:
        Option<crate::features::decision_audit::repo::embedded::TursoDecisionRepository>,
}
impl OrdinaryProfileAuditStore {
    #[allow(dead_code)]
    pub(crate) fn new(
        db: turso::Database,
        config: &Config,
        chat: i64,
        floors: OrdinaryAuditFloors,
    ) -> anyhow::Result<Self> {
        let store = Self {
            db,
            chat,
            instance: config.community.instance.id.clone(),
            floors,
            decision_profile: None,
        };
        store.require_scope(config)?;
        Ok(store)
    }
    fn require_scope(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            self.instance == config.community.instance.id
                && config.managed_chat_ids().eq(std::iter::once(self.chat))
                && config.new_user_audit_enabled
                && config.community.moderation.enabled
                && config.chat_allows(self.chat, |c| c.ingest && c.moderation),
            "ordinary audit storage scope mismatch"
        );
        Ok(())
    }
    /// Validate the read dependencies, not the independent archive writer
    /// admission. Read access cannot be construed as permission to ingest
    /// into a file containing other, still-unported derived projections.
    async fn require_read_layout(&self, conn: &Connection) -> anyhow::Result<()> {
        require_native(
            conn,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.floors.message,
        )
        .await?;
        require_native(
            conn,
            "telegram_message_edits",
            NATIVE_EDITS_DDL,
            self.floors.edits,
        )
        .await?;
        identity::require_layout(conn).await?;
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(conn).await?,
            "missing ordinary audit URL evidence layout"
        );
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','telegram_message_edits','telegram_user_profiles','telegram_username_aliases','telegram_chat_users','telegram_profile_refresh_intents','telegram_profile_identity_observations','shared_spam_reputation','telegram_chat_member_events','telegram_chat_member_snapshots','telegram_message_url_evidence','telegram_message_url_evidence_runs','post_comment_jobs') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected ordinary audit source trigger"
        );
        Ok(())
    }
    #[allow(dead_code)]
    pub(crate) async fn materialize(
        &self,
        config: &Config,
        user: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    ) -> anyhow::Result<
        Option<crate::features::new_user_audit::repo::native::planned::PreparedJobReceipt>,
    > {
        self.materialize_with_clock(config, user, feed, Utc::now)
            .await
    }
    pub(super) async fn materialize_with_clock(
        &self,
        config: &Config,
        user: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
        clock: impl FnOnce() -> DateTime<Utc>,
    ) -> anyhow::Result<
        Option<crate::features::new_user_audit::repo::native::planned::PreparedJobReceipt>,
    > {
        use crate::features::new_user_audit::repo::native::NativeAuditQueue;
        self.require_scope(config)?;
        ensure!(user > 0, "invalid ordinary audit subject");
        let queue =
            NativeAuditQueue::from_database(self.db.clone(), config, self.floors.jobs).await?;
        let mut conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let now = clock();
        self.require_read_layout(&tx).await?;
        let result = self
            .materialize_on(&tx, &queue, config, user, feed, now)
            .await?;
        if result.is_some() {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        Ok(result)
    }

    async fn materialize_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        queue: &crate::features::new_user_audit::repo::native::NativeAuditQueue,
        config: &Config,
        user: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
        now: DateTime<Utc>,
    ) -> anyhow::Result<
        Option<crate::features::new_user_audit::repo::native::planned::PreparedJobReceipt>,
    > {
        use crate::features::new_user_analysis::bounded_audit_text;
        use crate::features::new_user_audit::repo::native::review_sync::PreparedOrdinaryEffects;
        let Some(source) = read_ordinary_audit_source_on(tx, config, self.chat, user, now).await?
        else {
            return Ok(None);
        };
        let full = source.into_full_snapshot();
        let preview = bounded_audit_text(full.features.first_message_text.as_deref());
        let prior = queue
            .ordinary_prior_on(tx, self.chat, user, preview.as_deref())
            .await?;
        let prepared = full.prepare_audit(config, &prior.facts)?;
        let relationships = crate::features::url_relations::native_link_relationship_summary_on(
            tx, now, config, self.chat, user, feed,
        )
        .await?;
        let at = crate::db::turso_time::canonical_pg_timestamp(now)?;
        let receipt = queue
            .persist_prepared_ordinary_audit_with_effects_on(
                tx,
                PreparedOrdinaryEffects {
                    prepared: &prepared,
                    expected: prior.witness(),
                    review_floor: self.floors.reviews,
                    latest_link: full.latest_link.as_ref(),
                    relationships: &relationships,
                },
                &at,
            )
            .await?;
        Ok(Some(receipt))
    }
}

mod audit_intent;
mod profile_refresh;
#[cfg(test)]
pub(super) use audit_intent::OrdinaryIntentOutcome;
#[cfg(test)]
pub(super) use profile_refresh::{OrdinaryAvatarRefreshOutcome, OrdinaryDecisionRefreshOutcome};

/// The complete typed source projection, before planner selection or any
/// mutation. The IDs and evidence are retained from the scoped read itself.
#[allow(dead_code)] // Not yet an admitted ordinary native audit worker.
pub(crate) struct FullOrdinaryAuditSource {
    pub snapshot_now: DateTime<Utc>,
    pub instance_id: String,
    pub features: teloxide_antispam::signals::NewUserFeatures,
    pub membership_context: crate::db::membership::MembershipContext,
    pub latest_link: Option<(i32, Option<String>)>,
    pub latest_long: Option<(i32, Option<String>)>,
}

impl OrdinaryAuditSource {
    #[allow(dead_code)] // Production audit-worker composition remains separate.
    pub(crate) fn into_full_snapshot(self) -> FullOrdinaryAuditSource {
        let a = self.activity;
        let p = self.profile;
        FullOrdinaryAuditSource {
            snapshot_now: self.snapshot_now,
            instance_id: self.instance_id,
            features: teloxide_antispam::signals::NewUserFeatures {
                chat_id: self.chat_id,
                telegram_user_id: self.telegram_user_id,
                first_seen_at: p.first_seen_at,
                last_seen_at: p.last_seen_at,
                account_seen_age_sec: p.account_seen_age_sec,
                chat_age_sec: a.chat_age_sec,
                first_message_id: a.first_message_id,
                last_message_id: a.last_message_id,
                message_count: a.message_count,
                reply_count: a.reply_count,
                link_count: a.link_count,
                media_count: a.media_count,
                voice_count: a.voice_count,
                reply_to_channel_post_count: a.reply_to_channel_post_count,
                reply_to_bot_count: a.reply_to_bot_count,
                top_level_message_count: a.top_level_message_count,
                reply_to_comment_count: a.reply_to_comment_count,
                message_count_24h: a.message_count_24h,
                link_count_24h: a.link_count_24h,
                burst_messages_per_min: a.metrics.burst_messages_per_min,
                first_message_text: a.first_message_text,
                first_message_reply_context: a.first_message_reply_context,
                last_message_text: a.last_message_text,
                recent_message_texts: a.recent_message_texts,
                text_texture: a.metrics.texture,
                message_style: a.metrics.style,
                id_rank_ratio: p.id_rank_ratio,
                username: p.username,
                username_reuse_count: p.reuse.username,
                username_reuse_spammer_count: p.reuse.username_spammer,
                local_spammer_identity: p.local_spammer_identity,
                shared_spammer_identity: p.shared_spammer_identity,
                lols_spammer_identity: false,
                first_name: p.first_name,
                last_name: p.last_name,
                display_name: p.display_name,
                display_name_reuse_count: p.reuse.display_name,
                display_name_reuse_spammer_count: p.reuse.display_name_spammer,
                is_bot: p.is_bot,
                is_premium: p.is_premium,
                language_code: p.language_code,
                bio: p.bio,
                profile_photo_file_id: p.profile_photo_file_id,
                profile_photo_file_unique_id: p.profile_photo_file_unique_id,
                profile_photo_count: p.profile_photo_count,
                profile_photo_reuse_count: p.profile_photo_reuse_count,
                profile_photo_width: p.profile_photo_width,
                profile_photo_height: p.profile_photo_height,
                emoji_status_custom_emoji_id: p.emoji_status_custom_emoji_id,
                profile_accent_color_id: p.profile_accent_color_id,
                personal_channel_chat_id: p.personal_channel_chat_id,
                personal_channel_title: p.personal_channel_title,
                personal_channel_title_reuse_count: p.reuse.personal_channel_title,
                personal_channel_title_reuse_spammer_count: p.reuse.personal_channel_title_spammer,
                identity_snapshot_count: p.identity_snapshot_count,
                identity_display_name_count: p.identity_display_name_count,
                identity_username_count: p.identity_username_count,
                personal_channel_username: p.personal_channel_username,
                personal_channel_message_count: p.personal_channel_message_count,
                personal_channel_last_message_id: p.personal_channel_last_message_id,
                personal_channel_last_message_at: p.personal_channel_last_message_at,
                personal_channel_last_text: p.personal_channel_last_text,
                personal_channel_has_adult_links: p.personal_channel_has_adult_links,
                personal_channel_refreshed_at: p.personal_channel_refreshed_at,
                personal_channel_fetch_error: p.personal_channel_fetch_error,
                member_status: p.member_status,
                member_is_present: p.member_is_present,
                member_is_admin: p.member_is_admin,
                join_event_seen: p.join_event_seen,
                invite_link: p.invite_link,
                via_chat_folder_invite_link: p.via_chat_folder_invite_link,
            },
            membership_context: p.membership_context,
            latest_link: self.latest_link,
            latest_long: self.latest_long,
        }
    }
}

impl FullOrdinaryAuditSource {
    /// Build a pure plan using real ordinary source facts and independently
    /// loaded prior observations. This grants no permission to persist or
    /// apply the plan, and is not a worker registration.
    #[allow(dead_code)]
    pub(crate) fn prepare_audit<'a>(
        &'a self,
        config: &Config,
        prior: &crate::features::new_user_analysis::audit_preparation::AuditPriorFacts,
    ) -> anyhow::Result<
        crate::features::new_user_analysis::audit_preparation::PreparedProfileAudit<'a>,
    > {
        ensure!(
            self.instance_id == config.community.instance.id
                && config
                    .managed_chat_ids()
                    .eq(std::iter::once(self.features.chat_id))
                && config.new_user_audit_enabled
                && config.community.moderation.enabled
                && config.chat_allows(self.features.chat_id, |c| c.ingest && c.moderation),
            "ordinary audit preparation scope mismatch"
        );
        crate::features::new_user_analysis::audit_preparation::prepare_profile_audit(
            &self.features,
            self.membership_context,
            config,
            self.snapshot_now,
            self.latest_link.as_ref(),
            self.latest_long.as_ref(),
            prior,
        )
    }
}
