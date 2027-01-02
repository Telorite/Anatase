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
            chat_id: self.chat_id,
            telegram_user_id: user,
            snapshot_now: now,
            instance_id: config.community.instance.id.clone(),
            activity,
            profile,
            latest_link,
            latest_long,
        }))
    }
}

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
