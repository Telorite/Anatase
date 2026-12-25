//! Source reads only; the relationship algorithm remains shared in the parent.
use super::*;
#[cfg(all(test, feature = "turso-ops"))]
mod native;

pub(super) enum RelationReadSource<'a> {
    Pg(&'a PgPool),
    #[cfg(all(test, feature = "turso-ops"))]
    Native(native::NativeSource<'a>),
}
impl<'a> RelationReadSource<'a> {
    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn native(
        conn: &'a turso::Connection,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Self> {
        Ok(Self::Native(native::NativeSource::new(conn, now).await?))
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(super) async fn native_revision_for_test(
        conn: &'a turso::Connection,
        now: chrono::DateTime<chrono::Utc>,
        gate: &crate::features::search_turso::native_revision::RevisionGate,
    ) -> anyhow::Result<Self> {
        Ok(Self::Native(
            native::NativeSource::new_revision_for_test(conn, now, gate).await?,
        ))
    }
    pub(super) fn unix_now(&self) -> u64 {
        match self {
            Self::Pg(_) => super::unix_now(),
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.unix_now(),
        }
    }
    pub(super) async fn affiliated(
        &self,
        config: &Config,
        chat_id: i64,
    ) -> anyhow::Result<HashSet<i64>> {
        match self {
            Self::Pg(pool) => load_affiliated_peer_ids(pool, config, chat_id).await,
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.affiliated(config, chat_id).await,
        }
    }
    pub(super) async fn resolve_aliases(
        &self,
        usernames: &[String],
    ) -> anyhow::Result<HashMap<String, TelegramUsernameResolution>> {
        match self {
            Self::Pg(pool) => resolve_current_username_aliases(pool, usernames).await,
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.resolve_aliases(usernames).await,
        }
    }
    pub(super) async fn recent_messages(
        &self,
        chat_id: i64,
        telegram_user_id: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<(Option<String>, Value)>> {
        match self {
            Self::Pg(pool) => sqlx::query_as(
                r#"select text, raw_json from telegram_messages
           where chat_id = $1 and user_id = $2 and source_channel_id is null
             and created_at >= now() - interval '24 hours'
           order by created_at desc, message_id desc limit $3"#,
            )
            .bind(chat_id)
            .bind(telegram_user_id)
            .bind(limit)
            .fetch_all(*pool)
            .await
            .map_err(Into::into),
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.recent_messages(chat_id, telegram_user_id, limit).await,
        }
    }
    pub(super) async fn linked_user_rows(
        &self,
        chat_id: i64,
        user_ids: &[i64],
    ) -> anyhow::Result<Vec<LinkedUserSnapshot>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::Pg(pool) => sqlx::query_as(
                r#"select user_row.telegram_user_id,
                      case when member_observed_at >= now() - make_interval(secs => $3)
                           then member_status else null end,
                      case when member_observed_at >= now() - make_interval(secs => $3)
                           then is_present else null end,
                      membership_first_confirmed_at is not null,
                      coalesce(user_row.is_spammer, false), human_label.label
               from telegram_chat_users user_row
               left join lateral (
                    select event.label
                      from public.spam_label_events event
                     where event.chat_id = user_row.chat_id
                       and event.telegram_user_id = user_row.telegram_user_id
                       and event.source in ('owner_review', 'owner_manual', 'legacy_backfill')
                     order by event.created_at desc, event.id desc
                     limit 1
               ) human_label on true
               where user_row.chat_id = $1 and user_row.telegram_user_id = any($2)"#,
            )
            .bind(chat_id)
            .bind(user_ids)
            .bind((30_i64 * 24 * 60 * 60) as f64)
            .fetch_all(*pool)
            .await
            .map_err(Into::into),
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.linked_user_rows(chat_id, user_ids).await,
        }
    }
    pub(super) async fn url_target_rows(
        &self,
        chat_id: i64,
        telegram_user_id: i64,
    ) -> anyhow::Result<Vec<(String, Option<String>, String, bool)>> {
        match self {
            Self::Pg(pool) => sqlx::query_as(
                r#"select evidence.target_sha256::text,
                  min(evidence.host),
                  min(evidence.display_hint),
                  bool_or(evidence.source = 'qr' and evidence.qr_relation = 'external')
           from public.telegram_message_url_evidence evidence
           join public.telegram_messages message
             on message.chat_id = evidence.chat_id and message.message_id = evidence.message_id
           where message.chat_id = $1 and message.user_id = $2
             and message.created_at >= now() - interval '24 hours'
             and evidence.parser_version = $3 and evidence.kind = 'url'
           group by evidence.target_sha256
           order by max(message.created_at) desc
           limit 128"#,
            )
            .bind(chat_id)
            .bind(telegram_user_id)
            .bind(crate::db::url_evidence::URL_EVIDENCE_PARSER_VERSION)
            .fetch_all(*pool)
            .await
            .map_err(Into::into),
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.url_target_rows(chat_id, telegram_user_id).await,
        }
    }
    pub(super) async fn qr_hashes(
        &self,
        chat_id: i64,
        telegram_user_id: i64,
    ) -> anyhow::Result<Vec<String>> {
        match self {
            Self::Pg(pool) => sqlx::query_scalar(
                r#"select evidence.target_sha256::text
               from public.telegram_message_url_evidence evidence
               join public.telegram_messages message
                 on message.chat_id = evidence.chat_id and message.message_id = evidence.message_id
               where message.chat_id = $1 and message.user_id = $2
                 and message.created_at >= now() - interval '24 hours'
                 and evidence.parser_version = $3
                 and evidence.source = 'qr' and evidence.kind = 'url'
               order by message.created_at desc, message.message_id desc
               limit 128"#,
            )
            .bind(chat_id)
            .bind(telegram_user_id)
            .bind(crate::db::url_evidence::URL_EVIDENCE_PARSER_VERSION)
            .fetch_all(*pool)
            .await
            .map_err(Into::into),
            #[cfg(all(test, feature = "turso-ops"))]
            Self::Native(n) => n.qr_hashes(chat_id, telegram_user_id).await,
        }
    }
}
