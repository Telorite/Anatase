//! Read-only same-owner source adapter for the **third** real URL
//! shadow refresh input. No observation writer, queue completion, provider,
//! or startup selection. Reuses the existing exact authored predicate and
//! campaign planner, not a second heuristic.
use super::audit_planner::deterministic_campaign_for_input;
#[cfg(test)]
use super::audit_snapshot::SnapshotLoader;
use crate::db::{
    telegram::{NATIVE_CHAT_USERS_DDL, NATIVE_MESSAGES_DDL, NATIVE_USER_PROFILES_DDL},
    turso_time::parse_canonical_timestamp,
};
use crate::features::decision_audit::repo::embedded::{
    NATIVE_AUTHORED_CONTENT_SQL, authored_age_seconds, require_definition,
};
use anyhow::{Context, ensure};
use chrono::{DateTime, TimeDelta, Utc};
#[cfg(test)]
use sqlx::PgPool;
use turso::Connection;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShadowPromoInputs {
    pub(crate) first_message_text: Option<String>,
    pub(crate) message_count: i64,
    pub(crate) chat_age_sec: Option<i64>,
    pub(crate) recent_message_texts: Vec<String>,
    pub(crate) personal_channel_has_adult_links: bool,
}
impl ShadowPromoInputs {
    pub(crate) fn promotional_content(&self) -> bool {
        deterministic_campaign_for_input(
            self.first_message_text.as_deref(),
            self.message_count,
            self.chat_age_sec,
            self.personal_channel_has_adult_links,
            &self.recent_message_texts,
        )
        .is_some()
            || self.personal_channel_has_adult_links
    }
}
/// Legacy PG SnapshotLoader, not a reimplementation/oracle query. Only the
/// exact fields used by the campaign projection are returned in tests.
#[cfg(test)]
pub(crate) async fn pg_inputs(
    pool: &PgPool,
    chat: i64,
    user: i64,
    instance: &str,
) -> anyhow::Result<Option<ShadowPromoInputs>> {
    Ok(SnapshotLoader::load(pool, chat, user, instance)
        .await?
        .map(|snapshot| {
            let f = snapshot.features;
            ShadowPromoInputs {
                first_message_text: f.first_message_text,
                message_count: f.message_count,
                chat_age_sec: f.chat_age_sec,
                recent_message_texts: f.recent_message_texts.into_iter().take(5).collect(),
                personal_channel_has_adult_links: f.personal_channel_has_adult_links,
            }
        }))
}
fn time(value: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(value).context("invalid native promotional source timestamp")
}
/// Read all actual authored activity (not the recent URL window or newcomer
/// shortcut), with a single transaction time and no caller-provided features.
/// No claim can complete from this context alone.
pub(crate) async fn native_inputs(
    conn: &Connection,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<ShadowPromoInputs>> {
    native_inputs_inner(
        conn,
        chat,
        user,
        now,
        #[cfg(all(test, feature = "search-turso"))]
        None,
    )
    .await
}

#[cfg(all(test, feature = "search-turso"))]
pub(crate) async fn native_inputs_for_revision_test(
    conn: &Connection,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) -> anyhow::Result<Option<ShadowPromoInputs>> {
    gate.require_audited_shadow_scope_for_test(chat)?;
    native_inputs_inner(conn, chat, user, now, Some(gate)).await
}

async fn native_inputs_inner(
    conn: &Connection,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
    #[cfg(all(test, feature = "search-turso"))] gate: Option<
        &crate::features::search_turso::native_revision::RevisionGate,
    >,
) -> anyhow::Result<Option<ShadowPromoInputs>> {
    for (name, ddl) in [
        ("telegram_messages", NATIVE_MESSAGES_DDL),
        ("telegram_chat_users", NATIVE_CHAT_USERS_DDL),
        ("telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
    ] {
        require_definition(conn, "table", name, ddl).await?;
    }
    #[cfg(all(test, feature = "search-turso"))]
    let revision_bound = if let Some(gate) = gate {
        gate.require_writer_tables(
            conn,
            &[
                "telegram_messages",
                "telegram_chat_users",
                "telegram_user_profiles",
            ],
        )
        .await?;
        true
    } else {
        false
    };
    #[cfg(not(all(test, feature = "search-turso")))]
    let revision_bound = false;
    if !revision_bound {
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','telegram_chat_users','telegram_user_profiles') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected native promotional source trigger"
        );
        drop(triggers);
    }
    ensure!(user > 0, "invalid native promotional subject");
    if crate::telegram::identity::is_channel_sender_proxy(user) {
        return Ok(None);
    }
    let mut users = conn
        .query(
            "SELECT 1 FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
            (chat, user),
        )
        .await?;
    if users.next().await?.is_none() {
        return Ok(None);
    }
    ensure!(
        users.next().await?.is_none(),
        "ambiguous native promotional subject"
    );
    drop(users);
    // Native typed archive flags and JSON object shape must be valid; do not
    // silently reclassify malformed imported input as no authored content.
    let mut invalid=conn.query("SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND (is_automatic_forward NOT IN(0,1) OR has_photo NOT IN(0,1) OR has_video NOT IN(0,1) OR has_document NOT IN(0,1) OR has_audio NOT IN(0,1) OR has_voice NOT IN(0,1) OR has_sticker NOT IN(0,1) OR has_animation NOT IN(0,1) OR NOT json_valid(raw_json) OR json_type(raw_json) IS NOT 'object') LIMIT 1",(chat,user)).await?;
    ensure!(
        invalid.next().await?.is_none(),
        "invalid native promotional authored source shape"
    );
    drop(invalid);
    let query = format!(
        "SELECT message_id,created_at,text FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND {NATIVE_AUTHORED_CONTENT_SQL}"
    );
    let mut rows = conn.query(&query, (chat, user)).await?;
    let mut message_count = 0_i64;
    let mut first_content: Option<DateTime<Utc>> = None;
    let mut first_text: Option<(DateTime<Utc>, String, bool)> = None;
    let mut recent = Vec::<((DateTime<Utc>, i32), String)>::new();
    while let Some(row) = rows.next().await? {
        let created = time(&row.get::<String>(1)?)?;
        let id = i32::try_from(row.get::<i64>(0)?)?;
        message_count = message_count
            .checked_add(1)
            .context("native authored count overflow")?;
        first_content = Some(first_content.map_or(created, |old| old.min(created)));
        if let Some(text) = row.get::<Option<String>>(2)? {
            // PG first_msg uses btrim(text) (spaces only). An equal timestamp
            // tie between different nonblank text values is unspecified.
            if !text.trim_matches(' ').is_empty() {
                match first_text.as_mut() {
                    None => first_text = Some((created, text.clone(), false)),
                    Some((old, first, ambiguous)) if created < *old => {
                        *old = created;
                        *first = text.clone();
                        *ambiguous = false;
                    }
                    Some((old, first, ambiguous)) if created == *old && text != *first => {
                        *ambiguous = true
                    }
                    _ => {}
                }
            }
            // PG array_agg removes NULL, not blank strings. Keep the exact
            // five most recent nonnull values by time DESC/id DESC.
            recent.push(((created, id), text));
            recent.sort_by_key(|r| std::cmp::Reverse(r.0));
            recent.truncate(5);
        }
    }
    ensure!(
        !first_text
            .as_ref()
            .is_some_and(|(_, _, ambiguous)| *ambiguous),
        "ambiguous PG first authored text tie"
    );
    drop(rows);
    let chat_age_sec = first_content
        .map(|created| authored_age_seconds(now, created))
        .transpose()?;
    let cutoff = now
        .checked_sub_signed(TimeDelta::days(30))
        .context("native promotional freshness cutoff overflow")?;
    let mut profile=conn.query("SELECT personal_channel_refreshed_at,personal_channel_has_adult_links FROM telegram_user_profiles WHERE telegram_user_id=?",(user,)).await?;
    let adult = if let Some(row) = profile.next().await? {
        let value = row.get::<i64>(1)?;
        ensure!(
            matches!(value, 0 | 1),
            "invalid native personal channel adult flag"
        );
        let fresh = row
            .get::<Option<String>>(0)?
            .map(|v| time(&v))
            .transpose()?
            .is_some_and(|v| v >= cutoff);
        ensure!(
            profile.next().await?.is_none(),
            "ambiguous native promotional profile"
        );
        value == 1 && fresh
    } else {
        false
    };
    Ok(Some(ShadowPromoInputs {
        first_message_text: first_text.map(|(_, text, _)| text),
        message_count,
        chat_age_sec,
        recent_message_texts: recent.into_iter().map(|(_, text)| text).collect(),
        personal_channel_has_adult_links: adult,
    }))
}
