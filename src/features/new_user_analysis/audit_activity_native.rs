//! Ordinary, read-only authored message activity for the audit snapshot.
//! No scoring, action, provider, or runtime admission. The archive owns
//! the checked scope and read transaction.
use super::audit_text_metrics::{self, AuditTextMetrics};
use super::*;
use crate::db::turso_time::parse_canonical_timestamp;
use crate::features::decision_audit::repo::embedded::{
    NATIVE_AUTHORED_CONTENT_SQL, authored_age_seconds,
};
use anyhow::{Context, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use turso::Connection;

/// The exact existing message-derived subset. Profile/identity/reputation,
/// normalized texture and remaining fields still have separate contracts.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct AuthoredAuditActivity {
    pub message_count: i64,
    pub chat_age_sec: Option<i64>,
    pub first_message_id: Option<i32>,
    pub first_message_text: Option<String>,
    pub first_message_reply_context: Option<String>,
    pub last_message_id: Option<i32>,
    pub last_message_text: Option<String>,
    pub reply_count: i64,
    pub link_count: i64,
    pub media_count: i64,
    pub voice_count: i64,
    pub reply_to_channel_post_count: i64,
    pub reply_to_bot_count: i64,
    pub top_level_message_count: i64,
    pub reply_to_comment_count: i64,
    pub message_count_24h: i64,
    pub link_count_24h: i64,
    pub recent_message_texts: Vec<String>,
    pub metrics: AuditTextMetrics,
}

fn timestamp(value: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(value).context("invalid native authored audit activity time")
}

fn nullable_id(row: &turso::Row, i: usize) -> anyhow::Result<Option<i32>> {
    row.get::<Option<i64>>(i)?
        .map(|v| i32::try_from(v).map_err(Into::into))
        .transpose()
}

fn flag(row: &turso::Row, i: usize) -> anyhow::Result<bool> {
    match row.get::<Option<i64>>(i)? {
        None | Some(0) => Ok(false),
        Some(1) => Ok(true),
        _ => anyhow::bail!("invalid native audit activity flag"),
    }
}

fn increment(value: &mut i64, yes: bool) -> anyhow::Result<()> {
    *value = value
        .checked_add(i64::from(yes))
        .context("native audit activity count overflow")?;
    Ok(())
}

#[derive(Debug)]
struct MessagePoint {
    time: DateTime<Utc>,
    id: i32,
    text: Option<String>,
    reply: Option<i32>,
}

// The PG loader and native projection now share the stable archive key
// (created_at, message_id); equal arrival timestamps are routine in imports.
fn consider(point: &mut Option<MessagePoint>, candidate: MessagePoint, first: bool) {
    if point.as_ref().is_none_or(|old| {
        let candidate_key = (candidate.time, candidate.id);
        let old_key = (old.time, old.id);
        if first {
            candidate_key < old_key
        } else {
            candidate_key > old_key
        }
    }) {
        *point = Some(candidate);
    }
}

pub(crate) async fn authored_activity_on(
    conn: &Connection,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<AuthoredAuditActivity>> {
    ensure!(user > 0, "invalid native authored audit user");
    if crate::telegram::identity::is_channel_sender_proxy(user) {
        return Ok(None);
    }
    let mut rows=conn.query("SELECT first_message_id,last_message_id FROM telegram_chat_users WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let mut result = AuthoredAuditActivity {
        first_message_id: nullable_id(&row, 0)?,
        last_message_id: nullable_id(&row, 1)?,
        ..Default::default()
    };
    ensure!(
        rows.next().await?.is_none(),
        "duplicate authored audit subject"
    );
    drop(rows);

    // Check the three comment-job columns used by the PG aggregate rather
    // than accepting an unrelated shadow layout. NULL bot comments remain
    // meaningful to SQL NOT IN and are not filtered away.
    let mut columns = conn
        .query("PRAGMA table_info(post_comment_jobs)", ())
        .await?;
    let mut seen = [false; 3];
    while let Some(row) = columns.next().await? {
        let name = row.get::<String>(1)?;
        let ty = row.get::<String>(2)?;
        let required = row.get::<i64>(3)?;
        let slot = match name.as_str() {
            "discussion_chat_id" => Some((0, 1)),
            "discussion_message_id" => Some((1, 1)),
            "bot_comment_message_id" => Some((2, 0)),
            _ => None,
        };
        if let Some((i, expected_required)) = slot {
            ensure!(
                ty.eq_ignore_ascii_case("INTEGER") && required == expected_required && !seen[i],
                "invalid comment activity schema"
            );
            seen[i] = true;
        }
    }
    ensure!(
        seen.into_iter().all(|v| v),
        "missing comment activity dependency"
    );
    drop(columns);
    let mut invalid=conn.query("SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND (is_automatic_forward NOT IN(0,1) OR has_links NOT IN(0,1) OR has_photo NOT IN(0,1) OR has_video NOT IN(0,1) OR has_document NOT IN(0,1) OR has_audio NOT IN(0,1) OR has_voice NOT IN(0,1) OR has_sticker NOT IN(0,1) OR has_animation NOT IN(0,1) OR NOT json_valid(raw_json) OR json_type(raw_json) IS NOT 'object') LIMIT 1",(chat,user)).await?;
    ensure!(
        invalid.next().await?.is_none(),
        "invalid native authored audit activity shape"
    );
    drop(invalid);

    let cutoff = now
        .checked_sub_signed(TimeDelta::hours(24))
        .context("audit activity cutoff overflow")?;
    let sql=format!("SELECT message_id,created_at,text,reply_to_message_id,has_links,
        (has_photo OR has_video OR has_document OR has_audio OR has_voice OR has_sticker OR has_animation),has_voice,
        reply_to_message_id IN (SELECT discussion_message_id FROM post_comment_jobs WHERE discussion_chat_id=?1),
        reply_to_message_id IN (SELECT bot_comment_message_id FROM post_comment_jobs WHERE discussion_chat_id=?1),
        reply_to_message_id IS NOT NULL AND reply_to_message_id NOT IN (SELECT discussion_message_id FROM post_comment_jobs WHERE discussion_chat_id=?1)
            AND reply_to_message_id NOT IN (SELECT bot_comment_message_id FROM post_comment_jobs WHERE discussion_chat_id=?1)
        FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND {NATIVE_AUTHORED_CONTENT_SQL}");
    let mut rows = conn.query(&sql, (chat, user)).await?;
    let mut first_content: Option<DateTime<Utc>> = None;
    let mut first_text = None;
    let mut last = None;
    let mut recent = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?)?;
        let time = timestamp(&row.get::<String>(1)?)?;
        let text = row.get::<Option<String>>(2)?;
        let reply = nullable_id(&row, 3)?;
        let links = flag(&row, 4)?;
        increment(&mut result.message_count, true)?;
        increment(&mut result.reply_count, reply.is_some())?;
        increment(&mut result.link_count, links)?;
        increment(&mut result.media_count, flag(&row, 5)?)?;
        increment(&mut result.voice_count, flag(&row, 6)?)?;
        increment(&mut result.reply_to_channel_post_count, flag(&row, 7)?)?;
        increment(&mut result.reply_to_bot_count, flag(&row, 8)?)?;
        increment(&mut result.reply_to_comment_count, flag(&row, 9)?)?;
        increment(&mut result.top_level_message_count, reply.is_none())?;
        increment(&mut result.message_count_24h, time >= cutoff)?;
        increment(&mut result.link_count_24h, links && time >= cutoff)?;
        first_content = Some(first_content.map_or(time, |min| min.min(time)));
        if let Some(text) = text.as_ref() {
            ensure!(!text.contains('\0'), "invalid native authored text NUL");
            if !text.trim_matches(' ').is_empty() {
                consider(
                    &mut first_text,
                    MessagePoint {
                        time,
                        id,
                        text: Some(text.clone()),
                        reply,
                    },
                    true,
                );
            }
            recent.push(((time, id), text.clone()));
        }
        consider(
            &mut last,
            MessagePoint {
                time,
                id,
                text,
                reply,
            },
            false,
        );
    }
    drop(rows);
    result.chat_age_sec = first_content
        .map(|created| authored_age_seconds(now, created))
        .transpose()?;
    if let Some(first) = first_text {
        result.first_message_id = Some(first.id);
        result.first_message_text = first.text;
        if let Some(reply) = first.reply {
            let mut rows = conn
                .query(
                    "SELECT text FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
                    (chat, i64::from(reply)),
                )
                .await?;
            if let Some(row) = rows.next().await? {
                result.first_message_reply_context = row.get::<Option<String>>(0)?;
                ensure!(
                    rows.next().await?.is_none(),
                    "ambiguous authored reply parent"
                );
            }
        }
    }
    let last_content_at = last.as_ref().map(|message| message.time);
    if let Some(last) = last {
        result.last_message_id = Some(last.id);
        result.last_message_text = last.text;
    }
    recent.sort_by_key(|r| std::cmp::Reverse(r.0));
    result.recent_message_texts = recent.into_iter().map(|(_, text)| text).collect();
    result.metrics = audit_text_metrics::calculate(
        result.message_count,
        &result.recent_message_texts,
        first_content,
        last_content_at,
    )?;
    Ok(Some(result))
}

/// Real PG loader projection used only by the independent differential test.
/// The native cutoff is the actual transaction timestamp returned by PG.
#[cfg(test)]
pub(crate) async fn pg_authored_activity(
    pool: &PgPool,
    chat: i64,
    user: i64,
    instance: &str,
) -> anyhow::Result<Option<(DateTime<Utc>, AuthoredAuditActivity)>> {
    Ok(SnapshotLoader::load(pool, chat, user, instance)
        .await?
        .map(|snapshot| {
            let f = snapshot.features;
            (
                snapshot.snapshot_now,
                AuthoredAuditActivity {
                    message_count: f.message_count,
                    chat_age_sec: f.chat_age_sec,
                    first_message_id: f.first_message_id,
                    first_message_text: f.first_message_text,
                    first_message_reply_context: f.first_message_reply_context,
                    last_message_id: f.last_message_id,
                    last_message_text: f.last_message_text,
                    reply_count: f.reply_count,
                    link_count: f.link_count,
                    media_count: f.media_count,
                    voice_count: f.voice_count,
                    reply_to_channel_post_count: f.reply_to_channel_post_count,
                    reply_to_bot_count: f.reply_to_bot_count,
                    top_level_message_count: f.top_level_message_count,
                    reply_to_comment_count: f.reply_to_comment_count,
                    message_count_24h: f.message_count_24h,
                    link_count_24h: f.link_count_24h,
                    recent_message_texts: f.recent_message_texts,
                    metrics: AuditTextMetrics {
                        texture: f.text_texture,
                        style: f.message_style,
                        burst_messages_per_min: f.burst_messages_per_min,
                    },
                },
            )
        }))
}

pub(crate) async fn latest_long_evidence_on(
    conn: &Connection,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<(i32, Option<String>)>> {
    let cutoff = now
        .checked_sub_signed(TimeDelta::hours(24))
        .context("native long audit evidence cutoff overflow")?;
    let mut rows=conn.query("SELECT message_id,text,created_at FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND source_channel_id IS NULL AND text IS NOT NULL",(chat,user)).await?;
    let mut latest: Option<(DateTime<Utc>, i32, String)> = None;
    while let Some(row) = rows.next().await? {
        let text = row.get::<String>(1)?;
        ensure!(!text.contains('\0'), "invalid native audit text NUL");
        if text.chars().count() < LONG_FIRST_COMMENT_MIN_CHARS {
            continue;
        }
        let time = timestamp(&row.get::<String>(2)?)?;
        if time < cutoff {
            continue;
        }
        let id = i32::try_from(row.get::<i64>(0)?)?;
        if latest
            .as_ref()
            .is_none_or(|(old_time, old_id, _)| (time, id) > (*old_time, *old_id))
        {
            latest = Some((time, id, text));
        }
    }
    Ok(latest.map(|(_, id, text)| (id, Some(text))))
}

#[cfg(test)]
pub(crate) async fn pg_long_evidence(
    pool: &PgPool,
    chat: i64,
    user: i64,
) -> anyhow::Result<Option<(i32, Option<String>)>> {
    load_latest_long_message_evidence(pool, chat, user).await
}
