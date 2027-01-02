//! Narrow staged typed public archive reads from the audited same-owner
//! source, never a generic SQL surface. Only selected visible rows are
//! enriched through the existing sanitized rich/poll projections.
use crate::features::chat_read_api::{
    poll_projection::{EmbeddedPollFields, project_embedded_fields},
    service,
    types::{ChatInteraction, ChatMessage, MessageSort, RecentMessagesRequest},
};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use turso::{Connection, Row};

// Keep visibility equivalent to the canonical PG service. The sent voice
// view also requires an ordinary author, independently of forward admission.
const BASE: &str = r#"
SELECT m.message_id,m.user_id,m.via_bot_id,p.first_name,p.last_name,p.username,
       m.is_forwarded,m.text,m.has_photo,m.has_video,m.has_document,m.has_audio,
       m.has_voice,m.has_sticker,m.has_animation,
       transcript.cleaned_text,m.reply_to_message_id,m.created_at,
       m.raw_json,m.poll_options,m.poll_snapshot_at,m.poll_delta_at,m.poll_origin,
       m.poll_update_id IS NOT NULL,
       (m.user_id IS NOT NULL OR m.sender_chat_id IS NOT NULL)
FROM telegram_messages m
LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
LEFT JOIN voice_transcription_jobs transcript ON transcript.chat_id=m.chat_id
 AND transcript.message_id=m.message_id AND transcript.status='sent'
 AND (m.user_id IS NOT NULL OR m.sender_chat_id IS NOT NULL)
WHERE m.chat_id=?1 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL
"#;

fn boolean(row: &Row, col: usize) -> anyhow::Result<bool> {
    match row.get::<i64>(col)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => anyhow::bail!("invalid audited public archive boolean"),
    }
}
fn timestamp(value: &str) -> anyhow::Result<DateTime<Utc>> {
    crate::db::turso_time::parse_canonical_timestamp(value)
        .context("invalid canonical public archive timestamp")
}
fn nullable_timestamp(row: &Row, col: usize) -> anyhow::Result<Option<DateTime<Utc>>> {
    row.get::<Option<String>>(col)?
        .as_deref()
        .map(timestamp)
        .transpose()
}

/// Shared DTO rendering and safe optional enrichments. A direct rich page
/// is strict (the canonical getter returns an error on an invalid typed
/// rich object). List/context enrichment tolerates historical malformed
/// optional payloads like the canonical read API; never emit the raw JSON.
fn message(
    chat_id: i64,
    row: &Row,
    rich_page: Option<(usize, usize)>,
) -> anyhow::Result<(ChatMessage, bool, bool)> {
    let message_id = i32::try_from(row.get::<i64>(0)?)?;
    let username = row.get::<Option<String>>(5)?.filter(|s| !s.is_empty());
    let joined = [row.get::<Option<String>>(3)?, row.get::<Option<String>>(4)?]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    let author = if !joined.is_empty() {
        joined
    } else {
        username
            .clone()
            .unwrap_or_else(|| "Неизвестный пользователь".into())
    };
    let raw_string = row.get::<String>(18)?;
    let raw: Value = serde_json::from_str(&raw_string)?;
    let (extra, forwarded_from) = super::metadata::derived_raw_facts(Some(&raw_string))?;
    let ordinary = boolean(row, 24)?;
    let mut rich_failed = false;
    let mut poll_failed = false;
    let rich = if ordinary && raw.get("rich_message").is_some_and(Value::is_object) {
        let rich =
            serde_json::from_value::<teloxide::types::RichMessage>(raw["rich_message"].clone());
        match (rich, rich_page) {
            (Ok(rich), page) => {
                let (offset, limit) = page.unwrap_or((
                    0,
                    crate::telegram::rich_content::PUBLIC_RICH_PAGE_MAX_BLOCKS,
                ));
                Some(crate::telegram::rich_content::public_projection(
                    &rich, offset, limit,
                ))
            }
            (Err(err), Some(_)) => return Err(err.into()),
            (Err(err), None) => {
                crate::engine::diagnose("native_mcp_optional_rich", &anyhow::Error::from(err));
                rich_failed = true;
                None
            }
        }
    } else {
        None
    };
    let poll = if ordinary && raw.get("poll").is_some_and(Value::is_object) {
        let projected = (|| {
            let overlay = row
                .get::<Option<String>>(19)?
                .as_deref()
                .map(serde_json::from_str::<Value>)
                .transpose()?;
            let origin = row.get::<Option<String>>(22)?;
            project_embedded_fields(EmbeddedPollFields {
                poll: &raw["poll"],
                option_overlay: overlay.as_ref(),
                snapshot_at: nullable_timestamp(row, 20)?,
                last_delta_at: nullable_timestamp(row, 21)?,
                origin: origin.as_deref(),
                has_poll_update: boolean(row, 23)?,
            })
        })();
        match projected {
            Ok(value) => value,
            Err(err) => {
                crate::engine::diagnose("native_mcp_poll_projection", &err);
                poll_failed = true;
                None
            }
        }
    } else {
        None
    };
    let preview = |s: &str| anatase_engine_api::first_chars(s, service::MAX_MESSAGE_PREVIEW_CHARS);
    Ok((
        ChatMessage {
            message_id,
            user_id: row.get(1)?,
            via_bot_id: row.get(2)?,
            author_name: author.clone(),
            author,
            author_url: service::author_url(username.as_deref()),
            is_forwarded: boolean(row, 6)?,
            forwarded_from,
            text: preview(
                row.get::<Option<String>>(7)?
                    .as_deref()
                    .unwrap_or("[медиа без текста]"),
            ),
            rich_message: rich,
            poll,
            media: service::media_flags([
                Some(boolean(row, 8)?),
                Some(boolean(row, 9)?),
                Some(boolean(row, 10)?),
                Some(boolean(row, 11)?),
                Some(boolean(row, 12)?),
                Some(boolean(row, 13)?),
                Some(boolean(row, 14)?),
                Some(extra[0]),
                Some(extra[1]),
            ]),
            transcription: row.get::<Option<String>>(15)?.as_deref().map(preview),
            reply_to_message_id: row.get::<Option<i64>>(16)?.map(i32::try_from).transpose()?,
            created_at: timestamp(&row.get::<String>(17)?)?.to_rfc3339(),
            relevance: 0,
            source_id: service::source_id(message_id),
            message_url: service::message_url(chat_id, message_id),
        },
        rich_failed,
        poll_failed,
    ))
}

// The canonical list enrichment omits the entire optional projection when
// one item is malformed. Preserve that response contract rather than
// accidentally making a partially valid rich/poll page appear complete.
fn omit_failed_projections(rows: &mut [ChatMessage], rich_failed: bool, poll_failed: bool) {
    for row in rows {
        if rich_failed {
            row.rich_message = None;
        }
        if poll_failed {
            row.poll = None;
        }
    }
}

pub(super) async fn recent(
    conn: &Connection,
    chat_id: i64,
    req: &RecentMessagesRequest,
) -> anyhow::Result<Vec<ChatMessage>> {
    let order = if req.sort == MessageSort::Oldest {
        "m.created_at ASC,m.message_id ASC"
    } else {
        "m.created_at DESC,m.message_id DESC"
    };
    let sql = format!(
        r#"{BASE}
      AND (m.user_id IS NOT NULL OR m.sender_chat_id IS NOT NULL OR (?2 AND (m.is_forwarded OR m.is_automatic_forward)))
      AND (?2 OR NOT(m.is_forwarded OR m.is_automatic_forward))
      AND (?3 IS NULL OR m.user_id=?3)
      AND (?4 IS NULL OR m.created_at>=?4) AND (?5 IS NULL OR m.created_at<=?5)
      AND (?6 IS NULL OR m.is_automatic_forward=?6) AND (?7 IS NULL OR m.is_forwarded=?7)
      AND (?8 IS NULL OR (m.reply_to_message_id IS NOT NULL)=?8)
      AND (?9 IS NULL OR m.has_links=?9)
      AND (?10 IS NULL OR (m.has_photo OR m.has_video OR m.has_document OR m.has_audio OR m.has_voice OR m.has_sticker OR m.has_animation OR coalesce(json_type(m.raw_json,'$.video_note')='object',0) OR coalesce(json_type(m.raw_json,'$.live_photo')='object',0))=?10)
      AND (?11 IS NULL OR m.has_photo=?11) AND (?12 IS NULL OR m.has_video=?12)
      AND (?13 IS NULL OR m.has_document=?13) AND (?14 IS NULL OR m.has_audio=?14)
      AND (?15 IS NULL OR m.has_voice=?15) AND (?16 IS NULL OR m.has_sticker=?16) AND (?17 IS NULL OR m.has_animation=?17)
      AND (?18 IS NULL OR coalesce(json_type(m.raw_json,'$.video_note')='object',0)=?18)
      AND (?19 IS NULL OR coalesce(json_type(m.raw_json,'$.live_photo')='object',0)=?19)
      ORDER BY {order} LIMIT ?20"#
    );
    let time = |stamp: Option<DateTime<Utc>>| stamp.map(crate::db::turso_time::canonical_timestamp);
    let flag = |v: Option<bool>| v.map(i64::from);
    let limit = req.limit.clamp(1, service::MAX_RESULT_LIMIT);
    let mut rows = conn
        .query(
            &sql,
            turso::params![
                chat_id,
                i64::from(req.include_forwards),
                req.user_id,
                time(req.date_from),
                time(req.date_to),
                flag(req.is_automatic_forward),
                flag(req.is_forwarded),
                flag(req.has_reply),
                flag(req.has_links),
                flag(req.has_media),
                flag(req.has_photo),
                flag(req.has_video),
                flag(req.has_document),
                flag(req.has_audio),
                flag(req.has_voice),
                flag(req.has_sticker),
                flag(req.has_animation),
                flag(req.has_video_note),
                flag(req.has_live_photo),
                limit
            ],
        )
        .await?;
    let mut result = Vec::new();
    let mut rich_failed = false;
    let mut poll_failed = false;
    while let Some(row) = rows.next().await? {
        let (message, rich_error, poll_error) = message(chat_id, &row, None)?;
        result.push(message);
        rich_failed |= rich_error;
        poll_failed |= poll_error;
    }
    omit_failed_projections(&mut result, rich_failed, poll_failed);
    ensure!(
        result.len() <= usize::try_from(limit)?,
        "unexpected recent row count"
    );
    Ok(result)
}

pub(super) async fn context(
    conn: &Connection,
    chat_id: i64,
    message_id: i32,
    before: i64,
    after: i64,
    rich_page: Option<(usize, usize)>,
) -> anyhow::Result<Vec<ChatMessage>> {
    ensure!(
        rich_page.is_none() || (before == 0 && after == 0),
        "rich page only supported for one message"
    );
    let sql = format!(
        "{BASE} AND (m.user_id IS NOT NULL OR m.sender_chat_id IS NOT NULL OR m.is_automatic_forward=1) AND m.message_id BETWEEN ?2 AND ?3 ORDER BY m.message_id ASC"
    );
    let before = i64::from(service::bounded_context_window(before));
    let after = i64::from(service::bounded_context_window(after));
    let mut rows = conn
        .query(
            &sql,
            (
                chat_id,
                i64::from(message_id) - before,
                i64::from(message_id) + after,
            ),
        )
        .await?;
    let mut result = Vec::new();
    let mut rich_failed = false;
    let mut poll_failed = false;
    while let Some(row) = rows.next().await? {
        let (message, rich_error, poll_error) = message(chat_id, &row, rich_page)?;
        result.push(message);
        rich_failed |= rich_error;
        poll_failed |= poll_error;
    }
    omit_failed_projections(&mut result, rich_failed, poll_failed);
    ensure!(
        result.len() <= usize::try_from(before + after + 1)?,
        "unexpected context row count"
    );
    Ok(result)
}

// Canonical context/thread visibility differs from recent/search's
// include_forwards policy: automatic forwards are visible, ordinary
// forwarded messages retain their author, senderless nonautomatic rows
// are excluded. All edge and hydration reads use the same fixed scope.
const VISIBLE_EDGE: &str = "chat_id=?1 AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL AND (user_id IS NOT NULL OR sender_chat_id IS NOT NULL OR is_automatic_forward=1)";
const VISIBLE_PARENT: &str =
    "(m.user_id IS NOT NULL OR m.sender_chat_id IS NOT NULL OR m.is_automatic_forward=1)";
const MAX_THREAD_ANCESTORS: usize = 5;
const MAX_THREAD_DESCENDANT_DEPTH: usize = 3;
const MAX_THREAD_CHILDREN: i64 = 5;
const MAX_THREAD_ROWS: usize = 20;

#[derive(Clone, Copy)]
struct Edge {
    id: i32,
    parent: Option<i32>,
    created_at: DateTime<Utc>,
}
fn edge(row: &Row) -> anyhow::Result<Edge> {
    Ok(Edge {
        id: i32::try_from(row.get::<i64>(0)?)?,
        parent: row.get::<Option<i64>>(1)?.map(i32::try_from).transpose()?,
        created_at: timestamp(&row.get::<String>(2)?)?,
    })
}
async fn find_edge(conn: &Connection, chat_id: i64, mid: i32) -> anyhow::Result<Option<Edge>> {
    let sql = format!(
        "SELECT message_id,reply_to_message_id,created_at FROM telegram_messages WHERE {VISIBLE_EDGE} AND message_id=?2"
    );
    let mut rows = conn.query(&sql, (chat_id, mid)).await?;
    let result = rows.next().await?.as_ref().map(edge).transpose()?;
    ensure!(
        rows.next().await?.is_none(),
        "duplicate scoped message edge"
    );
    Ok(result)
}
async fn child_edges(
    conn: &Connection,
    chat_id: i64,
    mid: i32,
    limit: i64,
) -> anyhow::Result<Vec<Edge>> {
    let sql = format!(
        "SELECT message_id,reply_to_message_id,created_at FROM telegram_messages WHERE {VISIBLE_EDGE} AND reply_to_message_id=?2 ORDER BY created_at ASC,message_id ASC LIMIT ?3"
    );
    let mut rows = conn.query(&sql, (chat_id, mid, limit)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(edge(&row)?);
    }
    ensure!(
        result.len() <= usize::try_from(limit)?,
        "thread edge limit exceeded"
    );
    Ok(result)
}
async fn hydrate_one(
    conn: &Connection,
    chat_id: i64,
    mid: i32,
) -> anyhow::Result<Option<(ChatMessage, bool, bool)>> {
    let sql = format!("{BASE} AND {VISIBLE_PARENT} AND m.message_id=?2");
    let mut rows = conn.query(&sql, (chat_id, mid)).await?;
    let item = rows
        .next()
        .await?
        .as_ref()
        .map(|row| message(chat_id, row, None))
        .transpose()?;
    ensure!(
        rows.next().await?.is_none(),
        "duplicate scoped archive message"
    );
    Ok(item)
}

/// Canonical PG ancestors/descendants UNION semantics, bounded explicitly
/// even for cyclic historical rows. Deduplicate only the result set;
/// traversing at each depth preserves the PG recursive UNION ALL behavior.
/// A source transaction encloses graph discovery, truncation and hydration.
pub(super) async fn reply_thread(
    conn: &Connection,
    chat_id: i64,
    mid: i32,
) -> anyhow::Result<(Vec<ChatMessage>, bool)> {
    let Some(root) = find_edge(conn, chat_id, mid).await? else {
        return Ok((Vec::new(), false));
    };
    let mut selected = BTreeMap::from([(root.id, root)]);
    let mut next_parent = root.parent;
    for _ in 0..MAX_THREAD_ANCESTORS {
        let Some(id) = next_parent else {
            break;
        };
        let Some(parent) = find_edge(conn, chat_id, id).await? else {
            break;
        };
        selected.insert(parent.id, parent);
        next_parent = parent.parent;
    }
    let mut frontier = vec![root.id];
    for _ in 0..MAX_THREAD_DESCENDANT_DEPTH {
        let mut next = Vec::new();
        for id in frontier {
            for child in child_edges(conn, chat_id, id, MAX_THREAD_CHILDREN).await? {
                selected.insert(child.id, child);
                next.push(child.id);
            }
        }
        frontier = next;
        if frontier.is_empty() {
            break;
        }
    }
    ensure!(
        selected.len() <= 1 + MAX_THREAD_ANCESTORS + 5 + 25 + 125,
        "canonical thread traversal bound exceeded"
    );
    let mut truncated = selected.len() > MAX_THREAD_ROWS;
    // The PG outside-thread check includes every selected node's visible
    // children (even siblings attached to an included ancestor) and parent.
    // Once the final row cap is exceeded the bool is already true; otherwise
    // N+1 child rows suffice by pigeonhole, avoiding unbounded fan-out reads.
    if !truncated {
        let limit = i64::try_from(selected.len() + 1)?;
        for row in selected.values() {
            if let Some(parent) = row.parent
                && !selected.contains_key(&parent)
                && find_edge(conn, chat_id, parent).await?.is_some()
            {
                truncated = true;
                break;
            }
            if child_edges(conn, chat_id, row.id, limit)
                .await?
                .iter()
                .any(|child| !selected.contains_key(&child.id))
            {
                truncated = true;
                break;
            }
        }
    }
    let mut ordered = selected.into_values().collect::<Vec<_>>();
    ordered.sort_by_key(|row| (row.created_at, row.id));
    ordered.truncate(MAX_THREAD_ROWS);
    let mut messages = Vec::with_capacity(ordered.len());
    let mut rich_failed = false;
    let mut poll_failed = false;
    for edge in ordered {
        let (row, rich, poll) = hydrate_one(conn, chat_id, edge.id)
            .await?
            .context("thread row absent in same snapshot")?;
        rich_failed |= rich;
        poll_failed |= poll;
        messages.push(row);
    }
    omit_failed_projections(&mut messages, rich_failed, poll_failed);
    Ok((messages, truncated))
}

/// The stored reply_to_user_id identifies an interaction independently of
/// whether the target message remains visible. A hidden/missing/foreign
/// target returns replied_to=None, not an omitted child or hidden metadata.
pub(super) async fn user_interactions(
    conn: &Connection,
    chat_id: i64,
    first: i64,
    second: i64,
    limit: i64,
) -> anyhow::Result<Vec<ChatInteraction>> {
    ensure!(first != second, "users must differ");
    let sql = format!(
        "{BASE} AND ((m.user_id=?2 AND m.reply_to_user_id=?3) OR (m.user_id=?3 AND m.reply_to_user_id=?2)) ORDER BY m.created_at DESC,m.message_id DESC LIMIT ?4"
    );
    let limit = limit.clamp(1, service::MAX_RESULT_LIMIT);
    let mut rows = conn.query(&sql, (chat_id, first, second, limit)).await?;
    let mut interactions = Vec::new();
    let mut rich_failed = false;
    let mut poll_failed = false;
    // Drop the streaming cursor before opening child lookups on this same
    // connection. At most the canonical clamped page size is buffered.
    while let Some(row) = rows.next().await? {
        let (message, rich, poll) = message(chat_id, &row, None)?;
        rich_failed |= rich;
        poll_failed |= poll;
        interactions.push(ChatInteraction {
            message,
            replied_to: None,
        });
    }
    drop(rows);
    ensure!(
        interactions.len() <= usize::try_from(limit)?,
        "unexpected interaction row count"
    );
    for interaction in &mut interactions {
        if let Some(mid) = interaction.message.reply_to_message_id
            && let Some((mut parent, rich, poll)) = hydrate_one(conn, chat_id, mid).await?
        {
            rich_failed |= rich;
            poll_failed |= poll;
            // Canonical InteractionRow intentionally exposes no deeper
            // reply chain within the nested replied_to DTO.
            parent.reply_to_message_id = None;
            interaction.replied_to = Some(parent);
        }
    }
    for interaction in &mut interactions {
        omit_failed_projections(
            std::slice::from_mut(&mut interaction.message),
            rich_failed,
            poll_failed,
        );
        if let Some(parent) = interaction.replied_to.as_mut() {
            omit_failed_projections(std::slice::from_mut(parent), rich_failed, poll_failed);
        }
    }
    Ok(interactions)
}
