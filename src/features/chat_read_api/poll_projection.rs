//! Pure reviewed poll projection. No database access, authorization or
//! public transport route lives here. The embedded mapper is staged and
//! MUST only receive a parent already selected by the scoped read layer.
use super::types::{ChatPoll, PollOption};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

/// Exact query used by the existing scoped PostgreSQL read API. Kept in
/// this module so the differential fixture can use the same reviewed views
/// without exporting a direct database reader.
pub const REVIEWED_POLL_SQL: &str = r#"
        select m.message_id,jsonb_build_object(
            'question',m.telegram_poll_question,
            'question_entities',m.telegram_poll_question_entities,
            'description',m.telegram_poll_description,
            'description_entities',m.telegram_poll_description_entities,
            'type',m.telegram_poll_type,
            'is_closed',m.telegram_poll_is_closed,
            'is_anonymous',m.telegram_poll_is_anonymous,
            'allows_multiple_answers',m.telegram_poll_allows_multiple_answers,
            'allows_revoting',m.telegram_poll_allows_revoting,
            'members_only',m.telegram_poll_members_only,
            'has_media',m.telegram_poll_has_media,
            'snapshot_voter_count',m.telegram_poll_total_voter_count,
            'snapshot_at',s.poll_snapshot_at,
            'last_delta_at',s.poll_delta_at,
            'origin',coalesce(s.poll_origin,'unknown'),
            'source',case when s.has_poll_update then 'poll_update'
                          when s.poll_snapshot_at is null then 'legacy_message' else 'message' end,
            'options',coalesce((
                select jsonb_agg(jsonb_build_object(
                    'index',o.option_index,'text',o.option_text,'text_entities',o.option_text_entities,
                    'snapshot_voter_count',o.voter_count
                ) order by o.option_index) from mcp_public.telegram_poll_options o
                where o.chat_id=m.chat_id and o.message_id=m.message_id
            ),'[]'::jsonb))
        from mcp_private.telegram_poll_status s
        join mcp_public.telegram_messages m using(chat_id,message_id)
        where s.chat_id=$1 and s.message_id=any($2) and m.telegram_poll_question is not null
    "#;

/// Shared final projection semantics preserve snapshot counts, open/closed
/// freshness and the public visibility notice from ChatPoll's defaults.
pub fn finalize_reviewed_poll(mut p: ChatPoll) -> ChatPoll {
    if !p.options.is_empty() && p.last_delta_at.is_none() {
        p.snapshot_selection_count = p
            .options
            .iter()
            .map(|o: &PollOption| o.snapshot_voter_count)
            .sum();
    }
    p.freshness = if p.last_delta_at.is_some() {
        "partial_after_snapshot"
    } else if p.is_closed == Some(true) {
        "closed_snapshot"
    } else if p.snapshot_at.is_none() {
        "unknown_age"
    } else {
        "open_snapshot"
    }
    .to_owned();
    if p.freshness == "closed_snapshot" {
        p.total_voter_count = p.snapshot_voter_count;
        p.selection_count = p.snapshot_selection_count;
        for option in &mut p.options {
            option.voter_count = option.snapshot_voter_count;
        }
    }
    p
}

pub struct EmbeddedPollFields<'a> {
    pub poll: &'a Value,
    pub option_overlay: Option<&'a Value>,
    pub snapshot_at: Option<DateTime<Utc>>,
    pub last_delta_at: Option<DateTime<Utc>>,
    pub origin: Option<&'a str>,
    pub has_poll_update: bool,
}

// PostgreSQL #>> supplies scalar text. For malformed non-scalar values
// reject instead of serializing arbitrary nested private data.
fn field(v: &Value, key: &str) -> Result<Option<String>> {
    Ok(match v.get(key) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Bool(b)) => Some(b.to_string()),
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(_) => anyhow::bail!("non-scalar reviewed poll field"),
    })
}
fn coalesce(v: &Value, primary: &str, legacy: &str) -> Result<Option<String>> {
    match field(v, primary)? {
        Some(x) => Ok(Some(x)),
        None => field(v, legacy),
    }
}
fn count(text: Option<String>) -> Result<Option<i64>> {
    let Some(text) = text else {
        return Ok(None);
    };
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    Ok(Some(text.parse()?))
}
fn boolean(text: Option<String>) -> Option<bool> {
    match text.as_deref() {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    }
}
fn custom_entities(v: &Value, key: &str) -> Result<Vec<Value>> {
    let mut result = vec![];
    if let Some(items) = v.get(key).and_then(Value::as_array) {
        for e in items {
            if field(e, "type")?.as_deref() != Some("custom_emoji") {
                continue;
            }
            let Some(id) = e.get("custom_emoji_id").filter(|v| !v.is_null()) else {
                continue;
            };
            // Actual Telegram wire fields are scalars; never leak nested
            // values through a malformed offset, length or ID.
            anyhow::ensure!(id.is_string(), "invalid reviewed custom emoji id");
            let mut item = json!({"type":"custom_emoji","custom_emoji_id":id});
            for name in ["offset", "length"] {
                if let Some(value) = e.get(name).filter(|v| !v.is_null()) {
                    anyhow::ensure!(value.is_number(), "invalid reviewed custom emoji position");
                    item[name] = value.clone();
                }
            }
            result.push(item);
        }
    }
    Ok(result)
}

/// Staged projection of an ALREADY AUTHORIZED stored parent. This pure
/// conversion exposes only the same allowlisted scalar/emoji metadata as
/// the PostgreSQL views; it cannot fetch or authorize a message.
pub fn project_embedded_fields(fields: EmbeddedPollFields<'_>) -> Result<Option<ChatPoll>> {
    let p = fields.poll;
    if !p.is_object() {
        return Ok(None);
    }
    let Some(question) = field(p, "question")? else {
        return Ok(None);
    };
    let raw_options = p.get("options").and_then(Value::as_array);
    let options = fields
        .option_overlay
        .and_then(Value::as_array)
        .or(raw_options)
        .or_else(|| p.get("answers").and_then(Value::as_array));
    let mut projected = vec![];
    if let Some(options) = options {
        for (index, o) in options.iter().enumerate() {
            projected.push(
                json!({"index":i32::try_from(index)?,"text":coalesce(o,"text","option")?,
                "text_entities":custom_entities(o,"text_entities")?,
                "snapshot_voter_count":count(coalesce(o,"voter_count","voters")?)?}),
            );
        }
    }
    let has_media = p.get("media").is_some_and(Value::is_object)
        || p.get("explanation_media").is_some_and(Value::is_object)
        || raw_options.is_some_and(|options| {
            options
                .iter()
                .any(|o| o.get("media").is_some_and(Value::is_object))
        });
    // Deserialize the same reviewed field object as the PG read path. This
    // preserves ChatPoll's existing default visibility and unset totals.
    let dto: ChatPoll = serde_json::from_value(json!({
        "question":question,"question_entities":custom_entities(p,"question_entities")?,
        "description":field(p,"description")?,"description_entities":custom_entities(p,"description_entities")?,
        "type":field(p,"type")?,"is_closed":boolean(coalesce(p,"is_closed","closed")?),
        "is_anonymous":boolean(field(p,"is_anonymous")?),
        "allows_multiple_answers":boolean(field(p,"allows_multiple_answers")?),
        "allows_revoting":field(p,"allows_revoting")?.as_deref()==Some("true"),
        "members_only":field(p,"members_only")?.as_deref()==Some("true"),
        "has_media":has_media,"snapshot_voter_count":count(coalesce(p,"total_voter_count","total_voters")?)?,
        "snapshot_at":fields.snapshot_at,"last_delta_at":fields.last_delta_at,
        "origin":fields.origin.unwrap_or("unknown"),"source":if fields.has_poll_update{"poll_update"}
            else if fields.snapshot_at.is_none(){"legacy_message"}else{"message"},
        "options":projected,
    }))?;
    Ok(Some(finalize_reviewed_poll(dto)))
}
