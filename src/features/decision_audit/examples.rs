//! Bounded, chat-scoped examples from accounts with a current owner spam label.
use crate::features::new_user_audit::local_cascade::hash_bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, PgPool};

pub(crate) const MAX_EXAMPLES: usize = 5;
const MAX_CANDIDATE_AUTHORS: i64 = 25;
const MAX_MESSAGES_PER_AUTHOR: i64 = 100;
pub(crate) const MAX_SOURCE_CHARS: i32 = 4096;
pub(crate) const MAX_EXAMPLE_CHARS: usize = 280;

const LOAD_SQL: &str = r#"
with latest as (
 select distinct on (chat_id,telegram_user_id)
        chat_id,telegram_user_id,id,label,source,created_at
 from spam_label_events
  where chat_id=$1
  order by chat_id,telegram_user_id,created_at desc,id desc
), candidate_authors as (
 select l.*
 from latest l
 where l.label='spam'
   and l.source in ('owner_manual','owner_review')
   and l.telegram_user_id<>$2
   and l.telegram_user_id<>$7
   and not exists (
     select 1 from telegram_user_profiles p
     where p.telegram_user_id=l.telegram_user_id and p.is_bot
   )
 order by l.created_at desc,l.telegram_user_id
 limit $3
), selected as (
 select l.telegram_user_id as author_id,l.id as label_event_id,m.message_id,
        l.created_at as label_at,m.message_at,m.edited_at,m.text
 from candidate_authors l
 cross join lateral (
   select recent.message_id,recent.created_at as message_at,recent.edited_at,recent.text
   from (
     select m.message_id,m.created_at,m.edited_at,left(m.text,$4) as text,
            m.sender_chat_id,m.deleted_by_bot_at,m.spam_marked_at,m.spam_source
     from telegram_messages m
     where m.chat_id=l.chat_id
       and m.user_id=l.telegram_user_id
       and m.source_channel_id is null
       and m.created_at<=l.created_at
     order by m.created_at desc,m.message_id desc
     limit $5
   ) recent
   where recent.sender_chat_id is null
     and recent.deleted_by_bot_at is null
     and recent.spam_marked_at is not null
     and recent.spam_source='manual_owner_confirmation'
     and (recent.edited_at is null or recent.edited_at<=l.created_at)
     and nullif(trim(recent.text),'') is not null
   order by char_length(recent.text) desc,recent.created_at desc,recent.message_id desc
   limit 1
 ) m
)
select author_id,label_event_id,message_id,label_at,message_at,edited_at,text
from selected
order by label_at desc,author_id
limit $6
"#;

#[derive(Debug, Clone, FromRow)]
struct CorpusRow {
    author_id: i64,
    label_event_id: i64,
    message_id: i32,
    label_at: DateTime<Utc>,
    message_at: DateTime<Utc>,
    edited_at: Option<DateTime<Utc>>,
    text: String,
}

#[derive(Debug, Clone, FromRow)]
struct CurrentText {
    label_event_id: i64,
    text: String,
}

/// Private provenance stored with the immutable Decision input, never sent upstream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExampleSource {
    pub author_id: i64,
    pub label_event_id: i64,
    pub message_id: i32,
    pub source_hash: String,
}

#[derive(Debug, Default)]
pub struct Context {
    pub texts: Vec<String>,
    pub sources: Vec<ExampleSource>,
}

pub async fn load_for_message(
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<Context> {
    let rows = sqlx::query_as::<_, CorpusRow>(LOAD_SQL)
        .bind(chat_id)
        .bind(user_id)
        .bind(MAX_CANDIDATE_AUTHORS)
        .bind(MAX_SOURCE_CHARS)
        .bind(MAX_MESSAGES_PER_AUTHOR)
        .bind(MAX_EXAMPLES as i64)
        .bind(crate::telegram::identity::CHANNEL_SENDER_PROXY_ID)
        .fetch_all(pool)
        .await?;
    Ok(context_from_rows(rows))
}

/// Invalid or revoked example provenance makes the saved Decision snapshot stale.
/// Historical jobs without example fields remain compatible and have no example authority.
pub async fn sources_are_current(
    connection: &mut PgConnection,
    chat_id: i64,
    user_id: i64,
    input: &Value,
) -> anyhow::Result<bool> {
    let (Some(texts_value), Some(sources_value)) = (
        input.get("spam_examples"),
        input.get("_spam_example_sources"),
    ) else {
        return Ok(
            input.get("spam_examples").is_none() && input.get("_spam_example_sources").is_none()
        );
    };
    let (Some(texts), Some(source_values)) = (texts_value.as_array(), sources_value.as_array())
    else {
        return Ok(false);
    };
    if texts.len() != source_values.len() || texts.len() > MAX_EXAMPLES {
        return Ok(false);
    }
    let Ok(sources) =
        serde_json::from_value::<Vec<ExampleSource>>(Value::Array(source_values.clone()))
    else {
        return Ok(false);
    };
    for source in &sources {
        if source.author_id == user_id
            || crate::telegram::identity::is_channel_sender_proxy(source.author_id)
        {
            return Ok(false);
        }
    }
    // Один запрос на всех (unnest по тройкам provenance) вместо цикла по
    // CURRENT_SQL на источник; отсутствие строки = источник отозван.
    let rows = sqlx::query_as::<_, CurrentText>(
        r#"
        select s.label_event_id, left(m.text, $5) as text
        from unnest($2::bigint[], $3::integer[], $4::bigint[])
             as s(label_event_id, message_id, author_id)
        join spam_label_events l
          on l.id = s.label_event_id
         and l.chat_id = $1
         and l.telegram_user_id = s.author_id
        join telegram_messages m
          on m.chat_id = l.chat_id
         and m.user_id = l.telegram_user_id
         and m.message_id = s.message_id
        where l.label = 'spam'
          and l.source in ('owner_manual', 'owner_review')
          and m.source_channel_id is null
          and m.sender_chat_id is null
          and m.deleted_by_bot_at is null
          and m.spam_marked_at is not null
          and m.spam_source = 'manual_owner_confirmation'
          and m.created_at <= l.created_at
          and (m.edited_at is null or m.edited_at <= l.created_at)
          and nullif(trim(m.text), '') is not null
          and not exists (
              select 1 from spam_label_events newer
              where newer.chat_id = l.chat_id
                and newer.telegram_user_id = l.telegram_user_id
                and (newer.created_at, newer.id) > (l.created_at, l.id)
          )
          and not exists (
              select 1 from telegram_user_profiles p
              where p.telegram_user_id = l.telegram_user_id and p.is_bot
          )
        "#,
    )
    .bind(chat_id)
    .bind(
        sources
            .iter()
            .map(|source| source.label_event_id)
            .collect::<Vec<_>>(),
    )
    .bind(
        sources
            .iter()
            .map(|source| source.message_id)
            .collect::<Vec<_>>(),
    )
    .bind(
        sources
            .iter()
            .map(|source| source.author_id)
            .collect::<Vec<_>>(),
    )
    .bind(MAX_SOURCE_CHARS)
    .fetch_all(&mut *connection)
    .await?;
    let current_by_event: std::collections::HashMap<i64, String> = rows
        .into_iter()
        .map(|row| (row.label_event_id, row.text))
        .collect();
    for (text, source) in texts.iter().zip(&sources) {
        let Some(text) = text.as_str() else {
            return Ok(false);
        };
        let Some(current_text_raw) = current_by_event.get(&source.label_event_id) else {
            return Ok(false);
        };
        if hash_bytes(current_text_raw.as_bytes()) != source.source_hash {
            return Ok(false);
        }
        let Some(current_text) = crate::features::new_user_analysis::bounded_audit_text_with_limit(
            Some(current_text_raw),
            MAX_EXAMPLE_CHARS,
        ) else {
            return Ok(false);
        };
        if current_text != text {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn example_provenance_is_private_and_strictly_shaped() {
        let source = ExampleSource {
            author_id: 123,
            label_event_id: 456,
            message_id: 789,
            source_hash: "a".repeat(64),
        };
        let encoded = serde_json::to_value(&source).unwrap();
        assert_eq!(
            serde_json::from_value::<ExampleSource>(encoded.clone()).unwrap(),
            source
        );
        let mut malformed = encoded;
        malformed["unexpected"] = json!(true);
        assert!(serde_json::from_value::<ExampleSource>(malformed).is_err());
    }
}

fn context_from_rows(rows: Vec<CorpusRow>) -> Context {
    let mut context = Context::default();
    for row in rows {
        if crate::telegram::identity::is_channel_sender_proxy(row.author_id) {
            continue;
        }
        let Some(text) = crate::features::new_user_analysis::bounded_audit_text_with_limit(
            Some(&row.text),
            MAX_EXAMPLE_CHARS,
        ) else {
            continue;
        };
        context.texts.push(text);
        context.sources.push(ExampleSource {
            author_id: row.author_id,
            label_event_id: row.label_event_id,
            message_id: row.message_id,
            source_hash: hash_bytes(row.text.as_bytes()),
        });
        // Keep these selected only to make the event/message-time boundary explicit.
        debug_assert!(row.message_at <= row.label_at);
        debug_assert!(row.edited_at.is_none_or(|edited| edited <= row.label_at));
    }
    context
}

#[cfg(feature = "turso-ops")]
pub(crate) async fn load_native(
    c: &turso::Connection,
    chat: i64,
    author: i64,
) -> anyhow::Result<Context> {
    use anyhow::Context as _;
    let mut r=c.query("SELECT l.telegram_user_id,l.id,l.created_at FROM spam_label_events l WHERE l.chat_id=?1 AND l.telegram_user_id<>?2 AND l.telegram_user_id<>?3 AND l.label='spam' AND l.source IN ('owner_manual','owner_review') AND NOT EXISTS(SELECT 1 FROM spam_label_events newer WHERE newer.chat_id=l.chat_id AND newer.telegram_user_id=l.telegram_user_id AND (newer.created_at>l.created_at OR (newer.created_at=l.created_at AND newer.id>l.id))) AND NOT EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=l.telegram_user_id AND p.is_bot=1) ORDER BY l.created_at DESC,l.telegram_user_id LIMIT ?4",turso::params![chat,author,crate::telegram::identity::CHANNEL_SENDER_PROXY_ID,MAX_CANDIDATE_AUTHORS]).await?;
    let mut authors = Vec::new();
    while let Some(row) = r.next().await? {
        authors.push((
            row.get::<i64>(0)?,
            row.get::<i64>(1)?,
            row.get::<String>(2)?,
        ));
    }
    drop(r);
    let mut result = Vec::new();
    let parse = |s: &str| {
        crate::db::turso_time::parse_canonical_timestamp(s)
            .context("noncanonical example timestamp")
    };
    for (author_id, label_event_id, label_at) in authors {
        let mut r=c.query("SELECT message_id,created_at,edited_at,text FROM (SELECT m.message_id,m.created_at,m.edited_at,substr(m.text,1,?4) AS text,m.sender_chat_id,m.deleted_by_bot_at,m.spam_marked_at,m.spam_source FROM telegram_messages m WHERE m.chat_id=?1 AND m.user_id=?2 AND m.source_channel_id IS NULL AND m.created_at<=?3 ORDER BY m.created_at DESC,m.message_id DESC LIMIT ?5) recent WHERE sender_chat_id IS NULL AND deleted_by_bot_at IS NULL AND spam_marked_at IS NOT NULL AND spam_source='manual_owner_confirmation' AND (edited_at IS NULL OR edited_at<=?3) AND nullif(trim(text),'') IS NOT NULL ORDER BY length(text) DESC,created_at DESC,message_id DESC LIMIT 1",turso::params![chat,author_id,label_at.as_str(),i64::from(MAX_SOURCE_CHARS),MAX_MESSAGES_PER_AUTHOR]).await?;
        if let Some(row) = r.next().await? {
            result.push(CorpusRow {
                author_id,
                label_event_id,
                message_id: i32::try_from(row.get::<i64>(0)?)?,
                label_at: parse(&label_at)?,
                message_at: parse(&row.get::<String>(1)?)?,
                edited_at: row
                    .get::<Option<String>>(2)?
                    .map(|s| parse(&s))
                    .transpose()?,
                text: row.get(3)?,
            });
        }
        if result.len() == MAX_EXAMPLES {
            break;
        }
    }
    Ok(context_from_rows(result))
}
