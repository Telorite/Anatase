use super::types::{ChatPoll, PollOption};
use sqlx::{PgPool, types::Json};
use std::collections::BTreeMap;

// Only reviewed views cross the read-role boundary. No poll identifiers,
// actor records, explanation media, or quiz solutions in the wire DTO.
pub(super) async fn projections(pool: &PgPool, chat: i64, ids: &[i32]) -> BTreeMap<i32, ChatPoll> {
    match load(pool, chat, ids).await {
        Ok(rows) => rows,
        Err(error) => {
            crate::engine::diagnose("mcp_poll_projection", &error);
            BTreeMap::new()
        }
    }
}

async fn load(pool: &PgPool, chat: i64, ids: &[i32]) -> anyhow::Result<BTreeMap<i32, ChatPoll>> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows=sqlx::query_as::<_,(i32,Json<ChatPoll>)>(r#"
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
    "#).bind(chat).bind(ids).fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|(id, Json(mut p))| {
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
                    option.voter_count = option.snapshot_voter_count
                }
            }
            (id, p)
        })
        .collect())
}
