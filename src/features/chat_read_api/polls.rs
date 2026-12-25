use super::poll_projection::{REVIEWED_POLL_SQL, finalize_reviewed_poll};
use super::types::ChatPoll;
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
    let rows = sqlx::query_as::<_, (i32, Json<ChatPoll>)>(REVIEWED_POLL_SQL)
        .bind(chat)
        .bind(ids)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|(id, Json(p))| (id, finalize_reviewed_poll(p)))
        .collect())
}
