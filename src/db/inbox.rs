//! Durable Telegram update inbox: record-before-process with
//! (bot_id, update_id) dedup and startup replay of pending rows.
//! See migrations/20261215180000_telegram_update_inbox.sql for the
//! exact coverage and loss windows (DB-down-at-record can still
//! lose an update; external sends are at-least-once).

use sqlx::PgPool;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxDecision {
    /// This call inserted the row; caller must process now.
    Recorded,
    /// A previous attempt recorded the row but never finished
    /// (crash/outage); caller must process it again (replay).
    ReplayPending,
    /// Already processed successfully; caller must skip.
    AlreadyDone,
}

pub async fn record_update(
    pool: &PgPool,
    bot_id: i64,
    update_id: i64,
    kind: &str,
    staging: serde_json::Value,
) -> anyhow::Result<InboxDecision> {
    let inserted: Option<(i64,)> = sqlx::query_as(
        r#"insert into public.telegram_update_inbox (bot_id, update_id, kind, payload)
           values ($1, $2, $3, $4)
           on conflict (bot_id, update_id) do nothing
           returning bot_id"#,
    )
    .bind(bot_id)
    .bind(update_id)
    .bind(kind)
    .bind(staging.clone())
    .fetch_optional(pool)
    .await?;
    if inserted.is_some() {
        return Ok(InboxDecision::Recorded);
    }
    let status: Option<String> = sqlx::query_scalar(
        "select status from public.telegram_update_inbox where bot_id = $1 and update_id = $2",
    )
    .bind(bot_id)
    .bind(update_id)
    .fetch_optional(pool)
    .await?;
    match status.as_deref() {
        // Dead-lettered rows are terminal for live redelivery too:
        // reprocessing them would resurrect a poison update.
        Some("done") | Some("dead") => Ok(InboxDecision::AlreadyDone),
        Some(_) => {
            sqlx::query(
                "update public.telegram_update_inbox set attempts = attempts + 1 \
                 where bot_id = $1 and update_id = $2 and status = 'pending'",
            )
            .bind(bot_id)
            .bind(update_id)
            .execute(pool)
            .await?;
            Ok(InboxDecision::ReplayPending)
        }
        None => {
            // Deleted between conflict and select (prune race); treat
            // as a fresh record by retrying the insert once.
            sqlx::query(
                r#"insert into public.telegram_update_inbox (bot_id, update_id, kind, payload)
                   values ($1, $2, $3, $4)
                   on conflict (bot_id, update_id) do nothing"#,
            )
            .bind(bot_id)
            .bind(update_id)
            .bind(kind)
            .bind(staging)
            .execute(pool)
            .await?;
            Ok(InboxDecision::Recorded)
        }
    }
}

pub async fn mark_done(pool: &PgPool, bot_id: i64, update_id: i64) -> anyhow::Result<()> {
    sqlx::query(
        "update public.telegram_update_inbox \
         set status = 'done', processed_at = now(), last_error = null \
         where bot_id = $1 and update_id = $2 and status = 'pending'",
    )
    .bind(bot_id)
    .bind(update_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Attempts budget before a pending row is dead-lettered instead of
/// replaying (and re-incurring side effects) on every restart.
pub const MAX_INBOX_ATTEMPTS: i32 = 10;

pub async fn record_failure(
    pool: &PgPool,
    bot_id: i64,
    update_id: i64,
    error_class: &str,
) -> anyhow::Result<()> {
    // Only the error class is stored: no payloads, URLs or raw errors.
    sqlx::query(
        "update public.telegram_update_inbox \
         set attempts = attempts + 1, last_error = $3, \
             status = case when attempts + 1 >= $4 then 'dead' else 'pending' end \
         where bot_id = $1 and update_id = $2 and status = 'pending'",
    )
    .bind(bot_id)
    .bind(update_id)
    .bind(error_class)
    .bind(MAX_INBOX_ATTEMPTS)
    .execute(pool)
    .await?;
    Ok(())
}

pub struct PendingUpdate {
    pub update_id: i64,
    pub kind: String,
    pub payload: serde_json::Value,
}

pub async fn pending_updates(
    pool: &PgPool,
    bot_id: i64,
    limit: i64,
) -> anyhow::Result<Vec<PendingUpdate>> {
    let rows: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(
        "select update_id, kind, payload from public.telegram_update_inbox \
         where bot_id = $1 and status = 'pending' order by update_id limit $2",
    )
    .bind(bot_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(update_id, kind, payload)| PendingUpdate {
            update_id,
            kind,
            payload,
        })
        .collect())
}

/// Prune old archive receipts unless already committed rule progress for
/// the same bot and numeric Telegram update identity is still non-completed.
///
/// This deliberately preserves halted too: its terminal meaning is not
/// yet defined by the rule pin API. The inbox has no independently admitted
/// chat/epoch column; a matching bot/update in any chat therefore retains
/// conservatively. Timer event IDs are separately prefixed.
///
/// This is a guard over the DELETE statement's visible progress, not an
/// atomic receipt/pin admission or owner fence. A rule pin not yet persisted
/// when pruning starts is not covered. The rules table is in the unconditional
/// main migration journal for this branch, even with rules disabled.
pub async fn prune_done(pool: &PgPool, retention_days: i64) -> anyhow::Result<u64> {
    let result = sqlx::query(
        "delete from public.telegram_update_inbox as i \
         where i.status = 'done' and i.processed_at < now() - ($1::bigint * interval '1 day') \
         and not exists (select 1 from public.rule_event_progress as p \
             where p.bot_id = i.bot_id and p.event_id = cast(i.update_id as text) \
             and p.status <> 'completed')",
    )
    .bind(retention_days)
    .execute(pool)
    .await?;
    // Dead-lettered archive rows remain subject to the same rule-progress
    // guard, then age out after 30 days once no non-completed pin is visible.
    let dead = sqlx::query(
        "delete from public.telegram_update_inbox as i \
         where i.status = 'dead' and i.received_at < now() - interval '30 days' \
         and not exists (select 1 from public.rule_event_progress as p \
             where p.bot_id = i.bot_id and p.event_id = cast(i.update_id as text) \
             and p.status <> 'completed')",
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() + dead.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "run against the disposable local test database"]
    async fn inbox_claim_done_replay_and_prune_lifecycle() {
        let url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must be set by scripts/test.sh");
        crate::db::migrate(&sqlx::PgPool::connect(&url).await.unwrap())
            .await
            .unwrap();
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let bot_id = 889_900_777;
        let base = chrono::Utc::now().timestamp_micros();
        let uid = |offset: i64| base + offset;
        sqlx::query("delete from public.telegram_update_inbox where bot_id = $1")
            .bind(bot_id)
            .execute(&pool)
            .await
            .unwrap();

        // First sight: recorded.
        assert_eq!(
            record_update(
                &pool,
                bot_id,
                uid(1),
                "message",
                serde_json::json!({"x": 1})
            )
            .await
            .unwrap(),
            InboxDecision::Recorded
        );
        // Redelivery before processing finished: replay-pending, and
        // the attempts counter moves.
        assert_eq!(
            record_update(
                &pool,
                bot_id,
                uid(1),
                "message",
                serde_json::json!({"x": 1})
            )
            .await
            .unwrap(),
            InboxDecision::ReplayPending
        );
        mark_done(&pool, bot_id, uid(1)).await.unwrap();
        assert_eq!(
            record_update(
                &pool,
                bot_id,
                uid(1),
                "message",
                serde_json::json!({"x": 1})
            )
            .await
            .unwrap(),
            InboxDecision::AlreadyDone
        );

        // Pending rows come back in update_id order for replay.
        record_update(&pool, bot_id, uid(3), "chat_member", serde_json::json!({}))
            .await
            .unwrap();
        record_update(
            &pool,
            bot_id,
            uid(2),
            "message_reaction",
            serde_json::json!({}),
        )
        .await
        .unwrap();
        let pending = pending_updates(&pool, bot_id, 10).await.unwrap();
        assert_eq!(
            pending.iter().map(|p| p.update_id).collect::<Vec<_>>(),
            vec![uid(2), uid(3)]
        );

        // Failure recording keeps the row pending with a class only.
        record_failure(&pool, bot_id, uid(2), "io").await.unwrap();
        let attempts: i32 = sqlx::query_scalar(
            "select attempts from public.telegram_update_inbox where bot_id = $1 and update_id = $2",
        )
        .bind(bot_id)
        .bind(uid(2))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(attempts >= 1);

        // Repeated failures dead-letter the row at the attempts
        // budget; live redelivery of a dead row is a no-op skip.
        record_update(&pool, bot_id, uid(4), "message", serde_json::json!({}))
            .await
            .unwrap();
        for _ in 0..MAX_INBOX_ATTEMPTS {
            record_failure(&pool, bot_id, uid(4), "io").await.unwrap();
        }
        let dead_status: String = sqlx::query_scalar(
            "select status from public.telegram_update_inbox where bot_id = $1 and update_id = $2",
        )
        .bind(bot_id)
        .bind(uid(4))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(dead_status, "dead");
        assert_eq!(
            record_update(&pool, bot_id, uid(4), "message", serde_json::json!({}))
                .await
                .unwrap(),
            InboxDecision::AlreadyDone
        );
        // Backdate the dead row past dead retention; the prune below
        // must remove it along with the old done row.
        sqlx::query(
            "update public.telegram_update_inbox set received_at = now() - interval '31 days' \
             where bot_id = $1 and update_id = $2",
        )
        .bind(bot_id)
        .bind(uid(4))
        .execute(&pool)
        .await
        .unwrap();

        // Prune removes done rows past retention, keeps pending.
        sqlx::query(
            "update public.telegram_update_inbox set processed_at = now() - interval '30 days' \
             where bot_id = $1 and update_id = $2",
        )
        .bind(bot_id)
        .bind(uid(1))
        .execute(&pool)
        .await
        .unwrap();
        prune_done(&pool, 7).await.unwrap();
        let remaining: i64 = sqlx::query_scalar(
            "select count(*) from public.telegram_update_inbox where bot_id = $1",
        )
        .bind(bot_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, 2);

        sqlx::query("delete from public.telegram_update_inbox where bot_id = $1")
            .bind(bot_id)
            .execute(&pool)
            .await
            .unwrap();
    }
}
