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

/// Commit-confirmed storage state only; deliberately not an InboxDecision
/// (which authorizes actual processing). No attempt or claim is consumed.
#[cfg(feature = "turso-ops")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Preadmission {
    InsertedPending,
    ExistingPending,
    ExistingTerminal,
}

/// Shared canonical wire serialization for native durable intake. Preserve
/// serde's existing typed Update -> Value -> compact JSON representation.
#[cfg(feature = "turso-ops")]
pub(crate) fn canonical_inbox_update(
    update: &teloxide::types::Update,
) -> anyhow::Result<(serde_json::Value, String)> {
    let canonical = serde_json::to_value(update)?;
    let payload = serde_json::to_string(&canonical)?;
    Ok((canonical, payload))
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

// Shared correlation for ordinary PostgreSQL and legacy embedded inboxes.
// It is deliberately conservative across chats and fail-closed for a NULL
// progress status; versioned actual receipts have a separate owner contract.
macro_rules! ordinary_rule_retention_guard {
    ($delete:literal, $schema:literal) => {
        concat!(
            $delete,
            " and not exists (select 1 from ",
            $schema,
            "rule_event_progress as p",
            " where p.bot_id = i.bot_id and p.event_id = cast(i.update_id as text)",
            " and (p.status <> 'completed' or p.status is null))"
        )
    };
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
    let result = sqlx::query(ordinary_rule_retention_guard!(
        "delete from public.telegram_update_inbox as i \
             where i.status = 'done' and i.processed_at < now() - ($1::bigint * interval '1 day')",
        "public."
    ))
    .bind(retention_days)
    .execute(pool)
    .await?;
    // Dead-lettered archive rows remain subject to the same rule-progress
    // guard, then age out after 30 days once no non-completed pin is visible.
    let dead = sqlx::query(ordinary_rule_retention_guard!(
        "delete from public.telegram_update_inbox as i \
             where i.status = 'dead' and i.received_at < now() - interval '30 days'",
        "public."
    ))
    .execute(pool)
    .await?;
    Ok(result.rows_affected() + dead.rows_affected())
}

/// Opaque authored-synthetic actual inbox binding. Generic inbox methods
/// cannot operate on this mode: only the retained owner's observed intake
/// transaction and checkpoint can record/claim/terminalize its receipts.
/// The wrapper is public solely because InboxStore is public; fields and
/// constructor are crate-private, and it exposes no database or authority.
#[cfg(all(feature = "turso-origin-audit", unix))]
#[derive(Clone)]
pub struct ActualReceiptInboxBinding {
    inner: std::sync::Arc<ActualReceiptInboxInner>,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
struct ActualReceiptInboxInner {
    owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    config: std::sync::Arc<crate::config::Config>,
    bot: i64,
    chat: i64,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualReceiptInboxBinding {
    pub(crate) fn new(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        config: std::sync::Arc<crate::config::Config>,
    ) -> anyhow::Result<Self> {
        let (bot, chat) = owner.verify_state_binding(&config)?;
        anyhow::ensure!(
            bot > 0 && chat < 0 && config.managed_chat_ids().eq([chat]),
            "actual synthetic state owner scope mismatch"
        );
        Ok(Self {
            inner: std::sync::Arc::new(ActualReceiptInboxInner {
                owner,
                config,
                bot,
                chat,
            }),
        })
    }

    pub(crate) fn bot(&self) -> i64 {
        self.inner.bot
    }

    pub(crate) fn matches(&self, other: &Self, bot: Option<i64>) -> bool {
        bot == Some(self.inner.bot) && std::sync::Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn require_config(&self, config: &crate::config::Config) -> anyhow::Result<()> {
        anyhow::ensure!(
            std::ptr::eq(config, self.inner.config.as_ref())
                && config.managed_chat_ids().eq([self.inner.chat]),
            "actual synthetic state configuration changed"
        );
        Ok(())
    }

    pub(crate) fn owner(&self) -> &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner> {
        &self.inner.owner
    }
}

/// Runtime seam for the actual Telegram ingress, replay and retention paths.
/// The application still constructs PostgreSQL by default. A staged caller
/// can inject Turso explicitly; a missing backend never falls back to PG.
#[derive(Clone)]
pub enum InboxStore {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Turso(std::sync::Arc<TursoInbox>),
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualReceipt(ActualReceiptInboxBinding),
}

impl InboxStore {
    pub async fn record_update(
        &self,
        bot: i64,
        update: i64,
        kind: &str,
        payload: serde_json::Value,
    ) -> anyhow::Result<InboxDecision> {
        match self {
            Self::Postgres(pool) => record_update(pool, bot, update, kind, payload).await,
            #[cfg(feature = "turso-ops")]
            Self::Turso(engine) => engine.record_update(bot, update, kind, payload).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualReceipt(_) => {
                anyhow::bail!("actual receipt owner refuses generic inbox operation")
            }
        }
    }

    pub async fn mark_done(&self, bot: i64, update: i64) -> anyhow::Result<()> {
        match self {
            Self::Postgres(pool) => mark_done(pool, bot, update).await,
            #[cfg(feature = "turso-ops")]
            Self::Turso(engine) => engine.mark_done(bot, update).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualReceipt(_) => {
                anyhow::bail!("actual receipt owner refuses generic inbox operation")
            }
        }
    }

    pub async fn record_failure(
        &self,
        bot: i64,
        update: i64,
        error_class: &str,
    ) -> anyhow::Result<()> {
        match self {
            Self::Postgres(pool) => record_failure(pool, bot, update, error_class).await,
            #[cfg(feature = "turso-ops")]
            Self::Turso(engine) => engine.record_failure(bot, update, error_class).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualReceipt(_) => {
                anyhow::bail!("actual receipt owner refuses generic inbox operation")
            }
        }
    }

    pub async fn pending_updates(
        &self,
        bot: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<PendingUpdate>> {
        match self {
            Self::Postgres(pool) => pending_updates(pool, bot, limit).await,
            #[cfg(feature = "turso-ops")]
            Self::Turso(engine) => engine.pending_updates(bot, limit).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualReceipt(_) => {
                anyhow::bail!("actual receipt owner refuses generic inbox operation")
            }
        }
    }

    pub async fn prune_done(&self, retention_days: i64) -> anyhow::Result<u64> {
        match self {
            Self::Postgres(pool) => prune_done(pool, retention_days).await,
            #[cfg(feature = "turso-ops")]
            Self::Turso(engine) => engine.prune_done(retention_days).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualReceipt(_) => {
                anyhow::bail!("actual receipt owner refuses generic inbox operation")
            }
        }
    }
}

// Storage decoding is reusable by future same-transaction data paths. No
// serving consumer is wired yet; do not make a generic lifecycle writer.
#[cfg(feature = "turso-ops")]
mod embedded;
#[cfg(any(all(test, feature = "turso-ops"), feature = "turso-origin-audit"))]
pub(crate) mod receipt_schema;
#[cfg(any(feature = "turso-ops", all(test, feature = "rules")))]
#[allow(dead_code)]
pub(crate) mod versioned_receipt;
#[cfg(feature = "turso-ops")]
pub use embedded::TursoInbox;
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice",
    feature = "ask"
))]
pub(crate) use embedded::claim_stage::StatsReceiptCheckpoint;
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) use embedded::claim_stage::{
    Claim, TextClaimStage, selected_ingress_objects, selected_v9_objects, selected_v10_objects,
    selected_v11_objects, selected_v12_objects,
};
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) use embedded::claim_stage::{
    LegacyInbox, ReceiptCheckpoint, selected_legacy_source_fixture,
};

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
