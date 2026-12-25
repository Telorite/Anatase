//! Poll updates have no chat id. Resolve only stored, eligible messages and
//! lock them in deterministic order. Voter state never enters the public DTO.
use anyhow::Result;
pub mod answer_store;
pub mod inbox_store;
pub mod maintenance_store;
pub mod projection_store;
use inbox_store::{PollInbox, StagedPollEvent};
use projection_store::{
    PollProjectionStore, ReplayProgress, apply_action, apply_live_update, decode_action, origin,
};
use serde_json::Value;
use sqlx::{Connection, PgConnection, PgPool};
use teloxide::types::{Message, Poll, Update, UpdateKind};

// A parent and its events share a transaction-scoped lock even before a
// telegram_messages row exists. Never use a message id alone as the key.
async fn lock(c: &mut PgConnection, key: &str) -> Result<()> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 87211))")
        .bind(key)
        .execute(c)
        .await?;
    Ok(())
}

// Acquire locks before the message upsert. Event workers take these locks
// before SELECT FOR UPDATE, so a concurrent edit must use the same order.
pub(super) async fn lock_parent(c: &mut PgConnection, msg: &Message) -> Result<()> {
    if let Some(poll) = msg.poll() {
        lock(c, &format!("poll:{}", poll.id.0)).await?;
        lock(c, &format!("option:{}:{}", msg.chat.id.0, msg.id.0)).await?;
    }
    Ok(())
}

// Replay error taxonomy:
// - Transient: retry later (connection loss, deadlock/serialization,
//   resource exhaustion, lock/statement timeouts incl. 55P03, pool
//   failures). The event stays in the inbox; replay defers the rest.
// - InvalidPayload: deterministic for this stored payload (serde
//   mismatches, data/integrity SQLSTATEs 22/23). Quarantine the event.
// - InfrastructureUnknown: anything else from the database (schema
//   mismatches, unexpected codes). Keep the event unquarantined and
//   defer, exactly like Transient, but diagnose distinctly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayErrorClass {
    Transient,
    InvalidPayload,
    InfrastructureUnknown,
}

fn classify_sqlstate(code: &str) -> ReplayErrorClass {
    if code.starts_with("08")
        || code.starts_with("40")
        || code.starts_with("53")
        || code.starts_with("57")
        || code == "55P03"
    {
        ReplayErrorClass::Transient
    } else if code.starts_with("22") || code.starts_with("23") {
        ReplayErrorClass::InvalidPayload
    } else {
        ReplayErrorClass::InfrastructureUnknown
    }
}

fn classify_replay_error(err: &anyhow::Error) -> ReplayErrorClass {
    let Some(sql) = err.downcast_ref::<sqlx::Error>() else {
        return ReplayErrorClass::InvalidPayload;
    };
    match sql.as_database_error().and_then(|e| e.code()) {
        Some(code) => classify_sqlstate(&code),
        None => {
            if matches!(
                sql,
                sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed
            ) {
                ReplayErrorClass::Transient
            } else {
                ReplayErrorClass::InfrastructureUnknown
            }
        }
    }
}

async fn replay(c: &mut PgConnection, msg: &Message, poll: &Poll) -> Result<ReplayProgress> {
    let chat = msg.chat.id.0;
    let mid = msg.id.0;
    let keys = [
        format!("poll:{}", poll.id.0),
        format!("option:{chat}:{mid}"),
    ];
    let rows = c.pending(&keys).await?;
    let mut progress = ReplayProgress::default();
    for StagedPollEvent {
        target,
        seq,
        bot_id: bot,
        event,
        expired,
    } in rows
    {
        if expired {
            tracing::warn!(seq, "expired poll event skipped on replay");
        } else {
            let mut item = c.begin().await?;
            match replay_one(&mut item, msg, poll, seq, bot, event).await {
                Ok(()) => item.commit().await?,
                Err(err) => {
                    // A failed rollback means the connection itself is
                    // gone; the parent transaction cannot commit either
                    // and the caller surfaces that honestly. Never let
                    // the rollback error mask the original diagnosis.
                    if let Err(rollback_err) = item.rollback().await {
                        crate::engine::diagnose("poll_replay", &err);
                        let rollback_anyhow = anyhow::Error::new(rollback_err);
                        crate::engine::diagnose("poll_replay_rollback", &rollback_anyhow);
                        tracing::warn!(
                            seq,
                            "poll replay savepoint rollback failed; deferring to maintainer"
                        );
                        progress.deferred = true;
                        return Ok(progress);
                    }
                    crate::engine::diagnose("poll_replay", &err);
                    // Transient and infrastructure-unknown failures defer
                    // the rest of the replay to maintain() instead of
                    // rolling back the parent message that triggered it.
                    // The current and later rows stay in the inbox (not
                    // deleted below, not quarantined).
                    if classify_replay_error(&err) != ReplayErrorClass::InvalidPayload {
                        tracing::warn!(seq, "poll replay deferred for retry by maintainer");
                        progress.deferred = true;
                        return Ok(progress);
                    }
                    c.quarantine(&target, seq).await?;
                    progress.quarantined += 1;
                    tracing::warn!(seq, "quarantined unusable poll event");
                    continue;
                }
            }
        }
        c.consume(&target, seq).await?;
        progress.consumed += 1;
    }
    Ok(progress)
}

async fn replay_one(
    c: &mut PgConnection,
    msg: &Message,
    poll: &Poll,
    seq: i64,
    bot: Option<i64>,
    event: Value,
) -> Result<()> {
    let action = decode_action(msg, poll, seq, bot, event)?;
    apply_action(c, msg, seq, action).await
}

// Older writers can commit a parent without draining its inbox.
pub async fn maintain(pool: &PgPool, config: &crate::config::Config) -> Result<()> {
    let chats = config
        .managed_chat_ids()
        .filter(|id| config.chat_allows(*id, |c| c.ingest))
        .collect::<Vec<_>>();
    maintenance_store::maintain_scoped_pg(pool, &chats).await?;
    Ok(())
}

pub fn spawn(
    workers: &mut crate::features::jobs::worker::WorkerSupervisor,
    pool: PgPool,
    config: std::sync::Arc<crate::config::Config>,
) {
    spawn_maintenance(workers, move || {
        let pool = pool.clone();
        let config = config.clone();
        async move { maintain(&pool, &config).await }
    });
}

/// One PollInbox timer and health lane, shared by the existing PostgreSQL
/// registration and the explicitly selected local owner. No independent
/// native database handle or second cadence.
pub(crate) fn spawn_maintenance<F, Fut>(
    workers: &mut crate::features::jobs::worker::WorkerSupervisor,
    mut operation: F,
) where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    use crate::features::jobs::worker::{WorkerId, run_interval_worker};
    workers.spawn(WorkerId::PollInbox, move |shutdown| async move {
        run_interval_worker(
            WorkerId::PollInbox,
            shutdown,
            std::time::Duration::from_secs(60),
            true,
            false,
            || {
                let result = operation();
                async move {
                    match result.await {
                        Ok(()) => None,
                        Err(err) => {
                            crate::engine::diagnose("poll_inbox", &err);
                            Some("poll_inbox_maintenance_failed")
                        }
                    }
                }
            },
        )
        .await;
    });
}

/// Archive transaction callback. Caller must already hold the parent locks
/// and have persisted the actual message row in this transaction.
pub async fn on_message(
    c: &mut PgConnection,
    msg: &Message,
    outgoing: bool,
    update: Option<i64>,
) -> Result<()> {
    if let Some(poll) = msg.poll() {
        c.set_parent_projection(msg.chat.id.0, msg.id.0, origin(msg, outgoing))
            .await?;
        if msg.forward_origin().is_none() && !msg.chat.is_private() {
            replay(c, msg, poll).await?;
        }
        return Ok(());
    }
    projection_store::apply_option(c, msg, update).await
}

// Rebuild against the latest complete wire snapshot. Tombstones also fence
// late adds. A service event never supplies a new aggregate voter count.
async fn refresh_options(c: &mut PgConnection, chat: i64, message: i32) -> Result<()> {
    let options: Value = sqlx::query_scalar(
        "select public.telegram_poll_overlay(chat_id,message_id,raw_json->'poll')
        from telegram_messages where chat_id=$1 and message_id=$2",
    )
    .bind(chat)
    .bind(message)
    .fetch_one(&mut *c)
    .await?;
    sqlx::query("update telegram_messages set poll_options=$3,poll_delta_at=now(),
        text=public.telegram_poll_text(raw_json->'poll',$3),updated_at=now() where chat_id=$1 and message_id=$2")
        .bind(chat).bind(message).bind(options).execute(c).await?;
    Ok(())
}

pub async fn apply_update(
    pool: &PgPool,
    update: &Update,
    bot: i64,
    allowed: impl Fn(i64) -> bool,
) -> Result<usize> {
    let id = match &update.kind {
        UpdateKind::Poll(p) => &p.id,
        UpdateKind::PollAnswer(a) => &a.poll_id,
        _ => return Ok(0),
    };
    let mut tx = pool.begin().await?;
    let key = format!("poll:{}", id.0);
    lock(&mut tx, &key).await?;
    let changed = apply_live_update(&mut *tx, update, bot, allowed).await?;
    tx.commit().await?;
    Ok(changed)
}

async fn apply_snapshot(
    c: &mut PgConnection,
    chat: i64,
    message: i32,
    seq: i64,
    poll: &Poll,
) -> Result<()> {
    sqlx::query("delete from telegram_poll_option_events where chat_id=$1 and message_id=$2 and (update_id is null or update_id<=$3)")
        .bind(chat).bind(message).bind(seq).execute(&mut *c).await?;
    let pending: bool = sqlx::query_scalar(
        "select exists(select from telegram_poll_option_events where chat_id=$1 and message_id=$2)",
    )
    .bind(chat)
    .bind(message)
    .fetch_one(&mut *c)
    .await?;
    sqlx::query(
        "update telegram_messages set raw_json=jsonb_set(raw_json,'{poll}',$3),
        text=public.telegram_poll_text($3,null),poll_options=null,poll_update_id=$4,
        poll_snapshot_at=now(),updated_at=now(),poll_delta_at=case when exists(
            select from telegram_poll_answers where chat_id=$1 and message_id=$2 and update_id>$4
        ) then poll_delta_at end where chat_id=$1 and message_id=$2",
    )
    .bind(chat)
    .bind(message)
    .bind(serde_json::to_value(poll)?)
    .bind(seq)
    .execute(&mut *c)
    .await?;
    if pending {
        refresh_options(c, chat, message).await?;
    }
    Ok(())
}

#[cfg(test)]
mod replay_classification_tests {
    use super::{ReplayErrorClass, classify_replay_error, classify_sqlstate};

    #[test]
    fn pool_and_io_failures_are_transient_but_payload_errors_are_not() {
        assert_eq!(
            classify_replay_error(&anyhow::Error::new(sqlx::Error::PoolTimedOut)),
            ReplayErrorClass::Transient
        );
        assert_eq!(
            classify_replay_error(&anyhow::Error::new(sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            )))),
            ReplayErrorClass::Transient
        );
        // Serde/deserialize failures arrive as plain anyhow errors: the
        // stored payload is deterministically unusable and quarantines.
        assert_eq!(
            classify_replay_error(&anyhow::anyhow!(
                "poll event did not match authorized parent"
            )),
            ReplayErrorClass::InvalidPayload
        );
    }

    #[test]
    fn sqlstate_classes_cover_lock_timeout_and_unknown_infrastructure() {
        // 55P03 lock_not_available (lock_timeout) must defer, not quarantine.
        assert_eq!(classify_sqlstate("55P03"), ReplayErrorClass::Transient);
        assert_eq!(classify_sqlstate("40001"), ReplayErrorClass::Transient);
        assert_eq!(classify_sqlstate("40P01"), ReplayErrorClass::Transient);
        assert_eq!(classify_sqlstate("57014"), ReplayErrorClass::Transient);
        assert_eq!(classify_sqlstate("08006"), ReplayErrorClass::Transient);
        assert_eq!(classify_sqlstate("22P02"), ReplayErrorClass::InvalidPayload);
        assert_eq!(classify_sqlstate("23505"), ReplayErrorClass::InvalidPayload);
        assert_eq!(
            classify_sqlstate("42P01"),
            ReplayErrorClass::InfrastructureUnknown
        );
        assert_eq!(
            classify_sqlstate("58000"),
            ReplayErrorClass::InfrastructureUnknown
        );
    }
}
