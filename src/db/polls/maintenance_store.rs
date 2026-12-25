//! Bounded maintenance for archived polls which did not drain their inbox
//! in the parent write transaction. The exact PostgreSQL worker delegates
//! here; embedded maintenance is still an explicit staged call.
use super::{PollInbox, lock, replay};
use anyhow::Result;
use serde_json::Value;
use sqlx::PgPool;
use teloxide::types::Message;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Candidate {
    chat: i64,
    message: i32,
    poll_id: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MaintenanceReport {
    pub expired: u64,
    pub candidates: usize,
    pub valid_parents: usize,
    pub consumed: usize,
    pub quarantined: usize,
    pub deferred_parents: usize,
}
impl MaintenanceReport {
    fn record(&mut self, progress: super::projection_store::ReplayProgress) {
        self.valid_parents += 1;
        self.consumed += progress.consumed;
        self.quarantined += progress.quarantined;
        self.deferred_parents += usize::from(progress.deferred);
    }
}
fn decode_parent(candidate: &Candidate, raw: Value) -> Option<Message> {
    let msg = crate::telegram::entities::deserialize_stored_message(raw).ok()?;
    if msg.chat.id.0 != candidate.chat
        || msg.id.0 != candidate.message
        || msg.chat.is_private()
        || msg.forward_origin().is_some()
        || msg.poll().is_none_or(|p| p.id.0 != candidate.poll_id)
    {
        return None;
    }
    Some(msg)
}

pub async fn maintain_scoped_pg(pool: &PgPool, chats: &[i64]) -> Result<MaintenanceReport> {
    let expired = {
        let mut connection = pool.acquire().await?;
        connection.prune_expired().await?
    };
    let mut report = MaintenanceReport {
        expired,
        ..MaintenanceReport::default()
    };
    if expired > 0 {
        tracing::warn!(expired, "unmatched poll updates expired");
    }
    if chats.is_empty() || !sqlx::query_scalar::<_,bool>(
        "select exists(select from telegram_poll_inbox where rejected_at is null and expires_at>now())")
        .fetch_one(pool).await? {return Ok(report);}
    let parents=sqlx::query_as::<_,(i64,i32,String)>(
        "with keys as materialized (select distinct target from telegram_poll_inbox where rejected_at is null and expires_at>now()
          -- Range-guard option targets before any cast: the regex alone
          -- admits values beyond bigint/integer range, and one corrupt
          -- row must not abort the whole maintainer pass.
          and (target not like 'option:%' or (target ~ '^option:-?[0-9]+:-?[0-9]+$'
               and length(split_part(target,':',2)) <= 18
               and length(split_part(target,':',3)) <= 10))),
        candidates as (
          select m.chat_id,m.message_id,m.raw_json#>>'{poll,id}' as pid from keys k join telegram_messages m
          on m.raw_json#>>'{poll,id}'=substr(k.target,6) where k.target like 'poll:%' and m.raw_json ? 'poll'
          union
          select m.chat_id,m.message_id,m.raw_json#>>'{poll,id}' from keys k join telegram_messages m
          on m.chat_id=case when k.target like 'option:%' then split_part(k.target,':',2)::bigint end
          and m.message_id::bigint=case when k.target like 'option:%' then split_part(k.target,':',3)::bigint end
          where k.target like 'option:%' and m.raw_json ? 'poll')
        select c.* from candidates c join telegram_messages m using(chat_id,message_id)
        where c.chat_id=any($1) and c.pid is not null and not m.is_forwarded
        and m.deleted_by_bot_at is null and m.spam_marked_at is null order by c.chat_id,c.message_id limit 32")
        .bind(chats).fetch_all(pool).await?;
    report.candidates = parents.len();
    for (chat, message, poll_id) in parents {
        let candidate = Candidate {
            chat,
            message,
            poll_id,
        };
        let mut tx = pool.begin().await?;
        lock(&mut tx, &format!("poll:{}", candidate.poll_id)).await?;
        lock(&mut tx, &format!("option:{chat}:{message}")).await?;
        let raw=sqlx::query_scalar::<_,Value>("select raw_json from telegram_messages where chat_id=$1 and message_id=$2
            and raw_json#>>'{poll,id}'=$3 and not is_forwarded and deleted_by_bot_at is null and spam_marked_at is null for update")
            .bind(chat).bind(message).bind(&candidate.poll_id).fetch_optional(&mut *tx).await?;
        if let Some(msg) = raw.and_then(|raw| decode_parent(&candidate, raw)) {
            let progress =
                replay(&mut tx, &msg, msg.poll().expect("checked by decode_parent")).await?;
            tx.commit().await?;
            report.record(progress);
        } else {
            tx.commit().await?;
        }
    }
    Ok(report)
}

#[cfg(feature = "turso-origin-audit")]
#[path = "authored_answer_replay.rs"]
pub(crate) mod authored_answer_replay;

#[cfg(feature = "turso-ops")]
pub mod embedded {
    use super::super::inbox_store::embedded::Transaction;
    use super::super::projection_store::embedded::replay;
    use super::*;
    use crate::db::turso_time::canonical_timestamp;

    /// Deterministic staged maintenance. One committed prune of <=128 rows
    /// and one candidate scan of <=32 parents, then one BEGIN IMMEDIATE
    /// transaction per candidate. Scope is applied before the parent limit.
    /// No transaction commits a partial replay item: the replay layer uses
    /// savepoints and returns a deferral for recoverable storage failures.
    pub async fn maintain(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<MaintenanceReport> {
        maintain_with_personal_words(conn, chats, now, None).await
    }
    pub(crate) async fn maintain_with_personal_words(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        personal_words: Option<&crate::db::personal_words::Activation>,
    ) -> Result<MaintenanceReport> {
        maintain_inner(
            conn,
            chats,
            now,
            personal_words,
            #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn maintain_with_revision_for_test(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        gate: &crate::features::search_turso::native_revision::RevisionGate,
    ) -> Result<MaintenanceReport> {
        anyhow::ensure!(
            chats.len() == 1
                && gate
                    .audited_shadow_plan_for_test()?
                    .shadow_observation_retention,
            "selected32 poll maintenance scope mismatch"
        );
        gate.require_audited_shadow_scope_for_test(chats[0])?;
        maintain_inner(conn, chats, now, None, Some(gate)).await
    }

    pub(super) async fn candidates_on(
        conn: &turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Candidate>> {
        let cutoff = canonical_timestamp(now);
        // Parse only canonical numeric keys. SQLite integer casts saturate
        // or coerce malformed values to zero, so round-trip validation and
        // length guards are required before looking up an archive parent.
        // A noncanonical key could never match replay's canonical key anyway.
        let mut rows=conn.query(
            "WITH keys AS (
                SELECT DISTINCT target FROM telegram_poll_inbox WHERE rejected_at IS NULL AND expires_at>?1
            ), option_parts AS (
                SELECT substr(target,8,instr(substr(target,8),':')-1) AS chat_text,
                       substr(target,8+instr(substr(target,8),':')) AS mid_text
                FROM keys WHERE substr(target,1,7)='option:' AND instr(substr(target,8),':')>0
            ), valid_options AS (
                SELECT CAST(chat_text AS INTEGER) AS chat, CAST(mid_text AS INTEGER) AS mid FROM option_parts
                WHERE length(chat_text) BETWEEN 1 AND 18 AND length(mid_text) BETWEEN 1 AND 10
                AND CAST(CAST(chat_text AS INTEGER) AS TEXT)=chat_text
                AND CAST(CAST(mid_text AS INTEGER) AS TEXT)=mid_text
            ), candidates AS (
                SELECT m.chat_id,m.message_id,CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT) AS pid
                FROM keys k JOIN telegram_messages m ON CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT)=substr(k.target,6)
                WHERE substr(k.target,1,5)='poll:'
                UNION
                SELECT m.chat_id,m.message_id,CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT)
                FROM valid_options k JOIN telegram_messages m ON m.chat_id=k.chat AND m.message_id=k.mid
            )
            SELECT c.chat_id,c.message_id,c.pid FROM candidates c JOIN telegram_messages m
              ON m.chat_id=c.chat_id AND m.message_id=c.message_id
            WHERE c.chat_id IN (SELECT value FROM json_each(?2))
            AND c.pid IS NOT NULL AND NOT m.is_forwarded
            AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL
            ORDER BY c.chat_id,c.message_id LIMIT 32",
            turso::params![cutoff,serde_json::to_string(chats)?]).await?;
        let mut parents = vec![];
        while let Some(r) = rows.next().await? {
            parents.push(Candidate {
                chat: r.get(0)?,
                message: i32::try_from(r.get::<i64>(1)?)?,
                poll_id: r.get(2)?,
            });
        }
        drop(rows);
        Ok(parents)
    }

    pub(super) async fn eligible_parent_on(
        tx: &turso::transaction::Transaction<'_>,
        candidate: &Candidate,
    ) -> Result<Option<Message>> {
        let mut rows = tx
            .query(
                "SELECT raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2
                AND CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?3 AND NOT is_forwarded
                AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL",
                turso::params![
                    candidate.chat,
                    i64::from(candidate.message),
                    candidate.poll_id.as_str()
                ],
            )
            .await?;
        let raw = rows
            .next()
            .await?
            .map(|r| -> Result<Value> { Ok(serde_json::from_str(&r.get::<String>(0)?)?) })
            .transpose()?;
        drop(rows);
        Ok(raw.and_then(|raw| decode_parent(candidate, raw)))
    }

    async fn maintain_inner(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        personal_words: Option<&crate::db::personal_words::Activation>,
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))] revision: Option<
            &crate::features::search_turso::native_revision::RevisionGate,
        >,
    ) -> Result<MaintenanceReport> {
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        if let Some(activation) = personal_words {
            activation.validate(&tx).await?;
        }
        let mut store = Transaction::new(&tx, now)?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if let Some(gate) = revision {
            store = store
                .with_decision_revision_for_test(chats[0], gate)
                .await?;
        }
        let expired = store.prune_expired().await?;
        let now = store.now;
        crate::db::personal_words::ensure_current(&tx, personal_words).await?;
        tx.commit().await?;
        let mut report = MaintenanceReport {
            expired,
            ..MaintenanceReport::default()
        };
        if chats.is_empty() {
            return Ok(report);
        }
        let parents = candidates_on(conn, chats, now).await?;
        report.candidates = parents.len();
        for candidate in parents {
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            if let Some(msg) = eligible_parent_on(&tx, &candidate).await? {
                if let Some(activation) = personal_words {
                    activation.validate(&tx).await?;
                }
                let mut store = Transaction::new(&tx, now)?.with_personal_words(personal_words);
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                if let Some(gate) = revision {
                    store = store
                        .with_decision_revision_for_test(candidate.chat, gate)
                        .await?;
                }
                let progress = replay(&mut store, &msg, |id| chats.contains(&id)).await?;
                crate::db::personal_words::ensure_current(&tx, personal_words).await?;
                tx.commit().await?;
                report.record(progress);
            } else {
                crate::db::personal_words::ensure_current(&tx, personal_words).await?;
                tx.commit().await?;
            }
        }
        Ok(report)
    }
}
