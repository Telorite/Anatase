//! Real PollAnswer lifecycle shared by PostgreSQL live/replay handling and
//! the embedded candidate. Caller serializes by poll key in the parent
//! transaction; no independent commit or fallback is performed here.
use super::inbox_store::{PollInbox, StagedPollEvent};
use anyhow::Result;
use serde_json::json;
use std::future::Future;
use teloxide::types::{MaybeAnonymousUser, Message, Poll, PollAnswer, Update, UpdateKind};

#[derive(Debug, PartialEq, Eq)]
pub struct AnswerTargets {
    /// Eligible answers, including chats the caller may subsequently deny.
    pub candidates: Vec<(i64, i32)>,
    /// A known eligible parent, even if anonymous or owned by another bot,
    /// prevents staging this event for a future unknown poll.
    pub known_parent: bool,
}

pub trait PollAnswerStore: PollInbox {
    fn answer_targets(
        &mut self,
        poll_id: &str,
        bot: i64,
    ) -> impl Future<Output = Result<AnswerTargets>> + Send;
    fn write_answer(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
        answer: &PollAnswer,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub async fn apply_live_answer(
    store: &mut impl PollAnswerStore,
    update: &Update,
    bot: i64,
    allowed: impl Fn(i64) -> bool,
) -> Result<usize> {
    let UpdateKind::PollAnswer(answer) = &update.kind else {
        return Ok(0);
    };
    let seq = i64::from(update.id.0);
    let targets = store.answer_targets(&answer.poll_id.0, bot).await?;
    if targets.candidates.is_empty() && !targets.known_parent {
        store
            .stage(
                &format!("poll:{}", answer.poll_id.0),
                seq,
                Some(bot),
                serde_json::to_value(update)?,
            )
            .await?;
        return Ok(0);
    }
    let mut changed = 0;
    for (chat, message) in targets.candidates {
        if allowed(chat) {
            changed += usize::from(store.write_answer(chat, message, seq, answer).await?);
        }
    }
    Ok(changed)
}

/// Exactly the original PG replay guard on the typed stored message.
pub(super) fn authorized_answer(msg: &Message, poll: &Poll, bot: i64, answer: &PollAnswer) -> bool {
    answer.poll_id == poll.id
        && !poll.is_anonymous
        && msg
            .from
            .as_ref()
            .is_some_and(|u| u.is_bot && i64::try_from(u.id.0) == Ok(bot))
}

/// Drain only an ordered PollAnswer prefix for an existing, stored parent.
/// Non-answer or unrecognized rows stop the prefix; a later snapshot/option
/// implementation must process them in order. Never claim those work items.
pub async fn replay_answer_prefix(
    store: &mut impl PollAnswerStore,
    msg: &Message,
    allowed: impl Fn(i64) -> bool,
) -> Result<usize> {
    let Some(poll) = msg.poll() else {
        return Ok(0);
    };
    let chat = msg.chat.id.0;
    let message = msg.id.0;
    if msg.chat.is_private() || msg.forward_origin().is_some() || !allowed(chat) {
        return Ok(0);
    }
    // Ensure the supplied parent is still stored and answer-eligible before
    // touching any row. This is a staged repository seam, not a maintainer.
    let Some(sender) = msg.from.as_ref().filter(|u| u.is_bot) else {
        return Ok(0);
    };
    let bot = i64::try_from(sender.id.0)?;
    if !store
        .answer_targets(&poll.id.0, bot)
        .await?
        .candidates
        .contains(&(chat, message))
    {
        return Ok(0);
    }
    let keys = [
        format!("poll:{}", poll.id.0),
        format!("option:{chat}:{message}"),
    ];
    let mut processed = 0;
    for StagedPollEvent {
        target,
        seq,
        bot_id,
        event,
        expired,
    } in store.pending(&keys).await?
    {
        // Option and snapshot rows belong to the full replay dispatcher, even
        // when expired. Do not advance past an unported event.
        if target != keys[0] {
            break;
        }
        let Ok(update) = serde_json::from_value::<Update>(event) else {
            break;
        };
        let UpdateKind::PollAnswer(answer) = &update.kind else {
            break;
        };
        if expired {
            store.consume(&target, seq).await?;
        } else if i64::from(update.id.0) != seq
            || bot_id.is_none_or(|sender| !authorized_answer(msg, poll, sender, answer))
        {
            store.quarantine(&target, seq).await?;
        } else {
            store.write_answer(chat, message, seq, answer).await?;
            store.consume(&target, seq).await?;
        }
        processed += 1;
    }
    Ok(processed)
}

fn voter(answer: &PollAnswer) -> Result<(&'static str, i64)> {
    Ok(match &answer.voter {
        MaybeAnonymousUser::User(u) => ("user", i64::try_from(u.id.0)?),
        MaybeAnonymousUser::Chat(ch) => ("chat", ch.id.0),
    })
}

impl PollAnswerStore for sqlx::PgConnection {
    async fn answer_targets(&mut self, poll_id: &str, bot: i64) -> Result<AnswerTargets> {
        let candidates = sqlx::query_as::<_, (i64,i32)>("select chat_id,message_id from telegram_messages
            where raw_json ? 'poll' and raw_json #>> '{poll,id}'=$1 and deleted_by_bot_at is null and spam_marked_at is null
            and not is_forwarded and user_id=$2 and raw_json #>> '{poll,is_anonymous}'='false'
            order by chat_id,message_id for update")
            .bind(poll_id).bind(bot).fetch_all(&mut *self).await?;
        let known_parent = !candidates.is_empty() || sqlx::query_scalar::<_,bool>(
            "select exists(select from telegram_messages where raw_json ? 'poll' and raw_json #>> '{poll,id}'=$1
            and not is_forwarded and spam_marked_at is null and deleted_by_bot_at is null)")
            .bind(poll_id).fetch_one(self).await?;
        Ok(AnswerTargets {
            candidates,
            known_parent,
        })
    }
    async fn write_answer(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
        answer: &PollAnswer,
    ) -> Result<bool> {
        let (kind, id) = voter(answer)?;
        // Empty vectors are durable retractions; never alter snapshot totals.
        let r=sqlx::query("insert into telegram_poll_answers(chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids)
        values($1,$2,$3,$4,$5,$6,$7) on conflict(chat_id,message_id,actor_kind,actor_id) do update set
        update_id=excluded.update_id,option_ids=excluded.option_ids,persistent_ids=excluded.persistent_ids
        where telegram_poll_answers.update_id<excluded.update_id")
            .bind(chat).bind(message).bind(kind).bind(id).bind(seq).bind(json!(answer.option_ids)).bind(json!(answer.option_persistent_ids))
            .execute(&mut *self).await?;
        if r.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query(
            "update telegram_messages set poll_delta_at=now() where chat_id=$1 and message_id=$2
            and (poll_update_id is null or poll_update_id<$3)",
        )
        .bind(chat)
        .bind(message)
        .bind(seq)
        .execute(self)
        .await?;
        Ok(true)
    }
}

#[cfg(feature = "turso-ops")]
pub mod embedded {
    use super::super::inbox_store::embedded::Transaction;
    use super::*;
    use crate::db::turso_time::canonical_timestamp;

    /// The archive owns telegram_messages. Require its real columns, and
    /// create only the child relation. Foreign key enforcement must be ON
    /// on the caller's connection, before any transaction begins.
    pub async fn init(conn: &turso::Connection) -> Result<()> {
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        ensure_foreign_keys(conn).await?;
        // Preparing this query also fails when the archive schema is absent.
        let mut rows = conn.query("SELECT chat_id,message_id,user_id,raw_json,deleted_by_bot_at,
            spam_marked_at,is_forwarded,poll_update_id,poll_delta_at FROM telegram_messages LIMIT 0",()).await?;
        anyhow::ensure!(rows.next().await?.is_none(), "unexpected archive shape");
        drop(rows);
        conn.execute("CREATE TABLE IF NOT EXISTS telegram_poll_answers (
            chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,actor_kind TEXT NOT NULL,
            actor_id INTEGER NOT NULL,update_id INTEGER NOT NULL,
            option_ids TEXT NOT NULL,persistent_ids TEXT NOT NULL,
            PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),
            FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
        )",()).await?;
        let expected = [
            ("chat_id", "INTEGER", 1),
            ("message_id", "INTEGER", 2),
            ("actor_kind", "TEXT", 3),
            ("actor_id", "INTEGER", 4),
            ("update_id", "INTEGER", 0),
            ("option_ids", "TEXT", 0),
            ("persistent_ids", "TEXT", 0),
        ];
        let mut rows = conn
            .query("PRAGMA table_info(telegram_poll_answers)", ())
            .await?;
        for (name, ty, pk) in expected {
            let r = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("incompatible poll answer schema"))?;
            anyhow::ensure!(
                r.get::<String>(1)? == name
                    && r.get::<String>(2)?.eq_ignore_ascii_case(ty)
                    && r.get::<i64>(3)? == 1
                    && r.get::<i64>(5)? == pk,
                "incompatible poll answer schema"
            );
        }
        anyhow::ensure!(
            rows.next().await?.is_none(),
            "incompatible poll answer schema"
        );
        drop(rows);
        let mut rows = conn
            .query("PRAGMA foreign_key_list(telegram_poll_answers)", ())
            .await?;
        let mut links = Vec::new();
        while let Some(r) = rows.next().await? {
            links.push((
                r.get::<i64>(0)?,
                r.get::<String>(2)?,
                r.get::<String>(3)?,
                r.get::<String>(4)?,
                r.get::<String>(6)?,
            ));
        }
        links.sort();
        anyhow::ensure!(
            links
                == vec![
                    (
                        0,
                        "telegram_messages".into(),
                        "chat_id".into(),
                        "chat_id".into(),
                        "CASCADE".into()
                    ),
                    (
                        0,
                        "telegram_messages".into(),
                        "message_id".into(),
                        "message_id".into(),
                        "CASCADE".into()
                    )
                ],
            "poll answer foreign key is missing or incompatible"
        );
        drop(rows);
        let mut rows = conn
            .query("PRAGMA foreign_key_check(telegram_poll_answers)", ())
            .await?;
        anyhow::ensure!(
            rows.next().await?.is_none(),
            "poll answer foreign key violation"
        );
        Ok(())
    }

    pub(in crate::db::polls) async fn ensure_foreign_keys(conn: &turso::Connection) -> Result<()> {
        let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("foreign_keys pragma missing"))?;
        anyhow::ensure!(
            row.get::<i64>(0)? == 1,
            "poll answer connection requires foreign_keys=ON"
        );
        Ok(())
    }

    impl PollAnswerStore for Transaction<'_, '_> {
        async fn answer_targets(&mut self, poll_id: &str, bot: i64) -> Result<AnswerTargets> {
            ensure_foreign_keys(self.conn).await?;
            let mut rows=self.conn.query("SELECT chat_id,message_id FROM telegram_messages
                WHERE CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?1
                AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL AND NOT is_forwarded
                AND user_id=?2 AND (json_type(raw_json,'$.poll.is_anonymous')='false'
                OR json_extract(raw_json,'$.poll.is_anonymous')='false') ORDER BY chat_id,message_id",
                turso::params![poll_id,bot]).await?;
            let mut candidates = Vec::new();
            while let Some(r) = rows.next().await? {
                candidates.push((r.get::<i64>(0)?, i32::try_from(r.get::<i64>(1)?)?));
            }
            drop(rows);
            let known_parent = if !candidates.is_empty() {
                true
            } else {
                let mut rows = self
                    .conn
                    .query(
                        "SELECT EXISTS(SELECT 1 FROM telegram_messages
                    WHERE CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?1 AND NOT is_forwarded
                    AND spam_marked_at IS NULL AND deleted_by_bot_at IS NULL)",
                        turso::params![poll_id],
                    )
                    .await?;
                rows.next()
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing poll parent existence row"))?
                    .get::<i64>(0)?
                    != 0
            };
            Ok(AnswerTargets {
                candidates,
                known_parent,
            })
        }
        async fn write_answer(
            &mut self,
            chat: i64,
            message: i32,
            seq: i64,
            answer: &PollAnswer,
        ) -> Result<bool> {
            ensure_foreign_keys(self.conn).await?;
            let (kind, id) = voter(answer)?;
            let changed=self.conn.execute("INSERT INTO telegram_poll_answers(chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids)
                VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(chat_id,message_id,actor_kind,actor_id) DO UPDATE SET
                update_id=excluded.update_id, option_ids=excluded.option_ids,persistent_ids=excluded.persistent_ids
                WHERE telegram_poll_answers.update_id<excluded.update_id",
                turso::params![chat,i64::from(message),kind,id,seq,serde_json::to_string(&answer.option_ids)?,
                    serde_json::to_string(&answer.option_persistent_ids)?]).await?;
            if changed == 0 {
                return Ok(false);
            }
            self.conn.execute("UPDATE telegram_messages SET poll_delta_at=?3 WHERE chat_id=?1 AND message_id=?2
                AND (poll_update_id IS NULL OR poll_update_id<?4)",
                turso::params![chat,i64::from(message),canonical_timestamp(self.now),seq]).await?;
            Ok(true)
        }
    }
}
