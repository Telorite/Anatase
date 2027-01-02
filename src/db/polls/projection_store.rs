//! Transaction-local poll snapshot and option projection contract. The
//! archive owns the parent message and its transaction; this module never
//! creates or commits telegram_messages.
use super::answer_store::{PollAnswerStore, apply_live_answer, authorized_answer};
#[cfg(feature = "turso-ops")]
use super::inbox_store::{PollInbox, StagedPollEvent};
use anyhow::Result;
use serde_json::{Value, json};
use std::future::Future;
use teloxide::types::{Message, MessageKind, Poll, PollAnswer, Update, UpdateKind};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReplayProgress {
    pub consumed: usize,
    pub quarantined: usize,
    pub deferred: bool,
}

pub trait PollProjectionStore: PollAnswerStore {
    fn snapshot_targets(
        &mut self,
        poll_id: &str,
    ) -> impl Future<Output = Result<Vec<(i64, i32, Option<i64>)>>> + Send;
    fn option_target(
        &mut self,
        chat: i64,
        message: i32,
    ) -> impl Future<Output = Result<Option<(String, Option<i64>)>>> + Send;
    fn parent_snapshot_is_new(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn lock_option(&mut self, key: &str) -> impl Future<Output = Result<()>> + Send;
    fn set_parent_projection(
        &mut self,
        chat: i64,
        message: i32,
        origin: &str,
    ) -> impl Future<Output = Result<()>> + Send;
    fn write_snapshot(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
        poll: &Poll,
    ) -> impl Future<Output = Result<()>> + Send;
    fn write_option(&mut self, change: OptionChange<'_>)
    -> impl Future<Output = Result<()>> + Send;
}

pub struct OptionChange<'a> {
    pub chat: i64,
    pub message: i32,
    pub persistent_id: &'a str,
    pub service_id: i32,
    pub update_id: Option<i64>,
    pub data: Option<Value>,
}

pub async fn apply_live_update(
    store: &mut impl PollProjectionStore,
    update: &Update,
    bot: i64,
    allowed: impl Fn(i64) -> bool,
) -> Result<usize> {
    let UpdateKind::Poll(poll) = &update.kind else {
        return apply_live_answer(store, update, bot, allowed).await;
    };
    let seq = i64::from(update.id.0);
    let targets = store.snapshot_targets(&poll.id.0).await?;
    if targets.is_empty() {
        store
            .stage(
                &format!("poll:{}", poll.id.0),
                seq,
                Some(bot),
                serde_json::to_value(update)?,
            )
            .await?;
        return Ok(0);
    }
    let mut changed = 0;
    for (chat, message, last) in targets {
        if allowed(chat) && last.is_none_or(|old| seq > old) {
            store.write_snapshot(chat, message, seq, poll).await?;
            changed += 1;
        }
    }
    Ok(changed)
}

pub async fn apply_option(
    store: &mut impl PollProjectionStore,
    msg: &Message,
    update: Option<i64>,
) -> Result<()> {
    let chat = msg.chat.id.0;
    let (parent, id, option) = match &msg.kind {
        MessageKind::PollOptionAdded(m) => {
            let v = &m.poll_option_added;
            (
                v.poll_message.as_ref(),
                &v.option_persistent_id,
                Some(json!({
                    "persistent_id":v.option_persistent_id,"text":v.option_text,"text_entities":v.option_text_entities
                })),
            )
        }
        MessageKind::PollOptionDeleted(m) => {
            let v = &m.poll_option_deleted;
            (v.poll_message.as_ref(), &v.option_persistent_id, None)
        }
        _ => return Ok(()),
    };
    let Some(parent) = parent.filter(|p| p.chat().id == msg.chat.id) else {
        tracing::warn!("poll option service message has no same-chat target");
        return Ok(());
    };
    let target = parent.id().0;
    if target >= msg.id.0 || id.is_empty() {
        return Ok(());
    }
    let key = format!("option:{chat}:{target}");
    store.lock_option(&key).await?;
    let Some((stored_id, last)) = store.option_target(chat, target).await? else {
        store
            .stage(
                &key,
                update.unwrap_or(i64::from(msg.id.0)),
                None,
                crate::telegram::entities::serialize_stored_message(msg)?,
            )
            .await?;
        return Ok(());
    };
    if parent
        .regular_message()
        .and_then(Message::poll)
        .is_some_and(|p| p.id.0 != stored_id)
        || update.zip(last).is_some_and(|(new, old)| new <= old)
    {
        return Ok(());
    }
    store
        .write_option(OptionChange {
            chat,
            message: target,
            persistent_id: id,
            service_id: msg.id.0,
            update_id: update,
            data: option,
        })
        .await
}

pub(super) fn origin(msg: &Message, outgoing: bool) -> &'static str {
    if outgoing {
        "own_bot"
    } else if msg.from.as_ref().is_some_and(|u| u.is_bot) {
        "bot"
    } else {
        "user_or_channel"
    }
}

/// Decode and validate the event before any mutation. Both replay engines
/// use this same contract. A payload failure is distinct from a storage error.
pub(super) enum ReplayAction {
    Snapshot(Box<Poll>),
    Answer(PollAnswer),
    Option(Box<Message>),
}
pub(super) fn decode_action(
    msg: &Message,
    poll: &Poll,
    seq: i64,
    bot: Option<i64>,
    event: Value,
) -> Result<ReplayAction> {
    if let Some(bot) = bot {
        let update = serde_json::from_value::<Update>(event)?;
        anyhow::ensure!(i64::from(update.id.0) == seq, "poll sequence mismatch");
        match update.kind {
            UpdateKind::Poll(p) if p.id == poll.id => Ok(ReplayAction::Snapshot(Box::new(p))),
            UpdateKind::PollAnswer(a) if authorized_answer(msg, poll, bot, &a) => {
                Ok(ReplayAction::Answer(a))
            }
            _ => anyhow::bail!("poll event did not match authorized parent"),
        }
    } else {
        let service = crate::telegram::entities::deserialize_stored_message(event)?;
        let parent = match &service.kind {
            MessageKind::PollOptionAdded(m) => m.poll_option_added.poll_message.as_ref(),
            MessageKind::PollOptionDeleted(m) => m.poll_option_deleted.poll_message.as_ref(),
            _ => None,
        };
        anyhow::ensure!(
            service.chat.id == msg.chat.id
                && parent.is_some_and(|p| p.id() == msg.id && p.chat().id == msg.chat.id),
            "wrong option target"
        );
        Ok(ReplayAction::Option(Box::new(service)))
    }
}
pub(super) async fn apply_action(
    store: &mut impl PollProjectionStore,
    msg: &Message,
    seq: i64,
    action: ReplayAction,
) -> Result<()> {
    let (chat, mid) = (msg.chat.id.0, msg.id.0);
    match action {
        ReplayAction::Snapshot(p) => {
            if store.parent_snapshot_is_new(chat, mid, seq).await? {
                store.write_snapshot(chat, mid, seq, &p).await?;
            }
        }
        ReplayAction::Answer(a) => {
            store.write_answer(chat, mid, seq, &a).await?;
        }
        ReplayAction::Option(service) => apply_option(store, &service, Some(seq)).await?,
    }
    Ok(())
}

impl PollProjectionStore for sqlx::PgConnection {
    async fn snapshot_targets(&mut self, poll_id: &str) -> Result<Vec<(i64, i32, Option<i64>)>> {
        Ok(sqlx::query_as(
            "select chat_id,message_id,poll_update_id from telegram_messages
            where raw_json ? 'poll' and raw_json #>> '{poll,id}'=$1 and deleted_by_bot_at is null
            and spam_marked_at is null and not is_forwarded order by chat_id,message_id for update",
        )
        .bind(poll_id)
        .fetch_all(self)
        .await?)
    }
    async fn option_target(
        &mut self,
        chat: i64,
        message: i32,
    ) -> Result<Option<(String, Option<i64>)>> {
        Ok(sqlx::query_as("select raw_json #>> '{poll,id}',poll_update_id from telegram_messages
            where chat_id=$1 and message_id=$2 and raw_json #>> '{poll,id}' is not null
            and deleted_by_bot_at is null and spam_marked_at is null and not is_forwarded for update")
            .bind(chat).bind(message).fetch_optional(self).await?)
    }
    async fn parent_snapshot_is_new(&mut self, chat: i64, message: i32, seq: i64) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "select poll_update_id is null or poll_update_id<$3 from telegram_messages
            where chat_id=$1 and message_id=$2",
        )
        .bind(chat)
        .bind(message)
        .bind(seq)
        .fetch_one(self)
        .await?)
    }
    async fn lock_option(&mut self, key: &str) -> Result<()> {
        super::lock(self, key).await
    }
    async fn set_parent_projection(&mut self, chat: i64, message: i32, origin: &str) -> Result<()> {
        sqlx::query(
            "update telegram_messages set poll_origin=coalesce(poll_origin,$3),
            poll_snapshot_at=case when poll_update_id is null then now() else poll_snapshot_at end,
            text=public.telegram_poll_text(raw_json->'poll',poll_options)
            where chat_id=$1 and message_id=$2",
        )
        .bind(chat)
        .bind(message)
        .bind(origin)
        .execute(self)
        .await?;
        Ok(())
    }
    async fn write_snapshot(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
        poll: &Poll,
    ) -> Result<()> {
        super::apply_snapshot(self, chat, message, seq, poll).await
    }
    async fn write_option(&mut self, change: OptionChange<'_>) -> Result<()> {
        let changed=sqlx::query("insert into telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,update_id,option_data)
        values ($1,$2,$3,$4,$5,$6)
        on conflict (chat_id,message_id,persistent_id) do update set
        service_id=excluded.service_id,update_id=excluded.update_id,option_data=excluded.option_data
        where telegram_poll_option_events.service_id < excluded.service_id")
            .bind(change.chat).bind(change.message).bind(change.persistent_id).bind(change.service_id)
            .bind(change.update_id).bind(change.data).execute(&mut *self).await?;
        if changed.rows_affected() != 0 {
            super::refresh_options(self, change.chat, change.message).await?;
        }
        Ok(())
    }
}

#[cfg(feature = "turso-ops")]
pub mod embedded;
