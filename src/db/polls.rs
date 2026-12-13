//! Poll updates have no chat id. Resolve only stored, eligible messages and
//! lock them in deterministic order. Voter state never enters the public DTO.
use anyhow::Result;
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use teloxide::types::{
    MaybeAnonymousUser, Message, MessageKind, Poll, PollAnswer, Update, UpdateKind,
};

pub(crate) async fn on_message(
    c: &mut PgConnection,
    msg: &Message,
    outgoing: bool,
    update: Option<i64>,
) -> Result<()> {
    let chat = msg.chat.id.0;
    if msg.poll().is_some() {
        let origin = if outgoing {
            "own_bot"
        } else if msg.from.as_ref().is_some_and(|u| u.is_bot) {
            "bot"
        } else {
            "user_or_channel"
        };
        sqlx::query(
            "update telegram_messages set poll_origin=$3,poll_snapshot_at=now(),
            text=public.telegram_poll_text(raw_json->'poll',null)
            where chat_id=$1 and message_id=$2",
        )
        .bind(chat)
        .bind(msg.id.0)
        .bind(origin)
        .execute(&mut *c)
        .await?;
        return Ok(());
    }
    let (parent, id, option) = match &msg.kind {
        MessageKind::PollOptionAdded(m) => {
            let v = &m.poll_option_added;
            (
                v.poll_message.as_ref(),
                &v.option_persistent_id,
                Some(
                    json!({"persistent_id":v.option_persistent_id,"text":v.option_text,"text_entities":v.option_text_entities}),
                ),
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
    let Some((stored_id, last)) = sqlx::query_as::<_, (String, Option<i64>)>(
        "select raw_json #>> '{poll,id}',poll_update_id from telegram_messages
         where chat_id=$1 and message_id=$2 and raw_json #>> '{poll,id}' is not null
         and deleted_by_bot_at is null and spam_marked_at is null and not is_forwarded for update",
    )
    .bind(chat)
    .bind(target)
    .fetch_optional(&mut *c)
    .await?
    else {
        tracing::warn!("poll option target missing from archive");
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
    let changed=sqlx::query("insert into telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,update_id,option_data)
        values ($1,$2,$3,$4,$5,$6)
        on conflict (chat_id,message_id,persistent_id) do update set
        service_id=excluded.service_id,update_id=excluded.update_id,option_data=excluded.option_data
        where telegram_poll_option_events.service_id < excluded.service_id")
        .bind(chat).bind(target).bind(id).bind(msg.id.0).bind(update).bind(option).execute(&mut *c).await?;
    if changed.rows_affected() != 0 {
        refresh_options(c, chat, target).await?;
    }
    Ok(())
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
    let seq = i64::from(update.id.0);
    let mut tx = pool.begin().await?;
    let targets=sqlx::query_as::<_,(i64,i32,Option<i64>,Option<i64>)>("select chat_id,message_id,user_id,poll_update_id from telegram_messages
        where raw_json ? 'poll' and raw_json #>> '{poll,id}'=$1 and deleted_by_bot_at is null and spam_marked_at is null
        and not is_forwarded and ($2::boolean is false or
           (user_id=$3 and raw_json #>> '{poll,is_anonymous}'='false'))
        order by chat_id,message_id for update")
        .bind(&id.0).bind(matches!(update.kind,UpdateKind::PollAnswer(_))).bind(bot).fetch_all(&mut *tx).await?;
    let mut changed = 0;
    for (chat, message, sender, last) in targets {
        if !allowed(chat) {
            continue;
        }
        match &update.kind {
            UpdateKind::Poll(p) if last.is_none_or(|old| seq > old) => {
                apply_snapshot(&mut tx, chat, message, seq, p).await?;
                changed += 1;
            }
            UpdateKind::PollAnswer(a) if sender == Some(bot) => {
                changed += usize::from(apply_answer(&mut tx, chat, message, seq, a).await?);
            }
            _ => (),
        }
    }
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

async fn apply_answer(
    c: &mut PgConnection,
    chat: i64,
    message: i32,
    seq: i64,
    a: &PollAnswer,
) -> Result<bool> {
    let (kind, id) = match &a.voter {
        MaybeAnonymousUser::User(u) => ("user", i64::try_from(u.id.0)?),
        MaybeAnonymousUser::Chat(ch) => ("chat", ch.id.0),
    };
    // Empty selections are durable retractions. Never add observed answers
    // to snapshot totals since the bot cannot prove complete delivery.
    let r=sqlx::query("insert into telegram_poll_answers(chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids)
        values($1,$2,$3,$4,$5,$6,$7) on conflict(chat_id,message_id,actor_kind,actor_id) do update set
        update_id=excluded.update_id,option_ids=excluded.option_ids,persistent_ids=excluded.persistent_ids
        where telegram_poll_answers.update_id<excluded.update_id")
        .bind(chat).bind(message).bind(kind).bind(id).bind(seq).bind(json!(a.option_ids)).bind(json!(a.option_persistent_ids))
        .execute(&mut *c).await?;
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
    .execute(c)
    .await?;
    Ok(true)
}
