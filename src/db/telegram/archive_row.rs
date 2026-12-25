//! The archive-row persistence seam used by the existing PostgreSQL
//! save transaction and the staged embedded repository. All other
//! domain effects remain owned by their current transactional callers.
use super::*;

pub(super) async fn write_postgres_row(
    tx: &mut Transaction<'_, Postgres>,
    msg: &Message,
    projection: &TelegramMessageProjection,
    outgoing: bool,
) -> anyhow::Result<Option<(bool,)>> {
    Ok(sqlx::query_as(
        r#"
        insert into telegram_messages
            (
                chat_id, message_id, user_id, source_channel_id, source_message_id,
                is_automatic_forward, text, raw_json, reply_to_message_id,
                reply_to_user_id, sender_chat_id, via_bot_id, has_photo, has_video,
                has_document, has_audio, has_voice, has_sticker, has_animation,
                has_links, is_forwarded, created_at, edited_at
            )
        values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, coalesce($22,now()),$23)
        on conflict (chat_id, message_id) do update set
            text = excluded.text,
            raw_json = excluded.raw_json,
            reply_to_message_id = coalesce(excluded.reply_to_message_id, telegram_messages.reply_to_message_id),
            reply_to_user_id = coalesce(excluded.reply_to_user_id, telegram_messages.reply_to_user_id),
            sender_chat_id = excluded.sender_chat_id,
            via_bot_id = excluded.via_bot_id,
            has_photo = excluded.has_photo,
            has_video = excluded.has_video,
            has_document = excluded.has_document,
            has_audio = excluded.has_audio,
            has_voice = excluded.has_voice,
            has_sticker = excluded.has_sticker,
            has_animation = excluded.has_animation,
            has_links = excluded.has_links,
            is_forwarded = excluded.is_forwarded,
            edited_at = coalesce(excluded.edited_at, telegram_messages.edited_at),
            updated_at = now()
        where ($22::timestamptz is not null or telegram_messages.edited_at is null
               or excluded.edited_at > telegram_messages.edited_at)
          and ((telegram_messages.raw_json ? 'poll') is not true or
             (excluded.edited_at is not null
              and telegram_messages.raw_json#>>'{poll,id}'=excluded.raw_json#>>'{poll,id}'
              and (telegram_messages.edited_at is null or excluded.edited_at>telegram_messages.edited_at)
              and telegram_messages.raw_json is distinct from excluded.raw_json)) and ($22::timestamptz is null or (
            telegram_messages.user_id = excluded.user_id and
            (telegram_messages.edited_at is null or excluded.edited_at >= telegram_messages.edited_at)
            and telegram_messages.raw_json is distinct from excluded.raw_json
        ))
        returning (xmax = 0) as inserted
        "#,
    )
    .bind(msg.chat.id.0)
    .bind(msg.id.0)
    .bind(projection.user_id)
    .bind(projection.source_channel_id)
    .bind(projection.source_message_id)
    .bind(projection.is_automatic_forward)
    .bind(projection.text.as_deref())
    .bind(&projection.raw_json)
    .bind(projection.reply_to_message_id)
    .bind(projection.reply_to_user_id)
    .bind(projection.sender_chat_id)
    .bind(projection.via_bot_id)
    .bind(projection.has_photo)
    .bind(projection.has_video)
    .bind(projection.has_document)
    .bind(projection.has_audio)
    .bind(projection.has_voice)
    .bind(projection.has_sticker)
    .bind(projection.has_animation)
    .bind(projection.has_links)
    .bind(projection.is_forwarded)
    .bind(outgoing.then(|| crate::telegram::entities::timestamp_to_chrono(msg.date)))
    .bind(msg.edit_date().copied().map(crate::telegram::entities::timestamp_to_chrono))
    .fetch_optional(&mut **tx)
    .await?)
}

#[cfg(feature = "turso-ops")]
pub(super) mod embedded;
