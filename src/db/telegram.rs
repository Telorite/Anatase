use sqlx::types::chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use teloxide::{
    prelude::*,
    types::{
        ChatMemberKind, ChatMemberUpdated, MessageReactionCountUpdated, MessageReactionUpdated,
        User,
    },
};

use crate::config::Config;
use crate::features::chat_retrieval::enqueue_message_embedding_if_enabled;
use crate::telegram::entities::{
    MessageRevision, TelegramMessageProjection, TelegramMessageRef, message_has_links,
};
use crate::text::normalize_cyrillic_homoglyphs;

mod archive_row;
pub(crate) mod ingress_store;
#[cfg(all(feature = "turso-ops", any(test, feature = "moderation")))]
pub(crate) mod linked_refresh_native;
mod profile_freshness;
#[cfg(any(
    all(test, feature = "turso-ops", feature = "search-turso"),
    all(feature = "turso-origin-audit", unix)
))]
pub(crate) mod profile_refresh_native;
#[cfg(all(test, feature = "turso-ops", feature = "auto-comment"))]
pub(crate) use archive_row::embedded::NATIVE_FIRST_COMMENT_DERIVED_FIXTURE_DDL;
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) use archive_row::embedded::enable_archive_fk;
#[cfg(feature = "turso-ops")]
pub use archive_row::embedded::{
    NATIVE_CHAT_USERS_DDL, NATIVE_EDITS_DDL, NATIVE_MEMBER_EVENTS_DDL, NATIVE_MEMBER_SNAPSHOTS_DDL,
    NATIVE_MESSAGES_DDL, NATIVE_PROFILE_REFRESH_INTENTS_DDL, NATIVE_REACTION_COUNTS_DDL,
    NATIVE_REACTION_EVENT_INDEX_DDL, NATIVE_REACTIONS_DDL, NATIVE_USER_PROFILES_DDL,
    NATIVE_USERNAME_ALIASES_DDL, TursoArchiveRepository, TursoMembershipRepository,
    TursoReactionRepository,
};
#[cfg(feature = "turso-ops")]
pub use ingress_store::NativeArchiveFloors;

struct MemberSnapshot {
    chat_id: i64,
    user_id: i64,
    status: String,
    is_admin: bool,
    is_present: bool,
    raw_json: serde_json::Value,
    observed_at: DateTime<Utc>,
}

struct ChatUserMemberEvent<'a> {
    chat_id: i64,
    user_id: i64,
    was_present: bool,
    is_present: bool,
    invite_link: Option<&'a str>,
    via_chat_folder_invite_link: bool,
    event_at: DateTime<Utc>,
}

struct StoredMessageSnapshot {
    user_id: Option<i64>,
    text: Option<String>,
    raw_json: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessagePersistenceOutcome {
    pub message: TelegramMessageRef,
    pub revision: MessageRevision,
    pub inserted: bool,
    pub applied: bool,
}

#[allow(dead_code)]
pub struct UserProfileDetails {
    pub telegram_user_id: i64,
    /// `getChat` succeeded, so its fields (including an absent username) are
    /// authoritative for this snapshot.
    pub chat_fetched: bool,
    /// `getUserProfilePhotos` succeeded, so its fields are authoritative.
    pub photos_fetched: bool,
    pub username: Option<String>,
    pub active_usernames: Option<Vec<String>>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub bio: Option<String>,
    pub small_photo_file_id: Option<String>,
    pub small_photo_file_unique_id: Option<String>,
    pub big_photo_file_id: Option<String>,
    pub big_photo_file_unique_id: Option<String>,
    pub profile_photo_file_id: Option<String>,
    pub profile_photo_file_unique_id: Option<String>,
    pub profile_photo_width: Option<i32>,
    pub profile_photo_height: Option<i32>,
    pub profile_photo_count: Option<i32>,
    pub emoji_status_custom_emoji_id: Option<String>,
    pub profile_accent_color_id: Option<i16>,
    pub personal_channel_chat_id: Option<i64>,
    pub personal_channel_title: Option<String>,
    pub personal_channel_username: Option<String>,
    pub personal_channel_message_count: Option<i32>,
    pub personal_channel_last_message_id: Option<i32>,
    pub personal_channel_last_message_at: Option<DateTime<Utc>>,
    pub personal_channel_last_text: Option<String>,
    pub personal_channel_has_adult_links: bool,
    pub personal_channel_raw_json: Option<serde_json::Value>,
    pub personal_channel_refreshed_at: Option<DateTime<Utc>>,
    pub personal_channel_fetch_error: Option<String>,
    pub raw_json: serde_json::Value,
    pub profile_refresh_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramPeerType {
    User,
    Bot,
    PrivateChat,
    Group,
    Supergroup,
    Channel,
}

impl TelegramPeerType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Bot => "bot",
            Self::PrivateChat => "private_chat",
            Self::Group => "group",
            Self::Supergroup => "supergroup",
            Self::Channel => "channel",
        }
    }
}

pub async fn replace_current_telegram_username_aliases(
    pool: &PgPool,
    peer_id: i64,
    peer_type: TelegramPeerType,
    source: &str,
    usernames: &[String],
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    replace_current_telegram_username_aliases_in_transaction(
        &mut tx, peer_id, peer_type, source, usernames,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn replace_current_telegram_username_aliases_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    peer_id: i64,
    peer_type: TelegramPeerType,
    source: &str,
    usernames: &[String],
) -> anyhow::Result<()> {
    let usernames = usernames
        .iter()
        .filter_map(|username| normalize_telegram_username(username))
        .collect::<std::collections::BTreeSet<_>>();
    lock_telegram_peer_alias_snapshot(tx, peer_id).await?;
    sqlx::query(
        "update public.telegram_username_aliases set is_active = false where telegram_peer_id = $1 and peer_type = $2",
    )
    .bind(peer_id)
    .bind(peer_type.as_str())
    .execute(&mut **tx)
    .await?;

    for username in usernames {
        upsert_telegram_username_alias_in_transaction(tx, peer_id, peer_type, source, &username)
            .await?;
    }
    Ok(())
}

async fn lock_telegram_peer_alias_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    peer_id: i64,
) -> anyhow::Result<()> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("telegram_user_profile:{peer_id}"))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn upsert_telegram_username_alias_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    peer_id: i64,
    peer_type: TelegramPeerType,
    source: &str,
    username: &str,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"insert into public.telegram_username_aliases
               (username_normalized, telegram_peer_id, peer_type, source, observed_at, is_active)
           values ($1, $2, $3, $4, now(), true)
           on conflict (username_normalized, telegram_peer_id, peer_type, source)
           do update set observed_at = excluded.observed_at, is_active = true"#,
    )
    .bind(username)
    .bind(peer_id)
    .bind(peer_type.as_str())
    .bind(source)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn normalize_telegram_username(value: &str) -> Option<String> {
    let username = value.trim().trim_start_matches('@').to_ascii_lowercase();
    (5..=32).contains(&username.len()).then_some(())?;
    username
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        .then_some(username)
}

fn user_alias_identity_changed(
    previous: Option<&(Option<String>, bool)>,
    new_username: Option<&str>,
    is_bot: bool,
) -> bool {
    previous.is_some_and(|(username, was_bot)| {
        username
            .as_deref()
            .and_then(normalize_telegram_username)
            .as_deref()
            != new_username
            || *was_bot != is_bot
    })
}

struct ProfileIdentityObservation {
    telegram_user_id: i64,
    snapshot_key: String,
    username_normalized: Option<String>,
    display_name_normalized: Option<String>,
    profile_photo_file_unique_id: Option<String>,
}

impl ProfileIdentityObservation {
    fn from_details(details: &UserProfileDetails) -> Self {
        let username_normalized = normalize_profile_identifier(details.username.as_deref());
        let display_name = [details.first_name.as_deref(), details.last_name.as_deref()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(" ");
        let display_name_normalized = normalize_profile_identifier(Some(&display_name));
        let profile_photo_file_unique_id = details
            .profile_photo_file_unique_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let snapshot_key = format!(
            "u={};n={};a={}",
            username_normalized.as_deref().unwrap_or(""),
            display_name_normalized.as_deref().unwrap_or(""),
            profile_photo_file_unique_id.as_deref().unwrap_or("")
        );

        Self {
            telegram_user_id: details.telegram_user_id,
            snapshot_key,
            username_normalized,
            display_name_normalized,
            profile_photo_file_unique_id,
        }
    }
}

/// The fork's homoglyph map misses several Latin lookalikes of Cyrillic
/// letters (lowercase k/t/h/i/j/s, uppercase I/J/S). Identity linkage by
/// display name/username must not be evadable by spelling one of those
/// in Latin, so extend the fork pass with the missing confusables,
/// applied only inside tokens that already contain Cyrillic.
fn normalize_identity_homoglyphs(value: &str) -> String {
    let mapped = normalize_cyrillic_homoglyphs(value);
    let mut output = String::with_capacity(mapped.len());
    let mut token = String::new();
    let flush = |token: &mut String, output: &mut String| {
        if token
            .chars()
            .any(|ch| matches!(ch, '\u{0400}'..='\u{04ff}'))
        {
            for ch in std::mem::take(token).chars() {
                output.push(match ch {
                    'k' => 'к',
                    't' => 'т',
                    'h' => 'һ',
                    'i' => 'і',
                    'j' => 'ј',
                    's' => 'ѕ',
                    'I' => 'І',
                    'J' => 'Ј',
                    'S' => 'Ѕ',
                    _ => ch,
                });
            }
        } else {
            output.push_str(&std::mem::take(token));
        }
    };
    for ch in mapped.chars() {
        if ch.is_alphanumeric() {
            token.push(ch);
        } else {
            flush(&mut token, &mut output);
            output.push(ch);
        }
    }
    flush(&mut token, &mut output);
    output
}

fn normalize_profile_identifier(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .map(|value| value.trim_start_matches('@'))
        .map(normalize_identity_homoglyphs)
        .map(|value| value.replace('ё', "е").to_lowercase())
        .filter(|value| !value.is_empty())
}

/// Records the durable audit trigger in the same transaction as the message
/// row. The in-memory queue may be full or the process may die immediately
/// after commit; the reconciler still sees this revision.
async fn record_profile_refresh_intent_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    config: &Config,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<()> {
    if !config.new_user_audit_enabled || !config.chat_allows(chat_id, |chat| chat.moderation) {
        return Ok(());
    }
    sqlx::query(
        r#"
        insert into public.telegram_profile_refresh_intents
            (instance_id, chat_id, telegram_user_id)
        values ($1, $2, $3)
        on conflict (instance_id, chat_id, telegram_user_id) do update set
            revision = telegram_profile_refresh_intents.revision + 1,
            attempts = 0,
            next_attempt_at = now(),
            failed_at = null,
            last_error = null,
            updated_at = now()
        "#,
    )
    .bind(&config.community.instance.id)
    .bind(chat_id)
    .bind(user_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn save_telegram_message(
    pool: &PgPool,
    msg: &Message,
    config: &Config,
) -> anyhow::Result<MessagePersistenceOutcome> {
    save_update_message(pool, msg, config, None).await
}

pub(crate) async fn save_update_message(
    pool: &PgPool,
    msg: &Message,
    config: &Config,
    update: Option<i64>,
) -> anyhow::Result<MessagePersistenceOutcome> {
    if msg.poll().is_some()
        || matches!(
            msg.kind,
            teloxide::types::MessageKind::PollOptionAdded(_)
                | teloxide::types::MessageKind::PollOptionDeleted(_)
        )
    {
        for delay in [100, 200] {
            match save_message(pool, msg, config, false, None, update).await {
                Ok(outcome) => return Ok(outcome),
                Err(error) => crate::engine::diagnose("poll_message_retry", &error),
            }
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
    }
    save_message(pool, msg, config, false, None, update).await
}

pub(crate) async fn save_confirmed(
    pool: &PgPool,
    msg: &Message,
    config: &Config,
    reply: Option<(&Message, Option<&str>)>,
) -> anyhow::Result<MessagePersistenceOutcome> {
    anyhow::ensure!(
        msg.from.as_ref().is_some_and(|user| user.is_bot),
        "outgoing confirmation does not have a bot sender"
    );
    save_message(pool, msg, config, true, reply, None).await
}

fn project_archive_message(
    msg: &Message,
    reply: Option<(&Message, Option<&str>)>,
) -> anyhow::Result<TelegramMessageProjection> {
    let mut projection = TelegramMessageProjection::from_message(msg)?;
    if let Some((command, text)) = reply {
        anyhow::ensure!(command.chat.id == msg.chat.id, "foreign reply");
        projection.reply_to_message_id = projection.reply_to_message_id.or(Some(command.id.0));
        projection.reply_to_user_id = projection
            .reply_to_user_id
            .or_else(|| command.from.as_ref().map(|u| u.id.0 as i64));
        if let Some(text) = text {
            projection.text = Some(text.to_owned());
        }
    }
    Ok(projection)
}

async fn save_message(
    pool: &PgPool,
    msg: &Message,
    config: &Config,
    outgoing: bool,
    reply: Option<(&Message, Option<&str>)>,
    update: Option<i64>,
) -> anyhow::Result<MessagePersistenceOutcome> {
    let mut projection = project_archive_message(msg, reply)?;
    let message = projection.message;
    let revision = MessageRevision::from_message(msg);
    if let Some(user) = msg.from.as_ref() {
        upsert_user_profile(pool, user).await?;
    }

    if let Some(reply_user) = msg.reply_to_message().and_then(|reply| reply.from.as_ref()) {
        upsert_user_profile(pool, reply_user).await?;
    }
    let mut tx = pool.begin().await?;
    super::polls::lock_parent(&mut tx, msg).await?;
    let editing = msg.edit_date().is_some();
    let previous = if outgoing || editing {
        // A row lock alone cannot serialize two first observations of a
        // missing row. Scope the transaction lock to the Telegram message.
        sqlx::query("select pg_advisory_xact_lock(hashtextextended(format('anatase:confirmed:%s:%s', $1::bigint, $2::integer), 0))")
            .bind(msg.chat.id.0).bind(msg.id.0).execute(&mut *tx).await?;
        if msg.edit_date().is_some() {
            load_message_snapshot_on(&mut *tx, msg.chat.id.0, msg.id.0).await?
        } else {
            None
        }
    } else {
        None
    };
    if editing
        && msg.poll().is_some()
        && let Some(old) = previous.as_ref()
    {
        // A message edit can carry a stale copy of a closed poll. Keep the
        // standalone Poll snapshot, and merge service options into search text.
        let (snapshot,options):(Option<i64>,Option<serde_json::Value>)=sqlx::query_as(
            "select poll_update_id,poll_options from telegram_messages where chat_id=$1 and message_id=$2")
            .bind(msg.chat.id.0).bind(msg.id.0).fetch_one(&mut *tx).await?;
        if snapshot.is_some() && old.raw_json["poll"]["id"] == projection.raw_json["poll"]["id"] {
            projection.raw_json["poll"] = old.raw_json["poll"].clone();
        }
        projection.text = sqlx::query_scalar("select public.telegram_poll_text($1,$2)")
            .bind(&projection.raw_json["poll"])
            .bind(options)
            .fetch_one(&mut *tx)
            .await?;
    }
    let updated = archive_row::write_postgres_row(&mut tx, msg, &projection, outgoing).await?;
    let Some((inserted,)) = updated else {
        // Edit-before-original: the stored row is a later revision and this
        // original was rejected as stale. When no history was ever recorded
        // (the edit arrived first), backfill the single missing transition
        // once so the edit audit is not lost silently.
        if !outgoing && msg.edit_date().is_none() {
            backfill_first_edit_history(&mut tx, msg.chat.id.0, msg.id.0, &projection).await?;
        }
        tx.commit().await?;
        return Ok(MessagePersistenceOutcome {
            message,
            revision,
            inserted: false,
            applied: false,
        });
    };
    if config.chat_allows(msg.chat.id.0, |c| c.ingest) {
        super::polls::on_message(&mut tx, msg, outgoing, update).await?;
    }
    if inserted {
        upsert_chat_user_activity(&mut tx, msg, projection.source_channel_id).await?;
    }
    if inserted
        && !msg.is_automatic_forward()
        && !msg.chat.is_private()
        && projection.source_channel_id.is_none()
        && let Some(user) = msg.from.as_ref().filter(|user| !user.is_bot)
    {
        record_profile_refresh_intent_in_transaction(
            &mut tx,
            config,
            msg.chat.id.0,
            user.id.0 as i64,
        )
        .await?;
    }
    if outgoing || editing {
        store_revision_effects(&mut tx, msg, config, &projection, previous.as_ref()).await?;
        tx.commit().await?;
        return Ok(MessagePersistenceOutcome {
            message,
            revision,
            inserted,
            applied: true,
        });
    }
    tx.commit().await?;

    if !crate::telegram::url_targets::extract_message_evidence(msg).is_empty() {
        super::url_evidence::replace_message_url_evidence(pool, msg).await?;
    }
    if config.community.moderation.qr_evidence_enabled
        && config
            .chat_by_id(msg.chat.id.0)
            .is_some_and(|chat| chat.config.moderation)
    {
        super::url_evidence::enqueue_qr_scan_job(pool, msg).await?;
    }

    if inserted {
        enqueue_message_embedding_if_enabled(
            pool,
            config.chat_retrieval_embeddings_enabled,
            msg.chat.id.0,
            msg.id.0,
        )
        .await?;
    }

    super::membership::observe_service_message(pool, msg).await?;

    Ok(MessagePersistenceOutcome {
        message,
        revision,
        inserted,
        applied: true,
    })
}

// Backfill the original->edited transition when the edited revision was
// stored first and the original is now rejected as stale. No-op when any
// history already exists (normal stale redelivery) or the stored row is
// not actually an edited revision distinct from the incoming original.
async fn backfill_first_edit_history(
    tx: &mut Transaction<'_, Postgres>,
    chat_id: i64,
    message_id: i32,
    projection: &TelegramMessageProjection,
) -> anyhow::Result<()> {
    let stored = sqlx::query_as::<_, (Option<String>, serde_json::Value, Option<chrono::DateTime<chrono::Utc>>)>(
        "select text, raw_json, edited_at from telegram_messages where chat_id=$1 and message_id=$2 for update",
    )
    .bind(chat_id)
    .bind(message_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((stored_text, stored_raw, Some(edited_at))) = stored else {
        return Ok(());
    };
    if stored_raw == projection.raw_json {
        return Ok(());
    }
    let has_history: bool = sqlx::query_scalar(
        "select exists(select 1 from telegram_message_edits where chat_id=$1 and message_id=$2)",
    )
    .bind(chat_id)
    .bind(message_id)
    .fetch_one(&mut **tx)
    .await?;
    if has_history {
        return Ok(());
    }
    sqlx::query(
        r#"insert into telegram_message_edits
            (chat_id, message_id, user_id, old_text, new_text, old_raw_json, new_raw_json, edited_at)
            values ($1,$2,$3,$4,$5,$6,$7,$8)"#,
    )
    .bind(chat_id)
    .bind(message_id)
    .bind(projection.user_id)
    .bind(projection.text.as_deref())
    .bind(stored_text.as_deref())
    .bind(&projection.raw_json)
    .bind(&stored_raw)
    .bind(edited_at)
    .execute(&mut **tx)
    .await?;
    sqlx::query("update telegram_messages set edit_count = edit_count + 1 where chat_id = $1 and message_id = $2")
        .bind(chat_id)
        .bind(message_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

// Confirmed writes and incoming edits commit the current row and its derived state together.
// Replays of the same or an older Telegram revision do not repeat any effect.
async fn store_revision_effects(
    tx: &mut Transaction<'_, Postgres>,
    msg: &Message,
    config: &Config,
    projection: &TelegramMessageProjection,
    old: Option<&StoredMessageSnapshot>,
) -> anyhow::Result<()> {
    let chat_id = msg.chat.id.0;
    let message_id = msg.id.0;
    let qr_enabled = config.community.moderation.qr_evidence_enabled
        && config
            .chat_by_id(chat_id)
            .is_some_and(|chat| chat.config.moderation);
    let mut clear_qr = false;
    if let Some(edited_at) = msg
        .edit_date()
        .copied()
        .map(crate::telegram::entities::timestamp_to_chrono)
    {
        let old_qr_id = old
            .and_then(|row| {
                crate::telegram::entities::deserialize_stored_message(row.raw_json.clone()).ok()
            })
            .as_ref()
            .and_then(super::url_evidence::qr_media_candidate)
            .map(|candidate| candidate.file_unique_id);
        let new_qr_id =
            super::url_evidence::qr_media_candidate(msg).map(|candidate| candidate.file_unique_id);
        clear_qr = old_qr_id != new_qr_id;
        super::url_evidence::supersede_qr_scan_jobs_on(&mut **tx, msg, qr_enabled).await?;
        if let Some(old) = old {
            // The row lock serializes revisions, so check-then-insert is
            // atomic here: an ambiguous-commit replay of the same confirm
            // (equal timestamp, distinct serialization) must not duplicate
            // the history row or edit_count.
            let already_recorded: bool = sqlx::query_scalar(
                "select exists(select 1 from telegram_message_edits where chat_id=$1 and message_id=$2 and edited_at=$3 and old_raw_json=$4 and new_raw_json=$5)",
            )
            .bind(chat_id).bind(message_id).bind(edited_at)
            .bind(&old.raw_json).bind(&projection.raw_json)
            .fetch_one(&mut **tx).await?;
            if !already_recorded {
                sqlx::query(
                    r#"insert into telegram_message_edits
                        (chat_id, message_id, user_id, old_text, new_text, old_raw_json, new_raw_json, edited_at)
                        values ($1,$2,$3,$4,$5,$6,$7,$8)"#,
                )
                .bind(chat_id).bind(message_id).bind(projection.user_id.or(old.user_id))
                .bind(old.text.as_deref()).bind(projection.text.as_deref())
                .bind(&old.raw_json).bind(&projection.raw_json).bind(edited_at)
                .execute(&mut **tx).await?;
                sqlx::query("update telegram_messages set edit_count = edit_count + 1 where chat_id = $1 and message_id = $2")
                    .bind(chat_id).bind(message_id).execute(&mut **tx).await?;
            }
            // New bot embeddings are excluded, but a legacy/imported vector
            // could still match the MCP query. Fence any such vector with the
            // edit, including an old worker's in-flight result.
            sqlx::query("delete from public.telegram_message_embeddings_gemma2 where chat_id = $1 and message_id = $2")
                .bind(chat_id).bind(message_id).execute(&mut **tx).await?;
        }
    }
    if old.is_some() || !crate::telegram::url_targets::extract_message_evidence(msg).is_empty() {
        super::url_evidence::replace_message_url_evidence_in_transaction(
            tx,
            msg,
            clear_qr.then_some(&[][..]),
        )
        .await?;
    }
    if qr_enabled {
        super::url_evidence::enqueue_qr_scan_job_on(&mut **tx, msg).await?;
    }

    super::membership::observe_service_message_on(tx, msg).await?;
    Ok(())
}

pub async fn save_edited_telegram_message(
    pool: &PgPool,
    msg: &Message,
    config: &Config,
) -> anyhow::Result<MessagePersistenceOutcome> {
    // Bot API declares edit_date optional. Without it the message takes
    // the non-revision save path (where the upsert still refuses to
    // overwrite a stored later revision); losing the edit entirely would
    // be worse than losing the revision ordering metadata.
    if msg.edit_date().is_none() {
        tracing::warn!(
            chat_id = msg.chat.id.0,
            message_id = msg.id.0,
            "edited message without edit_date saved via non-revision path"
        );
    }
    let saved = save_telegram_message(pool, msg, config).await?;
    if saved.applied {
        enqueue_message_embedding_if_enabled(
            pool,
            config.chat_retrieval_embeddings_enabled,
            msg.chat.id.0,
            msg.id.0,
        )
        .await?;
    }
    Ok(saved)
}

async fn load_message_snapshot_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    chat_id: i64,
    message_id: i32,
) -> anyhow::Result<Option<StoredMessageSnapshot>> {
    let sql = "select user_id, text, raw_json from telegram_messages where chat_id = $1 and message_id = $2 for update";
    let row = sqlx::query_as::<_, (Option<i64>, Option<String>, serde_json::Value)>(sql)
        .bind(chat_id)
        .bind(message_id)
        .fetch_optional(executor)
        .await?;

    Ok(row.map(|(user_id, text, raw_json)| StoredMessageSnapshot {
        user_id,
        text,
        raw_json,
    }))
}

#[allow(dead_code)]
pub async fn mark_message_deleted_by_bot(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
    actor_user_id: Option<i64>,
    reason: Option<&str>,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        update telegram_messages
        set deleted_by_bot_at = now(),
            deleted_by_bot_actor_id = $3,
            deleted_by_bot_reason = $4,
            updated_at = now()
        where chat_id = $1 and message_id = $2
        "#,
    )
    .bind(chat_id)
    .bind(message_id)
    .bind(actor_user_id)
    .bind(reason)
    .execute(pool)
    .await?;

    Ok(())
}

/// The activity projection is shared by the PostgreSQL writer and the
/// staged native repository. Only first accepted archive rows contribute.
struct ChatUserActivityProjection {
    chat_id: i64,
    user_id: i64,
    event_at: DateTime<Utc>,
    message_id: i32,
    reply_to_message_id: Option<i32>,
    has_links: bool,
    has_media: bool,
}
impl ChatUserActivityProjection {
    fn from_message(msg: &Message, source_channel_id: Option<i64>) -> Option<Self> {
        if source_channel_id.is_some() {
            return None;
        }
        let user = msg.from.as_ref().filter(|user| !user.is_bot)?;
        Some(Self {
            chat_id: msg.chat.id.0,
            user_id: user.id.0 as i64,
            event_at: crate::telegram::entities::timestamp_to_chrono(msg.date),
            message_id: msg.id.0,
            reply_to_message_id: msg.reply_to_message().map(|reply| reply.id.0),
            has_links: message_has_links(msg),
            has_media: msg.photo().is_some()
                || msg.video().is_some()
                || msg.document().is_some()
                || msg.audio().is_some()
                || msg.voice().is_some()
                || msg.sticker().is_some()
                || msg.animation().is_some(),
        })
    }
}

async fn upsert_chat_user_activity(
    tx: &mut Transaction<'_, Postgres>,
    msg: &Message,
    source_channel_id: Option<i64>,
) -> anyhow::Result<()> {
    let Some(activity) = ChatUserActivityProjection::from_message(msg, source_channel_id) else {
        return Ok(());
    };

    sqlx::query(
        r#"
        with flags as (
            select
                exists (
                    with recursive ancestors as (
                        select message_id, reply_to_message_id, source_channel_id
                        from telegram_messages
                        where chat_id = $1 and message_id = $5

                        union

                        select parent.message_id, parent.reply_to_message_id, parent.source_channel_id
                        from telegram_messages parent
                        join ancestors child
                          on parent.chat_id = $1
                         and parent.message_id = child.reply_to_message_id
                    )
                    select 1
                    from ancestors
                    where source_channel_id is not null
                ) as reply_to_channel_post,
                exists (
                    select 1
                    from post_comment_jobs
                    where discussion_chat_id = $1
                      and bot_comment_message_id = $5
                ) as reply_to_bot
        )
        insert into telegram_chat_users
            (
                chat_id, telegram_user_id, first_seen_at, last_seen_at,
                first_message_id, last_message_id, message_count, reply_count,
                link_count, media_count, reply_to_channel_post_count,
                reply_to_bot_count, updated_at
            )
        select
            $1,
            $2,
            $3,
            $3,
            $4,
            $4,
            1,
            case when $5 is null then 0 else 1 end,
            case when $6 then 1 else 0 end,
            case when $7 then 1 else 0 end,
            case when flags.reply_to_channel_post then 1 else 0 end,
            case when flags.reply_to_bot then 1 else 0 end,
            now()
        from flags
        on conflict (chat_id, telegram_user_id) do update set
            first_seen_at = case
                when telegram_chat_users.first_seen_at is null
                  or excluded.first_seen_at < telegram_chat_users.first_seen_at
                then excluded.first_seen_at
                else telegram_chat_users.first_seen_at
            end,
            last_seen_at = case
                when telegram_chat_users.last_seen_at is null
                  or excluded.last_seen_at > telegram_chat_users.last_seen_at
                then excluded.last_seen_at
                else telegram_chat_users.last_seen_at
            end,
            first_message_id = case
                when telegram_chat_users.first_seen_at is null
                  or excluded.first_seen_at < telegram_chat_users.first_seen_at
                then excluded.first_message_id
                else telegram_chat_users.first_message_id
            end,
            last_message_id = case
                when telegram_chat_users.last_seen_at is null
                  or excluded.last_seen_at > telegram_chat_users.last_seen_at
                then excluded.last_message_id
                else telegram_chat_users.last_message_id
            end,
            message_count = telegram_chat_users.message_count + excluded.message_count,
            reply_count = telegram_chat_users.reply_count + excluded.reply_count,
            link_count = telegram_chat_users.link_count + excluded.link_count,
            media_count = telegram_chat_users.media_count + excluded.media_count,
            reply_to_channel_post_count = telegram_chat_users.reply_to_channel_post_count + excluded.reply_to_channel_post_count,
            reply_to_bot_count = telegram_chat_users.reply_to_bot_count + excluded.reply_to_bot_count,
            updated_at = now()
        "#,
    )
    .bind(activity.chat_id)
    .bind(activity.user_id)
    .bind(activity.event_at)
    .bind(activity.message_id)
    .bind(activity.reply_to_message_id)
    .bind(activity.has_links)
    .bind(activity.has_media)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn upsert_user_profile(pool: &PgPool, user: &User) -> anyhow::Result<()> {
    let user_id = user.id.0 as i64;
    let new_username = user
        .username
        .as_deref()
        .and_then(normalize_telegram_username);
    let mut tx = pool.begin().await?;
    // `FOR UPDATE` cannot serialize the first observation because there is no
    // profile row yet. Lock by Telegram peer before reading so concurrent
    // initial snapshots cannot leave multiple active aliases behind.
    lock_telegram_peer_alias_snapshot(&mut tx, user_id).await?;
    let previous: Option<(Option<String>, bool)> = sqlx::query_as(
        "select username, is_bot from telegram_user_profiles where telegram_user_id = $1 for update",
    )
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;
    sqlx::query(
        r#"
        insert into telegram_user_profiles
            (telegram_user_id, username, first_name, last_name, is_bot, is_premium, language_code)
        values ($1, $2, $3, $4, $5, $6, $7)
        on conflict (telegram_user_id) do update set
            username = excluded.username,
            first_name = excluded.first_name,
            last_name = excluded.last_name,
            is_bot = excluded.is_bot,
            is_premium = excluded.is_premium,
            language_code = excluded.language_code,
            last_seen_at = now(),
            updated_at = now()
        "#,
    )
    .bind(user_id)
    .bind(&user.username)
    .bind(&user.first_name)
    .bind(&user.last_name)
    .bind(user.is_bot)
    .bind(user.is_premium)
    .bind(&user.language_code)
    .execute(&mut *tx)
    .await?;

    let peer_type = if user.is_bot {
        TelegramPeerType::Bot
    } else {
        TelegramPeerType::User
    };
    let identity_changed =
        user_alias_identity_changed(previous.as_ref(), new_username.as_deref(), user.is_bot);
    if identity_changed {
        sqlx::query(
            "update public.telegram_username_aliases set is_active = false where telegram_peer_id = $1 and peer_type in ('user', 'bot')",
        )
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    }
    if let Some(username) = new_username {
        upsert_telegram_username_alias_in_transaction(
            &mut tx,
            user_id,
            peer_type,
            "user_update",
            &username,
        )
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

#[allow(dead_code)]
pub async fn update_user_profile_details(
    pool: &PgPool,
    details: UserProfileDetails,
) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    // Both profile writers must take the advisory snapshot lock before they
    // touch the profile row. Otherwise `upsert_user_profile` can hold the
    // advisory lock while waiting for this row, while this function holds the
    // row and waits for the advisory lock inside alias replacement.
    lock_telegram_peer_alias_snapshot(&mut tx, details.telegram_user_id).await?;
    let observation = ProfileIdentityObservation::from_details(&details);
    let usernames = details
        .active_usernames
        .as_deref()
        .unwrap_or_default()
        .iter()
        .cloned()
        .chain(details.username.iter().cloned())
        .collect::<Vec<_>>();
    sqlx::query(
        r#"
        insert into telegram_user_profiles
            (
                telegram_user_id, username, first_name, last_name, bio,
                profile_photo_small_file_id, profile_photo_small_file_unique_id,
                profile_photo_big_file_id, profile_photo_big_file_unique_id,
                profile_photo_file_id, profile_photo_file_unique_id,
                profile_photo_width, profile_photo_height, profile_photo_count,
                emoji_status_custom_emoji_id, profile_accent_color_id,
                personal_channel_chat_id, personal_channel_title, personal_channel_username,
                personal_channel_message_count, personal_channel_last_message_id,
                personal_channel_last_message_at, personal_channel_last_text,
                personal_channel_has_adult_links, personal_channel_raw_json,
                personal_channel_refreshed_at, personal_channel_fetch_error,
                profile_raw_json, profile_refreshed_at, profile_refresh_error,
                profile_refresh_failure_count, profile_refresh_retry_at,
                updated_at
            )
        values (
            $1, $2, $3, $4, $5,
            $6, $7, $8, $9,
            $10, $11, $12, $13, $14,
            $15, $16,
            $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27,
            $28, case when $29 then now() else null end, $30,
            case when $30 is null then 0 else 1 end,
            case
                when $30 is null then null
                else now() + interval '1 minute'
            end,
            now()
        )
        on conflict (telegram_user_id) do update set
            username = case when $29 then excluded.username else telegram_user_profiles.username end,
            first_name = case
                when $29 then coalesce(excluded.first_name, telegram_user_profiles.first_name)
                else telegram_user_profiles.first_name
            end,
            last_name = case
                when $29 then coalesce(excluded.last_name, telegram_user_profiles.last_name)
                else telegram_user_profiles.last_name
            end,
            bio = case when $29 then excluded.bio else telegram_user_profiles.bio end,
            profile_photo_small_file_id = case
                when $29 then excluded.profile_photo_small_file_id
                else telegram_user_profiles.profile_photo_small_file_id
            end,
            profile_photo_small_file_unique_id = case
                when $29 then excluded.profile_photo_small_file_unique_id
                else telegram_user_profiles.profile_photo_small_file_unique_id
            end,
            profile_photo_big_file_id = case
                when $29 then excluded.profile_photo_big_file_id
                else telegram_user_profiles.profile_photo_big_file_id
            end,
            profile_photo_big_file_unique_id = case
                when $29 then excluded.profile_photo_big_file_unique_id
                else telegram_user_profiles.profile_photo_big_file_unique_id
            end,
            profile_photo_file_id = case
                when $31 then excluded.profile_photo_file_id
                else telegram_user_profiles.profile_photo_file_id
            end,
            profile_photo_file_unique_id = case
                when $31 then excluded.profile_photo_file_unique_id
                else telegram_user_profiles.profile_photo_file_unique_id
            end,
            profile_photo_width = case
                when $31 then excluded.profile_photo_width
                else telegram_user_profiles.profile_photo_width
            end,
            profile_photo_height = case
                when $31 then excluded.profile_photo_height
                else telegram_user_profiles.profile_photo_height
            end,
            profile_photo_count = case
                when $31 then excluded.profile_photo_count
                else telegram_user_profiles.profile_photo_count
            end,
            emoji_status_custom_emoji_id = case
                when $29 then excluded.emoji_status_custom_emoji_id
                else telegram_user_profiles.emoji_status_custom_emoji_id
            end,
            profile_accent_color_id = case
                when $29 then excluded.profile_accent_color_id
                else telegram_user_profiles.profile_accent_color_id
            end,
            personal_channel_chat_id = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_chat_id
                else telegram_user_profiles.personal_channel_chat_id
            end,
            personal_channel_title = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_title
                else telegram_user_profiles.personal_channel_title
            end,
            personal_channel_username = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_username
                else telegram_user_profiles.personal_channel_username
            end,
            personal_channel_message_count = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_message_count
                else telegram_user_profiles.personal_channel_message_count
            end,
            personal_channel_last_message_id = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_last_message_id
                else telegram_user_profiles.personal_channel_last_message_id
            end,
            personal_channel_last_message_at = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_last_message_at
                else telegram_user_profiles.personal_channel_last_message_at
            end,
            personal_channel_last_text = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_last_text
                else telegram_user_profiles.personal_channel_last_text
            end,
            personal_channel_has_adult_links = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_has_adult_links
                else telegram_user_profiles.personal_channel_has_adult_links
            end,
            personal_channel_raw_json = case
                when excluded.personal_channel_refreshed_at is not null
                then excluded.personal_channel_raw_json
                else telegram_user_profiles.personal_channel_raw_json
            end,
            personal_channel_refreshed_at = excluded.personal_channel_refreshed_at,
            personal_channel_fetch_error = excluded.personal_channel_fetch_error,
            profile_raw_json = case
                when $29 then excluded.profile_raw_json
                else telegram_user_profiles.profile_raw_json
            end,
            profile_refreshed_at = case
                when $29 then excluded.profile_refreshed_at
                else telegram_user_profiles.profile_refreshed_at
            end,
            profile_refresh_error = case
                when $29 then null
                when $30 is not null then $30
                else telegram_user_profiles.profile_refresh_error
            end,
            profile_refresh_failure_count = case
                when $29 then 0
                when $30 is not null then telegram_user_profiles.profile_refresh_failure_count + 1
                else telegram_user_profiles.profile_refresh_failure_count
            end,
            profile_refresh_retry_at = case
                when $29 then null
                when $30 is not null then now() + least(
                    interval '1 minute'
                        * power(2, least(telegram_user_profiles.profile_refresh_failure_count, 9)),
                    interval '6 hours'
                )
                else telegram_user_profiles.profile_refresh_retry_at
            end,
            updated_at = now()
        "#,
    )
    .bind(details.telegram_user_id)
    .bind(details.username)
    .bind(details.first_name)
    .bind(details.last_name)
    .bind(details.bio)
    .bind(details.small_photo_file_id)
    .bind(details.small_photo_file_unique_id)
    .bind(details.big_photo_file_id)
    .bind(details.big_photo_file_unique_id)
    .bind(details.profile_photo_file_id)
    .bind(details.profile_photo_file_unique_id)
    .bind(details.profile_photo_width)
    .bind(details.profile_photo_height)
    .bind(details.profile_photo_count)
    .bind(details.emoji_status_custom_emoji_id)
    .bind(details.profile_accent_color_id)
    .bind(details.personal_channel_chat_id)
    .bind(details.personal_channel_title)
    .bind(details.personal_channel_username)
    .bind(details.personal_channel_message_count)
    .bind(details.personal_channel_last_message_id)
    .bind(details.personal_channel_last_message_at)
    .bind(details.personal_channel_last_text)
    .bind(details.personal_channel_has_adult_links)
    .bind(details.personal_channel_raw_json)
    .bind(details.personal_channel_refreshed_at)
    .bind(details.personal_channel_fetch_error)
    .bind(details.raw_json)
    .bind(details.chat_fetched)
    .bind(details.profile_refresh_error)
    .bind(details.photos_fetched)
    .execute(&mut *tx)
    .await?;

    if details.chat_fetched {
        sqlx::query(
            r#"
            insert into telegram_profile_identity_observations
                (telegram_user_id, snapshot_key, username_normalized, display_name_normalized, profile_photo_file_unique_id)
            values ($1, $2, $3, $4, $5)
            on conflict (telegram_user_id, snapshot_key) do update set last_seen_at = now()
            "#,
        )
        .bind(observation.telegram_user_id)
        .bind(observation.snapshot_key)
        .bind(observation.username_normalized)
        .bind(observation.display_name_normalized)
        .bind(observation.profile_photo_file_unique_id)
        .execute(&mut *tx)
        .await?;

        replace_current_telegram_username_aliases_in_transaction(
            &mut tx,
            details.telegram_user_id,
            TelegramPeerType::User,
            "profile_refresh",
            &usernames,
        )
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

#[allow(dead_code)]
pub async fn mark_user_profile_refresh_error(
    pool: &PgPool,
    telegram_user_id: i64,
    error: &str,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into telegram_user_profiles
            (
                telegram_user_id, profile_refresh_error,
                profile_refresh_failure_count, profile_refresh_retry_at,
                updated_at
            )
        values ($1, $2, 1, now() + interval '1 minute', now())
        on conflict (telegram_user_id) do update set
            profile_refresh_error = excluded.profile_refresh_error,
            profile_refresh_failure_count =
                telegram_user_profiles.profile_refresh_failure_count + 1,
            profile_refresh_retry_at = now() + least(
                interval '1 minute'
                    * power(2, least(telegram_user_profiles.profile_refresh_failure_count, 9)),
                interval '6 hours'
            ),
            updated_at = now()
        "#,
    )
    .bind(telegram_user_id)
    .bind(error)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn user_profile_needs_refresh(
    pool: &PgPool,
    telegram_user_id: i64,
) -> anyhow::Result<bool> {
    // Use PostgreSQL's clock in the same statement/snapshot, as the original
    // SQL predicate did. Only the pure decision is backend-independent.
    let row = sqlx::query_as::<_, (bool, bool, bool, bool, Option<DateTime<Utc>>, DateTime<Utc>)>(
        r#"
        select is_bot, profile_refreshed_at is not null,
               personal_channel_refreshed_at is not null,
               profile_refresh_error is not null, profile_refresh_retry_at, now()
        from telegram_user_profiles where telegram_user_id = $1
        "#,
    )
    .bind(telegram_user_id)
    .fetch_optional(pool)
    .await?;
    // Preserve the existing PG contract for an absent profile. The native
    // scoped reader below separately refuses an unobserved author.
    Ok(row.is_none_or(
        |(is_bot, profile_present, channel_present, has_error, retry_at, now)| {
            profile_freshness::ProfileRefreshFacts {
                is_bot,
                profile_present,
                channel_present,
                has_error,
                retry_at,
            }
            .due(now)
        },
    ))
}

// These are the wire-to-row projections shared by PostgreSQL's actual
// existing writers and the staged Turso reaction repository.
struct ReactionEventProjection {
    chat_id: i64,
    message_id: i32,
    user_id: Option<i64>,
    actor_chat_id: Option<i64>,
    old_reactions: serde_json::Value,
    new_reactions: serde_json::Value,
    raw_json: serde_json::Value,
    event_at: DateTime<Utc>,
}
impl ReactionEventProjection {
    fn from_update(reaction: &MessageReactionUpdated) -> anyhow::Result<Self> {
        Ok(Self {
            chat_id: reaction.chat.id.0,
            message_id: reaction.message_id.0,
            user_id: reaction
                .user()
                .map(|user| i64::try_from(user.id.0))
                .transpose()?,
            actor_chat_id: reaction.chat().map(|chat| chat.id.0),
            old_reactions: serde_json::to_value(&reaction.old_reaction)?,
            new_reactions: serde_json::to_value(&reaction.new_reaction)?,
            raw_json: serde_json::to_value(reaction)?,
            event_at: crate::telegram::entities::timestamp_to_chrono(reaction.date),
        })
    }
}
struct ReactionCountProjection {
    chat_id: i64,
    message_id: i32,
    reactions: serde_json::Value,
    total_count: i64,
    raw_json: serde_json::Value,
    event_at: DateTime<Utc>,
}
impl ReactionCountProjection {
    fn from_update(reaction: &MessageReactionCountUpdated) -> anyhow::Result<Self> {
        Ok(Self {
            chat_id: reaction.chat.id.0,
            message_id: reaction.message_id.0,
            reactions: serde_json::to_value(&reaction.reactions)?,
            total_count: reaction.reactions.iter().try_fold(0i64, |sum, r| {
                sum.checked_add(i64::try_from(r.total_count)?)
                    .ok_or_else(|| anyhow::anyhow!("reaction total overflow"))
            })?,
            raw_json: serde_json::to_value(reaction)?,
            event_at: crate::telegram::entities::timestamp_to_chrono(reaction.date),
        })
    }
}

pub async fn save_message_reaction(
    pool: &PgPool,
    reaction: &MessageReactionUpdated,
) -> anyhow::Result<()> {
    let p = ReactionEventProjection::from_update(reaction)?;
    // Telegram only sends these updates when bot permissions and allowed
    // updates line up; old reactions cannot be backfilled through Bot API.
    if let Some(user) = reaction.user() {
        upsert_user_profile(pool, user).await?;
    }

    sqlx::query(
        r#"
        insert into telegram_message_reactions
            (chat_id, message_id, user_id, actor_chat_id, old_reactions, new_reactions, raw_json, event_at)
        values ($1, $2, $3, $4, $5, $6, $7, $8)
        on conflict do nothing
        "#,
    )
    .bind(p.chat_id)
    .bind(p.message_id)
    .bind(p.user_id)
    .bind(p.actor_chat_id)
    .bind(p.old_reactions)
    .bind(p.new_reactions)
    .bind(p.raw_json)
    .bind(p.event_at)
    .execute(pool)
    .await?;

    Ok(())
}

/// A verified per-bot Telegram Update identity. The event date remains
/// the primary version because update IDs may restart after inactivity.
#[derive(Clone, Copy)]
pub(crate) struct ReactionUpdateIdentity {
    bot_id: i64,
    update_id: u32,
}
impl ReactionUpdateIdentity {
    pub(crate) fn new(bot_id: i64, update_id: u32) -> Self {
        Self { bot_id, update_id }
    }
}

pub(crate) async fn save_message_reaction_ordered(
    pool: &PgPool,
    reaction: &MessageReactionUpdated,
    identity: ReactionUpdateIdentity,
) -> anyhow::Result<()> {
    let p = ReactionEventProjection::from_update(reaction)?;
    if let Some(user) = reaction.user() {
        upsert_user_profile(pool, user).await?;
    }
    let mut tx = pool.begin().await?;
    let inserted = sqlx::query(
        r#"
        insert into telegram_message_reactions
            (chat_id, message_id, user_id, actor_chat_id, old_reactions, new_reactions,
             raw_json, event_at, reaction_bot_id, reaction_update_id)
        values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
        on conflict (reaction_bot_id, reaction_update_id, event_at)
            where reaction_bot_id is not null do nothing
        "#,
    )
    .bind(p.chat_id)
    .bind(p.message_id)
    .bind(p.user_id)
    .bind(p.actor_chat_id)
    .bind(&p.old_reactions)
    .bind(&p.new_reactions)
    .bind(&p.raw_json)
    .bind(p.event_at)
    .bind(identity.bot_id)
    .bind(i64::from(identity.update_id))
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() == 0 {
        // A replay of this identity must be the same archived event, not
        // a different message/actor or reaction payload. PostgreSQL's unique
        // index serializes concurrent inserts before this subsequent read.
        let same: bool = sqlx::query_scalar(
            r#"
            select chat_id = $1 and message_id = $2
               and user_id is not distinct from $3
               and actor_chat_id is not distinct from $4
               and old_reactions = $5 and new_reactions = $6
            from telegram_message_reactions
            where event_at = $7 and reaction_bot_id = $8 and reaction_update_id = $9
            "#,
        )
        .bind(p.chat_id)
        .bind(p.message_id)
        .bind(p.user_id)
        .bind(p.actor_chat_id)
        .bind(&p.old_reactions)
        .bind(&p.new_reactions)
        .bind(p.event_at)
        .bind(identity.bot_id)
        .bind(i64::from(identity.update_id))
        .fetch_one(&mut *tx)
        .await?;
        anyhow::ensure!(same, "conflicting reaction journal update identity");
    }
    // The state projection is an AFTER INSERT trigger on the journal: both
    // writes commit or fail together, including conflicts and stale events.
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn save_message_reaction_count_ordered(
    pool: &PgPool,
    reaction_count: &MessageReactionCountUpdated,
    identity: ReactionUpdateIdentity,
) -> anyhow::Result<()> {
    let p = ReactionCountProjection::from_update(reaction_count)?;
    sqlx::query(
        r#"
        insert into telegram_message_reaction_counts
            (chat_id, message_id, reactions, total_count, raw_json, event_at,
             reaction_bot_id, reaction_update_id)
        values ($1,$2,$3,$4,$5,$6,$7,$8)
        on conflict (chat_id, message_id) do update set
            reactions = excluded.reactions,
            total_count = excluded.total_count,
            raw_json = excluded.raw_json,
            event_at = excluded.event_at,
            updated_at = now(),
            reaction_bot_id = excluded.reaction_bot_id,
            reaction_update_id = excluded.reaction_update_id
        "#,
    )
    .bind(p.chat_id)
    .bind(p.message_id)
    .bind(p.reactions)
    .bind(p.total_count)
    .bind(p.raw_json)
    .bind(p.event_at)
    .bind(identity.bot_id)
    .bind(i64::from(identity.update_id))
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn save_message_reaction_count(
    pool: &PgPool,
    reaction_count: &MessageReactionCountUpdated,
) -> anyhow::Result<()> {
    let p = ReactionCountProjection::from_update(reaction_count)?;

    sqlx::query(
        r#"
        insert into telegram_message_reaction_counts
            (chat_id, message_id, reactions, total_count, raw_json, event_at)
        values ($1, $2, $3, $4, $5, $6)
        on conflict (chat_id, message_id) do update set
            reactions = excluded.reactions,
            total_count = excluded.total_count,
            raw_json = excluded.raw_json,
            event_at = excluded.event_at,
            updated_at = now(),
            reaction_bot_id = null,
            reaction_update_id = null
        "#,
    )
    .bind(p.chat_id)
    .bind(p.message_id)
    .bind(p.reactions)
    .bind(p.total_count)
    .bind(p.raw_json)
    .bind(p.event_at)
    .execute(pool)
    .await?;

    Ok(())
}

struct MemberEventProjection<'a> {
    snapshot: MemberSnapshot,
    actor_user_id: i64,
    old_status: String,
    was_present: bool,
    invite_link: Option<&'a str>,
    via_chat_folder_invite_link: bool,
}
impl<'a> MemberEventProjection<'a> {
    fn from_update(member: &'a ChatMemberUpdated) -> anyhow::Result<Self> {
        Ok(Self {
            snapshot: MemberSnapshot {
                chat_id: member.chat.id.0,
                user_id: i64::try_from(member.new_chat_member.user.id.0)?,
                status: chat_member_status(&member.new_chat_member.kind),
                is_admin: member.new_chat_member.kind.is_privileged(),
                is_present: member.new_chat_member.kind.is_present(),
                raw_json: serde_json::to_value(member)?,
                observed_at: crate::telegram::entities::timestamp_to_chrono(member.date),
            },
            actor_user_id: i64::try_from(member.from.id.0)?,
            old_status: chat_member_status(&member.old_chat_member.kind),
            was_present: member.old_chat_member.kind.is_present(),
            invite_link: member
                .invite_link
                .as_ref()
                .map(|link| link.invite_link.as_str()),
            via_chat_folder_invite_link: member.via_chat_folder_invite_link,
        })
    }
}
impl MemberSnapshot {
    fn from_observation(
        chat_id: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            chat_id,
            user_id: i64::try_from(member.user.id.0)?,
            status: chat_member_status(&member.kind),
            is_admin: member.kind.is_privileged(),
            is_present: member.kind.is_present(),
            raw_json: serde_json::to_value(member)?,
            observed_at,
        })
    }
}

pub async fn save_chat_member_event(
    pool: &PgPool,
    member: &ChatMemberUpdated,
) -> anyhow::Result<()> {
    let p = MemberEventProjection::from_update(member)?;
    upsert_user_profile(pool, &member.from).await?;
    upsert_user_profile(pool, &member.new_chat_member.user).await?;

    let s = &p.snapshot;
    // The event row has no unique key, so the event insert, snapshot,
    // chat-user update and confirmed-membership record must commit or
    // roll back together; otherwise a caller retry after a partial
    // failure would duplicate event rows.
    let mut tx = pool.begin().await?;
    sqlx::query(
        r#"
        insert into telegram_chat_member_events
            (
                chat_id, telegram_user_id, actor_user_id, old_status, new_status,
                invite_link, via_chat_folder_invite_link, raw_json, event_at
            )
        select $1, $2, $3, $4, $5, $6, $7, $8, $9
        where not exists (
            select 1 from public.telegram_chat_member_events e
            where e.chat_id = $1 and e.telegram_user_id = $2 and e.actor_user_id = $3
              and e.old_status is not distinct from $4
              and e.new_status is not distinct from $5
              and e.event_at = $9
        )
        "#,
    )
    .bind(s.chat_id)
    .bind(s.user_id)
    .bind(p.actor_user_id)
    .bind(&p.old_status)
    .bind(&s.status)
    .bind(p.invite_link)
    .bind(p.via_chat_folder_invite_link)
    .bind(&s.raw_json)
    .bind(s.observed_at)
    .execute(&mut *tx)
    .await?;

    let chat_id = s.chat_id;
    let user_id = s.user_id;
    let is_present = s.is_present;
    let event_at = s.observed_at;
    upsert_member_snapshot(&mut tx, p.snapshot).await?;
    update_chat_user_member_event(
        &mut tx,
        ChatUserMemberEvent {
            chat_id,
            user_id,
            was_present: p.was_present,
            is_present,
            invite_link: p.invite_link,
            via_chat_folder_invite_link: p.via_chat_folder_invite_link,
            event_at,
        },
    )
    .await?;
    // A departure is positive evidence of prior presence; banned→left isn't.
    if p.was_present && !is_present {
        super::membership::record_confirmed_membership_on(&mut *tx, chat_id, user_id, event_at)
            .await?;
    }

    tx.commit().await?;
    Ok(())
}

pub async fn refresh_known_member_snapshots(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    config: &Config,
) -> anyhow::Result<()> {
    // chat_member updates are sparse without admin rights, so startup refresh
    // improves reports for already-seen users without blocking the bot.
    for chat_id in config.managed_chat_ids() {
        let users = sqlx::query_as::<_, (i64,)>(
            r#"
            select distinct user_id
            from telegram_messages
            where chat_id = $1 and user_id is not null
            order by user_id
            limit 250
            "#,
        )
        .bind(chat_id)
        .fetch_all(pool)
        .await?;

        refresh_startup_member_observations(
            bot,
            chat_id,
            users.into_iter().map(|(user_id,)| user_id),
            |user_id, member| async move {
                // Preserve startup's two separate commits and requested key.
                upsert_user_profile(pool, &member.user).await?;
                let raw_json = serde_json::to_value(&member)?;
                let mut conn = pool.acquire().await?;
                upsert_member_snapshot(
                    &mut conn,
                    MemberSnapshot {
                        chat_id,
                        user_id,
                        status: chat_member_status(&member.kind),
                        is_admin: member.kind.is_privileged(),
                        is_present: member.kind.is_present(),
                        raw_json,
                        observed_at: Utc::now(),
                    },
                )
                .await?;
                Ok(())
            },
        )
        .await?;
    }

    Ok(())
}

/// Sequential startup observation loop shared by the existing PG path
/// and the admitted native selected owner. Caller owns the scoped author
/// selection and the actual persistence/identity policy. Transport errors
/// are best effort; a storage failure stops the sequence.
pub(crate) async fn refresh_startup_member_observations<F, Fut>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: i64,
    users: impl IntoIterator<Item = i64>,
    mut persist: F,
) -> anyhow::Result<()>
where
    F: FnMut(i64, teloxide::types::ChatMember) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    for user_id in users {
        if u64::try_from(user_id).is_err() {
            tracing::debug!(user_id, chat_id, "skip invalid negative Telegram user id");
            continue;
        }
        match fetch_chat_member_snapshot(bot, chat_id, user_id).await {
            Ok(member) => persist(user_id, member).await?,
            Err(err) => tracing::debug!(%err, user_id, chat_id, "failed to refresh chat member"),
        }
    }
    Ok(())
}

pub async fn refresh_chat_member_snapshot(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<()> {
    let member = fetch_chat_member_snapshot(bot, chat_id, user_id).await?;

    upsert_user_profile(pool, &member.user).await?;
    save_chat_member_snapshot(pool, chat_id, &member, Utc::now()).await
}

/// Shared actual Telegram observation fetch; native callers validate the
/// requested scope and returned identity before touching selected storage.
pub(crate) async fn fetch_chat_member_snapshot(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<teloxide::types::ChatMember> {
    let user_id_u64 = u64::try_from(user_id)?;
    Ok(bot
        .get_chat_member(ChatId(chat_id), UserId(user_id_u64))
        .await?)
}

pub async fn save_chat_member_snapshot(
    pool: &PgPool,
    chat_id: i64,
    member: &teloxide::types::ChatMember,
    observed_at: DateTime<Utc>,
) -> anyhow::Result<()> {
    let mut conn = pool.acquire().await?;
    upsert_member_snapshot(
        &mut conn,
        MemberSnapshot::from_observation(chat_id, member, observed_at)?,
    )
    .await
}

async fn upsert_member_snapshot(
    executor: &mut sqlx::PgConnection,
    snapshot: MemberSnapshot,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into telegram_chat_member_snapshots
            (chat_id, telegram_user_id, status, is_admin, is_present, raw_json, observed_at)
        values ($1, $2, $3, $4, $5, $6, $7)
        on conflict (chat_id, telegram_user_id) do update set
            status = excluded.status,
            is_admin = excluded.is_admin,
            is_present = excluded.is_present,
            raw_json = excluded.raw_json,
            observed_at = excluded.observed_at
        where excluded.observed_at >= telegram_chat_member_snapshots.observed_at
        "#,
    )
    .bind(snapshot.chat_id)
    .bind(snapshot.user_id)
    .bind(&snapshot.status)
    .bind(snapshot.is_admin)
    .bind(snapshot.is_present)
    .bind(snapshot.raw_json)
    .bind(snapshot.observed_at)
    .execute(&mut *executor)
    .await?;

    sqlx::query(
        r#"
        insert into telegram_chat_users
            (
                chat_id, telegram_user_id, member_status, is_admin,
                is_present, member_observed_at, updated_at,
                membership_first_confirmed_at, membership_last_confirmed_at
            )
        values ($1, $2, $3, $4, $5, $6, now(),
                case when $5 then $6 else null end,case when $5 then $6 else null end)
        on conflict (chat_id, telegram_user_id) do update set
            member_status = case when telegram_chat_users.member_observed_at is null or excluded.member_observed_at >= telegram_chat_users.member_observed_at then excluded.member_status else telegram_chat_users.member_status end,
            is_admin = case when telegram_chat_users.member_observed_at is null or excluded.member_observed_at >= telegram_chat_users.member_observed_at then excluded.is_admin else telegram_chat_users.is_admin end,
            is_present = case when telegram_chat_users.member_observed_at is null or excluded.member_observed_at >= telegram_chat_users.member_observed_at then excluded.is_present else telegram_chat_users.is_present end,
            member_observed_at = greatest(telegram_chat_users.member_observed_at,excluded.member_observed_at),
            membership_first_confirmed_at = least(telegram_chat_users.membership_first_confirmed_at,excluded.membership_first_confirmed_at),
            membership_last_confirmed_at = greatest(telegram_chat_users.membership_last_confirmed_at,excluded.membership_last_confirmed_at),
            updated_at = now()
        "#,
    )
    .bind(snapshot.chat_id)
    .bind(snapshot.user_id)
    .bind(&snapshot.status)
    .bind(snapshot.is_admin)
    .bind(snapshot.is_present)
    .bind(snapshot.observed_at)
    .execute(&mut *executor)
    .await?;

    Ok(())
}

async fn update_chat_user_member_event(
    executor: &mut sqlx::PgConnection,
    event: ChatUserMemberEvent<'_>,
) -> anyhow::Result<()> {
    let is_join = !event.was_present && event.is_present;
    let is_leave = event.was_present && !event.is_present;

    sqlx::query(
        r#"
        insert into telegram_chat_users
            (
                chat_id, telegram_user_id, first_joined_at, last_joined_at,
                last_left_at, last_invite_link, via_chat_folder_invite_link,
                updated_at
            )
        values (
            $1,
            $2,
            case when $3 then $4 else null end,
            case when $3 then $4 else null end,
            case when $7 then $4 else null end,
            $5,
            $6,
            now()
        )
        on conflict (chat_id, telegram_user_id) do update set
            first_joined_at = least(telegram_chat_users.first_joined_at,excluded.first_joined_at),
            last_joined_at = case
                when $3 then greatest(telegram_chat_users.last_joined_at,$4)
                else telegram_chat_users.last_joined_at
            end,
            last_left_at = case
                when $7 then greatest(telegram_chat_users.last_left_at,$4)
                else telegram_chat_users.last_left_at
            end,
            last_invite_link = coalesce(excluded.last_invite_link, telegram_chat_users.last_invite_link),
            via_chat_folder_invite_link = excluded.via_chat_folder_invite_link,
            updated_at = now()
        "#,
    )
    .bind(event.chat_id)
    .bind(event.user_id)
    .bind(is_join)
    .bind(event.event_at)
    .bind(event.invite_link)
    .bind(event.via_chat_folder_invite_link)
    .bind(is_leave)
    .execute(&mut *executor)
    .await?;

    Ok(())
}

fn chat_member_status(kind: &ChatMemberKind) -> String {
    match kind {
        ChatMemberKind::Owner(_) => "creator",
        ChatMemberKind::Administrator(_) => "administrator",
        ChatMemberKind::Member(_) => "member",
        ChatMemberKind::Restricted(_) => "restricted",
        ChatMemberKind::Left => "left",
        ChatMemberKind::Banned(_) => "banned",
    }
    .to_string()
}
/// Edit API может вернуть ответ без reply-полей; связь известна из команды.
pub async fn record_bot_reply(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
    command: &Message,
    text_projection: Option<&str>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        command.chat.id.0 == chat_id,
        "bot reply must belong to the command chat"
    );
    sqlx::query("update telegram_messages set reply_to_message_id = coalesce(reply_to_message_id, $3), reply_to_user_id = coalesce(reply_to_user_id, $4), text = coalesce($5, text) where chat_id = $1 and message_id = $2")
        .bind(chat_id).bind(message_id).bind(command.id.0).bind(command.from.as_ref().map(|user| user.id.0 as i64))
        .bind(text_projection).execute(pool).await?;
    Ok(())
}

/// Static SQL predicate for an authored substantive Telegram archive row.
/// Callers substitute only this literal and fixed bind-parameter names into
/// audited query templates; every runtime value is passed with sqlx bind(). Membership
/// updates remain stored but are not the first message or a moderation sample.
pub(crate) const AUTHORED_CONTENT_SQL: &str = r#"
    source_channel_id is null and sender_chat_id is null
    and not coalesce(is_automatic_forward,false)
    and not coalesce(raw_json ?| array['new_chat_members','left_chat_member'],false)
    and (nullif(btrim(text),'') is not null
        or nullif(btrim(raw_json->>'text'),'') is not null
        or nullif(btrim(raw_json->>'caption'),'') is not null
        or has_photo or has_video or has_document or has_audio
        or has_voice or has_sticker or has_animation
        or coalesce(raw_json ?| array['photo','video','document','audio','voice',
            'sticker','animation','poll','video_note','contact','location','venue',
            'dice','paid_media','story','game','live_photo','checklist','rich_message'],false))
"#;

/// At most limit+1 rows suffice to distinguish a newcomer from an established
/// participant. Ordering uses the existing chat/user/created_at index.
pub(crate) const AUTHORED_ACTIVITY_SQL: &str = r#"
    select count(*) as message_count, min(created_at) as first_content_at
    from (
        select created_at from telegram_messages
        where chat_id=m.chat_id and user_id=m.user_id and AUTHORED_CONTENT_PREDICATE
        order by created_at,message_id limit ($LIMIT::bigint+1)
    ) content
"#;

#[cfg(test)]
mod confirmed_archive_tests {
    use super::*;

    const CHAT: i64 = -1002;
    const ID: i32 = 1700000227;

    fn confirmation(text: &str, edited_at: Option<i64>) -> Message {
        let mut data = serde_json::json!({
            "chat": {"id": CHAT, "type": "supergroup", "title": "fixture"},
            "message_id": ID,
            "date": 1700000000,
            "from": {"id": 87700227, "is_bot": true, "first_name": "fixture"},
            "text": text,
        });
        if let Some(at) = edited_at {
            data["edit_date"] = at.into();
        }
        serde_json::from_value(data).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn confirmed_url_failure_rolls_back_and_edits_reconcile_once() -> anyhow::Result<()> {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
        let mut config = crate::config::test_config();
        config.chat_retrieval_embeddings_enabled = true;
        sqlx::query("alter table public.telegram_message_url_evidence add constraint test_confirmed_rollback_1700000227 check (message_id != 1700000227) not valid")
            .execute(&pool).await?;
        let original = confirmation("See https://example.com/archival", None);
        let write = save_confirmed(&pool, &original, &config, None).await;
        sqlx::query("alter table public.telegram_message_url_evidence drop constraint test_confirmed_rollback_1700000227")
            .execute(&pool).await?;
        let injected = write.unwrap_err().downcast::<sqlx::Error>()?;
        assert!(
            injected
                .as_database_error()
                .is_some_and(|db| db.constraint() == Some("test_confirmed_rollback_1700000227"))
        );
        let exists: bool = sqlx::query_scalar(
            "select exists(select 1 from telegram_messages where chat_id = $1 and message_id = $2)",
        )
        .bind(CHAT)
        .bind(ID)
        .fetch_one(&pool)
        .await?;
        assert!(!exists, "failed URL write must roll back the message");

        assert!(
            save_confirmed(&pool, &original, &config, None)
                .await?
                .inserted
        );
        let initial_urls: i64 = sqlx::query_scalar("select count(*) from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2")
            .bind(CHAT).bind(ID).fetch_one(&pool).await?;
        assert_eq!(initial_urls, 1);
        let bot_jobs: i64 = sqlx::query_scalar("select count(*) from public.telegram_message_embeddings_gemma2 where chat_id = $1 and message_id = $2")
            .bind(CHAT).bind(ID).fetch_one(&pool).await?;
        assert_eq!(
            bot_jobs, 0,
            "fresh confirmed bot replies don't enqueue an embedding"
        );
        // Seed the legacy/imported vector that MCP could otherwise still see.
        sqlx::query("insert into public.telegram_message_embeddings_gemma2 (chat_id, message_id, status, embedding, embedding_model) values ($1,$2,'ready',array_fill(0.1::real, array[512])::vector,'fixture')")
            .bind(CHAT).bind(ID).execute(&pool).await?;
        let edit = confirmation("Link removed", Some(1700000100));
        let (a, b) = tokio::join!(
            save_confirmed(&pool, &edit, &config, None),
            save_confirmed(&pool, &edit, &config, None)
        );
        assert!(!a?.inserted && !b?.inserted);
        save_confirmed(&pool, &original, &config, None).await?;

        let (text, count): (String, i32) = sqlx::query_as(
            "select text, edit_count from telegram_messages where chat_id = $1 and message_id = $2",
        )
        .bind(CHAT)
        .bind(ID)
        .fetch_one(&pool)
        .await?;
        assert_eq!((text.as_str(), count), ("Link removed", 1));
        let edits: Vec<(String, String)> = sqlx::query_as("select old_text, new_text from telegram_message_edits where chat_id = $1 and message_id = $2")
            .bind(CHAT).bind(ID).fetch_all(&pool).await?;
        assert_eq!(
            edits,
            [(
                "See https://example.com/archival".to_owned(),
                "Link removed".to_owned()
            )]
        );
        let remaining_urls: i64 = sqlx::query_scalar("select count(*) from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2")
            .bind(CHAT).bind(ID).fetch_one(&pool).await?;
        assert_eq!(remaining_urls, 0);
        let embeddings: i64 = sqlx::query_scalar("select count(*) from public.telegram_message_embeddings_gemma2 where chat_id = $1 and message_id = $2")
            .bind(CHAT).bind(ID).fetch_one(&pool).await?;
        assert_eq!(
            embeddings, 0,
            "confirmed bot replies stay outside the embedding corpus"
        );

        sqlx::query("delete from telegram_message_edits where chat_id = $1 and message_id = $2")
            .bind(CHAT)
            .bind(ID)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_messages where chat_id = $1 and message_id = $2")
            .bind(CHAT)
            .bind(ID)
            .execute(&pool)
            .await?;
        Ok(())
    }
}
