//! Native identity/activity tables for the actual incoming archive transaction.
//! Profile refresh workers, membership and moderation writers are not ported.
use super::*;

pub const NATIVE_USER_PROFILES_DDL: &str = "CREATE TABLE telegram_user_profiles (
    telegram_user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT,
    is_bot INTEGER NOT NULL, is_premium INTEGER, language_code TEXT, last_seen_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    bio TEXT, profile_photo_small_file_id TEXT, profile_photo_small_file_unique_id TEXT, profile_photo_big_file_id TEXT,
    profile_photo_big_file_unique_id TEXT, profile_photo_file_id TEXT, profile_photo_file_unique_id TEXT,
    profile_photo_width INTEGER, profile_photo_height INTEGER, profile_photo_count INTEGER,
    emoji_status_custom_emoji_id TEXT, profile_accent_color_id INTEGER, profile_raw_json TEXT,
    profile_refreshed_at TEXT, profile_refresh_error TEXT, personal_channel_chat_id INTEGER,
    personal_channel_title TEXT, personal_channel_username TEXT, personal_channel_message_count INTEGER,
    personal_channel_last_message_id INTEGER, personal_channel_last_message_at TEXT, personal_channel_last_text TEXT,
    personal_channel_has_adult_links INTEGER NOT NULL, personal_channel_raw_json TEXT, personal_channel_refreshed_at TEXT,
    personal_channel_fetch_error TEXT, profile_refresh_failure_count INTEGER NOT NULL, profile_refresh_retry_at TEXT
)";
pub const NATIVE_USERNAME_ALIASES_DDL: &str = "CREATE TABLE telegram_username_aliases (
    username_normalized TEXT NOT NULL, telegram_peer_id INTEGER NOT NULL,
    peer_type TEXT NOT NULL CHECK (peer_type IN ('user','bot','private_chat','group','supergroup','channel')),
    source TEXT NOT NULL CHECK (source IN ('user_update','profile_refresh','configured_chat_refresh','known_bot_refresh')),
    observed_at TEXT NOT NULL, is_active INTEGER NOT NULL,
    PRIMARY KEY (username_normalized,telegram_peer_id,peer_type,source)
)";
pub const NATIVE_CHAT_USERS_DDL: &str = "CREATE TABLE telegram_chat_users (
    chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
    first_seen_at TEXT, last_seen_at TEXT, first_message_id INTEGER, last_message_id INTEGER,
    message_count INTEGER NOT NULL, reply_count INTEGER NOT NULL, link_count INTEGER NOT NULL, media_count INTEGER NOT NULL,
    reply_to_channel_post_count INTEGER NOT NULL, reply_to_bot_count INTEGER NOT NULL,
    member_status TEXT, is_admin INTEGER NOT NULL, is_present INTEGER, member_observed_at TEXT,
    first_joined_at TEXT, last_joined_at TEXT, last_left_at TEXT, last_invite_link TEXT,
    via_chat_folder_invite_link INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    is_spammer INTEGER NOT NULL, spam_score INTEGER NOT NULL, spam_message_count INTEGER NOT NULL,
    spam_last_marked_at TEXT, spam_reason TEXT, spam_type TEXT, spam_types TEXT NOT NULL,
    spam_profile_labels TEXT NOT NULL, spam_profile_note TEXT,
    membership_first_confirmed_at TEXT, membership_last_confirmed_at TEXT,
    CHECK ((membership_first_confirmed_at IS NULL AND membership_last_confirmed_at IS NULL) OR
      (membership_first_confirmed_at IS NOT NULL AND membership_last_confirmed_at IS NOT NULL AND membership_first_confirmed_at <= membership_last_confirmed_at)),
    PRIMARY KEY (chat_id,telegram_user_id)
)";
pub const NATIVE_PROFILE_REFRESH_INTENTS_DDL: &str = "CREATE TABLE telegram_profile_refresh_intents (
    instance_id TEXT NOT NULL, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
    revision INTEGER NOT NULL, attempts INTEGER NOT NULL, next_attempt_at TEXT NOT NULL,
    completed_revision INTEGER, failed_at TEXT, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    PRIMARY KEY (instance_id,chat_id,telegram_user_id)
)";

pub(super) async fn require_layout(conn: &Connection) -> anyhow::Result<()> {
    for (table, ddl) in [
        ("telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
        ("telegram_username_aliases", NATIVE_USERNAME_ALIASES_DDL),
        ("telegram_chat_users", NATIVE_CHAT_USERS_DDL),
        (
            "telegram_profile_refresh_intents",
            NATIVE_PROFILE_REFRESH_INTENTS_DDL,
        ),
    ] {
        let mut rows = conn
            .query(
                "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
                (table,),
            )
            .await?;
        let actual = rows
            .next()
            .await?
            .context("missing native identity table")?
            .get::<String>(0)?;
        ensure!(
            rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
            "incompatible native identity schema: {table}"
        );
    }
    // Read-only dependency on existing comment jobs. Its own native writer
    // and ID allocator are outside this slice; a generic imported table is
    // sufficient for this exact two-column read.
    let mut rows = conn
        .query("PRAGMA table_info(post_comment_jobs)", ())
        .await?;
    let mut flags = (false, false);
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(1)?;
        let ty = row.get::<String>(2)?;
        match name.as_str() {
            "discussion_chat_id" => {
                flags.0 = ty.eq_ignore_ascii_case("INTEGER") && row.get::<i64>(3)? == 1
            }
            "bot_comment_message_id" => flags.1 = ty.eq_ignore_ascii_case("INTEGER"),
            _ => {}
        }
    }
    ensure!(
        flags.0 && flags.1,
        "missing typed post_comment_jobs activity dependency"
    );
    Ok(())
}

pub(super) fn validate_message_user_ids(msg: &Message) -> anyhow::Result<()> {
    for user in [
        msg.from.as_ref(),
        msg.reply_to_message().and_then(|r| r.from.as_ref()),
        msg.via_bot.as_ref(),
    ] {
        if let Some(user) = user {
            ensure!(
                i64::try_from(user.id.0).is_ok(),
                "Telegram user ID does not fit archive identity"
            );
        }
    }
    Ok(())
}

fn nullable_string(row: &turso::Row, index: usize) -> anyhow::Result<Option<String>> {
    match row.get_value(index)? {
        Value::Null => Ok(None),
        Value::Text(v) => Ok(Some(v)),
        _ => anyhow::bail!("invalid imported identity text"),
    }
}
fn checked_integer(row: &turso::Row, index: usize) -> anyhow::Result<i64> {
    match row.get_value(index)? {
        Value::Integer(v) => Ok(v),
        _ => anyhow::bail!("invalid imported identity integer"),
    }
}
fn checked_bool(v: i64) -> anyhow::Result<bool> {
    match v {
        0 => Ok(false),
        1 => Ok(true),
        _ => anyhow::bail!("invalid imported identity boolean"),
    }
}

pub(super) async fn observe_profiles(
    conn: &Connection,
    msg: &Message,
    now: &str,
) -> anyhow::Result<()> {
    // Match PostgreSQL observation order: author, then replied-to author.
    // These are arrival-order profile observations, independent of edit-date
    // rejection. On successful writes values match the existing PG path;
    // on failure this staging transaction also rolls back the profiles.
    if let Some(user) = msg.from.as_ref() {
        observe_user(conn, user, now).await?;
    }
    if let Some(user) = msg.reply_to_message().and_then(|r| r.from.as_ref()) {
        observe_user(conn, user, now).await?;
    }
    Ok(())
}
pub(super) async fn observe_user(conn: &Connection, user: &User, now: &str) -> anyhow::Result<()> {
    let user_id = i64::try_from(user.id.0)?;
    let new_username = user
        .username
        .as_deref()
        .and_then(normalize_telegram_username);
    let mut rows=conn.query("SELECT username,is_bot,last_seen_at,updated_at FROM telegram_user_profiles WHERE telegram_user_id=?",(user_id,)).await?;
    let previous = match rows.next().await? {
        Some(row) => {
            parse_time(&row.get::<String>(2)?)?;
            parse_time(&row.get::<String>(3)?)?;
            let result = (
                nullable_string(&row, 0)?,
                checked_bool(checked_integer(&row, 1)?)?,
            );
            ensure!(rows.next().await?.is_none(), "nonunique profile identity");
            Some(result)
        }
        None => None,
    };
    drop(rows);
    conn.execute("INSERT INTO telegram_user_profiles (telegram_user_id,username,first_name,last_name,is_bot,is_premium,language_code,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?8,0,0)
        ON CONFLICT(telegram_user_id) DO UPDATE SET username=excluded.username,first_name=excluded.first_name,last_name=excluded.last_name,
          is_bot=excluded.is_bot,is_premium=excluded.is_premium,language_code=excluded.language_code,last_seen_at=excluded.last_seen_at,updated_at=excluded.updated_at",
        params_from_iter(vec![Value::Integer(user_id),nullable_text(user.username.as_deref()),text_value(&user.first_name),nullable_text(user.last_name.as_deref()),
          Value::Integer(i64::from(user.is_bot)),Value::Integer(i64::from(user.is_premium)),nullable_text(user.language_code.as_deref()),text_value(now)])).await?;
    if user_alias_identity_changed(previous.as_ref(), new_username.as_deref(), user.is_bot) {
        conn.execute("UPDATE telegram_username_aliases SET is_active=0 WHERE telegram_peer_id=? AND peer_type IN ('user','bot')",(user_id,)).await?;
    }
    if let Some(username) = new_username {
        let peer = if user.is_bot {
            TelegramPeerType::Bot
        } else {
            TelegramPeerType::User
        };
        conn.execute("INSERT INTO telegram_username_aliases (username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active)
          VALUES (?1,?2,?3,'user_update',?4,1)
          ON CONFLICT(username_normalized,telegram_peer_id,peer_type,source) DO UPDATE SET observed_at=excluded.observed_at,is_active=1",
          (username.as_str(),user_id,peer.as_str(),now)).await?;
    }
    Ok(())
}

pub(super) async fn record_first_activity(
    conn: &Connection,
    msg: &Message,
    p: &TelegramMessageProjection,
    config: &Config,
    now: &str,
) -> anyhow::Result<()> {
    let Some(activity) = ChatUserActivityProjection::from_message(msg, p.source_channel_id) else {
        return Ok(());
    };
    let chat = activity.chat_id;
    let user = activity.user_id;
    let reply = activity.reply_to_message_id.map(i64::from);
    // Same recursive UNION (cycle-safe) and comment-job lookup as PostgreSQL.
    let mut flags=conn.query("WITH RECURSIVE ancestors(message_id,reply_to_message_id,source_channel_id) AS (
          SELECT message_id,reply_to_message_id,source_channel_id FROM telegram_messages WHERE chat_id=?1 AND message_id=?2
          UNION SELECT p.message_id,p.reply_to_message_id,p.source_channel_id FROM telegram_messages p JOIN ancestors c ON p.chat_id=?1 AND p.message_id=c.reply_to_message_id
        ) SELECT EXISTS(SELECT 1 FROM ancestors WHERE source_channel_id IS NOT NULL),
          EXISTS(SELECT 1 FROM post_comment_jobs WHERE discussion_chat_id=?1 AND bot_comment_message_id=?2)",
        (chat,reply)).await?;
    let row = flags.next().await?.context("missing activity flags")?;
    let channel = checked_bool(checked_integer(&row, 0)?)?;
    let bot = checked_bool(checked_integer(&row, 1)?)?;
    ensure!(flags.next().await?.is_none(), "ambiguous activity flags");
    drop(flags);
    let increments = [
        1,
        i64::from(reply.is_some()),
        i64::from(activity.has_links),
        i64::from(activity.has_media),
        i64::from(channel),
        i64::from(bot),
    ];
    let mut old=conn.query("SELECT first_seen_at,last_seen_at,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count
      FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await?;
    if let Some(row) = old.next().await? {
        for idx in 0..2 {
            if let Some(v) = nullable_string(&row, idx)? {
                parse_time(&v)?;
            }
        }
        for (i, inc) in increments.iter().enumerate() {
            let count = checked_integer(&row, i + 2)?;
            ensure!(
                count >= 0 && count.checked_add(*inc).is_some(),
                "invalid or overflowing imported activity counter"
            );
        }
        ensure!(old.next().await?.is_none(), "nonunique activity identity");
    }
    drop(old);
    let event = time_text(activity.event_at);
    let message = i64::from(activity.message_id);
    let affected=conn.execute("INSERT INTO telegram_chat_users (
      chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,
      message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,
      is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels)
      VALUES (?1,?2,?3,?3,?4,?4,?5,?6,?7,?8,?9,?10,0,0,?11,?11,0,0,0,'{}','[]')
      ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET
      first_seen_at=CASE WHEN telegram_chat_users.first_seen_at IS NULL OR excluded.first_seen_at < telegram_chat_users.first_seen_at THEN excluded.first_seen_at ELSE telegram_chat_users.first_seen_at END,
      last_seen_at=CASE WHEN telegram_chat_users.last_seen_at IS NULL OR excluded.last_seen_at > telegram_chat_users.last_seen_at THEN excluded.last_seen_at ELSE telegram_chat_users.last_seen_at END,
      first_message_id=CASE WHEN telegram_chat_users.first_seen_at IS NULL OR excluded.first_seen_at < telegram_chat_users.first_seen_at THEN excluded.first_message_id ELSE telegram_chat_users.first_message_id END,
      last_message_id=CASE WHEN telegram_chat_users.last_seen_at IS NULL OR excluded.last_seen_at > telegram_chat_users.last_seen_at THEN excluded.last_message_id ELSE telegram_chat_users.last_message_id END,
      message_count=telegram_chat_users.message_count+excluded.message_count,reply_count=telegram_chat_users.reply_count+excluded.reply_count,
      link_count=telegram_chat_users.link_count+excluded.link_count,media_count=telegram_chat_users.media_count+excluded.media_count,
      reply_to_channel_post_count=telegram_chat_users.reply_to_channel_post_count+excluded.reply_to_channel_post_count,
      reply_to_bot_count=telegram_chat_users.reply_to_bot_count+excluded.reply_to_bot_count,updated_at=excluded.updated_at",
      params_from_iter(vec![Value::Integer(chat),Value::Integer(user),text_value(&event),Value::Integer(message),
      Value::Integer(increments[0]),Value::Integer(increments[1]),Value::Integer(increments[2]),Value::Integer(increments[3]),Value::Integer(increments[4]),Value::Integer(increments[5]),text_value(now)])).await?;
    ensure!(
        affected == 1,
        "activity identity write did not affect exactly one row"
    );
    if !msg.is_automatic_forward()
        && config.new_user_audit_enabled
        && config.chat_allows(chat, |c| c.moderation)
    {
        // This is the existing durable intent contract, not its worker.
        let instance = config.community.instance.id.as_str();
        let mut prior=conn.query("SELECT revision FROM telegram_profile_refresh_intents WHERE instance_id=? AND chat_id=? AND telegram_user_id=?",(instance,chat,user)).await?;
        if let Some(row) = prior.next().await? {
            let rev = checked_integer(&row, 0)?;
            ensure!(
                rev > 0 && rev.checked_add(1).is_some(),
                "invalid profile intent revision"
            );
            ensure!(
                prior.next().await?.is_none(),
                "nonunique profile intent identity"
            );
        }
        drop(prior);
        conn.execute("INSERT INTO telegram_profile_refresh_intents
          (instance_id,chat_id,telegram_user_id,revision,attempts,next_attempt_at,created_at,updated_at)
          VALUES (?1,?2,?3,1,0,?4,?4,?4)
          ON CONFLICT(instance_id,chat_id,telegram_user_id) DO UPDATE SET revision=telegram_profile_refresh_intents.revision+1,
            attempts=0,next_attempt_at=excluded.next_attempt_at,failed_at=NULL,last_error=NULL,updated_at=excluded.updated_at",
          (instance,chat,user,now)).await?;
    }
    Ok(())
}
