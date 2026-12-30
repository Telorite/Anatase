//! Shared read-only stats key/receipt checks. Ordinary and selected wrappers
//! retain their existing owner, route and projection validation. None of
//! these facts confers owner, delivery, cursor or ACK authority.
use crate::db::{inbox::MAX_INBOX_ATTEMPTS, turso_time::parse_canonical_timestamp};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use teloxide::types::Message;
#[cfg(any(test, feature = "turso-origin-audit"))]
use teloxide::types::{Update, UpdateKind};
use turso::Connection;

#[derive(Clone, Copy)]
pub(crate) struct StatsKeyFacts<'a> {
    pub(crate) bot: i64,
    pub(crate) update: i64,
    pub(crate) chat: i64,
    pub(crate) message: i32,
    pub(crate) actor: i64,
    pub(crate) digest: &'a str,
    pub(crate) personal: bool,
    pub(crate) ping: bool,
}

// Exact vocabulary used by the existing receipt transition and sending
// recovery. The actual terminal validator is stricter than the legacy
// selected census; old selected acceptance is not changed.
pub(super) const ERROR_UNKNOWN: &str = "native_topword_delivery_unknown";
pub(super) const ERROR_ADDRESS_MISSING: &str = "native_topword_address_missing";
pub(super) const ERROR_REJECTED: &str = "native_topword_rejected";
pub(super) const ERROR_RETRY_EXHAUSTED: &str = "telegram_retry_exhausted";

#[cfg(feature = "turso-origin-audit")]
pub(crate) fn actual_dead_error_matches(state: &str, attempts: i64, error: Option<&str>) -> bool {
    match (state, error) {
        ("unknown", Some(ERROR_UNKNOWN))
        | ("accepted_unaddressable", Some(ERROR_ADDRESS_MISSING))
        | ("rejected", Some(ERROR_REJECTED)) => true,
        ("rejected", Some(ERROR_RETRY_EXHAUSTED)) => attempts == i64::from(MAX_INBOX_ATTEMPTS),
        _ => false,
    }
}

#[cfg(any(test, feature = "turso-origin-audit"))]
pub(crate) struct StatsMarker {
    pub(crate) canonical: serde_json::Value,
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) state: String,
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) phase: &'static str,
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) status: &'static str,
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) completed: Option<String>,
}

pub(crate) fn text_digest(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
pub(crate) fn command_digest(msg: &Message, personal: bool, ping: bool) -> Result<String> {
    let text = msg.text().context("native stats command text missing")?;
    if ping {
        let payload = serde_json::to_vec(&(
            "native-health-ping-v1",
            text,
            msg.thread_id,
            msg.sender_chat.is_some(),
            msg.is_automatic_forward(),
        ))?;
        return Ok(Sha256::digest(payload)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect());
    }
    if !personal {
        return Ok(text_digest(text));
    }
    // Personal routes may use the replied-to author when no explicit target
    // is present. Bind this semantic input in the immutable receipt digest
    // (not the whole private reply body). /me still ignores it for routing.
    let replied = msg.reply_to_message();
    let reply_user = replied
        .filter(|m| m.sender_chat.is_none())
        .and_then(|m| m.from.as_ref())
        .map(|u| i64::try_from(u.id.0))
        .transpose()?;
    let payload = serde_json::to_vec(&(
        "native-personal-request-v1",
        text,
        replied.map(|m| m.id.0),
        reply_user,
        msg.sender_chat.is_some(),
    ))?;
    Ok(Sha256::digest(payload)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}
pub(crate) fn verify_payload_facts(payload: &str, key: &StatsKeyFacts<'_>) -> Result<()> {
    let update: teloxide::types::Update =
        serde_json::from_str(payload).context("invalid native topword archived update")?;
    ensure!(
        i64::from(update.id.0) == key.update,
        "native topword stored update id mismatch"
    );
    let teloxide::types::UpdateKind::Message(raw) = update.kind else {
        anyhow::bail!("native topword stored kind mismatch")
    };
    ensure!(
        raw.chat.id.0 == key.chat
            && raw.id.0 == key.message
            && raw.from.as_ref().and_then(|u| i64::try_from(u.id.0).ok()) == Some(key.actor)
            && command_digest(&raw, key.personal, key.ping)? == key.digest,
        "native topword stored command identity/digest mismatch"
    );
    Ok(())
}

pub(crate) async fn check_intent_key(
    tx: &Connection,
    key: &StatsKeyFacts<'_>,
) -> Result<(String, i64, String)> {
    let mut rows=tx.query("SELECT chat_id,message_id,requester_user_id,request_sha256,state,attempts,next_attempt_at FROM native_topword_reply_intents WHERE bot_id=?1 AND update_id=?2",(key.bot,key.update)).await?;
    let row = rows
        .next()
        .await?
        .context("missing prepared topword intent")?;
    ensure!(
        row.get::<i64>(0)? == key.chat
            && row.get::<i64>(1)? == i64::from(key.message)
            && row.get::<i64>(2)? == key.actor
            && row.get::<String>(3)? == key.digest,
        "native topword intent identity/digest mismatch"
    );
    let out = (row.get(4)?, row.get(5)?, row.get(6)?);
    ensure!(
        rows.next().await?.is_none(),
        "duplicate native topword intent"
    );
    Ok(out)
}
pub(crate) fn validate_intent_state(
    state: &str,
    attempts: i64,
    inbox: &str,
    next: &str,
    started: Option<&str>,
    completed: Option<&str>,
) -> Result<()> {
    let expected = match state {
        "prepared" | "sending" => "pending",
        "confirmed" => "done",
        "unknown" | "rejected" | "accepted_unaddressable" => "dead",
        _ => anyhow::bail!("invalid native topword state"),
    };
    ensure!(
        inbox == expected
            && (0..=i64::from(MAX_INBOX_ATTEMPTS)).contains(&attempts)
            && (state != "prepared" || attempts < i64::from(MAX_INBOX_ATTEMPTS)),
        "native topword intent/inbox terminal consistency mismatch"
    );
    ensure!(
        parse_canonical_timestamp(next).is_some(),
        "invalid native topword retry UTC timestamp"
    );
    for time in [started, completed] {
        ensure!(
            time.is_none_or(|v| parse_canonical_timestamp(v).is_some()),
            "invalid native topword intent UTC timestamp"
        );
    }
    Ok(())
}

#[cfg(any(test, feature = "turso-origin-audit"))]
pub(crate) async fn stats_marker_on(
    conn: &Connection,
    bot: i64,
    chat: i64,
    profile: &[u8; 32],
    id: i64,
) -> Result<Option<StatsMarker>> {
    let mut rows=conn.query("SELECT r.mode,r.route,r.scope_chat,r.profile_digest,r.phase,r.completed_at,i.kind,i.status,i.attempts,i.payload,i.processed_at,p.state,p.completed_at,p.chat_id,p.message_id,p.requester_user_id FROM telegram_ingress_receipt r JOIN telegram_update_inbox i ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update LEFT JOIN native_topword_reply_intents p ON p.bot_id=r.bot_id AND p.update_id=r.update_id WHERE r.bot_id=? AND r.update_id=?",(bot,id)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    if row.get::<String>(0)? == "inbox" {
        ensure!(
            row.get::<Option<String>>(11)?.is_none() && rows.next().await?.is_none(),
            "archive marker cannot own stats intent"
        );
        return Ok(None);
    }
    let state = row.get::<String>(11)?;
    let (phase, status) = match state.as_str() {
        "prepared" | "sending" => ("delegated", "pending"),
        "confirmed" => ("applied", "done"),
        "unknown" | "rejected" | "accepted_unaddressable" => ("dead", "dead"),
        _ => anyhow::bail!("invalid delegated stats intent state"),
    };
    let completed = row.get::<Option<String>>(5)?;
    ensure!(
        row.get::<String>(0)? == "stats"
            && row.get::<String>(1)? == "command_stats"
            && row.get::<i64>(2)? == chat
            && row.get_value(3)? == turso::Value::Blob(profile.to_vec())
            && row.get::<String>(4)? == phase
            && row.get::<String>(6)? == "message"
            && row.get::<String>(7)? == status
            && row.get::<i64>(8)? == 0
            && row.get::<Option<String>>(10)? == completed
            && row.get::<Option<String>>(12)? == completed
            && row.get::<i64>(13)? == chat,
        "stats marker/intent/inbox mismatch"
    );
    let canonical: serde_json::Value = serde_json::from_str(&row.get::<String>(9)?)?;
    let update: Update = serde_json::from_value(canonical.clone())?;
    let UpdateKind::Message(msg) = update.kind else {
        anyhow::bail!("stats marker origin kind mismatch")
    };
    ensure!(
        i64::from(update.id.0) == id
            && msg.chat.id.0 == chat
            && i64::from(msg.id.0) == row.get::<i64>(14)?
            && msg.from.as_ref().and_then(|u| i64::try_from(u.id.0).ok())
                == Some(row.get::<i64>(15)?)
            && rows.next().await?.is_none(),
        "stats marker origin mismatch"
    );
    Ok(Some(StatsMarker {
        canonical,
        #[cfg(feature = "turso-origin-audit")]
        state,
        #[cfg(feature = "turso-origin-audit")]
        phase,
        #[cfg(feature = "turso-origin-audit")]
        status,
        #[cfg(feature = "turso-origin-audit")]
        completed,
    }))
}

pub(crate) async fn require_confirmed_address(
    c: &Connection,
    bot: i64,
    chat: i64,
    id: i64,
) -> Result<()> {
    let mut facts = c
        .query(
            "SELECT user_id FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (chat, id),
        )
        .await?;
    let row = facts
        .next()
        .await?
        .context("confirmed stats page archive row absent")?;
    ensure!(
        row.get::<Option<i64>>(0)? == Some(bot) && facts.next().await?.is_none(),
        "confirmed stats page archive identity mismatch"
    );
    Ok(())
}
