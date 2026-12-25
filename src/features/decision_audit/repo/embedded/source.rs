//! Native same-transaction revalidation of the immutable Decision source.
//! Mirrors repo::current_in_tx, examples::sources_are_current, topics::snapshot_is_current
//! and repeated_offer::prior_ids. This source closure has no action authority.
//! The labels layout is a draft from migration 20260821100000; its independent
//! source-catalog/import proof is still required before combined rollout.
use super::*;
use crate::{
    db::telegram::{
        NATIVE_CHAT_USERS_DDL, NATIVE_MEMBER_SNAPSHOTS_DDL, NATIVE_MESSAGES_DDL,
        NATIVE_USER_PROFILES_DDL,
    },
    features::decision_audit::{
        examples::{ExampleSource, MAX_EXAMPLE_CHARS, MAX_EXAMPLES, MAX_SOURCE_CHARS},
        repeated_offer,
        topics::PostSnapshot,
    },
};

#[derive(Debug, Clone, Copy)]
pub struct DecisionSourceFloors {
    pub messages: i64,
    pub label_events: i64,
}

/// Exact typed reference proposed from the actual PostgreSQL migration;
/// independent native import catalog proof is explicitly pending.
pub const NATIVE_SPAM_LABEL_EVENTS_DDL: &str = "CREATE TABLE spam_label_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL, label TEXT NOT NULL CHECK(label IN ('spam','not_spam')),
 subtype TEXT, source TEXT NOT NULL CHECK(source IN ('owner_review','owner_manual','legacy_backfill','system')),
 reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(evidence)),
 operator_telegram_user_id INTEGER, created_at TEXT NOT NULL
)";

pub(super) async fn require_layout(c: &Connection, floors: DecisionSourceFloors) -> Result<()> {
    require_native_identity(c, "telegram_messages", NATIVE_MESSAGES_DDL, floors.messages).await?;
    require_native_identity(
        c,
        "spam_label_events",
        NATIVE_SPAM_LABEL_EVENTS_DDL,
        floors.label_events,
    )
    .await?;
    for (name, ddl) in [
        ("telegram_chat_users", NATIVE_CHAT_USERS_DDL),
        ("telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
        (
            "telegram_chat_member_snapshots",
            NATIVE_MEMBER_SNAPSHOTS_DDL,
        ),
    ] {
        require_definition(c, "table", name, ddl).await?;
    }
    let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','spam_label_events','telegram_chat_users','telegram_user_profiles','telegram_chat_member_snapshots') LIMIT 1",()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected Decision source trigger"
    );
    Ok(())
}

pub(super) async fn validate_rows(c: &Connection) -> Result<()> {
    for query in [
        "SELECT created_at,edited_at,deleted_by_bot_at,spam_marked_at FROM telegram_messages",
        "SELECT created_at,NULL,NULL,NULL FROM spam_label_events",
        "SELECT observed_at,NULL,NULL,NULL FROM telegram_chat_member_snapshots",
    ] {
        let mut rows = c.query(query, ()).await?;
        while let Some(row) = rows.next().await? {
            parse_time(&row.get::<String>(0)?)?;
            for i in 1..4 {
                optional_time(&row, i)?;
            }
        }
    }
    for query in [
        "SELECT 1 FROM telegram_messages WHERE is_automatic_forward NOT IN(0,1) OR is_forwarded NOT IN(0,1) OR has_photo NOT IN(0,1) OR has_video NOT IN(0,1) OR has_document NOT IN(0,1) OR has_audio NOT IN(0,1) OR has_voice NOT IN(0,1) OR has_sticker NOT IN(0,1) OR has_animation NOT IN(0,1) OR NOT json_valid(raw_json) OR json_type(raw_json) IS NOT 'object' LIMIT 1",
        "SELECT 1 FROM telegram_user_profiles WHERE is_bot NOT IN(0,1) LIMIT 1",
        "SELECT 1 FROM telegram_chat_member_snapshots WHERE is_admin NOT IN(0,1) OR is_present NOT IN(0,1) LIMIT 1",
    ] {
        let mut rows = c.query(query, ()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "invalid native Decision source values"
        );
    }
    Ok(())
}

/// SQLite JSON type presence matches PostgreSQL jsonb key existence,
/// including explicit JSON null. This predicate is the native translation
/// of db::telegram::AUTHORED_CONTENT_SQL, not a membership-time shortcut.
pub(crate) const CONTENT: &str = "source_channel_id IS NULL AND sender_chat_id IS NULL
 AND COALESCE(is_automatic_forward,0)=0
 AND json_type(raw_json,'$.new_chat_members') IS NULL
 AND json_type(raw_json,'$.left_chat_member') IS NULL
 AND (nullif(trim(text),'') IS NOT NULL
 OR nullif(trim(json_extract(raw_json,'$.text')),'') IS NOT NULL
 OR nullif(trim(json_extract(raw_json,'$.caption')),'') IS NOT NULL
 OR has_photo=1 OR has_video=1 OR has_document=1 OR has_audio=1
 OR has_voice=1 OR has_sticker=1 OR has_animation=1
 OR json_type(raw_json,'$.photo') IS NOT NULL OR json_type(raw_json,'$.video') IS NOT NULL
 OR json_type(raw_json,'$.document') IS NOT NULL OR json_type(raw_json,'$.audio') IS NOT NULL
 OR json_type(raw_json,'$.voice') IS NOT NULL OR json_type(raw_json,'$.sticker') IS NOT NULL
 OR json_type(raw_json,'$.animation') IS NOT NULL OR json_type(raw_json,'$.poll') IS NOT NULL
 OR json_type(raw_json,'$.video_note') IS NOT NULL OR json_type(raw_json,'$.contact') IS NOT NULL
 OR json_type(raw_json,'$.location') IS NOT NULL OR json_type(raw_json,'$.venue') IS NOT NULL
 OR json_type(raw_json,'$.dice') IS NOT NULL OR json_type(raw_json,'$.paid_media') IS NOT NULL
 OR json_type(raw_json,'$.story') IS NOT NULL OR json_type(raw_json,'$.game') IS NOT NULL
 OR json_type(raw_json,'$.live_photo') IS NOT NULL OR json_type(raw_json,'$.checklist') IS NOT NULL
 OR json_type(raw_json,'$.rich_message') IS NOT NULL)";

/// Same PostgreSQL numeric-to-bigint rounding used by authored activity
/// snapshots; negative and half-second boundaries must not truncate.
pub(crate) fn authored_age_seconds(now: DateTime<Utc>, first: DateTime<Utc>) -> Result<i64> {
    let micros = now
        .signed_duration_since(first)
        .num_microseconds()
        .context("native authored age overflow")?;
    Ok(micros / 1_000_000
        + match micros % 1_000_000 {
            r if r >= 500_000 => 1,
            r if r <= -500_000 => -1,
            _ => 0,
        })
}

pub(super) async fn current(c: &Connection, job: &DecisionJob, now: DateTime<Utc>) -> Result<bool> {
    if crate::telegram::identity::is_channel_sender_proxy(job.user_id) {
        return Ok(false);
    }
    let recent = after(now, -24 * 3600)?;
    let admin_window = after(now, -30 * 86400)?;
    let mut rows=c.query("SELECT coalesce(m.text,''),m.edited_at,m.created_at
        FROM telegram_messages m JOIN telegram_chat_users u ON u.chat_id=m.chat_id AND u.telegram_user_id=m.user_id
        WHERE m.chat_id=?1 AND m.message_id=?2 AND m.user_id=?3 AND m.source_channel_id IS NULL
        AND m.sender_chat_id IS NULL AND m.created_at>?4 AND m.is_automatic_forward=0
        AND NOT EXISTS(SELECT 1 FROM telegram_chat_member_snapshots s WHERE s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id AND s.is_admin=1 AND s.is_present=1 AND s.observed_at>=?5)
        AND NOT EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=m.user_id AND p.is_bot=1)
        AND (?6 IS NULL OR EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=m.user_id AND p.profile_photo_file_unique_id=?6))",turso::params![job.chat_id,i64::from(job.message_id),job.user_id,recent,admin_window,job.avatar_unique_id.as_deref()]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let text: String = row.get(0)?;
    let edit = optional_time(&row, 1)?;
    let created = parse_time(&row.get::<String>(2)?)?;
    ensure!(
        rows.next().await?.is_none(),
        "ambiguous native Decision source"
    );
    drop(rows);
    if hash_bytes(text.as_bytes()) != job.source_hash || edit != job.source_edited_at {
        return Ok(false);
    }
    let mut rows=c.query("SELECT id,label FROM spam_label_events WHERE chat_id=? AND telegram_user_id=? ORDER BY created_at DESC,id DESC LIMIT 1",(job.chat_id,job.user_id)).await?;
    let (label, normal) = match rows.next().await? {
        Some(row) => (row.get::<i64>(0)?, row.get::<String>(1)? == "not_spam"),
        None => (0, false),
    };
    drop(rows);
    if normal || label != job.label_event_id {
        return Ok(false);
    }

    let eligible = if let Some(evidence) = job
        .input_json
        .get("_repeated_offer")
        .filter(|v| !v.is_null())
    {
        evidence["version"] == repeated_offer::VERSION
            && repeated_current(c, job, &text, created, evidence, false).await?
    } else {
        newcomer(c, job, now).await?
    };
    if !eligible {
        return Ok(false);
    }
    Ok(examples_current(c, job).await? && topic_current(c, job).await?)
}

async fn newcomer(c: &Connection, job: &DecisionJob, now: DateTime<Utc>) -> Result<bool> {
    let (limit, age) = crate::features::new_user_audit::diagnostics::newcomer_limits();
    let query = format!(
        "SELECT count(*),min(created_at) FROM (SELECT created_at FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND {CONTENT} ORDER BY created_at,message_id LIMIT (?3+1)) authored"
    );
    let mut rows = c
        .query(&query, turso::params![job.chat_id, job.user_id, limit])
        .await?;
    let row = rows.next().await?.context("missing authored activity")?;
    let count = row.get::<i64>(0)?;
    let first = optional_time(&row, 1)?;
    Ok((1..=limit).contains(&count)
        && first
            .is_some_and(|t| t <= now && now.signed_duration_since(t) <= Duration::seconds(age)))
}

const OWN_REPEAT: &str = "source_channel_id IS NULL AND sender_chat_id IS NULL
 AND is_automatic_forward=0 AND is_forwarded=0
 AND reply_to_message_id IS NULL
 AND json_type(raw_json,'$.forward_origin') IS NULL
 AND json_type(raw_json,'$.forward_from') IS NULL
 AND json_type(raw_json,'$.forward_from_chat') IS NULL
 AND json_type(raw_json,'$.forward_sender_name') IS NULL
 AND json_type(raw_json,'$.quote') IS NULL
 AND json_type(raw_json,'$.external_reply') IS NULL";
async fn repeated_current(
    c: &Connection,
    job: &DecisionJob,
    text: &str,
    created: DateTime<Utc>,
    evidence: &Value,
    permit_captcha_cleanup: bool,
) -> Result<bool> {
    let ids = prior_offer_ids(
        c,
        job.chat_id,
        job.user_id,
        job.message_id,
        text,
        created,
        permit_captcha_cleanup,
    )
    .await?;
    Ok(ids.len() == 2 && evidence["prior_ids"] == serde_json::json!(ids))
}

pub(super) async fn prior_offer_ids(
    c: &Connection,
    chat: i64,
    user: i64,
    message: i32,
    text: &str,
    created: DateTime<Utc>,
    permit_captcha_cleanup: bool,
) -> Result<Vec<i32>> {
    if !repeated_offer::matches(text) {
        return Ok(Vec::new());
    }
    let cleanup = if permit_captcha_cleanup {
        "(deleted_by_bot_at IS NULL OR deleted_by_bot_reason='risk_captcha_cleanup')"
    } else {
        "deleted_by_bot_at IS NULL"
    };
    let q = format!(
        "SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND message_id=?3 AND text=?4 AND {OWN_REPEAT} AND {cleanup}"
    );
    let mut rows = c
        .query(&q, turso::params![chat, user, i64::from(message), text])
        .await?;
    if rows.next().await?.is_none() {
        return Ok(Vec::new());
    }
    drop(rows);
    let cutoff = after(created, -86400)?;
    let end = canonical_timestamp(created);
    let q = format!(
        "SELECT message_id FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND message_id<?3 AND text=?4 AND created_at BETWEEN ?5 AND ?6 AND {OWN_REPEAT} AND {cleanup} ORDER BY message_id LIMIT 2"
    );
    let mut rows = c
        .query(
            &q,
            turso::params![chat, user, i64::from(message), text, cutoff, end],
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(i32::try_from(row.get::<i64>(0)?)?);
    }
    Ok(ids)
}

async fn examples_current(c: &Connection, job: &DecisionJob) -> Result<bool> {
    let input = &job.input_json;
    let (Some(texts_value), Some(sources_value)) = (
        input.get("spam_examples"),
        input.get("_spam_example_sources"),
    ) else {
        return Ok(
            input.get("spam_examples").is_none() && input.get("_spam_example_sources").is_none()
        );
    };
    let (Some(texts), Some(values)) = (texts_value.as_array(), sources_value.as_array()) else {
        return Ok(false);
    };
    if texts.len() != values.len() || texts.len() > MAX_EXAMPLES {
        return Ok(false);
    }
    let Ok(sources) = serde_json::from_value::<Vec<ExampleSource>>(sources_value.clone()) else {
        return Ok(false);
    };
    let mut seen = BTreeSet::new();
    for (text, source) in texts.iter().zip(sources) {
        let Some(expected) = text.as_str() else {
            return Ok(false);
        };
        if source.author_id == job.user_id
            || crate::telegram::identity::is_channel_sender_proxy(source.author_id)
            || !seen.insert(source.label_event_id)
        {
            return Ok(false);
        }
        let mut rows=c.query("SELECT m.text FROM spam_label_events l JOIN telegram_messages m
            ON m.chat_id=l.chat_id AND m.user_id=l.telegram_user_id AND m.message_id=?4
            WHERE l.chat_id=?1 AND l.id=?2 AND l.telegram_user_id=?3 AND l.label='spam'
            AND l.source IN ('owner_manual','owner_review') AND m.source_channel_id IS NULL
            AND m.sender_chat_id IS NULL AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NOT NULL
            AND m.spam_source='manual_owner_confirmation' AND m.created_at<=l.created_at
            AND (m.edited_at IS NULL OR m.edited_at<=l.created_at) AND nullif(trim(m.text),'') IS NOT NULL
            AND NOT EXISTS(SELECT 1 FROM spam_label_events newer WHERE newer.chat_id=l.chat_id AND newer.telegram_user_id=l.telegram_user_id AND (newer.created_at>l.created_at OR (newer.created_at=l.created_at AND newer.id>l.id)))
            AND NOT EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=l.telegram_user_id AND p.is_bot=1)",turso::params![job.chat_id,source.label_event_id,source.author_id,i64::from(source.message_id)]).await?;
        let Some(row) = rows.next().await? else {
            return Ok(false);
        };
        let raw: String = row.get(0)?;
        let raw: String = raw.chars().take(MAX_SOURCE_CHARS as usize).collect();
        if hash_bytes(raw.as_bytes()) != source.source_hash {
            return Ok(false);
        }
        let Some(current) = crate::features::new_user_analysis::bounded_audit_text_with_limit(
            Some(&raw),
            MAX_EXAMPLE_CHARS,
        ) else {
            return Ok(false);
        };
        if current != expected {
            return Ok(false);
        }
    }
    Ok(true)
}
async fn topic_current(c: &Connection, job: &DecisionJob) -> Result<bool> {
    let Some(value) = job.input_json.get("_post_context").filter(|v| !v.is_null()) else {
        return Ok(true);
    };
    let Ok(snapshot) = serde_json::from_value::<PostSnapshot>(value.clone()) else {
        return Ok(false);
    };
    let mut rows=c.query("SELECT coalesce(text,'') FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND source_channel_id=?3 AND is_automatic_forward=1 AND deleted_by_bot_at IS NULL",turso::params![job.chat_id,i64::from(snapshot.message_id),snapshot.source_channel_id]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    Ok(hash_bytes(row.get::<String>(0)?.as_bytes()) == snapshot.source_hash)
}

/// Check a persisted challenge's source after generation, not action authority.
/// Unlike generation admission this does not expire a still-valid challenge
/// merely because an author has become established. Mirrors PG captcha source
/// query and repeats only the explicitly permitted cleanup provenance.
pub(super) async fn captcha_current(c: &Connection, r: &NativeDecisionRecord) -> Result<bool> {
    let job = &r.job;
    if crate::telegram::identity::is_channel_sender_proxy(job.user_id)
        || job.status != DecisionJobStatus::Succeeded
        || r.shadow_verdict.as_deref() != Some("review_candidate")
        || job.input_json["score_captcha"] != true
    {
        return Ok(false);
    }
    let mut rows = c.query("SELECT coalesce(m.text,''),m.edited_at,m.created_at FROM telegram_messages m
        WHERE m.chat_id=?1 AND m.message_id=?2 AND m.user_id=?3 AND m.source_channel_id IS NULL AND m.sender_chat_id IS NULL
        AND NOT EXISTS(SELECT 1 FROM telegram_chat_member_snapshots s WHERE s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id AND s.is_admin=1)
        AND NOT EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=m.user_id AND p.is_bot=1)
        AND NOT EXISTS(SELECT 1 FROM moderation_decision_jobs newer WHERE newer.chat_id=m.chat_id AND newer.message_id=m.message_id AND newer.user_id=m.user_id AND newer.id>?4 AND newer.status='succeeded' AND newer.shadow_verdict<>'review_candidate')",
        turso::params![job.chat_id,i64::from(job.message_id),job.user_id,job.id]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let text: String = row.get(0)?;
    let edited = optional_time(&row, 1)?;
    let created = parse_time(&row.get::<String>(2)?)?;
    ensure!(rows.next().await?.is_none(), "ambiguous challenge source");
    drop(rows);
    if hash_bytes(text.as_bytes()) != job.source_hash || edited != job.source_edited_at {
        return Ok(false);
    }
    let mut rows = c.query("SELECT label FROM spam_label_events WHERE chat_id=? AND telegram_user_id=? ORDER BY created_at DESC,id DESC LIMIT 1", (job.chat_id,job.user_id)).await?;
    let normal = match rows.next().await? {
        Some(row) => row.get::<String>(0)? == "not_spam",
        None => false,
    };
    drop(rows);
    if normal || !examples_current(c, job).await? {
        return Ok(false);
    }
    if let Some(evidence) = job
        .input_json
        .get("_repeated_offer")
        .filter(|v| !v.is_null())
    {
        if evidence["version"] != repeated_offer::VERSION
            || !repeated_current(c, job, &text, created, evidence, true).await?
        {
            return Ok(false);
        }
    }
    topic_current(c, job).await
}

pub use crate::features::decision_audit::service::DecisionObservationInputs as NativeObservationInputs;

/// Mirrors service::observe_message's Source projection. Do not equate this
/// read with a complete observation: contacts/examples/topics and sticker
/// routing still require their own source-linked parity gate.
pub(super) async fn load_observation_inputs(
    c: &Connection,
    chat: i64,
    message: i32,
    now: DateTime<Utc>,
) -> Result<Option<NativeObservationInputs>> {
    let admin_window = after(now, -30 * 86400)?;
    let mut rows = c.query("SELECT m.user_id,coalesce(m.text,''),m.edited_at,m.created_at,m.raw_json,
        coalesce(p.is_bot,0) OR (coalesce(s.is_admin,0) AND coalesce(s.is_present,0) AND s.observed_at>=?3),
        parent.text,p.first_name,p.profile_photo_file_id,p.profile_photo_file_unique_id
        FROM telegram_messages m JOIN telegram_chat_users u ON u.chat_id=m.chat_id AND u.telegram_user_id=m.user_id
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
        LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id
        LEFT JOIN telegram_messages parent ON parent.chat_id=m.chat_id AND parent.message_id=m.reply_to_message_id
        WHERE m.chat_id=?1 AND m.message_id=?2 AND m.source_channel_id IS NULL AND m.sender_chat_id IS NULL AND m.is_automatic_forward=0",
        turso::params![chat,i64::from(message),admin_window]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let user_id: i64 = row.get(0)?;
    if crate::telegram::identity::is_channel_sender_proxy(user_id) {
        return Ok(None);
    }
    let text: String = row.get(1)?;
    let edited_at = optional_time(&row, 2)?;
    let created_at = parse_time(&row.get::<String>(3)?)?;
    let raw: Value = serde_json::from_str(&row.get::<String>(4)?)?;
    // SQLite's OR can yield NULL when a partial legacy membership record
    // lacks an observation timestamp. Match PG's expression conservatively.
    let trusted = row
        .get::<Option<i64>>(5)?
        .context("indeterminate native trust observation")?
        == 1;
    let parent_text = row.get(6)?;
    let first_name = row.get(7)?;
    let avatar_file_id = row.get(8)?;
    let avatar_unique_id = row.get(9)?;
    ensure!(
        rows.next().await?.is_none(),
        "ambiguous native observer source"
    );
    drop(rows);
    let (limit, _) = crate::features::new_user_audit::diagnostics::newcomer_limits();
    let query = format!(
        "SELECT count(*),min(created_at) FROM (SELECT created_at FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND {CONTENT} ORDER BY created_at,message_id LIMIT (?3+1)) authored"
    );
    let mut rows = c
        .query(&query, turso::params![chat, user_id, limit])
        .await?;
    let row = rows.next().await?.context("missing authored activity")?;
    let message_count = row.get(0)?;
    let first = optional_time(&row, 1)?;
    drop(rows);
    let age_seconds = first
        .map(|first| authored_age_seconds(now, first))
        .transpose()?;
    let q = format!(
        "SELECT count(*)+1 FROM (SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND message_id<?3 AND {CONTENT} AND nullif(trim(text),'') IS NOT NULL LIMIT 10) prior_texts"
    );
    let mut rows = c
        .query(&q, turso::params![chat, user_id, i64::from(message)])
        .await?;
    let text_ordinal = rows
        .next()
        .await?
        .context("missing prior text count")?
        .get(0)?;
    drop(rows);
    let mut rows = c.query("SELECT id,label FROM spam_label_events WHERE chat_id=? AND telegram_user_id=? ORDER BY created_at DESC,id DESC LIMIT 1", (chat,user_id)).await?;
    let (label_id, normal_veto) = match rows.next().await? {
        Some(row) => (row.get(0)?, row.get::<String>(1)? == "not_spam"),
        None => (0, false),
    };
    let entities = raw
        .get("entities")
        .or_else(|| raw.get("caption_entities"))
        .cloned()
        .unwrap_or_else(|| serde_json::json!([]));
    let sticker_obj = raw.get("sticker").cloned();
    Ok(Some(NativeObservationInputs {
        user_id,
        text,
        edited_at,
        created_at,
        message_count,
        text_ordinal,
        entities,
        age_seconds,
        label_id,
        normal_veto,
        trusted,
        sticker_obj,
        parent_text,
        first_name,
        avatar_file_id,
        avatar_unique_id,
    }))
}
