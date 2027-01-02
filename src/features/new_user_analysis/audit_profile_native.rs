//! Typed ordinary audit profile and membership facts, read in the archive's
//! existing transaction. No scoring, moderation action, or owner admission.
use super::audit_profile_reuse::{ProfileReuseAccumulator, ProfileReuseCounts, display_name};
use super::*;
use crate::db::turso_time::parse_canonical_timestamp;
use crate::features::decision_audit::repo::embedded::authored_age_seconds;
use anyhow::{Context, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use turso::Connection;

/// Only directly projected facts and backend-neutral counts. Name reuse
/// normalization and text texture still have their separate SQL contracts.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct AuditProfileFacts {
    pub first_seen_at: Option<DateTime<Utc>>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub account_seen_age_sec: Option<i64>,
    pub id_rank_ratio: Option<f64>,
    pub reuse: ProfileReuseCounts,
    pub username: Option<String>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub display_name: Option<String>,
    pub is_bot: bool,
    pub is_premium: Option<bool>,
    pub language_code: Option<String>,
    pub bio: Option<String>,
    pub profile_photo_file_id: Option<String>,
    pub profile_photo_file_unique_id: Option<String>,
    pub profile_photo_count: Option<i32>,
    pub profile_photo_width: Option<i32>,
    pub profile_photo_height: Option<i32>,
    pub profile_photo_reuse_count: i64,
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
    pub personal_channel_refreshed_at: Option<DateTime<Utc>>,
    pub personal_channel_fetch_error: Option<String>,
    pub identity_snapshot_count: i64,
    pub identity_display_name_count: i64,
    pub identity_username_count: i64,
    pub local_spammer_identity: bool,
    pub shared_spammer_identity: bool,
    pub member_status: Option<String>,
    pub member_is_present: Option<bool>,
    pub member_is_admin: Option<bool>,
    pub membership_context: MembershipContext,
    pub join_event_seen: bool,
    pub invite_link: Option<String>,
    pub via_chat_folder_invite_link: bool,
}

fn time(value: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(value).context("invalid ordinary audit profile timestamp")
}
fn opt_time(row: &turso::Row, i: usize) -> anyhow::Result<Option<DateTime<Utc>>> {
    row.get::<Option<String>>(i)?
        .as_deref()
        .map(time)
        .transpose()
}
fn opt_bool(row: &turso::Row, i: usize) -> anyhow::Result<Option<bool>> {
    match row.get::<Option<i64>>(i)? {
        None => Ok(None),
        Some(0) => Ok(Some(false)),
        Some(1) => Ok(Some(true)),
        _ => anyhow::bail!("invalid ordinary audit profile boolean"),
    }
}
fn opt_i32(row: &turso::Row, i: usize) -> anyhow::Result<Option<i32>> {
    row.get::<Option<i64>>(i)?
        .map(|x| i32::try_from(x).map_err(Into::into))
        .transpose()
}
fn opt_i16(row: &turso::Row, i: usize) -> anyhow::Result<Option<i16>> {
    row.get::<Option<i64>>(i)?
        .map(|x| i16::try_from(x).map_err(Into::into))
        .transpose()
}

pub(crate) async fn profile_facts_on(
    conn: &Connection,
    chat: i64,
    user: i64,
    instance: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<AuditProfileFacts> {
    ensure!(
        user > 0 && !instance.is_empty(),
        "invalid audit profile identity"
    );
    let mut rs=conn.query(
        "SELECT cu.first_seen_at,cu.last_seen_at,cu.membership_first_confirmed_at,cu.membership_last_confirmed_at,cu.is_spammer,
        p.username,p.first_name,p.last_name,p.is_bot,p.is_premium,p.language_code,p.bio,p.profile_photo_file_id,p.profile_photo_file_unique_id,
        p.profile_photo_count,p.profile_photo_width,p.profile_photo_height,p.emoji_status_custom_emoji_id,p.profile_accent_color_id,
        p.personal_channel_chat_id,p.personal_channel_title,p.personal_channel_username,p.personal_channel_message_count,p.personal_channel_last_message_id,
        p.personal_channel_last_message_at,p.personal_channel_last_text,p.personal_channel_has_adult_links,p.personal_channel_refreshed_at,p.personal_channel_fetch_error,
        (SELECT count(*) FROM telegram_user_profiles p2 WHERE p2.profile_photo_file_unique_id=p.profile_photo_file_unique_id AND p2.telegram_user_id<>p.telegram_user_id),
        (SELECT count(*) FROM telegram_profile_identity_observations o WHERE o.telegram_user_id=cu.telegram_user_id),
        (SELECT count(DISTINCT display_name_normalized) FROM telegram_profile_identity_observations o WHERE o.telegram_user_id=cu.telegram_user_id),
        (SELECT count(DISTINCT username_normalized) FROM telegram_profile_identity_observations o WHERE o.telegram_user_id=cu.telegram_user_id),
        EXISTS(SELECT 1 FROM shared_spam_reputation r WHERE r.telegram_user_id=cu.telegram_user_id AND r.source_instance_id<>?3)
        FROM telegram_chat_users cu LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=cu.telegram_user_id
        WHERE cu.chat_id=?1 AND cu.telegram_user_id=?2", (chat,user,instance),
    ).await?;
    let row = rs
        .next()
        .await?
        .context("missing ordinary audit profile subject")?;
    let first_seen_at = opt_time(&row, 0)?;
    let last_seen_at = opt_time(&row, 1)?;
    let membership_first = opt_time(&row, 2)?;
    let membership_last = opt_time(&row, 3)?;
    ensure!(
        matches!((membership_first, membership_last), (None, None))
            || membership_first
                .zip(membership_last)
                .is_some_and(|(a, b)| a <= b),
        "invalid audit membership history"
    );
    let first_name = row.get::<Option<String>>(6)?;
    let last_name = row.get::<Option<String>>(7)?;
    let raw_channel_title: Option<String> = row.get(20)?;
    let refreshed = opt_time(&row, 27)?;
    let stale = super::audit_snapshot::profile_channel_stale(refreshed, now);
    let mut f = AuditProfileFacts {
        first_seen_at,
        last_seen_at,
        account_seen_age_sec: first_seen_at
            .map(|first| authored_age_seconds(last_seen_at.unwrap_or(now), first))
            .transpose()?,
        username: row.get(5)?,
        display_name: display_name(first_name.as_deref(), last_name.as_deref()),
        first_name,
        last_name,
        is_bot: opt_bool(&row, 8)?.unwrap_or(false),
        is_premium: opt_bool(&row, 9)?,
        language_code: row.get(10)?,
        bio: row.get(11)?,
        profile_photo_file_id: row.get(12)?,
        profile_photo_file_unique_id: row.get(13)?,
        profile_photo_count: opt_i32(&row, 14)?,
        profile_photo_width: opt_i32(&row, 15)?,
        profile_photo_height: opt_i32(&row, 16)?,
        emoji_status_custom_emoji_id: row.get(17)?,
        profile_accent_color_id: opt_i16(&row, 18)?,
        personal_channel_refreshed_at: refreshed,
        personal_channel_fetch_error: row.get(28)?,
        profile_photo_reuse_count: row.get(29)?,
        identity_snapshot_count: row.get(30)?,
        identity_display_name_count: row.get(31)?,
        identity_username_count: row.get(32)?,
        local_spammer_identity: opt_bool(&row, 4)?.context("missing local profile label")?,
        shared_spammer_identity: opt_bool(&row, 33)?.context("missing shared profile fact")?,
        ..Default::default()
    };
    if !stale {
        f.personal_channel_chat_id = row.get(19)?;
        f.personal_channel_title = raw_channel_title.clone();
        f.personal_channel_username = row.get(21)?;
        f.personal_channel_message_count = opt_i32(&row, 22)?;
        f.personal_channel_last_message_id = opt_i32(&row, 23)?;
        f.personal_channel_last_message_at = opt_time(&row, 24)?;
        f.personal_channel_last_text = row.get(25)?;
        f.personal_channel_has_adult_links = opt_bool(&row, 26)?.unwrap_or(false);
    }
    ensure!(
        rs.next().await?.is_none(),
        "ambiguous ordinary audit profile"
    );
    drop(rs);
    let mut accumulator = ProfileReuseAccumulator::new(
        f.username.as_deref(),
        f.first_name.as_deref(),
        f.last_name.as_deref(),
        raw_channel_title.as_deref(),
    );
    if accumulator.has_keys() {
        let mut candidates=conn.query("SELECT p.username,p.first_name,p.last_name,p.personal_channel_title,
            cu.is_spammer, EXISTS(SELECT 1 FROM shared_spam_reputation r WHERE r.telegram_user_id=p.telegram_user_id)
            FROM telegram_user_profiles p LEFT JOIN telegram_chat_users cu ON cu.chat_id=?1 AND cu.telegram_user_id=p.telegram_user_id
            WHERE p.telegram_user_id<>?2",(chat,user)).await?;
        while let Some(candidate) = candidates.next().await? {
            let username: Option<String> = candidate.get(0)?;
            let first: Option<String> = candidate.get(1)?;
            let last: Option<String> = candidate.get(2)?;
            let title: Option<String> = candidate.get(3)?;
            let local = opt_bool(&candidate, 4)?.unwrap_or(false);
            let shared = opt_bool(&candidate, 5)?.context("missing profile reuse fact")?;
            accumulator.observe(
                username.as_deref(),
                first.as_deref(),
                last.as_deref(),
                title.as_deref(),
                local || shared,
            )?;
        }
    }
    f.reuse = accumulator.finish();
    let mut rs=conn.query("SELECT min(CASE WHEN telegram_user_id>0 AND is_bot=0 THEN telegram_user_id END), max(CASE WHEN telegram_user_id>0 AND is_bot=0 THEN telegram_user_id END), count(*) FILTER(WHERE is_bot NOT IN(0,1)) FROM telegram_user_profiles",()).await?;
    let row = rs.next().await?.context("missing id rank aggregate")?;
    ensure!(row.get::<i64>(2)? == 0, "invalid imported profile bot flag");
    f.id_rank_ratio = match (row.get::<Option<i64>>(0)?, row.get::<Option<i64>>(1)?) {
        (Some(lo), Some(hi)) if lo == hi => Some(1.0),
        (Some(lo), Some(hi)) => {
            let denom = hi as f64 - lo as f64;
            if denom == 0.0 {
                None
            } else {
                Some((user as f64 - lo as f64) / denom)
            }
        }
        (None, None) => None,
        _ => anyhow::bail!("invalid audit id rank range"),
    };
    ensure!(rs.next().await?.is_none(), "ambiguous id rank aggregate");
    drop(rs);

    let cutoff = now
        .checked_sub_signed(TimeDelta::days(30))
        .context("audit member cutoff overflow")?;
    let mut rs=conn.query("SELECT status,is_present,is_admin,observed_at FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?;
    if let Some(row) = rs.next().await? {
        let observed = time(&row.get::<String>(3)?)?;
        if observed >= cutoff {
            f.member_status = Some(row.get(0)?);
            f.member_is_present = opt_bool(&row, 1)?;
            f.member_is_admin = opt_bool(&row, 2)?;
        }
        ensure!(
            rs.next().await?.is_none(),
            "ambiguous audit member snapshot"
        );
    }
    drop(rs);
    f.membership_context = MembershipContext::from_snapshot(
        f.member_status.as_deref(),
        f.member_is_present,
        membership_first.is_some(),
    );
    let mut rs=conn.query("SELECT id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at FROM telegram_chat_member_events WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?;
    let mut latest = None;
    while let Some(row) = rs.next().await? {
        let raw: serde_json::Value = serde_json::from_str(&row.get::<String>(5)?)?;
        let old = row.get::<String>(1)?;
        let new = row.get::<String>(2)?;
        let prior_absent = matches!(old.as_str(), "left" | "banned" | "kicked")
            || old == "restricted"
                && raw
                    .pointer("/old_chat_member/is_member")
                    .and_then(serde_json::Value::as_bool)
                    == Some(false);
        let now_present = matches!(
            new.as_str(),
            "member" | "administrator" | "creator" | "owner"
        ) || new == "restricted"
            && raw
                .pointer("/new_chat_member/is_member")
                .and_then(serde_json::Value::as_bool)
                == Some(true);
        let at = time(&row.get::<String>(6)?)?;
        let id = row.get::<i64>(0)?;
        if prior_absent && now_present && latest.is_none_or(|key| (at, id) > key) {
            latest = Some((at, id));
            f.join_event_seen = true;
            f.invite_link = row.get(3)?;
            f.via_chat_folder_invite_link =
                opt_bool(&row, 4)?.context("missing folder invite flag")?;
        }
    }
    Ok(f)
}

#[cfg(test)]
pub(crate) async fn pg_profile_facts(
    pool: &PgPool,
    chat: i64,
    user: i64,
    instance: &str,
) -> anyhow::Result<Option<(DateTime<Utc>, AuditProfileFacts)>> {
    Ok(SnapshotLoader::load(pool, chat, user, instance)
        .await?
        .map(|snapshot| {
            let f = snapshot.features;
            (
                snapshot.snapshot_now,
                AuditProfileFacts {
                    first_seen_at: f.first_seen_at,
                    last_seen_at: f.last_seen_at,
                    account_seen_age_sec: f.account_seen_age_sec,
                    id_rank_ratio: f.id_rank_ratio,
                    reuse: ProfileReuseCounts {
                        username: f.username_reuse_count,
                        username_spammer: f.username_reuse_spammer_count,
                        display_name: f.display_name_reuse_count,
                        display_name_spammer: f.display_name_reuse_spammer_count,
                        personal_channel_title: f.personal_channel_title_reuse_count,
                        personal_channel_title_spammer: f
                            .personal_channel_title_reuse_spammer_count,
                    },
                    username: f.username,
                    first_name: f.first_name,
                    last_name: f.last_name,
                    display_name: f.display_name,
                    is_bot: f.is_bot,
                    is_premium: f.is_premium,
                    language_code: f.language_code,
                    bio: f.bio,
                    profile_photo_file_id: f.profile_photo_file_id,
                    profile_photo_file_unique_id: f.profile_photo_file_unique_id,
                    profile_photo_count: f.profile_photo_count,
                    profile_photo_width: f.profile_photo_width,
                    profile_photo_height: f.profile_photo_height,
                    profile_photo_reuse_count: f.profile_photo_reuse_count,
                    emoji_status_custom_emoji_id: f.emoji_status_custom_emoji_id,
                    profile_accent_color_id: f.profile_accent_color_id,
                    personal_channel_chat_id: f.personal_channel_chat_id,
                    personal_channel_title: f.personal_channel_title,
                    personal_channel_username: f.personal_channel_username,
                    personal_channel_message_count: f.personal_channel_message_count,
                    personal_channel_last_message_id: f.personal_channel_last_message_id,
                    personal_channel_last_message_at: f.personal_channel_last_message_at,
                    personal_channel_last_text: f.personal_channel_last_text,
                    personal_channel_has_adult_links: f.personal_channel_has_adult_links,
                    personal_channel_refreshed_at: f.personal_channel_refreshed_at,
                    personal_channel_fetch_error: f.personal_channel_fetch_error,
                    identity_snapshot_count: f.identity_snapshot_count,
                    identity_display_name_count: f.identity_display_name_count,
                    identity_username_count: f.identity_username_count,
                    local_spammer_identity: f.local_spammer_identity,
                    shared_spammer_identity: f.shared_spammer_identity,
                    member_status: f.member_status,
                    member_is_present: f.member_is_present,
                    member_is_admin: f.member_is_admin,
                    membership_context: snapshot.membership_context,
                    join_event_seen: f.join_event_seen,
                    invite_link: f.invite_link,
                    via_chat_folder_invite_link: f.via_chat_folder_invite_link,
                },
            )
        }))
}

#[cfg(test)]
pub(crate) async fn pg_full_snapshot_for_test(
    pool: &PgPool,
    chat: i64,
    user: i64,
    instance: &str,
) -> anyhow::Result<Option<(DateTime<Utc>, String, MembershipContext)>> {
    Ok(SnapshotLoader::load(pool, chat, user, instance)
        .await?
        .map(|snapshot| {
            (
                snapshot.snapshot_now,
                format!("{:?}", snapshot.features),
                snapshot.membership_context,
            )
        }))
}
