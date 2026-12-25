//! Versioned personal activity day component of the existing personal-word
//! transaction. Never installed independently; the enclosing activation
//! binds its exact source trigger, timezone program and epoch. Bot profile
//! eligibility is evaluated on read, not materialized into authored facts.
use super::{Objects, STATE};
use crate::features::stats::{repo::TELEGRAM_SERVICE_USER_ID, turso, types::UserActivity};
use ::turso::{Connection, Row, Value};
use anyhow::{Context, ensure};
use chrono::Datelike;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use teloxide::{types::Timestamp, utils::time::TimeContext};

pub(super) const TABLE: &str = "native_personal_activity_days";
pub(super) const POLICY: &str = "personal-message-words-v1+activity-days-v1-moscow-05";
pub(super) const DDL: &str = "CREATE TABLE native_personal_activity_days(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,editorial_day INTEGER NOT NULL CHECK(typeof(editorial_day)='integer'),messages INTEGER NOT NULL CHECK(typeof(messages)='integer' AND messages>0),replies INTEGER NOT NULL CHECK(typeof(replies)='integer' AND replies>=0 AND replies<=messages),links INTEGER NOT NULL CHECK(typeof(links)='integer' AND links>=0 AND links<=messages),media INTEGER NOT NULL CHECK(typeof(media)='integer' AND media>=0 AND media<=messages),voices INTEGER NOT NULL CHECK(typeof(voices)='integer' AND voices>=0 AND voices<=messages),PRIMARY KEY(chat_id,user_id,editorial_day))";

// Exact raw UPDATE signature: projected activity may be unchanged (another
// media flag remains true, reply target changes) but epoch still advances.
pub(super) const RAW_COLUMNS: [&str; 10] = [
    "created_at",
    "reply_to_message_id",
    "has_links",
    "has_photo",
    "has_video",
    "has_document",
    "has_audio",
    "has_voice",
    "has_sticker",
    "has_animation",
];
pub(super) const SCRATCH_COLUMNS: &str = ",created_at TEXT,reply_to_message_id INTEGER,has_links INTEGER,has_photo INTEGER,has_video INTEGER,has_document INTEGER,has_audio INTEGER,has_voice INTEGER,has_sticker INTEGER,has_animation INTEGER";
pub(super) const SELECT_SUFFIX: &str = ",created_at,reply_to_message_id,has_links,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,reply_to_message_id IS NOT NULL,coalesce(has_links,0),coalesce(has_photo OR has_video OR has_document OR has_audio OR has_voice OR has_sticker OR has_animation,0),coalesce(has_voice,0)";

pub(super) fn add_objects(objects: &mut Objects) {
    objects.insert(("table".into(), TABLE.into()), (TABLE.into(), DDL.into()));
    for (verb, condition) in [
        ("INSERT", "NEW.chat_id=chat_id"),
        ("DELETE", "OLD.chat_id=chat_id"),
        (
            "UPDATE",
            "NEW.chat_id=chat_id AND OLD.chat_id=chat_id AND OLD.user_id=NEW.user_id AND OLD.editorial_day=NEW.editorial_day",
        ),
    ] {
        let name = format!("native_personal_activity_day_{}", verb.to_ascii_lowercase());
        let ddl = format!(
            "CREATE TRIGGER {name} BEFORE {verb} ON {TABLE} BEGIN SELECT RAISE(ROLLBACK,'native personal activity write without pending source') WHERE NOT EXISTS(SELECT 1 FROM {STATE} WHERE ({condition}) AND source_epoch=applied_epoch+1); END"
        );
        objects.insert(("trigger".into(), name), (TABLE.into(), ddl));
    }
}

// Bind actual loaded timezone rules, not a calendar offset or only a
// dependency version. UTC instants are partitioned by exact transitions.
// Future tzdb changes invalidate this projection instead of mixing days.
pub(super) fn timezone_fingerprint(zone: &TimeContext) -> String {
    let tz = zone.zone();
    let mut sha = Sha256::new();
    sha.update(POLICY.as_bytes());
    sha.update(tz.to_offset(Timestamp::MIN).seconds().to_le_bytes());
    for transition in tz.following(Timestamp::MIN) {
        sha.update(transition.timestamp().as_second().to_le_bytes());
        sha.update(transition.timestamp().subsec_nanosecond().to_le_bytes());
        sha.update(transition.offset().seconds().to_le_bytes());
    }
    sha.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

type Metrics = [i64; 5]; // messages, replies, links, media, voices
pub(super) type DayCounts = BTreeMap<(i64, i64), Metrics>;
#[derive(Debug, PartialEq)]
pub(super) struct RawActivity {
    raw: Vec<Value>,
    fact: Option<(i64, i64, Metrics)>,
}
impl RawActivity {
    pub(super) fn from_row(
        row: &Row,
        user: Option<i64>,
        channel: Option<i64>,
        zone: &TimeContext,
    ) -> anyhow::Result<Self> {
        let raw = (3..3 + RAW_COLUMNS.len())
            .map(|i| row.get_value(i))
            .collect::<Result<Vec<_>, _>>()?;
        let fact = if let (Some(user), None) = (user, channel) {
            if user == TELEGRAM_SERVICE_USER_ID {
                None
            } else {
                let timestamp = turso::timestamp(&row.get::<String>(3)?)?;
                let day = i64::from(turso::editorial_day(zone, timestamp)?.num_days_from_ce());
                let b = |i| turso::boolean(row, i).map(i64::from);
                let start = 3 + RAW_COLUMNS.len();
                Some((
                    user,
                    day,
                    [1, b(start)?, b(start + 1)?, b(start + 2)?, b(start + 3)?],
                ))
            }
        } else {
            None
        };
        Ok(Self { raw, fact })
    }
}
pub(super) fn add_delta(
    map: &mut DayCounts,
    raw: Option<&RawActivity>,
    sign: i64,
) -> anyhow::Result<()> {
    if let Some((user, day, metrics)) = raw.and_then(|r| r.fact) {
        let counts = map.entry((user, day)).or_default();
        for (total, metric) in counts.iter_mut().zip(metrics) {
            *total = total
                .checked_add(
                    metric
                        .checked_mul(sign)
                        .context("activity delta overflow")?,
                )
                .context("activity delta overflow")?;
        }
    }
    Ok(())
}
fn validate_counts(day: i64, counts: Metrics, allow_empty: bool) -> anyhow::Result<()> {
    ensure!(
        chrono::NaiveDate::from_num_days_from_ce_opt(i32::try_from(day)?).is_some(),
        "invalid personal editorial day"
    );
    ensure!(
        counts[0] >= i64::from(!allow_empty)
            && counts[1..].iter().all(|n| (0..=counts[0]).contains(n)),
        "invalid personal activity day metrics"
    );
    Ok(())
}
fn row_metrics(row: &Row, offset: usize) -> anyhow::Result<Metrics> {
    Ok([
        row.get(offset)?,
        row.get(offset + 1)?,
        row.get(offset + 2)?,
        row.get(offset + 3)?,
        row.get(offset + 4)?,
    ])
}
/// Decode the exact persisted day row for a rank fold; same domain validator
/// as /me and the owner writer, never duplicated flag/range policy.
pub(super) fn rank_day(row: &Row, offset: usize) -> anyhow::Result<(i64, [i64; 5])> {
    let day = row.get::<i64>(offset)?;
    let metrics = row_metrics(row, offset + 1)?;
    validate_counts(day, metrics, false)?;
    Ok((day, metrics))
}
async fn write_day(
    conn: &Connection,
    chat: i64,
    user: i64,
    day: i64,
    counts: Metrics,
) -> anyhow::Result<()> {
    validate_counts(day, counts, false)?;
    ensure!(conn.execute("INSERT INTO native_personal_activity_days VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(chat_id,user_id,editorial_day) DO UPDATE SET messages=excluded.messages,replies=excluded.replies,links=excluded.links,media=excluded.media,voices=excluded.voices",::turso::params![chat,user,day,counts[0],counts[1],counts[2],counts[3],counts[4]]).await?==1,"activity day write lost");
    Ok(())
}

pub(super) async fn backfill(
    conn: &Connection,
    chat: i64,
    counts: &DayCounts,
) -> anyhow::Result<()> {
    for (&(user, day), &metrics) in counts {
        write_day(conn, chat, user, day, metrics).await?;
    }
    verify_backfill(conn, chat, counts).await
}
pub(super) async fn verify_backfill(
    conn: &Connection,
    chat: i64,
    counts: &DayCounts,
) -> anyhow::Result<()> {
    let mut rows=conn.query("SELECT user_id,editorial_day,messages,replies,links,media,voices FROM native_personal_activity_days WHERE chat_id=?1 ORDER BY user_id,editorial_day",(chat,)).await?;
    for (&(user, day), &metrics) in counts {
        let row = rows
            .next()
            .await?
            .context("missing backfilled activity day")?;
        ensure!(
            row.get::<i64>(0)? == user
                && row.get::<i64>(1)? == day
                && row_metrics(&row, 2)? == metrics,
            "backfilled activity day mismatch"
        );
    }
    ensure!(
        rows.next().await?.is_none(),
        "unexpected backfilled activity day"
    );
    Ok(())
}
pub(super) async fn apply_delta(
    conn: &Connection,
    chat: i64,
    deltas: DayCounts,
) -> anyhow::Result<()> {
    for ((user, day), delta) in deltas {
        if delta.iter().all(|x| *x == 0) {
            continue;
        }
        let mut rows=conn.query("SELECT messages,replies,links,media,voices FROM native_personal_activity_days WHERE chat_id=?1 AND user_id=?2 AND editorial_day=?3",(chat,user,day)).await?;
        let old = rows
            .next()
            .await?
            .map(|row| row_metrics(&row, 0))
            .transpose()?;
        ensure!(rows.next().await?.is_none(), "nonunique activity day");
        drop(rows);
        if let Some(metrics) = old {
            validate_counts(day, metrics, false)?;
        }
        let mut counts = old.unwrap_or_default();
        for (n, d) in counts.iter_mut().zip(delta) {
            *n = n.checked_add(d).context("activity day delta overflow")?;
        }
        validate_counts(day, counts, true)?;
        if counts[0] == 0 {
            ensure!(old.is_some() && conn.execute("DELETE FROM native_personal_activity_days WHERE chat_id=?1 AND user_id=?2 AND editorial_day=?3",(chat,user,day)).await?==1,"activity day delete lost");
        } else {
            write_day(conn, chat, user, day, counts).await?;
        }
    }
    Ok(())
}
pub(super) async fn validate_scope(conn: &Connection, chat: i64) -> anyhow::Result<()> {
    for sql in [
        "SELECT 1 FROM native_personal_activity_days WHERE chat_id<?1 LIMIT 1",
        "SELECT 1 FROM native_personal_activity_days WHERE chat_id>?1 LIMIT 1",
    ] {
        let mut rows = conn.query(sql, (chat,)).await?;
        ensure!(
            rows.next().await?.is_none(),
            "foreign scope in personal activity aggregate"
        );
    }
    Ok(())
}
pub(super) async fn totals(
    conn: &Connection,
    chat: i64,
    user: i64,
) -> anyhow::Result<(UserActivity, i64)> {
    let mut rows=conn.query("SELECT editorial_day,messages,replies,links,media,voices FROM native_personal_activity_days WHERE chat_id=?1 AND user_id=?2 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0 ORDER BY editorial_day",(chat,user,TELEGRAM_SERVICE_USER_ID)).await?;
    let mut totals: Metrics = [0; 5];
    let mut days = 0i64;
    let mut previous = None;
    while let Some(row) = rows.next().await? {
        let day = row.get::<i64>(0)?;
        let counts = row_metrics(&row, 1)?;
        validate_counts(day, counts, false)?;
        ensure!(
            previous.is_none_or(|old| old < day),
            "nonunique activity day"
        );
        previous = Some(day);
        for (n, c) in totals.iter_mut().zip(counts) {
            *n = n.checked_add(c).context("activity totals overflow")?;
        }
        days = days.checked_add(1).context("activity days overflow")?;
    }
    Ok((
        UserActivity {
            messages: totals[0],
            replies: totals[1],
            links: totals[2],
            media: totals[3],
            voices: totals[4],
            reactions_received: 0,
        },
        days,
    ))
}
