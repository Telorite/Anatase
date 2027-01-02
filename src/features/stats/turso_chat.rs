//! Explicit selected-scope chat statistics read. No comments attribution,
//! no provider calls, no writes. Existing PG predicates/DTOs are authoritative.
use super::{
    repo::{AggregateSnapshotSource, PeriodTopUserRow, TELEGRAM_SERVICE_USER_ID},
    service::{PERIOD_TOP_USERS_LIMIT, classify_period_reactions, cohort_since, period_top_user},
    turso::{boolean, checked, editorial_day, reaction_event_emoji_additions},
    types::{
        ChatStatsReportData, ChatStatsSummary, DailyActive, DailyActivitySummary, ReportWindow,
        StatsPeriod,
    },
};
use crate::db::turso_time::parse_canonical_timestamp;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use std::collections::{BTreeMap, BTreeSet};
use teloxide::utils::time::TimeContext;
use turso::Connection;

pub(crate) fn editorial_window(end: DateTime<Utc>, period: StatsPeriod) -> Result<ReportWindow> {
    let zone = TimeContext::from_name("Europe/Moscow")?;
    let day = editorial_day(&zone, end)?;
    let start_day = match period {
        StatsPeriod::Day => day,
        StatsPeriod::Week => day
            .checked_sub_days(chrono::Days::new(u64::from(
                day.weekday().num_days_from_monday(),
            )))
            .context("editorial week underflow")?,
        StatsPeriod::Month => day.with_day(1).context("editorial month underflow")?,
    };
    let local = format!("{start_day}T05:00:00");
    let stamp = zone.zone().to_timestamp(local.parse()?)?;
    let start = stamp.to_string().parse::<DateTime<Utc>>()?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    ensure!(start <= end, "editorial report window starts after cutoff");
    Ok(ReportWindow::new(
        start,
        end,
        day.signed_duration_since(epoch).num_days(),
    ))
}
fn stamp(v: &str) -> Result<DateTime<Utc>> {
    parse_canonical_timestamp(v).context("noncanonical scoped statistics timestamp")
}
fn in_window(v: &str, window: ReportWindow) -> Result<bool> {
    let v = stamp(v)?;
    Ok(v >= window.start_at && v < window.end_at)
}
fn day_number(zone: &TimeContext, at: DateTime<Utc>) -> Result<i64> {
    Ok(editorial_day(zone, at)?
        .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
        .num_days())
}
fn add(a: &mut i64, b: i64) -> Result<()> {
    *a = checked(*a, b)?;
    Ok(())
}
struct Author {
    row: PeriodTopUserRow,
    daily: BTreeSet<NaiveDate>,
    cohort: BTreeSet<i64>,
    older: bool,
}
fn flush(
    author: Author,
    summary: &mut ChatStatsSummary,
    top: &mut Vec<PeriodTopUserRow>,
    daily: &mut BTreeMap<NaiveDate, i64>,
    cohort: &mut Vec<(i64, i64)>,
) -> Result<()> {
    if !author.older {
        cohort.extend(
            author
                .cohort
                .into_iter()
                .map(|day| (author.row.user_id, day)),
        );
    }
    if author.row.messages > 0 {
        add(&mut summary.active_users, 1)?;
        for day in author.daily {
            add(daily.entry(day).or_default(), 1)?;
        }
        add(&mut summary.messages, author.row.messages)?;
        add(&mut summary.replies, author.row.replies)?;
        add(&mut summary.links, author.row.links)?;
        add(&mut summary.media, author.row.media)?;
        let idx = top
            .binary_search_by(|selected| {
                author
                    .row
                    .messages
                    .cmp(&selected.messages)
                    .then_with(|| selected.user_id.cmp(&author.row.user_id))
            })
            .unwrap_or_else(|i| i);
        if idx < usize::try_from(PERIOD_TOP_USERS_LIMIT)? {
            top.insert(idx, author.row);
            top.truncate(usize::try_from(PERIOD_TOP_USERS_LIMIT)?);
        }
    }
    Ok(())
}
fn present(status: &str, raw: &serde_json::Value, pointer: &str) -> Result<bool> {
    if status != "restricted" {
        return Ok(!matches!(status, "left" | "banned"));
    }
    match raw.pointer(pointer) {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(serde_json::Value::Bool(v)) => Ok(*v),
        _ => anyhow::bail!("noncanonical restricted membership fact"),
    }
}
/// Exact PG source query predicates in one caller-owned read transaction.
/// History is streamed by author so cohort eligibility sees all prior
/// retained history; only one author's daily facts and bounded top K retained.
pub(super) async fn report(
    conn: &Connection,
    chat: i64,
    period: StatsPeriod,
    window: ReportWindow,
) -> Result<ChatStatsReportData> {
    report_from(conn, chat, period, window, AggregateSnapshotSource::Legacy).await
}

/// Shared report fold over an explicitly chosen aggregate snapshot relation.
/// No inference from catalogue/table existence and no ownership decision.
pub(in crate::features::stats) async fn report_from(
    conn: &Connection,
    chat: i64,
    period: StatsPeriod,
    window: ReportWindow,
    snapshot_source: AggregateSnapshotSource,
) -> Result<ChatStatsReportData> {
    ensure!(window.start_at <= window.end_at, "invalid period bounds");
    let zone = TimeContext::from_name("Europe/Moscow")?;
    let since = cohort_since(window.chat_day_index)?;
    let mut summary = ChatStatsSummary {
        start_at: window.start_at,
        messages: 0,
        active_users: 0,
        replies: 0,
        links: 0,
        media: 0,
        channel_posts: 0,
        bot_comments: None,
        replies_to_bot: None,
        reaction_additions: 0,
        messages_with_reaction_count_update: 0,
        bot_comment_reactions: None,
        joins: 0,
        leaves: 0,
    };
    let mut top = Vec::new();
    let mut daily = BTreeMap::new();
    let mut cohorts = Vec::new();
    let mut rows=conn.query(r#"SELECT m.user_id,p.username,p.first_name,p.last_name,coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),m.created_at,m.reply_to_message_id IS NOT NULL,coalesce(m.has_links,0),coalesce(m.has_photo OR m.has_video OR m.has_document OR m.has_audio OR m.has_voice OR m.has_sticker OR m.has_animation,0)
        FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id WHERE m.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL AND m.user_id<>?2 AND coalesce(p.is_bot,0)=0 ORDER BY m.user_id"#,(chat,TELEGRAM_SERVICE_USER_ID)).await?;
    let mut author: Option<Author> = None;
    while let Some(row) = rows.next().await? {
        let at = stamp(&row.get::<String>(7)?)?;
        if at >= window.end_at {
            continue;
        }
        let id = row.get::<i64>(0)?;
        if author.as_ref().is_some_and(|a| a.row.user_id != id) {
            flush(
                author.take().unwrap(),
                &mut summary,
                &mut top,
                &mut daily,
                &mut cohorts,
            )?;
        }
        if author.is_none() {
            author = Some(Author {
                row: PeriodTopUserRow {
                    user_id: id,
                    username: row.get(1)?,
                    first_name: row.get(2)?,
                    last_name: row.get(3)?,
                    status: row.get(4)?,
                    is_admin: boolean(&row, 5)?,
                    is_present: boolean(&row, 6)?,
                    messages: 0,
                    replies: 0,
                    links: 0,
                    media: 0,
                },
                daily: BTreeSet::new(),
                cohort: BTreeSet::new(),
                older: false,
            });
        }
        let a = author.as_mut().unwrap();
        if at < since {
            a.older = true;
        } else if !a.older {
            a.cohort.insert(day_number(&zone, at)?);
        }
        if at >= window.start_at {
            a.daily.insert(editorial_day(&zone, at)?);
            add(&mut a.row.messages, 1)?;
            add(&mut a.row.replies, i64::from(boolean(&row, 8)?))?;
            add(&mut a.row.links, i64::from(boolean(&row, 9)?))?;
            add(&mut a.row.media, i64::from(boolean(&row, 10)?))?;
        }
    }
    if let Some(a) = author {
        flush(a, &mut summary, &mut top, &mut daily, &mut cohorts)?;
    }
    drop(rows);
    // Calendar day rows include zeroes and use PG's end minus 1 microsecond.
    let mut daily_active = Vec::new();
    let mut day = editorial_day(&zone, window.start_at)?;
    let last = editorial_day(
        &zone,
        window
            .end_at
            .checked_sub_signed(chrono::Duration::microseconds(1))
            .context("report cutoff underflow")?,
    )?;
    while day <= last {
        daily_active.push(DailyActive {
            day,
            users: *daily.get(&day).unwrap_or(&0),
        });
        day = day.succ_opt().context("calendar overflow")?;
    }
    // PG automatic-forward count covers all authors (not the human filter).
    let mut rows = conn
        .query(
            "SELECT created_at FROM telegram_messages WHERE chat_id=? AND is_automatic_forward=1",
            (chat,),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        if in_window(&row.get::<String>(0)?, window)? {
            add(&mut summary.channel_posts, 1)?;
        }
    }
    drop(rows);
    let mut counts = BTreeMap::<String, i64>::new();
    let mut rows=conn.query("SELECT event_at,old_reactions,new_reactions FROM telegram_message_reactions WHERE chat_id=?",(chat,)).await?;
    while let Some(row) = rows.next().await? {
        if !in_window(&row.get::<String>(0)?, window)? {
            continue;
        }
        for emoji in reaction_event_emoji_additions(&row.get::<String>(1)?, &row.get::<String>(2)?)?
        {
            add(&mut summary.reaction_additions, 1)?;
            add(counts.entry(emoji).or_default(), 1)?;
        }
    }
    drop(rows);
    let sql = snapshot_source.query(
        "SELECT rc.event_at FROM {aggregate_snapshot_table} rc WHERE {aggregate_snapshot_filter}rc.chat_id=?",
    );
    let mut rows = conn.query(&sql, (chat,)).await?;
    while let Some(row) = rows.next().await? {
        if in_window(&row.get::<String>(0)?, window)? {
            add(&mut summary.messages_with_reaction_count_update, 1)?;
        }
    }
    drop(rows);
    let mut rows=conn.query("SELECT event_at,old_status,new_status,raw_json FROM telegram_chat_member_events WHERE chat_id=?",(chat,)).await?;
    while let Some(row) = rows.next().await? {
        if !in_window(&row.get::<String>(0)?, window)? {
            continue;
        }
        let raw: serde_json::Value = serde_json::from_str(&row.get::<String>(3)?)?;
        let old = present(&row.get::<String>(1)?, &raw, "/old_chat_member/is_member")?;
        let new = present(&row.get::<String>(2)?, &raw, "/new_chat_member/is_member")?;
        if !old && new {
            add(&mut summary.joins, 1)?;
        }
        if old && !new {
            add(&mut summary.leaves, 1)?;
        }
    }
    drop(rows);
    Ok(ChatStatsReportData {
        period,
        summary,
        attraction: None,
        top_users: top.into_iter().map(period_top_user).collect(),
        bot_comments: Vec::new(),
        reaction_sentiment: classify_period_reactions(counts)?,
        daily_activity_summary: DailyActivitySummary::from_days(&daily_active),
        daily_active,
        retention: super::returns::summary(&cohorts, window.chat_day_index),
        member_count: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn editorial_moscow_windows_keep_day_week_month_boundaries() -> Result<()> {
        for (now, period, start) in [
            (
                "2026-12-22T01:59:59.999999Z",
                StatsPeriod::Day,
                "2026-12-21T02:00:00Z",
            ),
            (
                "2026-12-22T02:00:00Z",
                StatsPeriod::Day,
                "2026-12-22T02:00:00Z",
            ),
            (
                "2026-12-22T12:00:00Z",
                StatsPeriod::Week,
                "2026-12-21T02:00:00Z",
            ),
            (
                "2026-12-01T01:59:59Z",
                StatsPeriod::Month,
                "2026-11-01T02:00:00Z",
            ),
            (
                "2013-01-01T01:00:00Z",
                StatsPeriod::Day,
                "2013-01-01T01:00:00Z",
            ),
        ] {
            let end = now.parse::<DateTime<Utc>>()?;
            let actual = editorial_window(end, period)?;
            assert_eq!(actual.start_at, start.parse::<DateTime<Utc>>()?);
            assert_eq!(actual.end_at, end);
        }
        Ok(())
    }
}
