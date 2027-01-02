//! Offline/staging statistics reader over a quiescent, audited A snapshot.
//! Unlike the public search index, activity metrics intentionally retain the
//! historical human archive population, including deleted/spam-marked rows.
//! No production routing, writes, or private content is exposed here.
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashSet},
    path::{Path, PathBuf},
};

use crate::features::lexical_profile::{PgLexicalObservation, PgLexicalProfile};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use turso::{Builder, Connection, Database, Row};

use super::{
    repo::{
        TELEGRAM_SERVICE_USER_ID, TopMessage, TopWordUserRow, UserActivityExtras,
        UserActivitySummary,
    },
    turso_word::{Needle, message_fragments, visit_message_words},
    types::{ReportWindow, UserActivity},
};

#[path = "turso_user.rs"]
mod user;
pub use user::UserDetailFacts;
pub(super) use user::{
    resolve_user_id_current, user_detail_facts_current, user_has_scope, user_post_comments_current,
};

const PERSONAL_WORD_TABLES: [&str; 2] = ["telegram_messages", "telegram_user_profiles"];
const ACTIVITY_TABLES: [&str; 4] = [
    "telegram_messages",
    "telegram_user_profiles",
    "telegram_message_reaction_counts",
    "telegram_message_reactions",
];
const WORD_TABLES: [&str; 3] = [
    "telegram_messages",
    "telegram_user_profiles",
    "telegram_chat_member_snapshots",
];
const REQUIRED_TABLES: [&str; 4] = [
    "telegram_messages",
    "telegram_user_profiles",
    "telegram_chat_member_snapshots",
    "telegram_message_reaction_counts",
];

/// The caller must complete the migration A audit and quiesce the snapshot.
/// Every query rechecks the same read transaction's identity and watermark.
pub struct TursoRankings {
    path: PathBuf,
    scope_chat_id: i64,
    snapshot_id: String,
    capture_seq: i64,
}

/// Shared exact top-word scoring. The audited snapshot reader and explicit
/// current selected native stage supply their own verified scope and read
/// transaction; no independent file open or alternative lexical algorithm.
pub(super) async fn top_word_users_current(
    conn: &Connection,
    scope_chat_id: i64,
    word: &str,
    limit: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let needle = Needle::from_command_word(word, profile)?;
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    top_word_users_in_connection(conn, scope_chat_id, needle, limit).await
}
// Explicit V10 test owner. All phrases keep the canonical full source
// scan. A single token can use complete dual counts with no candidates
// cutoff; selection happens only after matching metadata is validated.
#[cfg(all(test, feature = "search-turso"))]
pub(super) async fn top_word_users_shared_current(
    conn: &Connection,
    activation: &crate::db::personal_words::Activation,
    scope: i64,
    word: &str,
    limit: i64,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    ensure!(
        activation.supports_shared_lexical() && activation.chat() == scope,
        "shared lexical owner/scope mismatch"
    );
    activation.require_current_epoch(conn).await?;
    top_word_users_projection_rows(conn, scope, word, limit, activation.lexical_profile()).await
}
#[cfg(any(
    all(test, feature = "search-turso"),
    all(feature = "turso-origin-audit", unix)
))]
async fn top_word_users_projection_rows(
    conn: &Connection,
    scope: i64,
    word: &str,
    limit: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let needle = Needle::from_command_word(word, profile)?;
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    let Some(token) = needle.single_token() else {
        return top_word_users_in_connection(conn, scope, needle, limit).await;
    };
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut rows=conn.query(r#"
        SELECT a.user_id,p.username,p.first_name,p.last_name,coalesce(p.is_bot,0),coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),a.occurrences,a.messages,a.personal_eligible
        FROM native_personal_word_counts a INDEXED BY native_personal_word_token
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=a.user_id
        LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=a.chat_id AND s.telegram_user_id=a.user_id
        WHERE a.chat_id=?1 AND a.word=?2 AND a.user_id<>?3 AND coalesce(p.is_bot,0)=0
    "#,(scope,token,TELEGRAM_SERVICE_USER_ID)).await?;
    let mut best = Vec::with_capacity(limit.min(64));
    let expected_bit =
        i64::from(token.chars().count() >= 3 && !token.bytes().all(|b| b.is_ascii_digit()));
    while let Some(row) = rows.next().await? {
        let item = TopWordUserRow {
            user_id: row.get(0)?,
            username: row.get(1)?,
            first_name: row.get(2)?,
            last_name: row.get(3)?,
            is_bot: boolean(&row, 4)?,
            status: row.get(5)?,
            is_admin: boolean(&row, 6)?,
            is_present: boolean(&row, 7)?,
            occurrences: row.get(8)?,
            messages: row.get(9)?,
        };
        ensure!(
            item.occurrences >= item.messages
                && item.messages > 0
                && row.get::<i64>(10)? == expected_bit,
            "invalid shared lexical dual"
        );
        retain_top(&mut best, item, limit, word_order);
    }
    drop(rows);
    for row in &mut best {
        fill_display_name(conn, scope, row.user_id, &mut row.first_name).await?;
    }
    Ok(best)
}

/// Only the actual retained read guard calls this with its independently
/// verified source lexical binding and exact current personal epoch. The
/// selected path above keeps its existing activation check.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_top_word_rows_on(
    conn: &Connection,
    source: &crate::db::ActualFull66RevisionSource,
    word: &str,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let (scope, profile, binding) = source.personal_context();
    crate::db::personal_words::require_actual_shared_personal_epoch(conn, scope, binding).await?;
    let limit = super::service::STATS_TOP_LIMIT;
    let rows = top_word_users_projection_rows(conn, scope, word, limit, profile).await?;
    #[cfg(test)]
    ensure!(
        rows == top_word_source_oracle(conn, scope, word, limit, profile).await?,
        "actual lexical projection disagrees with exact original source scorer"
    );
    Ok(rows)
}

// Independent original scorer for actual owner fixture, no capability
// bypass: helper restricted to tests and takes the fixture's verified tx.
#[cfg(all(test, feature = "search-turso"))]
pub(crate) async fn top_word_source_oracle(
    conn: &Connection,
    scope: i64,
    word: &str,
    limit: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let needle = Needle::from_command_word(word, profile)?;
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    top_word_users_scan_reference(conn, scope, limit, &|text| needle.occurrences(text)).await
}

/// Template scan over the same verified transaction and fragments. The
/// shared dual-counter fast path is never used here: summing the
/// per-word message counters would double-count one message matching
/// several alternatives. The pattern sees every fragment of every
/// eligible message, with no first-literal prefilter.
pub(super) async fn top_word_users_template_current(
    conn: &Connection,
    scope_chat_id: i64,
    query: &anatase_engine_api::WordQuery<'_>,
    limit: i64,
    profile: PgLexicalProfile,
    deadline: std::time::Instant,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    // Mask literals are lowered with the verified lexical profile, the
    // same per-character lowering `message_fragments` applies to tokens.
    let pattern =
        super::word_pattern::WordPattern::compile_with_lower(query, &|text| profile.lower(text))?;
    top_word_users_scan(conn, scope_chat_id, limit, &|text| {
        let fragments = message_fragments(text, profile);
        pattern.count_message(&fragments, deadline)
    })
    .await
}

async fn top_word_users_in_connection(
    conn: &Connection,
    scope_chat_id: i64,
    needle: Needle,
    limit: usize,
) -> anyhow::Result<Vec<TopWordUserRow>> {
    top_word_users_scan(conn, scope_chat_id, limit, &|text| needle.occurrences(text)).await
}

#[cfg(test)]
async fn top_word_users_scan_reference(
    conn: &Connection,
    scope_chat_id: i64,
    limit: usize,
    count: &(dyn Fn(&str) -> anyhow::Result<i64> + Sync),
) -> anyhow::Result<Vec<TopWordUserRow>> {
    let mut rows=conn.query(r#"
            SELECT m.user_id,p.username,p.first_name,p.last_name,
                   coalesce(p.is_bot,0),coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),m.text
            FROM telegram_messages m
            LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
            LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id
            WHERE m.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL
              AND m.user_id<>?2 AND coalesce(p.is_bot,0)=0 AND m.text IS NOT NULL AND m.text<>''
            ORDER BY m.user_id
        "#,(scope_chat_id,TELEGRAM_SERVICE_USER_ID)).await?;
    let mut best = Vec::with_capacity(limit.min(64));
    let mut current: Option<TopWordUserRow> = None;
    while let Some(row) = rows.next().await? {
        if limit == 0 {
            break;
        }
        let count = count(&row.get::<String>(8)?)?;
        if count == 0 {
            continue;
        }
        let uid = row.get::<i64>(0)?;
        if current.as_ref().is_some_and(|entry| entry.user_id != uid) {
            retain_top(&mut best, current.take().unwrap(), limit, word_order);
        }
        if current.is_none() {
            current = Some(TopWordUserRow {
                user_id: uid,
                username: row.get(1)?,
                first_name: row.get(2)?,
                last_name: row.get(3)?,
                is_bot: boolean(&row, 4)?,
                status: row.get(5)?,
                is_admin: boolean(&row, 6)?,
                is_present: boolean(&row, 7)?,
                occurrences: 0,
                messages: 0,
            });
        }
        let counts = current.as_mut().unwrap();
        counts.occurrences = checked(counts.occurrences, count)?;
        counts.messages = checked(counts.messages, 1)?;
    }
    drop(rows);
    if let Some(row) = current {
        retain_top(&mut best, row, limit, word_order);
    }
    for row in &mut best {
        fill_display_name(conn, scope_chat_id, row.user_id, &mut row.first_name).await?;
    }
    Ok(best)
}

/// Scan the full eligible text source, returning only the actor and text
/// per message. Resolve the profile/member projection once per matching
/// actor, including those outside the final ranking. The caller owns one
/// verified read transaction; both statements use this same connection.
async fn top_word_users_scan(
    conn: &Connection,
    scope_chat_id: i64,
    limit: usize,
    count: &(dyn Fn(&str) -> anyhow::Result<i64> + Sync),
) -> anyhow::Result<Vec<TopWordUserRow>> {
    const METADATA_BATCH: usize = 256;
    let mut rows = conn
        .query(
            r#"
        SELECT m.user_id,m.text
        FROM telegram_messages m
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
        WHERE m.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL
          AND m.user_id<>?2 AND coalesce(p.is_bot,0)=0 AND m.text IS NOT NULL AND m.text<>''
        ORDER BY m.user_id
    "#,
            (scope_chat_id, TELEGRAM_SERVICE_USER_ID),
        )
        .await?;
    let mut batch = Vec::with_capacity(METADATA_BATCH);
    let mut best = Vec::with_capacity(limit.min(64));
    let mut current: Option<(i64, i64, i64)> = None;
    let mut metadata_read = false;
    while let Some(row) = rows.next().await? {
        if limit == 0 {
            break;
        }
        let occurrences = count(&row.get::<String>(1)?)?;
        if occurrences == 0 {
            continue;
        }
        let uid = row.get::<i64>(0)?;
        if let Some(value) = current.as_mut().filter(|value| value.0 == uid) {
            value.1 = checked(value.1, occurrences)?;
            value.2 = checked(value.2, 1)?;
            continue;
        }
        if let Some(previous) = current.replace((uid, occurrences, 1)) {
            batch.push(previous);
            if batch.len() == METADATA_BATCH {
                append_word_metadata(conn, scope_chat_id, &batch, limit, &mut best).await?;
                metadata_read = true;
                batch.clear();
            }
        }
    }
    drop(rows);
    if let Some(previous) = current {
        batch.push(previous);
    }
    // Even an empty ranking checks the required metadata query shape, as
    // the original joined SELECT did. No source rows are fabricated.
    if !batch.is_empty() || !metadata_read {
        append_word_metadata(conn, scope_chat_id, &batch, limit, &mut best).await?;
    }
    for row in &mut best {
        fill_display_name(conn, scope_chat_id, row.user_id, &mut row.first_name).await?;
    }
    Ok(best)
}

async fn append_word_metadata(
    conn: &Connection,
    scope_chat_id: i64,
    batch: &[(i64, i64, i64)],
    limit: usize,
    best: &mut Vec<TopWordUserRow>,
) -> anyhow::Result<()> {
    let values = if batch.is_empty() {
        "(NULL)".to_owned()
    } else {
        std::iter::repeat_n("(?)", batch.len())
            .collect::<Vec<_>>()
            .join(",")
    };
    let sql = format!(
        r#"
        WITH ids(user_id) AS (VALUES {values})
        SELECT ids.user_id,p.username,p.first_name,p.last_name,
          coalesce(p.is_bot,0),coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0)
        FROM ids
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=ids.user_id
        LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=? AND s.telegram_user_id=ids.user_id
        WHERE ids.user_id IS NOT NULL
        ORDER BY ids.user_id
    "#
    );
    let mut args = Vec::with_capacity(batch.len() + 1);
    args.extend(batch.iter().map(|&(uid, _, _)| uid));
    args.push(scope_chat_id);
    let params = turso::params_from_iter(args);
    let mut rows = conn.query(&sql, params).await?;
    for &(uid, occurrences, messages) in batch {
        let row = rows
            .next()
            .await?
            .context("missing matched actor metadata")?;
        ensure!(row.get::<i64>(0)? == uid, "matched actor metadata mismatch");
        let item = TopWordUserRow {
            user_id: uid,
            username: row.get(1)?,
            first_name: row.get(2)?,
            last_name: row.get(3)?,
            is_bot: boolean(&row, 4)?,
            status: row.get(5)?,
            is_admin: boolean(&row, 6)?,
            is_present: boolean(&row, 7)?,
            occurrences,
            messages,
        };
        // Validate matching losers too; do not silently ignore malformed
        // typed fields just because they rank outside the returned limit.
        retain_top(best, item, limit, word_order);
    }
    ensure!(rows.next().await?.is_none(), "extra matched actor metadata");
    Ok(())
}

/// Shared ranked-message scorer in caller-owned verified read transaction.
const RANK_RAW_SQL: &str = r#"
            SELECT m.user_id,p.username,p.first_name,p.last_name,
                   coalesce(p.is_bot,0),coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),
                   m.created_at,m.reply_to_message_id IS NOT NULL,coalesce(m.has_links,0),
                   coalesce(m.has_photo OR m.has_video OR m.has_document OR m.has_audio OR m.has_voice OR m.has_sticker OR m.has_animation,0),
                   coalesce(m.has_voice,0),coalesce(rc.total_count,0)
            FROM telegram_messages m
            LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
            LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id
            LEFT JOIN telegram_message_reaction_counts rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id
            WHERE m.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL
              AND m.user_id<>?2 AND coalesce(p.is_bot,0)=0
            ORDER BY m.user_id
        "#;
const RANK_GROUPED_SQL: &str = r#"
        WITH counts AS (
          SELECT m.user_id, count(*) AS messages,
                 sum(m.reply_to_message_id IS NOT NULL) AS replies,
                 sum(coalesce(m.has_links,0)) AS links,
                 sum(coalesce(m.has_photo OR m.has_video OR m.has_document OR
                     m.has_audio OR m.has_voice OR m.has_sticker OR m.has_animation,0)) AS media,
                 sum(coalesce(m.has_voice,0)) AS voices,
                 sum(coalesce(rc.total_count,0)) AS reactions,
                 max(coalesce(rc.total_count,0)) AS max_reactions,
                 max(CASE WHEN typeof(coalesce(m.has_links,0))<>'integer'
                            OR coalesce(m.has_links,0) NOT IN (0,1)
                            OR typeof(coalesce(m.has_voice,0))<>'integer'
                            OR coalesce(m.has_voice,0) NOT IN (0,1)
                            OR typeof(coalesce(rc.total_count,0))<>'integer'
                            OR coalesce(rc.total_count,0)<0
                          THEN 1 ELSE 0 END) AS suspect
          FROM telegram_messages m
          LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
          LEFT JOIN telegram_message_reaction_counts rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id
          WHERE m.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL
            AND m.user_id<>?2 AND coalesce(p.is_bot,0)=0
          GROUP BY m.user_id
        )
        SELECT c.user_id,p.username,p.first_name,p.last_name,
               coalesce(p.is_bot,0),coalesce(s.status,'unknown'),
               coalesce(s.is_admin,0),coalesce(s.is_present,0),
               c.messages,c.replies,c.links,c.media,c.voices,c.reactions,c.suspect,c.max_reactions
        FROM counts c
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=c.user_id
        LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=?1 AND s.telegram_user_id=c.user_id
        ORDER BY c.user_id
    "#;
const RAW_DISPLAY_NAME_SQL: &str =
    "SELECT created_at,raw_json FROM telegram_messages WHERE chat_id=?1 AND user_id=?2";
const RAW_DISPLAY_NAME_BATCH: usize = 256;
#[cfg(all(test, feature = "search-turso"))]
const FORCE_ACTOR_NAME_SQL: &str = "SELECT created_at,raw_json FROM telegram_messages INDEXED BY native_offline_stats_actor_created WHERE chat_id=?1 AND user_id=?2";

pub(super) async fn ranked_message_users_current(
    conn: &Connection,
    scope_chat_id: i64,
    limit: i64,
    ascending: bool,
    window: Option<ReportWindow>,
) -> anyhow::Result<Vec<TopMessage>> {
    ranked_message_users_from(
        conn,
        scope_chat_id,
        limit,
        ascending,
        window,
        ReactionRankingSource::Legacy,
    )
    .await
}

async fn ranked_message_users_from(
    conn: &Connection,
    scope_chat_id: i64,
    limit: i64,
    ascending: bool,
    window: Option<ReportWindow>,
    source: ReactionRankingSource,
) -> anyhow::Result<Vec<TopMessage>> {
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    if let Some(window) = window {
        ensure!(window.start_at <= window.end_at, "invalid ranking window");
    }
    if window.is_none() && limit != 0 {
        // The grouped path is only an optimization. A suspect dynamic
        // scalar or engine SUM error falls back to the existing typed,
        // checked row-fold, retaining its exact fail-closed behavior.
        if let Ok(Some(best)) =
            ranked_alltime_grouped(conn, scope_chat_id, limit, ascending, source).await
        {
            return Ok(best);
        }
    }
    ranked_message_users_raw(conn, scope_chat_id, limit, ascending, window, source).await
}

// Exact preexisting fallback, split only so the read-only diagnostic can
// isolate its cost without repeating the grouped attempt.
async fn ranked_message_users_raw(
    conn: &Connection,
    scope_chat_id: i64,
    limit: usize,
    ascending: bool,
    window: Option<ReportWindow>,
    source: ReactionRankingSource,
) -> anyhow::Result<Vec<TopMessage>> {
    // Scope and human population match repo::ranked_message_users. The
    // current archive ranking deliberately does not filter deleted/spam.
    // Do not import search visibility rules or additional new media flags.
    let sql = source.rank_sql(RANK_RAW_SQL);
    let mut rows = conn
        .query(sql.as_ref(), (scope_chat_id, TELEGRAM_SERVICE_USER_ID))
        .await?;
    // One active author, at most caller's K ranked rows. Exact timestamp
    // parsing avoids SQLite/Turso julianday/strftime rounding at boundaries.
    let mut best = Vec::with_capacity(limit.min(64));
    let mut current: Option<TopMessage> = None;
    while let Some(row) = rows.next().await? {
        if limit == 0 {
            break;
        }
        if let Some(window) = window {
            let stamp = timestamp(&row.get::<String>(8)?)?;
            if stamp < window.start_at || stamp >= window.end_at {
                continue;
            }
        }
        let uid = row.get::<i64>(0)?;
        if current.as_ref().is_some_and(|x| x.user_id != uid) {
            retain_ranked(&mut best, current.take().unwrap(), limit, ascending);
        }
        if current.is_none() {
            current = Some(TopMessage {
                user_id: uid,
                username: row.get(1)?,
                first_name: row.get(2)?,
                last_name: row.get(3)?,
                is_bot: boolean(&row, 4)?,
                status: row.get(5)?,
                is_admin: boolean(&row, 6)?,
                is_present: boolean(&row, 7)?,
                messages: 0,
                replies: 0,
                links: 0,
                media: 0,
                voices: 0,
                reactions_received: 0,
            });
        }
        let counts = current.as_mut().unwrap();
        counts.messages = checked(counts.messages, 1)?;
        counts.replies = checked(counts.replies, i64::from(boolean(&row, 9)?))?;
        counts.links = checked(counts.links, i64::from(boolean(&row, 10)?))?;
        counts.media = checked(counts.media, i64::from(boolean(&row, 11)?))?;
        counts.voices = checked(counts.voices, i64::from(boolean(&row, 12)?))?;
        counts.reactions_received = checked(counts.reactions_received, row.get(13)?)?;
    }
    drop(rows);
    if let Some(row) = current {
        retain_ranked(&mut best, row, limit, ascending);
    }
    // PG's raw fallback is all-time and same-chat even for window rankings.
    // Read it only for selected authors lacking a profile first name.
    fill_rank_display_names(conn, scope_chat_id, &mut best).await?;
    Ok(best)
}

/// Same once-sampled exact rolling window for selected and actual readers.
pub(super) fn ranked_period_window_at(
    end: DateTime<Utc>,
    lookback: super::types::RankingLookback,
) -> anyhow::Result<ReportWindow> {
    let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
    let day = editorial_day(&zone, end)?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    super::repo::rolling_ranking_window_at(
        end,
        day.signed_duration_since(epoch).num_days(),
        lookback,
    )
}

/// Local report facts only, without the still-unqualified all-time live
/// member/profile refresh. The actual owner supplies the exact current
/// source binding and personal/revision-verified read transaction.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_top_message_rows_on(
    conn: &Connection,
    source: &crate::db::ActualFull66RevisionSource,
    lookback: Option<super::types::RankingLookback>,
    end: DateTime<Utc>,
) -> anyhow::Result<Vec<TopMessage>> {
    let (scope, _, binding) = source.personal_context();
    crate::db::personal_words::require_actual_shared_personal_epoch(conn, scope, binding).await?;
    let limit = super::service::STATS_TOP_LIMIT;
    let k = usize::try_from(limit)?;
    let window = lookback
        .map(|period| ranked_period_window_at(end, period))
        .transpose()?;
    // Complete all-history materialized day/reaction totals when safe.
    // The existing exact fallback handles legacy unsafe reaction facts.
    // Fractional boundary days in rolling lookbacks must use the original
    // timestamp-checked full archive fold, not rounded day aggregates.
    let rows = if window.is_none() {
        match ranked_alltime_projection_rows(conn, scope, k, false).await? {
            Some(rows) => rows,
            None => ranked_message_users_current(conn, scope, limit, false, None).await?,
        }
    } else {
        ranked_message_users_current(conn, scope, limit, false, window).await?
    };
    #[cfg(test)]
    ensure!(
        rows == ranked_message_users_raw(
            conn,
            scope,
            k,
            false,
            window,
            ReactionRankingSource::Legacy
        )
        .await?,
        "actual message ranking disagrees with exact original source fold"
    );
    Ok(rows)
}

/// Exact V5 all-time fold, over the *existing* per-actor day/reaction rows.
/// No new materialization, witness, cache or period semantics. Stream one
/// author at a time; presentation validation covers all eligible authors,
/// not only K. Keep source fallback for legacy unsafe reaction snapshots.
#[derive(Default)]
struct RankDayFold {
    previous: Option<i64>,
    metrics: [i64; 5],
}
impl RankDayFold {
    fn push(&mut self, row: &Row) -> anyhow::Result<()> {
        let (day, metrics) = crate::db::personal_words::rank_day(row, 1)?;
        ensure!(
            self.previous.is_none_or(|old| old < day),
            "nonunique ranked activity day"
        );
        self.previous = Some(day);
        for (total, metric) in self.metrics.iter_mut().zip(metrics) {
            *total = checked(*total, metric)?;
        }
        Ok(())
    }
    fn apply(self, item: &mut TopMessage) {
        item.messages = self.metrics[0];
        item.replies = self.metrics[1];
        item.links = self.metrics[2];
        item.media = self.metrics[3];
        item.voices = self.metrics[4];
    }
}

pub(super) async fn ranked_alltime_projected(
    conn: &Connection,
    scope: i64,
    limit: i64,
    ascending: bool,
    activation: &crate::db::personal_words::Activation,
) -> anyhow::Result<Option<Vec<TopMessage>>> {
    if !activation.supports_reaction_totals() || limit == 0 {
        return Ok(None);
    }
    let limit = usize::try_from(limit).context("invalid ranking limit")?;
    ensure!(activation.chat() == scope, "rank projection scope mismatch");
    activation.validate(conn).await?;
    // Only the distinct, exact staged test owner can force the measured index.
    // The existing active/non-test readers and older witnessed modes still use
    // the original name query. Scope and schema/epoch checks precede lookup.
    #[cfg(all(test, feature = "search-turso"))]
    if activation.supports_actor_index() {
        let Some(mut rows) =
            ranked_alltime_projection_unfilled(conn, scope, limit, ascending).await?
        else {
            return Ok(None);
        };
        for row in &mut rows {
            fill_display_name_using(
                conn,
                scope,
                row.user_id,
                &mut row.first_name,
                FORCE_ACTOR_NAME_SQL,
            )
            .await?;
        }
        return Ok(Some(rows));
    }
    ranked_alltime_projection_rows(conn, scope, limit, ascending).await
}
async fn ranked_alltime_projection_rows(
    conn: &Connection,
    scope: i64,
    limit: usize,
    ascending: bool,
) -> anyhow::Result<Option<Vec<TopMessage>>> {
    let Some(mut rows) = ranked_alltime_projection_unfilled(conn, scope, limit, ascending).await?
    else {
        return Ok(None);
    };
    fill_rank_display_names(conn, scope, &mut rows).await?;
    Ok(Some(rows))
}
async fn ranked_alltime_projection_unfilled(
    conn: &Connection,
    scope: i64,
    limit: usize,
    ascending: bool,
) -> anyhow::Result<Option<Vec<TopMessage>>> {
    let mut rows=conn.query(r#"
        SELECT d.user_id,d.editorial_day,d.messages,d.replies,d.links,d.media,d.voices,
               p.username,p.first_name,p.last_name,coalesce(p.is_bot,0),
               coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),
               coalesce(r.received,'0'),coalesce(r.given,'0'),coalesce(r.bad_received,0),coalesce(r.bad_given,0)
        FROM native_personal_activity_days d
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=d.user_id
        LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=d.chat_id AND s.telegram_user_id=d.user_id
        LEFT JOIN native_personal_reaction_totals r ON r.chat_id=d.chat_id AND r.user_id=d.user_id
        WHERE d.chat_id=?1 AND d.user_id<>?2 AND coalesce(p.is_bot,0)=0
        ORDER BY d.user_id,d.editorial_day
        "#,(scope,TELEGRAM_SERVICE_USER_ID)).await?;
    let mut best = Vec::with_capacity(limit.min(64));
    let mut current: Option<TopMessage> = None;
    let mut fold = RankDayFold::default();
    while let Some(row) = rows.next().await? {
        let uid = row.get::<i64>(0)?;
        if current.as_ref().is_some_and(|item| item.user_id != uid) {
            let mut item = current.take().unwrap();
            ensure!(item.user_id < uid, "ranked activity author order invalid");
            std::mem::take(&mut fold).apply(&mut item);
            retain_ranked(&mut best, item, limit, ascending);
        }
        if current.is_none() {
            // Decode even outside final K. Do not paper over corrupt materialized
            // fields; only valid unsafe source facts choose the old row fold.
            let Some(reactions_received) = crate::db::personal_words::rank_received(&row, 14)?
            else {
                return Ok(None);
            };
            current = Some(TopMessage {
                user_id: uid,
                username: row.get(7)?,
                first_name: row.get(8)?,
                last_name: row.get(9)?,
                is_bot: boolean(&row, 10)?,
                status: row.get(11)?,
                is_admin: boolean(&row, 12)?,
                is_present: boolean(&row, 13)?,
                messages: 0,
                replies: 0,
                links: 0,
                media: 0,
                voices: 0,
                reactions_received,
            });
        }
        fold.push(&row)?;
    }
    drop(rows);
    if let Some(mut item) = current {
        fold.apply(&mut item);
        retain_ranked(&mut best, item, limit, ascending);
    }
    Ok(Some(best))
}

/// Count-only member refresh candidate fold. Same eligibility and actor tie
/// as the old COUNT(*) query; deliberately does not inspect reaction totals
/// or presentation fields before the separate live refresh phase. Preserve
/// top-by-count IDs for both top and bottom; no /topreact change.
pub(super) async fn ranked_refresh_projected(
    conn: &Connection,
    scope: i64,
    limit: i64,
    activation: &crate::db::personal_words::Activation,
) -> anyhow::Result<Option<Vec<i64>>> {
    if !activation.supports_reaction_totals() || limit <= 0 {
        return Ok(None);
    }
    let limit = usize::try_from(limit).context("invalid ranking refresh limit")?;
    ensure!(
        activation.chat() == scope,
        "rank refresh projection scope mismatch"
    );
    activation.validate(conn).await?;
    ranked_refresh_projection_rows(conn, scope, limit)
        .await
        .map(Some)
}
async fn ranked_refresh_projection_rows(
    conn: &Connection,
    scope: i64,
    limit: usize,
) -> anyhow::Result<Vec<i64>> {
    let mut rows = conn
        .query(
            r#"
        SELECT d.user_id,d.editorial_day,d.messages,d.replies,d.links,d.media,d.voices
        FROM native_personal_activity_days d
        LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=d.user_id
        WHERE d.chat_id=?1 AND d.user_id<>?2 AND coalesce(p.is_bot,0)=0
        ORDER BY d.user_id,d.editorial_day
        "#,
            (scope, TELEGRAM_SERVICE_USER_ID),
        )
        .await?;
    let mut best = Vec::with_capacity(limit.min(64));
    let mut actor = None;
    let mut fold = RankDayFold::default();
    let retain = |best: &mut Vec<(i64, i64)>, uid, fold: RankDayFold| {
        retain_top(best, (uid, fold.metrics[0]), limit, |a, b| {
            b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0))
        });
    };
    while let Some(row) = rows.next().await? {
        let uid = row.get::<i64>(0)?;
        if let Some(previous) = actor.filter(|old| *old != uid) {
            ensure!(previous < uid, "rank refresh author order invalid");
            retain(&mut best, previous, std::mem::take(&mut fold));
        }
        actor = Some(uid);
        fold.push(&row)?;
    }
    if let Some(uid) = actor {
        retain(&mut best, uid, fold);
    }
    let users = best.into_iter().map(|(uid, _)| uid).collect::<Vec<_>>();
    ensure!(
        users.iter().all(|id| *id > 0),
        "invalid ranked refresh actor"
    );
    Ok(users)
}

/// Existing source refresh query shared with projection differential test.
pub(super) async fn ranked_refresh_source_ids(
    conn: &Connection,
    chat: i64,
    limit: i64,
    reacted: bool,
) -> anyhow::Result<Vec<i64>> {
    ranked_refresh_from(conn, chat, limit, reacted, ReactionRankingSource::Legacy).await
}

async fn ranked_refresh_from(
    conn: &Connection,
    chat: i64,
    limit: i64,
    reacted: bool,
    reaction_source: ReactionRankingSource,
) -> anyhow::Result<Vec<i64>> {
    let source = if reacted {
        "SELECT m.user_id FROM {reaction_totals} rc JOIN telegram_messages m ON m.chat_id=rc.chat_id AND m.message_id=rc.message_id LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE rc.chat_id=?1 AND rc.total_count>0 AND {human_message_filter} GROUP BY m.user_id ORDER BY max(rc.total_count) DESC,m.user_id ASC LIMIT ?3"
    } else {
        "SELECT m.user_id FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=?1 AND {human_message_filter} GROUP BY m.user_id ORDER BY count(*) DESC,m.user_id ASC LIMIT ?3"
    };
    let sql = super::repo::with_human_message_filter(source, "?2")
        .replace("{reaction_totals}", reaction_source.relation().as_ref());
    let mut rows = conn
        .query(&sql, (chat, TELEGRAM_SERVICE_USER_ID, limit))
        .await?;
    let mut users = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = row.get::<i64>(0)?;
        ensure!(id > 0, "invalid ranked refresh actor");
        users.push(id);
    }
    Ok(users)
}

#[cfg(test)]
pub(crate) async fn verify_v5_rank_projection_snapshot(
    conn: &Connection,
    scope: i64,
    activation: &crate::db::personal_words::Activation,
) -> anyhow::Result<(Vec<i64>, Vec<TopMessage>, Vec<TopMessage>)> {
    for k in [1, 2, 20, 100] {
        let refresh = ranked_refresh_projected(conn, scope, k, activation)
            .await?
            .context("expected V5 count projection")?;
        assert_eq!(
            refresh,
            ranked_refresh_source_ids(conn, scope, k, false).await?
        );
        for ascending in [false, true] {
            let projected = ranked_alltime_projected(conn, scope, k, ascending, activation)
                .await?
                .context("expected safe V5 rank projection")?;
            assert_eq!(
                projected,
                ranked_message_users_current(conn, scope, k, ascending, None).await?
            );
        }
    }
    let k = super::service::STATS_TOP_LIMIT;
    Ok((
        ranked_refresh_source_ids(conn, scope, k, false).await?,
        ranked_message_users_current(conn, scope, k, false, None).await?,
        ranked_message_users_current(conn, scope, k, true, None).await?,
    ))
}

/// Exact current witnessed test owner on its already validated same-handle
/// snapshot. No offline artifact, synthetic activation or capability bypass.
#[cfg(all(test, feature = "search-turso"))]
pub(crate) async fn verify_owned_actor_index_snapshot(
    conn: &Connection,
    scope: i64,
    activation: &crate::db::personal_words::Activation,
) -> anyhow::Result<usize> {
    ensure!(
        activation.supports_actor_index() && activation.chat() == scope,
        "actor-index test owner absent"
    );
    activation.validate(conn).await?;
    let full = ranked_alltime_projection_unfilled(conn, scope, usize::MAX, false)
        .await?
        .context("safe full projected rank required")?;
    let fallbacks = full
        .iter()
        .filter(|r| {
            r.first_name
                .as_deref()
                .is_none_or(|v| v.is_empty() || v == "пользователь")
        })
        .collect::<Vec<_>>();
    if let Some(first) = fallbacks.first() {
        let mut plan = conn
            .query(
                &format!("EXPLAIN QUERY PLAN {FORCE_ACTOR_NAME_SQL}"),
                (scope, first.user_id),
            )
            .await?;
        let mut forced = false;
        while let Some(row) = plan.next().await? {
            forced |= row
                .get::<String>(3)?
                .to_ascii_lowercase()
                .contains("native_offline_stats_actor_created");
        }
        ensure!(forced, "owned actor index not used in exact query plan");
    }
    for r in &fallbacks {
        assert_eq!(
            raw_display_name(conn, scope, r.user_id).await?,
            raw_display_name_using(conn, scope, r.user_id, FORCE_ACTOR_NAME_SQL).await?
        );
    }
    for k in [i64::MAX, super::service::STATS_TOP_LIMIT] {
        for asc in [false, true] {
            let projected = ranked_alltime_projected(conn, scope, k, asc, activation)
                .await?
                .context("safe projected rank required")?;
            assert_eq!(
                projected,
                ranked_message_users_current(conn, scope, k, asc, None).await?
            );
        }
    }
    Ok(fallbacks.len())
}

/// Independent raw archive fold for the selected unified fixture. The
/// caller samples and pins the same explicit window for its PG cohort.
#[cfg(test)]
pub(crate) async fn unified_period_source_rows(
    conn: &Connection,
    scope: i64,
    limit: i64,
    window: ReportWindow,
) -> anyhow::Result<Vec<TopMessage>> {
    ranked_message_users_current(conn, scope, limit, false, Some(window)).await
}

#[cfg(test)]
pub(crate) async fn unified_reacted_refresh_source_ids(
    conn: &Connection,
    scope: i64,
) -> anyhow::Result<Vec<i64>> {
    ranked_refresh_source_ids(conn, scope, super::service::STATS_TOP_LIMIT, true).await
}

/// All-time only: aggregate the archive before joining presentation fields.
/// There is deliberately no SQL LIMIT yet: the prior implementation validates
/// every admitted author's profile and member fields even outside the final K.
/// Returning one row per author preserves that validation and bounded Rust K
/// retention without shipping all message rows through the driver.
async fn ranked_alltime_grouped(
    conn: &Connection,
    chat: i64,
    limit: usize,
    ascending: bool,
    source: ReactionRankingSource,
) -> anyhow::Result<Option<Vec<TopMessage>>> {
    let Some(mut rows) =
        ranked_alltime_grouped_unfilled(conn, chat, limit, ascending, source).await?
    else {
        return Ok(None);
    };
    fill_rank_display_names(conn, chat, &mut rows).await?;
    Ok(Some(rows))
}
async fn ranked_alltime_grouped_unfilled(
    conn: &Connection,
    chat: i64,
    limit: usize,
    ascending: bool,
    source: ReactionRankingSource,
) -> anyhow::Result<Option<Vec<TopMessage>>> {
    let sql = source.rank_sql(RANK_GROUPED_SQL);
    let mut rows = conn
        .query(sql.as_ref(), (chat, TELEGRAM_SERVICE_USER_ID))
        .await?;
    let mut best = Vec::with_capacity(limit.min(64));
    while let Some(row) = rows.next().await? {
        // Nonnegative group sums are monotone, but do not assume the
        // engine's SUM overflow behavior. A conservative upper bound
        // rejects any potentially overflowing aggregate into checked fold.
        let messages: i64 = row.get(8)?;
        let reactions: i64 = row.get(13)?;
        let max_reactions: i64 = row.get(15)?;
        if row.get::<i64>(14)? != 0
            || reactions < 0
            || max_reactions.checked_mul(messages).is_none()
        {
            return Ok(None);
        }
        let item = TopMessage {
            user_id: row.get(0)?,
            username: row.get(1)?,
            first_name: row.get(2)?,
            last_name: row.get(3)?,
            is_bot: boolean(&row, 4)?,
            status: row.get(5)?,
            is_admin: boolean(&row, 6)?,
            is_present: boolean(&row, 7)?,
            messages,
            replies: row.get(9)?,
            links: row.get(10)?,
            media: row.get(11)?,
            voices: row.get(12)?,
            reactions_received: reactions,
        };
        retain_ranked(&mut best, item, limit, ascending);
    }
    drop(rows);
    Ok(Some(best))
}

/// Exact latest snapshot ranking, same human population and display fallback
/// as PG. Stream positive candidates with a bounded top K; parse actual UTC
/// timestamps, not floating-point dates or approximate reaction ranking.
pub(super) async fn top_reacted_current(
    conn: &Connection,
    chat: i64,
    limit: i64,
) -> anyhow::Result<Vec<super::repo::TopReactedMessage>> {
    top_reacted_from(conn, chat, limit, ReactionRankingSource::Legacy).await
}
#[derive(Clone, Copy)]
enum ReactionRankingSource {
    Legacy,
    #[cfg(test)]
    OrderedFixture,
}
impl ReactionRankingSource {
    // The existing exact legacy SQL is unchanged. Only the closed test
    // source selects the same canonical table-backed relation as /topreact.
    fn rank_sql(self, sql: &'static str) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Legacy => sql.into(),
            #[cfg(test)]
            Self::OrderedFixture => sql
                .replace("telegram_message_reaction_counts", self.relation().as_ref())
                .into(),
        }
    }

    fn relation(self) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Legacy => "telegram_message_reaction_counts".into(),
            #[cfg(test)]
            Self::OrderedFixture => crate::db::ordered_reaction_totals_relation(false).into(),
        }
    }
}
/// Test-only ranking entry over an explicitly prepared ordered fixture;
/// no runtime selection or readiness inference is added.
#[cfg(test)]
pub(crate) async fn top_reacted_v2_fixture(
    conn: &Connection,
    chat: i64,
    limit: i64,
) -> anyhow::Result<Vec<super::repo::TopReactedMessage>> {
    top_reacted_from(conn, chat, limit, ReactionRankingSource::OrderedFixture).await
}
/// The fixture owner validates exact layout, materialization, and chat scope
/// in a retained read transaction before calling; neither query can pick a
/// different relation. Not available to a serving selector.
#[cfg(test)]
pub(crate) async fn top_reacted_pair_v2_fixture(
    conn: &Connection,
    chat: i64,
    limit: i64,
) -> anyhow::Result<(Vec<i64>, Vec<super::repo::TopReactedMessage>)> {
    let source = ReactionRankingSource::OrderedFixture;
    let ids = ranked_refresh_from(conn, chat, limit, true, source).await?;
    let rows = top_reacted_from(conn, chat, limit, source).await?;
    Ok((ids, rows))
}
async fn top_reacted_from(
    conn: &Connection,
    chat: i64,
    limit: i64,
    source: ReactionRankingSource,
) -> anyhow::Result<Vec<super::repo::TopReactedMessage>> {
    use super::repo::TopReactedMessage;
    use crate::db::turso_time::parse_canonical_timestamp;
    let limit = usize::try_from(limit).context("invalid reaction ranking limit")?;
    let sql = super::repo::with_human_message_filter(
        r#"SELECT m.message_id,m.user_id,p.username,p.first_name,p.last_name,coalesce(p.is_bot,0),coalesce(s.status,'unknown'),coalesce(s.is_admin,0),coalesce(s.is_present,0),m.text,m.has_photo,m.has_video,m.has_document,m.has_audio,m.has_voice,m.has_sticker,m.has_animation,rc.total_count,m.created_at
       FROM {reaction_totals} rc JOIN telegram_messages m ON m.chat_id=rc.chat_id AND m.message_id=rc.message_id LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=m.chat_id AND s.telegram_user_id=m.user_id WHERE rc.chat_id=?1 AND rc.total_count>0 AND {human_message_filter}"#,
        "?2",
    );
    // Relation is selected only from the closed enum above, never input.
    let sql = sql.replace("{reaction_totals}", source.relation().as_ref());
    let mut rows = conn.query(&sql, (chat, TELEGRAM_SERVICE_USER_ID)).await?;
    let mut best: Vec<(DateTime<Utc>, TopReactedMessage)> = Vec::with_capacity(limit.min(64));
    while let Some(row) = rows.next().await? {
        if limit == 0 {
            break;
        }
        let at = parse_canonical_timestamp(&row.get::<String>(18)?)
            .context("invalid latest reaction ranking message timestamp")?;
        let message = TopReactedMessage {
            message_id: i32::try_from(row.get::<i64>(0)?)?,
            user_id: row.get(1)?,
            username: row.get(2)?,
            first_name: row.get(3)?,
            last_name: row.get(4)?,
            is_bot: boolean(&row, 5)?,
            status: row.get(6)?,
            is_admin: boolean(&row, 7)?,
            is_present: boolean(&row, 8)?,
            text: row.get(9)?,
            has_photo: boolean(&row, 10)?,
            has_video: boolean(&row, 11)?,
            has_document: boolean(&row, 12)?,
            has_audio: boolean(&row, 13)?,
            has_voice: boolean(&row, 14)?,
            has_sticker: boolean(&row, 15)?,
            has_animation: boolean(&row, 16)?,
            total_count: row.get(17)?,
        };
        ensure!(
            message.total_count > 0,
            "invalid latest reaction snapshot count"
        );
        retain_top(&mut best, (at, message), limit, |(a_at, a), (b_at, b)| {
            b.total_count
                .cmp(&a.total_count)
                .then_with(|| b_at.cmp(a_at))
                .then_with(|| b.message_id.cmp(&a.message_id))
        });
    }
    drop(rows);
    let mut out = Vec::with_capacity(best.len());
    for (_, mut m) in best {
        fill_display_name(conn, chat, m.user_id, &mut m.first_name).await?;
        out.push(m);
    }
    Ok(out)
}

/// Exact personal lexical counts; deliberately not a final locale-collated
/// ranking. A scalar classifier does not prove GLIBC `word ASC` tie order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonalWordCounts(pub BTreeMap<String, i64>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonalWordOrderDiagnostic {
    pub rows: Vec<(String, i64)>,
    /// A tie in the displayed prefix or directly across its cutoff needs the
    /// original PG collation comparator. A binary diagnostic is not serving.
    pub tie_order_unverified: bool,
}
impl PersonalWordCounts {
    pub fn diagnostic_binary_rank(&self, limit: usize) -> PersonalWordOrderDiagnostic {
        let mut rows = self
            .0
            .iter()
            .map(|(word, count)| (word.clone(), *count))
            .collect::<Vec<_>>();
        rows.sort_by(super::types::PersonalWordOrder::stable_cmp);
        let visible = limit.min(rows.len());
        let tied = rows
            .windows(2)
            .take(visible)
            .any(|pair| pair[0].1 == pair[1].1);
        rows.truncate(visible);
        PersonalWordOrderDiagnostic {
            rows,
            tie_order_unverified: tied,
        }
    }
    /// Explicit backend-neutral presentation candidate. Unlike the diagnostic
    /// this is exact according to StableUtf8V1, not the existing PG locale.
    #[allow(dead_code)]
    pub(crate) fn stable_utf8_rank(&self, limit: usize) -> Vec<(String, i64)> {
        self.diagnostic_binary_rank(limit).rows
    }
}

/// Verified locale profile bound to this exact audited generation and scope.
/// The trusted migration gate fingerprints the source once; reads reuse it.
pub struct PinnedLexicalProfile {
    snapshot_id: String,
    capture_seq: i64,
    scope_chat_id: i64,
    profile: PgLexicalProfile,
}

impl PinnedLexicalProfile {
    /// Preserve missing recorded metadata as an explicit audit state even when
    /// actual libc version and the complete source fingerprint are verified.
    pub const fn recorded_collation_version(
        &self,
    ) -> crate::features::lexical_profile::RecordedCollationVersion {
        self.profile.recorded_collation_version()
    }
}

impl TursoRankings {
    pub fn from_audited_snapshot(
        path: &Path,
        scope_chat_id: i64,
        snapshot_id: &str,
        capture_seq: i64,
    ) -> anyhow::Result<Self> {
        ensure!(
            path.is_absolute(),
            "statistics shadow path must be absolute"
        );
        let path = path.canonicalize().context("resolve statistics shadow")?;
        ensure!(path.is_file(), "statistics shadow is not a regular file");
        ensure!(
            scope_chat_id != 0 && capture_seq >= 0,
            "invalid statistics scope or capture sequence"
        );
        ensure!(
            snapshot_id.len() == 64 && snapshot_id.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid statistics snapshot identity"
        );
        Ok(Self {
            path,
            scope_chat_id,
            snapshot_id: snapshot_id.into(),
            capture_seq,
        })
    }

    /// Observation is supplied by the trusted migration gate after the full
    /// synthetic scalar probe of this same authorized PG source. Persist that
    /// evidence with the A snapshot/audit. This does not read a live PG server.
    pub fn bind_lexical_profile(
        &self,
        observed: PgLexicalObservation<'_>,
    ) -> anyhow::Result<PinnedLexicalProfile> {
        let profile = PgLexicalProfile::verify(observed).map_err(anyhow::Error::msg)?;
        Ok(self.pin_lexical_profile(profile))
    }

    fn pin_lexical_profile(&self, profile: PgLexicalProfile) -> PinnedLexicalProfile {
        PinnedLexicalProfile {
            snapshot_id: self.snapshot_id.clone(),
            capture_seq: self.capture_seq,
            scope_chat_id: self.scope_chat_id,
            profile,
        }
    }

    async fn open(&self, required: &[&str]) -> anyhow::Result<(Database, Connection)> {
        let db = Builder::new_local(
            self.path
                .to_str()
                .context("non-UTF8 statistics shadow path")?,
        )
        .read_only(true)
        .build()
        .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        ensure!(
            meta(&conn, "snapshot_id").await? == self.snapshot_id
                && meta(&conn, "last_change_seq").await?.parse::<i64>()? == self.capture_seq,
            "statistics shadow differs from audited snapshot identity/watermark"
        );
        let schema: serde_json::Value =
            serde_json::from_str(&meta(&conn, "snapshot_schema_json").await?)?;
        let tables = schema.as_array().context("invalid audited table catalog")?;
        for &table in required {
            ensure!(
                tables
                    .iter()
                    .any(|entry| entry["schema"] == "public" && entry["name"] == table),
                "required statistics dataset absent from audited schema: {table}"
            );
        }
        Ok((db, conn))
    }

    pub async fn ranked_message_users(
        &self,
        limit: i64,
        ascending: bool,
        window: Option<ReportWindow>,
    ) -> anyhow::Result<Vec<TopMessage>> {
        let (_db, conn) = self.open(&REQUIRED_TABLES).await?;
        let result =
            ranked_message_users_current(&conn, self.scope_chat_id, limit, ascending, window)
                .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }

    fn checked_word_profile(
        &self,
        profile: &PinnedLexicalProfile,
    ) -> anyhow::Result<PgLexicalProfile> {
        ensure!(
            profile.snapshot_id == self.snapshot_id
                && profile.capture_seq == self.capture_seq
                && profile.scope_chat_id == self.scope_chat_id,
            "lexical profile belongs to another audited generation or scope"
        );
        Ok(profile.profile)
    }

    /// Candidate exact lexical ranking using the same staged archive/scope
    /// contract. No public FTS, relevance weights, or candidate scan cap.
    pub async fn top_word_users(
        &self,
        word: &str,
        limit: i64,
        profile: &PinnedLexicalProfile,
    ) -> anyhow::Result<Vec<TopWordUserRow>> {
        let needle = Needle::from_command_word(word, self.checked_word_profile(profile)?)?;
        let limit = usize::try_from(limit).context("invalid ranking limit")?;
        let (_db, conn) = self.open(&WORD_TABLES).await?;
        let best = top_word_users_in_connection(&conn, self.scope_chat_id, needle, limit).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(best)
    }
    /// Template ranking over the same audited snapshot contract as
    /// `top_word_users`. The caller supplies the compiled pattern and
    /// the shared scan deadline; exceeding it aborts with no partial rows.
    pub async fn top_word_users_template(
        &self,
        query: &anatase_engine_api::WordQuery<'_>,
        limit: i64,
        profile: &PinnedLexicalProfile,
        deadline: std::time::Instant,
    ) -> anyhow::Result<Vec<TopWordUserRow>> {
        let profile = self.checked_word_profile(profile)?;
        let (_db, conn) = self.open(&WORD_TABLES).await?;
        let best = top_word_users_template_current(
            &conn,
            self.scope_chat_id,
            query,
            limit,
            profile,
            deadline,
        )
        .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(best)
    }
    /// Exact personal word counts for an explicitly resolved, authorized user.
    /// No locale-sensitive tie ordering is claimed or silently substituted.
    pub async fn user_top_word_counts(
        &self,
        user_id: i64,
        stop_words: &[String],
        profile: &PinnedLexicalProfile,
    ) -> anyhow::Result<PersonalWordCounts> {
        let profile = self.checked_word_profile(profile)?;
        let (_db, conn) = self.open(&PERSONAL_WORD_TABLES).await?;
        let result =
            personal_word_counts_current(&conn, self.scope_chat_id, user_id, stop_words, profile)
                .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }

    /// Exact historical human activity facts for one already resolved user.
    /// Does not resolve aliases or fetch current Telegram profile/membership.
    /// No wall-clock cutoff here: the PG activity query is all-time. The
    /// overall userstats report will bind an explicit as-of for its age,
    /// alias freshness and expiration fields instead of using this as a clock.
    pub async fn user_activity(
        &self,
        user_id: i64,
        comments: bool,
    ) -> anyhow::Result<UserActivitySummary> {
        let mut tables = ACTIVITY_TABLES.to_vec();
        if comments {
            tables.push("post_comment_jobs");
        }
        let (_db, conn) = self.open(&tables).await?;
        let result = user_activity_current(&conn, self.scope_chat_id, user_id, comments).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }
}

/// Actual scoped local /me report data. No live profile/photo lookup,
/// moderation or first-comment I/O, command receipt or outbound reply.
/// Current archive/activity/lexical facts use the same retained snapshot
/// and existing report assembly; no time/candidate cutoff is added.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_personal_report_on(
    conn: &Connection,
    source: &crate::db::ActualFull66RevisionSource,
    actor: i64,
    as_of: DateTime<Utc>,
) -> anyhow::Result<Option<super::types::UserStatsReportData>> {
    use super::{
        service::{
            USER_TOP_WORDS_LIMIT, UserReportFacts, assemble_user_report,
            needs_post_comment_fallback,
        },
        stop_words::USER_TOP_WORD_STOP_WORDS,
    };
    let (chat, _profile, _) = source.personal_context();
    ensure!(
        actor > 0,
        "actual personal report requires positive actor identity"
    );
    ensure!(
        resolve_user_id_current(conn, chat, None, Some(actor), as_of).await? == Some(actor),
        "actual personal direct identity differs"
    );
    if !user_has_scope(conn, chat, actor).await? {
        return Ok(None);
    }
    let details = user_detail_facts_current(conn, chat, actor, as_of, false, false).await?;
    let limit = usize::try_from(USER_TOP_WORDS_LIMIT)?;
    let (projected, top_words) = crate::db::personal_words::actual_personal_report_inputs_on(
        conn,
        source,
        actor,
        USER_TOP_WORD_STOP_WORDS,
        limit,
    )
    .await?;
    let summary = match projected {
        Some(value) => value,
        None => user_activity_current(conn, chat, actor, false).await?,
    };
    #[cfg(test)]
    {
        ensure!(
            summary == user_activity_current(conn, chat, actor, false).await?,
            "actual personal activity disagrees with complete original source fold"
        );
        let stops = USER_TOP_WORD_STOP_WORDS
            .iter()
            .map(|word| (*word).to_owned())
            .collect::<Vec<_>>();
        let source_words =
            personal_word_counts_current(conn, chat, actor, &stops, _profile).await?;
        let (_, all_words) = crate::db::personal_words::actual_personal_report_inputs_on(
            conn,
            source,
            actor,
            USER_TOP_WORD_STOP_WORDS,
            usize::MAX,
        )
        .await?;
        ensure!(
            all_words == source_words.stable_utf8_rank(usize::MAX)
                && top_words == source_words.stable_utf8_rank(limit),
            "actual personal full lexical bag/display rank disagrees with original source"
        );
    }
    let fallback = if needs_post_comment_fallback(&summary.activity, details.cached_stats.as_ref())
    {
        Some(user_post_comments_current(conn, chat, actor).await?)
    } else {
        None
    };
    Ok(Some(assemble_user_report(UserReportFacts {
        user_id: actor,
        profile: details.profile,
        member: details.member,
        moderation: details.moderation,
        cached: details.cached_stats,
        membership_context: details.membership,
        summary,
        top_words,
        comments: false,
        post_comments_fallback: fallback,
    })))
}

/// The same complete lexical scan used by immutable audited reads; the
/// caller owns scope/identity and a single read transaction.
async fn personal_word_counts_current(
    conn: &Connection,
    scope_chat_id: i64,
    user_id: i64,
    stop_words: &[String],
    profile: PgLexicalProfile,
) -> anyhow::Result<PersonalWordCounts> {
    let mut rows = conn
        .query(
            r#"
            SELECT m.text FROM telegram_messages m
            LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
            WHERE m.chat_id=?1 AND m.user_id=?2 AND m.source_channel_id IS NULL
              AND m.user_id<>?3 AND coalesce(p.is_bot,0)=0 AND m.text IS NOT NULL AND m.text<>''
        "#,
            (scope_chat_id, user_id, TELEGRAM_SERVICE_USER_ID),
        )
        .await?;
    let stops = stop_words
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let mut counts = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let text = row.get::<String>(0)?;
        visit_message_words(&text, profile, |word| {
            if word.chars().count() >= 3
                && !word.bytes().all(|b| b.is_ascii_digit())
                && !stops.contains(word)
            {
                let count = counts.entry(word.to_owned()).or_insert(0);
                *count = checked(*count, 1)?;
            }
            Ok(())
        })?;
    }
    drop(rows);
    Ok(PersonalWordCounts(counts))
}

#[cfg(all(test, feature = "search-turso"))]
#[path = "turso_offline_stats.rs"]
mod offline_stats;

/// Shared snapshot-local implementation; caller owns exact schema/scope and
/// read transaction (immutable shadow or explicitly selected current owner).
type MessageActivity = (UserActivity, BTreeSet<chrono::NaiveDate>, i64);

async fn user_activity_messages_scan(
    conn: &Connection,
    scope: i64,
    user_id: i64,
    comments: bool,
    zone: &teloxide::utils::time::TimeContext,
    fast: bool,
    source: ReactionRankingSource,
) -> anyhow::Result<MessageActivity> {
    let reply_expr = if comments {
        "m.reply_to_message_id IS NOT NULL AND EXISTS (SELECT 1 FROM post_comment_jobs job WHERE job.discussion_chat_id=m.chat_id AND job.status='sent' AND job.bot_comment_message_id=m.reply_to_message_id)"
    } else {
        "0"
    };
    let reaction_totals = source.relation();
    let sql = format!(
        r#"
            SELECT m.created_at,m.reply_to_message_id IS NOT NULL,coalesce(m.has_links,0),
              coalesce(m.has_photo OR m.has_video OR m.has_document OR m.has_audio OR m.has_voice OR m.has_sticker OR m.has_animation,0),
              coalesce(m.has_voice,0),coalesce(rc.total_count,0),{reply_expr}
            FROM telegram_messages m
            LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id
            LEFT JOIN {reaction_totals} rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id
            WHERE m.chat_id=?1 AND m.user_id=?2 AND m.source_channel_id IS NULL
              AND m.user_id<>?3 AND coalesce(p.is_bot,0)=0
        "#
    );
    let mut rows = conn
        .query(&sql, (scope, user_id, TELEGRAM_SERVICE_USER_ID))
        .await?;
    let mut activity = UserActivity::default();
    let mut days = BTreeSet::new();
    let mut replies_to_bot = 0i64;
    let mut cache = EditorialHourCache::default();
    while let Some(row) = rows.next().await? {
        let wire = row.get::<String>(0)?;
        let day = if fast {
            cache.day(zone, activity_timestamp(&wire)?)?
        } else {
            editorial_day(zone, timestamp(&wire)?)?
        };
        days.insert(day);
        activity.messages = checked(activity.messages, 1)?;
        activity.replies = checked(activity.replies, i64::from(boolean(&row, 1)?))?;
        activity.links = checked(activity.links, i64::from(boolean(&row, 2)?))?;
        activity.media = checked(activity.media, i64::from(boolean(&row, 3)?))?;
        activity.voices = checked(activity.voices, i64::from(boolean(&row, 4)?))?;
        activity.reactions_received = checked(activity.reactions_received, row.get(5)?)?;
        replies_to_bot = checked(replies_to_bot, i64::from(boolean(&row, 6)?))?;
    }
    Ok((activity, days, replies_to_bot))
}

pub(super) async fn user_activity_current(
    conn: &Connection,
    scope: i64,
    user_id: i64,
    comments: bool,
) -> anyhow::Result<UserActivitySummary> {
    user_activity_from(
        conn,
        scope,
        user_id,
        comments,
        ReactionRankingSource::Legacy,
    )
    .await
}

async fn user_activity_from(
    conn: &Connection,
    scope: i64,
    user_id: i64,
    comments: bool,
    source: ReactionRankingSource,
) -> anyhow::Result<UserActivitySummary> {
    let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
    let (activity, days, replies_to_bot) =
        user_activity_messages_scan(conn, scope, user_id, comments, &zone, true, source).await?;
    user_activity_with_events(
        conn,
        scope,
        user_id,
        activity,
        i64::try_from(days.len())?,
        replies_to_bot,
    )
    .await
}

// Drive from the sparse current reaction snapshot table, restricted by the
// existing chat prefix and the archive's unique chat/message key. No read
// of every message by the author. A negative/unknown scalar or SQL failure
// selects the original checked row fold (including its legacy order).
const ACTIVITY_REACTION_SUM: &str = r#"
    SELECT coalesce(sum(coalesce(rc.total_count,0)),0),
           coalesce(max(CASE WHEN typeof(coalesce(rc.total_count,0))='integer'
                                  AND coalesce(rc.total_count,0)>=0 THEN 0 ELSE 1 END),0)
    FROM telegram_message_reaction_counts rc
    WHERE rc.chat_id=?1 AND ?2<>?3
      AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0
      AND EXISTS(SELECT 1 FROM telegram_messages m
          WHERE m.chat_id=rc.chat_id AND m.message_id=rc.message_id
            AND m.user_id=?2 AND m.source_channel_id IS NULL)
"#;

async fn activity_received_from_snapshots(
    conn: &Connection,
    scope: i64,
    user_id: i64,
) -> anyhow::Result<Option<i64>> {
    let mut rows = conn
        .query(
            ACTIVITY_REACTION_SUM,
            (scope, user_id, TELEGRAM_SERVICE_USER_ID),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .context("missing activity snapshot aggregate")?;
    let count = row.get::<i64>(0)?;
    let unsafe_value = row.get::<i64>(1)?;
    ensure!(
        rows.next().await?.is_none(),
        "nonunique activity snapshot aggregate"
    );
    Ok((unsafe_value == 0 && count >= 0).then_some(count))
}

pub(super) async fn user_activity_from_day_totals(
    conn: &Connection,
    scope: i64,
    user_id: i64,
    mut activity: UserActivity,
    active_days: i64,
) -> anyhow::Result<UserActivitySummary> {
    // This mode is explicit only for comments=false; post-comment job
    // mutation is not part of the day-source projection.
    let count = match activity_received_from_snapshots(conn, scope, user_id).await {
        Ok(Some(count)) => count,
        Ok(None) | Err(_) => return user_activity_current(conn, scope, user_id, false).await,
    };
    activity.reactions_received = count;
    user_activity_with_events(conn, scope, user_id, activity, active_days, 0).await
}

async fn user_activity_with_events(
    conn: &Connection,
    scope: i64,
    user_id: i64,
    activity: UserActivity,
    active_days: i64,
    replies_to_bot: i64,
) -> anyhow::Result<UserActivitySummary> {
    // Reaction additions are event observations, not current reaction
    // snapshots. Preserve duplicate new observations absent from old.
    let mut reactions = conn
        .query(
            r#"
            SELECT r.old_reactions,r.new_reactions FROM telegram_message_reactions r
            LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=r.user_id
            WHERE r.chat_id=?1 AND r.user_id=?2 AND r.user_id<>?3 AND coalesce(p.is_bot,0)=0
        "#,
            (scope, user_id, TELEGRAM_SERVICE_USER_ID),
        )
        .await?;
    let mut reactions_given = 0i64;
    while let Some(row) = reactions.next().await? {
        let added = reaction_event_additions(&row.get::<String>(0)?, &row.get::<String>(1)?)?;
        reactions_given = checked(reactions_given, added)?;
    }
    drop(reactions);
    Ok(UserActivitySummary {
        activity,
        extras: UserActivityExtras {
            active_days,
            reactions_given,
            replies_to_bot,
            post_comments: 0,
        },
    })
}

async fn meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query(
            "SELECT value FROM _turso_migration_meta WHERE key=?1",
            (key,),
        )
        .await?;
    Ok(rows
        .next()
        .await?
        .context("missing audited statistics metadata")?
        .get(0)?)
}
pub(crate) fn timestamp(value: &str) -> anyhow::Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(&value.replacen(' ', "T", 1))
        .context("invalid audited statistics timestamp")?
        .with_timezone(&Utc))
}
pub(crate) fn editorial_day(
    zone: &teloxide::utils::time::TimeContext,
    stamp: DateTime<Utc>,
) -> anyhow::Result<chrono::NaiveDate> {
    // Existing Telorite TimeContext uses Jiff's real timezone data. Apply the
    // same local 05:00 boundary as PG; do not hardcode a UTC offset or use
    // floating-point SQLite date arithmetic for historical Moscow DST.
    let local = zone.zone().to_datetime(
        stamp
            .to_rfc3339()
            .parse()
            .context("invalid exact activity timestamp")?,
    );
    let date = chrono::NaiveDate::from_ymd_opt(
        i32::from(local.year()),
        u32::try_from(local.month())?,
        u32::try_from(local.day())?,
    )
    .context("invalid editorial date")?;
    if local.hour() < 5 {
        date.pred_opt().context("editorial date underflow")
    } else {
        Ok(date)
    }
}

// Chrono's RFC3339 parser explicitly accepts a space at the date/time
// separator, equivalent to replacing that one byte with T. Avoid the
// per-row copy for normal UTC imports; keep the exact old path for
// all other whitespace shapes.
fn activity_timestamp(value: &str) -> anyhow::Result<DateTime<Utc>> {
    if value.find(' ').is_none_or(|i| i == 10) {
        Ok(DateTime::parse_from_rfc3339(value)
            .context("invalid audited statistics timestamp")?
            .with_timezone(&Utc))
    } else {
        timestamp(value)
    }
}

fn direct_activity_timestamp(stamp: DateTime<Utc>) -> Option<teloxide::types::Timestamp> {
    use chrono::Datelike;
    // Leap seconds (Chrono stores them with >= 1e9 nanoseconds) and
    // exceptional RFC3339 year/range encodings must retain the old parser.
    if !(1..=9999).contains(&stamp.year()) || stamp.timestamp_subsec_nanos() >= 1_000_000_000 {
        return None;
    }
    teloxide::types::Timestamp::new(
        stamp.timestamp(),
        i32::try_from(stamp.timestamp_subsec_nanos()).ok()?,
    )
    .ok()
}

#[cfg(test)]
fn editorial_day_direct(
    zone: &teloxide::utils::time::TimeContext,
    stamp: DateTime<Utc>,
) -> anyhow::Result<chrono::NaiveDate> {
    match direct_activity_timestamp(stamp) {
        Some(instant) => editorial_day_from_instant(zone, instant),
        None => editorial_day(zone, stamp),
    }
}
fn editorial_day_from_instant(
    zone: &teloxide::utils::time::TimeContext,
    instant: teloxide::types::Timestamp,
) -> anyhow::Result<chrono::NaiveDate> {
    let local = zone.zone().to_datetime(instant);
    let date = chrono::NaiveDate::from_ymd_opt(
        i32::from(local.year()),
        u32::try_from(local.month())?,
        u32::try_from(local.day())?,
    )
    .context("invalid editorial date")?;
    if local.hour() < 5 {
        date.pred_opt().context("editorial date underflow")
    } else {
        Ok(date)
    }
}

/// Bounded, report-local cache. Each cached UTC hour is proven to contain
/// precisely one editorial day, with no timezone transition in its interior.
/// Unsafe hours and leap seconds use the exact per-instant conversion.
#[derive(Default)]
struct EditorialHourCache {
    hours: BTreeMap<i64, Option<chrono::NaiveDate>>,
}
impl EditorialHourCache {
    fn day(
        &mut self,
        zone: &teloxide::utils::time::TimeContext,
        stamp: DateTime<Utc>,
    ) -> anyhow::Result<chrono::NaiveDate> {
        let Some(instant) = direct_activity_timestamp(stamp) else {
            return editorial_day(zone, stamp);
        };
        let key = stamp.timestamp().div_euclid(3600);
        if let Some(day) = self.hours.get(&key) {
            return match day {
                Some(day) => Ok(*day),
                None => editorial_day_from_instant(zone, instant),
            };
        }
        // Unique-hour histories must not grow an unbounded cache. The direct
        // conversion remains exact even when the cache is full.
        if self.hours.len() >= 4096 {
            return editorial_day_from_instant(zone, instant);
        }
        let day = safe_editorial_hour(zone, key);
        self.hours.insert(key, day);
        match day {
            Some(day) => Ok(day),
            None => editorial_day_from_instant(zone, instant),
        }
    }
}
fn safe_editorial_hour(
    zone: &teloxide::utils::time::TimeContext,
    key: i64,
) -> Option<chrono::NaiveDate> {
    let start = key.checked_mul(3600)?;
    let end = start.checked_add(3600)?;
    let first = teloxide::types::Timestamp::new(start, 0).ok()?;
    let next = teloxide::types::Timestamp::new(end, 0).ok()?;
    let last = teloxide::types::Timestamp::new(end.checked_sub(1)?, 999_999_999).ok()?;
    if zone
        .zone()
        .following(first)
        .next()
        .is_some_and(|transition| transition.timestamp() < next)
    {
        return None;
    }
    let first_day = editorial_day_from_instant(zone, first).ok()?;
    (editorial_day_from_instant(zone, last).ok()? == first_day).then_some(first_day)
}

/// Shared canonical archived event semantics for both the scan and incremental
/// projection. Duplicates in the new array count independently; the old array
/// is a membership set. Unknown/extra fields remain errors, never approximated.
pub(crate) fn reaction_event_additions(old: &str, new: &str) -> anyhow::Result<i64> {
    let old = verified_reactions(old)?.into_iter().collect::<HashSet<_>>();
    let added = verified_reactions(new)?
        .into_iter()
        .filter(|value| !old.contains(value))
        .count();
    Ok(i64::try_from(added)?)
}

/// Same event observations, grouped by the PG visible glyph (custom/paid
/// both have no glyph) for chat reports. Duplicates are retained.
pub(super) fn reaction_event_emoji_additions(old: &str, new: &str) -> anyhow::Result<Vec<String>> {
    let old = verified_reactions(old)?.into_iter().collect::<HashSet<_>>();
    Ok(verified_reactions(new)?
        .into_iter()
        .filter(|value| !old.contains(value))
        .map(|value| value.emoji().unwrap_or_default().to_owned())
        .collect())
}

/// Historical Desktop export identity is deliberately not an alias of the
/// Bot API custom emoji variant: PG JSONB compares the actual field names.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) enum ArchivedReactionIdentity {
    BotApi(teloxide::types::ReactionType),
    DesktopDocument(String),
}
impl ArchivedReactionIdentity {
    pub(super) fn emoji(&self) -> Option<&str> {
        match self {
            Self::BotApi(reaction) => reaction.emoji().map(String::as_str),
            Self::DesktopDocument(_) => None,
        }
    }
}

pub(super) fn verified_reactions(raw: &str) -> anyhow::Result<Vec<ArchivedReactionIdentity>> {
    let values: Vec<serde_json::Value> =
        serde_json::from_str(raw).context("invalid archived reaction array")?;
    values
        .into_iter()
        .map(|value| {
            if let Some(fields) = value.as_object()
                && fields.len() == 2
                && fields.get("type").and_then(|v| v.as_str()) == Some("custom_emoji")
                && let Some(id) = fields.get("document_id").and_then(|v| v.as_str())
            {
                return Ok(ArchivedReactionIdentity::DesktopDocument(id.to_owned()));
            }
            let reaction: teloxide::types::ReactionType = serde_json::from_value(value.clone())
                .context("unsupported archived reaction type")?;
            // Exact round-trip refuses unknown/extra fields; both approved
            // shapes are string-only and preserve PostgreSQL JSONB equality.
            ensure!(
                serde_json::to_value(&reaction)? == value,
                "unsupported noncanonical archived reaction identity"
            );
            Ok(ArchivedReactionIdentity::BotApi(reaction))
        })
        .collect()
}

#[test]
fn archived_desktop_reaction_identity_stays_distinct_from_bot_api() {
    let legacy = r#"[{"type":"custom_emoji","document_id":"123"}]"#;
    let canonical = r#"[{"type":"custom_emoji","custom_emoji_id":"123"}]"#;
    let mixed = r#"[{"document_id":"123","type":"custom_emoji"},{"custom_emoji_id":"123","type":"custom_emoji"},{"type":"custom_emoji","custom_emoji_id":"123"}]"#;
    assert_eq!(reaction_event_additions(legacy, mixed).unwrap(), 2);
    assert_eq!(reaction_event_additions(canonical, mixed).unwrap(), 1);
    assert_eq!(reaction_event_additions(legacy, legacy).unwrap(), 0);
    assert_eq!(reaction_event_additions(legacy, canonical).unwrap(), 1);
    assert_eq!(reaction_event_additions(canonical, legacy).unwrap(), 1);
    assert_eq!(verified_reactions(legacy).unwrap()[0].emoji(), None);
    for invalid in [
        r#"[{"type":"custom_emoji","document_id":123}]"#,
        r#"[{"type":"custom_emoji","document_id":"123","custom_emoji_id":"123"}]"#,
        r#"[{"type":"future"}]"#,
    ] {
        assert!(reaction_event_additions("[]", invalid).is_err());
        assert!(reaction_event_additions(invalid, "[]").is_err());
    }
}

pub(crate) fn boolean(row: &Row, column: usize) -> anyhow::Result<bool> {
    match row.get::<i64>(column)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => anyhow::bail!("invalid audited statistics Boolean"),
    }
}
pub(super) fn checked(a: i64, b: i64) -> anyhow::Result<i64> {
    a.checked_add(b).context("ranking aggregate overflow")
}

fn order(a: &TopMessage, b: &TopMessage, ascending: bool) -> Ordering {
    let fields = a
        .messages
        .cmp(&b.messages)
        .then_with(|| a.reactions_received.cmp(&b.reactions_received));
    (if ascending { fields } else { fields.reverse() }).then_with(|| a.user_id.cmp(&b.user_id))
}
fn retain_ranked(best: &mut Vec<TopMessage>, row: TopMessage, limit: usize, ascending: bool) {
    retain_top(best, row, limit, |a, b| order(a, b, ascending));
}
fn word_order(a: &TopWordUserRow, b: &TopWordUserRow) -> Ordering {
    b.occurrences
        .cmp(&a.occurrences)
        .then_with(|| a.user_id.cmp(&b.user_id))
}
fn retain_top<T>(best: &mut Vec<T>, row: T, limit: usize, order: impl Fn(&T, &T) -> Ordering) {
    let index = best
        .binary_search_by(|selected| order(selected, &row))
        .unwrap_or_else(|index| index);
    if index < limit {
        best.insert(index, row);
        if best.len() > limit {
            best.pop();
        }
    }
}
fn needs_raw_display_name(first_name: &Option<String>) -> bool {
    first_name
        .as_deref()
        .is_none_or(|v| v.is_empty() || v == "пользователь")
}

/// The selected IDs and exact chat are already established by the ranking.
/// No extra rows or changed name/UTC/tie rules. The query need not sort the
/// whole matching population: a separate RawNameFold tracks each actor.
async fn fill_rank_display_names(
    conn: &Connection,
    chat: i64,
    rows: &mut [TopMessage],
) -> anyhow::Result<()> {
    let mut positions = BTreeMap::<i64, Vec<usize>>::new();
    for (index, row) in rows.iter().enumerate() {
        if needs_raw_display_name(&row.first_name) {
            positions.entry(row.user_id).or_default().push(index);
        }
    }
    let ids: Vec<_> = positions.keys().copied().collect();
    for chunk in ids.chunks(RAW_DISPLAY_NAME_BATCH) {
        let values = std::iter::repeat_n("?", chunk.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT user_id,created_at,raw_json FROM telegram_messages WHERE chat_id=? AND user_id IN ({values})"
        );
        let args = std::iter::once(chat)
            .chain(chunk.iter().copied())
            .collect::<Vec<_>>();
        let mut folds: BTreeMap<_, _> = chunk
            .iter()
            .map(|&id| (id, RawNameFold::default()))
            .collect();
        let mut source = conn.query(&sql, turso::params_from_iter(args)).await?;
        while let Some(row) = source.next().await? {
            let id = row.get::<i64>(0)?;
            folds
                .get_mut(&id)
                .context("unexpected actor in batched raw-name fallback")?
                .push(&row, 1, 2)?;
        }
        drop(source);
        for (id, fold) in folds {
            let name = fold
                .finish()?
                .unwrap_or_else(|| "скрытый пользователь".into());
            for &index in positions
                .get(&id)
                .context("missing batched actor positions")?
            {
                rows[index].first_name = Some(name.clone());
            }
        }
    }
    Ok(())
}

async fn fill_display_name(
    conn: &Connection,
    chat: i64,
    user: i64,
    first_name: &mut Option<String>,
) -> anyhow::Result<()> {
    fill_display_name_using(conn, chat, user, first_name, RAW_DISPLAY_NAME_SQL).await
}
async fn fill_display_name_using(
    conn: &Connection,
    chat: i64,
    user: i64,
    first_name: &mut Option<String>,
    sql: &str,
) -> anyhow::Result<()> {
    if needs_raw_display_name(first_name) {
        *first_name = Some(
            raw_display_name_using(conn, chat, user, sql)
                .await?
                .unwrap_or_else(|| "скрытый пользователь".into()),
        );
    }
    Ok(())
}

#[cfg(test)]
async fn raw_display_name(
    conn: &Connection,
    chat: i64,
    user: i64,
) -> anyhow::Result<Option<String>> {
    raw_display_name_using(conn, chat, user, RAW_DISPLAY_NAME_SQL).await
}
async fn raw_display_name_using(
    conn: &Connection,
    chat: i64,
    user: i64,
    sql: &str,
) -> anyhow::Result<Option<String>> {
    let mut rows = conn.query(sql, (chat, user)).await?;
    let mut fold = RawNameFold::default();
    while let Some(row) = rows.next().await? {
        fold.push(&row, 0, 1)?;
    }
    fold.finish()
}
#[derive(PartialEq, Eq)]
enum RawNameLabel {
    Safe(String),
    Unsupported,
}
#[derive(Default)]
struct RawNameFold {
    latest: Option<(DateTime<Utc>, RawNameLabel, bool)>,
}
impl RawNameFold {
    fn push(&mut self, row: &Row, stamp_col: usize, raw_col: usize) -> anyhow::Result<()> {
        let raw: Option<String> = row.get(raw_col)?;
        let Some(raw) = raw else {
            return Ok(());
        };
        let value: serde_json::Value =
            serde_json::from_str(&raw).context("invalid audited statistics author metadata")?;
        // PG #>> / ->> can stringify arbitrary objects. Never copy such
        // objects into a visible fallback label; reject if this is the latest
        // selected fallback. Older irrelevant malformed labels do not matter.
        let name = match value.pointer("/from/first_name") {
            Some(serde_json::Value::String(s)) if !s.is_empty() => {
                Some(RawNameLabel::Safe(s.clone()))
            }
            Some(serde_json::Value::Null) | None | Some(serde_json::Value::String(_)) => {
                match value.get("from") {
                    Some(serde_json::Value::String(s)) if !s.is_empty() => {
                        Some(RawNameLabel::Safe(s.clone()))
                    }
                    Some(serde_json::Value::Null) | None | Some(serde_json::Value::String(_)) => {
                        None
                    }
                    _ => Some(RawNameLabel::Unsupported),
                }
            }
            _ => Some(RawNameLabel::Unsupported),
        };
        let Some(name) = name else {
            return Ok(());
        };
        let stamp = timestamp(&row.get::<String>(stamp_col)?)?;
        match &mut self.latest {
            Some((old, _, _)) if *old > stamp => {}
            Some((old, old_name, ambiguous)) if *old == stamp => *ambiguous |= *old_name != name,
            _ => self.latest = Some((stamp, name, false)),
        }
        Ok(())
    }
    fn finish(self) -> anyhow::Result<Option<String>> {
        match self.latest {
            None => Ok(None),
            Some((_, _, true)) => anyhow::bail!("ambiguous PG raw statistics author fallback tie"),
            Some((_, RawNameLabel::Safe(name), false)) => Ok(Some(name)),
            Some((_, RawNameLabel::Unsupported, false)) => {
                anyhow::bail!("unsupported non-string raw statistics author fallback")
            }
        }
    }
}

#[cfg(all(test, feature = "search-turso"))]
#[path = "turso_dense_fixture.rs"]
pub(in crate::features) mod dense_fixture;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::stats::{
        render_html, render_rich, repo, service::ranked_message_report, strings::StatsStrings,
        types::RankingLookback,
    };

    fn missing_rank_row(user_id: i64, name: Option<&str>) -> TopMessage {
        TopMessage {
            user_id,
            username: None,
            first_name: name.map(str::to_owned),
            last_name: None,
            is_bot: false,
            status: "unknown".into(),
            is_admin: false,
            is_present: false,
            messages: 0,
            replies: 0,
            media: 0,
            voices: 0,
            links: 0,
            reactions_received: 0,
        }
    }

    #[tokio::test]
    async fn native_rank_raw_name_batch_matches_scalar_oracle() -> anyhow::Result<()> {
        let db = Builder::new_local(":memory:").build().await?;
        let c = db.connect()?;
        // No actor index: all names are checked against the former scalar query.
        c.execute_batch(r#"
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,created_at TEXT,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            WITH RECURSIVE seq(i) AS (VALUES(1000) UNION ALL SELECT i+1 FROM seq WHERE i<1256)
            INSERT INTO telegram_messages SELECT -42,i,i,'2026-01-01T00:00:00Z',json_object('from','Batch'||i) FROM seq;
            INSERT INTO telegram_messages VALUES
              (-42,20001,2001,'2026-01-01T05:00:00+05:00','{"from":"OffsetOldUtc"}'),
              (-42,20002,2001,'2026-01-01T01:00:00+00:00','{"from":"OffsetLatest"}'),
              (-42,20003,2001,'2026-01-01T04:30:00+05:00','{"from":"OffsetEarlier"}'),
              (-43,20004,2001,'2026-01-02T00:00:00Z','{malformed-cross-chat'),
              (-42,20005,2002,'2026-01-02T03:00:00+03:00','{"from":"Same"}'),
              (-42,20006,2002,'2026-01-02T00:00:00Z','{"from":"Same"}'),
              (-42,20007,2003,'2026-01-01T00:00:00Z','{"from":{"nested":1}}'),
              (-42,20008,2003,'2026-01-02T00:00:00Z','{"from":"SafeLatest"}'),
              (-42,20009,2004,'2026-01-01T00:00:00Z',NULL),
              (-42,20010,2004,'2026-01-02T00:00:00Z','{}'),
              (-42,20011,2004,'2026-01-03T00:00:00Z','{"from":null}'),
              (-42,20012,2004,'2026-01-04T00:00:00Z','{"from":""}'),
              (-42,20015,2006,'2026-01-09T00:00:00Z','{malformed-usable-profile'),
              (-42,20016,2007,'2026-01-01T00:00:00Z','{"from":"SentinelFallback"}'),
              (-42,20017,2008,'2026-01-01T00:00:00Z','{"from":{"first_name":"EmptyFallback"}}'),
              (-42,20018,2999,'2026-01-10T00:00:00Z','{malformed-unselected'),
              (-42,20019,3001,'2026-01-03T00:00:00Z','{"from":"TieA"}'),
              (-42,20020,3001,'2026-01-03T02:00:00+02:00','{"from":"TieB"}'),
              (-42,20021,3002,'2026-01-01T00:00:00Z','{not-json'),
              (-42,20022,3003,'2026-01-01T00:00:00Z','{"from":"OldSafe"}'),
              (-42,20023,3003,'2026-01-02T00:00:00Z','{"from":{"nested":1}}'),
              (-42,20024,3004,'not-a-timestamp','{"from":"Named"}'),
              (-42,20025,3005,'2026-01-01T00:00:00Z','{broken'),
              (-42,20026,3005,'2026-01-02T00:00:00Z','{"from":"SafeLatest"}');
        "#).await?;
        let mut selected: Vec<_> = (1000..=1256)
            .rev()
            .map(|id| missing_rank_row(id, None))
            .collect();
        selected.extend([
            missing_rank_row(2001, None),
            missing_rank_row(2002, None),
            missing_rank_row(2003, None),
            missing_rank_row(2004, None),
            missing_rank_row(2005, None),
            missing_rank_row(2006, Some("ProfileName")),
            missing_rank_row(2007, Some("пользователь")),
            missing_rank_row(2008, Some("")),
            missing_rank_row(2001, Some("ProfileOverride")),
            missing_rank_row(2001, None),
        ]);
        let mut scalar = selected.clone();
        for row in &mut scalar {
            fill_display_name(&c, -42, row.user_id, &mut row.first_name).await?;
        }
        for limit in [0, 1, 255, 256, 257, selected.len()] {
            let mut batched = selected[..limit].to_vec();
            fill_rank_display_names(&c, -42, &mut batched).await?;
            assert_eq!(batched, scalar[..limit], "limit={limit}");
        }
        let name = |id| {
            scalar
                .iter()
                .find(|r| r.user_id == id)
                .unwrap()
                .first_name
                .as_deref()
        };
        assert_eq!(name(2001), Some("OffsetLatest"));
        assert_eq!(name(2002), Some("Same"));
        assert_eq!(name(2003), Some("SafeLatest"));
        assert_eq!(name(2004), Some("скрытый пользователь"));
        assert_eq!(name(2005), Some("скрытый пользователь"));
        assert_eq!(name(2006), Some("ProfileName"));
        assert_eq!(name(2007), Some("SentinelFallback"));
        assert_eq!(name(2008), Some("EmptyFallback"));
        for id in 3001..=3005 {
            assert!(raw_display_name(&c, -42, id).await.is_err());
            let mut batch = vec![missing_rank_row(1000, None), missing_rank_row(id, None)];
            assert!(
                fill_rank_display_names(&c, -42, &mut batch).await.is_err(),
                "actor {id}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "synthetic no-index benchmark; no speed assertion"]
    async fn native_rank_raw_name_batch_benchmark_no_index() -> anyhow::Result<()> {
        let db = Builder::new_local(":memory:").build().await?;
        let c = db.connect()?;
        c.execute_batch(r#"
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,created_at TEXT,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<200000)
            INSERT INTO telegram_messages SELECT -42,i,1+(i%512),'2026-01-01T00:00:00Z',json_object('from','Bench'||(1+(i%512))) FROM seq;
        "#).await?;
        let template: Vec<_> = (1..=20).map(|id| missing_rank_row(id, None)).collect();
        // Alternate ordering across repetitions, so neither variant is always warm.
        let mut timings = Vec::new();
        for batch_first in [false, true, false] {
            let mut scalar = template.clone();
            let mut batch = template.clone();
            let (mut reference, mut candidate) =
                (std::time::Duration::ZERO, std::time::Duration::ZERO);
            for batched in [batch_first, !batch_first] {
                let start = std::time::Instant::now();
                if batched {
                    fill_rank_display_names(&c, -42, &mut batch).await?;
                    candidate = start.elapsed();
                } else {
                    for row in &mut scalar {
                        fill_display_name(&c, -42, row.user_id, &mut row.first_name).await?;
                    }
                    reference = start.elapsed();
                }
            }
            assert_eq!(scalar, batch);
            timings.push((reference, candidate));
        }
        eprintln!(
            "rank raw-name synthetic archive rows=200000, K=20, same output, (scalar,batch)={timings:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn native_topword_batched_metadata_matches_reference_and_validates_losers()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("topword-batch-fixture.db");
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
          CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER);
          CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,PRIMARY KEY(chat_id,telegram_user_id));
          CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,text TEXT,created_at TEXT,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
          CREATE INDEX telegram_message_chat_user ON telegram_messages(chat_id,user_id);
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<641)
          INSERT INTO telegram_user_profiles SELECT i,'user'||i,'Fixture'||i,NULL,(i%17=0) FROM seq WHERE i%23!=0;
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<641)
          INSERT INTO telegram_chat_member_snapshots SELECT -42,i,'member',(i%101=0),(i%19!=0) FROM seq WHERE i%29!=0;
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<6400)
          INSERT INTO telegram_messages SELECT CASE WHEN i%11=0 THEN -43 ELSE -42 END,
            i,1+(i%641),CASE WHEN i%13=0 THEN -99 ELSE NULL END,
            CASE WHEN i%997=0 THEN 'rare marker alpha beta alpha beta' WHEN i%3=0 THEN 'alpha beta alpha beta' ELSE 'other sentence' END,
            '2026-01-01 01:00:00+00:00',NULL FROM seq;
          INSERT INTO telegram_chat_member_snapshots VALUES(-43,1,'member',2,1);
        "#).await?;
        let profile = crate::features::lexical_profile::fixture_profile();
        conn.execute("BEGIN", ()).await?;
        let mut matched = Vec::new();
        for term in ["alpha beta", "rare marker", "absent sentinel"] {
            let needle = Needle::from_command_word(term, profile)?;
            let count = |text: &str| needle.occurrences(text);
            for limit in [0, 1, 20, 255, 256, 257, usize::MAX] {
                let old = top_word_users_scan_reference(&conn, -42, limit, &count).await?;
                let new = top_word_users_scan(&conn, -42, limit, &count).await?;
                assert_eq!(old, new, "limit={limit} term={term}");
                if term == "alpha beta" && limit == usize::MAX {
                    assert!(
                        new.len() > 512,
                        "fixture exercises several metadata batches"
                    );
                    matched = new;
                }
            }
        }
        for query in [
            anatase_engine_api::WordQuery::Mask("alp* bet*"),
            anatase_engine_api::WordQuery::Regex("alph[a] beta"),
        ] {
            let pattern =
                super::super::word_pattern::WordPattern::compile_with_lower(&query, &|text| {
                    profile.lower(text)
                })?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let count =
                |text: &str| pattern.count_message(&message_fragments(text, profile), deadline);
            assert_eq!(
                top_word_users_scan_reference(&conn, -42, 20, &count).await?,
                top_word_users_template_current(&conn, -42, &query, 20, profile, deadline).await?
            );
        }
        conn.execute("ROLLBACK", ()).await?;
        // Corrupt a matching loser that cannot enter the top-one ranking.
        // Old and new must both reject rather than validating only winners.
        let loser = matched
            .iter()
            .rev()
            .find(|r| r.status == "member" && r.user_id != matched[0].user_id)
            .context("fixture matching loser")?
            .user_id;
        conn.execute("UPDATE telegram_chat_member_snapshots SET is_admin=2 WHERE chat_id=-42 AND telegram_user_id=?1",(loser,)).await?;
        conn.execute("BEGIN", ()).await?;
        let needle = Needle::from_command_word("alpha beta", profile)?;
        let count = |text: &str| needle.occurrences(text);
        assert!(
            top_word_users_scan_reference(&conn, -42, 1, &count)
                .await
                .is_err()
        );
        assert!(top_word_users_scan(&conn, -42, 1, &count).await.is_err());
        let absent = Needle::from_command_word("absent sentinel", profile)?;
        let count = |text: &str| absent.occurrences(text);
        assert_eq!(
            top_word_users_scan_reference(&conn, -42, 20, &count).await?,
            top_word_users_scan(&conn, -42, 20, &count).await?
        );
        conn.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "local synthetic timing probe; exact result differential"]
    async fn native_topword_lean_scan_shape_benchmark() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("topword-lean-probe.db");
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
          CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER);
          CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,PRIMARY KEY(chat_id,telegram_user_id));
          CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,text TEXT,created_at TEXT,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
          CREATE INDEX telegram_message_chat_user ON telegram_messages(chat_id,user_id);
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<2000)
          INSERT INTO telegram_user_profiles SELECT i,'user'||i,'Fixture'||i,NULL,(i%17=0) FROM seq WHERE i%23!=0;
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<2000)
          INSERT INTO telegram_chat_member_snapshots SELECT -42,i,'member',(i%101=0),(i%19!=0) FROM seq WHERE i%29!=0;
          WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<120000)
          INSERT INTO telegram_messages SELECT CASE WHEN i%11=0 THEN -43 ELSE -42 END,
            i,1+(i%2000),CASE WHEN i%13=0 THEN -99 ELSE NULL END,
            CASE WHEN i%997=0 THEN 'rare marker alpha beta alpha beta' WHEN i%3=0 THEN 'alpha beta alpha beta' ELSE 'other sentence' END,
            '2026-01-01 01:00:00+00:00',NULL FROM seq;
        "#).await?;
        conn.execute("BEGIN", ()).await?;
        let profile = crate::features::lexical_profile::fixture_profile();
        for term in ["alpha beta", "rare marker", "absent sentinel"] {
            let needle = Needle::from_command_word(term, profile)?;
            let count = |text: &str| needle.occurrences(text);
            let mut regular = Vec::new();
            let mut lean = Vec::new();
            for trial in 0..3 {
                let (old, new) = if trial % 2 == 0 {
                    let started = std::time::Instant::now();
                    let old = top_word_users_scan_reference(&conn, -42, 20, &count).await?;
                    regular.push(started.elapsed().as_millis());
                    let started = std::time::Instant::now();
                    let new = top_word_users_scan(&conn, -42, 20, &count).await?;
                    lean.push(started.elapsed().as_millis());
                    (old, new)
                } else {
                    let started = std::time::Instant::now();
                    let new = top_word_users_scan(&conn, -42, 20, &count).await?;
                    lean.push(started.elapsed().as_millis());
                    let started = std::time::Instant::now();
                    let old = top_word_users_scan_reference(&conn, -42, 20, &count).await?;
                    regular.push(started.elapsed().as_millis());
                    (old, new)
                };
                assert_eq!(old, new, "exact result mismatch for {term}");
            }
            regular.sort_unstable();
            lean.sort_unstable();
            eprintln!("TOPWORD_LEAN term={term:?} original_ms={regular:?} lean_ms={lean:?}");
        }
        conn.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    #[test]
    fn explicit_stable_utf8_personal_words_preserve_exact_counts_and_cutoff() {
        let expected = vec![
            ("word".into(), 2),
            ("café".into(), 1),
            ("éclair".into(), 1),
            ("ежик".into(), 1),
            ("ёжик".into(), 1),
            ("١٢٣".into(), 1),
            ("東京語".into(), 1),
        ];
        for reverse in [false, true] {
            let mut rows = expected.clone();
            if reverse {
                rows.reverse()
            }
            let map = PersonalWordCounts(rows.into_iter().collect());
            for k in 0..=expected.len() + 2 {
                assert_eq!(map.stable_utf8_rank(k), expected[..k.min(expected.len())]);
            }
            // Tie at the cutoff (K=2), and also internal ties (K=7),
            // still require an explicit policy; locale diagnostic unchanged.
            assert!(map.diagnostic_binary_rank(2).tie_order_unverified);
            assert!(map.diagnostic_binary_rank(7).tie_order_unverified);
        }
        assert_eq!(
            super::super::types::PersonalWordOrder::SourceLocale.pg_word_expression(),
            "word"
        );
        assert_eq!(
            super::super::types::PersonalWordOrder::StableUtf8V1.pg_word_expression(),
            "word COLLATE \"C\""
        );
    }

    #[test]
    fn bounded_ranker_matches_independent_full_sort_for_ties_and_permutations() {
        // Independent reference: materialize every author and sort by a
        // numeric tuple; exercise many ties, input orders and caller limits.
        for seed in 0..32_u64 {
            let rows = (0..257_i64)
                .map(|id| {
                    let a = (id as u64)
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(seed * 17);
                    TopMessage {
                        user_id: id,
                        username: None,
                        first_name: None,
                        last_name: None,
                        is_bot: false,
                        status: "unknown".into(),
                        is_admin: false,
                        is_present: false,
                        messages: (a % 9) as i64,
                        replies: 0,
                        links: 0,
                        media: 0,
                        voices: 0,
                        reactions_received: ((a >> 17) % 11) as i64,
                    }
                })
                .collect::<Vec<_>>();
            // 257 is prime, so each non-zero stride is a permutation.
            let stride = seed as usize + 1;
            for ascending in [false, true] {
                for limit in [0, 1, 7, 20, 256, 257, 300] {
                    let mut actual = vec![];
                    for i in 0..257 {
                        retain_ranked(
                            &mut actual,
                            rows[(i * stride) % 257].clone(),
                            limit,
                            ascending,
                        );
                    }
                    let mut expected = rows.clone();
                    if ascending {
                        expected.sort_by_key(|r| (r.messages, r.reactions_received, r.user_id));
                    } else {
                        expected.sort_by_key(|r| (-r.messages, -r.reactions_received, r.user_id));
                    }
                    expected.truncate(limit);
                    assert_eq!(
                        actual, expected,
                        "seed {seed}, ascending={ascending}, limit={limit}"
                    );
                }
            }
        }
        assert!(checked(i64::MAX, 1).is_err());
    }

    #[test]
    fn editorial_moscow_and_reaction_fact_contracts() -> anyhow::Result<()> {
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
        for (stamp, expected) in [
            ("2026-03-10T01:59:59.999999Z", "2026-03-09"),
            ("2026-03-10T02:00:00Z", "2026-03-10"),
            ("2013-01-01T00:59:59Z", "2012-12-31"),
            ("2013-01-01T01:00:00Z", "2013-01-01"),
        ] {
            assert_eq!(
                editorial_day(&zone, timestamp(stamp)?)?.to_string(),
                expected
            );
        }
        assert_eq!(verified_reactions(r#"[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"123"},{"type":"paid"}]"#)?.len(),3);
        assert!(
            verified_reactions(r#"[{"type":"emoji","emoji":"👍","unexpected":true}]"#).is_err()
        );
        assert!(verified_reactions(r#"[{"type":"unsupported"}]"#).is_err());
        Ok(())
    }

    #[test]
    fn native_activity_direct_timestamp_and_hour_cache_match_legacy() -> anyhow::Result<()> {
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
        let mut cache = EditorialHourCache::default();
        for input in [
            "0000-01-01T00:00:00Z",
            "0001-01-01T00:00:00+00:00",
            "1910-01-01 02:29:00+00:00",
            "1910-01-01 02:29:59.999999999+00:00",
            "1919-07-01 00:00:00+00:00",
            "1969-12-31 23:59:58.999999999+00:00",
            "1969-12-31 23:59:59.000000001+00:00",
            "1970-01-01 00:00:00+00:00",
            "2013-01-01T00:59:59.999999999Z",
            "2013-01-01T01:00:00Z",
            "2014-10-25 21:59:59.999999999+00:00",
            "2014-10-25 22:00:00+00:00",
            "2014-10-25 22:00:00.001+00:00",
            "2014-10-25 23:00:00+00:00",
            "2016-12-31 23:59:60+00:00",
            "2024-02-29 01:59:59.999999999+00:00",
            "2024-02-29 02:00:00.000000001+00:00",
            "2024-02-29 05:00:00+03:00",
            "2024-02-29 02:00:00.100000+00:00",
            "9999-12-31 23:59:59.999999999+00:00",
            "2024-02-30 00:00:00+00:00",
            "2024-02-29 02:60:00+00:00",
            "2024-02-29 02:00:00.abc+00:00",
            "2024-02-29T02:00:00Z ",
            " 2024-02-29T02:00:00Z",
            "2024-02-29 02:00:00+00:00\0extra",
        ] {
            let old = timestamp(input);
            let actual = activity_timestamp(input);
            assert_eq!(old.as_ref().ok(), actual.as_ref().ok(), "{input}");
            if let Ok(stamp) = old {
                let old = editorial_day(&zone, stamp);
                assert_eq!(
                    editorial_day_direct(&zone, stamp).ok(),
                    old.as_ref().ok().copied(),
                    "{input}"
                );
                assert_eq!(cache.day(&zone, stamp).ok(), old.ok(), "{input}");
            }
        }
        // 20k deterministic samples across 1800..2100 (legacy Moscow
        // offsets, forward/backward DST and pre-epoch fractions), plus
        // repeated clustered hours and cap-exceeded direct fallback.
        let mut random = 1u64;
        for i in 0..20_000u64 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let seconds = -5_364_662_400 + (random % 9_467_107_200) as i64;
            let seconds = if i % 3 == 0 {
                1_767_225_500 + (i % 120) as i64 * 60
            } else {
                seconds
            };
            let stamp = DateTime::from_timestamp(seconds, (random % 1_000_000_000) as u32).unwrap();
            let expected = editorial_day(&zone, stamp)?;
            assert_eq!(editorial_day_direct(&zone, stamp)?, expected);
            assert_eq!(cache.day(&zone, stamp)?, expected);
        }
        assert_eq!(cache.hours.len(), 4096);
        Ok(())
    }

    #[tokio::test]
    async fn native_activity_sparse_reaction_sum_matches_old_and_falls_back() -> anyhow::Result<()>
    {
        let tmp = tempfile::tempdir()?;
        let db = Builder::new_local(tmp.path().join("activity-reactions.db").to_str().unwrap())
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,is_bot INTEGER);
            CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_message_reactions(chat_id INTEGER,user_id INTEGER,old_reactions TEXT,new_reactions TEXT);
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,created_at TEXT,reply_to_message_id INTEGER,has_links INTEGER,has_photo INTEGER,has_video INTEGER,has_document INTEGER,has_audio INTEGER,has_voice INTEGER,has_sticker INTEGER,has_animation INTEGER,PRIMARY KEY(chat_id,message_id));
            INSERT INTO telegram_user_profiles VALUES(10,0),(20,1);
            INSERT INTO telegram_message_reactions VALUES(-42,10,'[]','[{"type":"emoji","emoji":"👍"},{"type":"emoji","emoji":"👍"}]'),(-43,10,'[]','[{"type":"paid"}]');
            INSERT INTO telegram_message_reaction_counts VALUES(-42,9999,1000),(-43,1,1000);
        "#).await?;
        let insert = "INSERT INTO telegram_messages VALUES(-42,?1,?2,?3,'2026-03-10 02:00:00+00:00',NULL,0,0,0,0,0,0,0,0)";
        for i in 1..=128i64 {
            conn.execute(
                insert,
                turso::params![
                    i,
                    if i % 3 == 0 { 20 } else { 10 },
                    if i % 5 == 0 { Some(-99i64) } else { None }
                ],
            )
            .await?;
        }
        let mut plan = conn
            .query(
                &format!("EXPLAIN QUERY PLAN {ACTIVITY_REACTION_SUM}"),
                (-42i64, 10i64, TELEGRAM_SERVICE_USER_ID),
            )
            .await?;
        let mut details = Vec::new();
        while let Some(row) = plan.next().await? {
            details.push(row.get::<String>(3)?);
        }
        drop(plan);
        eprintln!("reaction snapshot driven plan: {details:?}");
        assert!(
            details
                .iter()
                .any(|d| d.contains("SEARCH") && d.contains("m") && d.contains("message_id")),
            "archive must be looked up by scoped message key"
        );
        for dense in [false, true] {
            for i in 1..=128i64 {
                if dense || i % 11 == 0 {
                    conn.execute("INSERT INTO telegram_message_reaction_counts VALUES(-42,?1,?2) ON CONFLICT(chat_id,message_id) DO UPDATE SET total_count=excluded.total_count",(i,i%4)).await?;
                }
            }
            let old = user_activity_current(&conn, -42, 10, false).await?;
            assert_eq!(
                activity_received_from_snapshots(&conn, -42, 10).await?,
                Some(old.activity.reactions_received)
            );
            let mut messages = old.activity;
            messages.reactions_received = 0;
            assert_eq!(
                user_activity_from_day_totals(&conn, -42, 10, messages, old.extras.active_days)
                    .await?,
                old
            );
            assert_eq!(
                activity_received_from_snapshots(&conn, -42, 20).await?,
                Some(0)
            );
            assert_eq!(
                activity_received_from_snapshots(&conn, -42, TELEGRAM_SERVICE_USER_ID).await?,
                Some(0)
            );
        }
        // Negative historical counts retain the exact old fold; malformed
        // scalar and signed overflow must not become a successful result.
        conn.execute("UPDATE telegram_message_reaction_counts SET total_count=-1 WHERE chat_id=-42 AND message_id=1",()).await?;
        assert!(
            activity_received_from_snapshots(&conn, -42, 10)
                .await?
                .is_none()
        );
        let old = user_activity_current(&conn, -42, 10, false).await?;
        let mut messages = old.activity;
        messages.reactions_received = 0;
        assert_eq!(
            user_activity_from_day_totals(&conn, -42, 10, messages, old.extras.active_days).await?,
            old
        );
        conn.execute("UPDATE telegram_message_reaction_counts SET total_count=1.5 WHERE chat_id=-42 AND message_id=1",()).await?;
        assert!(user_activity_current(&conn, -42, 10, false).await.is_err());
        assert!(
            user_activity_from_day_totals(&conn, -42, 10, messages, old.extras.active_days)
                .await
                .is_err()
        );
        conn.execute("UPDATE telegram_message_reaction_counts SET total_count=?1 WHERE chat_id=-42 AND message_id=1",(i64::MAX,)).await?;
        assert!(user_activity_current(&conn, -42, 10, false).await.is_err());
        assert!(
            user_activity_from_day_totals(&conn, -42, 10, messages, old.extras.active_days)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn native_v5_rank_projection_exact_counts_refresh_and_fallback() -> anyhow::Result<()> {
        use chrono::Datelike;
        let db = Builder::new_local(":memory:").build().await?;
        let c = db.connect()?;
        c.execute_batch(r#"
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER);
            CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,PRIMARY KEY(chat_id,telegram_user_id));
            CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,created_at TEXT,reply_to_message_id INTEGER,has_links INTEGER,has_photo INTEGER,has_video INTEGER,has_document INTEGER,has_audio INTEGER,has_voice INTEGER,has_sticker INTEGER,has_animation INTEGER,raw_json TEXT,deleted_by_bot_at TEXT,spam_marked_at TEXT,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE native_personal_activity_days(chat_id INTEGER,user_id INTEGER,editorial_day INTEGER,messages INTEGER,replies INTEGER,links INTEGER,media INTEGER,voices INTEGER,PRIMARY KEY(chat_id,user_id,editorial_day));
            CREATE TABLE native_personal_reaction_totals(chat_id INTEGER,user_id INTEGER,received TEXT,given TEXT,bad_received INTEGER,bad_given INTEGER,PRIMARY KEY(chat_id,user_id));
            INSERT INTO telegram_user_profiles VALUES(10,'alice','Alice',NULL,0),(20,NULL,'пользователь',NULL,0),(30,NULL,'Bot',NULL,1),(40,NULL,'Channel',NULL,0);
            INSERT INTO telegram_chat_member_snapshots VALUES(-42,10,'administrator',1,1),(-42,20,'left',0,0);
            INSERT INTO telegram_messages VALUES
            (-42,1,10,NULL,'2026-03-10T02:00:00Z',NULL,0,0,0,0,0,0,0,0,'{}',NULL,NULL),
            (-42,2,10,NULL,'2026-03-11T02:00:00Z',1,1,1,0,0,0,1,0,0,'{}','deleted','spam'),
            (-42,3,20,NULL,'2026-03-10T02:00:00Z',NULL,0,0,0,0,0,0,0,0,'{"from":"EarlierBob"}',NULL,NULL),
            (-42,4,20,NULL,'2026-03-10T03:00:00Z',3,0,0,1,0,0,0,0,0,'{"from":"Bob"}',NULL,NULL),
            (-42,5,30,NULL,'2026-03-10T03:00:00Z',NULL,0,0,0,0,0,0,0,0,'{}',NULL,NULL),
            (-42,6,40,-99,'2026-03-10T03:00:00Z',NULL,0,0,0,0,0,0,0,0,'{}',NULL,NULL),
            (-42,7,777000,NULL,'2026-03-10T03:00:00Z',NULL,0,0,0,0,0,0,0,0,'{}',NULL,NULL),
            (-42,8,NULL,NULL,'2026-03-10T03:00:00Z',NULL,0,0,0,0,0,0,0,0,'{}',NULL,NULL),
            (-43,1,20,NULL,'2026-03-10T03:00:00Z',NULL,0,0,0,0,0,0,0,0,'{"from":"Other"}',NULL,NULL);
            INSERT INTO telegram_message_reaction_counts VALUES(-42,2,7),(-42,4,7),(-42,5,99),(-42,6,100),(-42,7,100),(-42,999,100),(-43,1,999);
            INSERT INTO native_personal_reaction_totals VALUES(-42,10,'7','0',0,0),(-42,20,'7','0',0,1),(-42,30,'99','0',0,0),(-42,50,'0','10',0,0),(-43,20,'999','0',0,0);
        "#).await?;
        // Independent expected bucket rows, not generated by the production
        // decoder. Historical deleted/spam remain present; bot facts persist
        // unfiltered, and event-only actors have no day bucket.
        let day = i64::from(
            chrono::NaiveDate::from_ymd_opt(2026, 3, 10)
                .unwrap()
                .num_days_from_ce(),
        );
        for (chat, actor, day, metrics) in [
            (-42, 10, day, [1, 0, 0, 0, 0]),
            (-42, 10, day + 1, [1, 1, 1, 1, 1]),
            (-42, 20, day, [2, 1, 0, 1, 0]),
            (-42, 30, day, [1, 0, 0, 0, 0]),
            (-43, 20, day, [1, 0, 0, 0, 0]),
        ] {
            c.execute(
                "INSERT INTO native_personal_activity_days VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                turso::params![
                    chat, actor, day, metrics[0], metrics[1], metrics[2], metrics[3], metrics[4]
                ],
            )
            .await?;
        }
        let broad = ReportWindow::new(
            timestamp("2026-03-09T00:00:00Z")?,
            timestamp("2026-03-13T00:00:00Z")?,
            0,
        );
        for enabled in [false, true] {
            c.execute(
                "UPDATE telegram_user_profiles SET is_bot=?1 WHERE telegram_user_id=30",
                (i64::from(!enabled),),
            )
            .await?;
            for k in [1, 2, 20, 100] {
                assert_eq!(
                    ranked_refresh_projection_rows(&c, -42, k).await?,
                    ranked_refresh_source_ids(&c, -42, k as i64, false).await?
                );
                for ascending in [false, true] {
                    let projected = ranked_alltime_projection_rows(&c, -42, k, ascending)
                        .await?
                        .unwrap();
                    assert_eq!(
                        projected,
                        ranked_message_users_current(&c, -42, k as i64, ascending, Some(broad))
                            .await?
                    );
                    assert_eq!(
                        projected,
                        ranked_message_users_current(&c, -42, k as i64, ascending, None).await?
                    );
                }
            }
        }
        let top = ranked_alltime_projection_rows(&c, -42, 2, false)
            .await?
            .unwrap();
        assert_eq!(top.iter().map(|x| x.user_id).collect::<Vec<_>>(), [10, 20]);
        assert_eq!(top[1].first_name.as_deref(), Some("Bob"));
        assert_eq!(
            (
                top[0].messages,
                top[0].replies,
                top[0].links,
                top[0].media,
                top[0].voices,
                top[0].reactions_received
            ),
            (2, 1, 1, 1, 1, 7)
        );
        // The narrow period excludes Bob's latest raw name, but the
        // existing contract resolves fallback names over the complete chat.
        let narrow = ReportWindow::new(
            timestamp("2026-03-10T02:00:00Z")?,
            timestamp("2026-03-10T02:30:00Z")?,
            0,
        );
        let windowed = ranked_message_users_current(&c, -42, 20, false, Some(narrow)).await?;
        let bob = windowed.iter().find(|r| r.user_id == 20).unwrap();
        assert_eq!(bob.messages, 1);
        assert_eq!(bob.first_name.as_deref(), Some("Bob"));
        // Bad event additions are irrelevant to rank; malformed presentation
        // for an actor outside K is NOT irrelevant. Refresh count list still
        // works, since old refresh does not validate membership fields.
        c.execute(
            "UPDATE telegram_chat_member_snapshots SET is_admin=2 WHERE telegram_user_id=20",
            (),
        )
        .await?;
        assert!(
            ranked_alltime_projection_rows(&c, -42, 1, false)
                .await
                .is_err()
        );
        assert!(
            ranked_message_users_current(&c, -42, 1, false, None)
                .await
                .is_err()
        );
        assert_eq!(
            ranked_refresh_projection_rows(&c, -42, 1).await?,
            ranked_refresh_source_ids(&c, -42, 1, false).await?
        );
        c.execute(
            "UPDATE telegram_chat_member_snapshots SET is_admin=0 WHERE telegram_user_id=20",
            (),
        )
        .await?;
        // Negative received fact outside K must select source fold, not
        // hide the actor or approximate its total. Current refresh unaffected.
        c.execute("UPDATE telegram_message_reaction_counts SET total_count=-1 WHERE chat_id=-42 AND message_id=4",()).await?;
        c.execute("UPDATE native_personal_reaction_totals SET received='0',bad_received=1 WHERE chat_id=-42 AND user_id=20",()).await?;
        assert!(
            ranked_alltime_projection_rows(&c, -42, 1, false)
                .await?
                .is_none()
        );
        assert_eq!(
            ranked_message_users_current(&c, -42, 20, false, None).await?,
            ranked_message_users_current(&c, -42, 20, false, Some(broad)).await?
        );
        assert_eq!(
            ranked_refresh_projection_rows(&c, -42, 20).await?,
            ranked_refresh_source_ids(&c, -42, 20, false).await?
        );
        // Source overflow and projection wide positive sum: exact old checked
        // fold errors. Corrupt decimal encoding, by contrast, hard errors.
        c.execute("UPDATE telegram_message_reaction_counts SET total_count=7 WHERE chat_id=-42 AND message_id=4",()).await?;
        c.execute(
            "INSERT INTO telegram_message_reaction_counts VALUES(-42,3,?1)",
            (i64::MAX,),
        )
        .await?;
        c.execute("UPDATE native_personal_reaction_totals SET received='9223372036854775814',bad_received=0 WHERE chat_id=-42 AND user_id=20",()).await?;
        assert!(
            ranked_alltime_projection_rows(&c, -42, 1, false)
                .await?
                .is_none()
        );
        assert!(
            ranked_message_users_current(&c, -42, 1, false, None)
                .await
                .is_err()
        );
        c.execute("UPDATE native_personal_reaction_totals SET received='01' WHERE chat_id=-42 AND user_id=20",()).await?;
        assert!(
            ranked_alltime_projection_rows(&c, -42, 1, false)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn native_reaction_rank_pair_preserves_legacy_source() -> anyhow::Result<()> {
        let db = Builder::new_local(":memory:").build().await?;
        let conn = db.connect()?;
        // Imported native timestamp literals use canonical PostgreSQL text
        // (including microseconds and UTC offset), not generic RFC3339.
        // No ordered state table or view is installed in this fixture.
        conn.execute_batch(r#"
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER);
            CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,PRIMARY KEY(chat_id,telegram_user_id));
            CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,created_at TEXT,text TEXT,has_photo INTEGER,has_video INTEGER,has_document INTEGER,has_audio INTEGER,has_voice INTEGER,has_sticker INTEGER,has_animation INTEGER,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            INSERT INTO telegram_user_profiles VALUES(10,NULL,'Alice',NULL,0),(20,NULL,'Bob',NULL,0),(30,NULL,'Bot',NULL,1);
            INSERT INTO telegram_messages VALUES
            (-42,2,10,NULL,'2026-03-10 00:00:00.123456+00:00','synthetic',0,0,0,0,0,0,0,'{}'),
            (-42,3,20,NULL,'2026-03-10 00:00:00.123457+00:00','synthetic',0,0,0,0,0,0,0,'{}'),
            (-42,4,30,NULL,'2026-03-10 00:00:00.123458+00:00','synthetic',0,0,0,0,0,0,0,'{}'),
            (-42,5,10,-99,'2026-03-10 00:00:00.123459+00:00','synthetic',0,0,0,0,0,0,0,'{}'),
            (-43,2,20,NULL,'2026-03-10 00:00:00.123460+00:00','synthetic',0,0,0,0,0,0,0,'{}');
            INSERT INTO telegram_message_reaction_counts VALUES(-42,2,7),(-42,3,7),(-42,4,100),(-42,5,100),(-42,999,100),(-43,2,100);
        "#).await?;
        // Equal author maxima refresh by ascending user ID; equal reaction
        // totals rank by descending date, not by author order.
        for limit in [0, 1, 2, 20] {
            let ids = ranked_refresh_source_ids(&conn, -42, limit, true).await?;
            let rows = top_reacted_current(&conn, -42, limit).await?;
            let n = usize::try_from(limit)?.min(2);
            assert_eq!(ids.as_slice(), &[10, 20][..n]);
            assert_eq!(
                rows.iter()
                    .map(|m| (m.message_id, m.total_count))
                    .collect::<Vec<_>>()
                    .as_slice(),
                &[(3, 7), (2, 7)][..n],
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_rankings_exact_windows_and_fail_closed_pins() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("ranking.db");
        let db = Builder::new_local(path.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
            CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER);
            CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,PRIMARY KEY(chat_id,telegram_user_id));
            CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_message_reactions(chat_id INTEGER,user_id INTEGER,old_reactions TEXT,new_reactions TEXT);
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,created_at TEXT,reply_to_message_id INTEGER,has_links INTEGER,has_photo INTEGER,has_video INTEGER,has_document INTEGER,has_audio INTEGER,has_voice INTEGER,has_sticker INTEGER,has_animation INTEGER,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            INSERT INTO telegram_user_profiles VALUES(10,NULL,'Alice',NULL,0),(20,NULL,'пользователь',NULL,0),(30,NULL,'Bot',NULL,1);
            INSERT INTO telegram_messages VALUES
            (-42,1,10,NULL,'2026-03-10T00:00:00.123455Z',NULL,0,0,0,0,0,0,0,0,'{}'),
            (-42,2,10,NULL,'2026-03-10T00:00:00.123456Z',1,1,1,0,0,0,1,0,0,'{}'),
            (-42,3,20,NULL,'2026-03-10T00:00:00.123457Z',NULL,0,0,0,0,0,0,0,0,'{"from":"Bob"}'),
            (-42,4,30,NULL,'2026-03-10T00:00:00.123457Z',NULL,0,0,0,0,0,0,0,0,'{}'),
            (-42,5,10,-99,'2026-03-10T00:00:00.123457Z',NULL,0,0,0,0,0,0,0,0,'{}'),
            (-43,1,20,NULL,'2026-03-10T00:00:00.123458Z',NULL,0,0,0,0,0,0,0,0,'{"from":"OTHER"}');
            INSERT INTO telegram_message_reaction_counts VALUES(-42,2,7),(-42,3,7),(-43,1,100);
            INSERT INTO telegram_message_reactions VALUES(-42,10,'[{"type":"emoji","emoji":"👍"}]','[{"type":"emoji","emoji":"👍"},{"type":"emoji","emoji":"🔥"},{"type":"emoji","emoji":"🔥"}]'),(-43,10,'[]','[{"type":"paid"}]');
            ALTER TABLE telegram_messages ADD COLUMN text TEXT;
            UPDATE telegram_messages SET text='ЖИВАЯ вода, живая ВОДА!' WHERE chat_id=-42 AND message_id=1;
            UPDATE telegram_messages SET text='живая https://example.test вода' WHERE chat_id=-42 AND message_id=2;
            UPDATE telegram_messages SET text='живая вода' WHERE chat_id=-42 AND message_id=3;
            UPDATE telegram_messages SET text='живая вода живая вода живая вода' WHERE chat_id=-43 OR (chat_id=-42 AND message_id IN (4,5));
        "#).await?;
        // A broad valid window forces the original row-fold. Compare it
        // directly to the all-time grouped path, both directions and K.
        let broad = ReportWindow::new(
            timestamp("2026-03-09T00:00:00Z")?,
            timestamp("2026-03-11T00:00:00Z")?,
            0,
        );
        for ascending in [false, true] {
            for k in [1, 2, 20] {
                assert_eq!(
                    ranked_alltime_grouped(&conn, -42, k, ascending, ReactionRankingSource::Legacy)
                        .await?
                        .unwrap(),
                    ranked_message_users_current(&conn, -42, k as i64, ascending, Some(broad))
                        .await?
                );
            }
        }
        // The unselected author still must be validated, not hidden by K.
        conn.execute(
            "UPDATE telegram_messages SET has_links=2 WHERE chat_id=-42 AND message_id=3",
            (),
        )
        .await?;
        assert!(
            ranked_alltime_grouped(&conn, -42, 1, false, ReactionRankingSource::Legacy)
                .await?
                .is_none()
        );
        assert!(
            ranked_message_users_current(&conn, -42, 1, false, None)
                .await
                .is_err()
        );
        conn.execute(
            "UPDATE telegram_messages SET has_links=0 WHERE chat_id=-42 AND message_id=3",
            (),
        )
        .await?;
        conn.execute(
            "INSERT INTO telegram_chat_member_snapshots VALUES(-42,20,'member',2,1)",
            (),
        )
        .await?;
        assert!(
            ranked_message_users_current(&conn, -42, 1, false, None)
                .await
                .is_err()
        );
        conn.execute(
            "DELETE FROM telegram_chat_member_snapshots WHERE chat_id=-42 AND telegram_user_id=20",
            (),
        )
        .await?;
        // Negative reaction counts were accepted by the checked legacy
        // fold, so they must select that path instead of altering semantics.
        conn.execute("UPDATE telegram_message_reaction_counts SET total_count=-1 WHERE chat_id=-42 AND message_id=3",()).await?;
        assert!(
            ranked_alltime_grouped(&conn, -42, 20, false, ReactionRankingSource::Legacy)
                .await?
                .is_none()
        );
        assert_eq!(
            ranked_message_users_current(&conn, -42, 20, false, None).await?,
            ranked_message_users_current(&conn, -42, 20, false, Some(broad)).await?
        );
        conn.execute("UPDATE telegram_message_reaction_counts SET total_count=7 WHERE chat_id=-42 AND message_id=3",()).await?;
        // A SUM overflow must never wrap or return a partial ranking.
        conn.execute(
            "INSERT INTO telegram_message_reaction_counts VALUES(-42,1,?1)",
            (i64::MAX,),
        )
        .await?;
        assert!(
            ranked_message_users_current(&conn, -42, 1, false, None)
                .await
                .is_err()
        );
        conn.execute(
            "DELETE FROM telegram_message_reaction_counts WHERE chat_id=-42 AND message_id=1",
            (),
        )
        .await?;
        let snapshot = "a".repeat(64);
        let schema = serde_json::to_string(
            &REQUIRED_TABLES
                .into_iter()
                .chain(["telegram_message_reactions"])
                .map(|table| serde_json::json!({"schema":"public","name":table}))
                .collect::<Vec<_>>(),
        )?;
        conn.execute("INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9'),('snapshot_schema_json',?2)",(snapshot.as_str(),schema.as_str())).await?;
        drop(conn);
        drop(db);
        let reader = TursoRankings::from_audited_snapshot(&path, -42, &snapshot, 9)?;
        let window = ReportWindow::new(
            timestamp("2026-03-10T00:00:00.123456Z")?,
            timestamp("2026-03-10T00:00:00.123458Z")?,
            0,
        );
        let rows = reader.ranked_message_users(20, false, Some(window)).await?;
        assert_eq!(
            rows.iter()
                .map(|r| (r.user_id, r.messages, r.reactions_received))
                .collect::<Vec<_>>(),
            [(10, 1, 7), (20, 1, 7)]
        );
        assert_eq!(
            (
                rows[0].replies,
                rows[0].links,
                rows[0].media,
                rows[0].voices
            ),
            (1, 1, 1, 1)
        );
        assert_eq!(rows[1].first_name.as_deref(), Some("Bob"));
        assert_eq!(
            reader.ranked_message_users(1, true, None).await?[0].user_id,
            20
        );
        let observation = crate::features::lexical_profile::fixture_observation();
        let lexical_pin = reader.bind_lexical_profile(observation)?;
        assert_eq!(
            lexical_pin.recorded_collation_version(),
            crate::features::lexical_profile::RecordedCollationVersion::Verified236
        );
        let legacy_pin = reader.bind_lexical_profile(PgLexicalObservation {
            collation_version: None,
            ..observation
        })?;
        assert_eq!(
            legacy_pin.recorded_collation_version(),
            crate::features::lexical_profile::RecordedCollationVersion::Missing
        );
        assert!(
            reader
                .bind_lexical_profile(PgLexicalObservation {
                    collation_version: None,
                    actual_collation_version: None,
                    ..observation
                })
                .is_err()
        );
        assert!(
            reader
                .bind_lexical_profile(PgLexicalObservation {
                    fingerprint: "wrong",
                    ..observation
                })
                .is_err()
        );
        assert_eq!(
            reader
                .top_word_users("живая вода", 20, &lexical_pin)
                .await?
                .iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect::<Vec<_>>(),
            [(10, 2, 1), (20, 1, 1)]
        );
        assert_eq!(
            reader.top_word_users("живая вода", 1, &lexical_pin).await?[0].user_id,
            10
        );
        assert!(
            reader
                .top_word_users("живая вода", 0, &lexical_pin)
                .await?
                .is_empty()
        );
        let personal = reader.user_top_word_counts(10, &[], &lexical_pin).await?;
        assert_eq!(
            personal.0,
            BTreeMap::from([("живая".into(), 3), ("вода".into(), 3)])
        );
        assert!(personal.diagnostic_binary_rank(1).tie_order_unverified);
        assert_eq!(
            reader
                .user_top_word_counts(10, &["вода".into()], &lexical_pin)
                .await?
                .0,
            BTreeMap::from([("живая".into(), 3)])
        );
        let activity = reader.user_activity(10, false).await?;
        assert_eq!(
            activity,
            UserActivitySummary {
                activity: UserActivity {
                    messages: 2,
                    replies: 1,
                    links: 1,
                    media: 1,
                    voices: 1,
                    reactions_received: 7
                },
                extras: UserActivityExtras {
                    active_days: 1,
                    reactions_given: 2,
                    replies_to_bot: 0,
                    post_comments: 0
                }
            }
        );
        assert!(
            reader.user_activity(10, true).await.is_err(),
            "enabled comments need captured job table; disabled path works without it"
        );
        let stale = TursoRankings::from_audited_snapshot(&path, -42, &snapshot, 8)?;
        assert!(stale.ranked_message_users(0, false, None).await.is_err());
        assert!(
            stale
                .top_word_users("живая вода", 1, &lexical_pin)
                .await
                .is_err()
        );
        let other = TursoRankings::from_audited_snapshot(&path, -43, &snapshot, 9)?;
        assert!(
            other
                .top_word_users("живая вода", 1, &lexical_pin)
                .await
                .is_err()
        );
        // Missing required captured table is not interpreted as an empty result.
        let db = Builder::new_local(path.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        conn.execute(
            "UPDATE _turso_migration_meta SET value='[]' WHERE key='snapshot_schema_json'",
            (),
        )
        .await?;
        drop(conn);
        drop(db);
        assert!(reader.ranked_message_users(20, false, None).await.is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires migrated disposable loopback PG database anatase_shadow_probe and the migration CLI"]
    async fn audited_pg_rankings_match_turso_and_shared_renderers() -> anyhow::Result<()> {
        let source = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&source)?;
        ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "isolated synthetic fixture required"
        );
        let cli = std::env::var("ANATASE_TEST_MIGRATION_BIN")?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&source)
            .await?;
        let base = (uuid::Uuid::new_v4().as_u128() % 1_000_000_000) as i64 + 8_000_000_000;
        let chat = -100_000_000_000 - base;
        let foreign = chat - 1;
        let users = [base, base + 1, base + 2, base + 3, base + 4, base + 5];
        let [alice, bob, carol, bot, missing, empty] = users;
        let result=async {
            for (uid,first,is_bot) in [(alice,"Alice",false),(bob,"пользователь",false),(carol,"Carol",false),(bot,"Fixture Bot",true),(empty,"",false)] {
                sqlx::query("insert into telegram_user_profiles(telegram_user_id,first_name,username,last_name,is_bot) values($1,$2,$3,$4,$5)")
                    .bind(uid).bind(first).bind((uid==alice).then_some("fixture_alice")).bind((uid==alice).then_some("A.")).bind(is_bot).execute(&pool).await?;
            }
            for (scope,uid,status,admin,present) in [(chat,alice,"administrator",true,true),(chat,bob,"left",false,false),(foreign,bob,"administrator",true,true)] {
                sqlx::query("insert into telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present) values($1,$2,$3,$4,$5)").bind(scope).bind(uid).bind(status).bind(admin).bind(present).execute(&pool).await?;
            }
            let start="2026-03-10T00:00:00.123456Z";
            let inside="2026-03-11T00:00:00Z";
            let end="2026-03-17T00:00:00.123456Z";
            let mut cases=Vec::new();
            // Human ranking population includes historical deleted/spam rows;
            // multiple media flags count once, reaction totals are latest snapshots.
            // Alice and Bob tie in message count; reaction count breaks first.
            for (mid,uid,date,source_channel,deleted,spam,reply,photo,voice,links,reactions,raw) in [
                (1,Some(alice),start,None,false,false,true,true,true,true,3,serde_json::json!({"from":{"first_name":"ignored profile"}})),
                (2,Some(alice),inside,None,true,false,false,false,false,false,5,serde_json::json!({})),
                (3,Some(alice),"2026-03-17T00:00:00.123455Z",None,false,true,false,false,true,false,1,serde_json::json!({})),
                (4,Some(bob),start,None,false,false,false,false,false,false,1,serde_json::json!({"from":"Old Bob"})),
                (5,Some(bob),inside,None,false,false,true,true,false,true,2,serde_json::json!({"from":{"first_name":"Bob"}})),
                (6,Some(bob),end,None,false,false,false,false,false,false,1,serde_json::json!({"from":{"first_name":"Latest Bob"}})),
                (7,Some(carol),"2026-03-10T00:00:00.123455Z",None,false,false,false,false,false,false,2,serde_json::json!({})),
                (8,Some(carol),end,None,false,false,false,false,false,false,2,serde_json::json!({})),
                (9,Some(carol),"2026-03-18T00:00:00Z",None,false,false,false,false,false,false,0,serde_json::json!({})),
                (10,Some(bot),inside,None,false,false,false,false,false,false,90,serde_json::json!({})),
                (11,Some(TELEGRAM_SERVICE_USER_ID),inside,None,false,false,false,false,false,false,90,serde_json::json!({})),
                (12,None,inside,None,false,false,false,false,false,false,90,serde_json::json!({})),
                (13,Some(alice),inside,Some(-10042),false,false,false,false,false,false,90,serde_json::json!({})),
                (14,Some(missing),inside,None,false,false,false,false,false,false,0,serde_json::json!({"from":{"first_name":"No Profile","secret":"NOT_A_LABEL"}})),
                (15,Some(empty),inside,None,false,false,false,false,false,false,0,serde_json::json!({})),
            ] {
                cases.push((chat,mid,uid,date,source_channel,deleted,spam,reply,photo,voice,links,reactions,raw));
            }
            cases.push((foreign,1,Some(bob),"2026-03-19T00:00:00Z",None,false,false,false,false,false,false,999,serde_json::json!({"from":{"first_name":"FOREIGN_LABEL"}})));
            for (scope,mid,uid,date,channel,deleted,spam,reply,photo,voice,links,reactions,raw) in cases {
                sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,created_at,source_channel_id,source_message_id,deleted_by_bot_at,spam_marked_at,reply_to_message_id,has_photo,has_voice,has_links,raw_json) values($1,$2,$3,'SYNTHETIC_BODY_NOT_STATS',$4::text::timestamptz,$5,$6,$7::text::timestamptz,$8::text::timestamptz,$9,$10,$11,$12,$13)")
                    .bind(scope).bind(mid).bind(uid).bind(date).bind(channel).bind(channel.map(|_|mid)).bind(deleted.then_some(inside)).bind(spam.then_some(inside)).bind(reply.then_some(99_i32)).bind(photo).bind(voice).bind(links).bind(raw).execute(&pool).await?;
                if reactions!=0 {sqlx::query("insert into telegram_message_reaction_counts(chat_id,message_id,total_count,event_at) values($1,$2,$3,$4::text::timestamptz)").bind(scope).bind(mid).bind(i64::from(reactions)).bind(date).execute(&pool).await?;}
            }
            let tmp=tempfile::tempdir()?;
            let snapshot=tmp.path().join("snapshot.jsonl");let shadow=tmp.path().join("ranking.db");
            let a=|args:&[&str]|->anyhow::Result<String>{let output=std::process::Command::new(&cli).env_clear().env("DATABASE_URL",&source).args(args).output()?;ensure!(output.status.success(),"synthetic stats migration {} failed",args[0]);Ok(String::from_utf8(output.stdout)?)};
            let flags=REQUIRED_TABLES.iter().flat_map(|table|["--table",*table]).collect::<Vec<_>>();
            a(&[&["install-capture"][..],&flags].concat())?;
            let receipt=a(&[&["export","--out",snapshot.to_str().context("snapshot path")?][..],&flags].concat())?;
            let snapshot_id=receipt.split_whitespace().find_map(|s|s.strip_prefix("id=")).context("snapshot identity")?;
            let capture_seq=receipt.split_whitespace().find_map(|s|s.strip_prefix("watermark=")).context("snapshot watermark")?.parse::<i64>()?;
            let target=["--snapshot",snapshot.to_str().unwrap(),"--turso-path",shadow.to_str().unwrap()];
            a(&[&["import"][..],&target].concat())?;
            ensure!(a(&[&["audit"][..],&target].concat())?.contains("audit ok=true"),"statistics source audit failed");
            let reader=TursoRankings::from_audited_snapshot(&shadow,chat,snapshot_id,capture_seq)?;
            let stale=TursoRankings::from_audited_snapshot(&shadow,chat,snapshot_id,capture_seq+1)?;
            assert!(stale.ranked_message_users(20,false,None).await.is_err());
            let window=ReportWindow::new(timestamp(start)?,timestamp(end)?,0);
            for (ascending,lookback,bounds,expected) in [
                (false,None,None,vec![(alice,3,9),(bob,3,4),(carol,3,4),(missing,1,0),(empty,1,0)]),
                (true,None,None,vec![(missing,1,0),(empty,1,0),(bob,3,4),(carol,3,4),(alice,3,9)]),
                (false,RankingLookback::from_days(7),Some(window),vec![(alice,3,9),(bob,2,3),(missing,1,0),(empty,1,0)]),
            ] {
                for limit in [0_i64,1,2,20] {
                    let pg=if let Some(window)=bounds {repo::top_message_users_in_window(&pool,chat,limit,window).await?} else if ascending {repo::bottom_message_users(&pool,chat,limit).await?} else {repo::top_message_users(&pool,chat,limit).await?};
                    let actual=reader.ranked_message_users(limit,ascending,bounds).await?;
                    assert_eq!(pg.iter().map(|r|(r.user_id,r.messages,r.reactions_received)).collect::<Vec<_>>(),expected.iter().copied().take(limit as usize).collect::<Vec<_>>(),"independent ranking oracle");
                    assert_eq!(actual,pg,"full ranking DTO parity");
                    if let Some(alice_row)=actual.iter().find(|r|r.user_id==alice){assert_eq!((alice_row.replies,alice_row.links,alice_row.media,alice_row.voices),(1,1,2,2));assert!(alice_row.is_admin&&alice_row.is_present);}
                    if let Some(bob_row)=actual.iter().find(|r|r.user_id==bob){assert_eq!(bob_row.first_name.as_deref(),Some("Latest Bob"));assert_eq!(bob_row.status,"left");assert!(!bob_row.is_admin);}
                    let expected_report=ranked_message_report(pg,lookback);let actual_report=ranked_message_report(actual,lookback);let strings=StatsStrings::russian();
                    if ascending {assert_eq!(render_html::bottom_messages(&actual_report,&strings),render_html::bottom_messages(&expected_report,&strings));assert_eq!(render_rich::bottom_messages(&actual_report,&strings),render_rich::bottom_messages(&expected_report,&strings));}else{assert_eq!(render_html::top_messages(&actual_report,&strings),render_html::top_messages(&expected_report,&strings));assert_eq!(render_rich::top_messages(&actual_report,&strings),render_rich::top_messages(&expected_report,&strings));}
                }
            }
            let other=TursoRankings::from_audited_snapshot(&shadow,foreign,snapshot_id,capture_seq)?;
            let foreign_rows=other.ranked_message_users(20,false,None).await?;
            assert_eq!(foreign_rows,repo::top_message_users(&pool,foreign,20).await?);
            assert_eq!(foreign_rows[0].first_name.as_deref(),Some("FOREIGN_LABEL"));
            // After the audited reader checks, extend this disposable copy
            // with independently computed PG day/actor facts. This is a
            // ranking comparator only, NOT an activation/writer proof; the
            // actual V5 combined fixture independently checks live facts.
            let db=Builder::new_local(shadow.to_str().context("synthetic shadow path")?).build().await?;
            let c=db.connect()?;
            c.execute_batch("CREATE TABLE native_personal_activity_days(chat_id INTEGER,user_id INTEGER,editorial_day INTEGER,messages INTEGER,replies INTEGER,links INTEGER,media INTEGER,voices INTEGER,PRIMARY KEY(chat_id,user_id,editorial_day));CREATE TABLE native_personal_reaction_totals(chat_id INTEGER,user_id INTEGER,received TEXT,given TEXT,bad_received INTEGER,bad_given INTEGER,PRIMARY KEY(chat_id,user_id));").await?;
            let days:Vec<(i64,chrono::NaiveDate,i64,i64,i64,i64,i64)>=sqlx::query_as("SELECT user_id,(created_at AT TIME ZONE 'Europe/Moscow' - interval '5 hours')::date AS editorial_day,count(*),count(*) FILTER(WHERE reply_to_message_id IS NOT NULL),count(*) FILTER(WHERE has_links),count(*) FILTER(WHERE has_photo OR has_video OR has_document OR has_audio OR has_voice OR has_sticker OR has_animation),count(*) FILTER(WHERE has_voice) FROM telegram_messages WHERE chat_id=$1 AND source_channel_id IS NULL AND user_id IS NOT NULL AND user_id<>$2 GROUP BY user_id,editorial_day").bind(chat).bind(TELEGRAM_SERVICE_USER_ID).fetch_all(&pool).await?;
            for (actor,day,messages,replies,links,media,voices) in days {use chrono::Datelike;c.execute("INSERT INTO native_personal_activity_days VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",turso::params![chat,actor,i64::from(day.num_days_from_ce()),messages,replies,links,media,voices]).await?;}
            let received:Vec<(i64,i64)>=sqlx::query_as("SELECT m.user_id,coalesce(sum(rc.total_count),0)::bigint FROM telegram_messages m LEFT JOIN telegram_message_reaction_counts rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id WHERE m.chat_id=$1 AND m.source_channel_id IS NULL AND m.user_id IS NOT NULL AND m.user_id<>$2 GROUP BY m.user_id").bind(chat).bind(TELEGRAM_SERVICE_USER_ID).fetch_all(&pool).await?;
            for (actor,count) in received {if count!=0 {c.execute("INSERT INTO native_personal_reaction_totals VALUES(?1,?2,?3,'0',0,0)",turso::params![chat,actor,count.to_string()]).await?;}}
            for k in [1,2,20] {
                assert_eq!(ranked_refresh_projection_rows(&c,chat,k).await?,ranked_refresh_source_ids(&c,chat,k as i64,false).await?);
                for ascending in [false,true] {
                    let pg=if ascending{repo::bottom_message_users(&pool,chat,k as i64).await?}else{repo::top_message_users(&pool,chat,k as i64).await?};
                    let actual=ranked_alltime_projection_rows(&c,chat,k,ascending).await?.context("safe independently computed ranking facts")?;
                    assert_eq!(actual,pg,"V5 full ranking DTO PG parity");
                }
            }
            anyhow::Ok(())
        }.await;
        for table in [
            "telegram_message_reaction_counts",
            "telegram_chat_member_snapshots",
            "telegram_messages",
        ] {
            // Fixed test-owned identifiers; all rows in unique synthetic scopes.
            let sql = match table {
                "telegram_message_reaction_counts" => {
                    "delete from telegram_message_reaction_counts where chat_id=any($1)"
                }
                "telegram_chat_member_snapshots" => {
                    "delete from telegram_chat_member_snapshots where chat_id=any($1)"
                }
                _ => "delete from telegram_messages where chat_id=any($1)",
            };
            sqlx::query(sql)
                .bind(vec![chat, foreign])
                .execute(&pool)
                .await?;
        }
        sqlx::query("delete from telegram_user_profiles where telegram_user_id=any($1)")
            .bind(users.to_vec())
            .execute(&pool)
            .await?;
        result
    }

    async fn verify_synthetic_pg_profile(pool: &sqlx::PgPool) -> anyhow::Result<PgLexicalProfile> {
        let observed =
            crate::features::lexical_profile::probe_synthetic_pg_profile(pool, false).await?;
        let profile = PgLexicalProfile::verify(observed.borrowed()).map_err(anyhow::Error::msg)?;
        eprintln!(
            "verified synthetic PG lexical profile={} scalars={} fingerprint={} recorded_collation={:?}",
            PgLexicalProfile::profile_id(),
            PgLexicalProfile::scalar_count(),
            observed.fingerprint,
            profile.recorded_collation_version()
        );
        Ok(profile)
    }

    async fn weighted_pg_word_contexts(
        pool: &sqlx::PgPool,
        profile: PgLexicalProfile,
    ) -> anyhow::Result<()> {
        // Weighted toward category boundaries that actually affect lexical
        // queries instead of uniformly sampling mostly unassigned scalars.
        let mut points = Vec::new();
        for (start, end) in [
            (0x09, 0x0D),
            (0x20, 0x7E),
            (0x80, 0xFF),
            (0x300, 0x36F),
            (0x660, 0x669),
            (0x966, 0x96F),
            (0x1680, 0x1680),
            (0x2000, 0x206F),
            (0x2150, 0x218F),
            (0x2460, 0x24FF),
            (0x3000, 0x3010),
            (0x3099, 0x309A),
            (0x4E00, 0x4E3F),
            (0x1D7CE, 0x1D7FF),
            (0x1F600, 0x1F64F),
        ] {
            points.extend(start..=end);
        }
        points.extend([0x1046, 0x451, 0x130, 0x3A3, 0x3C2, 0x903, 0xFF10, 0xFF21]);
        points.sort_unstable();
        points.dedup();
        let sql = repo::stats_word_sql(
            r#"
            SELECT cp,kind,body,word,
            (SELECT count(*)::bigint FROM regexp_split_to_table(regexp_replace(lower(t.body),{command_prefix},''),{word_url}) AS segments(segment)
             CROSS JOIN LATERAL (SELECT regexp_split_to_array(segment,'[^[:alnum:]а-яё]+') AS tokens) AS haystack
             CROSS JOIN LATERAL generate_subscripts(haystack.tokens,1) AS positions(i)
             WHERE lower(t.body) !~ {word_search_command}
               AND haystack.tokens[i:i+cardinality(string_to_array(lower(t.word),' '))-1]=string_to_array(lower(t.word),' ')) AS occurrences
            FROM (SELECT cp,kind,body,word FROM unnest($1::int[]) g(cp)
             CROSS JOIN LATERAL (VALUES
                (1,'word'||chr(cp),'word'),
                (2,'word'||chr(cp)||'word','word word'),
                (3,'/topword'||chr(cp)||'word','word'),
                (4,'word https://example.test'||chr(cp)||'word','word word'),
                (5,chr(cp)||'www.example.test/word','word'),
                (6,'WORD'||chr(cp)||'WORD','word')
             ) AS cases(kind,body,word)) t
            ORDER BY cp,kind
        "#,
        );
        let rows: Vec<(i32, i32, String, String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(&points)
            .fetch_all(pool)
            .await?;
        assert_eq!(rows.len(), points.len() * 6);
        for (cp, kind, body, word, expected) in &rows {
            let actual = Needle::from_command_word(word, profile)?.occurrences(body)?;
            assert_eq!(
                actual, *expected,
                "synthetic weighted lexical context U+{cp:04X} kind={kind}"
            );
        }
        eprintln!(
            "weighted lexical contexts codepoints={} cases={} mismatches=0",
            points.len(),
            rows.len()
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires migrated disposable loopback PG database anatase_shadow_probe and the migration CLI"]
    async fn audited_pg_topword_matches_ru_ascii_and_reports_unicode_boundaries()
    -> anyhow::Result<()> {
        let source = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&source)?;
        ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "isolated synthetic fixture required"
        );
        let cli = std::env::var("ANATASE_TEST_MIGRATION_BIN")?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&source)
            .await?;
        let profile = verify_synthetic_pg_profile(&pool).await?;
        weighted_pg_word_contexts(&pool, profile).await?;
        let base = (uuid::Uuid::new_v4().as_u128() % 1_000_000_000) as i64 + 8_000_000_000;
        let users = [base, base + 1, base + 2];
        let [alice, bob, bot] = users;
        let scope = -200_000_000_000 - base;
        let scopes = (0..40).map(|offset| scope - offset).collect::<Vec<_>>();
        let result=async {
            for (uid,name,is_bot) in [(alice,"Alice",false),(bob,"пользователь",false),(bot,"Fixture Bot",true)] {
                sqlx::query("insert into telegram_user_profiles(telegram_user_id,first_name,is_bot) values($1,$2,$3)").bind(uid).bind(name).bind(is_bot).execute(&pool).await?;
            }
            // Fixed independently calculated counts (occurrences, messages).
            // Each class uses a separate synthetic scope; no accidental query
            // overlap between tests. Deleted/spam flags remain historical.
            type KnownCase<'a> = (&'a str, &'a str, &'a [(i64, &'a str)], &'a [(i64, i64, i64)]);
            let known: &[KnownCase<'_>]=&[
                ("phrase","оля, что ты сделала",&[(alice,"Оля, что ты сделала! ОЛЯ — что ты сделала"),(bob,"оля что ты сделала"),(bob,"оля чтоты сделала"),(bob,"оля https://example.test что ты сделала"),(alice,"/topword оля что ты сделала")],&[(alice,2,1),(bob,1,1)]),
                ("overlap_yo","ёж ёж",&[(alice,"ЁЖ––ёж… ЁЖ"),(bob,"ёж ЕЖ"),(bob,"Ёж <tg://resolve?domain=ёж> ёж"),(bob,"ёж ☃ ёж")],&[(alice,2,1),(bob,1,1)]),
                ("url_and_commands","watch",&[(alice,"https://example.test/watch"),(alice,"example.test/watch"),(alice,"/watch@fixture_bot watch"),(bob,"/topword@fixture_bot watch watch"),(bob,"/watch@ bad"),(bob,"www.example.test/watch")],&[(alice,2,2),(bob,1,1)]),
                ("overlap_command","а а",&[(alice,"/anything@bot а а а"),(bob,"а https://example.test а"),(bob,"а а"),(bob,"/topword а а")],&[(alice,2,1),(bob,1,1)]),
                ("embedded_www","newww",&[(alice,"newww.fixture/look"),(bob,"www.fixture/look")],&[(alice,1,1)]),
                ("embedded_http","namehttp",&[(alice,"namehttp://inside.invalid/seed"),(bob,"http://external.invalid/seed")],&[(alice,1,1)]),
                ("whole_word_yo","Ёж",&[(alice,"Ёжика Ёж 12ёж ёж2 _ёж_"),(bob,"Еж ёж ЁЖ"),(bob,"https://example.test/ёж")],&[(alice,2,1),(bob,2,1)]),
                ("empty_url_suffix","http",&[(alice,"http://"),(bob,"http://<x>"),(bob,"http://external.invalid/seed")],&[(alice,1,1),(bob,1,1)]),
            ];
            let unicode=[("greek_sigma_medial","ΟΣ","οσ"),("greek_sigma_final","ΟΣ","ος"),("turkish_dotted","İSTANBUL","istanbul"),("unicode_number_boundary","word²","word"),("combining_mark","e\u{301}word","word"),("nbsp_command","/topword\u{a0}word","word"),("arabic_digit","word٣","word"),("roman_numeral","wordⅣ","word"),("fraction","word½","word"),("circled_number","word①","word"),("math_digit","word𝟘","word"),("devanagari_digit","word१","word"),("ogham_command","/topword\u{1680}word","word"),("figure_space_command","/topword\u{2007}word","word"),("narrow_nbsp_command","/topword\u{202F}word","word"),("nel_command","/topword\u{85}word","word"),("thinspace_command","/topword\u{2009}word","word"),("ideographic_space_command","/topword\u{3000}word","word"),("combining_iota","word\u{345}","word"),("devanagari_mark","wordः","word"),("katakana_mark","word\u{3099}","word"),("emoji_boundary","word🙂","word"),("fullwidth_upper","ＷＯＲＤ","ｗｏｒｄ"),("cjk_boundary","word中","word")];
            let insert=|chat:i64,mid:i32,uid:Option<i64>,body:String,channel:Option<i64>,deleted:bool,spam:bool|{let pool=pool.clone();async move {
                sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,source_channel_id,source_message_id,created_at,deleted_by_bot_at,spam_marked_at,raw_json) values($1,$2,$3,$4,$5,$6,'2026-03-10T00:00:00Z'::timestamptz+($2::integer*interval '1 second'),$7::text::timestamptz,$8::text::timestamptz,$9)")
                    .bind(chat).bind(mid).bind(uid).bind(body).bind(channel).bind(channel.map(|_|mid)).bind(deleted.then_some("2026-03-11T00:00:00Z")).bind(spam.then_some("2026-03-11T00:00:00Z")).bind(if uid==Some(bob){serde_json::json!({"from":{"first_name":"Bob"}})}else{serde_json::json!({})}).execute(&pool).await?;
                anyhow::Ok(())
            }};
            for (index,(_,typed,rows,_)) in known.iter().enumerate(){
                let chat=scopes[index];
                for (i,(user,text)) in rows.iter().enumerate(){insert(chat,i as i32+1,Some(*user),(*text).into(),None,i==0,i==1).await?;}
                let parsed=anatase_commands::parse_top_word_args(typed).context("valid known command query")?;let word=parsed.query.phrase().context("known command query is a phrase")?.to_string();
                let high=format!("{word} {word} {word} {word}");
                for (i,user,channel) in [(100,Some(bot),None),(101,Some(TELEGRAM_SERVICE_USER_ID),None),(102,None,None),(103,Some(alice),Some(-10042))] {insert(chat,i,user,high.clone(),channel,false,false).await?;}
                // Same author in foreign scope cannot enter this query.
                insert(*scopes.last().unwrap(),index as i32+1,Some(bob),high,None,false,false).await?;
                sqlx::query("insert into telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present) values($1,$2,'left',false,false)").bind(chat).bind(bob).execute(&pool).await?;
            }
            for (i,(_,text,_)) in unicode.iter().enumerate(){insert(scopes[known.len()+i],1,Some(alice),(*text).into(),None,false,false).await?;}
            let tmp=tempfile::tempdir()?;
            let snapshot=tmp.path().join("snapshot.jsonl");let shadow=tmp.path().join("word.db");
            let a=|args:&[&str]|->anyhow::Result<String>{let output=std::process::Command::new(&cli).env_clear().env("DATABASE_URL",&source).args(args).output()?;ensure!(output.status.success(),"synthetic stats word migration {} failed",args[0]);Ok(String::from_utf8(output.stdout)?)};
            let flags=WORD_TABLES.iter().flat_map(|table|["--table",*table]).collect::<Vec<_>>();
            a(&[&["install-capture"][..],&flags].concat())?;
            let receipt=a(&[&["export","--out",snapshot.to_str().context("snapshot path")?][..],&flags].concat())?;
            let snapshot_id=receipt.split_whitespace().find_map(|s|s.strip_prefix("id=")).context("snapshot identity")?;
            let capture_seq=receipt.split_whitespace().find_map(|s|s.strip_prefix("watermark=")).context("snapshot watermark")?.parse::<i64>()?;
            let target=["--snapshot",snapshot.to_str().unwrap(),"--turso-path",shadow.to_str().unwrap()];
            a(&[&["import"][..],&target].concat())?;
            ensure!(a(&[&["audit"][..],&target].concat())?.contains("audit ok=true"),"statistics word source audit failed");
            for (index,(label,typed,_,expected)) in known.iter().enumerate(){
                let chat=scopes[index];let parsed=anatase_commands::parse_top_word_args(typed).context("valid command query")?;let word=parsed.query.phrase().context("command query is a phrase")?.to_string();
                let read=TursoRankings::from_audited_snapshot(&shadow,chat,snapshot_id,capture_seq)?;
                let lexical_pin=read.pin_lexical_profile(profile);
                for limit in [0_i64,1,20] {
                    let pg=repo::top_word_users(&pool,chat,&word,limit).await?;
                    let actual=read.top_word_users(&word,limit,&lexical_pin).await?;
                    assert_eq!(pg.iter().map(|row|(row.user_id,row.occurrences,row.messages)).collect::<Vec<_>>(),expected.iter().copied().take(limit as usize).collect::<Vec<_>>(),"independent PG word oracle {label}");
                    assert_eq!(actual,pg,"full word DTO parity {label}");
                    let pg_report=super::super::service::top_word_report(pg,&word);let actual_report=super::super::service::top_word_report(actual,&word);let strings=StatsStrings::russian();
                    assert_eq!(render_html::top_word(&pg_report,&strings),render_html::top_word(&actual_report,&strings));
                    assert_eq!(render_rich::top_word(&pg_report,&strings),render_rich::top_word(&actual_report,&strings));
                }
            }
            let locale:(String,String)=sqlx::query_as("select datcollate,datctype from pg_database where datname=current_database()").fetch_one(&pool).await?;
            let mut mismatches=Vec::new();
            for (i,(label,_,typed)) in unicode.iter().enumerate(){
                let chat=scopes[known.len()+i];let parsed=anatase_commands::parse_top_word_args(typed).context("valid Unicode command query")?;let word=parsed.query.phrase().context("Unicode command query is a phrase")?.to_string();
                let read=TursoRankings::from_audited_snapshot(&shadow,chat,snapshot_id,capture_seq)?;
                let lexical_pin=read.pin_lexical_profile(profile);
                let pg=repo::top_word_users(&pool,chat,&word,20).await?;
                let actual=read.top_word_users(&word,20,&lexical_pin).await?;
                if pg!=actual {mismatches.push(*label);}
            }
            eprintln!("Topword synthetic locale={locale:?} RU/ASCII classes={} Unicode classes={} mismatches={mismatches:?}",known.len(),unicode.len());
            assert!(mismatches.is_empty(),"verified source locale should match selected Unicode classes");
            anyhow::Ok(())
        }.await;
        sqlx::query("delete from telegram_chat_member_snapshots where chat_id=any($1)")
            .bind(&scopes)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_messages where chat_id=any($1)")
            .bind(&scopes)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_user_profiles where telegram_user_id=any($1)")
            .bind(users.to_vec())
            .execute(&pool)
            .await?;
        result
    }
    #[tokio::test]
    #[ignore = "requires production-compatible migrated disposable PG16 and exact local migration CLI"]
    async fn audited_pg_personal_counts_and_activity_match() -> anyhow::Result<()> {
        let source = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let url = url::Url::parse(&source)?;
        let socket = url.host_str() == Some("localhost")
            && url.port().is_none()
            && url.query_pairs().count() == 1
            && url.query_pairs().any(|(key, value)| {
                key == "host" && value.starts_with("/srv/cache/tmp/pg-personal.")
            });
        let loopback =
            url.host_str() == Some("127.0.0.1") && url.port().is_some() && url.query().is_none();
        ensure!(
            url.scheme() == "postgres"
                && url.path() == "/anatase_shadow_probe"
                && (socket || loopback),
            "isolated synthetic fixture required"
        );
        let cli = std::env::var("ANATASE_TEST_MIGRATION_BIN")?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&source)
            .await?;
        // A fresh disposable socket fixture may start from empty schema;
        // apply this exact candidate's real migration program, not a mock.
        if socket {
            ensure!(
                sqlx::query_scalar::<_, bool>(
                    "SELECT to_regclass('public.telegram_messages') IS NULL"
                )
                .fetch_one(&pool)
                .await?,
                "fresh synthetic personal oracle required"
            );
            crate::db::migrate(&pool).await?;
        }
        let profile = verify_synthetic_pg_profile(&pool).await?;
        let base = (uuid::Uuid::new_v4().as_u128() % 1_000_000_000) as i64 + 8_000_000_000;
        let alice = base;
        let bot = base + 1;
        let tied_user = base + 2;
        let chat = -300_000_000_000 - base;
        let foreign = chat - 1;
        let source_channel = chat - 2;
        let result=async {
            for (uid,name,is_bot) in [(alice,"Alice",false),(bot,"Fixture Bot",true),(tied_user,"Rank ties",false)] {
                sqlx::query("insert into telegram_user_profiles(telegram_user_id,first_name,is_bot) values($1,$2,$3)").bind(uid).bind(name).bind(is_bot).execute(&pool).await?;
            }
            // Historical deleted/spam remain eligible; source-linked, bot,
            // service and foreign rows are excluded, independently of text.
            for (scope,mid,uid,date,text,channel,deleted,spam,reply,photo,voice,document,links,reactions) in [
                (chat,1_i32,alice,"2026-03-10T01:59:59.999999Z","ёлка ЁЛКА 123 ١٢٣ ежик",None,false,false,None,false,false,false,false,2_i64),
                (chat,2,alice,"2026-03-10T02:00:00Z","яблоко ёжик the стоп word²",None,true,false,Some(101),true,true,false,true,5),
                (chat,3,alice,"2026-03-10T12:00:00Z","word https://example.test/word word",None,false,true,Some(102),false,true,false,false,3),
                (chat,4,alice,"2026-03-11T02:00:00Z","/topword ёлка ёлка",None,false,false,None,false,false,true,false,0),
                (chat,5,alice,"2026-03-11T02:00:00Z","яблоко яблоко яблоко",Some(source_channel),false,false,None,false,false,false,false,99),
                (chat,6,alice,"2013-01-01T00:59:59Z","яблоко",None,false,false,None,false,false,false,false,0),
                (chat,7,alice,"2013-01-01T01:00:00Z","ёжик",None,false,false,None,false,false,false,false,0),
                (chat,8,bot,"2026-03-12T00:00:00Z","word word word",None,false,false,None,false,false,false,false,99),
                (chat,9,TELEGRAM_SERVICE_USER_ID,"2026-03-12T00:00:00Z","word word word",None,false,false,None,false,false,false,false,99),
                (chat,10,tied_user,"2026-03-12T00:00:00Z","ЁЖИК ежик Café Éclair 東京語 ١٢٣ word word стоп",None,false,false,None,false,false,false,false,0),
                (foreign,1,alice,"2026-03-12T00:00:00Z","word word word",None,false,false,None,false,false,false,false,999),
            ] {
                sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,created_at,source_channel_id,source_message_id,deleted_by_bot_at,spam_marked_at,reply_to_message_id,has_photo,has_voice,has_document,has_links) values($1,$2,$3,$4,$5::text::timestamptz,$6,$7,$8::text::timestamptz,$9::text::timestamptz,$10,$11,$12,$13,$14)")
                    .bind(scope).bind(mid).bind(uid).bind(text).bind(date).bind(channel).bind(channel.map(|_|mid)).bind(deleted.then_some("2026-03-12T00:00:00Z")).bind(spam.then_some("2026-03-12T00:00:00Z")).bind(reply).bind(photo).bind(voice).bind(document).bind(links).execute(&pool).await?;
                if reactions!=0 {sqlx::query("insert into telegram_message_reaction_counts(chat_id,message_id,total_count,event_at) values($1,$2,$3,$4::text::timestamptz)").bind(scope).bind(mid).bind(reactions).bind(date).execute(&pool).await?;}
            }
            let emoji=|s:&str|serde_json::json!({"type":"emoji","emoji":s});
            let paid=serde_json::json!({"type":"paid"});
            let custom=serde_json::json!({"type":"custom_emoji","custom_emoji_id":"123"});
            let legacy=serde_json::json!({"type":"custom_emoji","document_id":"123"});
            for (scope,uid,mid,old,new,date) in [
                (chat,alice,1_i32,serde_json::json!([emoji("👍")]),serde_json::json!([emoji("👍"),emoji("🔥"),emoji("🔥")]),"2026-03-10T05:00:01Z"),
                (chat,alice,2,serde_json::json!([custom]),serde_json::json!([paid]),"2026-03-10T05:00:02Z"),
                (chat,alice,3,serde_json::json!([emoji("🔥")]),serde_json::json!([]),"2026-03-10T05:00:03Z"),
                (chat,alice,4,serde_json::json!([]),serde_json::json!([emoji("👍")]),"2026-03-10T05:00:04Z"),
                (chat,alice,5,serde_json::json!([legacy]),serde_json::json!([legacy,custom,custom]),"2026-03-10T05:00:08Z"),
                (chat,alice,6,serde_json::json!([custom]),serde_json::json!([legacy]),"2026-03-10T05:00:09Z"),
                (foreign,alice,1,serde_json::json!([]),serde_json::json!([emoji("🔥")]),"2026-03-10T05:00:05Z"),
                (chat,bot,8,serde_json::json!([]),serde_json::json!([emoji("🔥")]),"2026-03-10T05:00:06Z"),
                (chat,TELEGRAM_SERVICE_USER_ID,9,serde_json::json!([]),serde_json::json!([emoji("🔥")]),"2026-03-10T05:00:07Z"),
            ] {sqlx::query("insert into telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,event_at) values($1,$2,$3,$4,$5,$6::text::timestamptz)").bind(scope).bind(mid).bind(uid).bind(old).bind(new).bind(date).execute(&pool).await?;}
            for (mid,status,comment) in [(501_i32,"sent",101_i32),(502,"pending",102)] {
                sqlx::query("insert into post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,sent_at) values($1,$2,$3,$4,'synthetic',$5,$6,case when $5='sent' then '2026-03-10T00:00:00Z'::timestamptz else null end)").bind(chat).bind(mid).bind(source_channel).bind(mid).bind(status).bind(comment).execute(&pool).await?;
            }
            let tmp=tempfile::tempdir()?;
            let a=|args:&[&str]|->anyhow::Result<String>{let output=std::process::Command::new(&cli).env_clear().env("DATABASE_URL",&source).args(args).output()?;ensure!(output.status.success(),"synthetic personal activity migration {} failed",args[0]);Ok(String::from_utf8(output.stdout)?)};
            let mut all_tables=ACTIVITY_TABLES.to_vec();all_tables.push("post_comment_jobs");
            let all_flags=all_tables.iter().flat_map(|table|["--table",*table]).collect::<Vec<_>>();
            a(&[&["install-capture"][..],&all_flags].concat())?;
            for comments in [false,true] {
                let mut tables=ACTIVITY_TABLES.to_vec();if comments{tables.push("post_comment_jobs");}
                let flags=tables.iter().flat_map(|table|["--table",*table]).collect::<Vec<_>>();
                let snapshot=tmp.path().join(if comments{"comments.jsonl"}else{"activity.jsonl"});let shadow=tmp.path().join(if comments{"comments.db"}else{"activity.db"});
                let receipt=a(&[&["export","--out",snapshot.to_str().context("snapshot path")?][..],&flags].concat())?;
                let snapshot_id=receipt.split_whitespace().find_map(|s|s.strip_prefix("id=")).context("snapshot identity")?;
                let capture_seq=receipt.split_whitespace().find_map(|s|s.strip_prefix("watermark=")).context("snapshot watermark")?.parse::<i64>()?;
                let target=["--snapshot",snapshot.to_str().unwrap(),"--turso-path",shadow.to_str().unwrap()];
                a(&[&["import"][..],&target].concat())?;
                ensure!(a(&[&["audit"][..],&target].concat())?.contains("audit ok=true"),"personal activity source audit failed");
                let read=TursoRankings::from_audited_snapshot(&shadow,chat,snapshot_id,capture_seq)?;
                let pin=read.pin_lexical_profile(profile);
                let pg=repo::user_activity(&pool,chat,alice,comments).await?;
                let actual=read.user_activity(alice,comments).await?;
                assert_eq!(pg,UserActivitySummary{activity:UserActivity{messages:6,replies:2,links:1,media:3,voices:2,reactions_received:10},extras:UserActivityExtras{active_days:5,reactions_given:7,replies_to_bot:i64::from(comments),post_comments:0}},"independent activity oracle");
                assert_eq!(actual,pg,"full activity fact parity");
                // The exact chat-report glyph histogram includes bot and
                // service reactions too; legacy/canonical keys compare as
                // distinct but both retain PG's empty (Unknown) glyph.
                let window=super::super::types::ReportWindow::new("2026-03-10T00:00:00Z".parse()?,"2026-03-11T00:00:00Z".parse()?,0);
                let pg_emoji=repo::period_reaction_emoji_counts(&pool,chat,window).await?.into_iter().collect::<BTreeMap<_,_>>();
                let (_db,conn)=read.open(&["telegram_message_reactions"]).await?;
                let mut rows=conn.query("SELECT old_reactions,new_reactions FROM telegram_message_reactions WHERE chat_id=?",(chat,)).await?;
                let mut native_emoji=BTreeMap::new();
                while let Some(row)=rows.next().await? {
                    for glyph in reaction_event_emoji_additions(&row.get::<String>(0)?,&row.get::<String>(1)?)? {
                        *native_emoji.entry(glyph).or_insert(0i64)+=1;
                    }
                }
                drop(rows);conn.execute("COMMIT",()).await?;
                assert_eq!(pg_emoji,BTreeMap::from([(String::new(),4),("👍".into(),1),("🔥".into(),4)]));
                assert_eq!(native_emoji,pg_emoji,"exact chat-report reaction histogram");

                for excluded in [bot,TELEGRAM_SERVICE_USER_ID,alice+7] {assert_eq!(read.user_activity(excluded,comments).await?,repo::user_activity(&pool,chat,excluded,comments).await?);}
                if !comments{assert!(read.user_activity(alice,true).await.is_err(),"enabled comments need captured job dataset");}
                let stop_words=vec!["the".into(),"стоп".into()];
                let pg_words=repo::user_top_words(&pool,chat,alice,&stop_words,i64::MAX).await?;
                let counts=read.user_top_word_counts(alice,&stop_words,&pin).await?;
                let expected=BTreeMap::from([("ёлка".into(),2),("١٢٣".into(),1),("ежик".into(),1),("яблоко".into(),2),("ёжик".into(),2),("word".into(),3)]);
                assert_eq!(pg_words.iter().cloned().collect::<BTreeMap<_,_>>(),expected,"independent personal word count oracle");
                assert_eq!(counts.0,expected,"exact personal word counts");
                // PG collation tie order is a separately measured contract.
                let diagnostic=counts.diagnostic_binary_rank(3);
                let pg_page=repo::user_top_words(&pool,chat,alice,&stop_words,3).await?;
                assert!(diagnostic.tie_order_unverified);
                assert_eq!(pg_page.iter().map(|(word,_)|word.as_str()).collect::<Vec<_>>(),["word","ёжик","ёлка"],"measured PG16 collation order");
                assert_eq!(diagnostic.rows.iter().map(|(word,_)|word.as_str()).collect::<Vec<_>>(),["word","яблоко","ёжик"]);
                assert_ne!(diagnostic.rows,pg_page,"binary tie order is not the PG locale order");
                eprintln!("personal synthetic top3 tie order same=false (binary candidate is not serving)");
                for limit in [0_i64,1,2,3,4,5,6,10] {
                    let stable_pg=repo::user_top_words_with_order(&pool,chat,alice,&stop_words,limit,super::super::types::PersonalWordOrder::StableUtf8V1).await?;
                    assert_eq!(stable_pg,counts.stable_utf8_rank(limit as usize),"exact shared stable UTF8 rank incl internal/cutoff ties limit {limit}");
                }

                assert!(read.user_top_word_counts(bot,&stop_words,&pin).await?.0.is_empty());
                let tied=read.user_top_word_counts(tied_user,&stop_words,&pin).await?;
                let expected=BTreeMap::from([("ёжик".into(),1),("ежик".into(),1),("café".into(),1),("éclair".into(),1),("東京語".into(),1),("١٢٣".into(),1),("word".into(),2)]);
                assert_eq!(tied.0,expected,"rank tie corpus exact tokens incl Ё/е and non-ASCII");
                for limit in [0_i64,1,2,3,4,5,6,7,10] {
                    let pg=repo::user_top_words_with_order(&pool,chat,tied_user,&stop_words,limit,super::super::types::PersonalWordOrder::StableUtf8V1).await?;
                    assert_eq!(pg,tied.stable_utf8_rank(limit as usize));
                }
                assert_eq!(tied.stable_utf8_rank(10).into_iter().map(|(word,_)|word).collect::<Vec<_>>(),["word","café","éclair","ежик","ёжик","١٢٣","東京語"]);

            }
            anyhow::Ok(())
        }.await;
        sqlx::query("delete from post_comment_jobs where discussion_chat_id=$1")
            .bind(chat)
            .execute(&pool)
            .await?;
        // Fixture deletes historical facts and current projection together.
        sqlx::query("delete from telegram_message_reaction_state where chat_id=any($1)")
            .bind(vec![chat, foreign])
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_message_reactions where chat_id=any($1)")
            .bind(vec![chat, foreign])
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_message_reaction_counts where chat_id=any($1)")
            .bind(vec![chat, foreign])
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_messages where chat_id=any($1)")
            .bind(vec![chat, foreign])
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_user_profiles where telegram_user_id=any($1)")
            .bind(vec![alice, bot, tied_user])
            .execute(&pool)
            .await?;
        result
    }
}
