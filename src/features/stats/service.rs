use anatase_engine_api::{Cohorts, WordQuery};
use std::future::Future;
use std::time::Instant;

use sqlx::PgPool;
use teloxide::prelude::*;

use crate::config::Config;
use crate::db::telegram::refresh_chat_member_snapshot;
use crate::features::stats::repo;
use crate::features::stats::stop_words::USER_TOP_WORD_STOP_WORDS;
use crate::features::stats::types::{
    AttractionMetrics, BotCommentStats, ChatStatsReportData, DailyActive, DailyActivitySummary,
    MessageMediaPreview, PeriodTopUser, TopMessageUser, TopMessagesReportData, TopReactedMessage,
    TopReactedReportData, TopWordReportData, TopWordUser, UserActivity, UserActivityExtras,
    UserPresentation, UserStatsReportData, display_name,
};
use crate::features::user_profiles::avatar::cache_profile_avatar;
use crate::features::user_profiles::service::refresh_profile;

pub(super) const PERIOD_TOP_USERS_LIMIT: i64 = 8;
const BOT_COMMENTS_LIMIT: i64 = 5;
pub const STATS_TOP_LIMIT: i64 = 20;
pub const USER_TOP_WORDS_LIMIT: i64 = 10;

pub async fn chat_stats_report_data(
    pool: &PgPool,
    chat_id: i64,
    period: crate::features::stats::types::StatsPeriod,
    comments: bool,
) -> anyhow::Result<ChatStatsReportData> {
    let window = repo::report_window(pool, period).await?;
    chat_stats_report_data_at(pool, chat_id, period, comments, window).await
}

/// The same PG query path with a caller-provided sampled window for exact
/// differential tests; ordinary production still resolves its own PG now.
pub(crate) async fn chat_stats_report_data_at(
    pool: &PgPool,
    chat_id: i64,
    period: crate::features::stats::types::StatsPeriod,
    comments: bool,
    window: super::types::ReportWindow,
) -> anyhow::Result<ChatStatsReportData> {
    let summary = repo::scoped_summary(pool, chat_id, window, comments).await?;
    let attraction = if comments {
        Some(repo::chat_attraction_metrics(pool, chat_id, window).await?)
    } else {
        None
    };
    let top_users = repo::period_top_users(pool, chat_id, window, PERIOD_TOP_USERS_LIMIT)
        .await?
        .into_iter()
        .map(period_top_user)
        .collect();
    let bot_comments = if comments {
        repo::bot_comments_for_period(pool, chat_id, window, BOT_COMMENTS_LIMIT)
            .await?
            .into_iter()
            .map(|row| BotCommentStats {
                source_message_id: row.source_message_id,
                response: row.response,
                messages_30m: row.messages_30m,
                direct_replies: row.direct_replies,
                reactions: row.reactions,
            })
            .collect()
    } else {
        Vec::new()
    };
    let reaction_sentiment = classify_period_reactions(
        repo::period_reaction_emoji_counts(pool, chat_id, window).await?,
    )?;

    let daily_active: Vec<DailyActive> = repo::daily_active_users(pool, chat_id, window)
        .await?
        .into_iter()
        .map(|(day, users)| DailyActive { day, users })
        .collect();

    Ok(ChatStatsReportData {
        period,
        summary,
        attraction: attraction.map(|attraction| AttractionMetrics {
            messages_5m: attraction.messages_5m,
            messages_30m: attraction.messages_30m,
            messages_24h: attraction.messages_24h,
            users_30m: attraction.users_30m,
        }),
        top_users,
        bot_comments,
        reaction_sentiment,
        daily_activity_summary: DailyActivitySummary::from_days(&daily_active),
        daily_active,
        // A fixed 60-day admission window for all report periods. The
        // editorial day starts at 05:00 Moscow (02:00 UTC).
        retention: super::returns::summary(
            &repo::PgCohorts(pool, chat_id)
                .human_days(cohort_since(window.chat_day_index)?, window.end_at)
                .await?,
            window.chat_day_index,
        ),
        member_count: None,
    })
}

pub(super) fn cohort_since(chat_day_index: i64) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
    // Preserve the established PG report admission offset exactly (not a
    // new timezone-derived historical cohort policy).
    let seconds = chat_day_index
        .checked_sub(60)
        .and_then(|d| d.checked_mul(86400))
        .and_then(|s| s.checked_add(7200))
        .ok_or_else(|| anyhow::anyhow!("invalid Moscow cohort boundary"))?;
    chrono::DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| anyhow::anyhow!("invalid Moscow cohort boundary"))
}

pub(super) fn classify_period_reactions(
    counts: impl IntoIterator<Item = (String, i64)>,
) -> anyhow::Result<teloxide_statistics::sentiment::SentimentCounts> {
    use teloxide_statistics::sentiment::{ReactionSentiment, SentimentCounts};
    let mut result = SentimentCounts::default();
    for (emoji, count) in counts {
        let count = u64::try_from(count)?;
        let field = match teloxide_statistics::sentiment::classify(&emoji) {
            ReactionSentiment::Positive => &mut result.positive,
            ReactionSentiment::Negative => &mut result.negative,
            ReactionSentiment::Undefined => &mut result.undefined,
            ReactionSentiment::Unknown => &mut result.unknown,
        };
        *field = field
            .checked_add(count)
            .ok_or_else(|| anyhow::anyhow!("reaction sentiment aggregate overflow"))?;
    }
    Ok(result)
}

pub async fn top_messages_report_data(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
) -> anyhow::Result<TopMessagesReportData> {
    Ok(ranked_message_report(
        repo::top_message_users(pool, chat_id, limit).await?,
        None,
    ))
}

pub async fn top_messages_since_report_data(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
    period: crate::features::stats::types::RankingLookback,
) -> anyhow::Result<TopMessagesReportData> {
    let window = repo::rolling_ranking_window(pool, period).await?;
    Ok(ranked_message_report(
        repo::top_message_users_in_window(pool, chat_id, limit, window).await?,
        Some(period),
    ))
}

pub async fn bottom_messages_report_data(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
) -> anyhow::Result<TopMessagesReportData> {
    Ok(ranked_message_report(
        repo::bottom_message_users(pool, chat_id, limit).await?,
        None,
    ))
}

pub async fn top_word_report_data(
    pool: &PgPool,
    chat_id: i64,
    word: &str,
    limit: i64,
) -> anyhow::Result<TopWordReportData> {
    Ok(top_word_report(
        repo::top_word_users(pool, chat_id, word, limit).await?,
        word,
    ))
}

pub async fn top_word_template_report_data(
    pool: &PgPool,
    chat_id: i64,
    query: &WordQuery<'_>,
    limit: i64,
    deadline: std::time::Instant,
) -> anyhow::Result<TopWordReportData> {
    let pattern = compile_pg_pattern(pool, query).await?;
    Ok(top_word_report_with_kind(
        repo::top_word_users_template(pool, chat_id, &pattern, limit, deadline).await?,
        pattern.display().to_string(),
        pattern.kind(),
    ))
}

/// Compile mask literals with PostgreSQL's own `lower()`, the same
/// function the scan applies to archive text in SQL. Rust lowering
/// disagrees with some collations (Greek final sigma, `İ`), which made
/// such masks miss their tokens entirely.
async fn compile_pg_pattern(
    pool: &PgPool,
    query: &WordQuery<'_>,
) -> anyhow::Result<super::word_pattern::WordPattern> {
    use std::collections::HashMap;
    let literals = super::word_pattern::WordPattern::literal_parts(query);
    let lowered = pg_lower_literals(pool, &literals).await?;
    let by_literal: HashMap<&str, &str> = literals
        .iter()
        .zip(lowered.iter())
        .map(|(source, lowered)| (source.as_str(), lowered.as_str()))
        .collect();
    Ok(super::word_pattern::WordPattern::compile_with_lower(
        query,
        &|text| {
            by_literal
                .get(text)
                .map(|lowered| lowered.to_string())
                .unwrap_or_else(|| text.to_lowercase())
        },
    )?)
}

async fn pg_lower_literals(pool: &PgPool, literals: &[String]) -> anyhow::Result<Vec<String>> {
    use sqlx::Row as _;
    if literals.is_empty() {
        return Ok(Vec::new());
    }
    // Only the placeholder count is generated; every literal is bound.
    let placeholders = (1..=literals.len())
        .map(|index| format!("lower(${index})"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("select {placeholders}");
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for literal in literals {
        query = query.bind(literal);
    }
    let row = query.fetch_one(pool).await?;
    Ok((0..literals.len())
        .map(|index| row.try_get::<String, _>(index))
        .collect::<Result<Vec<_>, _>>()?)
}

pub(crate) fn top_word_report(rows: Vec<repo::TopWordUserRow>, word: &str) -> TopWordReportData {
    top_word_report_with_kind(
        rows,
        word.to_string(),
        crate::features::stats::types::TopWordKind::Phrase,
    )
}

pub(crate) fn top_word_report_with_kind(
    rows: Vec<repo::TopWordUserRow>,
    word: String,
    kind: crate::features::stats::types::TopWordKind,
) -> TopWordReportData {
    let users = rows
        .into_iter()
        .map(|row| TopWordUser {
            user: UserPresentation {
                user_id: row.user_id,
                display_name: display_name(
                    row.username.as_deref(),
                    row.first_name.as_deref(),
                    row.last_name.as_deref(),
                    row.user_id,
                ),
                is_bot: row.is_bot,
                status: Some(row.status),
                is_admin: row.is_admin,
                is_present: Some(row.is_present),
            },
            username: row.username,
            occurrences: row.occurrences,
            messages: row.messages,
        })
        .collect();
    TopWordReportData { word, kind, users }
}

pub(crate) fn ranked_message_report(
    rows: Vec<repo::TopMessage>,
    lookback: Option<crate::features::stats::types::RankingLookback>,
) -> TopMessagesReportData {
    TopMessagesReportData {
        users: rows.into_iter().map(top_message_user).collect(),
        lookback,
    }
}

fn top_message_user(row: repo::TopMessage) -> TopMessageUser {
    TopMessageUser {
        user: UserPresentation {
            user_id: row.user_id,
            display_name: display_name(
                row.username.as_deref(),
                row.first_name.as_deref(),
                row.last_name.as_deref(),
                row.user_id,
            ),
            is_bot: row.is_bot,
            status: Some(row.status),
            is_admin: row.is_admin,
            is_present: Some(row.is_present),
        },
        username: row.username,
        activity: UserActivity {
            messages: row.messages,
            replies: row.replies,
            links: row.links,
            media: row.media,
            voices: row.voices,
            reactions_received: row.reactions_received,
        },
    }
}

pub async fn top_reacted_report_data(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
) -> anyhow::Result<TopReactedReportData> {
    Ok(top_reacted_report(
        repo::top_reacted_messages(pool, chat_id, limit).await?,
    ))
}

pub(crate) fn top_reacted_report(rows: Vec<repo::TopReactedMessage>) -> TopReactedReportData {
    let messages = rows
        .into_iter()
        .map(|row| TopReactedMessage {
            message_id: row.message_id,
            user: UserPresentation {
                user_id: row.user_id,
                display_name: display_name(
                    row.username.as_deref(),
                    row.first_name.as_deref(),
                    row.last_name.as_deref(),
                    row.user_id,
                ),
                is_bot: row.is_bot,
                status: Some(row.status),
                is_admin: row.is_admin,
                is_present: Some(row.is_present),
            },
            username: row.username,
            text: row.text,
            media: MessageMediaPreview {
                has_photo: row.has_photo,
                has_video: row.has_video,
                has_document: row.has_document,
                has_audio: row.has_audio,
                has_voice: row.has_voice,
                has_sticker: row.has_sticker,
                has_animation: row.has_animation,
            },
            total_count: row.total_count,
        })
        .collect();
    TopReactedReportData { messages }
}

#[derive(Clone, Copy, Default)]
pub struct UserMetrics {
    pub comments: bool,
    pub moderation: bool,
}
pub async fn user_stats_report_data(
    pool: &PgPool,
    chat_id: i64,
    target: Option<&str>,
    reply_user_id: Option<i64>,
    trace_id: u64,
    metrics: UserMetrics,
) -> anyhow::Result<Option<UserStatsReportData>> {
    let Some(user_id) = timed_user_stats_query(
        trace_id,
        "sql_resolve_user",
        repo::resolve_user_id(pool, chat_id, target, reply_user_id),
    )
    .await?
    else {
        return Ok(None);
    };
    // Independent read queries run in waves of four; their per-query timings overlap.
    let (profile, member, moderation, cached) = tokio::try_join!(
        timed_user_stats_query(
            trace_id,
            "sql_user_profile",
            repo::user_profile(pool, user_id),
        ),
        timed_user_stats_query(
            trace_id,
            "sql_chat_member",
            repo::chat_member_snapshot(pool, chat_id, user_id),
        ),
        async {
            if metrics.moderation {
                timed_user_stats_query(
                    trace_id,
                    "sql_moderation_summary",
                    repo::user_moderation_summary(pool, chat_id, user_id),
                )
                .await
                .map(Some)
            } else {
                Ok(None)
            }
        },
        timed_user_stats_query(
            trace_id,
            "sql_cached_chat_stats",
            repo::chat_user_stats(pool, chat_id, user_id),
        ),
    )?;
    let stop_words = USER_TOP_WORD_STOP_WORDS
        .iter()
        .map(|word| (*word).to_string())
        .collect::<Vec<_>>();
    let (summary, top_words) = tokio::try_join!(
        timed_user_stats_query(
            trace_id,
            "sql_user_activity",
            repo::user_activity(pool, chat_id, user_id, metrics.comments),
        ),
        timed_user_stats_query(
            trace_id,
            "sql_user_top_words",
            repo::user_top_words(pool, chat_id, user_id, &stop_words, USER_TOP_WORDS_LIMIT),
        ),
    )?;
    let user = user_presentation(user_id, profile.as_ref(), member.as_ref());
    let membership_context = timed_user_stats_query(
        trace_id,
        "sql_membership_context",
        crate::db::membership::load_membership_context(
            pool,
            chat_id,
            user_id,
            user.status.as_deref(),
            user.is_present,
        ),
    )
    .await?;
    let fallback = if needs_post_comment_fallback(&summary.activity, cached.as_ref()) {
        Some(
            timed_user_stats_query(
                trace_id,
                "sql_user_post_comments_fallback",
                repo::user_post_comment_count(pool, chat_id, user_id),
            )
            .await?,
        )
    } else {
        None
    };
    Ok(Some(assemble_user_report(UserReportFacts {
        user_id,
        profile,
        member,
        moderation,
        cached,
        membership_context,
        summary,
        top_words,
        comments: metrics.comments,
        post_comments_fallback: fallback,
    })))
}

pub(super) fn needs_post_comment_fallback(
    activity: &UserActivity,
    cached: Option<&repo::ChatUserStats>,
) -> bool {
    activity.messages > 0 && !cached.is_some_and(|stats| stats.messages >= activity.messages)
}
pub(super) struct UserReportFacts {
    pub user_id: i64,
    pub profile: Option<repo::UserProfile>,
    pub member: Option<repo::ChatMemberSnapshot>,
    pub moderation: Option<crate::features::stats::types::UserModerationSummary>,
    pub cached: Option<repo::ChatUserStats>,
    pub membership_context: crate::db::membership::MembershipContext,
    pub summary: repo::UserActivitySummary,
    pub top_words: Vec<(String, i64)>,
    pub comments: bool,
    pub post_comments_fallback: Option<i64>,
}
/// Pure shared PG/native report assembly; same renderer inputs and coverage
/// semantics. Callers compute the recursive fallback on their own storage.
pub(super) fn assemble_user_report(facts: UserReportFacts) -> UserStatsReportData {
    let UserReportFacts {
        user_id,
        profile,
        member,
        moderation,
        cached,
        membership_context,
        summary,
        top_words,
        comments,
        post_comments_fallback,
    } = facts;
    let activity = summary.activity;
    let mut activity_extras = UserActivityExtras {
        active_days: summary.extras.active_days,
        reactions_given: summary.extras.reactions_given,
        replies_to_bot: comments.then_some(summary.extras.replies_to_bot),
        post_comments: summary.extras.post_comments,
    };

    let user = user_presentation(user_id, profile.as_ref(), member.as_ref());
    let has_human_activity = activity.messages > 0;
    if has_human_activity && let Some(stats) = cached.as_ref() {
        activity_extras.post_comments = activity_extras
            .post_comments
            .max(stats.replies_to_channel_posts);
    }
    if let Some(count) = post_comments_fallback {
        activity_extras.post_comments = count;
    }
    let (
        first_seen_at,
        last_seen_at,
        first_message_id,
        last_message_id,
        first_seen_days_ago,
        last_seen_days_ago,
    ) = cached.as_ref().filter(|_| has_human_activity).map_or_else(
        || {
            (
                None,
                None,
                "нет данных".to_string(),
                "нет данных".to_string(),
                None,
                None,
            )
        },
        |stats| {
            (
                stats.first_seen_at,
                stats.last_seen_at,
                stats
                    .first_message_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "нет данных".to_string()),
                stats
                    .last_message_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "нет данных".to_string()),
                stats.first_seen_days_ago,
                stats.last_seen_days_ago,
            )
        },
    );

    UserStatsReportData {
        membership_context,
        username: profile.as_ref().and_then(|value| value.username.clone()),
        bio: profile.as_ref().and_then(|value| value.bio.clone()),
        avatar_url: None,
        profile_photo_file_id: profile
            .as_ref()
            .and_then(|value| value.profile_photo_file_id.clone()),
        profile_photo_file_unique_id: profile
            .as_ref()
            .and_then(|value| value.profile_photo_file_unique_id.clone()),
        observed_at: member.as_ref().and_then(|value| value.observed_at),
        moderation,
        written_tag: member.as_ref().and_then(|value| value.written_tag.clone()),
        user,
        first_seen_at,
        last_seen_at,
        first_message_id,
        last_message_id,
        first_seen_days_ago,
        last_seen_days_ago,
        activity,
        activity_extras,
        top_words,
    }
}

async fn timed_user_stats_query<T>(
    trace_id: u64,
    stage: &'static str,
    future: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let started = Instant::now();
    let result = future.await;
    tracing::info!(
        target: "nedobot::stats::perf",
        trace_id,
        stage,
        elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0,
        outcome = if result.is_ok() { "ok" } else { "error" },
        "userstatus timing"
    );
    result
}

/// Rich reports may show an avatar. Keep this network and file-cache work out of
/// the plain HTML path, where the result would be discarded.
pub async fn enrich_user_stats_avatar(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    config: &Config,
    data: &mut UserStatsReportData,
) {
    data.avatar_url = cached_profile_photo_url(
        bot,
        config,
        data.user.user_id,
        data.profile_photo_file_id.as_deref(),
        data.profile_photo_file_unique_id.as_deref(),
    )
    .await;
}

pub async fn refresh_user_profile(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
    trace_id: u64,
) {
    // These updates touch separate tables; run them together. Their trace timings overlap.
    tokio::join!(
        async {
            let started = Instant::now();
            let result = refresh_chat_member_snapshot(bot, pool, chat_id, user_id).await;
            log_user_stats_operation(
                trace_id,
                "telegram_chat_member_refresh",
                started,
                if result.is_ok() { "ok" } else { "error" },
            );
            if let Err(err) = result {
                tracing::debug!(%err, user_id, "failed to refresh member snapshot from Telegram");
            }
        },
        async {
            let started = Instant::now();
            let result = refresh_profile(bot.inner(), pool, user_id).await;
            log_user_stats_operation(
                trace_id,
                "telegram_profile_refresh",
                started,
                if result.is_ok() { "ok" } else { "error" },
            );
            if let Err(err) = result {
                tracing::debug!(%err, user_id, "failed to refresh full user profile from Telegram");
            }
        },
    );
}

fn log_user_stats_operation(
    trace_id: u64,
    stage: &'static str,
    started: Instant,
    outcome: &'static str,
) {
    tracing::info!(
        target: "nedobot::stats::perf",
        trace_id,
        stage,
        elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0,
        outcome,
        "userstatus timing"
    );
}

pub async fn refresh_top_message_users(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    chat_id: i64,
) {
    refresh_ranked_users(
        bot,
        pool,
        chat_id,
        repo::top_message_user_ids(pool, chat_id, STATS_TOP_LIMIT).await,
    )
    .await;
}

pub async fn refresh_top_reacted_users(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    chat_id: i64,
) {
    refresh_ranked_users(
        bot,
        pool,
        chat_id,
        repo::top_reacted_user_ids(pool, chat_id, STATS_TOP_LIMIT).await,
    )
    .await;
}

async fn refresh_ranked_users(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    pool: &PgPool,
    chat_id: i64,
    user_ids: anyhow::Result<Vec<i64>>,
) {
    refresh_ranked_users_with(user_ids, |user_id| {
        refresh_chat_member_snapshot(bot, pool, chat_id, user_id)
    })
    .await;
}

/// Shared best-effort refresh ordering and failure policy. Native and PG
/// supply their own verified storage path, not separate ranking behavior.
pub(super) async fn refresh_ranked_users_with<F, Fut>(
    user_ids: anyhow::Result<Vec<i64>>,
    mut refresh: F,
) where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let user_ids = match user_ids {
        Ok(user_ids) => user_ids,
        Err(err) => {
            tracing::warn!(%err, "failed to load ranked users for refresh");
            return;
        }
    };
    for user_id in user_ids {
        if let Err(err) = refresh(user_id).await {
            tracing::debug!(%err, user_id, "failed to refresh ranked user from Telegram");
        }
    }
}

async fn cached_profile_photo_url(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    config: &Config,
    user_id: i64,
    file_id: Option<&str>,
    unique_id: Option<&str>,
) -> Option<String> {
    let public_base_url = config
        .public_base_url
        .as_deref()?
        .trim()
        .trim_end_matches('/');
    let avatar = match cache_profile_avatar(
        bot.inner(),
        &config.static_files_dir,
        user_id,
        file_id,
        unique_id,
    )
    .await
    {
        Ok(Some(avatar)) => avatar,
        Ok(None) => return None,
        Err(err) => {
            tracing::debug!(%err, user_id, "failed to cache profile photo");
            return None;
        }
    };
    Some(format!(
        "{public_base_url}/tg-ai-bot-static/avatars/{}",
        avatar.filename()
    ))
}

pub(super) fn period_top_user(row: repo::PeriodTopUserRow) -> PeriodTopUser {
    PeriodTopUser {
        user: UserPresentation {
            user_id: row.user_id,
            display_name: display_name(
                row.username.as_deref(),
                row.first_name.as_deref(),
                row.last_name.as_deref(),
                row.user_id,
            ),
            is_bot: false,
            status: Some(row.status),
            is_admin: row.is_admin,
            is_present: Some(row.is_present),
        },
        username: row.username,
        messages: row.messages,
        replies: row.replies,
        links: row.links,
        media: row.media,
    }
}

fn user_presentation(
    user_id: i64,
    profile: Option<&repo::UserProfile>,
    member: Option<&repo::ChatMemberSnapshot>,
) -> UserPresentation {
    UserPresentation {
        user_id,
        display_name: profile.map_or_else(
            || user_id.to_string(),
            |profile| {
                display_name(
                    profile.username.as_deref(),
                    profile.first_name.as_deref(),
                    profile.last_name.as_deref(),
                    user_id,
                )
            },
        ),
        is_bot: profile.is_some_and(|profile| profile.is_bot),
        status: member.map(|member| member.status.clone()),
        is_admin: member.is_some_and(|member| member.is_admin),
        is_present: member.map(|member| member.is_present),
    }
}
