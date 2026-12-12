use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use teloxide::prelude::*;
use teloxide::utils::time::TimeContext;
use tracing::Instrument;

use crate::config::Config;
use crate::features::stats::render_html;
use crate::features::stats::render_rich;
use crate::features::stats::service;
use crate::features::stats::strings::StatsStrings;
use crate::features::stats::types::{StatsPeriod, StatsRender};
use crate::telegram::render::{send_html, send_rich_html};
use crate::telegram::service_messages::{self, MessageAudience};

static NEXT_USER_STATS_TRACE_ID: AtomicU64 = AtomicU64::new(1);

/// Transport wiring for stats commands. Data is assembled in `service`; output is
/// formatted in the selected renderer. Neither renderer has database access.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_chat_stats(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: ChatId,
    engine: &crate::engine::Invocation<'_>,
    render_time: &TimeContext,
    period: StatsPeriod,
    render: StatsRender,
    strings: &StatsStrings,
    audience: Option<MessageAudience>,
) -> ResponseResult<Option<Message>> {
    let Some(audience) = audience else {
        return Ok(None);
    };
    let (stats_scope_chat_id, mut data) = match anatase_commands::statistics(engine, period).await {
        Ok(data) => data,
        Err(anatase_engine_api::Failure::Denied) => return Ok(None),
        Err(anatase_engine_api::Failure::Unavailable) => {
            return Err(teloxide::RequestError::Io(
                std::io::Error::other("stats failed").into(),
            ));
        }
    };
    data.member_count = chat_member_count(bot, stats_scope_chat_id).await;
    let report = match render {
        StatsRender::Html => render_html::chat_stats(&data, render_time, strings),
        StatsRender::Rich => {
            render_rich::chat_stats(&data, stats_scope_chat_id, render_time, strings)
        }
    };
    send_stats_report(bot, chat_id, report, render, audience)
        .await
        .map(Some)
}

pub(crate) async fn send_ranking(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: ChatId,
    state: &crate::state::AppState,
    engine: &crate::engine::Invocation<'_>,
    query: anatase_engine_api::Ranking<'_>,
    render: StatsRender,
    audience: Option<MessageAudience>,
) -> ResponseResult<()> {
    use crate::engine::{RankingReport::*, RankingService};
    let Some(audience) = audience else {
        return Ok(());
    };
    let api = RankingService(engine, bot);
    let data = match anatase_commands::ranking(&api, query).await {
        Ok(data) => data,
        Err(anatase_engine_api::Failure::Denied) => return Ok(()),
        Err(anatase_engine_api::Failure::Unavailable) => {
            return Err(teloxide::RequestError::Io(
                std::io::Error::other("ranking unavailable").into(),
            ));
        }
    };
    let strings = &StatsStrings::for_locale(&state.config.stats_locale);
    let reports = match (data, render) {
        (Top(d), StatsRender::Html) => vec![render_html::top_messages(&d, strings)],
        (Top(d), StatsRender::Rich) => vec![render_rich::top_messages(&d, strings)],
        (Bottom(d), StatsRender::Html) => vec![render_html::bottom_messages(&d, strings)],
        (Bottom(d), StatsRender::Rich) => vec![render_rich::bottom_messages(&d, strings)],
        (Word(d), StatsRender::Html) => vec![render_html::top_word(&d, strings)],
        (Word(d), StatsRender::Rich) => vec![render_rich::top_word(&d, strings)],
        (Reactions(id, d), StatsRender::Html) => render_html::top_reacted_pages(&d, id, strings),
        (Reactions(id, d), StatsRender::Rich) => vec![render_rich::top_reacted(&d, id, strings)],
    };
    for report in reports {
        let sent = send_stats_report(bot, chat_id, report, render, audience).await?;
        crate::telegram::archive::confirmed(state, &sent, chat_id.0, audience).await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_user_stats(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: ChatId,
    engine: &crate::engine::Invocation<'_>,
    config: &Config,
    target: Option<&str>,
    reply_user_id: Option<i64>,
    render: StatsRender,
    strings: &StatsStrings,
    audience: Option<MessageAudience>,
) -> ResponseResult<()> {
    let Some(audience) = audience else {
        return Ok(());
    };
    let trace_id = NEXT_USER_STATS_TRACE_ID.fetch_add(1, Ordering::Relaxed);
    let render_name = stats_render_name(render);
    let target_kind = user_stats_target_kind(target, reply_user_id);
    let span = tracing::info_span!("userstatus", trace_id, render = render_name, target_kind);
    let mut timer = UserStatsCommandTimer::new(trace_id);
    let result = async {
        let api = crate::engine::UserStatsService {
            engine,
            bot,
            reply_user_id,
            trace_id,
        };
        let (stats_scope_chat_id, mut data) =
            match anatase_commands::user_statistics(&api, target).await {
                Ok(report) => report,
                Err(anatase_engine_api::Failure::Denied) => return Ok(()),
                Err(anatase_engine_api::Failure::Unavailable) => {
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("user stats failed").into(),
                    ));
                }
            };
        let avatar_started = Instant::now();
        let avatar_skipped = render != StatsRender::Rich || data.is_none();
        if let (StatsRender::Rich, Some(data)) = (render, data.as_mut()) {
            service::enrich_user_stats_avatar(bot, config, data).await;
        }
        log_user_stats_stage(
            trace_id,
            "avatar_enrichment",
            avatar_started,
            if avatar_skipped {
                "skipped"
            } else {
                "best_effort"
            },
        );

        let render_started = Instant::now();
        let report = match render {
            StatsRender::Html => {
                render_html::user_stats(data.as_ref(), target, stats_scope_chat_id, strings)
            }
            StatsRender::Rich => {
                render_rich::user_stats(data.as_ref(), target, stats_scope_chat_id, strings)
            }
        };
        log_user_stats_stage(trace_id, "render", render_started, "ok");

        let delivery_started = Instant::now();
        let delivery_result = send_stats_report(bot, chat_id, report, render, audience).await;
        log_user_stats_stage(
            trace_id,
            "telegram_delivery",
            delivery_started,
            if delivery_result.is_ok() {
                "ok"
            } else {
                "error"
            },
        );
        delivery_result?;
        Ok(())
    }
    .instrument(span)
    .await;
    timer.set_outcome(if result.is_ok() { "ok" } else { "error" });
    result
}

fn stats_render_name(render: StatsRender) -> &'static str {
    match render {
        StatsRender::Html => "html",
        StatsRender::Rich => "rich",
    }
}

fn user_stats_target_kind(target: Option<&str>, reply_user_id: Option<i64>) -> &'static str {
    if numeric_target_user_id(target).is_some() {
        "id"
    } else if target.is_some() {
        "username"
    } else if reply_user_id.is_some() {
        "reply"
    } else {
        "none"
    }
}

use crate::engine::log_user_stats_stage;

struct UserStatsCommandTimer {
    trace_id: u64,
    started: Instant,
    outcome: &'static str,
}

impl UserStatsCommandTimer {
    fn new(trace_id: u64) -> Self {
        Self {
            trace_id,
            started: Instant::now(),
            outcome: "cancelled",
        }
    }

    fn set_outcome(&mut self, outcome: &'static str) {
        self.outcome = outcome;
    }
}

impl Drop for UserStatsCommandTimer {
    fn drop(&mut self) {
        tracing::info!(
            target: "nedobot::stats::perf",
            trace_id = self.trace_id,
            stage = "total",
            elapsed_ms = self.started.elapsed().as_secs_f64() * 1_000.0,
            outcome = self.outcome,
            "userstatus timing"
        );
    }
}

async fn send_stats_report(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: ChatId,
    report: String,
    render: StatsRender,
    audience: MessageAudience,
) -> ResponseResult<Message> {
    match (audience, render) {
        (MessageAudience::Public, StatsRender::Html) => send_html(bot, chat_id, report).await,
        (MessageAudience::Public, StatsRender::Rich) => send_rich_html(bot, chat_id, report).await,
        (audience, StatsRender::Html) => {
            service_messages::send_html(bot, chat_id, report, audience).await
        }
        (audience, StatsRender::Rich) => {
            service_messages::send_rich_html(bot, chat_id, report, audience).await
        }
    }
}

fn numeric_target_user_id(target: Option<&str>) -> Option<i64> {
    target?.parse().ok()
}

/// Best-effort live member count for the engagement denominator. Failures
/// stay silent in the report (a dash) and loud in logs.
async fn chat_member_count(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: i64,
) -> Option<i64> {
    use teloxide::prelude::Requester;
    match bot
        .get_chat_member_count(teloxide::types::ChatId(chat_id))
        .await
    {
        Ok(count) => Some(count as i64),
        Err(err) => {
            tracing::warn!(%err, chat_id, "failed to get chat member count");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::features::stats::render_html::message_preview;
    use crate::features::stats::strings::StatsStrings;
    use crate::features::stats::types::MessageMediaPreview;

    #[test]
    fn message_preview_falls_back_to_media() {
        assert_eq!(
            message_preview(
                None,
                MessageMediaPreview {
                    has_voice: true,
                    ..Default::default()
                },
                &StatsStrings::russian(),
            ),
            "медиа: голосовое"
        );
    }
}
