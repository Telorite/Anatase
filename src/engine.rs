//! Trusted adapter binds an invocation once. Command crates cannot construct it.
pub mod activity;
use crate::{
    config::Config,
    features::stats::{service, types::ChatStatsReportData},
};
#[cfg(feature = "ask")]
use anatase_engine_api::{Conversation, Forgotten};
use anatase_engine_api::{Failure, Statistics, StatsPeriod};

pub(crate) struct Invocation<'a> {
    config: &'a Config,
    pool: &'a sqlx::PgPool,
    chat: i64,
    private: bool,
    #[cfg(feature = "ask")]
    human: Option<i64>,
    #[cfg(feature = "ask")]
    reply: Option<i32>,
}

impl<'a> Invocation<'a> {
    pub(crate) fn bind(state: &'a crate::state::AppState, msg: &teloxide::types::Message) -> Self {
        Self {
            config: &state.config,
            pool: &state.pool,
            chat: msg.chat.id.0,
            private: msg.chat.is_private(),
            #[cfg(feature = "ask")]
            human: msg
                .from
                .as_ref()
                .filter(|u| !u.is_bot)
                .and_then(|u| i64::try_from(u.id.0).ok()),
            #[cfg(feature = "ask")]
            reply: msg.reply_to_message().map(|m| m.id.0),
        }
    }
}

impl Statistics for Invocation<'_> {
    type Report = (i64, ChatStatsReportData);
    async fn report(&self, period: StatsPeriod) -> Result<Self::Report, Failure> {
        let id = self.stats_scope()?;
        let comments = cfg!(feature = "auto-comment")
            && self.config.community.first_comment.enabled
            && self
                .config
                .first_comment_route_for_chat(id)
                .next()
                .is_some();
        service::chat_stats_report_data(self.pool, id, period, comments)
            .await
            .map(|report| (id, report))
            .map_err(|_| Failure::Unavailable)
    }
}

#[cfg(feature = "ask")]
impl Conversation for Invocation<'_> {
    async fn forget(&self) -> Result<Forgotten, Failure> {
        let actor = self.human.ok_or(Failure::Denied)?;
        let config = self.config;
        let default_chat = config
            .community
            .ask
            .default_chat
            .as_deref()
            .and_then(|key| config.chat_by_key(key))
            .map(|chat| chat.config.id);
        let private_allowed =
            self.private && default_chat.is_some() && config.ask_private_user_ids.contains(&actor);
        let chat_allowed = config.chat_allows(self.chat, |chat| chat.ask);
        if !config.ask_enabled || (!private_allowed && !chat_allowed) {
            return Err(Failure::Denied);
        }
        let retrieval_scope_chat_id = self.chat;
        if !self.private
            && config
                .mcp_read_scope_for_chat(retrieval_scope_chat_id)
                .is_err()
        {
            return Ok(Forgotten::UnknownScope);
        }
        let Some(profile) = config.agent_profile.as_ref() else {
            return Err(Failure::Denied);
        };
        // Private messages are never ingested into the group read model. Their
        // memory is scoped to the actual DM chat with root 0, so /forget can never
        // resolve a coincidentally equal group message ID.
        let thread_root_message_id = if self.private {
            0
        } else if let Some(reply) = self.reply {
            let root = sqlx::query_scalar::<_, i32>(
            r#"with recursive chain(message_id, reply_to_message_id, depth) as (
                   select message_id, reply_to_message_id, 0 from telegram_messages
                   where chat_id = $1 and message_id = $2 and not is_automatic_forward
                   union all
                   select parent.message_id, parent.reply_to_message_id, child.depth + 1
                   from telegram_messages parent join chain child
                     on parent.message_id = child.reply_to_message_id
                   where parent.chat_id = $1 and not parent.is_automatic_forward and child.depth < 100
               ) select message_id from chain where reply_to_message_id is null
                 order by depth desc limit 1"#,
        )
        .bind(retrieval_scope_chat_id)
        .bind(reply)
        .fetch_optional(self.pool)
        .await;
            match root {
                Ok(Some(root)) => root,
                _ => return Ok(Forgotten::UnknownThread),
            }
        } else {
            0
        };
        let mut scope = crate::features::ask::conversation_memory::ConversationScope {
            instance_id: config.community.instance.id.clone(),
            profile_key: profile.key.clone(),
            chat_id: self.chat,
            thread_root_message_id,
            participant_user_id: actor,
            memory_epoch: 0,
        };
        scope.memory_epoch =
            crate::features::ask::conversation_memory::capture_epoch(self.pool, &scope)
                .await
                .map_err(|_| Failure::Unavailable)?;
        crate::features::ask::conversation_memory::forget_conversation(self.pool, &scope)
            .await
            .map_err(|_| Failure::Unavailable)?;
        Ok(Forgotten::Done)
    }
}

impl Invocation<'_> {
    fn stats_scope(&self) -> Result<i64, Failure> {
        let id = if self.private {
            self.config.discussion_chat_id
        } else {
            self.chat
        };
        if !self.config.chat_allows(id, |c| c.stats) {
            return Err(Failure::Denied);
        }

        Ok(id)
    }
}

use crate::features::stats::types::{
    TopMessagesReportData, TopReactedReportData, TopWordReportData,
};
use anatase_engine_api::{Ranking, Rankings};

pub(crate) enum RankingReport {
    Top(TopMessagesReportData),
    Bottom(TopMessagesReportData),
    Reactions(i64, TopReactedReportData),
    Word(TopWordReportData),
}

/// Refreshes are best effort and may run only after checking the bound scope.
pub(crate) struct RankingService<'a>(
    pub &'a Invocation<'a>,
    pub &'a teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
);

impl Rankings for RankingService<'_> {
    type Report = RankingReport;
    async fn ranking(&self, query: Ranking<'_>) -> Result<Self::Report, Failure> {
        use service::STATS_TOP_LIMIT;
        let id = self.0.stats_scope()?;
        let pool = self.0.pool;
        match query {
            Ranking::TopMessages | Ranking::BottomMessages => {
                service::refresh_top_message_users(self.1, pool, id).await;
                if query == Ranking::TopMessages {
                    service::top_messages_report_data(pool, id, STATS_TOP_LIMIT)
                        .await
                        .map(RankingReport::Top)
                } else {
                    service::bottom_messages_report_data(pool, id, STATS_TOP_LIMIT)
                        .await
                        .map(RankingReport::Bottom)
                }
            }
            Ranking::Reactions => {
                service::refresh_top_reacted_users(self.1, pool, id).await;
                service::top_reacted_report_data(pool, id, STATS_TOP_LIMIT)
                    .await
                    .map(|data| RankingReport::Reactions(id, data))
            }
            Ranking::Word(word) => service::top_word_report_data(pool, id, word, 20)
                .await
                .map(RankingReport::Word),
        }
        .map_err(|_| Failure::Unavailable)
    }
}

use std::time::Instant;

pub(crate) struct UserStatsService<'a> {
    pub engine: &'a Invocation<'a>,
    pub bot: &'a teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
    pub reply_user_id: Option<i64>,
    pub trace_id: u64,
}

impl anatase_engine_api::UserStatistics for UserStatsService<'_> {
    type Report = (
        i64,
        Option<crate::features::stats::types::UserStatsReportData>,
    );
    async fn user_report(&self, target: Option<&str>) -> Result<Self::Report, Failure> {
        let stats_scope_chat_id = self.engine.stats_scope()?;
        let pool = self.engine.pool;
        let (bot, reply_user_id, trace_id) = (self.bot, self.reply_user_id, self.trace_id);
        let profile_refresh_started = Instant::now();
        let refresh_user_id = target
            .and_then(|id| id.parse::<i64>().ok())
            .or(reply_user_id);
        if let Some(user_id) = refresh_user_id {
            service::refresh_user_profile(bot, pool, stats_scope_chat_id, user_id, trace_id).await;
        }
        log_user_stats_stage(
            trace_id,
            "profile_refresh",
            profile_refresh_started,
            if refresh_user_id.is_some() {
                "best_effort"
            } else {
                "skipped"
            },
        );

        let report_data_started = Instant::now();
        let report_data_result = service::user_stats_report_data(
            pool,
            stats_scope_chat_id,
            target,
            reply_user_id,
            trace_id,
        )
        .await;
        log_user_stats_stage(
            trace_id,
            "report_data",
            report_data_started,
            if report_data_result.is_ok() {
                "ok"
            } else {
                "error"
            },
        );
        report_data_result
            .map(|data| (stats_scope_chat_id, data))
            .map_err(|_| Failure::Unavailable)
    }
}

pub(crate) fn log_user_stats_stage(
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
