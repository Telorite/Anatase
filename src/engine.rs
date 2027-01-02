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
    failure: std::sync::Mutex<Option<anyhow::Error>>,
    config: &'a Config,
    pool: Option<&'a sqlx::PgPool>,
    chat: i64,
    private: bool,
    #[cfg(any(feature = "ask", feature = "turso-ops"))]
    human: Option<i64>,
    #[cfg(feature = "ask")]
    reply: Option<i32>,
    native_archive: bool,
    #[cfg(feature = "turso-ops")]
    native_topword: Option<&'a crate::features::stats::native_topword::NativeTopWordStage>,
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    native_ask: Option<&'a crate::features::ask::native_stage::NativeAskStage>,
}

impl<'a> Invocation<'a> {
    pub(crate) fn bind(state: &'a crate::state::AppState, msg: &teloxide::types::Message) -> Self {
        Self {
            failure: Default::default(),
            config: &state.config,
            pool: state.archive_ingress.postgres_pool(),
            chat: msg.chat.id.0,
            private: msg.chat.is_private(),
            #[cfg(any(feature = "ask", feature = "turso-ops"))]
            human: msg
                .from
                .as_ref()
                .filter(|u| !u.is_bot)
                .and_then(|u| i64::try_from(u.id.0).ok()),
            #[cfg(feature = "ask")]
            reply: msg.reply_to_message().map(|m| m.id.0),
            native_archive: state.archive_ingress.is_native(),
            #[cfg(feature = "turso-ops")]
            native_topword: state.native_topword.as_deref(),
            #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
            native_ask: state.native_ask.as_deref(),
        }
    }
}

impl Statistics for Invocation<'_> {
    type Report = (i64, ChatStatsReportData);
    async fn report(&self, period: StatsPeriod) -> Result<Self::Report, Failure> {
        let id = self.stats_scope()?;
        if self.native_archive {
            #[cfg(feature = "turso-ops")]
            if let Some(stage) = self.native_topword {
                if self.private || self.chat != id || self.human.is_none_or(|u| u <= 0) {
                    return Err(Failure::Denied);
                }
                if self.comments_enabled(id) {
                    return Err(Failure::Unavailable);
                }
                return stage
                    .chat_stats(id, period)
                    .await
                    .map(|report| (id, report))
                    .map_err(|cause| self.unavailable("native_chat_report", cause));
            }
            return Err(Failure::Unavailable);
        }
        let comments = self.comments_enabled(id);
        service::chat_stats_report_data(
            self.pool.ok_or(Failure::Unavailable)?,
            id,
            period,
            comments,
        )
        .await
        .map(|report| (id, report))
        .map_err(|cause| self.unavailable("chat_report", cause))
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
        if self.native_archive {
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            if let Some(stage) = self.native_ask {
                if self.private || stage.scope.discussion_chat_id() != self.chat {
                    return Err(Failure::Denied);
                }
                // Native reply-thread projection is not qualified. Never
                // query PostgreSQL or silently reset the no-reply bucket.
                if self.reply.is_some() {
                    return Ok(Forgotten::UnknownThread);
                }
                let mut scope = crate::features::ask::conversation_memory::ConversationScope {
                    instance_id: config.community.instance.id.clone(),
                    profile_key: profile.key.clone(),
                    chat_id: self.chat,
                    thread_root_message_id: 0,
                    participant_user_id: actor,
                    memory_epoch: 0,
                };
                let memory = stage
                    .memory_for(&scope, actor)
                    .await
                    .map_err(|cause| self.unavailable("native_forget_scope", cause))?;
                scope.memory_epoch = memory
                    .capture_epoch(&scope)
                    .await
                    .map_err(|cause| self.unavailable("native_capture_epoch", cause))?;
                memory
                    .forget_conversation(&scope)
                    .await
                    .map_err(|cause| self.unavailable("native_forget", cause))?;
                return Ok(Forgotten::Done);
            }
            return Err(Failure::Unavailable);
        }
        // Private messages are never ingested into the group read model. Their
        // memory is scoped to the actual DM chat with root 0, so /forget can never
        // resolve a coincidentally equal group message ID.
        let pool = self.pool.ok_or(Failure::Unavailable)?;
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
        .fetch_optional(pool)
        .await;
            match root {
                Ok(Some(root)) => root,
                Ok(None) => return Ok(Forgotten::UnknownThread),
                Err(error) => {
                    self.unavailable("thread_root", error);
                    return Ok(Forgotten::UnknownThread);
                }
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
        scope.memory_epoch = crate::features::ask::conversation_memory::capture_epoch(pool, &scope)
            .await
            .map_err(|cause| self.unavailable("capture_epoch", cause))?;
        crate::features::ask::conversation_memory::forget_conversation(pool, &scope)
            .await
            .map_err(|cause| self.unavailable("forget", cause))?;
        Ok(Forgotten::Done)
    }
}

impl Invocation<'_> {
    fn comments_enabled(&self, id: i64) -> bool {
        cfg!(feature = "auto-comment")
            && self.config.community.first_comment.enabled
            && self
                .config
                .first_comment_route_for_chat(id)
                .next()
                .is_some()
    }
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
use anatase_engine_api::{Ranking, Rankings, WordQuery};

pub(crate) enum RankingReport {
    Top(TopMessagesReportData),
    Bottom(TopMessagesReportData),
    Reactions(i64, TopReactedReportData),
    Word(TopWordReportData),
}

/// Starting scan budget for template `/topword` queries from the design:
/// one shared deadline covers the database read and the Rust counting.
/// Ordinary phrases keep their single-SQL path and have no deadline here.
pub(crate) const TOPWORD_TEMPLATE_DEADLINE_SECS: u64 = 10;

static TEMPLATE_SCANS_IN_FLIGHT: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashSet<i64>>,
> = std::sync::OnceLock::new();

fn template_scans_in_flight() -> &'static std::sync::Mutex<std::collections::HashSet<i64>> {
    TEMPLATE_SCANS_IN_FLIGHT.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

pub(crate) struct TemplateScanGuard(i64);

/// One heavy template scan per chat at a time. A concurrent second scan
/// for the same chat is reported like an expired budget (retry later),
/// never queued unboundedly behind the first.
fn acquire_template_scan(chat: i64) -> Option<TemplateScanGuard> {
    let mut in_flight = template_scans_in_flight()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !in_flight.insert(chat) {
        return None;
    }
    Some(TemplateScanGuard(chat))
}

impl Drop for TemplateScanGuard {
    fn drop(&mut self) {
        let mut in_flight = template_scans_in_flight()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        in_flight.remove(&self.0);
    }
}

impl RankingService<'_> {
    fn template_deadline(&self) -> std::time::Instant {
        std::time::Instant::now() + std::time::Duration::from_secs(TOPWORD_TEMPLATE_DEADLINE_SECS)
    }
}

/// Deadline expiry is a retryable participant outcome; every other cause
/// keeps the existing scoped-diagnostics unavailable path.
fn map_template_error(
    invocation: &Invocation<'_>,
    operation: &'static str,
    cause: anyhow::Error,
) -> Failure {
    if cause
        .downcast_ref::<crate::features::stats::word_pattern::InvalidTemplate>()
        .is_some()
    {
        Failure::InvalidQuery
    } else if cause
        .downcast_ref::<crate::features::stats::word_pattern::TemplateTimedOut>()
        .is_some()
    {
        Failure::TimedOut
    } else {
        invocation.unavailable(operation, cause)
    }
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
        if self.0.native_archive {
            #[cfg(feature = "turso-ops")]
            if let Some(stage) = self.0.native_topword {
                if self.0.private || self.0.chat != id || self.0.human.is_none_or(|u| u <= 0) {
                    return Err(Failure::Denied);
                }
                return match query {
                    Ranking::Word(query) => {
                        if let WordQuery::Phrase(word) = query {
                            stage
                                .rows(id, word, 20)
                                .await
                                .map(|rows| {
                                    RankingReport::Word(service::top_word_report(rows, word))
                                })
                                .map_err(|cause| self.0.unavailable("native_topword", cause))
                        } else {
                            match acquire_template_scan(id) {
                                None => Err(Failure::TimedOut),
                                Some(_guard) => {
                                    let deadline = self.template_deadline();
                                    let remaining = deadline
                                        .checked_duration_since(std::time::Instant::now())
                                        .ok_or(Failure::TimedOut)?;
                                    match tokio::time::timeout(
                                        remaining,
                                        stage.rows_template(id, &query, 20, deadline),
                                    )
                                    .await
                                    {
                                        Err(_) => Err(Failure::TimedOut),
                                        Ok(result) => result
                                            .map(|rows| {
                                                RankingReport::Word(
                                                    service::top_word_report_with_kind(
                                                        rows,
                                                        query.display(),
                                                        crate::features::stats::word_pattern::WordPattern::kind_of(
                                                            &query,
                                                        ),
                                                    ),
                                                )
                                            })
                                            .map_err(|cause| {
                                                map_template_error(
                                                    self.0,
                                                    "native_topword",
                                                    cause,
                                                )
                                            }),
                                    }
                                }
                            }
                        }
                    }
                    Ranking::TopMessages | Ranking::BottomMessages => {
                        let ascending = query == Ranking::BottomMessages;
                        stage
                            .ranked_all_rows(id, STATS_TOP_LIMIT, ascending, self.1, self.0.config)
                            .await
                            .map(|rows| {
                                let report = service::ranked_message_report(rows, None);
                                if ascending {
                                    RankingReport::Bottom(report)
                                } else {
                                    RankingReport::Top(report)
                                }
                            })
                            .map_err(|cause| self.0.unavailable("native_alltime_ranking", cause))
                    }
                    Ranking::TopMessagesSince(period) => stage
                        .ranked_period_rows(id, period, STATS_TOP_LIMIT)
                        .await
                        .map(|rows| {
                            RankingReport::Top(service::ranked_message_report(rows, Some(period)))
                        })
                        .map_err(|cause| self.0.unavailable("native_topmsg_period", cause)),
                    Ranking::Reactions => stage
                        .reacted_rows(id, STATS_TOP_LIMIT, self.1, self.0.config)
                        .await
                        .map(|rows| RankingReport::Reactions(id, service::top_reacted_report(rows)))
                        .map_err(|cause| self.0.unavailable("native_topreact", cause)),
                };
            }
            return Err(Failure::Unavailable);
        }
        let pool = self.0.pool.ok_or(Failure::Unavailable)?;
        if let Ranking::Word(query) = query {
            if let WordQuery::Phrase(word) = query {
                return service::top_word_report_data(pool, id, word, 20)
                    .await
                    .map(RankingReport::Word)
                    .map_err(|cause| self.0.unavailable("ranking", cause));
            }
            let _guard = acquire_template_scan(id).ok_or(Failure::TimedOut)?;
            let deadline = self.template_deadline();
            let remaining = deadline
                .checked_duration_since(std::time::Instant::now())
                .ok_or(Failure::TimedOut)?;
            // The budget also caps a database read that never yields a
            // batch; cooperative checks inside the scan abort earlier
            // when rows and counting are the slow part.
            return match tokio::time::timeout(
                remaining,
                service::top_word_template_report_data(pool, id, &query, 20, deadline),
            )
            .await
            {
                Err(_) => Err(Failure::TimedOut),
                Ok(result) => result
                    .map(RankingReport::Word)
                    .map_err(|cause| map_template_error(self.0, "ranking", cause)),
            };
        }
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
            Ranking::TopMessagesSince(period) => {
                service::top_messages_since_report_data(pool, id, STATS_TOP_LIMIT, period)
                    .await
                    .map(RankingReport::Top)
            }
            Ranking::Reactions => {
                service::refresh_top_reacted_users(self.1, pool, id).await;
                service::top_reacted_report_data(pool, id, STATS_TOP_LIMIT)
                    .await
                    .map(|data| RankingReport::Reactions(id, data))
            }
            Ranking::Word(_) => unreachable!("word queries are handled above"),
        }
        .map_err(|cause| self.0.unavailable("ranking", cause))
    }
}

use std::time::Instant;

pub(crate) struct UserStatsService<'a> {
    pub engine: &'a Invocation<'a>,
    pub bot: &'a teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
    pub reply_user_id: Option<i64>,
    pub trace_id: u64,
}

// A username is resolved by the scoped alias lookup in the report.  Until
// then never hydrate the sender/reply author in place of that explicit target.
pub(crate) fn user_stats_refresh_target(
    target: Option<&str>,
    fallback: Option<i64>,
) -> Option<i64> {
    match target {
        None => fallback,
        Some(explicit) => explicit.trim().trim_start_matches('@').parse().ok(),
    }
}

#[cfg(test)]
#[test]
fn explicit_stats_username_does_not_refresh_unrelated_fallback() {
    assert_eq!(user_stats_refresh_target(None, Some(11)), Some(11));
    assert_eq!(user_stats_refresh_target(Some("33"), Some(22)), Some(33));
    assert_eq!(user_stats_refresh_target(Some("@explicit"), Some(22)), None);
}

impl anatase_engine_api::UserStatistics for UserStatsService<'_> {
    type Report = (
        i64,
        Option<crate::features::stats::types::UserStatsReportData>,
    );
    async fn user_report(&self, target: Option<&str>) -> Result<Self::Report, Failure> {
        let stats_scope_chat_id = self.engine.stats_scope()?;
        let metrics = service::UserMetrics {
            comments: self.engine.comments_enabled(stats_scope_chat_id),
            #[cfg(feature = "manual-moderation")]
            moderation: self
                .engine
                .config
                .manual_moderation_enabled_for_chat(stats_scope_chat_id),
            #[cfg(not(feature = "manual-moderation"))]
            moderation: false,
        };
        if self.engine.native_archive {
            #[cfg(feature = "turso-ops")]
            if let Some(stage) = self
                .engine
                .native_topword
                .filter(|s| s.supports_personal_reports())
            {
                if self.engine.private
                    || self.engine.chat != stats_scope_chat_id
                    || self.engine.human.is_none_or(|u| u <= 0)
                {
                    return Err(Failure::Denied);
                }
                let started = Instant::now();
                let report = stage
                    .user_report(
                        stats_scope_chat_id,
                        target,
                        self.reply_user_id,
                        self.bot,
                        self.engine.config,
                        metrics,
                    )
                    .await;
                log_user_stats_stage(
                    self.trace_id,
                    "native_report_data",
                    started,
                    if report.is_ok() { "ok" } else { "error" },
                );
                return report
                    .map(|data| (stats_scope_chat_id, data))
                    .map_err(|cause| self.engine.unavailable("native_user_report", cause));
            }
            return Err(Failure::Unavailable);
        }
        let pool = self.engine.pool.ok_or(Failure::Unavailable)?;
        let (bot, reply_user_id, trace_id) = (self.bot, self.reply_user_id, self.trace_id);
        let profile_refresh_started = Instant::now();
        let refresh_user_id = user_stats_refresh_target(target, reply_user_id);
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
            metrics,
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
            .map_err(|cause| self.engine.unavailable("user_report", cause))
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

impl Invocation<'_> {
    fn unavailable(&self, operation: &'static str, cause: impl Into<anyhow::Error>) -> Failure {
        // Keep the real typed chain local to this invocation. Neither the
        // engine-api error nor ordinary tracing fields expose database values.
        let error = cause.into().context(operation);
        diagnose(operation, &error);
        *self.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
        Failure::Unavailable
    }
}

pub(crate) fn diagnose(operation: &'static str, cause: &anyhow::Error) {
    let sql = cause.downcast_ref::<sqlx::Error>();
    let class = match sql {
        Some(sqlx::Error::Database(_)) => "database",
        Some(sqlx::Error::PoolClosed) => "pool_closed",
        Some(sqlx::Error::PoolTimedOut) => "pool_timeout",
        Some(sqlx::Error::RowNotFound) => "missing_row",
        Some(sqlx::Error::Io(_)) => "database_io",
        Some(sqlx::Error::ColumnDecode { .. }) => "column_decode",
        Some(_) => "sqlx",
        None => "application",
    };
    let code = sql
        .and_then(sqlx::Error::as_database_error)
        .and_then(|db| db.code());
    let io = cause
        .chain()
        .find_map(|e| e.downcast_ref::<std::io::Error>().map(|e| e.kind()));
    let pg = sql
        .and_then(sqlx::Error::as_database_error)
        .and_then(|db| db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>());
    // Do not log server detail, query arguments, raw causes or request URLs.
    let table = pg.and_then(|e| e.table());
    let column = pg.and_then(|e| e.column());
    let constraint = pg.and_then(|e| e.constraint());
    tracing::error!(target:"anatase::engine",operation,class,?code,?io,?table,?column,?constraint,depth=cause.chain().count(),"scoped operation failed");
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "ask")]
    #[tokio::test]
    async fn unavailable_thread_returns_the_safe_no_mutation_response() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .unwrap();
        pool.close().await;
        let mut config = crate::config::test_config();
        config.ask_enabled = true;
        config.discussion_chat_id = -1002;
        config.agent_profile = Some(crate::features::ask::profile::AgentProfile {
            key: "test".to_string(),
            identity: "Custom".to_string(),
            display_name: "Custom".to_string(),
            community_context: "Test".to_string(),
            system_prompt: "prompt".to_string(),
            response_style: String::new(),
            capability_document: None,
            model_route: "ask".to_string(),
            tool_allowlist: Vec::new(),
            budgets: crate::llm::profiles::AgentBudgets {
                max_steps: 1,
                max_tool_calls: 1,
                action_timeout_sec: 1,
                total_timeout_sec: 1,
                max_output_tokens: 1,
            },
            memory: crate::llm::profiles::AgentMemoryConfig {
                enabled: false,
                ..crate::llm::profiles::AgentMemoryConfig::default()
            },
        });
        let state = crate::state::AppState::new(pool, config);
        let msg=serde_json::from_value(serde_json::json!({"message_id":7,"date":1,"chat":{"id":-1002,"type":"supergroup","title":"fixture"},"from":{"id":123,"is_bot":false,"first_name":"test"},"text":"/forget","reply_to_message":{"message_id":5,"date":1,"chat":{"id":-1002,"type":"supergroup"},"text":"test"}})).unwrap();
        let invocation = Invocation::bind(&state, &msg);
        assert!(invocation.pool.is_some_and(|pool| pool.is_closed()));
        assert!(matches!(
            invocation.forget().await,
            Ok(Forgotten::UnknownThread)
        ));
        let failure = invocation.failure.lock().unwrap();
        assert_eq!(failure.as_ref().unwrap().to_string(), "thread_root");
    }

    #[tokio::test]
    async fn closed_database_preserves_cause_only_in_bound_diagnostics() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .unwrap();
        pool.close().await;
        let state = crate::state::AppState::new(pool, crate::config::test_config());
        let msg=serde_json::from_value(serde_json::json!({"message_id":7,"date":1,"chat":{"id":-1002,"type":"supergroup","title":"fixture"},"text":"/status"})).unwrap();
        let invocation = Invocation::bind(&state, &msg);
        assert!(invocation.pool.is_some_and(|pool| pool.is_closed()));
        assert!(matches!(
            invocation.report(StatsPeriod::Day).await,
            Err(Failure::Unavailable)
        ));
        let cause = invocation.failure.lock().unwrap().take().unwrap();
        assert_eq!(cause.to_string(), "chat_report");
        assert!(matches!(
            cause.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::PoolClosed)
        ));
        assert_eq!(format!("{:?}", Failure::Unavailable), "Unavailable");
        invocation.unavailable("another", sqlx::Error::RowNotFound);
        assert_eq!(
            invocation
                .failure
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .to_string(),
            "another"
        );
    }

    #[test]
    fn template_scan_guard_allows_one_heavy_scan_per_chat() {
        let chat = -9_424_242;
        let other = -5_151_515;
        let first = acquire_template_scan(chat).expect("first scan admitted");
        assert!(
            acquire_template_scan(chat).is_none(),
            "second scan for the same chat"
        );
        let second = acquire_template_scan(other).expect("another chat admitted");
        drop(second);
        drop(first);
        assert!(
            acquire_template_scan(chat).is_some(),
            "the slot is released with the guard"
        );
    }

    #[tokio::test]
    async fn template_error_mapping_separates_timeout_from_unavailable() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .unwrap();
        let state = crate::state::AppState::new(pool, crate::config::test_config());
        let msg=serde_json::from_value(serde_json::json!({"message_id":7,"date":1,"chat":{"id":-1002,"type":"supergroup","title":"fixture"},"text":"/topword *"})).unwrap();
        let invocation = Invocation::bind(&state, &msg);
        let timed_out = map_template_error(
            &invocation,
            "ranking",
            anyhow::Error::new(crate::features::stats::word_pattern::TemplateTimedOut),
        );
        assert_eq!(timed_out, Failure::TimedOut);
        let invalid = map_template_error(
            &invocation,
            "ranking",
            anyhow::Error::new(crate::features::stats::word_pattern::InvalidTemplate),
        );
        assert_eq!(invalid, Failure::InvalidQuery);
        let unavailable =
            map_template_error(&invocation, "ranking", anyhow::anyhow!("database gone"));
        assert_eq!(unavailable, Failure::Unavailable);
    }
}
