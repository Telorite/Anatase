use teloxide::prelude::*;

use crate::features::stats::report::{send_chat_stats, send_ranking, send_user_stats};
use crate::features::stats::strings::StatsStrings;
use crate::state::AppState;
use crate::telegram::commands::Command;
use anatase_commands::{Report, StatsCommand as Request};

use super::CommandContext;

fn request_from_command(command: Command) -> Request {
    match command {
        Command::UserStats(a) | Command::UserStatus(a) => Request::User(a),
        Command::Me(a) => Request::Me(a),
        Command::Status(a) => Request::Status(a),
        Command::StatsDay(a) => Request::Day(a),
        Command::StatsWeek(a) => Request::Week(a),
        Command::StatsMonth(a) => Request::Month(a),
        Command::TopMsg(a) => Request::Top(a),
        Command::BottomMsg(a) => Request::Bottom(a),
        Command::TopReact(a) => Request::Reactions(a),
        Command::TopWord(a) => Request::Word(a),
        _ => unreachable!("only statistics commands"),
    }
}

const TOPWORD_USAGE: &str = "Укажи слово, фразу, маску со звёздочкой или шаблон после -re (или --re). Например: /topword привет, как дела; /topword кот*; /topword -re кот[ыа]?";
const TOPWORD_TEMPLATE_INVALID: &str =
    "Не получилось разобрать шаблон. Пример: /topword -re кот[ыа]?";
const TOPWORD_TEMPLATE_TIMEOUT: &str = "Не успел посчитать весь архив. Попробуй позже";

fn word_usage_text(hint: &anatase_commands::WordHint) -> String {
    match hint {
        anatase_commands::WordHint::Usage => TOPWORD_USAGE.to_string(),
        anatase_commands::WordHint::RegexLike(suggestion) => {
            // The suggestion echoes typed input into an HTML reply.
            format!(
                "Для шаблона попробуй /topword -re {}",
                crate::telegram::render::escape_html(suggestion)
            )
        }
        anatase_commands::WordHint::RegexStar => {
            "Одиночная звёздочка уже значит все слова: попробуй /topword *".to_string()
        }
    }
}

fn needs_unavailable_self(request: &Request, actor: super::Actor) -> bool {
    matches!(request, Request::Me(args) if args.target.is_none()) && actor.sender_user_id.is_none()
}

pub(super) async fn dispatch(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
) -> ResponseResult<()> {
    dispatch_inner(
        bot,
        msg,
        state,
        command,
        #[cfg(feature = "turso-ops")]
        None,
    )
    .await
}

#[cfg(feature = "turso-ops")]
pub(super) async fn dispatch_native_topword(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
    key: &crate::features::stats::native_topword::Key,
) -> ResponseResult<()> {
    dispatch_inner(bot, msg, state, command, Some(key)).await
}

async fn dispatch_inner(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
    #[cfg(feature = "turso-ops")] native_key: Option<&crate::features::stats::native_topword::Key>,
) -> ResponseResult<()> {
    let request = request_from_command(command);
    let output = request.output();
    let context = CommandContext::new(bot, msg, state, output.ephemeral);
    if needs_unavailable_self(&request, context.actor) {
        return Ok(());
    }
    let Some(audience) = context.audience.0 else {
        #[cfg(feature = "turso-ops")]
        if native_key.is_some() {
            return Err(native_unavailable(
                "native topword public audience not admitted",
            ));
        }
        return Ok(());
    };
    let engine = crate::engine::Invocation::bind(context.state, msg);
    let rankings = crate::engine::RankingService(&engine, context.bot);
    let users = crate::engine::UserStatsService {
        engine: &engine,
        bot,
        reply_user_id: request.fallback(context.actor.reply_user_id, context.actor.sender_user_id),
        trace_id: crate::features::stats::report::next_trace(),
    };
    let strings = StatsStrings::for_locale(&state.config.stats_locale);
    let render = output.render;
    const TOP_USAGE: &str = "Использование: /topmsg 2d, 3w или 2m. d — дни, w — недели, m — по 30 дней. Без аргумента — весь архив.";
    #[cfg(feature = "turso-ops")]
    if let Some(key) = native_key
        && matches!(&request, Request::Reactions(_))
        && render == anatase_commands::StatsRender::Html
    {
        let stage = state
            .native_topword
            .as_ref()
            .ok_or_else(|| native_unavailable("native stats binding missing"))?;
        if !matches!(
            audience,
            crate::telegram::service_messages::MessageAudience::Public
        ) {
            return Err(native_unavailable(
                "native stats pages require public audience",
            ));
        }
        // Do not refresh/recompute current ranks when replaying a frozen
        // vector. Only the known-not-sent first attempt renders once.
        if !stage
            .has_frozen_pages(key)
            .await
            .map_err(|_| native_unavailable("native stats page batch unavailable"))?
        {
            let result = request.handle(&engine, &rankings, &users).await;
            let Ok(Report::Ranked(data @ crate::engine::RankingReport::Reactions(_, _))) = result
            else {
                return Err(native_unavailable("native reaction report unavailable"));
            };
            let pages =
                crate::features::stats::report::render_ranking_reports(&strings, data, render);
            stage
                .freeze_pages(key, pages)
                .await
                .map_err(|_| native_unavailable("native stats page freeze unavailable"))?;
        }
        return send_native_pages(bot, msg.chat.id, stage, key).await;
    }
    let result = request.handle(&engine, &rankings, &users).await;
    #[cfg(feature = "turso-ops")]
    if let Some(key) = native_key {
        use crate::features::stats::native_topword::Receipt;
        let stage = state
            .native_topword
            .as_ref()
            .ok_or_else(|| native_unavailable("native topword binding missing"))?;
        if !matches!(
            audience,
            crate::telegram::service_messages::MessageAudience::Public
        ) {
            return Err(native_unavailable(
                "native topword requires public audience",
            ));
        }
        enum PreparedReport {
            Ranking(crate::engine::RankingReport),
            Chat(i64, Box<crate::features::stats::types::ChatStatsReportData>),
            User(String),
            Hint(String),
            TimedOut,
        }
        let report = match result {
            Ok(Report::Ranked(data @ crate::engine::RankingReport::Word(_))) => {
                PreparedReport::Ranking(data)
            }
            Ok(Report::Ranked(
                data @ (crate::engine::RankingReport::Top(_)
                | crate::engine::RankingReport::Bottom(_)),
            )) => PreparedReport::Ranking(data),
            Ok(Report::Ranked(data @ crate::engine::RankingReport::Reactions(_, _)))
                if render == anatase_commands::StatsRender::Rich =>
            {
                PreparedReport::Ranking(data)
            }
            Ok(Report::Chat((scope, mut data))) => {
                crate::features::stats::report::prepare_chat_member_count(bot, scope, &mut data)
                    .await;
                PreparedReport::Chat(scope, Box::new(data))
            }
            Ok(Report::User(data)) if stage.supports_personal_reports() => PreparedReport::User(
                crate::features::stats::report::prepare_user_stats_report(
                    bot,
                    data,
                    &state.config,
                    request.target(),
                    render,
                    &strings,
                    users.trace_id,
                    &state.render_time,
                )
                .await,
            ),
            Ok(Report::WordUsage(hint)) => PreparedReport::Hint(word_usage_text(&hint)),
            Err(anatase_engine_api::Failure::InvalidQuery) => {
                PreparedReport::Hint(TOPWORD_TEMPLATE_INVALID.to_string())
            }
            Err(anatase_engine_api::Failure::TimedOut) => PreparedReport::TimedOut,
            _ => return Err(native_unavailable("native stats read unavailable")),
        };
        let attempt = stage
            .begin_sending(key)
            .await
            .map_err(|_| native_unavailable("native stats send intent unavailable"))?;
        let sent = match report {
            PreparedReport::Ranking(data) => {
                crate::features::stats::report::send_native_ranking_receipt(
                    bot,
                    msg.chat.id,
                    &strings,
                    data,
                    render,
                )
                .await
            }
            PreparedReport::Chat(scope, data) => {
                crate::features::stats::report::send_chat_stats_receipt(
                    bot,
                    msg.chat.id,
                    (scope, *data),
                    &state.render_time,
                    render,
                    &strings,
                    audience,
                )
                .await
            }
            PreparedReport::User(report) => {
                crate::features::stats::report::send_prepared_user_stats_receipt(
                    bot,
                    msg.chat.id,
                    report,
                    render,
                    audience,
                    users.trace_id,
                )
                .await
            }
            PreparedReport::Hint(text) => {
                crate::telegram::service_messages::send_html_reply(
                    bot,
                    msg.chat.id,
                    msg.id,
                    &text,
                    audience,
                )
                .await
            }
            PreparedReport::TimedOut => {
                crate::telegram::service_messages::send_html_reply(
                    bot,
                    msg.chat.id,
                    msg.id,
                    TOPWORD_TEMPLATE_TIMEOUT,
                    audience,
                )
                .await
            }
        };
        let receipt = native_receipt(msg.chat.id, &sent).await;
        stage
            .finish(key, attempt, receipt)
            .await
            .map_err(|_| native_unavailable("native topword receipt storage unavailable"))?;
        return match (sent, receipt) {
            (Ok(_), Receipt::Confirmed(_)) => Ok(()),
            (Err(e), _) => Err(e),
            _ => Err(native_unavailable("native topword delivery not verified")),
        };
    }
    match result {
        Err(anatase_engine_api::Failure::Denied) => Ok(()),
        Err(anatase_engine_api::Failure::Unavailable) => Err(teloxide::RequestError::Io(
            std::io::Error::other("statistics unavailable").into(),
        )),
        Err(anatase_engine_api::Failure::InvalidQuery) => {
            crate::telegram::service_messages::send_html_reply(
                bot,
                msg.chat.id,
                msg.id,
                TOPWORD_TEMPLATE_INVALID,
                audience,
            )
            .await
            .map(|_| ())
        }
        Err(anatase_engine_api::Failure::TimedOut) => {
            crate::telegram::service_messages::send_html_reply(
                bot,
                msg.chat.id,
                msg.id,
                TOPWORD_TEMPLATE_TIMEOUT,
                audience,
            )
            .await
            .map(|_| ())
        }
        Ok(Report::Chat(data)) => {
            send_chat_stats(
                bot,
                msg.chat.id,
                data,
                &state.render_time,
                render,
                &strings,
                audience,
            )
            .await
        }
        Ok(Report::Ranked(data)) => {
            send_ranking(bot, msg.chat.id, &strings, data, render, audience).await
        }
        Ok(Report::User(data)) => {
            send_user_stats(
                bot,
                msg.chat.id,
                data,
                &state.config,
                request.target(),
                users.reply_user_id,
                render,
                &strings,
                audience,
                users.trace_id,
                &state.render_time,
            )
            .await
        }
        Ok(Report::WordUsage(hint)) => {
            let text = word_usage_text(&hint);
            crate::telegram::service_messages::send_html_reply(
                bot,
                msg.chat.id,
                msg.id,
                &text,
                audience,
            )
            .await
            .map(|_| ())
        }
        Ok(Report::TopUsage) => crate::telegram::service_messages::send_html_reply(
            bot,
            msg.chat.id,
            msg.id,
            TOP_USAGE,
            audience,
        )
        .await
        .map(|_| ()),
    }
}

#[cfg(feature = "turso-ops")]
async fn native_receipt(
    chat: ChatId,
    sent: &ResponseResult<Message>,
) -> crate::features::stats::native_topword::Receipt {
    use crate::features::stats::native_topword::Receipt;
    match sent {
        Ok(m) if m.chat.id == chat && m.id.0 == 0 => Receipt::AcceptedUnaddressable,
        Ok(m) if m.chat.id == chat && m.id.0 > 0 => {
            if crate::telegram::archive::committed().await {
                Receipt::Confirmed(m.id.0)
            } else {
                Receipt::Unknown
            }
        }
        Ok(_) => Receipt::Unknown,
        Err(teloxide::RequestError::RetryAfter(seconds)) => {
            Receipt::RetryAfter(i64::from(seconds.seconds()))
        }
        Err(e)
            if crate::telegram::service_messages::delivery_outcome_is_unknown(e)
                || matches!(
                    e,
                    teloxide::RequestError::Api(teloxide::errors::ApiError::Unknown(_))
                ) =>
        {
            Receipt::Unknown
        }
        Err(_) => Receipt::Rejected,
    }
}

#[cfg(feature = "turso-ops")]
async fn send_native_pages(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat: ChatId,
    stage: &crate::features::stats::native_topword::NativeTopWordStage,
    key: &crate::features::stats::native_topword::Key,
) -> ResponseResult<()> {
    use crate::features::stats::native_topword::{PageClaim, PageFinish};
    loop {
        match stage
            .next_page(key)
            .await
            .map_err(|_| native_unavailable("native stats page claim unavailable"))?
        {
            PageClaim::Deferred => {
                return Err(native_unavailable(
                    "native stats page retry deadline pending",
                ));
            }
            // Recovery quarantined a previously sending page. The inbox
            // terminal failure is durable, not a confirmed delivery.
            PageClaim::Terminal => return Ok(()),
            PageClaim::Send {
                ordinal,
                attempt,
                html,
            } => {
                let sent = crate::telegram::render::send_html(bot, chat, html).await;
                let receipt = native_receipt(chat, &sent).await;
                let finish = stage
                    .finish_page(key, ordinal, attempt, receipt)
                    .await
                    .map_err(|_| native_unavailable("native stats page receipt unavailable"))?;
                match finish {
                    PageFinish::Complete => return Ok(()),
                    PageFinish::Continue => continue,
                    PageFinish::Stopped => {
                        return match sent {
                            Err(e) => Err(e),
                            _ => Err(native_unavailable(
                                "native stats page delivery not verified",
                            )),
                        };
                    }
                }
            }
        }
    }
}

#[cfg(feature = "turso-ops")]
fn native_unavailable(msg: &'static str) -> teloxide::RequestError {
    teloxide::RequestError::Io(std::io::Error::other(msg).into())
}

#[cfg(test)]
use anatase_commands::StatsRender;
#[cfg(test)]
/// Resolve explicit target, fallback user and render for the `/userstats`
/// family. `force_self` (`/me`) ignores the reply author: without an explicit
/// target the command always describes its sender.
fn resolve_user_stats_target(
    args: crate::telegram::commands::UserStatsArgs,
    reply_user_id: Option<i64>,
    sender_user_id: Option<i64>,
    force_self: bool,
) -> (Option<String>, Option<i64>, StatsRender) {
    let cmd = if force_self {
        Request::Me(args)
    } else {
        Request::User(args)
    };
    (
        cmd.target().map(str::to_owned),
        cmd.fallback(reply_user_id, sender_user_id),
        cmd.output().render,
    )
}

#[cfg(test)]
mod tests {
    use super::resolve_user_stats_target;
    use crate::features::stats::types::StatsRender;

    #[test]
    fn telegram_reply_targets_me_sender_and_userstats_reply_author() {
        use super::super::{Actor, ReadOnlyRoute, route_kind};
        use crate::telegram::commands::Command;
        use teloxide::types::Message;
        use teloxide::utils::command::BotCommands;

        let chat = serde_json::json!({"id":-100111,"type":"supergroup","title":"fixture"});
        for (text, explicit, target) in [
            ("/me", None, Some(11)),
            ("/me@fixturebot -p", None, Some(11)),
            ("/userstats", None, Some(22)),
            ("/userstatus", None, Some(22)),
            ("/me @explicit", Some("@explicit"), Some(11)),
            ("/userstats 33", Some("33"), Some(22)),
        ] {
            let msg: Message = serde_json::from_value(serde_json::json!({
                "message_id":10,"date":1700000000,"chat":chat,"text":text,
                "from":{"id":11,"is_bot":false,"first_name":"sender"},
                "reply_to_message":{"message_id":9,"date":1699999999,"chat":chat,
                    "from":{"id":22,"is_bot":false,"first_name":"reply"},"text":"fixture"}
            }))
            .unwrap();
            let command = Command::parse(msg.text().unwrap(), "fixturebot").unwrap();
            assert_eq!(route_kind(&command), Some(ReadOnlyRoute::Statistics));
            let request = super::request_from_command(command);
            let actor = Actor::from_message(&msg);
            assert_eq!(request.target(), explicit);
            assert_eq!(
                request.fallback(actor.reply_user_id, actor.sender_user_id),
                target
            );
        }
    }

    #[test]
    fn stats_actor_does_not_identify_compatibility_sender_on_behalf_of_chat() {
        use super::super::{Actor, ReadOnlyRoute, route_kind};
        use crate::telegram::commands::Command;
        use teloxide::{types::Message, utils::command::BotCommands};

        let chat = serde_json::json!({"id":-100111,"type":"supergroup","title":"fixture"});
        let person = serde_json::json!({"id":11,"is_bot":false,"first_name":"sender"});
        let compatibility = serde_json::json!({"id":1087968824,"is_bot":true,"first_name":"Group","username":"GroupAnonymousBot"});
        for (text, sender_on_behalf, sender_absent, reply_on_behalf, expected) in [
            ("/me", true, false, false, None),
            ("/me@fixturebot -p", true, true, false, None),
            ("/me -p", false, true, false, None),
            ("/me 33 -e", true, false, false, None),
            ("/userstats", false, false, true, Some(11)),
            ("/userstatus@fixturebot", true, false, true, None),
        ] {
            let mut reply = serde_json::json!({
                "message_id":9, "date":1699999999, "chat":chat, "text":"fixture",
                "from":if reply_on_behalf { compatibility.clone() } else { person.clone() },
            });
            if reply_on_behalf {
                reply["sender_chat"] = chat.clone();
            }
            let mut message = serde_json::json!({
                "message_id":10, "date":1700000000, "chat":chat, "text":text, "reply_to_message":reply,
            });
            if !sender_absent {
                message["from"] = if sender_on_behalf {
                    compatibility.clone()
                } else {
                    person.clone()
                };
            }
            if sender_on_behalf {
                message["sender_chat"] = chat.clone();
            }
            let message: Message = serde_json::from_value(message).unwrap();
            let command = Command::parse(message.text().unwrap(), "fixturebot").unwrap();
            assert_eq!(route_kind(&command), Some(ReadOnlyRoute::Statistics));
            let request = super::request_from_command(command);
            let actor = Actor::from_message(&message);
            assert_eq!(
                request.fallback(actor.reply_user_id, actor.sender_user_id),
                expected,
                "{text}"
            );
            assert_eq!(request.target(), (text == "/me 33 -e").then_some("33"));
            let skip = matches!(text, "/me" | "/me@fixturebot -p" | "/me -p");
            assert_eq!(
                super::needs_unavailable_self(&request, actor),
                skip,
                "{text}"
            );
        }
    }

    #[test]
    fn me_without_target_ignores_reply_author() {
        let (target, fallback, render) =
            resolve_user_stats_target("".parse().unwrap(), Some(111), Some(222), true);
        assert_eq!(target, None);
        assert_eq!(fallback, Some(222));
        assert_eq!(render, StatsRender::Rich);
    }

    #[test]
    fn userstats_without_target_uses_reply_author() {
        let (target, fallback, _) =
            resolve_user_stats_target("".parse().unwrap(), Some(111), Some(222), false);
        assert_eq!(target, None);
        assert_eq!(fallback, Some(111));
    }

    #[test]
    fn me_with_explicit_target_keeps_target_and_flags() {
        let (target, fallback, render) =
            resolve_user_stats_target("333 -p".parse().unwrap(), Some(111), Some(222), true);
        assert_eq!(target.as_deref(), Some("333"));
        assert_eq!(fallback, Some(222));
        assert_eq!(render, StatsRender::Html);
    }

    #[test]
    fn me_with_only_flags_uses_sender() {
        let (target, fallback, render) =
            resolve_user_stats_target("-p -e".parse().unwrap(), None, Some(222), true);
        assert_eq!(target, None);
        assert_eq!(fallback, Some(222));
        assert_eq!(render, StatsRender::Html);
    }

    #[test]
    fn topword_hint_texts_distinguish_usage_regex_and_star() {
        use anatase_commands::WordHint;
        assert_eq!(
            super::word_usage_text(&WordHint::RegexLike("[а-яё]+".to_string())),
            "Для шаблона попробуй /topword -re [а-яё]+"
        );
        let escaped = super::word_usage_text(&WordHint::RegexLike("[<b>]+".to_string()));
        assert!(escaped.contains("[&lt;b&gt;]+"), "{escaped}");
        assert!(!escaped.contains("<b>"), "{escaped}");
        let star = super::word_usage_text(&WordHint::RegexStar);
        assert!(star.contains("/topword *"), "{star}");
        let usage = super::word_usage_text(&WordHint::Usage);
        assert!(usage.contains("/topword"), "{usage}");
        assert!(usage.contains("-re (или --re)"), "{usage}");
        assert!(usage.contains("кот*"), "{usage}");
        // The aborted-scan text is the specification's exact reply and is
        // not the empty-result or usage text.
        assert_eq!(
            super::TOPWORD_TEMPLATE_TIMEOUT,
            "Не успел посчитать весь архив. Попробуй позже"
        );
        assert!(super::TOPWORD_TEMPLATE_INVALID.contains("/topword -re "));
        assert_ne!(super::TOPWORD_TEMPLATE_TIMEOUT, usage);
    }
}
