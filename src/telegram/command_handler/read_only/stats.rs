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

fn needs_unavailable_self(request: &Request, actor: super::Actor) -> bool {
    matches!(request, Request::Me(args) if args.target.is_none()) && actor.sender_user_id.is_none()
}

pub(super) async fn dispatch(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
) -> ResponseResult<()> {
    let request = request_from_command(command);
    let output = request.output();
    let context = CommandContext::new(bot, msg, state, output.ephemeral);
    if needs_unavailable_self(&request, context.actor) {
        return Ok(());
    }
    let Some(audience) = context.audience.0 else {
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
    const USAGE: &str =
        "Использование: /topword слово или фраза. Ищет целые слова без учёта регистра.";
    match request.handle(&engine, &rankings, &users).await {
        Err(anatase_engine_api::Failure::Denied) => Ok(()),
        Err(anatase_engine_api::Failure::Unavailable) => Err(teloxide::RequestError::Io(
            std::io::Error::other("statistics unavailable").into(),
        )),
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
        Ok(usage @ (Report::WordUsage | Report::TopUsage)) => {
            crate::telegram::service_messages::send_html_reply(
                bot,
                msg.chat.id,
                msg.id,
                if matches!(usage, Report::TopUsage) {
                    TOP_USAGE
                } else {
                    USAGE
                },
                audience,
            )
            .await
            .map(|_| ())
        }
    }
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
}
