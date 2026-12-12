use teloxide::prelude::*;

use crate::features::stats::report::{send_chat_stats, send_ranking, send_user_stats};
use crate::features::stats::strings::StatsStrings;
use crate::features::stats::types::{StatsPeriod, StatsRender};
use crate::state::AppState;
use crate::telegram::commands::Command;

use super::CommandContext;

pub(super) async fn dispatch(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
) -> ResponseResult<()> {
    let ephemeral = match &command {
        Command::UserStats(a) | Command::UserStatus(a) | Command::Me(a) => a.ephemeral,
        Command::Status(a) => a.output.ephemeral,
        Command::TopWord(a) => a.output.ephemeral,
        Command::StatsDay(a)
        | Command::StatsWeek(a)
        | Command::StatsMonth(a)
        | Command::TopMsg(a)
        | Command::TopReact(a)
        | Command::BottomMsg(a) => a.ephemeral,
        _ => unreachable!("only stats commands are routed here"),
    };
    let context = CommandContext::new(bot, msg, state, ephemeral);
    let engine = crate::engine::Invocation::bind(state, msg);

    let strings = StatsStrings::for_locale(&context.state.config.stats_locale);

    let report = match &command {
        Command::StatsDay(args) => Some((StatsPeriod::Day, args.render)),
        Command::StatsWeek(args) => Some((StatsPeriod::Week, args.render)),
        Command::StatsMonth(args) => Some((StatsPeriod::Month, args.render)),
        Command::Status(args) => Some((args.period, args.output.render)),
        _ => None,
    };
    if let Some((period, render)) = report {
        if let Some(audience) = context.audience.0
            && let Some(sent) = send_chat_stats(
                bot,
                msg.chat.id,
                &engine,
                &state.render_time,
                period,
                render,
                &strings,
                Some(audience),
            )
            .await?
        {
            crate::telegram::archive::confirmed(state, &sent, msg.chat.id.0, audience).await;
        }
        return Ok(());
    }

    use anatase_engine_api::Ranking;
    let ranking = match &command {
        Command::TopMsg(args) => Some((Ranking::TopMessages, args.render)),
        Command::BottomMsg(args) => Some((Ranking::BottomMessages, args.render)),
        Command::TopReact(args) => Some((Ranking::Reactions, args.render)),
        Command::TopWord(args) => {
            let Some(word) = args.word.as_deref() else {
                if let Some(audience) = context.audience.0 {
                    crate::telegram::service_messages::send_html_reply(bot,msg.chat.id,msg.id,
                    "Использование: /topword <слово> [-r|-p] [-e]. Ищет отдельные вхождения без учета регистра.",audience).await?;
                }
                return Ok(());
            };
            Some((Ranking::Word(word), args.output.render))
        }
        _ => None,
    };
    if let Some((query, render)) = ranking {
        return send_ranking(
            bot,
            msg.chat.id,
            state,
            &engine,
            query,
            render,
            context.audience.0,
        )
        .await;
    }
    match command {
        Command::UserStats(_target) | Command::UserStatus(_target) => {
            let (target, fallback_user_id, render) = resolve_user_stats_target(
                _target,
                context.actor.reply_user_id,
                context.actor.sender_user_id,
                false,
            );
            send_user_stats(
                context.bot,
                msg.chat.id,
                &engine,
                &context.state.config,
                target.as_deref(),
                fallback_user_id,
                render,
                &strings,
                context.audience.0,
            )
            .await?;
        }
        Command::Me(_target) => {
            let (target, fallback_user_id, render) = resolve_user_stats_target(
                _target,
                context.actor.reply_user_id,
                context.actor.sender_user_id,
                true,
            );
            send_user_stats(
                context.bot,
                msg.chat.id,
                &engine,
                &context.state.config,
                target.as_deref(),
                fallback_user_id,
                render,
                &strings,
                context.audience.0,
            )
            .await?;
        }
        _ => unreachable!("only stats commands are routed here"),
    }
    Ok(())
}

/// Resolve explicit target, fallback user and render for the `/userstats`
/// family. `force_self` (`/me`) ignores the reply author: without an explicit
/// target the command always describes its sender.
fn resolve_user_stats_target(
    args: crate::telegram::commands::UserStatsArgs,
    reply_user_id: Option<i64>,
    sender_user_id: Option<i64>,
    force_self: bool,
) -> (Option<String>, Option<i64>, StatsRender) {
    let fallback_user_id = if force_self {
        sender_user_id
    } else {
        reply_user_id.or(sender_user_id)
    };
    (args.target, fallback_user_id, args.render)
}

#[cfg(test)]
mod tests {
    use super::resolve_user_stats_target;
    use crate::features::stats::types::StatsRender;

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
