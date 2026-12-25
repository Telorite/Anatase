use teloxide::prelude::*;

use crate::features::memory::report::send_memory_notes;
use crate::state::AppState;
use crate::telegram::commands::Command;
use crate::telegram::render::escape_html;
use crate::telegram::service_messages::MessageAudience;

use super::{command_audience, command_descriptions, send_command_html};

mod stats;

/// Dispatch read-only utility and statistics commands. Returning `Some` keeps
/// the existing general command catalog authoritative for every other command.
pub(super) async fn dispatch(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
) -> ResponseResult<Option<Command>> {
    match route_kind(&command) {
        None => Ok(Some(command)),
        Some(ReadOnlyRoute::Utility) => {
            dispatch_utility(bot, msg, state, command).await?;
            Ok(None)
        }
        Some(ReadOnlyRoute::Statistics) => {
            stats::dispatch(bot, msg, state, command).await?;
            Ok(None)
        }
    }
}

#[cfg(feature = "turso-ops")]
pub(super) async fn dispatch_native_topword(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
    key: &crate::features::stats::native_topword::Key,
) -> ResponseResult<()> {
    stats::dispatch_native_topword(bot, msg, state, command, key).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadOnlyRoute {
    Utility,
    Statistics,
}

fn route_kind(command: &Command) -> Option<ReadOnlyRoute> {
    match command {
        Command::Help | Command::Ping(_) | Command::Db | Command::Memory => {
            Some(ReadOnlyRoute::Utility)
        }
        Command::StatsDay(_)
        | Command::StatsWeek(_)
        | Command::StatsMonth(_)
        | Command::Status(_)
        | Command::TopMsg(_)
        | Command::TopWord(_)
        | Command::TopReact(_)
        | Command::BottomMsg(_)
        | Command::UserStats(_)
        | Command::UserStatus(_)
        | Command::Me(_) => Some(ReadOnlyRoute::Statistics),
        _ => None,
    }
}

async fn dispatch_utility(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    command: Command,
) -> ResponseResult<()> {
    match command {
        Command::Help => {
            let descriptions =
                command_descriptions(&state.config, msg.chat.id.0, msg.chat.is_private());
            send_command_html(bot, msg, state, escape_html(&descriptions)).await?;
        }
        Command::Ping(args) => {
            crate::telegram::ping::handle(bot, msg, state, &args).await?;
        }
        Command::Db => {
            let _: (i64,) = sqlx::query_as("select 1::bigint")
                .fetch_one(super::command_postgres_pool(state)?)
                .await
                .map_err(|err| {
                    tracing::error!(%err, "database check failed");
                    teloxide::RequestError::Io(
                        std::io::Error::other("database check failed").into(),
                    )
                })?;
            send_command_html(bot, msg, state, "База отвечает.").await?;
        }
        Command::Memory => {
            send_memory_notes(
                bot,
                msg.chat.id,
                super::command_postgres_pool(state)?,
                command_audience(msg, state),
            )
            .await?;
        }
        _ => unreachable!("only utility commands are routed here"),
    }
    Ok(())
}

/// Statistics read scope: the invoking chat in groups, or the primary
/// discussion chat in private chats (which have no managed chat scope).
/// The reply itself always goes to `output_chat`.
pub(super) fn stats_scope_chat_id(discussion_chat_id: i64, chat_id: i64, is_private: bool) -> i64 {
    if is_private {
        discussion_chat_id
    } else {
        chat_id
    }
}

#[derive(Clone, Copy)]
struct Actor {
    reply_user_id: Option<i64>,
    sender_user_id: Option<i64>,
}

impl Actor {
    fn from_message(message: &Message) -> Self {
        Self {
            // On-behalf-of-chat messages can also contain a compatibility
            // `from` user; it is not the author. Limit this rule to stats.
            reply_user_id: message
                .reply_to_message()
                .filter(|reply| reply.sender_chat.is_none())
                .and_then(super::sender_user_id),
            sender_user_id: if message.sender_chat.is_none() {
                super::sender_user_id(message)
            } else {
                None
            },
        }
    }
}

#[derive(Clone, Copy)]
struct Audience(Option<MessageAudience>);

struct CommandContext<'a> {
    bot: &'a teloxide::adaptors::DefaultParseMode<Bot>,
    state: &'a AppState,
    actor: Actor,
    audience: Audience,
}

impl<'a> CommandContext<'a> {
    fn new(
        bot: &'a teloxide::adaptors::DefaultParseMode<Bot>,
        message: &'a Message,
        state: &'a AppState,
        ephemeral: bool,
    ) -> Self {
        Self {
            bot,
            state,
            actor: Actor::from_message(message),
            audience: Audience(super::command_audience_with_ephemeral_override(
                message, state, ephemeral,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use teloxide::utils::command::BotCommands;

    use super::{ReadOnlyRoute, route_kind, stats_scope_chat_id};
    use crate::telegram::commands::Command;

    #[test]
    fn read_only_command_dispatch_table_preserves_aliases_and_arg_strings() {
        let cases = [
            ("/help", ReadOnlyRoute::Utility),
            ("/ping", ReadOnlyRoute::Utility),
            ("/db", ReadOnlyRoute::Utility),
            ("/memory", ReadOnlyRoute::Utility),
            ("/stats_day -p -e", ReadOnlyRoute::Statistics),
            ("/status week -r", ReadOnlyRoute::Statistics),
            ("/topword благодарю -p", ReadOnlyRoute::Statistics),
            ("/userstats @vasya -e", ReadOnlyRoute::Statistics),
            ("/userstatus 123 -r", ReadOnlyRoute::Statistics),
            ("/me -e", ReadOnlyRoute::Statistics),
        ];

        for (text, expected_route) in cases {
            let command = Command::parse(text, "nedobot")
                .unwrap_or_else(|error| panic!("failed to parse {text}: {error}"));
            assert_eq!(route_kind(&command), Some(expected_route), "{text}");
        }

        let command = Command::parse("/emoji_ids", "nedobot").expect("utility command parses");
        assert_eq!(route_kind(&command), None);
    }

    #[test]
    fn stats_scope_uses_invoking_chat_in_groups() {
        assert_eq!(stats_scope_chat_id(-1002, -1002, false), -1002);
        assert_eq!(stats_scope_chat_id(-1002, -1003, false), -1003);
    }

    #[test]
    fn stats_scope_uses_discussion_chat_in_private() {
        assert_eq!(stats_scope_chat_id(-1002, 5939287960, true), -1002);
    }
}
