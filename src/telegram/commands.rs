#[cfg(test)]
use anatase_commands::StatsRender;
pub use anatase_commands::{Output, PeriodArgs, TopArgs, UserStatsArgs, WordArgs};
#[cfg(test)]
pub(crate) use anatase_commands::{
    parse_top_word_args, parse_user_stats_args, status_period_from_args,
};
use teloxide::utils::command::BotCommands;

#[cfg(test)]
mod top_word_tests {
    use super::Command;
    use teloxide::utils::command::BotCommands;

    #[test]
    fn ping_command_accepts_optional_mode() {
        assert!(matches!(Command::parse("/ping", "nedobot"), Ok(Command::Ping(a)) if a.is_empty()));
        assert!(
            matches!(Command::parse("/ping full", "nedobot"), Ok(Command::Ping(a)) if a == "full")
        );
        assert!(
            matches!(Command::parse("/ping probe", "nedobot"), Ok(Command::Ping(a)) if a == "probe")
        );
    }

    #[test]
    fn topword_command_parses_the_word_and_render_flag() {
        assert!(matches!(
            Command::parse("/topword амудятел -p", "nedobot"),
            Ok(Command::TopWord(args)) if args.query.as_ref().and_then(anatase_commands::WordQuery::phrase)==Some("амудятел") && args.output.render==crate::features::stats::types::StatsRender::Html
        ));
    }

    #[cfg(feature = "emoji")]
    #[test]
    fn emoji_command_is_registered_with_its_feature() {
        assert!(matches!(
            Command::parse("/emoji", "nedobot"),
            Ok(Command::Emoji)
        ));
    }

    #[cfg(not(feature = "emoji"))]
    #[test]
    fn emoji_command_is_not_registered_without_its_feature() {
        assert!(Command::parse("/emoji", "nedobot").is_err());
    }

    #[cfg(feature = "moderation")]
    #[test]
    fn qr_command_is_registered_with_moderation_feature() {
        assert!(matches!(Command::parse("/qr", "nedobot"), Ok(Command::Qr)));
    }

    #[cfg(not(feature = "moderation"))]
    #[test]
    fn qr_command_is_not_registered_without_moderation_feature() {
        assert!(Command::parse("/qr", "nedobot").is_err());
    }

    #[cfg(feature = "ask")]
    #[test]
    fn forget_command_has_no_target_argument() {
        assert!(matches!(
            Command::parse("/forget", "nedobot"),
            Ok(Command::Forget(args)) if args.is_empty()
        ));
        assert!(matches!(
            Command::parse("/forget 123", "nedobot"),
            Ok(Command::Forget(args)) if !args.is_empty()
        ));
    }

    #[cfg(feature = "manual-moderation")]
    #[test]
    fn manual_moderation_command_is_registered_when_its_feature_is_compiled() {
        assert!(matches!(
            Command::parse("/ban 123", "nedobot"),
            Ok(Command::Ban(_))
        ));
        assert!(matches!(
            Command::parse("/channelops 42 applied", "nedobot"),
            Ok(Command::ChannelOps(args)) if args == "42 applied"
        ));
    }

    #[cfg(not(feature = "manual-moderation"))]
    #[test]
    fn manual_moderation_command_is_not_registered_without_its_feature() {
        assert!(Command::parse("/ban 123", "nedobot").is_err());
    }
}

#[derive(BotCommands, Clone)]
#[command(rename_rule = "snake_case")]
pub enum Command {
    #[command(description = "список команд")]
    Help,
    #[command(description = "проверить, отвечает ли бот")]
    Ping(String),
    #[command(description = "проверить базу")]
    Db,
    #[command(description = "показать ID эмодзи из сообщения")]
    EmojiIds,
    #[cfg(feature = "emoji")]
    #[command(description = "показать премиум-эмодзи из сообщения")]
    Emoji,
    #[cfg(feature = "moderation")]
    #[command(description = "прочитать QR-код на картинке")]
    Qr,
    #[cfg(feature = "auto-comment")]
    #[command(description = "проверить вид первого комментария")]
    FormatTest(String),
    #[command(description = "последние заметки о постах")]
    Memory,
    #[cfg(feature = "voice")]
    #[command(description = "расшифровать голосовое, аудиофайл или кружок (ответом)")]
    Transcribe,
    #[cfg(feature = "ask")]
    #[command(description = "задать вопрос по истории чата")]
    Ask(String),
    #[cfg(feature = "ask")]
    #[command(description = "удалить сохранённый контекст диалога")]
    Forget(String),
    #[cfg(feature = "ask")]
    #[command(description = "добавить заметку для чата")]
    ChatNote(String),
    #[cfg(feature = "ask")]
    #[command(description = "ответь на сообщение участника с текстом заметки")]
    UserNote(String),
    #[cfg(feature = "moderation")]
    #[command(description = "ответь на сообщение, чтобы пожаловаться")]
    Report(String),
    #[cfg(feature = "moderation")]
    #[command(description = "ответь на сообщение, чтобы отметить его как не спам")]
    Notspam(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "ограничить участника (по умолчанию на день)")]
    Mute(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "заблокировать участника (по умолчанию навсегда)")]
    Ban(String),
    #[cfg(feature = "manual-moderation")]
    #[command(
        description = "предупредить участника; три активных предупреждения дают мут на 5 дней"
    )]
    Warn(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "снять ограничение бота")]
    Unmute(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "снять бан бота")]
    Unban(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "снять предупреждение по номеру или все")]
    Unwarn(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "предупреждения участника")]
    Warns(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "журнал модерации")]
    Modlog(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "отменить своё последнее действие модерации")]
    Undo,
    #[cfg(feature = "manual-moderation")]
    #[command(
        rename = "channelops",
        description = "проверить незавершённые действия с каналами"
    )]
    ChannelOps(String),
    #[command(description = "статистика за сегодня с 05:00 МСК")]
    StatsDay(Output),
    #[command(description = "статистика с понедельника, 05:00 МСК")]
    StatsWeek(Output),
    #[command(description = "статистика с 1-го числа, 05:00 МСК")]
    StatsMonth(Output),
    #[command(
        rename = "status",
        description = "статистика чата: day, week или month"
    )]
    Status(PeriodArgs),
    #[command(
        rename = "topmsg",
        description = "кто писал больше всех, например /topmsg 7d"
    )]
    TopMsg(TopArgs),
    #[command(
        rename = "topword",
        description = "кто писал слово, фразу или по шаблону"
    )]
    TopWord(WordArgs),
    #[command(
        rename = "topreact",
        description = "сообщения с наибольшим числом реакций"
    )]
    TopReact(Output),
    #[command(rename = "bottommsg", description = "кто писал меньше всех")]
    BottomMsg(Output),
    #[command(
        rename = "userstats",
        description = "статистика участника: ответь на сообщение или укажи @имя"
    )]
    UserStats(UserStatsArgs),
    #[command(rename = "userstatus", description = "то же, что /userstats")]
    UserStatus(UserStatsArgs),
    #[command(rename = "me", description = "твоя статистика")]
    Me(UserStatsArgs),
}

#[cfg(all(test, feature = "moderation"))]
mod tests {
    use super::Command;
    use teloxide::utils::command::BotCommands;

    #[test]
    fn report_command_parses_reply_reason() {
        assert!(matches!(
            Command::parse("/report рекламная ссылка", "nedobot"),
            Ok(Command::Report(reason)) if reason == "рекламная ссылка"
        ));
    }
}

#[cfg(all(test, feature = "manual-moderation"))]
mod manual_moderation_tests {
    use super::Command;
    use teloxide::utils::command::BotCommands;

    #[test]
    fn moderation_commands_allow_missing_reason_and_parameters() {
        assert!(
            matches!(Command::parse("/mute", "bot"), Ok(Command::Mute(args)) if args.is_empty())
        );
        assert!(
            matches!(Command::parse("/ban @alice", "bot"), Ok(Command::Ban(args)) if args == "@alice")
        );
        assert!(
            matches!(Command::parse("/warn", "bot"), Ok(Command::Warn(args)) if args.is_empty())
        );
        assert!(matches!(Command::parse("/undo", "bot"), Ok(Command::Undo)));
    }
}

#[cfg(test)]
mod command_inventory_tests {
    use super::Command;
    use teloxide::utils::command::BotCommands;

    #[test]
    fn public_command_descriptions_are_short_and_user_facing() {
        let commands = Command::bot_commands();
        assert!(!commands.is_empty());
        for command in commands {
            let text = command.description;
            assert_eq!(text, text.trim(), "/{}", command.command);
            assert!(
                (1..=90).contains(&text.chars().count()),
                "/{}",
                command.command
            );
            assert!(!text.contains('\n'), "/{}", command.command);
            for clutter in ["reply", "alias", "custom_emoji_id", "[-r|-p]"] {
                assert!(!text.contains(clutter), "/{}: {text}", command.command);
            }
        }
    }

    #[test]
    fn ungated_commands_remain_parseable() {
        for (input, bot_name) in [
            ("/help", "nedobot"),
            ("/ping", "nedobot"),
            ("/db", "nedobot"),
            ("/emoji_ids", "nedobot"),
            ("/memory", "nedobot"),
            ("/stats_day", "nedobot"),
            ("/stats_week", "nedobot"),
            ("/stats_month", "nedobot"),
            ("/status", "nedobot"),
            ("/topmsg", "nedobot"),
            ("/topword rust", "nedobot"),
            ("/topreact", "nedobot"),
            ("/bottommsg", "nedobot"),
            ("/userstats 42", "nedobot"),
            ("/userstatus 42", "nedobot"),
            ("/me", "nedobot"),
            ("/me -p -e", "nedobot"),
        ] {
            assert!(
                Command::parse(input, bot_name).is_ok(),
                "{input} must parse"
            );
        }
    }

    #[cfg(feature = "ask")]
    #[test]
    fn ask_commands_are_present_only_with_the_ask_feature() {
        for input in [
            "/ask synthetic question",
            "/forget",
            "/chat_note synthetic",
            "/user_note synthetic",
        ] {
            assert!(
                Command::parse(input, "nedobot").is_ok(),
                "{input} must parse"
            );
        }
    }

    #[cfg(not(feature = "ask"))]
    #[test]
    fn ask_commands_are_not_registered_without_the_ask_feature() {
        assert!(Command::parse("/ask synthetic question", "nedobot").is_err());
    }

    #[cfg(feature = "moderation")]
    #[test]
    fn moderation_commands_are_present_with_the_moderation_feature() {
        assert!(Command::parse("/report synthetic", "nedobot").is_ok());
        assert!(Command::parse("/notspam synthetic", "nedobot").is_ok());
    }

    #[cfg(not(feature = "moderation"))]
    #[test]
    fn moderation_commands_are_not_registered_without_the_moderation_feature() {
        assert!(Command::parse("/report synthetic", "nedobot").is_err());
    }

    #[cfg(feature = "manual-moderation")]
    #[test]
    fn manual_moderation_commands_are_present_with_their_feature() {
        for input in [
            "/mute", "/ban", "/warn", "/unmute", "/unban", "/unwarn", "/warns", "/modlog", "/undo",
        ] {
            assert!(
                Command::parse(input, "nedobot").is_ok(),
                "{input} must parse"
            );
        }
    }

    #[cfg(not(feature = "manual-moderation"))]
    #[test]
    fn manual_moderation_commands_are_not_registered_without_their_feature() {
        assert!(Command::parse("/ban", "nedobot").is_err());
    }

    #[cfg(feature = "voice")]
    #[test]
    fn transcription_command_is_registered_with_voice_feature() {
        assert!(Command::parse("/transcribe", "nedobot").is_ok());
    }

    #[cfg(not(feature = "voice"))]
    #[test]
    fn transcription_command_is_not_registered_without_voice_feature() {
        assert!(Command::parse("/transcribe", "nedobot").is_err());
    }

    #[cfg(feature = "auto-comment")]
    #[test]
    fn format_test_command_is_registered_with_auto_comment_feature() {
        assert!(Command::parse("/format_test synthetic", "nedobot").is_ok());
    }

    #[cfg(not(feature = "auto-comment"))]
    #[test]
    fn format_test_command_is_not_registered_without_auto_comment_feature() {
        assert!(Command::parse("/format_test synthetic", "nedobot").is_err());
    }
}

#[test]
fn addressed_alias_and_flags_keep_the_same_target() {
    for name in ["userstats", "userstatus", "me"] {
        let input = format!("/{name}@NedoBot -r -e @name --plain");
        let (Command::UserStats(a) | Command::UserStatus(a) | Command::Me(a)) =
            Command::parse(&input, "nedobot").unwrap()
        else {
            panic!()
        };
        assert_eq!(a.target.as_deref(), Some("@name"));
        assert!(a.ephemeral);
        assert_eq!(a.render, StatsRender::Html);
        assert!(Command::parse(&input, "someone_else").is_err());
    }
}
