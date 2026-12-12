use crate::features::stats::types::{StatsPeriod, StatsRender};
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
            Ok(Command::TopWord(args)) if args.word.as_deref()==Some("амудятел") && args.output.render==crate::features::stats::types::StatsRender::Html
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
    #[command(description = "показать это меню")]
    Help,
    #[command(description = "диагностика бота; /ping [full|probe]")]
    Ping(String),
    #[command(description = "проверить подключение к базе")]
    Db,
    #[command(description = "показать custom_emoji_id из сообщения")]
    EmojiIds,
    #[cfg(feature = "emoji")]
    #[command(description = "показать premium emoji из сообщения reply")]
    Emoji,
    #[cfg(feature = "moderation")]
    #[command(description = "прочитать QR-коды из изображения reply")]
    Qr,
    #[cfg(feature = "auto-comment")]
    #[command(description = "проверить формат первого комментария")]
    FormatTest(String),
    #[command(description = "показать последние заметки памяти")]
    Memory,
    #[cfg(feature = "voice")]
    #[command(description = "расшифровать voice, audio или кружок в reply")]
    Transcribe,
    #[cfg(feature = "ask")]
    #[command(description = "спросить помощника по истории чата; /ask <вопрос>")]
    Ask(String),
    #[cfg(feature = "ask")]
    #[command(description = "забыть твою память этого диалога")]
    Forget(String),
    #[cfg(feature = "ask")]
    #[command(description = "добавить общую заметку чата; /chat_note <текст>")]
    ChatNote(String),
    #[cfg(feature = "ask")]
    #[command(description = "добавить заметку о пользователе reply; /user_note <текст>")]
    UserNote(String),
    #[cfg(feature = "moderation")]
    #[command(description = "пожаловаться на сообщение reply; /report [причина]")]
    Report(String),
    #[cfg(feature = "moderation")]
    #[command(description = "пометить сообщение reply как не спам (reviewer)")]
    Notspam(String),
    #[cfg(feature = "manual-moderation")]
    #[command(
        description = "ограничить участника на 1 день или указанный срок; причина необязательна"
    )]
    Mute(String),
    #[cfg(feature = "manual-moderation")]
    #[command(
        description = "забанить участника навсегда или на указанный срок; причина необязательна"
    )]
    Ban(String),
    #[cfg(feature = "manual-moderation")]
    #[command(
        description = "выдать предупреждение; три активных предупреждения дают мут на 5 дней"
    )]
    Warn(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "снять выданный ботом mute")]
    Unmute(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "снять выданный ботом ban")]
    Unban(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "отозвать предупреждения: /unwarn [цель] [#id|all]")]
    Unwarn(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "показать предупреждения участника: /warns <id|username> или reply")]
    Warns(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "показать журнал модерации: /modlog [цель] [лимит]")]
    Modlog(String),
    #[cfg(feature = "manual-moderation")]
    #[command(description = "отменить последнюю свою команду модерации в этом чате")]
    Undo,
    #[cfg(feature = "manual-moderation")]
    #[command(
        rename = "channelops",
        description = "показать или подтвердить незавершённые операции с каналами: /channelops [id applied|not_applied]"
    )]
    ChannelOps(String),
    #[command(description = "статистика за текущий день с 05:00 МСК; [-r|-p] [-e]")]
    StatsDay(Output),
    #[command(description = "статистика за текущую неделю с понедельника 05:00 МСК; [-r|-p] [-e]")]
    StatsWeek(Output),
    #[command(description = "статистика за текущий месяц с 1 числа 05:00 МСК; [-r|-p] [-e]")]
    StatsMonth(Output),
    #[command(
        rename = "status",
        description = "статистика: /status day|week|month [-r|-p] [-e]"
    )]
    Status(PeriodArgs),
    #[command(
        rename = "topmsg",
        description = "топ 20 пользователей по сообщениям; [-r|-p] [-e]"
    )]
    TopMsg(Output),
    #[command(
        rename = "topword",
        description = "топ 20 пользователей по употреблению слова; /topword <слово> [-r|-p] [-e]"
    )]
    TopWord(WordArgs),
    #[command(
        rename = "topreact",
        description = "топ 20 сообщений по реакциям со ссылками; [-r|-p] [-e]"
    )]
    TopReact(Output),
    #[command(
        rename = "bottommsg",
        description = "20 самых молчаливых пользователей; [-r|-p] [-e]"
    )]
    BottomMsg(Output),
    #[command(
        rename = "userstats",
        description = "статистика пользователя: /userstats <id|username> [-r|-p] [-e], или reply на сообщение"
    )]
    UserStats(UserStatsArgs),
    #[command(
        rename = "userstatus",
        description = "alias /userstats: /userstatus <id|username> [-r|-p] [-e], или reply"
    )]
    UserStatus(UserStatsArgs),
    #[command(
        rename = "me",
        description = "своя статистика: /me [-r|-p] [-e]; явная цель /me <id|username> — как /userstats"
    )]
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserStatsArgs {
    pub target: Option<String>,
    pub render: StatsRender,
    pub ephemeral: bool,
}

pub(crate) fn parse_user_stats_args(args: &str) -> UserStatsArgs {
    let target = strip_output_flags(args);
    UserStatsArgs {
        target: (!target.is_empty()).then_some(target),
        render: render_from_args(args),
        ephemeral: args.split_whitespace().any(is_ephemeral_flag),
    }
}

pub(crate) fn render_from_args(args: &str) -> StatsRender {
    if args.split_whitespace().any(is_plain_render_flag) {
        StatsRender::Html
    } else {
        StatsRender::Rich
    }
}

pub(crate) struct TopWordArgs {
    pub word: String,
    pub render: StatsRender,
}

pub(crate) fn parse_top_word_args(args: &str) -> Option<TopWordArgs> {
    let word = strip_output_flags(args);
    let mut parts = word.split_whitespace();
    let word = parts.next()?;
    if parts.next().is_some()
        || word.chars().count() > 64
        || !word.chars().all(char::is_alphanumeric)
    {
        return None;
    }

    Some(TopWordArgs {
        word: word.to_string(),
        render: render_from_args(args),
    })
}

fn is_rich_render_flag(part: &str) -> bool {
    matches!(part, "-r" | "--rich")
}

fn is_plain_render_flag(part: &str) -> bool {
    matches!(part, "-p" | "--plain" | "--poor")
}

fn is_ephemeral_flag(part: &str) -> bool {
    part == "-e"
}

fn strip_output_flags(args: &str) -> String {
    args.split_whitespace()
        .filter(|part| {
            !is_rich_render_flag(part) && !is_plain_render_flag(part) && !is_ephemeral_flag(part)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn status_period_from_args(args: &str) -> Option<StatsPeriod> {
    strip_output_flags(args)
        .split_whitespace()
        .next()
        .and_then(|period| match period.to_lowercase().as_str() {
            "day" | "daily" | "день" | "дня" => Some(StatsPeriod::Day),
            "week" | "weekly" | "неделя" | "неделю" => Some(StatsPeriod::Week),
            "month" | "monthly" | "месяц" => Some(StatsPeriod::Month),
            _ => None,
        })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub render: StatsRender,
    pub ephemeral: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodArgs {
    pub period: StatsPeriod,
    pub output: Output,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WordArgs {
    pub word: Option<String>,
    pub output: Output,
}

impl std::str::FromStr for Output {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            render: render_from_args(raw),
            ephemeral: raw.split_whitespace().any(is_ephemeral_flag),
        })
    }
}
impl std::str::FromStr for PeriodArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            period: status_period_from_args(raw).unwrap_or(StatsPeriod::Day),
            output: raw.parse()?,
        })
    }
}
impl std::str::FromStr for WordArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let mut output: Output = raw.parse()?;
        let word = parse_top_word_args(raw).map(|p| {
            output.render = p.render;
            p.word
        });
        Ok(Self { word, output })
    }
}
impl std::str::FromStr for UserStatsArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(parse_user_stats_args(raw))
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
