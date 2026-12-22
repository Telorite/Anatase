//! Commands receive only a scoped capability.
//! ```compile_fail
//! use anatase_engine_api::Statistics;
//! fn bypass(engine: &impl Statistics) { let _ = &engine.pool; }
//! ```
//! ```compile_fail
//! use anatase_engine_api::{Statistics,StatsPeriod};
//! fn other_chat(engine: &impl Statistics) { engine.report(StatsPeriod::Day, 123); }
//! ```
use anatase_engine_api::{Failure, RankingLookback, Statistics, StatsPeriod};

use anatase_engine_api::{Ranking, Rankings, UserStatistics};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsRender {
    Html,
    Rich,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserStatsArgs {
    pub target: Option<String>,
    pub render: StatsRender,
    pub ephemeral: bool,
}

pub fn parse_user_stats_args(args: &str) -> UserStatsArgs {
    let target = strip_output_flags(args);
    UserStatsArgs {
        target: (!target.is_empty()).then_some(target),
        render: render_from_args(args),
        ephemeral: args.split_whitespace().any(is_ephemeral_flag),
    }
}

pub fn render_from_args(args: &str) -> StatsRender {
    if args.split_whitespace().any(is_plain_render_flag) {
        StatsRender::Html
    } else {
        StatsRender::Rich
    }
}

pub struct TopWordArgs {
    pub word: String,
    pub render: StatsRender,
}

const TOP_WORD_QUOTES: [(char, char); 3] = [('"', '"'), ('«', '»'), ('“', '”')];

pub fn parse_top_word_args(args: &str) -> Option<TopWordArgs> {
    let (cleaned, output) = top_word_input(args);
    Some(TopWordArgs {
        word: normalized_top_word(&cleaned)?,
        render: output.render,
    })
}

fn normalized_top_word(cleaned: &str) -> Option<String> {
    let cleaned = cleaned.trim();
    let phrase = match TOP_WORD_QUOTES
        .iter()
        .find(|(open, _)| cleaned.starts_with(*open))
    {
        Some(&(open, close)) => cleaned.strip_prefix(open)?.strip_suffix(close)?.trim(),
        None => cleaned,
    };
    if phrase.chars().count() > 64
        || phrase.split_whitespace().any(|part| {
            is_plain_render_flag(part) || is_rich_render_flag(part) || is_ephemeral_flag(part)
        })
    {
        return None;
    }

    // The archive splits messages at punctuation. Split the query the same
    // way: a comma separates two words; it never joins them into one.
    // PostgreSQL folds both sides under the same collation.
    let words = phrase
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    (!words.is_empty()).then_some(words)
}

fn top_word_input(raw: &str) -> (String, Output) {
    let mut parts = Vec::new();
    let mut output = Output {
        render: StatsRender::Rich,
        ephemeral: false,
    };
    let mut closing_quote: Option<char> = None;
    for part in raw.split_whitespace() {
        if let Some(close) = closing_quote {
            if part.ends_with(close) {
                closing_quote = None;
            }
        } else {
            if is_plain_render_flag(part) {
                output.render = StatsRender::Html;
                continue;
            }
            if is_rich_render_flag(part) {
                continue;
            }
            if is_ephemeral_flag(part) {
                output.ephemeral = true;
                continue;
            }
            if parts.is_empty() {
                closing_quote = TOP_WORD_QUOTES.into_iter().find_map(|(open, close)| {
                    let rest = part.strip_prefix(open)?;
                    (!rest.ends_with(close)).then_some(close)
                });
            }
        }
        parts.push(part);
    }
    (parts.join(" "), output)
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

pub fn status_period_from_args(args: &str) -> Option<StatsPeriod> {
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
pub struct TopArgs {
    pub lookback: Option<RankingLookback>,
    pub output: Output,
    pub invalid: bool,
}

impl std::str::FromStr for TopArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let cleaned = strip_output_flags(raw);
        let lookback = parse_ranking_lookback(&cleaned);
        Ok(Self {
            output: raw.parse()?,
            lookback,
            invalid: !cleaned.is_empty() && lookback.is_none(),
        })
    }
}

fn parse_ranking_lookback(raw: &str) -> Option<RankingLookback> {
    let (&unit, digits) = raw.as_bytes().split_last()?;
    let scale = match unit.to_ascii_lowercase() {
        b'd' => 1,
        b'w' => 7,
        b'm' => 30,
        _ => return None,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = std::str::from_utf8(digits).ok()?.parse::<u16>().ok()?;
    RankingLookback::from_days(value.checked_mul(scale)?)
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
        let (cleaned, output) = top_word_input(raw);
        Ok(Self {
            word: normalized_top_word(&cleaned),
            output,
        })
    }
}
impl std::str::FromStr for UserStatsArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(parse_user_stats_args(raw))
    }
}

pub enum StatsCommand {
    Day(Output),
    Week(Output),
    Month(Output),
    Status(PeriodArgs),
    Top(TopArgs),
    Bottom(Output),
    Reactions(Output),
    Word(WordArgs),
    User(UserStatsArgs),
    Me(UserStatsArgs),
}
pub enum Report<C, R, U> {
    Chat(C),
    Ranked(R),
    User(U),
    WordUsage,
    TopUsage,
}

impl StatsCommand {
    pub fn output(&self) -> Output {
        match self {
            Self::User(a) | Self::Me(a) => Output {
                render: a.render,
                ephemeral: a.ephemeral,
            },
            Self::Status(a) => a.output.clone(),
            Self::Word(a) => a.output.clone(),
            Self::Top(a) => a.output.clone(),
            Self::Day(o)
            | Self::Week(o)
            | Self::Month(o)
            | Self::Bottom(o)
            | Self::Reactions(o) => o.clone(),
        }
    }

    pub fn target(&self) -> Option<&str> {
        match self {
            Self::User(a) | Self::Me(a) => a.target.as_deref(),
            _ => None,
        }
    }

    pub fn fallback(&self, reply: Option<i64>, sender: Option<i64>) -> Option<i64> {
        if matches!(self, Self::Me(_)) {
            sender
        } else {
            reply.or(sender)
        }
    }

    pub async fn handle<C: Statistics, R: Rankings, U: UserStatistics>(
        &self,
        chat: &C,
        ranks: &R,
        users: &U,
    ) -> Result<Report<C::Report, R::Report, U::Report>, Failure> {
        let period = match self {
            Self::Day(_) => StatsPeriod::Day,
            Self::Week(_) => StatsPeriod::Week,
            Self::Month(_) => StatsPeriod::Month,
            Self::Status(a) => a.period,
            Self::User(_) | Self::Me(_) => {
                return users.user_report(self.target()).await.map(Report::User);
            }
            ranking => {
                let query = match ranking {
                    Self::Top(a) if a.invalid => return Ok(Report::TopUsage),
                    Self::Top(a) => a
                        .lookback
                        .map_or(Ranking::TopMessages, Ranking::TopMessagesSince),
                    Self::Bottom(_) => Ranking::BottomMessages,
                    Self::Reactions(_) => Ranking::Reactions,
                    Self::Word(a) => match a.word.as_deref() {
                        Some(word) => Ranking::Word(word),
                        None => return Ok(Report::WordUsage),
                    },
                    _ => unreachable!(),
                };
                return ranks.ranking(query).await.map(Report::Ranked);
            }
        };
        chat.report(period).await.map(Report::Chat)
    }
}

#[cfg(feature = "ask")]
pub async fn forget(api: &impl anatase_engine_api::Conversation) -> Result<&'static str, Failure> {
    use anatase_engine_api::Forgotten;
    Ok(match api.forget().await? {
        Forgotten::UnknownScope => "Не могу проверить область этого диалога.",
        Forgotten::UnknownThread => "Не могу подтвердить цепочку ответа. Память не изменена.",
        Forgotten::Done => "Память этого диалога забыта.",
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Fake;
    impl Statistics for Fake {
        type Report = StatsPeriod;
        async fn report(&self, period: StatsPeriod) -> Result<StatsPeriod, Failure> {
            if period == StatsPeriod::Month {
                Err(Failure::Denied)
            } else {
                Ok(period)
            }
        }
    }
    impl Rankings for Fake {
        type Report = ();
        async fn ranking(&self, _: Ranking<'_>) -> Result<(), Failure> {
            panic!("unexpected ranking")
        }
    }
    impl UserStatistics for Fake {
        type Report = ();
        async fn user_report(&self, _: Option<&str>) -> Result<(), Failure> {
            panic!("unexpected user")
        }
    }
    #[test]
    fn word_phrase_punctuation_is_a_separator_not_an_error() {
        for (typed, expected) in [
            ("бобёр, где твой дом", "бобёр где твой дом"),
            ("слово!", "слово"),
            ("«бобёр, где твой дом?!»", "бобёр где твой дом"),
            ("“раз—два… три”", "раз два три"),
            ("123/456", "123 456"),
            ("один,два", "один два"),
        ] {
            let from_command: WordArgs = typed.parse().unwrap();
            assert_eq!(from_command.word.as_deref(), Some(expected));
            assert_eq!(parse_top_word_args(typed).unwrap().word, expected);
        }

        for typed in ["", "…?! 🚀", "«—»", "«без пары", "-p -e"] {
            assert!(parse_top_word_args(typed).is_none(), "{typed:?}");
            assert!(typed.parse::<WordArgs>().unwrap().word.is_none());
        }
        let typed = format!("{}!", "я".repeat(64));
        assert!(parse_top_word_args(&typed).is_none());
    }

    #[test]
    fn word_flags_are_only_options_outside_quotes() {
        for raw in [
            r#""живые -p слова""#,
            "«живые --plain слова»",
            "“живые -e слова”",
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert!(args.word.is_none());
            assert_eq!(args.output.render, StatsRender::Rich);
            assert!(!args.output.ephemeral);
        }
        let args: WordArgs = r#"-e "живые слова" -p"#.parse().unwrap();
        assert_eq!(args.word.as_deref(), Some("живые слова"));
        assert_eq!(args.output.render, StatsRender::Html);
        assert!(args.output.ephemeral);
    }

    #[test]
    fn malformed_rank_lookback_uses_usage_without_querying_services() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        let command = StatsCommand::Top("7d 1m".parse().unwrap());
        assert!(matches!(
            std::pin::pin!(command.handle(&Fake, &Fake, &Fake)).poll(&mut cx),
            Poll::Ready(Ok(Report::TopUsage))
        ));
    }

    #[test]
    fn forwards_period_and_denial() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        for (period, expected) in [
            (StatsPeriod::Week, Ok(StatsPeriod::Week)),
            (StatsPeriod::Month, Err(Failure::Denied)),
        ] {
            let cmd = StatsCommand::Status(PeriodArgs {
                period,
                output: "".parse().unwrap(),
            });
            assert_eq!(
                std::pin::pin!(cmd.handle(&Fake, &Fake, &Fake))
                    .poll(&mut cx)
                    .map(|result| result.map(|reply| match reply {
                        Report::Chat(period) => period,
                        _ => panic!(),
                    })),
                Poll::Ready(expected)
            );
        }
    }
}
