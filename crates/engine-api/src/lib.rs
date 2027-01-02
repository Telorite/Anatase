//! An implementation is already bound to the authenticated invocation.
//! No operation accepts an override for actor, instance, chat or reply.
use std::future::Future;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsPeriod {
    Day,
    Week,
    Month,
}

/// Positive rolling whole days, distinct from an editorial statistics period.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RankingLookback(std::num::NonZeroU16);

impl RankingLookback {
    pub fn from_days(days: u16) -> Option<Self> {
        std::num::NonZeroU16::new(days).map(Self)
    }

    pub const fn days(self) -> u16 {
        self.0.get()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Denied,
    Unavailable,
    /// The word query is a template the caller can fix (syntax, a pattern
    /// accepting the empty word, compile size, field count). No search ran.
    InvalidQuery,
    /// A template scan exceeded its deadline or another heavy scan for the
    /// same chat is already running. No partial ranking was produced.
    TimedOut,
}

pub trait Statistics {
    type Report;
    fn report(
        &self,
        period: StatsPeriod,
    ) -> impl Future<Output = Result<Self::Report, Failure>> + Send;
}

#[cfg(feature = "ask")]
#[derive(Debug, PartialEq, Eq)]
pub enum Forgotten {
    Done,
    UnknownScope,
    UnknownThread,
}

#[cfg(feature = "ask")]
pub trait Conversation {
    fn forget(&self) -> impl Future<Output = Result<Forgotten, Failure>> + Send;
}

/// Bound to a single instance/chat and an immutable observation cutoff.
/// Bounds are UTC instants with an exclusive upper limit.
pub trait Cohorts<Instant> {
    type Error;
    fn human_days(
        &self,
        since: Instant,
        cutoff: Instant,
    ) -> impl Future<Output = Result<Vec<(i64, i64)>, Self::Error>> + Send;
}

pub const MAX_QUERY_CHARS: usize = 240;
pub fn normalized_query(query: &str) -> Option<String> {
    let query = query.split_whitespace().collect::<Vec<_>>().join(" ");
    if query.is_empty() {
        return None;
    }
    Some(first_chars(&query, MAX_QUERY_CHARS))
}

pub fn first_chars(text: &str, limit: usize) -> String {
    let mut chars = text.chars();
    let truncated: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        let visible_limit = limit.saturating_sub(1);
        let visible: String = truncated.chars().take(visible_limit).collect();
        format!("{visible}…")
    } else {
        truncated
    }
}

/// Word query handed to the ranking service. `Phrase` is the historical
/// normalized phrase (tokens separated by single spaces). `Mask` keeps the
/// typed fields joined by single spaces; `*` is zero or more characters
/// inside one word, and a field of only `*`s is exactly one arbitrary word.
/// `Regex` carries one anchored, case-insensitive pattern per field,
/// joined by single spaces (fields never contain whitespace).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WordQuery<'a> {
    Phrase(&'a str),
    Mask(&'a str),
    Regex(&'a str),
}

impl<'a> WordQuery<'a> {
    /// Display text for the report heading, identical to the carried text.
    pub fn display(self) -> String {
        match self {
            Self::Phrase(word) | Self::Mask(word) | Self::Regex(word) => word.to_string(),
        }
    }

    pub const fn is_template(self) -> bool {
        !matches!(self, Self::Phrase(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ranking<'a> {
    TopMessages,
    TopMessagesSince(RankingLookback),
    BottomMessages,
    Reactions,
    Word(WordQuery<'a>),
}

pub trait Rankings {
    type Report;
    fn ranking(
        &self,
        query: Ranking<'_>,
    ) -> impl Future<Output = Result<Self::Report, Failure>> + Send;
}

pub trait UserStatistics {
    type Report;
    fn user_report(
        &self,
        target: Option<&str>,
    ) -> impl Future<Output = Result<Self::Report, Failure>> + Send;
}
