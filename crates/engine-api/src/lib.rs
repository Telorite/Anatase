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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ranking<'a> {
    TopMessages,
    TopMessagesSince(RankingLookback),
    BottomMessages,
    Reactions,
    Word(&'a str),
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
