//! Commands receive only a scoped capability.
//! ```compile_fail
//! use anatase_engine_api::Statistics;
//! fn bypass(engine: &impl Statistics) { let _ = &engine.pool; }
//! ```
//! ```compile_fail
//! use anatase_engine_api::{Statistics,StatsPeriod};
//! fn other_chat(engine: &impl Statistics) { engine.report(StatsPeriod::Day, 123); }
//! ```
use anatase_engine_api::{Failure, Statistics, StatsPeriod};

pub async fn statistics<E: Statistics>(api: &E, period: StatsPeriod) -> Result<E::Report, Failure> {
    api.report(period).await
}

#[cfg(feature = "ask")]
pub async fn forget(
    api: &impl anatase_engine_api::Conversation,
) -> Result<anatase_engine_api::Forgotten, Failure> {
    api.forget().await
}

pub async fn ranking<E: anatase_engine_api::Rankings>(
    api: &E,
    query: anatase_engine_api::Ranking<'_>,
) -> Result<E::Report, Failure> {
    api.ranking(query).await
}

pub async fn user_statistics<E: anatase_engine_api::UserStatistics>(
    api: &E,
    target: Option<&str>,
) -> Result<E::Report, Failure> {
    api.user_report(target).await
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
    #[test]
    fn forwards_period_and_denial() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        for (period, expected) in [
            (StatsPeriod::Week, Ok(StatsPeriod::Week)),
            (StatsPeriod::Month, Err(Failure::Denied)),
        ] {
            assert_eq!(
                std::pin::pin!(statistics(&Fake, period)).poll(&mut cx),
                Poll::Ready(expected)
            );
        }
    }
}
