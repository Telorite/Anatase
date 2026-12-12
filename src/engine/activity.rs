//! Shadow-only prediction of the next human gap in seconds. No timers or I/O.
//! A feed is deduplicated by the source and ordered by (Unix second, event id).
//! Replays at or behind its watermark are ignored, including late arrivals.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub instance: String,
    pub chat: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Cold,
    Active,
    Quiet,
    Silent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Forecast {
    pub phase: Phase,
    pub next_gap: u32,
    pub deadline: i64,
    pub recent_authors: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Estimate {
    seconds: u32,
    n: u32,
}

impl Estimate {
    fn learn(&mut self, seconds: u32) {
        let sample = seconds.clamp(30, 24 * 3600);
        self.seconds = if self.n == 0 {
            sample
        } else {
            (7 * self.seconds + sample + 4) / 8
        };
        self.n = self.n.saturating_add(1);
    }
    fn valid(self) -> bool {
        if self.n == 0 {
            self.seconds == 0
        } else {
            (30..=86400).contains(&self.seconds)
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Snapshot {
    version: u8,
    scope: Scope,
    watermark: Option<(i64, u64)>,
    last_bot: Option<i64>,
    humans: VecDeque<(i64, u64)>,
    global: Estimate,
    hourly: Vec<Estimate>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Model(Snapshot);

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    ForeignScope,
    InvalidSnapshot,
    InvalidTime,
}

fn slot(at: i64) -> usize {
    at.div_euclid(3600).rem_euclid(168) as usize
}

impl Model {
    pub fn new(scope: Scope) -> Self {
        Self(Snapshot {
            version: 1,
            scope,
            watermark: None,
            last_bot: None,
            humans: VecDeque::new(),
            global: Estimate::default(),
            hourly: vec![Estimate::default(); 168],
        })
    }

    /// None identifies a bot. Its arrival cannot move a human deadline.
    pub fn event(
        &mut self,
        scope: &Scope,
        at: i64,
        id: u64,
        human: Option<u64>,
    ) -> Result<bool, Error> {
        let s = &mut self.0;
        if &s.scope != scope {
            return Err(Error::ForeignScope);
        }
        if !(0..=253402300799).contains(&at) {
            return Err(Error::InvalidTime);
        }
        if s.watermark.is_some_and(|last| (at, id) <= last) {
            return Ok(false);
        }
        s.watermark = Some((at, id));
        if let Some(author) = human {
            if let Some(&(last, _)) = s.humans.back() {
                let gap = (at - last).min(86400) as u32;
                s.global.learn(gap);
                s.hourly[slot(last)].learn(gap);
            }
            if s.humans.len() == 64 {
                s.humans.pop_front();
            }
            s.humans.push_back((at, author));
        } else {
            s.last_bot = Some(at)
        }
        Ok(true)
    }

    pub fn forecast(&self, now: i64) -> Option<Forecast> {
        let s = &self.0;
        let &(last, _) = s.humans.back()?;
        if now < last {
            return None;
        }
        let local = s.hourly[slot(last)];
        let cold = s.global.n < 8;
        let next_gap = if cold {
            3600
        } else if local.n >= 4 {
            (s.global.seconds + local.seconds) / 2
        } else {
            s.global.seconds
        };
        let recent_authors = s
            .humans
            .iter()
            .filter(|(at, _)| now - *at <= 3600)
            .map(|(_, user)| *user)
            .collect::<BTreeSet<_>>()
            .len();
        let deadline = last + i64::from((next_gap * 3).clamp(40 * 60, 400 * 60));
        let phase = if now >= deadline {
            Phase::Silent
        } else if cold {
            Phase::Cold
        } else if now - last <= i64::from(next_gap) && recent_authors >= 2 {
            Phase::Active
        } else {
            Phase::Quiet
        };
        Some(Forecast {
            phase,
            next_gap,
            deadline,
            recent_authors,
        })
    }

    pub fn snapshot(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(&self.0).map_err(|_| Error::InvalidSnapshot)
    }
    pub fn reopen(scope: &Scope, bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > 32768 {
            return Err(Error::InvalidSnapshot);
        }
        let s: Snapshot = serde_json::from_slice(bytes).map_err(|_| Error::InvalidSnapshot)?;
        if &s.scope != scope {
            return Err(Error::ForeignScope);
        }
        let end = s.watermark.map_or(-1, |w| w.0);
        if s.version != 1
            || s.hourly.len() != 168
            || s.humans.len() > 64
            || !s.global.valid()
            || !s.hourly.iter().all(|e| e.valid())
            || s.watermark
                .is_some_and(|w| !(0..=253402300799).contains(&w.0))
            || s.last_bot.is_some_and(|t| !(0..=end).contains(&t))
            || s.humans.iter().any(|(t, _)| !(0..=end).contains(t))
            || !s.humans.iter().map(|(t, _)| *t).is_sorted()
        {
            return Err(Error::InvalidSnapshot);
        }
        Ok(Self(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn scope() -> Scope {
        Scope {
            instance: "synthetic".into(),
            chat: -42,
        }
    }
    #[test]
    fn holdout_regime_change() {
        let mut m = Model::new(scope());
        let (mut t, mut model, mut baseline) = (0, 0u64, 0u64);
        for id in 0..200 {
            let gap = if id < 140 { 600u32 } else { 1800 };
            if id >= 100 {
                model += u64::from(m.forecast(t).unwrap().next_gap.abs_diff(gap));
                baseline += u64::from(3600u32.abs_diff(gap));
            }
            t += i64::from(gap);
            m.event(&scope(), t, id, Some(id % 5)).unwrap();
        }
        eprintln!(
            "synthetic holdout n=100 MAE seconds: model {}, fixed {}",
            model as f64 / 100.,
            baseline as f64 / 100.
        );
        assert!(model < baseline);
        assert_eq!(m.forecast(t + 25000).unwrap().phase, Phase::Silent);
        assert_eq!(
            m.event(&Scope { chat: 1, ..scope() }, t + 1, 202, None),
            Err(Error::ForeignScope)
        );
        assert_eq!(
            Model::reopen(
                &Scope {
                    instance: "other".into(),
                    ..scope()
                },
                &m.snapshot().unwrap()
            ),
            Err(Error::ForeignScope)
        );
    }
    proptest::proptest! {
        #[test]
        fn replay_and_bounds(gaps in proptest::collection::vec(0i64..100000,1..120)){
            let mut m=Model::new(scope());
            let mut t=0;
            for (id,gap) in gaps.into_iter().enumerate(){
                t+=gap;
                let id=id as u64;
                assert!(m.event(&scope(),t,id,Some(id%4)).unwrap());
                assert!(!m.event(&scope(),t,id,Some(id%4)).unwrap());
                let f=m.forecast(t).unwrap();
                assert!((2400..=24000).contains(&(f.deadline-t)));
            }
            let old=m.forecast(t);
            m.event(&scope(),t+1,999,None).unwrap();
            assert_eq!(old,m.forecast(t));
            assert_eq!(Model::reopen(&scope(),&m.snapshot().unwrap()).unwrap(),m);
        }
    }
}
