//! Shadow-only prediction of the next human gap in seconds. No timers or I/O.
//! A feed is deduplicated by the source and ordered by (Unix second, event id).
//! Replays at or behind its watermark are ignored, including late arrivals.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
const MAX_SNAPSHOT: usize = 16 * 1024 * 1024;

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
        // Telegram timestamps have one-second resolution. Same-second bursts
        // need a positive interval, but do not imply a 30-second gap.
        let sample = seconds.clamp(1, 24 * 3600);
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
            (1..=86400).contains(&self.seconds)
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Snapshot {
    version: u8,
    scope: Scope,
    watermark: Option<(i64, u64)>,
    last_bot: Option<i64>,
    last_human: Option<i64>,
    humans: BTreeMap<u64, i64>,
    global: Estimate,
    hourly: Vec<Estimate>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Model(Snapshot, BTreeSet<(i64, u64)>);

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
        Self(
            Snapshot {
                version: 2,
                scope,
                watermark: None,
                last_bot: None,
                last_human: None,
                humans: BTreeMap::new(),
                global: Estimate::default(),
                hourly: vec![Estimate::default(); 168],
            },
            BTreeSet::new(),
        )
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
        // Exact half-open window (at - 1h, at], independent of volume.
        while let Some(&(time, author)) = self.1.first() {
            if time > at - 3600 {
                break;
            }
            self.1.pop_first();
            s.humans.remove(&author);
        }
        s.watermark = Some((at, id));
        if let Some(author) = human {
            if let Some(last) = s.last_human {
                let gap = (at - last).min(86400) as u32;
                s.global.learn(gap);
                s.hourly[slot(last)].learn(gap);
            }
            if let Some(old) = s.humans.insert(author, at) {
                self.1.remove(&(old, author));
            }
            self.1.insert((at, author));
            s.last_human = Some(at);
        } else {
            s.last_bot = Some(at)
        }
        Ok(true)
    }

    /// Forecast at or after the last accepted event. Retained author history
    /// does not describe windows that ended before the current watermark.
    pub fn forecast(&self, now: i64) -> Option<Forecast> {
        let s = &self.0;
        let last = s.last_human?;
        if s.watermark.is_some_and(|(at, _)| now < at) {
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
        let recent_authors = s.humans.values().filter(|&&at| at > now - 3600).count();
        // Silence is a separate shadow policy. Preserve the existing
        // 40-minute minimum cooldown even for sub-minute bursts.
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
        let bytes = serde_json::to_vec(&self.0).map_err(|_| Error::InvalidSnapshot)?;
        if bytes.len() > MAX_SNAPSHOT {
            return Err(Error::InvalidSnapshot);
        }
        Ok(bytes)
    }
    pub fn reopen(scope: &Scope, bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_SNAPSHOT {
            return Err(Error::InvalidSnapshot);
        }
        let s: Snapshot = serde_json::from_slice(bytes).map_err(|_| Error::InvalidSnapshot)?;
        if &s.scope != scope {
            return Err(Error::ForeignScope);
        }
        let end = s.watermark.map_or(-1, |w| w.0);
        if end < -1 {
            return Err(Error::InvalidSnapshot);
        }
        if s.version != 2
            || s.hourly.len() != 168
            || s.last_human.is_some_and(|t| !(0..=end).contains(&t))
            || s.last_human.max(s.last_bot) != s.watermark.map(|w| w.0)
            || s.humans.values().copied().max() != s.last_human.filter(|t| *t > end - 3600)
            || (s.last_human.is_none() && s.global.n != 0)
            || s.hourly.iter().fold(0u32, |n, h| n.saturating_add(h.n)) != s.global.n
            || !s.global.valid()
            || !s.hourly.iter().all(|e| e.valid())
            || s.watermark
                .is_some_and(|w| !(0..=253402300799).contains(&w.0))
            || s.last_bot.is_some_and(|t| !(0..=end).contains(&t))
            || s.humans
                .values()
                .any(|t| !((end - 3599).max(0)..=end).contains(t))
        {
            return Err(Error::InvalidSnapshot);
        }
        let expiry = s.humans.iter().map(|(&id, &t)| (t, id)).collect();
        Ok(Self(s, expiry))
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
    #[test]
    fn exact_window_and_late_replay_across_restore() {
        let mut m = Model::new(scope());
        for id in 1..=5000 {
            m.event(&scope(), 100, id, Some(id)).unwrap();
        }
        m.event(&scope(), 101, 5001, Some(5000)).unwrap();
        let bytes = m.snapshot().unwrap();
        let mut m = Model::reopen(&scope(), &bytes).unwrap();
        assert!(!m.event(&scope(), 99, 9999, Some(888)).unwrap());
        assert!(!m.event(&scope(), 101, 5001, Some(9999)).unwrap());
        assert_eq!(m.snapshot().unwrap(), bytes);
        assert_eq!(m.forecast(3699).unwrap().recent_authors, 5000);
        assert_eq!(m.forecast(3700).unwrap().recent_authors, 1);
        m.event(&scope(), 3701, 5002, None).unwrap();
        assert_eq!(m.forecast(3701).unwrap().recent_authors, 0);
        let mut broken: serde_json::Value = serde_json::from_slice(&m.snapshot().unwrap()).unwrap();
        broken["global"]["n"] = 0.into();
        assert_eq!(
            Model::reopen(&scope(), &serde_json::to_vec(&broken).unwrap()),
            Err(Error::InvalidSnapshot)
        );
    }

    #[test]
    fn forecast_rejects_already_pruned_windows_after_bot_events() {
        let mut model = Model::new(scope());
        model.event(&scope(), 100, 1, Some(1)).unwrap();
        model.event(&scope(), 200, 2, Some(2)).unwrap();
        assert_eq!(model.forecast(200).unwrap().recent_authors, 2);
        model.event(&scope(), 3700, 3, None).unwrap();

        let restored = Model::reopen(&scope(), &model.snapshot().unwrap()).unwrap();
        for model in [model, restored] {
            assert!(model.forecast(200).is_none());
            assert!(model.forecast(3699).is_none());
            assert_eq!(model.forecast(3700).unwrap().recent_authors, 1);
        }
    }

    #[test]
    fn chronological_holdout() {
        let mut model = Model::new(scope());
        let mut t = 0i64;
        let mut ema = 0.;
        let mut gaps = Vec::<i64>::new();
        let mut history = [(0i64, 0i64); 168];
        let mut error = [0.; 4];
        let mut idle_error = [0.; 4];
        let (mut n, mut ticks) = (0, 0);
        // Four weeks training and two weeks walk-forward evaluation, UTC.
        // Include overnight/weekend inactivity and an explicit outage.
        for id in 0.. {
            model.event(&scope(), t, id, Some(id % 7)).unwrap();
            let hour = slot(t);
            let mut gap = if hour % 24 < 7 {
                3600
            } else if hour >= 120 {
                900
            } else {
                180
            };
            if t >= 33 * 86400 {
                gap *= 2;
            }
            if t == 30 * 86400 {
                gap = 21600;
            }
            if t >= 42 * 86400 {
                break;
            }
            if t >= 28 * 86400 {
                let mut sample = gaps[gaps.len() - 31..].to_vec();
                sample.sort();
                let (sum, count) = history[hour];
                let estimates = [
                    f64::from(model.forecast(t).unwrap().next_gap),
                    ema,
                    sample[15] as f64,
                    sum as f64 / count as f64,
                ];
                for (i, pred) in estimates.iter().enumerate() {
                    error[i] += (gap as f64 - pred).abs();
                }
                n += 1;
                // At each minute during total silence score remaining wait.
                for elapsed in (60..gap).step_by(60) {
                    for (i, pred) in estimates.iter().enumerate() {
                        idle_error[i] +=
                            ((gap - elapsed) as f64 - (pred - elapsed as f64).max(0.)).abs();
                    }
                    ticks += 1;
                }
            }
            ema = if gaps.is_empty() {
                gap as f64
            } else {
                (7. * ema + gap as f64) / 8.
            };
            history[hour].0 += gap;
            history[hour].1 += 1;
            gaps.push(gap);
            t += gap;
        }
        assert!(n > 1000 && ticks > n);
        eprintln!(
            "holdout n={n} ticks={ticks} model EMA median historical MAE {:?} idle {:?}",
            error.map(|v| v / n as f64),
            idle_error.map(|v| v / ticks as f64)
        );
        assert!(error.iter().all(|v| v.is_finite()));
    }
    proptest::proptest! {
        #[test]
        fn window_matches_full_history(events in proptest::collection::vec((0i64..600,0u64..30),1..160)){
            let mut m=Model::new(scope());
            let mut t=0;
            let mut history=vec![];
            for (id,(gap,author)) in events.into_iter().enumerate(){
                t+=gap;
                m.event(&scope(),t,id as u64,Some(author)).unwrap();
                history.push((t,author));
                if id%17==0 {m=Model::reopen(&scope(),&m.snapshot().unwrap()).unwrap();}
                let expected=history.iter().filter(|(at,_)|t-at<3600).map(|(_,a)|*a).collect::<BTreeSet<_>>();
                assert_eq!(m.forecast(t).unwrap().recent_authors,expected.len());
            }
        }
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
            let old=m.forecast(t+1);
            m.event(&scope(),t+1,999,None).unwrap();
            assert_eq!(old,m.forecast(t+1));
            assert!(m.forecast(t).is_none());
            assert_eq!(Model::reopen(&scope(),&m.snapshot().unwrap()).unwrap(),m);
        }
    }
}
