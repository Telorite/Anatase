//! A fact is a distinct human author/day in one authorized chat. The query
//! checks D0 against all retained history before restricting cohort admission.
use super::types::{RetentionSummary, Returns};
use std::collections::{BTreeSet, HashMap};

pub(super) fn summary(activity: &[(i64, i64)], today: i64) -> RetentionSummary {
    let mut authors = HashMap::<_, BTreeSet<_>>::new();
    for &(user, day) in activity {
        if day < today {
            authors.entry(user).or_default().insert(day);
        }
    }
    let count = |horizon| {
        let mut result = Returns::default();
        for days in authors.values() {
            let mut days = days.iter().copied();
            let Some(first) = days.next() else { continue };
            let Some(last) = first.checked_add(horizon) else {
                continue;
            };
            if last >= today {
                continue;
            }
            result.eligible += 1;
            if days.next().is_some_and(|return_day| return_day <= last) {
                result.returned += 1;
            }
        }
        (result.eligible > 0).then_some(result)
    };
    RetentionSummary {
        d1: count(1),
        d7: count(7),
        d30: count(30),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn ratio_of_sums() {
        let mut facts = vec![(1, 0), (2, 0), (1, 1), (2, 1)];
        facts.extend((3..103).map(|id| (id, 1)));
        facts.extend((3..13).map(|id| (id, 2)));
        assert_eq!(
            summary(&facts, 3).d1,
            Some(Returns {
                eligible: 102,
                returned: 12
            })
        );
    }

    #[test]
    fn distinct_inclusive_and_mature() {
        let facts = [
            (1, 0),
            (1, 3),
            (1, 3),
            (2, 0),
            (2, 7),
            (3, 0),
            (3, 30),
            (4, 0),
            (4, 31),
        ];
        assert_eq!(summary(&facts, 7).d7, None);
        assert_eq!(summary(&facts, 30).d30, None);
        let s = summary(&facts, 31);
        assert_eq!(s.d1.unwrap().returned, 0);
        assert_eq!(s.d7.unwrap().returned, 2);
        assert_eq!(
            s.d30,
            Some(Returns {
                eligible: 4,
                returned: 3
            })
        );
    }

    proptest! {
        #[test]
        fn agrees_with_per_day_oracle(mut facts in prop::collection::vec((0i64..10,-50i64..5),0..100)) {
            let s=summary(&facts,0);
            facts.reverse();
            facts.extend_from_within(..);
            let replay=summary(&facts,0);
            for (n,result,duplicate) in [(1,s.d1,replay.d1),(7,s.d7,replay.d7),(30,s.d30,replay.d30)] {
                let mut expected=Returns::default();
                for user in 0..10 {
                    if let Some(first)=(-50..-n).find(|d| facts.contains(&(user,*d))) {
                        expected.eligible+=1;
                        expected.returned+=usize::from((1..=n).any(|offset|facts.contains(&(user,first+offset))));
                    }
                }
                prop_assert_eq!(result,duplicate);
                prop_assert_eq!(result,(expected.eligible>0).then_some(expected));
            }
        }
    }
}
