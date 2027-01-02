//! Existing one-lexer facts for scoped bootstrap; live transition is test-only until the composed
//! owner DDL/witness/incremental-cost gates are qualified. The existing V8
//! personal projection is the direct independent oracle here.
use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Facts {
    pub(super) actor: Option<i64>,
    // Exactly one owned map per source row; occurrence count also proves
    // one message fact when positive. No duplicate filtered token map.
    pub(super) words: BTreeMap<String, i64>,
}
pub(super) fn facts(row: Option<&LexicalRow>, profile: PgLexicalProfile) -> anyhow::Result<Facts> {
    let Some(LexicalRow {
        user: Some(user),
        channel: None,
        text: Some(text),
        ..
    }) = row
    else {
        return Ok(Facts::default());
    };
    if *user == TELEGRAM_SERVICE_USER_ID {
        return Ok(Facts::default());
    }
    let mut result = Facts {
        actor: Some(*user),
        words: BTreeMap::new(),
    };
    visit_message_words(text, profile, |token| {
        let n = result.words.entry(token.to_owned()).or_default();
        *n = n.checked_add(1).context("lexical fact overflow")?;
        Ok(())
    })?;
    Ok(result)
}
// Exact V8 /me filter, not SQL LENGTH or collation-dependent GLOB.
// If materialized in a V10 rank-index key, it is written from here and
// checked on activation, mutation and independent closure.
pub(super) fn personal_eligible(word: &str) -> bool {
    word.chars().count() >= 3 && !word.bytes().all(|b| b.is_ascii_digit())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Dual {
    pub(super) occurrences: i64,
    pub(super) messages: i64,
}
impl Dual {
    pub(super) fn add(&mut self, n: i64, messages: i64) -> anyhow::Result<()> {
        self.occurrences = self
            .occurrences
            .checked_add(n)
            .context("occurrence overflow")?;
        self.messages = self
            .messages
            .checked_add(messages)
            .context("message count overflow")?;
        Ok(())
    }
}
// Borrow token strings from OLD/NEW rather than duplicating tokens. Group
// only one source transition, never across independent pending epochs.
#[cfg(any(test, feature = "turso-origin-audit"))]
pub(super) fn author_deltas<'a>(
    old: &'a Facts,
    new: &'a Facts,
) -> anyhow::Result<BTreeMap<(i64, &'a str), Dual>> {
    let mut changes = BTreeMap::<_, Dual>::new();
    for (facts, sign) in [(old, -1_i64), (new, 1_i64)] {
        if facts.words.is_empty() {
            continue;
        }
        let actor = facts.actor.context("word facts without actor")?;
        for (word, n) in &facts.words {
            ensure!(*n > 0, "nonpositive word fact");
            changes.entry((actor, word.as_str())).or_default().add(
                n.checked_mul(sign).context("signed occurrence overflow")?,
                sign,
            )?;
        }
    }
    changes.retain(|_, delta| delta.occurrences != 0 || delta.messages != 0);
    Ok(changes)
}

// Posting identity is scoped message + token; actor not present in the
// posting row. Handle the actor transfer through author_deltas instead.
#[cfg(test)]
fn changed_postings<'a>(
    old: &'a Facts,
    new: &'a Facts,
) -> Vec<(&'a str, Option<i64>, Option<i64>)> {
    let keys = old
        .words
        .keys()
        .chain(new.words.keys())
        .collect::<std::collections::BTreeSet<_>>();
    keys.into_iter()
        .filter_map(|word| {
            let previous = old.words.get(word).copied();
            let actual = new.words.get(word).copied();
            (previous != actual).then_some((word.as_str(), previous, actual))
        })
        .collect()
}

// Test oracle maps, not a second live projection.
#[cfg(test)]
fn absolute(f: &Facts) -> BTreeMap<(i64, String), Dual> {
    f.words
        .iter()
        .map(|(word, n)| {
            (
                (f.actor.expect("nonempty words own author"), word.clone()),
                Dual {
                    occurrences: *n,
                    messages: 1,
                },
            )
        })
        .collect()
}

#[cfg(test)]
fn lexical(user: Option<i64>, channel: Option<i64>, text: Option<&str>) -> LexicalRow {
    LexicalRow {
        user,
        channel,
        text: text.map(str::to_owned),
        activity: None,
    }
}

#[test]
fn v10_lexical_transition_exactly_preserves_v8_personal_filter_and_actor_deltas()
-> anyhow::Result<()> {
    let profile = crate::features::lexical_profile::fixture_profile();
    let cases = [
        None,
        Some(lexical(None, None, Some("ignored phrase"))),
        Some(lexical(Some(10), Some(42), Some("ignored channel"))),
        Some(lexical(
            Some(TELEGRAM_SERVICE_USER_ID),
            None,
            Some("ignored service"),
        )),
        Some(lexical(Some(10), None, None)),
        Some(lexical(Some(10), None, Some(""))),
        Some(lexical(Some(10), None, Some("a a 7 12 123 123 ab abc ABC"))),
        Some(lexical(Some(20), None, Some("a a 7 12 123 123 ab abc ABC"))),
        Some(lexical(Some(10), None, Some("123 123 123 abc ABC abc"))),
        Some(lexical(Some(10), None, Some("abc abc 123"))),
        Some(lexical(
            Some(10),
            None,
            Some("/topword@fixture_bot abc abc"),
        )),
        Some(lexical(Some(10), None, Some("/cmd@fixture_bot abc abc"))),
        Some(lexical(
            Some(10),
            None,
            Some("Оля, что ты сделала! ОЛЯ ЧТО ТЫ СДЕЛАЛА"),
        )),
        Some(lexical(Some(20), None, Some("оля что ты сделала"))),
        Some(lexical(
            Some(10),
            None,
            Some("оля https://fixture.invalid/z что ты сделала"),
        )),
        Some(lexical(Some(10), None, Some("ёж ёжик ЁЖ а а"))),
        Some(lexical(
            Some(10),
            None,
            Some("Kelvin KELVIN word² wordⅣ İSTANBUL οσ"),
        )),
        Some(lexical(Some(10), None, Some("猫１２３ 😀 Café café А15"))),
        Some(lexical(Some(10), None, Some("ab cd ab"))),
        Some(lexical(Some(10), None, Some("ab ab cd"))),
    ];

    let mut pairs = 0;
    for old in &cases {
        for new in &cases {
            let from = facts(old.as_ref(), profile)?;
            let into = facts(new.as_ref(), profile)?;
            // Independent historical implemented V8 filter/delta.
            let mut legacy = BTreeMap::new();
            add_tokens(&mut legacy, old.as_ref(), profile, -1)?;
            add_tokens(&mut legacy, new.as_ref(), profile, 1)?;
            legacy.retain(|_, n| *n != 0);
            let dual = author_deltas(&from, &into)?;
            let projected = dual
                .iter()
                .filter_map(|((actor, word), delta)| {
                    (personal_eligible(word) && delta.occurrences != 0)
                        .then_some(((*actor, (*word).to_owned()), delta.occurrences))
                })
                .collect::<BTreeMap<_, _>>();
            assert_eq!(projected, legacy);

            // Apply signed deltas to the complete author facts; recompute
            // independently from target lexical row and compare exactly.
            let mut current = absolute(&from);
            for ((actor, word), d) in dual {
                let key = (actor, word.to_owned());
                let count = current.entry(key.clone()).or_default();
                count.add(d.occurrences, d.messages)?;
                ensure!(
                    count.occurrences >= count.messages && count.messages >= 0,
                    "dual underflow"
                );
                if count.messages == 0 {
                    ensure!(
                        count.occurrences == 0,
                        "remaining occurrences without message"
                    );
                    current.remove(&key);
                }
            }
            assert_eq!(current, absolute(&into));

            let mut postings = from.words.clone();
            for (key, previous, new) in changed_postings(&from, &into) {
                assert_eq!(postings.get(key).copied(), previous);
                match new {
                    Some(n) => {
                        postings.insert(key.to_owned(), n);
                    }
                    None => {
                        postings.remove(key);
                    }
                }
            }
            assert_eq!(postings, into.words);
            pairs += 1;
        }
    }
    assert_eq!(pairs, 400);
    // Exact examples: short/numeric are materialized for /topword only.
    let f = facts(cases[6].as_ref(), profile)?;
    assert_eq!(f.words["a"], 2);
    assert_eq!(f.words["123"], 2);
    assert_eq!(f.words["abc"], 2);
    assert!(!personal_eligible("a") && !personal_eligible("123") && personal_eligible("abc"));
    assert!(facts(cases[10].as_ref(), profile)?.words.is_empty());
    let transferred = facts(cases[7].as_ref(), profile)?;
    assert!(changed_postings(&f, &transferred).is_empty());
    assert_eq!(author_deltas(&f, &transferred)?.len(), f.words.len() * 2);
    println!("v10 lexical gate exact {pairs} OLD/NEW pairs, no owner activation");
    Ok(())
}
