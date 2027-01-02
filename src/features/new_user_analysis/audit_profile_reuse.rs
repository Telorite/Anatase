//! Shared current-profile identity reuse counters. Exact keys are
//! locale-independent Unicode scalar lowercase and PostgreSQL-style space
//! trimming. No alias-history or homoglyph matching is introduced.
use anyhow::Context;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ProfileReuseCounts {
    pub username: i64,
    pub username_spammer: i64,
    pub display_name: i64,
    pub display_name_spammer: i64,
    pub personal_channel_title: i64,
    pub personal_channel_title_spammer: i64,
}

pub(super) fn display_name(first: Option<&str>, last: Option<&str>) -> Option<String> {
    let joined = [first, last]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    let text = joined.trim_matches(' ');
    (!text.is_empty()).then(|| text.to_owned())
}
fn key(value: Option<&str>, minimum_chars: usize) -> Option<String> {
    let value = value?.trim_matches(' ');
    if value.chars().count() < minimum_chars {
        return None;
    }
    Some(value.chars().flat_map(char::to_lowercase).collect())
}

fn matches_key(value: Option<&str>, expected: &str) -> bool {
    value.is_some_and(|candidate| {
        candidate
            .trim_matches(' ')
            .chars()
            .flat_map(char::to_lowercase)
            .eq(expected.chars())
    })
}

/// All three counters are reduced during one source scan. The target's
/// channel-title length gate applies before normalizing, exactly as the
/// existing PostgreSQL query; candidates have no separate length gate.
pub(super) struct ProfileReuseAccumulator {
    target_keys: [Option<String>; 3],
    counts: ProfileReuseCounts,
}

fn count_match(
    total: &mut i64,
    spammers: &mut i64,
    matched: bool,
    spammer: bool,
) -> anyhow::Result<()> {
    if matched {
        *total = total
            .checked_add(1)
            .context("profile reuse count overflow")?;
        if spammer {
            *spammers = spammers
                .checked_add(1)
                .context("profile reuse spammer count overflow")?;
        }
    }
    Ok(())
}

impl ProfileReuseAccumulator {
    pub(super) fn new(
        username: Option<&str>,
        first: Option<&str>,
        last: Option<&str>,
        channel_title: Option<&str>,
    ) -> Self {
        Self {
            target_keys: [
                key(username, 1),
                key(display_name(first, last).as_deref(), 1),
                key(channel_title, 4),
            ],
            counts: ProfileReuseCounts::default(),
        }
    }
    pub(super) fn has_keys(&self) -> bool {
        self.target_keys.iter().any(Option::is_some)
    }
    pub(super) fn observe(
        &mut self,
        username: Option<&str>,
        first: Option<&str>,
        last: Option<&str>,
        channel_title: Option<&str>,
        spammer: bool,
    ) -> anyhow::Result<()> {
        let keys = &self.target_keys;
        count_match(
            &mut self.counts.username,
            &mut self.counts.username_spammer,
            keys[0]
                .as_ref()
                .is_some_and(|target| matches_key(username, target)),
            spammer,
        )?;
        count_match(
            &mut self.counts.display_name,
            &mut self.counts.display_name_spammer,
            keys[1]
                .as_ref()
                .is_some_and(|target| matches_key(display_name(first, last).as_deref(), target)),
            spammer,
        )?;
        count_match(
            &mut self.counts.personal_channel_title,
            &mut self.counts.personal_channel_title_spammer,
            keys[2]
                .as_ref()
                .is_some_and(|target| matches_key(channel_title, target)),
            spammer,
        )?;
        Ok(())
    }
    pub(super) fn finish(self) -> ProfileReuseCounts {
        self.counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_reuse_keys_trim_outer_spaces_and_preserve_inner_and_unicode() {
        let mut a = ProfileReuseAccumulator::new(
            Some(" Foo "),
            Some("  Имя "),
            Some(" Фамилия "),
            Some("İİi̇"),
        );
        assert!(a.has_keys());
        a.observe(Some("foo"), Some("имя   фамилия"), None, Some("i̇i̇i̇"), true)
            .unwrap();
        a.observe(Some("FOO"), Some("Имя Фамилия"), None, Some("İİi̇"), false)
            .unwrap();
        a.observe(
            Some("foo\t"),
            Some("имя   фамилия"),
            None,
            Some("iii"),
            true,
        )
        .unwrap();
        assert_eq!(
            a.finish(),
            ProfileReuseCounts {
                username: 2,
                username_spammer: 1,
                display_name: 2,
                display_name_spammer: 2,
                personal_channel_title: 2,
                personal_channel_title_spammer: 1
            }
        );
    }
    #[test]
    fn null_empty_and_short_title_never_match() {
        let mut a = ProfileReuseAccumulator::new(Some(" "), None, Some(""), Some(" abc "));
        assert!(!a.has_keys());
        a.observe(Some(" "), None, Some(""), Some("ABC"), true)
            .unwrap();
        assert_eq!(a.finish(), ProfileReuseCounts::default());
        let mut a = ProfileReuseAccumulator::new(None, None, None, Some("i̇i̇"));
        a.observe(None, None, None, Some("İİ"), false).unwrap();
        assert_eq!(a.finish().personal_channel_title, 1);
    }
}
