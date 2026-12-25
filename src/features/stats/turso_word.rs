//! Exact lexical candidate for historical `/topword` (not MCP FTS).
//! This mirrors the SQL span and command policy using an explicitly verified
//! generated PG locale profile, never host Unicode/libc assumptions.
use crate::features::lexical_profile::PgLexicalProfile;
use anyhow::{Context, ensure};

pub(super) struct Needle {
    tokens: Vec<String>,
    profile: PgLexicalProfile,
}

impl Needle {
    pub(super) fn from_command_word(word: &str, profile: PgLexicalProfile) -> anyhow::Result<Self> {
        // This is the existing command parser's output contract, not an
        // alternative parser or a new candidate/result cap.
        ensure!(
            !word.is_empty()
                && word
                    .split(' ')
                    .all(|token| !token.is_empty() && token.chars().all(char::is_alphanumeric)),
            "topword staging requires a normalized command word"
        );
        Ok(Self {
            tokens: word.split(' ').map(|token| profile.lower(token)).collect(),
            profile,
        })
    }

    #[cfg(any(
        all(test, feature = "search-turso"),
        all(feature = "turso-origin-audit", unix)
    ))]
    pub(super) fn single_token(&self) -> Option<&str> {
        (self.tokens.len() == 1).then(|| self.tokens[0].as_str())
    }

    pub(super) fn occurrences(&self, source: &str) -> anyhow::Result<i64> {
        let source = self.profile.lower(source);
        if !source.contains(self.tokens[0].as_str()) {
            return Ok(0);
        }
        let mut count = 0i64;
        visit_lowered_spans(&source, self.profile, |span| {
            count = count
                .checked_add(self.count_span(span)?)
                .context("topword occurrence overflow")?;
            Ok(())
        })?;
        Ok(count)
    }

    fn count_span(&self, span: &str) -> anyhow::Result<i64> {
        let words = words_in_span(span, self.profile).collect::<Vec<_>>();
        // Sliding windows preserve overlapping phrase occurrences.
        i64::try_from(
            words
                .windows(self.tokens.len())
                .filter(|window| {
                    window
                        .iter()
                        .zip(&self.tokens)
                        .all(|(actual, expected)| *actual == expected.as_str())
                })
                .count(),
        )
        .context("topword occurrence overflow")
    }
}

fn words_in_span(span: &str, profile: PgLexicalProfile) -> impl Iterator<Item = &str> {
    span.split(move |c: char| !(profile.is_alnum(c) || matches!(c, 'а'..='я' | 'ё')))
        .filter(|word| !word.is_empty())
}

/// Shared exact lexer for personal word counts. URL spans and self-query
/// exclusion are identical to Topword, not a second token policy.
pub(crate) fn visit_message_words(
    source: &str,
    profile: PgLexicalProfile,
    mut visitor: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let source = profile.lower(source);
    visit_lowered_spans(&source, profile, |span| {
        for word in words_in_span(span, profile) {
            visitor(word)?;
        }
        Ok(())
    })
}

fn visit_lowered_spans(
    source: &str,
    profile: PgLexicalProfile,
    mut visitor: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let Some(source) = strip_command(source, profile) else {
        return Ok(());
    };
    let mut start = 0;
    let mut at = 0;
    while at < source.len() {
        if let Some(end) = url_end(source, at, profile) {
            visitor(&source[start..at])?;
            start = end;
            at = end;
        } else {
            at += source[at..].chars().next().unwrap().len_utf8();
        }
    }
    visitor(&source[start..])
}

fn ascii_command_byte(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
}

/// None means the entire archived self-query is excluded. Other recognized
/// command prefixes are removed; malformed prefixes are left unchanged.
fn strip_command(text: &str, profile: PgLexicalProfile) -> Option<&str> {
    let candidate = text.trim_start_matches(|c| profile.is_space(c));
    let Some(rest) = candidate.strip_prefix('/') else {
        return Some(text);
    };
    let name_end = rest.bytes().take_while(|b| ascii_command_byte(*b)).count();
    if name_end == 0 {
        return Some(text);
    }
    let name = &rest[..name_end];
    let mut tail = &rest[name_end..];
    if let Some(suffix) = tail.strip_prefix('@') {
        let end = suffix
            .bytes()
            .take_while(|b| ascii_command_byte(*b))
            .count();
        if end == 0 {
            return Some(text);
        }
        tail = &suffix[end..];
    }
    if tail.chars().next().is_some_and(|c| !profile.is_space(c)) {
        return Some(text);
    }
    if name == "topword" {
        None
    } else {
        Some(tail.trim_start_matches(|c| profile.is_space(c)))
    }
}

/// Match the documented lexical URL rule, not a generic URL parser. A valid
/// match needs at least one char past the protocol prefix. Keeping each span
/// separate prevents phrases matching across the discarded URL.
fn url_end(text: &str, at: usize, profile: PgLexicalProfile) -> Option<usize> {
    if text[..at]
        .chars()
        .next_back()
        .is_some_and(|c| profile.is_alnum(c) || matches!(c, '_' | '.' | '@' | '-'))
    {
        return None;
    }
    let suffix = &text[at..];
    let prefix = ["https://", "http://", "tg://", "www."]
        .into_iter()
        .find(|p| suffix.starts_with(p))?;
    let payload = &suffix[prefix.len()..];
    let end = payload
        .char_indices()
        .find(|(_, c)| profile.is_space(*c) || matches!(*c, '<' | '>'))
        .map_or(payload.len(), |(i, _)| i);
    (end != 0).then_some(at + prefix.len() + end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_russian_and_ascii_phrase_lexer_independent_cases() -> anyhow::Result<()> {
        for (text, word, expected) in [
            ("ЖИВАЯ вода, живая ВОДА!", "живая вода", 2),
            ("Живая—вода", "живая вода", 1),
            ("неживая водами", "живая вода", 0),
            (
                "живая https://youtube.com/watch?v=fixture вода",
                "живая вода",
                0,
            ),
            ("живая <TG://resolve?domain=fixture> вода", "живая вода", 0),
            ("ЁЖ––ёж… ЁЖ", "ёж ёж", 2),
            ("Ёжика Ёж 12ёж ёж2 _ёж_", "ёж", 2),
            ("Еж ёж ЁЖ", "ёж", 2),
            ("/watch@fixture_bot а а а", "а а", 2),
            ("/topword@fixture_bot а а а", "а а", 0),
            ("  /TOPWORD а а", "а а", 0),
            ("/topwordish а а", "а а", 1),
            ("/topword@ а а", "а а", 1),
            (" /watch@fixture_bot а", "watch", 0),
            ("/watch@fixture_bot@bad а", "watch", 1),
            ("newww.fixture/look", "newww", 1),
            ("www.fixture/look", "www", 0),
            ("namehttp://inside.invalid/seed", "namehttp", 1),
            ("https://external.invalid/seed", "seed", 0),
            ("http://", "http", 1),
            ("http://<x>", "http", 1),
            ("example.test/watch", "watch", 1),
            ("ёж ☃ ёж", "ёж ёж", 1),
            ("ёж_ёж", "ёж ёж", 1),
            ("ёж — лишний ёж", "ёж ёж", 0),
            ("ёж www.test/ёж ёж", "ёж ёж", 0),
            ("@www.test/ёж", "ёж", 1),
            ("-www.test/ёж", "ёж", 1),
            ("(www.test/ёж)", "ёж", 0),
            ("word²", "word", 1),
            ("word½", "word", 1),
            ("word①", "word", 1),
            ("wordⅣ", "word", 0),
            ("word٣", "word", 0),
            ("word१", "word", 0),
            ("word𝟘", "word", 0),
            ("/topword\u{a0}word", "word", 1),
            ("/topword\u{1680}word", "word", 0),
            ("/topword\u{2007}word", "word", 1),
            ("/topword\u{202F}word", "word", 1),
            ("/topword\u{85}word", "word", 1),
            ("/topword\u{2009}word", "word", 0),
            ("/topword\u{3000}word", "word", 0),
            ("word\u{345}", "word", 0),
            ("word\u{3099}", "word", 1),
        ] {
            assert_eq!(
                Needle::from_command_word(
                    word,
                    crate::features::lexical_profile::fixture_profile()
                )?
                .occurrences(text)?,
                expected,
                "{text:?} / {word:?}"
            );
        }
        assert!(
            Needle::from_command_word("a  b", crate::features::lexical_profile::fixture_profile())
                .is_err()
        );
        assert!(
            Needle::from_command_word("", crate::features::lexical_profile::fixture_profile())
                .is_err()
        );
        Ok(())
    }
}
