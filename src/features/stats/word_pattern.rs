//! Compiled `/topword` templates: one field matcher per query field,
//! applied to whole archive tokens inside one fragment at a time.
//!
//! Tokens arrive already lowered by the storage rules (PostgreSQL
//! `lower(...)` or the verified Turso lexical profile). Literal mask
//! parts are lowered here with Unicode rules; regex fields compile
//! case-insensitively by default so the typed case still matches.
use std::time::Instant;

use anatase_engine_api::WordQuery;
use anyhow::Context;

/// Template rejected before any search: syntax error, a pattern that
/// accepts the empty word, compiled-size overflow, or template length/field count.
#[derive(Debug)]
pub struct InvalidTemplate;

impl std::fmt::Display for InvalidTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid topword template")
    }
}

impl std::error::Error for InvalidTemplate {}

/// The shared scan deadline passed. Callers must not publish a partial
/// ranking for this message set.
#[derive(Debug)]
pub struct TemplateTimedOut;

impl std::fmt::Display for TemplateTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("topword template scan timed out")
    }
}

impl std::error::Error for TemplateTimedOut {}

pub const TEMPLATE_MAX_FIELDS: usize = anatase_commands::TOP_WORD_MAX_TEMPLATE_FIELDS;
pub const REGEX_COMPILED_SIZE_LIMIT: usize =
    anatase_commands::TOP_WORD_TEMPLATE_COMPILED_SIZE_LIMIT;

enum Field {
    AnyWord,
    Exact(String),
    Pattern(regex::Regex),
}

impl Field {
    fn matches(&self, token: &str) -> bool {
        match self {
            Self::AnyWord => !token.is_empty(),
            Self::Exact(literal) => token == literal,
            Self::Pattern(pattern) => pattern.is_match(token),
        }
    }
}

pub struct WordPattern {
    fields: Vec<Field>,
    display: String,
    kind: crate::features::stats::types::TopWordKind,
}

impl WordPattern {
    /// Literal parts (exact fields and mask segments) must be lowered by
    /// the storage's own rules — PostgreSQL `lower()` or the verified
    /// Turso lexical profile — because archive tokens are lowered that
    /// way, and Rust `to_lowercase()` disagrees on inputs such as the
    /// Greek final sigma or `İ`. Production paths pass their storage
    /// lowering via `compile_with_lower`; this convenience constructor
    /// is for tests and profile-free callers only.
    pub fn compile(query: &WordQuery<'_>) -> Result<Self, InvalidTemplate> {
        Self::compile_with_lower(query, &|text| text.to_lowercase())
    }

    pub fn compile_with_lower(
        query: &WordQuery<'_>,
        lower: &dyn Fn(&str) -> String,
    ) -> Result<Self, InvalidTemplate> {
        Self::with_size_limit_and_lower(query, REGEX_COMPILED_SIZE_LIMIT, lower)
    }

    pub fn with_size_limit(
        query: &WordQuery<'_>,
        size_limit: usize,
    ) -> Result<Self, InvalidTemplate> {
        Self::with_size_limit_and_lower(query, size_limit, &|text| text.to_lowercase())
    }

    pub fn with_size_limit_and_lower(
        query: &WordQuery<'_>,
        size_limit: usize,
        lower: &dyn Fn(&str) -> String,
    ) -> Result<Self, InvalidTemplate> {
        let display = query.display();
        let (raw_fields, is_phrase) = match query {
            WordQuery::Phrase(word) => (word.split(' ').collect::<Vec<_>>(), true),
            WordQuery::Mask(mask) => (mask.split_whitespace().collect::<Vec<_>>(), false),
            WordQuery::Regex(pattern) => (pattern.split_whitespace().collect::<Vec<_>>(), false),
        };
        if raw_fields.is_empty()
            || raw_fields.iter().any(|field| field.is_empty())
            || (!is_phrase && !anatase_commands::top_word_template_within_limits(&display))
        {
            return Err(InvalidTemplate);
        }
        let all_words = matches!(query, WordQuery::Mask(_))
            && raw_fields.len() == 1
            && raw_fields[0].chars().all(|c| c == '*');
        let kind = match query {
            WordQuery::Phrase(_) => crate::features::stats::types::TopWordKind::Phrase,
            WordQuery::Mask(_) if all_words => crate::features::stats::types::TopWordKind::AllWords,
            WordQuery::Mask(_) => crate::features::stats::types::TopWordKind::Mask,
            WordQuery::Regex(_) => crate::features::stats::types::TopWordKind::Regex,
        };
        let mut fields = Vec::with_capacity(raw_fields.len());
        for raw in raw_fields {
            fields.push(match query {
                WordQuery::Phrase(_) => Field::Exact(lower(raw)),
                WordQuery::Mask(_) => mask_field(raw, size_limit, lower)?,
                WordQuery::Regex(_) => regex_field(raw, size_limit)?,
            });
        }
        Ok(Self {
            fields,
            display,
            kind,
        })
    }

    pub fn display(&self) -> &str {
        &self.display
    }

    pub fn kind(&self) -> crate::features::stats::types::TopWordKind {
        self.kind
    }

    /// Report kind for a query without compiling it (the storage layer
    /// compiles once with its own lowering and caller supplies rows).
    pub fn kind_of(query: &WordQuery<'_>) -> crate::features::stats::types::TopWordKind {
        use crate::features::stats::types::TopWordKind;
        match query {
            WordQuery::Phrase(_) => TopWordKind::Phrase,
            WordQuery::Mask(mask) => {
                let mut fields = mask.split_whitespace();
                let single = fields.next();
                if fields.next().is_none()
                    && single.is_some_and(|field| field.chars().all(|c| c == '*'))
                {
                    TopWordKind::AllWords
                } else {
                    TopWordKind::Mask
                }
            }
            WordQuery::Regex(_) => TopWordKind::Regex,
        }
    }

    /// Literal texts that must pass through the storage lowering before
    /// compilation: exact mask fields and the segments of prefix/suffix
    /// masks. Regex fields carry no literals (they stay verbatim).
    pub fn literal_parts(query: &WordQuery<'_>) -> Vec<String> {
        let mut parts: Vec<String> = Vec::new();
        let mut push = |text: &str| {
            if !text.is_empty() && !parts.iter().any(|seen| seen == text) {
                parts.push(text.to_string());
            }
        };
        match query {
            WordQuery::Phrase(word) => {
                for token in word.split(' ').filter(|token| !token.is_empty()) {
                    push(token);
                }
            }
            WordQuery::Mask(mask) => {
                for field in mask.split_whitespace() {
                    if field.chars().all(|c| c == '*') {
                        continue;
                    }
                    for part in field.split('*') {
                        push(part);
                    }
                }
            }
            WordQuery::Regex(_) => {}
        }
        parts
    }

    /// Occurrences in one message: sliding windows per fragment, at most
    /// one occurrence per window position even if several fields could
    /// match. Fragments never join across a link, message, or chat.
    pub fn count_message(
        &self,
        fragments: &[Vec<String>],
        deadline: Instant,
    ) -> anyhow::Result<i64> {
        if Instant::now() >= deadline {
            return Err(anyhow::Error::new(TemplateTimedOut));
        }
        let width = self.fields.len();
        let mut total = 0i64;
        let mut windows_seen = 0usize;
        for fragment in fragments {
            if fragment.len() < width {
                continue;
            }
            for window in fragment.windows(width) {
                windows_seen += 1;
                if windows_seen.is_multiple_of(1024) && Instant::now() >= deadline {
                    return Err(anyhow::Error::new(TemplateTimedOut));
                }
                if self
                    .fields
                    .iter()
                    .zip(window.iter())
                    .all(|(field, token)| field.matches(token))
                {
                    total = total
                        .checked_add(1)
                        .context("topword occurrence overflow")?;
                }
            }
        }
        Ok(total)
    }
}

fn build_pattern(
    body: String,
    size_limit: usize,
    case_insensitive: bool,
) -> Result<regex::Regex, InvalidTemplate> {
    regex::RegexBuilder::new(&body)
        .case_insensitive(case_insensitive)
        .size_limit(size_limit)
        .dfa_size_limit(size_limit)
        .build()
        .map_err(|_| InvalidTemplate)
}

fn mask_field(
    raw: &str,
    size_limit: usize,
    lower: &dyn Fn(&str) -> String,
) -> Result<Field, InvalidTemplate> {
    if raw.chars().all(|c| c == '*') {
        return Ok(Field::AnyWord);
    }
    if !raw.contains('*') {
        return Ok(Field::Exact(lower(raw)));
    }
    // Consecutive stars collapse to one separator; a star at either edge
    // still contributes its `.*` (`кот*` is a prefix mask, not exact).
    let mut collapsed = String::with_capacity(raw.len());
    let mut previous_star = false;
    for c in raw.chars() {
        if c == '*' {
            if previous_star {
                continue;
            }
            previous_star = true;
        } else {
            previous_star = false;
        }
        collapsed.push(c);
    }
    let mut body = String::new();
    for (index, part) in collapsed.split('*').enumerate() {
        if index > 0 {
            body.push_str(".*");
        }
        body.push_str(&regex::escape(&lower(part)));
    }
    // Case-sensitive on purpose: literal parts and archive tokens are
    // both already storage-lowered. Folding again would equate letters
    // the storage keeps apart (e.g. σ vs ς, Cyrillic В vs ᲀ).
    let pattern = build_pattern(format!(r"\A{body}\z"), size_limit, false)?;
    Ok(Field::Pattern(pattern))
}

fn regex_field(raw: &str, size_limit: usize) -> Result<Field, InvalidTemplate> {
    // One shared construction: syntax-checks the raw field, anchors it,
    // and compiles once. The anchored pattern's empty match is exactly
    // the empty-word acceptance the template rules reject.
    let pattern = anatase_commands::build_template_field_with_limit(raw, size_limit)
        .map_err(|_| InvalidTemplate)?;
    if pattern.is_match("") {
        return Err(InvalidTemplate);
    }
    Ok(Field::Pattern(pattern))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anatase_engine_api::WordQuery;

    fn fragments(parts: &[&[&str]]) -> Vec<Vec<String>> {
        parts
            .iter()
            .map(|part| part.iter().map(|s| s.to_string()).collect())
            .collect()
    }

    fn count(query: WordQuery<'_>, parts: &[&[&str]]) -> anyhow::Result<i64> {
        let pattern = WordPattern::compile(&query).map_err(anyhow::Error::new)?;
        pattern.count_message(
            &fragments(parts),
            Instant::now() + std::time::Duration::from_secs(10),
        )
    }

    #[test]
    fn spec_acceptance_rows_count_occurrences_and_messages() -> anyhow::Result<()> {
        let cats: &[&[&str]] = &[&["кот", "коты", "и", "котлета"], &["кота"]];
        // (query, fragments, occurrences, messages-with-a-match)
        let rows: Vec<(WordQuery<'_>, i64, i64)> = vec![
            (WordQuery::Regex("кот[ыа]?"), 3, 2),
            (WordQuery::Mask("кот*"), 4, 2),
            (WordQuery::Mask("*"), 5, 2),
        ];
        for (query, occurrences, messages) in rows {
            let pattern = WordPattern::compile(&query).map_err(anyhow::Error::new)?;
            let mut total = 0i64;
            let mut matched_messages = 0i64;
            for fragment_message in cats {
                let found = pattern.count_message(
                    &fragments(&[fragment_message]),
                    Instant::now() + std::time::Duration::from_secs(10),
                )?;
                total += found;
                matched_messages += i64::from(found > 0);
            }
            assert_eq!(total, occurrences, "{query:?}");
            assert_eq!(matched_messages, messages, "{query:?}");
        }

        assert_eq!(count(WordQuery::Regex("а а"), &[&["а", "а", "а"]])?, 2);
        assert_eq!(
            count(WordQuery::Regex("кот кот"), &[&["кот"], &["кот"]],)?,
            0,
            "a link splits the message into independent fragments"
        );
        assert_eq!(
            count(WordQuery::Regex("[а-яё]+"), &[&["ёж", "ёж", "42"]])?,
            2
        );
        assert_eq!(count(WordQuery::Mask("*"), &[&["кот"], &["кот"]])?, 2);
        Ok(())
    }

    #[test]
    fn mask_stars_collapse_and_stand_for_one_word() -> anyhow::Result<()> {
        assert_eq!(count(WordQuery::Mask("**кот"), &[&["скот"]])?, 1);
        assert_eq!(count(WordQuery::Mask("** кот"), &[&["кот"]])?, 0);
        assert_eq!(count(WordQuery::Mask("** кот"), &[&["и", "кот"]])?, 1);
        assert_eq!(count(WordQuery::Mask("* кот"), &[&["кот"]])?, 0);
        assert_eq!(count(WordQuery::Mask("* кот"), &[&["и", "кот"]])?, 1);
        assert_eq!(count(WordQuery::Mask("кот**кот"), &[&["коткот"]])?, 1);
        assert_eq!(count(WordQuery::Mask("кот*"), &[&["кот"]])?, 1);
        // Literal mask parts are escaped, not regex syntax.
        assert_eq!(count(WordQuery::Mask("a.c*"), &[&["abc"]])?, 0);
        assert!(
            WordPattern::compile(&WordQuery::Mask("**"))
                .map_err(anyhow::Error::new)?
                .kind()
                == crate::features::stats::types::TopWordKind::AllWords
        );
        assert!(
            WordPattern::compile(&WordQuery::Mask("* кот"))
                .map_err(anyhow::Error::new)?
                .kind()
                != crate::features::stats::types::TopWordKind::AllWords
        );
        Ok(())
    }

    #[test]
    fn regex_fields_are_anchored_case_insensitive_and_single_counted() -> anyhow::Result<()> {
        assert_eq!(
            count(
                WordQuery::Regex("КОт[ЫА]?"),
                &[&["кот", "коты", "кота", "котлета"]]
            )?,
            3
        );
        assert_eq!(
            count(
                WordQuery::Regex("ёж|еж|ёжик|ежик"),
                &[&["ёж", "еж", "ёжик", "ежик", "ёжика"]],
            )?,
            4
        );
        // One window counts once even when alternatives overlap.
        assert_eq!(count(WordQuery::Regex("кот|кот"), &[&["кот"]])?, 1);
        assert_eq!(
            count(WordQuery::Regex("рыжий кот[а-яё]*"), &[&["рыжий", "кота"]])?,
            1
        );
        Ok(())
    }

    #[test]
    fn mask_literals_use_the_storage_lowering_not_rust_lowercase() -> anyhow::Result<()> {
        // Storage profiles lower per character (Turso lexical profile) or
        // via PostgreSQL lower() (PG path): Σ becomes medial σ even at a
        // word end and İ becomes the single character i. Rust
        // to_lowercase() instead yields final sigma ς and i+combining dot,
        // which would never match those archive tokens.
        let storage_lower = |text: &str| {
            text.chars()
                .map(|c| match c {
                    'Σ' => 'σ',
                    'İ' => 'i',
                    c => c,
                })
                .collect::<String>()
                .to_lowercase()
        };
        let greek = WordPattern::compile_with_lower(&WordQuery::Mask("ΟΣ *"), &storage_lower)
            .map_err(anyhow::Error::new)?;
        assert_eq!(
            greek.count_message(
                &fragments(&[&["οσ", "α"]]),
                Instant::now() + std::time::Duration::from_secs(10),
            )?,
            1
        );
        let turkish =
            WordPattern::compile_with_lower(&WordQuery::Mask("İSTANBUL *"), &storage_lower)
                .map_err(anyhow::Error::new)?;
        assert_eq!(
            turkish.count_message(
                &fragments(&[&["istanbul", "map"]]),
                Instant::now() + std::time::Duration::from_secs(10),
            )?,
            1
        );
        // Masks must not fold a second time: storage-lowered σ in the
        // pattern must not match the distinct token ς (and vice versa a
        // real σ token still matches).
        let sigma_mask = WordPattern::compile_with_lower(&WordQuery::Mask("Σ* *"), &storage_lower)
            .map_err(anyhow::Error::new)?;
        let at = Instant::now() + std::time::Duration::from_secs(10);
        assert_eq!(
            sigma_mask.count_message(&fragments(&[&["ς", "кот"]]), at)?,
            0
        );
        assert_eq!(
            sigma_mask.count_message(&fragments(&[&["σ", "кот"]]), at)?,
            1
        );
        assert_eq!(greek.count_message(&fragments(&[&["ς", "кот"]]), at)?, 0);
        // The literal inventory is exactly what the PG path must lower.
        assert_eq!(
            WordPattern::literal_parts(&WordQuery::Mask("ΟΣ * İST*BUL *")),
            vec!["ΟΣ".to_string(), "İST".to_string(), "BUL".to_string()]
        );
        assert!(WordPattern::literal_parts(&WordQuery::Regex("ОС|ОС")).is_empty());
        Ok(())
    }

    #[test]
    fn anchoring_never_repairs_invalid_syntax_or_breaks_verbose_comments() -> anyhow::Result<()> {
        // Wrapping must not turn unbalanced raw syntax into a valid
        // grouped pattern that then matches «кот».
        assert!(matches!(
            WordPattern::compile(&WordQuery::Regex("к)от(")),
            Err(InvalidTemplate)
        ));
        assert!(matches!(
            WordPattern::compile(&WordQuery::Regex("кот)")),
            Err(InvalidTemplate)
        ));
        // A verbose-mode trailing comment is valid as written and must
        // still anchor to a whole token.
        assert_eq!(
            count(
                WordQuery::Regex("(?x)кот#пример"),
                &[&["кот", "котёнок", "скот"]],
            )?,
            1
        );
        // Grouped alternatives stay anchored to the whole token.
        assert_eq!(
            count(WordQuery::Regex("кот|дом"), &[&["кот", "котёнок", "дом"]])?,
            2
        );
        Ok(())
    }

    #[test]
    fn invalid_templates_are_rejected_before_counting() {
        for query in [
            WordQuery::Regex("("),
            WordQuery::Regex("а*"),
            WordQuery::Regex("(а|)"),
            WordQuery::Regex(""),
            WordQuery::Regex("*"),
            WordQuery::Mask(""),
            WordQuery::Regex("а б в г д е ж з и"),
        ] {
            assert!(
                matches!(WordPattern::compile(&query), Err(InvalidTemplate)),
                "{query:?}"
            );
        }
        // The compiled-size limit is a builder limit, not a length guess.
        assert!(matches!(
            WordPattern::with_size_limit(&WordQuery::Regex("(а|б|в|г)+"), 8),
            Err(InvalidTemplate)
        ));
    }

    #[test]
    fn expired_deadline_aborts_instead_of_counting() -> anyhow::Result<()> {
        let pattern = WordPattern::compile(&WordQuery::Mask("*")).map_err(anyhow::Error::new)?;
        let err = pattern
            .count_message(
                &fragments(&[&["кот"]]),
                Instant::now() - std::time::Duration::from_secs(1),
            )
            .unwrap_err();
        assert!(err.downcast_ref::<TemplateTimedOut>().is_some());
        Ok(())
    }
}
