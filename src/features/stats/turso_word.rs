//! Exact lexical candidate for historical `/topword` (not MCP FTS).
//! This mirrors the SQL span and command policy using an explicitly verified
//! generated PG locale profile, never host Unicode/libc assumptions.
use crate::features::lexical_profile::PgLexicalProfile;
use anyhow::{Context, ensure};

pub(super) struct Needle {
    tokens: Vec<String>,
    prefix: Vec<usize>,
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
        let tokens: Vec<String> = word.split(' ').map(|token| profile.lower(token)).collect();
        // Prefix failure lengths for the same whole-token sequence. Prepare
        // once per query; no allocation or backtracking per archived message.
        let mut prefix = vec![0; tokens.len()];
        for i in 1..tokens.len() {
            let mut k = prefix[i - 1];
            while k > 0 && tokens[i] != tokens[k] {
                k = prefix[k - 1];
            }
            if tokens[i] == tokens[k] {
                k += 1;
            }
            prefix[i] = k;
        }
        Ok(Self {
            tokens,
            prefix,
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
        if !source.contains(self.tokens[0].as_str())
            || (self.tokens.len() > 1 && !source.contains(self.tokens.last().unwrap().as_str()))
        {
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
        let mut matched = 0;
        let mut count = 0i64;
        for token in words_in_span(span, self.profile) {
            while matched > 0 && token != self.tokens[matched] {
                matched = self.prefix[matched - 1];
            }
            if token == self.tokens[matched] {
                matched += 1;
                if matched == self.tokens.len() {
                    count = count
                        .checked_add(1)
                        .context("topword occurrence overflow")?;
                    // Preserve overlapping occurrences. A new URL-separated
                    // span always begins with a fresh matched state.
                    matched = self.prefix[matched - 1];
                }
            }
        }
        Ok(count)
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

/// Fragments of one archived message for template counting: the same
/// command stripping, URL spans and token rules as the exact needle,
/// but boundaries are preserved instead of flattened. A `/topword`
/// self-query yields no fragments at all.
pub(super) fn message_fragments(source: &str, profile: PgLexicalProfile) -> Vec<Vec<String>> {
    let source = profile.lower(source);
    let mut fragments = Vec::new();
    let _ = visit_lowered_spans(&source, profile, |span| {
        let fragment: Vec<String> = words_in_span(span, profile).map(str::to_owned).collect();
        if !fragment.is_empty() {
            fragments.push(fragment);
        }
        Ok(())
    });
    fragments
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
    fn streaming_phrase_counts_match_independent_sliding_windows() -> anyhow::Result<()> {
        let profile = crate::features::lexical_profile::fixture_profile();
        let alphabet = ["а", "б", "ёж"];
        let sequence = |mut index: usize, len: usize| {
            (0..len)
                .map(|_| {
                    let value = alphabet[index % alphabet.len()];
                    index /= alphabet.len();
                    value
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        let mut cases = 0;
        for len in 1..=4 {
            for i in 0..alphabet.len().pow(len as u32) {
                let query = sequence(i, len);
                let needle = Needle::from_command_word(&query, profile)?;
                for text_len in 0..=6 {
                    for j in 0..alphabet.len().pow(text_len as u32) {
                        let text = sequence(j, text_len);
                        let tokens = words_in_span(&text, profile).collect::<Vec<_>>();
                        let expected = tokens
                            .windows(needle.tokens.len())
                            .filter(|window| {
                                window
                                    .iter()
                                    .zip(&needle.tokens)
                                    .all(|(a, b)| *a == b.as_str())
                            })
                            .count() as i64;
                        assert_eq!(
                            needle.occurrences(&text)?,
                            expected,
                            "{query:?} in {text:?}"
                        );
                        cases += 1;
                    }
                }
            }
        }
        assert_eq!(cases, 131160);
        Ok(())
    }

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

    #[test]
    fn message_fragments_keep_url_and_command_boundaries() {
        let profile = crate::features::lexical_profile::fixture_profile();
        let fragments = |text: &str| message_fragments(text, profile);
        assert_eq!(
            fragments("Кот, кот https://example.org/watch кот"),
            vec![
                vec!["кот".to_string(), "кот".to_string()],
                vec!["кот".to_string()]
            ]
        );
        assert!(fragments("/topword@FixtureBot кот кот").is_empty());
        assert!(fragments("/topword --re кот").is_empty());
        assert_eq!(
            fragments("/watch@fixture_bot кот кот"),
            vec![vec!["кот".to_string(), "кот".to_string()]]
        );
        assert_eq!(
            fragments("Ёж https://example.org Ёж"),
            vec![vec!["ёж".to_string()], vec!["ёж".to_string()]]
        );
    }

    #[tokio::test]
    async fn template_scan_over_turso_rows_matches_spec_and_tracks_edits() -> anyhow::Result<()> {
        use anatase_engine_api::WordQuery;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("word.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let conn = db.connect()?;
        for ddl in [
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT, is_bot INTEGER)",
            "CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER, telegram_user_id INTEGER, status TEXT, is_admin INTEGER, is_present INTEGER)",
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, user_id INTEGER, source_channel_id INTEGER, text TEXT, created_at TEXT, raw_json TEXT)",
        ] {
            conn.execute(ddl, ()).await?;
        }
        for (user, name) in [(1_i64, "Алиса"), (2, "Борис")] {
            conn.execute(
                "INSERT INTO telegram_user_profiles VALUES(?1,NULL,?2,NULL,0)",
                (user, name),
            )
            .await?;
        }
        for (chat, mid, user, text) in [
            (42_i64, 1_i64, 1_i64, "Кот, коты и котлета"),
            (42, 2, 1, "КОТА"),
            (42, 3, 2, "кот кот"),
            (43, 1, 2, "кот кот кот"),
            (44, 1, 1, "/topword@FixtureBot кот"),
            (44, 2, 1, "/topword --re кот"),
            (45, 1, 1, "кот https://example.org кот"),
            (46, 1, 1, "ΟΣ Α"),
            (46, 2, 1, "İSTANBUL map"),
        ] {
            conn.execute(
                "INSERT INTO telegram_messages(chat_id,message_id,user_id,source_channel_id,text,created_at,raw_json) VALUES(?1,?2,?3,NULL,?4,'2026-03-10 00:00:00+00:00','{}')",
                (chat, mid, user, text),
            )
            .await?;
        }
        let profile = crate::features::lexical_profile::fixture_profile();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let compact = |rows: Vec<crate::features::stats::repo::TopWordUserRow>| {
            rows.into_iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect::<Vec<_>>()
        };
        macro_rules! scan {
            ($query:expr) => {{
                super::super::turso::top_word_users_template_current(
                    &conn, 42, &$query, 20, profile, deadline,
                )
                .await?
            }};
        }
        assert_eq!(
            compact(scan!(WordQuery::Regex("кот[ыа]?"))),
            [(1, 3, 2), (2, 2, 1)]
        );
        assert_eq!(
            compact(scan!(WordQuery::Mask("кот*"))),
            [(1, 4, 2), (2, 2, 1)]
        );
        assert_eq!(compact(scan!(WordQuery::Mask("*"))), [(1, 5, 2), (2, 2, 1)]);
        // Other chats and archived self-queries stay out of the ranking.
        assert!(
            super::super::turso::top_word_users_template_current(
                &conn,
                44,
                &WordQuery::Mask("*"),
                20,
                profile,
                deadline,
            )
            .await?
            .is_empty()
        );
        assert!(
            super::super::turso::top_word_users_template_current(
                &conn,
                45,
                &WordQuery::Regex("кот кот"),
                20,
                profile,
                deadline,
            )
            .await?
            .is_empty(),
            "a phrase must not bridge a discarded URL"
        );
        // Mask literals are lowered with the lexical profile (Σ -> σ,
        // İ -> i), matching the tokens of the same profile.
        for query in [WordQuery::Mask("ΟΣ *"), WordQuery::Mask("İSTANBUL *")] {
            assert_eq!(
                compact(
                    super::super::turso::top_word_users_template_current(
                        &conn, 46, &query, 20, profile, deadline,
                    )
                    .await?
                ),
                [(1, 1, 1)],
                "{query:?}"
            );
        }
        // An edit subtracts the old text contribution; a delete removes it.
        conn.execute(
            "UPDATE telegram_messages SET text='Кот и пёс' WHERE chat_id=42 AND message_id=1",
            (),
        )
        .await?;
        assert_eq!(
            compact(scan!(WordQuery::Regex("кот[ыа]?"))),
            [(1, 2, 2), (2, 2, 1)]
        );
        conn.execute(
            "DELETE FROM telegram_messages WHERE chat_id=42 AND message_id=2",
            (),
        )
        .await?;
        assert_eq!(
            compact(scan!(WordQuery::Regex("кот[ыа]?"))),
            [(2, 2, 1), (1, 1, 1)]
        );
        Ok(())
    }

    mod topword_history_fixture {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/topword_history_fixture.rs"
        ));
    }

    #[tokio::test]
    async fn template_scan_exact_full_history_boundaries() -> anyhow::Result<()> {
        use self::topword_history_fixture::{FRAGMENT_COUNTS, PAIR, SINGLE, history};
        use super::super::turso::{top_word_users_current, top_word_users_template_current};
        use anatase_engine_api::WordQuery;
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("history.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let mut conn = db.connect()?;
        for ddl in [
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT, is_bot INTEGER)",
            "CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER, telegram_user_id INTEGER, status TEXT, is_admin INTEGER, is_present INTEGER)",
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, user_id INTEGER, source_channel_id INTEGER, text TEXT, created_at TEXT, raw_json TEXT, PRIMARY KEY(chat_id,message_id))",
        ] {
            conn.execute(ddl, ()).await?;
        }
        let profile = crate::features::lexical_profile::fixture_profile();
        let compact = |rows: Vec<crate::features::stats::repo::TopWordUserRow>| {
            rows.into_iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect::<Vec<_>>()
        };
        let deadline = || Instant::now() + Duration::from_secs(30);
        for fragments in FRAGMENT_COUNTS {
            let chat = 50_000 + i64::from(fragments);
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            for (mid, user, text) in history(fragments) {
                assert_eq!(tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,created_at,raw_json) VALUES(?1,?2,?3,?4,'2020-01-01 00:00:00+00:00','{}')", (chat, i64::from(mid), user, text)).await?, 1);
            }
            tx.commit().await?;
            assert_eq!(
                compact(top_word_users_current(&conn, chat, "кот кот", 20, profile).await?),
                PAIR
            );
            assert_eq!(
                compact(top_word_users_current(&conn, chat, "кот", 20, profile).await?),
                SINGLE
            );
            for (pair, single, kind, ru, en) in [
                (
                    WordQuery::Mask("кот* кот*"),
                    WordQuery::Mask("кот*"),
                    crate::features::stats::types::TopWordKind::Mask,
                    "Кто писал по маске",
                    "Who wrote by mask",
                ),
                (
                    WordQuery::Regex("кот кот"),
                    WordQuery::Regex("кот"),
                    crate::features::stats::types::TopWordKind::Regex,
                    "Кто писал по шаблону",
                    "Who wrote by pattern",
                ),
            ] {
                let rows =
                    top_word_users_template_current(&conn, chat, &pair, 20, profile, deadline())
                        .await?;
                assert_eq!(compact(rows.clone()), PAIR, "{fragments} {pair:?}");
                if fragments == 1001 {
                    // The native engine uses this real query-kind mapper and
                    // report projection. Exercise them with actual DB rows,
                    // not a fabricated report kind. This is data-only; no
                    // owner, dispatcher or command reply path is exercised.
                    use crate::features::stats::{
                        render_html, render_rich, service, strings::StatsStrings,
                        word_pattern::WordPattern,
                    };
                    let report = service::top_word_report_with_kind(
                        rows,
                        pair.display(),
                        WordPattern::kind_of(&pair),
                    );
                    assert_eq!(report.kind, kind);
                    for (strings, title) in
                        [(StatsStrings::russian(), ru), (StatsStrings::english(), en)]
                    {
                        let expected = format!("{title} «{}»", pair.display());
                        assert!(
                            render_html::top_word(&report, &strings)
                                .starts_with(&format!("<b>{expected}</b>"))
                        );
                        assert!(
                            render_rich::top_word(&report, &strings)
                                .starts_with(&format!("<h1>{expected}</h1>"))
                        );
                    }
                }
                assert_eq!(
                    compact(
                        top_word_users_template_current(&conn, chat, &pair, 1, profile, deadline())
                            .await?
                    ),
                    PAIR[..1],
                    "{fragments} {pair:?} late winner"
                );
                assert_eq!(
                    compact(
                        top_word_users_template_current(
                            &conn,
                            chat,
                            &single,
                            20,
                            profile,
                            deadline()
                        )
                        .await?
                    ),
                    SINGLE,
                    "{fragments} {single:?}"
                );
            }
            if fragments == 1001 {
                assert_eq!(
                    compact(
                        top_word_users_template_current(
                            &conn,
                            chat,
                            &WordQuery::Mask("*"),
                            20,
                            profile,
                            deadline()
                        )
                        .await?
                    ),
                    [(9, 994, 994), (2, 6, 1), (3, 4, 3), (1, 2, 1)]
                );
            }
        }
        Ok(())
    }

    /// Synthetic sizing probe from the design's pre-enable measurement
    /// requirement. Ignored because it inserts a generated archive;
    /// run explicitly and read the printed timings, not just PASS/FAIL.
    #[tokio::test]
    #[ignore = "synthetic perf probe: inserts 20k generated messages"]
    async fn template_scan_synthetic_perf_probe() -> anyhow::Result<()> {
        use anatase_engine_api::WordQuery;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("perf.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let conn = db.connect()?;
        for ddl in [
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT, is_bot INTEGER)",
            "CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER, telegram_user_id INTEGER, status TEXT, is_admin INTEGER, is_present INTEGER)",
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, user_id INTEGER, source_channel_id INTEGER, text TEXT, created_at TEXT, raw_json TEXT)",
        ] {
            conn.execute(ddl, ()).await?;
        }
        conn.execute(
            "INSERT INTO telegram_user_profiles VALUES(1,NULL,'Perf',NULL,0)",
            (),
        )
        .await?;
        conn.execute("BEGIN", ()).await?;
        for i in 0..20_000_i64 {
            let text = format!("слово{} кот вода{} редкое{}", i % 50, i % 7, i % 1000);
            conn.execute(
                "INSERT INTO telegram_messages(chat_id,message_id,user_id,source_channel_id,text,created_at,raw_json) VALUES(42,?1,1,NULL,?2,'2026-03-10 00:00:00+00:00','{}')",
                (i + 1, text),
            )
            .await?;
        }
        conn.execute("COMMIT", ()).await?;
        let profile = crate::features::lexical_profile::fixture_profile();
        for (query, expected) in [
            (WordQuery::Mask("*"), Some((80_000, 20_000))),
            (WordQuery::Regex("кот[ыа]?"), Some((20_000, 20_000))),
            (WordQuery::Regex("редкоеслово[а-яё]*"), None),
        ] {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let started = std::time::Instant::now();
            let rows = super::super::turso::top_word_users_template_current(
                &conn, 42, &query, 20, profile, deadline,
            )
            .await?;
            let facts: Vec<_> = rows
                .iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect();
            let exact = expected
                .map(|(occurrences, messages)| (1, occurrences, messages))
                .into_iter()
                .collect::<Vec<_>>();
            assert_eq!(facts, exact, "{query:?}");
            eprintln!(
                "template_scan_synthetic {query:?} elapsed_ms={} occurrences={} messages={}",
                started.elapsed().as_millis(),
                rows.first().map_or(0, |r| r.occurrences),
                rows.first().map_or(0, |r| r.messages),
            );
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "synthetic 20k scan must stay inside the template budget"
            );
        }
        Ok(())
    }
}
