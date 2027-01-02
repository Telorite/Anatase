//! Integration tests for the Telegram command parser and the search matcher.
use anatase_commands::{WordArgs, WordHint};
use std::time::{Duration, Instant};
use teloxide::utils::command::BotCommands;
use tg_ai_bot_teloxide::{features::stats::word_pattern::WordPattern, telegram::commands::Command};

fn args(raw: &str) -> WordArgs {
    let Command::TopWord(args) =
        Command::parse(&format!("/topword@FixtureBot {raw}"), "FixtureBot").unwrap()
    else {
        panic!("expected topword")
    };
    args
}
fn compile(raw: &str) -> Option<WordPattern> {
    let args = args(&format!("--re {raw}"));
    WordPattern::compile(&args.query?.engine_query()).ok()
}
fn hits(p: &WordPattern) -> i64 {
    p.count_message(
        &[vec!["кот".into(), "котёнок".into(), "скот".into()]],
        Instant::now() + Duration::from_secs(2),
    )
    .unwrap()
}
fn assert_suggestion(raw: &str) {
    let a = args(raw);
    assert_eq!(
        a.hint,
        Some(WordHint::RegexLike(raw.to_owned())),
        "unexpected query {:?}",
        a.query
    );
    assert!(a.query.is_none());
    assert!(compile(raw).is_some());
}
#[test]
fn later_quantified_class_in_the_same_field() {
    assert_suggestion("[Кк]от[ыа]?");
}
#[test]
fn later_quantified_class_in_a_different_field() {
    assert_suggestion("[а] [б]+");
}
#[test]
fn posix_class_closes_at_the_outer_bracket() {
    assert_suggestion("[[:digit:]]{4}");
}
#[test]
fn unmatched_parentheses_are_invalid_even_when_grouped_by_the_caller() {
    let raw = "к)от(";
    assert!(regex::Regex::new(raw).is_err());
    assert!(compile(raw).is_none(), "malformed pattern was accepted");
}
#[test]
fn valid_verbose_mode_comment_keeps_whole_token_matching() {
    let raw = "(?x)кот#пример";
    assert!(regex::Regex::new(raw).is_ok());
    let p = compile(raw).expect("valid regex with a trailing comment");
    assert_eq!(hits(&p), 1);
}
#[test]
fn grouped_alternatives_stay_anchored() {
    let p = compile("кот|дом").unwrap();
    assert_eq!(hits(&p), 1);
}
#[test]
fn quoted_text_stays_a_phrase() {
    let a = args("«[Кк]от[ыа]?»");
    assert_eq!(a.query.unwrap().phrase(), Some("Кк от ыа"));
}

#[test]
fn class_ast_hints_preserve_nonempty_matches_and_do_not_search() {
    let commented = args("(?x)(кот#[а]+");
    assert_eq!(commented.query.unwrap().phrase(), Some("x кот а"));
    assert!(commented.hint.is_none());
    let nested = args("[[кот]+])");
    assert_eq!(nested.query.unwrap().phrase(), Some("кот"));
    assert!(nested.hint.is_none());
    let literal = args(r"\[кот\]+)");
    assert_eq!(literal.query.unwrap().phrase(), Some("кот"));
    assert!(literal.hint.is_none());
    for (prefix, real_class) in [("[кот]+)", true), (r"\[кот\]+)", false)] {
        for len in [64, 65] {
            let raw = format!("{prefix}{}", ")".repeat(len - prefix.chars().count()));
            let parsed = args(&raw);
            if real_class || len == 65 {
                assert!(parsed.query.is_none(), "{raw}");
                assert_eq!(parsed.hint, Some(WordHint::Usage), "{raw}");
            } else {
                assert_eq!(parsed.query.unwrap().phrase(), Some("кот"));
                assert!(parsed.hint.is_none());
            }
        }
    }
    let phrase = "я".repeat(64);
    assert_eq!(
        args(&format!("«{phrase}»")).query.unwrap().phrase(),
        Some(phrase.as_str())
    );
    // Each expected result is authored separately from the regex matcher.
    // These synthetic tokens include punctuation to check the class grammar,
    // not to claim that the archive tokenizer produces bracket tokens.
    for (raw, suggestion, yes, no) in [
        ("[[:digit:]]*", "[[:digit:]]+", "42", "a"),
        ("[[:digit:]]?", "[[:digit:]]", "4", "42"),
        ("[[:digit:]]{0,3}", "[[:digit:]]{1,3}", "123", "1234"),
        (r"[а\[]+", r"[а\[]+", "а[", "б"),
        (r"[а\]]*", r"[а\]]+", "а]", "б"),
        (r"\\[а]+", r"\\[а]+", r"\а", "а"),
        (r"[а\\]+", r"[а\\]+", r"а\", "б"),
        ("[a-z&&[^aeiou]]*", "[a-z&&[^aeiou]]+", "bc", "ba"),
        ("[[кот]+]*", "[[кот]+]+", "кот+", "б"),
        ("[[:digit:]+]*", "[[:digit:]+]+", "+42", "а"),
        ("[a-z&&[^aeiou]+]*", "[a-z&&[^aeiou]+]+", "bc", "ba"),
        ("[]а]+", "[]а]+", "]а", "б"),
        ("[^]]+", "[^]]+", "кот", "]"),
        ("кот#[а]+", "кот#[а]+", "кот#а", "кот#б"),
        (r"(?x)кот\#[а]+", r"(?x)кот\#[а]+", "кот#а", "кот#б"),
        ("(?x:кот)(#[а]+)", "(?x:кот)(#[а]+)", "кот#а", "кот#б"),
        ("(?x)[а]+#[б]*", "(?x)[а]+#[б]*", "аа", "б"),
        ("[а]0[б]?", "[а]0[б]?", "а0", "а0в"),
        ("([а]?)б", "([а]?)б", "б", "в"),
    ] {
        let parsed = args(raw);
        assert!(parsed.query.is_none(), "{raw}");
        assert_eq!(
            parsed.hint,
            Some(WordHint::RegexLike(suggestion.into())),
            "{raw}"
        );
        let pattern = compile(suggestion).expect("valid suggestion");
        let at = Instant::now() + Duration::from_secs(2);
        assert_eq!(
            pattern.count_message(&[vec![yes.into()]], at).unwrap(),
            1,
            "{raw}"
        );
        assert_eq!(
            pattern.count_message(&[vec![no.into()]], at).unwrap(),
            0,
            "{raw}"
        );
        assert_eq!(
            pattern.count_message(&[vec![String::new()]], at).unwrap(),
            0,
            "{raw}"
        );
    }
    for invalid in [
        "[[:digit:]]{0}",
        "[[:digit:]]{0,0}",
        "[а]*(",
        "[[:digit:]]*(",
        "[[кот]+]*(",
        "[[:digit:]+]*(",
        "[a-z&&[^aeiou]+]*(",
        "[]а]+)",
        "[^]]+)",
        "кот#[а]+)",
        r"(?x)(кот\#[а]+",
        "(?x:кот)(#[а]+",
        "(?x)(?-x:кот#[а]+",
        "(?x)([кот]+#[а]+",
        "(?x)[z-a]*#[а]+",
        "кот#[а]{bad}",
        "(?x)кот#[а]+ [б]*(",
        r"[[а\[]+]*(",
        r"[[а\\]+]*(",
        "[z-a]*",
        r"[а\[]*(",
        r"[а\]]*(",
        r"\\[а]+)",
        r"[а\\]+)",
    ] {
        let parsed = args(invalid);
        assert!(parsed.query.is_none(), "{invalid}");
        assert_eq!(parsed.hint, Some(WordHint::Usage), "{invalid}");
    }
    // No syntactic class in these fields, so no implicit regex mode/hint.
    for (raw, phrase) in [
        (r"\[а\]+", "а"),
        (r"\[кот]+)", "кот"),
        (r"[кот\]+)", "кот"),
        (r"\\\[кот\]+)", "кот"),
        (r"[кот\\\]+)", "кот"),
        ("[кот]а]+)", "кот а"),
        ("[[кот]+]", "кот"),
        ("(?x)кот#[а]+", "x кот а"),
        ("(?x)(кот#[а]+)", "x кот а"),
        ("(?x:кот#[а]+", "x кот а"),
        ("(?x:кот#[а]+)", "x кот а"),
        ("(?x)(?-x:кот)#[а]+", "x x кот а"),
        ("(?x)[кот#[а]+]*", "x кот а"),
        ("(?x)кот{bad#[а]+", "x кот bad а"),
        ("(?x)[а])+#[б]+", "x а б"),
        ("[[кот]+", "кот"),
        ("[[кот]+(", "кот"),
        ("[[:digit:]+]", "digit"),
        ("[[:digit:]+])", "digit"),
        ("[[:digit:]+", "digit"),
        ("[a-z&&[^aeiou]+]", "a z aeiou"),
        ("[a-z&&[^aeiou]+])", "a z aeiou"),
        ("[a-z&&[^aeiou]+", "a z aeiou"),
        (r"[[а\[]+])", "а"),
        (r"[[а\\]+])", "а"),
        ("кот+", "кот"),
        ("«[[:digit:]]*»", "digit"),
    ] {
        let parsed = args(raw);
        assert_eq!(parsed.query.unwrap().phrase(), Some(phrase), "{raw}");
        assert!(parsed.hint.is_none(), "{raw}");
    }
}

#[test]
fn short_regex_marker_matches_long_form_through_telegram_parser() {
    use anatase_commands::WordQuery;
    for (tail, expected) in [
        ("кот|дом", 1),
        ("кот[а-яё]*", 2),
        ("к)от(", 0),
        ("(?x)кот#пример", 1),
    ] {
        let short = args(&format!("-p -e -re {tail}"));
        let long = args(&format!("-p -e --re {tail}"));
        assert_eq!(short.query, long.query);
        assert_eq!(short.hint, long.hint);
        assert_eq!(short.output.render, long.output.render);
        assert!(short.output.ephemeral && long.output.ephemeral);
        assert_eq!(short.query, Some(WordQuery::Regex(tail.into())));
        let result = WordPattern::compile(&short.query.unwrap().engine_query());
        if expected == 0 {
            assert!(result.is_err());
        } else {
            assert_eq!(hits(&result.unwrap()), expected);
        }
    }
}

#[test]
fn parser_and_direct_template_matcher_share_limits() {
    use anatase_engine_api::WordQuery;
    let mask64 = format!("{}*", "я".repeat(63));
    let mask65 = format!("{}*", "я".repeat(64));
    let re64 = "я".repeat(64);
    let re65 = "я".repeat(65);
    for (raw, query, accepted) in [
        (mask64.clone(), WordQuery::Mask(&mask64), true),
        (mask65.clone(), WordQuery::Mask(&mask65), false),
        (format!("--re {re64}"), WordQuery::Regex(&re64), true),
        (format!("-re {re64}"), WordQuery::Regex(&re64), true),
        (format!("--re {re65}"), WordQuery::Regex(&re65), false),
        (format!("-re {re65}"), WordQuery::Regex(&re65), false),
        (
            "* * * * * * * *".into(),
            WordQuery::Mask("* * * * * * * *"),
            true,
        ),
        (
            "* * * * * * * * *".into(),
            WordQuery::Mask("* * * * * * * * *"),
            false,
        ),
        (
            "--re а а а а а а а а".into(),
            WordQuery::Regex("а а а а а а а а"),
            true,
        ),
        (
            "--re а а а а а а а а а".into(),
            WordQuery::Regex("а а а а а а а а а"),
            false,
        ),
        ("--re а  а".into(), WordQuery::Regex("а  а"), true),
        (
            "-re а а а а а а а а".into(),
            WordQuery::Regex("а а а а а а а а"),
            true,
        ),
        (
            "-re а а а а а а а а а".into(),
            WordQuery::Regex("а а а а а а а а а"),
            false,
        ),
        ("-re а  а".into(), WordQuery::Regex("а  а"), true),
    ] {
        assert_eq!(args(&raw).query.is_some(), accepted, "{raw}");
        assert_eq!(WordPattern::compile(&query).is_ok(), accepted, "{raw}");
    }
    // Historical phrase has no template field limit.
    let phrase = "а а а а а а а а а";
    assert_eq!(args(phrase).query.unwrap().phrase(), Some(phrase));
    assert!(WordPattern::compile(&WordQuery::Phrase(phrase)).is_ok());
}
