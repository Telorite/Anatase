//! Regression checks for the template `/topword` review rounds:
//! suggestions must stay valid templates (limits, compilability,
//! meaning), and masks must not fold storage-normalized letters twice.
use anatase_commands::{WordArgs, WordHint};
use std::time::{Duration, Instant};
use tg_ai_bot_teloxide::features::stats::word_pattern::WordPattern;

fn hint(input: &str) -> Option<String> {
    let args: WordArgs = input.parse().unwrap();
    match args.hint {
        Some(WordHint::RegexLike(s)) => Some(s),
        _ => None,
    }
}

fn suggested_pattern(s: &str) -> WordPattern {
    let args: WordArgs = format!("--re {s}").parse().unwrap();
    let query = args
        .query
        .expect("the suggested command must pass the parser");
    WordPattern::compile(&query.engine_query()).expect("the suggested pattern must compile")
}

fn matches(pattern: &WordPattern, tokens: &[&str]) -> i64 {
    let fragment = tokens.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    pattern
        .count_message(&[fragment], Instant::now() + Duration::from_secs(2))
        .unwrap()
}

#[test]
fn suffix_after_literal_keeps_its_original_meaning() {
    let s = hint("кот[ыа]?").unwrap();
    assert_eq!(s, "кот[ыа]?");
    assert_eq!(
        matches(&suggested_pattern(&s), &["кот", "коты", "кота", "кото"]),
        3
    );
}

#[test]
fn optional_class_can_only_match_one_nonempty_character() {
    let s = hint("[а-яё]?").expect("suggest the class without the optional quantifier");
    let pattern = suggested_pattern(&s);
    assert_eq!(matches(&pattern, &["я"]), 1);
    assert_eq!(matches(&pattern, &["кот"]), 0);
}

#[test]
fn never_suggest_an_impossible_repeat_range() {
    // A usage hint is fine if a class cannot match any non-empty token.
    if let Some(s) = hint("[а]{0,0}") {
        let _ = suggested_pattern(&s);
    }
}

#[test]
fn suggestions_must_respect_the_field_limit() {
    if let Some(s) = hint("[а]+ б в г д е ж з и") {
        let _ = suggested_pattern(&s);
    }
}

#[test]
fn suggestions_must_respect_the_character_limit() {
    let input = format!("[а]+{}", "б".repeat(62));
    if let Some(s) = hint(&input) {
        let _ = suggested_pattern(&s);
    }
}

#[test]
fn a_mask_must_not_fold_storage_normalized_letters_twice() {
    // PostgreSQL 17.6 C.UTF-8 lower('Σ') = 'σ', lower('ς') = 'ς'.
    // The first token has length one, so the trailing '*' can only consume zero.
    for mask in ["Σ *", "Σ* *"] {
        let args: WordArgs = mask.parse().unwrap();
        let query = args.query.unwrap();
        let pattern = WordPattern::compile_with_lower(&query.engine_query(), &|s| match s {
            "Σ" => "σ".to_string(),
            "" => String::new(),
            _ => panic!("unexpected literal {s:?}"),
        })
        .unwrap();
        assert_eq!(matches(&pattern, &["σ", "кот"]), 1, "{mask}");
        assert_eq!(matches(&pattern, &["ς", "кот"]), 0, "{mask}");
    }
}
