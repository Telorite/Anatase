// Source-independent arithmetic for both real database readers. No tokenizer,
// matcher, ranking or renderer is used to calculate the expected values.
pub const FRAGMENT_COUNTS: [i32; 4] = [999, 1000, 1001, 2001];
pub const PAIR: [(i64, i64, i64); 2] = [(2, 4, 1), (1, 1, 1)];
pub const SINGLE: [(i64, i64, i64); 3] = [(2, 6, 1), (3, 4, 3), (1, 2, 1)];

pub fn history(fragments: i32) -> Vec<(i32, i64, &'static str)> {
    assert!(FRAGMENT_COUNTS.contains(&fragments));
    let mut messages = vec![
        (1, 1, "кот кот"),
        (2, 3, "кот"),
        (3, 3, "кот"),
        (4, 3, "кот https://example.invalid/split кот"),
    ];
    // Four messages above have five fragments, the final message has two.
    // Every filler contributes one. The final message straddles the 1000th
    // or 2000th fragment when total is 1001 or 2001 respectively.
    for id in 5..=fragments - 3 {
        messages.push((id, 9, "пшено"));
    }
    messages.push((
        fragments - 2,
        2,
        "кот кот кот https://example.invalid/split кот кот кот",
    ));
    assert_eq!(messages.len(), usize::try_from(fragments - 2).unwrap());
    messages
}
