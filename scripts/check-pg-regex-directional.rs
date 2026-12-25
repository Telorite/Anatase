//! Standalone exact matcher differential for synthetic PG16 TSV rows:
//! tag, UTF8 body hex, UTF8 query hex, PG Literal(t/f), PG WholeWord(t/f).
//! rustc +stable --edition=2024 -O --cfg 'feature="search-turso"' scripts/check-pg-regex-directional.rs -o /tmp/pg-regex-check
#[allow(dead_code)]
#[path = "../src/features/lexical_profile.rs"]
mod lexical_profile;
use lexical_profile::{PgExactMatcher, PgLexicalObservation, PgLexicalProfile, PgWholeWordProfile};
use std::{
    fs::File,
    io::{BufRead, BufReader},
    time::Instant,
};
fn decode(value: &str) -> String {
    assert_eq!(value.len() % 2, 0);
    String::from_utf8(
        (0..value.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
            .collect(),
    )
    .unwrap()
}
fn main() -> std::io::Result<()> {
    let profile = PgWholeWordProfile::verify(
        PgLexicalObservation {
            server_version_num: 160014,
            server_encoding: "UTF8",
            provider: "c",
            collate: "en_US.utf8",
            ctype: "en_US.utf8",
            collation_version: Some("2.36"),
            actual_collation_version: Some("2.36"),
            libc: "glibc 2.36-9+deb12u13",
            fingerprint: PgLexicalProfile::fingerprint(),
        },
        PgWholeWordProfile::uppercase_fingerprint(),
    )
    .expect("pinned synthetic exact regex profile");
    let path = std::env::args().nth(1).expect("synthetic PG TSV");
    let mut count = 0;
    let mut mismatch = 0;
    let start = Instant::now();
    for line in BufReader::new(File::open(path)?).lines() {
        let line = line?;
        let fields = line.split('\t').collect::<Vec<_>>();
        assert_eq!(fields.len(), 5);
        let text = decode(fields[1]);
        let query = decode(fields[2]);
        let expected = (fields[3] == "t", fields[4] == "t");
        let actual = (
            PgExactMatcher::new(profile, &query, false).matches(&text),
            PgExactMatcher::new(profile, &query, true).matches(&text),
        );
        count += 1;
        if actual != expected {
            mismatch += 1;
            eprintln!(
                "synthetic tag={} body={text:?} query={query:?} PG={expected:?} Rust={actual:?}",
                fields[0]
            );
        }
    }
    println!(
        "directional exact PG16 contexts={count} mismatches={mismatch} elapsed_ms={:.3} lower_fp={} upper_fp={}",
        start.elapsed().as_secs_f64() * 1000.0,
        PgLexicalProfile::fingerprint(),
        PgWholeWordProfile::uppercase_fingerprint()
    );
    assert!(count > 0 && mismatch == 0, "directional regex mismatch");
    Ok(())
}
