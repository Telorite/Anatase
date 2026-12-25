//! Standalone microbenchmark of the exact generated classifier, no Cargo
//! dependencies: rustc +stable --edition=2024 -O scripts/benchmark-stats-lexical-profile.rs -o /tmp/stats-profile-bench
//! `/tmp/stats-profile-bench --fingerprint-stream | sha256sum` independently
//! reconstructs canonical bytes from the compiled Rust classifier.
#[path = "../src/features/lexical_profile.rs"]
mod lexical_profile;
use lexical_profile::{PgLexicalObservation, PgLexicalProfile};
use std::{
    hint::black_box,
    io::{self, Write},
    time::Instant,
};

fn main() -> io::Result<()> {
    let profile = PgLexicalProfile::verify(PgLexicalObservation {
        server_version_num: 160014,
        server_encoding: "UTF8",
        provider: "c",
        collate: "en_US.utf8",
        ctype: "en_US.utf8",
        collation_version: Some("2.36"),
        actual_collation_version: Some("2.36"),
        libc: "glibc 2.36-9+deb12u13",
        fingerprint: PgLexicalProfile::fingerprint(),
    })
    .expect("pinned synthetic benchmark profile");
    #[cfg(feature = "search-turso")]
    if std::env::args().any(|arg| arg == "--uppercase-fingerprint-stream") {
        use lexical_profile::PgWholeWordProfile;
        let regex = PgWholeWordProfile::verify(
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
        .expect("pinned synthetic regex profile");
        let mut out = io::BufWriter::new(io::stdout().lock());
        for cp in 1..=0x10ffff_u32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            out.write_all(&cp.to_le_bytes())?;
            out.write_all(&(regex.upper_char(c) as u32).to_le_bytes())?;
        }
        return out.flush();
    }
    if std::env::args().any(|arg| arg == "--fingerprint-stream") {
        let mut out = io::BufWriter::new(io::stdout().lock());
        for cp in 1..=0x10ffff_u32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            out.write_all(&cp.to_le_bytes())?;
            out.write_all(&[u8::from(profile.is_alnum(c)) | (u8::from(profile.is_space(c)) << 1)])?;
            out.write_all(&(profile.lower_char(c) as u32).to_le_bytes())?;
        }
        return out.flush();
    }
    let mut classified = 0u64;
    for cp in 1..=0x10ffff {
        if let Some(c) = char::from_u32(cp) {
            classified += profile.is_alnum(c) as u64;
            classified += profile.is_space(c) as u64;
            classified += u64::from(profile.lower_char(c) != c)
        }
    }
    println!(
        "recorded_collation={:?}",
        profile.recorded_collation_version()
    );
    println!(
        "profile={} scalar_count={} summary={} source_tsv={}",
        PgLexicalProfile::profile_id(),
        PgLexicalProfile::scalar_count(),
        classified,
        PgLexicalProfile::source_tsv_sha256()
    );
    let corpus="Lorem ipsum! Тестовая строка из русского чата /topword@bot ОЛЯ, что ты сделала? Ёж; word² NBSP\u{a0} Ⅳ ٣ 中 🙂 İ ΟΣ e\u{301}. https://example.invalid/path ".repeat(8192);
    let chars = corpus.chars().collect::<Vec<_>>();
    for pinned in [false, true, false, true, false, true] {
        let start = Instant::now();
        let mut check = 0u64;
        for &c in black_box(&chars) {
            let c = black_box(c);
            let (a, s, l) = if pinned {
                (
                    profile.is_alnum(c),
                    profile.is_space(c),
                    profile.lower_char(c),
                )
            } else {
                (
                    c.is_alphanumeric(),
                    c.is_whitespace(),
                    c.to_lowercase().next().unwrap(),
                )
            };
            check = check.wrapping_add((a as u64) + ((s as u64) << 1) + ((l as u64) << 2));
        }
        println!(
            "{} chars={} elapsed_ms={:.3} checksum={}",
            if pinned { "pinned" } else { "rust" },
            chars.len(),
            start.elapsed().as_secs_f64() * 1000.0,
            black_box(check)
        );
    }
    println!("lower_bytes={}", black_box(profile.lower(&corpus)).len());
    Ok(())
}
