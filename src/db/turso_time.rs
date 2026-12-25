//! One canonical representation of timestamptz used by the Turso import
//! and runtime adapters. Variable-width fractional seconds are ordered
//! lexicographically because the following '+' sorts before digits.
//!
//! Keep in sync with tools/turso-migration/src/model.rs. Runtime UTC
//! times and PostgreSQL's finite timestamps in the four-digit year
//! range share this format; other values must fail the import gate.

use chrono::{DateTime, Utc};

pub(crate) fn canonical_timestamp(value: DateTime<Utc>) -> String {
    format!("{}+00:00", value.format("%Y-%m-%d %H:%M:%S%.f"))
}

/// Source-compatible runtime clock. PostgreSQL timestamptz stores
/// microseconds; preserve exactly that precision before native persistence.
/// Do not use this to normalize imported/stored historical timestamps.
pub(crate) fn canonical_pg_timestamp(value: DateTime<Utc>) -> anyhow::Result<String> {
    let micros = DateTime::from_timestamp_micros(value.timestamp_micros())
        .ok_or_else(|| anyhow::anyhow!("invalid PostgreSQL-compatible timestamp"))?;
    Ok(canonical_timestamp(micros))
}

pub(crate) fn parse_canonical_timestamp(text: &str) -> Option<DateTime<Utc>> {
    let bytes = text.as_bytes();
    if bytes.len() < 25
        || !bytes[..4].iter().all(u8::is_ascii_digit)
        || bytes.get(4) != Some(&b'-')
        || bytes.get(10) != Some(&b' ')
    {
        return None;
    }
    let value = DateTime::parse_from_rfc3339(&text.replacen(' ', "T", 1))
        .ok()?
        .with_timezone(&Utc);
    (canonical_timestamp(value) == text).then_some(value)
}

pub(crate) fn canonical_imported_timestamp(text: &str) -> bool {
    parse_canonical_timestamp(text).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lexical_order_matches_utc_instants() {
        let wire = [
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00.001Z",
            "2026-01-01T00:00:00.100Z",
            "2026-01-01T00:00:00.100001Z",
            "2026-01-01T00:00:00.100001001Z",
            "2026-01-01T00:00:00.999999Z",
            "2026-01-01T00:00:01Z",
            "2026-01-02T00:00:00Z",
        ];
        let ordered = wire.map(|p| DateTime::parse_from_rfc3339(p).unwrap().with_timezone(&Utc));
        let texts = ordered.map(canonical_timestamp);
        assert!(texts.windows(2).all(|p| p[0] < p[1]));
        assert!(texts.iter().all(|p| canonical_imported_timestamp(p)));
        let shifted = DateTime::parse_from_rfc3339("2026-01-01T01:00:00.100001+01:00").unwrap();
        assert_eq!(canonical_timestamp(shifted.with_timezone(&Utc)), texts[3]);
    }

    #[test]
    fn pg_compatible_new_clock_preserves_microsecond_boundary() {
        let cases = [
            (
                "2026-01-01T00:00:00.000000999Z",
                "2026-01-01 00:00:00+00:00",
            ),
            (
                "2026-01-01T00:00:00.123456789Z",
                "2026-01-01 00:00:00.123456+00:00",
            ),
            (
                "2026-01-01T00:00:00.999999999Z",
                "2026-01-01 00:00:00.999999+00:00",
            ),
            (
                "2026-01-01T00:00:01.000000001Z",
                "2026-01-01 00:00:01+00:00",
            ),
        ];
        for (raw, expected) in cases {
            let time = DateTime::parse_from_rfc3339(raw)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(canonical_pg_timestamp(time).unwrap(), expected);
            // Historical data is not silently rewritten by the parser.
            let exact = canonical_timestamp(time);
            assert_eq!(parse_canonical_timestamp(&exact), Some(time));
        }
    }

    #[test]
    fn rejects_noncanonical_or_unbounded_imports() {
        for invalid in [
            "",
            "infinity",
            "-infinity",
            "2026-01-01T00:00:00Z",
            "2026-01-01 01:00:00+01:00",
            "2026-01-01 00:00:00.10+00:00",
            "+10000-01-01 00:00:00+00:00",
            "-0001-01-01 00:00:00+00:00",
            "2026-02-30 00:00:00+00:00",
        ] {
            assert!(!canonical_imported_timestamp(invalid), "{invalid}");
        }
    }
}
