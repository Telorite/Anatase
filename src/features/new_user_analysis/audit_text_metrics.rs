//! Shared audit text statistics for both database loaders. The normalized
//! key is explicitly Unicode scalar lowercase plus collapsed whitespace;
//! literal backslashes are not a regular-expression escape convention.
use super::*;
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use teloxide_antispam::signals::MessageStyle;

#[derive(Debug, Default)]
pub(crate) struct AuditTextMetrics {
    pub texture: TextTexture,
    pub style: MessageStyle,
    pub burst_messages_per_min: Option<f64>,
}

fn normalized_key(text: &str) -> String {
    let mut key = String::with_capacity(text.len());
    let mut in_whitespace = false;
    for c in text.chars() {
        if c.is_whitespace() {
            if !in_whitespace {
                key.push(' ');
            }
            in_whitespace = true;
        } else {
            in_whitespace = false;
            key.extend(c.to_lowercase());
        }
    }
    key
}

pub(super) fn calculate(
    message_count: i64,
    texts: &[String],
    first_content_at: Option<DateTime<Utc>>,
    last_content_at: Option<DateTime<Utc>>,
) -> anyhow::Result<AuditTextMetrics> {
    let texts_count = i64::try_from(texts.len())?;
    ensure!(message_count >= texts_count, "invalid audit message count");
    let mut counts = HashMap::<String, i64>::new();
    let mut sum = 0u128;
    let mut normalized_count = 0i64;
    let mut max_reuse_count = 0i64;
    for text in texts {
        sum = sum
            .checked_add(text.chars().count() as u128)
            .context("audit text length overflow")?;
        let key = normalized_key(text);
        // Keep the intended whitespace-only key as one space; absent/empty
        // text has no key. This matches the former NULL/empty policy without
        // reproducing its SQL double-escape error.
        if key.is_empty() {
            continue;
        }
        let count = counts.entry(key).or_default();
        *count = count
            .checked_add(1)
            .context("audit text frequency overflow")?;
        max_reuse_count = max_reuse_count.max(*count);
        normalized_count = normalized_count
            .checked_add(1)
            .context("audit text count overflow")?;
    }
    let distinct_normalized_count = i64::try_from(counts.len())?;
    let duplicate_normalized_count = normalized_count - distinct_normalized_count;
    let max_pairwise_similarity = max_pairwise_message_similarity(texts);
    let repetitive_pattern = duplicate_normalized_count > 0
        || max_reuse_count > 1
        || max_pairwise_similarity.is_some_and(|s| s >= 0.86);
    let avg_message_len = if message_count == 0 {
        None
    } else {
        Some(sum as f64 / message_count as f64)
    };
    let burst_messages_per_min = match (first_content_at, last_content_at) {
        (None, None) => {
            ensure!(message_count == 0, "missing audit content time");
            None
        }
        (Some(first), Some(last)) => {
            let delta = last.signed_duration_since(first);
            ensure!(
                message_count > 0 && delta >= chrono::TimeDelta::zero(),
                "invalid audit content times"
            );
            if delta == chrono::TimeDelta::zero() {
                None
            } else {
                let micros = i128::from(delta.num_seconds()) * 1_000_000
                    + i128::from(delta.subsec_nanos() / 1000);
                Some(message_count as f64 / (micros as f64 / 60_000_000.0).max(1.0))
            }
        }
        _ => anyhow::bail!("partial audit content time"),
    };
    Ok(AuditTextMetrics {
        texture: TextTexture {
            normalized_count,
            distinct_normalized_count,
            duplicate_normalized_count,
            max_reuse_count,
            max_pairwise_similarity,
            avg_message_len,
            repetitive_pattern,
        },
        style: message_style(texts),
        burst_messages_per_min,
    })
}

#[cfg(feature = "turso-ops")]
impl PartialEq for AuditTextMetrics {
    fn eq(&self, other: &Self) -> bool {
        fn style_fields(s: &MessageStyle) -> [i64; 11] {
            [
                s.text_message_count,
                s.single_exclamation_ending_count,
                s.repeated_exclamation_ending_count,
                s.period_ending_count,
                s.emoji_message_count,
                s.emoji_ending_count,
                s.single_emoji_message_count,
                s.single_emoji_ending_count,
                s.adjacent_emoji_message_count,
                s.other_non_text_ending_count,
                s.unmatched_closing_parenthesis_ending_count,
            ]
        }
        let a = &self.texture;
        let b = &other.texture;
        a.normalized_count == b.normalized_count
            && a.distinct_normalized_count == b.distinct_normalized_count
            && a.duplicate_normalized_count == b.duplicate_normalized_count
            && a.max_reuse_count == b.max_reuse_count
            && a.max_pairwise_similarity.map(f64::to_bits)
                == b.max_pairwise_similarity.map(f64::to_bits)
            && a.avg_message_len.map(f64::to_bits) == b.avg_message_len.map(f64::to_bits)
            && a.repetitive_pattern == b.repetitive_pattern
            && style_fields(&self.style) == style_fields(&other.style)
            && self.burst_messages_per_min.map(f64::to_bits)
                == other.burst_messages_per_min.map(f64::to_bits)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn texture_collapse_unicode_and_literal_backslash() {
        let texts = [
            "A  B", "a \t b", "a\\sss b", "a\u{a0}b", "", "  ", " \t", "İ", "i\u{307}",
        ]
        .map(str::to_owned);
        let first = DateTime::from_timestamp(1000, 0).unwrap();
        let last = first + chrono::TimeDelta::seconds(120);
        let metrics = calculate(10, &texts, Some(first), Some(last)).unwrap();
        assert_eq!(normalized_key("A  B\tC\nD"), "a b c d");
        assert_eq!(normalized_key("a\\sss b"), "a\\sss b");
        assert_eq!(normalized_key("a\u{a0}b"), "a b");
        assert_eq!(normalized_key("İ"), "i\u{307}");
        assert_eq!(metrics.texture.normalized_count, 8);
        assert_eq!(metrics.texture.distinct_normalized_count, 4);
        assert_eq!(metrics.texture.duplicate_normalized_count, 4);
        assert_eq!(metrics.texture.max_reuse_count, 3);
        assert_eq!(metrics.texture.avg_message_len, Some(2.6));
        assert_eq!(metrics.burst_messages_per_min, Some(5.0));
        assert!(metrics.texture.repetitive_pattern);
    }
    #[test]
    fn null_empty_and_burst_edges() {
        let first = DateTime::from_timestamp(1000, 0).unwrap();
        let zero = calculate(0, &[], None, None).unwrap();
        assert_eq!(zero.texture.avg_message_len, None);
        assert_eq!(zero.burst_messages_per_min, None);
        let media = calculate(1, &[], Some(first), Some(first)).unwrap();
        assert_eq!(media.texture.avg_message_len, Some(0.0));
        assert_eq!(media.texture.normalized_count, 0);
        assert_eq!(media.burst_messages_per_min, None);
        for span in [1, 59, 60] {
            let last = first + chrono::TimeDelta::seconds(span);
            assert_eq!(
                calculate(2, &[], Some(first), Some(last))
                    .unwrap()
                    .burst_messages_per_min,
                Some(2.0)
            );
        }
        assert!(calculate(1, &[], Some(first), None).is_err());
        assert!(calculate(0, &["x".into()], None, None).is_err());
    }
}
