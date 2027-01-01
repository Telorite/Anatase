//! Shared read-only decision for profile refresh eligibility. No owner,
//! transport, scheduling, or write authorization is established here.
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Copy)]
pub(super) struct ProfileRefreshFacts {
    pub is_bot: bool,
    pub profile_present: bool,
    pub channel_present: bool,
    pub has_error: bool,
    pub retry_at: Option<DateTime<Utc>>,
}

impl ProfileRefreshFacts {
    pub(super) fn due(self, now: DateTime<Utc>) -> bool {
        !self.is_bot
            && (!self.profile_present || !self.channel_present || self.has_error)
            && (!self.has_error || self.retry_at.is_none_or(|retry| retry <= now))
    }
}

/// Imported native fields retain the strict timestamp, boolean and counter
/// decoding of the prior selected-profile reader. Only the decision is shared.
#[cfg(feature = "turso-ops")]
pub(super) fn native_facts(
    row: &turso::Row,
    offset: usize,
) -> anyhow::Result<(ProfileRefreshFacts, i32)> {
    use crate::db::turso_time::parse_canonical_timestamp;
    use anyhow::{Context, ensure};
    use turso::Value;

    let bot = row.get::<i64>(offset)?;
    ensure!(bot == 0 || bot == 1, "malformed profile bot status");
    let time = |i| -> anyhow::Result<Option<DateTime<Utc>>> {
        match row.get_value(offset + i)? {
            Value::Null => Ok(None),
            Value::Text(t) => Ok(Some(
                parse_canonical_timestamp(&t).context("invalid profile timestamp")?,
            )),
            _ => anyhow::bail!("invalid profile timestamp type"),
        }
    };
    let profile = time(1)?;
    let channel = time(2)?;
    let has_error = match row.get_value(offset + 3)? {
        Value::Null => false,
        Value::Text(_) => true,
        _ => anyhow::bail!("invalid profile error"),
    };
    let retry_at = time(4)?;
    let failure_count = i32::try_from(row.get::<i64>(offset + 5)?)?;
    ensure!(failure_count >= 0, "negative profile failure count");
    Ok((
        ProfileRefreshFacts {
            is_bot: bot == 1,
            profile_present: profile.is_some(),
            channel_present: channel.is_some(),
            has_error,
            retry_at,
        },
        failure_count,
    ))
}
