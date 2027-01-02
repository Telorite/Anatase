//! Internal profile-audit work-item reconciliation, restricted to an
//! ordinary audit data store. Does not read/confirm Telegram updates,
//! register a worker, apply moderation actions or authorize live startup.
use super::*;
use crate::{
    db::turso_time::canonical_pg_timestamp,
    features::new_user_audit::repo::native::NativeAuditQueue,
};
use chrono::TimeDelta;

use crate::features::user_profiles::enrichment::{
    PROFILE_REFRESH_INTENT_MAX_ATTEMPTS, profile_intent_retry_delay,
};
const MAX_ATTEMPTS: i64 = PROFILE_REFRESH_INTENT_MAX_ATTEMPTS as i64;

#[derive(Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum OrdinaryIntentOutcome {
    Idle,
    Materialized {
        user: i64,
        revision: i64,
        attempt: i64,
    },
    Retry {
        user: i64,
        revision: i64,
        attempt: i64,
    },
    Exhausted {
        user: i64,
        revision: i64,
        attempt: i64,
    },
}

fn later(now: DateTime<Utc>, seconds: i64) -> anyhow::Result<String> {
    canonical_pg_timestamp(
        now.checked_add_signed(TimeDelta::seconds(seconds))
            .context("ordinary intent time overflow")?,
    )
}

impl OrdinaryProfileAuditStore {
    /// Process one due internal work item. Native ordinary audit does no
    /// network I/O; the source, four persisted obligations, and completed
    /// revision therefore can all commit together. Failed materialization
    /// rolls back its data while retaining the bounded internal retry state.
    #[allow(dead_code)]
    pub(crate) async fn process_due_intent(
        &self,
        config: &Config,
        user: Option<i64>,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    ) -> anyhow::Result<OrdinaryIntentOutcome> {
        self.process_due_intent_with_clock(config, user, feed, Utc::now)
            .await
    }

    pub(in super::super) async fn process_due_intent_with_clock(
        &self,
        config: &Config,
        user: Option<i64>,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
        clock: impl FnOnce() -> DateTime<Utc>,
    ) -> anyhow::Result<OrdinaryIntentOutcome> {
        self.require_scope(config)?;
        ensure!(
            user.is_none_or(|u| u > 0),
            "invalid ordinary intent subject"
        );
        let queue =
            NativeAuditQueue::from_database(self.db.clone(), config, self.floors.jobs).await?;
        let mut conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let now = clock();
        self.require_read_layout(&tx).await?;
        let at = canonical_pg_timestamp(now)?;
        // Validate timestamp and revision/attempt types before using lexical
        // timestamps for selection. A malformed imported row is not silently
        // treated as absent or a successful previously completed intent.
        let mut rows = if let Some(user) = user {
            tx.query("SELECT telegram_user_id,revision,attempts,completed_revision,next_attempt_at,failed_at FROM telegram_profile_refresh_intents WHERE instance_id=?1 AND chat_id=?2 AND telegram_user_id=?3",
                (self.instance.as_str(),self.chat,user)).await?
        } else {
            tx.query("SELECT telegram_user_id,revision,attempts,completed_revision,next_attempt_at,failed_at FROM telegram_profile_refresh_intents WHERE instance_id=?1 AND chat_id=?2 AND failed_at IS NULL AND (completed_revision IS NULL OR completed_revision<revision)",
                (self.instance.as_str(),self.chat)).await?
        };
        let mut due: Option<(String, i64, i64, i64)> = None;
        while let Some(row) = rows.next().await? {
            let u = row.get::<i64>(0)?;
            let rev = row.get::<i64>(1)?;
            let attempts = row.get::<i64>(2)?;
            let completed = row.get::<Option<i64>>(3)?;
            let next = row.get::<String>(4)?;
            let failed = row.get::<Option<String>>(5)?;
            ensure!(
                u > 0
                    && rev > 0
                    && (0..=i64::from(i32::MAX)).contains(&attempts)
                    && completed.is_none_or(|c| c >= 0 && c <= rev),
                "invalid ordinary intent state"
            );
            let next_time =
                parse_canonical_timestamp(&next).context("invalid ordinary intent due time")?;
            if let Some(failed) = failed.as_deref() {
                parse_canonical_timestamp(failed)
                    .context("invalid ordinary intent failure time")?;
            }
            if completed.is_none_or(|c| c < rev) && failed.is_none() && next_time <= now {
                let candidate = (next, u, rev, attempts);
                if due.as_ref().is_none_or(|prior| candidate < *prior) {
                    due = Some(candidate);
                }
            }
        }
        drop(rows);
        let Some((_, u, rev, attempts)) = due else {
            tx.rollback().await?;
            return Ok(OrdinaryIntentOutcome::Idle);
        };
        let next_lease = later(now, 120)?;
        if attempts >= MAX_ATTEMPTS {
            ensure!(tx.execute("UPDATE telegram_profile_refresh_intents SET failed_at=?1,last_error='lease_exhausted',next_attempt_at=?2,updated_at=?1 WHERE instance_id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND revision=?6 AND attempts=?7 AND failed_at IS NULL AND (completed_revision IS NULL OR completed_revision<revision)",
                turso::params![at,next_lease,self.instance.as_str(),self.chat,u,rev,attempts]).await?==1,"ordinary exhausted intent changed");
            tx.commit().await?;
            return Ok(OrdinaryIntentOutcome::Exhausted {
                user: u,
                revision: rev,
                attempt: attempts,
            });
        }
        let attempt = attempts + 1;
        ensure!(tx.execute("UPDATE telegram_profile_refresh_intents SET attempts=?1,next_attempt_at=?2,updated_at=?3 WHERE instance_id=?4 AND chat_id=?5 AND telegram_user_id=?6 AND revision=?7 AND attempts=?8 AND failed_at IS NULL AND (completed_revision IS NULL OR completed_revision<revision)",
            turso::params![attempt,next_lease,at.as_str(),self.instance.as_str(),self.chat,u,rev,attempts]).await?==1,"ordinary due intent changed");
        tx.execute("SAVEPOINT ordinary_profile_data", ()).await?;
        let result = self.materialize_on(&tx, &queue, config, u, feed, now).await;
        match result {
            Ok(Some(_)) => {
                tx.execute("RELEASE ordinary_profile_data", ()).await?;
                ensure!(tx.execute("UPDATE telegram_profile_refresh_intents SET completed_revision=?1,last_error=NULL,updated_at=?2 WHERE instance_id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND revision=?1 AND attempts=?6 AND failed_at IS NULL AND (completed_revision IS NULL OR completed_revision<revision)",
                    turso::params![rev,at,self.instance.as_str(),self.chat,u,attempt]).await?==1,"ordinary intent completion changed");
                tx.commit().await?;
                Ok(OrdinaryIntentOutcome::Materialized {
                    user: u,
                    revision: rev,
                    attempt,
                })
            }
            Ok(None) | Err(_) => {
                // Never retain an arbitrary error string or a partially
                // written baseline/job/review/URL row.
                tx.execute("ROLLBACK TO ordinary_profile_data", ()).await?;
                tx.execute("RELEASE ordinary_profile_data", ()).await?;
                let terminal = attempt >= MAX_ATTEMPTS;
                let delay = if terminal {
                    86400
                } else {
                    profile_intent_retry_delay(i32::try_from(attempts)?)
                };
                let failure = terminal.then_some(at.as_str());
                let next = later(now, delay)?;
                ensure!(tx.execute("UPDATE telegram_profile_refresh_intents SET next_attempt_at=?1,failed_at=?2,last_error='audit_materialization_failed',updated_at=?3 WHERE instance_id=?4 AND chat_id=?5 AND telegram_user_id=?6 AND revision=?7 AND attempts=?8 AND failed_at IS NULL AND (completed_revision IS NULL OR completed_revision<revision)",
                    params_from_iter([text_value(&next),nullable_text(failure),text_value(&at),text_value(&self.instance),Value::Integer(self.chat),Value::Integer(u),Value::Integer(rev),Value::Integer(attempt)])).await?==1,"ordinary intent retry changed");
                tx.commit().await?;
                Ok(if terminal {
                    OrdinaryIntentOutcome::Exhausted {
                        user: u,
                        revision: rev,
                        attempt,
                    }
                } else {
                    OrdinaryIntentOutcome::Retry {
                        user: u,
                        revision: rev,
                        attempt,
                    }
                })
            }
        }
    }
}
