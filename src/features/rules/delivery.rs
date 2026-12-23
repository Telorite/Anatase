//! Outbox delivery worker reusing Anatase's `DeliveryCertainty` semantics:
//! fresh permission/cancellation/generation check right before every external
//! send, `429 RetryAfter` backoff, and `Unknown` recorded without blind retry.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::telegram::delivery::{DeliveryCertainty, DeliveryEffect, DeliveryErrorKind};

use super::{
    plan::{RuleAction, ScopePolicy},
    store::{OutboxRow, RuleStore, StoreError},
};

/// Attempt budget for `429` retries before a row dead-letters as rejected.
pub const MAX_RATE_LIMIT_ATTEMPTS: i32 = 8;

#[async_trait]
pub trait RuleTransport: Send + Sync {
    async fn send(&self, bot_id: i64, chat_id: i64, action: &RuleAction) -> DeliveryEffect<()>;
}

/// Recording mock transport for dry-run, unit tests, and T12 verification.
#[derive(Clone, Default)]
pub struct MockTransport {
    pub calls: Arc<Mutex<Vec<(i64, i64, RuleAction)>>>,
    pub next_effect: Arc<Mutex<Option<DeliveryEffect<()>>>>,
}

impl MockTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn recorded(&self) -> Vec<(i64, i64, RuleAction)> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn force_next(&self, effect: DeliveryEffect<()>) {
        *self.next_effect.lock().unwrap_or_else(|e| e.into_inner()) = Some(effect);
    }
}

#[async_trait]
impl RuleTransport for MockTransport {
    async fn send(&self, bot_id: i64, chat_id: i64, action: &RuleAction) -> DeliveryEffect<()> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).push((
            bot_id,
            chat_id,
            action.clone(),
        ));
        if let Some(effect) = self
            .next_effect
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            return effect;
        }
        DeliveryEffect::Confirmed(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainStats {
    pub sent: usize,
    pub retry_wait: usize,
    pub rejected: usize,
    pub unknown: usize,
    pub cancelled: usize,
}

/// Drains due outbox rows using fresh policy checks, timer generation checks,
/// and delivery certainty classification. Never retries `Unknown` blindly.
pub async fn drain_outbox<S, T, P>(
    store: &S,
    transport: &T,
    policy_for: P,
    now: i64,
    limit: i64,
) -> Result<DrainStats, StoreError>
where
    S: RuleStore + ?Sized,
    T: RuleTransport + ?Sized,
    P: Fn(i64, i64) -> Option<ScopePolicy>,
{
    let rows: Vec<OutboxRow> = store.pending_outbox(now, limit).await?;
    let mut stats = DrainStats::default();
    for row in rows {
        if !store.claim_send(&row, now).await? {
            continue;
        }
        let fence = row.attempts + 1;
        // Re-check timer generation if the outbox entry came from a delayed job.
        if let (Some(job_key), Some(generation)) = (&row.timer_job_key, row.timer_generation)
            && !store
                .timer_is_current(row.bot_id, row.chat_id, &row.rule_id, job_key, generation)
                .await?
        {
            store
                .update_outbox_status(row.id, "cancelled", now, Some("stale_timer"), fence)
                .await?;
            stats.cancelled += 1;
            continue;
        }

        // Sanctions are pinned to their revision: a missing active revision
        // is just as stale as a replaced one — never send on ambiguity.
        let stale_sanction = matches!(
            row.action,
            RuleAction::Mute { .. } | RuleAction::Delete { .. }
        ) && match store
            .revision_info(row.bot_id, row.chat_id, 1)
            .await?
            .first()
        {
            None => true,
            Some(r) => !r.is_active || r.revision_id != row.revision_id,
        };
        if stale_sanction {
            store
                .update_outbox_status(row.id, "cancelled", now, Some("stale_sanction"), fence)
                .await?;
            stats.cancelled += 1;
            continue;
        }
        // No await between the final permission check and starting delivery.
        let allowed = policy_for(row.bot_id, row.chat_id).is_some_and(|p| {
            (p.bot_id, p.chat_id) == (row.bot_id, row.chat_id)
                && p.allows(row.action.required_grant())
        });
        if !allowed {
            store
                .update_outbox_status(row.id, "cancelled", now, Some("permission_revoked"), fence)
                .await?;
            stats.cancelled += 1;
            continue;
        }
        let effect = transport.send(row.bot_id, row.chat_id, &row.action).await;
        match effect.certainty() {
            DeliveryCertainty::Confirmed => {
                store
                    .update_outbox_status(row.id, "sent", now, None, fence)
                    .await?;
                stats.sent += 1;
            }
            DeliveryCertainty::Unknown => {
                // Never blindly retry uncertain external effects.
                store
                    .update_outbox_status(row.id, "unknown", now, Some("transport_unknown"), fence)
                    .await?;
                stats.unknown += 1;
            }
            DeliveryCertainty::Rejected | DeliveryCertainty::NotAttempted => {
                if let Some(failure) = effect.failure()
                    && failure.kind == DeliveryErrorKind::RateLimited
                {
                    // Bounded backoff: RetryAfter is clamped to one hour and
                    // rate-limited rows dead-letter after a fixed attempt
                    // budget instead of retrying forever at the same delay.
                    if fence >= MAX_RATE_LIMIT_ATTEMPTS {
                        store
                            .update_outbox_status(
                                row.id,
                                "rejected",
                                now,
                                Some("rate_limited_exhausted"),
                                fence,
                            )
                            .await?;
                        stats.rejected += 1;
                        continue;
                    }
                    let delay = failure.retry_after_seconds.unwrap_or(5).clamp(1, 3600);
                    store
                        .update_outbox_status(
                            row.id,
                            "retry_wait",
                            now.saturating_add(delay),
                            Some("rate_limited"),
                            fence,
                        )
                        .await?;
                    stats.retry_wait += 1;
                    continue;
                }
                store
                    .update_outbox_status(row.id, "rejected", now, Some("rejected"), fence)
                    .await?;
                stats.rejected += 1;
            }
        }
    }
    Ok(stats)
}
