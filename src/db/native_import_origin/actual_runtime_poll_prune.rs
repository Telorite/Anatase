//! Private expiry-only maintenance on an exact authored actual v4 owner.
//! No pending poll replay, parent decoding, reject/receipt mutation, worker
//! registration, public route, production selection or ACK. The original
//! independently verified source supplies the raw two-row bag pin.
use super::*;
use crate::{
    config::Config,
    db::{
        polls::inbox_store::authored_expiry_prune::{
            HeldAuthoredExpiryPrune, authored_expiry_source_digest_on, prune_authored_expired_on,
        },
        turso_time::parse_canonical_timestamp,
    },
    features::search_turso::native_revision::verify_actual_mock_committed_revision_on,
};
use chrono::{DateTime, Utc};
use std::sync::Arc;
use turso::transaction::TransactionBehavior;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PollPrunePin {
    prior_bag_sha256: String,
    post_bag_sha256: String,
    cutoff: String,
    removed: u64,
    prior_control_sha256: String,
}

impl PollPrunePin {
    pub(super) fn validate(&self, current: &RuntimeCheckpoint) -> Result<()> {
        let when =
            parse_canonical_timestamp(&self.cutoff).context("invalid actual expiry cutoff")?;
        ensure!(
            when.timestamp() >= current.context.not_before
                && when.timestamp() <= current.published_at
                && self.removed == 2
                && valid_sha(&self.prior_bag_sha256)
                && valid_sha(&self.post_bag_sha256)
                && self.prior_bag_sha256 != self.post_bag_sha256
                && valid_sha(&self.prior_control_sha256)
                && current.cursor.serial == 2
                && current.worker.as_ref().is_some_and(|p| p.is_ready())
                && current
                    .membership
                    .as_ref()
                    .and_then(|p| p.completed_row_digest())
                    .is_some()
                && current.profile_refresh.is_some(),
            "actual expiry-only checkpoint invalid"
        );
        Ok(())
    }
}

pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let prune = next
        .poll_prune
        .as_ref()
        .context("missing actual expiry successor")?;
    ensure!(
        prior.poll_prune.is_none()
            && prune.prior_control_sha256 == control
            && parse_canonical_timestamp(&prune.cutoff).is_some_and(|t|t.timestamp()>=prior.published_at)
            && next.phase == prior.phase
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && next.membership == prior.membership
            && next.profile_refresh == prior.profile_refresh
            // The authored poll inbox is not a revision SOURCES table.
            // Equality is unique to this closed mutation, not a generic
            // permission for no-revision writes.
            && next.revision == prior.revision
            && next.staging != prior.staging
            // This qualification only starts with an already-stale index.
            // Do not invalidate an otherwise current generation or silently
            // carry it over a write without the full content comparator.
            && prior.refreshed_index.is_some()
            && prior.refreshed_index == index_refresh::stale(&prior.refreshed_index)
            && next.refreshed_index == prior.refreshed_index,
        "actual expiry successor changed unrelated state"
    );
    Ok(())
}

struct Run {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    finished: bool,
}
impl Drop for Run {
    fn drop(&mut self) {
        if !self.finished {
            self.owner.poison();
        }
    }
}

impl InitializedRuntimeOwner {
    pub(crate) async fn prune_actual_synthetic_expired_poll_inbox(
        self: &Arc<Self>,
        config: &Config,
    ) -> Result<u64> {
        self.verify_state_binding(config)?;
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual expiry phase poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual expiry requires idle owner")
            };
            ensure!(
                pin.record.poll_prune.is_none()
                    && pin.record.profile_refresh.is_some()
                    && pin.record.cursor.serial == 2
                    && pin.record.worker.as_ref().is_some_and(|p| p.is_ready())
                    && pin
                        .record
                        .membership
                        .as_ref()
                        .and_then(|p| p.completed_row_digest())
                        .is_some()
                    && pin.record.refreshed_index.is_some()
                    && pin.record.refreshed_index
                        == index_refresh::stale(&pin.record.refreshed_index),
                "actual expiry budget, profile or stale index prerequisite differs"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::InFlightPollPrune(pin.clone());
            pin
        };
        let mut run = Run {
            owner: self.clone(),
            current,
            finished: false,
        };
        run.require_phase(true)?;
        #[cfg(test)]
        {
            assert!(self.require_observed_transition().is_err());
            assert!(self.require_worker_transition().is_err());
            assert!(
                self.require_membership_transition(crate::db::ActualMembershipOperation::Profile)
                    .is_err()
            );
            assert!(
                self.require_profile_transition(crate::db::ActualProfileOperation::Finish)
                    .is_err()
            );
            assert!(self.begin_actual_health_read().is_err());
            assert!(self.phase_snapshot(true).is_err());
        }
        let source = run.independent_original_bag().await?;
        let proof = run.effect(&source).await?;
        let removed = proof.removed();
        run.publish(&proof).await?;
        run.finished = true;
        Ok(removed)
    }
}

impl Run {
    fn require_phase(&self, closed: bool) -> Result<()> {
        let check = || -> Result<()> {
            let phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual expiry phase poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::InFlightPollPrune(pin) if Arc::ptr_eq(pin,&self.current)),
                "actual expiry phase changed"
            );
            Ok(())
        };
        check()?;
        self.owner.read_current(&self.current, closed)?;
        check()
    }

    async fn independent_original_bag(&self) -> Result<[u8; 32]> {
        self.require_phase(true)?;
        let reservation = &self.owner.storage.reserved.reservation;
        let origin = &self.owner.storage.reserved.evidence.origin;
        // Exact original identity and independent main/WAL pin were
        // verified by read_current/check_roots/require_live_stage.
        let original = turso::Builder::new_local(
            reservation
                .original_target
                .to_str()
                .context("non-UTF8 actual original")?,
        )
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
        let mut conn = original.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let result = async {
            origin.verify_initial_catalogue_on(&tx).await?;
            authored_expiry_source_digest_on(&tx).await
        }
        .await;
        let pin = match result {
            Ok(pin) => {
                tx.commit().await?;
                pin
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        drop(original);
        // No mutable-stage self-pin or source row adoption.
        self.require_phase(true)?;
        Ok(pin)
    }

    async fn verify_source(&self, tx: &turso::transaction::Transaction<'_>) -> Result<()> {
        self.owner
            .retained_source()?
            .verify_cold_schema_on(tx)
            .await?;
        self.owner.verify_predecessor_on(tx, &self.current).await?;
        verify_actual_mock_committed_revision_on(tx, &self.current.record.revision).await?;
        gemma_worker::verify_terminal_prefix(tx, &self.current.record).await?;
        gemma_worker::verify_ready_pin_on(tx, &self.current.record).await?;
        membership_worker::verify_member_pin_on(tx, &self.current.record).await?;
        Ok(())
    }

    async fn effect(&self, source: &[u8; 32]) -> Result<HeldAuthoredExpiryPrune> {
        self.require_phase(true)?;
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let result = async {
            self.verify_source(&tx).await?;
            let now = DateTime::<Utc>::from_timestamp(self.owner.sample_time()?, 0)
                .context("invalid actual expiry clock")?;
            let proof = prune_authored_expired_on(&tx, now, source).await?;
            ensure!(
                proof.prior_bag_sha256() == source,
                "actual expiry proof source differs"
            );
            proof.verify_postimage_on(&tx).await?;
            self.verify_source(&tx).await?;
            self.require_phase(false)?;
            Ok::<_, anyhow::Error>(proof)
        }
        .await;
        let proof = match result {
            Ok(proof) => {
                tx.commit().await?;
                proof
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        // Any indeterminate commit or readback poisons this in-process
        // owner via Run::drop; no retry or independent restart authority.
        Ok(proof)
    }

    async fn publish(&self, proof: &HeldAuthoredExpiryPrune) -> Result<()> {
        self.require_phase(false)?;
        let HeldRuntimeCurrent { owner, prior } = self.owner.read_current(&self.current, false)?;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual expiry held storage differs"
        );
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let stage_path = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage_path)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "actual expiry physical transition differs"
        );
        let mut conn = owner.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let checked = async {
            self.verify_source(&tx).await?;
            proof.verify_postimage_on(&tx).await
        }
        .await;
        match checked {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.require_phase(false)?;
        ensure!(
            PhysicalPin::inspect(stage_path)? == after,
            "actual expiry committed readback changed physical files"
        );
        let mut next = prior.record.clone();
        next.poll_prune = Some(PollPrunePin {
            prior_bag_sha256: hex32(proof.prior_bag_sha256()),
            post_bag_sha256: hex32(proof.post_bag_sha256()),
            cutoff: proof.cutoff().into(),
            removed: proof.removed(),
            prior_control_sha256: prior.expected.state_sha256.into(),
        });
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.staging = after.clone();
        next.published_at = self.owner.sample_time()?;
        let published_at = next.published_at;
        let context = next.context.clone();
        let index = next.index.clone();
        let published = Arc::new(atomic_publish(
            &owner.control,
            &owner.rollout,
            storage.control_root(),
            storage.protected(),
            prior,
            next,
            || {
                storage.check_roots(&context)?;
                storage.check_index_membership()?;
                index_refresh::check_retained_indexes(&self.owner, &self.current)?;
                ensure!(
                    PhysicalPin::inspect(stage_path)? == after
                        && PhysicalPin::inspect(storage.index_path())? == index,
                    "actual expiry physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual expiry clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )?);
        self.owner.read_current(&published, true)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual expiry phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightPollPrune(pin) if Arc::ptr_eq(pin,&self.current)),
            "actual expiry phase changed after publication"
        );
        *phase = RuntimeOwnerPhase::Ready(published);
        Ok(())
    }
}
