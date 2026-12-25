//! Closed two-transaction maintenance on the distinct independently approved
//! authored PollAnswer full66 synthetic source. No generic poll event
//! admission, ordinary inbox receipt, ACK, serving, provider or owner restart.
use super::*;
use crate::{
    config::Config,
    db::{
        polls::maintenance_store::authored_answer_replay::{
            AuthoredAnswerSource, HeldAuthoredAnswerPrune, HeldAuthoredAnswerReplay,
            prune_authored_answer_expired_on, read_authored_answer_source_on,
            replay_authored_answer_on,
        },
        turso_time::parse_canonical_timestamp,
    },
    features::search_turso::native_revision::verify_actual_mock_committed_revision_on,
};
use chrono::{DateTime, Utc};
use owner_genesis::runtime_verify::mock_admission::{
    ANSWER_CAPTURE_RECEIPT_SHA256, ANSWER_SOURCE_CLOCK, require_answer_binding,
    require_authored_answer_synthetic,
};
use std::sync::Arc;
use turso::transaction::TransactionBehavior;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PollAnswerMaintenancePin {
    capture_receipt_sha256: String,
    original_bag_sha256: String,
    post_prune_bag_sha256: String,
    prune_cutoff: String,
    expired: u64,
    consumed: u64,
    prune_predecessor_sha256: String,
    replay_predecessor_sha256: Option<String>,
    replay_cutoff: Option<String>,
    post_replay_bag_sha256: Option<String>,
}
impl PollAnswerMaintenancePin {
    pub(super) fn validate(&self, current: &RuntimeCheckpoint) -> Result<()> {
        require_answer_binding(&current.context.binding, &current.context.source)?;
        let cutoff =
            parse_canonical_timestamp(&self.prune_cutoff).context("invalid answer prune cutoff")?;
        let source_clock = DateTime::parse_from_rfc3339(ANSWER_SOURCE_CLOCK)?.with_timezone(&Utc);
        let source_expiry = source_clock
            .checked_add_signed(chrono::TimeDelta::hours(24))
            .context("answer cutoff overflow")?;
        ensure!(
            self.capture_receipt_sha256 == ANSWER_CAPTURE_RECEIPT_SHA256
                && self.expired == 2
                && valid_sha(&self.original_bag_sha256)
                && valid_sha(&self.post_prune_bag_sha256)
                && self.original_bag_sha256 != self.post_prune_bag_sha256
                && valid_sha(&self.prune_predecessor_sha256)
                && cutoff >= source_clock
                && cutoff < source_expiry
                && cutoff.timestamp() >= current.context.not_before
                && cutoff.timestamp() <= current.published_at
                && current.cursor.serial == 2
                && current.profile_refresh.is_some()
                && current.poll_prune.is_none()
                && current.worker.as_ref().is_some_and(|p| p.is_ready())
                && current
                    .membership
                    .as_ref()
                    .and_then(|p| p.completed_row_digest())
                    .is_some(),
            "authored answer checkpoint context invalid"
        );
        match (
            &self.replay_predecessor_sha256,
            &self.replay_cutoff,
            &self.post_replay_bag_sha256,
        ) {
            (None, None, None) => {
                ensure!(self.consumed == 0, "authored answer prune is not replay")
            }
            (Some(control), Some(stamp), Some(bag)) => {
                let when =
                    parse_canonical_timestamp(stamp).context("invalid answer replay cutoff")?;
                ensure!(
                    self.consumed == 1
                        && valid_sha(control)
                        && valid_sha(bag)
                        && bag != &self.post_prune_bag_sha256
                        && bag != &self.original_bag_sha256
                        && when >= cutoff
                        && when < source_expiry
                        && when.timestamp() <= current.published_at,
                    "authored answer replay checkpoint invalid"
                );
            }
            _ => anyhow::bail!("partial authored answer replay checkpoint"),
        }
        Ok(())
    }
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let pin = next
        .poll_answer
        .as_ref()
        .context("missing authored answer successor")?;
    ensure!(
        next.phase == prior.phase
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && next.membership == prior.membership
            && next.profile_refresh == prior.profile_refresh
            && next.poll_prune == prior.poll_prune
            && next.health_archive == prior.health_archive
            && prior.health_archive.is_none()
            && prior.poll_prune.is_none()
            && next.staging != prior.staging
            && prior.refreshed_index.is_some()
            && prior.refreshed_index == index_refresh::stale(&prior.refreshed_index)
            && next.refreshed_index == prior.refreshed_index,
        "authored answer changed unrelated owner state"
    );
    match &prior.poll_answer {
        None => ensure!(
            pin.consumed == 0
                && pin.prune_predecessor_sha256 == control
                && parse_canonical_timestamp(&pin.prune_cutoff)
                    .is_some_and(|t| t.timestamp() >= prior.published_at)
                && next.revision == prior.revision,
            "authored answer expiry successor differs"
        ),
        Some(previous) => {
            let mut expected = previous.clone();
            expected.consumed = 1;
            expected.replay_predecessor_sha256 = Some(control.into());
            expected.replay_cutoff = pin.replay_cutoff.clone();
            expected.post_replay_bag_sha256 = pin.post_replay_bag_sha256.clone();
            ensure!(
                previous.consumed == 0
                    && *pin == expected
                    && parse_canonical_timestamp(
                        pin.replay_cutoff
                            .as_deref()
                            .context("missing answer replay cutoff")?
                    )
                    .is_some_and(|t| t.timestamp() >= prior.published_at)
                    && next.revision == prior.revision.expected_single_source_advance()?,
                "authored answer vote successor differs"
            );
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Prune,
    Replay,
}
struct Run {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    op: Operation,
    finished: bool,
}
impl Drop for Run {
    fn drop(&mut self) {
        if !self.finished {
            self.owner.poison();
        }
    }
}
enum HeldEffect {
    Prune(HeldAuthoredAnswerPrune),
    Replay(HeldAuthoredAnswerReplay),
}
impl HeldEffect {
    async fn verify_on(&self, conn: &turso::Connection) -> Result<()> {
        match self {
            Self::Prune(p) => p.verify_postimage_on(conn).await,
            Self::Replay(p) => p.verify_postimage_on(conn).await,
        }
    }
}
impl InitializedRuntimeOwner {
    /// One actual maintenance pass for the independently pinned new recipe:
    /// ordinary expiry transaction and CAS, then the actual answer replay
    /// transaction and CAS. Neither admits a Telegram update/receipt.
    pub(crate) async fn process_actual_authored_answer_maintenance(
        self: &Arc<Self>,
        config: &Config,
    ) -> Result<String> {
        self.verify_state_binding(config)?;
        require_authored_answer_synthetic(&self.storage.prior)?;
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("answer maintenance phase poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("authored answer maintenance requires idle owner")
            };
            ensure!(
                pin.record.poll_answer.is_none()
                    && pin.record.poll_prune.is_none()
                    && pin.record.profile_refresh.is_some()
                    && pin.record.cursor.serial == 2
                    && pin.record.refreshed_index.is_some()
                    && pin.record.refreshed_index
                        == index_refresh::stale(&pin.record.refreshed_index),
                "authored answer maintenance budget or profile/index prerequisite differs"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::InFlightAnswerPrune(pin.clone());
            pin
        };
        let mut run = Run {
            owner: self.clone(),
            current,
            op: Operation::Prune,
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
        let source = run.independent_source().await?;
        let (proof, revision) = run.effect(&source).await?;
        let pruned = run.publish(proof, revision).await?;
        let prune_control_sha256 = pruned.sha256().to_owned();
        run.advance_to_replay(pruned)?;
        let (proof, revision) = run.effect(&source).await?;
        let replayed = run.publish(proof, revision).await?;
        run.finish(replayed)?;
        Ok(prune_control_sha256)
    }
}
impl Run {
    fn same_phase(&self, phase: &RuntimeOwnerPhase) -> bool {
        match (self.op, phase) {
            (Operation::Prune, RuntimeOwnerPhase::InFlightAnswerPrune(pin))
            | (Operation::Replay, RuntimeOwnerPhase::InFlightAnswerReplay(pin)) => {
                Arc::ptr_eq(pin, &self.current)
            }
            _ => false,
        }
    }
    fn require_phase(&self, closed: bool) -> Result<()> {
        let same = || -> Result<()> {
            let phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("authored answer phase poisoned"))?;
            ensure!(
                self.same_phase(&phase),
                "authored answer maintenance phase changed"
            );
            Ok(())
        };
        same()?;
        self.owner.read_current(&self.current, closed)?;
        same()
    }
    async fn independent_source(&self) -> Result<AuthoredAnswerSource> {
        self.require_phase(true)?;
        require_authored_answer_synthetic(&self.owner.storage.prior)?;
        let original = &self.owner.storage.reserved.reservation.original_target;
        let origin = &self.owner.storage.reserved.evidence.origin;
        let native =
            turso::Builder::new_local(original.to_str().context("non-UTF8 authored original")?)
                .experimental_multiprocess_wal(false)
                .read_only(true)
                .build()
                .await?;
        let mut conn = native.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let checked = async {
            origin.verify_initial_catalogue_on(&tx).await?;
            let clock = DateTime::parse_from_rfc3339(ANSWER_SOURCE_CLOCK)?.with_timezone(&Utc);
            read_authored_answer_source_on(&tx, clock).await
        }
        .await;
        let source = match checked {
            Ok(source) => {
                tx.commit().await?;
                source
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        drop(native);
        self.require_phase(true)?;
        Ok(source)
    }
    async fn verify_source(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        revision: &RevisionToken,
    ) -> Result<()> {
        self.owner
            .retained_source()?
            .verify_cold_schema_on(tx)
            .await?;
        self.owner.verify_predecessor_on(tx, &self.current).await?;
        verify_actual_mock_committed_revision_on(tx, revision).await?;
        gemma_worker::verify_terminal_prefix(tx, &self.current.record).await?;
        gemma_worker::verify_ready_pin_on(tx, &self.current.record).await?;
        membership_worker::verify_member_pin_on(tx, &self.current.record).await?;
        Ok(())
    }
    fn current_clock(&self) -> Result<DateTime<Utc>> {
        let seconds = self.owner.sample_time()?;
        let now = DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid answer maintenance clock")?;
        let after = self.owner.sample_time()?;
        ensure!(
            seconds <= now.timestamp() && now.timestamp() <= after,
            "authored answer maintenance clock moved backwards"
        );
        Ok(now)
    }
    async fn effect(&self, source: &AuthoredAnswerSource) -> Result<(HeldEffect, RevisionToken)> {
        self.require_phase(true)?;
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let result = async {
            self.verify_source(&tx, &self.current.record.revision)
                .await?;
            let now = self.current_clock()?;
            let (proof, expected_revision) = match self.op {
                Operation::Prune => {
                    let proof = prune_authored_answer_expired_on(&tx, now, source).await?;
                    (
                        HeldEffect::Prune(proof),
                        self.current.record.revision.clone(),
                    )
                }
                Operation::Replay => {
                    let prior = self
                        .current
                        .record
                        .poll_answer
                        .as_ref()
                        .context("missing conclusive authored answer prune checkpoint")?;
                    ensure!(
                        prior.consumed == 0
                            && prior.original_bag_sha256 == hex32(&source.prior_bag_sha256()?)
                            && prior.post_prune_bag_sha256
                                == hex32(&source.post_prune_bag_sha256()?),
                        "authored answer independent prune pin differs"
                    );
                    let proof = replay_authored_answer_on(
                        &tx,
                        now,
                        source,
                        &exact32(&prior.post_prune_bag_sha256)?,
                    )
                    .await?;
                    (
                        HeldEffect::Replay(proof),
                        self.current
                            .record
                            .revision
                            .expected_single_source_advance()?,
                    )
                }
            };
            proof.verify_on(&tx).await?;
            self.verify_source(&tx, &expected_revision).await?;
            self.require_phase(false)?;
            Ok::<_, anyhow::Error>((proof, expected_revision))
        }
        .await;
        let result = match result {
            Ok(result) => {
                tx.commit().await?;
                result
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        Ok(result)
    }
    async fn publish(
        &self,
        proof: HeldEffect,
        revision: RevisionToken,
    ) -> Result<Arc<PublishedCurrent>> {
        self.require_phase(false)?;
        let HeldRuntimeCurrent { owner, prior } = self.owner.read_current(&self.current, false)?;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "authored answer held storage differs"
        );
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let stage = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "authored answer stage physical transition differs"
        );
        let mut conn = owner.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let readback = async {
            self.verify_source(&tx, &revision).await?;
            proof.verify_on(&tx).await
        }
        .await;
        match readback {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.require_phase(false)?;
        ensure!(
            PhysicalPin::inspect(stage)? == after,
            "authored answer readback changed physical files"
        );
        let mut next = prior.record.clone();
        next.poll_answer = Some(match proof {
            HeldEffect::Prune(p) => PollAnswerMaintenancePin {
                capture_receipt_sha256: ANSWER_CAPTURE_RECEIPT_SHA256.into(),
                original_bag_sha256: hex32(p.prior_bag_sha256()),
                post_prune_bag_sha256: hex32(&p.post_bag_sha256()?),
                prune_cutoff: p.cutoff().into(),
                expired: 2,
                consumed: 0,
                prune_predecessor_sha256: prior.expected.state_sha256.into(),
                replay_predecessor_sha256: None,
                replay_cutoff: None,
                post_replay_bag_sha256: None,
            },
            HeldEffect::Replay(p) => {
                let mut pin = prior
                    .record
                    .poll_answer
                    .clone()
                    .context("missing authored prune pin")?;
                ensure!(
                    hex32(p.prior_bag_sha256()) == pin.post_prune_bag_sha256,
                    "authored replay predecessor bag differs"
                );
                pin.consumed = 1;
                pin.replay_predecessor_sha256 = Some(prior.expected.state_sha256.into());
                pin.replay_cutoff = Some(p.cutoff().into());
                pin.post_replay_bag_sha256 = Some(hex32(&p.post_bag_sha256()?));
                pin
            }
        });
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.revision = revision;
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
                    PhysicalPin::inspect(stage)? == after
                        && PhysicalPin::inspect(storage.index_path())? == index,
                    "authored answer physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "authored answer clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )?);
        self.owner.read_current(&published, true)?;
        Ok(published)
    }
    fn advance_to_replay(&mut self, pruned: Arc<PublishedCurrent>) -> Result<()> {
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("authored answer phase poisoned"))?;
        ensure!(
            self.op == Operation::Prune
                && self.same_phase(&phase)
                && pruned
                    .record
                    .poll_answer
                    .as_ref()
                    .is_some_and(|p| p.consumed == 0),
            "authored answer conclusive prune handoff differs"
        );
        *phase = RuntimeOwnerPhase::InFlightAnswerReplay(pruned.clone());
        drop(phase);
        self.current = pruned;
        self.op = Operation::Replay;
        self.require_phase(true)
    }
    fn finish(&mut self, replayed: Arc<PublishedCurrent>) -> Result<()> {
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("authored answer phase poisoned"))?;
        ensure!(
            self.op == Operation::Replay
                && self.same_phase(&phase)
                && replayed
                    .record
                    .poll_answer
                    .as_ref()
                    .is_some_and(|p| p.consumed == 1),
            "authored answer conclusive replay handoff differs"
        );
        *phase = RuntimeOwnerPhase::Ready(replayed);
        self.finished = true;
        Ok(())
    }
}
