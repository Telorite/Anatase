//! Two separate actual synthetic Gemma lease transactions under the same
//! retained owner, each followed by a conclusive v4 checkpoint. No provider,
//! restart, ACK or serving permission; the fixture is deliberately serialized.
use super::*;
use crate::{
    config::Config,
    db::telegram::TursoArchiveRepository,
    features::{
        chat_retrieval::EmbeddingJob,
        jobs::claim::CasResult,
        memory::embedding::{
            CHAT_EMBEDDING_DIMENSIONS, EMBEDDINGGEMMA2_MODEL_ID, pgvector_literal_for_dimensions,
        },
        search_turso::native_revision::{RevisionGate, verify_actual_mock_committed_revision_on},
    },
};
use std::sync::Arc;
use turso::{Connection, transaction::TransactionBehavior};

// Exact oldest eligible job in the independently authored 251-row fixture.
// The real shared claim reducer chooses the job; this check does not select it.
const MESSAGE: i32 = 203;
const OLD_CLOCK: i64 = 11;
const CLAIM_CLOCK: i64 = 12;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkerPin {
    count: u8,
    chain_sha256: String,
    transition: String,
    generation: i64,
    row_sha256: String,
}
impl WorkerPin {
    pub(super) fn is_ready(&self) -> bool {
        self.count == 2 && self.transition == "gemma_ready"
    }

    pub(super) fn validate(&self, serial: i64) -> Result<()> {
        ensure!(
            serial == 2
                && self.generation == CLAIM_CLOCK
                && valid_sha(&self.chain_sha256)
                && valid_sha(&self.row_sha256)
                && matches!(
                    (self.count, self.transition.as_str()),
                    (1, "gemma_claim") | (2, "gemma_ready")
                ),
            "synthetic worker checkpoint invalid"
        );
        Ok(())
    }
}
#[derive(Debug, PartialEq, Eq, Serialize)]
struct RowPin {
    clock: i64,
    status: String,
    generation: i64,
    attempts: i64,
    reclaims: i64,
    embedding: Option<String>,
    model: Option<String>,
    started: Option<String>,
    lease: Option<String>,
    error: Option<String>,
    next: String,
    created: String,
    updated: String,
    text: String,
    raw: String,
    edited: Option<String>,
}
impl RowPin {
    async fn read(conn: &Connection, chat: i64) -> Result<Self> {
        let mut rows=conn.query("SELECT (SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1),e.status,e.claim_generation,e.attempts,e.lease_reclaim_count,e.embedding,e.embedding_model,e.processing_started_at,e.lease_expires_at,e.error_kind,e.next_attempt_at,e.created_at,e.updated_at,m.text,m.raw_json,m.edited_at FROM telegram_message_embeddings_gemma2 e JOIN telegram_messages m ON e.chat_id=m.chat_id AND e.message_id=m.message_id WHERE e.chat_id=? AND e.message_id=?",(chat,i64::from(MESSAGE))).await?;
        let r = rows.next().await?.context("authored Gemma row missing")?;
        let pin = Self {
            clock: r.get(0)?,
            status: r.get(1)?,
            generation: r.get(2)?,
            attempts: r.get(3)?,
            reclaims: r.get(4)?,
            embedding: r.get(5)?,
            model: r.get(6)?,
            started: r.get(7)?,
            lease: r.get(8)?,
            error: r.get(9)?,
            next: r.get(10)?,
            created: r.get(11)?,
            updated: r.get(12)?,
            text: r.get(13)?,
            raw: r.get(14)?,
            edited: r.get(15)?,
        };
        ensure!(
            rows.next().await?.is_none(),
            "authored Gemma row duplicated"
        );
        Ok(pin)
    }
    fn sha(&self) -> Result<String> {
        Ok(sha(&serde_json::to_vec(self)?))
    }
    fn same_parent(&self, other: &Self) -> bool {
        self.text == other.text
            && self.raw == other.raw
            && self.edited == other.edited
            && self.created == other.created
    }
    fn require_authored_before(&self, now: i64) -> Result<()> {
        ensure!(
            self.clock == OLD_CLOCK
                && self.status == "retry_wait"
                && self.generation == 7
                && self.attempts == 2
                && self.reclaims == 1
                && self.embedding.is_none()
                && self.model.is_none()
                && self.started.is_none()
                && self.lease.is_none()
                && self.text == "synthetic pending"
                && parse_stamp(&self.next)?.timestamp() <= now,
            "authored Gemma predecessor differs"
        );
        Ok(())
    }
    fn require_claimed(&self, prior: &Self, job: &EmbeddingJob, chat: i64, now: i64) -> Result<()> {
        ensure!(
            self.same_parent(prior)
                && self.clock == CLAIM_CLOCK
                && self.generation == CLAIM_CLOCK
                && self.attempts == 3
                && self.reclaims == prior.reclaims
                && self.status == "processing"
                && self.embedding.is_none()
                && self.model.is_none()
                && self.next == prior.next
                && self.error == prior.error
                && job.chat_id == chat
                && job.message_id == MESSAGE
                && i64::from(job.attempts) == self.attempts
                && job.claim_generation == self.generation
                && job.text == self.text
                && job.revision_raw == self.raw
                && job.revision_edited_at == self.edited.as_deref().map(parse_stamp).transpose()?,
            "actual Gemma claim differs"
        );
        let start = parse_stamp(
            self.started
                .as_deref()
                .context("missing Gemma claim start")?,
        )?;
        let end = parse_stamp(self.lease.as_deref().context("missing Gemma claim lease")?)?;
        ensure!(
            start.timestamp() <= now
                && end.timestamp() > now
                && end > start
                && Some(self.updated.as_str()) == self.started.as_deref(),
            "authored actual Gemma lease invalid"
        );
        Ok(())
    }
    fn require_ready(&self, prior: &Self, embedding: &str) -> Result<()> {
        ensure!(
            self.same_parent(prior)
                && self.clock == prior.clock
                && self.generation == prior.generation
                && self.attempts == prior.attempts
                && self.reclaims == prior.reclaims
                && self.status == "ready"
                && self.embedding.as_deref() == Some(embedding)
                && self.model.as_deref() == Some(EMBEDDINGGEMMA2_MODEL_ID)
                && self.started.is_none()
                && self.lease.is_none()
                && self.error.is_none()
                && self.next == prior.next,
            "actual Gemma ready row differs"
        );
        Ok(())
    }
}
fn parse_stamp(value: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    crate::db::turso_time::parse_canonical_timestamp(value)
        .context("noncanonical authored Gemma timestamp")
}

// Owned only by the actual private worker orchestration. Abandoning a claim,
// an uncertain DB commit or a failed physical publication poisons permanently.
struct WorkerRun {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    finished: bool,
}
impl Drop for WorkerRun {
    fn drop(&mut self) {
        if !self.finished {
            self.owner.poison();
        }
    }
}
impl InitializedRuntimeOwner {
    pub(crate) fn require_worker_transition(&self) -> Result<()> {
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic worker state poisoned"))?;
        ensure!(
            matches!(&*phase, RuntimeOwnerPhase::InFlightWorker(_)),
            "actual worker transition is not held"
        );
        drop(phase);
        self.revalidate_inflight()
    }
    pub(crate) async fn process_actual_synthetic_gemma(
        self: &Arc<Self>,
        config: &Config,
    ) -> Result<()> {
        self.verify_state_binding(config)?;
        let pin = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic worker state poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual worker requires idle owner")
            };
            ensure!(
                pin.record.cursor.serial == 2 && pin.record.worker.is_none(),
                "authored worker budget exhausted"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::InFlightWorker(pin.clone());
            pin
        };
        let mut run = WorkerRun {
            owner: self.clone(),
            current: pin,
            finished: false,
        };
        let (job, claim) = run.claim(config).await?;
        // The claim is a separately fsynced current, not just an in-flight
        // SQL result. No second update/read/worker can overlap the mock
        // provider interval.
        self.read_current(&run.current, true)?;
        let pin = run
            .current
            .record
            .worker
            .as_ref()
            .context("missing durable claim checkpoint")?;
        ensure!(
            pin.count == 1 && pin.transition == "gemma_claim" && pin.row_sha256 == claim.sha()?,
            "actual durable claim checkpoint differs"
        );
        #[cfg(test)]
        {
            assert!(self.prepare_synthetic_observation().await.is_err());
            assert!(self.begin_actual_health_read().is_err());
            assert!(self.verify_state_binding(config).is_err());
            assert!(self.require_observed_transition().is_err());
            assert!(self.require_worker_transition().is_err());
        }

        // Deterministic normalized synthetic embedding; no network, provider,
        // caller-controlled vector or transaction held during embedding.
        let mut values = vec![0.0f32; CHAT_EMBEDDING_DIMENSIONS];
        values[0] = 1.0;
        run.finish(config, &job, &claim, &values).await
    }
}
impl WorkerRun {
    fn checked(&self) -> Result<HeldRuntimeCurrent<'_, '_>> {
        self.owner.require_worker_transition()?;
        #[cfg(test)]
        {
            assert!(self.owner.require_observed_transition().is_err());
            self.owner.require_worker_transition()?;
        }
        self.owner.read_current(&self.current, true)
    }
    async fn claim(&mut self, config: &Config) -> Result<(EmbeddingJob, RowPin)> {
        let owner = self.owner.clone();
        let chat = owner.storage.checked.cursor_identity().chat;
        let held = self.checked()?;
        let personal = crate::db::personal_words::Activation::from_actual_v4(owner.clone()).await?;
        let revision = Arc::new(RevisionGate::open_actual_v4_owner(owner.clone()).await?);
        let mut conn = owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let effect = async {
            owner.verify_predecessor_on(&tx, &self.current).await?;
            verify_terminal_prefix(&tx, &self.current.record).await?;
            let before = RowPin::read(&tx, chat).await?;
            before.require_authored_before(owner.sample_time()?)?;
            let mut jobs = TursoArchiveRepository::claim_actual_v4_gemma_on(
                owner.clone(),
                personal,
                revision.clone(),
                &tx,
                config,
            )
            .await?;
            ensure!(
                jobs.len() == 1,
                "actual authored Gemma claim cardinality differs"
            );
            let job = jobs.pop().context("missing actual claim")?;
            let after = RowPin::read(&tx, chat).await?;
            after.require_claimed(&before, &job, chat, owner.sample_time()?)?;
            owner.verify_predecessor_on(&tx, &self.current).await?;
            let token = revision.actual_v4_effect_revision_on(&tx).await?;
            ensure!(
                token.revision()
                    == self
                        .current
                        .record
                        .revision
                        .revision()
                        .checked_add(1)
                        .context("Gemma revision exhausted")?,
                "actual claim revision delta differs"
            );
            Ok::<_, anyhow::Error>((job, after, token))
        }
        .await;
        let (job, after, token) = match effect {
            Ok(effect) => {
                tx.commit().await?;
                effect
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        let next = self.publish(held, &after, token, "gemma_claim").await?;
        self.move_phase(next, false)?;
        Ok((job, after))
    }
    async fn finish(
        &mut self,
        config: &Config,
        job: &EmbeddingJob,
        claim: &RowPin,
        values: &[f32],
    ) -> Result<()> {
        {
            let mut phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic worker state poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::AwaitingWorkerFinalize(pin) if Arc::ptr_eq(pin,&self.current)),
                "actual claim no longer retained"
            );
            *phase = RuntimeOwnerPhase::InFlightWorker(self.current.clone());
        }
        let owner = self.owner.clone();
        let chat = owner.storage.checked.cursor_identity().chat;
        let held = self.checked()?;
        let personal = crate::db::personal_words::Activation::from_actual_v4(owner.clone()).await?;
        let revision = Arc::new(RevisionGate::open_actual_v4_owner(owner.clone()).await?);
        let expected = pgvector_literal_for_dimensions(values, CHAT_EMBEDDING_DIMENSIONS)?;
        let mut conn = owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let effect = async {
            owner.verify_predecessor_on(&tx, &self.current).await?;
            verify_terminal_prefix(&tx, &self.current.record).await?;
            let before = RowPin::read(&tx, chat).await?;
            ensure!(
                &before == claim
                    && parse_stamp(before.lease.as_deref().context("missing retained lease")?)?
                        .timestamp()
                        > owner.sample_time()?,
                "actual retained claim changed or expired"
            );
            ensure!(
                TursoArchiveRepository::finalize_actual_v4_gemma_on(
                    owner.clone(),
                    personal,
                    revision.clone(),
                    &tx,
                    config,
                    job,
                    values,
                    EMBEDDINGGEMMA2_MODEL_ID
                )
                .await?
                    == CasResult::Applied,
                "actual Gemma claim/source lost"
            );
            let after = RowPin::read(&tx, chat).await?;
            after.require_ready(&before, &expected)?;
            owner.verify_predecessor_on(&tx, &self.current).await?;
            let token = revision.actual_v4_effect_revision_on(&tx).await?;
            ensure!(
                token.revision()
                    == self
                        .current
                        .record
                        .revision
                        .revision()
                        .checked_add(1)
                        .context("Gemma revision exhausted")?,
                "actual finalize revision delta differs"
            );
            Ok::<_, anyhow::Error>((after, token))
        }
        .await;
        let (after, token) = match effect {
            Ok(effect) => {
                tx.commit().await?;
                effect
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        let next = self.publish(held, &after, token, "gemma_ready").await?;
        self.move_phase(next, true)?;
        self.finished = true;
        Ok(())
    }
    fn move_phase(&mut self, next: PublishedCurrent, ready: bool) -> Result<()> {
        let next = Arc::new(next);
        self.owner.read_current(&next, true)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic worker state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlightWorker(pin) if Arc::ptr_eq(pin,&self.current)),
            "actual worker phase changed after publication"
        );
        *phase = if ready {
            RuntimeOwnerPhase::Ready(next.clone())
        } else {
            RuntimeOwnerPhase::AwaitingWorkerFinalize(next.clone())
        };
        self.current = next;
        Ok(())
    }
    // Called only after this private held transaction conclusively committed.
    // Read back exact row, unchanged Telegram cursor/personal/terminal and
    // revision under same DB+locks before replacing the current control pin.
    async fn publish(
        &self,
        held: HeldRuntimeCurrent<'_, '_>,
        row: &RowPin,
        revision: RevisionToken,
        transition: &str,
    ) -> Result<PublishedCurrent> {
        let HeldRuntimeCurrent { owner, prior } = held;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual worker held storage differs"
        );
        self.owner.require_worker_transition()?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let ctx = &prior.record.context;
        storage.check_roots(ctx)?;
        let stage_path = &owner.reserved.reservation.staging_target;
        let after = PhysicalPin::inspect(stage_path)?;
        ensure!(
            after.root_identity_sha256 == prior.record.staging.root_identity_sha256
                && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
                && after != prior.record.staging,
            "actual worker physical transition differs"
        );
        let chat = owner.checked.cursor_identity().chat;
        let mut conn = owner.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let check = async {
            self.owner.verify_predecessor_on(&tx, &self.current).await?;
            verify_actual_mock_committed_revision_on(&tx, &revision).await?;
            ensure!(
                &RowPin::read(&tx, chat).await? == row,
                "actual committed worker readback differs"
            );
            verify_terminal_prefix(&tx, &self.current.record).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        match check {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.owner.require_worker_transition()?;
        let mut next = prior.record.clone();
        let count = next.worker.as_ref().map_or(1, |w| w.count + 1);
        let row_sha256 = row.sha()?;
        let chain_sha256 = chain(
            &prior.record,
            prior.expected.state_sha256,
            transition,
            &row_sha256,
            &revision,
        )?;
        next.worker = Some(WorkerPin {
            count,
            chain_sha256,
            transition: transition.into(),
            generation: row.generation,
            row_sha256,
        });
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.revision = revision;
        next.staging = after.clone();
        next.refreshed_index = index_refresh::stale(&prior.record.refreshed_index);
        next.published_at = self.owner.sample_time()?;
        let published_at = next.published_at;
        let index = next.index.clone();
        let context = ctx.clone();
        atomic_publish(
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
                    "actual committed worker physical pin changed"
                );
                Ok(())
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual worker clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )
    }
}

fn chain(
    prior: &RuntimeCheckpoint,
    control: &str,
    transition: &str,
    row: &str,
    revision: &RevisionToken,
) -> Result<String> {
    Ok(sha(&serde_json::to_vec(&(
        "anatase-actual-synthetic-worker-v1",
        control,
        prior.worker.as_ref().map(|w| &w.chain_sha256),
        transition,
        row,
        revision,
    ))?))
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let worker = next
        .worker
        .as_ref()
        .context("missing actual worker transition")?;
    let expected = match prior.worker.as_ref() {
        None => (1, "gemma_claim"),
        Some(w) if w.count == 1 && w.transition == "gemma_claim" => (2, "gemma_ready"),
        _ => anyhow::bail!("actual worker transition budget exhausted"),
    };
    ensure!(
        (worker.count, worker.transition.as_str()) == expected
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.phase == prior.phase
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.revision.revision()
                == prior
                    .revision
                    .revision()
                    .checked_add(1)
                    .context("worker revision exhausted")?
            && worker.chain_sha256
                == chain(
                    prior,
                    control,
                    &worker.transition,
                    &worker.row_sha256,
                    &next.revision
                )?,
        "actual worker checkpoint changed Telegram prefix or worker lineage"
    );
    Ok(())
}
pub(super) async fn verify_terminal_prefix(
    conn: &Connection,
    current: &RuntimeCheckpoint,
) -> Result<()> {
    let digests =
        actual_cursor::verify_v4_terminal_digests_on(conn, &current.context.cursor_identity()?)
            .await?;
    let first = TerminalPin {
        update_id: 990003,
        digest_sha256: hex32(&digests[0]),
    };
    let second = TerminalPin {
        update_id: 990017,
        digest_sha256: hex32(&digests[1]),
    };
    let chain = advance_terminal_chain(
        &advance_terminal_chain(&current.context.initial_terminal_chain()?, &first)?,
        &second,
    )?;
    ensure!(
        current.latest_terminal.as_ref() == Some(&second) && current.terminal_chain_sha256 == chain,
        "actual worker terminal prefix changed"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn synthetic_worker_pin_is_strictly_two_transitions_after_terminal_prefix() {
        let mut pin = WorkerPin {
            count: 1,
            chain_sha256: "a".repeat(64),
            transition: "gemma_claim".into(),
            generation: CLAIM_CLOCK,
            row_sha256: "b".repeat(64),
        };
        assert!(pin.validate(0).is_err());
        assert!(pin.validate(1).is_err());
        assert!(pin.validate(2).is_ok());
        pin.count = 2;
        assert!(pin.validate(2).is_err());
        pin.transition = "gemma_ready".into();
        assert!(pin.validate(2).is_ok());
        pin.generation += 1;
        assert!(pin.validate(2).is_err());
        pin.generation = CLAIM_CLOCK;
        pin.row_sha256 = "bad".into();
        assert!(pin.validate(2).is_err());
    }
}

/// Check the exact separately published ready Gemma row under the current
/// held owner before and after the membership-only mutation.
pub(super) async fn verify_ready_pin_on(
    conn: &Connection,
    current: &RuntimeCheckpoint,
) -> Result<()> {
    let worker = current
        .worker
        .as_ref()
        .context("missing actual Gemma checkpoint")?;
    ensure!(
        worker.count == 2
            && worker.transition == "gemma_ready"
            && RowPin::read(conn, current.context.binding.chat)
                .await?
                .sha()?
                == worker.row_sha256,
        "actual ready Gemma checkpoint changed"
    );
    Ok(())
}
