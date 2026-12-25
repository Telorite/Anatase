//! Private v4 current-owner checkpoint constituent.
//! No v3/mock adoption, owner initialization, restart permission, serving,
//! or transport. The future retained runtime owner must supply an independent
//! approved context, held rollout/control/staging locks and same Database.
//! A conclusive committed transaction proof is necessary but not sufficient
//! for request permission: only publish its exact current checkpoint here.
use super::*;
use crate::{
    db::native_import_origin::actual_cursor::{
        self, CommittedPlainText, CursorIdentity, ExpectedCursor, cursor_checkpoint_digest,
        require_independent_cursor_fields,
    },
    features::search_turso::{
        native_revision::RevisionToken,
        witness_contract::{Binding, GenesisSource},
        witness_control_read::{ProtectedRoot, read_control_locked, same_open_file},
    },
};
use serde::Serialize;
use std::io::Write;

const FORMAT: &str = "anatase-actual-plain-current-checkpoint-v4";
const LIMIT_BYTES: usize = 16_384;
#[path = "actual_runtime_gemma.rs"]
mod gemma_worker;
use gemma_worker::WorkerPin;
#[path = "actual_runtime_member.rs"]
mod membership_worker;
pub(crate) use membership_worker::ActualMembershipOperation;
use membership_worker::MemberPin;
#[path = "actual_runtime_index.rs"]
mod index_refresh;
use index_refresh::{RefreshedIndexPin, RetainedIndexArtifact};
#[path = "actual_runtime_profile.rs"]
mod profile_worker;
pub(crate) use profile_worker::ActualProfileOperation;
use profile_worker::ProfileRefreshPin;
#[path = "actual_runtime_poll_prune.rs"]
mod poll_prune;
use poll_prune::PollPrunePin;
#[path = "actual_runtime_health_archive.rs"]
mod health_archive;
pub(crate) use health_archive::ActualHealthArchiveRequest;
use health_archive::HealthArchivePin;
#[path = "actual_runtime_poll_answer.rs"]
mod poll_answer;
use poll_answer::PollAnswerMaintenancePin;
fn hex32(value: &[u8; 32]) -> String {
    value.iter().map(|b| format!("{b:02x}")).collect()
}
fn exact32(value: &str) -> Result<[u8; 32]> {
    ensure!(valid_sha(value), "invalid checkpoint digest");
    let mut result = [0u8; 32];
    for (i, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        result[i] = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
    }
    Ok(result)
}
fn inode_pin(identity: PrivateIdentity) -> String {
    hex32(&identity.checkpoint_fingerprint())
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RuntimeContext {
    binding: Binding,
    source: GenesisSource,
    generation: u64,
    initialization_nonce: String,
    runtime_nonce: String,
    runtime_intent_sha256: String,
    owner_receipt_sha256: String,
    source_binding_sha256: String,
    profile_digest_sha256: String,
    sequence_domain_sha256: String,
    index_receipt_sha256: String,
    initial_revision: RevisionToken,
    not_before: i64,
    expires_at: i64,
}
impl RuntimeContext {
    fn validate(&self) -> Result<()> {
        self.binding.validate()?;
        self.source.validate()?;
        // Exact full0 initial token independently pinned by the future
        // real runtime admission. Native source-schema SHA is distinct
        // from the PostgreSQL source catalogue digest; never infer it.
        ensure!(
            self.initial_revision.revision() == 0
                && self.initial_revision.matches_actual_full66_origin(
                    &self.binding.epoch,
                    &self.source.snapshot_id,
                    self.source.capture_seq,
                    &self.binding.schema_program_sha256
                ),
            "independent actual initial revision identity mismatch"
        );
        for digest in [
            &self.initialization_nonce,
            &self.runtime_nonce,
            &self.runtime_intent_sha256,
            &self.owner_receipt_sha256,
            &self.source_binding_sha256,
            &self.profile_digest_sha256,
            &self.sequence_domain_sha256,
            &self.index_receipt_sha256,
        ] {
            ensure!(
                valid_sha(digest),
                "invalid independent runtime context digest"
            );
        }
        ensure!(
            self.generation == 1
                && self.runtime_nonce != self.initialization_nonce
                && self.binding.freeze_id == self.source.stop_fence_sha256
                && self.not_before > 0
                && self.expires_at > self.not_before,
            "invalid independent runtime context"
        );
        Ok(())
    }
    fn cursor_identity(&self) -> Result<CursorIdentity> {
        Ok(CursorIdentity {
            bot: self.binding.bot,
            chat: self.binding.chat,
            generation: i64::try_from(self.generation)?,
            profile_digest: exact32(&self.profile_digest_sha256)?,
            source_binding_digest: exact32(&self.source_binding_sha256)?,
            domain: exact32(&self.sequence_domain_sha256)?,
            epoch: self.binding.epoch.clone(),
            freeze: exact32(&self.binding.freeze_id)?,
        })
    }
    fn initial_terminal_chain(&self) -> Result<String> {
        Ok(sha(&serde_json::to_vec(&(
            "anatase-current-terminal-chain-v1",
            self,
        ))?))
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPin {
    checkpoint_sha256: String,
    next_offset: i64,
    serial: i64,
    observed_at: Option<i64>,
}
impl CursorPin {
    fn validate(&self, context: &RuntimeContext, now: i64) -> Result<()> {
        ensure!(
            hex32(&cursor_checkpoint_digest(
                &context.cursor_identity()?,
                self.next_offset,
                self.serial,
                self.observed_at
            )?) == self.checkpoint_sha256,
            "runtime checkpoint cursor digest mismatch"
        );
        let identity = context.cursor_identity()?;
        require_independent_cursor_fields(
            &ExpectedCursor {
                identity: &identity,
                checkpoint_sha256: exact32(&self.checkpoint_sha256)?,
                not_before: context.not_before,
                expires_at: context.expires_at,
            },
            self.next_offset,
            self.serial,
            self.observed_at,
            now,
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PhysicalPin {
    root_identity_sha256: String,
    main_identity_sha256: String,
    wal_identity_sha256: Option<String>,
    main: anatase_turso_migration::turso::post_floor::FilePin,
    wal: Option<anatase_turso_migration::turso::post_floor::FilePin>,
}
impl PhysicalPin {
    fn from_closed(identity: &TargetIdentity, files: &ClosedFiles) -> Self {
        Self {
            root_identity_sha256: inode_pin(identity.root),
            main_identity_sha256: inode_pin(identity.main),
            wal_identity_sha256: identity.wal.map(inode_pin),
            main: files.main.clone(),
            wal: files.wal.clone(),
        }
    }
    fn inspect(path: &Path) -> Result<Self> {
        let (identity, files) = pin_closed(path)?;
        Ok(Self::from_closed(&identity, &files))
    }
    fn validate(&self) -> Result<()> {
        ensure!(
            valid_sha(&self.root_identity_sha256)
                && valid_sha(&self.main_identity_sha256)
                && self.root_identity_sha256 != self.main_identity_sha256
                && self.main.bytes > 0
                && valid_sha(&self.main.sha256)
                && self.wal_identity_sha256.is_some() == self.wal.is_some(),
            "runtime physical pin invalid"
        );
        if let (Some(identity), Some(wal)) = (&self.wal_identity_sha256, &self.wal) {
            ensure!(
                valid_sha(identity)
                    && identity != &self.root_identity_sha256
                    && identity != &self.main_identity_sha256
                    && valid_sha(&wal.sha256),
                "runtime WAL pin invalid"
            );
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TerminalPin {
    update_id: u32,
    digest_sha256: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeCheckpoint {
    version: u8,
    format: String,
    phase: String,
    context: RuntimeContext,
    previous_control_sha256: String,
    previous_control_identity_sha256: String,
    cursor: CursorPin,
    previous_cursor_sha256: Option<String>,
    personal_epoch: i64,
    revision: RevisionToken,
    terminal_count: i64,
    terminal_chain_sha256: String,
    latest_terminal: Option<TerminalPin>,
    staging: PhysicalPin,
    index: PhysicalPin,
    index_status: String,
    published_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker: Option<WorkerPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    membership: Option<MemberPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refreshed_index: Option<RefreshedIndexPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile_refresh: Option<ProfileRefreshPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    poll_prune: Option<PollPrunePin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    health_archive: Option<HealthArchivePin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    poll_answer: Option<PollAnswerMaintenancePin>,
}
impl RuntimeCheckpoint {
    fn validate(&self, expected: &RuntimeContext, now: i64) -> Result<()> {
        expected.validate()?;
        ensure!(
            self.version == 4
                && self.format == FORMAT
                && self.context == *expected
                && valid_sha(&self.previous_control_sha256)
                && valid_sha(&self.previous_control_identity_sha256)
                && !(self.health_archive.is_some() && self.poll_answer.is_some())
                && self.terminal_count == self.cursor.serial
                && self
                    .terminal_count
                    .checked_add(i64::from(self.health_archive.is_some()))
                    == Some(self.personal_epoch)
                && valid_sha(&self.terminal_chain_sha256)
                && expected.not_before <= self.published_at
                && self.published_at <= now
                && now < expected.expires_at
                && self
                    .cursor
                    .observed_at
                    .is_none_or(|t| t <= self.published_at)
                && self.index_status == "stale_not_ready"
                && self
                    .revision
                    .preserves_exact_epoch(&expected.initial_revision),
            "runtime checkpoint context or state rejected"
        );
        self.cursor.validate(expected, now)?;
        if let Some(worker) = &self.worker {
            worker.validate(self.cursor.serial)?;
        }
        if let Some(member) = &self.membership {
            member.validate(self)?;
        }
        if let Some(index) = &self.refreshed_index {
            index.validate(self)?;
        }
        if let Some(profile) = &self.profile_refresh {
            profile.validate(self)?;
        }
        if let Some(prune) = &self.poll_prune {
            prune.validate(self)?;
        }
        if let Some(health) = &self.health_archive {
            health.validate(self)?;
        }
        if let Some(answer) = &self.poll_answer {
            answer.validate(self)?;
        }
        self.staging.validate()?;
        self.index.validate()?;
        ensure!(
            self.staging.root_identity_sha256 != self.index.root_identity_sha256
                && self.staging.main_identity_sha256 != self.index.main_identity_sha256,
            "stage/index identity alias"
        );
        match (&self.latest_terminal, &self.previous_cursor_sha256) {
            (None, None) => ensure!(
                self.phase == "initialized_not_serving"
                    && self.cursor.serial == 0
                    && self.revision == expected.initial_revision
                    && self.terminal_chain_sha256 == expected.initial_terminal_chain()?,
                "invalid independent runtime genesis checkpoint"
            ),
            (Some(last), Some(previous)) => ensure!(
                self.phase == "committed_not_serving"
                    && self.cursor.serial > 0
                    && valid_sha(previous)
                    && *previous != self.cursor.checkpoint_sha256
                    && valid_sha(&last.digest_sha256)
                    && i64::from(last.update_id) + 1 == self.cursor.next_offset
                    && self.revision.revision() > 0,
                "invalid current committed checkpoint"
            ),
            _ => anyhow::bail!("runtime checkpoint phase/prefix mismatch"),
        }
        Ok(())
    }
    fn decode(raw: &[u8], pin: &str, context: &RuntimeContext, now: i64) -> Result<Self> {
        ensure!(
            !raw.is_empty() && raw.len() <= LIMIT_BYTES,
            "runtime checkpoint size invalid"
        );
        let value: Self = decode_pinned(raw, pin)?;
        value.validate(context, now)?;
        ensure!(
            serde_json::to_vec(&value)? == raw,
            "noncanonical current checkpoint bytes"
        );
        Ok(value)
    }
}

/// Canonical first-native v4 postimage, built only from the actual checked
/// initialization plus independently approved synthetic genesis intent.
/// It is not a persisted-state decoder or an owner capability.
pub(super) struct ProposedRuntimeGenesis {
    record: RuntimeCheckpoint,
}
impl ProposedRuntimeGenesis {
    pub(super) fn bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self.record)?)
    }
}
pub(super) fn propose_genesis(
    approval: &owner_genesis::runtime_verify::mock_admission::ApprovedGenesisIntent,
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    checked: &owner_genesis::runtime_verify::VerifiedRuntimeOwnerContext,
    index_receipt_sha256: &str,
    published_at: i64,
) -> Result<ProposedRuntimeGenesis> {
    let (nonce, intent, source_binding, profile, domain, not_before, expires_at, revision) =
        approval.context_parts();
    let context = RuntimeContext {
        binding: prior.binding.clone(),
        source: prior.source.clone(),
        generation: prior.generation,
        initialization_nonce: prior.nonce.clone(),
        runtime_nonce: nonce.to_owned(),
        runtime_intent_sha256: intent.to_owned(),
        owner_receipt_sha256: checked.owner_receipt_sha256().to_owned(),
        source_binding_sha256: source_binding.to_owned(),
        profile_digest_sha256: profile.to_owned(),
        sequence_domain_sha256: domain.to_owned(),
        index_receipt_sha256: index_receipt_sha256.to_owned(),
        initial_revision: revision.clone(),
        not_before,
        expires_at,
    };
    context.validate()?;
    let cursor = cursor_checkpoint_digest(&context.cursor_identity()?, 0, 0, None)?;
    ensure!(
        &context.cursor_identity()? == checked.cursor_identity()
            && &cursor == checked.cursor_sha256()
            && hex32(&cursor) == approval.expected_cursor_sha256()
            && revision == checked.initial_revision()
            && context.source_binding_sha256 == req.source_binding_sha256
            && expires_at <= prior.expires_at
            && not_before <= published_at
            && published_at < expires_at,
        "independent synthetic genesis context differs"
    );
    let (stage_id, stage_files) = checked.stage_pin();
    let (index_id, index_files) = checked.index_pin();
    let record = RuntimeCheckpoint {
        version: 4,
        format: FORMAT.into(),
        phase: "initialized_not_serving".into(),
        previous_control_sha256: req.consumed_state_sha256.clone(),
        previous_control_identity_sha256: inode_pin(req.consumed_state_identity),
        cursor: CursorPin {
            checkpoint_sha256: hex32(&cursor),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        },
        previous_cursor_sha256: None,
        personal_epoch: 0,
        revision: revision.clone(),
        terminal_count: 0,
        terminal_chain_sha256: context.initial_terminal_chain()?,
        latest_terminal: None,
        staging: PhysicalPin::from_closed(stage_id, stage_files),
        index: PhysicalPin::from_closed(index_id, index_files),
        index_status: "stale_not_ready".into(),
        published_at,
        worker: None,
        membership: None,
        refreshed_index: None,
        profile_refresh: None,
        poll_prune: None,
        health_archive: None,
        poll_answer: None,
        context,
    };
    record.validate(&record.context, published_at)?;
    Ok(ProposedRuntimeGenesis { record })
}

/// Only conclusive in-process genesis/publication can make Ready.
enum RuntimeOwnerPhase {
    Ready(std::sync::Arc<PublishedCurrent>),
    AwaitingObservation(std::sync::Arc<PublishedCurrent>),
    InFlight(std::sync::Arc<PublishedCurrent>),
    InFlightWorker(std::sync::Arc<PublishedCurrent>),
    InFlightMembership(ActualMembershipOperation, std::sync::Arc<PublishedCurrent>),
    AwaitingMemberObservation(std::sync::Arc<PublishedCurrent>),
    AwaitingMemberSnapshot(std::sync::Arc<PublishedCurrent>),
    InFlightProfile(ActualProfileOperation, std::sync::Arc<PublishedCurrent>),
    // Expiry-only mutation never participates in generic revision writer
    // phase_snapshot(true) or observed/member/profile admission.
    InFlightPollPrune(std::sync::Arc<PublishedCurrent>),
    AwaitingHealthArchive(std::sync::Arc<PublishedCurrent>),
    InFlightHealthArchive(std::sync::Arc<PublishedCurrent>),
    InFlightAnswerPrune(std::sync::Arc<PublishedCurrent>),
    InFlightAnswerReplay(std::sync::Arc<PublishedCurrent>),
    AwaitingProfileFetch(std::sync::Arc<PublishedCurrent>),
    AwaitingWorkerFinalize(std::sync::Arc<PublishedCurrent>),
    // A real held effect and checkpoint committed; the one observed
    // update must still visit the actual bound message handler exactly
    // once before another request can be prepared.
    AwaitingDispatch(std::sync::Arc<PublishedCurrent>),
    // A read-only typed local snapshot owns the same current pin and DB;
    // no observation request or dispatch can overlap its closure.
    ReadingLocal(std::sync::Arc<PublishedCurrent>),
    ReadingIndex(std::sync::Arc<PublishedCurrent>),
    Poisoned,
}
/// Non-serving synthetic v4 owner. Exact storage and locks survive effects;
/// no cold reopen/adoption or ordinary application selector.
pub(crate) struct InitializedRuntimeOwner {
    storage: RetainedOwnerStorage,
    preparation:
        crate::db::native_import_origin::actual_initial_fragments::InitialPreparationBinding,
    phase: std::sync::Mutex<RuntimeOwnerPhase>,
    expires_at: i64,
    last_time: std::sync::atomic::AtomicI64,
    refreshed_artifacts: std::sync::Mutex<Vec<std::sync::Arc<RetainedIndexArtifact>>>,
}
impl InitializedRuntimeOwner {
    pub(crate) fn db(&self) -> &turso::Database {
        &self.storage.db
    }
    fn expected<'a>(&'a self, published: &'a PublishedCurrent) -> ExpectedReservedControl<'a> {
        let context = &published.record.context;
        ExpectedReservedControl {
            root_identity: self.storage.prior.control.identity,
            lock_identity: self.storage.prior.control_lock_identity,
            state_identity: published.identity,
            state_sha256: &published.sha256,
            state_bytes: published.bytes.len() as u64,
            binding: &context.binding,
            generation: context.generation,
            nonce: &context.runtime_nonce,
            intent_sha256: &context.runtime_intent_sha256,
            predecessor_sha256: &published.record.previous_control_sha256,
            not_before: context.not_before,
            expires_at: context.expires_at,
        }
    }
    fn sample_time(&self) -> Result<i64> {
        use std::sync::atomic::Ordering;
        let now = time_now()?;
        let previous = self.last_time.fetch_max(now, Ordering::AcqRel);
        ensure!(
            now >= previous && now < self.expires_at,
            "synthetic current expired or clock moved backwards"
        );
        Ok(now)
    }
    fn phase_snapshot(&self, inflight: bool) -> Result<std::sync::Arc<PublishedCurrent>> {
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
        match &*phase {
            RuntimeOwnerPhase::Ready(pin) if !inflight => Ok(pin.clone()),
            RuntimeOwnerPhase::InFlight(pin)
            | RuntimeOwnerPhase::InFlightWorker(pin)
            | RuntimeOwnerPhase::InFlightMembership(_, pin)
            | RuntimeOwnerPhase::InFlightProfile(_, pin)
            | RuntimeOwnerPhase::InFlightHealthArchive(pin)
                if inflight =>
            {
                Ok(pin.clone())
            }
            _ => anyhow::bail!("synthetic owner phase refused"),
        }
    }
    fn poison(&self) {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *phase = RuntimeOwnerPhase::Poisoned;
    }
    fn require_same_phase(
        &self,
        published: &std::sync::Arc<PublishedCurrent>,
        inflight: bool,
    ) -> Result<()> {
        ensure!(
            std::sync::Arc::ptr_eq(&self.phase_snapshot(inflight)?, published),
            "synthetic owner current snapshot changed"
        );
        Ok(())
    }
    fn check_awaiting(&self, published: &std::sync::Arc<PublishedCurrent>) -> Result<()> {
        let require_phase = || -> Result<()> {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::AwaitingObservation(pin) if std::sync::Arc::ptr_eq(pin,published)),
                "synthetic observation request no longer current"
            );
            Ok(())
        };
        require_phase()?;
        let readback = self.read_current(published, true);
        // An actual exact-current failure invalidates this outstanding
        // request permanently, even if bytes are restored before a retry.
        // Descriptor refusal and inactive-phase comparison remain distinct.
        if readback.is_err() {
            self.poison();
        }
        readback?;
        require_phase()
    }
    fn retained_source(&self) -> Result<crate::db::ActualFull66RevisionSource> {
        self.storage
            .reserved
            .initial_fragments
            .actual_initialized_source(
                &self.storage.reserved.evidence,
                &self.preparation,
                self.storage.checked.owner_receipt_sha256(),
                self.storage.checked.verified_discovery(),
            )
    }
    pub(crate) fn revision_source(&self) -> Result<crate::db::ActualFull66RevisionSource> {
        self.revalidate_inflight()?;
        self.retained_source()
    }
    pub(crate) fn expected_revision(&self) -> Result<RevisionToken> {
        self.revalidate_inflight()?;
        Ok(self.phase_snapshot(true)?.record.revision.clone())
    }
    pub(in crate::db::native_import_origin) fn index_receipt_sha256(&self) -> &str {
        &self.storage.index_receipt_sha256
    }
    pub(in crate::db::native_import_origin) fn require_retained_index(
        &self,
        path: &Path,
    ) -> Result<()> {
        self.revalidate_inflight()?;
        ensure!(
            path == self.storage.checked.index_path(),
            "synthetic retained index path changed"
        );
        Ok(())
    }
    fn expected_cursor<'a>(
        &'a self,
        published: &'a PublishedCurrent,
    ) -> Result<ExpectedCursor<'a>> {
        Ok(ExpectedCursor {
            identity: self.storage.checked.cursor_identity(),
            checkpoint_sha256: exact32(&published.record.cursor.checkpoint_sha256)?,
            not_before: published.record.context.not_before,
            expires_at: published.record.context.expires_at,
        })
    }
    fn check_physical(&self, published: &PublishedCurrent, include_stage: bool) -> Result<()> {
        let storage = HeldRuntimeCheckpointStorage::from_owner(&self.storage);
        storage.check_index_membership()?;
        index_refresh::check_retained_indexes(self, published)?;
        ensure!(
            (!include_stage
                || PhysicalPin::inspect(&self.storage.reserved.reservation.staging_target)?
                    == published.record.staging)
                && PhysicalPin::inspect(storage.index_path())? == published.record.index,
            "synthetic current physical pin changed"
        );
        Ok(())
    }
    fn read_current<'a>(
        &'a self,
        published: &'a PublishedCurrent,
        include_stage: bool,
    ) -> Result<HeldRuntimeCurrent<'a, 'a>> {
        owner_genesis::runtime_verify::mock_admission::require_mock_network_none()?;
        let now = self.sample_time()?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(&self.storage);
        self.check_physical(published, include_stage)?;
        let current =
            storage.read_current(self.expected(published), &published.record.context, now)?;
        self.check_physical(published, include_stage)?;
        ensure!(
            read_control_locked(
                storage.control_lock(),
                storage.control_root(),
                &storage.control_root().join("checkpoint.json"),
                &current.prior.expected,
                storage.protected(),
                None
            )? == current.prior.raw,
            "synthetic current control changed after physical comparison"
        );
        current
            .prior
            .record
            .validate(&published.record.context, self.sample_time()?)?;
        Ok(current)
    }
    fn check_ready(&self, published: &std::sync::Arc<PublishedCurrent>) -> Result<()> {
        self.require_same_phase(published, false)?;
        let result = self.read_current(published, true);
        if result.is_err() {
            self.poison();
        }
        result?;
        self.require_same_phase(published, false)
    }
    /// In-flight checks only compare old conclusive control, immutable
    /// source/root/locks and exact offline index. Own stage bytes must be
    /// qualified by typed effect and atomic publisher, not the old pin.
    pub(crate) fn revalidate_inflight(&self) -> Result<()> {
        let published = self.phase_snapshot(true)?;
        let result = self.read_current(&published, false);
        if result.is_err() {
            self.poison();
        }
        result?;
        self.require_same_phase(&published, true)
    }
    /// Mutation authority for the incoming observed receipt only. Shared
    /// read/revision verification accepts worker phases; observed archive
    /// and receipt mutations must not use that broader predicate.
    pub(crate) fn require_observed_transition(&self) -> Result<()> {
        let published = {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            let RuntimeOwnerPhase::InFlight(pin) = &*phase else {
                anyhow::bail!("actual observed transition is not held")
            };
            pin.clone()
        };
        let result = self.read_current(&published, false);
        if result.is_err() {
            self.poison();
        }
        result?;
        let phase = self
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::InFlight(pin) if std::sync::Arc::ptr_eq(pin,&published)),
            "actual observed transition changed"
        );
        Ok(())
    }
    async fn verify_predecessor_on(
        &self,
        conn: &turso::Connection,
        published: &PublishedCurrent,
    ) -> Result<()> {
        let source = self.retained_source()?;
        actual_cursor::verify_immutable_and_current_owner_on(
            conn,
            &source.owner,
            &self.expected_cursor(published)?,
            self.sample_time()?,
        )
        .await?;
        ensure!(
            crate::db::personal_words::require_actual_shared_personal_epoch(
                conn,
                source.scope_chat(),
                source.personal_context().2
            )
            .await?
                == published.record.personal_epoch,
            "synthetic retained predecessor personal epoch changed"
        );
        Ok(())
    }
    /// Reducer pre-mutation verification; post-effect uses explicit strict
    /// revision/epoch closure without resetting predecessor personal state.
    pub(crate) async fn verify_expected_owner_on(&self, conn: &turso::Connection) -> Result<()> {
        self.revalidate_inflight()?;
        let published = self.phase_snapshot(true)?;
        self.verify_predecessor_on(conn, &published).await?;
        self.require_same_phase(&published, true)
    }
    /// Pool-free non-serving AppState binding from this exact idle owner.
    /// No provider, ordinary worker or public route is enabled by it.
    pub(crate) fn verify_state_binding(
        &self,
        config: &crate::config::Config,
    ) -> Result<(i64, i64)> {
        let published = self.phase_snapshot(false)?;
        self.check_ready(&published)?;
        require_retained_plain_text_archive_config(&self.storage, config)?;
        let identity = self.storage.checked.cursor_identity();
        ensure!(
            !config.ask_enabled
                && !config.voice.enabled
                && !config.voice.auto_transcribe
                && !config.voice.asr_shadow_enabled
                && !config.community.ask.gateway.private_messages_enabled
                && !config.community.first_comment.enabled
                && config.chat_allows(identity.chat, |chat| chat.ingest
                    && !chat.moderation
                    && !chat.manual_moderation
                    && !chat.voice
                    && !chat.ask
                    && !chat.review_destination)
                && config.chat_retrieval_embedding_url == "http://127.0.0.1:0"
                && config.rag_embedding_url == "http://127.0.0.1:0",
            "actual synthetic state requires sealed archive-only local profile"
        );
        self.check_ready(&published)?;
        Ok((identity.bot, identity.chat))
    }
    pub(crate) fn require_plain_text_archive_config(
        &self,
        config: &crate::config::Config,
    ) -> Result<(i64, i64, i64, i64, i64, i64)> {
        self.revalidate_inflight()?;
        require_retained_plain_text_archive_config(&self.storage, config)
    }
    #[cfg(test)]
    pub(super) fn test_require_initial(&self) -> Result<String> {
        let published = self.phase_snapshot(false)?;
        self.check_ready(&published)?;
        ensure!(
            published.record.phase == "initialized_not_serving"
                && published.record.cursor.next_offset == 0
                && published.record.cursor.serial == 0
                && published.record.revision.revision() == 0
                && published.record.terminal_count == 0,
            "synthetic v4 test expected initialized current"
        );
        Ok(published.sha256.clone())
    }
    #[cfg(test)]
    pub(super) async fn test_awaiting_poison_after_restored_sidecar(
        self: &std::sync::Arc<Self>,
    ) -> Result<()> {
        use std::os::unix::fs::OpenOptionsExt;
        // Exact fresh authored synthetic owner only. No DB mutation: an
        // otherwise forbidden empty sidecar causes the real closed-file
        // comparator to refuse, then is removed before checking restoration.
        let prior = self.phase_snapshot(false)?;
        let request = self.prepare_synthetic_observation().await?;
        let descriptor = teloxide::update_listeners::DurablePollRequest {
            offset: request.expected_offset(),
            final_ack: false,
            timeout: Some(0),
        };
        let wrong = teloxide::update_listeners::DurablePollRequest {
            final_ack: true,
            ..descriptor
        };
        assert!(request.revalidate_for_request(wrong).is_err());
        request.revalidate_for_request(descriptor)?; // wrong descriptor does not poison
        let mut sidecar = self
            .storage
            .reserved
            .reservation
            .staging_target
            .as_os_str()
            .to_os_string();
        sidecar.push("-journal");
        let sidecar = PathBuf::from(sidecar);
        let file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&sidecar)?;
        drop(file);
        let refused = request.revalidate_for_request(descriptor);
        fs::remove_file(&sidecar)?;
        ensure!(
            refused.is_err(),
            "synthetic drifted closed-file comparison unexpectedly passed"
        );
        self.check_physical(&prior, true)?; // exact original stage/index pins restored
        {
            let phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::Poisoned),
                "synthetic exact-current failure did not poison awaiting request"
            );
        }
        ensure!(
            request.revalidate_for_request(descriptor).is_err()
                && self.prepare_synthetic_observation().await.is_err(),
            "synthetic restored bytes revived a poisoned request"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn test_current_summary(&self) -> Result<serde_json::Value> {
        let current = self.phase_snapshot(false)?;
        self.check_ready(&current)?;
        Ok(serde_json::json!({
            "sha":current.sha256, "previous_sha":current.record.previous_control_sha256,
            "serial":current.record.cursor.serial,"offset":current.record.cursor.next_offset,
            "revision":current.record.revision.revision(),"personal":current.record.personal_epoch,
            "terminal_count":current.record.terminal_count,"terminal":current.record.latest_terminal,
            "chain":current.record.terminal_chain_sha256,
            "stage":current.record.staging,"index":current.record.index,"worker":current.record.worker,"membership":current.record.membership,"refreshed_index":current.record.refreshed_index,"profile_refresh":current.record.profile_refresh,"poll_prune":current.record.poll_prune,"health_archive":current.record.health_archive,"poll_answer":current.record.poll_answer
        }))
    }
    /// Test-only exact incoming archive clock evidence, using the same
    /// exclusive typed current read and never exporting a connection.
    #[cfg(test)]
    pub(super) async fn test_verify_incoming_creation(
        self: &std::sync::Arc<Self>,
        message_id: i32,
        before: chrono::DateTime<chrono::Utc>,
        after: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        ensure!(
            matches!(message_id, 900001 | 900002) && before <= after,
            "invalid authored incoming creation bracket"
        );
        match self
            .begin_actual_local_read()?
            .collect_query(LocalReadQuery::FixtureIncomingCreation {
                message_id,
                before,
                after,
            })
            .await??
        {
            LocalReadResult::FixtureIncomingCreation => Ok(()),
            _ => anyhow::bail!("unexpected authored creation read result"),
        }
    }
    #[cfg(test)]
    pub(super) async fn test_verify_two_effects(&self) -> Result<()> {
        let current = self.phase_snapshot(false)?;
        self.check_ready(&current)?;
        ensure!(
            current.record.cursor.serial == 2,
            "synthetic two effects not committed"
        );
        let mut conn = self.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        let checked = async {
            self.verify_predecessor_on(&tx, &current).await?;
            crate::features::search_turso::native_revision::verify_actual_mock_committed_revision_on(&tx, &current.record.revision).await?;
            actual_cursor::verify_v4_test_effects_on(&tx, self.storage.checked.cursor_identity()).await
        }.await;
        match checked {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                self.poison();
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.check_ready(&current)
    }

    #[cfg(test)]
    pub(super) fn test_abandoned_health_read_poison(self: &std::sync::Arc<Self>) -> Result<()> {
        let published = self.phase_snapshot(false)?;
        let read = self.begin_actual_health_read()?;
        // Simulates dropping the real read capability before closure, not
        // a fake SQL result. A canceled in-progress future uses same Drop.
        drop(read);
        self.check_physical(&published, true)?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(&self.storage);
        ensure!(
            read_control_locked(
                storage.control_lock(),
                storage.control_root(),
                &storage.control_root().join("checkpoint.json"),
                &self.expected(&published),
                storage.protected(),
                None
            )? == published.bytes,
            "abandoned synthetic health read changed control"
        );
        ensure!(
            matches!(
                &*self
                    .phase
                    .lock()
                    .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?,
                RuntimeOwnerPhase::Poisoned
            ),
            "abandoned synthetic health read did not poison"
        );
        ensure!(
            self.begin_actual_health_read().is_err(),
            "abandoned health read reopened"
        );
        Ok(())
    }

    /// One actual typed local health read. Claim the idle current before
    /// spawning/awaiting any SQL so polling cannot race this snapshot.
    /// No generic query, raw DB or public health route is returned.
    pub(crate) fn begin_actual_health_read(
        self: &std::sync::Arc<Self>,
    ) -> Result<ActualHealthRead> {
        self.begin_actual_local_read()
    }

    /// The report reader uses the very same exclusive closure as health.
    /// No generic query, caller-provided connection or unbound scope.
    pub(crate) async fn actual_top_word_rows(
        self: &std::sync::Arc<Self>,
        config: &crate::config::Config,
        chat: i64,
        word: &str,
    ) -> Result<Vec<crate::features::stats::repo::TopWordUserRow>> {
        match self
            .begin_actual_stats_read(config, chat)?
            .collect_query(LocalReadQuery::TopWord(word))
            .await??
        {
            LocalReadResult::TopWord(rows) => Ok(rows),
            _ => anyhow::bail!("unexpected actual local topword result"),
        }
    }

    pub(crate) async fn actual_top_message_rows(
        self: &std::sync::Arc<Self>,
        config: &crate::config::Config,
        chat: i64,
        lookback: Option<crate::features::stats::types::RankingLookback>,
    ) -> Result<Vec<crate::features::stats::repo::TopMessage>> {
        match self
            .begin_actual_stats_read(config, chat)?
            .collect_query(LocalReadQuery::TopMessages(lookback))
            .await??
        {
            LocalReadResult::TopMessages(rows) => Ok(rows),
            _ => anyhow::bail!("unexpected actual local topmsg result"),
        }
    }

    pub(crate) async fn actual_me_report(
        self: &std::sync::Arc<Self>,
        config: &crate::config::Config,
        chat: i64,
        actor: i64,
    ) -> Result<Option<crate::features::stats::types::UserStatsReportData>> {
        ensure!(
            actor > 0
                && !config.community.first_comment.enabled
                && config.chat_allows(chat, |c| !c.moderation && !c.manual_moderation),
            "actual local personal report domain denied"
        );
        match self
            .begin_actual_stats_read(config, chat)?
            .collect_query(LocalReadQuery::Me(actor))
            .await??
        {
            LocalReadResult::Me(report) => Ok(report),
            _ => anyhow::bail!("unexpected actual local personal result"),
        }
    }

    fn begin_actual_stats_read(
        self: &std::sync::Arc<Self>,
        config: &crate::config::Config,
        chat: i64,
    ) -> Result<ActualHealthRead> {
        ensure!(
            config.chat_allows(chat, |c| c.ingest
                && c.stats
                && !c.ephemeral_command_replies),
            "actual local stats configuration denied"
        );
        let (_, bound_chat) = self.verify_state_binding(config)?;
        ensure!(chat == bound_chat, "actual local stats scope differs");
        self.begin_actual_local_read()
    }

    fn begin_actual_local_read(self: &std::sync::Arc<Self>) -> Result<ActualHealthRead> {
        let published = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual local read requires idle retained owner")
            };
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::ReadingLocal(pin.clone());
            pin
        };
        Ok(ActualHealthRead {
            owner: self.clone(),
            published,
            active: true,
        })
    }

    /// Retain the already-published current before one synthetic request.
    /// Caller separately controls loopback transport; not permission.
    pub(in crate::db::native_import_origin) async fn prepare_synthetic_observation(
        self: &std::sync::Arc<Self>,
    ) -> Result<RetainedSyntheticRequest> {
        let published = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("synthetic request already outstanding or owner poisoned")
            };
            ensure!(
                (0..2).contains(&pin.record.cursor.serial),
                "synthetic two-effect request budget exhausted"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::AwaitingObservation(pin.clone());
            pin
        };
        let request = RetainedSyntheticRequest {
            owner: self.clone(),
            predecessor: published,
            active: true,
        };
        self.check_awaiting(&request.predecessor)?;
        let mut conn = self.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        let readback = async {
            self.verify_predecessor_on(&tx, &request.predecessor).await?;
            crate::features::search_turso::native_revision::verify_actual_mock_committed_revision_on(&tx, &request.predecessor.record.revision).await?;
            Ok::<_, anyhow::Error>(())
        }.await;
        match readback {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        self.check_awaiting(&request.predecessor)?;
        Ok(request)
    }
    pub(in crate::db::native_import_origin) fn begin_synthetic_effect(
        self: &std::sync::Arc<Self>,
        mut request: RetainedSyntheticRequest,
        observed: &teloxide::update_listeners::DurablePollObservation,
    ) -> Result<SyntheticEffectGuard> {
        ensure!(
            std::sync::Arc::ptr_eq(self, &request.owner)
                && request.matches_descriptor(observed.request())
                && observed.ordinal() == 0
                && observed.ordered_update_ids().len() == 1,
            "synthetic retained request/observation mismatch"
        );
        request.revalidate_for_request(observed.request())?;
        let predecessor = request.predecessor.clone();
        {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::AwaitingObservation(pin) if std::sync::Arc::ptr_eq(pin,&predecessor)),
                "synthetic retained request is no longer current"
            );
            *phase = RuntimeOwnerPhase::InFlight(predecessor.clone());
        }
        request.active = false;
        let guard = SyntheticEffectGuard {
            owner: self.clone(),
            predecessor,
            finishing: std::sync::atomic::AtomicBool::new(false),
            finished: std::sync::atomic::AtomicBool::new(false),
        };
        guard.current_before_write()?;
        Ok(guard)
    }
}

// Closed private set of actual read operations. No arbitrary SQL callback
// or raw connection is exposed to AppState or even to another owner caller.
enum LocalReadQuery<'a> {
    Health,
    TopWord(&'a str),
    TopMessages(Option<crate::features::stats::types::RankingLookback>),
    Me(i64),
    #[cfg(test)]
    FixtureIncomingCreation {
        message_id: i32,
        before: chrono::DateTime<chrono::Utc>,
        after: chrono::DateTime<chrono::Utc>,
    },
}
enum LocalReadResult {
    Health(crate::features::health::NativeHealthCounts),
    TopWord(Vec<crate::features::stats::repo::TopWordUserRow>),
    TopMessages(Vec<crate::features::stats::repo::TopMessage>),
    Me(Option<crate::features::stats::types::UserStatsReportData>),
    #[cfg(test)]
    FixtureIncomingCreation,
}

/// Exclusive typed scoped local observation. No writable handle, query
/// text or unrelated connection is exposed. Cancellation or an uncertain
/// read transaction closure poisons the owner rather than overlapping work.
pub(crate) struct ActualHealthRead {
    owner: std::sync::Arc<InitializedRuntimeOwner>,
    published: std::sync::Arc<PublishedCurrent>,
    active: bool,
}
impl Drop for ActualHealthRead {
    fn drop(&mut self) {
        if self.active {
            self.owner.poison();
        }
    }
}
impl ActualHealthRead {
    fn require_phase(&self) -> Result<()> {
        let phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::ReadingLocal(pin) if std::sync::Arc::ptr_eq(pin,&self.published)),
            "actual local read no longer current"
        );
        Ok(())
    }
    fn check_current(&self) -> Result<()> {
        self.require_phase()?;
        self.owner.read_current(&self.published, true)?;
        self.require_phase()
    }
    async fn verify_snapshot_on(&self, conn: &turso::Connection) -> Result<()> {
        self.require_phase()?;
        self.owner
            .verify_predecessor_on(conn, &self.published)
            .await?;
        crate::features::search_turso::native_revision::verify_actual_mock_committed_revision_on(
            conn,
            &self.published.record.revision,
        )
        .await?;
        self.require_phase()
    }
    /// Outer Err is an unavailable/unconfirmed current owner; a nested
    /// metric Err can escape only after conclusive rollback and a second
    /// exact typed owner readback on the SAME retained DB. No mutation.
    pub(crate) async fn collect(
        self,
    ) -> Result<Result<crate::features::health::NativeHealthCounts>> {
        Ok(match self.collect_query(LocalReadQuery::Health).await? {
            Ok(LocalReadResult::Health(counts)) => Ok(counts),
            Ok(_) => anyhow::bail!("unexpected actual local health result"),
            Err(error) => Err(error),
        })
    }

    async fn collect_query(mut self, query: LocalReadQuery<'_>) -> Result<Result<LocalReadResult>> {
        self.check_current()?;
        let identity = self.owner.storage.checked.cursor_identity();
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        if let Err(error) = self.verify_snapshot_on(&tx).await {
            tx.rollback().await?;
            return Err(error);
        }
        let counts=match query {
            LocalReadQuery::Health => crate::features::health::native_health_counts(&tx,identity.chat,identity.bot).await.map(LocalReadResult::Health),
            LocalReadQuery::TopWord(word) => async {
                let source = self.owner.retained_source()?;
                ensure!(source.scope_chat() == identity.chat, "actual local lexical source scope mismatch");
                crate::features::stats::turso::actual_top_word_rows_on(&tx,&source,word).await.map(LocalReadResult::TopWord)
            }.await,
            LocalReadQuery::TopMessages(lookback) => async {
                let source = self.owner.retained_source()?;
                ensure!(source.scope_chat() == identity.chat, "actual local rank source scope mismatch");
                // One full precision UTC sample under the retained read,
                // independent of the integer-second control expiry clock.
                let end=chrono::Utc::now();
                crate::features::stats::turso::actual_top_message_rows_on(&tx,&source,lookback,end).await.map(LocalReadResult::TopMessages)
            }.await,
            LocalReadQuery::Me(actor)=>async {
                let source=self.owner.retained_source()?;
                ensure!(source.scope_chat()==identity.chat,"actual local personal source scope mismatch");
                crate::features::stats::turso::actual_personal_report_on(&tx,&source,actor,chrono::Utc::now()).await.map(LocalReadResult::Me)
            }.await,
            #[cfg(test)]
            LocalReadQuery::FixtureIncomingCreation { message_id,before,after } => async {
                let mut rows=tx.query("SELECT created_at,raw_json FROM telegram_messages WHERE chat_id=? AND message_id=? AND user_id=7105",
                    (identity.chat,i64::from(message_id))).await?;
                let row=rows.next().await?.context("missing authored incoming archive row")?;
                let stamp=crate::db::turso_time::parse_canonical_timestamp(&row.get::<String>(0)?)
                    .context("invalid authored incoming archive timestamp")?;
                let raw:serde_json::Value=serde_json::from_str(&row.get::<String>(1)?)?;
                ensure!(before<=stamp && stamp<=after && raw["date"].as_i64()==Some(1767225600)
                    && raw["message_id"].as_i64()==Some(i64::from(message_id))
                    && rows.next().await?.is_none(),
                    "authored incoming archive must retain wire date but use exact observed transaction creation time");
                Ok(LocalReadResult::FixtureIncomingCreation)
            }.await,
        };
        let counts = match counts {
            Ok(counts) => {
                if let Err(error) = self.verify_snapshot_on(&tx).await {
                    tx.rollback().await?;
                    return Err(error);
                }
                tx.commit().await?;
                Ok(counts)
            }
            Err(metric_error) => {
                tx.rollback().await?;
                // Only metric failure, not an unknown transaction or changed
                // owner. Reverify typed checkpoint on the same connection
                // after the first read transaction was conclusively closed.
                let check = conn
                    .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
                    .await?;
                match self.verify_snapshot_on(&check).await {
                    Ok(()) => check.commit().await?,
                    Err(error) => {
                        check.rollback().await?;
                        return Err(error);
                    }
                }
                Err(metric_error)
            }
        };
        drop(conn);
        self.check_current()?;
        {
            let mut phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase,RuntimeOwnerPhase::ReadingLocal(pin) if std::sync::Arc::ptr_eq(pin,&self.published)),
                "actual local read current changed"
            );
            *phase = RuntimeOwnerPhase::Ready(self.published.clone());
            self.active = false;
        }
        Ok(counts)
    }
}

/// Actual request-time snapshot retained from this exact in-process owner.
/// Only genuine Telorite observation from that descriptor may enter.
pub(crate) struct RetainedSyntheticRequest {
    owner: std::sync::Arc<InitializedRuntimeOwner>,
    predecessor: std::sync::Arc<PublishedCurrent>,
    active: bool,
}
impl Drop for RetainedSyntheticRequest {
    fn drop(&mut self) {
        if self.active {
            self.owner.poison();
        }
    }
}
impl RetainedSyntheticRequest {
    pub(in crate::db::native_import_origin) fn expected_offset(&self) -> i64 {
        self.predecessor.record.cursor.next_offset
    }
    fn matches_descriptor(
        &self,
        descriptor: teloxide::update_listeners::DurablePollRequest,
    ) -> bool {
        descriptor.offset == self.expected_offset()
            && !descriptor.final_ack
            && descriptor.timeout == Some(0)
    }
    pub(in crate::db::native_import_origin) fn revalidate_for_request(
        &self,
        descriptor: teloxide::update_listeners::DurablePollRequest,
    ) -> Result<()> {
        ensure!(
            self.matches_descriptor(descriptor),
            "synthetic request descriptor differs"
        );
        self.owner.check_awaiting(&self.predecessor)
    }
}
/// One held actual transaction under a single retained current checkpoint.
/// Dropping without a conclusively published successor poisons forever.
pub(in crate::db::native_import_origin) struct SyntheticEffectGuard {
    owner: std::sync::Arc<InitializedRuntimeOwner>,
    predecessor: std::sync::Arc<PublishedCurrent>,
    finishing: std::sync::atomic::AtomicBool,
    finished: std::sync::atomic::AtomicBool,
}
impl Drop for SyntheticEffectGuard {
    fn drop(&mut self) {
        if !self.finished.load(std::sync::atomic::Ordering::Acquire) {
            self.owner.poison();
        }
    }
}
impl SyntheticEffectGuard {
    pub(in crate::db::native_import_origin) fn expected_cursor(
        &self,
    ) -> Result<ExpectedCursor<'_>> {
        self.owner.expected_cursor(&self.predecessor)
    }
    pub(in crate::db::native_import_origin) fn control_sha256(&self) -> &str {
        &self.predecessor.sha256
    }
    pub(in crate::db::native_import_origin) fn offset(&self) -> i64 {
        self.predecessor.record.cursor.next_offset
    }
    pub(in crate::db::native_import_origin) fn serial(&self) -> i64 {
        self.predecessor.record.cursor.serial
    }
    pub(in crate::db::native_import_origin) fn personal_epoch(&self) -> i64 {
        self.predecessor.record.personal_epoch
    }
    pub(in crate::db::native_import_origin) fn expected_revision(&self) -> &RevisionToken {
        &self.predecessor.record.revision
    }
    pub(in crate::db::native_import_origin) fn current_before_write(
        &self,
    ) -> Result<HeldRuntimeCurrent<'_, '_>> {
        self.owner.require_same_phase(&self.predecessor, true)?;
        self.owner.read_current(&self.predecessor, true)
    }
    pub(in crate::db::native_import_origin) async fn finish(
        &self,
        held: HeldRuntimeCurrent<'_, '_>,
        proof: CommittedPlainText,
    ) -> Result<ActualCommittedDispatch> {
        use std::sync::atomic::Ordering;
        ensure!(
            !self.finishing.swap(true, Ordering::AcqRel)
                && !self.finished.load(Ordering::Acquire)
                && std::ptr::eq(held.owner, &self.owner.storage)
                && held.prior.expected.state_sha256 == self.predecessor.sha256,
            "synthetic held current committed predecessor differs"
        );
        self.owner.require_same_phase(&self.predecessor, true)?;
        let next = publish_after_committed(held, &proof, || self.owner.sample_time()).await?;
        let next = std::sync::Arc::new(next);
        // Keep InFlight until all exact successor checks complete.
        self.owner.read_current(&next, true)?;
        {
            let mut phase = self
                .owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::InFlight(pin) if std::sync::Arc::ptr_eq(pin,&self.predecessor)),
                "synthetic committed owner phase changed during publication"
            );
            // Only conclusive typed publisher output replaces in-process
            // predecessor. A changed DB or disk readback cannot do this.
            *phase = RuntimeOwnerPhase::AwaitingDispatch(next.clone());
            self.finished.store(true, Ordering::Release);
        }
        Ok(ActualCommittedDispatch {
            owner: self.owner.clone(),
            published: next,
            proof,
            active: true,
        })
    }
}

/// A real successful observed archive commit, durable v4 current and exact
/// terminal proof. It can only visit this same AppState message handler
/// once; abandoning or mismatching after commit poisons the owner. Not a
/// general Update, inbox replay, downstream acknowledgement or permit.
pub(crate) struct ActualCommittedDispatch {
    owner: std::sync::Arc<InitializedRuntimeOwner>,
    published: std::sync::Arc<PublishedCurrent>,
    proof: CommittedPlainText,
    active: bool,
}
impl Drop for ActualCommittedDispatch {
    fn drop(&mut self) {
        if self.active {
            self.owner.poison();
        }
    }
}
impl ActualCommittedDispatch {
    pub(crate) async fn confirm_message(
        mut self,
        owner: &std::sync::Arc<InitializedRuntimeOwner>,
        update: &teloxide::types::Update,
    ) -> Result<()> {
        ensure!(
            std::sync::Arc::ptr_eq(owner, &self.owner)
                && self.proof.same_retained_db(owner.db())
                && self.proof.matches_update(update)?
                && self
                    .published
                    .record
                    .latest_terminal
                    .as_ref()
                    .is_some_and(|last| last.update_id == update.id.0
                        && last.digest_sha256 == hex32(&self.proof.terminal_digest_sha256()))
                && self.published.record.cursor.checkpoint_sha256
                    == hex32(&self.proof.cursor_advance().next_checkpoint_sha256)
                && &self.published.record.revision == self.proof.revision()
                && self.published.record.personal_epoch == self.proof.personal_epoch(),
            "actual committed dispatch owner/update differs"
        );
        let require_phase = || -> Result<()> {
            let phase = owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::AwaitingDispatch(pin) if std::sync::Arc::ptr_eq(pin,&self.published)),
                "actual committed dispatch no longer current"
            );
            Ok(())
        };
        require_phase()?;
        owner.read_current(&self.published, true)?;
        let mut conn = owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        match self.proof.verify_committed_on(&tx).await {
            Ok(()) => tx.commit().await?,
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        }
        drop(conn);
        owner.read_current(&self.published, true)?;
        {
            let mut phase = owner
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("synthetic owner state poisoned"))?;
            ensure!(
                matches!(&*phase, RuntimeOwnerPhase::AwaitingDispatch(pin) if std::sync::Arc::ptr_eq(pin,&self.published)),
                "actual committed dispatch current changed on readback"
            );
            *phase = RuntimeOwnerPhase::Ready(self.published.clone());
            self.active = false;
        }
        Ok(())
    }
}

/// Finish only a proposed first-native image after the existing actual CAS
/// has durably returned exact bytes. No independent current file can be
/// supplied here instead of the opaque proposal from the verified intent.
pub(super) async fn finish_genesis(
    publication: owner_genesis::runtime_verify::mock_admission::ConclusiveGenesisPublication,
    revalidate_intent: impl FnOnce(&RetainedOwnerStorage, i64) -> Result<()>,
) -> Result<InitializedRuntimeOwner> {
    let (proposed, storage, preparation, identity, digest, bytes, last_time) =
        publication.into_parts();
    let record = proposed.record;
    ensure!(
        bytes == serde_json::to_vec(&record)?
            && sha(&bytes) == digest
            && record.phase == "initialized_not_serving",
        "synthetic genesis published bytes differ"
    );
    let expires_at = record.context.expires_at;
    let published = std::sync::Arc::new(PublishedCurrent {
        identity,
        sha256: digest,
        bytes,
        record,
    });
    let owner = InitializedRuntimeOwner {
        storage,
        preparation,
        phase: std::sync::Mutex::new(RuntimeOwnerPhase::Ready(published.clone())),
        expires_at,
        last_time: std::sync::atomic::AtomicI64::new(last_time),
        refreshed_artifacts: std::sync::Mutex::new(Vec::new()),
    };
    // First exact control/physical check from the single retained storage.
    owner.check_ready(&published)?;
    let mut conn = owner.storage.db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    let checked = async {
        let v = owner.storage.checked.verified_discovery();
        ensure!(
            actual_cursor::verify_initialized_discovery_on(&tx, v).await?
                == *owner.storage.checked.cursor_sha256(),
            "synthetic genesis retained handle cursor differs"
        );
        let (_, actual_revision) = owner
            .storage
            .reserved
            .initial_fragments
            .verify_initialized_revision_gate_on(
                &owner.storage.reserved.evidence,
                &tx,
                &owner.preparation,
                owner.storage.checked.owner_receipt_sha256(),
                v,
            )
            .await?;
        ensure!(
            actual_revision == published.record.context.initial_revision,
            "synthetic genesis retained handle revision differs"
        );
        Ok::<_, anyhow::Error>(())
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
    // Closed bytes and current control must still be exact after verifying
    // the same writable handle, not a second DB opened from a caller path.
    owner.check_ready(&published)?;
    revalidate_intent(&owner.storage, owner.sample_time()?)?;
    // The independently pinned intent is expensive to recheck; retain
    // the final exact state/physical/time comparison after that check too.
    owner.check_ready(&published)?;
    Ok(owner)
}

/// Independently expected current metadata and exact file pin. Cannot be
/// made by reading a DB cursor. Only a future qualified external owner
/// admission or conclusive prior publication supplies these fields.
pub(super) struct RetainedCurrent<'a> {
    expected: ExpectedReservedControl<'a>,
    raw: Vec<u8>,
    record: RuntimeCheckpoint,
}
fn read_current<'a>(
    control: &StablePrivateOwnerLock,
    root: &Path,
    protected: [ProtectedRoot<'_>; 2],
    expected: ExpectedReservedControl<'a>,
    context: &RuntimeContext,
    now: i64,
) -> Result<RetainedCurrent<'a>> {
    ensure!(
        expected.binding == &context.binding
            && expected.generation == context.generation
            && expected.nonce == context.runtime_nonce
            && expected.intent_sha256 == context.runtime_intent_sha256
            && expected.not_before == context.not_before
            && expected.expires_at == context.expires_at,
        "runtime expected independent context mismatch"
    );
    let raw = read_control_locked(
        control,
        root,
        &root.join("checkpoint.json"),
        &expected,
        protected,
        None,
    )?;
    let record = RuntimeCheckpoint::decode(&raw, expected.state_sha256, context, now)?;
    ensure!(
        record.previous_control_sha256 == expected.predecessor_sha256,
        "runtime previous control pin differs"
    );
    Ok(RetainedCurrent {
        expected,
        raw,
        record,
    })
}

/// This output is only a durably compared checkpoint record, never an owner
/// capability or approval to restart. In-process caller must retain locks and
/// independently verify the new current state before any request.
pub(super) struct PublishedCurrent {
    identity: PrivateIdentity,
    sha256: String,
    bytes: Vec<u8>,
    record: RuntimeCheckpoint,
}
impl PublishedCurrent {
    pub(super) fn identity(&self) -> PrivateIdentity {
        self.identity
    }
    pub(super) fn sha256(&self) -> &str {
        &self.sha256
    }
    pub(super) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(super) fn cursor_sha256(&self) -> &str {
        &self.record.cursor.checkpoint_sha256
    }
}
/// Parse independently pinned runtime context data only. The future external
/// admission owns the approval; this cannot create an initial v4 checkpoint.
pub(super) fn decode_independent_context(raw: &[u8], pin: &str) -> Result<RuntimeContext> {
    let parsed: RuntimeContext = decode_pinned(raw, pin)?;
    parsed.validate()?;
    ensure!(
        serde_json::to_vec(&parsed)? == raw,
        "noncanonical independent runtime context"
    );
    Ok(parsed)
}
fn atomic_publish(
    control: &StablePrivateOwnerLock,
    rollout: &StablePrivateOwnerLock,
    root: &Path,
    protected: [ProtectedRoot<'_>; 2],
    prior: RetainedCurrent<'_>,
    next: RuntimeCheckpoint,
    mut check_physical: impl FnMut() -> Result<()>,
    clock: impl Fn() -> Result<i64>,
    after_rename: impl FnOnce() -> Result<()>,
) -> Result<PublishedCurrent> {
    let state_path = root.join("checkpoint.json");
    let mut last_time = clock()?;
    prior.record.validate(&prior.record.context, last_time)?;
    next.validate(&prior.record.context, last_time)?;
    ensure!(
        next.previous_control_sha256 == prior.expected.state_sha256
            && next.previous_control_identity_sha256 == inode_pin(prior.expected.state_identity)
            && next.published_at >= prior.record.published_at
            && next.staging.root_identity_sha256 == prior.record.staging.root_identity_sha256
            && next.staging.main_identity_sha256 == prior.record.staging.main_identity_sha256
            && next.index == prior.record.index
            && next.revision.preserves_exact_epoch(&prior.record.revision),
        "runtime checkpoint next transition mismatch"
    );
    if next.health_archive != prior.record.health_archive {
        health_archive::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
    } else if next.poll_answer != prior.record.poll_answer {
        poll_answer::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
    } else if next.poll_prune != prior.record.poll_prune {
        poll_prune::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
    } else if index_refresh::is_publication(&prior.record, &next) {
        index_refresh::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
    } else {
        ensure!(
            next.staging != prior.record.staging
                && next.refreshed_index == index_refresh::stale(&prior.record.refreshed_index),
            "actual source mutation must stale refreshed index"
        );
        if next.profile_refresh != prior.record.profile_refresh {
            profile_worker::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
        } else if next.membership != prior.record.membership {
            membership_worker::validate_successor(
                &prior.record,
                &next,
                prior.expected.state_sha256,
            )?;
        } else if next.cursor == prior.record.cursor {
            // A worker checkpoint never advances the Telegram receipt prefix.
            ensure!(
                next.revision.advances_exact_epoch(&prior.record.revision),
                "actual Gemma revision must advance"
            );
            gemma_worker::validate_successor(&prior.record, &next, prior.expected.state_sha256)?;
        } else {
            ensure!(
                next.previous_cursor_sha256.as_deref()
                    == Some(prior.record.cursor.checkpoint_sha256.as_str())
                    && next.cursor.serial
                        == prior
                            .record
                            .cursor
                            .serial
                            .checked_add(1)
                            .context("checkpoint serial exhausted")?
                    && next.cursor.next_offset > prior.record.cursor.next_offset
                    && next.cursor.observed_at >= prior.record.cursor.observed_at
                    && next.personal_epoch
                        == prior
                            .record
                            .personal_epoch
                            .checked_add(1)
                            .context("checkpoint personal epoch exhausted")?
                    && next.worker == prior.record.worker
                    && next.revision.advances_exact_epoch(&prior.record.revision),
                "runtime Telegram checkpoint transition mismatch"
            );
            let latest = next
                .latest_terminal
                .as_ref()
                .context("missing actual terminal")?;
            ensure!(
                next.terminal_chain_sha256
                    == advance_terminal_chain(&prior.record.terminal_chain_sha256, latest)?,
                "runtime checkpoint terminal chain mismatch"
            );
        }
    }
    let bytes = serde_json::to_vec(&next)?;
    ensure!(bytes.len() <= LIMIT_BYTES, "runtime checkpoint oversized");
    let mut tmp = tempfile::NamedTempFile::new_in(root)?;
    tmp.write_all(&bytes)?;
    tmp.as_file().sync_all()?;
    let identity = PrivateIdentity::regular(tmp.path())?;
    ensure!(
        same_open_file(
            &tmp.as_file().metadata()?,
            &fs::symlink_metadata(tmp.path())?
        ),
        "runtime checkpoint temporary FD differs"
    );
    // The existing controller exact-FD comparison rejects stale identities,
    // extra files, root overlap and content drift even after temp fsync.
    rollout.revalidate()?;
    ensure!(
        read_control_locked(
            control,
            root,
            &state_path,
            &prior.expected,
            protected,
            Some(tmp.path())
        )? == prior.raw,
        "runtime checkpoint predecessor changed"
    );
    ensure!(
        PrivateIdentity::regular(tmp.path())? == identity
            && read_private_bounded(tmp.path(), LIMIT_BYTES)? == bytes,
        "runtime checkpoint temporary changed"
    );
    check_physical()?;
    // Repeat exact predecessor/temp checks after the full physical hashes;
    // the final wall-clock sample remains after the last expensive read.
    rollout.revalidate()?;
    ensure!(
        read_control_locked(
            control,
            root,
            &state_path,
            &prior.expected,
            protected,
            Some(tmp.path())
        )? == prior.raw,
        "runtime checkpoint predecessor changed after physical comparison"
    );
    ensure!(
        PrivateIdentity::regular(tmp.path())? == identity
            && same_open_file(
                &tmp.as_file().metadata()?,
                &fs::symlink_metadata(tmp.path())?
            )
            && read_private_bounded(tmp.path(), LIMIT_BYTES)? == bytes,
        "runtime checkpoint temporary changed after physical comparison"
    );
    last_time = monotone_sample(&mut last_time, clock()?)?;
    ensure!(
        last_time < next.context.expires_at,
        "runtime checkpoint expired before CAS"
    );
    let digest = sha(&bytes);
    // DB transaction is already conclusively committed. Any failure from
    // this boundary MUST be considered indeterminate by the retained owner;
    // never adopt a readback after an unknown commit/publication and retry.
    let new_pin = (|| -> Result<()> {
        tmp.persist(&state_path)?;
        after_rename()?;
        fs::File::open(root)?.sync_all()?;
        rollout.revalidate()?;
        let expected_after = ExpectedReservedControl {
            state_identity: identity,
            state_sha256: &digest,
            state_bytes: u64::try_from(bytes.len())?,
            ..prior.expected
        };
        ensure!(
            read_control_locked(control, root, &state_path, &expected_after, protected, None)?
                == bytes,
            "runtime checkpoint postimage differs"
        );
        check_physical()?;
        rollout.revalidate()?;
        ensure!(
            read_control_locked(control, root, &state_path, &expected_after, protected, None)?
                == bytes,
            "runtime checkpoint postimage changed after physical comparison"
        );
        let after = monotone_sample(&mut last_time, clock()?)?;
        next.validate(&prior.record.context, after)?;
        Ok(())
    })();
    new_pin
        .context("indeterminate current runtime checkpoint publication; no request permitted")?;
    Ok(PublishedCurrent {
        identity,
        sha256: digest,
        bytes,
        record: next,
    })
}
fn advance_terminal_chain(previous: &str, latest: &TerminalPin) -> Result<String> {
    ensure!(
        valid_sha(previous) && valid_sha(&latest.digest_sha256),
        "invalid terminal chain predecessor/leaf"
    );
    Ok(sha(&serde_json::to_vec(&(
        "anatase-current-terminal-chain-link-v1",
        previous,
        latest,
    ))?))
}

/// The checkpoint may borrow storage only from the single retained owner
/// storage bundle, never separate DB/lock/path arguments. Borrowing storage
/// neither qualifies the v4 control record nor creates an owner permit.
pub(super) struct HeldRuntimeCheckpointStorage<'a> {
    owner: &'a RetainedOwnerStorage,
}
/// The independently expected record is tied to the same storage borrow
/// from its first locked read to publication. It cannot be passed alongside
/// a separately chosen owner or swapped for another stage/handle.
pub(in crate::db::native_import_origin) struct HeldRuntimeCurrent<'owner, 'pin> {
    owner: &'owner RetainedOwnerStorage,
    prior: RetainedCurrent<'pin>,
}
impl<'a> HeldRuntimeCheckpointStorage<'a> {
    pub(super) fn from_owner(owner: &'a RetainedOwnerStorage) -> Self {
        Self { owner }
    }
    fn rollout_path(&self) -> &Path {
        &self.owner.prior.rollout.path
    }
    pub(super) fn control_lock(&self) -> &StablePrivateOwnerLock {
        &self.owner.control
    }
    pub(super) fn control_root(&self) -> &Path {
        &self.owner.prior.control.path
    }
    pub(super) fn protected(&self) -> [ProtectedRoot<'_>; 2] {
        self.owner
            .prior
            .protected
            .each_ref()
            .map(|p| ProtectedRoot {
                path: &p.path,
                identity: p.identity,
            })
    }
    fn index_path(&self) -> &Path {
        self.owner.checked.index_path()
    }
    fn check_index_membership(&self) -> Result<()> {
        let path = self.index_path();
        let generation = path.parent().context("missing retained index generation")?;
        let root = &self.owner.index_output_root;
        ensure!(
            generation.parent() == Some(root.path.as_path())
                && PrivateIdentity::directory(&root.path)? == root.identity,
            "runtime retained index output root changed"
        );
        let mut entries = fs::read_dir(&root.path)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|e| e.path().as_path() == generation)
                && entries.next().is_none(),
            "runtime retained index output membership changed"
        );
        let names = fs::read_dir(generation)?
            .map(|entry| Ok::<_, std::io::Error>(entry?.file_name()))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()?;
        let mut expected =
            std::collections::BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if self.owner.checked.index_pin().1.wal.is_some() {
            expected.insert("search.db-wal".into());
        }
        ensure!(
            names == expected,
            "runtime retained index generation membership changed"
        );
        Ok(())
    }
    /// Read an independently pinned v4 checkpoint using only this owner's
    /// retained locks and roots. A v3 mock's current bytes fail the v4 parser.
    pub(super) fn read_current<'pin>(
        &self,
        expected: ExpectedReservedControl<'pin>,
        context: &RuntimeContext,
        now: i64,
    ) -> Result<HeldRuntimeCurrent<'a, 'pin>> {
        self.check_roots(context)?;
        let prior = read_current(
            &self.owner.control,
            self.control_root(),
            self.protected(),
            expected,
            context,
            now,
        )?;
        Ok(HeldRuntimeCurrent {
            owner: self.owner,
            prior,
        })
    }

    fn check_roots(&self, context: &RuntimeContext) -> Result<()> {
        self.owner.rollout.revalidate()?;
        self.owner.control.revalidate()?;
        ensure!(
            PrivateIdentity::directory(self.rollout_path())? == self.owner.rollout.root_identity()
                && PrivateIdentity::regular(&self.rollout_path().join("owner.lock"))?
                    == self.owner.rollout.lock_identity(),
            "runtime rollout identity changed"
        );
        for item in self.protected() {
            ensure!(
                !self.rollout_path().starts_with(item.path)
                    && !item.path.starts_with(self.rollout_path())
                    && item.identity != self.owner.rollout.root_identity(),
                "runtime rollout/storage overlap"
            );
        }
        ensure!(
            !self.rollout_path().starts_with(self.control_root())
                && !self.control_root().starts_with(self.rollout_path())
                && self.owner.rollout.root_identity() != self.owner.control.root_identity(),
            "runtime rollout/control overlap"
        );
        let reservation = &self.owner.reserved.reservation;
        ensure!(
            self.owner.prior.binding == context.binding
                && self.owner.prior.source == context.source
                && self.owner.prior.generation == context.generation
                && self.owner.prior.nonce == context.initialization_nonce
                && self.owner.req.source_binding_sha256 == context.source_binding_sha256
                && self.owner.checked.owner_receipt_sha256() == context.owner_receipt_sha256
                && self.owner.index_receipt_sha256 == context.index_receipt_sha256
                && &context.cursor_identity()? == self.owner.checked.cursor_identity(),
            "runtime independent context differs from same retained owner"
        );
        ensure!(
            reservation.original_target == self.owner.req.original_target
                && reservation.staging_target == self.owner.req.staging_target,
            "runtime stage reservation differs from retained DB open request"
        );
        require_live_stage(reservation, &self.owner.reserved.evidence.origin)?;
        let original_root = reservation
            .original_target
            .parent()
            .context("missing original parent")?;
        let staging_root = reservation
            .staging_target
            .parent()
            .context("missing staging parent")?;
        ensure!(
            self.protected()[0].path == original_root
                && self.protected()[1].path == staging_root
                && self.protected()[0].identity == PrivateIdentity::directory(original_root)?
                && self.protected()[1].identity == PrivateIdentity::directory(staging_root)?,
            "runtime protected roots differ from retained staging reservation"
        );
        let index_root = self
            .index_path()
            .parent()
            .context("missing offline index root")?;
        let index_identity = PrivateIdentity::directory(index_root)?;
        for protected_root in [
            self.rollout_path(),
            self.control_root(),
            original_root,
            staging_root,
        ] {
            ensure!(
                !index_root.starts_with(protected_root)
                    && !protected_root.starts_with(index_root)
                    && PrivateIdentity::directory(protected_root)? != index_identity,
                "runtime offline index root overlaps control/source/storage"
            );
        }
        let metadata = &self.owner.reserved.evidence.metadata;
        let origin = &self.owner.reserved.evidence.origin;
        let header = origin.header();
        let static_digests: serde_json::Value = serde_json::from_str(
            &self
                .owner
                .reserved
                .initial_fragments
                .inspection_digests(&self.owner.reserved.evidence)?,
        )?;
        ensure!(
            static_digests["source_binding_sha256"].as_str()
                == Some(context.source_binding_sha256.as_str())
                && static_digests["schema_program_sha256"].as_str()
                    == Some(context.binding.schema_program_sha256.as_str())
                && reservation.lineage.approved_sha256() == context.binding.lineage_sha256
                && header.rows_sha256 == context.source.snapshot_rows_sha256
                && header.wal_lsn == context.source.wal_lsn
                && origin.sequence_manifest_file_sha256()
                    == context.source.sequence_manifest_sha256,
            "runtime independently pinned source lineage/program differs"
        );
        ensure!(
            self.owner.reserved.source_compatible()
                && metadata.approved_sha256 == context.binding.profile_metadata_sha256
                && metadata.value.instance_id == context.binding.instance
                && metadata.value.bot_id == context.binding.bot
                && metadata.value.scope_chat_id == context.binding.chat
                && metadata.value.source_database == context.source.source_database
                && metadata.value.source_database_oid == context.source.source_database_oid
                && metadata.value.snapshot_id == context.source.snapshot_id
                && metadata.value.capture_seq == context.source.capture_seq
                && metadata.value.approved_post_floor_pins_sha256
                    == context.binding.post_floor_pins_sha256,
            "runtime retained source/context mismatch"
        );
        Ok(())
    }
}

/// Actual conclusive checkpoint publication constituent. It is intentionally
/// not registered by the mock command or app startup. Only an opaque committed
/// proof carrying this exact v4 predecessor can propose a successor. No
/// digest supplied by a caller can replace that proof, and a crash before
/// the control CAS leaves the previous checkpoint unusable for the changed
/// DB. The caller must poison/stop on every error and refuse restart until
/// independent cold terminal bag reconciliation is available.
pub(super) async fn publish_after_committed(
    current: HeldRuntimeCurrent<'_, '_>,
    proof: &CommittedPlainText,
    clock: impl Fn() -> Result<i64>,
) -> Result<PublishedCurrent> {
    let HeldRuntimeCurrent { owner, prior } = current;
    let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
    let mut last_time = clock()?;
    let ctx = &prior.record.context;
    prior.record.validate(ctx, last_time)?;
    storage.check_roots(ctx)?;
    ensure!(
        read_control_locked(
            &storage.owner.control,
            storage.control_root(),
            &storage.control_root().join("checkpoint.json"),
            &prior.expected,
            storage.protected(),
            None
        )? == prior.raw,
        "current control changed after actual commit"
    );
    let advance = proof.cursor_advance();
    ensure!(
        proof.predecessor_control_sha256() == prior.expected.state_sha256
            && proof.same_retained_db(&storage.owner.db)
            && proof.owner_receipt_sha256() == ctx.owner_receipt_sha256
            && proof.index_receipt_sha256() == ctx.index_receipt_sha256
            && proof.identity() == &ctx.cursor_identity()?
            && advance.old_checkpoint_sha256 == exact32(&prior.record.cursor.checkpoint_sha256)?
            && advance.old_offset == prior.record.cursor.next_offset
            && advance.old_serial == prior.record.cursor.serial
            && advance.next_serial
                == advance
                    .old_serial
                    .checked_add(1)
                    .context("runtime serial exhausted")?
            && advance.next_offset == i64::from(proof.update_id()) + 1
            && proof.previous_personal_epoch() == prior.record.personal_epoch
            && proof.personal_epoch()
                == prior
                    .record
                    .personal_epoch
                    .checked_add(1)
                    .context("runtime personal epoch exhausted")?
            && proof.previous_revision() == &prior.record.revision
            && proof
                .revision()
                .advances_exact_epoch(&prior.record.revision),
        "actual committed proof does not match independent v4 predecessor"
    );
    proof.require_retained_index(storage.index_path())?;
    let stage_path = &storage.owner.reserved.reservation.staging_target;
    let after = PhysicalPin::inspect(stage_path)?;
    ensure!(
        after.root_identity_sha256 == prior.record.staging.root_identity_sha256
            && after.main_identity_sha256 == prior.record.staging.main_identity_sha256
            && after != prior.record.staging
            && PhysicalPin::inspect(storage.index_path())? == prior.record.index,
        "current stage/index transition differs"
    );
    let mut conn = storage.owner.db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    match proof.verify_committed_on(&tx).await {
        Ok(()) => tx.commit().await?,
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    }
    drop(conn);
    ensure!(
        proof.same_retained_db(&storage.owner.db),
        "actual committed proof retained DB changed"
    );
    proof.require_retained_index(storage.index_path())?;
    storage.check_roots(ctx)?;
    ensure!(
        PhysicalPin::inspect(stage_path)? == after
            && PhysicalPin::inspect(storage.index_path())? == prior.record.index,
        "actual committed readback changed physical files"
    );
    let published_at = monotone_sample(&mut last_time, clock()?)?;
    let latest = TerminalPin {
        update_id: proof.update_id(),
        digest_sha256: hex32(&proof.terminal_digest_sha256()),
    };
    let next = RuntimeCheckpoint {
        version: 4,
        format: FORMAT.into(),
        phase: "committed_not_serving".into(),
        context: ctx.clone(),
        previous_control_sha256: prior.expected.state_sha256.into(),
        previous_control_identity_sha256: inode_pin(prior.expected.state_identity),
        cursor: CursorPin {
            checkpoint_sha256: hex32(&advance.next_checkpoint_sha256),
            next_offset: advance.next_offset,
            serial: advance.next_serial,
            observed_at: Some(advance.observed_at),
        },
        previous_cursor_sha256: Some(prior.record.cursor.checkpoint_sha256.clone()),
        personal_epoch: proof.personal_epoch(),
        revision: proof.revision().clone(),
        terminal_count: advance.next_serial,
        terminal_chain_sha256: advance_terminal_chain(
            &prior.record.terminal_chain_sha256,
            &latest,
        )?,
        latest_terminal: Some(latest),
        staging: after.clone(),
        index: prior.record.index.clone(),
        index_status: "stale_not_ready".into(),
        published_at,
        worker: prior.record.worker.clone(),
        membership: prior.record.membership.clone(),
        refreshed_index: index_refresh::stale(&prior.record.refreshed_index),
        profile_refresh: prior.record.profile_refresh.clone(),
        poll_prune: prior.record.poll_prune.clone(),
        health_archive: prior.record.health_archive.clone(),
        poll_answer: prior.record.poll_answer.clone(),
    };
    let expected_index = prior.record.index.clone();
    let expected_stage = after;
    let context = ctx.clone();
    atomic_publish(
        &storage.owner.control,
        &storage.owner.rollout,
        storage.control_root(),
        storage.protected(),
        prior,
        next,
        || {
            storage.check_roots(&context)?;
            // Weak proof must still match the exact retained field. Do not
            // invoke an old-control revalidation after the replacement;
            // this locked CAS independently checks the new control bytes.
            ensure!(
                proof.same_retained_db(&storage.owner.db),
                "actual committed retained DB changed at checkpoint boundary"
            );
            ensure!(
                PhysicalPin::inspect(stage_path)? == expected_stage
                    && PhysicalPin::inspect(storage.index_path())? == expected_index,
                "actual committed physical checkpoint changed"
            );
            Ok(())
        },
        || {
            let now = clock()?;
            ensure!(
                now >= published_at,
                "runtime checkpoint clock moved backwards"
            );
            Ok(now)
        },
        || Ok(()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
    };
    fn h(digit: char) -> String {
        digit.to_string().repeat(64)
    }
    fn context() -> RuntimeContext {
        RuntimeContext {
            binding: Binding {
                instance: "cursed".into(),
                bot: 123456,
                chat: -1004242,
                candidate: "a".repeat(40),
                image_sha256: h('1'),
                schema_program_sha256: h('2'),
                freeze_id: h('3'),
                profile_metadata_sha256: h('4'),
                post_floor_pins_sha256: h('5'),
                lineage_sha256: h('6'),
                epoch: "e".repeat(32),
            },
            source: GenesisSource {
                source_database: "tg_ai_bot_cursedchat".into(),
                source_database_oid: 1,
                snapshot_id: h('a'),
                snapshot_rows_sha256: h('b'),
                capture_seq: 0,
                wal_lsn: "0/1".into(),
                source_catalog_sha256: h('c'),
                source_journal_sha256: h('d'),
                sequence_manifest_sha256: h('e'),
                stop_fence_sha256: h('3'),
            },
            generation: 1,
            initialization_nonce: h('7'),
            runtime_nonce: h('8'),
            runtime_intent_sha256: h('9'),
            owner_receipt_sha256: h('0'),
            source_binding_sha256: h('a'),
            profile_digest_sha256: h('b'),
            sequence_domain_sha256: h('c'),
            index_receipt_sha256: h('d'),
            initial_revision:serde_json::from_value(serde_json::json!({"epoch":"e".repeat(32),"snapshot_id":h('a'),"capture_seq":0,"source_schema_sha256":h('f'),"program_sha256":h('2'),"schema_cookie":1,"mode":"wal","revision":0})).unwrap(),
            not_before: 100,
            expires_at: 400,
        }
    }
    fn revision(ctx: &RuntimeContext, n: i64) -> Result<RevisionToken> {
        let mut token = serde_json::to_value(&ctx.initial_revision)?;
        token["revision"] = serde_json::json!(n);
        Ok(serde_json::from_value(token)?)
    }
    fn physical(d1: char, d2: char, d3: char) -> PhysicalPin {
        PhysicalPin {
            root_identity_sha256: h(d1),
            main_identity_sha256: h(d2),
            wal_identity_sha256: None,
            main: anatase_turso_migration::turso::post_floor::FilePin {
                sha256: h(d3),
                bytes: 1,
            },
            wal: None,
        }
    }
    fn cursor(
        ctx: &RuntimeContext,
        offset: i64,
        serial: i64,
        observed_at: Option<i64>,
    ) -> Result<CursorPin> {
        Ok(CursorPin {
            checkpoint_sha256: hex32(&cursor_checkpoint_digest(
                &ctx.cursor_identity()?,
                offset,
                serial,
                observed_at,
            )?),
            next_offset: offset,
            serial,
            observed_at,
        })
    }
    fn initial(ctx: &RuntimeContext) -> Result<RuntimeCheckpoint> {
        Ok(RuntimeCheckpoint {
            version: 4,
            format: FORMAT.into(),
            phase: "initialized_not_serving".into(),
            context: ctx.clone(),
            previous_control_sha256: h('1'),
            previous_control_identity_sha256: h('2'),
            cursor: cursor(ctx, 0, 0, None)?,
            previous_cursor_sha256: None,
            personal_epoch: 0,
            revision: revision(ctx, 0)?,
            terminal_count: 0,
            terminal_chain_sha256: ctx.initial_terminal_chain()?,
            latest_terminal: None,
            staging: physical('3', '4', '5'),
            index: physical('6', '7', '8'),
            index_status: "stale_not_ready".into(),
            published_at: 100,
            worker: None,
            membership: None,
            refreshed_index: None,
            profile_refresh: None,
            poll_prune: None,
            health_archive: None,
            poll_answer: None,
        })
    }
    // Test-only fabricated checkpoint postimage: exercises the filesystem CAS
    // kernel, never the actual proof constructor, no DB or owner capability.
    fn synthetic_next(
        prior: &RuntimeCheckpoint,
        expected: &ExpectedReservedControl<'_>,
    ) -> Result<RuntimeCheckpoint> {
        let mut next = prior.clone();
        let latest = TerminalPin {
            update_id: 990003,
            digest_sha256: h('f'),
        };
        next.phase = "committed_not_serving".into();
        next.previous_control_sha256 = expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(expected.state_identity);
        next.previous_cursor_sha256 = Some(prior.cursor.checkpoint_sha256.clone());
        next.cursor = cursor(
            &prior.context,
            i64::from(latest.update_id) + 1,
            1,
            Some(200),
        )?;
        next.terminal_count = 1;
        next.personal_epoch = 1;
        next.revision = revision(&prior.context, 3)?;
        next.terminal_chain_sha256 = advance_terminal_chain(&prior.terminal_chain_sha256, &latest)?;
        next.latest_terminal = Some(latest);
        next.staging.main.sha256 = h('e');
        next.published_at = 200;
        Ok(next)
    }
    struct Fixture {
        _dir: tempfile::TempDir,
        control_root: PathBuf,
        original: PathBuf,
        stage: PathBuf,
        rollout: StablePrivateOwnerLock,
        control: StablePrivateOwnerLock,
        ctx: RuntimeContext,
        original_identity: PrivateIdentity,
        stage_identity: PrivateIdentity,
        state_identity: PrivateIdentity,
        approved_bytes: Vec<u8>,
        approved_sha: String,
    }
    fn private_file(path: &Path, bytes: &[u8]) -> Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    }
    impl Fixture {
        fn new() -> Result<Self> {
            let dir = tempfile::tempdir()?;
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
            let parent = dir.path().canonicalize()?;
            for name in ["control", "rollout", "original", "stage"] {
                let p = parent.join(name);
                fs::create_dir(&p)?;
                fs::set_permissions(&p, fs::Permissions::from_mode(0o700))?;
            }
            let control_root = parent.join("control");
            let rollout_root = parent.join("rollout");
            let original = parent.join("original");
            let stage = parent.join("stage");
            private_file(&control_root.join("owner.lock"), b"")?;
            private_file(&rollout_root.join("owner.lock"), b"")?;
            let ctx = context();
            let approved_bytes = serde_json::to_vec(&initial(&ctx)?)?;
            let approved_sha = sha(&approved_bytes);
            let state = control_root.join("checkpoint.json");
            private_file(&state, &approved_bytes)?;
            let state_identity = PrivateIdentity::regular(&state)?;
            let original_identity = PrivateIdentity::directory(&original)?;
            let stage_identity = PrivateIdentity::directory(&stage)?;
            let rollout = StablePrivateOwnerLock::try_acquire(&rollout_root)?
                .context("synthetic rollout busy")?;
            let control = StablePrivateOwnerLock::try_acquire(&control_root)?
                .context("synthetic control busy")?;
            Ok(Self {
                _dir: dir,
                control_root,
                original,
                stage,
                rollout,
                control,
                ctx,
                original_identity,
                stage_identity,
                state_identity,
                approved_bytes,
                approved_sha,
            })
        }
        fn expected(&self) -> ExpectedReservedControl<'_> {
            ExpectedReservedControl {
                root_identity: self.control.root_identity(),
                state_identity: self.state_identity,
                lock_identity: self.control.lock_identity(),
                state_sha256: &self.approved_sha,
                state_bytes: self.approved_bytes.len() as u64,
                binding: &self.ctx.binding,
                generation: self.ctx.generation,
                nonce: &self.ctx.runtime_nonce,
                intent_sha256: &self.ctx.runtime_intent_sha256,
                predecessor_sha256: "1111111111111111111111111111111111111111111111111111111111111111",
                not_before: self.ctx.not_before,
                expires_at: self.ctx.expires_at,
            }
        }
        fn protected(&self) -> [ProtectedRoot<'_>; 2] {
            [
                ProtectedRoot {
                    path: &self.original,
                    identity: self.original_identity,
                },
                ProtectedRoot {
                    path: &self.stage,
                    identity: self.stage_identity,
                },
            ]
        }
        fn prior(&self) -> Result<RetainedCurrent<'_>> {
            read_current(
                &self.control,
                &self.control_root,
                self.protected(),
                self.expected(),
                &self.ctx,
                200,
            )
        }
        fn next(&self) -> Result<RuntimeCheckpoint> {
            let prior = self.prior()?;
            synthetic_next(&prior.record, &prior.expected)
        }
        fn bytes(&self) -> Result<Vec<u8>> {
            Ok(fs::read(self.control_root.join("checkpoint.json"))?)
        }
    }
    #[test]
    fn exact_v4_parser_requires_independent_context_canonical_bytes_and_fresh_cursor() -> Result<()>
    {
        let ctx = context();
        let init = initial(&ctx)?;
        let raw = serde_json::to_vec(&init)?;
        assert!(RuntimeCheckpoint::decode(&raw, &sha(&raw), &ctx, 200).is_ok());
        let mut old = serde_json::to_value(&init)?;
        old["version"] = serde_json::json!(3);
        let old = serde_json::to_vec(&old)?;
        assert!(RuntimeCheckpoint::decode(&old, &sha(&old), &ctx, 200).is_err());
        let pretty = serde_json::to_vec_pretty(&init)?;
        assert!(RuntimeCheckpoint::decode(&pretty, &sha(&pretty), &ctx, 200).is_err());
        let mut other = ctx.clone();
        other.runtime_nonce = h('d');
        assert!(RuntimeCheckpoint::decode(&raw, &sha(&raw), &other, 200).is_err());
        assert!(RuntimeCheckpoint::decode(&raw, &h('f'), &ctx, 200).is_err());
        assert!(RuntimeCheckpoint::decode(&raw, &sha(&raw), &ctx, 400).is_err());
        let mut mutated = init.clone();
        mutated.cursor.serial = 1;
        let r = serde_json::to_vec(&mutated)?;
        assert!(RuntimeCheckpoint::decode(&r, &sha(&r), &ctx, 200).is_err());
        Ok(())
    }
    #[test]
    fn revision_and_owner_index_context_are_exactly_pinned() -> Result<()> {
        let ctx = context();
        let init = initial(&ctx)?;
        let altered = [
            ("epoch", serde_json::json!("f".repeat(32))),
            ("snapshot_id", serde_json::json!(h('b'))),
            ("capture_seq", serde_json::json!(1)),
            ("source_schema_sha256", serde_json::json!(h('a'))),
            ("program_sha256", serde_json::json!(h('b'))),
            ("schema_cookie", serde_json::json!(2)),
            ("mode", serde_json::json!("mvcc")),
            ("projection_receipt_sha256", serde_json::json!(h('c'))),
        ];
        for (field, new_value) in altered {
            let mut record = init.clone();
            let mut token = serde_json::to_value(&record.revision)?;
            token[field] = new_value;
            record.revision = serde_json::from_value(token)?;
            let raw = serde_json::to_vec(&record)?;
            assert!(
                RuntimeCheckpoint::decode(&raw, &sha(&raw), &ctx, 200).is_err(),
                "accepted {field}"
            );
        }
        let raw = serde_json::to_vec(&init)?;
        let mut other = ctx.clone();
        other.owner_receipt_sha256 = h('e');
        assert!(RuntimeCheckpoint::decode(&raw, &sha(&raw), &other, 200).is_err());
        let mut other = ctx.clone();
        other.index_receipt_sha256 = h('e');
        assert!(RuntimeCheckpoint::decode(&raw, &sha(&raw), &other, 200).is_err());
        let mut invalid = ctx.clone();
        let mut initial_token = serde_json::to_value(&invalid.initial_revision)?;
        initial_token["epoch"] = serde_json::json!("f".repeat(32));
        invalid.initial_revision = serde_json::from_value(initial_token)?;
        assert!(invalid.validate().is_err());
        Ok(())
    }

    #[test]
    fn private_cas_conclusive_and_old_pin_refused() -> Result<()> {
        let f = Fixture::new()?;
        let next = f.next()?;
        let published = atomic_publish(
            &f.control,
            &f.rollout,
            &f.control_root,
            f.protected(),
            f.prior()?,
            next.clone(),
            || Ok(()),
            || Ok(200),
            || Ok(()),
        )?;
        assert_eq!(published.record, next);
        assert_eq!(published.sha256, sha(&f.bytes()?));
        assert_eq!(published.bytes, f.bytes()?);
        assert_ne!(published.identity, f.state_identity);
        assert!(f.prior().is_err()); // old independently pinned state cannot be re-used
        Ok(())
    }
    #[test]
    fn private_cas_refuses_pre_replace_failure_and_expiry() -> Result<()> {
        let f = Fixture::new()?;
        let next = f.next()?;
        assert!(
            atomic_publish(
                &f.control,
                &f.rollout,
                &f.control_root,
                f.protected(),
                f.prior()?,
                next.clone(),
                || anyhow::bail!("synthetic physical drift"),
                || Ok(200),
                || Ok(())
            )
            .is_err()
        );
        assert_eq!(f.bytes()?, f.approved_bytes);
        assert!(f.prior().is_ok());
        let samples = Cell::new(0);
        let result = atomic_publish(
            &f.control,
            &f.rollout,
            &f.control_root,
            f.protected(),
            f.prior()?,
            next,
            || Ok(()),
            || {
                let n = samples.replace(samples.get() + 1);
                Ok(if n == 0 { 200 } else { 400 })
            },
            || Ok(()),
        );
        assert!(result.is_err());
        assert_eq!(f.bytes()?, f.approved_bytes);
        assert!(f.prior().is_ok());
        Ok(())
    }
    #[test]
    fn private_cas_indeterminate_after_replace_never_adopts() -> Result<()> {
        let f = Fixture::new()?;
        let next = f.next()?;
        let error = atomic_publish(
            &f.control,
            &f.rollout,
            &f.control_root,
            f.protected(),
            f.prior()?,
            next.clone(),
            || Ok(()),
            || Ok(200),
            || anyhow::bail!("synthetic crash after replacement"),
        )
        .err()
        .context("missing indeterminate failure")?;
        assert!(error.to_string().contains("indeterminate"));
        assert_ne!(f.bytes()?, f.approved_bytes);
        assert!(f.prior().is_err()); // no retry with the old token
        // New bytes may be present, but no PublishedCurrent escaped and no
        // cold restart/owner API exists to adopt this unqualified image.
        assert_eq!(
            serde_json::from_slice::<RuntimeCheckpoint>(&f.bytes()?)?,
            next
        );
        Ok(())
    }
}
