//! Explicit local prepared-only entry, called with independently retained
//! current control and source observations. No owner, listener, ACK or
//! provider is opened. Only the exact pristine staging copy may change.
use super::*;
use crate::features::search_turso::{
    witness_contract::{GenesisSource, decode_pinned},
    witness_control_read::{ExpectedReservedControl, verify_consumed_control_locked},
    witness_control_record::Request as ConsumeRequest,
};
use serde::Deserialize;
use std::{
    io::Read,
    os::unix::fs::MetadataExt,
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "actual_runtime_checkpoint.rs"]
pub(in crate::db::native_import_origin) mod runtime_checkpoint;
pub(crate) use runtime_checkpoint::{
    ActualCommittedDispatch, ActualHealthArchiveRequest, ActualMembershipOperation,
    ActualProfileOperation, InitializedRuntimeOwner as ActualSyntheticRuntimeOwner,
    RetainedSyntheticRequest,
};

#[path = "actual_prepared_receipt.rs"]
mod prepared_receipt;
use prepared_receipt::{ClosedFiles, PreparedReceipt, ReceiptDestination, pin_closed};

#[path = "actual_admit_entry.rs"]
pub(in crate::db::native_import_origin) mod owner_genesis;
pub(crate) use owner_genesis::MockRuntimeAdmission;

/// The exact storage objects acquired and checked together by the existing
/// retained owner constructor. The handle is never reopened from a path and
/// the locks and stage reservation have the same owning lifetime as the DB.
/// Storage identity alone is not runtime admission or a v4 genesis permit.
struct RetainedOwnerStorage {
    db: turso::Database,
    rollout: StablePrivateOwnerLock,
    control: StablePrivateOwnerLock,
    reserved: ReservedReadOnlyCursedEvidence,
    req: PrepareRequest,
    prior: ConsumeRequest,
    checked: owner_genesis::runtime_verify::VerifiedRuntimeOwnerContext,
    index_receipt_sha256: String,
    index_output_root: crate::features::search_turso::witness_control_record::RootPin,
}

fn require_retained_plain_text_archive_config(
    storage: &RetainedOwnerStorage,
    config: &crate::config::Config,
) -> Result<(i64, i64, i64, i64, i64, i64)> {
    let meta = &storage.reserved.evidence.metadata.value;
    let floors = &storage.reserved.evidence.floors;
    ensure!(
        config.community.instance.id == meta.instance_id
            && config.managed_chat_ids().eq([meta.scope_chat_id])
            && config.chat_allows(meta.scope_chat_id, |c| c.ingest)
            && !config.chat_allows(meta.scope_chat_id, |c| c.moderation)
            && !config.new_user_audit_enabled
            && !config.community.moderation.qr_evidence_enabled
            && config.chat_retrieval_embeddings_enabled,
        "actual plain text archive config differs from sealed effect profile"
    );
    Ok((
        meta.scope_chat_id,
        floors.message,
        floors.edit,
        floors.retained_qr,
        floors.retained_shadow,
        floors.gemma2_generation,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareRequest {
    format: String,
    consume_request_raw: String,
    consume_request_sha256: String,
    consumed_state_identity: PrivateIdentity,
    consumed_state_sha256: String,
    consumed_state_bytes: u64,
    consumed_at: i64,
    // These are independently re-observed stopped-source facts under the
    // approved preparation request pin, not a local inference from v2.
    freeze_reobserved_at: i64,
    freeze_id: String,
    stop_fence_sha256: String,
    source_binding_sha256: String,
    original_quiesced: bool,
    staging_quiesced: bool,
    prepared_receipt_path: PathBuf,
    prepared_receipt_parent_identity: PrivateIdentity,
    original_target: PathBuf,
    staging_target: PathBuf,
    snapshot: PathBuf,
    native_manifest: PathBuf,
    sequences: PathBuf,
    floor_report: PathBuf,
    pins: PathBuf,
    profile_metadata: PathBuf,
    scope_audit: PathBuf,
    lexical_audit: PathBuf,
    vector_audit: PathBuf,
    lineage: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexRequest {
    format: String,
    prepare_request_path: PathBuf,
    prepare_request_sha256: String,
    prepared_receipt_identity: PrivateIdentity,
    prepared_receipt_sha256: String,
    freeze_reobserved_at: i64,
    freeze_id: String,
    stop_fence_sha256: String,
    original_quiesced: bool,
    staging_quiesced: bool,
    output_root: crate::features::search_turso::witness_control_record::RootPin,
    index_receipt_path: PathBuf,
    index_receipt_parent_identity: PrivateIdentity,
}

/// Strict independently pinned read-only context inspection. Unlike the
/// prepared entry, this deliberately has no consumed state or intent.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectRequest {
    format: String,
    instance: String,
    bot: i64,
    chat: i64,
    post_floor_pins_sha256: String,
    profile_metadata_sha256: String,
    lineage_sha256: String,
    original_quiesced: bool,
    staging_quiesced: bool,
    original_target: PathBuf,
    staging_target: PathBuf,
    snapshot: PathBuf,
    native_manifest: PathBuf,
    sequences: PathBuf,
    floor_report: PathBuf,
    pins: PathBuf,
    profile_metadata: PathBuf,
    scope_audit: PathBuf,
    lexical_audit: PathBuf,
    vector_audit: PathBuf,
    lineage: PathBuf,
}

pub(super) async fn inspect_from_file(request_path: &Path, approved_sha: &str) -> Result<String> {
    let raw = read_private_bounded(request_path, 16_384)?;
    let req: InspectRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        req.format == "anatase-inspect-initial-context-v1"
            && req.instance == "cursed"
            && req.bot > 0
            && req.chat < 0
            && req.original_quiesced
            && req.staging_quiesced,
        "independent inspection context refused"
    );
    let metadata = read_private_bounded(&req.profile_metadata, 16_384)?;
    let lineage = read_private_bounded(&req.lineage, 16_384)?;
    let scope = read_private_bounded(&req.scope_audit, 1_048_576)?;
    let lexical = read_private_bounded(&req.lexical_audit, 1_048_576)?;
    let vector = read_private_bounded(&req.vector_audit, 1_048_576)?;
    let inputs = PostFloorAuditInputs {
        snapshot: &req.snapshot,
        native_manifest: &req.native_manifest,
        sequences: &req.sequences,
        floor_report: &req.floor_report,
        target: &req.staging_target,
        pins: &req.pins,
        approved_pins_sha256: &req.post_floor_pins_sha256,
        target_quiesced: req.staging_quiesced,
    };
    let selected = SelectedScope {
        instance_id: &req.instance,
        bot_id: req.bot,
        chat_id: req.chat,
    };
    let supporting = EvidenceArtifacts {
        scope_audit: &scope,
        lexical_audit: &lexical,
        vector_audit: &vector,
    };
    let reserved = reserve_read_only_startup(
        &inputs,
        &req.original_target,
        &metadata,
        &req.profile_metadata_sha256,
        &selected,
        &supporting,
        LineageEvidence {
            raw: &lineage,
            approved_sha: &req.lineage_sha256,
        },
    )
    .await?;
    ensure!(
        reserved.evidence.metadata.value.source_database == "tg_ai_bot_cursedchat",
        "inspection source database mismatch"
    );
    reserved.reservation.revalidate()?;
    reserved
        .evidence
        .origin
        .require_same_quiescent_target_bytes(&req.original_target)?;
    reserved
        .evidence
        .origin
        .require_same_quiescent_target_bytes(&req.staging_target)?;
    // No writer, owner or proposal. The temporary staging lock is released
    // on return. A later preparation must independently revalidate everything.
    reserved
        .initial_fragments
        .inspection_digests(&reserved.evidence)
}

fn time_now() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    )?)
}

fn monotone_sample(last: &mut i64, current: i64) -> Result<i64> {
    ensure!(
        current >= *last,
        "preparation controller clock moved backwards"
    );
    *last = current;
    Ok(current)
}

fn read_private_bounded(path: &Path, max: usize) -> Result<Vec<u8>> {
    let identity = PrivateIdentity::regular(path)?;
    let mut file = fs::File::open(path)?;
    let opened = file.metadata()?;
    let path_meta = fs::symlink_metadata(path)?;
    ensure!(
        path_meta.file_type().is_file()
            && opened.file_type().is_file()
            && (opened.dev(), opened.ino(), opened.uid(), opened.len())
                == (
                    path_meta.dev(),
                    path_meta.ino(),
                    path_meta.uid(),
                    path_meta.len()
                )
            && PrivateIdentity::regular(path)? == identity
            && (1..=max as u64).contains(&opened.len()),
        "preparation evidence file changed or size rejected"
    );
    let mut bytes = Vec::new();
    (&mut file).take((max + 1) as u64).read_to_end(&mut bytes)?;
    let meta = fs::symlink_metadata(path)?;
    let fd = file.metadata()?;
    ensure!(
        bytes.len() as u64 == opened.len()
            && (opened.dev(), opened.ino(), opened.uid(), opened.len())
                == (meta.dev(), meta.ino(), meta.uid(), meta.len())
            && (opened.dev(), opened.ino(), opened.uid(), opened.len())
                == (fd.dev(), fd.ino(), fd.uid(), fd.len())
            && PrivateIdentity::regular(path)? == identity,
        "preparation evidence file changed"
    );
    Ok(bytes)
}

fn require_external_observation(
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    now: i64,
) -> Result<()> {
    ensure!(
        req.format == "anatase-prepare-consumed-genesis-v1"
            && req.freeze_id == prior.binding.freeze_id
            && req.stop_fence_sha256 == prior.source.stop_fence_sha256
            && valid_sha(&req.source_binding_sha256)
            && req.original_quiesced
            && req.staging_quiesced
            && req.consumed_at <= req.freeze_reobserved_at
            && req.freeze_reobserved_at <= now
            && req.freeze_reobserved_at >= prior.not_before
            && now < prior.expires_at
            && req.original_target.parent() == Some(prior.protected[0].path.as_path())
            && req.staging_target.parent() == Some(prior.protected[1].path.as_path()),
        "independent current frozen-source preparation observation rejected"
    );
    Ok(())
}

fn require_exact_origin(
    evidence: &ReadOnlyCursedStartupEvidence,
    source: &GenesisSource,
) -> Result<()> {
    let header = evidence.origin.header();
    let sequence = &evidence.origin.sequences().evidence;
    ensure!(
        evidence.source_compatible()
            && source.source_database == sequence.source_database
            && source.source_database_oid == sequence.source_database_oid
            && source.snapshot_id == header.snapshot_id
            && source.snapshot_rows_sha256 == header.rows_sha256
            && source.capture_seq == header.watermark_change_seq
            && source.wal_lsn == header.wal_lsn
            && source.sequence_manifest_sha256 == evidence.origin.sequence_manifest_file_sha256(),
        "consumed source and exact sealed origin differ"
    );
    // PG catalog/journal/stop-fence are independently approved external
    // facts in the exact source record; never equate them to a native schema
    // digest or infer them from the imported rows.
    Ok(())
}

fn require_live_stage(
    reservation: &StagingReservation,
    origin: &VerifiedCursedReadOnlyOrigin,
) -> Result<()> {
    reservation.lock.revalidate()?;
    ensure!(
        PrivateIdentity::directory(
            reservation
                .staging_target
                .parent()
                .context("missing staging parent")?
        )? == reservation.lineage.value.staging.root
            && PrivateIdentity::regular(&reservation.staging_target)?
                == reservation.lineage.value.staging.main
            && reservation.lock.root_identity() == reservation.lineage.value.staging.root
            && reservation.lock.lock_identity() == reservation.lineage.value.staging_owner_lock
            && TargetIdentity::inspect(&reservation.original_target)?
                == reservation.lineage.value.original,
        "live preparation path identity changed"
    );
    // Own staging WAL may change after the write transaction opens.
    // The independently pinned original remains quiescent and byte-exact.
    origin.require_same_quiescent_target_bytes(&reservation.original_target)
}

pub(super) async fn prepare_from_file(request_path: &Path, approved_sha: &str) -> Result<String> {
    prepare_or_index(request_path, approved_sha, None, None, None, None, None).await
}

pub(super) async fn verify_initialized_owner_from_file(
    request_path: &Path,
    approved_sha: &str,
) -> Result<String> {
    owner_genesis::runtime_verify::verify_from_file(request_path, approved_sha).await
}

pub(super) async fn mock_runtime_admit_from_file(
    request_path: &Path,
    approved_sha: &str,
) -> Result<String> {
    owner_genesis::runtime_verify::mock_admission::admit_from_file(request_path, approved_sha).await
}

pub(super) async fn index_from_file(request_path: &Path, approved_sha: &str) -> Result<String> {
    let raw = read_private_bounded(request_path, 16_384)?;
    let req: IndexRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        req.format == "anatase-index-prepared-genesis-v1"
            && req.original_quiesced
            && req.staging_quiesced,
        "invalid independently observed index request"
    );
    prepare_or_index(
        &req.prepare_request_path,
        &req.prepare_request_sha256,
        Some((&req, approved_sha)),
        None,
        None,
        None,
        None,
    )
    .await
}

enum LocalPreparationOutcome {
    Digest(String),
    Genesis(runtime_checkpoint::InitializedRuntimeOwner),
}
impl LocalPreparationOutcome {
    fn into_digest(self) -> Result<String> {
        match self {
            Self::Digest(digest) => Ok(digest),
            Self::Genesis(_) => anyhow::bail!("synthetic genesis cannot return digest authority"),
        }
    }
    fn into_genesis(self) -> Result<runtime_checkpoint::InitializedRuntimeOwner> {
        match self {
            Self::Genesis(owner) => Ok(owner),
            Self::Digest(_) => anyhow::bail!("synthetic genesis requires retained owner"),
        }
    }
}
async fn prepare_or_index(
    request_path: &Path,
    approved_sha: &str,
    index: Option<(&IndexRequest, &str)>,
    admission: Option<(&owner_genesis::AdmitGenesisRequest, &str)>,
    runtime: Option<(
        &owner_genesis::runtime_verify::RuntimeVerificationRequest,
        &str,
    )>,
    mock: Option<(
        &owner_genesis::runtime_verify::mock_admission::MockRuntimeAdmissionRequest,
        &str,
    )>,
    plain: Option<(
        &owner_genesis::runtime_verify::mock_admission::observed_plain::MockPlainGenesisRequest,
        &str,
    )>,
) -> Result<String> {
    prepare_or_index_inner(
        request_path,
        approved_sha,
        index,
        admission,
        runtime,
        mock,
        plain,
        owner_genesis::runtime_verify::mock_admission::RuntimeAdmissionWire::MockV3,
    )
    .await?
    .into_digest()
}

async fn prepare_or_index_inner(
    request_path: &Path,
    approved_sha: &str,
    index: Option<(&IndexRequest, &str)>,
    admission: Option<(&owner_genesis::AdmitGenesisRequest, &str)>,
    runtime: Option<(
        &owner_genesis::runtime_verify::RuntimeVerificationRequest,
        &str,
    )>,
    mock: Option<(
        &owner_genesis::runtime_verify::mock_admission::MockRuntimeAdmissionRequest,
        &str,
    )>,
    plain: Option<(
        &owner_genesis::runtime_verify::mock_admission::observed_plain::MockPlainGenesisRequest,
        &str,
    )>,
    wire: owner_genesis::runtime_verify::mock_admission::RuntimeAdmissionWire,
) -> Result<LocalPreparationOutcome> {
    ensure!(
        (admission.is_none() || index.is_some())
            && (runtime.is_none() || admission.is_some())
            && (mock.is_none() || runtime.is_some())
            && (plain.is_none() || mock.is_some())
            && (wire
                == owner_genesis::runtime_verify::mock_admission::RuntimeAdmissionWire::MockV3
                || (mock.is_some() && plain.is_none())),
        "owner initialization requires pinned offline index"
    );
    let raw = read_private_bounded(request_path, 16_384)?;
    let req: PrepareRequest = decode_pinned(&raw, approved_sha)?;
    let prior: ConsumeRequest = decode_pinned(
        req.consume_request_raw.as_bytes(),
        &req.consume_request_sha256,
    )?;
    if wire.is_genesis() {
        owner_genesis::runtime_verify::mock_admission::require_mock_network_none()?;
        wire.require_authored(&prior)?;
    }
    let mut last_time = time_now()?;
    require_external_observation(&req, &prior, last_time)?;
    let receipt_destination = if index.is_none() {
        Some(ReceiptDestination::new(
            &req.prepared_receipt_path,
            req.prepared_receipt_parent_identity,
            [
                &prior.rollout,
                &prior.control,
                &prior.protected[0],
                &prior.protected[1],
            ],
        )?)
    } else {
        None
    };
    // Outer rollout -> current control -> exact staging; all nonblocking.
    ensure!(
        PrivateIdentity::directory(&prior.rollout.path)? == prior.rollout.identity
            && PrivateIdentity::regular(&prior.rollout.path.join("owner.lock"))?
                == prior.rollout_lock_identity,
        "preparation rollout lock pin mismatch"
    );
    for root in [&prior.control, &prior.protected[0], &prior.protected[1]] {
        ensure!(
            prior.rollout.identity != root.identity
                && !prior.rollout.path.starts_with(&root.path)
                && !root.path.starts_with(&prior.rollout.path),
            "rollout/storage overlap"
        );
    }
    let rollout =
        StablePrivateOwnerLock::try_acquire(&prior.rollout.path)?.context("rollout busy")?;
    ensure!(
        rollout.root_identity() == prior.rollout.identity
            && rollout.lock_identity() == prior.rollout_lock_identity,
        "preparation rollout lock changed"
    );
    ensure!(
        PrivateIdentity::directory(&prior.control.path)? == prior.control.identity
            && PrivateIdentity::regular(&prior.control.path.join("owner.lock"))?
                == prior.control_lock_identity,
        "preparation current control lock pin mismatch"
    );
    let control =
        StablePrivateOwnerLock::try_acquire(&prior.control.path)?.context("control busy")?;
    let expected = ExpectedReservedControl {
        root_identity: prior.control.identity,
        lock_identity: prior.control_lock_identity,
        state_identity: req.consumed_state_identity,
        state_sha256: &req.consumed_state_sha256,
        state_bytes: req.consumed_state_bytes,
        binding: &prior.binding,
        generation: prior.generation,
        nonce: &prior.nonce,
        intent_sha256: &prior.intent_sha256,
        predecessor_sha256: &prior.genesis_sha256,
        not_before: prior.not_before,
        expires_at: prior.expires_at,
    };
    let mut compare_control = || -> Result<_> {
        rollout.revalidate()?;
        let now = monotone_sample(&mut last_time, time_now()?)?;
        require_external_observation(&req, &prior, now)?;
        if let Some((index, _)) = index {
            ensure!(
                index.freeze_id == req.freeze_id
                    && index.stop_fence_sha256 == req.stop_fence_sha256
                    && index.freeze_reobserved_at >= req.freeze_reobserved_at
                    && index.freeze_reobserved_at <= now,
                "independent post-prepare freeze observation rejected"
            );
        }
        if let Some((admission, _)) = admission {
            if let Some((runtime, _)) = runtime {
                runtime.verify_current_intent(&req, &prior, admission, now)?;
            } else {
                admission.verify_poller_observation(&req, &prior, now)?;
            }
        }
        let matched = verify_consumed_control_locked(
            &control,
            req.consume_request_raw.as_bytes(),
            &req.consume_request_sha256,
            &expected,
            now,
            req.consumed_at,
        )?;
        Ok((matched, now))
    };
    let (consumed, _) = compare_control()?;
    let metadata = read_private_bounded(&req.profile_metadata, 16_384)?;
    let lineage = read_private_bounded(&req.lineage, 16_384)?;
    let scope = read_private_bounded(&req.scope_audit, 1_048_576)?;
    let lexical = read_private_bounded(&req.lexical_audit, 1_048_576)?;
    let vector = read_private_bounded(&req.vector_audit, 1_048_576)?;
    let inputs = PostFloorAuditInputs {
        snapshot: &req.snapshot,
        native_manifest: &req.native_manifest,
        sequences: &req.sequences,
        floor_report: &req.floor_report,
        target: &req.staging_target,
        pins: &req.pins,
        approved_pins_sha256: &prior.binding.post_floor_pins_sha256,
        target_quiesced: req.staging_quiesced,
    };
    let selected = SelectedScope {
        instance_id: &prior.binding.instance,
        bot_id: prior.binding.bot,
        chat_id: prior.binding.chat,
    };
    let supporting = EvidenceArtifacts {
        scope_audit: &scope,
        lexical_audit: &lexical,
        vector_audit: &vector,
    };
    let prepared = if let Some((index, _)) = index {
        let raw = read_index_receipt(&req, index)?;
        let receipt: PreparedReceipt = decode_pinned(&raw, &index.prepared_receipt_sha256)?;
        verify_prepared_receipt(&receipt, &req, &prior, approved_sha, index)?;
        ensure!(
            serde_json::to_vec(&receipt)? == raw,
            "noncanonical prepared receipt"
        );
        Some(receipt)
    } else {
        None
    };
    let reserved = if let Some(receipt) = &prepared {
        let metadata = verify_metadata(
            &metadata,
            &prior.binding.profile_metadata_sha256,
            &selected,
            &supporting,
        )?;
        ensure!(
            inputs.approved_pins_sha256 == metadata.value.approved_post_floor_pins_sha256,
            "prepared profile pin mismatch"
        );
        let lineage = verify_lineage(
            &lineage,
            &prior.binding.lineage_sha256,
            &Binding::from_metadata(&metadata),
        )?;
        let reservation = StagingReservation::acquire_prepared(
            lineage,
            &req.original_target,
            &req.staging_target,
        )?;
        let actual_stage = pin_closed(&req.staging_target)?.1;
        if let Some((runtime, _)) = runtime {
            let (admission, _) = admission.context("missing owner initialization request")?;
            ensure!(
                actual_stage == runtime.read_owner(admission)?.staging,
                "initialized staged content mismatch"
            );
        } else {
            ensure!(
                actual_stage == receipt.staging,
                "prepared staged content mismatch"
            );
        }
        let original_inputs = PostFloorAuditInputs {
            target: &req.original_target,
            ..inputs
        };
        let origin = verify_cursed_read_only_origin_with_legacy(
            &original_inputs,
            selected.bot_id,
            selected.chat_id,
        )
        .await?;
        let evidence = bind_origin(origin, metadata)?;
        let initial_fragments =
            super::super::actual_initial_fragments::InitialAuthoredFragments::derive(
                &evidence,
                &reservation.lineage,
            )
            .await?;
        ReservedReadOnlyCursedEvidence {
            evidence,
            reservation,
            initial_fragments,
        }
    } else {
        reserve_read_only_startup(
            &inputs,
            &req.original_target,
            &metadata,
            &prior.binding.profile_metadata_sha256,
            &selected,
            &supporting,
            LineageEvidence {
                raw: &lineage,
                approved_sha: &prior.binding.lineage_sha256,
            },
        )
        .await?
    };
    require_exact_origin(&reserved.evidence, &prior.source)?;
    let external = super::super::actual_initial_fragments::IndependentExpectedWitnessFacts {
        source_binding_sha256: &req.source_binding_sha256,
        candidate: &prior.binding.candidate,
        image_sha256: &prior.binding.image_sha256,
        freeze_id: &prior.binding.freeze_id,
        revision_epoch: &prior.binding.epoch,
        generation: prior.generation,
        nonce: &prior.nonce,
        intent_sha256: &prior.intent_sha256,
        predecessor_sha256: &prior.genesis_sha256,
    };
    let local = reserved
        .initial_fragments
        .compare_expected_witness_context(&reserved.evidence, &prior.binding, external)?;
    let preparation = reserved.initial_fragments.consumed_preparation_binding(
        &reserved.evidence,
        &local,
        &consumed,
    )?;
    let origin = &reserved.evidence.origin;
    let original_pins: anatase_turso_migration::turso::post_floor::PostFloorPins = decode_pinned(
        &read_private_bounded(&req.pins, 16_384)?,
        &prior.binding.post_floor_pins_sha256,
    )?;
    let payload = origin.prepare_initial_payload(&req.snapshot).await?;
    compare_control()?;
    if let (Some((index, index_sha)), Some(receipt)) = (index, prepared) {
        ensure!(
            receipt.original.main == original_pins.main
                && receipt.original.wal == original_pins.wal,
            "prepared original content mismatch"
        );
        if let Some((admission, admission_sha)) = admission {
            let outcome = owner_genesis::admit_locked(
                admission,
                admission_sha,
                index,
                index_sha,
                &req,
                &prior,
                &reserved,
                &preparation,
                &payload,
                &receipt,
                &mut compare_control,
                runtime,
            )
            .await?;
            return match outcome {
                owner_genesis::OwnerOperationOutcome::Initialized(digest) => {
                    ensure!(
                        mock.is_none(),
                        "mock admission requires verified initialized owner"
                    );
                    Ok(LocalPreparationOutcome::Digest(digest))
                }
                owner_genesis::OwnerOperationOutcome::Verified(checked) => {
                    if let Some((mock, mock_sha)) = mock {
                        let (runtime, _) =
                            runtime.context("mock admission requires verified runtime context")?;
                        let (_, fresh_now) = compare_control()?;
                        drop(compare_control);
                        let admission =
                            owner_genesis::runtime_verify::mock_admission::consume_verified(
                                mock,
                                mock_sha,
                                runtime,
                                admission,
                                index,
                                req,
                                prior,
                                reserved,
                                preparation,
                                checked,
                                rollout,
                                control,
                                fresh_now,
                                plain,
                                wire,
                            )
                            .await?;
                        let admission = match admission {
                            owner_genesis::runtime_verify::mock_admission::RuntimeAdmissionOutcome::Mock(admission) => admission,
                            owner_genesis::runtime_verify::mock_admission::RuntimeAdmissionOutcome::Genesis(owner) =>
                                return Ok(LocalPreparationOutcome::Genesis(owner)),
                        };
                        let admission = std::sync::Arc::new(admission);
                        if plain.is_some() {
                            owner_genesis::runtime_verify::mock_admission::observed_plain::run_observed(admission).await.context("indeterminate synthetic observed effect; independently reconcile before retry").map(LocalPreparationOutcome::Digest)
                        } else {
                            crate::features::search_turso::native_revision::verify_mock_runtime_gate(admission).await.context("indeterminate mock runtime handoff; independently reconcile before retry").map(LocalPreparationOutcome::Digest)
                        }
                    } else {
                        checked
                            .comparison_digest()
                            .map(LocalPreparationOutcome::Digest)
                    }
                }
            };
        }
        return build_index_locked(
            index,
            index_sha,
            &req,
            &prior,
            &reserved,
            &preparation,
            &payload,
            &receipt,
            &mut compare_control,
        )
        .await
        .map(LocalPreparationOutcome::Digest);
    }
    let receipt_destination =
        receipt_destination.context("missing preparation receipt destination")?;
    reserved.reservation.revalidate()?;
    origin.require_same_quiescent_target_bytes(&req.original_target)?;
    origin.require_same_quiescent_target_bytes(&req.staging_target)?;
    let db = turso::Builder::new_local(
        req.staging_target
            .to_str()
            .context("invalid staging path")?,
    )
    .experimental_multiprocess_wal(false)
    .build()
    .await?;
    let mut conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    let prepared = async {
        require_live_stage(&reserved.reservation, origin)?;
        compare_control()?;
        let backfill = reserved
            .initial_fragments
            .prepare_composed_inner(
                &reserved.evidence,
                &tx,
                &payload,
                &preparation,
                #[cfg(test)]
                false,
            )
            .await?;
        let logical = reserved
            .initial_fragments
            .prepared_logical_facts_on(&reserved.evidence, &tx, &preparation, &backfill)
            .await?;
        // Never commit if source/control/expiry or output destination changed.
        require_live_stage(&reserved.reservation, origin)?;
        compare_control()?;
        receipt_destination.require_empty()?;
        Ok::<_, anyhow::Error>((backfill, logical))
    }
    .await;
    let (backfill, logical_before) = match prepared {
        Ok(value) => {
            tx.commit()
                .await
                .context("indeterminate prepared staging commit; reconcile before retry")?;
            value
        }
        Err(error) => {
            tx.rollback()
                .await
                .context("indeterminate staging rollback; reconcile before retry")?;
            return Err(error);
        }
    };
    drop(conn);
    drop(db);
    // Everything after a conclusive DB commit remains indeterminate on any
    // subsequent failure. Never retry by silently recreating a receipt.
    let published = async {
        require_live_stage(&reserved.reservation, origin)?;
        compare_control()?;
        let (identity_before, physical_before) = pin_closed(&req.staging_target)?;
        ensure!(
            identity_before.main == reserved.reservation.lineage.value.staging.main
                && identity_before.root == reserved.reservation.lineage.value.staging.root,
            "prepared staged identity changed"
        );
        // Reopen the exact closed staging copy read-only. Same typed source
        // overlay/legacy/floor and materialized state validation as bootstrap.
        let read_db = turso::Builder::new_local(
            req.staging_target
                .to_str()
                .context("invalid staging path")?,
        )
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
        let mut read_conn = read_db.connect()?;
        read_conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let read_tx = read_conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        let readback = reserved
            .initial_fragments
            .verify_closed_prepared_on(
                &reserved.evidence,
                &read_tx,
                &payload,
                &preparation,
                &backfill,
            )
            .await;
        let logical = match readback {
            Ok(facts) => {
                read_tx.commit().await?;
                facts
            }
            Err(error) => {
                read_tx.rollback().await?;
                return Err(error);
            }
        };
        drop(read_conn);
        drop(read_db);
        let (identity_after, physical_after) = pin_closed(&req.staging_target)?;
        ensure!(
            identity_before == identity_after
                && physical_before == physical_after
                && logical_before == logical,
            "prepared closed readback differs"
        );
        require_live_stage(&reserved.reservation, origin)?;
        let (_, checked_at) = compare_control()?;
        let receipt = PreparedReceipt {
            format: "anatase-prepared-initial-v1".into(),
            phase: "prepared_not_admitted".into(),
            prepare_request_sha256: approved_sha.into(),
            consumed_control_sha256: req.consumed_state_sha256.clone(),
            consumed_request_sha256: req.consume_request_sha256.clone(),
            binding: prior.binding.clone(),
            source: prior.source.clone(),
            generation: prior.generation,
            nonce: prior.nonce.clone(),
            intent_sha256: prior.intent_sha256.clone(),
            predecessor_sha256: prior.genesis_sha256.clone(),
            source_binding_sha256: req.source_binding_sha256.clone(),
            original_pins_sha256: prior.binding.post_floor_pins_sha256.clone(),
            original: ClosedFiles {
                main: original_pins.main,
                wal: original_pins.wal,
            },
            staging: physical_after,
            logical_state_sha256: sha(&serde_json::to_vec(&logical)?),
            logical,
            cursor_status: "not_ready".into(),
            cursor_sha256: None,
            index_status: "not_ready".into(),
            index_generation_sha256: None,
            owner_admitted: false,
            checked_at,
        };
        let raw = serde_json::to_vec(&receipt)?;
        let receipt_sha = receipt_destination.publish(&raw)?;
        // Both controller and stage reservations remain held through the
        // receipt sync/readback; expiry or a changed original refuses success.
        require_live_stage(&reserved.reservation, origin)?;
        compare_control()?;
        let (identity_final, physical_final) = pin_closed(&req.staging_target)?;
        ensure!(
            identity_final == identity_after && physical_final == receipt.staging,
            "prepared staged bytes changed during receipt publication"
        );
        // The last physical hash can itself cross the approved deadline.
        compare_control()?;
        Ok::<_, anyhow::Error>(receipt_sha)
    }
    .await;
    published.context("indeterminate prepared commit or receipt publication; independently reconcile before retry").map(LocalPreparationOutcome::Digest)
}

fn read_index_receipt(req: &PrepareRequest, index: &IndexRequest) -> Result<Vec<u8>> {
    let path = &req.prepared_receipt_path;
    let parent = path.parent().context("missing prepared receipt root")?;
    ensure!(
        path.file_name().and_then(|n| n.to_str()) == Some("prepared.json")
            && PrivateIdentity::directory(parent)? == req.prepared_receipt_parent_identity
            && PrivateIdentity::regular(path)? == index.prepared_receipt_identity,
        "prepared receipt identity changed"
    );
    let mut entries = fs::read_dir(parent)?;
    ensure!(
        entries
            .next()
            .transpose()?
            .is_some_and(|e| e.file_name() == "prepared.json")
            && entries.next().is_none(),
        "prepared receipt root changed"
    );
    let raw = read_private_bounded(path, 16_384)?;
    ensure!(
        PrivateIdentity::regular(path)? == index.prepared_receipt_identity
            && sha(&raw) == index.prepared_receipt_sha256,
        "prepared receipt pin mismatch"
    );
    Ok(raw)
}

fn verify_prepared_receipt(
    receipt: &PreparedReceipt,
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    approved_sha: &str,
    index: &IndexRequest,
) -> Result<()> {
    ensure!(
        receipt.format == "anatase-prepared-initial-v1"
            && receipt.phase == "prepared_not_admitted"
            && receipt.prepare_request_sha256 == approved_sha
            && receipt.consumed_control_sha256 == req.consumed_state_sha256
            && receipt.consumed_request_sha256 == req.consume_request_sha256
            && receipt.binding == prior.binding
            && receipt.source == prior.source
            && receipt.generation == prior.generation
            && receipt.nonce == prior.nonce
            && receipt.intent_sha256 == prior.intent_sha256
            && receipt.predecessor_sha256 == prior.genesis_sha256
            && receipt.source_binding_sha256 == req.source_binding_sha256
            && receipt.original_pins_sha256 == prior.binding.post_floor_pins_sha256
            && receipt.logical_state_sha256 == sha(&serde_json::to_vec(&receipt.logical)?)
            && receipt.cursor_status == "not_ready"
            && receipt.cursor_sha256.is_none()
            && receipt.index_status == "not_ready"
            && receipt.index_generation_sha256.is_none()
            && !receipt.owner_admitted
            && receipt.checked_at >= req.freeze_reobserved_at
            && receipt.checked_at <= index.freeze_reobserved_at
            && receipt.checked_at < prior.expires_at,
        "prepared receipt context, phase or logical digest differs"
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn build_index_locked(
    index: &IndexRequest,
    index_sha: &str,
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    reserved: &ReservedReadOnlyCursedEvidence,
    preparation: &super::super::actual_initial_fragments::InitialPreparationBinding,
    payload: &anatase_turso_migration::turso::post_floor::InitialPayloadProof,
    receipt: &PreparedReceipt,
    compare_control: &mut impl FnMut() -> Result<(
        crate::features::search_turso::witness_control_read::ConsumedControlMatch,
        i64,
    )>,
) -> Result<String> {
    use crate::features::search_turso::{
        readiness::{ShadowPin, build_checked_prepared_index},
        witness_control_record::RootPin,
    };
    let prepared_root = RootPin {
        path: req
            .prepared_receipt_path
            .parent()
            .context("missing prepared root")?
            .to_owned(),
        identity: req.prepared_receipt_parent_identity,
    };
    for root in [
        &prior.rollout,
        &prior.control,
        &prior.protected[0],
        &prior.protected[1],
    ] {
        ensure!(
            prepared_root.identity != root.identity
                && !prepared_root.path.starts_with(&root.path)
                && !root.path.starts_with(&prepared_root.path),
            "prepared receipt root overlaps protected input"
        );
    }
    let roots = [
        &prior.rollout,
        &prior.control,
        &prior.protected[0],
        &prior.protected[1],
        &prepared_root,
    ];
    for root in roots {
        ensure!(
            index.output_root.identity != root.identity
                && !index.output_root.path.starts_with(&root.path)
                && !root.path.starts_with(&index.output_root.path),
            "offline index root overlaps protected input"
        );
    }
    let output_root = &index.output_root.path;
    ensure!(
        PrivateIdentity::directory(output_root)? == index.output_root.identity
            && fs::read_dir(output_root)?.next().is_none(),
        "offline index output root not empty or changed"
    );
    let dest = ReceiptDestination::new_named(
        &index.index_receipt_path,
        index.index_receipt_parent_identity,
        &[
            &prior.rollout,
            &prior.control,
            &prior.protected[0],
            &prior.protected[1],
            &prepared_root,
            &index.output_root,
        ],
        "index.json",
    )?;
    let origin = &reserved.evidence.origin;
    let (stage_identity, stage_before) = pin_closed(&req.staging_target)?;
    ensure!(
        stage_before == receipt.staging,
        "prepared stage changed before index"
    );
    let check_inputs = || -> Result<()> {
        require_live_stage(&reserved.reservation, origin)?;
        let (identity, physical) = pin_closed(&req.staging_target)?;
        ensure!(
            identity == stage_identity
                && physical == receipt.staging
                && PrivateIdentity::directory(output_root)? == index.output_root.identity,
            "prepared stage or index root changed"
        );
        read_index_receipt(req, index)?;
        Ok(())
    };
    check_inputs()?;
    compare_control()?;
    let native = turso::Builder::new_local(
        req.staging_target
            .to_str()
            .context("invalid staging path")?,
    )
    .experimental_multiprocess_wal(false)
    .read_only(true)
    .build()
    .await?;
    let mut conn = native.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    let checked = reserved
        .initial_fragments
        .verify_closed_prepared_on(
            &reserved.evidence,
            &tx,
            payload,
            preparation,
            &receipt.logical.backfill_sha256,
        )
        .await;
    let logical = match checked {
        Ok(facts) => {
            tx.commit().await?;
            facts
        }
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    };
    drop(conn);
    ensure!(
        logical == receipt.logical,
        "prepared logical readback mismatch"
    );
    compare_control()?;
    dest.require_empty()?;
    let meta = &reserved.evidence.metadata.value;
    let pin = ShadowPin {
        instance_id: meta.instance_id.clone(),
        scope_chat_id: meta.scope_chat_id,
        snapshot_id: meta.snapshot_id.clone(),
        capture_seq: meta.capture_seq,
        public_metadata: true,
        gemma2_model: Some(meta.chat_embedding_model.clone()),
        pg_lexical_profile: Some(meta.lexical.clone()),
    };
    // Existing actual native builder and full source verifier. No runtime
    // revision gate or Ready manifest: this is only an offline artifact.
    let generation = build_checked_prepared_index(&native, output_root, &pin).await?;
    drop(native);
    ensure!(
        generation.message_count == meta.scoped_messages,
        "offline index scope count mismatch"
    );
    let generation_dir = generation
        .index_path
        .parent()
        .context("missing offline index directory")?;
    ensure!(
        generation_dir.parent() == Some(output_root.as_path()),
        "offline index escaped output root"
    );
    // The unique generation belongs to this invocation. Any later failure
    // leaves it unpublished; never infer readiness from its mere presence.
    use std::os::unix::fs::PermissionsExt;
    for entry in fs::read_dir(generation_dir)? {
        let entry = entry?;
        ensure!(
            entry.file_type()?.is_file() && entry.metadata()?.nlink() == 1,
            "unexpected offline generated path"
        );
        let name = entry.file_name();
        ensure!(
            name == "search.db" || name == "search.db-wal",
            "unexpected index file"
        );
        fs::set_permissions(entry.path(), fs::Permissions::from_mode(0o600))?;
        fs::File::open(entry.path())?.sync_all()?;
    }
    fs::File::open(generation_dir)?.sync_all()?;
    fs::File::open(output_root)?.sync_all()?;
    let (index_identity, physical) = pin_closed(&generation.index_path)?;
    let check_output = || -> Result<()> {
        let mut entries = fs::read_dir(output_root)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|entry| entry.path().as_path() == generation_dir)
                && entries.next().is_none(),
            "index output root changed"
        );
        let names = fs::read_dir(generation_dir)?
            .map(|e| Ok::<_, std::io::Error>(e?.file_name()))
            .collect::<std::io::Result<BTreeSet<_>>>()?;
        let mut expected = BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if physical.wal.is_some() {
            expected.insert(std::ffi::OsString::from("search.db-wal"));
        }
        ensure!(
            names == expected
                && pin_closed(&generation.index_path)?
                    == (
                        index_identity.clone(),
                        ClosedFiles {
                            main: physical.main.clone(),
                            wal: physical.wal.clone()
                        }
                    ),
            "offline index closed files changed"
        );
        Ok(())
    };
    check_output()?;
    let content_digest = generation
        .native_content_digest
        .context("missing offline native content digest")?;
    check_inputs()?;
    let (_, checked_at) = compare_control()?;
    let record = serde_json::json!({"format":"anatase-prepared-offline-index-v1", "phase":"index_built_not_admitted",
        "index_request_sha256":index_sha, "prepared_receipt_sha256":index.prepared_receipt_sha256,
        "prepare_request_sha256":index.prepare_request_sha256, "consumed_control_sha256":req.consumed_state_sha256,
        "source_binding_sha256":receipt.source_binding_sha256, "schema_program_sha256":prior.binding.schema_program_sha256,
        "revision_epoch":prior.binding.epoch, "revision":0, "prepared_logical_sha256":receipt.logical_state_sha256,
        "native_content_sha256":content_digest, "scoped_messages":generation.message_count, "index_path":generation.index_path,
        "index":physical, "index_status":"offline_verified_not_serving", "cursor_status":"not_ready", "cursor_sha256":null, "owner_admitted":false, "checked_at":checked_at});
    let raw = serde_json::to_vec(&record)?;
    let digest = dest.publish(&raw)?;
    check_inputs()?;
    compare_control()?;
    check_output()?;
    // The full index hash may be slow. Sample current control/time only
    // after the final physical check before reporting success.
    compare_control()?;
    Ok(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_prepare_clock_refuses_backwards_samples() -> Result<()> {
        let mut last = 100;
        assert_eq!(monotone_sample(&mut last, 100)?, 100);
        assert_eq!(monotone_sample(&mut last, 101)?, 101);
        assert!(monotone_sample(&mut last, 100).is_err());
        assert_eq!(last, 101);
        assert_eq!(monotone_sample(&mut last, 102)?, 102);
        Ok(())
    }

    #[test]
    fn actual_prepare_request_has_no_default_freeze_or_current_control_pin() -> Result<()> {
        // Shape-only synthetic metadata. No actual source or freeze, and
        // this fixture intentionally never reaches any path or writer.
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let id = PrivateIdentity::directory(&root)?;
        let mut complete = serde_json::json!({
            "format":"anatase-prepare-consumed-genesis-v1",
            "consume_request_raw":"not actual evidence", "consume_request_sha256":"0".repeat(64),
            "consumed_state_identity":id,"consumed_state_sha256":"0".repeat(64),
            "consumed_state_bytes":1,"consumed_at":100,"freeze_reobserved_at":100,
            "freeze_id":"0".repeat(64),"stop_fence_sha256":"0".repeat(64),
            "source_binding_sha256":"0".repeat(64),"original_quiesced":true,"staging_quiesced":true,
            "prepared_receipt_path":root,"prepared_receipt_parent_identity":id,
            "original_target":root,"staging_target":root,"snapshot":root,"native_manifest":root,
            "sequences":root,"floor_report":root,"pins":root,"profile_metadata":root,
            "scope_audit":root,"lexical_audit":root,"vector_audit":root,"lineage":root,
        });
        // Only syntax is well-formed; the exact external state and all
        // source checks would refuse these synthetic placeholders.
        assert!(serde_json::from_value::<PrepareRequest>(complete.clone()).is_ok());
        for field in [
            "freeze_reobserved_at",
            "freeze_id",
            "stop_fence_sha256",
            "original_quiesced",
            "staging_quiesced",
            "consumed_state_sha256",
            "consumed_state_identity",
            "consume_request_sha256",
            "source_binding_sha256",
            "prepared_receipt_path",
            "prepared_receipt_parent_identity",
        ] {
            let removed = complete.as_object_mut().unwrap().remove(field).unwrap();
            assert!(serde_json::from_value::<PrepareRequest>(complete.clone()).is_err());
            complete
                .as_object_mut()
                .unwrap()
                .insert(field.to_string(), removed);
        }
        Ok(())
    }

    #[test]
    fn actual_index_request_requires_every_external_pin_and_fresh_observation() -> Result<()> {
        let d = tempfile::tempdir()?;
        let root = d.path().canonicalize()?;
        let identity = PrivateIdentity::directory(&root)?;
        let h = "1".repeat(64);
        let mut complete = serde_json::json!({"format":"anatase-index-prepared-genesis-v1",
            "prepare_request_path":root.join("prepare.json"), "prepare_request_sha256":h,
            "prepared_receipt_identity":identity, "prepared_receipt_sha256":h,
            "freeze_reobserved_at":100, "freeze_id":h, "stop_fence_sha256":h,
            "original_quiesced":true,"staging_quiesced":true,
            "output_root":{"path":root,"identity":identity},
            "index_receipt_path":root.join("index.json"),"index_receipt_parent_identity":identity});
        assert!(serde_json::from_value::<IndexRequest>(complete.clone()).is_ok());
        let keys = complete
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for field in keys {
            let removed = complete.as_object_mut().unwrap().remove(&field).unwrap();
            assert!(
                serde_json::from_value::<IndexRequest>(complete.clone()).is_err(),
                "missing {field}"
            );
            complete.as_object_mut().unwrap().insert(field, removed);
        }
        complete["owner_admitted"] = serde_json::json!(true);
        assert!(serde_json::from_value::<IndexRequest>(complete).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn actual_index_entry_refuses_absent_request() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let absent = dir
            .path()
            .canonicalize()?
            .join("missing-index-request.json");
        assert!(index_from_file(&absent, &"0".repeat(64)).await.is_err());
        assert!(!absent.exists());
        Ok(())
    }

    #[tokio::test]
    async fn actual_prepare_entry_refuses_absent_explicit_request() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let absent = dir.path().canonicalize()?.join("missing-request.json");
        assert!(prepare_from_file(&absent, &"0".repeat(64)).await.is_err());
        assert!(!absent.exists());
        Ok(())
    }
    /// Exact separately generated compatible synthetic source only. This
    /// runs the real read-only inspection (not a prepared commit), and
    /// refuses any changed request or actual source bytes.
    #[tokio::test]
    #[ignore = "requires fresh independently pinned compatible synthetic fixture"]
    async fn synthetic_compatible_source_inspection() -> Result<()> {
        let path = PathBuf::from(
            std::env::var_os("ANATASE_TEST_COMPATIBLE_INSPECTION_REQUEST")
                .context("missing synthetic inspection request path")?,
        );
        let result = inspect_from_file(
            &path,
            "278b9c7087c199218eec7ebb6e4199ac45fa14a8570de80d66f9546cad6d7b5c",
        )
        .await?;
        let value: serde_json::Value = serde_json::from_str(&result)?;
        assert_eq!(value["format"], "anatase-local-preparation-inspection-v1");
        assert_eq!(
            value["post_floor_pins_sha256"],
            "5ff482110ab8d27ebceabe73393a4030d57d778e170c9cc8dff0a1aa0a704106"
        );
        assert_eq!(
            value["profile_metadata_sha256"],
            "041d8fdb68c549df6bb094f962816bc9bd41c8ec4c448f52444f3b9b599f35c7"
        );
        assert_eq!(
            value["lineage_sha256"],
            "be77fa50ab4d3b0da80d00322dff0bc29ffdc74316dbe5d7f1f3c81c7e895284"
        );
        for key in ["source_binding_sha256", "schema_program_sha256"] {
            assert!(value[key].as_str().is_some_and(valid_sha));
        }
        assert_eq!(value.as_object().unwrap().len(), 6);
        Ok(())
    }
}

#[cfg(unix)]
pub(super) async fn mock_runtime_plain_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    owner_genesis::runtime_verify::mock_admission::observed_plain::run_from_file(
        request,
        approved_sha,
    )
    .await
}

#[cfg(unix)]
pub(super) async fn mock_runtime_plain_final_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    owner_genesis::runtime_verify::mock_admission::observed_plain::run_final_from_file(
        request,
        approved_sha,
    )
    .await
}
