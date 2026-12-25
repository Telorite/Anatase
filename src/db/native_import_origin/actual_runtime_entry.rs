//! Explicit read-only verification of the initialized-but-not-serving owner.
//! No runtime admission state, listener, Ready manifest, or transport permit.
//! The independently pinned approval is verification-only; actual one-use
//! runtime admission/owner factory remains a distinct future controller gate.
use super::*;

#[path = "actual_mock_admission.rs"]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) mod mock_admission;
pub(crate) use mock_admission::MockRuntimeAdmission;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct RuntimeVerificationRequest
{
    format: String,
    admission_request_path: PathBuf,
    admission_request_sha256: String,
    owner_receipt_identity: PrivateIdentity,
    owner_receipt_sha256: String,
    runtime_intent_path: PathBuf,
    runtime_intent_identity: PrivateIdentity,
    runtime_intent_parent_identity: PrivateIdentity,
    runtime_intent_sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct OwnerInitializedReceipt
{
    format: String,
    phase: String,
    admission_request_sha256: String,
    poller_observation_sha256: String,
    index_receipt_sha256: String,
    prepared_receipt_sha256: String,
    consumed_control_sha256: String,
    binding: crate::features::search_turso::witness_contract::Binding,
    source: GenesisSource,
    generation: u64,
    nonce: String,
    intent_sha256: String,
    predecessor_sha256: String,
    source_binding_sha256: String,
    profile_digest_sha256: String,
    legacy_count: i64,
    legacy_digest_sha256: String,
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) staging:
        ClosedFiles,
    index_path: PathBuf,
    index: ClosedFiles,
    prepared_logical_sha256: String,
    index_status: String,
    cursor_status: String,
    cursor_sha256: String,
    cursor_next_offset: i64,
    cursor_serial: i64,
    owner_initialized: bool,
    owner_admitted: bool,
    checked_at: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RuntimeIntent {
    format: String,
    purpose: String,
    binding: crate::features::search_turso::witness_contract::Binding,
    source: GenesisSource,
    generation: u64,
    nonce: String,
    initialization_nonce: String,
    initialization_intent_sha256: String,
    predecessor_sha256: String,
    admission_request_sha256: String,
    owner_receipt_sha256: String,
    index_receipt_sha256: String,
    prepared_receipt_sha256: String,
    consumed_control_sha256: String,
    poller_observation_sha256: String,
    old_poller_fence_sha256: String,
    sequence_domain_sha256: String,
    source_binding_sha256: String,
    profile_digest_sha256: String,
    cursor_sha256: String,
    old_poller_stopped: bool,
    no_inflight_requests: bool,
    original_quiesced: bool,
    staging_quiesced: bool,
    observed_at: i64,
    expires_at: i64,
}

fn singleton_private_parent(path: &Path, identity: PrivateIdentity, filename: &str) -> Result<()> {
    let parent = path
        .parent()
        .context("missing runtime verification parent")?;
    ensure!(
        path.file_name().and_then(|n| n.to_str()) == Some(filename)
            && PrivateIdentity::directory(parent)? == identity,
        "runtime verification evidence root mismatch"
    );
    let mut entries = fs::read_dir(parent)?;
    ensure!(
        entries
            .next()
            .transpose()?
            .is_some_and(|e| e.file_name() == filename)
            && entries.next().is_none(),
        "runtime verification evidence directory changed"
    );
    Ok(())
}

impl RuntimeVerificationRequest {
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn read_owner(
        &self,
        admit: &AdmitGenesisRequest,
    ) -> Result<OwnerInitializedReceipt> {
        singleton_private_parent(
            &admit.owner_receipt_path,
            admit.owner_receipt_parent_identity,
            "owner.json",
        )?;
        let raw = read_pinned(
            &admit.owner_receipt_path,
            self.owner_receipt_identity,
            &self.owner_receipt_sha256,
        )?;
        let record: OwnerInitializedReceipt = decode_pinned(&raw, &self.owner_receipt_sha256)?;
        ensure!(
            serde_json::to_vec(&serde_json::to_value(&record)?)? == raw,
            "noncanonical initialized owner receipt"
        );
        Ok(record)
    }

    fn read_intent(&self) -> Result<RuntimeIntent> {
        singleton_private_parent(
            &self.runtime_intent_path,
            self.runtime_intent_parent_identity,
            "runtime-intent.json",
        )?;
        let raw = read_pinned(
            &self.runtime_intent_path,
            self.runtime_intent_identity,
            &self.runtime_intent_sha256,
        )?;
        decode_pinned(&raw, &self.runtime_intent_sha256)
    }

    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn verify_current_intent(
        &self,
        req: &PrepareRequest,
        prior: &ConsumeRequest,
        admit: &AdmitGenesisRequest,
        now: i64,
    ) -> Result<()> {
        let p = admit.verify_poller_observation(req, prior, now)?;
        let intent = self.read_intent()?;
        ensure!(
            intent.format == "anatase-verify-owner-runtime-intent-v1"
                && intent.purpose == "verify_only_not_admitted"
                && intent.binding == prior.binding
                && intent.source == prior.source
                && intent.generation == prior.generation
                && intent.generation == 1
                && valid_sha(&intent.nonce)
                && intent.nonce != prior.nonce
                && intent.initialization_nonce == prior.nonce
                && intent.initialization_intent_sha256 == prior.intent_sha256
                && intent.predecessor_sha256 == prior.genesis_sha256
                && intent.admission_request_sha256 == self.admission_request_sha256
                && intent.owner_receipt_sha256 == self.owner_receipt_sha256
                && intent.index_receipt_sha256 == admit.index_receipt_sha256
                && intent.consumed_control_sha256 == req.consumed_state_sha256
                && intent.poller_observation_sha256 == admit.poller_observation_sha256
                && intent.old_poller_fence_sha256 == p.old_poller_fence_sha256
                && intent.sequence_domain_sha256 == p.sequence_domain_sha256
                && intent.source_binding_sha256 == req.source_binding_sha256
                && intent.profile_digest_sha256 == p.profile_digest_sha256
                && intent.cursor_sha256 == p.expected_cursor_sha256
                && valid_sha(&intent.prepared_receipt_sha256)
                && intent.old_poller_stopped
                && intent.no_inflight_requests
                && intent.original_quiesced
                && intent.staging_quiesced
                && intent.observed_at >= p.observed_at
                && intent.observed_at <= now
                && now < intent.expires_at
                && intent.expires_at <= p.expires_at
                && intent.expires_at <= prior.expires_at
                && intent
                    .expires_at
                    .checked_sub(intent.observed_at)
                    .is_some_and(|n| (1..=300).contains(&n)),
            "runtime verification-only intent context or expiry rejected"
        );
        Ok(())
    }

    pub(super) fn check_distinct_roots(
        &self,
        admit: &AdmitGenesisRequest,
        roots: &[&RootPin],
    ) -> Result<()> {
        let owner = RootPin {
            path: admit
                .owner_receipt_path
                .parent()
                .context("owner receipt parent")?
                .to_owned(),
            identity: admit.owner_receipt_parent_identity,
        };
        let intent = RootPin {
            path: self
                .runtime_intent_path
                .parent()
                .context("intent parent")?
                .to_owned(),
            identity: self.runtime_intent_parent_identity,
        };
        let all = roots
            .iter()
            .copied()
            .chain([&owner, &intent])
            .collect::<Vec<_>>();
        for (i, a) in all.iter().enumerate() {
            for b in &all[i + 1..] {
                ensure!(
                    a.identity != b.identity
                        && !a.path.starts_with(&b.path)
                        && !b.path.starts_with(&a.path),
                    "runtime verification roots overlap"
                );
            }
        }
        Ok(())
    }
}

/// Private verified observation of the exact initialized owner only. Future
/// factory must independently acquire actual one-use admission authority and
/// use the same live handle/locks; this value or its digest is not that.
pub(in crate::db::native_import_origin) struct VerifiedRuntimeOwnerContext {
    cursor_identity: CursorIdentity,
    cursor_sha256: [u8; 32],
    owner_receipt_sha256: String,
    runtime_intent_sha256: String,
    verification_request_sha256: String,
    revision_sha256: String,
    initial_revision: crate::features::search_turso::native_revision::RevisionToken,
    verified: VerifiedDiscovery,
    stage_identity: TargetIdentity,
    stage_files: ClosedFiles,
    index_identity: TargetIdentity,
    index_path: PathBuf,
    index_files: ClosedFiles,
}
impl VerifiedRuntimeOwnerContext {
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn index_path(
        &self,
    ) -> &Path {
        &self.index_path
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn owner_receipt_sha256(
        &self,
    ) -> &str {
        &self.owner_receipt_sha256
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn initial_revision(
        &self,
    ) -> &crate::features::search_turso::native_revision::RevisionToken {
        &self.initial_revision
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn stage_pin(
        &self,
    ) -> (&TargetIdentity, &ClosedFiles) {
        (&self.stage_identity, &self.stage_files)
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn index_pin(
        &self,
    ) -> (&TargetIdentity, &ClosedFiles) {
        (&self.index_identity, &self.index_files)
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn verified_discovery(
        &self,
    ) -> &VerifiedDiscovery {
        &self.verified
    }
    pub(in crate::db::native_import_origin) fn cursor_identity(&self) -> &CursorIdentity {
        &self.cursor_identity
    }
    pub(in crate::db::native_import_origin) fn cursor_sha256(&self) -> &[u8; 32] {
        &self.cursor_sha256
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn comparison_digest(
        &self,
    ) -> Result<String> {
        Ok(sha(&serde_json::to_vec(&(
            "anatase-runtime-owner-verified-not-admitted-v1",
            &self.owner_receipt_sha256,
            &self.runtime_intent_sha256,
            &self.verification_request_sha256,
            &self.revision_sha256,
            hex(&self.cursor_sha256),
        ))?))
    }
}

pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn verify_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<String> {
    let raw = read_private_bounded(path, 16_384)?;
    let request: RuntimeVerificationRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        request.format == "anatase-verify-owner-genesis-v1",
        "invalid owner verification request"
    );
    let raw = read_private_bounded(&request.admission_request_path, 16_384)?;
    let admit: AdmitGenesisRequest = decode_pinned(&raw, &request.admission_request_sha256)?;
    ensure!(
        admit.format == "anatase-admit-prepared-genesis-v1",
        "invalid owner initialization request"
    );
    let raw = read_private_bounded(&admit.index_request_path, 16_384)?;
    let index: IndexRequest = decode_pinned(&raw, &admit.index_request_sha256)?;
    ensure!(
        index.format == "anatase-index-prepared-genesis-v1"
            && index.original_quiesced
            && index.staging_quiesced,
        "invalid offline index request"
    );
    prepare_or_index(
        &index.prepare_request_path,
        &index.prepare_request_sha256,
        Some((&index, &admit.index_request_sha256)),
        Some((&admit, &request.admission_request_sha256)),
        Some((&request, approved_sha)),
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn verify_locked(
    runtime: &RuntimeVerificationRequest,
    verification_request_sha: &str,
    admit: &AdmitGenesisRequest,
    admission_sha: &str,
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    reserved: &ReservedReadOnlyCursedEvidence,
    preparation: &InitialPreparationBinding,
    payload: &InitialPayloadProof,
    prepared: &PreparedReceipt,
    record: &IndexReceipt,
    index: &IndexRequest,
    stage_identity: &TargetIdentity,
    stage_files: &ClosedFiles,
    check_inputs: &impl Fn() -> Result<()>,
    compare_control: &mut impl FnMut() -> Result<(
        crate::features::search_turso::witness_control_read::ConsumedControlMatch,
        i64,
    )>,
) -> Result<VerifiedRuntimeOwnerContext> {
    check_inputs()?;
    let (_, now) = compare_control()?;
    let receipt = runtime.read_owner(admit)?;
    let p = admit.verify_poller_observation(req, prior, now)?;
    let intent = runtime.read_intent()?;
    let verified = verified_discovery(prior, req, &reserved.evidence.origin, &p)?;
    let (identity, legacy_count, legacy_digest, _, cursor) = verified.row_facts();
    ensure!(
        receipt.format == "anatase-owner-initialized-genesis-v1"
            && receipt.phase == "owner_initialized_not_serving"
            && receipt.admission_request_sha256 == admission_sha
            && receipt.poller_observation_sha256 == admit.poller_observation_sha256
            && receipt.index_receipt_sha256 == admit.index_receipt_sha256
            && receipt.prepared_receipt_sha256 == index.prepared_receipt_sha256
            && intent.prepared_receipt_sha256 == index.prepared_receipt_sha256
            && receipt.consumed_control_sha256 == req.consumed_state_sha256
            && receipt.binding == prior.binding
            && receipt.source == prior.source
            && receipt.generation == prior.generation
            && receipt.nonce == prior.nonce
            && receipt.intent_sha256 == prior.intent_sha256
            && receipt.predecessor_sha256 == prior.genesis_sha256
            && receipt.source_binding_sha256 == req.source_binding_sha256
            && receipt.profile_digest_sha256 == hex(&identity.profile_digest)
            && receipt.legacy_count == legacy_count
            && receipt.legacy_digest_sha256 == hex(&legacy_digest)
            && receipt.staging == *stage_files
            && receipt.index_path == record.index_path
            && receipt.index == record.index
            && receipt.prepared_logical_sha256 == prepared.logical_state_sha256
            && receipt.index_status == "offline_verified_not_serving"
            && receipt.cursor_status == "discovery_initialized_not_permitted"
            && receipt.cursor_sha256 == hex(&cursor)
            && receipt.cursor_sha256 == intent.cursor_sha256
            && receipt.cursor_next_offset == 0
            && receipt.cursor_serial == 0
            && receipt.owner_initialized
            && !receipt.owner_admitted
            && receipt.checked_at >= record.checked_at
            && receipt.checked_at >= p.observed_at
            && receipt.checked_at <= intent.observed_at
            && receipt.checked_at < p.expires_at,
        "initialized owner receipt/runtime verification context mismatch"
    );
    let db = turso::Builder::new_local(
        req.staging_target
            .to_str()
            .context("invalid initialized stage path")?,
    )
    .experimental_multiprocess_wal(false)
    .read_only(true)
    .build()
    .await?;
    let mut conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    let checked = async {
        let logical = reserved
            .initial_fragments
            .verify_initialized_logical_on(
                &reserved.evidence,
                &tx,
                payload,
                preparation,
                &prepared.logical.backfill_sha256,
            )
            .await?;
        ensure!(
            logical == prepared.logical
                && actual_cursor::verify_initialized_discovery_on(&tx, &verified).await? == cursor,
            "initialized owner closed logical/cursor mismatch"
        );
        let (revision, token) = reserved
            .initial_fragments
            .verify_initialized_revision_gate_on(
                &reserved.evidence,
                &tx,
                preparation,
                &runtime.owner_receipt_sha256,
                &verified,
            )
            .await?;
        ensure!(
            valid_sha(&revision),
            "invalid actual revision comparison digest"
        );
        Ok::<_, anyhow::Error>((revision, token))
    }
    .await;
    let (revision_sha256, initial_revision) = match checked {
        Ok(revision) => {
            tx.commit().await?;
            revision
        }
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    };
    drop(conn);
    drop(db);
    check_inputs()?;
    let (current_id, current_files) = pin_closed(&req.staging_target)?;
    ensure!(
        &current_id == stage_identity
            && &current_files == stage_files
            && runtime.read_owner(admit)?.staging == current_files,
        "initialized stage or owner receipt changed during verification"
    );
    compare_control()?;
    let (index_identity, index_files) = pin_closed(&record.index_path)?;
    ensure!(
        index_files == record.index,
        "offline index changed during final runtime verification"
    );
    let context = VerifiedRuntimeOwnerContext {
        cursor_identity: identity,
        cursor_sha256: cursor,
        owner_receipt_sha256: runtime.owner_receipt_sha256.clone(),
        runtime_intent_sha256: runtime.runtime_intent_sha256.clone(),
        verification_request_sha256: verification_request_sha.to_owned(),
        revision_sha256,
        initial_revision,
        verified,
        stage_identity: current_id,
        stage_files: current_files,
        index_path: record.index_path.clone(),
        index_identity,
        index_files,
    };
    // Last physical index hash follows the previous compare; check time again.
    compare_control()?;
    Ok(context)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn runtime_verification_request_requires_separate_owner_intent_pins() -> Result<()> {
        let d = tempfile::tempdir()?;
        let root = d.path().canonicalize()?;
        let id = PrivateIdentity::directory(&root)?;
        let h = "1".repeat(64);
        let mut complete = serde_json::json!({"format":"anatase-verify-owner-genesis-v1","admission_request_path":root.join("admit.json"),"admission_request_sha256":h,"owner_receipt_identity":id,"owner_receipt_sha256":h,"runtime_intent_path":root.join("runtime-intent.json"),"runtime_intent_identity":id,"runtime_intent_parent_identity":id,"runtime_intent_sha256":h});
        assert!(serde_json::from_value::<RuntimeVerificationRequest>(complete.clone()).is_ok());
        let keys = complete
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for field in keys {
            let removed = complete.as_object_mut().unwrap().remove(&field).unwrap();
            assert!(
                serde_json::from_value::<RuntimeVerificationRequest>(complete.clone()).is_err(),
                "missing {field}"
            );
            complete.as_object_mut().unwrap().insert(field, removed);
        }
        complete["owner_admitted"] = serde_json::json!(true);
        assert!(serde_json::from_value::<RuntimeVerificationRequest>(complete).is_err());
        Ok(())
    }
    #[tokio::test]
    async fn verify_owner_requires_explicit_independent_request() -> Result<()> {
        let d = tempfile::tempdir()?;
        let path = d.path().canonicalize()?.join("missing-verify-owner.json");
        assert!(verify_from_file(&path, &"0".repeat(64)).await.is_err());
        assert!(!path.exists());
        Ok(())
    }
}
