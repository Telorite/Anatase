//! Explicit frozen source initialization, not runtime admission. External
//! poller observation and expected discovery digest are independent approved
//! inputs; Prepared and offline index receipts alone never authorize writes.
use super::super::super::{
    actual_cursor::{self, CursorIdentity},
    actual_initial_fragments::InitialPreparationBinding,
};
use super::*;
use crate::features::search_turso::{
    readiness::{ShadowPin, verify_checked_prepared_index},
    witness_control_record::RootPin,
};
use anatase_turso_migration::turso::post_floor::InitialPayloadProof;
use serde::Serialize;

#[path = "actual_runtime_entry.rs"]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) mod runtime_verify;
pub(crate) use runtime_verify::MockRuntimeAdmission;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AdmitGenesisRequest {
    format: String,
    index_request_path: PathBuf,
    index_request_sha256: String,
    index_receipt_identity: PrivateIdentity,
    index_receipt_sha256: String,
    poller_observation_path: PathBuf,
    poller_observation_identity: PrivateIdentity,
    poller_observation_parent_identity: PrivateIdentity,
    poller_observation_sha256: String,
    owner_receipt_path: PathBuf,
    owner_receipt_parent_identity: PrivateIdentity,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PollerObservation {
    format: String,
    binding: crate::features::search_turso::witness_contract::Binding,
    source: GenesisSource,
    generation: u64,
    nonce: String,
    intent_sha256: String,
    predecessor_sha256: String,
    consumed_control_sha256: String,
    source_binding_sha256: String,
    index_receipt_sha256: String,
    old_poller_fence_sha256: String,
    old_poller_stopped: bool,
    no_inflight_requests: bool,
    discovery_offset: i64,
    sequence_domain_sha256: String,
    profile_digest_sha256: String,
    expected_cursor_sha256: String,
    observed_at: i64,
    expires_at: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct IndexReceipt {
    format: String,
    phase: String,
    index_request_sha256: String,
    prepared_receipt_sha256: String,
    prepare_request_sha256: String,
    consumed_control_sha256: String,
    source_binding_sha256: String,
    schema_program_sha256: String,
    revision_epoch: String,
    revision: i64,
    prepared_logical_sha256: String,
    native_content_sha256: String,
    scoped_messages: usize,
    index_path: PathBuf,
    index: ClosedFiles,
    index_status: String,
    cursor_status: String,
    #[serde(deserialize_with = "required_option")]
    cursor_sha256: Option<String>,
    owner_admitted: bool,
    checked_at: i64,
}
fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}
fn exact_sha_bytes(value: &str) -> Result<[u8; 32]> {
    ensure!(valid_sha(value), "invalid pinned digest");
    let mut out = [0; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&value[2 * i..2 * i + 2], 16)?;
    }
    Ok(out)
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Canonical actual profile digest from independently approved full metadata
/// and same source/epoch/program scope. No selected fixture max or salt.
fn profile_digest(prior: &ConsumeRequest, source_binding: &str) -> Result<[u8; 32]> {
    let p = &prior.binding;
    let bytes = serde_json::to_vec(&(
        "anatase-actual-ingress-profile-v1",
        &p.instance,
        p.bot,
        p.chat,
        &p.profile_metadata_sha256,
        source_binding,
        &p.schema_program_sha256,
        &p.epoch,
    ))?;
    Ok(Sha256::digest(bytes).into())
}
fn read_pinned(path: &Path, identity: PrivateIdentity, pin: &str) -> Result<Vec<u8>> {
    ensure!(
        PrivateIdentity::regular(path)? == identity,
        "admission evidence identity changed"
    );
    let raw = read_private_bounded(path, 16_384)?;
    ensure!(
        PrivateIdentity::regular(path)? == identity && sha(&raw) == pin,
        "admission evidence pin changed"
    );
    Ok(raw)
}
fn read_receipt(req: &IndexRequest, admit: &AdmitGenesisRequest) -> Result<Vec<u8>> {
    let path = &req.index_receipt_path;
    let parent = path.parent().context("missing index receipt parent")?;
    ensure!(
        path.file_name().and_then(|n| n.to_str()) == Some("index.json")
            && PrivateIdentity::directory(parent)? == req.index_receipt_parent_identity,
        "index receipt root mismatch"
    );
    let mut entries = fs::read_dir(parent)?;
    ensure!(
        entries
            .next()
            .transpose()?
            .is_some_and(|e| e.file_name() == "index.json")
            && entries.next().is_none(),
        "index receipt root changed"
    );
    read_pinned(
        path,
        admit.index_receipt_identity,
        &admit.index_receipt_sha256,
    )
}
impl AdmitGenesisRequest {
    pub(super) fn verify_poller_observation(
        &self,
        req: &PrepareRequest,
        prior: &ConsumeRequest,
        now: i64,
    ) -> Result<PollerObservation> {
        ensure!(
            PrivateIdentity::directory(
                self.poller_observation_path
                    .parent()
                    .context("missing observation parent")?
            )? == self.poller_observation_parent_identity,
            "poller observation root changed"
        );
        let raw = read_pinned(
            &self.poller_observation_path,
            self.poller_observation_identity,
            &self.poller_observation_sha256,
        )?;
        let p: PollerObservation = decode_pinned(&raw, &self.poller_observation_sha256)?;
        ensure!(
            p.format == "anatase-stopped-poller-discovery-v1"
                && p.binding == prior.binding
                && p.source == prior.source
                && p.generation == 1
                && p.generation == prior.generation
                && p.nonce == prior.nonce
                && p.intent_sha256 == prior.intent_sha256
                && p.predecessor_sha256 == prior.genesis_sha256
                && p.consumed_control_sha256 == req.consumed_state_sha256
                && p.source_binding_sha256 == req.source_binding_sha256
                && p.index_receipt_sha256 == self.index_receipt_sha256
                && p.old_poller_stopped
                && p.no_inflight_requests
                && p.discovery_offset == 0
                && valid_sha(&p.old_poller_fence_sha256)
                && p.old_poller_fence_sha256 != prior.source.stop_fence_sha256
                && valid_sha(&p.sequence_domain_sha256)
                && valid_sha(&p.expected_cursor_sha256)
                && exact_sha_bytes(&p.profile_digest_sha256)?
                    == profile_digest(prior, &req.source_binding_sha256)?
                && p.observed_at >= req.freeze_reobserved_at
                && p.observed_at >= prior.not_before
                && p.observed_at <= now
                && now < p.expires_at
                && p.expires_at <= prior.expires_at
                && p.expires_at
                    .checked_sub(p.observed_at)
                    .is_some_and(|span| (1..=300).contains(&span)),
            "independent current stopped-poller discovery observation rejected"
        );
        Ok(p)
    }
}
pub(in crate::db::native_import_origin) async fn admit_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<String> {
    let raw = read_private_bounded(path, 16_384)?;
    let admit: AdmitGenesisRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        admit.format == "anatase-admit-prepared-genesis-v1",
        "invalid admission request"
    );
    let raw = read_private_bounded(&admit.index_request_path, 16_384)?;
    let index: IndexRequest = decode_pinned(&raw, &admit.index_request_sha256)?;
    ensure!(
        index.format == "anatase-index-prepared-genesis-v1"
            && index.original_quiesced
            && index.staging_quiesced,
        "invalid independently approved index request"
    );
    prepare_or_index(
        &index.prepare_request_path,
        &index.prepare_request_sha256,
        Some((&index, &admit.index_request_sha256)),
        Some((&admit, approved_sha)),
        None,
        None,
        None,
    )
    .await
}

/// Private capability constructed only by the actual locked entry after
/// full Prepared/index/source and independent current poller verification.
/// Exposes row facts, not a transaction, owner lock or runtime permission.
pub(in crate::db::native_import_origin) struct VerifiedDiscovery {
    identity: CursorIdentity,
    legacy_count: i64,
    legacy_digest: [u8; 32],
    started_at: chrono::DateTime<chrono::Utc>,
    cursor_sha256: [u8; 32],
}
impl VerifiedDiscovery {
    pub(in crate::db::native_import_origin) fn row_facts(
        &self,
    ) -> (
        CursorIdentity,
        i64,
        [u8; 32],
        chrono::DateTime<chrono::Utc>,
        [u8; 32],
    ) {
        (
            self.identity.clone(),
            self.legacy_count,
            self.legacy_digest,
            self.started_at,
            self.cursor_sha256,
        )
    }
}

/// Reconstruct exact discovery row facts only after the caller has checked
/// scoped source and current independently pinned poller observation.
fn verified_discovery(
    prior: &ConsumeRequest,
    req: &PrepareRequest,
    origin: &VerifiedCursedReadOnlyOrigin,
    p: &PollerObservation,
) -> Result<VerifiedDiscovery> {
    let legacy = origin
        .legacy_inbox_disposition()
        .context("missing scoped terminal legacy")?;
    ensure!(
        legacy.matches_scope(prior.binding.bot, prior.binding.chat)
            && !legacy.requires_reconciliation(),
        "actual genesis legacy reconciliation required"
    );
    Ok(VerifiedDiscovery {
        identity: CursorIdentity {
            bot: prior.binding.bot,
            chat: prior.binding.chat,
            generation: i64::try_from(prior.generation)?,
            profile_digest: profile_digest(prior, &req.source_binding_sha256)?,
            source_binding_digest: exact_sha_bytes(&req.source_binding_sha256)?,
            domain: exact_sha_bytes(&p.sequence_domain_sha256)?,
            epoch: prior.binding.epoch.clone(),
            freeze: exact_sha_bytes(&prior.binding.freeze_id)?,
        },
        legacy_count: i64::try_from(legacy.total)?,
        legacy_digest: exact_sha_bytes(&legacy.typed_sha256)?,
        started_at: chrono::DateTime::from_timestamp(p.observed_at, 0)
            .context("invalid observation time")?,
        cursor_sha256: exact_sha_bytes(&p.expected_cursor_sha256)?,
    })
}

pub(super) enum OwnerOperationOutcome {
    Initialized(String),
    Verified(runtime_verify::VerifiedRuntimeOwnerContext),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn admit_locked(
    admit: &AdmitGenesisRequest,
    admission_sha: &str,
    index: &IndexRequest,
    index_sha: &str,
    req: &PrepareRequest,
    prior: &ConsumeRequest,
    reserved: &ReservedReadOnlyCursedEvidence,
    preparation: &InitialPreparationBinding,
    payload: &InitialPayloadProof,
    prepared: &PreparedReceipt,
    compare_control: &mut impl FnMut() -> Result<(
        crate::features::search_turso::witness_control_read::ConsumedControlMatch,
        i64,
    )>,
    runtime: Option<(&runtime_verify::RuntimeVerificationRequest, &str)>,
) -> Result<OwnerOperationOutcome> {
    let raw = read_receipt(index, admit)?;
    let record: IndexReceipt = decode_pinned(&raw, &admit.index_receipt_sha256)?;
    let origin = &reserved.evidence.origin;
    let meta = &reserved.evidence.metadata.value;
    ensure!(
        record.format == "anatase-prepared-offline-index-v1"
            && record.phase == "index_built_not_admitted"
            && record.index_request_sha256 == index_sha
            && record.prepared_receipt_sha256 == index.prepared_receipt_sha256
            && record.prepare_request_sha256 == index.prepare_request_sha256
            && record.consumed_control_sha256 == req.consumed_state_sha256
            && record.source_binding_sha256 == prepared.source_binding_sha256
            && record.schema_program_sha256 == prior.binding.schema_program_sha256
            && record.revision_epoch == prior.binding.epoch
            && record.revision == 0
            && record.prepared_logical_sha256 == prepared.logical_state_sha256
            && valid_sha(&record.native_content_sha256)
            && record.scoped_messages == meta.scoped_messages
            && record.index_status == "offline_verified_not_serving"
            && record.cursor_status == "not_ready"
            && record.cursor_sha256.is_none()
            && !record.owner_admitted
            && record.checked_at >= index.freeze_reobserved_at
            && record.checked_at < prior.expires_at
            && serde_json::to_vec(&serde_json::to_value(&record)?)? == raw,
        "offline index receipt context mismatch"
    );
    let prepared_root = RootPin {
        path: req
            .prepared_receipt_path
            .parent()
            .context("prepared parent")?
            .to_owned(),
        identity: req.prepared_receipt_parent_identity,
    };
    let index_receipt_root = RootPin {
        path: index
            .index_receipt_path
            .parent()
            .context("index receipt parent")?
            .to_owned(),
        identity: index.index_receipt_parent_identity,
    };
    let observation_root = RootPin {
        path: admit
            .poller_observation_path
            .parent()
            .context("observation parent")?
            .to_owned(),
        identity: admit.poller_observation_parent_identity,
    };
    let roots = [
        &prior.rollout,
        &prior.control,
        &prior.protected[0],
        &prior.protected[1],
        &prepared_root,
        &index.output_root,
        &index_receipt_root,
        &observation_root,
    ];
    for (i, a) in roots.iter().enumerate() {
        for b in &roots[i + 1..] {
            ensure!(
                a.identity != b.identity
                    && !a.path.starts_with(&b.path)
                    && !b.path.starts_with(&a.path),
                "owner input roots overlap"
            );
        }
    }
    let dest = if let Some((runtime, _)) = runtime {
        runtime.check_distinct_roots(admit, &roots)?;
        None
    } else {
        Some(ReceiptDestination::new_named(
            &admit.owner_receipt_path,
            admit.owner_receipt_parent_identity,
            &roots,
            "owner.json",
        )?)
    };
    let generation_dir = record
        .index_path
        .parent()
        .context("index generation parent")?;
    ensure!(
        record.index_path.file_name().and_then(|n| n.to_str()) == Some("search.db")
            && generation_dir.parent() == Some(index.output_root.path.as_path()),
        "index path outside pinned generation"
    );
    let (index_identity, index_files) = pin_closed(&record.index_path)?;
    ensure!(index_files == record.index, "index physical pins differ");
    let check_index = || -> Result<()> {
        ensure!(
            PrivateIdentity::directory(&index.output_root.path)? == index.output_root.identity,
            "index output root changed"
        );
        let mut entries = fs::read_dir(&index.output_root.path)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|e| e.path() == generation_dir)
                && entries.next().is_none(),
            "index generation membership changed"
        );
        let names = fs::read_dir(generation_dir)?
            .map(|e| Ok::<_, std::io::Error>(e?.file_name()))
            .collect::<std::io::Result<BTreeSet<_>>>()?;
        let mut expected = BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if record.index.wal.is_some() {
            expected.insert("search.db-wal".into());
        }
        ensure!(
            names == expected
                && pin_closed(&record.index_path)?
                    == (
                        index_identity.clone(),
                        ClosedFiles {
                            main: index_files.main.clone(),
                            wal: index_files.wal.clone()
                        }
                    ),
            "index closed files changed"
        );
        read_receipt(index, admit)?;
        Ok(())
    };
    let check_inputs = || -> Result<()> {
        require_live_stage(&reserved.reservation, origin)?;
        read_index_receipt(req, index)?;
        check_index()?;
        Ok(())
    };
    check_inputs()?;
    let (stage_identity, stage_files) = pin_closed(&req.staging_target)?;
    if let Some((runtime, _)) = runtime {
        ensure!(
            stage_files == runtime.read_owner(admit)?.staging,
            "initialized stage changed before runtime verification"
        );
    } else {
        ensure!(
            stage_files == prepared.staging,
            "prepared stage changed before owner initialization"
        );
    }
    let (_, now) = compare_control()?;
    let p = admit.verify_poller_observation(req, prior, now)?;
    ensure!(
        p.observed_at >= record.checked_at,
        "poller observation predates offline index"
    );
    let pin = ShadowPin {
        instance_id: meta.instance_id.clone(),
        scope_chat_id: meta.scope_chat_id,
        snapshot_id: meta.snapshot_id.clone(),
        capture_seq: meta.capture_seq,
        public_metadata: true,
        gemma2_model: Some(meta.chat_embedding_model.clone()),
        pg_lexical_profile: Some(meta.lexical.clone()),
    };
    let native = turso::Builder::new_local(req.staging_target.to_str().context("staging path")?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
    verify_checked_prepared_index(
        &native,
        &record.index_path,
        &pin,
        &record.native_content_sha256,
    )
    .await?;
    drop(native);
    check_inputs()?;
    ensure!(
        {
            let (identity, files) = pin_closed(&req.staging_target)?;
            identity == stage_identity && files == stage_files
        },
        "prepared closed stage changed during index comparison"
    );
    compare_control()?;
    if let Some((runtime, verification_request_sha)) = runtime {
        return runtime_verify::verify_locked(
            runtime,
            verification_request_sha,
            admit,
            admission_sha,
            req,
            prior,
            reserved,
            preparation,
            payload,
            prepared,
            &record,
            index,
            &stage_identity,
            &stage_files,
            &check_inputs,
            compare_control,
        )
        .await
        .map(OwnerOperationOutcome::Verified);
    }
    let dest = dest.context("missing owner receipt output")?;
    dest.require_empty()?;
    let db = turso::Builder::new_local(req.staging_target.to_str().context("staging path")?)
        .experimental_multiprocess_wal(false)
        .build()
        .await?;
    let mut conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    let initialized = async {
        check_inputs()?;
        let logical = reserved
            .initial_fragments
            .verify_closed_prepared_on(
                &reserved.evidence,
                &tx,
                payload,
                preparation,
                &prepared.logical.backfill_sha256,
            )
            .await?;
        ensure!(
            logical == prepared.logical,
            "prepared logical state changed before owner initialization"
        );
        let (_, now) = compare_control()?;
        let p = admit.verify_poller_observation(req, prior, now)?;
        let verified = verified_discovery(prior, req, origin, &p)?;
        let cursor = actual_cursor::initialize_verified_discovery_on(&tx, &verified).await?;
        let readback = reserved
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
            readback == prepared.logical
                && actual_cursor::verify_initialized_discovery_on(&tx, &verified).await? == cursor,
            "initialized logical state mismatch"
        );
        check_inputs()?;
        dest.require_empty()?;
        compare_control()?;
        Ok::<_, anyhow::Error>((verified, cursor))
    }
    .await;
    let (verified, cursor) = match initialized {
        Ok(v) => {
            tx.commit()
                .await
                .context("indeterminate owner initialization commit")?;
            v
        }
        Err(e) => {
            tx.rollback()
                .await
                .context("indeterminate owner initialization rollback")?;
            return Err(e);
        }
    };
    drop(conn);
    drop(db);
    let published=async {
        check_inputs()?;
        let (before_identity,before_files)=pin_closed(&req.staging_target)?;
        ensure!(before_identity.root==stage_identity.root && before_identity.main==stage_identity.main,"initialized staging identity changed");
        let db=turso::Builder::new_local(req.staging_target.to_str().context("staging path")?).experimental_multiprocess_wal(false).read_only(true).build().await?;
        let mut conn=db.connect()?;conn.execute("PRAGMA foreign_keys=ON",()).await?;
        let tx=conn.transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred).await?;
        let readback=async {let logical=reserved.initial_fragments.verify_initialized_logical_on(&reserved.evidence,&tx,payload,preparation,&prepared.logical.backfill_sha256).await?;ensure!(logical==prepared.logical && actual_cursor::verify_initialized_discovery_on(&tx,&verified).await?==cursor,"initialized closed logical mismatch");Ok::<_,anyhow::Error>(())}.await;
        match readback{Ok(())=>tx.commit().await?,Err(e)=>{tx.rollback().await?;return Err(e)}};
        drop(conn);drop(db);
        let (after_identity,after_files)=pin_closed(&req.staging_target)?;
        ensure!(before_identity==after_identity && before_files==after_files,"initialized closed image changed");
        check_inputs()?;
        let (_,checked_at)=compare_control()?;
        let value=serde_json::json!({"format":"anatase-owner-initialized-genesis-v1","phase":"owner_initialized_not_serving","admission_request_sha256":admission_sha,"poller_observation_sha256":admit.poller_observation_sha256,"index_receipt_sha256":admit.index_receipt_sha256,"prepared_receipt_sha256":index.prepared_receipt_sha256,"consumed_control_sha256":req.consumed_state_sha256,"binding":prior.binding,"source":prior.source,"generation":prior.generation,"nonce":prior.nonce,"intent_sha256":prior.intent_sha256,"predecessor_sha256":prior.genesis_sha256,"source_binding_sha256":req.source_binding_sha256,"profile_digest_sha256":hex(&verified.identity.profile_digest),"legacy_count":verified.legacy_count,"legacy_digest_sha256":hex(&verified.legacy_digest),"staging":after_files,"index_path":record.index_path,"index":record.index,"prepared_logical_sha256":prepared.logical_state_sha256,"index_status":"offline_verified_not_serving","cursor_status":"discovery_initialized_not_permitted","cursor_sha256":hex(&cursor),"cursor_next_offset":0,"cursor_serial":0,"owner_initialized":true,"owner_admitted":false,"checked_at":checked_at});
        let digest=dest.publish(&serde_json::to_vec(&value)?)?;
        check_inputs()?;
        let (identity,files)=pin_closed(&req.staging_target)?;
        ensure!(identity==after_identity && files==after_files,"initialized stage changed during receipt publication");
        compare_control()?;
        Ok::<_,anyhow::Error>(digest)
    }.await;
    published
        .context("indeterminate initialized owner receipt; independently reconcile before retry")
        .map(OwnerOperationOutcome::Initialized)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admit_request_requires_independent_poller_and_index_pins() -> Result<()> {
        let d = tempfile::tempdir()?;
        let root = d.path().canonicalize()?;
        let id = PrivateIdentity::directory(&root)?;
        let h = "1".repeat(64);
        let mut complete = serde_json::json!({"format":"anatase-admit-prepared-genesis-v1","index_request_path":root.join("index-request.json"),"index_request_sha256":h,"index_receipt_identity":id,"index_receipt_sha256":h,"poller_observation_path":root.join("poller.json"),"poller_observation_identity":id,"poller_observation_parent_identity":id,"poller_observation_sha256":h,"owner_receipt_path":root.join("owner.json"),"owner_receipt_parent_identity":id});
        assert!(serde_json::from_value::<AdmitGenesisRequest>(complete.clone()).is_ok());
        let names = complete
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for name in names {
            let removed = complete.as_object_mut().unwrap().remove(&name).unwrap();
            assert!(
                serde_json::from_value::<AdmitGenesisRequest>(complete.clone()).is_err(),
                "missing {name}"
            );
            complete.as_object_mut().unwrap().insert(name, removed);
        }
        complete["owner_admitted"] = serde_json::json!(true);
        assert!(serde_json::from_value::<AdmitGenesisRequest>(complete).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn admit_entry_refuses_absent_independent_request() -> Result<()> {
        let d = tempfile::tempdir()?;
        let path = d.path().canonicalize()?.join("missing-admission.json");
        assert!(admit_from_file(&path, &"0".repeat(64)).await.is_err());
        assert!(!path.exists());
        Ok(())
    }
}
