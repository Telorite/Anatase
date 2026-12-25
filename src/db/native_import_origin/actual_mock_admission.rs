//! One-use admission of the *known authored synthetic* mock runtime only.
//! No production startup, listener, Ready manifest, Telegram request or ACK.
//! The private capability owns the same checked local handle and all locks.
use super::*;
use crate::features::search_turso::witness_control_read::{
    ProtectedRoot, read_control_locked, verify_consumed_control_locked_with_temp,
};
use std::{
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
};

#[path = "actual_observed_plain.rs"]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) mod observed_plain;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct MockRuntimeAdmissionRequest
{
    format: String,
    verification_request_path: PathBuf,
    verification_request_sha256: String,
    expected_verification_sha256: String,
    mock_intent_path: PathBuf,
    mock_intent_identity: PrivateIdentity,
    mock_intent_parent_identity: PrivateIdentity,
    mock_intent_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MockIntent {
    format: String,
    purpose: String,
    synthetic_only: bool,
    network_none: bool,
    binding: crate::features::search_turso::witness_contract::Binding,
    source: GenesisSource,
    generation: u64,
    nonce: String,
    initialization_nonce: String,
    verification_nonce: String,
    initialization_intent_sha256: String,
    verification_request_sha256: String,
    verification_sha256: String,
    runtime_verification_intent_sha256: String,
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

// Explicit synthetic-only allowlist for this test entry, not a production
// selector. Exact authored synthetic original and independently verified
// imported rows; no actual user/bot can be supplied to this path.
fn require_authored_synthetic(prior: &ConsumeRequest) -> Result<()> {
    ensure!(
        prior.binding.instance == "cursed"
            && prior.binding.bot == 123456
            && prior.binding.chat == -1004242
            && prior.binding.post_floor_pins_sha256
                == "5ff482110ab8d27ebceabe73393a4030d57d778e170c9cc8dff0a1aa0a704106"
            && prior.binding.profile_metadata_sha256
                == "041d8fdb68c549df6bb094f962816bc9bd41c8ec4c448f52444f3b9b599f35c7"
            && prior.source.snapshot_id
                == "702a184c149507e414b3595912a3d0e64d7247b031a0b9cc400216836a6e1c7a"
            && prior.source.snapshot_rows_sha256
                == "9a40865e3f60f6bacd2ba31dbc9cdb5501b09ba1a53e67954e1048189658446f"
            && prior.source.capture_seq == 0,
        "mock-only authored synthetic provenance required"
    );
    Ok(())
}

fn require_mock_network_none() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let devices = fs::read_to_string("/proc/self/net/dev")?;
        let names = devices
            .lines()
            .skip(2)
            .map(|line| {
                line.split_once(':')
                    .map(|(name, _)| name.trim())
                    .context("invalid network namespace observation")
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            names == ["lo"],
            "mock runtime requires isolated loopback-only network namespace"
        );
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        anyhow::bail!("mock runtime network-none observation requires Linux")
    }
}

impl MockRuntimeAdmissionRequest {
    fn current_intent(
        &self,
        runtime: &RuntimeVerificationRequest,
        admit: &AdmitGenesisRequest,
        req: &PrepareRequest,
        prior: &ConsumeRequest,
        index: &IndexRequest,
        checked: &VerifiedRuntimeOwnerContext,
        now: i64,
    ) -> Result<MockIntent> {
        require_authored_synthetic(prior)?;
        runtime.verify_current_intent(req, prior, admit, now)?;
        let verify = runtime.read_intent()?;
        let p = admit.verify_poller_observation(req, prior, now)?;
        singleton_private_parent(
            &self.mock_intent_path,
            self.mock_intent_parent_identity,
            "mock-runtime-intent.json",
        )?;
        let raw = read_pinned(
            &self.mock_intent_path,
            self.mock_intent_identity,
            &self.mock_intent_sha256,
        )?;
        let intent: MockIntent = decode_pinned(&raw, &self.mock_intent_sha256)?;
        ensure!(
            intent.format == "anatase-mock-runtime-admission-intent-v1"
                && intent.purpose == "synthetic_mock_only_not_serving"
                && intent.synthetic_only
                && intent.network_none
                && intent.binding == prior.binding
                && intent.source == prior.source
                && intent.generation == prior.generation
                && intent.generation == 1
                && valid_sha(&intent.nonce)
                && intent.nonce != prior.nonce
                && intent.nonce != verify.nonce
                && intent.initialization_nonce == prior.nonce
                && intent.verification_nonce == verify.nonce
                && intent.initialization_intent_sha256 == prior.intent_sha256
                && intent.verification_request_sha256 == self.verification_request_sha256
                && intent.verification_request_sha256 == checked.verification_request_sha256
                && intent.verification_sha256 == self.expected_verification_sha256
                && intent.verification_sha256 == checked.comparison_digest()?
                && intent.runtime_verification_intent_sha256 == runtime.runtime_intent_sha256
                && intent.runtime_verification_intent_sha256 == checked.runtime_intent_sha256
                && intent.admission_request_sha256 == runtime.admission_request_sha256
                && intent.owner_receipt_sha256 == runtime.owner_receipt_sha256
                && intent.owner_receipt_sha256 == checked.owner_receipt_sha256
                && intent.index_receipt_sha256 == admit.index_receipt_sha256
                && intent.prepared_receipt_sha256 == index.prepared_receipt_sha256
                && intent.consumed_control_sha256 == req.consumed_state_sha256
                && intent.poller_observation_sha256 == admit.poller_observation_sha256
                && intent.old_poller_fence_sha256 == p.old_poller_fence_sha256
                && intent.sequence_domain_sha256 == p.sequence_domain_sha256
                && intent.source_binding_sha256 == req.source_binding_sha256
                && intent.profile_digest_sha256 == p.profile_digest_sha256
                && intent.cursor_sha256 == p.expected_cursor_sha256
                && intent.cursor_sha256 == hex(&checked.cursor_sha256)
                && intent.old_poller_stopped
                && intent.no_inflight_requests
                && intent.original_quiesced
                && intent.staging_quiesced
                && intent.observed_at >= verify.observed_at
                && intent.observed_at <= now
                && now < intent.expires_at
                && intent.expires_at <= verify.expires_at
                && intent.expires_at <= p.expires_at
                && intent.expires_at <= prior.expires_at
                && intent
                    .expires_at
                    .checked_sub(intent.observed_at)
                    .is_some_and(|n| (1..=300).contains(&n)),
            "independent mock runtime admission intent rejected"
        );
        Ok(intent)
    }

    fn require_distinct_root(
        &self,
        runtime: &RuntimeVerificationRequest,
        admit: &AdmitGenesisRequest,
        req: &PrepareRequest,
        index: &IndexRequest,
        prior: &ConsumeRequest,
    ) -> Result<()> {
        let parent = self
            .mock_intent_path
            .parent()
            .context("missing mock intent parent")?;
        let roots = [
            &prior.rollout.path,
            &prior.control.path,
            &prior.protected[0].path,
            &prior.protected[1].path,
            &index.output_root.path,
        ];
        for path in roots.iter().map(|p| p.as_path()).chain([
            req.prepared_receipt_path
                .parent()
                .context("prepared parent")?,
            index
                .index_receipt_path
                .parent()
                .context("index receipt parent")?,
            admit
                .poller_observation_path
                .parent()
                .context("observation parent")?,
            admit.owner_receipt_path.parent().context("owner parent")?,
            runtime
                .runtime_intent_path
                .parent()
                .context("runtime intent parent")?,
        ]) {
            ensure!(
                !parent.starts_with(path)
                    && !path.starts_with(parent)
                    && PrivateIdentity::directory(path)? != self.mock_intent_parent_identity,
                "mock intent root overlaps another input"
            );
        }
        Ok(())
    }
}

pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn admit_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<String> {
    admit_request(path, approved_sha, None).await
}
async fn admit_request(
    path: &Path,
    approved_sha: &str,
    plain: Option<(&observed_plain::MockPlainGenesisRequest, &str)>,
) -> Result<String> {
    require_mock_network_none()?;
    let raw = read_private_bounded(path, 16_384)?;
    let mock: MockRuntimeAdmissionRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        mock.format == "anatase-mock-runtime-admit-genesis-v1",
        "invalid synthetic mock admission request"
    );
    let raw = read_private_bounded(&mock.verification_request_path, 16_384)?;
    let runtime: RuntimeVerificationRequest =
        decode_pinned(&raw, &mock.verification_request_sha256)?;
    ensure!(
        runtime.format == "anatase-verify-owner-genesis-v1",
        "invalid owner verification request"
    );
    let raw = read_private_bounded(&runtime.admission_request_path, 16_384)?;
    let admit: AdmitGenesisRequest = decode_pinned(&raw, &runtime.admission_request_sha256)?;
    ensure!(
        admit.format == "anatase-admit-prepared-genesis-v1",
        "invalid initialized owner request"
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
        Some((&admit, &runtime.admission_request_sha256)),
        Some((&runtime, &mock.verification_request_sha256)),
        Some((&mock, approved_sha)),
        plain,
    )
    .await
}

fn expected_v2<'a>(
    req: &'a PrepareRequest,
    prior: &'a ConsumeRequest,
) -> ExpectedReservedControl<'a> {
    ExpectedReservedControl {
        root_identity: prior.control.identity,
        state_identity: req.consumed_state_identity,
        lock_identity: prior.control_lock_identity,
        state_sha256: &req.consumed_state_sha256,
        state_bytes: req.consumed_state_bytes,
        binding: &prior.binding,
        generation: prior.generation,
        nonce: &prior.nonce,
        intent_sha256: &prior.intent_sha256,
        predecessor_sha256: &prior.genesis_sha256,
        not_before: prior.not_before,
        expires_at: prior.expires_at,
    }
}

/// The sole non-test constructor is the exact local synthetic locked CAS
/// below. No serde, clone, public constructor, path reopen, or owner token.
/// The DB field is dropped before the locks by declaration order.
pub(crate) struct MockRuntimeAdmission {
    db: turso::Database,
    rollout: StablePrivateOwnerLock,
    control: StablePrivateOwnerLock,
    reserved: ReservedReadOnlyCursedEvidence,
    preparation: InitialPreparationBinding,
    checked: VerifiedRuntimeOwnerContext,
    req: PrepareRequest,
    prior: ConsumeRequest,
    state_identity: PrivateIdentity,
    state_bytes: Vec<u8>,
    state_sha256: String,
    expires_at: i64,
    admitted_at: i64,
    last_time: AtomicI64,
    plain_text: Mutex<MockPlainTextState>,
    plain_effect: Option<observed_plain::ApprovedPlainEffect>,
}
impl MockRuntimeAdmission {
    pub(crate) fn db(&self) -> &turso::Database {
        &self.db
    }
    /// Only the exact plain-text archive reducer's configuration inputs.
    /// All other profile domains still require separate runtime admission.
    pub(crate) fn require_plain_text_archive_config(
        &self,
        config: &crate::config::Config,
    ) -> Result<(i64, i64, i64, i64, i64, i64)> {
        self.revalidate()?;
        let meta = &self.reserved.evidence.metadata.value;
        let floors = &self.reserved.evidence.floors;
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
    pub(crate) fn control_state_sha256(&self) -> &str {
        &self.state_sha256
    }
    pub(crate) fn revision_source(&self) -> Result<crate::db::ActualFull66RevisionSource> {
        self.revalidate()?;
        {
            let phase = self
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            ensure!(
                matches!(&*phase, MockPlainTextState::Initial),
                "mock initial source cannot reopen after an effect"
            );
        }
        self.reserved.initial_fragments.actual_initialized_source(
            &self.reserved.evidence,
            &self.preparation,
            &self.checked.owner_receipt_sha256,
            &self.checked.verified,
        )
    }
    pub(crate) fn revalidate(&self) -> Result<()> {
        let result = self.revalidate_inner();
        if result.is_err() {
            self.poison_plain_text();
        }
        result
    }
    fn revalidate_inner(&self) -> Result<()> {
        require_mock_network_none()?;
        self.rollout.revalidate()?;
        self.control.revalidate()?;
        require_live_stage(&self.reserved.reservation, &self.reserved.evidence.origin)?;
        let expected = ExpectedReservedControl {
            state_identity: self.state_identity,
            state_sha256: &self.state_sha256,
            state_bytes: self.state_bytes.len() as u64,
            ..expected_v2(&self.req, &self.prior)
        };
        let protected = self.prior.protected.each_ref().map(|p| ProtectedRoot {
            path: &p.path,
            identity: p.identity,
        });
        ensure!(
            read_control_locked(
                &self.control,
                &self.prior.control.path,
                &self.prior.control.path.join("checkpoint.json"),
                &expected,
                protected,
                None
            )? == self.state_bytes,
            "mock runtime consumed state changed"
        );
        // Outside the single explicit effect, physical drift is never
        // adopted. During the held transaction only its guard may qualify
        // the next exact cursor/receipt; normal row reads refuse InFlight.
        {
            let phase = self
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            match &*phase {
                MockPlainTextState::Initial => ensure!(
                    pin_closed(&self.req.staging_target)?
                        == (
                            self.checked.stage_identity.clone(),
                            copy_closed(&self.checked.stage_files)
                        ),
                    "mock initial physical pin changed"
                ),
                MockPlainTextState::InFlight => (),
                MockPlainTextState::Committed {
                    stage_identity,
                    stage_files,
                    ..
                } => ensure!(
                    pin_closed(&self.req.staging_target)?
                        == (stage_identity.clone(), copy_closed(stage_files)),
                    "mock committed physical pin changed"
                ),
                MockPlainTextState::Poisoned => {
                    anyhow::bail!("mock plain text state permanently poisoned")
                }
            }
        }
        let now = time_now()?;
        let previous = self.last_time.fetch_max(now, Ordering::AcqRel);
        ensure!(
            now >= previous && now < self.expires_at,
            "mock runtime admission clock or expiry rejected"
        );
        Ok(())
    }
}

// One retained mock-only effect. Only the actual committed archive/receipt
// kernel may construct the opaque proof. There is deliberately no setter
// accepting a digest, cursor row, observed physical file or generic callback.
enum MockPlainTextState {
    Initial,
    InFlight,
    Committed {
        proof: Arc<actual_cursor::CommittedPlainText>,
        stage_identity: TargetIdentity,
        stage_files: ClosedFiles,
    },
    Poisoned,
}
fn copy_closed(pins: &ClosedFiles) -> ClosedFiles {
    ClosedFiles {
        main: pins.main.clone(),
        wal: pins.wal.clone(),
    }
}

/// The exact one in-process authored mock effect. Drop (including panic,
/// cancellation, rollback or indeterminate commit) poisons the capability;
/// no second operation or automatic adoption from the database is possible.
pub(in crate::db::native_import_origin) struct MockPlainTextEffect<'a> {
    admission: &'a MockRuntimeAdmission,
    finished: bool,
}
impl Drop for MockPlainTextEffect<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.admission.poison_plain_text();
        }
    }
}
impl MockRuntimeAdmission {
    fn poison_plain_text(&self) {
        let mut state = self
            .plain_text
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state = MockPlainTextState::Poisoned;
    }
    /// Real controlled effect entry: pin and verify previous discovery row
    /// under the existing retained locks and exact same local handle. No
    /// observation or acknowledgement is created here.
    pub(in crate::db::native_import_origin) async fn begin_plain_text_effect(
        &self,
    ) -> Result<MockPlainTextEffect<'_>> {
        ensure!(
            self.plain_effect.is_some(),
            "missing consumed synthetic plain effect intent"
        );
        self.revalidate()?;
        {
            let mut phase = self
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            ensure!(
                matches!(&*phase, MockPlainTextState::Initial),
                "mock plain text effect is not available"
            );
            *phase = MockPlainTextState::InFlight;
        }
        let guard = MockPlainTextEffect {
            admission: self,
            finished: false,
        };
        self.revalidate()?;
        let (before_identity, before_files) = pin_closed(&self.req.staging_target)?;
        ensure!(
            before_identity == self.checked.stage_identity
                && before_files == self.checked.stage_files,
            "mock effect prior stage pin differs"
        );
        let mut conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        let checked =
            actual_cursor::verify_initialized_discovery_on(&tx, &self.checked.verified).await;
        match checked {
            Ok(cursor) if cursor == self.checked.cursor_sha256 => tx.commit().await?,
            Ok(_) => {
                tx.rollback().await?;
                anyhow::bail!("mock effect initial cursor differs")
            }
            Err(e) => {
                tx.rollback().await?;
                return Err(e);
            }
        };
        drop(conn);
        ensure!(
            pin_closed(&self.req.staging_target)? == (before_identity, before_files),
            "mock effect prior readback changed physical files"
        );
        self.revalidate()?;
        Ok(guard)
    }

    /// Cold/current ordinary mock-gate row check. An in-flight operation
    /// cannot authorize unrelated reads; its exact transaction uses the
    /// borrowed ExpectedCursor and verified CAS instead. After a successful
    /// commit this rechecks the genuine opaque terminal receipt/effect.
    pub(crate) async fn verify_expected_plain_text_on(
        &self,
        conn: &turso::Connection,
    ) -> Result<()> {
        self.revalidate()?;
        let committed = {
            let phase = self
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            match &*phase {
                MockPlainTextState::Initial => None,
                MockPlainTextState::Committed { proof, .. } => Some(proof.clone()),
                _ => anyhow::bail!("mock effect unavailable for ordinary gate comparison"),
            }
        };
        let checked = if let Some(proof) = &committed {
            proof.verify_committed_on(conn).await
        } else {
            let facts = actual_cursor::verified_genesis_facts(&self.checked.verified);
            actual_cursor::verify_discovery_owner_on(conn, &facts)
                .await
                .and_then(|cursor| {
                    ensure!(
                        cursor == self.checked.cursor_sha256,
                        "mock immutable discovery cursor differs"
                    );
                    Ok(())
                })
        };
        if let Err(error) = checked {
            self.poison_plain_text();
            return Err(error);
        }
        // A concurrent begin/commit cannot qualify a read against a stale
        // expectation even if its query finished before the change.
        {
            let phase = self
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            ensure!(
                match (&*phase, &committed) {
                    (MockPlainTextState::Initial, None) => true,
                    (MockPlainTextState::Committed { proof, .. }, Some(old)) =>
                        Arc::ptr_eq(proof, old),
                    _ => false,
                },
                "mock effect expectation changed during ordinary gate comparison"
            );
        }
        self.revalidate()
    }
}
impl MockPlainTextEffect<'_> {
    /// Request-time independently retained discovery checkpoint, not a row
    /// reconstructed after a received batch or current receipt.
    pub(in crate::db::native_import_origin) fn expected_cursor(
        &self,
    ) -> actual_cursor::ExpectedCursor<'_> {
        actual_cursor::ExpectedCursor {
            identity: &self.admission.checked.cursor_identity,
            checkpoint_sha256: self.admission.checked.cursor_sha256,
            not_before: self.admission.admitted_at,
            expires_at: self.admission.expires_at,
        }
    }
    /// Called only by the actual held intake+archive+terminal transaction
    /// after a conclusive commit. Any failure poisons the in-process owner;
    /// no readback can invent a successful commit or authorize an ACK.
    pub(in crate::db::native_import_origin) async fn finish_committed_plain_text(
        mut self,
        proof: actual_cursor::CommittedPlainText,
    ) -> Result<()> {
        let admission = self.admission;
        admission.revalidate()?;
        let advance = proof.cursor_advance();
        ensure!(
            advance.old_checkpoint_sha256 == admission.checked.cursor_sha256
                && advance.old_offset == 0
                && advance.old_serial == 0
                && advance.next_offset > 0
                && advance.next_serial == 1
                && advance.next_checkpoint_sha256 != advance.old_checkpoint_sha256
                && advance.observed_at >= admission.admitted_at
                && advance.observed_at < admission.expires_at,
            "committed mock effect has a different cursor predecessor"
        );
        let (before_identity, before_files) = pin_closed(&admission.req.staging_target)?;
        ensure!(
            before_identity.root == admission.checked.stage_identity.root
                && before_identity.main == admission.checked.stage_identity.main
                && before_files != admission.checked.stage_files,
            "committed mock effect lacks a changed closed stage or changed identity"
        );
        let mut conn = admission.db.connect()?;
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
        };
        drop(conn);
        let (stage_identity, stage_files) = pin_closed(&admission.req.staging_target)?;
        ensure!(
            stage_identity == before_identity && stage_files == before_files,
            "committed mock readback changed physical stage"
        );
        admission.revalidate()?;
        {
            let mut phase = admission
                .plain_text
                .lock()
                .map_err(|_| anyhow::anyhow!("mock plain text state poisoned"))?;
            ensure!(
                matches!(&*phase, MockPlainTextState::InFlight),
                "mock effect is no longer in flight"
            );
            *phase = MockPlainTextState::Committed {
                proof: Arc::new(proof),
                stage_identity,
                stage_files,
            };
        }
        admission.revalidate()?;
        self.finished = true;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn consume_verified(
    mock: &MockRuntimeAdmissionRequest,
    mock_sha: &str,
    runtime: &RuntimeVerificationRequest,
    admit: &AdmitGenesisRequest,
    index: &IndexRequest,
    req: PrepareRequest,
    prior: ConsumeRequest,
    reserved: ReservedReadOnlyCursedEvidence,
    preparation: InitialPreparationBinding,
    checked: VerifiedRuntimeOwnerContext,
    rollout: StablePrivateOwnerLock,
    control: StablePrivateOwnerLock,
    mut last_time: i64,
    plain: Option<(&observed_plain::MockPlainGenesisRequest, &str)>,
) -> Result<MockRuntimeAdmission> {
    require_mock_network_none()?;
    require_authored_synthetic(&prior)?;
    mock.require_distinct_root(runtime, admit, &req, index, &prior)?;
    let expected = expected_v2(&req, &prior);
    let path = prior.control.path.join("checkpoint.json");
    let protected = prior.protected.each_ref().map(|p| ProtectedRoot {
        path: &p.path,
        identity: p.identity,
    });
    // Repeat exact current physical checks after the full locked logical and
    // ordered index comparisons. No write can occur before these pass.
    let check_physical = || -> Result<()> {
        require_live_stage(&reserved.reservation, &reserved.evidence.origin)?;
        let (s, files) = pin_closed(&req.staging_target)?;
        ensure!(
            s == checked.stage_identity
                && files == checked.stage_files
                && runtime.read_owner(admit)?.staging == files,
            "initialized stage changed before mock CAS"
        );
        let generation = checked
            .index_path
            .parent()
            .context("missing checked index generation")?;
        ensure!(
            PrivateIdentity::directory(&index.output_root.path)? == index.output_root.identity
                && generation.parent() == Some(index.output_root.path.as_path()),
            "offline index output root changed"
        );
        let mut entries = fs::read_dir(&index.output_root.path)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|e| e.path().as_path() == generation)
                && entries.next().is_none(),
            "offline index generation membership changed"
        );
        let names = fs::read_dir(generation)?
            .map(|e| Ok::<_, std::io::Error>(e?.file_name()))
            .collect::<std::io::Result<BTreeSet<_>>>()?;
        let mut expected_names = BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if checked.index_files.wal.is_some() {
            expected_names.insert("search.db-wal".into());
        }
        let (identity, files) = pin_closed(&checked.index_path)?;
        ensure!(
            names == expected_names
                && identity == checked.index_identity
                && files == checked.index_files,
            "offline index changed before mock CAS"
        );
        read_index_receipt(&req, index)?;
        read_receipt(index, admit)?;
        Ok(())
    };
    let mut check_current = |temporary: Option<&Path>| -> Result<(MockIntent, i64)> {
        rollout.revalidate()?;
        control.revalidate()?;
        check_physical()?;
        let now = monotone_sample(&mut last_time, time_now()?)?;
        let intent = mock.current_intent(runtime, admit, &req, &prior, index, &checked, now)?;
        verify_consumed_control_locked_with_temp(
            &control,
            req.consume_request_raw.as_bytes(),
            &req.consume_request_sha256,
            &expected,
            now,
            req.consumed_at,
            temporary,
        )?;
        if let Some((effect, pin)) = plain {
            effect.check_current(
                pin, mock, mock_sha, &intent, runtime, admit, &req, &prior, index, &checked, now,
            )?;
        }
        Ok((intent, now))
    };
    let (intent, started_at) = check_current(None)?;
    let approved_effect = plain
        .map(|(effect, pin)| {
            effect.check_current(
                pin, mock, mock_sha, &intent, runtime, admit, &req, &prior, index, &checked,
                started_at,
            )
        })
        .transpose()?;
    let expires_at = approved_effect
        .as_ref()
        .map_or(intent.expires_at, |effect| effect.expires_at);
    let mut proposed = serde_json::json!({"version":3,"format":"anatase-mock-runtime-consumed-v3","phase":"mock_runtime_consumed_not_serving","synthetic_only":true,"owner_admitted":false,
        "previous_consumed_sha256":req.consumed_state_sha256,"mock_request_sha256":mock_sha,"mock_intent_sha256":mock.mock_intent_sha256,
        "verification_request_sha256":checked.verification_request_sha256,"verification_sha256":checked.comparison_digest()?,"runtime_verification_intent_sha256":checked.runtime_intent_sha256,
        "owner_receipt_sha256":checked.owner_receipt_sha256,"index_receipt_sha256":admit.index_receipt_sha256,"prepared_receipt_sha256":index.prepared_receipt_sha256,
        "poller_observation_sha256":admit.poller_observation_sha256,"sequence_domain_sha256":intent.sequence_domain_sha256,"cursor_sha256":intent.cursor_sha256,
        "binding":prior.binding,"source":prior.source,"generation":prior.generation,"nonce":intent.nonce,"initialization_nonce":prior.nonce,
        "observed_at":intent.observed_at,"expires_at":intent.expires_at,"consumed_at":started_at});
    if let Some(effect) = &approved_effect {
        proposed["plain_effect_request_sha256"] = serde_json::json!(effect.request_sha256);
        proposed["plain_effect_update_sha256"] = serde_json::json!(effect.update_sha256);
        proposed["plain_effect_nonce"] = serde_json::json!(effect.effect_nonce);
        proposed["plain_effect_loopback_port"] = serde_json::json!(effect.loopback_port);
        proposed["expires_at"] = serde_json::json!(expires_at);
    }
    let bytes = serde_json::to_vec(&proposed)?;
    ensure!(bytes.len() <= 16_384, "mock state oversized");
    let state_sha256 = sha(&bytes);
    let mut temp = tempfile::NamedTempFile::new_in(&prior.control.path)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    let temp_id = PrivateIdentity::regular(temp.path())?;
    let (_, final_now) = check_current(Some(temp.path()))?;
    drop(check_current);
    ensure!(
        PrivateIdentity::regular(temp.path())? == temp_id
            && read_private_bounded(temp.path(), 16_384)? == bytes,
        "mock CAS temporary changed"
    );
    let boundary = monotone_sample(&mut last_time, time_now()?)?;
    ensure!(
        boundary >= final_now && boundary < expires_at,
        "mock runtime intent expired before CAS"
    );
    let current = mock.current_intent(runtime, admit, &req, &prior, index, &checked, boundary)?;
    if let Some((effect, pin)) = plain {
        effect.check_current(
            pin, mock, mock_sha, &current, runtime, admit, &req, &prior, index, &checked, boundary,
        )?;
    }
    verify_consumed_control_locked_with_temp(
        &control,
        req.consume_request_raw.as_bytes(),
        &req.consume_request_sha256,
        &expected,
        boundary,
        req.consumed_at,
        Some(temp.path()),
    )?;
    // From rename onward all failure is indeterminate; never recreate v2 or
    // retry automatically. Old v1/v2 readers refuse this distinct v3 wire.
    let post = async {
        temp.persist(&path)?;
        fs::File::open(&prior.control.path)?.sync_all()?;
        rollout.revalidate()?;
        control.revalidate()?;
        let after = ExpectedReservedControl {
            state_identity: temp_id,
            state_sha256: &state_sha256,
            state_bytes: bytes.len() as u64,
            ..expected
        };
        ensure!(
            read_control_locked(
                &control,
                &prior.control.path,
                &path,
                &after,
                protected,
                None
            )? == bytes,
            "mock consumed exact readback mismatch"
        );
        check_physical()?;
        let now = monotone_sample(&mut last_time, time_now()?)?;
        let current = mock.current_intent(runtime, admit, &req, &prior, index, &checked, now)?;
        if let Some((effect, pin)) = plain {
            effect.check_current(
                pin, mock, mock_sha, &current, runtime, admit, &req, &prior, index, &checked, now,
            )?;
        }
        let db =
            turso::Builder::new_local(req.staging_target.to_str().context("mock source path")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
        Ok::<_, anyhow::Error>(db)
    }
    .await
    .context(
        "indeterminate mock runtime control consumption; independently reconcile before retry",
    )?;
    let capability = MockRuntimeAdmission {
        db: post,
        rollout,
        control,
        reserved,
        preparation,
        checked,
        req,
        prior,
        state_identity: temp_id,
        state_bytes: bytes,
        state_sha256,
        expires_at,
        admitted_at: started_at,
        last_time: AtomicI64::new(last_time),
        plain_text: Mutex::new(MockPlainTextState::Initial),
        plain_effect: approved_effect,
    };
    capability
        .revalidate()
        .context("indeterminate mock runtime capability handoff")?;
    Ok(capability)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mock_admission_request_requires_independent_verification_and_intent_pins() -> Result<()> {
        let d = tempfile::tempdir()?;
        let root = d.path().canonicalize()?;
        let id = PrivateIdentity::directory(&root)?;
        let h = "1".repeat(64);
        let mut complete = serde_json::json!({"format":"anatase-mock-runtime-admit-genesis-v1","verification_request_path":root.join("verify.json"),"verification_request_sha256":h,"expected_verification_sha256":h,"mock_intent_path":root.join("mock-runtime-intent.json"),"mock_intent_identity":id,"mock_intent_parent_identity":id,"mock_intent_sha256":h});
        assert!(serde_json::from_value::<MockRuntimeAdmissionRequest>(complete.clone()).is_ok());
        let keys = complete
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for field in keys {
            let value = complete.as_object_mut().unwrap().remove(&field).unwrap();
            assert!(
                serde_json::from_value::<MockRuntimeAdmissionRequest>(complete.clone()).is_err(),
                "missing {field}"
            );
            complete.as_object_mut().unwrap().insert(field, value);
        }
        complete["owner_admitted"] = serde_json::json!(true);
        assert!(serde_json::from_value::<MockRuntimeAdmissionRequest>(complete).is_err());
        Ok(())
    }
}
