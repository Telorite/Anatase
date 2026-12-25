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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) enum RuntimeAdmissionWire
{
    MockV3,
    SyntheticGenesisV4,
    SyntheticAnswerGenesisV4,
}
impl RuntimeAdmissionWire {
    fn request_format(self) -> &'static str {
        match self {
            Self::MockV3 => "anatase-mock-runtime-admit-genesis-v1",
            Self::SyntheticGenesisV4 => "anatase-synthetic-runtime-v4-genesis-request-v1",
            Self::SyntheticAnswerGenesisV4 => "anatase-synthetic-poll-answer-v4-genesis-request-v1",
        }
    }
    fn intent_filename(self) -> &'static str {
        match self {
            Self::MockV3 => "mock-runtime-intent.json",
            Self::SyntheticGenesisV4 => "runtime-v4-genesis-intent.json",
            Self::SyntheticAnswerGenesisV4 => "poll-answer-v4-genesis-intent.json",
        }
    }
    fn observation_format(self) -> &'static str {
        match self {
            Self::MockV3 => "anatase-mock-runtime-admission-intent-v1",
            Self::SyntheticGenesisV4 => "anatase-synthetic-runtime-v4-observed-context-v1",
            Self::SyntheticAnswerGenesisV4 => {
                "anatase-synthetic-poll-answer-v4-observed-context-v1"
            }
        }
    }
    fn purpose(self) -> &'static str {
        match self {
            Self::MockV3 => "synthetic_mock_only_not_serving",
            Self::SyntheticGenesisV4 => "synthetic_v4_genesis_not_serving",
            Self::SyntheticAnswerGenesisV4 => "synthetic_poll_answer_v4_genesis_not_serving",
        }
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn is_genesis(
        self,
    ) -> bool {
        matches!(
            self,
            Self::SyntheticGenesisV4 | Self::SyntheticAnswerGenesisV4
        )
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn require_authored(
        self,
        prior: &ConsumeRequest,
    ) -> Result<()> {
        match self {
            Self::MockV3 | Self::SyntheticGenesisV4 => require_authored_synthetic(prior),
            Self::SyntheticAnswerGenesisV4 => require_authored_answer_synthetic(prior),
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V4GenesisIntent {
    format: String,
    observation: MockIntent,
    initial_revision: crate::features::search_turso::native_revision::RevisionToken,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V4AnswerGenesisIntent {
    format: String,
    observation: MockIntent,
    initial_revision: crate::features::search_turso::native_revision::RevisionToken,
    approved_capture_receipt_sha256: String,
    source_clock: String,
}

/// Only constructed by the independently pinned current observation
/// comparison below, never by deserializing a current checkpoint.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct ApprovedGenesisIntent
{
    observation: MockIntent,
    initial_revision: crate::features::search_turso::native_revision::RevisionToken,
    approved_sha256: String,
}
impl ApprovedGenesisIntent {
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn context_parts(
        &self,
    ) -> (
        &str,
        &str,
        &str,
        &str,
        &str,
        i64,
        i64,
        &crate::features::search_turso::native_revision::RevisionToken,
    ) {
        let o = &self.observation;
        (
            &o.nonce,
            &self.approved_sha256,
            &o.source_binding_sha256,
            &o.profile_digest_sha256,
            &o.sequence_domain_sha256,
            o.observed_at,
            o.expires_at,
            &self.initial_revision,
        )
    }
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn expected_cursor_sha256(
        &self,
    ) -> &str {
        &self.observation.cursor_sha256
    }
}
enum CurrentRuntimeIntent {
    Mock(MockIntent),
    Genesis(ApprovedGenesisIntent),
}
impl CurrentRuntimeIntent {
    fn observation(&self) -> &MockIntent {
        match self {
            Self::Mock(v) => v,
            Self::Genesis(v) => &v.observation,
        }
    }
}

// Explicit synthetic-only allowlist for this test entry, not a production
// selector. Exact authored synthetic original and independently verified
// imported rows; no actual user/bot can be supplied to this path.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn require_authored_synthetic(
    prior: &ConsumeRequest,
) -> Result<()> {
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

// Separately reviewed compatible-v1 answer capture. No old fixture can
// satisfy this predicate, and the old V3/plain/genesis predicate above is
// unchanged. This synthetic-only gate must not admit arbitrary source pins.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) const ANSWER_CAPTURE_RECEIPT_SHA256:&str="62b8fb6d336fefc6276d64a4eaee921ef52b763e0997260771d3e2ba10ca863f";
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) const ANSWER_SOURCE_CLOCK:&str="2026-12-25T19:02:09.234389Z";
// Deterministic new profile from the separately reviewed capture and
// existing measured lexical provenance; neither old metadata nor a stage pin.
const ANSWER_PROFILE_SHA256: &str =
    "a95c70a3d38a2ba902eb2038b868a51887222be47645331b94ae6726f1e9203b";
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn require_answer_binding(
    binding: &crate::features::search_turso::witness_contract::Binding,
    source: &GenesisSource,
) -> Result<()> {
    ensure!(
        valid_sha(ANSWER_PROFILE_SHA256)
            && binding.instance == "cursed"
            && binding.bot == 123456
            && binding.chat == -1004242
            && binding.post_floor_pins_sha256
                == "1c0958f76a9149895008c9bc033f98d6d169e211869abba88ffc979b01f3f695"
            && binding.profile_metadata_sha256 == ANSWER_PROFILE_SHA256
            && binding.freeze_id
                == "ee90eb4add7941f5f10ce51cea44856d3c6c88d25b3b46f8ac289ef9f3834067"
            && source.snapshot_id
                == "879ad7a849dc6fd9aed288ec055d1be8e56b11a7c3a26aabb86a1affe8ff9e1b"
            && source.snapshot_rows_sha256
                == "a5cd39d944be6da423b9dad21348623a706000b83cd1013eccbea1dd5b01886c"
            && source.capture_seq == 0
            && source.wal_lsn == "0/1ED1B70"
            && source.source_database == "tg_ai_bot_cursedchat"
            && source.source_database_oid == 16384
            && source.source_catalog_sha256
                == "446f29c81cb9ae0a29cdf7f0c47c6522e0c8e79e4379abad0ef1bee8d711fb28"
            && source.source_journal_sha256
                == "fe70041d3cde8dc6047359cf552c9ad54b8ad18f9ac6e4f1ae9cfe8a010c6ae6"
            && source.sequence_manifest_sha256
                == "5d2a4cd4c34f52ea72cd3a8165abc517a1c9682d3ce6378464200a01075a555e"
            && source.stop_fence_sha256 == binding.freeze_id,
        "distinct reviewed authored PollAnswer synthetic provenance required"
    );
    Ok(())
}
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn require_authored_answer_synthetic(
    prior: &ConsumeRequest,
) -> Result<()> {
    require_answer_binding(&prior.binding, &prior.source)
}

pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn require_mock_network_none()
-> Result<()> {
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
        wire: RuntimeAdmissionWire,
        runtime: &RuntimeVerificationRequest,
        admit: &AdmitGenesisRequest,
        req: &PrepareRequest,
        prior: &ConsumeRequest,
        index: &IndexRequest,
        checked: &VerifiedRuntimeOwnerContext,
        now: i64,
    ) -> Result<CurrentRuntimeIntent> {
        wire.require_authored(prior)?;
        runtime.verify_current_intent(req, prior, admit, now)?;
        let verify = runtime.read_intent()?;
        let p = admit.verify_poller_observation(req, prior, now)?;
        singleton_private_parent(
            &self.mock_intent_path,
            self.mock_intent_parent_identity,
            wire.intent_filename(),
        )?;
        let raw = read_pinned(
            &self.mock_intent_path,
            self.mock_intent_identity,
            &self.mock_intent_sha256,
        )?;
        let current = match wire {
            RuntimeAdmissionWire::MockV3 => {
                CurrentRuntimeIntent::Mock(decode_pinned(&raw, &self.mock_intent_sha256)?)
            }
            RuntimeAdmissionWire::SyntheticGenesisV4 => {
                let v: V4GenesisIntent = decode_pinned(&raw, &self.mock_intent_sha256)?;
                ensure!(
                    v.format == "anatase-synthetic-runtime-v4-genesis-intent-v1"
                        && &v.initial_revision == checked.initial_revision()
                        && v.initial_revision.revision() == 0,
                    "independent synthetic genesis revision rejected"
                );
                CurrentRuntimeIntent::Genesis(ApprovedGenesisIntent {
                    observation: v.observation,
                    initial_revision: v.initial_revision,
                    approved_sha256: self.mock_intent_sha256.clone(),
                })
            }
            RuntimeAdmissionWire::SyntheticAnswerGenesisV4 => {
                let v: V4AnswerGenesisIntent = decode_pinned(&raw, &self.mock_intent_sha256)?;
                ensure!(
                    v.format == "anatase-synthetic-poll-answer-v4-genesis-intent-v1"
                        && v.approved_capture_receipt_sha256 == ANSWER_CAPTURE_RECEIPT_SHA256
                        && v.source_clock == ANSWER_SOURCE_CLOCK
                        && &v.initial_revision == checked.initial_revision()
                        && v.initial_revision.revision() == 0,
                    "independent authored answer genesis context rejected"
                );
                let source_clock =
                    chrono::DateTime::parse_from_rfc3339(ANSWER_SOURCE_CLOCK)?.timestamp();
                let expiry = source_clock
                    .checked_add(86400)
                    .context("answer expiry clock overflow")?;
                ensure!(
                    now >= source_clock && now < expiry && v.observation.expires_at <= expiry,
                    "independent authored answer source expired"
                );
                CurrentRuntimeIntent::Genesis(ApprovedGenesisIntent {
                    observation: v.observation,
                    initial_revision: v.initial_revision,
                    approved_sha256: self.mock_intent_sha256.clone(),
                })
            }
        };
        let intent = current.observation();
        ensure!(
            self.format == wire.request_format()
                && intent.format == wire.observation_format()
                && intent.purpose == wire.purpose()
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
        if wire.is_genesis() {
            ensure!(
                actual_cursor::cursor_checkpoint_digest(&checked.cursor_identity, 0, 0, None)?
                    == checked.cursor_sha256,
                "independent synthetic genesis cursor rejected"
            );
        }
        Ok(current)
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
    admission_request(path, approved_sha, plain, RuntimeAdmissionWire::MockV3)
        .await?
        .into_digest()
}

/// Private same-process synthetic genesis entry. No CLI, production owner
/// or serving permit. Only the exact separately approved v4 path is accepted.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) async fn admit_v4_genesis_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<runtime_checkpoint::InitializedRuntimeOwner> {
    admission_request(
        path,
        approved_sha,
        None,
        RuntimeAdmissionWire::SyntheticGenesisV4,
    )
    .await?
    .into_genesis()
}

/// Separate private same-process entry only for the exact new authored
/// PollAnswer capture. No CLI/ordinary owner or V3 request path.
async fn admit_answer_v4_genesis_from_file(
    path: &Path,
    approved_sha: &str,
) -> Result<runtime_checkpoint::InitializedRuntimeOwner> {
    admission_request(
        path,
        approved_sha,
        None,
        RuntimeAdmissionWire::SyntheticAnswerGenesisV4,
    )
    .await?
    .into_genesis()
}

async fn admission_request(
    path: &Path,
    approved_sha: &str,
    plain: Option<(&observed_plain::MockPlainGenesisRequest, &str)>,
    wire: RuntimeAdmissionWire,
) -> Result<LocalPreparationOutcome> {
    require_mock_network_none()?;
    let raw = read_private_bounded(path, 16_384)?;
    let mock: MockRuntimeAdmissionRequest = decode_pinned(&raw, approved_sha)?;
    ensure!(
        mock.format == wire.request_format()
            && (wire == RuntimeAdmissionWire::MockV3 || plain.is_none()),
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
    prepare_or_index_inner(
        &index.prepare_request_path,
        &index.prepare_request_sha256,
        Some((&index, &admit.index_request_sha256)),
        Some((&admit, &runtime.admission_request_sha256)),
        Some((&runtime, &mock.verification_request_sha256)),
        Some((&mock, approved_sha)),
        plain,
        wire,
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
    storage: RetainedOwnerStorage,
    preparation: InitialPreparationBinding,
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
        &self.storage.db
    }
    /// Common storage borrow only, not a way to adopt the v3 control
    /// state or to qualify another DB. A real repeated owner must be
    /// separately admitted with v4 current state.
    fn checkpoint_storage(&self) -> runtime_checkpoint::HeldRuntimeCheckpointStorage<'_> {
        runtime_checkpoint::HeldRuntimeCheckpointStorage::from_owner(&self.storage)
    }
    /// Only the exact plain-text archive reducer's configuration inputs.
    /// All other profile domains still require separate runtime admission.
    pub(crate) fn require_plain_text_archive_config(
        &self,
        config: &crate::config::Config,
    ) -> Result<(i64, i64, i64, i64, i64, i64)> {
        self.revalidate()?;
        require_retained_plain_text_archive_config(&self.storage, config)
    }
    pub(crate) fn control_state_sha256(&self) -> &str {
        &self.state_sha256
    }
    pub(in crate::db::native_import_origin) fn index_receipt_sha256(&self) -> &str {
        &self.storage.index_receipt_sha256
    }
    pub(in crate::db::native_import_origin) fn require_retained_index(
        &self,
        path: &std::path::Path,
    ) -> Result<()> {
        self.revalidate()?;
        ensure!(
            path == self.storage.checked.index_path
                && pin_closed(path)?
                    == (
                        self.storage.checked.index_identity.clone(),
                        copy_closed(&self.storage.checked.index_files)
                    ),
            "actual committed proof retained index differs"
        );
        let generation = path.parent().context("missing retained index generation")?;
        let names = fs::read_dir(generation)?
            .map(|entry| Ok::<_, std::io::Error>(entry?.file_name()))
            .collect::<std::io::Result<BTreeSet<_>>>()?;
        let mut expected = BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if self.storage.checked.index_files.wal.is_some() {
            expected.insert("search.db-wal".into());
        }
        ensure!(
            names == expected,
            "actual retained index membership differs"
        );
        self.revalidate()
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
        self.storage
            .reserved
            .initial_fragments
            .actual_initialized_source(
                &self.storage.reserved.evidence,
                &self.preparation,
                &self.storage.checked.owner_receipt_sha256,
                &self.storage.checked.verified,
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
        self.storage.rollout.revalidate()?;
        self.storage.control.revalidate()?;
        require_live_stage(
            &self.storage.reserved.reservation,
            &self.storage.reserved.evidence.origin,
        )?;
        let expected = ExpectedReservedControl {
            state_identity: self.state_identity,
            state_sha256: &self.state_sha256,
            state_bytes: self.state_bytes.len() as u64,
            ..expected_v2(&self.storage.req, &self.storage.prior)
        };
        let storage = self.checkpoint_storage();
        ensure!(
            read_control_locked(
                storage.control_lock(),
                storage.control_root(),
                &storage.control_root().join("checkpoint.json"),
                &expected,
                storage.protected(),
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
                    pin_closed(&self.storage.req.staging_target)?
                        == (
                            self.storage.checked.stage_identity.clone(),
                            copy_closed(&self.storage.checked.stage_files)
                        ),
                    "mock initial physical pin changed"
                ),
                MockPlainTextState::InFlight => (),
                MockPlainTextState::Committed {
                    stage_identity,
                    stage_files,
                    ..
                } => ensure!(
                    pin_closed(&self.storage.req.staging_target)?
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
        let (before_identity, before_files) = pin_closed(&self.storage.req.staging_target)?;
        ensure!(
            before_identity == self.storage.checked.stage_identity
                && before_files == self.storage.checked.stage_files,
            "mock effect prior stage pin differs"
        );
        let mut conn = self.storage.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        let checked =
            actual_cursor::verify_initialized_discovery_on(&tx, &self.storage.checked.verified)
                .await;
        match checked {
            Ok(cursor) if cursor == self.storage.checked.cursor_sha256 => tx.commit().await?,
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
            pin_closed(&self.storage.req.staging_target)? == (before_identity, before_files),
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
            let facts = actual_cursor::verified_genesis_facts(&self.storage.checked.verified);
            actual_cursor::verify_discovery_owner_on(conn, &facts)
                .await
                .and_then(|cursor| {
                    ensure!(
                        cursor == self.storage.checked.cursor_sha256,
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
            identity: &self.admission.storage.checked.cursor_identity,
            checkpoint_sha256: self.admission.storage.checked.cursor_sha256,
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
            advance.old_checkpoint_sha256 == admission.storage.checked.cursor_sha256
                && advance.old_offset == 0
                && advance.old_serial == 0
                && advance.next_offset > 0
                && advance.next_serial == 1
                && advance.next_checkpoint_sha256 != advance.old_checkpoint_sha256
                && advance.observed_at >= admission.admitted_at
                && advance.observed_at < admission.expires_at,
            "committed mock effect has a different cursor predecessor"
        );
        let (before_identity, before_files) = pin_closed(&admission.storage.req.staging_target)?;
        ensure!(
            before_identity.root == admission.storage.checked.stage_identity.root
                && before_identity.main == admission.storage.checked.stage_identity.main
                && before_files != admission.storage.checked.stage_files,
            "committed mock effect lacks a changed closed stage or changed identity"
        );
        let mut conn = admission.storage.db.connect()?;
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
        let (stage_identity, stage_files) = pin_closed(&admission.storage.req.staging_target)?;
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

/// The exact consumed-v2 CAS just completed in this process with the
/// retained locks and handle. Private constructor fields prevent a raw
/// current-file read or arbitrary digest from substituting for it.
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) struct ConclusiveGenesisPublication
{
    proposed: runtime_checkpoint::ProposedRuntimeGenesis,
    storage: RetainedOwnerStorage,
    preparation: InitialPreparationBinding,
    identity: PrivateIdentity,
    digest: String,
    bytes: Vec<u8>,
    last_time: i64,
}
impl ConclusiveGenesisPublication {
    pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) fn into_parts(
        self,
    ) -> (
        runtime_checkpoint::ProposedRuntimeGenesis,
        RetainedOwnerStorage,
        InitialPreparationBinding,
        PrivateIdentity,
        String,
        Vec<u8>,
        i64,
    ) {
        (
            self.proposed,
            self.storage,
            self.preparation,
            self.identity,
            self.digest,
            self.bytes,
            self.last_time,
        )
    }
}
pub(in crate::db::native_import_origin::staging_reservation::actual_prepare_entry) enum RuntimeAdmissionOutcome
{
    Mock(MockRuntimeAdmission),
    Genesis(runtime_checkpoint::InitializedRuntimeOwner),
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
    wire: RuntimeAdmissionWire,
) -> Result<RuntimeAdmissionOutcome> {
    require_mock_network_none()?;
    wire.require_authored(&prior)?;
    ensure!(
        mock.format == wire.request_format()
            && (wire == RuntimeAdmissionWire::MockV3 || plain.is_none()),
        "invalid synthetic runtime admission wire"
    );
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
    let mut check_current = |temporary: Option<&Path>| -> Result<(CurrentRuntimeIntent, i64)> {
        rollout.revalidate()?;
        control.revalidate()?;
        check_physical()?;
        let now = monotone_sample(&mut last_time, time_now()?)?;
        let intent =
            mock.current_intent(wire, runtime, admit, &req, &prior, index, &checked, now)?;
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
                pin,
                mock,
                mock_sha,
                intent.observation(),
                runtime,
                admit,
                &req,
                &prior,
                index,
                &checked,
                now,
            )?;
        }
        Ok((intent, now))
    };
    let (checked_intent, started_at) = check_current(None)?;
    let intent = checked_intent.observation();
    let approved_effect = plain
        .map(|(effect, pin)| {
            effect.check_current(
                pin, mock, mock_sha, intent, runtime, admit, &req, &prior, index, &checked,
                started_at,
            )
        })
        .transpose()?;
    let expires_at = approved_effect
        .as_ref()
        .map_or(intent.expires_at, |effect| effect.expires_at);
    let genesis = match &checked_intent {
        CurrentRuntimeIntent::Mock(_) => None,
        CurrentRuntimeIntent::Genesis(approval) => Some(runtime_checkpoint::propose_genesis(
            approval,
            &req,
            &prior,
            &checked,
            &admit.index_receipt_sha256,
            started_at,
        )?),
    };
    let bytes = match &genesis {
        None => {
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
                if let Some(offset) = effect.final_offset() {
                    proposed["plain_effect_synthetic_final_offset"] = serde_json::json!(offset);
                }
            }
            serde_json::to_vec(&proposed)?
        }
        Some(genesis) => genesis.bytes()?,
    };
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
    let current = mock.current_intent(
        wire, runtime, admit, &req, &prior, index, &checked, boundary,
    )?;
    if let Some((effect, pin)) = plain {
        effect.check_current(
            pin,
            mock,
            mock_sha,
            current.observation(),
            runtime,
            admit,
            &req,
            &prior,
            index,
            &checked,
            boundary,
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
    if wire.is_genesis() {
        check_physical()?;
        rollout.revalidate()?;
        control.revalidate()?;
        verify_consumed_control_locked_with_temp(
            &control,
            req.consume_request_raw.as_bytes(),
            &req.consume_request_sha256,
            &expected,
            boundary,
            req.consumed_at,
            Some(temp.path()),
        )?;
        ensure!(
            PrivateIdentity::regular(temp.path())? == temp_id
                && crate::features::search_turso::witness_control_read::same_open_file(
                    &temp.as_file().metadata()?,
                    &fs::symlink_metadata(temp.path())?,
                )
                && read_private_bounded(temp.path(), 16_384)? == bytes,
            "synthetic v4 genesis temporary changed at publication boundary"
        );
        let final_time = monotone_sample(&mut last_time, time_now()?)?;
        mock.current_intent(
            wire, runtime, admit, &req, &prior, index, &checked, final_time,
        )?;
        let final_time = monotone_sample(&mut last_time, time_now()?)?;
        ensure!(
            final_time < expires_at,
            "synthetic v4 genesis expired before publication"
        );
    }
    // From rename onward all failure is indeterminate; never recreate v2 or
    // retry automatically. Old v1/v2 readers refuse both newer wires.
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
        let current =
            mock.current_intent(wire, runtime, admit, &req, &prior, index, &checked, now)?;
        if let Some((effect, pin)) = plain {
            effect.check_current(
                pin,
                mock,
                mock_sha,
                current.observation(),
                runtime,
                admit,
                &req,
                &prior,
                index,
                &checked,
                now,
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
    let storage = RetainedOwnerStorage {
        db: post,
        rollout,
        control,
        reserved,
        checked,
        req,
        prior,
        index_receipt_sha256: admit.index_receipt_sha256.clone(),
        index_output_root: crate::features::search_turso::witness_control_record::RootPin {
            path: index.output_root.path.clone(),
            identity: index.output_root.identity,
        },
    };
    if let Some(genesis) = genesis {
        let publication = ConclusiveGenesisPublication {
            proposed: genesis,
            storage,
            preparation,
            identity: temp_id,
            digest: state_sha256,
            bytes,
            last_time,
        };
        return runtime_checkpoint::finish_genesis(publication, |storage, now| {
            mock.current_intent(
                wire,
                runtime,
                admit,
                &storage.req,
                &storage.prior,
                index,
                &storage.checked,
                now,
            )?;
            Ok(())
        })
        .await
        .map(RuntimeAdmissionOutcome::Genesis)
        .context(
            "indeterminate synthetic v4 genesis handoff; independently reconcile before retry",
        );
    }
    let capability = MockRuntimeAdmission {
        storage,
        preparation,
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
    Ok(RuntimeAdmissionOutcome::Mock(capability))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn runtime_wires_have_distinct_request_intent_and_purpose() {
        let old = RuntimeAdmissionWire::MockV3;
        let new = RuntimeAdmissionWire::SyntheticGenesisV4;
        assert_ne!(old.request_format(), new.request_format());
        assert_ne!(old.intent_filename(), new.intent_filename());
        assert_ne!(old.observation_format(), new.observation_format());
        assert_ne!(old.purpose(), new.purpose());
    }

    /// Two actual successful ordered loopback responses and exactly two
    /// held terminal/archive/cursor commits, each followed by durable v4
    /// checkpoint publication before any subsequent request. No wire final.
    #[tokio::test]
    #[ignore = "requires fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_two_observed_plain_text_checkpoints() -> Result<()> {
        boxed_actual_v4_profile_fixture(0).await
    }
    #[tokio::test]
    #[ignore = "requires separate fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_profile_recovery_failed_fetch_checkpoint() -> Result<()> {
        boxed_actual_v4_profile_fixture(1).await
    }
    #[tokio::test]
    #[ignore = "requires separate fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_profile_recovery_foreign_identity_refused() -> Result<()> {
        boxed_actual_v4_profile_fixture(2).await
    }
    #[tokio::test]
    #[ignore = "requires separate fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_poll_expiry_after_profile_checkpoint() -> Result<()> {
        boxed_actual_v4_profile_fixture(3).await
    }

    #[tokio::test]
    #[ignore = "requires separate fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_confirmed_health_archive_checkpoint() -> Result<()> {
        boxed_actual_v4_profile_fixture(4).await
    }

    #[tokio::test]
    #[ignore = "requires distinct independently pinned new authored answer capture, fresh stage and isolated loopback namespace"]
    async fn actual_v4_authored_poll_answer_maintenance_checkpoints() -> Result<()> {
        boxed_actual_v4_profile_fixture(5).await
    }

    type FixtureFuture<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>>;

    // The full authored test prefix is already a large debug-build future.
    // Allocate this independent worker/transport phase in a separate
    // synchronous non-inlined factory; retain the exact same owner/state.
    #[inline(never)]
    fn boxed_health_archive_phase<'a>(
        state: &'a crate::state::AppState,
        owner: &'a std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> FixtureFuture<'a> {
        Box::pin(run_health_archive_phase(state, owner))
    }
    async fn run_health_archive_phase(
        state: &crate::state::AppState,
        owner: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> Result<()> {
        use crate::features::jobs::worker::{WorkerId, WorkerSupervisor};
        use axum::{
            Json, Router,
            body::Bytes,
            extract::DefaultBodyLimit,
            http::{Method, StatusCode, Uri},
        };
        use std::{
            net::Ipv4Addr,
            sync::{Arc, atomic::AtomicUsize},
            time::Duration,
        };
        let before = owner.test_current_summary()?;
        assert_eq!(before["poll_prune"]["removed"], 2);
        assert!(before["health_archive"].is_null());
        let date = chrono::Utc::now().timestamp();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let wires = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let seen = wires.clone();
        let ok = accepted.clone();
        let router=Router::new().fallback(move |method:Method,uri:Uri,body:Bytes|{
            let seen=seen.clone();let ok=ok.clone();async move{
                let ordinal=seen.fetch_add(1,Ordering::AcqRel);
                if ordinal==0 && method==Method::POST
                    && uri.path()=="/bot123456:offline/SendMessage"&&uri.query().is_none()
                    && serde_json::from_slice::<serde_json::Value>(&body).ok().as_ref()
                        ==Some(&serde_json::json!({"chat_id":-1004242i64,"text":"synthetic health archive confirmation"})){
                    ok.fetch_add(1,Ordering::AcqRel);
                    (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":{
                        "message_id":900003,"date":date,
                        "chat":{"id":-1004242i64,"type":"supergroup","title":"synthetic archive fixture"},
                        "from":{"id":123456,"is_bot":true,"first_name":"Synthetic Health Bot","username":"synthetic_health_bot"},
                        "text":"synthetic health archive confirmation"}})))
                }else{(StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"authored health fixture refused"})))}
            }
        }).layer(DefaultBodyLimit::max(4096));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        struct AbortServer(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for AbortServer {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let mut server = AbortServer(tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        }));
        let mut workers = WorkerSupervisor::new();
        let lane =
            crate::telegram::archive::ActualSyntheticHealthArchive::spawn(&mut workers, state)?;
        assert_eq!(workers.registered_count(WorkerId::HealthArchive), 1);
        assert!(
            crate::telegram::archive::ActualSyntheticHealthArchive::spawn(&mut workers, state)
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, before);
        tokio::time::timeout(
            Duration::from_secs(10),
            lane.send_fixture(state, port, date),
        )
        .await??;
        let after = owner.test_current_summary()?;
        ensure!(
            after["health_archive"]["message_id"] == 900003
                && after["health_archive"]["wire_date"] == date
                && after["health_archive"]["prior_control_sha256"] == before["sha"]
                && after["health_archive"]["archive_row_id"]
                    .as_i64()
                    .is_some_and(|id| id > 0)
                && after["health_archive"]["message_sha256"]
                    .as_str()
                    .is_some_and(valid_sha)
                && after["health_archive"]["identity_allocator_sha256"]
                    .as_str()
                    .is_some_and(valid_sha),
            "actual confirmed health checkpoint proof differs"
        );
        ensure!(
            after["sha"] != before["sha"]
                && after["previous_sha"] == before["sha"]
                && after["stage"] != before["stage"]
                && after["revision"].as_i64() == before["revision"].as_i64().map(|n| n + 2)
                && after["personal"].as_i64() == before["personal"].as_i64().map(|n| n + 1),
            "actual confirmed health durable effect delta differs"
        );
        for key in [
            "serial",
            "offset",
            "terminal_count",
            "terminal",
            "chain",
            "index",
            "worker",
            "membership",
            "profile_refresh",
            "poll_prune",
            "refreshed_index",
            "poll_answer",
        ] {
            assert_eq!(before[key], after[key], "actual health changed {key}");
        }
        // Repeat is refused before a transport request; no additional
        // generic receipt, archive write or Telegram acknowledgement.
        assert!(lane.send_fixture(state, port, date).await.is_err());
        assert!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await
                .is_err()
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(owner.test_current_summary()?, after);
        drop(lane);
        workers.shutdown_and_drain().await;
        assert!(workers.selected_drained_cleanly());
        shutdown_tx
            .send(())
            .map_err(|_| anyhow::anyhow!("authored health mock stopped"))?;
        tokio::time::timeout(Duration::from_secs(5), &mut server.0).await???;
        ensure!(
            wires.load(Ordering::Acquire) == 1 && accepted.load(Ordering::Acquire) == 1,
            "actual confirmed health wire census differs"
        );
        Ok(())
    }

    // Keep this new authored maintenance phase separately boxed; the
    // preceding fixture still holds the same owner and index generations.
    #[inline(never)]
    fn boxed_poll_answer_phase<'a>(
        state: &'a crate::state::AppState,
        owner: &'a std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> FixtureFuture<'a> {
        Box::pin(run_poll_answer_phase(state, owner))
    }
    async fn run_poll_answer_phase(
        state: &crate::state::AppState,
        owner: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> Result<()> {
        let before = owner.test_current_summary()?;
        assert!(
            before["poll_prune"].is_null()
                && before["poll_answer"].is_null()
                && before["health_archive"].is_null()
        );
        assert_eq!(before["profile_refresh"]["outcome"], "profile_ready");
        assert_eq!(before["refreshed_index"]["current"], false);
        // Old exact two-row expiry controller must not be used on this
        // four-row recipe: the dedicated new path alone observes both
        // separate ordinary expiry and authored vote CAS transitions.
        let prune_sha = state
            .actual_receipt_owner()?
            .process_actual_authored_answer_maintenance(&state.config)
            .await?;
        let after = owner.test_current_summary()?;
        let pin = &after["poll_answer"];
        ensure!(
            pin["capture_receipt_sha256"] == ANSWER_CAPTURE_RECEIPT_SHA256
                && pin["expired"] == 2
                && pin["consumed"] == 1
                && pin["prune_predecessor_sha256"] == before["sha"]
                && pin["replay_predecessor_sha256"] == prune_sha
                && after["previous_sha"] == prune_sha
                && pin["original_bag_sha256"].as_str().is_some_and(valid_sha)
                && pin["post_prune_bag_sha256"].as_str().is_some_and(valid_sha)
                && pin["post_replay_bag_sha256"]
                    .as_str()
                    .is_some_and(valid_sha)
                && pin["original_bag_sha256"] != pin["post_prune_bag_sha256"]
                && pin["post_replay_bag_sha256"] != pin["post_prune_bag_sha256"]
                && pin["post_replay_bag_sha256"] != pin["original_bag_sha256"],
            "authored answer expiry and replay checkpoint proofs differ"
        );
        let p = crate::db::turso_time::parse_canonical_timestamp(
            pin["prune_cutoff"]
                .as_str()
                .context("missing prune cutoff")?,
        )
        .context("invalid prune cutoff")?;
        let r = crate::db::turso_time::parse_canonical_timestamp(
            pin["replay_cutoff"]
                .as_str()
                .context("missing replay cutoff")?,
        )
        .context("invalid replay cutoff")?;
        ensure!(
            p <= r
                && prune_sha != before["sha"]
                && after["sha"] != prune_sha
                && after["stage"] != before["stage"]
                && after["revision"].as_i64() == before["revision"].as_i64().map(|n| n + 1),
            "authored answer durable vote transition differs"
        );
        for key in [
            "serial",
            "offset",
            "personal",
            "terminal_count",
            "terminal",
            "chain",
            "index",
            "worker",
            "membership",
            "profile_refresh",
            "poll_prune",
            "refreshed_index",
            "health_archive",
        ] {
            assert_eq!(before[key], after[key], "authored answer changed {key}");
        }
        assert!(
            state
                .actual_receipt_owner()?
                .process_actual_authored_answer_maintenance(&state.config)
                .await
                .is_err()
        );
        assert!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await
                .is_err()
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(owner.test_current_summary()?, after);
        Ok(())
    }

    // Keep the new maintenance operation out of the large preceding
    // fixture poll frame, including its by-value future construction.
    #[inline(never)]
    fn boxed_poll_expiry_phase<'a>(
        state: &'a crate::state::AppState,
        owner: &'a std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        allow: bool,
    ) -> FixtureFuture<'a> {
        Box::pin(run_poll_expiry_phase(state, owner, allow))
    }

    async fn run_poll_expiry_phase(
        state: &crate::state::AppState,
        owner: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        allow: bool,
    ) -> Result<()> {
        let before = owner.test_current_summary()?;
        if !allow {
            // The refreshed index is still current, and there is no
            // profile successor yet. Refusal must not change anything.
            assert_eq!(before["refreshed_index"]["current"], true);
            assert!(before["profile_refresh"].is_null());
            assert!(
                state
                    .actual_receipt_owner()?
                    .prune_actual_synthetic_expired_poll_inbox(&state.config)
                    .await
                    .is_err()
            );
            assert_eq!(owner.test_current_summary()?, before);
            return Ok(());
        }
        // Real source-compatible owner after all preceding ordinary
        // typed fixture lanes, including successful profile mutation.
        assert_eq!(before["profile_refresh"]["outcome"], "profile_ready");
        assert_eq!(before["refreshed_index"]["current"], false);
        assert!(before["poll_prune"].is_null());
        let removed = state
            .actual_receipt_owner()?
            .prune_actual_synthetic_expired_poll_inbox(&state.config)
            .await?;
        assert_eq!(removed, 2);
        let after = owner.test_current_summary()?;
        ensure!(
            after["poll_prune"]["removed"] == 2
                && after["poll_prune"]["prior_control_sha256"] == before["sha"]
                && after["poll_prune"]["prior_bag_sha256"]
                    .as_str()
                    .is_some_and(valid_sha)
                && after["poll_prune"]["post_bag_sha256"]
                    .as_str()
                    .is_some_and(valid_sha)
                && after["poll_prune"]["prior_bag_sha256"]
                    != after["poll_prune"]["post_bag_sha256"]
                && after["poll_prune"]["cutoff"]
                    .as_str()
                    .is_some_and(|v| crate::db::turso_time::parse_canonical_timestamp(v).is_some()),
            "actual expiry-only proof differs"
        );
        ensure!(
            after["sha"] != before["sha"]
                && after["previous_sha"] == before["sha"]
                && after["stage"] != before["stage"],
            "actual expiry checkpoint did not durably advance"
        );
        for key in [
            "serial",
            "offset",
            "revision",
            "personal",
            "terminal_count",
            "terminal",
            "chain",
            "index",
            "worker",
            "membership",
            "profile_refresh",
            "refreshed_index",
        ] {
            assert_eq!(before[key], after[key], "actual expiry changed {key}");
        }
        assert!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await
                .is_err()
        );
        assert!(
            state
                .actual_receipt_owner()?
                .prune_actual_synthetic_expired_poll_inbox(&state.config)
                .await
                .is_err()
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(owner.test_current_summary()?, after);
        Ok(())
    }

    // A non-inlined constructor keeps the large debug-build future's
    // by-value construction temporary out of the Tokio test poll frame.
    // The test body polls only a heap-owned pointer, as in the actual
    // dispatcher’s boxed listener stream.
    #[inline(never)]
    fn boxed_actual_v4_profile_fixture(profile_mode: u8) -> FixtureFuture<'static> {
        Box::pin(run_actual_v4_profile_fixture(profile_mode))
    }

    async fn run_actual_v4_profile_fixture(profile_mode: u8) -> Result<()> {
        ensure!(profile_mode <= 5, "invalid authored profile fixture mode");
        use axum::{
            Json, Router,
            body::Bytes,
            extract::DefaultBodyLimit,
            http::{Method, StatusCode, Uri},
        };
        use futures_util::StreamExt;
        use std::{
            net::{Ipv4Addr, SocketAddr},
            sync::{Arc, Mutex, atomic::AtomicUsize},
            time::Duration,
        };
        use teloxide::{
            Bot,
            prelude::RequesterExt,
            types::{AllowedUpdate, ParseMode},
            update_listeners::{
                AdmissionUnconfirmed, AsUpdateStream, DurablePollRequest, DurablePollingError,
                Polling, RequestPermitUnconfirmed, UpdateListener,
            },
        };
        require_mock_network_none()?;
        let path = PathBuf::from(
            std::env::var_os("ANATASE_TEST_V4_GENESIS_REQUEST")
                .context("missing synthetic v4 fixture request")?,
        );
        let approved = std::env::var("ANATASE_TEST_V4_GENESIS_REQUEST_SHA256")
            .context("missing independent synthetic v4 request pin")?;
        let owner = Arc::new(if profile_mode == 5 {
            // The new explicit request is not a valid old v4 wire; refusal
            // must occur before its control or owned stage is consumed.
            assert!(admit_v4_genesis_from_file(&path, &approved).await.is_err());
            admit_answer_v4_genesis_from_file(&path, &approved).await?
        } else {
            admit_v4_genesis_from_file(&path, &approved).await?
        });
        let initial = owner.test_current_summary()?;
        let state = crate::state::AppState::from_actual_synthetic_owner(
            crate::config::mock_plain_archive_config()?,
            owner.clone(),
        )?;
        let first_wire = actual_cursor::authored_v4_plain_update(0)?;
        let second_wire = actual_cursor::authored_v4_plain_update(1)?;
        let expected_first: teloxide::types::Update = serde_json::from_value(first_wire.clone())?;
        let expected_second: teloxide::types::Update = serde_json::from_value(second_wire.clone())?;
        state
            .test_assert_actual_receipt_binding(&owner, &expected_first)
            .await?;
        assert_eq!(owner.test_current_summary()?, initial);
        async fn check_registry_health(
            state: &crate::state::AppState,
            expected_pending: i64,
        ) -> Result<()> {
            use crate::features::health::HealthStatus;
            let previous = state.health.snapshot().revision;
            state.health.refresh_actual_synthetic(state)?;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let sample = state.health.snapshot();
                    if !sample.busy && sample.revision > previous {
                        ensure!(
                            sample
                                .checks
                                .get("turso")
                                .is_some_and(|s| s.status == HealthStatus::Healthy
                                    && s.detail.contains("not serving"))
                                && sample.checks.get("queues").is_some_and(|s| s.status
                                    == HealthStatus::Unknown
                                    && s.detail
                                        .split_whitespace()
                                        .any(|token| token
                                            == format!("embeddings={expected_pending}")))
                                && sample.checks.get("voice").is_some_and(|s| matches!(
                                    s.status,
                                    HealthStatus::Unknown | HealthStatus::Degraded
                                ))
                                && sample
                                    .checks
                                    .get("llm")
                                    .is_some_and(|s| s.status == HealthStatus::Unknown)
                                && sample
                                    .checks
                                    .get("agent_mcp")
                                    .is_some_and(|s| s.status == HealthStatus::Unknown)
                                && !sample.checks.contains_key("postgres")
                                && sample.workers.is_empty(),
                            "actual synthetic health snapshot differs"
                        );
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await??;
            Ok(())
        }
        // Original scorer parity is checked inside the exact guarded read
        // in test builds. Verify independently authored count deltas for
        // the same actor across both complete token and phrase paths.
        async fn topword_counts(state: &crate::state::AppState) -> Result<[(i64, i64); 4]> {
            let mut result = [(0, 0); 4];
            for (i, word) in [
                "синтетический",
                "синтетический архив",
                "проверка",
                "продолжение",
            ]
            .into_iter()
            .enumerate()
            {
                let report =
                    crate::features::stats::actual_synthetic_top_word_report(state, -1004242, word)
                        .await?;
                ensure!(report.word == word, "actual topword report word mismatch");
                if let Some(user) = report.users.iter().find(|u| u.user.user_id == 7105) {
                    result[i] = (user.occurrences, user.messages);
                }
            }
            Ok(result)
        }
        // The ordinary PG/native incoming archive records transaction NOW,
        // not Telegram's historical wire date. Independently sample the
        // real pre-yield archive commit bracket, prove the exact stored
        // creation timestamp against it, and expect each complete bracket
        // inside or outside the original half-open rolling window.
        type CreationBracket = (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>);
        fn sampled_archive_clock() -> Result<chrono::DateTime<chrono::Utc>> {
            chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros())
                .context("invalid independent archive clock sample")
        }
        async fn topmsg_counts(
            state: &crate::state::AppState,
            committed: &[CreationBracket],
        ) -> Result<[(crate::features::stats::types::UserActivity, i64); 4]> {
            use crate::features::stats::types::{RankingLookback, UserActivity};
            use chrono::{DateTime, Days, Utc};
            let mut result = [(UserActivity::default(), 0); 4];
            for (i, lookback) in [
                None,
                RankingLookback::from_days(u16::MAX),
                RankingLookback::from_days(30),
                RankingLookback::from_days(1),
            ]
            .into_iter()
            .enumerate()
            {
                let includes = |at: DateTime<Utc>| -> Result<i64> {
                    let Some(period) = lookback else {
                        return Ok(i64::try_from(committed.len())?);
                    };
                    let start = at
                        .checked_sub_days(Days::new(u64::from(period.days())))
                        .context("invalid independent rolling start")?;
                    let mut count = 0i64;
                    for &(before, after) in committed {
                        let inside = start <= before && after < at;
                        let outside = after < start || before >= at;
                        ensure!(
                            inside || outside,
                            "authored transaction creation bracket crosses rolling boundary"
                        );
                        count += i64::from(inside);
                    }
                    Ok(count)
                };
                let expected = includes(Utc::now())?;
                let report = crate::features::stats::actual_synthetic_top_messages_report(
                    state, -1004242, lookback,
                )
                .await?;
                ensure!(
                    expected == includes(Utc::now())?,
                    "authored fixture lies on a live ranking boundary"
                );
                assert_eq!(report.lookback, lookback);
                result[i] = (
                    report
                        .users
                        .iter()
                        .find(|u| u.user.user_id == 7105)
                        .map(|u| u.activity)
                        .unwrap_or_default(),
                    expected,
                );
            }
            Ok(result)
        }
        // A direct personal report is confined to the same actual owner
        // and observed actor relation, including stored presentation only.
        // Test the full independently compared lexical bag and activity,
        // beyond the existing top-10 display prefix.
        assert!(
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7105)
                .await?
                .is_none()
        );
        assert!(
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, i64::MAX)
                .await?
                .is_none()
        );
        assert!(
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, 0)
                .await
                .is_err()
        );
        assert!(
            crate::features::stats::actual_synthetic_me_report(&state, -1004243, 7001)
                .await
                .is_err()
        );
        let initial_words = topword_counts(&state).await?;
        let initial_ranks = topmsg_counts(&state, &[]).await?;
        assert!(
            crate::features::stats::actual_synthetic_top_messages_report(&state, -1004243, None)
                .await
                .is_err()
        );
        assert!(
            crate::features::stats::actual_synthetic_top_word_report(
                &state,
                -1004243,
                "синтетический"
            )
            .await
            .is_err()
        );
        // Invalid normalized command word must close the real read by
        // rollback and reverify the same owner, not poison a healthy one.
        assert!(
            crate::features::stats::actual_synthetic_top_word_report(&state, -1004242, "")
                .await
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, initial);
        let read = owner.begin_actual_health_read()?;
        assert!(
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7001)
                .await
                .is_err()
        );
        assert!(
            crate::features::stats::actual_synthetic_top_messages_report(&state, -1004242, None)
                .await
                .is_err()
        );
        assert!(
            crate::features::stats::actual_synthetic_top_word_report(
                &state,
                -1004242,
                "синтетический"
            )
            .await
            .is_err()
        );
        // Claim is synchronous before SQL; neither a second health read
        // nor request can overlap this exact retained current.
        assert!(owner.begin_actual_health_read().is_err());
        assert!(owner.prepare_synthetic_observation().await.is_err());
        let initial_counts = read.collect().await??;
        assert_eq!(initial_counts.inbox_pending, 0);
        assert_eq!(owner.test_current_summary()?, initial);
        check_registry_health(&state, initial_counts.embedding_pending).await?;
        assert_eq!(owner.test_current_summary()?, initial);
        let first = owner.prepare_synthetic_observation().await?;
        assert_eq!(first.expected_offset(), 0);
        // Actual health must not borrow a current with a request outstanding.
        assert!(owner.begin_actual_health_read().is_err());
        // No second outstanding request may borrow the same current pin.
        assert!(owner.prepare_synthetic_observation().await.is_err());
        let ticket = Arc::new(Mutex::new(Some(first)));
        let observations = Arc::new(AtomicUsize::new(0));
        let wires = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let dispatch = Arc::new(Mutex::new(None::<crate::db::ActualCommittedDispatch>));
        let listener =
            tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let bind = listener.local_addr()?;
        ensure!(
            bind.ip().is_loopback(),
            "synthetic repeated loopback bind differs"
        );
        let router = Router::new().fallback({
            let ticket=ticket.clone();let observations=observations.clone();let wires=wires.clone();let accepted=accepted.clone();
            move |method:Method,uri:Uri,body:Bytes| {
                let ticket=ticket.clone();let observations=observations.clone();let wires=wires.clone();let accepted=accepted.clone();
                let first_wire=first_wire.clone();let second_wire=second_wire.clone();
                async move {
                    let ordinal=wires.fetch_add(1,Ordering::AcqRel);
                    let offset=match ordinal {0=>0,1=>990004,_=>-1};
                    let mut expected=serde_json::json!({"offset":offset,"limit":1,"timeout":0});
                    if ordinal==0 { expected["allowed_updates"]=serde_json::json!(["message"]); }
                    let descriptor=DurablePollRequest{offset,final_ack:false,timeout:Some(0)};
                    let correct=ordinal<2 && observations.load(Ordering::Acquire)==ordinal
                        && method==Method::POST && uri.path()=="/bot123456:offline/GetUpdates" && uri.query().is_none()
                        && serde_json::from_slice::<serde_json::Value>(&body).ok().as_ref()==Some(&expected)
                        && ticket.lock().ok().is_some_and(|slot|slot.as_ref().is_some_and(|request|request.revalidate_for_request(descriptor).is_ok()));
                    if correct {
                        accepted.fetch_add(1,Ordering::AcqRel);
                        let update=if ordinal==0 { first_wire } else { second_wire };
                        return (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":[update]})));
                    }
                    (StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"synthetic repeated mock refused"})))
                }
            }
        }).layer(DefaultBodyLimit::max(4096));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        struct AbortServer(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for AbortServer {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let mut server = AbortServer(tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        }));
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()?;
        let bot = Bot::with_client("123456:offline", client)
            .set_api_url(format!("http://{bind}/").parse()?);
        let handler_bot = bot.clone().parse_mode(ParseMode::Html);
        let (queue, receiver) =
            crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(1);
        // No real workers, provider, or profile refresh receiver is started.
        drop(receiver);
        #[cfg(feature = "ask")]
        let me: teloxide::types::BotFullInfo = serde_json::from_value(serde_json::json!({
            "id":123456,"is_bot":true,"first_name":"Synthetic only","username":"synthetic_fixture_bot",
            "can_join_groups":false,"can_read_all_group_messages":false,"supports_inline_queries":false,
            "needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,
            "supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,
            "has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false
        }))?;
        let raw_msg = |update: &teloxide::types::Update| -> Result<teloxide::types::Message> {
            let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
                anyhow::bail!("synthetic fixture message absent")
            };
            Ok(msg.clone())
        };
        // Raw ordinary message before any observed commit is not authority.
        assert!(
            crate::telegram::updates::handle_message(
                expected_first.clone(),
                handler_bot.clone(),
                raw_msg(&expected_first)?,
                state.clone(),
                queue.clone(),
                #[cfg(feature = "ask")]
                me.clone()
            )
            .await
            .is_err()
        );
        let final_refused = Arc::new(AtomicUsize::new(0));
        let callback_failure = Arc::new(Mutex::new(
            None::<crate::db::native_import_origin::MockPlainStage>,
        ));
        let mut polling=Polling::builder(bot).timeout(Duration::ZERO).limit(1)
            .allowed_updates(vec![AllowedUpdate::Message]).backoff_strategy(|_|Duration::ZERO)
            .try_build_guarded_durable_observed(0,{
                let state=state.clone();let dispatch=dispatch.clone();let ticket=ticket.clone();let observations=observations.clone();let callback_failure=callback_failure.clone();
                move |observed| {
                    let state=state.clone();let dispatch=dispatch.clone();let ticket=ticket.clone();let observations=observations.clone();let callback_failure=callback_failure.clone();
                    async move {
                        let request=ticket.lock().map_err(|_|AdmissionUnconfirmed)?.take().ok_or(AdmissionUnconfirmed)?;
                        let received_at=time_now().map_err(|_|AdmissionUnconfirmed)?;
                        let receipt = match crate::telegram::updates::admit_actual_observed_message(&state,request,&observed,received_at).await {
                            Ok(receipt) => receipt,
                            Err(error) => {
                                if let Ok(mut stage)=callback_failure.lock() {
                                    *stage=Some(crate::db::native_import_origin::MockPlainStage::from_error(&error,crate::db::native_import_origin::MockPlainStage::HeldClosure));
                                }
                                return Err(AdmissionUnconfirmed)
                            }
                        };
                        let mut slot=dispatch.lock().map_err(|_|AdmissionUnconfirmed)?;
                        if slot.is_some() { return Err(AdmissionUnconfirmed); }
                        *slot=Some(receipt);
                        observations.fetch_add(1,Ordering::AcqRel);
                        Ok(())
                    }
                }
            },{
                let ticket=ticket.clone();let final_refused=final_refused.clone();
                move |descriptor| {
                    if descriptor.final_ack {
                        if descriptor.offset==990018 && descriptor.timeout==Some(0) { final_refused.fetch_add(1,Ordering::AcqRel); }
                        return Err(RequestPermitUnconfirmed)
                    }
                    let slot=ticket.lock().map_err(|_|RequestPermitUnconfirmed)?;
                    slot.as_ref().ok_or(RequestPermitUnconfirmed)?.revalidate_for_request(descriptor)
                        .map_err(|_|RequestPermitUnconfirmed)
                }
            })?;
        let stop = polling.stop_token();
        let mut stream = Box::pin(polling.as_stream());
        let first_before = sampled_archive_clock()?;
        let first = tokio::time::timeout(Duration::from_secs(30), stream.next()).await?;
        let first_after = sampled_archive_clock()?;
        let first = match first {
            Some(Ok(update)) => update,
            _ => {
                return Err(anyhow::Error::new(
                    callback_failure
                        .lock()
                        .ok()
                        .and_then(|stage| *stage)
                        .unwrap_or(
                            crate::db::native_import_origin::MockPlainStage::RequestObservation,
                        ),
                ));
            }
        };
        assert_eq!(first, expected_first);
        assert!(owner.begin_actual_health_read().is_err());
        // The real committed receipt is still outstanding. Even an exact
        // raw message without the opaque visitor receipt cannot consume it.
        assert!(owner.prepare_synthetic_observation().await.is_err());
        assert!(
            crate::telegram::updates::handle_message(
                first.clone(),
                handler_bot.clone(),
                raw_msg(&first)?,
                state.clone(),
                queue.clone(),
                #[cfg(feature = "ask")]
                me.clone()
            )
            .await
            .is_err()
        );
        let receipt = dispatch
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic dispatch slot poisoned"))?
            .take()
            .context("missing genuine first dispatch receipt")?;
        crate::telegram::updates::dispatch_actual_committed_message(
            first.clone(),
            handler_bot.clone(),
            state.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me.clone(),
            receipt,
        )
        .await?;
        let one = owner.test_current_summary()?;
        ensure!(
            one["previous_sha"] == initial["sha"]
                && one["sha"] != initial["sha"]
                && one["serial"] == 1
                && one["offset"] == 990004
                && one["personal"] == 1
                && one["terminal_count"] == 1
                && one["terminal"]["update_id"] == 990003
                && one["index"] == initial["index"]
                && one["stage"] != initial["stage"]
                && one["revision"].as_i64() > initial["revision"].as_i64(),
            "synthetic first exact published current differs"
        );
        assert_eq!(wires.load(Ordering::Acquire), 1);
        assert!(
            crate::telegram::updates::handle_message(
                first.clone(),
                handler_bot.clone(),
                raw_msg(&first)?,
                state.clone(),
                queue.clone(),
                #[cfg(feature = "ask")]
                me.clone()
            )
            .await
            .is_err()
        );
        assert_eq!(owner.test_current_summary()?, one);
        let first_words = topword_counts(&state).await?;
        for i in 0..4 {
            let increment = i64::from(i < 3);
            assert_eq!(
                first_words[i],
                (
                    initial_words[i].0 + increment,
                    initial_words[i].1 + increment
                )
            );
        }
        owner
            .test_verify_incoming_creation(900001, first_before, first_after)
            .await?;
        let first_bracket = [(first_before, first_after)];
        let first_ranks = topmsg_counts(&state, &first_bracket).await?;
        for i in 0..4 {
            let mut expected = initial_ranks[i].0;
            assert_eq!(initial_ranks[i].1, 0);
            expected.messages += 1;
            assert_eq!(
                first_ranks[i],
                (expected, 1),
                "authored incoming first rank window {i}"
            );
        }
        let first_me = crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7105)
            .await?
            .context("missing first authored personal report")?;
        assert_eq!(first_me.user.user_id, 7105);
        assert_eq!(
            first_me.activity,
            crate::features::stats::types::UserActivity {
                messages: 1,
                ..Default::default()
            }
        );
        assert_eq!(first_me.activity_extras.active_days, 1);
        assert_eq!(first_me.activity_extras.reactions_given, 0);
        assert_eq!(first_me.activity_extras.post_comments, 0);
        assert!(first_me.activity_extras.replies_to_bot.is_none() && first_me.moderation.is_none());
        assert_eq!(
            first_me.top_words,
            vec![
                ("архив".to_owned(), 1),
                ("проверка".to_owned(), 1),
                ("синтетический".to_owned(), 1)
            ]
        );
        assert_eq!(owner.test_current_summary()?, one);
        // The second nonfinal positive offset requires both conclusive
        // first checkpoint and exact same-owner visitor readback.
        let second = owner.prepare_synthetic_observation().await?;
        assert_eq!(second.expected_offset(), 990004);
        assert!(
            second
                .revalidate_for_request(DurablePollRequest {
                    offset: 0,
                    final_ack: false,
                    timeout: Some(0)
                })
                .is_err()
        );
        assert!(owner.prepare_synthetic_observation().await.is_err());
        *ticket
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic ticket lock poisoned"))? = Some(second);
        let second_before = sampled_archive_clock()?;
        let second = tokio::time::timeout(Duration::from_secs(30), stream.next()).await?;
        let second_after = sampled_archive_clock()?;
        let second = match second {
            Some(Ok(update)) => update,
            _ => {
                return Err(anyhow::Error::new(
                    callback_failure
                        .lock()
                        .ok()
                        .and_then(|stage| *stage)
                        .unwrap_or(
                            crate::db::native_import_origin::MockPlainStage::RequestObservation,
                        ),
                ));
            }
        };
        assert_eq!(second, expected_second);
        assert!(owner.prepare_synthetic_observation().await.is_err());
        let receipt = dispatch
            .lock()
            .map_err(|_| anyhow::anyhow!("synthetic dispatch slot poisoned"))?
            .take()
            .context("missing genuine second dispatch receipt")?;
        crate::telegram::updates::dispatch_actual_committed_message(
            second.clone(),
            handler_bot.clone(),
            state.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me.clone(),
            receipt,
        )
        .await?;
        let two = owner.test_current_summary()?;
        ensure!(
            two["previous_sha"] == one["sha"]
                && two["sha"] != one["sha"]
                && two["serial"] == 2
                && two["offset"] == 990018
                && two["personal"] == 2
                && two["terminal_count"] == 2
                && two["terminal"]["update_id"] == 990017
                && two["index"] == initial["index"]
                && two["stage"] != one["stage"]
                && two["revision"].as_i64() > one["revision"].as_i64()
                && two["chain"] != one["chain"],
            "synthetic second exact published current differs"
        );
        owner.test_verify_two_effects().await?;
        assert!(
            crate::telegram::updates::handle_message(
                second.clone(),
                handler_bot.clone(),
                raw_msg(&second)?,
                state.clone(),
                queue.clone(),
                #[cfg(feature = "ask")]
                me.clone()
            )
            .await
            .is_err()
        );
        assert_eq!(owner.test_current_summary()?, two);
        assert!(owner.prepare_synthetic_observation().await.is_err());
        stop.stop();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), stream.next()).await?,
            Some(Err(DurablePollingError::RequestPermit(_)))
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await?
                .is_none()
        );
        drop(stream);
        drop(polling);
        shutdown_tx
            .send(())
            .map_err(|_| anyhow::anyhow!("synthetic repeated server stopped"))?;
        tokio::time::timeout(Duration::from_secs(5), &mut server.0).await???;
        ensure!(
            wires.load(Ordering::Acquire) == 2
                && accepted.load(Ordering::Acquire) == 2
                && observations.load(Ordering::Acquire) == 2
                && final_refused.load(Ordering::Acquire) > 0,
            "synthetic repeated wire census differs"
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(owner.test_current_summary()?, two);
        let second_words = topword_counts(&state).await?;
        for i in 0..4 {
            let increment = i64::from(i != 2);
            assert_eq!(
                second_words[i],
                (first_words[i].0 + increment, first_words[i].1 + increment)
            );
        }
        owner
            .test_verify_incoming_creation(900002, second_before, second_after)
            .await?;
        let both_brackets = [first_bracket[0], (second_before, second_after)];
        let second_ranks = topmsg_counts(&state, &both_brackets).await?;
        for i in 0..4 {
            let mut expected = first_ranks[i].0;
            expected.messages += 1;
            assert_eq!(
                second_ranks[i],
                (expected, 2),
                "authored incoming second rank window {i}"
            );
        }
        let second_me = crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7105)
            .await?
            .context("missing second authored personal report")?;
        assert_eq!(second_me.user.user_id, 7105);
        assert_eq!(
            second_me.activity,
            crate::features::stats::types::UserActivity {
                messages: 2,
                ..Default::default()
            }
        );
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
        let mut authored_days = std::collections::BTreeSet::new();
        for &(before, after) in &both_brackets {
            let day = crate::features::stats::turso::editorial_day(&zone, before)?;
            ensure!(
                day == crate::features::stats::turso::editorial_day(&zone, after)?,
                "authored creation bracket crosses editorial day"
            );
            authored_days.insert(day);
        }
        assert_eq!(
            second_me.activity_extras.active_days,
            i64::try_from(authored_days.len())?
        );
        assert_eq!(second_me.activity_extras.reactions_given, 0);
        assert_eq!(second_me.activity_extras.post_comments, 0);
        assert!(
            second_me.activity_extras.replies_to_bot.is_none() && second_me.moderation.is_none()
        );
        assert_eq!(
            second_me.top_words,
            vec![
                ("архив".to_owned(), 2),
                ("синтетический".to_owned(), 2),
                ("проверка".to_owned(), 1),
                ("продолжение".to_owned(), 1)
            ]
        );
        assert_eq!(owner.test_current_summary()?, two);
        let after_counts = owner.begin_actual_health_read()?.collect().await??;
        assert_eq!(
            after_counts.embedding_pending,
            initial_counts.embedding_pending + 2
        );
        assert_eq!(after_counts.inbox_pending, 0);
        assert_eq!(owner.test_current_summary()?, two);
        // Preserve the actual HealthRegistry's existing 10s throttle rather
        // than bypassing it for the second snapshot.
        let elapsed = state
            .health
            .snapshot()
            .checks
            .get("turso")
            .context("missing initial health sample")?
            .observed_at
            .elapsed();
        tokio::time::sleep(Duration::from_secs(11).saturating_sub(elapsed)).await;
        check_registry_health(&state, after_counts.embedding_pending).await?;
        assert_eq!(owner.test_current_summary()?, two);
        crate::features::chat_retrieval::process_actual_synthetic_embedding(&state).await?;
        let worker = owner.test_current_summary()?;
        ensure!(
            worker["worker"]["count"] == 2
                && worker["worker"]["transition"] == "gemma_ready"
                && worker["worker"]["generation"] == 12
                && worker["serial"] == two["serial"]
                && worker["offset"] == two["offset"]
                && worker["personal"] == two["personal"]
                && worker["terminal_count"] == two["terminal_count"]
                && worker["terminal"] == two["terminal"]
                && worker["chain"] == two["chain"]
                && worker["revision"].as_i64() == two["revision"].as_i64().map(|n| n + 2)
                && worker["index"] == two["index"]
                && worker["stage"] != two["stage"]
                && worker["sha"] != two["sha"],
            "actual separate worker checkpoints differ"
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(topword_counts(&state).await?, second_words);
        assert_eq!(topmsg_counts(&state, &both_brackets).await?, second_ranks);
        let worker_me = crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7105)
            .await?
            .context("missing personal report after Gemma")?;
        assert_eq!(worker_me.activity, second_me.activity);
        assert_eq!(worker_me.top_words, second_me.top_words);
        assert_eq!(
            worker_me.activity_extras.active_days,
            second_me.activity_extras.active_days
        );
        assert_eq!(owner.test_current_summary()?, worker);
        let worker_counts = owner.begin_actual_health_read()?.collect().await??;
        assert_eq!(
            worker_counts.embedding_pending,
            after_counts.embedding_pending - 1
        );
        assert!(
            crate::features::chat_retrieval::process_actual_synthetic_embedding(&state)
                .await
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, worker);
        // A new, distinct, private root independently captured by the
        // authored fixture. The genesis prepared index remains immutable.
        use crate::features::search_turso::witness_control_record::RootPin;
        let first_index_dir = tempfile::Builder::new()
            .prefix("actual-index-refresh-before-member-")
            .tempdir()?;
        let first_index_path = first_index_dir.path().canonicalize()?;
        let first_root = RootPin {
            identity: PrivateIdentity::directory(&first_index_path)?,
            path: first_index_path,
        };
        assert!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, worker);
        state
            .actual_receipt_owner()?
            .refresh_actual_synthetic_index(&state.config, first_root)
            .await?;
        let first_index = owner.test_current_summary()?;
        ensure!(
            first_index["refreshed_index"]["current"] == true
                && first_index["refreshed_index"]["count"]
                    .as_u64()
                    .is_some_and(|n| n > 2)
                && first_index["stage"] == worker["stage"]
                && first_index["index"] == worker["index"]
                && first_index["revision"] == worker["revision"]
                && first_index["serial"] == worker["serial"]
                && first_index["offset"] == worker["offset"]
                && first_index["personal"] == worker["personal"]
                && first_index["chain"] == worker["chain"]
                && first_index["worker"] == worker["worker"]
                && first_index["previous_sha"] == worker["sha"],
            "actual first index publication changed source state"
        );
        assert_eq!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await?,
            [900001, 900002]
        );
        assert_eq!(owner.test_current_summary()?, first_index);
        // A real all-time rank before/after profile refresh must preserve
        // every ranked author's activity, while exposing the updated profile.
        let before_member_rank =
            crate::features::stats::actual_synthetic_top_messages_report(&state, -1004242, None)
                .await?;
        let prior_ranked_member = before_member_rank
            .users
            .iter()
            .find(|r| r.user.user_id == 7001)
            .context("missing first authored ranked member")?;
        assert_eq!(
            prior_ranked_member.username.as_deref(),
            Some("fixturehuman")
        );
        let prior_rank_activity = before_member_rank
            .users
            .iter()
            .map(|r| (r.user.user_id, r.activity))
            .collect::<Vec<_>>();
        let prior_member_me =
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7001)
                .await?
                .context("missing first ranked actor personal report")?;
        assert_eq!(prior_member_me.username.as_deref(), Some("fixturehuman"));
        assert_eq!(prior_member_me.activity, prior_ranked_member.activity);
        assert_eq!(owner.test_current_summary()?, first_index);
        // A separate real shared getChatMember request, exactly one known
        // first-ranked synthetic author. No arbitrary URL or token.
        let member_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let member_port = member_listener.local_addr()?.port();
        let member_wires = Arc::new(AtomicUsize::new(0));
        let member_accepted = Arc::new(AtomicUsize::new(0));
        let seen = member_wires.clone();
        let accepted_member = member_accepted.clone();
        let member_router=Router::new().fallback(move |method:Method,uri:Uri,body:Bytes| {
            let seen=seen.clone();let accepted_member=accepted_member.clone();async move {
                seen.fetch_add(1,Ordering::AcqRel);
                let request=serde_json::from_slice::<serde_json::Value>(&body).ok();
                if method==Method::POST && uri.path()=="/bot123456:offline/GetChatMember" && uri.query().is_none()
                    && request.as_ref()==Some(&serde_json::json!({"chat_id":-1004242i64,"user_id":7001})) {
                    accepted_member.fetch_add(1,Ordering::AcqRel);
                    (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":{"status":"member","user":{"id":7001,"is_bot":false,"first_name":"Synthetic Member","username":"synthetic_member_refresh","language_code":"ru"}}})))
                }else{(StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"synthetic member fixture refused"})))}
            }
        }).layer(DefaultBodyLimit::max(4096));
        let (member_stop, member_stopped) = tokio::sync::oneshot::channel();
        let mut member_server = AbortServer(tokio::spawn(async move {
            axum::serve(member_listener, member_router)
                .with_graceful_shutdown(async move {
                    let _ = member_stopped.await;
                })
                .await
        }));
        state
            .actual_receipt_owner()?
            .process_actual_synthetic_startup_member(&state.config, member_port)
            .await?;
        let membership = owner.test_current_summary()?;
        ensure!(
            membership["membership"]["count"] == 2
                && membership["membership"]["transition"] == "member_snapshot"
                && membership["membership"]["user"] == 7001
                && membership["worker"] == worker["worker"]
                && membership["serial"] == worker["serial"]
                && membership["offset"] == worker["offset"]
                && membership["personal"] == worker["personal"]
                && membership["terminal_count"] == worker["terminal_count"]
                && membership["terminal"] == worker["terminal"]
                && membership["chain"] == worker["chain"]
                && membership["revision"].as_i64() == worker["revision"].as_i64().map(|n| n + 1)
                && membership["index"] == worker["index"]
                && membership["stage"] != worker["stage"]
                && membership["sha"] != worker["sha"],
            "actual separate startup member checkpoints differ"
        );
        assert!(
            state
                .actual_receipt_owner()?
                .process_actual_synthetic_startup_member(&state.config, member_port)
                .await
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, membership);
        member_stop
            .send(())
            .map_err(|_| anyhow::anyhow!("member fixture server stopped"))?;
        tokio::time::timeout(Duration::from_secs(5), &mut member_server.0).await???;
        ensure!(
            member_wires.load(Ordering::Acquire) == 1
                && member_accepted.load(Ordering::Acquire) == 1,
            "actual first ranked startup member wire mismatch"
        );
        owner.test_verify_two_effects().await?;
        assert_eq!(topword_counts(&state).await?, second_words);
        assert_eq!(topmsg_counts(&state, &both_brackets).await?, second_ranks);
        let refreshed_rank =
            crate::features::stats::actual_synthetic_top_messages_report(&state, -1004242, None)
                .await?;
        let refreshed_member = refreshed_rank
            .users
            .iter()
            .find(|r| r.user.user_id == 7001)
            .context("missing refreshed ranked member")?;
        assert_eq!(
            refreshed_member.username.as_deref(),
            Some("synthetic_member_refresh")
        );
        assert_eq!(refreshed_member.user.display_name, "Synthetic Member");
        assert_eq!(refreshed_member.user.status.as_deref(), Some("member"));
        assert_eq!(refreshed_member.user.is_present, Some(true));
        assert!(!refreshed_member.user.is_admin && !refreshed_member.user.is_bot);
        assert_eq!(
            refreshed_rank
                .users
                .iter()
                .map(|r| (r.user.user_id, r.activity))
                .collect::<Vec<_>>(),
            prior_rank_activity
        );
        let refreshed_me =
            crate::features::stats::actual_synthetic_me_report(&state, -1004242, 7001)
                .await?
                .context("missing refreshed member personal report")?;
        assert_eq!(
            refreshed_me.username.as_deref(),
            Some("synthetic_member_refresh")
        );
        assert_eq!(
            refreshed_me.user.display_name,
            refreshed_member.user.display_name
        );
        assert_eq!(refreshed_me.user.status.as_deref(), Some("member"));
        assert_eq!(refreshed_me.activity, prior_member_me.activity);
        assert_eq!(refreshed_me.top_words, prior_member_me.top_words);
        assert_eq!(
            refreshed_me.activity_extras.active_days,
            prior_member_me.activity_extras.active_days
        );
        assert_eq!(
            refreshed_me.activity_extras.reactions_given,
            prior_member_me.activity_extras.reactions_given
        );
        assert_eq!(
            refreshed_me.activity_extras.post_comments,
            prior_member_me.activity_extras.post_comments
        );
        assert_eq!(owner.test_current_summary()?, membership);
        // Actual profile + snapshot mutation above invalidates the first
        // local generation, even though its files remain exact and pinned.
        ensure!(
            membership["refreshed_index"]["current"] == false
                && membership["refreshed_index"]["content_sha256"]
                    == first_index["refreshed_index"]["content_sha256"]
                && membership["refreshed_index"]["generation"]
                    == first_index["refreshed_index"]["generation"],
            "actual source mutation failed to stale retained generation"
        );
        assert!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await
                .is_err()
        );
        assert_eq!(owner.test_current_summary()?, membership);
        let second_index_dir = tempfile::Builder::new()
            .prefix("actual-index-refresh-after-member-")
            .tempdir()?;
        let second_index_path = second_index_dir.path().canonicalize()?;
        let second_root = RootPin {
            identity: PrivateIdentity::directory(&second_index_path)?,
            path: second_index_path,
        };
        state
            .actual_receipt_owner()?
            .refresh_actual_synthetic_index(&state.config, second_root)
            .await?;
        let final_index = owner.test_current_summary()?;
        ensure!(
            final_index["refreshed_index"]["current"] == true
                && final_index["refreshed_index"]["count"]
                    == first_index["refreshed_index"]["count"]
                && final_index["refreshed_index"]["generation"]
                    != first_index["refreshed_index"]["generation"]
                && final_index["refreshed_index"]["output_root_sha256"]
                    != first_index["refreshed_index"]["output_root_sha256"]
                && final_index["stage"] == membership["stage"]
                && final_index["index"] == membership["index"]
                && final_index["revision"] == membership["revision"]
                && final_index["serial"] == membership["serial"]
                && final_index["offset"] == membership["offset"]
                && final_index["personal"] == membership["personal"]
                && final_index["chain"] == membership["chain"]
                && final_index["worker"] == membership["worker"]
                && final_index["membership"] == membership["membership"]
                && final_index["previous_sha"] == membership["sha"],
            "actual second index publication changed source state"
        );
        assert_eq!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                .await?,
            [900001, 900002]
        );
        assert_eq!(
            owner
                .actual_synthetic_lexical_ids(&state.config, "синтетический")
                .await?,
            [900001, 900002]
        );
        assert_eq!(owner.test_current_summary()?, final_index);
        #[inline(never)]
        fn boxed_profile_phase<'a>(
            profile_mode: u8,
            state: &'a crate::state::AppState,
            owner: &'a Arc<crate::db::ActualSyntheticRuntimeOwner>,
            final_index: &'a serde_json::Value,
            prior_member_me: &'a crate::features::stats::types::UserStatsReportData,
            second_words: [(i64, i64); 4],
            second_ranks: [(crate::features::stats::types::UserActivity, i64); 4],
            both_brackets: &'a [CreationBracket],
        ) -> FixtureFuture<'a> {
            Box::pin(run_profile_phase(
                profile_mode,
                state,
                owner,
                final_index,
                prior_member_me,
                second_words,
                second_ranks,
                both_brackets,
            ))
        }

        async fn run_profile_phase(
            profile_mode: u8,
            state: &crate::state::AppState,
            owner: &Arc<crate::db::ActualSyntheticRuntimeOwner>,
            final_index: &serde_json::Value,
            prior_member_me: &crate::features::stats::types::UserStatsReportData,
            second_words: [(i64, i64); 4],
            second_ranks: [(crate::features::stats::types::UserActivity, i64); 4],
            both_brackets: &[CreationBracket],
        ) -> Result<()> {
            // A real persisted due profile page selects one bounded accelerator
            // job and performs the existing three typed local Telegram requests.
            // Separate fresh fixture modes exercise success, all-failed retry,
            // and a foreign returned identity (no durable write, poison).
            let profile_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let profile_port = profile_listener.local_addr()?.port();
            let profile_wires = Arc::new(Mutex::new([0usize; 3]));
            let accepted_profile = profile_wires.clone();
            let total_profile_wires = Arc::new(AtomicUsize::new(0));
            let total_calls = total_profile_wires.clone();
            let profile_router=Router::new().fallback(move |method:Method,uri:Uri,body:Bytes| {
                let calls=accepted_profile.clone();let total=total_calls.clone();async move {
                    total.fetch_add(1,Ordering::AcqRel);
                    let request=serde_json::from_slice::<serde_json::Value>(&body).ok();
                    let selected=match uri.path(){
                        "/bot123456:offline/GetChat" if request.as_ref()==Some(&serde_json::json!({"chat_id":7001}))=>Some(0),
                        "/bot123456:offline/GetUserProfilePhotos" if request.as_ref()==Some(&serde_json::json!({"user_id":7001,"limit":1}))=>Some(1),
                        "/bot123456:offline/GetUserPersonalChatMessages" if request.as_ref()==Some(&serde_json::json!({"user_id":7001,"limit":5}))=>Some(2),
                        _=>None,
                    };
                    if method==Method::POST && uri.query().is_none() {
                        if let Some(selected)=selected {
                            if let Ok(mut calls)=calls.lock(){calls[selected]+=1;}
                            if profile_mode==1{return (StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"authored local profile unavailable"})));}
                            let result=match selected {
                                0=>serde_json::json!({"id":if profile_mode==2{7002}else{7001},"type":"private","first_name":"Synthetic Enriched","username":"synthetic_profile_refresh","active_usernames":["synthetic_profile_alias"],"bio":"authored profile refresh bio","max_reaction_count":0,"accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}}),
                                1=>serde_json::json!({"total_count":0,"photos":[]}),
                                _=>serde_json::json!([]),
                            };
                            return (StatusCode::OK,Json(serde_json::json!({"ok":true,"result":result})));}
                    }
                    (StatusCode::BAD_REQUEST,Json(serde_json::json!({"ok":false,"error_code":400,"description":"authored profile fixture refused"})))
                }
            }).layer(DefaultBodyLimit::max(4096));
            let (profile_stop, profile_stopped) = tokio::sync::oneshot::channel();
            let mut profile_server = AbortServer(tokio::spawn(async move {
                axum::serve(profile_listener, profile_router)
                    .with_graceful_shutdown(async move {
                        let _ = profile_stopped.await;
                    })
                    .await
            }));
            if profile_mode == 2 {
                owner
                    .test_profile_foreign_refusal_unchanged(&state.config, profile_port)
                    .await?;
            } else {
                let success = state
                    .actual_receipt_owner()?
                    .process_actual_synthetic_profile_recovery(&state.config, profile_port)
                    .await?;
                assert_eq!(success, profile_mode == 0);
                let profile = owner.test_current_summary()?;
                ensure!(
                    profile["profile_refresh"]["outcome"]
                        == if success {
                            "profile_ready"
                        } else {
                            "profile_failed"
                        }
                        && profile["profile_refresh"]["user"] == 7001
                        && profile["profile_refresh"]["first_candidate"]
                            .as_i64()
                            .is_some_and(|id| id > 0)
                        && if success {
                            profile["profile_refresh"]["observation_id"]
                                == profile["profile_refresh"]["first_candidate"]
                        } else {
                            profile["profile_refresh"]["observation_id"].is_null()
                        },
                    "actual profile result checkpoint differs"
                );
                ensure!(
                    profile["membership"] == final_index["membership"]
                        && profile["worker"] == final_index["worker"]
                        && profile["serial"] == final_index["serial"]
                        && profile["offset"] == final_index["offset"]
                        && profile["personal"] == final_index["personal"]
                        && profile["terminal_count"] == final_index["terminal_count"]
                        && profile["terminal"] == final_index["terminal"]
                        && profile["chain"] == final_index["chain"]
                        && profile["revision"].as_i64()
                            == final_index["revision"].as_i64().map(|n| n + 1)
                        && profile["stage"] != final_index["stage"]
                        && profile["index"] == final_index["index"]
                        && profile["refreshed_index"]["current"] == false
                        && profile["refreshed_index"]["generation"]
                            == final_index["refreshed_index"]["generation"]
                        && profile["previous_sha"] == final_index["sha"],
                    "actual profile checkpoint changed unrelated state or retained index freshness"
                );
                assert!(
                    owner
                        .actual_synthetic_lexical_ids(&state.config, "синтетический архив")
                        .await
                        .is_err()
                );
                assert!(
                    state
                        .actual_receipt_owner()?
                        .process_actual_synthetic_profile_recovery(&state.config, profile_port)
                        .await
                        .is_err()
                );
                owner.test_verify_two_effects().await?;
                assert_eq!(topword_counts(state).await?, second_words);
                assert_eq!(topmsg_counts(state, both_brackets).await?, second_ranks);
                let profile_me =
                    crate::features::stats::actual_synthetic_me_report(state, -1004242, 7001)
                        .await?
                        .context("missing actual enriched profile report")?;
                assert_eq!(
                    profile_me.username.as_deref(),
                    Some(if success {
                        "synthetic_profile_refresh"
                    } else {
                        "synthetic_member_refresh"
                    })
                );
                assert_eq!(profile_me.activity, prior_member_me.activity);
                assert_eq!(profile_me.top_words, prior_member_me.top_words);
                assert_eq!(
                    profile_me.activity_extras.active_days,
                    prior_member_me.activity_extras.active_days
                );
                assert_eq!(owner.test_current_summary()?, profile);
            }
            profile_stop
                .send(())
                .map_err(|_| anyhow::anyhow!("profile fixture server stopped"))?;
            tokio::time::timeout(Duration::from_secs(5), &mut profile_server.0).await???;
            assert_eq!(total_profile_wires.load(Ordering::Acquire), 3);
            assert_eq!(
                *profile_wires
                    .lock()
                    .map_err(|_| anyhow::anyhow!("profile fixture wire lock poisoned"))?,
                [1, 1, 1]
            );
            Ok(())
        }

        // Separate heap-pinned phase: the preceding fixture body no longer
        // reserves the additional recovery/network/reducer future inline.
        // Both independently pinned generation TempDirs remain live across
        // this call; the same AppState/owner is retained, no reopen/adoption.
        if matches!(profile_mode, 3 | 4) {
            boxed_poll_expiry_phase(&state, &owner, false).await?;
        }
        boxed_profile_phase(
            if profile_mode >= 3 { 0 } else { profile_mode },
            &state,
            &owner,
            &final_index,
            &prior_member_me,
            second_words,
            second_ranks,
            &both_brackets,
        )
        .await?;
        if matches!(profile_mode, 3 | 4) {
            boxed_poll_expiry_phase(&state, &owner, true).await?;
        }
        if profile_mode == 4 {
            boxed_health_archive_phase(&state, &owner).await?;
        }
        if profile_mode == 5 {
            boxed_poll_answer_phase(&state, &owner).await?;
        }
        // Dropping a real acquired health read before closure permanently
        // refuses further reads; exact current physical/control unchanged.
        if profile_mode != 2 {
            owner.test_abandoned_health_read_poison()?;
        }
        // No restart/adoption from the published v4 record. The original
        // v2 request is exhausted and cannot recreate this in-memory owner.
        drop(state);
        drop(owner);
        assert!(admit_v4_genesis_from_file(&path, &approved).await.is_err());
        if profile_mode == 5 {
            assert!(
                admit_answer_v4_genesis_from_file(&path, &approved)
                    .await
                    .is_err()
            );
        }
        Ok(())
    }

    /// This test intentionally requires a new independently prepared
    /// authored synthetic v2 fixture, with actual stopped mock-poller
    /// observation and approved v4 initial revision. It never uses live data,
    /// production paths, or the previous successful v3 fixture.
    #[tokio::test]
    #[ignore = "requires fresh independently pinned authored synthetic fixture and isolated loopback namespace"]
    async fn actual_v4_genesis_rejects_mismatch_and_is_single_use() -> Result<()> {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        require_mock_network_none()?;
        let path = PathBuf::from(
            std::env::var_os("ANATASE_TEST_V4_GENESIS_REQUEST")
                .context("missing synthetic v4 fixture request")?,
        );
        let approved = std::env::var("ANATASE_TEST_V4_GENESIS_REQUEST_SHA256")
            .context("missing independent synthetic v4 request pin")?;
        let raw = read_private_bounded(&path, 16_384)?;
        let mock: MockRuntimeAdmissionRequest = decode_pinned(&raw, &approved)?;
        ensure!(
            mock.format == RuntimeAdmissionWire::SyntheticGenesisV4.request_format(),
            "synthetic v4 fixture format"
        );
        let runtime: RuntimeVerificationRequest = decode_pinned(
            &read_private_bounded(&mock.verification_request_path, 16_384)?,
            &mock.verification_request_sha256,
        )?;
        let admit: AdmitGenesisRequest = decode_pinned(
            &read_private_bounded(&runtime.admission_request_path, 16_384)?,
            &runtime.admission_request_sha256,
        )?;
        let index: IndexRequest = decode_pinned(
            &read_private_bounded(&admit.index_request_path, 16_384)?,
            &admit.index_request_sha256,
        )?;
        let req: PrepareRequest = decode_pinned(
            &read_private_bounded(&index.prepare_request_path, 16_384)?,
            &index.prepare_request_sha256,
        )?;
        let prior: ConsumeRequest = decode_pinned(
            req.consume_request_raw.as_bytes(),
            &req.consume_request_sha256,
        )?;
        // Never open the prior storage unless it is the exact authored
        // synthetic source. Negative files are newly authored isolated roots.
        require_authored_synthetic(&prior)?;
        let control_path = prior.control.path.join("checkpoint.json");
        let before = read_private_bounded(&control_path, 16_384)?;
        ensure!(
            sha(&before) == req.consumed_state_sha256,
            "synthetic v2 fixture pin"
        );
        let intent_raw = read_pinned(
            &mock.mock_intent_path,
            mock.mock_intent_identity,
            &mock.mock_intent_sha256,
        )?;
        let intent: serde_json::Value = decode_pinned(&intent_raw, &mock.mock_intent_sha256)?;
        let request: serde_json::Value = decode_pinned(&raw, &approved)?;
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        let write_private = |path: &Path, bytes: &[u8]| -> Result<()> {
            let mut file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            Ok(())
        };
        // Each independently re-pinned negative must be rejected by the
        // actual v4 verification, not by a missing/unchanged file pin.
        for n in 0..3 {
            let mut changed = intent.clone();
            match n {
                0 => changed["observation"]["binding"]["chat"] = serde_json::json!(-1004243_i64),
                1 => {
                    changed["observation"]["nonce"] = serde_json::Value::String(prior.nonce.clone())
                }
                _ => {
                    changed["observation"]["expires_at"] =
                        changed["observation"]["observed_at"].clone()
                }
            }
            let parent = root.join(format!("negative-{n}"));
            fs::create_dir(&parent)?;
            fs::set_permissions(&parent, fs::Permissions::from_mode(0o700))?;
            let negative_intent =
                parent.join(RuntimeAdmissionWire::SyntheticGenesisV4.intent_filename());
            let bytes = serde_json::to_vec(&changed)?;
            write_private(&negative_intent, &bytes)?;
            let mut negative = request.clone();
            negative["mock_intent_path"] = serde_json::to_value(&negative_intent)?;
            negative["mock_intent_identity"] =
                serde_json::to_value(PrivateIdentity::regular(&negative_intent)?)?;
            negative["mock_intent_parent_identity"] =
                serde_json::to_value(PrivateIdentity::directory(&parent)?)?;
            negative["mock_intent_sha256"] = serde_json::Value::String(sha(&bytes));
            let negative_path = root.join(format!("negative-{n}.json"));
            let bytes = serde_json::to_vec(&negative)?;
            write_private(&negative_path, &bytes)?;
            let error = match admit_v4_genesis_from_file(&negative_path, &sha(&bytes)).await {
                Err(error) => error,
                Ok(_) => anyhow::bail!("synthetic mismatched v4 intent accepted"),
            };
            assert_eq!(
                error.to_string(),
                "independent mock runtime admission intent rejected"
            );
            assert_eq!(read_private_bounded(&control_path, 16_384)?, before);
        }
        // The existing v3 private entry must not accept a v4 request.
        assert!(admit_from_file(&path, &approved).await.is_err());
        assert_eq!(read_private_bounded(&control_path, 16_384)?, before);
        let owner = admit_v4_genesis_from_file(&path, &approved).await?;
        let present = read_private_bounded(&control_path, 16_384)?;
        assert_ne!(present, before);
        assert_eq!(owner.test_require_initial()?, sha(&present));
        // Busy held owner and closed current v4 both refuse old v2 repeat.
        assert!(admit_v4_genesis_from_file(&path, &approved).await.is_err());
        assert_eq!(owner.test_require_initial()?, sha(&present));
        let owner = std::sync::Arc::new(owner);
        owner.test_awaiting_poison_after_restored_sidecar().await?;
        assert_eq!(read_private_bounded(&control_path, 16_384)?, present);
        drop(owner);
        assert!(admit_v4_genesis_from_file(&path, &approved).await.is_err());
        assert_eq!(read_private_bounded(&control_path, 16_384)?, present);
        Ok(())
    }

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
