//! Pure private witness proposal contract; neither an owner nor authority.
//! Exact candidate/scope/source/lineage, expiry and predecessor are checked
//! using independently supplied expectations and approval digests. Nothing
//! here observes a real freeze, signs a claim, accesses a file or changes
//! process/DB state. An independently qualified control plane must do that.
// This audit-only interface deliberately has no actual runtime caller yet.
#![allow(dead_code)]
use anyhow::ensure;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(super) fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub(super) const LIMIT: usize = 16_384;
// Existing model bound; actual deployment must separately qualify its
// own observed freeze deadline and may require a tighter bound.
const MAX_LIFETIME: i64 = 3600;

// Option alone would also accept a missing field. Sidecar absence and
// pending state must be explicit, not inferred from incomplete metadata.
fn required_option<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(d)
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub(crate) instance: String,
    pub(crate) bot: i64,
    pub(crate) chat: i64,
    pub(crate) candidate: String,
    pub(crate) image_sha256: String,
    pub(crate) schema_program_sha256: String,
    pub(crate) freeze_id: String,
    pub(crate) profile_metadata_sha256: String,
    pub(crate) post_floor_pins_sha256: String,
    pub(crate) lineage_sha256: String,
    pub(crate) epoch: String,
}
impl Binding {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.instance == "cursed"
                && self.bot > 0
                && self.chat < 0
                && hex(&self.candidate, 40)
                && hex(&self.epoch, 32),
            "invalid witness scope"
        );
        for value in [
            &self.image_sha256,
            &self.schema_program_sha256,
            &self.freeze_id,
            &self.profile_metadata_sha256,
            &self.post_floor_pins_sha256,
            &self.lineage_sha256,
        ] {
            ensure!(hex(value, 64), "invalid witness binding digest");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    pub(super) version: u8,
    pub(super) binding: Binding,
    pub(super) predecessor_sha256: String,
    pub(super) nonce: String,
    pub(super) generation: u64,
    pub(super) not_before: i64,
    pub(super) expires_at: i64,
}
impl Intent {
    fn validate(&self, expected: &Binding, now: i64) -> anyhow::Result<()> {
        self.binding.validate()?;
        ensure!(
            self.version == 1
                && &self.binding == expected
                && hex(&self.predecessor_sha256, 64)
                && hex(&self.nonce, 64)
                && self.generation > 0
                && self.not_before >= 0
                && self.not_before <= now
                && now < self.expires_at
                && self
                    .expires_at
                    .checked_sub(self.not_before)
                    .is_some_and(|n| n <= MAX_LIFETIME),
            "witness intent identity/time rejected"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PhysicalPin {
    pub(super) sha256: String,
    pub(super) bytes: u64,
}
impl PhysicalPin {
    fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            hex(&self.sha256, 64) && self.bytes > 0,
            "invalid observed file pin"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Closure {
    pub(super) version: u8,
    pub(super) binding: Binding,
    pub(super) intent_sha256: String,
    pub(super) generation: u64,
    pub(super) main: PhysicalPin,
    #[serde(deserialize_with = "required_option")]
    pub(super) wal: Option<PhysicalPin>,
    pub(super) logical_state_sha256: String,
    pub(super) receipt_sha256: String,
    pub(super) cursor_sha256: String,
    pub(super) index_generation_sha256: String,
    pub(super) revision: i64,
}
impl Closure {
    fn validate(&self, intent: &Intent, intent_sha: &str) -> anyhow::Result<()> {
        ensure!(
            self.version == 1
                && self.binding == intent.binding
                && self.generation == intent.generation
                && self.intent_sha256 == intent_sha
                && self.revision >= 0,
            "closure intent binding mismatch"
        );
        self.main.validate()?;
        if let Some(wal) = &self.wal {
            wal.validate()?;
        }
        for value in [
            &self.logical_state_sha256,
            &self.receipt_sha256,
            &self.cursor_sha256,
            &self.index_generation_sha256,
        ] {
            ensure!(hex(value, 64), "invalid closure digest");
        }
        Ok(())
    }
}

// One external state file; reserving never creates a parallel ledger.
// A pending reservation cannot be replaced by a new intent or auto-repaired.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Reserved,
    Sealed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub(super) version: u8,
    pub(super) generation: u64,
    pub(super) binding: Binding,
    pub(super) nonce: String,
    pub(super) phase: Phase,
    pub(super) intent_sha256: String,
    #[serde(deserialize_with = "required_option")]
    pub(super) closure_sha256: Option<String>,
}
/// A serialized next-state proposal, not an externally witnessed state or
/// owner proof. No public constructor or Deserialize implementation: every
/// returned proposal comes from the strict pinned comparison below.
#[derive(Debug)]
pub(crate) struct ProposedState {
    state: State,
    // Checked from the exact externally pinned intent; deliberately not part
    // of the existing v1 state bytes and never a separate stored ledger.
    predecessor_sha256: String,
    not_before: i64,
    expires_at: i64,
    genesis_source: Option<GenesisSource>,
}
impl Serialize for ProposedState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.state.serialize(serializer)
    }
}
impl ProposedState {
    fn new(state: State, intent: &Intent, genesis_source: Option<GenesisSource>) -> Self {
        Self {
            state,
            predecessor_sha256: intent.predecessor_sha256.clone(),
            not_before: intent.not_before,
            expires_at: intent.expires_at,
            genesis_source,
        }
    }
    pub(crate) fn binding(&self) -> &Binding {
        &self.state.binding
    }
    pub(crate) fn generation(&self) -> u64 {
        self.state.generation
    }
    pub(crate) fn nonce(&self) -> &str {
        &self.state.nonce
    }
    pub(crate) fn intent_sha256(&self) -> &str {
        &self.state.intent_sha256
    }
    pub(crate) fn closure_sha256(&self) -> Option<&str> {
        self.state.closure_sha256.as_deref()
    }
    pub(crate) fn is_sealed(&self) -> bool {
        self.state.phase == Phase::Sealed
    }
    pub(crate) fn predecessor_sha256(&self) -> &str {
        &self.predecessor_sha256
    }
    pub(crate) fn not_before(&self) -> i64 {
        self.not_before
    }
    pub(crate) fn expires_at(&self) -> i64 {
        self.expires_at
    }
    /// Retained exact independently supplied source context, for an initial
    /// proposal only. This is not a recorded source-freeze observation.
    pub(crate) fn genesis_source(&self) -> Option<&GenesisSource> {
        self.genesis_source.as_ref()
    }
}

impl State {
    fn validate(&self) -> anyhow::Result<()> {
        self.binding.validate()?;
        ensure!(
            self.version == 1
                && self.generation > 0
                && hex(&self.nonce, 64)
                && hex(&self.intent_sha256, 64)
                && match (&self.phase, &self.closure_sha256) {
                    (Phase::Reserved, None) => true,
                    (Phase::Sealed, Some(sha)) => hex(sha, 64),
                    _ => false,
                },
            "invalid witness state"
        );
        Ok(())
    }
}

pub(crate) fn decode_pinned<T: serde::de::DeserializeOwned>(
    raw: &[u8],
    approved: &str,
) -> anyhow::Result<T> {
    ensure!(
        !raw.is_empty() && raw.len() <= LIMIT && hex(approved, 64) && digest(raw) == approved,
        "independent witness digest mismatch"
    );
    // Typed structs reject unknown and duplicate fields, not just extra keys.
    serde_json::from_slice(raw).map_err(|_| anyhow::anyhow!("malformed witness metadata"))
}

/// Propose a reservation only against externally approved previous state,
/// intent, expected binding and observed time. This is not a freeze, proof
/// of an actual owner, permission to write or a self-generated approval.
pub(crate) fn reserve_state(
    old_raw: &[u8],
    old_sha: &str,
    intent_raw: &[u8],
    intent_sha: &str,
    expected: &Binding,
    now: i64,
) -> anyhow::Result<ProposedState> {
    let old: State = decode_pinned(old_raw, old_sha)?;
    old.validate()?;
    let intent: Intent = decode_pinned(intent_raw, intent_sha)?;
    intent.validate(expected, now)?;
    ensure!(
        old.phase == Phase::Sealed
            && intent.predecessor_sha256 == old_sha
            && old.generation.checked_add(1) == Some(intent.generation)
            && (
                old.binding.instance.as_str(),
                old.binding.bot,
                old.binding.chat
            ) == (
                intent.binding.instance.as_str(),
                intent.binding.bot,
                intent.binding.chat
            )
            && old.nonce != intent.nonce
            && old.binding.epoch != intent.binding.epoch
            && old.binding.freeze_id != intent.binding.freeze_id,
        "witness predecessor/nonce rejected"
    );
    Ok(propose_reserved(&intent, intent_sha, None))
}

fn propose_reserved(
    intent: &Intent,
    intent_sha: &str,
    genesis_source: Option<GenesisSource>,
) -> ProposedState {
    ProposedState::new(
        State {
            version: 1,
            generation: intent.generation,
            binding: intent.binding.clone(),
            nonce: intent.nonce.clone(),
            phase: Phase::Reserved,
            intent_sha256: intent_sha.into(),
            closure_sha256: None,
        },
        intent,
        genesis_source,
    )
}

/// Non-secret source metadata supplied by the independent control plane.
/// WAL LSN is bound as the precise snapshot diagnostic, not as evidence of
/// a Telegram ACK or proof that all PostgreSQL writers remain stopped.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GenesisSource {
    pub(crate) source_database: String,
    pub(crate) source_database_oid: i64,
    pub(crate) snapshot_id: String,
    pub(crate) snapshot_rows_sha256: String,
    pub(crate) capture_seq: i64,
    pub(crate) wal_lsn: String,
    pub(crate) source_catalog_sha256: String,
    pub(crate) source_journal_sha256: String,
    pub(crate) sequence_manifest_sha256: String,
    pub(crate) stop_fence_sha256: String,
}
fn canonical_lsn(value: &str) -> bool {
    let Some((high, low)) = value.split_once('/') else {
        return false;
    };
    [high, low].into_iter().all(|half| {
        !half.is_empty()
            && half.len() <= 8
            && (half == "0" || !half.starts_with('0'))
            && half
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'A'..=b'F'))
    })
}
impl GenesisSource {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.source_database == "tg_ai_bot_cursedchat"
                && (1..=i64::from(u32::MAX)).contains(&self.source_database_oid)
                && hex(&self.snapshot_id, 64)
                && hex(&self.snapshot_rows_sha256, 64)
                && self.capture_seq >= 0
                && canonical_lsn(&self.wal_lsn),
            "invalid genesis source identity"
        );
        for value in [
            &self.source_catalog_sha256,
            &self.source_journal_sha256,
            &self.sequence_manifest_sha256,
            &self.stop_fence_sha256,
        ] {
            ensure!(hex(value, 64), "invalid genesis source digest");
        }
        Ok(())
    }
}

// A distinct independently observed and approved current control record,
// before the first native reservation. It is not a v1 native sealed State.
// This verifier cannot create/restore it, infer it from missing files, or
// prove that its external observations are truthful; the independent
// control plane must separately attest and durably retain that boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PgFrozenGenesis {
    format: String,
    generation: u64,
    native_state: String,
    binding: Binding,
    source: GenesisSource,
    reservation_nonce: String,
    observed_at: i64,
    not_before: i64,
    expires_at: i64,
}

/// First native reservation only; the supplied *current* external control
/// record must be independently approved and of the distinct PG genesis
/// shape. Empty, pending, restored native or old sealed bytes cannot be
/// interpreted as genesis; a stale restored genesis also cannot satisfy the
/// independently retained current digest. No native seal is fabricated.
pub(crate) fn reserve_from_genesis(
    current_raw: &[u8],
    current_approved_sha: &str,
    intent_raw: &[u8],
    intent_approved_sha: &str,
    expected: &Binding,
    expected_source: &GenesisSource,
    now: i64,
) -> anyhow::Result<ProposedState> {
    let genesis: PgFrozenGenesis = decode_pinned(current_raw, current_approved_sha)?;
    genesis.binding.validate()?;
    genesis.source.validate()?;
    let intent: Intent = decode_pinned(intent_raw, intent_approved_sha)?;
    intent.validate(expected, now)?;
    ensure!(
        genesis.format == "anatase-pg-frozen-genesis-v1"
            && genesis.generation == 0
            && genesis.native_state == "never_activated"
            && &genesis.binding == expected
            && &genesis.source == expected_source
            && genesis.observed_at >= 0
            && genesis.observed_at <= genesis.not_before
            && now
                .checked_sub(genesis.observed_at)
                .is_some_and(|age| (0..MAX_LIFETIME).contains(&age))
            && genesis.not_before == intent.not_before
            && genesis.expires_at == intent.expires_at
            && genesis.reservation_nonce == intent.nonce
            && intent.predecessor_sha256 == current_approved_sha
            && intent.generation == 1,
        "genesis predecessor, source or freeze binding rejected"
    );
    Ok(propose_reserved(
        &intent,
        intent_approved_sha,
        Some(genesis.source),
    ))
}

/// Propose the sealed successor after independent closure evidence.
/// No filesystem, provider, process or DB state is observed or changed.
pub(crate) fn seal_state(
    reserved_raw: &[u8],
    reserved_sha: &str,
    intent_raw: &[u8],
    intent_sha: &str,
    expected: &Binding,
    now: i64,
    closure_raw: &[u8],
    closure_sha: &str,
) -> anyhow::Result<ProposedState> {
    let mut state: State = decode_pinned(reserved_raw, reserved_sha)?;
    state.validate()?;
    let intent: Intent = decode_pinned(intent_raw, intent_sha)?;
    intent.validate(expected, now)?;
    ensure!(
        state.phase == Phase::Reserved
            && state.binding == intent.binding
            && state.generation == intent.generation
            && state.nonce == intent.nonce
            && state.intent_sha256 == intent_sha,
        "witness intent not reserved"
    );
    let closure: Closure = decode_pinned(closure_raw, closure_sha)?;
    closure.validate(&intent, intent_sha)?;
    state.phase = Phase::Sealed;
    state.closure_sha256 = Some(closure_sha.into());
    Ok(ProposedState::new(state, &intent, None))
}

#[cfg(all(test, feature = "turso-origin-audit", unix))]
pub(super) fn test_genesis_reserved_proposal() -> anyhow::Result<ProposedState> {
    genesis_tests::reserved_proposal()
}

#[cfg(test)]
mod genesis_tests {
    use super::*;

    fn expected_binding() -> Binding {
        Binding {
            instance: "cursed".into(),
            bot: 1,
            chat: -100,
            candidate: "a".repeat(40),
            image_sha256: "b".repeat(64),
            schema_program_sha256: "c".repeat(64),
            freeze_id: "d".repeat(64),
            profile_metadata_sha256: "e".repeat(64),
            post_floor_pins_sha256: "f".repeat(64),
            lineage_sha256: "1".repeat(64),
            epoch: "2".repeat(32),
        }
    }
    fn expected_source() -> GenesisSource {
        GenesisSource {
            source_database: "tg_ai_bot_cursedchat".into(),
            source_database_oid: 9,
            snapshot_id: "3".repeat(64),
            snapshot_rows_sha256: "4".repeat(64),
            capture_seq: 10,
            wal_lsn: "0/ABC".into(),
            source_catalog_sha256: "5".repeat(64),
            source_journal_sha256: "6".repeat(64),
            sequence_manifest_sha256: "7".repeat(64),
            stop_fence_sha256: "8".repeat(64),
        }
    }
    fn genesis_fixture() -> PgFrozenGenesis {
        PgFrozenGenesis {
            format: "anatase-pg-frozen-genesis-v1".into(),
            generation: 0,
            native_state: "never_activated".into(),
            binding: expected_binding(),
            source: expected_source(),
            reservation_nonce: "9".repeat(64),
            observed_at: 95,
            not_before: 100,
            expires_at: 120,
        }
    }
    fn intent_fixture(genesis_sha: &str) -> Intent {
        Intent {
            version: 1,
            binding: expected_binding(),
            predecessor_sha256: genesis_sha.into(),
            nonce: "9".repeat(64),
            generation: 1,
            not_before: 100,
            expires_at: 120,
        }
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(super) fn reserved_proposal() -> anyhow::Result<ProposedState> {
        let current = serde_json::to_vec(&genesis_fixture())?;
        let sha = digest(&current);
        let intent = serde_json::to_vec(&intent_fixture(&sha))?;
        reserve_from_genesis(
            &current,
            &sha,
            &intent,
            &digest(&intent),
            &expected_binding(),
            &expected_source(),
            100,
        )
    }

    #[test]
    fn pg_frozen_genesis_first_native_reservation_only() -> anyhow::Result<()> {
        let current = serde_json::to_vec(&genesis_fixture())?;
        let current_sha = digest(&current);
        let intent = intent_fixture(&current_sha);
        let raw = serde_json::to_vec(&intent)?;
        let intent_sha = digest(&raw);
        let expected = expected_binding();
        let source = expected_source();
        let proposed = reserve_from_genesis(
            &current,
            &current_sha,
            &raw,
            &intent_sha,
            &expected,
            &source,
            100,
        )?;
        assert_eq!(proposed.binding(), &expected);
        assert_eq!(proposed.genesis_source(), Some(&source));
        assert_eq!(proposed.generation(), 1);
        assert_eq!(proposed.nonce(), intent.nonce);
        assert_eq!(proposed.intent_sha256(), intent_sha);
        assert_eq!(proposed.predecessor_sha256(), current_sha);
        assert_eq!((proposed.not_before(), proposed.expires_at()), (100, 120));
        assert!(!proposed.is_sealed());
        assert!(proposed.closure_sha256().is_none());
        // Next external current-state bytes are precisely the existing v1
        // pending State format; no native closure, checkpoint or owner is
        // fabricated. Checked reservation context stays in memory only.
        let proposed_raw = serde_json::to_vec(&proposed)?;
        let state: State = decode_pinned(&proposed_raw, &digest(&proposed_raw))?;
        assert_eq!(state.phase, Phase::Reserved);
        assert_eq!(state.generation, 1);
        assert!(state.closure_sha256.is_none());
        assert_eq!(serde_json::to_vec(&state)?, proposed_raw);
        // Missing genesis or a native pending state cannot issue an intent.
        // A coherently restored old genesis is also refused when the latest
        // externally retained current digest names the pending proposal.
        let pending_sha = digest(&proposed_raw);
        for (offered, approved) in [
            (&[][..], current_sha.as_str()),
            (&proposed_raw[..], pending_sha.as_str()),
            (&current[..], pending_sha.as_str()),
        ] {
            assert!(
                reserve_from_genesis(
                    offered,
                    approved,
                    &raw,
                    &intent_sha,
                    &expected,
                    &source,
                    100
                )
                .is_err()
            );
        }
        // Ordinary v1 reserve is unchanged: PG genesis cannot masquerade
        // as a sealed native predecessor and pending cannot be superseded.
        assert!(reserve_state(&current, &current_sha, &raw, &intent_sha, &expected, 100).is_err());
        assert!(
            reserve_state(
                &proposed_raw,
                &pending_sha,
                &raw,
                &intent_sha,
                &expected,
                100
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn pg_frozen_genesis_rejects_mismatched_freshness_source_and_intent() -> anyhow::Result<()> {
        let genesis = genesis_fixture();
        let current = serde_json::to_vec(&genesis)?;
        let current_sha = digest(&current);
        let intent = intent_fixture(&current_sha);
        let raw = serde_json::to_vec(&intent)?;
        let intent_sha = digest(&raw);
        let expected = expected_binding();
        let source = expected_source();
        for now in [99, 120, 121] {
            assert!(
                reserve_from_genesis(
                    &current,
                    &current_sha,
                    &raw,
                    &intent_sha,
                    &expected,
                    &source,
                    now
                )
                .is_err()
            );
        }
        for changed in [
            Intent {
                generation: 2,
                ..intent.clone()
            },
            Intent {
                nonce: "0".repeat(64),
                ..intent.clone()
            },
            Intent {
                predecessor_sha256: "0".repeat(64),
                ..intent.clone()
            },
            Intent {
                expires_at: 121,
                ..intent.clone()
            },
            Intent {
                binding: Binding {
                    epoch: "0".repeat(32),
                    ..expected.clone()
                },
                ..intent.clone()
            },
        ] {
            let altered = serde_json::to_vec(&changed)?;
            assert!(
                reserve_from_genesis(
                    &current,
                    &current_sha,
                    &altered,
                    &digest(&altered),
                    &expected,
                    &source,
                    100
                )
                .is_err()
            );
        }
        for wrong_source in [
            GenesisSource {
                capture_seq: 11,
                ..source.clone()
            },
            GenesisSource {
                source_database_oid: 10,
                ..source.clone()
            },
            GenesisSource {
                snapshot_rows_sha256: "0".repeat(64),
                ..source.clone()
            },
            GenesisSource {
                wal_lsn: "0/ABD".into(),
                ..source.clone()
            },
            GenesisSource {
                stop_fence_sha256: "0".repeat(64),
                ..source.clone()
            },
            GenesisSource {
                source_journal_sha256: "0".repeat(64),
                ..source.clone()
            },
        ] {
            assert!(
                reserve_from_genesis(
                    &current,
                    &current_sha,
                    &raw,
                    &intent_sha,
                    &expected,
                    &wrong_source,
                    100
                )
                .is_err()
            );
        }
        // A self-matching separately supplied source is still invalid when
        // its OID cannot be represented by PostgreSQL's unsigned 32-bit OID.
        for oid in [0, i64::from(u32::MAX) + 1] {
            let mut invalid = genesis_fixture();
            invalid.source.source_database_oid = oid;
            let invalid_raw = serde_json::to_vec(&invalid)?;
            let invalid_sha = digest(&invalid_raw);
            let invalid_intent = serde_json::to_vec(&intent_fixture(&invalid_sha))?;
            assert!(
                reserve_from_genesis(
                    &invalid_raw,
                    &invalid_sha,
                    &invalid_intent,
                    &digest(&invalid_intent),
                    &expected,
                    &invalid.source,
                    100,
                )
                .is_err()
            );
        }
        let wrong_binding = Binding {
            lineage_sha256: "0".repeat(64),
            ..expected.clone()
        };
        assert!(
            reserve_from_genesis(
                &current,
                &current_sha,
                &raw,
                &intent_sha,
                &wrong_binding,
                &source,
                100
            )
            .is_err()
        );
        // A malformed or non-genesis current record remains rejected even
        // when the synthetic independent caller pins those exact bytes.
        for (key, value) in [
            ("native_state", "already_active".into()),
            ("generation", 1.into()),
            ("observed_at", 101.into()),
            ("format", "anatase-native-state-v1".into()),
        ] {
            let mut altered: serde_json::Value = serde_json::from_slice(&current)?;
            altered.as_object_mut().unwrap().insert(key.into(), value);
            let altered = serde_json::to_vec(&altered)?;
            let approved = digest(&altered);
            let changed_raw = serde_json::to_vec(&intent_fixture(&approved))?;
            assert!(
                reserve_from_genesis(
                    &altered,
                    &approved,
                    &changed_raw,
                    &digest(&changed_raw),
                    &expected,
                    &source,
                    100
                )
                .is_err()
            );
        }
        let mut stale = genesis_fixture();
        stale.observed_at = 0;
        stale.not_before = 3600;
        stale.expires_at = 3620;
        let stale_raw = serde_json::to_vec(&stale)?;
        let stale_sha = digest(&stale_raw);
        let stale_intent = serde_json::to_vec(&Intent {
            not_before: 3600,
            expires_at: 3620,
            ..intent_fixture(&stale_sha)
        })?;
        assert!(
            reserve_from_genesis(
                &stale_raw,
                &stale_sha,
                &stale_intent,
                &digest(&stale_intent),
                &expected,
                &source,
                3600
            )
            .is_err()
        );
        for lsn in ["", "0/", "00/ABC", "0/abc", "0/100000000", "0/ABC/1"] {
            assert!(!canonical_lsn(lsn));
        }
        assert!(canonical_lsn("0/0"));
        assert!(canonical_lsn("FFFFFFFF/FFFFFFFF"));
        Ok(())
    }
}
