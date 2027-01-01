//! Historical scope association only; no owner or current serving permission.
use super::{
    file_pin, private_regular, valid_sha, FilePin, OrderedRulesStorageReadback,
    VerifiedRules79ReadOnlyOrigin,
};
use crate::{model::hex_encode, pg::CapturedSourceScope};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

const FORMAT: &str = "anatase-historical-source-scope-v1";
const MAX_BYTES: u64 = 16_384;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeArtifact {
    format: String,
    source_schema: String,
    snapshot_id: String,
    rows_sha256: String,
    watermark_change_seq: i64,
    wal_lsn: String,
    snapshot_file: FilePin,
    instance_id: String,
    discussion_chat_id: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    source_channel_id: Option<i64>,
}

/// Persist only the scope captured by the same-RR exporter. No signature,
/// approval or independently selected digest is generated here. The caller
/// must arrange independent review and pinning of these separate bytes.
pub fn write_captured_source_scope(scope: &CapturedSourceScope, path: &Path) -> Result<()> {
    let record = ScopeArtifact {
        format: FORMAT.into(),
        source_schema: "public".into(),
        snapshot_id: scope.snapshot_id().into(),
        rows_sha256: scope.rows_sha256().into(),
        watermark_change_seq: scope.watermark_change_seq(),
        wal_lsn: scope.wal_lsn().into(),
        snapshot_file: scope.snapshot_file().clone(),
        instance_id: scope.instance_id().into(),
        discussion_chat_id: scope.discussion_chat_id(),
        source_channel_id: scope.source_channel_id(),
    };
    let bytes = serde_json::to_vec(&record)?;
    ensure!(
        bytes.len() as u64 <= MAX_BYTES,
        "historical scope artifact too large"
    );
    let parent = path.parent().context("missing scope artifact parent")?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    // Existing post-floor private regular file and parent convention.
    private_regular(tmp.path())?;
    tmp.write_all(&bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(path)
        .context("publish new historical scope artifact")?;
    Ok(())
}

/// A historical association with an already verified immutable Rules79
/// origin and independently selected scope/pin. NOT permission to serve,
/// write or ACK, not current/live identity, intentionally not serializable.
pub struct VerifiedHistoricalRules79Scope {
    artifact: ScopeArtifact,
    approved_scope_pin: FilePin,
    approved_storage_pins_sha256: String,
}
impl VerifiedHistoricalRules79Scope {
    pub fn instance_id(&self) -> &str {
        &self.artifact.instance_id
    }
    pub fn discussion_chat_id(&self) -> i64 {
        self.artifact.discussion_chat_id
    }
    pub fn source_channel_id(&self) -> Option<i64> {
        self.artifact.source_channel_id
    }
    pub fn snapshot_id(&self) -> &str {
        &self.artifact.snapshot_id
    }
    pub fn scope_pin(&self) -> &FilePin {
        &self.approved_scope_pin
    }
    pub fn storage_pins_sha256(&self) -> &str {
        &self.approved_storage_pins_sha256
    }
}

fn read_approved_artifact(path: &Path, approved: &FilePin) -> Result<ScopeArtifact> {
    ensure!(
        valid_sha(&approved.sha256) && approved.bytes <= MAX_BYTES,
        "invalid historical scope approval pin"
    );
    let before = private_regular(path)?;
    ensure!(
        before.len() == approved.bytes,
        "historical scope length mismatch"
    );
    let mut file = File::open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = file.metadata()?;
        ensure!(
            (opened.dev(), opened.ino()) == (before.dev(), before.ino()),
            "historical scope replaced while opening"
        );
    }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 == approved.bytes
            && hex_encode(&Sha256::digest(&bytes)) == approved.sha256,
        "historical scope digest mismatch"
    );
    let record: ScopeArtifact = serde_json::from_slice(&bytes)?;
    ensure!(
        file_pin(path)? == *approved,
        "historical scope changed during verification"
    );
    Ok(record)
}

/// Check a separately supplied approved pin against the bytes actually
/// parsed, then exact identity against the opaque, already verified origin.
/// The independently selected expected scope must be provided separately;
/// do not derive it from either the artifact or imported message rows.
pub fn verify_rules79_historical_scope(
    origin: &VerifiedRules79ReadOnlyOrigin,
    artifact: &Path,
    independently_approved_scope_pin: &FilePin,
    expected_instance: &str,
    expected_discussion_chat: i64,
    expected_source_channel: Option<i64>,
) -> Result<VerifiedHistoricalRules79Scope> {
    let record = checked_storage_historical_scope(
        origin,
        artifact,
        independently_approved_scope_pin,
        expected_instance,
        expected_discussion_chat,
        expected_source_channel,
    )?;
    Ok(VerifiedHistoricalRules79Scope {
        artifact: record,
        approved_scope_pin: independently_approved_scope_pin.clone(),
        approved_storage_pins_sha256: origin.storage().approved_pins_sha256.clone(),
    })
}

/// Read-only diagnostic scope check. V2 consumes the same generic
/// same-snapshot artifact format, but the verified V2 origin pins its own
/// distinct exact source catalogue. No public V2 scope or owner is minted.
pub(super) fn verify_storage_historical_scope(
    origin: &impl OrderedRulesStorageReadback,
    artifact: &Path,
    independently_approved_scope_pin: &FilePin,
    expected_instance: &str,
    expected_discussion_chat: i64,
    expected_source_channel: Option<i64>,
) -> Result<()> {
    checked_storage_historical_scope(
        origin,
        artifact,
        independently_approved_scope_pin,
        expected_instance,
        expected_discussion_chat,
        expected_source_channel,
    )
    .map(|_| ())
}

fn checked_storage_historical_scope(
    origin: &impl OrderedRulesStorageReadback,
    artifact: &Path,
    independently_approved_scope_pin: &FilePin,
    expected_instance: &str,
    expected_discussion_chat: i64,
    expected_source_channel: Option<i64>,
) -> Result<ScopeArtifact> {
    let record = read_approved_artifact(artifact, independently_approved_scope_pin)?;
    let header = origin.header();
    ensure!(
        record.format == FORMAT
            && record.source_schema == "public"
            && record.source_schema == header.source_schema
            && record.snapshot_id == header.snapshot_id
            && record.rows_sha256 == header.rows_sha256
            && record.watermark_change_seq == header.watermark_change_seq
            && record.wal_lsn == header.wal_lsn
            && record.snapshot_file == origin.artifact_pins().snapshot,
        "historical scope snapshot identity mismatch"
    );
    ensure!(
        !expected_instance.trim().is_empty()
            && expected_discussion_chat != 0
            && expected_source_channel.is_none_or(|id| id != 0 && id != expected_discussion_chat)
            && record.instance_id == expected_instance
            && record.discussion_chat_id == expected_discussion_chat
            && record.source_channel_id == expected_source_channel,
        "historical scope differs from independently expected identity"
    );
    Ok(record)
}
