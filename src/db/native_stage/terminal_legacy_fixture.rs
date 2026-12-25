//! Reviewed synthetic source only. No actual source or durable runtime witness.
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(crate) const RECEIPT_SHA: &str =
    "17b6cbc720561d510f9a66889e46c66e66f571666fa3c90a304057d9879a7d4d";
pub(crate) const SNAPSHOT: &str =
    "16b1b971d392e99e41309a1516292b45bbf889dc4b5d3820f96ee520bd8903ad";
pub(crate) const ROWS_SHA: &str =
    "b0adb7ac56b178d8ec69cebf9516dcdd23e77f9187ba2c1d3179b3155f958426";
pub(crate) const PINS_SHA: &str =
    "abfb22c750ca62c85548ee3c0a0a477cd1384620ae772725654d473aa8c510ef";
fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Pin receipt bytes before interpreting any artifact path. Every path is
/// canonical, regular, local to the distinct reviewed synthetic receipt.
/// No implicit trust of snapshot ID, equal floors, or a caller-provided digest.
pub(crate) fn verify() -> Result<(PathBuf, Vec<u8>, Value)> {
    let receipt_path = PathBuf::from(std::env::var("ANATASE_CURSED_TERMINAL_LEGACY_RECEIPT")?);
    ensure!(
        receipt_path.is_absolute()
            && receipt_path.canonicalize()? == receipt_path
            && receipt_path.file_name().and_then(|n| n.to_str())
                == Some("independent-synthetic-terminal-receipt.json")
            && fs::symlink_metadata(&receipt_path)?.file_type().is_file()
            && fs::metadata(&receipt_path)?.len() == 6548,
        "noncanonical terminal synthetic receipt"
    );
    let bytes = fs::read(&receipt_path)?;
    ensure!(
        sha(&bytes) == RECEIPT_SHA && bytes.len() == 6548,
        "wrong independent terminal synthetic receipt"
    );
    let receipt: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        receipt["format"] == "anatase-reviewed-synthetic-terminal-legacy-storage-v1"
            && receipt["runtime_supported"] == false
            && receipt["actual_source_compatible"] == false
            && receipt["source"]["snapshot_id"] == SNAPSHOT
            && receipt["source"]["capture_seq"] == 0
            && receipt["source"]["rows_sha256"] == ROWS_SHA
            && receipt["source"]["sequence_evidence_rows_sha256"] == ROWS_SHA
            && receipt["source"]["sequence_evidence_snapshot_id"] == SNAPSHOT
            && receipt["terminal_legacy"]["total"] == 4
            && receipt["terminal_legacy"]["done"] == 1
            && receipt["terminal_legacy"]["dead"] == 3
            && receipt["terminal_legacy"]["pending"] == 0
            && receipt["terminal_legacy"]["replay_message_matches"] == 0,
        "terminal synthetic receipt scope mismatch"
    );
    let root = receipt_path.parent().context("missing receipt directory")?;
    let checked = |relative: &Path, digest: &str, size: Option<u64>| -> Result<Vec<u8>> {
        ensure!(
            !relative.is_absolute()
                && relative
                    .components()
                    .all(|c| matches!(c, std::path::Component::Normal(_))),
            "invalid synthetic artifact path"
        );
        let path = root.join(relative);
        let meta = fs::symlink_metadata(&path)?;
        ensure!(
            meta.file_type().is_file()
                && path.canonicalize()? == path
                && size.is_none_or(|n| n == meta.len())
                && meta.len() <= 16_000_000,
            "invalid synthetic artifact file"
        );
        let bytes = fs::read(path)?;
        ensure!(
            sha(&bytes) == digest,
            "changed synthetic artifact: {}",
            relative.display()
        );
        Ok(bytes)
    };
    let files = receipt["files"]
        .as_object()
        .context("missing reviewed file map")?;
    for value in files.values() {
        checked(
            Path::new(value["file"].as_str().context("missing file name")?),
            value["sha256"].as_str().context("missing file digest")?,
            Some(value["bytes"].as_u64().context("missing file size")?),
        )?;
    }
    let manifest = fs::read_to_string(root.join("result-artifact-sha256.txt"))?;
    let mut names = std::collections::BTreeSet::new();
    for line in manifest.lines() {
        let (digest, name) = line
            .split_once("  ./")
            .context("malformed synthetic manifest")?;
        ensure!(names.insert(name), "duplicate synthetic artifact");
        checked(&Path::new("result").join(name), digest, None)?;
    }
    ensure!(
        names.len() == 66 && files["post_floor_pins"]["sha256"] == PINS_SHA,
        "incomplete terminal synthetic manifest"
    );
    let result = root.join("result");
    let expected = fs::read(result.join("cursed-terminal-legacy-fixture-expected.json"))?;
    ensure!(
        expected
            == include_bytes!(
                "../../../tools/turso-migration/real-schema/cursed-terminal-legacy-fixture-expected.json"
            ),
        "wrong terminal expectation"
    );
    let snapshot = fs::read_to_string(result.join("final.jsonl"))?;
    let header: Value = serde_json::from_str(snapshot.lines().next().context("missing header")?)?;
    ensure!(
        header["snapshot_id"] == SNAPSHOT
            && header["rows_sha256"] == ROWS_SHA
            && header["watermark_change_seq"] == 0,
        "wrong terminal payload identity"
    );
    let seq: Value = serde_json::from_slice(&fs::read(result.join("sequences.json"))?)?;
    ensure!(
        seq["evidence"]["snapshot_rows_sha256"] == ROWS_SHA
            && seq["evidence"]["snapshot_id"] == SNAPSHOT
            && seq["evidence"]["writable_target_supported"] == false,
        "wrong terminal allocator provenance"
    );
    Ok((receipt_path, bytes, receipt))
}
