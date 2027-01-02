//! Reuse exact migration schema + payload verifier on the independently
//! audited Cursed-shaped full synthetic import. No floor-report reconstruction,
//! new receipt, runtime overlay, source writes or owner admission.
use super::*;
use anyhow::ensure;

const RECEIPT_SHA: &str = "fb4654d057e0064d06d0afba5c966e53659759e2ed3e0e7db2a6c94850e038b8";
const SNAPSHOT: &str = "9cc1a5a22dbe4d8a2eb069ebdb5ea46a24178db9fc8153df78efc9c4d442b595";

/// The exact hash is authored from the independently completed synthetic
/// fixture. Never accept a newly generated or candidate-supplied digest.
fn pinned_fixture() -> Result<(PathBuf, BTreeMap<String, String>)> {
    let receipt_path = PathBuf::from(std::env::var("ANATASE_CURSED_EMPTY_RAG_STORAGE_RECEIPT")?);
    ensure!(
        receipt_path.is_absolute() && receipt_path.canonicalize()? == receipt_path,
        "noncanonical synthetic fixture receipt"
    );
    let bytes = fs::read(&receipt_path)?;
    ensure!(
        sha(&bytes) == RECEIPT_SHA,
        "wrong independently pinned synthetic receipt"
    );
    let receipt: serde_json::Value = serde_json::from_slice(&bytes)?;
    ensure!(
        receipt["snapshot_id"] == SNAPSHOT
            && receipt["rows"] == 251
            && receipt["tables"] == 66
            && receipt["foreign_keys"] == 32
            && receipt["allocator_columns"] == 33
            && receipt["runtime_supported"] == false,
        "wrong synthetic full import identity"
    );
    let files: BTreeMap<String, String> = serde_json::from_value(receipt["files"].clone())?;
    let root = receipt_path
        .parent()
        .context("synthetic fixture parent")?
        .to_path_buf();
    for (name, expected) in &files {
        ensure!(
            Path::new(name).components().count() == 1 && valid_sha(expected),
            "invalid pinned synthetic artifact name"
        );
        let path = root.join(name);
        ensure!(
            fs::symlink_metadata(&path)?.file_type().is_file()
                && sha(&fs::read(path)?) == *expected,
            "pinned synthetic artifact changed"
        );
    }
    Ok((root, files))
}

#[tokio::test]
#[ignore = "requires independently pinned Cursed full synthetic receipt; no PG/provider or runtime owner"]
async fn exact_full_cursed_synthetic_schema_and_payload_read_only() -> Result<()> {
    let (root, files) = pinned_fixture()?;
    for name in [
        "native-manifest.json",
        "final.jsonl",
        "sequences.json",
        "floor-only-copy.db",
        "floor-only-copy.db-wal",
    ] {
        ensure!(
            files.contains_key(name),
            "missing independently pinned synthetic artifact"
        );
    }
    let manifest =
        native_schema::read_native_schema_manifest(utf8(&root.join("native-manifest.json"))?)?;
    ensure!(
        manifest.evidence.source_tables.len() == 66
            && manifest.evidence.objects.len() == 244
            && manifest
                .evidence
                .source_tables
                .iter()
                .map(|t| t.foreign_keys.len())
                .sum::<usize>()
                == 32,
        "full synthetic canonical manifest inventory mismatch"
    );
    let source = streaming::PreparedSource::prepare_domain(
        utf8(&root.join("final.jsonl"))?,
        &manifest,
        Some(streaming::NativeImportDomain::UnifiedCompositeVoiceV3),
    )
    .await?;
    let counts = source.row_counts();
    ensure!(
        source.header.snapshot_id == SNAPSHOT
            && source.header.watermark_change_seq == 0
            && counts.len() == 66
            && counts.values().sum::<usize>() == 251,
        "wrong independently pinned full synthetic source"
    );
    // Do not open the original files with an engine. Independent file pins
    // precede the private copy and are rechecked on both paths afterward.
    let temp = tempfile::tempdir()?;
    let target = temp.path().join("full.db");
    let wal = sidecar(&target, "-wal");
    fs::copy(root.join("floor-only-copy.db"), &target)?;
    fs::copy(root.join("floor-only-copy.db-wal"), &wal)?;
    let before = (file_pin(&target)?, file_pin(&wal)?);
    ensure!(
        before.0.sha256 == files["floor-only-copy.db"]
            && before.1.sha256 == files["floor-only-copy.db-wal"],
        "synthetic full copy pin mismatch"
    );
    let db = turso::Builder::new_local(utf8(&target)?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute_batch("PRAGMA foreign_keys=ON; BEGIN;").await?;
    require_target_fk(&conn).await?;
    // Exact existing verifier, not a separately maintained object set.
    // Includes all 244 canonical objects, exact observation overlay,
    // four import ledger tables and three automatic ledger indexes.
    verify_post_floor_schema(&conn, &manifest, OfflineOverlay::None).await?;
    let batches = streaming::verify_direct_final_payload(&conn, &source).await?;
    ensure!(batches > 0, "missing synthetic direct-final ledger");
    conn.execute("COMMIT", ()).await?;
    drop(conn);
    drop(db);
    ensure!(
        (file_pin(&target)?, file_pin(&wal)?) == before
            && !exists(&sidecar(&target, "-shm"))?
            && !exists(&sidecar(&target, "-journal"))?,
        "read-only synthetic copy modified"
    );
    ensure!(
        pinned_fixture()? == (root, files),
        "original synthetic fixture changed"
    );
    // No floor-report recreation; original independently audited allocator
    // receipt and app floor checks are distinct from this exact schema and
    // row/ledger test. No writable owner/runtime admission is claimed.
    println!(
        "synthetic_full_import_schema_payload tables=66 rows=251 manifest_objects=244 observation_overlay=1 ledger_tables=4 ledger_indexes=3 fk_edges=32 batches={batches} copy_immutable=true new_floor_report_verified=false writable_target_supported=false runtime_admission=false"
    );
    Ok(())
}
