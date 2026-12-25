//! Non-serving test of an external monotonic checkpoint on the existing
//! witnessed selected owner. The independently audited full import remains
//! immutable and is explicitly NOT admitted as a writable full owner.
use super::*;
use crate::{
    db::{personal_words::ComposedPersonalMode, telegram::TursoArchiveRepository},
    features::search_turso::{
        native_revision::RevisionToken,
        readiness::{self, NativeSearchPublisher, ProjectionMode, ShadowPin},
    },
};
use anyhow::{Context, ensure};
use std::{fs, io::Write};

const MODE: ProjectionMode =
    ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedActorIndexV1);

#[test]
#[ignore = "requires independent full synthetic Cursed receipt and disposable PG lexical oracle; no provider or serving"]
fn actual_cursed_v12_checkpoint_refuses_restored_old_owner() {
    run_on_stack(run);
}

/// The test harness owns this independent checkpoint, not a mutable owner
/// file. Compute the expected digest before writing and never recompute it
/// from the candidate during reopen. No production checkpoint protocol.
fn bytes_digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn seal_checkpoint(path: &Path, token: &RevisionToken) -> anyhow::Result<String> {
    let bytes = serde_json::to_vec(token)?;
    let digest = bytes_digest(&bytes);
    let parent = path.parent().context("checkpoint parent missing")?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary.write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(path)?;
    fs::File::open(parent)?.sync_all()?;
    Ok(digest)
}

fn load_checkpoint(path: &Path, expected: &str) -> anyhow::Result<RevisionToken> {
    let bytes = fs::read(path)?;
    ensure!(
        bytes_digest(&bytes) == expected,
        "external checkpoint digest mismatch"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

/// Closed disposable fixture images only. No copying an open database or
/// interpreting the presence/absence of a WAL as a completeness proof.
pub(super) fn closed_image(path: &Path) -> Vec<Option<Vec<u8>>> {
    ["", "-wal", "-shm", "-journal"]
        .map(|suffix| {
            let mut name = path.as_os_str().to_os_string();
            name.push(suffix);
            match fs::read(name) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => panic!("synthetic closed fixture read failed: {error}"),
            }
        })
        .into_iter()
        .collect()
}

pub(super) fn install_closed_image(path: &Path, image: &[Option<Vec<u8>>]) -> anyhow::Result<()> {
    ensure!(
        image.len() == 4 && image[0].is_some(),
        "incomplete synthetic owner image"
    );
    for (suffix, bytes) in ["", "-wal", "-shm", "-journal"].into_iter().zip(image) {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        if let Some(bytes) = bytes {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(name)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        } else {
            ensure!(!Path::new(&name).exists(), "unexpected synthetic sidecar");
        }
    }
    fs::File::open(path.parent().context("synthetic owner parent")?)?.sync_all()?;
    Ok(())
}

fn generation_image(path: &Path) -> BTreeMap<PathBuf, String> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            let p = entry.path();
            (p.clone(), hash(&p))
        })
        .collect()
}

/// Exact typed bags of every retained relation, including migration ledger,
/// allocator records and schema. Read only the private full synthetic copy.
pub(super) async fn full_state(
    path: &Path,
    source: &rag_empty::EmptyInputs,
    plan: NativeProjectionPlan,
) -> anyhow::Result<BTreeMap<String, BTreeMap<Vec<u8>, usize>>> {
    let db = turso::Builder::new_local(path.to_str().context("synthetic full path")?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("BEGIN", ()).await?;
    let mut result = BTreeMap::new();
    let counts = expected_rows(&source.expected);
    ensure!(
        counts.len() == 66 && counts.values().sum::<usize>() == 251,
        "wrong independent full synthetic cardinality"
    );
    for (name, count) in counts {
        let bag = row_bag(&conn, &name).await;
        ensure!(
            bag.values().sum::<usize>() == count,
            "full synthetic retained count mismatch"
        );
        result.insert(name, bag);
    }
    for (name, floor) in expected_floors(&source.expected) {
        ensure!(
            sequence_floor(&conn, &name).await == floor,
            "full synthetic allocator drift"
        );
    }
    plan.validate_profile_observation_floor(&conn, true).await?;
    for name in [
        "sqlite_schema",
        "sqlite_sequence",
        "_turso_migration_meta",
        "_turso_migration_batches",
        "_turso_migration_applied_changes",
        "_turso_migration_tombstones",
    ] {
        let mut rows = conn.query(&format!("SELECT * FROM {name}"), ()).await?;
        let mut bag = BTreeMap::new();
        while let Some(row) = rows.next().await? {
            let values = (0..row.column_count())
                .map(|i| row.get_value(i))
                .collect::<Result<Vec<_>, _>>()?;
            *bag.entry(typed_key(&values)).or_insert(0) += 1;
        }
        result.insert(name.to_owned(), bag);
    }
    ensure!(
        conn.query("PRAGMA foreign_key_check", ())
            .await?
            .next()
            .await?
            .is_none(),
        "full synthetic foreign-key violation"
    );
    conn.execute("COMMIT", ()).await?;
    Ok(result)
}

/// Test-only wrapper; the normal existing witness/manifest checks run
/// first. Do not return an owner to the fixture caller until the separately
/// pinned token has matched the entire epoch identity and minimum revision.
/// Neither this helper nor access to the returned publisher is a release
/// admission decision. No AppState, listener, worker or public reader.
#[allow(clippy::too_many_arguments)]
async fn reopen_checkpointed(
    db: turso::Database,
    pin: &ShadowPin,
    out: &Path,
    manifest: &Path,
    witness: &Path,
    witness_sha: &str,
    source: &rag_empty::EmptyInputs,
    checkpoint_path: &Path,
    checkpoint_sha: &str,
) -> anyhow::Result<NativeSearchPublisher> {
    let checkpoint = load_checkpoint(checkpoint_path, checkpoint_sha)?;
    let publisher = readiness::reopen_durable_projection_mode(
        db,
        pin.clone(),
        out,
        manifest,
        witness,
        witness_sha,
        source.receipt_sha,
        &source.receipt_bytes,
        MODE,
    )
    .await?;
    let reader = publisher.open_revision_current().await?;
    let gate = reader.qualified_writer_gate(CHAT).await?;
    ensure!(
        gate.current().await?.same_epoch_at_or_after(&checkpoint),
        "external checkpoint epoch or revision mismatch"
    );
    drop(gate);
    drop(reader);
    Ok(publisher)
}

#[allow(clippy::too_many_arguments)]
async fn initial_owner(
    source: &rag_empty::EmptyInputs,
    full: &Path,
    plan: NativeProjectionPlan,
    path: &Path,
    pin: &ShadowPin,
    out: &Path,
    manifest: &Path,
    witness: &Path,
) -> anyhow::Result<(NativeSearchPublisher, String)> {
    {
        let full_db = database(full).await;
        let conn = full_db.connect()?;
        create_projection(&conn, path, plan, &source.expected).await;
    }
    let proof = AuditedProjectionProof::from_durable_witness(
        database(path).await,
        plan,
        source.snapshot.into(),
        0,
        CHAT,
        source.receipt_sha.into(),
    );
    proof.validate_initial().await?;
    fs::create_dir(out)?;
    let (publisher, gate) =
        readiness::activate_verified_projection_mode(proof, pin.clone(), out, manifest, MODE)
            .await?;
    publisher.refresh().await?;
    let sha = readiness::seal_projection_witness_mode(
        pin,
        &publisher,
        &source.receipt_bytes,
        witness,
        MODE,
    )
    .await?;
    ensure!(
        gate.current().await?.revision() == 0,
        "unexpected initial revision"
    );
    drop(gate);
    Ok((publisher, sha))
}

async fn run() {
    exercise().await.unwrap();
}

async fn exercise() -> anyhow::Result<()> {
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    let dir = tempfile::tempdir()?;
    let full = dir.path().join("full-synthetic.db");
    copy_pair(&source.activated, &full);
    let full_before = full_state(&full, &source, plan).await?;
    let pin = ShadowPin {
        instance_id: "synthetic-owner-checkpoint-v12".into(),
        scope_chat_id: CHAT,
        snapshot_id: source.snapshot.into(),
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await?),
    };
    let active = dir.path().join("owner.db");
    let out = dir.path().join("generations");
    let ready = dir.path().join("ready.json");
    let witness = dir.path().join("witness.json");
    let checkpoints = dir.path().join("independent-checkpoints");
    fs::create_dir(&checkpoints)?;
    let old_ck = checkpoints.join("old.json");
    let latest_ck = checkpoints.join("latest.json");
    let (publisher, witness_sha) =
        initial_owner(&source, &full, plan, &active, &pin, &out, &ready, &witness).await?;
    let reader = publisher.open_revision_current().await?;
    let gate = reader.qualified_writer_gate(CHAT).await?;
    let old = gate.current().await?;
    let old_sha = seal_checkpoint(&old_ck, &old)?;
    assert_eq!(old.revision(), 0);
    drop(gate);
    drop(reader);
    drop(publisher);
    let old_db = closed_image(&active);
    let old_manifest = fs::read(&ready)?;
    let old_entry: Json = serde_json::from_slice(&old_manifest)?;
    let old_index = PathBuf::from(
        old_entry["entry"]["index_file"]
            .as_str()
            .context("missing old synthetic index")?,
    );
    let old_index_hashes = generation_image(old_index.parent().context("old generation parent")?);

    let publisher = reopen_checkpointed(
        database(&active).await,
        &pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
        &source,
        &old_ck,
        &old_sha,
    )
    .await?;
    let reader = publisher.open_revision_current().await?;
    let gate = reader.qualified_writer_gate(CHAT).await?;
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("missing QR floor")?,
        plan.gemma_generation_floor.context("missing Gemma floor")?,
    )
    .await?;
    let m: Message = serde_json::from_value(
        json!({"message_id":999981,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"synthetic"},"from":{"id":999983,"is_bot":false,"first_name":"checkpoint fixture"},"text":"synthetic durable owner checkpoint"}),
    )?;
    archive
        .persist_incoming(&m, &config(), Some(999981))
        .await?;
    // Existing stale-generation guard refuses before refreshing; the old
    // externally pinned checkpoint is not a substitute for freshness.
    assert!(publisher.open_revision_current().await.is_err());
    publisher.refresh().await?;
    let latest = gate.current().await?;
    assert!(latest.revision() > old.revision());
    assert!(latest.same_epoch_at_or_after(&old));
    assert!(!old.same_epoch_at_or_after(&latest));
    let latest_sha = seal_checkpoint(&latest_ck, &latest)?;
    assert!(seal_checkpoint(&old_ck, &latest).is_err());
    assert_eq!(hash(&old_ck), old_sha);
    drop(archive);
    drop(gate);
    drop(reader);
    drop(publisher);
    let latest_manifest = fs::read(&ready)?;
    assert_ne!(latest_manifest, old_manifest);
    // Fresh physical owner and exact later token; receipt and witness never
    // regenerated from mutable files.
    let publisher = reopen_checkpointed(
        database(&active).await,
        &pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
        &source,
        &latest_ck,
        &latest_sha,
    )
    .await?;
    let reader = publisher.open_revision_current().await?;
    let gate = reader.qualified_writer_gate(CHAT).await?;
    assert_eq!(gate.current().await?, latest);
    drop(gate);
    drop(reader);
    drop(publisher);

    // A coherent older private restore, DB + its original manifest, points
    // at its retained unchanged immutable earlier generation. Prove refusal
    // at the external minimum; no restoration to the live fixture path.
    let restored = dir.path().join("restored");
    fs::create_dir(&restored)?;
    let restored_db = restored.join("owner.db");
    let restored_ready = restored.join("ready.json");
    install_closed_image(&restored_db, &old_db)?;
    fs::write(&restored_ready, &old_manifest)?;
    let result = reopen_checkpointed(
        database(&restored_db).await,
        &pin,
        &out,
        &restored_ready,
        &witness,
        &witness_sha,
        &source,
        &latest_ck,
        &latest_sha,
    )
    .await;
    assert_eq!(
        result
            .err()
            .context("old checkpoint restore admitted")?
            .to_string(),
        "external checkpoint epoch or revision mismatch"
    );
    // No writes/repair or manifest replacement on rejection. Opening the
    // engine may checkpoint WAL on drop, so only logical equivalence and
    // immutable manifest/index/witness are asserted for the disposable owner.
    assert_eq!(fs::read(&restored_ready)?, old_manifest);
    let old_publisher = reopen_checkpointed(
        database(&restored_db).await,
        &pin,
        &out,
        &restored_ready,
        &witness,
        &witness_sha,
        &source,
        &old_ck,
        &old_sha,
    )
    .await?;
    let old_reader = old_publisher.open_revision_current().await?;
    let old_gate = old_reader.qualified_writer_gate(CHAT).await?;
    assert_eq!(old_gate.current().await?, old);
    drop(old_gate);
    drop(old_reader);
    drop(old_publisher);

    // Independently created V12 owner of the same selected source and pin:
    // same initial revision but different actual epoch. No fabricated token.
    let other_db = dir.path().join("other-owner.db");
    let other_out = dir.path().join("other-generations");
    let other_ready = dir.path().join("other-ready.json");
    let other_witness = dir.path().join("other-witness.json");
    let (other, other_sha) = initial_owner(
        &source,
        &full,
        plan,
        &other_db,
        &pin,
        &other_out,
        &other_ready,
        &other_witness,
    )
    .await?;
    let other_reader = other.open_revision_current().await?;
    let other_gate = other_reader.qualified_writer_gate(CHAT).await?;
    let other_token = other_gate.current().await?;
    assert_eq!(other_token.revision(), old.revision());
    assert!(!other_token.same_epoch_at_or_after(&old));
    drop(other_gate);
    drop(other_reader);
    drop(other);
    let result = reopen_checkpointed(
        database(&other_db).await,
        &pin,
        &other_out,
        &other_ready,
        &other_witness,
        &other_sha,
        &source,
        &old_ck,
        &old_sha,
    )
    .await;
    assert_eq!(
        result.err().context("wrong epoch admitted")?.to_string(),
        "external checkpoint epoch or revision mismatch"
    );

    // Invalid/tampered manifest and checkpoint digest remain hard refusals.
    let corrupt_manifest = restored.join("corrupt.json");
    let mut corrupted = old_entry.clone();
    corrupted["content_digest"] = json!("0".repeat(64));
    assert_ne!(corrupted, old_entry);
    fs::write(&corrupt_manifest, serde_json::to_vec(&corrupted)?)?;
    assert!(
        reopen_checkpointed(
            database(&restored_db).await,
            &pin,
            &out,
            &corrupt_manifest,
            &witness,
            &witness_sha,
            &source,
            &old_ck,
            &old_sha
        )
        .await
        .is_err()
    );
    assert!(
        reopen_checkpointed(
            database(&active).await,
            &pin,
            &out,
            &ready,
            &witness,
            &witness_sha,
            &source,
            &latest_ck,
            &old_sha
        )
        .await
        .is_err()
    );
    // Full imported66 remains explicitly unsupported by the old selected
    // owner witness. This negative must never become full-source admission.
    assert!(
        reopen_checkpointed(
            database(&full).await,
            &pin,
            &out,
            &ready,
            &witness,
            &witness_sha,
            &source,
            &latest_ck,
            &latest_sha
        )
        .await
        .is_err()
    );
    assert_eq!(fs::read(&ready)?, latest_manifest);
    assert_eq!(hash(&witness), witness_sha);
    assert_eq!(hash(&old_ck), old_sha);
    assert_eq!(hash(&latest_ck), latest_sha);
    assert_eq!(
        generation_image(old_index.parent().unwrap()),
        old_index_hashes
    );
    // Original independent input files must be byte-identical. The full copy
    // can checkpoint on engine close, so check exact retained typed row bags
    // and source floors against original, never claim raw-byte equality on a
    // disposable writable engine open.
    assert_eq!(full_state(&full, &source, plan).await?, full_before);
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
    Ok(())
}
