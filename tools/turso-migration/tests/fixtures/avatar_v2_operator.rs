//! Actual dedicated PG V2 source -> new CLI -> immutable V2 storage audit.
//! This is an offline rehearsal, not a current owner or rollback grant.
use super::*;
use anatase_turso_migration::turso::post_floor::ORDERED_RULES_AVATAR_CLAIM_V2_POST_FLOOR_PINS_FORMAT;

const V2_DATABASE: &str = "synthetic_avatar_v2_storage_ci";
const V2_DOMAIN: &str = "unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2";
const V2_INIT: &str = "init-unified-ordered-rules-avatar-claim-v2-schema";
const V2_SEED: &str = "seed-unified-ordered-rules-avatar-claim-v2-id-floors-streamed";
const V2_AUDIT: &str = "audit-post-floor-ordered-rules-avatar-claim-v2";
const V1_SEED: &str = "seed-unified-ordered-rules-v1-id-floors-streamed";
const V1_AUDIT: &str = "audit-post-floor-ordered-rules-v1";
const AVATAR_TOKEN: &str = "73943d11-60c3-4f20-bcf5-29a185104599";
const V2_MIGRATION: &str =
    include_str!("../../../../migrations/20270101120000_spammer_avatar_claim_token.sql");

fn pair_pins(
    main: &Path,
) -> Result<(
    anatase_turso_migration::turso::post_floor::FilePin,
    Option<anatase_turso_migration::turso::post_floor::FilePin>,
)> {
    let wal = main.with_extension("db-wal");
    Ok((
        pin(main)?,
        if wal.exists() { Some(pin(&wal)?) } else { None },
    ))
}

#[tokio::test]
#[ignore = "requires dedicated empty local synthetic PG with historical V1 migrate binary"]
async fn actual_avatar_v2_storage_cli() -> Result<()> {
    let url = std::env::var("ANATASE_TEST_AVATAR_V2_CLI_URL")?;
    let mut pg = empty_local(&url, V2_DATABASE).await?;
    ensure!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&mut pg)
            .await?
            == "160014",
        "dedicated PG16 fixture required"
    );
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let work = temp.path().canonicalize()?;
    fs::create_dir(work.join("home"))?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let h = Harness {
        root,
        work: work.clone(),
        migrate: PathBuf::from(std::env::var("ANATASE_TEST_FALLBACK_MIGRATE_BIN")?)
            .canonicalize()?,
        provision: PathBuf::from(std::env::var("ANATASE_TEST_FALLBACK_PROVISION_BIN")?)
            .canonicalize()?,
    };
    h.application(&h.migrate, &url, V2_DATABASE, None)?;
    // The exact actual additive migration, committed only to this dedicated
    // synthetic source. No source used by the legacy tests is changed.
    sqlx::raw_sql(V2_MIGRATION).execute(&mut pg).await?;
    let contract: Vec<anatase_turso_migration::TableSchema> =
        serde_json::from_slice(&fs::read(h.root.join(
            "tools/turso-migration/real-schema/unified-ordered-rules-v1-source-contract.json",
        ))?)?;
    assert_eq!(contract.len(), 79);
    let mut capture = vec!["install-capture", "--pg-url", &url];
    for table in &contract {
        capture.extend(["--table", &table.name]);
    }
    h.cli_ok(&capture)?;
    sqlx::raw_sql(SEED).execute(&mut pg).await?;
    sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,is_spammer) VALUES(-1004242,7001,true)")
        .execute(&mut pg).await?;
    sqlx::query("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,processing_started_at,lease_expires_at,claim_token) VALUES(-1004242,7001,'synthetic-claimed','fixture-file','processing',1,'2026-01-01 00:00:00+00','2026-01-01 00:10:00+00',$1::text::uuid),(-1004242,7001,'synthetic-pending','fixture-file','pending',0,NULL,NULL,NULL)")
        .bind(AVATAR_TOKEN).execute(&mut pg).await?;
    let snapshot = work.join("snapshot.jsonl");
    let snapshot_s = snapshot.to_str().context("snapshot path")?;
    let mut export = vec![
        "export-native-ordered",
        "--pg-url",
        &url,
        "--out",
        snapshot_s,
    ];
    for table in &contract {
        export.extend(["--table", &table.name]);
    }
    h.cli_ok(&export)?;
    let header = anatase_turso_migration::read_snapshot_file(snapshot_s)?.header;
    assert_eq!(header.tables.len(), 79);
    assert!(header
        .tables
        .iter()
        .find(|t| t.name == "spammer_avatar_embeddings")
        .context("V2 avatar table")?
        .column("claim_token")
        .is_some());
    let seq = work.join("sequences.json");
    let seq_s = seq.to_str().context("sequence path")?;
    h.cli_ok(&[
        "capture-sequences-streamed",
        "--pg-url",
        &url,
        "--snapshot",
        snapshot_s,
        "--source-quiesced",
        "true",
        "--out",
        seq_s,
    ])?;
    assert_eq!(
        anatase_turso_migration::sequences::read_sequence_manifest(seq_s)?
            .evidence
            .sequences
            .len(),
        36
    );
    // The public V2 initializer, not an ad-hoc test schema.
    let pair = work.join("pair");
    fs::create_dir(&pair)?;
    fs::set_permissions(&pair, fs::Permissions::from_mode(0o700))?;
    let pair_s = pair.to_str().context("pair path")?;
    let initialized: serde_json::Value =
        serde_json::from_slice(&h.cli_ok(&[V2_INIT, "--workspace", pair_s])?.stdout)?;
    assert_eq!(initialized["application_tables"], 79);
    assert_eq!(initialized["named_indexes"], 100);
    assert_eq!(initialized["writable_target_supported"], false);
    let reference = pair.join("reference.db");
    let target = pair.join("target.db");
    let wal = target.with_extension("db-wal");
    let target_s = target.to_str().context("target path")?;
    let manifest = work.join("manifest.json");
    let manifest_s = manifest.to_str().context("manifest path")?;
    let before = pair_pins(&target)?;
    assert!(!h.cli(&[V2_INIT, "--workspace", pair_s])?.status.success());
    assert_eq!(pair_pins(&target)?, before);
    let capture_args = [
        "capture-native-schema-streamed",
        "--snapshot",
        snapshot_s,
        "--reference-path",
        reference.to_str().context("reference")?,
        "--domain",
        DOMAIN,
        "--out",
        manifest_s,
    ];
    assert!(!h.cli(&capture_args)?.status.success());
    assert!(!manifest.exists());
    let mut capture_args = capture_args;
    capture_args[6] = V2_DOMAIN;
    h.cli_ok(&capture_args)?;
    let mut import = [
        "import-native-streamed",
        "--snapshot",
        snapshot_s,
        "--native-manifest",
        manifest_s,
        "--turso-path",
        target_s,
        "--target-quiesced",
        "true",
        "--domain",
        DOMAIN,
    ];
    assert!(!h.cli(&import)?.status.success());
    assert_eq!(pair_pins(&target)?, before);
    import[10] = V2_DOMAIN;
    h.cli_ok(&import)?;
    let imported = pair_pins(&target)?;
    let seed_args = [
        V1_SEED,
        "--snapshot",
        snapshot_s,
        "--manifest",
        seq_s,
        "--native-manifest",
        manifest_s,
        "--target-path",
        target_s,
        "--target-quiesced",
        "true",
    ];
    assert!(!h.cli(&seed_args)?.status.success());
    assert_eq!(pair_pins(&target)?, imported);
    let mut duplicate = seed_args.to_vec();
    duplicate[0] = V2_SEED;
    duplicate.extend(["--target-quiesced", "true"]);
    assert!(!h.cli(&duplicate)?.status.success());
    assert_eq!(pair_pins(&target)?, imported);
    let mut seed_args = seed_args;
    seed_args[0] = V2_SEED;
    let floor = work.join("floor.log");
    let floor_s = floor.to_str().context("floor report")?;
    let seeded = h.cli_ok(&seed_args)?;
    private_write(&floor, seeded.stdout)?;
    for p in [&snapshot, &seq, &manifest, &target] {
        fs::set_permissions(p, fs::Permissions::from_mode(0o600))?;
    }
    if wal.exists() {
        fs::set_permissions(&wal, fs::Permissions::from_mode(0o600))?;
    }
    let pair_after = pair_pins(&target)?;
    let pins = PostFloorPins {
        format: ORDERED_RULES_AVATAR_CLAIM_V2_POST_FLOOR_PINS_FORMAT.into(),
        snapshot: pin(&snapshot)?,
        native_manifest: pin(&manifest)?,
        sequences: pin(&seq)?,
        floor_report: pin(&floor)?,
        main: pair_after.0.clone(),
        wal: pair_after.1.clone(),
    };
    let pins_path = work.join("pins.json");
    private_write(&pins_path, serde_json::to_vec(&pins)?)?;
    let approved = pin(&pins_path)?.sha256;
    let pins_s = pins_path.to_str().context("pins path")?;
    let mut audit = [
        V2_AUDIT,
        "--snapshot",
        snapshot_s,
        "--native-manifest",
        manifest_s,
        "--manifest",
        seq_s,
        "--floor-report",
        floor_s,
        "--target-path",
        target_s,
        "--pins",
        pins_s,
        "--pins-sha256",
        &approved,
        "--target-quiesced",
        "true",
    ];
    let mut duplicate = audit.to_vec();
    duplicate.extend(["--target-quiesced", "true"]);
    assert!(!h.cli(&duplicate)?.status.success());
    assert_eq!(pair_pins(&target)?, pair_after);
    let result: serde_json::Value = serde_json::from_slice(&h.cli_ok(&audit)?.stdout)?;
    assert_eq!(result["writable_target_supported"], false);
    assert_eq!(
        result["table_counts"]
            .as_object()
            .context("table counts")?
            .len(),
        79
    );
    assert_eq!(result["table_counts"]["spammer_avatar_embeddings"], 2);
    assert_eq!(result["serial_floors"], 35);
    assert_eq!(result["foreign_keys"], 33);
    assert_eq!(result["observation_allocator_verified"], true);
    assert_eq!(pair_pins(&target)?, pair_after);
    audit[0] = V1_AUDIT;
    assert!(!h.cli(&audit)?.status.success());
    audit[0] = V2_AUDIT;
    let mut wrong = pins.clone();
    wrong.format = ORDERED_RULES_POST_FLOOR_PINS_FORMAT.into();
    let wrong_pins = work.join("wrong-v1-pins.json");
    private_write(&wrong_pins, serde_json::to_vec(&wrong)?)?;
    let wrong_sha = pin(&wrong_pins)?.sha256;
    audit[12] = wrong_pins.to_str().context("wrong pins path")?;
    audit[14] = &wrong_sha;
    assert!(!h.cli(&audit)?.status.success());
    // Actual UUID and SQL NULL survived the operator pipeline. The audit
    // remains read-only and the original source has no additional writers.
    let db = turso::Builder::new_local(target_s)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    let mut rows=conn.query("SELECT avatar_file_unique_id,claim_token FROM spammer_avatar_embeddings ORDER BY avatar_file_unique_id",()).await?;
    let first = rows.next().await?.context("claimed avatar missing")?;
    assert_eq!(first.get::<String>(0)?, "synthetic-claimed");
    assert_eq!(first.get::<String>(1)?, AVATAR_TOKEN);
    let second = rows.next().await?.context("pending avatar missing")?;
    assert_eq!(second.get::<String>(0)?, "synthetic-pending");
    assert_eq!(second.get::<Option<String>>(1)?, None);
    assert!(rows.next().await?.is_none());
    drop(rows);
    drop(conn);
    drop(db);
    assert_eq!(pair_pins(&target)?, pair_after);
    Ok(())
}
