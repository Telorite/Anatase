//! Actual dedicated PG V2 source -> new CLI -> immutable V2 storage audit.
//! This is an offline rehearsal, not a current owner or rollback grant.
use super::*;
use anatase_turso_migration::turso::post_floor::ORDERED_RULES_AVATAR_CLAIM_V2_POST_FLOOR_PINS_FORMAT;

const V2_DATABASE: &str = "synthetic_avatar_v2_storage_ci";
const V2_FALLBACK: &str = "synthetic_avatar_v2_fallback_ci";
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
    let fallback_url = std::env::var("ANATASE_TEST_AVATAR_V2_CLI_FALLBACK_URL")?;
    ensure!(
        url != fallback_url,
        "distinct synthetic V2 endpoints required"
    );
    let mut pg = empty_local(&url, V2_DATABASE).await?;
    let mut fallback = empty_local(&fallback_url, V2_FALLBACK).await?;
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
    let profile = work.join("synthetic-profile.toml");
    let config = fs::read_to_string(h.root.join("config/llm_profiles.toml.example"))?
        .replace("id = \"nedonews\"", "id = \"synthetic-fallback-ci\"")
        .replace(
            "display_name = \"НедоNews\"",
            "display_name = \"Synthetic CI\"",
        )
        .replace("-1001932061163", "-1004242")
        .replace("-1001575496091", "-1004243")
        .replace("5939287960", "12345");
    private_write(&profile, &config)?;
    for (db, name) in [(&url, V2_DATABASE), (&fallback_url, V2_FALLBACK)] {
        h.application(&h.migrate, db, name, None)?;
        h.application(&h.provision, db, name, Some(&profile))?;
    }
    // Both independently reconstructed disposable endpoints get the exact
    // real additive V2 migration. No historical V1 database is changed.
    sqlx::raw_sql(V2_MIGRATION).execute(&mut pg).await?;
    sqlx::raw_sql(V2_MIGRATION).execute(&mut fallback).await?;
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
    for db in [&mut pg, &mut fallback] {
        sqlx::raw_sql(SEED).execute(&mut *db).await?;
        // An explicitly assigned key does not advance this PG sequence.
        sqlx::query("INSERT INTO ask_runs(id,chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(10,-1004242,100,7001,'synthetic explicit ID','succeeded','2026-01-01 00:00:00+00')")
            .execute(&mut *db).await?;

        sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,is_spammer,created_at,updated_at) VALUES(-1004242,7001,true,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00')")
            .execute(&mut *db).await?;
        sqlx::query("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,processing_started_at,lease_expires_at,claim_token,next_attempt_at,confirmed_at,created_at,updated_at) VALUES(-1004242,7001,'synthetic-claimed','fixture-file','processing',1,'2026-01-01 00:00:00+00','2026-01-01 00:10:00+00',$1::text::uuid,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),(-1004242,7001,'synthetic-pending','fixture-file','pending',0,NULL,NULL,NULL,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00')")
            .bind(AVATAR_TOKEN).execute(&mut *db).await?;
    }
    let snapshot = work.join("snapshot.jsonl");
    let snapshot_s = snapshot.to_str().context("snapshot path")?;
    let scope = work.join("scope.json");
    let scope_s = scope.to_str().context("scope path")?;
    let mut export = vec![
        "export-native-ordered-with-scope",
        "--pg-url",
        &url,
        "--out",
        snapshot_s,
        "--scope-out",
        scope_s,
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

    // Independent same-RR scope, explicitly selected distinct physical
    // fallback, and new after-image writes only on the private synthetic copy.
    let scope_pin = pin(&scope)?;
    let scope_bytes = scope_pin.bytes.to_string();
    let mut common = audit.to_vec();
    common[0] = "diagnose-fallback-pg-rules79-avatar-claim-v2";
    common[12] = pins_s;
    common[14] = &approved;
    common.extend([
        "--scope-artifact",
        scope_s,
        "--scope-sha256",
        &scope_pin.sha256,
        "--scope-bytes",
        &scope_bytes,
        "--expected-instance",
        INSTANCE,
        "--expected-discussion-chat",
        "-1004242",
        "--expected-source-channel",
        "-1004243",
    ]);
    let sequence = anatase_turso_migration::sequences::read_sequence_manifest(seq_s)?;
    let unused = sequence
        .evidence
        .sequences
        .iter()
        .find(|s| s.table_name == "admin_events")
        .context("unused admin_events sequence")?;
    assert_eq!((unused.last_value, unused.is_called), (1, false));
    let explicit = sequence
        .evidence
        .sequences
        .iter()
        .find(|s| s.table_name == "ask_runs")
        .context("explicit ID sequence")?;
    assert_eq!((explicit.last_value, explicit.is_called), (1, false));

    let fallback_before = fingerprint(&mut fallback, &header, &sequence).await?;
    let (oid,sys):(i64,String)=sqlx::query_as("SELECT oid::bigint,(pg_control_system()).system_identifier::text FROM pg_database WHERE datname=current_database()").fetch_one(&mut fallback).await?;
    let oid = oid.to_string();
    let mut fallback_args = common.clone();
    fallback_args.extend([
        "--fallback-pg-url",
        &fallback_url,
        "--expected-fallback-system-identifier",
        &sys,
        "--expected-fallback-database",
        V2_FALLBACK,
        "--expected-fallback-database-oid",
        &oid,
        "--fallback-quiesced",
        "true",
    ]);
    let report: serde_json::Value = serde_json::from_slice(&h.cli_ok(&fallback_args)?.stdout)?;
    assert_eq!(
        report["format"],
        "rules79-avatar-claim-v2-fallback-historical-match-v1"
    );
    assert_eq!(report["tables"], 79);
    assert_eq!(report["allocators"], 36);
    assert_eq!(report["historical_baseline_matches"], true);
    assert_eq!(report["restore_lineage_verified"], false);
    assert_eq!(report["current_authority"], false);
    assert_eq!(report["operator_apply_supported"], false);
    fallback_args[0] = "diagnose-fallback-pg-rules79";
    assert!(!h.cli(&fallback_args)?.status.success());
    assert!(
        fingerprint(&mut fallback, &header, &sequence).await? == fallback_before,
        "fallback diagnostic changed data"
    );

    let after_dir = work.join("after");
    fs::create_dir(&after_dir)?;
    fs::set_permissions(&after_dir, fs::Permissions::from_mode(0o700))?;
    let after = after_dir.join("after.db");
    let after_wal = after.with_extension("db-wal");
    fs::copy(&target, &after)?;
    fs::set_permissions(&after, fs::Permissions::from_mode(0o600))?;
    if wal.exists() {
        fs::copy(&wal, &after_wal)?;
        fs::set_permissions(&after_wal, fs::Permissions::from_mode(0o600))?;
    }
    assert_eq!(pair_pins(&after)?, pair_after);
    let after_s = after.to_str().context("after path")?;
    let adb = turso::Builder::new_local(after_s)
        .experimental_multiprocess_wal(false)
        .build()
        .await?;
    let mut ac = adb.connect()?;
    ac.execute_batch("PRAGMA foreign_keys=ON;").await?;
    let tx = ac
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    assert_eq!(tx.execute("UPDATE spammer_avatar_embeddings SET status='retry_wait',claim_token=NULL,processing_started_at=NULL,lease_expires_at=NULL,error_kind='fixture_retry',updated_at='2026-01-01 00:12:00+00:00' WHERE avatar_file_unique_id='synthetic-claimed'",()).await?,1);
    assert_eq!(
        tx.execute(
            "DELETE FROM spammer_avatar_embeddings WHERE avatar_file_unique_id='synthetic-pending'",
            ()
        )
        .await?,
        1
    );
    assert_eq!(tx.execute("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,claim_token,confirmed_at,created_at,updated_at) VALUES(-1004242,7001,'synthetic-new','fixture-file','processing',1,'2026-01-01 00:12:00+00:00','2026-01-01 00:12:00+00:00','2026-01-01 00:22:00+00:00','6a24fcdb-01fd-43a8-88c3-123456789abc','2026-01-01 00:12:00+00:00','2026-01-01 00:12:00+00:00','2026-01-01 00:12:00+00:00')",()).await?,1);
    let archive = header
        .tables
        .iter()
        .find(|t| t.name == "telegram_messages")
        .context("archive schema")?;
    let columns = archive
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let values = archive
        .columns
        .iter()
        .map(|c| match c.name.as_str() {
            "id" | "message_id" => Ok("4".into()),
            "text" => Ok("'synthetic-v2 reverse insert'".into()),
            "raw_json" => Ok(r#"'{"synthetic":true}'"#.into()),
            name => quote_identifier(name),
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        tx.execute(
            &format!(
                "INSERT INTO telegram_messages({}) SELECT {} FROM telegram_messages WHERE id=3",
                columns.join(","),
                values.join(",")
            ),
            ()
        )
        .await?,
        1
    );
    // First ever allocation from a table whose PostgreSQL sequence was
    // uncalled. The seed reserves 1; SQLite must allocate 2, not reuse 1.
    assert_eq!(tx.execute("INSERT INTO admin_events(event_type,payload,created_at) VALUES('synthetic-reverse-first-allocation','{}','2026-01-01 00:12:00+00:00')",()).await?,1);
    let mut allocated = tx.query("SELECT id FROM admin_events", ()).await?;
    assert_eq!(
        allocated
            .next()
            .await?
            .context("first native allocation")?
            .get::<i64>(0)?,
        2
    );
    assert!(allocated.next().await?.is_none());
    drop(allocated);
    assert_eq!(tx.execute("INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(-1004242,101,7001,'synthetic after explicit ID','succeeded','2026-01-01 00:12:00+00:00')",()).await?,1);
    let mut allocated = tx.query("SELECT id FROM ask_runs ORDER BY id", ()).await?;
    assert_eq!(
        allocated
            .next()
            .await?
            .context("source explicit allocation")?
            .get::<i64>(0)?,
        10
    );
    assert_eq!(
        allocated
            .next()
            .await?
            .context("native generated allocation")?
            .get::<i64>(0)?,
        11
    );
    assert!(allocated.next().await?.is_none());
    drop(allocated);

    tx.commit().await?;
    drop(ac);
    drop(adb);
    if after_wal.exists() {
        fs::set_permissions(&after_wal, fs::Permissions::from_mode(0o600))?;
    }
    let after_pins = pair_pins(&after)?;
    let after_main_bytes = after_pins.0.bytes.to_string();
    let (after_wal_sha, after_wal_bytes) = after_pins
        .1
        .as_ref()
        .map(|p| (p.sha256.as_str(), p.bytes.to_string()))
        .unwrap_or(("absent", "0".into()));
    let mut reverse_args = common;
    reverse_args[0] = "diagnose-reverse-rules79-avatar-claim-v2";
    reverse_args.extend([
        "--after-target-path",
        after_s,
        "--after-main-sha256",
        &after_pins.0.sha256,
        "--after-main-bytes",
        &after_main_bytes,
        "--after-wal-sha256",
        after_wal_sha,
        "--after-wal-bytes",
        &after_wal_bytes,
        "--after-quiesced",
        "true",
    ]);
    let report: serde_json::Value = serde_json::from_slice(&h.cli_ok(&reverse_args)?.stdout)?;
    assert_eq!(
        report["format"],
        "rules79-avatar-claim-v2-streamed-reverse-diagnostic-v1"
    );
    assert_eq!(report["tables"], 79);
    assert_eq!(report["serial_allocators"], 35);
    assert_eq!(report["serial_floors_changed"], 3);
    assert_eq!(report["observation_allocator_changed"], false);
    assert_eq!(report["current_authority"], false);
    assert_eq!(report["operator_apply_supported"], false);
    assert_eq!(
        report["after_rows"].as_u64().unwrap(),
        report["before_rows"].as_u64().unwrap() + 3
    );
    let delta = report["deltas"].as_array().context("delta counts")?;
    let avatar = delta
        .iter()
        .find(|x| x["table"] == "spammer_avatar_embeddings")
        .context("avatar delta")?;
    assert_eq!(avatar["inserts"], 1);
    assert_eq!(avatar["updates"], 1);
    assert_eq!(avatar["deletes"], 1);
    let archive = delta
        .iter()
        .find(|x| x["table"] == "telegram_messages")
        .context("archive delta")?;
    assert_eq!(archive["inserts"], 1);
    let admin = delta
        .iter()
        .find(|x| x["table"] == "admin_events")
        .context("first allocation delta")?;
    assert_eq!(admin["inserts"], 1);
    assert_eq!(admin["updates"], 0);
    assert_eq!(admin["deletes"], 0);
    let ask = delta
        .iter()
        .find(|x| x["table"] == "ask_runs")
        .context("explicit key allocator delta")?;
    assert_eq!(ask["inserts"], 1);
    assert_eq!(ask["updates"], 0);
    assert_eq!(ask["deletes"], 0);

    reverse_args[0] = "diagnose-reverse-rules79";
    assert!(!h.cli(&reverse_args)?.status.success());
    assert_eq!(pair_pins(&after)?, after_pins);
    assert_eq!(pair_pins(&target)?, pair_after);
    Ok(())
}
