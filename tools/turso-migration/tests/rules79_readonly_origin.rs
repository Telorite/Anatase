//! The existing exact dense Native79 CLI fixture is the only accepted source
//! here. Test-generated negative pins are deliberately synthetic inputs, not
//! independent production approval, source scope or runtime authority.
#![cfg(unix)]

use anatase_turso_migration::{
    model::hex_encode,
    native_schema::NativeImportPolicy,
    turso::post_floor::{
        verify_ordered_rules_read_only_origin, verify_rules79_historical_scope, FilePin,
        PostFloorAuditInputs, PostFloorPins, ORDERED_RULES_POST_FLOOR_PINS_FORMAT,
    },
};
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

const SNAPSHOT_FILE_SHA: &str = "f9a1e38e3133ae2e532e58acbd280d37e8b95e6fb98489a6173ae512d4b456d7";
const SEQUENCES_FILE_SHA: &str = "a9de8bf13bf7af8d872ad3949a4a48cc0cca79a54f1a0652b4726f9d272dc3e9";
const SNAPSHOT_ID: &str = "35149ade989c909dbf6ad30b18e27ba7e711c0674c2c165a00be6874b9fdb639";

fn pin(path: &Path) -> Result<FilePin> {
    let data = fs::read(path)?;
    Ok(FilePin {
        sha256: hex_encode(&Sha256::digest(&data)),
        bytes: u64::try_from(data.len())?,
    })
}

struct FixturePaths {
    snapshot: PathBuf,
    manifest: PathBuf,
    sequences: PathBuf,
    floors: PathBuf,
    target: PathBuf,
    wal: PathBuf,
    pins: PathBuf,
}

impl FixturePaths {
    fn new(dir: &Path) -> Self {
        Self {
            snapshot: dir.join("snapshot.jsonl"),
            manifest: dir.join("manifest.json"),
            sequences: dir.join("sequences.json"),
            floors: dir.join("floors.log"),
            target: dir.join("target.db"),
            wal: dir.join("target.db-wal"),
            pins: dir.join("pins.json"),
        }
    }

    fn inputs<'a>(&'a self, approved: &'a str) -> PostFloorAuditInputs<'a> {
        PostFloorAuditInputs {
            snapshot: &self.snapshot,
            native_manifest: &self.manifest,
            sequences: &self.sequences,
            floor_report: &self.floors,
            target: &self.target,
            pins: &self.pins,
            approved_pins_sha256: approved,
            target_quiesced: true,
        }
    }

    fn paths(&self) -> [&Path; 7] {
        [
            &self.snapshot,
            &self.manifest,
            &self.sequences,
            &self.floors,
            &self.target,
            &self.wal,
            &self.pins,
        ]
    }
}

#[tokio::test]
#[ignore = "requires fresh output of scripts/run_native79_dense.py and separately supplied synthetic fixture pin digest"]
async fn exact_rules79_readonly_origin_and_mismatched_catalogue() -> Result<()> {
    let dir = PathBuf::from(std::env::var("ANATASE_TEST_RULES79_DENSE_DIR")?);
    let approved = std::env::var("ANATASE_TEST_RULES79_DENSE_PINS_SHA256")?;
    ensure!(
        dir.is_absolute() && dir.canonicalize()? == dir,
        "fixture path"
    );
    let fixture = FixturePaths::new(&dir);
    for path in fixture.paths() {
        ensure!(
            fs::symlink_metadata(path)?.file_type().is_file(),
            "regular fixture only"
        );
    }
    ensure!(
        pin(&fixture.snapshot)?.sha256 == SNAPSHOT_FILE_SHA,
        "synthetic dense snapshot only"
    );
    ensure!(
        pin(&fixture.sequences)?.sha256 == SEQUENCES_FILE_SHA,
        "synthetic dense sequence source only"
    );
    let before = fixture
        .paths()
        .iter()
        .map(|p| pin(p))
        .collect::<Result<Vec<_>>>()?;

    let origin = verify_ordered_rules_read_only_origin(&fixture.inputs(&approved)).await?;
    let pins = origin.artifact_pins();
    assert_eq!(pins.format, ORDERED_RULES_POST_FLOOR_PINS_FORMAT);
    assert_eq!(pins.snapshot, before[0]);
    assert_eq!(pins.native_manifest, before[1]);
    assert_eq!(pins.sequences, before[2]);
    assert_eq!(pins.floor_report, before[3]);
    assert_eq!(pins.main, before[4]);
    assert_eq!(pins.wal.as_ref(), Some(&before[5]));
    assert_eq!(origin.header().snapshot_id, SNAPSHOT_ID);
    assert_eq!(origin.header().tables.len(), 79);
    assert_eq!(
        origin.native_manifest().evidence.source_tables,
        origin.header().tables
    );
    assert_eq!(
        origin.native_manifest().evidence.import_policy,
        Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1)
    );
    assert_eq!(origin.sequences().evidence.snapshot_id, SNAPSHOT_ID);
    let sequence_ids: BTreeSet<_> = origin
        .sequences()
        .evidence
        .sequences
        .iter()
        .map(|s| (s.table_name.as_str(), s.column_name.as_str()))
        .collect();
    let mut floor_ids: BTreeSet<_> = origin
        .floors()
        .serial_floors
        .iter()
        .map(|s| (s.table.as_str(), "id"))
        .collect();
    assert_eq!(floor_ids.len(), 35);
    assert!(floor_ids.insert(("telegram_profile_identity_observations", "observation_id")));
    assert_eq!(sequence_ids, floor_ids);
    assert!(origin.floors().observation_first_candidate > 0);
    let report = origin.storage();
    assert_eq!(
        (
            report.rows,
            report.batches,
            report.foreign_keys,
            report.serial_floors
        ),
        (270, 80, 33, 35)
    );
    assert_eq!(report.table_counts.len(), 79);
    assert!(report.observation_allocator_verified);
    assert!(!report.writable_target_supported);
    assert_eq!(report.approved_pins_sha256, approved);

    // This dense Native79 input is authored offline, not a same-RR PG export.
    // Its separate sidecar is deliberately TEST-AUTHORED association data:
    // it tests exact binding, not provenance or production approval. The
    // actual same-RR capture/writer has a separate local PostgreSQL test.
    const HISTORICAL_SCOPE: &str = r#"{"format":"anatase-historical-source-scope-v1","source_schema":"public","snapshot_id":"35149ade989c909dbf6ad30b18e27ba7e711c0674c2c165a00be6874b9fdb639","rows_sha256":"5254c10a22de6217f6635c7e3d0a5f16d9828395faae126a2f84ba7f3190ac3e","watermark_change_seq":271,"wal_lsn":"0/1F798D8","snapshot_file":{"sha256":"f9a1e38e3133ae2e532e58acbd280d37e8b95e6fb98489a6173ae512d4b456d7","bytes":369925},"instance_id":"synthetic-scope","discussion_chat_id":-1004242,"source_channel_id":null}"#;
    const HISTORICAL_SCOPE_SHA: &str =
        "2183d2203ca7e7f5ce4a50e29b7f1fd20db08ea45565052adbee80fd3b0b5521";
    let scope_dir = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let scope_path = scope_dir.path().join("scope.json");
    fs::write(&scope_path, HISTORICAL_SCOPE)?;
    fs::set_permissions(&scope_path, fs::Permissions::from_mode(0o600))?;
    let scope_pin = FilePin {
        sha256: HISTORICAL_SCOPE_SHA.into(),
        bytes: HISTORICAL_SCOPE.len() as u64,
    };
    let scope = verify_rules79_historical_scope(
        &origin,
        &scope_path,
        &scope_pin,
        "synthetic-scope",
        -1004242,
        None,
    )?;
    assert_eq!(
        (
            scope.instance_id(),
            scope.discussion_chat_id(),
            scope.source_channel_id()
        ),
        ("synthetic-scope", -1004242, None)
    );
    assert_eq!(scope.snapshot_id(), SNAPSHOT_ID);
    assert_eq!(scope.scope_pin(), &scope_pin);
    assert_eq!(scope.storage_pins_sha256(), approved);
    let command =
        |subcommand: &str, sha: &str, expected_chat: &str| -> Result<std::process::Command> {
            let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"));
            cmd.args([
                subcommand,
                "--snapshot",
                fixture.snapshot.to_str().context("snapshot")?,
                "--native-manifest",
                fixture.manifest.to_str().context("manifest")?,
                "--manifest",
                fixture.sequences.to_str().context("sequences")?,
                "--floor-report",
                fixture.floors.to_str().context("floor report")?,
                "--target-path",
                fixture.target.to_str().context("target")?,
                "--pins",
                fixture.pins.to_str().context("pins")?,
                "--pins-sha256",
                &approved,
                "--target-quiesced",
                "true",
                "--scope-artifact",
                scope_path.to_str().context("scope path")?,
                "--scope-sha256",
                sha,
                "--scope-bytes",
                &scope_pin.bytes.to_string(),
                "--expected-instance",
                "synthetic-scope",
                "--expected-discussion-chat",
                expected_chat,
                "--expected-source-channel",
                "none",
            ]);
            Ok(cmd)
        };
    let cli = |sha: &str, expected_chat: &str| -> Result<std::process::Output> {
        Ok(command("verify-historical-scope-rules79", sha, expected_chat)?.output()?)
    };
    let output = cli(HISTORICAL_SCOPE_SHA, "-1004242")?;
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.starts_with("historical_scope_association_verified ")
            && stdout.contains("current_authority=false")
    );
    for (sha, chat) in [
        ("0".repeat(64), "-1004242"),
        (HISTORICAL_SCOPE_SHA.into(), "-1004243"),
    ] {
        let output = cli(&sha, chat)?;
        assert!(!output.status.success());
        assert!(!String::from_utf8_lossy(&output.stdout)
            .contains("historical_scope_association_verified"));
    }

    // Mandatory CI: exercise the actual streaming diagnostic CLI on a
    // separate disposable after-image of this exact dense synthetic fixture.
    // The existing sidecar is TEST-AUTHORED historical binding only. This
    // neither creates live scope/lineage evidence nor permits fallback apply.
    let after_dir = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let after_path = after_dir.path().canonicalize()?.join("after.db");
    let after_wal = after_dir.path().canonicalize()?.join("after.db-wal");
    for (from, to) in [(&fixture.target, &after_path), (&fixture.wal, &after_wal)] {
        fs::copy(from, to)?;
        fs::set_permissions(to, fs::Permissions::from_mode(0o600))?;
    }
    {
        let db = turso::Builder::new_local(after_path.to_str().context("synthetic after path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let mut conn = db.connect()?;
        conn.execute_batch("PRAGMA foreign_keys=ON;").await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        // Numeric composite tuple update, mixed composite-key update/insert/
        // delete, and the SQL NULL vs JSON null distinction. Each expected
        // change is independently authored rather than inferred from planner.
        for sql in [
            "UPDATE rule_flood_events SET occurred_at=456 WHERE bot_id=11 AND chat_id=-22 AND message_id=42 AND occurred_at=123",
            "UPDATE rule_scope_state SET value_json='null' WHERE bot_id=11 AND chat_id=-22 AND rule_id='r' AND state_key='k' AND value_json IS NULL",
            "INSERT INTO rule_reaction_events(bot_id,chat_id,event_id) VALUES(11,-22,'synthetic-ci-é')",
            "DELETE FROM rule_message_likes WHERE bot_id=11 AND chat_id=-22 AND message_id=42 AND user_id='u'",
        ] {
            assert_eq!(tx.execute(sql,()).await?,1);
        }
        tx.commit().await?;
    }
    fs::set_permissions(&after_path, fs::Permissions::from_mode(0o600))?;
    if after_wal.exists() {
        fs::set_permissions(&after_wal, fs::Permissions::from_mode(0o600))?;
    }
    let pair = || -> Result<(FilePin, Option<FilePin>)> {
        assert!(!after_dir.path().join("after.db-shm").exists());
        assert!(!after_dir.path().join("after.db-journal").exists());
        // No privately spooled mixed-key data may remain after the CLI.
        assert_eq!(
            fs::read_dir(after_dir.path())?.count(),
            1 + usize::from(after_wal.exists())
        );
        Ok((
            pin(&after_path)?,
            after_wal.exists().then(|| pin(&after_wal)).transpose()?,
        ))
    };
    let after_pins = pair()?;
    let diagnostic = |main_hash: &str| -> Result<std::process::Output> {
        Ok(
            command("diagnose-reverse-rules79", HISTORICAL_SCOPE_SHA, "-1004242")?
                .args([
                    "--after-target-path",
                    after_path.to_str().context("after path")?,
                    "--after-main-sha256",
                    main_hash,
                    "--after-main-bytes",
                    &after_pins.0.bytes.to_string(),
                    "--after-wal-sha256",
                    after_pins
                        .1
                        .as_ref()
                        .map_or("absent", |p| p.sha256.as_str()),
                    "--after-wal-bytes",
                    &after_pins.1.as_ref().map_or(0, |p| p.bytes).to_string(),
                    "--after-quiesced",
                    "true",
                ])
                .output()?,
        )
    };
    let report = diagnostic(&after_pins.0.sha256)?;
    assert!(
        report.status.success(),
        "streaming diagnostic failed: {}",
        String::from_utf8_lossy(&report.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&report.stdout)?;
    assert_eq!(
        report,
        serde_json::json!({
            "format":"rules79-streamed-reverse-diagnostic-v2",
            "tables":79,"before_rows":270,"after_rows":270,
            "deltas":[
                {"table":"rule_flood_events","inserts":0,"updates":1,"deletes":0},
                {"table":"rule_message_likes","inserts":0,"updates":0,"deletes":1},
                {"table":"rule_reaction_events","inserts":1,"updates":0,"deletes":0},
                {"table":"rule_scope_state","inserts":0,"updates":1,"deletes":0}
            ],
            "serial_allocators":35,"serial_floors_changed":0,
            "observation_allocator_changed":false,
            "current_authority":false,"operator_apply_supported":false
        })
    );
    assert_eq!(pair()?, after_pins);
    let refused = diagnostic(&"0".repeat(64))?;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr)
        .contains("streaming Rules79 reverse diagnostic rejected"));
    assert_eq!(pair()?, after_pins);
    assert_eq!(pin(&scope_path)?, scope_pin);
    assert_eq!(
        fixture
            .paths()
            .iter()
            .map(|p| pin(p))
            .collect::<Result<Vec<_>>>()?,
        before
    );

    for (instance, chat, channel) in [
        ("other", -1004242, None),
        ("synthetic-scope", -1004243, None),
        ("synthetic-scope", -1004242, Some(-1004243)),
    ] {
        assert!(verify_rules79_historical_scope(
            &origin,
            &scope_path,
            &scope_pin,
            instance,
            chat,
            channel
        )
        .is_err());
    }
    let wrong_pin = FilePin {
        sha256: "0".repeat(64),
        bytes: scope_pin.bytes,
    };
    assert!(verify_rules79_historical_scope(
        &origin,
        &scope_path,
        &wrong_pin,
        "synthetic-scope",
        -1004242,
        None
    )
    .is_err());
    for (field, replacement) in [
        ("snapshot_id", serde_json::json!("bad")),
        ("rows_sha256", serde_json::json!("bad")),
        ("watermark_change_seq", serde_json::json!(272)),
        ("wal_lsn", serde_json::json!("0/0")),
        (
            "snapshot_file",
            serde_json::json!({"sha256":"0".repeat(64),"bytes":369925}),
        ),
        ("source_schema", serde_json::json!("wrong")),
    ] {
        let mut bad_scope: serde_json::Value = serde_json::from_str(HISTORICAL_SCOPE)?;
        bad_scope[field] = replacement;
        fs::write(&scope_path, serde_json::to_vec(&bad_scope)?)?;
        // Independent expected pin of this explicitly malicious synthetic
        // mutation cannot make it match the verified snapshot identity.
        let repinned = pin(&scope_path)?;
        assert!(verify_rules79_historical_scope(
            &origin,
            &scope_path,
            &repinned,
            "synthetic-scope",
            -1004242,
            None
        )
        .is_err());
    }

    for malformed in [
        HISTORICAL_SCOPE.replace(r#","source_channel_id":null"#, ""),
        HISTORICAL_SCOPE.replace(
            r#""source_channel_id":null"#,
            r#""source_channel_id":null,"unexpected":true"#,
        ),
        HISTORICAL_SCOPE.replace(
            r#""instance_id":"synthetic-scope""#,
            r#""instance_id":"synthetic-scope","instance_id":"synthetic-scope""#,
        ),
    ] {
        fs::write(&scope_path, malformed)?;
        let repinned = pin(&scope_path)?;
        assert!(verify_rules79_historical_scope(
            &origin,
            &scope_path,
            &repinned,
            "synthetic-scope",
            -1004242,
            None
        )
        .is_err());
    }
    fs::write(&scope_path, HISTORICAL_SCOPE)?;
    fs::set_permissions(&scope_path, fs::Permissions::from_mode(0o644))?;
    assert!(verify_rules79_historical_scope(
        &origin,
        &scope_path,
        &scope_pin,
        "synthetic-scope",
        -1004242,
        None
    )
    .is_err());
    fs::set_permissions(&scope_path, fs::Permissions::from_mode(0o600))?;
    let alias = scope_dir.path().join("scope-alias.json");
    std::os::unix::fs::symlink(&scope_path, &alias)?;
    assert!(verify_rules79_historical_scope(
        &origin,
        &alias,
        &scope_pin,
        "synthetic-scope",
        -1004242,
        None
    )
    .is_err());

    let wrong = verify_ordered_rules_read_only_origin(&fixture.inputs(&"0".repeat(64)))
        .await
        .err()
        .context("wrong digest must refuse")?;
    assert_eq!(wrong.to_string(), "post-floor approved pin digest mismatch");

    // Deliberately corrupt a disposable copy, not the verified fixture. Its
    // test-only enclosing byte pins match the modified file, so an actual
    // catalogue mismatch must still fail rather than construct the type.
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bad = FixturePaths::new(&temp.path().canonicalize()?);
    for (from, to) in fixture.paths().into_iter().zip(bad.paths()) {
        fs::copy(from, to)?;
        fs::set_permissions(to, fs::Permissions::from_mode(0o600))?;
    }
    {
        let db = turso::Builder::new_local(bad.target.to_str().context("synthetic path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute(
            "CREATE TABLE synthetic_unexpected_catalogue(id INTEGER PRIMARY KEY)",
            (),
        )
        .await?;
    }
    let mut bad_pins: PostFloorPins = serde_json::from_slice(&fs::read(&bad.pins)?)?;
    fs::set_permissions(&bad.target, fs::Permissions::from_mode(0o600))?;
    bad_pins.main = pin(&bad.target)?;
    bad_pins.wal = if bad.wal.exists() {
        fs::set_permissions(&bad.wal, fs::Permissions::from_mode(0o600))?;
        Some(pin(&bad.wal)?)
    } else {
        None
    };
    fs::write(&bad.pins, serde_json::to_vec(&bad_pins)?)?;
    let bad_digest = pin(&bad.pins)?.sha256;
    let wrong_catalogue = verify_ordered_rules_read_only_origin(&bad.inputs(&bad_digest))
        .await
        .err()
        .context("unexpected target catalogue must refuse")?;
    assert_eq!(wrong_catalogue.to_string(), "post-floor schema rejected");
    assert_eq!(
        fixture
            .paths()
            .iter()
            .map(|p| pin(p))
            .collect::<Result<Vec<_>>>()?,
        before
    );
    Ok(())
}

#[path = "fixtures/fallback_preflight.rs"]
mod fallback_preflight;
