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
    let cli = |sha: &str, expected_chat: &str| -> Result<std::process::Output> {
        Ok(
            std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
                .args([
                    "verify-historical-scope-rules79",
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
                ])
                .output()?,
        )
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
