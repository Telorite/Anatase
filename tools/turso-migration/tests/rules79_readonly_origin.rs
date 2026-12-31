//! The existing exact dense Native79 CLI fixture is the only accepted source
//! here. Test-generated negative pins are deliberately synthetic inputs, not
//! independent production approval, source scope or runtime authority.
#![cfg(unix)]

use anatase_turso_migration::{
    model::hex_encode,
    native_schema::NativeImportPolicy,
    turso::post_floor::{
        verify_ordered_rules_read_only_origin, FilePin, PostFloorAuditInputs, PostFloorPins,
        ORDERED_RULES_POST_FLOOR_PINS_FORMAT,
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
