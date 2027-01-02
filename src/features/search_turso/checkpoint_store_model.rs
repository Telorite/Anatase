//! Synthetic process-crash model only, no owner DB, real checkpoint, route,
//! provider, production startup, or production admission change. The
//! deterministic token below is not an import receipt or observed owner.
use super::RevisionToken;
use crate::db::private_owner_lock::StablePrivateOwnerLock;
use crate::features::search_turso::witness_contract::digest;
use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::Write,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

#[path = "checkpoint_witness_contract.rs"]
mod checkpoint_witness_contract;

const CHILD_TEST: &str =
    "features::search_turso::native_revision::checkpoint_store_model::checkpoint_model_child";
const MARKER: &[u8] = b"isolated synthetic checkpoint store model, not an actual owner";
const CRASH_CODE: i32 = 86;

fn token(revision: i64) -> RevisionToken {
    RevisionToken {
        epoch: "a".repeat(32),
        snapshot_id: "b".repeat(64),
        capture_seq: 7,
        source_schema_sha256: "c".repeat(64),
        program_sha256: "d".repeat(64),
        // No real migration receipt. Synthetic shape only.
        projection_receipt_sha256: None,
        schema_cookie: 12,
        mode: "wal".to_owned(),
        revision,
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u8,
    token: RevisionToken,
    token_sha256: String,
}

fn encode(t: &RevisionToken) -> anyhow::Result<Vec<u8>> {
    Ok(serde_json::to_vec(&Envelope {
        version: 1,
        token: t.clone(),
        token_sha256: digest(&serde_json::to_vec(t)?),
    })?)
}

/// The externally known minimum is separate from the file offered to the
/// model. Checksum detects accidental corruption, not coherent malicious
/// rewrites; the latter cannot create independent approval.
fn decode(bytes: &[u8], minimum: &RevisionToken) -> anyhow::Result<RevisionToken> {
    let loaded: Envelope = serde_json::from_slice(bytes)?;
    ensure!(loaded.version == 1, "unsupported checkpoint model version");
    ensure!(
        digest(&serde_json::to_vec(&loaded.token)?) == loaded.token_sha256,
        "checkpoint model checksum mismatch"
    );
    ensure!(
        loaded.token.same_epoch_at_or_after(minimum),
        "checkpoint model epoch or revision mismatch"
    );
    Ok(loaded.token)
}

/// A stable lock file is created only during explicit fixture initialization,
/// never on reopen or publication. The parent directory is owner-private;
/// its lock inode cannot be replaced by cooperating users of this model.
/// No claim against a non-cooperating process, privileged rewrite or NFS.
struct LockedStore {
    root: PathBuf,
    lock: StablePrivateOwnerLock,
}

enum Acquire {
    Busy,
    Owned(LockedStore),
}

fn check_root(root: &Path) -> anyhow::Result<()> {
    let info = fs::symlink_metadata(root)?;
    ensure!(
        root.is_absolute()
            && root.canonicalize()? == root
            && info.file_type().is_dir()
            && info.permissions().mode() & 0o077 == 0
            && root
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("checkpoint-model-")),
        "not a private synthetic checkpoint fixture"
    );
    let marker = root.join("fixture-marker");
    ensure!(
        fs::symlink_metadata(&marker)?.file_type().is_file() && fs::read(&marker)? == MARKER,
        "missing synthetic checkpoint fixture marker"
    );
    Ok(())
}

fn acquire(root: &Path) -> anyhow::Result<Acquire> {
    check_root(root)?;
    match StablePrivateOwnerLock::try_acquire(root)? {
        None => Ok(Acquire::Busy),
        Some(lock) => Ok(Acquire::Owned(LockedStore {
            root: root.to_owned(),
            lock,
        })),
    }
}

fn lock_identity(root: &Path) -> anyhow::Result<(u64, u64)> {
    let info = fs::symlink_metadata(root.join("owner.lock"))?;
    ensure!(
        info.file_type().is_file() && info.nlink() == 1,
        "invalid stable lock inode"
    );
    Ok((info.dev(), info.ino()))
}

fn owned(root: &Path) -> anyhow::Result<LockedStore> {
    match acquire(root)? {
        Acquire::Busy => anyhow::bail!("checkpoint model already owned"),
        Acquire::Owned(store) => Ok(store),
    }
}

impl LockedStore {
    fn current(&self, minimum: &RevisionToken) -> anyhow::Result<RevisionToken> {
        // Holding the lock through every read/compare/publish is mandatory.
        self.lock.revalidate()?;
        let path = self.root.join("checkpoint.json");
        ensure!(
            fs::symlink_metadata(&path)?.file_type().is_file(),
            "invalid checkpoint model file"
        );
        decode(&fs::read(path)?, minimum)
    }

    fn advance(
        &self,
        externally_known: &RevisionToken,
        next: &RevisionToken,
        crash: Option<Boundary>,
    ) -> anyhow::Result<()> {
        let old = self.current(externally_known)?;
        ensure!(
            next.same_epoch_at_or_after(&old),
            "checkpoint model advance rejected"
        );
        if *next == old {
            // No unnecessary rewrite for the identical token.
            ensure!(crash.is_none(), "cannot inject crash into no-op");
            return Ok(());
        }
        self.publish_bytes(&encode(next)?, crash)
    }

    fn publish_bytes(&self, bytes: &[u8], crash: Option<Boundary>) -> anyhow::Result<()> {
        self.lock.revalidate()?;
        interrupt(crash, Boundary::BeforeTemp);
        // Reuse publication's same-parent NamedTempFile + sync/rename/sync.
        // A killed process may leave an uncommitted temp. Recovery never
        // discovers/promotes temp files, even if they contain valid bytes.
        let mut temporary = tempfile::NamedTempFile::new_in(&self.root)?;
        let middle = bytes.len() / 2;
        temporary.write_all(&bytes[..middle])?;
        interrupt(crash, Boundary::PartialWrite);
        temporary.write_all(&bytes[middle..])?;
        interrupt(crash, Boundary::BeforeFileSync);
        temporary.as_file().sync_all()?;
        interrupt(crash, Boundary::BeforeRename);
        temporary.persist(self.root.join("checkpoint.json"))?;
        interrupt(crash, Boundary::BeforeDirectorySync);
        File::open(&self.root)?.sync_all()?;
        interrupt(crash, Boundary::AfterDirectorySync);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Boundary {
    BeforeTemp,
    PartialWrite,
    BeforeFileSync,
    BeforeRename,
    BeforeDirectorySync,
    AfterDirectorySync,
}

impl Boundary {
    const ALL: [Self; 6] = [
        Self::BeforeTemp,
        Self::PartialWrite,
        Self::BeforeFileSync,
        Self::BeforeRename,
        Self::BeforeDirectorySync,
        Self::AfterDirectorySync,
    ];
    fn name(self) -> &'static str {
        match self {
            Self::BeforeTemp => "before-temp",
            Self::PartialWrite => "partial-write",
            Self::BeforeFileSync => "before-file-sync",
            Self::BeforeRename => "before-rename",
            Self::BeforeDirectorySync => "before-directory-sync",
            Self::AfterDirectorySync => "after-directory-sync",
        }
    }
    fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|value| value.name() == name)
    }
    fn renamed(self) -> bool {
        matches!(self, Self::BeforeDirectorySync | Self::AfterDirectorySync)
    }
}

fn interrupt(selected: Option<Boundary>, here: Boundary) {
    if selected == Some(here) {
        // Abrupt process exit, no Rust destructors. The running kernel still
        // has its page cache; this is NOT a physical power-loss simulation.
        std::process::exit(CRASH_CODE);
    }
}

fn fresh() -> anyhow::Result<tempfile::TempDir> {
    fresh_with_bytes(&encode(&token(2))?)
}

fn fresh_with_bytes(bytes: &[u8]) -> anyhow::Result<tempfile::TempDir> {
    let tmp = tempfile::Builder::new()
        .prefix("checkpoint-model-")
        .tempdir()?;
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700))?;
    fs::write(tmp.path().join("fixture-marker"), MARKER)?;
    let lock = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp.path().join("owner.lock"))?;
    lock.sync_all()?;
    // Explicit one-time bootstrap: never called for a missing checkpoint on
    // an existing owner. Same no-clobber/fsync pattern as witness sealing.
    let mut temporary = tempfile::NamedTempFile::new_in(tmp.path())?;
    temporary.write_all(bytes)?;
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(tmp.path().join("checkpoint.json"))?;
    File::open(tmp.path())?.sync_all()?;
    Ok(tmp)
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
impl ChildGuard {
    fn finish(&mut self) -> anyhow::Result<ExitStatus> {
        let until = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(result) = self.0.try_wait()? {
                return Ok(result);
            }
            ensure!(Instant::now() < until, "checkpoint model child timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn wait_held(&mut self, root: &Path) -> anyhow::Result<()> {
        let until = Instant::now() + Duration::from_secs(15);
        while !root.join("held").exists() {
            ensure!(
                self.0.try_wait()?.is_none(),
                "checkpoint model child exited before lock handshake"
            );
            ensure!(
                Instant::now() < until,
                "checkpoint model child handshake timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }
}

fn child(root: &Path, role: &str) -> anyhow::Result<ChildGuard> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .env_clear()
        .env("ANATASE_TEST_CHECKPOINT_MODEL_ROLE", role)
        .env("ANATASE_TEST_CHECKPOINT_MODEL_ROOT", root)
        .args([CHILD_TEST, "--exact", "--ignored", "--test-threads=1"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    Ok(ChildGuard(command.spawn()?))
}

#[test]
#[ignore = "synthetic private child only; invoked by checkpoint model tests"]
fn checkpoint_model_child() -> anyhow::Result<()> {
    let root = PathBuf::from(
        std::env::var_os("ANATASE_TEST_CHECKPOINT_MODEL_ROOT")
            .context("synthetic root required")?,
    );
    let role = std::env::var("ANATASE_TEST_CHECKPOINT_MODEL_ROLE")?;
    check_root(&root)?;
    if role == "must-busy" {
        ensure!(
            matches!(acquire(&root)?, Acquire::Busy),
            "competing process unexpectedly acquired lock"
        );
        return Ok(());
    }
    if role == "hold-then-advance" {
        let store = owned(&root)?;
        fs::write(root.join("held"), b"held")?;
        let until = Instant::now() + Duration::from_secs(15);
        while !root.join("release").exists() {
            ensure!(Instant::now() < until, "checkpoint model release timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
        return store.advance(&token(2), &token(3), None);
    }
    // Separate deliberate corruption cases: only in the private synthetic
    // fixture, never part of normal advance. Exit while still holding the
    // lock so recovery must refuse even after the kernel releases it.
    if matches!(role.as_str(), "corrupt-then-exit" | "remove-then-exit") {
        let store = owned(&root)?;
        let path = root.join("checkpoint.json");
        if role == "corrupt-then-exit" {
            fs::write(&path, b"truncated by synthetic fault")?;
            File::open(&path)?.sync_all()?;
        } else {
            fs::remove_file(&path)?;
        }
        File::open(&root)?.sync_all()?;
        // Ensure the owner lock remains live through the simulated fault.
        store.lock.revalidate()?;
        std::process::exit(CRASH_CODE);
    }
    if let Some(name) = role.strip_prefix("witness-reserve-") {
        let boundary = Boundary::parse(name).context("unknown witness reservation boundary")?;
        let store = owned(&root)?;
        checkpoint_witness_contract::crash_reserve(&store, boundary)?;
        anyhow::bail!("witness reservation crash boundary not reached")
    }
    let boundary = Boundary::parse(&role).context("unknown synthetic child role")?;
    let store = owned(&root)?;
    store.advance(&token(2), &token(3), Some(boundary))?;
    anyhow::bail!("checkpoint model crash boundary not reached")
}

#[test]
fn exact_checkpoint_model_two_process_exclusion_and_progress() -> anyhow::Result<()> {
    let tmp = fresh()?;
    let root = tmp.path();
    let path = root.join("checkpoint.json");
    let before = fs::read(&path)?;
    let inode = lock_identity(root)?;
    let parent = owned(root)?;
    ensure!(
        child(root, "must-busy")?.finish()?.success(),
        "child did not refuse competing parent lock"
    );
    ensure!(
        fs::read(&path)? == before,
        "competing child changed checkpoint"
    );
    drop(parent);
    let mut process = child(root, "hold-then-advance")?;
    process.wait_held(root)?;
    ensure!(
        matches!(acquire(root)?, Acquire::Busy),
        "parent acquired child's lock"
    );
    ensure!(
        fs::read(&path)? == before,
        "checkpoint changed before owner advance"
    );
    fs::write(root.join("release"), b"release")?;
    ensure!(
        process.finish()?.success(),
        "child could not advance checkpoint"
    );
    let parent = owned(root)?;
    ensure!(
        parent.current(&token(3))? == token(3),
        "new process did not observe monotonic advance"
    );
    let advanced = fs::read(&path)?;
    ensure!(
        parent.advance(&token(2), &token(2), None).is_err(),
        "older candidate admitted"
    );
    parent.advance(&token(3), &token(3), None)?;
    ensure!(
        fs::read(&path)? == advanced,
        "no-op or rejected checkpoint changed bytes"
    );
    ensure!(
        lock_identity(root)? == inode,
        "publication replaced stable owner lock"
    );
    Ok(())
}

#[test]
fn exact_checkpoint_model_process_crash_boundaries() -> anyhow::Result<()> {
    for boundary in Boundary::ALL {
        let tmp = fresh()?;
        let root = tmp.path();
        let path = root.join("checkpoint.json");
        let inode = lock_identity(root)?;
        let status = child(root, boundary.name())?.finish()?;
        ensure!(
            status.code() == Some(CRASH_CODE),
            "child did not reach exact crash boundary: {boundary:?}"
        );
        // Kernel released the stable lock after process death. Old state
        // remains before rename; new state is visible after rename. The
        // latter before directory sync is a running-kernel observation only.
        let owner = owned(root)?;
        let visible = if boundary.renamed() {
            token(3)
        } else {
            token(2)
        };
        ensure!(
            owner.current(&token(2))? == visible && fs::read(&path)? == encode(&visible)?,
            "checkpoint model torn/unexpected state at {boundary:?}"
        );
        if !boundary.renamed() {
            ensure!(
                owner.current(&token(3)).is_err(),
                "old state ignored later external minimum"
            );
        }
        owner.advance(&visible, &token(4), None)?;
        ensure!(
            owner.current(&token(4))? == token(4),
            "checkpoint model recovery could not advance"
        );
        ensure!(
            owner.advance(&token(2), &token(3), None).is_err(),
            "recovery regressed checkpoint"
        );
        drop(owner);
        ensure!(
            owned(root)?.current(&token(4))? == token(4),
            "fresh process-model reopen lost checkpoint"
        );
        ensure!(
            lock_identity(root)? == inode,
            "recovery replaced stable owner lock"
        );
    }
    Ok(())
}

#[test]
fn exact_checkpoint_model_missing_corrupt_wrong_epoch_fail_closed() -> anyhow::Result<()> {
    for role in ["corrupt-then-exit", "remove-then-exit"] {
        let tmp = fresh()?;
        let root = tmp.path();
        let inode = lock_identity(root)?;
        let path = root.join("checkpoint.json");
        ensure!(
            child(root, role)?.finish()?.code() == Some(CRASH_CODE),
            "synthetic corruption child did not exit at fault boundary"
        );
        let owner = owned(root)?;
        let before = fs::read(&path).ok();
        ensure!(
            owner.current(&token(2)).is_err() && owner.advance(&token(2), &token(3), None).is_err(),
            "corrupt/missing checkpoint admitted after process exit"
        );
        ensure!(
            fs::read(&path).ok() == before && lock_identity(root)? == inode,
            "corrupt/missing checkpoint repaired after process exit"
        );
    }
    let tmp = fresh()?;
    let root = tmp.path();
    let path = root.join("checkpoint.json");
    let owner = owned(root)?;
    let pristine = fs::read(&path)?;
    let mut wrong = token(3);
    wrong.epoch = "e".repeat(32);
    ensure!(
        owner.advance(&token(2), &wrong, None).is_err(),
        "wrong epoch advance admitted"
    );
    ensure!(
        owner.current(&wrong).is_err(),
        "wrong external epoch admitted"
    );
    ensure!(
        fs::read(&path)? == pristine,
        "epoch refusal modified checkpoint"
    );
    // Complete, checksummed but wrong-epoch checkpoint must still refuse.
    let malformed = [b"truncated".to_vec(), encode(&wrong)?, {
        let mut envelope: Envelope = serde_json::from_slice(&pristine)?;
        envelope.token.revision += 1;
        serde_json::to_vec(&envelope)?
    }];
    for bytes in malformed {
        fs::write(&path, &bytes)?;
        ensure!(
            owner.current(&token(2)).is_err(),
            "malformed checkpoint admitted"
        );
        ensure!(
            owner.advance(&token(2), &token(3), None).is_err(),
            "malformed checkpoint auto-repaired"
        );
        ensure!(
            fs::read(&path)? == bytes,
            "checkpoint corruption modified at refusal"
        );
    }
    fs::remove_file(&path)?;
    ensure!(
        owner.current(&token(2)).is_err() && owner.advance(&token(2), &token(3), None).is_err(),
        "missing checkpoint auto-created"
    );
    ensure!(!path.exists(), "missing checkpoint repaired");
    drop(owner);
    fs::remove_file(root.join("owner.lock"))?;
    ensure!(acquire(root).is_err(), "missing lock auto-created");
    ensure!(!root.join("owner.lock").exists(), "missing lock repaired");
    Ok(())
}
