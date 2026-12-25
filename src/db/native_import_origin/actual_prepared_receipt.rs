//! Non-authorizing output for one closed, prepared-not-admitted staging
//! transaction. Never a control-state seal, cursor/index closure or owner.
use super::*;
use crate::features::search_turso::{
    witness_contract::{Binding, GenesisSource},
    witness_control_record::RootPin,
};
use anatase_turso_migration::turso::post_floor::FilePin;
use serde::{Deserialize, Serialize};
use std::io::Write;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClosedFiles {
    pub(super) main: FilePin,
    // Explicit null means absent. A present empty WAL has bytes=0 and its
    // real SHA256; absence is never synthesized by deleting a sidecar.
    pub(super) wal: Option<FilePin>,
}

fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    a.file_type().is_file()
        && b.file_type().is_file()
        && (
            a.dev(),
            a.ino(),
            a.uid(),
            a.mode(),
            a.nlink(),
            a.len(),
            a.mtime(),
            a.mtime_nsec(),
            a.ctime(),
            a.ctime_nsec(),
        ) == (
            b.dev(),
            b.ino(),
            b.uid(),
            b.mode(),
            b.nlink(),
            b.len(),
            b.mtime(),
            b.mtime_nsec(),
            b.ctime(),
            b.ctime_nsec(),
        )
}

fn file_pin(path: &Path) -> Result<FilePin> {
    let identity = PrivateIdentity::regular(path)?;
    let mut file = fs::File::open(path)?;
    let opened = file.metadata()?;
    ensure!(
        same_file(&opened, &fs::symlink_metadata(path)?),
        "prepared physical file changed at open"
    );
    let mut hash = Sha256::new();
    let mut count = 0u64;
    let mut buffer = vec![0u8; 128 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        count = count
            .checked_add(n as u64)
            .context("prepared physical size overflow")?;
        ensure!(
            count <= opened.len(),
            "prepared physical file grew while hashing"
        );
        hash.update(&buffer[..n]);
    }
    ensure!(
        count == opened.len()
            && same_file(&opened, &file.metadata()?)
            && same_file(&opened, &fs::symlink_metadata(path)?)
            && PrivateIdentity::regular(path)? == identity,
        "prepared physical file changed while hashing"
    );
    Ok(FilePin {
        sha256: hash.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        bytes: count,
    })
}

/// Exact closed file set; the existing target identity helper rejects shm
/// and rollback journals. Never checkpoint, truncate, remove or create WAL.
pub(super) fn pin_closed(path: &Path) -> Result<(TargetIdentity, ClosedFiles)> {
    let identity = TargetIdentity::inspect(path)?;
    let main = file_pin(path)?;
    ensure!(main.bytes > 0, "empty prepared main file");
    let wal = if identity.wal.is_some() {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push("-wal");
        Some(file_pin(&PathBuf::from(sidecar))?)
    } else {
        None
    };
    ensure!(
        TargetIdentity::inspect(path)? == identity,
        "prepared sidecar identity changed"
    );
    Ok((identity, ClosedFiles { main, wal }))
}

pub(super) struct ReceiptDestination {
    path: PathBuf,
    parent_identity: PrivateIdentity,
    name: &'static str,
}
impl ReceiptDestination {
    pub(super) fn new(
        path: &Path,
        parent_identity: PrivateIdentity,
        roots: [&RootPin; 4],
    ) -> Result<Self> {
        Self::new_named(path, parent_identity, &roots, "prepared.json")
    }

    pub(super) fn new_named(
        path: &Path,
        parent_identity: PrivateIdentity,
        roots: &[&RootPin],
        name: &'static str,
    ) -> Result<Self> {
        let parent = path.parent().context("missing receipt parent")?;
        ensure!(
            path.file_name().and_then(|n| n.to_str()) == Some(name)
                && PrivateIdentity::directory(parent)? == parent_identity,
            "prepared receipt location or identity rejected"
        );
        for root in roots {
            ensure!(
                parent_identity != root.identity
                    && !parent.starts_with(&root.path)
                    && !root.path.starts_with(parent),
                "prepared receipt root overlaps controller or storage"
            );
        }
        let dest = Self {
            path: path.to_owned(),
            parent_identity,
            name,
        };
        dest.require_empty()?;
        Ok(dest)
    }

    fn parent(&self) -> Result<&Path> {
        let parent = self
            .path
            .parent()
            .context("missing prepared receipt parent")?;
        ensure!(
            PrivateIdentity::directory(parent)? == self.parent_identity,
            "prepared receipt parent changed"
        );
        Ok(parent)
    }

    pub(super) fn require_empty(&self) -> Result<()> {
        ensure!(
            fs::read_dir(self.parent()?)?.next().is_none(),
            "prepared receipt output directory not empty"
        );
        Ok(())
    }

    /// Re-read the exact already published private record. The caller must
    /// retain the independently observed inode and exact in-memory bytes.
    pub(super) fn require_published_exact(&self, bytes: &[u8]) -> Result<PrivateIdentity> {
        let parent = self.parent()?;
        let mut entries = fs::read_dir(parent)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|entry| entry.file_name() == self.name)
                && entries.next().is_none(),
            "published private receipt membership changed"
        );
        let before = PrivateIdentity::regular(&self.path)?;
        ensure!(
            super::read_private_bounded(&self.path, 16_384)? == bytes
                && PrivateIdentity::regular(&self.path)? == before
                && self.parent()? == parent,
            "published private receipt changed"
        );
        let mut entries = fs::read_dir(self.parent()?)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|entry| entry.file_name() == self.name)
                && entries.next().is_none(),
            "published private receipt membership changed"
        );
        Ok(before)
    }

    /// The output path is distinct from the current control root. This is
    /// merely a local durable record; no write to checkpoint.json or owner.
    pub(super) fn publish(&self, bytes: &[u8]) -> Result<String> {
        self.publish_with_boundary(bytes, || Ok(()))
    }

    fn publish_with_boundary(
        &self,
        bytes: &[u8],
        after_rename: impl FnOnce() -> Result<()>,
    ) -> Result<String> {
        ensure!(
            !bytes.is_empty() && bytes.len() <= 16_384,
            "invalid prepared receipt size"
        );
        self.require_empty()?;
        let parent = self.parent()?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(bytes)?;
        tmp.as_file().sync_all()?;
        let temporary_identity = PrivateIdentity::regular(tmp.path())?;
        let name = tmp
            .path()
            .file_name()
            .context("missing prepared temporary name")?;
        let mut entries = fs::read_dir(self.parent()?)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|entry| entry.file_name() == name)
                && entries.next().is_none(),
            "prepared output directory changed"
        );
        // No overwrite, including on an uncertain prior publication.
        let _file = tmp.persist_noclobber(&self.path)?;
        after_rename()?;
        fs::File::open(self.parent()?)?.sync_all()?;
        ensure!(
            PrivateIdentity::regular(&self.path)? == temporary_identity
                && super::read_private_bounded(&self.path, 16_384)? == bytes,
            "prepared receipt postimage mismatch"
        );
        let mut entries = fs::read_dir(self.parent()?)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|entry| entry.file_name() == self.name)
                && entries.next().is_none(),
            "prepared output directory changed after publication"
        );
        Ok(sha(bytes))
    }
}

/// A distinct local Prepared record, intentionally not witness Closure:
/// no actual cursor/index closure has been observed and no seal is created.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedReceipt {
    pub(super) format: String,
    pub(super) phase: String,
    pub(super) prepare_request_sha256: String,
    pub(super) consumed_control_sha256: String,
    pub(super) consumed_request_sha256: String,
    pub(super) binding: Binding,
    pub(super) source: GenesisSource,
    pub(super) generation: u64,
    pub(super) nonce: String,
    pub(super) intent_sha256: String,
    pub(super) predecessor_sha256: String,
    pub(super) source_binding_sha256: String,
    pub(super) original_pins_sha256: String,
    pub(super) original: ClosedFiles,
    pub(super) staging: ClosedFiles,
    pub(super) logical_state_sha256: String,
    pub(super) logical: super::super::super::actual_initial_fragments::PreparedLogicalFacts,
    pub(super) cursor_status: String,
    pub(super) cursor_sha256: Option<String>,
    pub(super) index_status: String,
    pub(super) index_generation_sha256: Option<String>,
    pub(super) owner_admitted: bool,
    pub(super) checked_at: i64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::OpenOptionsExt;
    fn private_file(path: &Path, bytes: &[u8]) -> Result<()> {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?
            .write_all(bytes)?;
        Ok(())
    }
    #[test]
    fn closed_pin_distinguishes_absent_and_empty_wal_and_refuses_shm() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let main = dir.path().canonicalize()?.join("stage.db");
        private_file(&main, b"synthetic bytes")?;
        let (_, absent) = pin_closed(&main)?;
        assert!(absent.wal.is_none());
        let wal = main.with_extension("db-wal");
        private_file(&wal, b"")?;
        let (_, present) = pin_closed(&main)?;
        assert_eq!(present.wal.as_ref().unwrap().bytes, 0);
        assert_ne!(absent, present);
        private_file(&main.with_extension("db-shm"), b"synthetic sidecar")?;
        assert!(pin_closed(&main).is_err());
        Ok(())
    }
    #[test]
    fn receipt_no_clobber_and_distinct_parent() -> Result<()> {
        let dirs = [
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        ];
        let roots = dirs[..4]
            .iter()
            .map(|d| {
                let path = d.path().canonicalize()?;
                Ok(RootPin {
                    identity: PrivateIdentity::directory(&path)?,
                    path,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let parent = dirs[4].path().canonicalize()?;
        let path = parent.join("prepared.json");
        let roots = [&roots[0], &roots[1], &roots[2], &roots[3]];
        assert!(
            ReceiptDestination::new(
                &roots[0].path.join("prepared.json"),
                roots[0].identity,
                roots
            )
            .is_err()
        );
        let dest = ReceiptDestination::new(&path, PrivateIdentity::directory(&parent)?, roots)?;
        let bytes = b"synthetic prepared receipt only";
        assert_eq!(dest.publish(bytes)?, sha(bytes));
        assert!(dest.publish(b"wrong").is_err());
        assert_eq!(fs::read(path)?, bytes);
        Ok(())
    }
    #[test]
    fn separate_index_receipt_no_clobber() -> Result<()> {
        let d = tempfile::tempdir()?;
        let parent = d.path().canonicalize()?;
        let identity = PrivateIdentity::directory(&parent)?;
        let dest =
            ReceiptDestination::new_named(&parent.join("index.json"), identity, &[], "index.json")?;
        assert!(
            ReceiptDestination::new_named(
                &parent.join("prepared.json"),
                identity,
                &[],
                "index.json"
            )
            .is_err()
        );
        let bytes = b"synthetic offline index receipt";
        assert_eq!(dest.publish(bytes)?, sha(bytes));
        assert!(dest.publish(b"conflict").is_err());
        assert_eq!(fs::read(parent.join("index.json"))?, bytes);
        Ok(())
    }

    #[test]
    fn postrename_failure_is_not_reported_as_success_or_overwritten() -> Result<()> {
        let dirs = [
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        ];
        let roots = dirs[..4]
            .iter()
            .map(|d| {
                let path = d.path().canonicalize()?;
                Ok(RootPin {
                    identity: PrivateIdentity::directory(&path)?,
                    path,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let parent = dirs[4].path().canonicalize()?;
        let path = parent.join("prepared.json");
        let roots = [&roots[0], &roots[1], &roots[2], &roots[3]];
        let dest = ReceiptDestination::new(&path, PrivateIdentity::directory(&parent)?, roots)?;
        let bytes = b"synthetic possibly committed prepared receipt";
        assert!(
            dest.publish_with_boundary(bytes, || anyhow::bail!("synthetic postrename error"))
                .is_err()
        );
        assert_eq!(fs::read(&path)?, bytes);
        assert!(dest.publish(b"wrong").is_err());
        assert_eq!(fs::read(path)?, bytes);
        Ok(())
    }
}
