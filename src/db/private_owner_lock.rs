//! Stable pre-provisioned owner lock for cooperating local processes. Neither
//! lock acquisition nor this filesystem identity is a database admission proof.
//! Owner-private directories are an external prerequisite; no claim against
//! non-cooperating same-UID/privileged processes or remote filesystems.
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    fs::{self, File, Metadata, OpenOptions, TryLockError},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
pub(crate) struct PrivateIdentity {
    dev: u64,
    ino: u64,
    uid: u32,
}
impl PrivateIdentity {
    fn from_metadata(m: &Metadata) -> Self {
        Self {
            dev: m.dev(),
            ino: m.ino(),
            uid: m.uid(),
        }
    }
    /// Bind an already independently checked inode without serializing raw
    /// device/inode/UID data in the runtime checkpoint wire record.
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn checkpoint_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(b"anatase-control-inode-v1");
        h.update(self.dev.to_le_bytes());
        h.update(self.ino.to_le_bytes());
        h.update(self.uid.to_le_bytes());
        h.finalize().into()
    }
    pub(crate) fn directory(path: &Path) -> Result<Self> {
        let m = fs::symlink_metadata(path)?;
        ensure!(
            path.is_absolute()
                && path.canonicalize()? == path
                && m.file_type().is_dir()
                && m.mode() & 0o077 == 0,
            "not a canonical owner-private directory"
        );
        Ok(Self::from_metadata(&m))
    }
    pub(crate) fn regular(path: &Path) -> Result<Self> {
        let parent = Self::directory(path.parent().context("missing private file parent")?)?;
        let m = fs::symlink_metadata(path)?;
        ensure!(
            path.is_absolute()
                && path.canonicalize()? == path
                && m.file_type().is_file()
                && m.nlink() == 1
                && m.mode() & 0o077 == 0
                && m.uid() == parent.uid,
            "not a canonical unaliased owner-private file"
        );
        Ok(Self::from_metadata(&m))
    }
}

/// The lock inode is never created, repaired, replaced or truncated by the
/// reservation. Hold this non-cloneable value for the entire local operation.
#[allow(dead_code)]
pub(crate) struct StablePrivateOwnerLock {
    root: PathBuf,
    root_identity: PrivateIdentity,
    lock_identity: PrivateIdentity,
    file: File,
}
impl StablePrivateOwnerLock {
    pub(crate) fn try_acquire(root: &Path) -> Result<Option<Self>> {
        let root_identity = PrivateIdentity::directory(root)?;
        let path = root.join("owner.lock");
        let lock_identity = PrivateIdentity::regular(&path)?;
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let opened = file.metadata()?;
        ensure!(
            opened.file_type().is_file()
                && opened.nlink() == 1
                && opened.mode() & 0o077 == 0
                && PrivateIdentity::from_metadata(&opened) == lock_identity,
            "stable private owner lock inode changed while opening"
        );
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let lock = Self {
            root: root.to_owned(),
            root_identity,
            lock_identity,
            file,
        };
        lock.revalidate()?;
        Ok(Some(lock))
    }
    pub(crate) fn revalidate(&self) -> Result<()> {
        let opened = self.file.metadata()?;
        ensure!(
            PrivateIdentity::directory(&self.root)? == self.root_identity
                && PrivateIdentity::regular(&self.root.join("owner.lock"))? == self.lock_identity
                && opened.file_type().is_file()
                && opened.nlink() == 1
                && opened.mode() & 0o077 == 0
                && PrivateIdentity::from_metadata(&opened) == self.lock_identity,
            "stable private owner lock inode changed"
        );
        Ok(())
    }
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn root_identity(&self) -> PrivateIdentity {
        self.root_identity
    }
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn lock_identity(&self) -> PrivateIdentity {
        self.lock_identity
    }
}
