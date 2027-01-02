//! Private audit-only comparison of a persisted current reservation.
//! No control-store writer, real freeze attestation, consumption, owner
//! capability, or deployment action. The independent control plane must
//! approve the current pin and actual stopped-source observation separately.
#![allow(dead_code)]
use super::witness_contract::{Binding, LIMIT, Phase, ProposedState, State, decode_pinned};
use crate::db::private_owner_lock::{PrivateIdentity, StablePrivateOwnerLock};
use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, File, Metadata},
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::Path,
};

/// These are *expected* independently retained current control metadata,
/// not a parser for an actual deployment receipt or a source of approval.
/// The interval and predecessor are also bound by the exact intent hash;
/// they are not added to the existing serialized v1 State format.
#[derive(Clone, Copy)]
pub(crate) struct ExpectedReservedControl<'a> {
    pub(crate) root_identity: PrivateIdentity,
    pub(crate) state_identity: PrivateIdentity,
    pub(crate) lock_identity: PrivateIdentity,
    pub(crate) state_sha256: &'a str,
    pub(crate) state_bytes: u64,
    pub(crate) binding: &'a Binding,
    pub(crate) generation: u64,
    pub(crate) nonce: &'a str,
    pub(crate) intent_sha256: &'a str,
    pub(crate) predecessor_sha256: &'a str,
    pub(crate) not_before: i64,
    pub(crate) expires_at: i64,
}

/// Caller supplies the two independently pinned local storage roots; the
/// external control root may not alias, contain or reside beneath either.
/// No database or its files are opened here.
#[derive(Clone, Copy)]
pub(crate) struct ProtectedRoot<'a> {
    pub(crate) path: &'a Path,
    pub(crate) identity: PrivateIdentity,
}

/// Point-in-time comparison only. No path, lock handle, DB handle, owner
/// token, serialized approval or capability escapes this check. Identical
/// current re-read is not single consumption; the control plane still must
/// durably arbitrate that separately and revalidate at the actual boundary.
pub(crate) struct ReservedControlMatch {
    state_sha256: String,
    checked_at: i64,
}
impl ReservedControlMatch {
    pub(crate) fn state_sha256(&self) -> &str {
        &self.state_sha256
    }
    pub(crate) fn checked_at(&self) -> i64 {
        self.checked_at
    }
}

fn check_expected(
    proposal: &ProposedState,
    expected: &ExpectedReservedControl<'_>,
    now: i64,
) -> Result<()> {
    ensure!(
        !proposal.is_sealed()
            && proposal.closure_sha256().is_none()
            && proposal.binding() == expected.binding
            && proposal.generation() == expected.generation
            && proposal.nonce() == expected.nonce
            && proposal.intent_sha256() == expected.intent_sha256
            && proposal.predecessor_sha256() == expected.predecessor_sha256
            && proposal.not_before() == expected.not_before
            && proposal.expires_at() == expected.expires_at
            && expected.not_before <= now
            && now < expected.expires_at
            && (1..=LIMIT as u64).contains(&expected.state_bytes),
        "reserved control facts rejected"
    );
    Ok(())
}

pub(super) fn check_paths(
    root: &Path,
    state: &Path,
    expected: &ExpectedReservedControl<'_>,
    protected: [ProtectedRoot<'_>; 2],
    temporary: Option<&Path>,
) -> Result<()> {
    ensure!(
        state == root.join("checkpoint.json")
            && PrivateIdentity::directory(root)? == expected.root_identity
            && PrivateIdentity::regular(state)? == expected.state_identity
            && PrivateIdentity::regular(&root.join("owner.lock"))? == expected.lock_identity
            && expected.root_identity != expected.state_identity
            && expected.root_identity != expected.lock_identity
            && expected.state_identity != expected.lock_identity,
        "reserved control location or identity rejected"
    );
    ensure!(
        protected[0].identity != protected[1].identity
            && !protected[0].path.starts_with(protected[1].path)
            && !protected[1].path.starts_with(protected[0].path),
        "protected storage roots not distinct"
    );
    for item in protected {
        ensure!(
            PrivateIdentity::directory(item.path)? == item.identity
                && !root.starts_with(item.path)
                && !item.path.starts_with(root)
                && item.identity != expected.root_identity
                && item.identity != expected.state_identity
                && item.identity != expected.lock_identity,
            "control/storage root overlap"
        );
    }
    // This narrow control-root contract is exactly current file plus stable
    // lock. Other evidence is retained outside it. Never promote old temp
    // files or accept unexpected sidecars; do not read or remove them.
    if let Some(temp) = temporary {
        ensure!(
            temp.parent() == Some(root) && temp != state && temp != root.join("owner.lock"),
            "invalid control temporary"
        );
        PrivateIdentity::regular(temp)?;
    }
    let mut count = 0;
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        ensure!(
            name == "checkpoint.json"
                || name == "owner.lock"
                || temporary.and_then(Path::file_name) == Some(name.as_os_str()),
            "unexpected control sidecar"
        );
        count += 1;
    }
    ensure!(
        count == 2 + usize::from(temporary.is_some()),
        "incomplete control root"
    );
    Ok(())
}

pub(crate) fn same_open_file(a: &Metadata, b: &Metadata) -> bool {
    a.file_type().is_file()
        && b.file_type().is_file()
        && (a.dev(), a.ino(), a.uid(), a.nlink(), a.mode(), a.len())
            == (b.dev(), b.ino(), b.uid(), b.nlink(), b.mode(), b.len())
}

/// Read the pre-existing explicitly selected private current control file
/// while holding its independently pinned stable lock. All pure proposal
/// and external current facts are separately supplied by the caller. This
/// comparison cannot prove their truth, current source freeze, or consume
/// an intent. It rejects stale state against a newer externally retained
/// pin, but a second identical read is intentionally not an authorization.
pub(crate) fn verify_reserved_control(
    root: &Path,
    state_path: &Path,
    expected: &ExpectedReservedControl<'_>,
    protected: [ProtectedRoot<'_>; 2],
    proposal: &ProposedState,
    now: i64,
) -> Result<ReservedControlMatch> {
    check_expected(proposal, expected, now)?;
    check_paths(root, state_path, expected, protected, None)?;
    let lock = StablePrivateOwnerLock::try_acquire(root)?.context("control lock already held")?;
    verify_reserved_control_locked(
        &lock, root, state_path, expected, protected, proposal, now, None,
    )
}

/// Same comparison while the caller retains the cooperating stable lock.
/// A single explicitly held publication temporary may be present only
/// during the controller CAS. No other sidecar is tolerated.
pub(super) fn verify_reserved_control_locked(
    lock: &StablePrivateOwnerLock,
    root: &Path,
    state_path: &Path,
    expected: &ExpectedReservedControl<'_>,
    protected: [ProtectedRoot<'_>; 2],
    proposal: &ProposedState,
    now: i64,
    temporary: Option<&Path>,
) -> Result<ReservedControlMatch> {
    check_expected(proposal, expected, now)?;
    let bytes = read_control_locked(lock, root, state_path, expected, protected, temporary)?;
    let state: State = decode_pinned(&bytes, expected.state_sha256)?;
    ensure!(
        state.version == 1
            && state.phase == Phase::Reserved
            && state.closure_sha256.is_none()
            && &state.binding == expected.binding
            && state.generation == expected.generation
            && state.nonce == expected.nonce
            && state.intent_sha256 == expected.intent_sha256
            && bytes == serde_json::to_vec(proposal)?,
        "persisted reservation differs from checked proposal"
    );
    Ok(ReservedControlMatch {
        state_sha256: expected.state_sha256.into(),
        checked_at: now,
    })
}

/// Shared exact identity/byte read, retaining the supplied stable lock.
pub(crate) fn read_control_locked(
    lock: &StablePrivateOwnerLock,
    root: &Path,
    state_path: &Path,
    expected: &ExpectedReservedControl<'_>,
    protected: [ProtectedRoot<'_>; 2],
    temporary: Option<&Path>,
) -> Result<Vec<u8>> {
    let check_locked = || -> Result<()> {
        lock.revalidate()?;
        ensure!(
            lock.root_identity() == expected.root_identity
                && lock.lock_identity() == expected.lock_identity,
            "reserved control lock binding rejected"
        );
        check_paths(root, state_path, expected, protected, temporary)
    };
    check_locked()?;
    let mut file = File::open(state_path)?;
    let opened = file.metadata()?;
    ensure!(
        same_open_file(&opened, &fs::symlink_metadata(state_path)?)
            && opened.len() == expected.state_bytes,
        "control file changed at open"
    );
    let mut bytes = Vec::new();
    (&mut file)
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(
        same_open_file(&opened, &file.metadata()?)
            && same_open_file(&opened, &fs::symlink_metadata(state_path)?)
            && u64::try_from(bytes.len())? == expected.state_bytes,
        "control file identity or length changed"
    );
    check_locked()?;
    // Repeat the bounded byte read through the same FD while still holding
    // the cooperating lock. A size/identity match alone would not detect a
    // same-size rewrite. This does not claim defense against a noncooperating
    // same-UID/privileged writer after the final observation.
    file.seek(SeekFrom::Start(0))?;
    let mut again = Vec::new();
    (&mut file)
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut again)?;
    ensure!(
        again == bytes
            && same_open_file(&opened, &file.metadata()?)
            && same_open_file(&opened, &fs::symlink_metadata(state_path)?),
        "control file changed during comparison"
    );
    check_locked()?;
    Ok(bytes)
}

/// Point-in-time matched consumed metadata, never an owner capability.
/// The caller retains the control lock and must revalidate before commit.
pub(crate) struct ConsumedControlMatch {
    proposal: ProposedState,
    state_sha256: String,
}
impl ConsumedControlMatch {
    pub(crate) fn proposal(&self) -> &ProposedState {
        &self.proposal
    }
    pub(crate) fn state_sha256(&self) -> &str {
        &self.state_sha256
    }
}

/// Match the exact independently pinned v2 postimage against the original
/// approved reservation request. No owner, authority or publication.
pub(crate) fn verify_consumed_control_locked(
    lock: &StablePrivateOwnerLock,
    request_raw: &[u8],
    request_sha256: &str,
    expected: &ExpectedReservedControl<'_>,
    now: i64,
    consumed_at: i64,
) -> Result<ConsumedControlMatch> {
    verify_consumed_control_locked_with_temp(
        lock,
        request_raw,
        request_sha256,
        expected,
        now,
        consumed_at,
        None,
    )
}

/// The exact same v2 comparison, only the separately held CAS temporary is
/// permitted during a controller replacement. Old callers still pass None.
pub(crate) fn verify_consumed_control_locked_with_temp(
    lock: &StablePrivateOwnerLock,
    request_raw: &[u8],
    request_sha256: &str,
    expected: &ExpectedReservedControl<'_>,
    now: i64,
    consumed_at: i64,
    temporary: Option<&Path>,
) -> Result<ConsumedControlMatch> {
    use super::witness_contract::digest;
    use super::witness_control_record::{Request, checked_consumed_record};
    let req: Request = decode_pinned(request_raw, request_sha256)?;
    let (proposal, canonical) = checked_consumed_record(&req, request_sha256, now, consumed_at)?;
    ensure!(
        expected.root_identity == req.control.identity
            && expected.lock_identity == req.control_lock_identity
            && expected.state_identity != req.state_identity
            && expected.binding == &req.binding
            && expected.generation == req.generation
            && expected.nonce == req.nonce
            && expected.intent_sha256 == req.intent_sha256
            && expected.predecessor_sha256 == req.genesis_sha256
            && expected.not_before == req.not_before
            && expected.expires_at == req.expires_at
            && expected.state_bytes == canonical.len() as u64
            && expected.state_sha256 == digest(&canonical),
        "independently expected consumed control mismatch"
    );
    let protected = req.protected.each_ref().map(|p| ProtectedRoot {
        path: &p.path,
        identity: p.identity,
    });
    let bytes = read_control_locked(
        lock,
        &req.control.path,
        &req.control.path.join("checkpoint.json"),
        expected,
        protected,
        temporary,
    )?;
    ensure!(bytes == canonical, "persisted consumed control mismatch");
    Ok(ConsumedControlMatch {
        proposal,
        state_sha256: expected.state_sha256.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::search_turso::witness_contract::{digest, test_genesis_reserved_proposal};
    use std::{io::Write, os::unix::fs::OpenOptionsExt, path::PathBuf};

    struct Fixture {
        root: tempfile::TempDir,
        original: tempfile::TempDir,
        staging: tempfile::TempDir,
        path: PathBuf,
        proposal: ProposedState,
        raw: Vec<u8>,
        sha: String,
        root_identity: PrivateIdentity,
        state_identity: PrivateIdentity,
        lock_identity: PrivateIdentity,
        original_identity: PrivateIdentity,
        staging_identity: PrivateIdentity,
    }
    impl Fixture {
        fn new() -> Result<Self> {
            let root = tempfile::tempdir()?;
            let original = tempfile::tempdir()?;
            let staging = tempfile::tempdir()?;
            let proposal = test_genesis_reserved_proposal()?;
            let raw = serde_json::to_vec(&proposal)?;
            let sha = digest(&raw);
            let path = root.path().join("checkpoint.json");
            let lock = root.path().join("owner.lock");
            File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&lock)?
                .sync_all()?;
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)?;
            file.write_all(&raw)?;
            file.sync_all()?;
            drop(file);
            Ok(Self {
                root_identity: PrivateIdentity::directory(root.path())?,
                state_identity: PrivateIdentity::regular(&path)?,
                lock_identity: PrivateIdentity::regular(&lock)?,
                original_identity: PrivateIdentity::directory(original.path())?,
                staging_identity: PrivateIdentity::directory(staging.path())?,
                root,
                original,
                staging,
                path,
                proposal,
                raw,
                sha,
            })
        }
        fn expected(&self) -> ExpectedReservedControl<'_> {
            // Synthetic outside observer pins fixture bytes and proposal
            // facts; actual control approval is not constructed in this test.
            ExpectedReservedControl {
                root_identity: self.root_identity,
                state_identity: self.state_identity,
                lock_identity: self.lock_identity,
                state_sha256: &self.sha,
                state_bytes: self.raw.len() as u64,
                binding: self.proposal.binding(),
                generation: self.proposal.generation(),
                nonce: self.proposal.nonce(),
                intent_sha256: self.proposal.intent_sha256(),
                predecessor_sha256: self.proposal.predecessor_sha256(),
                not_before: self.proposal.not_before(),
                expires_at: self.proposal.expires_at(),
            }
        }
        fn protected(&self) -> [ProtectedRoot<'_>; 2] {
            [
                ProtectedRoot {
                    path: self.original.path(),
                    identity: self.original_identity,
                },
                ProtectedRoot {
                    path: self.staging.path(),
                    identity: self.staging_identity,
                },
            ]
        }
        fn verify(
            &self,
            expected: &ExpectedReservedControl<'_>,
            now: i64,
        ) -> Result<ReservedControlMatch> {
            verify_reserved_control(
                self.root.path(),
                &self.path,
                expected,
                self.protected(),
                &self.proposal,
                now,
            )
        }
    }

    #[test]
    fn reserved_control_exact_current_comparison_not_consumption() -> Result<()> {
        let f = Fixture::new()?;
        let expected = f.expected();
        for now in [100, 119] {
            let matched = f.verify(&expected, now)?;
            assert_eq!(matched.state_sha256(), f.sha);
            assert_eq!(matched.checked_at(), now);
        }
        // Both point-in-time reads are valid. No consumption or alteration
        // of the current file, lock, owner or any local DB is performed.
        assert_eq!(fs::read(&f.path)?, f.raw);
        assert_eq!(
            PrivateIdentity::regular(&f.root.path().join("owner.lock"))?,
            f.lock_identity
        );
        for now in [99, 120, 121] {
            assert!(f.verify(&expected, now).is_err());
        }
        let changed_binding = Binding {
            freeze_id: "0".repeat(64),
            ..expected.binding.clone()
        };
        for changed in [
            ExpectedReservedControl {
                generation: 2,
                ..expected
            },
            ExpectedReservedControl {
                binding: &changed_binding,
                ..expected
            },
            ExpectedReservedControl {
                nonce: "other",
                ..expected
            },
            ExpectedReservedControl {
                intent_sha256: "other",
                ..expected
            },
            ExpectedReservedControl {
                predecessor_sha256: "other",
                ..expected
            },
            ExpectedReservedControl {
                expires_at: 121,
                ..expected
            },
            ExpectedReservedControl {
                not_before: 99,
                ..expected
            },
            ExpectedReservedControl {
                state_sha256: &"0".repeat(64),
                ..expected
            },
        ] {
            assert!(f.verify(&changed, 100).is_err());
        }
        assert_eq!(fs::read(&f.path)?, f.raw);
        Ok(())
    }

    #[test]
    fn reserved_control_refuses_busy_overlap_sidecar_stale_or_missing_file() -> Result<()> {
        let f = Fixture::new()?;
        let expected = f.expected();
        let held = StablePrivateOwnerLock::try_acquire(f.root.path())?.unwrap();
        assert!(f.verify(&expected, 100).is_err());
        drop(held);
        let overlap = [
            ProtectedRoot {
                path: f.root.path(),
                identity: f.root_identity,
            },
            f.protected()[1],
        ];
        assert!(
            verify_reserved_control(f.root.path(), &f.path, &expected, overlap, &f.proposal, 100)
                .is_err()
        );
        let sidecar = f.root.path().join("checkpoint.json-wal");
        fs::write(&sidecar, b"synthetic unexpected file")?;
        assert!(f.verify(&expected, 100).is_err());
        assert_eq!(fs::read(&sidecar)?, b"synthetic unexpected file");
        fs::remove_file(sidecar)?;
        // Preserve length and inode while changing bytes. Independent old
        // approved digest refuses; a candidate-generated digest also cannot
        // pass the already checked pure proposal content comparison.
        let mut changed = f.raw.clone();
        let nonce = f.proposal.nonce().as_bytes();
        let at = changed
            .windows(nonce.len())
            .position(|v| v == nonce)
            .unwrap();
        changed[at] = b'0';
        fs::write(&f.path, &changed)?;
        assert!(f.verify(&expected, 100).is_err());
        let changed_sha = digest(&changed);
        assert!(
            f.verify(
                &ExpectedReservedControl {
                    state_sha256: &changed_sha,
                    ..expected
                },
                100
            )
            .is_err()
        );
        assert_eq!(fs::read(&f.path)?, changed);
        // A separate replacement inode is allocated while the old inode
        // still exists, then receives the original bytes. Exact bytes do
        // not authorize a different file identity.
        let replacement_path = f.root.path().join("replacement");
        let mut replacement = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&replacement_path)?;
        replacement.write_all(&f.raw)?;
        replacement.sync_all()?;
        fs::rename(&replacement_path, &f.path)?;
        assert_ne!(PrivateIdentity::regular(&f.path)?, f.state_identity);
        assert!(f.verify(&expected, 100).is_err());
        assert_eq!(fs::read(&f.path)?, f.raw);
        fs::remove_file(&f.path)?;
        assert!(f.verify(&expected, 100).is_err());
        assert!(!f.path.exists());
        Ok(())
    }
}
