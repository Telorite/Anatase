//! CLI-only, first-native external control consumption. This module is not
//! included by the library/owner. It cannot observe a PostgreSQL freeze or
//! establish authority: the caller independently retains and approves the
//! exact request digest and observed source/control facts before invoking it.
//! Local cooperating controller/filesystem only; no deployment or owner IO.
use super::witness_contract::{LIMIT, decode_pinned, digest};
use super::witness_control_read::{
    ExpectedReservedControl, ProtectedRoot, check_paths, same_open_file,
    verify_reserved_control_locked,
};
use super::witness_control_record::{Request, RootPin, checked_consumed_record};
use crate::db::private_owner_lock::{PrivateIdentity, StablePrivateOwnerLock};
use anyhow::{Context, Result, ensure};
use std::{
    ffi::OsString,
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};

fn distinct(a: &RootPin, b: &RootPin) -> Result<()> {
    ensure!(
        a.identity != b.identity && !a.path.starts_with(&b.path) && !b.path.starts_with(&a.path),
        "controller roots overlap"
    );
    Ok(())
}

fn read_private(path: &Path) -> Result<Vec<u8>> {
    let identity = PrivateIdentity::regular(path)?;
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    ensure!(
        same_open_file(&meta, &fs::symlink_metadata(path)?)
            && (1..=LIMIT as u64).contains(&meta.len()),
        "invalid controller input file"
    );
    let mut bytes = Vec::new();
    (&mut file)
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 == meta.len()
            && same_open_file(&meta, &file.metadata()?)
            && same_open_file(&meta, &fs::symlink_metadata(path)?)
            && PrivateIdentity::regular(path)? == identity,
        "controller input changed"
    );
    Ok(bytes)
}

fn wall_time() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    )?)
}

fn consume_genesis(
    request_raw: &[u8],
    approved_sha: &str,
    clock: impl Fn() -> Result<i64>,
) -> Result<String> {
    consume_genesis_with_boundary(request_raw, approved_sha, clock, || Ok(()))
}

// The injected boundary is private; only tests supply a non-noop action.
fn consume_genesis_with_boundary(
    request_raw: &[u8],
    approved_sha: &str,
    clock: impl Fn() -> Result<i64>,
    after_rename: impl FnOnce() -> Result<()>,
) -> Result<String> {
    let req: Request = decode_pinned(request_raw, approved_sha)?;
    ensure!(
        req.format == "anatase-consume-genesis-request-v1",
        "invalid controller request"
    );
    // Match existing rollout convention: a distinct pre-provisioned outer
    // stable lock spans validation/publication; no automatic create/recover.
    // The existing production workflow is not changed by this local CLI.
    ensure!(
        PrivateIdentity::directory(&req.rollout.path)? == req.rollout.identity
            && PrivateIdentity::regular(&req.rollout.path.join("owner.lock"))?
                == req.rollout_lock_identity,
        "rollout lock binding mismatch"
    );
    distinct(&req.rollout, &req.control)?;
    for item in &req.protected {
        distinct(&req.rollout, item)?;
    }
    let rollout =
        StablePrivateOwnerLock::try_acquire(&req.rollout.path)?.context("rollout lock busy")?;
    ensure!(
        rollout.root_identity() == req.rollout.identity
            && rollout.lock_identity() == req.rollout_lock_identity,
        "rollout lock changed"
    );
    let state_path = req.control.path.join("checkpoint.json");
    let protected = req.protected.each_ref().map(|p| ProtectedRoot {
        path: &p.path,
        identity: p.identity,
    });
    let expected = ExpectedReservedControl {
        root_identity: req.control.identity,
        state_identity: req.state_identity,
        lock_identity: req.control_lock_identity,
        state_sha256: &req.state_sha256,
        state_bytes: req.state_bytes,
        binding: &req.binding,
        generation: req.generation,
        nonce: &req.nonce,
        intent_sha256: &req.intent_sha256,
        predecessor_sha256: &req.genesis_sha256,
        not_before: req.not_before,
        expires_at: req.expires_at,
    };
    check_paths(&req.control.path, &state_path, &expected, protected, None)?;
    let control =
        StablePrivateOwnerLock::try_acquire(&req.control.path)?.context("control lock busy")?;
    let now = clock()?;
    let (proposal, bytes) = checked_consumed_record(&req, approved_sha, now, now)?;
    verify_reserved_control_locked(
        &control,
        &req.control.path,
        &state_path,
        &expected,
        protected,
        &proposal,
        now,
        None,
    )?;
    ensure!(bytes.len() <= LIMIT, "oversized consumed record");
    let mut temp = tempfile::NamedTempFile::new_in(&req.control.path)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    let temp_id = PrivateIdentity::regular(temp.path())?;
    ensure!(
        same_open_file(
            &temp.as_file().metadata()?,
            &fs::symlink_metadata(temp.path())?
        ),
        "temporary control file identity changed"
    );
    // Recheck the exact predecessor under both retained locks after temp
    // sync, including strict freshness immediately before replacing it.
    rollout.revalidate()?;
    let final_now = clock()?;
    ensure!(final_now >= now, "controller clock moved backwards");
    verify_reserved_control_locked(
        &control,
        &req.control.path,
        &state_path,
        &expected,
        protected,
        &proposal,
        final_now,
        Some(temp.path()),
    )?;
    ensure!(
        read_private(temp.path())? == bytes,
        "temporary control bytes changed"
    );
    let boundary_now = clock()?;
    ensure!(
        boundary_now >= final_now && boundary_now < req.expires_at,
        "controller intent expired before publication"
    );
    // From here, any error is indeterminate: do not retry an uncertain
    // publication without independently reconstructed current control state.
    let after_replace = || -> Result<String> {
        temp.persist(&state_path)?;
        after_rename()?;
        File::open(&req.control.path)?.sync_all()?;
        rollout.revalidate()?;
        control.revalidate()?;
        let expected_after = ExpectedReservedControl {
            state_identity: temp_id,
            ..expected
        };
        check_paths(
            &req.control.path,
            &state_path,
            &expected_after,
            protected,
            None,
        )?;
        ensure!(
            read_private(&state_path)? == bytes,
            "consumed readback mismatch"
        );
        Ok(digest(&bytes))
    };
    after_replace()
        .context("indeterminate consumed publication; independently reconcile before any retry")
}

fn run_inner(args: impl IntoIterator<Item = OsString>) -> Result<String> {
    let mut args = args.into_iter();
    ensure!(
        args.next().as_deref() == Some(std::ffi::OsStr::new("consume-genesis")),
        "invalid command"
    );
    ensure!(
        args.next().as_deref() == Some(std::ffi::OsStr::new("--request")),
        "request required"
    );
    let request = PathBuf::from(args.next().context("request required")?);
    ensure!(
        args.next().as_deref() == Some(std::ffi::OsStr::new("--approved-sha256")),
        "independent pin required"
    );
    let pin = args
        .next()
        .context("independent pin required")?
        .into_string()
        .map_err(|_| anyhow::anyhow!("invalid pin"))?;
    ensure!(args.next().is_none(), "unexpected argument");
    consume_genesis(&read_private(&request)?, &pin, wall_time)
}

pub(crate) fn run(args: impl IntoIterator<Item = OsString>) -> ExitCode {
    match run_inner(args) {
        Ok(sha) => {
            // Metadata only; a successful command is not owner authority.
            println!("consumed_sha256={sha}");
            ExitCode::SUCCESS
        }
        Err(_) => {
            // Do not leak caller-supplied paths or raw evidence. Treat any
            // error conservatively; check independent current state first.
            eprintln!(
                "Control consumption refused or indeterminate; independently reconcile current state before retry."
            );
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::witness_contract::{Binding, GenesisSource, reserve_from_genesis};
    use super::*;
    use std::{cell::Cell, os::unix::fs::OpenOptionsExt};

    fn private_file(path: &Path, bytes: &[u8]) -> Result<()> {
        File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?
            .write_all(bytes)?;
        Ok(())
    }

    struct Fixture {
        _roots: [tempfile::TempDir; 4],
        req: Request,
        initial: Vec<u8>,
    }
    impl Fixture {
        fn new() -> Result<Self> {
            Self::at(100)
        }
        fn at(start: i64) -> Result<Self> {
            let end = start + 20;
            let roots = [
                tempfile::tempdir()?,
                tempfile::tempdir()?,
                tempfile::tempdir()?,
                tempfile::tempdir()?,
            ];
            let pin = |i: usize| -> Result<RootPin> {
                let path = roots[i].path().canonicalize()?;
                Ok(RootPin {
                    identity: PrivateIdentity::directory(&path)?,
                    path,
                })
            };
            let rollout = pin(0)?;
            let control = pin(1)?;
            private_file(&rollout.path.join("owner.lock"), b"")?;
            private_file(&control.path.join("owner.lock"), b"")?;
            let binding = Binding {
                instance: "cursed".into(),
                bot: 1,
                chat: -100,
                candidate: "a".repeat(40),
                image_sha256: "b".repeat(64),
                schema_program_sha256: "c".repeat(64),
                freeze_id: "d".repeat(64),
                profile_metadata_sha256: "e".repeat(64),
                post_floor_pins_sha256: "f".repeat(64),
                lineage_sha256: "1".repeat(64),
                epoch: "2".repeat(32),
            };
            let source = GenesisSource {
                source_database: "tg_ai_bot_cursedchat".into(),
                source_database_oid: 9,
                snapshot_id: "3".repeat(64),
                snapshot_rows_sha256: "4".repeat(64),
                capture_seq: 10,
                wal_lsn: "0/ABC".into(),
                source_catalog_sha256: "5".repeat(64),
                source_journal_sha256: "6".repeat(64),
                sequence_manifest_sha256: "7".repeat(64),
                stop_fence_sha256: "8".repeat(64),
            };
            let nonce = "9".repeat(64);
            let genesis_raw = serde_json::to_string(&serde_json::json!({
                "format":"anatase-pg-frozen-genesis-v1", "generation":0, "native_state":"never_activated",
                "binding":binding, "source":source, "reservation_nonce":nonce,
                "observed_at":start - 5, "not_before":start, "expires_at":end,
            }))?;
            let genesis_sha256 = digest(genesis_raw.as_bytes());
            let intent_raw = serde_json::to_string(&serde_json::json!({
                "version":1,"binding":binding,"predecessor_sha256":genesis_sha256,"nonce":nonce,
                "generation":1,"not_before":start,"expires_at":end,
            }))?;
            let intent_sha256 = digest(intent_raw.as_bytes());
            let proposal = reserve_from_genesis(
                genesis_raw.as_bytes(),
                &genesis_sha256,
                intent_raw.as_bytes(),
                &intent_sha256,
                &binding,
                &source,
                start,
            )?;
            let initial = serde_json::to_vec(&proposal)?;
            let state_path = control.path.join("checkpoint.json");
            private_file(&state_path, &initial)?;
            let req = Request {
                format: "anatase-consume-genesis-request-v1".into(),
                rollout_lock_identity: PrivateIdentity::regular(&rollout.path.join("owner.lock"))?,
                control_lock_identity: PrivateIdentity::regular(&control.path.join("owner.lock"))?,
                state_identity: PrivateIdentity::regular(&state_path)?,
                state_sha256: digest(&initial),
                state_bytes: initial.len() as u64,
                rollout,
                control,
                protected: [pin(2)?, pin(3)?],
                binding,
                source,
                generation: 1,
                nonce,
                genesis_raw,
                genesis_sha256,
                intent_raw,
                intent_sha256,
                not_before: start,
                expires_at: end,
            };
            Ok(Self {
                _roots: roots,
                req,
                initial,
            })
        }
        fn run(&self, clock: impl Fn() -> Result<i64>) -> Result<String> {
            let raw = serde_json::to_vec(&self.req)?;
            consume_genesis(&raw, &digest(&raw), clock)
        }
        fn current(&self) -> Result<Vec<u8>> {
            read_private(&self.req.control.path.join("checkpoint.json"))
        }
    }
    #[test]
    fn exact_single_consumption_no_repeat_or_v1_authority() -> Result<()> {
        let f = Fixture::new()?;
        let sha = f.run(|| Ok(100))?;
        let state = f.current()?;
        assert_eq!(digest(&state), sha);
        let value: serde_json::Value = serde_json::from_slice(&state)?;
        assert_eq!(value["version"], 2);
        assert_eq!(value["phase"], "consumed");
        assert!(value.get("closure_sha256").is_none());
        assert!(decode_pinned::<super::super::witness_contract::State>(&state, &sha).is_err());
        assert!(f.run(|| Ok(101)).is_err());
        assert_eq!(f.current()?, state);
        Ok(())
    }
    #[test]
    fn refusals_leave_reserved_bytes_unchanged() -> Result<()> {
        let mut f = Fixture::new()?;
        assert!(f.run(|| Ok(120)).is_err());
        let tick = Cell::new(0);
        assert!(
            f.run(|| {
                let i = tick.get();
                tick.set(i + 1);
                Ok(if i == 0 { 100 } else { 120 })
            })
            .is_err()
        );
        assert_eq!(f.current()?, f.initial);
        let lock = StablePrivateOwnerLock::try_acquire(&f.req.rollout.path)?.unwrap();
        assert!(f.run(|| Ok(100)).is_err());
        drop(lock);
        let lock = StablePrivateOwnerLock::try_acquire(&f.req.control.path)?.unwrap();
        assert!(f.run(|| Ok(100)).is_err());
        drop(lock);
        let raw = serde_json::to_vec(&f.req)?;
        assert!(consume_genesis(&raw, &"0".repeat(64), || Ok(100)).is_err());
        f.req.source.capture_seq += 1;
        assert!(f.run(|| Ok(100)).is_err());
        assert_eq!(f.current()?, f.initial);
        Ok(())
    }
    #[test]
    fn ambiguous_after_rename_never_reports_success_or_reconsumes() -> Result<()> {
        let f = Fixture::new()?;
        let raw = serde_json::to_vec(&f.req)?;
        let result = consume_genesis_with_boundary(
            &raw,
            &digest(&raw),
            || Ok(100),
            || anyhow::bail!("synthetic postrename error"),
        );
        assert!(result.unwrap_err().to_string().contains("indeterminate"));
        let state = f.current()?;
        let value: serde_json::Value = serde_json::from_slice(&state)?;
        assert_eq!(value["phase"], "consumed");
        assert!(f.run(|| Ok(100)).is_err());
        assert_eq!(f.current()?, state);
        Ok(())
    }

    #[test]
    fn actual_cli_argument_parser_requires_independent_pin() -> Result<()> {
        let f = Fixture::at(wall_time()?)?;
        let dir = tempfile::tempdir()?;
        let request = dir.path().canonicalize()?.join("request.json");
        let raw = serde_json::to_vec(&f.req)?;
        let pin = digest(&raw);
        private_file(&request, &raw)?;
        let args = || {
            vec![
                OsString::from("consume-genesis"),
                OsString::from("--request"),
                request.clone().into_os_string(),
            ]
        };
        assert!(run_inner(args()).is_err());
        assert_eq!(f.current()?, f.initial);
        let mut full = args();
        full.extend([OsString::from("--approved-sha256"), OsString::from(&pin)]);
        let result = run_inner(full.clone())?;
        assert_eq!(result, digest(&f.current()?));
        assert!(run_inner(full).is_err());
        Ok(())
    }
    #[test]
    fn actual_prepare_reader_rechecks_exact_current_consumed_postimage() -> Result<()> {
        use super::super::witness_control_read::verify_consumed_control_locked;
        let f = Fixture::new()?;
        let raw = serde_json::to_vec(&f.req)?;
        let raw_sha = digest(&raw);
        let consumed_sha = f.run(|| Ok(100))?;
        let current = f.current()?;
        let current_identity =
            PrivateIdentity::regular(&f.req.control.path.join("checkpoint.json"))?;
        let expected = ExpectedReservedControl {
            root_identity: f.req.control.identity,
            lock_identity: f.req.control_lock_identity,
            state_identity: current_identity,
            state_sha256: &consumed_sha,
            state_bytes: current.len() as u64,
            binding: &f.req.binding,
            generation: f.req.generation,
            nonce: &f.req.nonce,
            intent_sha256: &f.req.intent_sha256,
            predecessor_sha256: &f.req.genesis_sha256,
            not_before: f.req.not_before,
            expires_at: f.req.expires_at,
        };
        let lock = StablePrivateOwnerLock::try_acquire(&f.req.control.path)?.unwrap();
        let checked = verify_consumed_control_locked(&lock, &raw, &raw_sha, &expected, 101, 100)?;
        assert_eq!(checked.state_sha256(), consumed_sha);
        assert_eq!(checked.proposal().genesis_source(), Some(&f.req.source));
        assert!(
            verify_consumed_control_locked(&lock, &raw, &raw_sha, &expected, 120, 100).is_err()
        );
        assert!(verify_consumed_control_locked(&lock, &raw, &raw_sha, &expected, 101, 99).is_err());
        let stale = ExpectedReservedControl {
            state_identity: f.req.state_identity,
            ..expected
        };
        assert!(verify_consumed_control_locked(&lock, &raw, &raw_sha, &stale, 101, 100).is_err());
        let wrong_sha = "0".repeat(64);
        let wrong = ExpectedReservedControl {
            state_sha256: &wrong_sha,
            ..expected
        };
        assert!(verify_consumed_control_locked(&lock, &raw, &raw_sha, &wrong, 101, 100).is_err());
        assert_eq!(f.current()?, current);
        Ok(())
    }
}
