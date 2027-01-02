//! A reservation holds one cooperating local process lock across a single
//! existing read-only origin audit. It does NOT open a writable owner, install
//! an epoch, authorize a checkpoint, or enable any service.
use super::*;
use crate::db::private_owner_lock::{PrivateIdentity, StablePrivateOwnerLock};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

const LINEAGE_FORMAT: &str = "anatase-private-staging-lineage-v1";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
struct TargetIdentity {
    root: PrivateIdentity,
    main: PrivateIdentity,
    wal: Option<PrivateIdentity>,
}
impl TargetIdentity {
    fn inspect(target: &Path) -> Result<Self> {
        let root =
            PrivateIdentity::directory(target.parent().context("missing target directory")?)?;
        let main = PrivateIdentity::regular(target)?;
        let sidecar = |suffix: &str| {
            let mut value = target.as_os_str().to_os_string();
            value.push(suffix);
            PathBuf::from(value)
        };
        let exists = |path: &Path| -> Result<bool> {
            match fs::symlink_metadata(path) {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error.into()),
            }
        };
        ensure!(
            !exists(&sidecar("-shm"))? && !exists(&sidecar("-journal"))?,
            "staging lineage target is not quiescent"
        );
        let wal_path = sidecar("-wal");
        let wal = exists(&wal_path)?
            .then(|| PrivateIdentity::regular(&wal_path))
            .transpose()?;
        ensure!(wal != Some(main), "aliased target WAL");
        Ok(Self { root, main, wal })
    }
}

/// The independently approved bounded report contains identities, not paths or
/// secrets. Explicit paths are provided separately by the trusted caller.
#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
struct Lineage {
    format: String,
    metadata_sha256: String,
    post_floor_pins_sha256: String,
    snapshot_id: String,
    capture_seq: i64,
    instance_id: String,
    bot_id: i64,
    scope_chat_id: i64,
    original: TargetIdentity,
    staging: TargetIdentity,
    staging_owner_lock: PrivateIdentity,
}

struct Binding<'a> {
    metadata_sha256: &'a str,
    post_floor_pins_sha256: &'a str,
    snapshot_id: &'a str,
    capture_seq: i64,
    instance_id: &'a str,
    bot_id: i64,
    scope_chat_id: i64,
}
impl Binding<'_> {
    fn from_metadata(metadata: &ApprovedMetadata) -> Binding<'_> {
        let m = &metadata.value;
        Binding {
            metadata_sha256: &metadata.approved_sha256,
            post_floor_pins_sha256: &m.approved_post_floor_pins_sha256,
            snapshot_id: &m.snapshot_id,
            capture_seq: m.capture_seq,
            instance_id: &m.instance_id,
            bot_id: m.bot_id,
            scope_chat_id: m.scope_chat_id,
        }
    }
}

/// Retain the exact already-approved lineage digest alongside its private
/// identity facts. No external preintent, epoch or writer authority here.
pub(super) struct VerifiedLineage {
    value: Lineage,
    approved_sha256: String,
}
impl VerifiedLineage {
    pub(super) fn approved_sha256(&self) -> &str {
        &self.approved_sha256
    }
    pub(super) fn require_metadata(&self, metadata: &ApprovedMetadata) -> Result<()> {
        ensure!(
            self.value
                .matches_binding(&Binding::from_metadata(metadata)),
            "verified lineage metadata binding mismatch"
        );
        Ok(())
    }
}
impl Lineage {
    fn matches_binding(&self, binding: &Binding<'_>) -> bool {
        self.metadata_sha256 == binding.metadata_sha256
            && self.post_floor_pins_sha256 == binding.post_floor_pins_sha256
            && self.snapshot_id == binding.snapshot_id
            && self.capture_seq == binding.capture_seq
            && self.instance_id == binding.instance_id
            && self.bot_id == binding.bot_id
            && self.scope_chat_id == binding.scope_chat_id
    }
}

fn verify_lineage(
    raw: &[u8],
    approved_sha: &str,
    binding: &Binding<'_>,
) -> Result<VerifiedLineage> {
    ensure!(
        !raw.is_empty()
            && raw.len() <= 16_384
            && valid_sha(approved_sha)
            && sha(raw) == approved_sha,
        "independent staging lineage pin mismatch"
    );
    let lineage: Lineage = serde_json::from_slice(raw)
        .map_err(|_| anyhow::anyhow!("invalid private staging lineage"))?;
    ensure!(
        lineage.format == LINEAGE_FORMAT
            && valid_sha(&lineage.metadata_sha256)
            && valid_sha(&lineage.post_floor_pins_sha256)
            && valid_sha(&lineage.snapshot_id)
            && lineage.capture_seq >= 0
            && lineage.bot_id > 0
            && lineage.scope_chat_id < 0
            && !lineage.instance_id.is_empty()
            && lineage.matches_binding(binding),
        "private staging lineage scope or provenance mismatch"
    );
    ensure!(
        lineage.original.root != lineage.staging.root
            && lineage.original.wal.is_some() == lineage.staging.wal.is_some(),
        "original and staging lineage must name distinct copies"
    );
    let mut identities = BTreeSet::new();
    for id in [
        Some(lineage.original.root),
        Some(lineage.original.main),
        lineage.original.wal,
        Some(lineage.staging.root),
        Some(lineage.staging.main),
        lineage.staging.wal,
        Some(lineage.staging_owner_lock),
    ]
    .into_iter()
    .flatten()
    {
        ensure!(identities.insert(id), "aliased staging lineage identity");
    }
    Ok(VerifiedLineage {
        value: lineage,
        approved_sha256: approved_sha.to_owned(),
    })
}

/// Private pin/identity reservation only; never sufficient to make a source
/// compatible or to publish an external checkpoint. The original path is
/// hashed only by the sealed verifier's existing byte-pin method.
struct StagingReservation {
    lineage: VerifiedLineage,
    original_target: PathBuf,
    staging_target: PathBuf,
    lock: StablePrivateOwnerLock,
}
impl StagingReservation {
    fn acquire(
        lineage: VerifiedLineage,
        original_target: &Path,
        staging_target: &Path,
    ) -> Result<Self> {
        let root = staging_target.parent().context("missing staging root")?;
        // Identity checks before lock/open, then again with the same held FD.
        ensure!(
            TargetIdentity::inspect(original_target)? == lineage.value.original
                && TargetIdentity::inspect(staging_target)? == lineage.value.staging
                && PrivateIdentity::regular(&root.join("owner.lock"))?
                    == lineage.value.staging_owner_lock,
            "private staging target identity mismatch"
        );
        let lock = StablePrivateOwnerLock::try_acquire(root)?
            .context("private staging copy is already reserved")?;
        let reservation = Self {
            lineage,
            original_target: original_target.to_owned(),
            staging_target: staging_target.to_owned(),
            lock,
        };
        reservation.revalidate()?;
        Ok(reservation)
    }
    /// Only for an independently pinned, already prepared image. Never accepts
    /// a changed main/root/lock; the closed WAL identity may have changed at
    /// the original preparation. Caller compares exact main/WAL content pins.
    fn acquire_prepared(
        lineage: VerifiedLineage,
        original_target: &Path,
        staging_target: &Path,
    ) -> Result<Self> {
        let root = staging_target.parent().context("missing staging root")?;
        let current = TargetIdentity::inspect(staging_target)?;
        ensure!(
            current.root == lineage.value.staging.root
                && current.main == lineage.value.staging.main
                && TargetIdentity::inspect(original_target)? == lineage.value.original
                && PrivateIdentity::regular(&root.join("owner.lock"))?
                    == lineage.value.staging_owner_lock,
            "prepared staging identity changed"
        );
        let lock = StablePrivateOwnerLock::try_acquire(root)?.context("prepared staging busy")?;
        let reserved = Self {
            lineage,
            original_target: original_target.to_owned(),
            staging_target: staging_target.to_owned(),
            lock,
        };
        reserved.lock.revalidate()?;
        ensure!(
            reserved.lock.root_identity() == reserved.lineage.value.staging.root
                && reserved.lock.lock_identity() == reserved.lineage.value.staging_owner_lock
                && TargetIdentity::inspect(staging_target)? == current
                && TargetIdentity::inspect(original_target)? == reserved.lineage.value.original,
            "prepared staging identity changed under lock"
        );
        Ok(reserved)
    }
    fn revalidate(&self) -> Result<()> {
        self.lock.revalidate()?;
        ensure!(
            self.lock.root_identity() == self.lineage.value.staging.root
                && self.lock.lock_identity() == self.lineage.value.staging_owner_lock
                && TargetIdentity::inspect(&self.original_target)? == self.lineage.value.original
                && TargetIdentity::inspect(&self.staging_target)? == self.lineage.value.staging,
            "private staging lineage identity changed"
        );
        Ok(())
    }
}

/// The reservation cannot be extracted or converted to a database handle.
/// No writable owner type, epoch, checkpoint, or public/private runtime route.
pub(super) struct ReservedReadOnlyCursedEvidence {
    evidence: ReadOnlyCursedStartupEvidence,
    reservation: StagingReservation,
    initial_fragments: super::actual_initial_fragments::InitialAuthoredFragments,
}
impl ReservedReadOnlyCursedEvidence {
    fn source_compatible(&self) -> bool {
        self.evidence.source_compatible()
    }
    fn revalidate_identity(&self) -> Result<()> {
        self.reservation.revalidate()
    }

    /// Validate the still-initial locked copy using the existing opaque
    /// verified origin, on one read-only transaction from the exact reserved
    /// path. This storage check does not clear profile/source blockers or
    /// authorize an epoch, checkpoint, writable owner or serving.
    async fn validate_initial_staging_transaction(&self) -> Result<()> {
        let reservation = &self.reservation;
        let origin = &self.evidence.origin;
        let check_bytes = || -> Result<()> {
            reservation.revalidate()?;
            origin.require_same_quiescent_target_bytes(&reservation.original_target)?;
            origin.require_same_quiescent_target_bytes(&reservation.staging_target)?;
            reservation.revalidate()
        };
        check_bytes()?;
        let verified = async {
            let native = turso::Builder::new_local(
                reservation
                    .staging_target
                    .to_str()
                    .context("non-UTF8 staging path")?,
            )
            .experimental_multiprocess_wal(false)
            .read_only(true)
            .build()
            .await?;
            let mut conn = native.connect()?;
            conn.execute("PRAGMA foreign_keys=ON", ()).await?;
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
                .await?;
            let checked = async {
                origin.verify_initial_catalogue_on(&tx).await?;
                self.initial_fragments
                    .require_pristine_on(&self.evidence, &tx)
                    .await
            }
            .await;
            if checked.is_ok() {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            checked
        }
        .await;
        // Recheck identity and exact bytes even when the transaction refuses.
        // No DB handle escapes this private boundary.
        check_bytes()?;
        verified.map_err(|_| anyhow::anyhow!("reserved initial staging transaction rejected"))
    }
}

/// Independently approved profile and lineage precede all artifact reads.
/// The exact staging copy uses the same single sealed reconciliation; the
/// original's main/WAL bytes are then checked with its existing pin helper,
/// not a second DB or row scan. Failure drops the reservation without edits.
pub(super) struct LineageEvidence<'a> {
    pub(super) raw: &'a [u8],
    pub(super) approved_sha: &'a str,
}

pub(super) async fn reserve_read_only_startup(
    inputs: &PostFloorAuditInputs<'_>,
    original_target: &Path,
    raw_metadata: &[u8],
    approved_metadata_sha: &str,
    selected: &SelectedScope<'_>,
    supporting: &EvidenceArtifacts<'_>,
    lineage_evidence: LineageEvidence<'_>,
) -> Result<ReservedReadOnlyCursedEvidence> {
    let metadata = verify_metadata(raw_metadata, approved_metadata_sha, selected, supporting)?;
    ensure!(
        inputs.approved_pins_sha256 == metadata.value.approved_post_floor_pins_sha256
            && inputs.target_quiesced,
        "selected staging pin or quiescence mismatch"
    );
    let lineage = verify_lineage(
        lineage_evidence.raw,
        lineage_evidence.approved_sha,
        &Binding::from_metadata(&metadata),
    )?;
    let reservation = StagingReservation::acquire(lineage, original_target, inputs.target)?;
    let origin =
        verify_cursed_read_only_origin_with_legacy(inputs, selected.bot_id, selected.chat_id)
            .await?;
    origin.require_same_quiescent_target_bytes(original_target)?;
    let evidence = bind_origin(origin, metadata)?;
    reservation.revalidate()?;
    let initial_fragments = super::actual_initial_fragments::InitialAuthoredFragments::derive(
        &evidence,
        &reservation.lineage,
    )
    .await?;
    let reserved = ReservedReadOnlyCursedEvidence {
        evidence,
        reservation,
        initial_fragments,
    };
    reserved.validate_initial_staging_transaction().await?;
    Ok(reserved)
}

/// Reuse the independently pinned synthetic 251-row origin already loaded by
/// the existing bridge test. This intentionally does not qualify its known
/// source blockers. The only writable handle is a disposable synthetic copy,
/// used solely to exercise rejection inside the validator transaction.
#[cfg(test)]
pub(super) async fn exercise_initial_synthetic_transaction(
    evidence: ReadOnlyCursedStartupEvidence,
    original: &Path,
    terminal_snapshot: Option<&Path>,
) -> Result<()> {
    use std::{
        fs::OpenOptions,
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
    };
    ensure!(
        evidence.origin.storage().rows == 251
            && matches!(
                evidence.origin.storage().approved_pins_sha256.as_str(),
                "683c7c2db7e40c483e30f8f3fecdcb1cbb32c158433363d9c12740e72c2d253d"
                    | "abfb22c750ca62c85548ee3c0a0a477cd1384620ae772725654d473aa8c510ef"
            ),
        "initial transaction fixture requires independently pinned synthetic source"
    );
    evidence
        .origin
        .require_same_quiescent_target_bytes(original)?;
    let dir = tempfile::tempdir()?;
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
    let stage = dir.path().join("stage.db");
    fs::copy(original, &stage)?;
    fs::copy(
        original.with_extension("db-wal"),
        stage.with_extension("db-wal"),
    )?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.path().join("owner.lock"))?;
    let binding = Binding::from_metadata(&evidence.metadata);
    let lineage = Lineage {
        format: LINEAGE_FORMAT.into(),
        metadata_sha256: binding.metadata_sha256.into(),
        post_floor_pins_sha256: binding.post_floor_pins_sha256.into(),
        snapshot_id: binding.snapshot_id.into(),
        capture_seq: binding.capture_seq,
        instance_id: binding.instance_id.into(),
        bot_id: binding.bot_id,
        scope_chat_id: binding.scope_chat_id,
        original: TargetIdentity::inspect(original)?,
        staging: TargetIdentity::inspect(&stage)?,
        staging_owner_lock: PrivateIdentity::regular(&dir.path().join("owner.lock"))?,
    };
    // Self-generated lineage only for this explicitly synthetic fixture.
    let bytes = serde_json::to_vec(&lineage)?;
    let lineage = verify_lineage(&bytes, &sha(&bytes), &binding)?;
    let reservation = StagingReservation::acquire(lineage, original, &stage)?;
    let initial_fragments = super::actual_initial_fragments::InitialAuthoredFragments::derive(
        &evidence,
        &reservation.lineage,
    )
    .await?;
    let reserved = ReservedReadOnlyCursedEvidence {
        evidence,
        reservation,
        initial_fragments,
    };
    reserved.validate_initial_staging_transaction().await?;
    assert!(!reserved.source_compatible());
    // Only the independently reviewed terminal fixture may exercise the
    // exact authored overlay/typed payload comparator; the old pending
    // source remains a negative origin, never an adopted receipt source.
    let payload = if let Some(snapshot) = terminal_snapshot {
        ensure!(
            reserved.evidence.origin.storage().approved_pins_sha256
                == "abfb22c750ca62c85548ee3c0a0a477cd1384620ae772725654d473aa8c510ef",
            "actual overlay fixture requires distinct terminal synthetic source"
        );
        Some(
            reserved
                .evidence
                .origin
                .prepare_initial_payload(snapshot)
                .await?,
        )
    } else {
        None
    };
    // Directly exercise inner transaction refusal, without asking the outer
    // byte-pin gate to accept a modified file. Every corruption rolls back.
    {
        let db =
            turso::Builder::new_local(stage.to_str().context("non-UTF8 synthetic staging path")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        for sql in [
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_id'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_rows_sha256'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_watermark'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='last_change_seq'",
            "DELETE FROM _turso_migration_meta WHERE key='snapshot_import_complete'",
            "UPDATE _turso_migration_meta SET value='0'||value WHERE key='native_batch_size'",
            "UPDATE _turso_migration_batches SET checksum='synthetic-invalid' WHERE batch_no=0",
            "DELETE FROM _turso_migration_batches WHERE batch_no=0",
            "UPDATE sqlite_sequence SET seq=seq-1 WHERE name='telegram_messages'",
            "DROP INDEX telegram_message_reactions_unique_event_idx",
            "CREATE TABLE synthetic_unexpected_catalogue(id INTEGER PRIMARY KEY)",
        ] {
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            reserved
                .evidence
                .origin
                .verify_initial_catalogue_on(&tx)
                .await?;
            tx.execute(sql, ()).await?;
            assert!(
                reserved
                    .evidence
                    .origin
                    .verify_initial_catalogue_on(&tx)
                    .await
                    .is_err()
            );
            tx.rollback().await?;
        }
        // The retained initial fragment contract rejects even a single
        // preexisting authored or not-yet-authored ingress object. Test the
        // child validator directly on this disposable copy; no source is
        // relabeled and the outer exact source validator is not bypassed.
        for sql in [
            "CREATE TABLE native_personal_word_counts(id INTEGER PRIMARY KEY)",
            "CREATE TABLE _anatase_native_search_revision_v1(id INTEGER PRIMARY KEY)",
            "CREATE TABLE telegram_ingress_owner(id INTEGER PRIMARY KEY)",
            "CREATE TABLE telegram_ingress_receipt(id INTEGER PRIMARY KEY)",
        ] {
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            reserved
                .initial_fragments
                .require_pristine_on(&reserved.evidence, &tx)
                .await?;
            tx.execute(sql, ()).await?;
            assert!(
                reserved
                    .initial_fragments
                    .require_pristine_on(&reserved.evidence, &tx)
                    .await
                    .is_err()
            );
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        {
            let mut rows = tx
                .query("SELECT nextval('anatase_profile_observation_ids')", ())
                .await?;
            assert!(rows.next().await?.is_some());
            assert!(rows.next().await?.is_none());
        }
        assert!(
            reserved
                .evidence
                .origin
                .verify_initial_catalogue_on(&tx)
                .await
                .is_err()
        );
        tx.rollback().await?;
        if let Some(payload) = &payload {
            // Every case uses the same exact pinned disposable copy and
            // rolls back the full authored schema. No fixture owner, state
            // row, external witness, activation or real source is created.
            for (before, after, valid) in [
                (None, None, true),
                (
                    None,
                    Some("DROP TRIGGER native_actual_ingress_marker_delete"),
                    false,
                ),
                (
                    None,
                    Some("CREATE TABLE fixture_unexpected_runtime(id INTEGER PRIMARY KEY)"),
                    false,
                ),
                (
                    None,
                    Some(
                        "DROP INDEX native_personal_word_token; CREATE INDEX native_personal_word_token ON native_personal_word_counts(user_id,word,chat_id)",
                    ),
                    false,
                ),
                (
                    Some(
                        "UPDATE telegram_messages SET text='actual overlay rollback fixture only'",
                    ),
                    None,
                    false,
                ),
                (
                    Some("UPDATE sqlite_sequence SET seq=seq-1 WHERE name='telegram_messages'"),
                    None,
                    false,
                ),
                (
                    Some(
                        "UPDATE telegram_update_inbox SET last_error='actual overlay rollback fixture only'",
                    ),
                    None,
                    false,
                ),
            ] {
                let tx = conn
                    .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                    .await?;
                reserved
                    .evidence
                    .origin
                    .verify_initial_catalogue_on(&tx)
                    .await?;
                reserved
                    .initial_fragments
                    .require_pristine_on(&reserved.evidence, &tx)
                    .await?;
                if let Some(sql) = before {
                    assert!(tx.execute(sql, ()).await? > 0);
                }
                reserved
                    .initial_fragments
                    .create_rollback_fixture(&tx)
                    .await?;
                if let Some(sql) = after {
                    for stmt in sql.split(';') {
                        tx.execute(stmt.trim(), ()).await?;
                    }
                }
                assert_eq!(
                    reserved
                        .initial_fragments
                        .verify_composed_on(&reserved.evidence, &tx, payload)
                        .await
                        .is_ok(),
                    valid,
                    "actual initial overlay rollback fixture mismatch: {before:?} {after:?}"
                );
                tx.rollback().await?;
            }
            // Exact implicit index identity/key order is checked directly,
            // not merely inferred from the wrong table's explicit DDL.
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            reserved
                .initial_fragments
                .create_rollback_fixture(&tx)
                .await?;
            reserved
                .initial_fragments
                .verify_fixture_autoindexes(&tx)
                .await?;
            tx.execute("DROP TABLE native_stats_reply_pages", ())
                .await?;
            tx.execute("CREATE TABLE native_stats_reply_pages(bot_id INTEGER NOT NULL,update_id INTEGER NOT NULL,ordinal INTEGER NOT NULL,telegram_message_id INTEGER,PRIMARY KEY(update_id,bot_id,ordinal),UNIQUE(bot_id,update_id,telegram_message_id))",()).await?;
            assert!(
                reserved
                    .initial_fragments
                    .verify_fixture_autoindexes(&tx)
                    .await
                    .is_err()
            );
            tx.rollback().await?;

            // Use the real composed bootstrap/readback and both existing
            // cookie CAS kernels; this is a rollback-only preparation on
            // the already reviewed terminal synthetic copy. No owner row,
            // fresh actual attestation, external witness or serving.
            // The rollback-only revision epoch is supplied explicitly. No
            // random allocator or actual external witness is used here.
            let epoch = "0123456789abcdef0123456789abcdef";
            assert!(
                reserved
                    .initial_fragments
                    .fixture_preparation_binding("invalid")
                    .is_err()
            );
            let binding = reserved
                .initial_fragments
                .fixture_preparation_binding(epoch)?;
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            // Local context comparison only, with distinct synthetic dummy
            // external facts. No actual control state or fake witness is
            // created. Mismatches must stop before any initial DDL.
            reserved
                .initial_fragments
                .exercise_fixture_witness_context_refusals(&reserved.evidence)?;
            reserved
                .initial_fragments
                .require_pristine_on(&reserved.evidence, &tx)
                .await?;
            reserved
                .initial_fragments
                .exercise_fixture_preparation_refusals(&reserved.evidence, &tx, payload, &binding)
                .await?;
            reserved
                .evidence
                .origin
                .verify_initial_catalogue_on(&tx)
                .await?;
            tx.rollback().await?;
            for fail_after_personal in [false, true] {
                let tx = conn
                    .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                    .await?;
                let result = reserved
                    .initial_fragments
                    .prepare_composed_inner(
                        &reserved.evidence,
                        &tx,
                        payload,
                        &binding,
                        fail_after_personal,
                    )
                    .await;
                let mut personal=tx.query("SELECT schema_cookie,source_epoch,applied_epoch FROM native_personal_word_state",()).await?;
                let row = personal
                    .next()
                    .await?
                    .context("rollback preparation personal state missing")?;
                let personal_cookie = row.get::<i64>(0)?;
                assert!(personal_cookie >= 0);
                assert_eq!((row.get::<i64>(1)?, row.get::<i64>(2)?), (0, 0));
                assert!(personal.next().await?.is_none());
                drop(personal);
                let mut revision = tx
                    .query(
                        "SELECT schema_cookie,revision,epoch FROM _anatase_native_search_revision_v1",
                        (),
                    )
                    .await?;
                let row = revision
                    .next()
                    .await?
                    .context("rollback preparation revision state missing")?;
                let revision_cookie = row.get::<i64>(0)?;
                assert_eq!(row.get::<i64>(1)?, 0);
                assert_eq!(row.get::<String>(2)?, epoch);
                assert!(revision.next().await?.is_none());
                drop(revision);
                if fail_after_personal {
                    assert_eq!(
                        result.unwrap_err().to_string(),
                        "synthetic failure between initial composition seals"
                    );
                    assert_eq!(revision_cookie, -1);
                } else {
                    let digest = result?;
                    assert_eq!(digest.len(), 64);
                    assert!(digest.bytes().all(|b| b.is_ascii_hexdigit()));
                    assert_eq!(revision_cookie, personal_cookie);
                    // A populated initial stats ledger is never adopted,
                    // even though all originally imported typed rows and
                    // legacy terminal keys are still exact.
                    assert_eq!(tx.execute("INSERT INTO native_topword_reply_intents(bot_id,update_id,chat_id,message_id,requester_user_id,request_sha256,state,attempts,next_attempt_at) SELECT bot_id,update_id,?,1,1,?,'prepared',0,'fixture' FROM telegram_update_inbox ORDER BY bot_id,update_id LIMIT 1",(reserved.evidence.metadata.value.scope_chat_id,"0".repeat(64))).await?,1);
                    assert!(
                        reserved
                            .initial_fragments
                            .verify_composed_on(&reserved.evidence, &tx, payload)
                            .await
                            .is_err()
                    );
                }
                tx.rollback().await?;
                let tx = conn
                    .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
                    .await?;
                reserved
                    .evidence
                    .origin
                    .verify_initial_catalogue_on(&tx)
                    .await?;
                reserved
                    .initial_fragments
                    .require_pristine_on(&reserved.evidence, &tx)
                    .await?;
                tx.commit().await?;
            }
        }
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await?;
        reserved
            .evidence
            .origin
            .verify_initial_catalogue_on(&tx)
            .await?;
        reserved
            .initial_fragments
            .require_pristine_on(&reserved.evidence, &tx)
            .await?;
        tx.commit().await?;
    }
    reserved
        .evidence
        .origin
        .require_same_quiescent_target_bytes(original)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::OpenOptions,
        io::Write,
        os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    };

    fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(bytes)?;
        Ok(())
    }
    struct Fixture {
        _root: tempfile::TempDir,
        original: PathBuf,
        stage: PathBuf,
        lock: PathBuf,
    }
    fn fixture() -> Result<Fixture> {
        let root = tempfile::tempdir()?;
        let original_root = root.path().join("original");
        let stage_root = root.path().join("stage");
        for path in [&original_root, &stage_root] {
            fs::create_dir(path)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
        let original = original_root.join("target.db");
        let stage = stage_root.join("target.db");
        let lock = stage_root.join("owner.lock");
        // Independent, generated dummy bytes, not a DB, source receipt, or
        // retained copy. Only filesystem/lineage behavior is tested here.
        for path in [&original, &stage] {
            write_private(path, b"synthetic main identity")?;
        }
        for path in [
            original_root.join("target.db-wal"),
            stage_root.join("target.db-wal"),
        ] {
            write_private(&path, b"synthetic WAL identity")?;
        }
        write_private(&lock, b"")?;
        Ok(Fixture {
            _root: root,
            original,
            stage,
            lock,
        })
    }
    fn binding() -> Binding<'static> {
        Binding {
            metadata_sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            post_floor_pins_sha256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            snapshot_id: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            capture_seq: 42,
            instance_id: "synthetic-only",
            bot_id: 7,
            scope_chat_id: -1001,
        }
    }
    fn lineage(f: &Fixture) -> Result<Lineage> {
        let b = binding();
        Ok(Lineage {
            format: LINEAGE_FORMAT.into(),
            metadata_sha256: b.metadata_sha256.into(),
            post_floor_pins_sha256: b.post_floor_pins_sha256.into(),
            snapshot_id: b.snapshot_id.into(),
            capture_seq: b.capture_seq,
            instance_id: b.instance_id.into(),
            bot_id: b.bot_id,
            scope_chat_id: b.scope_chat_id,
            original: TargetIdentity::inspect(&f.original)?,
            staging: TargetIdentity::inspect(&f.stage)?,
            staging_owner_lock: PrivateIdentity::regular(&f.lock)?,
        })
    }
    fn approved(l: &Lineage) -> Result<VerifiedLineage> {
        let bytes = serde_json::to_vec(l)?;
        verify_lineage(&bytes, &sha(&bytes), &binding())
    }

    #[test]
    fn private_staging_reservation_exact_lineage_and_busy_refusal() -> Result<()> {
        let f = fixture()?;
        let l = lineage(&f)?;
        let bytes = serde_json::to_vec(&l)?;
        assert!(verify_lineage(&bytes, &"0".repeat(64), &binding()).is_err());
        let wrong_scope = Binding {
            scope_chat_id: -1002,
            ..binding()
        };
        assert!(verify_lineage(&bytes, &sha(&bytes), &wrong_scope).is_err());
        let wrong_pins = Binding {
            post_floor_pins_sha256: "foreign-pins",
            ..binding()
        };
        assert!(verify_lineage(&bytes, &sha(&bytes), &wrong_pins).is_err());
        let wrong_capture = Binding {
            capture_seq: 43,
            ..binding()
        };
        assert!(verify_lineage(&bytes, &sha(&bytes), &wrong_capture).is_err());
        let wrong_metadata = Binding {
            metadata_sha256: "foreign-profile",
            ..binding()
        };
        assert!(verify_lineage(&bytes, &sha(&bytes), &wrong_metadata).is_err());
        let held = StagingReservation::acquire(approved(&l)?, &f.original, &f.stage)?;
        held.revalidate()?;
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        drop(held);
        StagingReservation::acquire(approved(&l)?, &f.original, &f.stage)?.revalidate()?;
        // A correctly digested report cannot name the same copy or lock as a
        // data file. This is separate from the caller's trusted approval.
        let mut bad = lineage(&f)?;
        bad.staging = bad.original.clone();
        assert!(approved(&bad).is_err());
        let mut bad = lineage(&f)?;
        bad.staging_owner_lock = bad.staging.main;
        assert!(approved(&bad).is_err());
        assert!(StagingReservation::acquire(approved(&l)?, &f.stage, &f.stage).is_err());
        assert_eq!(fs::read(&f.original)?, b"synthetic main identity");
        assert_eq!(fs::read(&f.stage)?, b"synthetic main identity");
        Ok(())
    }

    #[test]
    fn private_staging_reservation_refuses_replaced_lock_and_artifacts() -> Result<()> {
        let f = fixture()?;
        let l = lineage(&f)?;
        let held = StagingReservation::acquire(approved(&l)?, &f.original, &f.stage)?;
        // Replace a lock deliberately in this disposable fixture. The held
        // inode cannot be treated as owner of the replacement path.
        fs::rename(&f.lock, f.lock.with_extension("old"))?;
        write_private(&f.lock, b"")?;
        assert!(held.revalidate().is_err());
        drop(held);
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        let f = fixture()?;
        let l = lineage(&f)?;
        let held = StagingReservation::acquire(approved(&l)?, &f.original, &f.stage)?;
        fs::rename(&f.stage, f.stage.with_extension("old"))?;
        write_private(&f.stage, b"synthetic main identity")?;
        assert!(held.revalidate().is_err());
        drop(held);
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        let f = fixture()?;
        let l = lineage(&f)?;
        let stage_root = f.stage.parent().unwrap();
        write_private(&stage_root.join("target.db-shm"), b"not quiescent")?;
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        fs::remove_file(stage_root.join("target.db-shm"))?;
        fs::remove_file(&f.lock)?;
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        assert!(!f.lock.exists());
        symlink(&f.original, &f.lock)?;
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        fs::remove_file(&f.lock)?;
        fs::hard_link(&f.original, &f.lock)?;
        assert!(StagingReservation::acquire(approved(&l)?, &f.original, &f.stage).is_err());
        Ok(())
    }
}

#[path = "actual_prepare_entry.rs"]
pub(super) mod actual_prepare_entry;
pub(crate) use actual_prepare_entry::{
    ActualCommittedDispatch, ActualHealthArchiveRequest, ActualMembershipOperation,
    ActualProfileOperation, ActualSyntheticRuntimeOwner, MockRuntimeAdmission,
    RetainedSyntheticRequest,
};

pub(super) async fn prepare_consumed_initial_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::prepare_from_file(request, approved_sha).await
}

pub(super) async fn inspect_initial_context_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::inspect_from_file(request, approved_sha).await
}

pub(super) async fn build_prepared_index_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::index_from_file(request, approved_sha).await
}

/// Private local owner initialization; no runtime owner capability returned.
pub(super) async fn admit_prepared_genesis_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::owner_genesis::admit_from_file(request, approved_sha).await
}

pub(super) async fn verify_initialized_owner_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::verify_initialized_owner_from_file(request, approved_sha).await
}

pub(super) async fn mock_runtime_admit_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::mock_runtime_admit_from_file(request, approved_sha).await
}

#[cfg(unix)]
pub(super) async fn mock_runtime_plain_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::mock_runtime_plain_from_file(request, approved_sha).await
}

#[cfg(unix)]
pub(super) async fn mock_runtime_plain_final_from_file(
    request: &Path,
    approved_sha: &str,
) -> Result<String> {
    actual_prepare_entry::mock_runtime_plain_final_from_file(request, approved_sha).await
}
