//! Actual clean/hard subprocess boundaries of the distinct full66 receipt fixture.
//! No public/production startup, no ACK, no crash-recovery assertion.
use super::*;
use crate::{
    db::inbox::{LegacyInbox, Preadmission, ReceiptCheckpoint},
    features::{
        search_turso::native_revision::RevisionToken,
        user_profiles::enrichment::{
            drain_selected_profile_recovery_fixture, recover_selected_profile_page,
            selected_profile_recovery_queue_fixture,
        },
    },
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    os::unix::process::ExitStatusExt,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const MODE: ComposedPersonalMode = ComposedPersonalMode::CursedUnifiedIngressDurableV1;
const EPOCH: [u8; 32] = [8; 32];
const A: i64 = 2_100_001;
const B: i64 = 2_100_002;
const C: i64 = 2_100_003;
const AUTHOR: i64 = 2_110_001;
const CHILD_TEST: &str = "db::native_stage::composition_tests::topword_dispatch::cursed_profile_owner::selected_text_v8::actual_cursed_full66_durable_text_clean_process_handoff";
const MARKER: &[u8] = b"private synthetic full66 v8 clean process handoff";
const ROLE: &str = "ANATASE_TEST_FULL66_V8_ROLE";
const ROOT: &str = "ANATASE_TEST_FULL66_V8_ROOT";
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Handoff {
    Clean,
    BeforeTerminal,
    AfterUnknown,
    AfterKnown,
}
impl Handoff {
    fn role(self) -> &'static str {
        match self {
            Self::Clean => "writer",
            Self::BeforeTerminal => "hard-before",
            Self::AfterUnknown => "hard-unknown",
            Self::AfterKnown => "hard-known",
        }
    }
    fn from_role(role: &str) -> Option<Self> {
        [
            Self::Clean,
            Self::BeforeTerminal,
            Self::AfterUnknown,
            Self::AfterKnown,
        ]
        .into_iter()
        .find(|mode| mode.role() == role)
    }
    fn pre_effect_checkpoint(self) -> bool {
        matches!(self, Self::BeforeTerminal | Self::AfterUnknown)
    }
}

/// Distinct private format; old DurableProjectionWitness and its passive
/// refusal are not changed. The import receipt remains storage-only.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Witness {
    version: u32,
    pin: ShadowPin,
    plan: NativeProjectionPlan,
    source_receipt: String,
    runtime_objects: String,
    history: BTreeMap<String, String>,
    legacy: LegacyInbox,
    activation: RevisionToken,
    bot: i64,
    epoch: [u8; 32],
    fixture_profile: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseCheckpoint {
    version: u32,
    witness: String,
    preclaim_revision: RevisionToken,
    revision: RevisionToken,
    preclaim: ReceiptCheckpoint,
    final_receipt: ReceiptCheckpoint,
    generation_manifest: String,
}
fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn seal<T: Serialize>(path: &Path, value: &T) -> String {
    let bytes = serde_json::to_vec(value).unwrap();
    let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap()).unwrap();
    file.write_all(&bytes).unwrap();
    file.as_file().sync_all().unwrap();
    file.persist_noclobber(path).unwrap();
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    digest(&bytes)
}
fn load<T: for<'de> Deserialize<'de>>(path: &Path, pinned: &str) -> T {
    let bytes = fs::read(path).unwrap();
    assert_eq!(
        digest(&bytes),
        pinned,
        "independent witness/checkpoint digest"
    );
    serde_json::from_slice(&bytes).unwrap()
}
fn runtime_digest() -> String {
    digest(&serde_json::to_vec(&crate::db::inbox::selected_ingress_objects(true)).unwrap())
}
async fn history(c: &Connection, plan: NativeProjectionPlan) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for name in plan.full_cursed_historical_tables() {
        let mut h = Sha256::new();
        for (row, n) in row_bag(c, name).await {
            h.update((row.len() as u64).to_be_bytes());
            h.update(row);
            h.update((n as u64).to_be_bytes());
        }
        out.insert(
            name.to_owned(),
            h.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        );
    }
    out
}
fn checked_plan(source: &rag_empty::EmptyInputs) -> NativeProjectionPlan {
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    // Verify the exact independent source receipt with its original base
    // storage-only plan, never mark that historical receipt runtime-supported.
    readiness::verify_composition_receipt(
        &source.receipt_bytes,
        source.receipt_sha,
        plan,
        source.snapshot,
        0,
    )
    .unwrap();
    plan.shadow_queue_floor =
        Some(expected_floors(&source.expected)["telegram_url_shadow_refresh_jobs"]);
    plan.passive_historical = true;
    plan.shadow_observation_retention = true;
    plan.ingress_receipt_v8 = true;
    assert!(!plan.ingress_receipt_v7);
    plan.validate_shadow_queue_receipt(source.receipt_sha, source.snapshot, 0)
        .unwrap();
    assert_eq!(plan.tables().len(), 66);
    assert!(
        readiness::verify_composition_receipt(
            &source.receipt_bytes,
            source.receipt_sha,
            plan,
            source.snapshot,
            0
        )
        .is_err()
    );
    plan
}
async fn source_pin(source: &rag_empty::EmptyInputs) -> ShadowPin {
    ShadowPin {
        instance_id: "fixture-a".into(),
        scope_chat_id: CHAT,
        snapshot_id: source.snapshot.into(),
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    }
}
fn checked_root() -> PathBuf {
    let root = PathBuf::from(std::env::var_os(ROOT).expect("private fixture root"));
    let meta = fs::symlink_metadata(&root).unwrap();
    assert!(
        meta.is_dir()
            && !meta.file_type().is_symlink()
            && meta.permissions().mode() & 0o777 == 0o700
    );
    assert_eq!(fs::read(root.join("fixture-marker")).unwrap(), MARKER);
    root
}
/// Cooperating synthetic owner lock, held BEFORE opening any DB, through
/// handle closure; stable inode check as in checkpoint_store_model.
struct OwnerLock {
    file: File,
    path: PathBuf,
}
impl OwnerLock {
    fn acquire(root: &Path) -> Option<Self> {
        let path = root.join("owner.lock");
        let before = fs::symlink_metadata(&path).unwrap();
        assert!(before.is_file() && before.nlink() == 1);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return None,
            Err(err) => panic!("fixture owner lock: {err}"),
        }
        let lock = Self { file, path };
        lock.check();
        let actual = lock.file.metadata().unwrap();
        assert_eq!((actual.dev(), actual.ino()), (before.dev(), before.ino()));
        Some(lock)
    }
    fn check(&self) {
        let a = self.file.metadata().unwrap();
        let b = fs::symlink_metadata(&self.path).unwrap();
        assert!(a.is_file() && b.is_file() && a.nlink() == 1 && b.nlink() == 1);
        assert_eq!((a.dev(), a.ino()), (b.dev(), b.ino()));
    }
}
fn marker(root: &Path, name: &str) {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(name))
        .unwrap();
    file.sync_all().unwrap();
    File::open(root).unwrap().sync_all().unwrap();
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
    async fn wait_held(&mut self, root: &Path) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !root.join("held").exists() {
            assert!(
                self.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "child lock handshake failed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn kill_at_boundary(&mut self, root: &Path) -> String {
        let deadline = Instant::now() + Duration::from_secs(180);
        while !root.join("kill-ready").exists() {
            assert!(
                self.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "child hard-exit handshake failed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            self.0.try_wait().unwrap().is_none(),
            "child already exited before SIGKILL"
        );
        self.0.kill().unwrap();
        let status = self.0.wait().unwrap();
        assert_eq!(status.signal(), Some(9), "expected actual Unix SIGKILL");
        let mut out = String::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        out
    }
    async fn finish(&mut self) -> String {
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                let mut out = String::new();
                self.0
                    .stdout
                    .take()
                    .unwrap()
                    .read_to_string(&mut out)
                    .unwrap();
                assert!(
                    status.success(),
                    "synthetic subprocess failed: {status}\n{out}"
                );
                return out;
            }
            assert!(Instant::now() < deadline, "synthetic subprocess timeout");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
fn child(root: &Path, role: &str) -> ChildGuard {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.env_clear();
    for key in [
        "HOME",
        "PATH",
        "TMPDIR",
        "RUST_MIN_STACK",
        "ANATASE_TEST_PG_LIBC",
        "ANATASE_TEST_SHADOW_PG_URL",
        "ANATASE_CURSED_EMPTY_RAG_STORAGE_RECEIPT",
        "ANATASE_COMPOSITION_V2_RECEIPT",
        "ANATASE_COMPOSITION_V3_RECEIPT",
        "TEST_DATABASE_URL",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd.env(ROOT, root)
        .env(ROLE, role)
        .args([
            "--ignored",
            "--exact",
            CHILD_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    ChildGuard(cmd.spawn().unwrap())
}
fn update(id: i64) -> teloxide::types::Update {
    serde_json::from_value(message(id, AUTHOR + (id - A), "durable first text fixture")).unwrap()
}
fn proof(db: turso::Database, w: &Witness) -> AuditedProjectionProof {
    AuditedProjectionProof::from_durable_witness(
        db,
        w.plan,
        w.pin.snapshot_id.clone(),
        w.pin.capture_seq,
        CHAT,
        w.source_receipt.clone(),
    )
}

#[test]
#[ignore = "requires independent full66 source and isolated synthetic PG lexical fixture; clean subprocess handoff only"]
fn actual_cursed_full66_durable_text_clean_process_handoff() {
    match std::env::var(ROLE) {
        Ok(role) if role == "probe" => assert!(
            OwnerLock::acquire(&checked_root()).is_none(),
            "second cooperating owner acquired lock"
        ),
        Ok(role) if Handoff::from_role(&role).is_some() => run_on_stack(writer),
        Err(std::env::VarError::NotPresent) => run_on_stack(parent),
        _ => panic!("invalid synthetic child role"),
    }
}

#[test]
#[ignore = "requires independent full66 source and isolated synthetic PG lexical fixture; three actual SIGKILL boundaries only"]
fn actual_cursed_full66_durable_text_sigkill_boundaries() {
    run_on_stack(hard_parent);
}
async fn hard_parent() {
    for mode in [
        Handoff::BeforeTerminal,
        Handoff::AfterUnknown,
        Handoff::AfterKnown,
    ] {
        eprintln!("synthetic hard-exit case {mode:?}");
        handoff(mode).await;
    }
}
fn send_pins(witness: &str, checkpoint: &str) {
    println!("DURABLE_PROOF {witness} {checkpoint}");
    std::io::stdout().flush().unwrap();
}
async fn writer() {
    let mode = Handoff::from_role(&std::env::var(ROLE).unwrap()).unwrap();
    let root = checked_root();
    let lock = OwnerLock::acquire(&root).unwrap();
    marker(&root, "held");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !root.join("continue").exists() {
        assert!(Instant::now() < deadline, "missing parent probe result");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    lock.check();
    let source = rag_empty::empty_inputs();
    let plan = checked_plan(&source);
    let pin = source_pin(&source).await;
    let copy = root.join("child-source.db");
    let path = root.join("owner.db");
    copy_pair(&source.activated, &copy);
    let (legacy, historical) = {
        let db = database(&copy).await;
        let c = db.connect().unwrap();
        let legacy = crate::db::inbox::selected_legacy_source_fixture(&c)
            .await
            .unwrap();
        let history = history(&c, plan).await;
        assert_eq!(history.len(), 43);
        assert_eq!(
            create_projection(&c, &path, plan, &source.expected).await,
            251
        );
        (legacy, history)
    };
    let db = database(&path).await;
    let c = db.connect().unwrap();
    assert_eq!(history(&c, plan).await, historical);
    let proof = AuditedProjectionProof::from_durable_witness(
        db.clone(),
        plan,
        source.snapshot.into(),
        0,
        CHAT,
        source.receipt_sha.into(),
    );
    proof.validate_initial().await.unwrap();
    let out = root.join("generation");
    fs::create_dir(&out).unwrap();
    let ready = root.join("ready.json");
    let (publisher, gate) = readiness::activate_verified_projection_mode(
        proof,
        pin.clone(),
        &out,
        &ready,
        ProjectionMode::Composed(MODE),
    )
    .await
    .unwrap();
    publisher.refresh().await.unwrap();
    let old = root.join("old-witness.json");
    assert!(
        readiness::seal_projection_witness_mode(
            &pin,
            &publisher,
            &source.receipt_bytes,
            &old,
            ProjectionMode::Composed(MODE)
        )
        .await
        .is_err()
    );
    assert!(!old.exists());
    let activation = gate.current().await.unwrap();
    assert_eq!(activation.revision(), 0);
    let w = Witness {
        version: 14,
        pin,
        plan,
        source_receipt: source.receipt_sha.into(),
        runtime_objects: runtime_digest(),
        history: historical,
        legacy,
        activation,
        bot: BOT_ID,
        epoch: EPOCH,
        fixture_profile: "full66-selected-first-text-local-v8".into(),
    };
    assert_eq!(
        count(&c, "SELECT count(*) FROM telegram_ingress_owner", ()).await,
        0
    );
    assert_eq!(
        count(&c, "SELECT count(*) FROM telegram_ingress_receipt", ()).await,
        0
    );
    let witness_sha = seal(&root.join("witness.json"), &w);
    let reader = publisher.open_revision_current().await.unwrap();
    let (cfg, rag, gemma, _voice) = super::selected_text_v7::selected_full66_local_config().await;
    plan.require_shadow_retention_profile(&cfg, CHAT).unwrap();
    assert!(
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_unified_ingress_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );

    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_ingress_durable_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let repo = &state.archive_ingress;
    assert!(
        repo.open_selected_text_v7_fixture(&state, &queue, EPOCH, legacy)
            .await
            .is_err()
    );
    let stage = repo
        .open_selected_text_v8_fixture(&state, &queue, EPOCH, legacy, None)
        .await
        .unwrap();
    assert!(
        repo.preadmit_selected_text_v8_fixture(&state, &queue, &stage, &update(1))
            .await
            .is_err()
    );
    for id in [A, B, C] {
        assert_eq!(
            repo.preadmit_selected_text_v8_fixture(&state, &queue, &stage, &update(id))
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
    }
    if mode.pre_effect_checkpoint() {
        let before = gate.current().await.unwrap();
        let preclaim = stage.receipt_checkpoint_v8().await.unwrap();
        let a = stage.claim(&update(A)).await.unwrap().unwrap();
        assert_eq!(a.attempts, 0);
        let final_receipt = stage.receipt_checkpoint_v8().await.unwrap();
        let revision = gate.current().await.unwrap();
        assert_eq!(before, revision);
        assert_eq!(
            preclaim.generation_fixture(),
            final_receipt.generation_fixture()
        );
        assert_ne!(preclaim, final_receipt);
        // Current private generation is still the pre-effect generation.
        let checkpoint = CloseCheckpoint {
            version: 1,
            witness: witness_sha.clone(),
            preclaim_revision: before,
            revision,
            preclaim,
            final_receipt,
            generation_manifest: hash(&ready),
        };
        let checkpoint_sha = seal(&root.join("close-checkpoint.json"), &checkpoint);
        // Trusted prior pin, not a purported terminal checkpoint.
        send_pins(&witness_sha, &checkpoint_sha);
        lock.check();
        assert_eq!(gemma.calls(), 0);
        assert_eq!(rag.counts(), (0, 0));
        if mode == Handoff::BeforeTerminal {
            repo.complete_selected_text_v8_held_fixture(
                &state,
                &queue,
                &stage,
                &a,
                &update(A),
                &root.join("kill-ready"),
            )
            .await
            .unwrap();
            unreachable!("held transaction returned before parent kill");
        } else {
            // Terminal genuinely committed, but no new external checkpoint
            // and no private generation refresh. Old image is NOT safe.
            repo.complete_selected_text_v8_fixture(&state, &queue, &stage, &a, &update(A), false)
                .await
                .unwrap();
            assert!(gate.current().await.unwrap().revision() > checkpoint.revision.revision());
            assert_eq!(gemma.calls(), 0);
            assert_eq!(rag.counts(), (0, 0));
            marker(&root, "kill-ready");
            std::future::pending::<()>().await;
            unreachable!("unknown terminal child resumed");
        }
    }
    let a = stage.claim(&update(A)).await.unwrap().unwrap();
    assert_eq!(a.attempts, 0);
    repo.complete_selected_text_v8_fixture(&state, &queue, &stage, &a, &update(A), false)
        .await
        .unwrap();
    let before = gate.current().await.unwrap();
    let preclaim = stage.receipt_checkpoint_v8().await.unwrap();
    let claim = stage.claim(&update(C)).await.unwrap().unwrap();
    assert_eq!(claim.attempts, 0);
    let final_receipt = stage.receipt_checkpoint_v8().await.unwrap();
    let revision = gate.current().await.unwrap();
    assert_eq!(
        before, revision,
        "claim must not masquerade as projection revision"
    );
    assert_eq!(
        preclaim.generation_fixture(),
        final_receipt.generation_fixture()
    );
    assert_ne!(
        preclaim, final_receipt,
        "receipt checkpoint tracks same-revision claim"
    );
    publisher.refresh().await.unwrap();
    assert_eq!(gate.current().await.unwrap(), revision);
    let checkpoint = CloseCheckpoint {
        version: 1,
        witness: witness_sha.clone(),
        preclaim_revision: before,
        revision,
        preclaim,
        final_receipt,
        generation_manifest: hash(&ready),
    };
    let checkpoint_sha = seal(&root.join("close-checkpoint.json"), &checkpoint);
    assert_eq!(gemma.calls(), 0);
    assert_eq!(rag.counts(), (0, 0));
    if mode == Handoff::AfterKnown {
        // Terminal plus exact final checkpoint/current generation known;
        // hold all actual DB handles and lock until kernel kills process.
        send_pins(&witness_sha, &checkpoint_sha);
        lock.check();
        marker(&root, "kill-ready");
        std::future::pending::<()>().await;
        unreachable!("known terminal child resumed");
    }
    // No queue wake, no ACK. Explicit handle closure before process exit.
    drop(stage);
    drop(queue);
    drop(rx);
    drop(state);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(c);
    drop(db);
    lock.check();
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
    // Parent receives pins from the trusted child pipe, not from disk image.
    send_pins(&witness_sha, &checkpoint_sha);
    drop(lock);
}

/// Actual archive/profile/personal/URL-run/Gemma state, not just receipt.
async fn assert_no_text_effects(c: &Connection, id: i64) {
    let author = AUTHOR + id - A;
    for table in [
        "telegram_messages",
        "telegram_message_url_evidence",
        "telegram_message_url_evidence_runs",
        "telegram_message_embeddings_gemma2",
    ] {
        assert_eq!(
            count(
                c,
                &format!("SELECT count(*) FROM {table} WHERE chat_id=? AND message_id=?"),
                (CHAT, id)
            )
            .await,
            0,
            "uncommitted {table} effect"
        );
    }
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?",
            (author,)
        )
        .await,
        0
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=?",
            (author,)
        )
        .await,
        0
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
            (CHAT, author)
        )
        .await,
        0
    );
    for table in [
        "native_personal_word_counts",
        "native_personal_activity_days",
    ] {
        assert_eq!(
            count(
                c,
                &format!("SELECT count(*) FROM {table} WHERE chat_id=? AND user_id=?"),
                (CHAT, author)
            )
            .await,
            0,
            "uncommitted {table} effect"
        );
    }
}
async fn parent() {
    handoff(Handoff::Clean).await;
}
async fn handoff(mode: Handoff) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(root.join("fixture-marker"), MARKER).unwrap();
    marker(root, "owner.lock");
    let mut writer = child(root, mode.role());
    writer.wait_held(root).await;
    child(root, "probe").finish().await;
    marker(root, "continue");
    let stdout = if mode == Handoff::Clean {
        writer.finish().await
    } else {
        writer.kill_at_boundary(root).await
    };
    let proof_line = stdout
        .lines()
        .find_map(|s| s.split_once("DURABLE_PROOF ").map(|(_, tail)| tail))
        .expect("trusted child proof");
    let pins: Vec<_> = proof_line.split_whitespace().collect();
    assert_eq!(pins.len(), 2);
    // The writer is reaped; now the only cooperating owner can acquire.
    let lock = OwnerLock::acquire(root).unwrap();
    lock.check();
    let witness: Witness = load(&root.join("witness.json"), pins[0]);
    let checkpoint: CloseCheckpoint = load(&root.join("close-checkpoint.json"), pins[1]);
    let source = rag_empty::empty_inputs();
    let plan = checked_plan(&source);
    assert_eq!(witness.version, 14);
    assert_eq!(witness.plan, plan);
    assert_eq!(witness.source_receipt, source.receipt_sha);
    assert_eq!(witness.runtime_objects, runtime_digest());
    assert_eq!(witness.bot, BOT_ID);
    assert_eq!(witness.epoch, EPOCH);
    assert_eq!(
        witness.fixture_profile,
        "full66-selected-first-text-local-v8"
    );
    assert_eq!(
        serde_json::to_vec(&witness.pin).unwrap(),
        serde_json::to_vec(&source_pin(&source).await).unwrap()
    );
    assert_eq!(witness.activation.revision(), 0);
    assert_eq!(checkpoint.version, 1);
    assert_eq!(checkpoint.witness, pins[0]);
    assert_eq!(checkpoint.preclaim_revision, checkpoint.revision);
    assert!(
        checkpoint
            .revision
            .same_epoch_at_or_after(&witness.activation)
    );
    assert_eq!(
        checkpoint.preclaim.generation_fixture(),
        checkpoint.final_receipt.generation_fixture()
    );
    assert_ne!(checkpoint.preclaim, checkpoint.final_receipt);
    let ready = root.join("ready.json");
    assert_eq!(hash(&ready), checkpoint.generation_manifest);
    // Independently reread typed legacy/history from a fresh source copy.
    let source_copy = root.join("parent-source.db");
    copy_pair(&source.activated, &source_copy);
    {
        let db = database(&source_copy).await;
        let c = db.connect().unwrap();
        assert!(
            crate::db::inbox::selected_legacy_source_fixture(&c)
                .await
                .unwrap()
                == witness.legacy
        );
        assert_eq!(history(&c, plan).await, witness.history);
    }
    let original = root.join("owner.db");
    let image = owner_checkpoint::closed_image(&original);
    let stale = root.join("stale.db");
    let reopened = root.join("reopened.db");
    owner_checkpoint::install_closed_image(&stale, &image).unwrap();
    owner_checkpoint::install_closed_image(&reopened, &image).unwrap();
    assert!(
        owner_checkpoint::closed_image(&stale) == image,
        "negative clone not exact"
    );
    assert!(
        owner_checkpoint::closed_image(&reopened) == image,
        "positive clone not exact"
    );
    if mode == Handoff::AfterUnknown {
        // Trusted prior pin cannot authorize accepted writes. We inspect
        // only the exact copied hard-exit image, never restore old data.
        let db = database(&reopened).await;
        let c = db.connect().unwrap();
        assert!(witness.legacy.matches_unmarked_fixture(&c).await.unwrap());
        assert_eq!(history(&c, plan).await, witness.history);
        assert!(!checkpoint.final_receipt.matches_fixture(&c).await.unwrap());
        let observed = ReceiptCheckpoint::observed_digest_fixture(&c)
            .await
            .unwrap();
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (CHAT, A)
            )
            .await,
            1
        );
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=? AND phase='applied'",(BOT_ID,A)).await,1);
        let revision = count(
            &c,
            "SELECT revision FROM _anatase_native_search_revision_v1 WHERE singleton=1",
            (),
        )
        .await;
        assert!(revision > checkpoint.revision.revision());
        let error = readiness::reopen_verified_composed_projection_mode(
            proof(db.clone(), &witness),
            witness.pin.clone(),
            &root.join("generation"),
            &ready,
            MODE,
        )
        .await
        .err()
        .expect("stale generation reopened after unknown terminal");
        assert!(
            format!("{error:#}")
                .contains("native search revision changed before exact content verification"),
            "{error:#}"
        );
        let missing = root.join("absent-ready.json");
        assert!(
            readiness::reopen_verified_composed_projection_mode(
                proof(db.clone(), &witness),
                witness.pin.clone(),
                &root.join("generation"),
                &missing,
                MODE
            )
            .await
            .is_err()
        );
        assert!(!missing.exists());
        assert_eq!(hash(&ready), checkpoint.generation_manifest);
        assert_eq!(
            ReceiptCheckpoint::observed_digest_fixture(&c)
                .await
                .unwrap(),
            observed
        );
        assert_eq!(
            count(
                &c,
                "SELECT generation FROM telegram_ingress_owner WHERE bot_id=?",
                (BOT_ID,)
            )
            .await,
            checkpoint.final_receipt.generation_fixture()
        );
        assert_eq!(
            count(
                &c,
                "SELECT revision FROM _anatase_native_search_revision_v1 WHERE singleton=1",
                ()
            )
            .await,
            revision
        );
        assert!(witness.legacy.matches_unmarked_fixture(&c).await.unwrap());
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (CHAT, A)
            )
            .await,
            1
        );
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=? AND phase='applied'",(BOT_ID,A)).await,1);
        assert_eq!(history(&c, plan).await, witness.history);
        assert!(
            owner_checkpoint::closed_image(&original) == image,
            "original hard-exit image changed"
        );
        lock.check();
        rag_empty::audit_files(&source.receipt_path, &source.receipt);
        // Refusal only. No new pin or repair, no attempt to replay old data.
        return;
    }
    // Logical pre-claim snapshot ONLY on a disposable closed-image clone.
    // Restore precisely the admitted marker; the first claim consumed no
    // attempt and never advanced the search revision. No live-file copying.
    {
        let db = database(&stale).await;
        let c = db.connect().unwrap();
        assert!(checkpoint.final_receipt.matches_fixture(&c).await.unwrap());
        let missing = root.join("absent-ready.json");
        assert!(
            readiness::reopen_verified_composed_projection_mode(
                proof(db.clone(), &witness),
                witness.pin.clone(),
                &root.join("generation"),
                &missing,
                MODE
            )
            .await
            .is_err()
        );
        assert!(!missing.exists());
        assert!(checkpoint.final_receipt.matches_fixture(&c).await.unwrap());
        let claim_target = if mode == Handoff::BeforeTerminal {
            A
        } else {
            C
        };
        assert_eq!(c.execute("UPDATE telegram_ingress_receipt SET first_claimed=0,claim_generation=NULL,claim_serial=0,claim_open=0,phase='admitted',completed_at=NULL WHERE bot_id=? AND update_id=? AND phase='claimed' AND first_claimed=1 AND claim_serial=1 AND claim_generation=1",(BOT_ID,claim_target)).await.unwrap(),1);
        assert!(checkpoint.preclaim.matches_fixture(&c).await.unwrap());
        assert_eq!(history(&c, plan).await, witness.history);
        assert!(!checkpoint.final_receipt.matches_fixture(&c).await.unwrap());
        let publisher = readiness::reopen_verified_composed_projection_mode(
            proof(db.clone(), &witness),
            witness.pin.clone(),
            &root.join("generation"),
            &ready,
            MODE,
        )
        .await
        .unwrap();
        let reader = publisher.open_revision_current().await.unwrap();
        let gate = reader.qualified_writer_gate(CHAT).await.unwrap();
        assert_eq!(gate.current().await.unwrap(), checkpoint.revision);
        let (cfg, _rag, _gemma, _voice) =
            super::selected_text_v7::selected_full66_local_config().await;
        let state = fresh_state(cfg)
            .await
            .with_staged_native_cursed_unified_ingress_durable_at(&reader, CHAT, Utc::now)
            .await
            .unwrap();
        let (queue, _rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
        let error = state
            .archive_ingress
            .open_selected_text_v8_fixture(
                &state,
                &queue,
                EPOCH,
                witness.legacy,
                Some(&checkpoint.final_receipt),
            )
            .await
            .err()
            .expect("stale same-revision receipt admitted");
        assert!(format!("{error:#}").contains("durable receipt checkpoint mismatch"));
        assert!(
            checkpoint.preclaim.matches_fixture(&c).await.unwrap(),
            "refusal mutated stale receipt"
        );
        assert_eq!(gate.current().await.unwrap(), checkpoint.revision);
        assert_eq!(history(&c, plan).await, witness.history);
    }
    lock.check();
    // Positive exact closed process image; verify before changing generation.
    let db = database(&reopened).await;
    let c = db.connect().unwrap();
    assert!(checkpoint.final_receipt.matches_fixture(&c).await.unwrap());
    assert_eq!(history(&c, plan).await, witness.history);
    if mode == Handoff::BeforeTerminal {
        // The parent killed after real effects were applied inside the
        // uncommitted transaction. Recovery must retain claim but no effects.
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=? AND phase='claimed' AND claim_generation=1 AND claim_serial=1",(BOT_ID,A)).await,1);
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=? AND status='pending' AND attempts=0",(BOT_ID,A)).await,1);
        for id in [A, B, C] {
            assert_no_text_effects(&c, id).await;
        }
    }
    let publisher = readiness::reopen_verified_composed_projection_mode(
        proof(db.clone(), &witness),
        witness.pin.clone(),
        &root.join("generation"),
        &ready,
        MODE,
    )
    .await
    .unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    let gate = reader.qualified_writer_gate(CHAT).await.unwrap();
    assert_eq!(gate.current().await.unwrap(), checkpoint.revision);
    let (cfg, rag, gemma, _voice) = super::selected_text_v7::selected_full66_local_config().await;
    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_ingress_durable_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let repo = &state.archive_ingress;
    let stage = repo
        .open_selected_text_v8_fixture(
            &state,
            &queue,
            EPOCH,
            witness.legacy,
            Some(&checkpoint.final_receipt),
        )
        .await
        .unwrap();
    assert!(
        repo.open_selected_text_v8_fixture(
            &state,
            &queue,
            EPOCH,
            witness.legacy,
            Some(&checkpoint.final_receipt)
        )
        .await
        .is_err()
    );
    let pending = if mode == Handoff::BeforeTerminal {
        assert_eq!(
            repo.preadmit_selected_text_v8_fixture(&state, &queue, &stage, &update(A))
                .await
                .unwrap(),
            Preadmission::ExistingPending
        );
        let before = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
            .await
            .unwrap();
        assert_eq!(before.queued, 0, "rolled-back author must not appear");
        vec![(A, 1), (B, 0), (C, 0)]
    } else {
        assert_eq!(
            repo.preadmit_selected_text_v8_fixture(&state, &queue, &stage, &update(A))
                .await
                .unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(stage.claim(&update(A)).await.unwrap().is_none());
        assert_eq!(
            gate.current().await.unwrap(),
            checkpoint.revision,
            "terminal replay changed source"
        );
        vec![(B, 0), (C, 1)]
    };
    for (id, attempts) in pending {
        let claim = stage.claim(&update(id)).await.unwrap().unwrap();
        assert_eq!(claim.attempts, attempts);
        repo.complete_selected_text_v8_fixture(&state, &queue, &stage, &claim, &update(id), false)
            .await
            .unwrap();
        assert!(stage.claim(&update(id)).await.unwrap().is_none());
    }
    let page = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(page.queued, 1);
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, AUTHOR))
    );
    for id in [A, B, C] {
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (CHAT, id)
            )
            .await,
            1
        );
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=? AND phase='applied'",(BOT_ID,id)).await,1);
    }
    let end = stage.receipt_checkpoint_v8().await.unwrap();
    assert_eq!(
        end.generation_fixture(),
        checkpoint.final_receipt.generation_fixture() + 1
    );
    assert_ne!(end, checkpoint.final_receipt);
    assert_eq!(history(&c, plan).await, witness.history);
    assert!(gate.current().await.unwrap().revision() > checkpoint.revision.revision());
    assert_eq!(gemma.calls(), 0);
    assert_eq!(rag.counts(), (0, 0));
    // Original closed child image never mutated; only positive clone changed.
    assert!(
        owner_checkpoint::closed_image(&original) == image,
        "original closed child image changed"
    );
    lock.check();
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}
