//! Independent fresh empty Cursed-shaped source. No relabelling or removal
//! of old nonempty fixture rows, no startup/provider authorization.
use super::*;
use crate::{
    db::{personal_words::ComposedPersonalMode, telegram::TursoArchiveRepository},
    features::{
        memory::service::native_history::tests::exercise_composed_empty_history,
        search_turso::readiness::{self, ProjectionMode, ShadowPin},
    },
};

const RECEIPT_SHA: &str = "fb4654d057e0064d06d0afba5c966e53659759e2ed3e0e7db2a6c94850e038b8";
const SNAPSHOT: &str = "9cc1a5a22dbe4d8a2eb069ebdb5ea46a24178db9fc8153df78efc9c4d442b595";
const MODE: ProjectionMode = ProjectionMode::Composed(ComposedPersonalMode::RagActivityV1);

#[test]
#[ignore = "requires independent empty RAG storage receipt, disposable PG lexical oracle and local RAG wire"]
fn actual_cursed_empty_rag_composed_v6_idle_then_fixture_restart() {
    run_on_stack(run);
}

pub(super) fn audit_files(path: &Path, receipt: &Json) {
    assert_eq!(hash(path), RECEIPT_SHA);
    let root = path.parent().unwrap();
    for (name, sha) in receipt["files"].as_object().unwrap() {
        assert_eq!(
            hash(&root.join(name)),
            sha.as_str().unwrap(),
            "changed audited empty source artifact: {name}"
        );
    }
}

pub(super) struct EmptyInputs {
    pub(super) receipt_path: PathBuf,
    pub(super) receipt_bytes: Vec<u8>,
    pub(super) receipt: Json,
    pub(super) source: PathBuf,
    pub(super) activated: PathBuf,
    pub(super) expected: Json,
    pub(super) plan: NativeProjectionPlan,
    pub(super) receipt_sha: &'static str,
    pub(super) snapshot: &'static str,
}

pub(super) fn empty_inputs() -> EmptyInputs {
    let receipt_path = PathBuf::from(
        std::env::var("ANATASE_CURSED_EMPTY_RAG_STORAGE_RECEIPT")
            .expect("independent empty RAG receipt"),
    );
    let receipt_bytes = std::fs::read(&receipt_path).unwrap();
    let receipt: Json = serde_json::from_slice(&receipt_bytes).unwrap();
    audit_files(&receipt_path, &receipt);
    let root = receipt_path.parent().unwrap();
    let source = root.join("final-target.db");
    let activated = root.join("floor-only-copy.db");
    let expected: Json = serde_json::from_slice(
        &std::fs::read(root.join("cursed-empty-rag-fixture-expected.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(expected_rows(&expected).values().sum::<usize>(), 251);
    assert_eq!(expected_rows(&expected).len(), 66);
    let floors = expected_floors(&expected);
    let rag = NativeRagFloors {
        parent: floors["post_comment_jobs"],
        history: floors["post_history_entries"],
    };
    assert_eq!(
        rag,
        NativeRagFloors {
            parent: 1,
            history: 1
        }
    );
    for table in ["post_comment_jobs", "post_history_entries"] {
        assert_eq!(expected["table_counts"][table], 0);
        assert!(
            expected["source_sequence_floors"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["table"] == table
                    && row["column"] == "id"
                    && row["last_value"] == 1
                    && row["is_called"] == false)
        );
    }
    let plan = NativeProjectionPlan {
        archive: NativeArchiveFloors {
            message: floors["telegram_messages"],
            edit: floors["telegram_message_edits"],
            reaction: floors["telegram_message_reactions"],
            member: floors["telegram_chat_member_events"],
        },
        qr_revision_floor: Some(floors["telegram_qr_scan_jobs"]),
        gemma_generation_floor: Some(11),
        voice_queue_floor: Some(floors["voice_transcription_jobs"]),
        voice_epoch: NativeVoiceProjectionEpoch::DocumentV3,
        topword_reply_intents: false,
        stats_reply_pages: false,
        rag: Some(rag),
        rag_source: NativeRagSource::CursedEmptyFixtureV1,
        profile_observation_floor: None,
        shadow_queue_floor: None,
        passive_historical: false,
        shadow_observation_retention: false,
        ingress_receipt_v7: false,
        ingress_receipt_v8: false,
        ingress_receipt_v9: false,
        ingress_receipt_v10: false,
        ingress_receipt_v11: false,
        ingress_receipt_v12: false,
    };
    assert_eq!(plan.tables().len(), 22);
    readiness::verify_composition_receipt(&receipt_bytes, RECEIPT_SHA, plan, SNAPSHOT, 0).unwrap();
    assert!(
        readiness::verify_composition_receipt(
            &receipt_bytes,
            RECEIPT_SHA,
            NativeProjectionPlan {
                rag_source: NativeRagSource::CorrectiveV3,
                ..plan
            },
            SNAPSHOT,
            0
        )
        .is_err()
    );
    assert!(
        readiness::verify_composition_receipt(
            &receipt_bytes,
            RECEIPT_SHA,
            plan,
            &"a".repeat(64),
            0
        )
        .is_err()
    );
    let prior = std::fs::read(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT").unwrap()).unwrap();
    assert!(
        readiness::verify_composition_receipt(&prior, CORRECTIVE_V3_RECEIPT_SHA, plan, SNAPSHOT, 0)
            .is_err()
    );
    EmptyInputs {
        receipt_path,
        receipt_bytes,
        receipt,
        source,
        activated,
        expected,
        plan,
        receipt_sha: RECEIPT_SHA,
        snapshot: SNAPSHOT,
    }
}

/// The old source is checked independently and contributes only its exact
/// common schema/floor shape. New content is never accepted under the old pin.
pub(super) fn terminal_legacy_inputs() -> EmptyInputs {
    use crate::db::native_stage::terminal_legacy_fixture as terminal;
    let old = empty_inputs();
    let (receipt_path, receipt_bytes, receipt) = terminal::verify().unwrap();
    let root = receipt_path.parent().unwrap().join("result");
    let expected: Json = serde_json::from_slice(
        &std::fs::read(root.join("cursed-terminal-legacy-fixture-expected.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(expected_rows(&expected), expected_rows(&old.expected));
    assert_eq!(expected_floors(&expected), expected_floors(&old.expected));
    assert_ne!(receipt_bytes, old.receipt_bytes);
    assert!(
        readiness::verify_composition_receipt(
            &receipt_bytes,
            terminal::RECEIPT_SHA,
            old.plan,
            terminal::SNAPSHOT,
            0
        )
        .is_err()
    );
    let mut plan = old.plan;
    plan.rag_source = NativeRagSource::CursedTerminalLegacyFixtureV1;
    plan.profile_observation_floor = Some(51);
    plan.shadow_queue_floor = Some(expected_floors(&expected)["telegram_url_shadow_refresh_jobs"]);
    plan.passive_historical = true;
    plan.shadow_observation_retention = true;
    plan.ingress_receipt_v12 = true;
    assert!(plan.full_cursed_fixture());
    assert!(
        NativeProjectionPlan {
            ingress_receipt_v12: false,
            ingress_receipt_v11: true,
            ..plan
        }
        .objects()
        .is_err()
    );
    assert!(
        plan.validate_shadow_queue_receipt(terminal::RECEIPT_SHA, old.snapshot, 0)
            .is_err()
    );
    assert!(
        plan.validate_shadow_queue_receipt(terminal::RECEIPT_SHA, terminal::SNAPSHOT, 1)
            .is_err()
    );
    plan.validate_shadow_queue_receipt(terminal::RECEIPT_SHA, terminal::SNAPSHOT, 0)
        .unwrap();
    assert!(
        plan.validate_shadow_queue_receipt(old.receipt_sha, old.snapshot, 0)
            .is_err()
    );
    assert!(
        NativeProjectionPlan {
            rag_source: NativeRagSource::CursedEmptyFixtureV1,
            ..plan
        }
        .validate_shadow_queue_receipt(terminal::RECEIPT_SHA, terminal::SNAPSHOT, 0)
        .is_err()
    );
    assert!(
        readiness::verify_composition_receipt(
            &receipt_bytes,
            terminal::RECEIPT_SHA,
            plan,
            terminal::SNAPSHOT,
            0
        )
        .is_err()
    );
    EmptyInputs {
        receipt_path,
        receipt_bytes,
        receipt,
        source: root.join("final-target.db"),
        activated: root.join("floor-only-copy.db"),
        expected,
        plan,
        receipt_sha: terminal::RECEIPT_SHA,
        snapshot: terminal::SNAPSHOT,
    }
}

async fn run() {
    let EmptyInputs {
        receipt_path,
        receipt_bytes,
        receipt,
        source,
        activated,
        expected,
        plan,
        ..
    } = empty_inputs();
    let rag = plan.rag.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    let projected = dir.path().join("empty-owner.db");
    copy_pair(&activated, &copy);
    {
        let db = database(&copy).await;
        let conn = db.connect().unwrap();
        for table in ["post_comment_jobs", "post_history_entries"] {
            assert!(read_rows(&conn, table).await.is_empty());
        }
        create_projection(&conn, &projected, plan, &expected).await;
    }
    let native = database(&projected).await;
    let proof = AuditedProjectionProof::from_durable_witness(
        native.clone(),
        plan,
        SNAPSHOT.into(),
        0,
        CHAT,
        RECEIPT_SHA.into(),
    );
    proof.validate_initial().await.unwrap();
    assert!(
        AuditedProjectionProof::from_durable_witness(
            native.clone(),
            plan,
            SNAPSHOT.into(),
            0,
            -100888888,
            RECEIPT_SHA.into()
        )
        .validate_initial()
        .await
        .is_err()
    );
    let pin = ShadowPin {
        instance_id: "cursed-empty-rag-owner".into(),
        scope_chat_id: CHAT,
        snapshot_id: SNAPSHOT.into(),
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("generations");
    std::fs::create_dir(&out).unwrap();
    let ready = dir.path().join("ready.json");
    let witness = dir.path().join("witness.json");
    let (publisher, gate) =
        readiness::activate_verified_projection_mode(proof, pin.clone(), &out, &ready, MODE)
            .await
            .unwrap();
    publisher.refresh().await.unwrap();
    let witness_sha =
        readiness::seal_projection_witness_mode(&pin, &publisher, &receipt_bytes, &witness, MODE)
            .await
            .unwrap();
    let envelope: Json = serde_json::from_slice(&std::fs::read(&witness).unwrap()).unwrap();
    assert_eq!(envelope["version"], 6);
    assert_eq!(envelope["plan"]["rag_source"], "cursed_empty_fixture_v1");
    assert_eq!(envelope["plan"]["rag"], json!({"parent":1,"history":1}));
    let reader = publisher.open_revision_current().await.unwrap();
    let revision = gate.current().await.unwrap();
    exercise_composed_empty_history(&reader, &native, CHAT, rag).await;
    assert_eq!(gate.current().await.unwrap(), revision);
    {
        let conn = native.connect().unwrap();
        let changed = AuditedProjectionProof::from_durable_witness(
            native.clone(),
            plan,
            SNAPSHOT.into(),
            0,
            CHAT,
            RECEIPT_SHA.into(),
        );
        // Test the explicit source row gate even though the joint activation
        // has already added schema objects: this is not just generic DDL refusal.
        assert!(changed.validate_rag_floors(&conn, true).await.is_err());
        changed.validate_rag_floors(&conn, false).await.unwrap();
    }
    // Runtime rows now exist: a new activation must not pass the fresh-empty proof.
    assert!(
        AuditedProjectionProof::from_durable_witness(
            native.clone(),
            plan,
            SNAPSHOT.into(),
            0,
            CHAT,
            RECEIPT_SHA.into()
        )
        .validate_initial()
        .await
        .is_err()
    );
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.unwrap(),
        plan.gemma_generation_floor.unwrap(),
    )
    .await
    .unwrap();
    let m:Message=serde_json::from_value(json!({"message_id":992102,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"synthetic"},"from":{"id":998601,"is_bot":false,"first_name":"synthetic"},"text":"empty RAG owner archive fixture"})).unwrap();
    archive
        .persist_incoming(&m, &config(), Some(992102))
        .await
        .unwrap();
    assert!(gate.current().await.unwrap().revision() > revision.revision());
    assert!(publisher.open_revision_current().await.is_err());
    publisher.refresh().await.unwrap();
    let last = gate.current().await.unwrap();
    drop(archive);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(native);
    let native = database(&projected).await;
    for wrong in [
        ProjectionMode::Composed(ComposedPersonalMode::ReactionV3),
        ProjectionMode::Composed(ComposedPersonalMode::ActivityV2),
    ] {
        assert!(
            readiness::reopen_durable_projection_mode(
                native.clone(),
                pin.clone(),
                &out,
                &ready,
                &witness,
                &witness_sha,
                RECEIPT_SHA,
                &receipt_bytes,
                wrong
            )
            .await
            .is_err()
        );
    }
    let reopened = readiness::reopen_durable_projection_mode(
        native.clone(),
        pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
        RECEIPT_SHA,
        &receipt_bytes,
        MODE,
    )
    .await
    .unwrap();
    let reopened_reader = reopened.open_revision_current().await.unwrap();
    let rebound = reopened_reader.qualified_writer_gate(CHAT).await.unwrap();
    assert_eq!(rebound.current().await.unwrap(), last);
    assert!(crate::features::memory::service::native_history::TursoHistoryRepository::from_revision_reader_with_clock(&reopened_reader,CHAT,1,1,Utc::now).await.is_ok());
    let conn = native.connect().unwrap();
    assert_eq!(sequence_floor(&conn, "post_comment_jobs").await, 2);
    assert_eq!(sequence_floor(&conn, "post_history_entries").await, 2);
    assert_eq!(read_rows(&conn, "post_comment_jobs").await.len(), 1);
    assert_eq!(read_rows(&conn, "post_history_entries").await.len(), 1);
    drop(conn);
    assert!(source.is_file());
    audit_files(&receipt_path, &receipt);
}
