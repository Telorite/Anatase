//! Nonempty independently audited corrective v3, actual scoped history
//! provider worker alongside the same revision/personal archive owner.
//! Scope is the original history discussion, not relabelled fixture rows.
use super::*;
use crate::{
    db::{personal_words::ComposedPersonalMode, telegram::TursoArchiveRepository},
    features::{
        memory::service::native_history::tests::exercise_composed_imported_history,
        search_turso::readiness::{self, ProjectionMode, ShadowPin},
    },
};

const RAG_SCOPE: i64 = -1004244;
const MODE: ProjectionMode = ProjectionMode::Composed(ComposedPersonalMode::RagActivityV1);

#[test]
#[ignore = "requires independent corrective v3 receipt + disposable PG lexical oracle + local RAG wire"]
fn actual_corrective_v3_composed_rag_owner_nonempty_restart() {
    run_on_stack(run);
}

async fn run() {
    let (source, activated, hashes, expected, mut plan, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
    let floors = expected_floors(&expected);
    let rag = NativeRagFloors {
        parent: floors["post_comment_jobs"],
        history: floors["post_history_entries"],
    };
    assert_eq!(
        rag,
        NativeRagFloors {
            parent: 18,
            history: 10
        }
    );
    plan.rag = Some(rag);
    assert_eq!(plan.tables().len(), 22);
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    let projected = dir.path().join("rag-owner.db");
    copy_pair(&activated, &copy);
    {
        let db = database(&copy).await;
        let conn = db.connect().unwrap();
        let mut rows = conn.query("SELECT DISTINCT j.discussion_chat_id FROM post_history_entries h JOIN post_comment_jobs j ON j.id=h.post_comment_job_id",()).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            RAG_SCOPE
        );
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        create_projection(&conn, &projected, plan, &expected).await;
    }
    let native = database(&projected).await;
    let proof = AuditedProjectionProof::from_durable_witness(
        native.clone(),
        plan,
        origin.snapshot.clone(),
        0,
        RAG_SCOPE,
        origin.receipt_sha.clone(),
    );
    assert!(
        AuditedProjectionProof::from_durable_witness(
            native.clone(),
            plan,
            origin.snapshot.clone(),
            0,
            CHAT,
            origin.receipt_sha.clone()
        )
        .validate_initial()
        .await
        .is_err()
    );
    proof.validate_initial().await.unwrap();
    let pin = ShadowPin {
        instance_id: "composed-rag-nonempty".into(),
        scope_chat_id: RAG_SCOPE,
        snapshot_id: origin.snapshot,
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("generations");
    std::fs::create_dir(&out).unwrap();
    let ready = dir.path().join("ready.json");
    let witness = dir.path().join("witness.json");
    let receipt_bytes =
        std::fs::read(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT").unwrap()).unwrap();
    for wrong in [
        ProjectionMode::Plain,
        ProjectionMode::Composed(ComposedPersonalMode::WordsV1),
        ProjectionMode::Composed(ComposedPersonalMode::ActivityV2),
    ] {
        let wrong_proof = AuditedProjectionProof::from_durable_witness(
            native.clone(),
            plan,
            pin.snapshot_id.clone(),
            0,
            RAG_SCOPE,
            origin.receipt_sha.clone(),
        );
        assert!(
            readiness::activate_verified_projection_mode(
                wrong_proof,
                pin.clone(),
                &out,
                &ready,
                wrong
            )
            .await
            .is_err()
        );
        assert!(!ready.exists());
    }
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
    assert!(envelope["plan"].get("rag_source").is_none());
    assert_eq!(envelope["plan"]["rag"], json!({"parent":18,"history":10}));
    let reader = publisher.open_revision_current().await.unwrap();
    let revision = gate.current().await.unwrap();
    exercise_composed_imported_history(&reader, &native, RAG_SCOPE, rag).await;
    assert_eq!(
        gate.current().await.unwrap(),
        revision,
        "RAG-only writes must not advance message search projection"
    );
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        RAG_SCOPE,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.unwrap(),
        plan.gemma_generation_floor.unwrap(),
    )
    .await
    .unwrap();
    let mut cfg = config();
    cfg.discussion_chat_id = RAG_SCOPE;
    cfg.community.chats.get_mut("main").unwrap().id = RAG_SCOPE;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    let m:Message=serde_json::from_value(json!({"message_id":992002,"date":1767225600,"chat":{"id":RAG_SCOPE,"type":"supergroup","title":"synthetic"},"from":{"id":998601,"is_bot":false,"first_name":"synthetic"},"text":"RAG owner archive fixture"})).unwrap();
    archive
        .persist_incoming(&m, &cfg, Some(992002))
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
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &witness_sha,
            &origin.receipt_sha,
            &receipt_bytes,
            ProjectionMode::Composed(ComposedPersonalMode::ActivityV2)
        )
        .await
        .is_err()
    );
    let reopened = readiness::reopen_durable_projection_mode(
        native.clone(),
        pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
        &origin.receipt_sha,
        &receipt_bytes,
        MODE,
    )
    .await
    .unwrap();
    let reopened_reader = reopened.open_revision_current().await.unwrap();
    let rebound = reopened_reader
        .qualified_writer_gate(RAG_SCOPE)
        .await
        .unwrap();
    assert_eq!(rebound.current().await.unwrap(), last);
    assert!(crate::features::memory::service::native_history::TursoHistoryRepository::from_revision_reader_with_clock(&reopened_reader,RAG_SCOPE,rag.parent,rag.history,Utc::now).await.is_ok());
    let conn = native.connect().unwrap();
    conn.execute(
        "CREATE INDEX fixture_bad_history_index ON post_history_entries(summary)",
        (),
    )
    .await
    .unwrap();
    assert!(rebound.current().await.is_err());
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
}
