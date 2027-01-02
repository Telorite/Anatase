//! Exact full66 source + separately authored v7 test-only runtime receipts.
use super::*;
use crate::db::inbox::Preadmission;
use crate::features::user_profiles::enrichment::{
    drain_selected_profile_recovery_fixture, recover_selected_profile_page,
    selected_profile_recovery_queue_fixture,
};
const TEXT: i64 = 1_999_990;
const AUTHOR: i64 = 1_999_991;

#[test]
#[ignore = "requires independent full66 source receipt and isolated PG lexical profile"]
fn actual_cursed_full66_selected_text_v7_atomic_receipt() {
    run_on_stack(run);
}

async fn effects(c: &Connection) -> [i64; 8] {
    [
        count(c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,TEXT)).await,
        count(c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?",(AUTHOR,)).await,
        count(c,"SELECT count(*) FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(CHAT,AUTHOR)).await,
        count(c,"SELECT count(*) FROM native_personal_word_counts WHERE chat_id=? AND user_id=?",(CHAT,AUTHOR)).await,
        count(c,"SELECT count(*) FROM native_personal_activity_days WHERE chat_id=? AND user_id=?",(CHAT,AUTHOR)).await,
        count(c,"SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=?",(CHAT,TEXT)).await,
        count(c,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=? AND status='pending' AND claim_generation=0",(CHAT,TEXT)).await,
        count(c,"SELECT count(*) FROM telegram_ingress_receipt WHERE update_id=? AND phase='applied'",(TEXT,)).await,
    ]
}
async fn legacy_rows(c: &Connection) -> Vec<Vec<Value>> {
    let mut query = c
        .query(
            "SELECT * FROM telegram_update_inbox WHERE update_id<? ORDER BY bot_id,update_id",
            (TEXT,),
        )
        .await
        .unwrap();
    let mut rows = Vec::new();
    while let Some(row) = query.next().await.unwrap() {
        rows.push(
            (0..row.column_count())
                .map(|i| row.get_value(i).unwrap())
                .collect(),
        );
    }
    rows
}
/// Same reviewed synthetic profile in each process; mock transport addresses
/// are ephemeral and no real provider or ordinary startup is authorized.
pub(super) async fn selected_full66_local_config() -> (
    crate::config::Config,
    CursedRagFixture,
    CursedGemmaFixture,
    crate::features::voice::pipeline::CursedVoiceFixture,
) {
    let rag = CursedRagFixture::start().await;
    let gemma = CursedGemmaFixture::start().await;
    let voice = crate::features::voice::pipeline::CursedVoiceFixture::start(CHAT, BOT_ID).await;
    let mut cfg = personal_config();
    rag.configure(&mut cfg);
    gemma.configure(&mut cfg);
    cfg.voice.enabled = true;
    cfg.voice.auto_transcribe = false;
    cfg.voice.asr_provider = "gemini".into();
    cfg.voice.asr_model = "fixture-gemini".into();
    cfg.voice.asr_shadow_model = "fixture-groq".into();
    cfg.voice.asr_shadow_enabled = false;
    cfg.voice.send_full_file = true;
    cfg.community.voice.enabled = true;
    cfg.community.voice.private_enabled = false;
    cfg.community.chats.get_mut("main").unwrap().voice = true;
    voice.configure(&mut cfg);
    cfg.community.instance.id = "fixture-a".into();
    cfg.source_channel_id = 0;
    cfg.community.first_comment.routes.clear();
    cfg.community.moderation.decision.sticker_embeddings_enabled = false;
    cfg.community.moderation.decision.avatar_enabled = false;
    cfg.community.moderation.qr_evidence_enabled = false;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    (cfg, rag, gemma, voice)
}
async fn run() {
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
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
    plan.ingress_receipt_v7 = true;
    plan.validate_shadow_queue_receipt(source.receipt_sha, source.snapshot, 0)
        .unwrap();
    assert_eq!(plan.tables().len(), 66);
    assert!(!plan.tables().contains("telegram_ingress_receipt"));
    assert!(
        !plan
            .objects()
            .unwrap()
            .keys()
            .any(|(_, name)| name.starts_with("telegram_ingress_"))
    );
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
    let dir = tempfile::tempdir().unwrap();
    let copied = dir.path().join("activated.db");
    let projected = dir.path().join("selected-v7.db");
    copy_pair(&source.activated, &copied);
    let expected_legacy = {
        let db = database(&copied).await;
        let conn = db.connect().unwrap();
        let pin = crate::db::inbox::selected_legacy_source_fixture(&conn)
            .await
            .unwrap();
        assert_eq!(
            create_projection(&conn, &projected, plan, &source.expected).await,
            251
        );
        pin
    };
    let db = database(&projected).await;
    let c = db.connect().unwrap();
    let old_plan = NativeProjectionPlan {
        ingress_receipt_v7: false,
        ingress_receipt_v8: false,
        ingress_receipt_v9: false,
        ingress_receipt_v10: false,
        ingress_receipt_v11: false,
        ingress_receipt_v12: false,
        ..plan
    };
    assert!(old_plan.validate_relations(&c).await.is_err());
    let legacy = legacy_rows(&c).await;
    assert_eq!(legacy.len(), 4);
    let initial_observations = row_bag(&c, "telegram_profile_identity_observations").await;
    let initial_intents = row_bag(&c, "telegram_profile_refresh_intents").await;
    let initial_qr = row_bag(&c, "telegram_qr_scan_jobs").await;
    let initial_clock = row_bag(&c, "telegram_gemma2_claim_clock").await;
    let initial_historical = plan.full_cursed_historical_tables();
    let mut bags = Vec::new();
    for name in initial_historical {
        bags.push((name, row_bag(&c, name).await));
    }
    assert_eq!(
        count(&c, "SELECT count(*) FROM telegram_ingress_owner", ()).await,
        0
    );
    assert_eq!(
        count(&c, "SELECT count(*) FROM telegram_ingress_receipt", ()).await,
        0
    );
    let proof = AuditedProjectionProof::from_durable_witness(
        db,
        plan,
        source.snapshot.into(),
        0,
        CHAT,
        source.receipt_sha.into(),
    );
    proof.validate_initial().await.unwrap();
    let mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedIngressV1);
    let pin = ShadowPin {
        instance_id: "fixture-a".into(),
        scope_chat_id: CHAT,
        snapshot_id: source.snapshot.into(),
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("generation");
    std::fs::create_dir(&out).unwrap();
    let ready = dir.path().join("ready.json");
    assert!(
        readiness::activate_verified_projection_mode(
            proof.clone(),
            pin.clone(),
            &out,
            &ready,
            ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedV1)
        )
        .await
        .is_err()
    );
    let (publisher, gate) =
        readiness::activate_verified_projection_mode(proof, pin.clone(), &out, &ready, mode)
            .await
            .unwrap();
    publisher.refresh().await.unwrap();
    let witness = dir.path().join("witness.json");
    assert!(
        readiness::seal_projection_witness_mode(
            &pin,
            &publisher,
            &source.receipt_bytes,
            &witness,
            mode
        )
        .await
        .is_err()
    );
    assert!(!witness.exists());
    let reader = publisher.open_revision_current().await.unwrap();
    let (cfg, rag, gemma, _voice) = selected_full66_local_config().await;
    plan.require_shadow_retention_profile(&cfg, CHAT).unwrap();
    assert!(
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_ingress_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let repo = &state.archive_ingress;
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let (foreign, _rx) = ProfileRefreshQueue::new(4);
    assert!(
        repo.open_selected_text_v7_fixture(&state, &foreign, [7; 32], expected_legacy)
            .await
            .is_err()
    );
    let before = gate.current().await.unwrap();
    let cookie = count(&c, "PRAGMA schema_version", ()).await;
    let stage = repo
        .open_selected_text_v7_fixture(&state, &queue, [7; 32], expected_legacy)
        .await
        .unwrap();
    assert!(
        repo.open_selected_text_v7_fixture(&state, &queue, [7; 32], expected_legacy)
            .await
            .is_err()
    );
    let url = "https://example.invalid/path";
    let mut payload = message(TEXT, AUTHOR, &format!("selectedreceipt {url}"));
    payload["message"]["entities"] = json!([{"type":"url","offset":16,"length":url.len()}]);
    let update: teloxide::types::Update = serde_json::from_value(payload.clone()).unwrap();
    let mut old = payload.clone();
    old["update_id"] = json!(1);
    let old = serde_json::from_value(old).unwrap();
    assert!(
        repo.preadmit_selected_text_v7_fixture(&state, &queue, &stage, &old)
            .await
            .is_err()
    );
    let command = serde_json::from_value(message(TEXT + 1, AUTHOR, "/ping")).unwrap();
    assert!(
        repo.preadmit_selected_text_v7_fixture(&state, &queue, &stage, &command)
            .await
            .is_err()
    );
    assert_eq!(
        repo.preadmit_selected_text_v7_fixture(&state, &queue, &stage, &update)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let mut duplicate = payload.clone();
    duplicate["update_id"] = json!(TEXT + 1);
    let duplicate = serde_json::from_value(duplicate).unwrap();
    assert!(
        repo.preadmit_selected_text_v7_fixture(&state, &queue, &stage, &duplicate)
            .await
            .is_err()
    );
    assert_eq!(effects(&c).await, [0; 8]);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=?",
            (AUTHOR,)
        )
        .await,
        0
    );
    let claim = stage.claim(&update).await.unwrap().unwrap();
    assert_eq!(claim.attempts, 0);
    assert!(
        repo.complete_selected_text_v7_fixture(&state, &queue, &stage, &claim, &update, true)
            .await
            .is_err()
    );
    assert_eq!(effects(&c).await, [0; 8]);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=?",
            (AUTHOR,)
        )
        .await,
        0
    );
    assert_eq!(gate.current().await.unwrap(), before);
    assert_eq!(
        row_bag(&c, "telegram_profile_identity_observations").await,
        initial_observations
    );
    assert_eq!(legacy_rows(&c).await, legacy);
    repo.complete_selected_text_v7_fixture(&state, &queue, &stage, &claim, &update, false)
        .await
        .unwrap();
    let applied = effects(&c).await;
    assert_eq!(&applied[..3], &[1, 1, 1]);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=? AND source='user_update' AND is_active=1",(AUTHOR,)).await,1);
    assert!(applied[3] > 0);
    assert_eq!(&applied[4..], &[1, 1, 1, 1]);
    assert!(gate.current().await.unwrap().revision() > before.revision());
    assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
    assert_eq!(
        repo.preadmit_selected_text_v7_fixture(&state, &queue, &stage, &update)
            .await
            .unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(stage.claim(&update).await.unwrap().is_none());
    assert!(
        repo.complete_selected_text_v7_fixture(&state, &queue, &stage, &claim, &update, false)
            .await
            .is_err()
    );
    assert_eq!(effects(&c).await, applied);
    assert_eq!(legacy_rows(&c).await, legacy);
    assert_eq!(
        row_bag(&c, "telegram_profile_refresh_intents").await,
        initial_intents
    );
    assert_eq!(row_bag(&c, "telegram_qr_scan_jobs").await, initial_qr);
    assert_eq!(
        row_bag(&c, "telegram_gemma2_claim_clock").await,
        initial_clock
    );
    // PG save_message → upsert_user_profile and the native observe_user
    // write profile + user_update alias only. The named observation belongs
    // to the separate chat_fetched profile refresh commit, never this receipt.
    assert_eq!(
        row_bag(&c, "telegram_profile_identity_observations").await,
        initial_observations
    );
    for (name, bag) in &bags {
        assert_eq!(&row_bag(&c, name).await, bag, "historical relation {name}");
    }
    // No dispatch wake was issued. Existing real persisted-author scan
    // recovers the commit alone; no moderation intent or new queue ledger.
    let page = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(page.queued, 1);
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, AUTHOR))
    );
    // The deterministic held queue proved the lost wake. Now consume only
    // this same persisted author with the actual selected worker and real
    // typed local getChat response, through the same owner delivery gate.
    drop(rx);
    drop(queue);
    let (bot, calls, task) = super::profile_recovery::start_profile_recovery_mock().await;
    let mut workers = WorkerSupervisor::new();
    let queue = spawn_selected_staged_profile_refresh_workers(&mut workers, bot, &state).unwrap();
    let page = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(page.queued, 1);
    tokio::time::timeout(std::time::Duration::from_secs(20),async {
        loop {
            if count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=? AND observation_id>=51",(AUTHOR,)).await == 1 { break; }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }).await.unwrap();
    let after_observations = row_bag(&c, "telegram_profile_identity_observations").await;
    assert_eq!(
        after_observations.values().sum::<usize>(),
        initial_observations.values().sum::<usize>() + 1
    );
    for (key, n) in &initial_observations {
        assert_eq!(after_observations.get(key), Some(n));
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND profile_refreshed_at IS NOT NULL AND profile_refresh_error IS NULL",(AUTHOR,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=? AND source='profile_refresh' AND is_active=1",(AUTHOR,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=? AND source='user_update' AND is_active=0",(AUTHOR,)).await,1);
    let next = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!((next.queued, next.coalesced), (0, 0));
    workers.shutdown_and_drain().await;
    assert_eq!(workers.selected_registered_total(), 0);
    {
        let wire = calls.lock().unwrap();
        assert_eq!(
            wire.iter()
                .filter(|(who, method)| *who == AUTHOR && method == "getchat")
                .count(),
            1
        );
        assert!(wire.iter().all(|(who, _)| *who == AUTHOR));
    }
    task.abort();
    assert_eq!(effects(&c).await, applied);
    assert_eq!(legacy_rows(&c).await, legacy);
    assert_eq!(
        row_bag(&c, "telegram_profile_refresh_intents").await,
        initial_intents
    );
    for (name, bag) in &bags {
        assert_eq!(&row_bag(&c, name).await, bag, "historical relation {name}");
    }
    assert!(stage.claim(&update).await.unwrap().is_none());
    assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
    assert_eq!(gemma.calls(), 0);
    assert_eq!(rag.counts(), (0, 0));
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}
