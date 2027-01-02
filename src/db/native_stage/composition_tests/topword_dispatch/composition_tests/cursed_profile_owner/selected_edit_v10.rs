//! Same-process full66 receipt+edit proof, not a physical durable witness or ACK.
use super::selected_text_v7::selected_full66_local_config;
use super::*;
use crate::db::inbox::Preadmission;
use crate::features::user_profiles::enrichment::{
    drain_selected_profile_recovery_fixture, recover_selected_profile_page,
    selected_profile_recovery_queue_fixture,
};
const TEXT: i64 = 1_999_990;
const AUTHOR: i64 = 1_999_991;
const FIRST_URL: &str = "https://example.invalid/first";
const LAST_URL: &str = "https://example.invalid/last";
async fn legacy_rows(c: &Connection) -> Vec<Vec<Value>> {
    let mut q = c
        .query(
            "SELECT * FROM telegram_update_inbox WHERE update_id<? ORDER BY bot_id,update_id",
            (TEXT,),
        )
        .await
        .unwrap();
    let mut rows = Vec::new();
    while let Some(row) = q.next().await.unwrap() {
        rows.push(
            (0..row.column_count())
                .map(|i| row.get_value(i).unwrap())
                .collect(),
        );
    }
    rows
}
async fn effect_bag(c: &Connection, table: &str) -> BTreeMap<Vec<u8>, usize> {
    let sql = match table {
        "native_personal_word_state" => "SELECT * FROM native_personal_word_state",
        "native_personal_word_counts" => "SELECT * FROM native_personal_word_counts",
        "native_personal_activity_days" => "SELECT * FROM native_personal_activity_days",
        "native_personal_reaction_totals" => "SELECT * FROM native_personal_reaction_totals",
        _ => return row_bag(c, table).await,
    };
    let mut rows = c.query(sql, ()).await.unwrap();
    let mut bag = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let values = (0..row.column_count())
            .map(|i| row.get_value(i).unwrap())
            .collect::<Vec<_>>();
        *bag.entry(typed_key(&values)).or_default() += 1;
    }
    bag
}
fn wire(id: i64, user: i64, body: &str, url: Option<&str>, edited: Option<i64>) -> Json {
    let mut payload = message(TEXT, user, body);
    payload["update_id"] = json!(id);
    if let Some(url) = url {
        payload["message"]["entities"] =
            json!([{"type":"url","offset":body.find(url).unwrap(),"length":url.len()}]);
    }
    if let Some(date) = edited {
        let mut msg = payload.as_object_mut().unwrap().remove("message").unwrap();
        msg["edit_date"] = json!(date);
        payload["edited_message"] = msg;
    }
    payload
}
fn edited(id: i64, user: i64, body: &str, url: Option<&str>, date: i64) -> teloxide::types::Update {
    serde_json::from_value(wire(id, user, body, url, Some(date))).unwrap()
}
#[test]
#[ignore = "requires independently pinned full66 source and isolated synthetic PG lexical fixture"]
fn actual_cursed_full66_selected_edit_v10_atomic_receipts() {
    run_on_stack(run);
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
    plan.ingress_receipt_v10 = true;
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
    let projected = dir.path().join("selected-v10.db");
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
    let mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedIngressEditV1);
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
    let (cfg, _rag, _gemma, _voice) = selected_full66_local_config().await;
    plan.require_shadow_retention_profile(&cfg, CHAT).unwrap();
    assert!(
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let mut wrong_cfg = cfg.clone();
    wrong_cfg.community.moderation.qr_evidence_enabled = true;
    assert!(
        fresh_state(wrong_cfg)
            .await
            .with_staged_native_cursed_unified_ingress_edit_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_ingress_edit_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let repo = &state.archive_ingress;
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let (foreign, _rx) = ProfileRefreshQueue::new(4);
    assert!(
        repo.open_mixed_v10_fixture(&state, &foreign, [10; 32], expected_legacy, None)
            .await
            .is_err()
    );
    let before = gate.current().await.unwrap();
    let cookie = count(&c, "PRAGMA schema_version", ()).await;
    let stage = repo
        .open_mixed_v10_fixture(&state, &queue, [10; 32], expected_legacy, None)
        .await
        .unwrap();
    assert!(
        repo.open_mixed_v10_fixture(&state, &queue, [10; 32], expected_legacy, None)
            .await
            .is_err()
    );

    assert!(
        repo.open_mixed_v9_fixture(&state, &queue, [10; 32], expected_legacy, None)
            .await
            .is_err()
    );
    let body = format!("firsttoken {FIRST_URL}");
    let original: teloxide::types::Update =
        serde_json::from_value(wire(TEXT, AUTHOR, &body, Some(FIRST_URL), None)).unwrap();
    let replacement = edited(TEXT + 1, AUTHOR, "secondtoken", None, 1767225602);
    // First-seen edits, even if otherwise valid, are explicitly outside this selected stage.
    assert!(
        repo.preadmit_mixed_v10_fixture(&state, &queue, &stage, &replacement)
            .await
            .is_err()
    );
    assert_eq!(
        repo.preadmit_mixed_v10_fixture(&state, &queue, &stage, &original)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let original_claim = stage.claim(&original).await.unwrap().unwrap();
    repo.complete_mixed_v10_fixture(&state, &queue, &stage, &original_claim, &original, false)
        .await
        .unwrap();
    assert!(gate.current().await.unwrap().revision() > before.revision());
    assert!(reader.qualified_writer_gate(CHAT).await.is_err());
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=?",
            (CHAT, TEXT)
        )
        .await,
        1
    );
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_word_counts WHERE chat_id=? AND user_id=? AND word='firsttoken'",(CHAT,AUTHOR)).await,1);
    let mut missing = wire(TEXT + 10, AUTHOR, "missing date", None, Some(1767225603));
    missing["edited_message"]
        .as_object_mut()
        .unwrap()
        .remove("edit_date");
    let mut foreign = wire(TEXT + 11, AUTHOR, "foreign", None, Some(1767225603));
    foreign["edited_message"]["chat"]["id"] = json!(CHAT - 1);
    let mut unknown = wire(TEXT + 12, AUTHOR, "unknown", None, Some(1767225603));
    unknown["edited_message"]["message_id"] = json!(TEXT + 100);
    let mut wrong_date = wire(TEXT + 13, AUTHOR, "wrong date", None, Some(1767225603));
    wrong_date["edited_message"]["date"] = json!(1767225599);
    for refused in [
        serde_json::from_value(missing).unwrap(),
        serde_json::from_value(foreign).unwrap(),
        serde_json::from_value(unknown).unwrap(),
        serde_json::from_value(wrong_date).unwrap(),
        edited(TEXT + 14, AUTHOR + 1, "wrong actor", None, 1767225603),
        edited(TEXT + 15, AUTHOR, "/ping", None, 1767225603),
    ] {
        assert!(
            repo.preadmit_mixed_v10_fixture(&state, &queue, &stage, &refused)
                .await
                .is_err()
        );
    }
    let (embedding_repo, _client) = repo
        .staged_embedding_worker(&state.inbox, state.archive_bot_id, &state.config)
        .unwrap();
    // No provider call: claim through the existing actual local worker repository.
    let claims = embedding_repo.claim_gemma2_jobs(64).await.unwrap();
    let old_job = claims
        .iter()
        .find(|job| i64::from(job.message_id) == TEXT)
        .expect("new synthetic source lease");
    assert!(old_job.claim_generation > 0);
    let tables = [
        "telegram_messages",
        "telegram_message_edits",
        "telegram_user_profiles",
        "telegram_username_aliases",
        "telegram_chat_users",
        "telegram_message_url_evidence",
        "telegram_message_url_evidence_runs",
        "telegram_message_embeddings_gemma2",
        "telegram_gemma2_claim_clock",
        "telegram_qr_scan_jobs",
        "native_personal_word_counts",
        "native_personal_word_state",
        "native_personal_activity_days",
        "native_personal_reaction_totals",
    ];
    assert_eq!(
        repo.preadmit_mixed_v10_fixture(&state, &queue, &stage, &replacement)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    assert!(
        repo.preadmit_mixed_v10_fixture(
            &state,
            &queue,
            &stage,
            &edited(TEXT + 1, AUTHOR, "conflicting payload", None, 1767225602)
        )
        .await
        .is_err()
    );
    let before_claim = stage.checkpoint_mixed_v10().await.unwrap();
    let claim = stage.claim(&replacement).await.unwrap().unwrap();
    assert_eq!(claim.attempts, 0);
    let mut before_bags = Vec::new();
    for table in tables {
        before_bags.push((table, effect_bag(&c, table).await));
    }
    let revision_before = gate.current().await.unwrap();
    let floor = sequence_floor(&c, "telegram_message_edits").await;
    assert!(
        repo.complete_mixed_v10_fixture(&state, &queue, &stage, &claim, &replacement, true)
            .await
            .is_err()
    );
    for (table, bag) in &before_bags {
        assert_eq!(&effect_bag(&c, table).await, bag, "edit rollback {table}");
    }
    assert_eq!(sequence_floor(&c, "telegram_message_edits").await, floor);
    assert_eq!(gate.current().await.unwrap(), revision_before);
    let claimed = stage.checkpoint_mixed_v10().await.unwrap();
    assert_ne!(claimed, before_claim);
    assert!(
        repo.open_mixed_v10_fixture(
            &state,
            &queue,
            [10; 32],
            expected_legacy,
            Some(&before_claim)
        )
        .await
        .is_err()
    );
    let next = repo
        .open_mixed_v10_fixture(&state, &queue, [10; 32], expected_legacy, Some(&claimed))
        .await
        .unwrap();
    assert!(
        repo.complete_mixed_v10_fixture(&state, &queue, &next, &claim, &replacement, false)
            .await
            .is_err()
    );
    let reclaim = next.claim(&replacement).await.unwrap().unwrap();
    assert_eq!(reclaim.attempts, 1);
    repo.complete_mixed_v10_fixture(&state, &queue, &next, &reclaim, &replacement, false)
        .await
        .unwrap();
    assert!(gate.current().await.unwrap().revision() > revision_before.revision());
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=? AND text='secondtoken' AND edit_count=1",(CHAT,TEXT)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_edits WHERE chat_id=? AND message_id=? AND old_text=? AND new_text='secondtoken'",(CHAT,TEXT,body.as_str())).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=?",
            (CHAT, TEXT)
        )
        .await,
        0
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=? AND target_count=0",(CHAT,TEXT)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_word_counts WHERE chat_id=? AND user_id=? AND word='firsttoken'",(CHAT,AUTHOR)).await,0);
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_word_counts WHERE chat_id=? AND user_id=? AND word='secondtoken'",(CHAT,AUTHOR)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=? AND status='pending' AND claim_generation=0",(CHAT,TEXT)).await,1);
    assert_eq!(
        embedding_repo
            .mark_gemma2_ready(old_job, &vec![0.125_f32; 512], "synthetic-512")
            .await
            .unwrap(),
        crate::features::jobs::claim::CasResult::LeaseLost
    );
    let latest = edited(
        TEXT + 2,
        AUTHOR,
        &format!("thirdtoken {LAST_URL}"),
        Some(LAST_URL),
        1767225603,
    );
    // Multiple distinct edit update IDs for the same archive identity are normal.
    assert_eq!(
        repo.preadmit_mixed_v10_fixture(&state, &queue, &next, &latest)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let latest_claim = next.claim(&latest).await.unwrap().unwrap();
    assert_eq!(latest_claim.attempts, 0);
    repo.complete_mixed_v10_fixture(&state, &queue, &next, &latest_claim, &latest, false)
        .await
        .unwrap();
    let finished_revision = gate.current().await.unwrap();
    let finished_floor = sequence_floor(&c, "telegram_message_edits").await;
    let stable_tables = [
        "telegram_messages",
        "telegram_message_edits",
        "telegram_message_url_evidence",
        "telegram_message_url_evidence_runs",
        "telegram_message_embeddings_gemma2",
        "native_personal_word_counts",
        "native_personal_word_state",
        "native_personal_activity_days",
    ];
    let mut stable = Vec::new();
    for table in stable_tables {
        stable.push((table, effect_bag(&c, table).await));
    }
    let mut stale_wire = wire(
        TEXT + 3,
        AUTHOR,
        "stale different text",
        None,
        Some(1767225601),
    );
    stale_wire["edited_message"]["from"]["username"] = json!("selected_stale_alias");
    let mut equal_wire = wire(
        TEXT + 4,
        AUTHOR,
        "equal different text",
        None,
        Some(1767225603),
    );
    equal_wire["edited_message"]["from"]["username"] = json!("selected_equal_alias");
    let stale: teloxide::types::Update = serde_json::from_value(stale_wire).unwrap();
    let equal: teloxide::types::Update = serde_json::from_value(equal_wire).unwrap();
    for old in [&stale, &equal] {
        assert_eq!(
            repo.preadmit_mixed_v10_fixture(&state, &queue, &next, old)
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
        let claim = next.claim(old).await.unwrap().unwrap();
        repo.complete_mixed_v10_fixture(&state, &queue, &next, &claim, old, false)
            .await
            .unwrap();
    }
    // Stale/equal path still executes ordinary profile observation; only archive and derived state remain unchanged.
    for (table, bag) in &stable {
        assert_eq!(&effect_bag(&c, table).await, bag, "stale/equal {table}");
    }
    // All profile updates are revision sources by the existing unqualified
    // AFTER UPDATE trigger, even when the message itself was not applied.
    assert_eq!(
        gate.current().await.unwrap().revision(),
        finished_revision.revision() + 2
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username='selected_equal_alias'",(AUTHOR,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=? AND username_normalized='selected_stale_alias' AND is_active=0",(AUTHOR,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=? AND username_normalized='selected_equal_alias' AND is_active=1",(AUTHOR,)).await,1);
    assert_eq!(
        sequence_floor(&c, "telegram_message_edits").await,
        finished_floor
    );
    for update in [&original, &replacement, &latest, &stale, &equal] {
        assert_eq!(
            repo.preadmit_mixed_v10_fixture(&state, &queue, &next, update)
                .await
                .unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(next.claim(update).await.unwrap().is_none());
    }
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_message_edits WHERE chat_id=? AND message_id=?",
            (CHAT, TEXT)
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=?",
            (CHAT, TEXT)
        )
        .await,
        1
    );
    let count_update:teloxide::types::Update=serde_json::from_value(json!({"update_id":TEXT+5,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":TEXT,"date":1767225604,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]}})).unwrap();
    assert_eq!(
        repo.preadmit_mixed_v10_fixture(&state, &queue, &next, &count_update)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let count_claim = next.claim(&count_update).await.unwrap().unwrap();
    repo.complete_mixed_v10_fixture(&state, &queue, &next, &count_claim, &count_update, false)
        .await
        .unwrap();
    assert_eq!(count(&c,"SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=? AND message_id=?",(CHAT,TEXT)).await,2);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_ingress_receipt WHERE phase='applied'",
            ()
        )
        .await,
        6
    );
    assert_eq!(legacy_rows(&c).await, legacy);
    assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
    for (name, bag) in &bags {
        assert_eq!(&row_bag(&c, name).await, bag, "historical {name}");
    }
    assert!(
        next.checkpoint_mixed_v10()
            .await
            .unwrap()
            .matches_fixture(&c)
            .await
            .unwrap()
    );
    let page = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(page.queued, 1);
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, AUTHOR))
    );
}
