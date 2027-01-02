//! Same-process selected full66 mixed receipt qualification only. No durable external witness or ACK.
use super::selected_text_v7::selected_full66_local_config;
use super::*;
use crate::db::inbox::Preadmission;
use crate::features::user_profiles::enrichment::{
    drain_selected_profile_recovery_fixture, recover_selected_profile_page,
    selected_profile_recovery_queue_fixture,
};
const TEXT: i64 = 1_999_990;
const AUTHOR: i64 = 1_999_991;
const REACTOR: i64 = 1_999_992;
const MEMBER: i64 = 1_999_993;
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
// Keep the shared copied-source allowlist exact. These two generated tables
// are separately authored runtime objects of this selected composition.
async fn mixed_rollback_bag(c: &Connection, table: &str) -> BTreeMap<Vec<u8>, usize> {
    let sql = match table {
        "native_personal_reaction_totals" => "SELECT * FROM native_personal_reaction_totals",
        "native_personal_word_state" => "SELECT * FROM native_personal_word_state",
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
fn count_update(id: i64, date: i64, n: i64) -> teloxide::types::Update {
    serde_json::from_value(json!({"update_id":id,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":TEXT,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":n}]}})).unwrap()
}
fn reaction(id: i64) -> teloxide::types::Update {
    serde_json::from_value(json!({"update_id":id,"message_reaction":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":TEXT,"date":1767225600,"user":{"id":REACTOR,"is_bot":false,"first_name":"fixture","username":"mixed_reactor"},"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]}})).unwrap()
}
fn member(id: i64, date: i64, old: &str, new: &str) -> teloxide::types::Update {
    let status = |status: &str| json!({"user":{"id":MEMBER,"is_bot":false,"first_name":"fixture member","username":"mixed_member"},"status":status});
    serde_json::from_value(json!({"update_id":id,"chat_member":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":REACTOR,"is_bot":false,"first_name":"fixture actor","username":"mixed_reactor"},"date":date,"old_chat_member":status(old),"new_chat_member":status(new)}})).unwrap()
}
#[test]
#[ignore = "requires independently pinned full66 source and isolated synthetic PG lexical fixture"]
fn actual_cursed_full66_selected_mixed_v9_atomic_receipts() {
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
    plan.ingress_receipt_v9 = true;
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
    let projected = dir.path().join("selected-v9.db");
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
    let mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedIngressMixedV1);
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
            .with_staged_native_cursed_unified_ingress_mixed_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_ingress_mixed_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let repo = &state.archive_ingress;
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let (foreign, _rx) = ProfileRefreshQueue::new(4);
    assert!(
        repo.open_mixed_v9_fixture(&state, &foreign, [9; 32], expected_legacy, None)
            .await
            .is_err()
    );
    let before = gate.current().await.unwrap();
    let cookie = count(&c, "PRAGMA schema_version", ()).await;
    let stage = repo
        .open_mixed_v9_fixture(&state, &queue, [9; 32], expected_legacy, None)
        .await
        .unwrap();
    assert!(
        repo.open_mixed_v9_fixture(&state, &queue, [9; 32], expected_legacy, None)
            .await
            .is_err()
    );

    assert!(
        repo.open_selected_text_v8_fixture(&state, &queue, [9; 32], expected_legacy, None)
            .await
            .is_err()
    );
    assert!(
        repo.open_selected_text_v7_fixture(&state, &queue, [9; 32], expected_legacy)
            .await
            .is_err()
    );
    let text: teloxide::types::Update =
        serde_json::from_value(message(TEXT, AUTHOR, "mixed receipt text")).unwrap();
    let reaction1 = reaction(TEXT + 1);
    let duplicate = reaction(TEXT + 2);
    let count1 = count_update(TEXT + 3, 1767225602, 9);
    let count2 = count_update(TEXT + 4, 1767225601, 3);
    let join = member(TEXT + 5, 1767225600, "left", "member");
    let leave = member(TEXT + 6, 1767225603, "member", "left");
    let mut edit = message(TEXT + 10, AUTHOR, "edit refused");
    let mut edited = edit.as_object_mut().unwrap().remove("message").unwrap();
    edited["edit_date"] = json!(1767225601);
    edit["edited_message"] = edited;
    for refused in [
        serde_json::from_value::<teloxide::types::Update>(edit).unwrap(),
        serde_json::from_value(message(TEXT + 11, AUTHOR, "/ping")).unwrap(),
    ] {
        assert!(
            repo.preadmit_mixed_v9_fixture(&state, &queue, &stage, &refused)
                .await
                .is_err()
        );
    }
    let initial_checkpoint = stage.checkpoint_mixed_v9().await.unwrap();
    for update in [
        &text, &reaction1, &duplicate, &count1, &count2, &join, &leave,
    ] {
        assert_eq!(
            repo.preadmit_mixed_v9_fixture(&state, &queue, &stage, update)
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
    }
    assert!(
        repo.preadmit_mixed_v9_fixture(
            &state,
            &queue,
            &stage,
            &count_update(TEXT + 3, 1767225602, 999)
        )
        .await
        .is_err()
    );
    let legacy_before = legacy_rows(&c).await;
    assert_eq!(legacy_before, legacy);
    let committed = stage.claim(&text).await.unwrap().unwrap();
    assert_eq!(committed.attempts, 0);
    repo.complete_mixed_v9_fixture(&state, &queue, &stage, &committed, &text, false)
        .await
        .unwrap();
    assert!(gate.current().await.unwrap().revision() > before.revision());
    assert!(reader.qualified_writer_gate(CHAT).await.is_err());
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
            (CHAT, TEXT)
        )
        .await,
        1
    );
    let tables = [
        "telegram_message_reactions",
        "telegram_message_reaction_counts",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_user_profiles",
        "telegram_username_aliases",
        "telegram_chat_users",
        "native_personal_reaction_totals",
        "native_personal_word_state",
    ];
    let mut before_bags = Vec::new();
    for table in tables {
        before_bags.push((table, mixed_rollback_bag(&c, table).await));
    }
    let preclaim = stage.checkpoint_mixed_v9().await.unwrap();
    let first = stage.claim(&reaction1).await.unwrap().unwrap();
    assert_eq!(first.attempts, 0);
    assert!(
        repo.complete_mixed_v9_fixture(&state, &queue, &stage, &first, &reaction1, true)
            .await
            .is_err()
    );
    for (table, bag) in &before_bags {
        assert_eq!(
            &mixed_rollback_bag(&c, table).await,
            bag,
            "rollback {table}"
        );
    }
    let claimed = stage.checkpoint_mixed_v9().await.unwrap();
    assert_ne!(preclaim, claimed);
    assert!(
        repo.open_mixed_v9_fixture(
            &state,
            &queue,
            [9; 32],
            expected_legacy,
            Some(&initial_checkpoint)
        )
        .await
        .is_err()
    );
    assert!(
        repo.open_mixed_v9_fixture(&state, &queue, [8; 32], expected_legacy, Some(&claimed))
            .await
            .is_err()
    );
    // Quiescent same-process generation rotation, not physical owner recovery.
    let next = repo
        .open_mixed_v9_fixture(&state, &queue, [9; 32], expected_legacy, Some(&claimed))
        .await
        .unwrap();
    assert!(
        repo.complete_mixed_v9_fixture(&state, &queue, &next, &first, &reaction1, false)
            .await
            .is_err()
    );
    assert!(stage.claim(&reaction1).await.is_err());
    assert!(next.claim(&text).await.unwrap().is_none());
    let reclaimed = next.claim(&reaction1).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    repo.complete_mixed_v9_fixture(&state, &queue, &next, &reclaimed, &reaction1, false)
        .await
        .unwrap();
    for update in [&duplicate, &count1, &count2, &join, &leave] {
        let claim = next.claim(update).await.unwrap().unwrap();
        assert_eq!(claim.attempts, 0);
        let mut old = Vec::new();
        for table in tables {
            old.push((table, mixed_rollback_bag(&c, table).await));
        }
        assert!(
            repo.complete_mixed_v9_fixture(&state, &queue, &next, &claim, update, true)
                .await
                .is_err()
        );
        for (table, bag) in &old {
            assert_eq!(
                &mixed_rollback_bag(&c, table).await,
                bag,
                "rollback {table}"
            );
        }
        repo.complete_mixed_v9_fixture(&state, &queue, &next, &claim, update, false)
            .await
            .unwrap();
        assert_eq!(
            repo.preadmit_mixed_v9_fixture(&state, &queue, &next, update)
                .await
                .unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(next.claim(update).await.unwrap().is_none());
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_reactions WHERE chat_id=? AND message_id=? AND user_id=?",(CHAT,TEXT,REACTOR)).await,1);
    assert_eq!(count(&c,"SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=? AND message_id=?",(CHAT,TEXT)).await,3);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_chat_member_events WHERE chat_id=? AND telegram_user_id=?",(CHAT,MEMBER)).await,2);
    assert_eq!(count(&c,"SELECT is_present FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",(CHAT,MEMBER)).await,0);
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_reaction_totals WHERE chat_id=? AND user_id=? AND received='3'",(CHAT,AUTHOR)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_reaction_totals WHERE chat_id=? AND user_id=? AND given='1'",(CHAT,REACTOR)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id IN (?,?)",
            (MEMBER, REACTOR)
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_ingress_receipt WHERE phase='applied'",
            ()
        )
        .await,
        7
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM native_personal_word_state WHERE source_epoch=applied_epoch",
            ()
        )
        .await,
        1
    );
    assert_eq!(legacy_rows(&c).await, legacy);
    assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
    for (name, bag) in &bags {
        assert_eq!(&row_bag(&c, name).await, bag, "historical {name}");
    }
    let page = recover_selected_profile_page(&state, &queue, AUTHOR - 1, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(page.queued, 1);
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, AUTHOR))
    );
    assert!(
        next.checkpoint_mixed_v9()
            .await
            .unwrap()
            .matches_fixture(&c)
            .await
            .unwrap()
    );
}
