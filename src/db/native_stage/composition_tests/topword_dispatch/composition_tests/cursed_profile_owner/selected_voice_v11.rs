//! Same-process selected manual voice receipt v11; no provider/wire or external witness.
use super::selected_text_v7::selected_full66_local_config;
use super::*;
use crate::db::inbox::Preadmission;
use crate::features::user_profiles::enrichment::{
    drain_selected_profile_recovery_fixture, recover_selected_profile_page,
    selected_profile_recovery_queue_fixture,
};
use crate::features::voice::repo::{VoiceJobRepository, VoicePreviewFailure, VoiceTransition};
const TEXT: i64 = 1_999_990;
const AUTHOR: i64 = 1_999_991;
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
async fn old_voice_rows(c: &Connection) -> BTreeMap<Vec<u8>, usize> {
    let mut rows = c
        .query(
            "SELECT * FROM voice_transcription_jobs WHERE message_id<?",
            (TEXT,),
        )
        .await
        .unwrap();
    let mut bag = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let values = (0..row.column_count())
            .map(|i| row.get_value(i).unwrap())
            .collect::<Vec<_>>();
        *bag.entry(typed_key(&values)).or_default() += 1;
    }
    bag
}
fn media_wire(id: i64, kind: &str, mime: Option<&str>) -> Json {
    let mut p = message(id, AUTHOR, "unused");
    let msg = p["message"].as_object_mut().unwrap();
    msg.remove("text");
    let mut media = json!({"file_id":format!("fixture-{kind}-{id}"),"file_unique_id":format!("fixture-unique-{kind}-{id}"),"duration":2});
    if let Some(mime) = mime {
        media["mime_type"] = json!(mime);
    }
    if kind == "video_note" {
        media["length"] = json!(64);
    }
    msg.insert(kind.into(), media);
    p
}
fn command(id: i64, source: &Json) -> teloxide::types::Update {
    let mut p = message(id, AUTHOR, "/transcribe");
    p["message"]["reply_to_message"] = source["message"].clone();
    serde_json::from_value(p).unwrap()
}
#[test]
#[ignore = "requires independently pinned full66 source and isolated synthetic PG lexical fixture"]
fn actual_cursed_full66_selected_manual_voice_v11_atomic_receipts() {
    run_on_stack(|| run(false, None));
}
#[test]
#[ignore = "requires independently pinned full66 source and isolated synthetic PG lexical fixture"]
fn actual_cursed_full66_selected_stats_v12_exclusive_receipts() {
    run_on_stack(|| run(true, None));
}
#[test]
#[ignore = "requires independently pinned full66 source and isolated synthetic PG/local wire"]
fn actual_cursed_full66_selected_v12_graph_and_marked_replay() {
    run_on_stack(|| async {
        // Independent temporary projections, destroyed before the next
        // run. Both use the same immutable legacy source and original pin.
        run(true, Some(AdapterProbe::StartupRefusal)).await;
        run(true, Some(AdapterProbe::Graph)).await;
    });
}
#[derive(Clone, Copy)]
enum AdapterProbe {
    StartupRefusal,
    Graph,
    #[cfg(feature = "turso-origin-audit")]
    TerminalStartup,
}
#[cfg(feature = "turso-origin-audit")]
#[test]
#[ignore = "requires reviewed distinct terminal synthetic source, isolated PG and local finite dispatcher"]
fn actual_cursed_full66_selected_v12_terminal_legacy_common_startup() {
    run_on_stack(|| run(true, Some(AdapterProbe::TerminalStartup)));
}
async fn run(stats_mode: bool, adapter_mode: Option<AdapterProbe>) {
    #[cfg(feature = "turso-origin-audit")]
    let terminal = matches!(adapter_mode, Some(AdapterProbe::TerminalStartup));
    #[cfg(not(feature = "turso-origin-audit"))]
    let terminal = false;
    #[cfg(feature = "turso-origin-audit")]
    if terminal {
        // Sealed source remains incompatible. The test only proceeds through
        // the independently pinned synthetic projection guard, not a
        // capability minted by read-only origin or actual-source admission.
        crate::db::native_import_origin::tests::synthetic_verified_origin_bridge(true)
            .await
            .unwrap();
    }
    let source = if terminal {
        rag_empty::terminal_legacy_inputs()
    } else {
        rag_empty::empty_inputs()
    };
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    if !terminal {
        readiness::verify_composition_receipt(
            &source.receipt_bytes,
            source.receipt_sha,
            plan,
            source.snapshot,
            0,
        )
        .unwrap();
    }
    plan.shadow_queue_floor =
        Some(expected_floors(&source.expected)["telegram_url_shadow_refresh_jobs"]);
    plan.passive_historical = true;
    plan.shadow_observation_retention = true;
    plan.ingress_receipt_v11 = !stats_mode;
    plan.ingress_receipt_v12 = stats_mode;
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
    let projected = dir.path().join("selected-v11-voice.db");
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
    let mode = ProjectionMode::Composed(if stats_mode {
        ComposedPersonalMode::CursedUnifiedIngressStatsV1
    } else {
        ComposedPersonalMode::CursedUnifiedIngressVoiceV1
    });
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
    wrong_cfg.voice.auto_transcribe = true;
    assert!(
        fresh_state(wrong_cfg)
            .await
            .with_staged_native_cursed_unified_ingress_voice_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let mut state = if stats_mode {
        fresh_state(cfg)
            .await
            .with_staged_native_cursed_unified_ingress_stats_at(&reader, CHAT, move || {
                if terminal {
                    DateTime::from_timestamp(GROUPED_STARTUP_TIME, 0).unwrap()
                } else {
                    Utc::now()
                }
            })
            .await
            .unwrap()
    } else {
        fresh_state(cfg)
            .await
            .with_staged_native_cursed_unified_ingress_voice_at(&reader, CHAT, Utc::now)
            .await
            .unwrap()
    };
    state.command_usernames = vec![
        if adapter_mode.is_some() {
            "fixture_bot"
        } else {
            "local_fixture"
        }
        .into(),
    ]
    .into();
    let cookie = count(&c, "PRAGMA schema_version", ()).await;
    if matches!(adapter_mode, Some(AdapterProbe::StartupRefusal)) {
        exercise_v12_common_refusal(&mut state, &c, expected_legacy, &_voice).await;
        assert_eq!(legacy_rows(&c).await, legacy);
        for (name, expected) in &bags {
            assert_eq!(row_bag(&c, name).await, *expected, "historical {name}");
        }
        assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
        return;
    }
    if terminal {
        exercise_v12_common_terminal(&mut state, &c, expected_legacy, &_voice, &_rag, &_gemma)
            .await;
        assert_eq!(legacy_rows(&c).await, legacy);
        for (name, expected) in &bags {
            assert_eq!(row_bag(&c, name).await, *expected, "historical {name}");
        }
        assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
        crate::db::native_stage::terminal_legacy_fixture::verify().unwrap();
        return;
    }
    let repo = &state.archive_ingress;
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 4).unwrap();
    let (foreign, _rx) = ProfileRefreshQueue::new(4);
    assert!(
        repo.open_mixed_v11_fixture(&state, &foreign, [11; 32], expected_legacy, None)
            .await
            .is_err()
    );
    let before = gate.current().await.unwrap();
    if stats_mode {
        if matches!(adapter_mode, Some(AdapterProbe::Graph)) {
            exercise_v12_adapter(&state, &queue, &c, &gate, expected_legacy).await;
        } else {
            exercise_v12(&state, &queue, &c, &gate, expected_legacy).await;
        }
        assert_eq!(legacy_rows(&c).await, legacy);
        for (name, expected) in &bags {
            assert_eq!(row_bag(&c, name).await, *expected, "historical {name}");
        }
        assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
        drop(rx);
        return;
    }
    let stage = repo
        .open_mixed_v11_fixture(&state, &queue, [11; 32], expected_legacy, None)
        .await
        .unwrap();
    assert!(
        repo.open_mixed_v11_fixture(&state, &queue, [11; 32], expected_legacy, None)
            .await
            .is_err()
    );

    assert!(
        repo.open_mixed_v10_fixture(&state, &queue, [11; 32], expected_legacy, None)
            .await
            .is_err()
    );
    // Dry intake/replay planning on exactly the already selected owner.
    // No new claim, archive mutation, receipt or wire send is authorized.
    use crate::telegram::router::selected_plan::{self, Plan};
    let me_wire = json!({
        "id": BOT_ID,
        "is_bot": true,
        "first_name": "Fixture bot",
        "username": "local_fixture",
        "can_join_groups": true,
        "can_read_all_group_messages": true,
        "supports_inline_queries": false,
        "needs_inline_query_location": false,
        "can_connect_to_business": false,
        "supports_guest_queries": false,
        "supports_join_request_queries": false,
        "has_topics_enabled": false,
        "allows_users_to_create_topics": false,
        "has_topic_sidebar": false,
        "can_manage_bots": false,
        "has_main_web_app": false
    });
    let me: teloxide::types::Me = serde_json::from_value(me_wire.clone()).unwrap();
    let dry_checkpoint = stage.checkpoint_mixed_v11().await.unwrap();
    let revision_before_dry = gate.current().await.unwrap();
    let mut cases = vec![
        (
            message(TEXT + 100, AUTHOR, "plain archive"),
            Plan::ArchiveV11("message"),
        ),
        (
            message(TEXT + 101, AUTHOR, "/me"),
            Plan::StatsAwaitingOwnership,
        ),
        (
            message(TEXT + 102, AUTHOR, "/topword@LOCAL_FIXTURE word"),
            Plan::StatsAwaitingOwnership,
        ),
        (
            message(TEXT + 103, AUTHOR, "/topmsg 7d"),
            Plan::StatsAwaitingOwnership,
        ),
        (
            message(TEXT + 104, AUTHOR, "/ping"),
            Plan::HealthUnavailable,
        ),
        (message(TEXT + 105, AUTHOR, "/help"), Plan::Unsupported),
        (
            message(TEXT + 106, AUTHOR, "/topword@other_bot word"),
            Plan::Unsupported,
        ),
        (
            message(TEXT + 107, AUTHOR, "/transcribe"),
            Plan::Unsupported,
        ),
    ];
    let mut foreign_message = message(TEXT + 108, AUTHOR, "foreign");
    foreign_message["message"]["chat"]["id"] = json!(CHAT - 1);
    cases.push((foreign_message, Plan::Unsupported));
    for (wire, expected) in cases {
        let update: teloxide::types::Update = serde_json::from_value(wire).unwrap();
        let pending = crate::db::inbox::PendingUpdate {
            update_id: i64::from(update.id.0),
            kind: "message".into(),
            payload: serde_json::to_value(&update).unwrap(),
        };
        assert_eq!(
            selected_plan::classify(&state, &queue, &stage, &me, &update),
            expected
        );
        assert_eq!(
            selected_plan::classify_replay(&state, &queue, &stage, &me, &pending),
            expected
        );
        let wrong_id = crate::db::inbox::PendingUpdate {
            update_id: pending.update_id + 1,
            kind: pending.kind.clone(),
            payload: pending.payload.clone(),
        };
        assert_eq!(
            selected_plan::classify_replay(&state, &queue, &stage, &me, &wrong_id),
            Plan::ReplayMismatch
        );
        let wrong_kind = crate::db::inbox::PendingUpdate {
            kind: "edited_message".into(),
            ..pending
        };
        assert_eq!(
            selected_plan::classify_replay(&state, &queue, &stage, &me, &wrong_kind),
            Plan::ReplayMismatch
        );
        assert_eq!(
            selected_plan::classify(&state, &foreign, &stage, &me, &update),
            Plan::OwnerMismatch
        );
    }
    for (wire, expected) in [
        (
            json!({"update_id":TEXT+111,"poll_answer":{"poll_id":"dry-poll","user":{"id":AUTHOR,"is_bot":false,"first_name":"Fixture"},"option_ids":[0]}}),
            Plan::PollNeedsDisposition,
        ),
        (
            json!({"update_id":TEXT+112,"callback_query":{"id":"dry-callback","from":{"id":AUTHOR,"is_bot":false,"first_name":"Fixture"},"chat_instance":"dry-chat","data":"dry"}}),
            Plan::CallbackNeedsDisposition,
        ),
        (
            json!({"update_id":TEXT+113,"my_chat_member":{"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":AUTHOR,"is_bot":false,"first_name":"Fixture"},"date":1767225600,
            "old_chat_member":{"status":"left","user":{"id":BOT_ID,"is_bot":true,"first_name":"Fixture bot"}},
            "new_chat_member":{"status":"member","user":{"id":BOT_ID,"is_bot":true,"first_name":"Fixture bot"}}}}),
            Plan::MembershipNeedsDisposition,
        ),
    ] {
        let update: teloxide::types::Update = serde_json::from_value(wire).unwrap();
        assert_eq!(
            selected_plan::classify(&state, &queue, &stage, &me, &update),
            expected
        );
        let pending = crate::db::inbox::PendingUpdate {
            update_id: i64::from(update.id.0),
            kind: "message".into(),
            payload: serde_json::to_value(&update).unwrap(),
        };
        assert_eq!(
            selected_plan::classify_replay(&state, &queue, &stage, &me, &pending),
            Plan::ReplayMismatch
        );
    }
    let bad_me: teloxide::types::Me = serde_json::from_value({
        let mut v = me_wire.clone();
        v["id"] = json!(BOT_ID + 1);
        v
    })
    .unwrap();
    let update = serde_json::from_value(message(TEXT + 109, AUTHOR, "bad bot")).unwrap();
    assert_eq!(
        selected_plan::classify(&state, &queue, &stage, &bad_me, &update),
        Plan::OwnerMismatch
    );
    assert_eq!(stage.checkpoint_mixed_v11().await.unwrap(), dry_checkpoint);
    assert_eq!(gate.current().await.unwrap(), revision_before_dry);
    let voice = state.staged_voice_repo().unwrap().unwrap();
    let old_voice = old_voice_rows(&c).await;
    let sources = [
        media_wire(TEXT, "voice", Some("audio/ogg")),
        media_wire(TEXT + 1, "audio", Some("audio/mpeg")),
        media_wire(TEXT + 2, "video_note", None),
        media_wire(TEXT + 3, "audio", Some("application/octet-stream")),
    ];
    let command0 = command(TEXT + 10, &sources[0]);
    assert!(
        repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &command0)
            .await
            .is_err(),
        "unarchived nested reply must refuse"
    );
    for payload in &sources {
        let source: teloxide::types::Update = serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(
            repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &source)
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
        let claim = stage.claim(&source).await.unwrap().unwrap();
        assert_eq!(claim.attempts, 0);
        let revision = gate.current().await.unwrap();
        let bag = effect_bag(&c, "telegram_messages").await;
        assert!(
            repo.complete_mixed_v11_fixture(&state, &queue, &stage, &claim, &source, true)
                .await
                .is_err()
        );
        assert_eq!(effect_bag(&c, "telegram_messages").await, bag);
        assert_eq!(gate.current().await.unwrap(), revision);
        repo.complete_mixed_v11_fixture(&state, &queue, &stage, &claim, &source, false)
            .await
            .unwrap();
        assert_eq!(
            repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &source)
                .await
                .unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(stage.claim(&source).await.unwrap().is_none());
    }
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id BETWEEN ? AND ?",
            (CHAT, TEXT, TEXT + 3)
        )
        .await,
        4
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id>=?",
            (CHAT, TEXT)
        )
        .await,
        0,
        "manual media source must not auto-enqueue"
    );
    assert_eq!(count(&c,"SELECT count(*) FROM native_personal_activity_days WHERE chat_id=? AND user_id=? AND messages=4 AND media=3 AND voices=1",(CHAT,AUTHOR)).await,1);
    assert!(gate.current().await.unwrap().revision() > before.revision());
    assert!(reader.qualified_writer_gate(CHAT).await.is_err());
    let mut stale = sources[0].clone();
    stale["message"]["voice"]["file_unique_id"] = json!("other-file");
    let mut foreign = sources[0].clone();
    foreign["message"]["chat"]["id"] = json!(CHAT - 1);
    let mut wrong = message(TEXT + 15, AUTHOR, "/ping");
    wrong["message"]["reply_to_message"] = sources[0]["message"].clone();
    for refused in [
        command(TEXT + 11, &stale),
        command(TEXT + 12, &foreign),
        command(TEXT + 13, &sources[3]),
        serde_json::from_value(message(TEXT + 14, AUTHOR, "/transcribe")).unwrap(),
        serde_json::from_value(wrong).unwrap(),
    ] {
        assert!(
            repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &refused)
                .await
                .is_err()
        );
    }
    assert_eq!(
        repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &command0)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    assert!(
        repo.preadmit_mixed_v11_fixture(&state, &queue, &stage, &command(TEXT + 10, &sources[1]))
            .await
            .is_err()
    );
    let preclaim = stage.checkpoint_mixed_v11().await.unwrap();
    let claim = stage.claim(&command0).await.unwrap().unwrap();
    assert_eq!(claim.attempts, 0);
    let tables = [
        "telegram_messages",
        "telegram_user_profiles",
        "telegram_chat_users",
        "telegram_username_aliases",
        "telegram_message_embeddings_gemma2",
        "voice_transcription_jobs",
        "native_personal_word_counts",
        "native_personal_word_state",
        "native_personal_activity_days",
        "native_personal_reaction_totals",
    ];
    let mut bags_before = Vec::new();
    for table in tables {
        bags_before.push((table, effect_bag(&c, table).await));
    }
    let revision = gate.current().await.unwrap();
    let floor = sequence_floor(&c, "voice_transcription_jobs").await;
    let archive_floor = sequence_floor(&c, "telegram_messages").await;
    assert!(
        repo.complete_mixed_v11_fixture(&state, &queue, &stage, &claim, &command0, true)
            .await
            .is_err()
    );
    for (table, bag) in &bags_before {
        assert_eq!(
            &effect_bag(&c, table).await,
            bag,
            "manual queue/archive rollback {table}"
        );
    }
    assert_eq!(sequence_floor(&c, "voice_transcription_jobs").await, floor);
    assert_eq!(sequence_floor(&c, "telegram_messages").await, archive_floor);
    assert_eq!(gate.current().await.unwrap(), revision);
    let claimed = stage.checkpoint_mixed_v11().await.unwrap();
    assert_ne!(preclaim, claimed);
    assert!(
        repo.open_mixed_v11_fixture(&state, &queue, [11; 32], expected_legacy, Some(&preclaim))
            .await
            .is_err()
    );
    let next = repo
        .open_mixed_v11_fixture(&state, &queue, [11; 32], expected_legacy, Some(&claimed))
        .await
        .unwrap();
    assert!(
        repo.complete_mixed_v11_fixture(&state, &queue, &next, &claim, &command0, false)
            .await
            .is_err()
    );
    let reclaim = next.claim(&command0).await.unwrap().unwrap();
    assert_eq!(reclaim.attempts, 1);
    repo.complete_mixed_v11_fixture(&state, &queue, &next, &reclaim, &command0, false)
        .await
        .unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=? AND text='/transcribe'",(CHAT,TEXT+10)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id=? AND status='pending'",(CHAT,TEXT)).await,1);
    let job_id = count(
        &c,
        "SELECT id FROM voice_transcription_jobs WHERE chat_id=? AND message_id=?",
        (CHAT, TEXT),
    )
    .await;
    let dup = command(TEXT + 20, &sources[0]);
    let queue_before = effect_bag(&c, "voice_transcription_jobs").await;
    assert_eq!(
        repo.preadmit_mixed_v11_fixture(&state, &queue, &next, &dup)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let d = next.claim(&dup).await.unwrap().unwrap();
    repo.complete_mixed_v11_fixture(&state, &queue, &next, &d, &dup, false)
        .await
        .unwrap();
    assert_eq!(
        effect_bag(&c, "voice_transcription_jobs").await,
        queue_before
    );
    // Actual voice repository terminal transition; no preview wire or provider call.
    let job = voice.claim_voice_job(job_id).await.unwrap().unwrap();
    assert!(voice.begin_voice_preview(&job).await.unwrap());
    assert_eq!(
        voice
            .resolve_voice_preview_failure(&job, VoicePreviewFailure::Unknown)
            .await
            .unwrap(),
        VoiceTransition::DeliveryUnknown
    );
    let unknown = effect_bag(&c, "voice_transcription_jobs").await;
    let retry = command(TEXT + 21, &sources[0]);
    repo.preadmit_mixed_v11_fixture(&state, &queue, &next, &retry)
        .await
        .unwrap();
    let r = next.claim(&retry).await.unwrap().unwrap();
    repo.complete_mixed_v11_fixture(&state, &queue, &next, &r, &retry, false)
        .await
        .unwrap();
    assert_eq!(effect_bag(&c, "voice_transcription_jobs").await, unknown);
    assert!(voice.claim_voice_job(job_id).await.unwrap().is_none());
    for (offset, source) in [(30, &sources[1]), (31, &sources[2])] {
        let cmd = command(TEXT + offset, source);
        assert_eq!(
            repo.preadmit_mixed_v11_fixture(&state, &queue, &next, &cmd)
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
        let claim = next.claim(&cmd).await.unwrap().unwrap();
        repo.complete_mixed_v11_fixture(&state, &queue, &next, &claim, &cmd, false)
            .await
            .unwrap();
        assert_eq!(
            repo.preadmit_mixed_v11_fixture(&state, &queue, &next, &cmd)
                .await
                .unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(next.claim(&cmd).await.unwrap().is_none());
    }
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id>=?",
            (CHAT, TEXT)
        )
        .await,
        3
    );
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id>=? AND status='pending'",(CHAT,TEXT)).await,2);
    assert_eq!(
        repo.preadmit_mixed_v11_fixture(&state, &queue, &next, &command0)
            .await
            .unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(next.claim(&command0).await.unwrap().is_none());
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_ingress_receipt WHERE phase='applied'",
            ()
        )
        .await,
        9
    );
    assert_eq!(old_voice_rows(&c).await, old_voice);
    assert_eq!(legacy_rows(&c).await, legacy);
    assert_eq!(count(&c, "PRAGMA schema_version", ()).await, cookie);
    for (name, bag) in &bags {
        assert_eq!(&row_bag(&c, name).await, bag, "historical {name}");
    }
    assert!(
        next.checkpoint_mixed_v11()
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

// Typed synthetic reply from the existing outgoing archive contract. No
// wire call: preserve the same verified bot/chat/address checks that the
// normal send wrapper invokes before accepting a confirmed page receipt.
fn stats_reply_fixture(id: i32, chat: i64, actor: i64, text: &str) -> teloxide::types::Message {
    let mut wire = message(i64::from(id), actor, text)["message"].clone();
    wire["chat"]["id"] = json!(chat);
    wire["from"]["is_bot"] = json!(true);
    serde_json::from_value(wire).unwrap()
}
async fn archive_stats_reply_fixture(state: &AppState, id: i32, text: &str) {
    let sent = stats_reply_fixture(id, CHAT, BOT_ID, text);
    state
        .archive_ingress
        .confirm_text(
            &state.inbox,
            state.archive_bot_id,
            &sent,
            &state.config,
            None,
        )
        .await
        .unwrap();
}
async fn exercise_v12(
    state: &AppState,
    queue: &ProfileRefreshQueue,
    c: &Connection,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
    legacy: crate::db::inbox::LegacyInbox,
) {
    use crate::features::stats::native_topword::{
        Admission, NativeTopWordStage, PageClaim, PageFinish, Receipt,
    };
    let repo = &state.archive_ingress;
    let stats = state.native_topword.as_ref().unwrap();
    let epoch = [12; 32];
    assert!(
        repo.open_mixed_v11_fixture(state, queue, epoch, legacy, None)
            .await
            .is_err()
    );
    let stage = repo
        .open_mixed_v12_fixture(state, queue, epoch, legacy, None)
        .await
        .unwrap();
    assert!(
        repo.open_mixed_v12_fixture(state, queue, epoch, legacy, None)
            .await
            .is_err()
    );
    assert!(stage.checkpoint_mixed_v11().await.is_err());
    let input = |id, text| {
        serde_json::from_value::<teloxide::types::Update>(message(id, AUTHOR, text)).unwrap()
    };
    let plain = input(TEXT + 40, "plain mixed archive");
    assert_eq!(
        repo.preadmit_archive_v12_fixture(state, queue, &stage, &plain)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let claim = stage.claim(&plain).await.unwrap().unwrap();
    repo.complete_archive_v12_fixture(state, queue, &stage, &claim, &plain)
        .await
        .unwrap();
    assert!(stage.claim(&plain).await.unwrap().is_none());
    let single = input(TEXT + 41, "/me");
    let before = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let rev = gate.current().await.unwrap();
    let messages = effect_bag(c, "telegram_messages").await;
    for probe in [1, 2] {
        assert!(
            repo.admit_stats_v12_fixture(state, queue, &stage, &single, probe)
                .await
                .is_err()
        );
        assert_eq!(stage.checkpoint_mixed_v12(stats).await.unwrap(), before);
        assert_eq!(gate.current().await.unwrap(), rev);
        assert_eq!(effect_bag(c, "telegram_messages").await, messages);
    }
    let (decision, key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &single, 0)
        .await
        .unwrap();
    assert_eq!(decision, Preadmission::InsertedPending);
    assert_eq!(
        repo.admit_stats_v12_fixture(state, queue, &stage, &single, 0)
            .await
            .unwrap()
            .0,
        Preadmission::ExistingPending
    );
    assert!(
        repo.admit_stats_v12_fixture(
            state,
            queue,
            &stage,
            &input(TEXT + 41, "/topword changed"),
            0
        )
        .await
        .is_err()
    );
    assert!(stage.claim(&single).await.is_err());
    let teloxide::types::UpdateKind::Message(msg) = &single.kind else {
        unreachable!()
    };
    let raw_key = stats
        .key(
            state,
            msg,
            &crate::telegram::router::parse_bot_command_with_usernames(
                msg,
                state.command_usernames.iter().map(String::as_str),
            )
            .unwrap(),
            i64::from(single.id.0),
        )
        .unwrap();
    assert!(stats.prepare(&raw_key).await.is_err());
    assert!(stats.begin_sending(&raw_key).await.is_err());
    assert!(
        state
            .inbox
            .record_update(
                BOT_ID,
                i64::from(single.id.0),
                "message",
                serde_json::to_value(&single).unwrap()
            )
            .await
            .is_err()
    );
    assert!(state.inbox.prune_done(7).await.is_err());
    assert!(state.inbox.pending_updates(BOT_ID, 100).await.is_err());
    assert_eq!(stats.prepare(&key).await.unwrap(), Admission::Ready);
    let attempt = stats.begin_sending(&key).await.unwrap();
    let invalid_revision = gate.current().await.unwrap();
    for invalid in [
        stats_reply_fixture(777001, CHAT - 1, BOT_ID, "foreign"),
        stats_reply_fixture(777001, CHAT, BOT_ID + 1, "wrong bot"),
        stats_reply_fixture(0, CHAT, BOT_ID, "invalid address"),
    ] {
        assert!(
            repo.confirm_text(
                &state.inbox,
                state.archive_bot_id,
                &invalid,
                &state.config,
                None
            )
            .await
            .is_err()
        );
    }
    assert_eq!(gate.current().await.unwrap(), invalid_revision);
    archive_stats_reply_fixture(state, 777001, "personal report").await;
    let sending = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let fail = NativeTopWordStage::v12_terminal_rollback_key(key.clone()).unwrap();
    assert!(
        stats
            .finish(&fail, attempt, Receipt::Confirmed(777001))
            .await
            .is_err()
    );
    assert_eq!(stage.checkpoint_mixed_v12(stats).await.unwrap(), sending);
    assert!(
        stats
            .finish(&key, attempt + 1, Receipt::Confirmed(777001))
            .await
            .is_err()
    );
    stats
        .finish(&key, attempt, Receipt::Confirmed(777001))
        .await
        .unwrap();
    assert_eq!(
        repo.admit_stats_v12_fixture(state, queue, &stage, &single, 0)
            .await
            .unwrap()
            .0,
        Preadmission::ExistingTerminal
    );
    assert!(stats.begin_sending(&key).await.is_err());
    let retry = input(TEXT + 42, "/topword word");
    let (_, retry_key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &retry, 0)
        .await
        .unwrap();
    let a = stats.begin_sending(&retry_key).await.unwrap();
    stats
        .finish(&retry_key, a, Receipt::RetryAfter(600))
        .await
        .unwrap();
    assert_eq!(
        stats.prepare(&retry_key).await.unwrap(),
        Admission::Deferred
    );
    // Existing personal reply-dependent key, canonical payload and archive
    // retain the actual referenced user, not a reconstruction from command text.
    let mut reply_wire = message(TEXT + 45, AUTHOR, "/userstatus -p");
    reply_wire["message"]["reply_to_message"] =
        message(TEXT + 40, AUTHOR, "plain mixed archive")["message"].clone();
    let reply: teloxide::types::Update = serde_json::from_value(reply_wire.clone()).unwrap();
    let (_, reply_key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &reply, 0)
        .await
        .unwrap();
    let reply_pin = stage.checkpoint_mixed_v12(stats).await.unwrap();
    reply_wire["message"]["reply_to_message"]["from"]["id"] = json!(AUTHOR + 1);
    let mismatch = serde_json::from_value(reply_wire).unwrap();
    assert!(
        repo.admit_stats_v12_fixture(state, queue, &stage, &mismatch, 0)
            .await
            .is_err()
    );
    assert_eq!(stage.checkpoint_mixed_v12(stats).await.unwrap(), reply_pin);
    assert_eq!(count(c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=? AND reply_to_message_id=? AND reply_to_user_id=?",(CHAT,TEXT+45,TEXT+40,AUTHOR)).await,1);
    let a = stats.begin_sending(&reply_key).await.unwrap();
    archive_stats_reply_fixture(state, 777009, "reply report").await;
    stats
        .finish(&reply_key, a, Receipt::Confirmed(777009))
        .await
        .unwrap();
    let unknown = input(TEXT + 43, "/me");
    let (_, unknown_key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &unknown, 0)
        .await
        .unwrap();
    let a = stats.begin_sending(&unknown_key).await.unwrap();
    stats
        .finish(&unknown_key, a, Receipt::AcceptedUnaddressable)
        .await
        .unwrap();
    assert_eq!(
        repo.admit_stats_v12_fixture(state, queue, &stage, &unknown, 0)
            .await
            .unwrap()
            .0,
        Preadmission::ExistingTerminal
    );
    let pages = input(TEXT + 44, "/topreact -p");
    let (_, page_key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &pages, 0)
        .await
        .unwrap();
    stats
        .freeze_pages(
            &page_key,
            vec![
                "<b>one</b>".into(),
                "<b>two</b>".into(),
                "<b>three</b>".into(),
            ],
        )
        .await
        .unwrap();
    let PageClaim::Send {
        ordinal, attempt, ..
    } = stats.next_page(&page_key).await.unwrap()
    else {
        panic!("missing first page")
    };
    assert_eq!(ordinal, 0);
    archive_stats_reply_fixture(state, 777002, "one").await;
    let stale = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let same_revision = gate.current().await.unwrap();
    assert_eq!(
        stats
            .finish_page(&page_key, ordinal, attempt, Receipt::Confirmed(777002))
            .await
            .unwrap(),
        PageFinish::Continue
    );
    assert_eq!(gate.current().await.unwrap(), same_revision);
    assert!(
        repo.open_mixed_v12_fixture(state, queue, epoch, legacy, Some(&stale))
            .await
            .is_err()
    );
    let PageClaim::Send {
        ordinal, attempt, ..
    } = stats.next_page(&page_key).await.unwrap()
    else {
        panic!("missing second page")
    };
    assert_eq!(ordinal, 1);
    let latest = stage.checkpoint_mixed_v12(stats).await.unwrap();
    // Quiescent same-process generation rotation; no external process or
    // production checkpoint witness is claimed.
    let reopened = repo
        .open_mixed_v12_fixture(state, queue, epoch, legacy, Some(&latest))
        .await
        .unwrap();
    assert!(
        stats
            .finish_page(&page_key, ordinal, attempt, Receipt::Confirmed(777003))
            .await
            .is_err()
    );
    let (_, new_key) = repo
        .admit_stats_v12_fixture(state, queue, &reopened, &pages, 0)
        .await
        .unwrap();
    assert!(matches!(
        stats.next_page(&new_key).await.unwrap(),
        PageClaim::Terminal
    ));
    assert!(stats.next_page(&new_key).await.is_err());
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=0 AND state='confirmed' AND telegram_message_id=777002",(BOT_ID,TEXT+44)).await,1);
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=1 AND state='unknown' AND telegram_message_id IS NULL",(BOT_ID,TEXT+44)).await,1);
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=2 AND state='prepared' AND attempts=0",(BOT_ID,TEXT+44)).await,1);
    for (id, duplicate) in [(TEXT + 46, false), (TEXT + 47, true)] {
        let pages = input(id, "/topreact -p");
        let (_, key) = repo
            .admit_stats_v12_fixture(state, queue, &reopened, &pages, 0)
            .await
            .unwrap();
        stats
            .freeze_pages(&key, vec!["<b>a</b>".into(), "<b>b</b>".into()])
            .await
            .unwrap();
        let PageClaim::Send {
            ordinal, attempt, ..
        } = stats.next_page(&key).await.unwrap()
        else {
            panic!("first page")
        };
        assert_eq!(ordinal, 0);
        let first_address = if duplicate { 777011 } else { 777010 };
        archive_stats_reply_fixture(state, first_address, "a").await;
        assert_eq!(
            stats
                .finish_page(&key, ordinal, attempt, Receipt::Confirmed(first_address))
                .await
                .unwrap(),
            PageFinish::Continue
        );
        let PageClaim::Send {
            ordinal, attempt, ..
        } = stats.next_page(&key).await.unwrap()
        else {
            panic!("second page")
        };
        assert_eq!(ordinal, 1);
        let final_address = if duplicate { first_address } else { 777012 };
        if !duplicate {
            archive_stats_reply_fixture(state, final_address, "b").await;
        }
        let pin = reopened.checkpoint_mixed_v12(stats).await.unwrap();
        let failed_key = NativeTopWordStage::v12_terminal_rollback_key(key.clone()).unwrap();
        assert!(
            stats
                .finish_page(
                    &failed_key,
                    ordinal,
                    attempt,
                    Receipt::Confirmed(final_address)
                )
                .await
                .is_err()
        );
        assert_eq!(reopened.checkpoint_mixed_v12(stats).await.unwrap(), pin);
        assert_eq!(
            stats
                .finish_page(&key, ordinal, attempt, Receipt::Confirmed(final_address))
                .await
                .unwrap(),
            if duplicate {
                PageFinish::Stopped
            } else {
                PageFinish::Complete
            }
        );
        assert!(stats.next_page(&key).await.is_err());
    }
    assert_eq!(count(c,"SELECT count(*) FROM telegram_ingress_receipt WHERE mode='stats' AND phase='dead' AND claim_serial=0 AND first_claimed=0",()).await,3);
    assert_eq!(count(c,"SELECT count(*) FROM telegram_ingress_receipt WHERE mode='stats' AND phase='applied' AND claim_serial=0 AND first_claimed=0",()).await,3);
    assert_eq!(count(c,"SELECT count(*) FROM telegram_ingress_receipt WHERE mode='inbox' AND phase='applied' AND claim_serial=1",()).await,1);
    reopened.checkpoint_mixed_v12(stats).await.unwrap();
}

/// Actual common startup tail, with all existing selected worker lanes
/// registered and the old pending source row still independently pinned.
/// No builder/listener is returned, even though worker registration passed.
async fn exercise_v12_common_refusal(
    state: &mut AppState,
    c: &Connection,
    legacy: crate::db::inbox::LegacyInbox,
    voice: &crate::features::voice::pipeline::CursedVoiceFixture,
) {
    use crate::telegram::router::selected_plan::SelectedV12Intake;
    let health = Arc::new(crate::features::health::HealthRegistry::new());
    crate::features::health::HealthRegistry::install_global(health);
    let local = Local::start_for(CHAT).await;
    local.wire.lock().unwrap().personal_report = true;
    let db = state.native_archive_database().unwrap();
    // Existing sequential member refresh with known ordinary API refusals.
    let expected = script_grouped_startup_members(&db, &local, false, false).await;
    let (bot, me) = local.bot();
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(Utc::now().timestamp()));
    let mut workers = WorkerSupervisor::new();
    let queue = crate::app::register_selected_local_workers(
        &mut workers,
        bot.inner().clone(),
        &bot,
        state,
        |workers, state| voice.register(workers, state, clock.clone()),
    )
    .await
    .unwrap();
    crate::app::validate_selected_prepared_workers(&workers, state, &queue).unwrap();
    {
        let wire = local.wire.lock().unwrap();
        assert_eq!(wire.ranked_queries, expected);
        assert!(wire.ranked_members.is_empty());
        assert_eq!(wire.max_member_in_flight, 1);
        assert!(wire.startup_methods.is_empty());
    }
    let stage = state
        .archive_ingress
        .open_mixed_v12_fixture(state, &queue, [12; 32], legacy, None)
        .await
        .unwrap();
    let stats = state.native_topword.as_ref().unwrap();
    let intake = SelectedV12Intake::new(stage.clone()).unwrap();
    assert!(SelectedV12Intake::new(stage.clone()).is_err());
    let (has_legacy_pending, marked) = intake.pending(state).await.unwrap();
    assert!(has_legacy_pending && marked.is_empty());
    let old = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let old_legacy = legacy_rows(c).await;
    let old_archive = count(
        c,
        "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9901",
        (CHAT,),
    )
    .await;
    let error = crate::app::prepare_selected_v12_dispatcher(
        &mut workers,
        bot,
        state.clone(),
        queue,
        &me,
        intake.clone(),
    )
    .await
    .err()
    .expect("legacy pending must prevent common dispatcher startup");
    assert_eq!(error.to_string(), "unqualified legacy pending inbox");
    assert!(intake.is_failed());
    assert!(SelectedV12Intake::new(stage.clone()).is_err());
    assert_eq!(workers.selected_registered_total(), 0);
    assert!(!workers.selected_registration_fresh());
    assert_eq!(stage.checkpoint_mixed_v12(stats).await.unwrap(), old);
    assert_eq!(legacy_rows(c).await, old_legacy);
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9901",
            (CHAT,)
        )
        .await,
        old_archive
    );
    assert_eq!(count(c, "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=990001 AND status='pending' AND attempts=0", (BOT_ID,)).await, 1);
    assert!(local.wire.lock().unwrap().startup_methods.is_empty());
    assert_eq!(local.count(), (0, 0));
    // Existing registered workers may legitimately change unrelated
    // projections. Do not equate sealed receipt stability with archive
    // revision stability while those independently qualified lanes drain.
    state.health_archive = None;
}

/// Finite local-only listener; no Telegram polling transport or ACK API.
struct FiniteUpdates {
    updates: Vec<teloxide::types::Update>,
    stop: teloxide::stop::StopToken,
}
impl<'a> teloxide::update_listeners::AsUpdateStream<'a> for FiniteUpdates {
    type StreamErr = std::convert::Infallible;
    type Stream = futures_util::stream::Iter<
        std::vec::IntoIter<Result<teloxide::types::Update, Self::StreamErr>>,
    >;
    fn as_stream(&'a mut self) -> Self::Stream {
        futures_util::stream::iter(
            std::mem::take(&mut self.updates)
                .into_iter()
                .map(Ok)
                .collect::<Vec<_>>(),
        )
    }
}
impl teloxide::update_listeners::UpdateListener for FiniteUpdates {
    type Err = std::convert::Infallible;
    fn stop_token(&mut self) -> teloxide::stop::StopToken {
        self.stop.clone()
    }
}
async fn exercise_v12_common_terminal(
    state: &mut AppState,
    c: &Connection,
    legacy: crate::db::inbox::LegacyInbox,
    voice: &crate::features::voice::pipeline::CursedVoiceFixture,
    rag: &CursedRagFixture,
    gemma: &CursedGemmaFixture,
) {
    use crate::telegram::router::selected_plan::SelectedV12Intake;
    use teloxide::types::Update;
    let health = Arc::new(crate::features::health::HealthRegistry::new());
    crate::features::health::HealthRegistry::install_global(health.clone());
    let local = Local::start_for(CHAT).await;
    local.wire.lock().unwrap().personal_report = true;
    let db = state.native_archive_database().unwrap();
    let expected = script_grouped_startup_members(&db, &local, false, false).await;
    let (bot, me) = local.bot();
    let (profile_bot, profile_calls, profile_task, profile_probe) =
        super::profile_recovery::start_probed_profile_recovery_mock().await;
    // Same exact prior grouped fixture timeline. This startup test does not
    // claim to recover historical voice effects due at actual wall time.
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(GROUPED_STARTUP_TIME));
    let old_voice = row_bag(c, "voice_transcription_jobs").await;
    assert_eq!(old_voice.values().sum::<usize>(), 12);
    let mut allowed_actors = expected.iter().copied().collect::<BTreeSet<_>>();
    allowed_actors.insert(AUTHOR);
    let mut workers = WorkerSupervisor::new();
    let queue = crate::app::register_selected_local_workers(
        &mut workers,
        profile_bot,
        &bot,
        state,
        |workers, state| voice.register(workers, state, clock.clone()),
    )
    .await
    .unwrap();
    crate::app::validate_selected_prepared_workers(&workers, state, &queue).unwrap();
    assert_eq!(local.wire.lock().unwrap().ranked_queries, expected);
    let stage = state
        .archive_ingress
        .open_mixed_v12_fixture(state, &queue, [12; 32], legacy, None)
        .await
        .unwrap();
    let stats = state.native_topword.as_ref().unwrap();
    let intake = SelectedV12Intake::new(stage.clone()).unwrap();
    assert!(SelectedV12Intake::new(stage.clone()).is_err());
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_update_inbox WHERE status='pending'",
            ()
        )
        .await,
        0
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_update_inbox WHERE status='dead'",
            ()
        )
        .await,
        3
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_update_inbox WHERE status='done'",
            ()
        )
        .await,
        1
    );
    let old_legacy = legacy_rows(c).await;
    let input = |id, text| serde_json::from_value::<Update>(message(id, AUTHOR, text)).unwrap();
    let text = input(TEXT + 201, "terminal legacy common fixture word");
    let report = input(TEXT + 202, "/topword fixture");
    let live = input(TEXT + 203, "finite local new fixture word");
    let repo = &state.archive_ingress;
    assert_eq!(
        repo.preadmit_archive_v12_fixture(state, &queue, &stage, &text)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    repo.admit_stats_v12_fixture(state, &queue, &stage, &report, 0)
        .await
        .unwrap();
    let (has_legacy_pending, marked) = intake.pending(state).await.unwrap();
    assert!(!has_legacy_pending);
    assert_eq!(marked.len(), 2);
    local.script(Outcome::Confirmed);
    let (builder, replayed) = crate::app::prepare_selected_v12_dispatcher(
        &mut workers,
        bot,
        state.clone(),
        queue,
        &me,
        intake.clone(),
    )
    .await
    .unwrap();
    assert_eq!(replayed, 2);
    assert!(local.wire.lock().unwrap().startup_methods.is_empty());
    assert_eq!(local.count(), (1, 1));
    assert_eq!(intake.pending(state).await.unwrap().1.len(), 0);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let complete = {
                let calls = profile_calls.lock().unwrap();
                [
                    "getchat",
                    "getuserprofilephotos",
                    "getuserpersonalchatmessages",
                ]
                .iter()
                .all(|method| {
                    calls
                        .iter()
                        .any(|(actor, name)| *actor == AUTHOR && name.as_str() == *method)
                })
            };
            let snapshot = health.snapshot();
            if complete
                && count(c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username=? AND profile_refreshed_at IS NOT NULL",(AUTHOR,format!("recovered_{AUTHOR}"))).await == 1
                && snapshot
                    .workers
                    .get("voice_transcription")
                    .is_some_and(|w| w.idle > 0)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        stage
            .selected_v12_receipt_status(stats, &text)
            .await
            .unwrap(),
        "applied"
    );
    assert_eq!(
        stage
            .selected_v12_receipt_status(stats, &report)
            .await
            .unwrap(),
        "applied"
    );
    let (stop, _flag) = teloxide::stop::mk_stop_token();
    local.wire.lock().unwrap().startup_updates = Some(vec![]);
    let finite = FiniteUpdates {
        updates: vec![text.clone(), report.clone(), live.clone()],
        stop,
    };
    let mut dispatcher = builder.build();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::app::supervise_selected_v12_foreground(&mut workers, &intake, async move {
            dispatcher
                .try_dispatch_with_listener(
                    finite,
                    teloxide::error_handlers::LoggingErrorHandler::new(),
                )
                .await
                .unwrap();
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!intake.is_failed());
    assert_eq!(workers.selected_registered_total(), 0);
    assert!(
        workers.selected_drained_cleanly(),
        "selected worker failed or was aborted during drain"
    );
    assert_eq!(
        row_bag(c, "voice_transcription_jobs").await,
        old_voice,
        "historical voice rows changed at pre-due fixture time"
    );
    voice.assert_idle_mock_clean();
    rag.assert_idle_mock_clean();
    gemma.assert_mock_clean();
    local.request_probe.assert_clean();
    profile_probe.assert_clean();
    {
        let calls = profile_calls.lock().unwrap();
        assert_eq!(profile_probe.requests(), calls.len());
        assert!(!calls.is_empty());
        assert!(
            calls
                .iter()
                .all(|(actor, method)| allowed_actors.contains(actor)
                    && matches!(
                        method.as_str(),
                        "getchat" | "getuserprofilephotos" | "getuserpersonalchatmessages"
                    ))
        );
        for method in [
            "getchat",
            "getuserprofilephotos",
            "getuserpersonalchatmessages",
        ] {
            assert!(
                calls
                    .iter()
                    .any(|(actor, name)| *actor == AUTHOR && name == method)
            );
        }
    }
    profile_task.abort();
    assert!(profile_task.await.unwrap_err().is_cancelled());
    assert_eq!(
        stage
            .selected_v12_receipt_status(stats, &live)
            .await
            .unwrap(),
        "applied"
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_ingress_receipt WHERE phase='applied'",
            ()
        )
        .await,
        3
    );
    assert_eq!(
        count(
            c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9901",
            (CHAT,)
        )
        .await,
        0
    );
    assert_eq!(legacy_rows(c).await, old_legacy);
    assert_eq!(local.count(), (1, 1));
    let wire = local.wire.lock().unwrap();
    assert_eq!(wire.startup_methods, ["getme"]);
    assert_eq!(wire.ranked_queries, expected);
    assert!(wire.ranked_members.is_empty() && wire.profile_queries.is_empty());
    assert_eq!(wire.member_queries, 0);
    assert_eq!(local.request_probe.requests(), expected.len() + 2);
    assert!(wire.startup_offsets.is_empty() && wire.startup_final_acks.is_empty());
    drop(wire);
    state.health_archive = None;
}

async fn exercise_v12_adapter(
    state: &AppState,
    queue: &ProfileRefreshQueue,
    c: &Connection,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
    legacy: crate::db::inbox::LegacyInbox,
) {
    use crate::telegram::router::selected_plan::SelectedV12Intake;
    use teloxide::types::Update;
    let repo = &state.archive_ingress;
    let stats = state.native_topword.as_ref().unwrap();
    let stage = repo
        .open_mixed_v12_fixture(state, queue, [12; 32], legacy, None)
        .await
        .unwrap();
    let local = Local::start_for(CHAT).await;
    let (bot, me) = local.bot();
    let intake = SelectedV12Intake::new(stage.clone()).unwrap();
    assert!(SelectedV12Intake::new(stage.clone()).is_err());
    assert!(intake.pending(state).await.unwrap().0);
    // A genuinely separate fixture projection. The original source still
    // refuses common startup, and cannot reset its poisoned adapter.
    let route = |update: Update| {
        let deps = dptree::deps![
            state.clone(),
            update,
            bot.clone(),
            me.clone(),
            queue.clone(),
            intake.clone()
        ];
        async move {
            match crate::app::selected_v12_update_router()
                .dispatch(deps)
                .await
            {
                ControlFlow::Break(v) => v,
                ControlFlow::Continue(_) => panic!("selected route fell through"),
            }
        }
    };
    let input = |id, text| serde_json::from_value::<Update>(message(id, AUTHOR, text)).unwrap();
    let text = input(TEXT + 101, "selected graph fixture word");
    assert_eq!(
        repo.preadmit_archive_v12_fixture(state, queue, &stage, &text)
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    assert_eq!(
        intake
            .replay_marked_fixture(&bot, state, queue, &me)
            .await
            .unwrap(),
        1
    );
    let after_replay = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let after_rev = gate.current().await.unwrap();
    route(text.clone()).await.unwrap();
    assert_eq!(
        stage.checkpoint_mixed_v12(stats).await.unwrap(),
        after_replay
    );
    assert_eq!(gate.current().await.unwrap(), after_rev);

    let media = media_wire(TEXT + 102, "voice", Some("audio/ogg"));
    route(serde_json::from_value(media.clone()).unwrap())
        .await
        .unwrap();
    route(command(TEXT + 103, &media)).await.unwrap();
    assert_eq!(count(c, "SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id=? AND status='pending'", (CHAT,TEXT+102)).await, 1);
    assert_eq!(local.count(), (0, 0));

    // Existing HTML renderer and actual local outgoing archive confirmation.
    let report = input(TEXT + 104, "/topword fixture");
    local.script(Outcome::Confirmed);
    route(report.clone()).await.unwrap();
    assert_eq!(local.count(), (1, 1));
    let report_pin = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let report_rev = gate.current().await.unwrap();
    route(report).await.unwrap();
    assert_eq!(local.count(), (1, 1));
    assert_eq!(stage.checkpoint_mixed_v12(stats).await.unwrap(), report_pin);
    assert_eq!(gate.current().await.unwrap(), report_rev);

    let prepared = input(TEXT + 105, "/topword fixture");
    repo.admit_stats_v12_fixture(state, queue, &stage, &prepared, 0)
        .await
        .unwrap();
    let sending = input(TEXT + 106, "/topword fixture");
    let (_, key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &sending, 0)
        .await
        .unwrap();
    stats.begin_sending(&key).await.unwrap();
    local.script(Outcome::Confirmed);
    assert_eq!(
        intake
            .replay_marked_fixture(&bot, state, queue, &me)
            .await
            .unwrap(),
        2
    );
    assert_eq!(local.count(), (2, 2));
    assert_eq!(count(c, "SELECT count(*) FROM native_topword_reply_intents WHERE update_id=? AND state='unknown'", (TEXT+106,)).await, 1);
    assert!(intake.pending(state).await.unwrap().1.is_empty());
    assert!(intake.pending(state).await.unwrap().0);
    assert!(!intake.is_failed());

    // Existing frozen page vector: the first address survives and a
    // previously sending second page is quarantined by the actual command
    // drive; the prepared suffix must not hit the local wire.
    use crate::features::stats::native_topword::{PageClaim, PageFinish, Receipt};
    let pages = input(TEXT + 109, "/topreact -p");
    let (_, page_key) = repo
        .admit_stats_v12_fixture(state, queue, &stage, &pages, 0)
        .await
        .unwrap();
    stats
        .freeze_pages(
            &page_key,
            vec![
                "<b>one</b>".into(),
                "<b>two</b>".into(),
                "<b>three</b>".into(),
            ],
        )
        .await
        .unwrap();
    let PageClaim::Send {
        ordinal, attempt, ..
    } = stats.next_page(&page_key).await.unwrap()
    else {
        panic!("missing first page")
    };
    assert_eq!(ordinal, 0);
    archive_stats_reply_fixture(state, 777222, "one").await;
    assert_eq!(
        stats
            .finish_page(&page_key, ordinal, attempt, Receipt::Confirmed(777222))
            .await
            .unwrap(),
        PageFinish::Continue
    );
    assert!(matches!(
        stats.next_page(&page_key).await.unwrap(),
        PageClaim::Send { ordinal: 1, .. }
    ));
    assert_eq!(
        intake
            .replay_marked_fixture(&bot, state, queue, &me)
            .await
            .unwrap(),
        1
    );
    assert_eq!(local.count(), (2, 2));
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=0 AND state='confirmed' AND telegram_message_id=777222",(BOT_ID,TEXT+109)).await,1);
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=1 AND state='unknown' AND telegram_message_id IS NULL",(BOT_ID,TEXT+109)).await,1);
    assert_eq!(count(c,"SELECT count(*) FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? AND ordinal=2 AND state='prepared' AND attempts=0",(BOT_ID,TEXT+109)).await,1);
    assert_eq!(
        stage
            .selected_v12_receipt_status(stats, &pages)
            .await
            .unwrap(),
        "dead"
    );
    route(pages).await.unwrap();
    assert_eq!(local.count(), (2, 2));

    let before_refusal = stage.checkpoint_mixed_v12(stats).await.unwrap();
    let before_rev = gate.current().await.unwrap();
    // Healthy-store Ping is still unsupported; never generic fallback.
    assert!(route(input(TEXT + 107, "/ping")).await.is_err());
    assert!(SelectedV12Intake::new(stage.clone()).is_err());
    tokio::time::timeout(std::time::Duration::from_secs(1), intake.wait_failed())
        .await
        .unwrap();
    assert!(
        route(input(TEXT + 108, "post fault must not archive"))
            .await
            .is_err()
    );
    let mut workers = WorkerSupervisor::new();
    assert!(
        crate::app::supervise_selected_v12_foreground(&mut workers, &intake, async {
            panic!("failed intake must not poll foreground");
        })
        .await
        .is_err()
    );
    assert_eq!(
        stage.checkpoint_mixed_v12(stats).await.unwrap(),
        before_refusal
    );
    assert_eq!(gate.current().await.unwrap(), before_rev);
    assert_eq!(local.count(), (2, 2));
}
