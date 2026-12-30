//! Distinct profile-bearing V9 local owner using existing selected queue,
//! actual dispatcher, exact receipt and named non-PK allocator. No public
//! startup, production or real Telegram request.
use super::super::{gemma_embeddings::CursedGemmaFixture, rag_empty};
use super::*;
use crate::{
    db::personal_words::ComposedPersonalMode,
    features::{
        jobs::worker::WorkerSupervisor,
        memory::service::native_history::tests::CursedRagFixture,
        search_turso::readiness::{self, ProjectionMode, ShadowPin},
        user_profiles::{
            enrichment::{ProfileRefreshQueue, spawn_selected_staged_profile_refresh_workers},
            service::{fetch_selected_profile_details, refresh_profile},
        },
    },
};

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local profile wire"]
fn actual_cursed_v9_shared_profile_queue_and_durable_owner() {
    run_on_stack(|| run(ComposedPersonalMode::CursedProfileV1, false));
}

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local profile and topword wire"]
fn actual_cursed_v10_shared_lexical_and_durable_owner() {
    run_on_stack(|| run(ComposedPersonalMode::CursedLexicalV1, false));
}

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local whole-profile stats wire"]
fn actual_cursed_v11_unified_stats_dispatcher_and_durable_owner() {
    run_on_stack(|| run(ComposedPersonalMode::CursedUnifiedV1, false));
}

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local grouped worker wires"]
fn actual_cursed_v11_grouped_active_worker_supervisor() {
    run_on_stack(|| run(ComposedPersonalMode::CursedUnifiedV1, true));
}

#[test]
#[ignore = "requires independent full66 empty-RAG source receipt and fresh disposable PG/local grouped worker wires"]
fn actual_cursed_full66_synthetic_grouped_active_worker_supervisor() {
    run_on_stack(|| {
        run_with_forward_copy(ComposedPersonalMode::CursedUnifiedV1, true, false, true)
    });
}

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local stats wire; closed synthetic forward copy only"]
fn actual_cursed_v11_unified_stats_forward_copy_receipts() {
    run_on_stack(|| {
        run_with_forward_copy(ComposedPersonalMode::CursedUnifiedV1, false, true, false)
    });
}

const GROUPED_STARTUP_TIME: i64 = 1767225540; // 2025-12-31 23:59 UTC, before authored voice due times.
const GROUPED_LOST_AUTHOR: i64 = 1_999_101;
const GROUPED_LOST_MESSAGE: i64 = 991005;

// Independently folded archived synthetic author inventory. Do not copy
// the production DISTINCT/LIMIT query into an expected result.
async fn grouped_startup_authors(db: &turso::Database) -> Vec<i64> {
    let c = db.connect().unwrap();
    let mut rs = c
        .query(
            "SELECT user_id FROM telegram_messages WHERE chat_id=? AND user_id IS NOT NULL",
            (CHAT,),
        )
        .await
        .unwrap();
    let mut users = Vec::new();
    while let Some(row) = rs.next().await.unwrap() {
        users.push(row.get::<i64>(0).unwrap());
    }
    users.sort_unstable();
    users.dedup();
    users.truncate(250);
    users.retain(|id| *id >= 0);
    users
}

async fn script_grouped_startup_members(
    db: &turso::Database,
    local: &Local,
    success_last: bool,
    wrong_first: bool,
) -> Vec<i64> {
    let expected = grouped_startup_authors(db).await;
    assert!(!expected.is_empty());
    let c = db.connect().unwrap();
    let mut responses = Vec::new();
    for (i, user) in expected.iter().enumerate() {
        let response = if wrong_first && i == 0 {
            Some(ranked_member(999_998_888, "member"))
        } else if success_last && i + 1 == expected.len() {
            let is_bot = count(
                &c,
                "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND is_bot=1",
                (*user,),
            )
            .await
                == 1;
            let mut member = ranked_member(*user, "left");
            member["user"]["is_bot"] = json!(is_bot);
            Some(member)
        } else {
            None
        };
        responses.push((*user, response));
        if wrong_first {
            break;
        }
    }
    let mut wire = local.wire.lock().unwrap();
    assert!(wire.ranked_members.is_empty());
    wire.ranked_members.extend(responses);
    expected
}

async fn dispatch(
    state: &AppState,
    local: &Local,
    queue: ProfileRefreshQueue,
    payload: Json,
) -> ResponseResult<()> {
    let (bot, me) = local.bot();
    let update = serde_json::from_value::<teloxide::types::Update>(payload).unwrap();
    match crate::app::production_update_router()
        .dispatch(dptree::deps![state.clone(), update, bot, me, queue])
        .await
    {
        ControlFlow::Break(v) => v,
        ControlFlow::Continue(_) => panic!("missing profile fixture route"),
    }
}

async fn run(personal_mode: ComposedPersonalMode, grouped: bool) {
    run_with_forward_copy(personal_mode, grouped, false, false).await;
}

async fn run_with_forward_copy(
    personal_mode: ComposedPersonalMode,
    grouped: bool,
    forward_copy: bool,
    full: bool,
) {
    assert!(
        !full
            || (grouped && personal_mode == ComposedPersonalMode::CursedUnifiedV1 && !forward_copy)
    );
    assert!(!forward_copy || (personal_mode.unified_stats() && !grouped));
    let mode = ProjectionMode::Composed(personal_mode);
    let shared = personal_mode.shared_lexical();
    let unified = personal_mode.unified_stats();
    let command_clock = Arc::new(std::sync::atomic::AtomicI64::new(if grouped {
        GROUPED_STARTUP_TIME
    } else {
        Utc::now().timestamp()
    }));
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .try_init();
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    if full {
        // Verify the independent empty source with its already qualified
        // base profile plan first. Full retention must remain in-memory.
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
        plan.validate_shadow_queue_receipt(source.receipt_sha, source.snapshot, 0)
            .unwrap();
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
        assert!(
            plan.validate_shadow_queue_receipt(
                CORRECTIVE_V3_RECEIPT_SHA,
                CORRECTIVE_V3_SNAPSHOT,
                0
            )
            .is_err()
        );
    }
    assert_eq!(plan.tables().len(), if full { 66 } else { 23 });
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    let projected = dir.path().join("profile-owner.db");
    copy_pair(&source.activated, &copy);
    {
        let db = database(&copy).await;
        let conn = db.connect().unwrap();
        if full {
            let original_copy = dir.path().join("pristine.db");
            copy_pair(&source.source, &original_copy);
            let original = database(&original_copy).await;
            let original_conn = original.connect().unwrap();
            let mut rows = 0;
            for (name, n) in expected_rows(&source.expected) {
                let a = row_bag(&original_conn, &name).await;
                assert_eq!(a, row_bag(&conn, &name).await);
                assert_eq!(a.values().sum::<usize>(), n);
                rows += n;
            }
            assert_eq!(rows, 251);
            for handle in [&original_conn, &conn] {
                for (key, expected) in [("snapshot_id", source.snapshot), ("last_change_seq", "0")]
                {
                    let mut r = handle
                        .query(
                            "SELECT value FROM _turso_migration_meta WHERE key=?",
                            (key,),
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
                        expected
                    );
                    assert!(r.next().await.unwrap().is_none());
                }
            }
            assert!(
                plan.validate_relations(&conn).await.is_err(),
                "full ledger-bearing import admitted directly"
            );
        }
        let copied = create_projection(&conn, &projected, plan, &source.expected).await;
        if full {
            assert_eq!(copied, 251);
        }
    }
    let db = database(&projected).await;
    let proof = AuditedProjectionProof::from_durable_witness(
        db.clone(),
        plan,
        source.snapshot.into(),
        0,
        CHAT,
        source.receipt_sha.into(),
    );
    proof.validate_initial().await.unwrap();
    let pin = ShadowPin {
        instance_id: if full {
            "fixture-a"
        } else if grouped {
            "cursed-unified-v11-active-workers"
        } else if shared {
            "cursed-lexical-v10"
        } else {
            "cursed-profile-v9"
        }
        .into(),
        scope_chat_id: CHAT,
        snapshot_id: source.snapshot.into(),
        capture_seq: 0,
        public_metadata: true,
        // Fixture imported ready vectors use synthetic-512. The existing
        // grouped active worker requires the canonical model, so this exact
        // synthetic composition can qualify the lexical index, not a mixed
        // semantic index or a model substitution. Negative below.
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("generation");
    std::fs::create_dir(&out).unwrap();
    let ready = dir.path().join("ready.json");
    let witness = dir.path().join("witness.json");
    if full {
        let wrong_out = dir.path().join("wrong-model-generation");
        std::fs::create_dir(&wrong_out).unwrap();
        let wrong_ready = dir.path().join("wrong-model-ready.json");
        let mut wrong_pin = pin.clone();
        wrong_pin.gemma2_model =
            Some(crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID.to_owned());
        let error = readiness::activate_verified_projection_mode(
            proof.clone(),
            wrong_pin,
            &wrong_out,
            &wrong_ready,
            mode,
        )
        .await
        .err()
        .expect("imported synthetic vectors must refuse canonical model");
        assert!(
            format!("{error:#}")
                .contains("Gemma2 embedding model differs from configured exact model")
        );
        assert!(!wrong_ready.exists());
        proof.validate_initial().await.unwrap();
        let original = database(&copy).await;
        let orig = original.connect().unwrap();
        let same = db.connect().unwrap();
        for name in plan.tables() {
            assert_eq!(row_bag(&same, name).await, row_bag(&orig, name).await);
        }
    }
    let (publisher, gate) =
        readiness::activate_verified_projection_mode(proof, pin.clone(), &out, &ready, mode)
            .await
            .unwrap();
    publisher.refresh().await.unwrap();
    let sealed = readiness::seal_projection_witness_mode(
        &pin,
        &publisher,
        &source.receipt_bytes,
        &witness,
        mode,
    )
    .await;
    let witness_sha = if full {
        assert!(
            sealed.is_err() && !witness.exists(),
            "unqualified full synthetic durable witness"
        );
        None
    } else {
        let sha = sealed.unwrap();
        let envelope: Json = serde_json::from_slice(&std::fs::read(&witness).unwrap()).unwrap();
        assert_eq!(envelope["version"], personal_mode.witness_version());
        Some(sha)
    };
    let reader = publisher.open_revision_current().await.unwrap();
    let rag = CursedRagFixture::start().await;
    let gemma = CursedGemmaFixture::start().await;
    let voice = if grouped {
        Some(crate::features::voice::pipeline::CursedVoiceFixture::start(CHAT, BOT_ID).await)
    } else {
        None
    };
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
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    if let Some(voice) = &voice {
        voice.configure(&mut cfg);
    }
    if full {
        cfg.community.instance.id = "fixture-a".into();
        cfg.source_channel_id = 0;
        cfg.community.first_comment.routes.clear();
        cfg.community.moderation.decision.sticker_embeddings_enabled = false;
        cfg.community.moderation.decision.avatar_enabled = false;
        cfg.community.moderation.qr_evidence_enabled = false;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        plan.require_shadow_retention_profile(&cfg, CHAT).unwrap();
        assert!(
            cfg.rag_enabled
                && cfg.chat_retrieval_embeddings_enabled
                && cfg.chat_retrieval_shadow_enabled
                && cfg.chat_retrieval_evidence_enabled
        );
    }
    assert!(
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_local_at(&reader, CHAT, Utc::now)
            .await
            .is_err()
    );
    let mut state = if unified {
        assert!(
            fresh_state(cfg.clone())
                .await
                .with_staged_native_cursed_profile_at(&reader, CHAT, Utc::now)
                .await
                .is_err()
        );
        assert!(
            fresh_state(cfg.clone())
                .await
                .with_staged_native_cursed_lexical_at(&reader, CHAT, Utc::now)
                .await
                .is_err()
        );
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, {
                let clock = command_clock.clone();
                move || chrono::DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap()
    } else if shared {
        assert!(
            fresh_state(cfg.clone())
                .await
                .with_staged_native_cursed_profile_at(&reader, CHAT, Utc::now)
                .await
                .is_err()
        );
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_lexical_at(&reader, CHAT, Utc::now)
            .await
            .unwrap()
    } else {
        assert!(
            fresh_state(cfg.clone())
                .await
                .with_staged_native_cursed_lexical_at(&reader, CHAT, Utc::now)
                .await
                .is_err()
        );
        fresh_state(cfg.clone())
            .await
            .with_staged_native_cursed_profile_at(&reader, CHAT, Utc::now)
            .await
            .unwrap()
    };
    assert!(
        state
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    let repo = state
        .archive_ingress
        .staged_profile_worker(&state.inbox, state.archive_bot_id, &state.config)
        .unwrap()
        .unwrap();
    let control = Arc::new(std::sync::atomic::AtomicU8::new(0));
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut grouped_actors = if grouped {
        grouped_startup_authors(&db).await
    } else {
        Vec::new()
    };
    grouped_actors.extend([PERSONAL_A, 700001, 900111, GROUPED_LOST_AUTHOR]);
    let grouped_actors = Arc::new(grouped_actors);
    let wire_control = control.clone();
    let wire_calls = calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener,Router::new().fallback(post(move |uri:axum::http::Uri,headers:axum::http::HeaderMap,body:axum::body::Bytes| {
            let mode=wire_control.load(Ordering::SeqCst);
            let calls=wire_calls.clone();
            let grouped_actors=grouped_actors.clone();
            async move {
                let method=uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                calls.lock().unwrap().push(method.clone());
                let actor=if grouped {let p=crate::telegram::test_wire::wire_body(&headers,&body);let id=&p[if method=="getchat"{"chat_id"}else{"user_id"}];let actor=id.as_i64().or_else(||id.as_str().and_then(|v|v.parse().ok())).unwrap();assert!(grouped_actors.contains(&actor));actor}else{PERSONAL_A};
                if mode==1 || (mode==0 && method=="getuserpersonalchatmessages") {
                    return (StatusCode::INTERNAL_SERVER_ERROR,AxumJson(json!({"ok":false,"error_code":500,"description":"synthetic upstream failure"}))).into_response()
                }
                let result=match method.as_str() {
                    "getchat"=>json!({"id":actor,"type":"private","first_name":"Profile fixture","username":if actor==900111{"replay_actor".to_owned()}else if actor==700001{"voice_actor".to_owned()}else if actor!=PERSONAL_A{format!("recovered_{actor}")}else if mode==2{"profile_new".to_owned()}else{"profile_old".to_owned()},"active_usernames":[if actor==PERSONAL_A{"profile_alias".to_owned()}else if actor==900111{"replay_alias".to_owned()}else if actor==700001{"voice_alias".to_owned()}else{format!("recovered_alias_{actor}")}],"bio":"fixture bio","max_reaction_count":0,"accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}}),
                    "getuserprofilephotos"=>json!({"total_count":0,"photos":[]}),
                    "getuserpersonalchatmessages"=>json!([]),
                    _=>panic!("unexpected profile wire method {method}"),
                };
                AxumJson(json!({"ok":true,"result":result})).into_response()
            }
        }))).await.unwrap();
    });
    let bot = Bot::with_client(
        "123456:V9_PROFILE_FIXTURE",
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    let local = Local::start_for(CHAT).await;
    if let Some(voice) = voice.as_ref() {
        let mut historical = BTreeMap::new();
        if full {
            let conn = db.connect().unwrap();
            for name in plan.full_cursed_historical_tables() {
                historical.insert(name, row_bag(&conn, name).await);
            }
            assert_eq!(historical.len(), 43);
        }
        exercise_grouped_workers(
            &mut state,
            &db,
            &local,
            GroupedProviders {
                profile_bot: &bot,
                rag: &rag,
                gemma: &gemma,
                voice,
            },
            command_clock,
            full,
        )
        .await;
        let revision = gate.current().await.unwrap();
        publisher.refresh().await.unwrap();
        let active = publisher.open_revision_current().await.unwrap();
        assert_eq!(
            active
                .qualified_writer_gate(CHAT)
                .await
                .unwrap()
                .current()
                .await
                .unwrap(),
            revision
        );
        let restart_config = state.config.as_ref().clone();
        if full {
            let c = db.connect().unwrap();
            for (name, bag) in &historical {
                assert_eq!(
                    &row_bag(&c, name).await,
                    bag,
                    "historical bag changed: {name}"
                );
            }
            assert!(
                c.query("PRAGMA foreign_key_check", ())
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(c);
            drop(active);
            drop(repo);
            drop(state);
            drop(reader);
            drop(publisher);
            drop(gate);
            drop(db);
            let reopened = readiness::reopen_verified_composed_projection_mode(
                AuditedProjectionProof::from_durable_witness(
                    database(&projected).await,
                    plan,
                    source.snapshot.into(),
                    0,
                    CHAT,
                    source.receipt_sha.into(),
                ),
                pin.clone(),
                &out,
                &ready,
                personal_mode,
            )
            .await
            .unwrap();
            let reader = reopened.open_revision_current().await.unwrap();
            let state = fresh_state(restart_config)
                .await
                .with_staged_native_cursed_unified_at(&reader, CHAT, || {
                    DateTime::from_timestamp(1767225540, 0).unwrap()
                })
                .await
                .unwrap();
            assert_eq!(
                reader
                    .qualified_writer_gate(CHAT)
                    .await
                    .unwrap()
                    .current()
                    .await
                    .unwrap(),
                revision
            );
            let c = state.native_archive_database().unwrap().connect().unwrap();
            for (name, bag) in &historical {
                assert_eq!(
                    &row_bag(&c, name).await,
                    bag,
                    "reopened historical bag changed: {name}"
                );
            }
            assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id IN (998901,998903) AND status='sent' AND lease_expires_at IS NULL",(CHAT,)).await,2);
            assert_eq!(count(&c,"SELECT count(*) FROM post_history_entries WHERE id=2 AND status='ready' AND lease_expires_at IS NULL",()).await,1);
            assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=999110 AND status='ready' AND lease_expires_at IS NULL",(CHAT,)).await,1);
            assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username='profile_old' AND profile_refreshed_at IS NOT NULL",(PERSONAL_A,)).await,1);
            assert!(
                c.query("PRAGMA foreign_key_check", ())
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .is_none()
            );
            rag_empty::audit_files(&source.receipt_path, &source.receipt);
            task.abort();
            return;
        }
        drop(active);
        drop(repo);
        drop(state);
        drop(reader);
        drop(publisher);
        drop(gate);
        drop(db);
        let reopened = readiness::reopen_durable_projection_mode(
            database(&projected).await,
            pin.clone(),
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            mode,
        )
        .await
        .unwrap();
        let reader = reopened.open_revision_current().await.unwrap();
        let state = fresh_state(restart_config.clone())
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, || {
                DateTime::from_timestamp(1767225540, 0).unwrap()
            })
            .await
            .unwrap();
        assert_eq!(
            reader
                .qualified_writer_gate(CHAT)
                .await
                .unwrap()
                .current()
                .await
                .unwrap(),
            revision
        );
        let c = state.native_archive_database().unwrap().connect().unwrap();
        assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id IN (998901,998903) AND status='sent' AND lease_expires_at IS NULL",(CHAT,)).await,2);
        assert_eq!(count(&c,"SELECT count(*) FROM post_history_entries WHERE id=2 AND status='ready' AND lease_expires_at IS NULL",()).await,1);
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=999110 AND status='ready' AND lease_expires_at IS NULL",(CHAT,)).await,1);
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username='profile_old' AND profile_refreshed_at IS NOT NULL",(PERSONAL_A,)).await,1);
        drop(c);
        let mut state = state;
        // A returned identity mismatch is not the recoverable Telegram
        // per-user error. The same selected registration must stop before
        // any worker/replay and irrevocably close this claimed owner queue.
        let mut member_refused = WorkerSupervisor::new();
        let member_db = state.native_archive_database().unwrap();
        let first = script_grouped_startup_members(&member_db, &local, false, true).await[0];
        let before = local.wire.lock().unwrap().ranked_queries.len();
        let error = crate::app::register_selected_local_workers(
            &mut member_refused,
            bot.clone(),
            &local.bot().0,
            &mut state,
            |_, _| panic!("voice registered after member identity refusal"),
        )
        .await
        .err()
        .expect("member identity refusal");
        assert!(
            error
                .to_string()
                .contains("native ranked member response identity mismatch")
        );
        assert!(!member_refused.selected_registration_fresh());
        assert_eq!(member_refused.selected_registered_total(), 0);
        assert!(state.health_archive.is_none());
        assert_eq!(
            &local.wire.lock().unwrap().ranked_queries[before..],
            &[first]
        );
        let c = member_db.connect().unwrap();
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?",
                (999_998_888_i64,)
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_chat_member_snapshots WHERE telegram_user_id=?",
                (999_998_888_i64,)
            )
            .await,
            0
        );
        drop(c);
        drop(member_db);
        drop(state);
        drop(reader);
        drop(reopened);
        let reopened = readiness::reopen_durable_projection_mode(
            database(&projected).await,
            pin.clone(),
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            mode,
        )
        .await
        .unwrap();
        let reader = reopened.open_revision_current().await.unwrap();
        let mut state = fresh_state(restart_config.clone())
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, || {
                DateTime::from_timestamp(1767225540, 0).unwrap()
            })
            .await
            .unwrap();
        let mut failed_workers = WorkerSupervisor::new();
        let member_db = state.native_archive_database().unwrap();
        script_grouped_startup_members(&member_db, &local, false, false).await;
        drop(member_db);
        let error = crate::app::register_selected_local_workers(
            &mut failed_workers,
            bot.clone(),
            &local.bot().0,
            &mut state,
            |workers, _| {
                use crate::features::jobs::worker::WorkerId;
                // Actual selected lanes are installed before injecting the last
                // test-only registrar error. No voice worker or listener started.
                assert_eq!(workers.registered_count(WorkerId::HealthArchive), 1);
                assert_eq!(workers.registered_count(WorkerId::PostHistory), 1);
                assert_eq!(
                    workers.registered_count(WorkerId::ProfileRefreshReconciler),
                    1
                );
                assert_eq!(
                    workers.registered_count(WorkerId::ChatRetrievalEmbedding),
                    1
                );
                anyhow::bail!("synthetic late registrar refusal")
            },
        )
        .await
        .err()
        .expect("late registry refusal");
        assert_eq!(error.to_string(), "synthetic late registrar refusal");
        assert!(state.health_archive.is_none() && !failed_workers.selected_registration_fresh());
        for id in [
            crate::features::jobs::worker::WorkerId::HealthArchive,
            crate::features::jobs::worker::WorkerId::PollInbox,
            crate::features::jobs::worker::WorkerId::ProfileRefresh,
            crate::features::jobs::worker::WorkerId::ProfileRefreshReconciler,
            crate::features::jobs::worker::WorkerId::PostHistory,
            crate::features::jobs::worker::WorkerId::ChatRetrievalEmbedding,
            crate::features::jobs::worker::WorkerId::VoiceTranscription,
            crate::features::jobs::worker::WorkerId::UpdateInboxPrune,
        ] {
            assert_eq!(failed_workers.registered_count(id), 0);
        }
        assert!(
            crate::app::register_selected_local_workers(
                &mut failed_workers,
                bot.clone(),
                &local.bot().0,
                &mut state,
                |_, _| panic!("drained supervisor reused")
            )
            .await
            .is_err()
        );
        // An independent closed/reopened synthetic selected owner tests the
        // actual prepared startup path when the last registered lane exits
        // before replay. The injected failure is not a voice qualification.
        drop(state);
        drop(reader);
        drop(reopened);
        let reopened = readiness::reopen_durable_projection_mode(
            database(&projected).await,
            pin,
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            mode,
        )
        .await
        .unwrap();
        let reader = reopened.open_revision_current().await.unwrap();
        let mut state = fresh_state(restart_config)
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, || {
                DateTime::from_timestamp(1767225540, 0).unwrap()
            })
            .await
            .unwrap();
        const FATAL_REPLAY: i64 = 999991;
        assert_eq!(
            state
                .inbox
                .record_update(
                    BOT_ID,
                    FATAL_REPLAY,
                    "message",
                    message(FATAL_REPLAY, PERSONAL_A, "fatal before replay fixture")
                )
                .await
                .unwrap(),
            crate::db::inbox::InboxDecision::Recorded
        );
        use crate::features::jobs::worker::{WorkerFailure, WorkerId, WorkerTaskExit};
        let mut fatal_workers = WorkerSupervisor::new();
        let member_db = state.native_archive_database().unwrap();
        script_grouped_startup_members(&member_db, &local, false, false).await;
        drop(member_db);
        let (finished, observed) = tokio::sync::oneshot::channel();
        let queue = crate::app::register_selected_local_workers(
            &mut fatal_workers,
            bot.clone(),
            &local.bot().0,
            &mut state,
            move |workers, _| {
                workers.spawn(WorkerId::VoiceTranscription, move |_| async move {
                    finished.send(()).unwrap();
                });
                Ok(())
            },
        )
        .await
        .unwrap();
        observed.await.unwrap(); // single-thread fixture: the injected worker has returned
        let before = local.wire.lock().unwrap().startup_methods.len();
        let (telegram, me) = local.bot();
        let error = crate::app::prepare_selected_dispatcher(
            &mut fatal_workers,
            telegram,
            state.clone(),
            queue,
            &me,
        )
        .await
        .err()
        .expect("fatal worker must prevent actual startup replay");
        assert_eq!(
            error.downcast_ref::<WorkerFailure>(),
            Some(&WorkerFailure {
                worker: WorkerId::VoiceTranscription,
                exit: WorkerTaskExit::Completed
            })
        );
        assert_eq!(local.wire.lock().unwrap().startup_methods.len(), before);
        assert_eq!(fatal_workers.selected_registered_total(), 0);
        assert!(!fatal_workers.selected_registration_fresh());
        let c = state.native_archive_database().unwrap().connect().unwrap();
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=? AND status='pending' AND attempts=0",(BOT_ID,FATAL_REPLAY)).await,1);
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (CHAT, FATAL_REPLAY)
            )
            .await,
            0
        );
        drop(c);
        state.health_archive = None;
        task.abort();
        rag_empty::audit_files(&source.receipt_path, &source.receipt);
        return;
    }
    let mut workers = WorkerSupervisor::new();
    let queue =
        spawn_selected_staged_profile_refresh_workers(&mut workers, bot.clone(), &state).unwrap();
    assert!(
        spawn_selected_staged_profile_refresh_workers(&mut workers, bot.clone(), &state).is_err()
    );
    let payload = message(
        999110,
        PERSONAL_A,
        if shared {
            "profile queue fixture a a 7 123 Оля, что ты сделала оля что ты сделала"
        } else {
            "profile queue fixture"
        },
    );
    let (foreign, _rx) = ProfileRefreshQueue::new(8);
    assert!(
        dispatch(&state, &local, foreign, payload.clone())
            .await
            .is_err()
    );
    let c = db.connect().unwrap();
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=999110",
            (CHAT,)
        )
        .await,
        0
    );
    dispatch(&state, &local, queue.clone(), payload.clone())
        .await
        .unwrap();
    dispatch(&state, &local, queue.clone(), payload.clone())
        .await
        .unwrap();
    let mut bot_payload = message(
        999111,
        PERSONAL_B,
        "profile queue fixture botfixturelexicaloriginal https://example.test/bot-initial",
    );
    bot_payload["message"]["from"]["is_bot"] = json!(true);
    let initial: teloxide::types::Message =
        serde_json::from_value(bot_payload["message"].clone()).unwrap();
    // Plain bot text is an ordinary archive observation, not an outgoing
    // confirmation or a command actor. It must not enqueue profile refresh.
    dispatch(&state, &local, queue.clone(), bot_payload.clone())
        .await
        .unwrap();
    dispatch(&state, &local, queue.clone(), bot_payload.clone())
        .await
        .unwrap();
    let mut edited_wire = bot_payload["message"].clone();
    edited_wire["edit_date"] = json!(1767225610);
    edited_wire["text"] =
        json!("profile queue fixture botfixturelexicalnew https://example.test/bot-updated");
    let edited: teloxide::types::Message = serde_json::from_value(edited_wire.clone()).unwrap();
    let edit = json!({"update_id":999113,"edited_message":edited_wire});
    dispatch(&state, &local, queue.clone(), edit.clone())
        .await
        .unwrap();
    dispatch(&state, &local, queue.clone(), edit).await.unwrap();
    // Different update identity with the original after a newer edit still
    // must not replace the current revision or add history.
    bot_payload["update_id"] = json!(999114);
    dispatch(&state, &local, queue.clone(), bot_payload)
        .await
        .unwrap();
    for command in ["/me", "/unqualified_fixture"] {
        let mut command_wire = message(999115, PERSONAL_B, command);
        command_wire["message"]["from"]["is_bot"] = json!(true);
        assert!(
            dispatch(&state, &local, queue.clone(), command_wire)
                .await
                .is_err()
        );
    }
    assert_eq!(local.count(), (0, 0));
    // Do not widen unrelated bot media admission (repository direct call
    // avoids a fabricated pending dispatcher update for this refusal).
    let mut denied_wire = message(999116, PERSONAL_B, "")["message"].clone();
    denied_wire["from"]["is_bot"] = json!(true);
    denied_wire.as_object_mut().unwrap().remove("text");
    denied_wire["photo"] = json!([{"file_id":"fixture-photo","file_unique_id":"fixture-photo-unique","width":1,"height":1}]);
    let denied: teloxide::types::Message = serde_json::from_value(denied_wire).unwrap();
    assert!(
        state
            .archive_ingress
            .ingest_message(&denied, &state.config, None)
            .await
            .is_err()
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id IN (999115,999116)",(CHAT,)).await,0);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=999115",
            (BOT_ID,)
        )
        .await,
        0
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id IN (999111,999113,999114) AND status='done'",(BOT_ID,)).await,3);
    let mut bot_poll = message(999112, PERSONAL_B, "");
    bot_poll["message"]["from"]["is_bot"] = json!(true);
    bot_poll["message"].as_object_mut().unwrap().remove("text");
    bot_poll["message"]["poll"] = json!({"id":"fixture-profile-bot-poll","question":"Synthetic poll","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":0,"options":[{"persistent_id":"profile0","text":"Zero","voter_count":0},{"persistent_id":"profile1","text":"One","voter_count":0}]});
    dispatch(&state, &local, queue.clone(), bot_poll)
        .await
        .unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=999112 AND user_id=?2",(CHAT,PERSONAL_B)).await,1);
    workers.shutdown_and_drain().await;
    assert_eq!(calls.lock().unwrap().len(), 3);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?1 AND username='profile_old' AND profile_refreshed_at IS NOT NULL AND personal_channel_refreshed_at IS NULL",(PERSONAL_A,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=?1 AND observation_id=51",(PERSONAL_A,)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=?1",
            (PERSONAL_B,)
        )
        .await,
        0
    );

    // Independent PG oracle uses the same typed wire and existing writer.
    let raw = std::env::var("TEST_DATABASE_URL").expect("disposable network-none PG16 fixture");
    let parsed = url::Url::parse(&raw).unwrap();
    assert_eq!(parsed.host_str(), Some("localhost"));
    assert_eq!(parsed.path(), "/poll_contract");
    assert!(
        parsed
            .query_pairs()
            .any(|(key, value)| key == "host" && value.starts_with("/srv/cache/tmp/"))
    );
    let pg = sqlx::PgPool::connect(&raw).await.unwrap();
    crate::db::migrate(&pg).await.unwrap();
    // The disposable oracle starts with the historical migration's default
    // public scope. Provision exactly this synthetic chat under the same
    // lock protocol as the real provisioner; keep the reviewed views intact.
    let mut provision = pg.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::features::chat_read_api::types::MCP_INSTANCE_SCOPE_LOCK_KEY)
        .execute(&mut *provision)
        .await
        .unwrap();
    let scope = sqlx::query("UPDATE mcp_private.instance_scope SET instance_id=$1,discussion_chat_id=$2,source_channel_id=NULL WHERE scope_key=true")
        .bind("cursed-profile-v9")
        .bind(CHAT)
        .execute(&mut *provision)
        .await
        .unwrap();
    assert_eq!(scope.rows_affected(), 1);
    provision.commit().await.unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT mcp_private.matches_instance_scope($1,$2,NULL)")
            .bind("cursed-profile-v9")
            .bind(CHAT)
            .fetch_one(&pg)
            .await
            .unwrap()
    );
    // Original PostgreSQL production archive writers are the oracle. Same
    // input/duplicate/new edit/stale original; no provider or live network.
    let human: teloxide::types::Message =
        serde_json::from_value(payload["message"].clone()).unwrap();
    crate::db::telegram::save_telegram_message(&pg, &human, &state.config)
        .await
        .unwrap();
    let first = crate::db::telegram::save_telegram_message(&pg, &initial, &state.config)
        .await
        .unwrap();
    assert!(first.inserted && first.applied);
    assert!(
        !crate::db::telegram::save_telegram_message(&pg, &initial, &state.config)
            .await
            .unwrap()
            .inserted
    );
    assert!(
        crate::db::telegram::save_edited_telegram_message(&pg, &edited, &state.config)
            .await
            .unwrap()
            .applied
    );
    assert!(
        !crate::db::telegram::save_edited_telegram_message(&pg, &edited, &state.config)
            .await
            .unwrap()
            .applied
    );
    assert!(
        !crate::db::telegram::save_telegram_message(&pg, &initial, &state.config)
            .await
            .unwrap()
            .applied
    );
    verify_bot_text_archive(&c, &pg, &state, &gate).await;
    let user: teloxide::types::User =
        serde_json::from_value(payload["message"]["from"].clone()).unwrap();
    crate::db::telegram::upsert_user_profile(&pg, &user)
        .await
        .unwrap();
    refresh_profile(&bot, &pg, PERSONAL_A).await.unwrap();
    parity(&c, &pg).await;
    let now = Utc::now();
    let token = repo.begin(PERSONAL_A, now).await.unwrap().unwrap();
    let stale = repo.begin(PERSONAL_A, now).await.unwrap().unwrap();
    control.store(1, Ordering::SeqCst);
    let error = fetch_selected_profile_details(&bot, PERSONAL_A)
        .await
        .err()
        .unwrap();
    repo.fail(token, &error.to_string(), now).await.unwrap();
    assert!(repo.fail(stale, "stale error", now).await.is_err());
    crate::db::telegram::mark_user_profile_refresh_error(&pg, PERSONAL_A, &error.to_string())
        .await
        .unwrap();
    parity(&c, &pg).await;
    let due = now + chrono::Duration::seconds(60);
    assert!(
        repo.begin(PERSONAL_A, now + chrono::Duration::seconds(59))
            .await
            .unwrap()
            .is_none()
    );
    control.store(2, Ordering::SeqCst);
    let token = repo.begin(PERSONAL_A, due).await.unwrap().unwrap();
    assert!(
        repo.finish_with_rollback_probe(
            token,
            fetch_selected_profile_details(&bot, PERSONAL_A)
                .await
                .unwrap(),
            due
        )
        .await
        .is_err()
    );
    // All profile/alias/identity effects and sequence advancement rollback.
    parity(&c, &pg).await;
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=?1",
            (PERSONAL_A,)
        )
        .await,
        1
    );
    plan.validate_profile_observation_floor(&c, false)
        .await
        .unwrap();
    let token = repo.begin(PERSONAL_A, due).await.unwrap().unwrap();
    repo.finish(
        token,
        fetch_selected_profile_details(&bot, PERSONAL_A)
            .await
            .unwrap(),
        due,
    )
    .await
    .unwrap();
    refresh_profile(&bot, &pg, PERSONAL_A).await.unwrap();
    parity(&c, &pg).await;
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=?1 AND observation_id=52 AND username_normalized='profile_new'",(PERSONAL_A,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id IN (1,2,50,51)",()).await,4);
    assert!(repo.begin(PERSONAL_A, due).await.unwrap().is_none());
    if shared {
        let activation = gate.personal_activation().unwrap();
        assert!(activation.supports_shared_lexical());
        let stage = state.native_topword.as_ref().unwrap();
        // Full DTO parity against original same-source scorer for exact
        // single/phrase/short/numeric/self-query/zero and arbitrary K.
        let mut verify_db = db.connect().unwrap();
        let tx = verify_db
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await
            .unwrap();
        activation.validate(&tx).await.unwrap();
        let closure = activation.audit_shared_lexical(&tx).await.unwrap();
        assert_eq!(closure.len(), 64);
        // Verify exact real layout lookup choices; failing planner is not
        // a speed qualification even if the DTO is correct.
        for (sql, index, keys) in [
            (
                "EXPLAIN QUERY PLAN SELECT user_id,messages FROM native_personal_word_counts INDEXED BY native_personal_word_token WHERE chat_id=? AND word=?",
                "native_personal_word_token",
                &["chat_id", "word"][..],
            ),
            (
                "EXPLAIN QUERY PLAN SELECT word,occurrences FROM native_personal_word_counts INDEXED BY native_personal_word_rank WHERE chat_id=? AND user_id=999101 AND personal_eligible=1 ORDER BY occurrences DESC,word",
                "native_personal_word_rank",
                &["chat_id", "user_id", "personal_eligible"][..],
            ),
            (
                "EXPLAIN QUERY PLAN UPDATE native_personal_word_counts INDEXED BY sqlite_autoindex_native_personal_word_counts_1 SET occurrences=1,messages=1 WHERE chat_id=? AND user_id=999101 AND word=?",
                "sqlite_autoindex_native_personal_word_counts_1",
                &["chat_id", "user_id", "word"][..],
            ),
            (
                "EXPLAIN QUERY PLAN DELETE FROM native_personal_word_counts INDEXED BY sqlite_autoindex_native_personal_word_counts_1 WHERE chat_id=? AND user_id=999101 AND word=?",
                "sqlite_autoindex_native_personal_word_counts_1",
                &["chat_id", "user_id", "word"][..],
            ),
        ] {
            // Parameter counts differ for rank probe; EXPLAIN is read-only.
            let mut rows = if index == "native_personal_word_rank" {
                tx.query(sql, (CHAT,)).await.unwrap()
            } else {
                tx.query(sql, (CHAT, "a")).await.unwrap()
            };
            let mut seek = false;
            while let Some(r) = rows.next().await.unwrap() {
                let detail = r.get::<String>(3).unwrap();
                println!("v10 lexical actual plan {detail}");
                seek |= detail.contains("SEARCH")
                    && detail.contains(index)
                    && keys.iter().all(|k| detail.contains(k));
            }
            assert!(seek, "shared lexical plan missing precise seek {index}");
        }
        for word in [
            "a",
            "7",
            "123",
            "оля",
            "оля что ты сделала",
            "что",
            "missing",
            "profile",
            "queue fixture",
        ] {
            for limit in [0, 1, 20] {
                let baseline = crate::features::stats::turso::top_word_source_oracle(
                    &tx,
                    CHAT,
                    word,
                    limit,
                    activation.lexical_profile(),
                )
                .await
                .unwrap();
                assert_eq!(stage.rows(CHAT, word, limit).await.unwrap(), baseline);
            }
        }
        let counts = activation.counts(&tx, PERSONAL_A).await.unwrap();
        assert_eq!(counts.get("оля"), Some(&2));
        for key in ["a", "7", "123"] {
            assert!(!counts.contains_key(key));
        }
        let mut physical=tx.query("SELECT occurrences,messages,personal_eligible FROM native_personal_word_counts WHERE chat_id=? AND user_id=? AND word='a'",(CHAT,PERSONAL_A)).await.unwrap();
        let r = physical.next().await.unwrap().unwrap();
        assert_eq!(
            (
                r.get::<i64>(0).unwrap(),
                r.get::<i64>(1).unwrap(),
                r.get::<i64>(2).unwrap()
            ),
            (2, 1, 0)
        );
        assert!(physical.next().await.unwrap().is_none());
        drop(physical);
        tx.commit().await.unwrap();
        let command = personal_command(999125, "/topword a -p", None);
        local.script(Outcome::Confirmed);
        dispatch(&state, &local, queue.clone(), command.clone())
            .await
            .unwrap();
        assert_eq!(
            intent(&state, 999125).await,
            ("confirmed".into(), 1, Some(995501), "done".into())
        );
        let io = personal_io(&local);
        dispatch(&state, &local, queue.clone(), command)
            .await
            .unwrap();
        assert_eq!(personal_io(&local), io);
        let rows = stage.rows(CHAT, "a", 20).await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect::<Vec<_>>(),
            [(PERSONAL_A, 2, 1)]
        );
        // Source bypass in a real owner transaction must invalidate the
        // shared epoch; abort leaves the typed view unchanged.
        let tx = verify_db
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        tx.execute(
            "UPDATE telegram_messages SET text='stale' WHERE chat_id=? AND message_id=999110",
            (CHAT,),
        )
        .await
        .unwrap();
        assert!(activation.validate(&tx).await.is_err());
        tx.rollback().await.unwrap();
        assert_eq!(stage.rows(CHAT, "a", 20).await.unwrap(), rows);
        let tx = verify_db
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await
            .unwrap();
        assert_eq!(
            activation.audit_shared_lexical(&tx).await.unwrap().len(),
            64
        );
        tx.commit().await.unwrap();
    } else {
        // Old V9 route must not gain the new V10 capability.
        let before = personal_io(&local);
        assert!(
            dispatch(
                &state,
                &local,
                queue.clone(),
                personal_command(999125, "/topword a -p", None)
            )
            .await
            .is_err()
        );
        assert_eq!(personal_io(&local), before);
    }
    if unified {
        command_clock.store(Utc::now().timestamp(), Ordering::SeqCst);
        exercise_unified_stats(&state, &local, &queue, &pg, &gate, &command_clock).await;
    } else {
        let before = personal_io(&local);
        assert!(
            dispatch(
                &state,
                &local,
                queue.clone(),
                personal_command(998880, "/stats_day -p", None)
            )
            .await
            .is_err()
        );
        assert_eq!(personal_io(&local), before);
    }
    if forward_copy {
        prepare_partial_sending_page(&state, &local).await;
    }
    let ping = exercise_durable_ping(&mut state, &db, unified).await;
    assert_eq!(rag.counts(), (0, 0));
    assert_eq!(gemma.calls(), 0);
    publisher.refresh().await.unwrap();
    let current = publisher.open_revision_current().await.unwrap();
    verify_bot_lexical_visibility(&pg, &current).await;
    drop(current);
    let revision = gate.current().await.unwrap();
    let forward_receipts = if forward_copy {
        Some(forward_receipt_images(&state).await)
    } else {
        None
    };
    drop(c);
    drop(repo);
    drop(queue);
    drop(state);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(db);
    // All staged workers have drained and the ping wire explicitly dropped
    // its database owner. The only reopened authority is the independent
    // same-owner synthetic copy. Never open the frozen original again.
    let forward_path = dir.path().join("forward-copy.db");
    let frozen_files = if forward_copy {
        assert!(
            std::fs::metadata(wal(&projected)).unwrap().len() > 0,
            "expected nonempty closed owner WAL"
        );
        std::fs::File::open(&projected).unwrap().sync_all().unwrap();
        std::fs::File::open(wal(&projected))
            .unwrap()
            .sync_all()
            .unwrap();
        let pins = [hash(&projected), hash(&wal(&projected))];
        assert!(!forward_path.exists() && !wal(&forward_path).exists());
        copy_pair(&projected, &forward_path);
        assert_eq!([hash(&forward_path), hash(&wal(&forward_path))], pins);
        assert_eq!([hash(&projected), hash(&wal(&projected))], pins);
        Some(pins)
    } else {
        None
    };
    let db = database(if forward_copy {
        &forward_path
    } else {
        &projected
    })
    .await;
    assert!(
        readiness::reopen_durable_projection_mode(
            db.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            ProjectionMode::Composed(ComposedPersonalMode::CursedLocalV1)
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            db.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            ProjectionMode::Composed(if shared {
                ComposedPersonalMode::CursedProfileV1
            } else {
                ComposedPersonalMode::CursedLexicalV1
            })
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            db.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            witness_sha.as_deref().expect("qualified old witness"),
            source.receipt_sha,
            &source.receipt_bytes,
            ProjectionMode::Composed(if unified {
                ComposedPersonalMode::CursedLexicalV1
            } else {
                ComposedPersonalMode::CursedUnifiedV1
            })
        )
        .await
        .is_err()
    );
    let reopened = readiness::reopen_durable_projection_mode(
        db,
        pin,
        &out,
        &ready,
        &witness,
        witness_sha.as_deref().expect("qualified old witness"),
        source.receipt_sha,
        &source.receipt_bytes,
        mode,
    )
    .await
    .unwrap();
    let reader = reopened.open_revision_current().await.unwrap();
    assert_eq!(
        reader
            .qualified_writer_gate(CHAT)
            .await
            .unwrap()
            .current()
            .await
            .unwrap(),
        revision
    );
    let mut state = if unified {
        fresh_state(cfg)
            .await
            .with_staged_native_cursed_unified_at(&reader, CHAT, {
                let clock = command_clock.clone();
                move || chrono::DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap()
    } else if shared {
        fresh_state(cfg)
            .await
            .with_staged_native_cursed_lexical_at(&reader, CHAT, Utc::now)
            .await
            .unwrap()
    } else {
        fresh_state(cfg)
            .await
            .with_staged_native_cursed_profile_at(&reader, CHAT, Utc::now)
            .await
            .unwrap()
    };
    if let Some(expected) = &forward_receipts {
        assert_eq!(
            &forward_receipt_images(&state).await,
            expected,
            "independent copied owner receipt image differs before recovery"
        );
    }
    if shared {
        let rows = state
            .native_topword
            .as_ref()
            .unwrap()
            .rows(CHAT, "a", 20)
            .await
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| (r.user_id, r.occurrences, r.messages))
                .collect::<Vec<_>>(),
            [(PERSONAL_A, 2, 1)]
        );
    }
    assert!(
        state
            .archive_ingress
            .staged_profile_worker(&state.inbox, state.archive_bot_id, &state.config)
            .unwrap()
            .is_some()
    );
    let reopened_db = state.native_archive_database().unwrap();
    let reopened_c = reopened_db.connect().unwrap();
    let reopened_gate = reader.qualified_writer_gate(CHAT).await.unwrap();
    verify_bot_text_archive(&reopened_c, &pg, &state, &reopened_gate).await;
    verify_bot_lexical_visibility(&pg, &reader).await;
    if unified {
        // Reopened page/parent validation has already verified the bound
        // digests, including failed/partial pages, before actor admission.
        let (queue, _rx) = ProfileRefreshQueue::new(8);
        let before = personal_io(&local);
        if let Some(expected) = &forward_receipts {
            let command = personal_command(FORWARD_SENDING_PAGE, "/topreact -p", None);
            dispatch(&state, &local, queue.clone(), command.clone())
                .await
                .unwrap();
            assert_eq!(
                personal_io(&local),
                before,
                "durably sending next page caused external I/O on restart"
            );
            assert_eq!(
                intent(&state, FORWARD_SENDING_PAGE).await,
                ("unknown".into(), 1, None, "dead".into())
            );
            let after = forward_receipt_images(&state).await;
            assert_eq!(
                &after[1..],
                &expected[1..],
                "recovery changed another command receipt"
            );
            assert_eq!(after[0].batch, expected[0].batch);
            assert_eq!(
                after[0].pages[0], expected[0].pages[0],
                "confirmed address or its receipt changed"
            );
            assert_eq!(
                &after[0].pages[2..],
                &expected[0].pages[2..],
                "unsent suffix changed"
            );
            assert_eq!(after[0].addresses, expected[0].addresses);
            let pages = stored_pages(&state, FORWARD_SENDING_PAGE).await;
            assert_eq!(
                (pages[1].1.as_str(), pages[1].2, pages[1].3),
                ("unknown", 1, None)
            );
            dispatch(&state, &local, queue.clone(), command)
                .await
                .unwrap();
            assert_eq!(
                forward_receipt_images(&state).await,
                after,
                "terminal duplicate altered receipt"
            );
            assert_eq!(personal_io(&local), before);
        }
        for (id, text) in [
            (998880, "/stats_day -p"),
            (998891, "/topreact -p"),
            (998892, "/me -p"),
            (998893, "/topreact -p"),
        ] {
            dispatch(
                &state,
                &local,
                queue.clone(),
                personal_command(id, text, None),
            )
            .await
            .unwrap();
        }
        assert_eq!(personal_io(&local), before);
        let pending = personal_command(998894, "/topreact -p", None);
        assert!(
            dispatch(&state, &local, queue.clone(), pending.clone())
                .await
                .is_err()
        );
        assert_eq!(personal_io(&local), before);
        let frozen = stored_pages(&state, 998894).await;
        command_clock.fetch_add(121, Ordering::SeqCst);
        for _ in &frozen[1..] {
            local.script(Outcome::Confirmed);
        }
        dispatch(&state, &local, queue, pending).await.unwrap();
        let completed = stored_pages(&state, 998894).await;
        assert_eq!(completed[0], frozen[0]);
        assert_eq!(completed[1].2, 2);
        assert!(completed.iter().all(|r| r.1 == "confirmed"));
        assert_eq!(
            completed.iter().map(|r| &r.4).collect::<Vec<_>>(),
            frozen.iter().map(|r| &r.4).collect::<Vec<_>>()
        );
        assert_eq!(intent(&state, 998894).await.0, "confirmed");
        if let Some(expected) = &forward_receipts {
            let final_images = forward_receipt_images(&state).await;
            assert_eq!(
                final_images[1], expected[1],
                "completed batch changed on duplicate"
            );
            assert_eq!(
                final_images[2], expected[2],
                "terminal unknown batch changed on duplicate"
            );
            assert_eq!(final_images[3].batch, expected[3].batch);
            assert_eq!(
                final_images[3].pages[0], expected[3].pages[0],
                "known retry changed confirmed prefix receipt"
            );
            assert_eq!(
                final_images[3].addresses[0], expected[3].addresses[0],
                "known retry changed confirmed prefix archive address"
            );
        }
    }
    exercise_reopened_pings(&mut state, &ping).await;
    if let Some(expected) = &frozen_files {
        assert_eq!(
            &[hash(&projected), hash(&wal(&projected))],
            expected,
            "frozen owner changed after forward recovery on independent copy"
        );
        assert_eq!(rag.counts(), (0, 0));
        assert_eq!(gemma.calls(), 0);
        eprintln!(
            "synthetic closed Cursed V11 forward copy: confirmed prefix, sending→unknown, no duplicate wire, known retry resumes only due; frozen source pair unchanged"
        );
    }
    task.abort();
    pg.close().await;
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}

const FORWARD_SENDING_PAGE: i64 = 998875;

// Actual staged repository and local wire; use the already rendered frozen
// vector from the current selected synthetic report, not a new renderer.
async fn prepare_partial_sending_page(state: &AppState, local: &Local) {
    use crate::features::stats::native_topword::{PageClaim, PageFinish, Receipt};
    let command = personal_command(FORWARD_SENDING_PAGE, "/topreact -p", None);
    let frozen = stored_pages(state, 998891)
        .await
        .into_iter()
        .map(|r| r.4)
        .collect::<Vec<_>>();
    assert!(frozen.len() >= 3);
    prepared_without_send(state, command.clone(), false).await;
    let key = page_key(state, command);
    let stage = state.native_topword.as_ref().unwrap();
    stage.freeze_pages(&key, frozen.clone()).await.unwrap();
    let PageClaim::Send {
        ordinal,
        attempt,
        html,
    } = stage.next_page(&key).await.unwrap()
    else {
        panic!("first page not claimed")
    };
    assert_eq!(
        (ordinal, attempt, html.as_str()),
        (0, 1, frozen[0].as_str())
    );
    local.script(Outcome::Confirmed);
    let (bot, _) = local.bot();
    crate::telegram::archive::scope(state, async {
        let message = crate::telegram::render::send_html(&bot, ChatId(CHAT), html)
            .await
            .unwrap();
        assert!(crate::telegram::archive::committed().await);
        assert_eq!(
            stage
                .finish_page(&key, ordinal, attempt, Receipt::Confirmed(message.id.0))
                .await
                .unwrap(),
            PageFinish::Continue
        );
    })
    .await;
    let before = personal_io(local);
    let PageClaim::Send {
        ordinal,
        attempt,
        html,
    } = stage.next_page(&key).await.unwrap()
    else {
        panic!("second page not claimed")
    };
    assert_eq!(
        (ordinal, attempt, html.as_str()),
        (1, 1, frozen[1].as_str())
    );
    // Do not call Telegram after durable claim: the restart must still treat
    // the phase conservatively as unknown, never assume not sent.
    assert_eq!(personal_io(local), before);
    let pages = stored_pages(state, FORWARD_SENDING_PAGE).await;
    assert_eq!(pages[0].1, "confirmed");
    assert!(pages[0].3.is_some_and(|id| id > 0));
    assert_eq!(
        (pages[1].1.as_str(), pages[1].2, pages[1].3),
        ("sending", 1, None)
    );
    assert!(
        pages[2..]
            .iter()
            .all(|p| p.1 == "prepared" && p.2 == 0 && p.3.is_none())
    );
    assert_eq!(
        intent(state, FORWARD_SENDING_PAGE).await,
        ("prepared".into(), 0, None, "pending".into())
    );
}

#[derive(Debug, PartialEq)]
struct ForwardReceiptImage {
    inbox: Vec<Vec<turso::Value>>,
    intent: Vec<Vec<turso::Value>>,
    batch: Vec<Vec<turso::Value>>,
    pages: Vec<Vec<turso::Value>>,
    addresses: Vec<Vec<turso::Value>>,
}

// Current staged exact schema checked independently by reopen and stage
// admission. Preserve full typed fields and exact bot archive address facts
// for the four synthetic receipts; never print a row or private data.
async fn forward_receipt_images(state: &AppState) -> Vec<ForwardReceiptImage> {
    async fn rows(c: &turso::Connection, sql: &str, id: i64, n: usize) -> Vec<Vec<turso::Value>> {
        let mut r = c.query(sql, (BOT_ID, id)).await.unwrap();
        let mut all = Vec::new();
        while let Some(row) = r.next().await.unwrap() {
            all.push((0..n).map(|i| row.get_value(i).unwrap()).collect());
        }
        all
    }
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut images = Vec::new();
    for id in [FORWARD_SENDING_PAGE, 998891, 998893, 998894] {
        let image=ForwardReceiptImage {
            inbox: rows(&c,"SELECT * FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2",id,9).await,
            intent: rows(&c,"SELECT * FROM native_topword_reply_intents WHERE bot_id=?1 AND update_id=?2",id,13).await,
            batch: rows(&c,"SELECT * FROM native_stats_reply_batches WHERE bot_id=?1 AND update_id=?2",id,4).await,
            pages: rows(&c,"SELECT * FROM native_stats_reply_pages WHERE bot_id=?1 AND update_id=?2 ORDER BY ordinal",id,12).await,
            addresses: rows(&c,"SELECT p.ordinal,m.chat_id,m.message_id,m.user_id,m.text,m.raw_json FROM native_stats_reply_pages p JOIN native_topword_reply_intents i USING(bot_id,update_id) JOIN telegram_messages m ON m.chat_id=i.chat_id AND m.message_id=p.telegram_message_id WHERE p.bot_id=?1 AND p.update_id=?2 AND p.state='confirmed' ORDER BY p.ordinal",id,6).await,
        };
        assert_eq!(
            (image.inbox.len(), image.intent.len(), image.batch.len()),
            (1, 1, 1)
        );
        assert!(image.pages.len() >= 3 && !image.addresses.is_empty());
        images.push(image);
    }
    images
}

/// All qualified stats classes on the same composed owner, no secondary
/// archive handle or provider call. The original source-fold comparison
/// qualifies all-time ranks over imported rows; a fresh dominant synthetic
/// corpus independently exercises PG period and reaction DTO/render parity.
async fn exercise_unified_stats(
    state: &AppState,
    local: &Local,
    queue: &ProfileRefreshQueue,
    pg: &sqlx::PgPool,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
    clock: &Arc<std::sync::atomic::AtomicI64>,
) {
    use crate::features::stats::{
        render_html, render_rich, repo, service,
        strings::StatsStrings,
        types::{RankingLookback, ReportWindow, StatsPeriod},
    };
    const PEER: i64 = 999199;
    let db = state.native_archive_database().unwrap();
    let activation = gate.personal_activation().unwrap();
    assert!(activation.supports_unified_stats());
    let stage = state.native_topword.as_ref().unwrap();
    // Actual archive uses wall-clock ingestion time, not report clock or
    // Telegram event date. Observe real inserted rows and sample one end
    // after the shared synthetic cohort is committed on both backends.
    let now = Utc::now();
    for i in 0..20i64 {
        let id = 998800 + i;
        let mut payload = message(id, PEER, &format!("{} unifiedfixture {i}", "<".repeat(160)));
        payload["message"]["date"] = json!(now.timestamp() - 60 - i);
        payload["message"]["from"]["first_name"] = json!("X".repeat(64));
        let source: teloxide::types::Message =
            serde_json::from_value(payload["message"].clone()).unwrap();
        // Profile queue is already drained after its lifecycle test. Seed
        // through the existing canonical archive writer, not raw SQL or
        // a fake successful dispatch. Stats commands use the actual router.
        state
            .archive_ingress
            .ingest_message(&source, &state.config, Some(id))
            .await
            .unwrap();
        crate::db::telegram::save_telegram_message(pg, &source, &state.config)
            .await
            .unwrap();
        let reaction = json!({"update_id":998830+i,"message_reaction_count":{"chat":payload["message"]["chat"],"message_id":id,"date":now.timestamp()-10,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":10000-i}]}});
        let count_update: teloxide::types::MessageReactionCountUpdated =
            serde_json::from_value(reaction["message_reaction_count"].clone()).unwrap();
        crate::db::telegram::save_message_reaction_count(pg, &count_update)
            .await
            .unwrap();
        dispatch(state, local, queue.clone(), reaction)
            .await
            .unwrap();
    }
    let c = db.connect().unwrap();
    // Use second-resolution fixture clock, strictly after actual latest
    // ingestion. No timestamp/history rewrite or archive clock injection.
    let now = DateTime::<Utc>::from_timestamp(Utc::now().timestamp() + 1, 0).unwrap();
    clock.store(now.timestamp(), Ordering::SeqCst);
    // Every subsequent real archived command must occur at or after the
    // sampled half-open end. Avoid a test scheduling race during the
    // remaining fraction of this wall-clock second.
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while Utc::now() < now {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let strings = [StatsStrings::russian(), StatsStrings::english()];
    let rank_refresh = |ids: Vec<i64>| {
        let mut w = local.wire.lock().unwrap();
        assert!(w.ranked_members.is_empty());
        w.personal_report = false;
        w.ranked_members
            .extend(ids.into_iter().map(|id| (id, None)));
    };
    for (id, text, period) in [
        (998880, "/stats_day -p", StatsPeriod::Day),
        (998881, "/stats_week -p", StatsPeriod::Week),
        (998882, "/stats_month -p", StatsPeriod::Month),
        (998883, "/status week -p", StatsPeriod::Week),
    ] {
        let mut report = stage.chat_stats(CHAT, period).await.unwrap();
        report.member_count = Some(123);
        let expected = strings
            .each_ref()
            .map(|s| render_html::chat_stats(&report, &state.render_time, s));
        local
            .wire
            .lock()
            .unwrap()
            .member_script
            .push_back(Some(123));
        let cmd = personal_command(id, text, None);
        local.script(Outcome::Confirmed);
        dispatch(state, local, queue.clone(), cmd.clone())
            .await
            .unwrap();
        {
            let w = local.wire.lock().unwrap();
            let (method, body) = w.requests.last().unwrap();
            assert_eq!(method, "sendmessage");
            assert!(
                expected
                    .iter()
                    .any(|e| body["text"].as_str() == Some(e.as_str())),
                "chat stats {text}: actual {:?}, source expected {:?}",
                body["text"],
                expected
            );
            assert!(w.member_script.is_empty());
        }
        assert_eq!(intent(state, id).await.0, "confirmed");
        let before = personal_io(local);
        dispatch(state, local, queue.clone(), cmd).await.unwrap();
        assert_eq!(personal_io(local), before);
    }
    for (id, text, ascending) in [
        (998884, "/topmsg -p", false),
        (998885, "/bottommsg -p", true),
    ] {
        let (refresh, top, _bottom) =
            crate::features::stats::turso::verify_v5_rank_projection_snapshot(
                &c,
                CHAT,
                &activation,
            )
            .await
            .unwrap();
        // The ordinary dispatcher archives the human command before its
        // ranking query. The canonical PG-compatible all-time population
        // counts these authored rows; lexical /topword exclusion is not a
        // ranking exclusion. Compare the rendered result against an exact
        // post-dispatch raw-source fold, and prove the only count delta.
        let before = top
            .iter()
            .map(|r| (r.user_id, r.messages))
            .collect::<std::collections::BTreeMap<_, _>>();
        let before_calls = local.wire.lock().unwrap().ranked_queries.len();
        rank_refresh(refresh);
        local.script(Outcome::Confirmed);
        dispatch(
            state,
            local,
            queue.clone(),
            personal_command(id, text, None),
        )
        .await
        .unwrap();
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=? AND user_id=? AND text=?",(CHAT,id,PERSONAL_A,text)).await,1);
        let (after_refresh, top, bottom) =
            crate::features::stats::turso::verify_v5_rank_projection_snapshot(
                &c,
                CHAT,
                &activation,
            )
            .await
            .unwrap();
        let mut delta = before;
        *delta
            .get_mut(&PERSONAL_A)
            .expect("command actor already observed") += 1;
        assert_eq!(
            top.iter()
                .map(|r| (r.user_id, r.messages))
                .collect::<std::collections::BTreeMap<_, _>>(),
            delta
        );
        let report = service::ranked_message_report(if ascending { bottom } else { top }, None);
        let expected = strings.each_ref().map(|s| {
            if ascending {
                render_html::bottom_messages(&report, s)
            } else {
                render_html::top_messages(&report, s)
            }
        });
        let w = local.wire.lock().unwrap();
        assert!(w.ranked_members.is_empty());
        let mut queried = w.ranked_queries[before_calls..].to_vec();
        queried.sort_unstable();
        let mut expected_refresh = after_refresh;
        expected_refresh.sort_unstable();
        assert_eq!(queried, expected_refresh);
        assert!(
            expected
                .iter()
                .any(|e| w.requests.last().unwrap().1["text"].as_str() == Some(e.as_str())),
            "all-time {text}: actual {:?}, source fold expected {:?}",
            w.requests.last().unwrap().1["text"],
            expected
        );
    }
    for (id, text, days) in [
        (998886, "/topmsg 1d -p", 1),
        (998887, "/topmsg 7d -p", 7),
        (998888, "/topmsg 1m -p", 30),
    ] {
        let lookback = RankingLookback::from_days(days).unwrap();
        let native = service::ranked_message_report(
            stage.ranked_period_rows(CHAT, lookback, 20).await.unwrap(),
            Some(lookback),
        );
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow").unwrap();
        let day = crate::features::stats::turso::editorial_day(&zone, now).unwrap();
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let window = ReportWindow::new(
            now - chrono::Duration::days(i64::from(days)),
            now,
            day.signed_duration_since(epoch).num_days(),
        );
        let pg_rows = repo::top_message_users_in_window(pg, CHAT, 20, window)
            .await
            .unwrap();
        let pg_peer = pg_rows
            .iter()
            .find(|r| r.user_id == PEER)
            .expect("matched PG recent cohort");
        assert_eq!((pg_peer.messages, pg_peer.reactions_received), (20, 199810));
        // Earlier owner/profile and stats commands intentionally differ
        // between the imported native history and disposable PG oracle.
        // Compare the entire matched new peer DTO across PG/native, and
        // separately the full native result against its canonical source
        // fold plus actual rendered reply. No claim of identical histories.
        let native_rows =
            crate::features::stats::turso::unified_period_source_rows(&c, CHAT, 20, window)
                .await
                .unwrap();
        let native_peer = native_rows
            .iter()
            .find(|r| r.user_id == PEER)
            .expect("matched native recent cohort");
        assert_eq!(native_peer, pg_peer);
        let oracle = service::ranked_message_report(native_rows, Some(lookback));
        let expected = strings
            .each_ref()
            .map(|s| render_html::top_messages(&oracle, s));
        assert_eq!(
            strings
                .each_ref()
                .map(|s| render_html::top_messages(&native, s)),
            expected
        );
        local.script(Outcome::Confirmed);
        dispatch(
            state,
            local,
            queue.clone(),
            personal_command(id, text, None),
        )
        .await
        .unwrap();
        // Dispatcher archives its command first. Compute the exact
        // half-open source result after that insert (whether its real
        // arrival clock crossed the previously sampled end or not).
        let native_rows =
            crate::features::stats::turso::unified_period_source_rows(&c, CHAT, 20, window)
                .await
                .unwrap();
        assert_eq!(
            native_rows.iter().find(|r| r.user_id == PEER).unwrap(),
            pg_peer
        );
        let oracle = service::ranked_message_report(native_rows, Some(lookback));
        let expected = strings
            .each_ref()
            .map(|s| render_html::top_messages(&oracle, s));
        assert!(expected.iter().any(|e| {
            local.wire.lock().unwrap().requests.last().unwrap().1["text"].as_str()
                == Some(e.as_str())
        }));
    }
    let phrase = "unifiedfixture 1";
    let expected = service::top_word_report_data(pg, CHAT, phrase, 20)
        .await
        .unwrap();
    let expected = strings
        .each_ref()
        .map(|s| render_html::top_word(&expected, s));
    local.script(Outcome::Confirmed);
    dispatch(
        state,
        local,
        queue.clone(),
        personal_command(998889, "/topword unifiedfixture 1 -p", None),
    )
    .await
    .unwrap();
    assert!(expected.iter().any(|e| {
        local.wire.lock().unwrap().requests.last().unwrap().1["text"].as_str() == Some(e.as_str())
    }));
    // Full HTML page vector, and Rich alternate, against canonical PG
    // report from the same 20 dominant reaction rows and author metadata.
    let report = service::top_reacted_report_data(pg, CHAT, 20)
        .await
        .unwrap();
    assert_eq!(report.messages.len(), 20);
    let expected = strings
        .each_ref()
        .map(|s| render_html::top_reacted_pages(&report, CHAT, s));
    assert!(expected.iter().all(|v| v.len() >= 3));
    let refresh = crate::features::stats::turso::unified_reacted_refresh_source_ids(&c, CHAT)
        .await
        .unwrap();
    rank_refresh(refresh.clone());
    local.script(Outcome::Confirmed);
    dispatch(
        state,
        local,
        queue.clone(),
        personal_command(998890, "/topreact -r", None),
    )
    .await
    .unwrap();
    let rich = strings
        .each_ref()
        .map(|s| render_rich::top_reacted(&report, CHAT, s));
    assert!(rich.iter().any(|e| {
        local.wire.lock().unwrap().requests.last().unwrap().1["rich_message"]["html"].as_str()
            == Some(e.as_str())
    }));
    rank_refresh(refresh.clone());
    let offset = local.count().0;
    let locale_pages = render_html::top_reacted_pages(
        &report,
        CHAT,
        &StatsStrings::for_locale(&state.config.stats_locale),
    );
    for _ in &locale_pages {
        local.script(Outcome::Confirmed);
    }
    let pages_cmd = personal_command(998891, "/topreact -p", None);
    dispatch(state, local, queue.clone(), pages_cmd.clone())
        .await
        .unwrap();
    let stored = stored_pages(state, 998891).await;
    let actual = stored.iter().map(|r| r.4.clone()).collect::<Vec<_>>();
    assert!(expected.contains(&actual));
    assert!(stored.iter().all(|r| r.1 == "confirmed" && r.2 == 1));
    assert_eq!(local.count().0 - offset, stored.len());
    assert_eq!(intent(state, 998891).await.0, "confirmed");
    let before = personal_io(local);
    dispatch(state, local, queue.clone(), pages_cmd)
        .await
        .unwrap();
    assert_eq!(personal_io(local), before);
    // Group page unknown and known-429 must preserve first confirmed
    // address and stop later pages. The previous page-specific fixture
    // proves retry after deadline; this same-owner run proves no early I/O.
    for (id, outcome, terminal) in [
        (998893, Outcome::Unknown, true),
        (998894, Outcome::RetryAfter, false),
    ] {
        rank_refresh(refresh.clone());
        local.script(Outcome::Confirmed);
        local.script(outcome);
        let cmd = personal_command(id, "/topreact -p", None);
        assert!(
            dispatch(state, local, queue.clone(), cmd.clone())
                .await
                .is_err()
        );
        let rows = stored_pages(state, id).await;
        assert_eq!(rows[0].1, "confirmed");
        assert_eq!(rows[1].1, if terminal { "unknown" } else { "prepared" });
        assert!(rows[2..].iter().all(|r| r.1 == "prepared" && r.2 == 0));
        let before = personal_io(local);
        let retry = dispatch(state, local, queue.clone(), cmd).await;
        assert_eq!(retry.is_ok(), terminal);
        assert_eq!(personal_io(local), before);
    }
    // Actual human target, explicit numeric/reply/alias and /me self. The
    // alias must not trigger I/O for unrelated replied/sender target.
    for (id, text, reply, target, refresh_target) in [
        (998892, "/me -p", None, PERSONAL_A, Some(PERSONAL_A)),
        (998895, "/me -p", Some(PEER), PERSONAL_A, Some(PERSONAL_A)),
        (
            998896,
            "/userstats 999199 -p",
            Some(PERSONAL_A),
            PEER,
            Some(PEER),
        ),
        (998897, "/userstatus -p", Some(PEER), PEER, Some(PEER)),
        (
            998898,
            "/userstats @refreshed_999199 -p",
            Some(PERSONAL_A),
            PEER,
            None,
        ),
    ] {
        local.wire.lock().unwrap().personal_report = true;
        if let Some(user) = refresh_target {
            personal_refresh(local, user, true);
        }
        local.script(Outcome::Confirmed);
        let before = personal_io(local);
        dispatch(
            state,
            local,
            queue.clone(),
            personal_command(id, text, reply),
        )
        .await
        .unwrap();
        if let Some(user) = refresh_target {
            assert_personal_refresh(local, before, user);
        } else {
            let after = personal_io(local);
            assert_eq!((after.2, after.3), (before.2, before.3));
        }
        assert_eq!(intent(state, id).await.0, "confirmed");
        let text = local.wire.lock().unwrap().requests.last().unwrap().1["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(text.contains(&target.to_string()));
    }
    // Scope and route refusals before any intent or Telegram I/O.
    for (id, text, kind) in [
        (998899, "/topmsg invalid -p", 0),
        (998900, "/stats_day -e", 0),
        (998901, "/topword unifiedfixture -p", 1),
        (998902, "/topword unifiedfixture -p", 2),
        (998903, "/help", 0),
    ] {
        let mut cmd = personal_command(id, text, None);
        if kind == 1 {
            cmd["message"]["from"]["is_bot"] = json!(true);
        }
        if kind == 2 {
            cmd["message"]["chat"]["id"] = json!(CHAT - 1);
        }
        let before = personal_io(local);
        assert!(dispatch(state, local, queue.clone(), cmd).await.is_err());
        assert_eq!(personal_io(local), before);
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM native_topword_reply_intents WHERE bot_id=? AND update_id=?",
                (BOT_ID, id)
            )
            .await,
            0
        );
    }
}

/// Exact scalar/nullable/JSON field outcomes and current aliases; wall
/// clock timestamps and backend-private allocator values are intentionally
/// not equated. Explicit named ID lifecycle assertions are above.
async fn parity(c: &Connection, pg: &sqlx::PgPool) {
    let pg_row:Json=sqlx::query_scalar("SELECT jsonb_build_array(username,first_name,last_name,bio,profile_photo_small_file_id,profile_photo_big_file_id,profile_photo_file_id,profile_photo_file_unique_id,profile_photo_width,profile_photo_height,profile_photo_count,emoji_status_custom_emoji_id,profile_accent_color_id,personal_channel_chat_id,personal_channel_title,personal_channel_username,personal_channel_message_count,personal_channel_last_message_id,personal_channel_last_text,personal_channel_has_adult_links::int,personal_channel_raw_json,personal_channel_fetch_error,profile_raw_json,profile_refresh_error,profile_refresh_failure_count,(profile_refreshed_at IS NOT NULL)::int,(personal_channel_refreshed_at IS NOT NULL)::int,(profile_refresh_retry_at IS NOT NULL)::int) FROM telegram_user_profiles WHERE telegram_user_id=$1").bind(PERSONAL_A).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(username,first_name,last_name,bio,profile_photo_small_file_id,profile_photo_big_file_id,profile_photo_file_id,profile_photo_file_unique_id,profile_photo_width,profile_photo_height,profile_photo_count,emoji_status_custom_emoji_id,profile_accent_color_id,personal_channel_chat_id,personal_channel_title,personal_channel_username,personal_channel_message_count,personal_channel_last_message_id,personal_channel_last_text,personal_channel_has_adult_links,json(personal_channel_raw_json),personal_channel_fetch_error,json(profile_raw_json),profile_refresh_error,profile_refresh_failure_count,profile_refreshed_at IS NOT NULL,personal_channel_refreshed_at IS NOT NULL,profile_refresh_retry_at IS NOT NULL) FROM telegram_user_profiles WHERE telegram_user_id=?1",(PERSONAL_A,)).await.unwrap();
    let raw: Json = serde_json::from_str(
        &rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(raw, pg_row);
    let pg_aliases:Json=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,peer_type,source,is_active::int) ORDER BY username_normalized,peer_type,source),'[]') FROM telegram_username_aliases WHERE telegram_peer_id=$1").bind(PERSONAL_A).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT username_normalized,peer_type,source,is_active FROM telegram_username_aliases WHERE telegram_peer_id=?1 ORDER BY username_normalized,peer_type,source",(PERSONAL_A,)).await.unwrap();
    let mut arr = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        arr.push(json!([
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<String>(2).unwrap(),
            row.get::<i64>(3).unwrap()
        ]));
    }
    assert_eq!(json!(arr), pg_aliases);
}

async fn verify_bot_text_archive(
    c: &Connection,
    pg: &sqlx::PgPool,
    state: &AppState,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) {
    // Compare stable row facts, raw message and edit history; transaction
    // wall clocks and backend-private allocator values are not equated.
    let pg_row:Json=sqlx::query_scalar("SELECT jsonb_build_array(user_id,text,raw_json,has_links::int,edit_count,edited_at IS NOT NULL) FROM telegram_messages WHERE chat_id=$1 AND message_id=999111").bind(CHAT).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(user_id,text,json(raw_json),has_links,edit_count,edited_at IS NOT NULL) FROM telegram_messages WHERE chat_id=?1 AND message_id=999111",(CHAT,)).await.unwrap();
    let row: Json = serde_json::from_str(
        &rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
    )
    .unwrap();
    assert!(rows.next().await.unwrap().is_none());
    drop(rows);
    // Turso boolean scalar representation is integer, PG json boolean is
    // bool; compare the exact same typed projection.
    let mut pg_row = pg_row;
    pg_row[5] = json!(i64::from(pg_row[5].as_bool().unwrap()));
    assert_eq!(row, pg_row);
    assert_eq!(row[0], PERSONAL_B);
    assert!(row[1].as_str().unwrap().contains("botfixturelexicalnew"));
    assert_eq!(row[4], 1);
    let pg_edits:Json=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(old_text,new_text,old_raw_json,new_raw_json) ORDER BY edited_at),'[]') FROM telegram_message_edits WHERE chat_id=$1 AND message_id=999111").bind(CHAT).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(old_text,new_text,json(old_raw_json),json(new_raw_json)) FROM telegram_message_edits WHERE chat_id=?1 AND message_id=999111 ORDER BY edited_at",(CHAT,)).await.unwrap();
    let mut edits = Vec::<Json>::new();
    while let Some(row) = rows.next().await.unwrap() {
        edits.push(serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap());
    }
    drop(rows);
    assert_eq!(json!(edits), pg_edits);
    assert_eq!(edits.len(), 1);
    let pg_evidence:Json=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int,qr_relation) ORDER BY parser_version,source,item_index),'[]') FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=999111").bind(CHAT).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation) FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=999111 ORDER BY parser_version,source,item_index",(CHAT,)).await.unwrap();
    let mut evidence = Vec::<Json>::new();
    while let Some(row) = rows.next().await.unwrap() {
        evidence.push(serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap());
    }
    drop(rows);
    assert_eq!(json!(evidence), pg_evidence);
    assert!(
        !evidence.is_empty(),
        "visible bot link must retain normal URL evidence"
    );
    let pg_bot:Json=sqlx::query_scalar("SELECT jsonb_build_array(username,first_name,last_name,is_bot::int) FROM telegram_user_profiles WHERE telegram_user_id=$1").bind(PERSONAL_B).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(username,first_name,last_name,is_bot) FROM telegram_user_profiles WHERE telegram_user_id=?1",(PERSONAL_B,)).await.unwrap();
    let bot: Json = serde_json::from_str(
        &rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
    )
    .unwrap();
    drop(rows);
    assert_eq!(bot, pg_bot);
    assert_eq!(bot[3], 1);
    let pg_alias:Json=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,peer_type,source,is_active::int) ORDER BY username_normalized,peer_type,source),'[]') FROM telegram_username_aliases WHERE telegram_peer_id=$1").bind(PERSONAL_B).fetch_one(pg).await.unwrap();
    let mut rows=c.query("SELECT json_array(username_normalized,peer_type,source,is_active) FROM telegram_username_aliases WHERE telegram_peer_id=?1 ORDER BY username_normalized,peer_type,source",(PERSONAL_B,)).await.unwrap();
    let mut aliases = Vec::<Json>::new();
    while let Some(row) = rows.next().await.unwrap() {
        aliases.push(serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap());
    }
    drop(rows);
    assert_eq!(json!(aliases), pg_alias);
    for (native_sql, pg_sql, scope, actor) in [
        (
            "SELECT count(*) FROM telegram_chat_users WHERE chat_id=?1 AND telegram_user_id=?2",
            "SELECT count(*) FROM telegram_chat_users WHERE chat_id=$1 AND telegram_user_id=$2",
            CHAT,
            PERSONAL_B,
        ),
        (
            "SELECT count(*) FROM telegram_profile_refresh_intents WHERE chat_id=?1 AND telegram_user_id=?2",
            "SELECT count(*) FROM telegram_profile_refresh_intents WHERE chat_id=$1 AND telegram_user_id=$2",
            CHAT,
            PERSONAL_B,
        ),
        (
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND message_id=?2",
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 AND message_id=$2",
            CHAT,
            999111,
        ),
    ] {
        assert_eq!(count(c, native_sql, (scope, actor)).await, 0);
        let pg_count: i64 = sqlx::query_scalar(pg_sql)
            .bind(scope)
            .bind(actor)
            .fetch_one(pg)
            .await
            .unwrap();
        assert_eq!(pg_count, 0);
    }
    let stage = state.native_topword.as_ref().unwrap();
    let native_words = stage.rows(CHAT, "profile queue fixture", 20).await.unwrap();
    let pg_words =
        crate::features::stats::repo::top_word_users(pg, CHAT, "profile queue fixture", 20)
            .await
            .unwrap();
    let facts = |rows: &[crate::features::stats::repo::TopWordUserRow]| {
        rows.iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    assert_eq!(facts(&native_words), facts(&pg_words));
    assert_eq!(facts(&native_words), vec![(PERSONAL_A, 1, 1)]);
    assert!(
        stage
            .rows(CHAT, "botfixturelexicalnew", 20)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        crate::features::stats::repo::top_word_users(pg, CHAT, "botfixturelexicalnew", 20)
            .await
            .unwrap()
            .is_empty()
    );
    // Existing V5 aggregate rank oracle: every selected count and output
    // must match native raw-source fold, with no bot in either direction.
    let mut conn = state.native_archive_database().unwrap().connect().unwrap();
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await
        .unwrap();
    gate.require_live_owner_snapshot(&tx).await.unwrap();
    let activation = gate.personal_activation().unwrap();
    let (refresh, top, bottom) =
        crate::features::stats::turso::verify_v5_rank_projection_snapshot(&tx, CHAT, &activation)
            .await
            .unwrap();
    assert!(!refresh.contains(&PERSONAL_B));
    assert!(top.iter().chain(&bottom).all(|r| r.user_id != PERSONAL_B));
    tx.commit().await.unwrap();
    assert!(
        crate::features::stats::repo::top_message_users(pg, CHAT, 100)
            .await
            .unwrap()
            .iter()
            .all(|r| r.user_id != PERSONAL_B)
    );
}

async fn verify_bot_lexical_visibility(
    pg: &sqlx::PgPool,
    reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
) {
    use crate::features::chat_read_api::types::{MessageMatch, MessageSearchRequest, MessageSort};
    let mut request = MessageSearchRequest {
        query: "botfixturelexicalnew".into(),
        user_id: Some(PERSONAL_B),
        date_from: None,
        date_to: None,
        reply_to_message_id: None,
        is_automatic_forward: None,
        is_forwarded: None,
        has_reply: None,
        has_links: None,
        has_media: None,
        has_photo: None,
        has_video: None,
        has_document: None,
        has_audio: None,
        has_voice: None,
        has_sticker: None,
        has_animation: None,
        has_video_note: None,
        has_live_photo: None,
        match_mode: MessageMatch::Literal,
        sort: MessageSort::Oldest,
        limit: 10,
        offset: 0,
        include_forwards: false,
    };
    for (text, expected) in [
        ("botfixturelexicalnew", 1),
        ("botfixturelexicaloriginal", 0),
    ] {
        request.query = text.into();
        let native = reader.search_messages(&request).await.unwrap();
        let pg = crate::features::chat_read_api::service::search_messages(pg, CHAT, &request)
            .await
            .unwrap();
        assert_eq!(native.total_count, expected);
        assert_eq!(native.total_count, pg.total_count);
        assert_eq!(native.messages.len(), pg.messages.len());
        for (n, p) in native.messages.iter().zip(&pg.messages) {
            assert_eq!(
                (n.message_id, n.user_id, &n.text),
                (p.message_id, p.user_id, &p.text)
            );
            assert_eq!(n.message_id, 999111);
        }
    }
}

const PING_OK: i64 = 997801;
const PING_UNKNOWN: i64 = 997802;
const PING_ADDRESSLESS: i64 = 997803;
const PING_EDIT_FAILED: i64 = 997804;
const PING_CRASH: i64 = 997805;
const PING_ACK_OFFSET: i64 = 100;
struct PingFixture {
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    wire: Arc<Mutex<Vec<(String, i64)>>>,
    task: tokio::task::JoinHandle<()>,
    owner: Arc<Mutex<Option<turso::Database>>>,
}
impl Drop for PingFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl PingFixture {
    async fn start(db: &turso::Database) -> Self {
        use axum::{
            body::Bytes,
            http::{HeaderMap, Uri},
        };
        let owner = Arc::new(Mutex::new(Some(db.clone())));
        let observed_owner = owner.clone();
        let wire = Arc::new(Mutex::new(Vec::new()));
        let calls = wire.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener,Router::new().fallback(post(move |uri:Uri,headers:HeaderMap,body:Bytes|{
                let calls=calls.clone();
                let observed_owner=observed_owner.clone();
                async move{
                    let method=uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                    let body=crate::telegram::test_wire::wire_body(&headers,&body);
                    assert_eq!(body["chat_id"].as_i64(),Some(CHAT));
                    let id=|v:&Json| v.as_i64().or_else(||v.as_str().and_then(|n|n.parse().ok())).unwrap();
                    let edit=method=="editmessagetext";
                    let command=if edit {
                        id(&body["message_id"])-PING_ACK_OFFSET
                    }else{
                        assert_eq!(method,"sendrichmessage");
                        id(&body["reply_parameters"]["message_id"])
                    };
                    assert!([PING_OK,PING_UNKNOWN,PING_ADDRESSLESS,PING_EDIT_FAILED,PING_CRASH].contains(&command));
                    if edit {
                        let db=observed_owner.lock().unwrap().as_ref().expect("edit after owner dropped").clone();
                        assert_eq!(ping_intent(&db,command).await,("confirmed".into(),"done".into(),Some(command+PING_ACK_OFFSET)));
                    }
                    let html=body["rich_message"]["html"].as_str().unwrap();
                    calls.lock().unwrap().push((method,command));
                    if command==PING_UNKNOWN && !edit {
                        return (StatusCode::OK,"{accepted-but-unparseable").into_response();
                    }
                    if command==PING_EDIT_FAILED && edit {
                        return (StatusCode::BAD_REQUEST,AxumJson(json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}))).into_response();
                    }
                    assert!(!(edit&&matches!(command,PING_UNKNOWN|PING_ADDRESSLESS|PING_CRASH)));
                    let mut ack=json!({"message_id":if command==PING_ADDRESSLESS{0}else{command+PING_ACK_OFFSET},"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture"},"text":crate::telegram::service_messages::html_to_plain_text(html),"reply_to_message":message(command,PERSONAL_A,"/ping")["message"]});
                    if edit{ack["edit_date"]=json!(1767225610);}
                    AxumJson(json!({"ok":true,"result":ack})).into_response()
                }
            }))).await.unwrap();
        });
        let bot = Bot::with_client(
            "123456:DURABLE_PING_FIXTURE",
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        )
        .set_api_url(format!("http://{address}/").parse().unwrap())
        .parse_mode(ParseMode::Html);
        Self {
            bot,
            wire,
            task,
            owner,
        }
    }
    async fn dispatch(&self, state: &AppState, id: i64) -> ResponseResult<()> {
        let update =
            serde_json::from_value::<teloxide::types::Update>(message(id, PERSONAL_A, "/ping"))
                .unwrap();
        let (_, me) = bot_and_me();
        let (queue, _rx) = ProfileRefreshQueue::new(8);
        match crate::app::production_update_router()
            .dispatch(dptree::deps![
                state.clone(),
                update,
                self.bot.clone(),
                me,
                queue
            ])
            .await
        {
            ControlFlow::Break(v) => v,
            ControlFlow::Continue(_) => panic!("missing durable ping route"),
        }
    }
    fn sends(&self, command: i64) -> usize {
        self.wire
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, id)| method == "sendrichmessage" && *id == command)
            .count()
    }
    fn edits(&self, command: i64) -> usize {
        self.wire
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, id)| method == "editmessagetext" && *id == command)
            .count()
    }
}
async fn ping_intent(db: &turso::Database, id: i64) -> (String, String, Option<i64>) {
    let c = db.connect().unwrap();
    let mut rows=c.query("SELECT i.state,u.status,i.telegram_message_id FROM native_topword_reply_intents i JOIN telegram_update_inbox u USING(bot_id,update_id) WHERE i.bot_id=?1 AND i.update_id=?2",(BOT_ID,id)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let result = (
        row.get(0).unwrap(),
        row.get(1).unwrap(),
        row.get(2).unwrap(),
    );
    assert!(rows.next().await.unwrap().is_none());
    result
}
const UNIFIED_MAINT_DONE: i64 = 998910;
const UNIFIED_MAINT_PENDING: i64 = 998911;
const UNIFIED_MAINT_POLL: &str = "poll:unified-supervisor-expired";
/// Synthetic maintenance witness on the same V11 owner before the actual
/// durable ping lane is started. No extra DB instance or timer; existing
/// V8 fixture remains the separate bounded-batch and receipt-cascade gate.
async fn prepare_unified_periodic_probe(
    state: &AppState,
    db: &turso::Database,
    supervisor: &mut WorkerSupervisor,
) {
    use crate::{
        db::polls::inbox_store::{PollInbox, embedded::Transaction},
        features::jobs::worker::WorkerId,
    };
    crate::app::prevalidate_selected_local_workers(state).unwrap();
    for (bot, id) in [
        (BOT_ID, UNIFIED_MAINT_DONE),
        (BOT_ID + 1, UNIFIED_MAINT_PENDING),
    ] {
        state
            .inbox
            .record_update(
                bot,
                id,
                "message",
                message(id, PERSONAL_A, "synthetic supervisor retention"),
            )
            .await
            .unwrap();
    }
    state
        .inbox
        .mark_done(BOT_ID, UNIFIED_MAINT_DONE)
        .await
        .unwrap();
    let mut c = db.connect().unwrap();
    let old = "2020-01-02 03:04:05+00:00";
    c.execute(
        "UPDATE telegram_update_inbox SET processed_at=? WHERE bot_id=? AND update_id=?",
        (old, BOT_ID, UNIFIED_MAINT_DONE),
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE telegram_update_inbox SET received_at=? WHERE bot_id=? AND update_id=?",
        (old, BOT_ID + 1, UNIFIED_MAINT_PENDING),
    )
    .await
    .unwrap();
    let tx = c
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await
        .unwrap();
    let mut inbox = Transaction::new(&tx, Utc::now() - chrono::Duration::days(2)).unwrap();
    let event = json!({"update_id":998912,"poll":{"id":"unified-supervisor-expired","question":"Synthetic maintenance","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":0,"options":[{"persistent_id":"orig0","text":"Zero","voter_count":0},{"persistent_id":"orig1","text":"One","voter_count":0}]}});
    inbox
        .stage(UNIFIED_MAINT_POLL, 998912, Some(BOT_ID), event)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut wrong = state.clone();
    wrong.archive_bot_id = Some(BOT_ID + 1);
    assert!(crate::app::register_selected_staged_maintenance(supervisor, &wrong).is_err());
    assert_eq!(supervisor.registered_count(WorkerId::PollInbox), 0);
    assert_eq!(supervisor.registered_count(WorkerId::UpdateInboxPrune), 0);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",
            (BOT_ID, UNIFIED_MAINT_DONE)
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target=?",
            (UNIFIED_MAINT_POLL,)
        )
        .await,
        1
    );
    crate::app::register_selected_staged_maintenance(supervisor, state).unwrap();
    assert!(crate::app::register_selected_staged_maintenance(supervisor, state).is_err());
}

async fn exercise_durable_ping(
    state: &mut AppState,
    db: &turso::Database,
    unified: bool,
) -> PingFixture {
    use crate::features::stats::native_topword::Admission;
    use crate::telegram::archive::HealthArchive;
    let ping = PingFixture::start(db).await;
    assert!(ping.dispatch(state, PING_OK).await.is_err());
    let c = db.connect().unwrap();
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2",
            (BOT_ID, PING_OK)
        )
        .await,
        0
    );
    let mut supervisor = WorkerSupervisor::new();
    if unified {
        prepare_unified_periodic_probe(state, db, &mut supervisor).await;
    }
    state.health_archive =
        Some(HealthArchive::spawn_selected_staged(&mut supervisor, state).unwrap());
    for id in [PING_OK, PING_UNKNOWN, PING_ADDRESSLESS, PING_EDIT_FAILED] {
        ping.dispatch(state, id).await.unwrap();
        let before = ping.wire.lock().unwrap().len();
        ping.dispatch(state, id).await.unwrap();
        assert_eq!(ping.wire.lock().unwrap().len(), before);
        assert_eq!(ping.sends(id), 1);
    }
    assert!(ping.edits(PING_OK) >= 1 && ping.edits(PING_EDIT_FAILED) >= 1);
    assert_eq!(ping.edits(PING_UNKNOWN), 0);
    assert_eq!(ping.edits(PING_ADDRESSLESS), 0);
    assert_eq!(
        ping_intent(db, PING_OK).await,
        (
            "confirmed".into(),
            "done".into(),
            Some(PING_OK + PING_ACK_OFFSET)
        )
    );
    assert_eq!(
        ping_intent(db, PING_EDIT_FAILED).await,
        (
            "confirmed".into(),
            "done".into(),
            Some(PING_EDIT_FAILED + PING_ACK_OFFSET)
        )
    );
    assert_eq!(
        ping_intent(db, PING_UNKNOWN).await,
        ("unknown".into(), "dead".into(), None)
    );
    assert_eq!(
        ping_intent(db, PING_ADDRESSLESS).await,
        ("accepted_unaddressable".into(), "dead".into(), None)
    );
    // Reproduce a process death after the durable sending claim, without
    // issuing a real Telegram request. Recovery must terminalize Unknown.
    let payload = message(PING_CRASH, PERSONAL_A, "/ping");
    let msg =
        serde_json::from_value::<teloxide::types::Message>(payload["message"].clone()).unwrap();
    let cmd = crate::telegram::commands::Command::Ping(String::new());
    let stage = state.native_topword.as_ref().unwrap();
    let key = stage.key(state, &msg, &cmd, PING_CRASH).unwrap();
    assert_eq!(
        state
            .inbox
            .record_update(BOT_ID, PING_CRASH, "message", payload)
            .await
            .unwrap(),
        crate::db::inbox::InboxDecision::Recorded
    );
    assert_eq!(stage.prepare(&key).await.unwrap(), Admission::Ready);
    stage.begin_sending(&key).await.unwrap();
    assert_eq!(
        ping_intent(db, PING_CRASH).await,
        ("sending".into(), "pending".into(), None)
    );
    if unified {
        // Same owner, same supervisor as the actual ping lane: stop the
        // foreground only after both real periodic workers made progress.
        use crate::features::jobs::worker::WorkerId;
        assert_eq!(supervisor.registered_count(WorkerId::PollInbox), 1);
        assert_eq!(supervisor.registered_count(WorkerId::UpdateInboxPrune), 1);
        assert_eq!(supervisor.registered_count(WorkerId::HealthArchive), 1);
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            supervisor.supervise_until(async {
                loop {
                    if count(
                        &c,
                        "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",
                        (BOT_ID, UNIFIED_MAINT_DONE),
                    )
                    .await
                        == 0
                        && count(
                            &c,
                            "SELECT count(*) FROM telegram_poll_inbox WHERE target=?",
                            (UNIFIED_MAINT_POLL,),
                        )
                        .await
                            == 0
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }),
        )
        .await
        .unwrap()
        .unwrap();
        for id in [
            WorkerId::PollInbox,
            WorkerId::UpdateInboxPrune,
            WorkerId::HealthArchive,
        ] {
            assert_eq!(supervisor.registered_count(id), 0);
        }
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=? AND status='pending'",(BOT_ID+1,UNIFIED_MAINT_PENDING)).await,1);
    } else {
        supervisor.shutdown_and_drain().await;
    }
    state.health_archive = None;
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND user_id=?3 AND text='/ping'",(CHAT,PING_OK,PERSONAL_A)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND user_id=?3 AND edited_at IS NOT NULL AND text LIKE '%Turso: OK%'",(CHAT,PING_OK+PING_ACK_OFFSET,BOT_ID)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id IN (?2,?3,?4,?5,?6)",(CHAT,PING_UNKNOWN,PING_ADDRESSLESS,PING_UNKNOWN+PING_ACK_OFFSET,PING_ADDRESSLESS+PING_ACK_OFFSET,PING_CRASH)).await,0);
    ping.owner.lock().unwrap().take();
    ping
}
async fn exercise_reopened_pings(state: &mut AppState, ping: &PingFixture) {
    let mut supervisor = WorkerSupervisor::new();
    state.health_archive = Some(
        crate::telegram::archive::HealthArchive::spawn_selected_staged(&mut supervisor, state)
            .unwrap(),
    );
    let db = state.native_archive_database().unwrap();
    let before = ping.wire.lock().unwrap().len();
    for id in [
        PING_OK,
        PING_UNKNOWN,
        PING_ADDRESSLESS,
        PING_EDIT_FAILED,
        PING_CRASH,
    ] {
        ping.dispatch(state, id).await.unwrap();
    }
    assert_eq!(ping.wire.lock().unwrap().len(), before);
    assert_eq!(
        ping_intent(&db, PING_CRASH).await,
        ("unknown".into(), "dead".into(), None)
    );
    supervisor.shutdown_and_drain().await;
    state.health_archive = None;
}

struct GroupedProviders<'a> {
    profile_bot: &'a Bot,
    rag: &'a CursedRagFixture,
    gemma: &'a CursedGemmaFixture,
    voice: &'a crate::features::voice::pipeline::CursedVoiceFixture,
}

/// One supervisor, one V11 owner, real dispatcher queue and unchanged
/// profile flags. The only provider substitution is the already-qualified
/// loopback transport on the shared voice worker loop.
async fn exercise_grouped_workers(
    state: &mut AppState,
    db: &turso::Database,
    local: &Local,
    providers: GroupedProviders<'_>,
    clock: Arc<std::sync::atomic::AtomicI64>,
    full: bool,
) {
    let GroupedProviders {
        profile_bot,
        rag,
        gemma,
        voice,
    } = providers;
    use crate::features::jobs::worker::WorkerId;
    let health = Arc::new(crate::features::health::HealthRegistry::new());
    crate::features::health::HealthRegistry::install_global(health.clone());
    assert!(Arc::ptr_eq(
        crate::features::health::HealthRegistry::global().unwrap(),
        &health
    ));
    assert!(
        state
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    assert!(
        state.config.voice.enabled
            && state.config.voice.send_full_file
            && !state.config.voice.auto_transcribe
    );
    assert!(
        state.config.rag_enabled
            && state.config.chat_retrieval_embeddings_enabled
            && state.config.chat_retrieval_shadow_enabled
            && state.config.chat_retrieval_evidence_enabled
    );
    assert!(crate::app::require_postgres_worker_registration(state).is_err());
    let mut supervisor = WorkerSupervisor::new();
    let mut bad = state.clone();
    Arc::make_mut(&mut bad.config).rag_enabled = false;
    assert!(crate::app::prevalidate_selected_local_workers(&bad).is_err());
    assert!(
        voice
            .register(&mut supervisor, &bad, clock.clone())
            .is_err()
    );
    assert_eq!(supervisor.registered_count(WorkerId::VoiceTranscription), 0);
    // Early invalid inputs must leave the fresh supervisor and owner untouched.
    let mut invalid_state = bad;
    assert!(
        crate::app::register_selected_local_workers(
            &mut supervisor,
            profile_bot.clone(),
            &local.bot().0,
            &mut invalid_state,
            |_, _| panic!("voice registration reached after failed prevalidation")
        )
        .await
        .is_err()
    );
    assert!(supervisor.selected_registration_fresh() && invalid_state.health_archive.is_none());
    let invalid_bot = profile_bot
        .clone()
        .set_api_url("http://127.0.0.2/".parse().unwrap());
    assert!(
        crate::app::register_selected_local_workers(
            &mut supervisor,
            invalid_bot,
            &local.bot().0,
            state,
            |_, _| panic!("voice registration reached after failed transport prevalidation")
        )
        .await
        .is_err()
    );
    assert!(supervisor.selected_registration_fresh() && state.health_archive.is_none());
    let (bad_member, _) = local.bot();
    let bad_member = bad_member
        .inner()
        .clone()
        .set_api_url("http://127.0.0.2/".parse().unwrap())
        .parse_mode(ParseMode::Html);
    assert!(
        crate::app::register_selected_local_workers(
            &mut supervisor,
            profile_bot.clone(),
            &bad_member,
            state,
            |_, _| panic!("voice registration reached after failed member transport prevalidation"),
        )
        .await
        .is_err()
    );
    assert!(supervisor.selected_registration_fresh() && state.health_archive.is_none());
    assert!(local.wire.lock().unwrap().ranked_queries.is_empty());
    // Actual persisted author, deliberately no dispatcher wake. The
    // newly registered recovery lane must recover it from the owner.
    profile_recovery::commit_without_wake(state, GROUPED_LOST_MESSAGE, GROUPED_LOST_AUTHOR, false)
        .await;
    let c = db.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND profile_refreshed_at IS NULL",(GROUPED_LOST_AUTHOR,)).await,1);
    let expected = script_grouped_startup_members(db, local, true, false).await;
    assert!(expected.len() >= 2 && expected.contains(&GROUPED_LOST_AUTHOR));
    let first = expected[0];
    let last = *expected.last().unwrap();
    let failed_before = row_bag(&c, "telegram_chat_member_events").await;
    let snapshot_before = count(&c,"SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",(CHAT,first)).await;
    let queue = crate::app::register_selected_local_workers(
        &mut supervisor,
        profile_bot.clone(),
        &local.bot().0,
        state,
        |workers, state| voice.register(workers, state, clock.clone()),
    )
    .await
    .unwrap();
    {
        let wire = local.wire.lock().unwrap();
        assert_eq!(wire.ranked_queries, expected);
        assert!(wire.ranked_members.is_empty());
        assert_eq!(wire.max_member_in_flight, 1);
        assert!(wire.startup_methods.is_empty());
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",(CHAT,first)).await,snapshot_before);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=? AND status='left' AND is_present=0",(CHAT,last)).await,1);
    assert_eq!(
        row_bag(&c, "telegram_chat_member_events").await,
        failed_before
    );
    // Member refresh completed while imported delivery was still pending.
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=990001 AND status='pending'",(BOT_ID,)).await,1);
    assert_eq!(
        supervisor.registered_count(WorkerId::ProfileRefreshReconciler),
        1
    );
    crate::app::validate_selected_prepared_workers(&supervisor, state, &queue).unwrap();
    assert!(
        crate::app::validate_selected_prepared_workers(&WorkerSupervisor::new(), state, &queue)
            .is_err()
    );
    assert!(
        voice
            .register(&mut supervisor, state, clock.clone())
            .is_err()
    );
    // Preserve the exact pending imported input before replay; deliver a
    // buffered duplicate later through the real loopback polling listener.
    let pending = state.inbox.pending_updates(BOT_ID, 1000).await.unwrap();
    let replay = pending
        .iter()
        .find(|row| row.update_id == 990001)
        .expect("imported pending source fixture")
        .payload
        .clone();
    let (telegram, me) = local.bot();
    let (builder, replayed) = crate::app::prepare_selected_dispatcher(
        &mut supervisor,
        telegram,
        state.clone(),
        queue.clone(),
        &me,
    )
    .await
    .unwrap();
    assert_eq!(replayed, 1);
    let c = db.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=990001 AND status='done'",(BOT_ID,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9901 AND user_id=900111 AND text='combined import pending runtime'",(CHAT,)).await,1);
    // Member observations already completed, but the polling listener
    // has not issued preflight/getUpdates before replay.
    assert!(local.wire.lock().unwrap().startup_methods.is_empty());
    let text = "grouped native worker architecture";
    {
        local.wire.lock().unwrap().startup_updates =
            Some(vec![replay, message(999110, PERSONAL_A, text)]);
    }
    let dispatcher = builder.build();
    let shutdown = dispatcher.shutdown_token();
    assert_eq!(
        supervisor.registered_count(WorkerId::ProfileRefresh),
        state.config.profile_refresh_concurrency
    );
    for id in [
        WorkerId::ProfileRefreshReconciler,
        WorkerId::PostHistory,
        WorkerId::ChatRetrievalEmbedding,
        WorkerId::VoiceTranscription,
        WorkerId::HealthArchive,
        WorkerId::PollInbox,
        WorkerId::UpdateInboxPrune,
    ] {
        assert_eq!(supervisor.registered_count(id), 1);
    }
    supervisor.supervise_selected_foreground(async {
        // Telorite 0.21 requires the actual Dispatcher to be dropped on
        // cancelled dispatch, not just its borrowing future. Own it here.
        let mut dispatcher = dispatcher;
        let drive = async {
        tokio::time::timeout(std::time::Duration::from_secs(10),async {
            loop {let snap=health.snapshot();if snap.workers.get("post_history").is_some_and(|w|w.idle>0) && snap.workers.get("voice_transcription").is_some_and(|w|w.idle>0){break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;}
        }).await.unwrap();
        assert_eq!(rag.counts(),(0,0));
        tokio::time::timeout(std::time::Duration::from_secs(30),async {
            loop {if count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=999110 AND status='done'",(BOT_ID,)).await==1{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;}
        }).await.unwrap();
        let job=rag.seed_grouped(state,CHAT,DateTime::from_timestamp(clock.load(Ordering::SeqCst),0).unwrap()).await;
        // Both existing provider workers stay live while the manual voice
        // dispatcher produces audio/video jobs on the same database.
        tokio::join!(voice.exercise(state,&queue,CHAT,BOT_ID),rag.assert_grouped_ready(state,job),gemma.assert_grouped_ready(state,999110,text));
        tokio::time::timeout(std::time::Duration::from_secs(10),async {
            loop {if count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username='profile_old' AND profile_refreshed_at IS NOT NULL",(PERSONAL_A,)).await==1{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;}
        }).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(30),async {loop {
            if count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username=? AND profile_refreshed_at IS NOT NULL",(GROUPED_LOST_AUTHOR,format!("recovered_{GROUPED_LOST_AUTHOR}"))).await==1 {break;}
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }}).await.unwrap();
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=? AND observation_id>=51",(GROUPED_LOST_AUTHOR,)).await,1);
        assert!(health.snapshot().workers["profile_refresh_reconciler"].processed>0);
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=? AND observation_id>=51",(PERSONAL_A,)).await,1);
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id IN (999110,998901,998902,998903,998904) AND status='done'",(BOT_ID,)).await,5);
        for lane in ["post_history","chat_retrieval_embedding","voice_transcription"] {assert!(health.snapshot().workers[lane].processed>0,"missing actual lane progress {lane}");}
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9901",(CHAT,)).await,1);
        gemma.assert_grouped_ready(state,9901,"combined import pending runtime").await;
        if full {
            use crate::features::stats::{service,render_html};
            let stage = state.native_topword.as_ref().unwrap();
            // Same existing lexical report algorithm and actual dispatcher response.
            let phrase = "grouped native worker architecture";
            let rows = stage.rows(CHAT,phrase,20).await.unwrap();
            let before_counts=rows.iter().map(|r| (r.user_id,r.occurrences,r.messages)).collect::<Vec<_>>();
            assert_eq!(before_counts,[(PERSONAL_A,1,1)]);
            assert_eq!(rows[0].first_name.as_deref(),Some("Profile fixture"));
            assert_eq!(rows[0].username.as_deref(),Some("profile_old"));
            let data=service::top_word_report(rows,phrase);
            let strings=crate::features::stats::strings::StatsStrings::for_locale(&state.config.stats_locale);
            let expected=render_html::top_word(&data,&strings);
            // Command preadmission observes the sender profile. Keep the
            // explicit refreshed identity instead of the default test actor.
            let mut command=personal_command(999201,"/topword grouped native worker architecture -p",None);
            command["message"]["from"]["first_name"]=json!("Profile fixture");
            command["message"]["from"]["username"]=json!("profile_old");
            local.script(Outcome::Confirmed);
            dispatch(state,local,queue.clone(),command).await.unwrap();
            assert_eq!(local.wire.lock().unwrap().requests.last().unwrap().1["text"].as_str(),Some(expected.as_str()));
            let after=stage.rows(CHAT,phrase,20).await.unwrap();
            assert_eq!(after.iter().map(|r| (r.user_id,r.occurrences,r.messages)).collect::<Vec<_>>(),before_counts);
        }
        shutdown.shutdown().unwrap().await;
        };
        tokio::join!(dispatcher.dispatch(),drive);
    }).await.unwrap();
    {
        let wire = local.wire.lock().unwrap();
        assert_eq!(&wire.startup_methods[..2], &["getwebhookinfo", "getme"]);
        assert!(wire.startup_updates.as_ref().unwrap().is_empty());
        assert!(wire.startup_offsets.contains(&999111));
        assert_eq!(wire.startup_final_acks, vec![999111]);
        assert!(
            wire.startup_offsets
                .windows(2)
                .all(|pair| pair[0] <= pair[1])
        );
    }
    for id in [
        WorkerId::ProfileRefresh,
        WorkerId::ProfileRefreshReconciler,
        WorkerId::PostHistory,
        WorkerId::ChatRetrievalEmbedding,
        WorkerId::VoiceTranscription,
        WorkerId::HealthArchive,
        WorkerId::PollInbox,
        WorkerId::UpdateInboxPrune,
    ] {
        assert_eq!(supervisor.registered_count(id), 0);
    }
    assert!(!queue.selected_startup_live());
    assert!(crate::app::validate_selected_prepared_workers(&supervisor, state, &queue).is_err());
    drop(queue);
    state.health_archive = None;
    let before = local.wire.lock().unwrap().ranked_queries.len();
    let mut duplicate = WorkerSupervisor::new();
    assert!(
        crate::app::register_selected_local_workers(
            &mut duplicate,
            profile_bot.clone(),
            &local.bot().0,
            state,
            |_, _| panic!("same already claimed owner registered twice"),
        )
        .await
        .is_err()
    );
    assert_eq!(local.wire.lock().unwrap().ranked_queries.len(), before);
    assert!(duplicate.selected_registration_fresh());
    voice.detach_owner();
}

#[path = "cursed_profile_owner/profile_recovery.rs"]
mod profile_recovery;

#[path = "cursed_profile_owner/selected_text_v7.rs"]
mod selected_text_v7;

#[cfg(unix)]
#[path = "cursed_profile_owner/selected_text_v8.rs"]
mod selected_text_v8;

#[path = "cursed_profile_owner/selected_mixed_v9.rs"]
mod selected_mixed_v9;

#[path = "cursed_profile_owner/selected_edit_v10.rs"]
mod selected_edit_v10;

#[path = "cursed_profile_owner/selected_voice_v11.rs"]
mod selected_voice_v11;
