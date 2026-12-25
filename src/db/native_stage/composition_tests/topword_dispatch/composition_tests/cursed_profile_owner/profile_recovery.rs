//! Selected V11 profile recovery from persisted authors after a lost wake.
//! No moderation audit intent, extra ledger, public listener or real I/O.
use super::*;
use crate::features::user_profiles::enrichment::{
    drain_selected_profile_recovery_fixture, recover_selected_profile_page,
    selected_profile_recovery_queue_fixture, spawn_selected_staged_profile_recovery,
};

const A: i64 = 1_999_001;
const B: i64 = 1_999_002;
const BOT_AUTHOR: i64 = 1_999_003;
const LATER: i64 = 1_999_004;

#[test]
#[ignore = "requires independent empty source receipt and disposable PG/local profile wire"]
fn actual_cursed_v11_selected_profile_recovery_after_lost_wake() {
    run_on_stack(run);
}

/// The ordinary archive repository commits the actual author/profile and
/// derived revision; deliberately don't call the dispatcher queue accelerator.
pub(super) async fn commit_without_wake(state: &AppState, id: i64, user: i64, is_bot: bool) {
    let mut payload = message(id, user, "persisted author recovery fixture");
    payload["message"]["from"]["is_bot"] = json!(is_bot);
    if id == 991004 {
        payload["message"]["from"]["username"] = json!("changed_after_profile_token");
    }
    let msg = serde_json::from_value(payload["message"].clone()).unwrap();
    let _archive = state
        .archive_ingress
        .delivery_guard(&state.inbox, state.archive_bot_id)
        .await
        .unwrap();
    let outcome = state
        .archive_ingress
        .ingest_message(&msg, &state.config, Some(id))
        .await
        .unwrap();
    assert!(outcome.was_persisted());
}

/// Reuse the exact local profile response fixture for selected-owner
/// recovery proofs; no real Telegram endpoint is reachable.
pub(super) async fn start_profile_recovery_mock() -> (
    Bot,
    Arc<Mutex<Vec<(i64, String)>>>,
    tokio::task::JoinHandle<()>,
) {
    let (bot, calls, task, _) = start_probed_profile_recovery_mock().await;
    (bot, calls, task)
}
pub(super) async fn start_probed_profile_recovery_mock() -> (
    Bot,
    Arc<Mutex<Vec<(i64, String)>>>,
    tokio::task::JoinHandle<()>,
    crate::telegram::test_wire::MockRequestProbe,
) {
    let calls = Arc::new(Mutex::new(Vec::<(i64, String)>::new()));
    let wire_calls = calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new().fallback(post(move|uri:axum::http::Uri,headers:axum::http::HeaderMap,body:axum::body::Bytes|{let calls=wire_calls.clone();async move{let method=uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();let p=crate::telegram::test_wire::wire_body(&headers,&body);let id=&p[if method=="getchat"{"chat_id"}else{"user_id"}];let actor=id.as_i64().or_else(||id.as_str().and_then(|v|v.parse().ok())).unwrap();assert!(actor>0);calls.lock().unwrap().push((actor,method.clone()));let result=match method.as_str(){"getchat"=>json!({"id":actor,"type":"private","first_name":"Recovered fixture","username":format!("recovered_{actor}"),"active_usernames":[],"bio":"fixture bio","max_reaction_count":0,"accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}}),"getuserprofilephotos"=>json!({"total_count":0,"photos":[]}),"getuserpersonalchatmessages"=>json!([]),_=>panic!("unexpected profile recovery wire method {method}")};AxumJson(json!({"ok":true,"result":result})).into_response()}}));
    let (router, request_probe) = crate::telegram::test_wire::MockRequestProbe::instrument(router);
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let bot = Bot::with_client(
        "123456:PROFILE_RECOVERY_FIXTURE",
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    (bot, calls, task, request_probe)
}

async fn run() {
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    assert_eq!(plan.tables().len(), 23);
    let dir = tempfile::tempdir().unwrap();
    let copied = dir.path().join("activated.db");
    let projected = dir.path().join("profile-recovery.db");
    copy_pair(&source.activated, &copied);
    {
        let db = database(&copied).await;
        create_projection(&db.connect().unwrap(), &projected, plan, &source.expected).await;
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
    let mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedV1);
    let pin = ShadowPin {
        instance_id: "cursed-profile-recovery-v11".into(),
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
    let witness = dir.path().join("witness.json");
    let (publisher, gate) =
        readiness::activate_verified_projection_mode(proof, pin.clone(), &out, &ready, mode)
            .await
            .unwrap();
    publisher.refresh().await.unwrap();
    let witness_sha = readiness::seal_projection_witness_mode(
        &pin,
        &publisher,
        &source.receipt_bytes,
        &witness,
        mode,
    )
    .await
    .unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    let rag = CursedRagFixture::start().await;
    let gemma = CursedGemmaFixture::start().await;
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
    assert!(!cfg.new_user_audit_enabled && !cfg.community.chats.get("main").unwrap().moderation);
    let state = fresh_state(cfg.clone())
        .await
        .with_staged_native_cursed_unified_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let repo = state
        .archive_ingress
        .staged_profile_worker(&state.inbox, state.archive_bot_id, &state.config)
        .unwrap()
        .unwrap();
    commit_without_wake(&state, 991001, A, false).await;
    commit_without_wake(&state, 991002, B, false).await;
    commit_without_wake(&state, 991003, BOT_AUTHOR, true).await;
    let now = Utc::now();
    assert_eq!(
        repo.recovery_page(A - 1, 3, now).await.unwrap(),
        vec![(A, true), (B, true), (BOT_AUTHOR, false)]
    );
    assert!(repo.begin(BOT_AUTHOR, now).await.unwrap().is_none());
    // Same exact owner queue, real capacity/coalescing, with receiver held
    // deliberately so saturation and rejected-row cursor are deterministic.
    let (queue, rx) = selected_profile_recovery_queue_fixture(&state, 1).unwrap();
    let (foreign, _) = ProfileRefreshQueue::new(1);
    assert!(
        recover_selected_profile_page(&state, &foreign, A - 1, 3, now)
            .await
            .is_err()
    );
    let page = recover_selected_profile_page(&state, &queue, A - 1, 3, now)
        .await
        .unwrap();
    assert_eq!(
        (page.next_after, page.queued, page.coalesced, page.full),
        (A, 1, 0, true)
    );
    let page = recover_selected_profile_page(&state, &queue, A - 1, 3, now)
        .await
        .unwrap();
    assert_eq!(
        (page.next_after, page.queued, page.coalesced, page.full),
        (A, 0, 1, true)
    );
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, A))
    );
    let page = recover_selected_profile_page(&state, &queue, A, 3, now)
        .await
        .unwrap();
    assert_eq!(
        (page.next_after, page.queued, page.coalesced, page.full),
        (0, 1, 0, false)
    );
    assert_eq!(
        drain_selected_profile_recovery_fixture(&queue, &rx).await,
        Some((CHAT, B))
    );
    assert!(
        drain_selected_profile_recovery_fixture(&queue, &rx)
            .await
            .is_none()
    );
    assert_eq!(queue.full_events(), 2);
    drop(rx);
    assert!(
        recover_selected_profile_page(&state, &queue, A - 1, 3, now)
            .await
            .is_err()
    );
    drop(queue);
    let stale = repo.begin(A, now).await.unwrap().unwrap();
    commit_without_wake(&state, 991004, A, false).await;
    assert!(
        repo.fail(stale, "stale synthetic failure", now)
            .await
            .is_err()
    );
    let clock = now - chrono::Duration::seconds(120);
    let token = repo.begin(A, clock).await.unwrap().unwrap();
    repo.fail(token, "synthetic profile backoff", clock)
        .await
        .unwrap();
    assert_eq!(
        repo.recovery_page(A - 1, 1, clock + chrono::Duration::seconds(30))
            .await
            .unwrap(),
        vec![(A, false)]
    );
    assert!(
        repo.begin(A, clock + chrono::Duration::seconds(30))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repo.recovery_page(A - 1, 1, clock + chrono::Duration::seconds(61))
            .await
            .unwrap(),
        vec![(A, true)]
    );
    assert!(
        repo.begin(A, clock + chrono::Duration::seconds(61))
            .await
            .unwrap()
            .is_some()
    );
    let c = db.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_refresh_intents WHERE chat_id=? AND telegram_user_id IN (?,?)",(CHAT,A,B)).await,0);
    drop(c);
    // Close selected owner before any queue wake and reopen the same sealed
    // projection. No registry/receipt/cookie modifications are necessary.
    let revision = gate.current().await.unwrap();
    publisher.refresh().await.unwrap();
    drop(repo);
    drop(state);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(db);
    let reopened = readiness::reopen_durable_projection_mode(
        database(&projected).await,
        pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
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
    let state = fresh_state(cfg)
        .await
        .with_staged_native_cursed_unified_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    let repo = state
        .archive_ingress
        .staged_profile_worker(&state.inbox, state.archive_bot_id, &state.config)
        .unwrap()
        .unwrap();
    assert_eq!(
        repo.recovery_page(A - 1, 3, Utc::now()).await.unwrap(),
        vec![(A, true), (B, true), (BOT_AUTHOR, false)]
    );
    let (bot, calls, task) = start_profile_recovery_mock().await;
    let mut workers = WorkerSupervisor::new();
    let queue = spawn_selected_staged_profile_refresh_workers(&mut workers, bot, &state).unwrap();
    spawn_selected_staged_profile_recovery(
        &mut workers,
        &state,
        &queue,
        std::time::Duration::from_millis(20),
        2,
        Utc::now,
    )
    .unwrap();
    assert!(
        spawn_selected_staged_profile_recovery(
            &mut workers,
            &state,
            &queue,
            std::time::Duration::from_millis(20),
            2,
            Utc::now
        )
        .is_err()
    );
    assert_eq!(
        workers.registered_count(crate::features::jobs::worker::WorkerId::ProfileRefreshReconciler),
        1
    );
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20),async{loop{if count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id IN (?,?) AND profile_refreshed_at IS NOT NULL AND personal_channel_refreshed_at IS NOT NULL AND profile_refresh_error IS NULL",(A,B)).await==2{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;}}).await.unwrap();
    // A later committed archive row has no wake either; the interval must
    // recover it with the same bound queue while workers remain alive.
    commit_without_wake(&state, 991005, LATER, false).await;
    tokio::time::timeout(std::time::Duration::from_secs(20),async{loop{if count(&c,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND profile_refreshed_at IS NOT NULL AND personal_channel_refreshed_at IS NOT NULL AND profile_refresh_error IS NULL",(LATER,)).await==1{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;}}).await.unwrap();
    assert_eq!(
        repo.recovery_page(A - 1, 4, Utc::now()).await.unwrap(),
        vec![(A, false), (B, false), (BOT_AUTHOR, false), (LATER, false)]
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id IN (?,?,?) AND observation_id>=51",(A,B,LATER)).await,3);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_profile_refresh_intents WHERE chat_id=? AND telegram_user_id IN (?,?,?)",(CHAT,A,B,LATER)).await,0);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for user in [A, B, LATER] {
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(who, method)| *who == user && method == "getchat")
                .count(),
            1
        );
    }
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(who, _)| *who == BOT_AUTHOR)
    );
    workers.shutdown_and_drain().await;
    assert_eq!(workers.selected_registered_total(), 0);
    task.abort();
    assert_eq!(gemma.calls(), 0);
    assert_eq!(rag.counts(), (0, 0));
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}
