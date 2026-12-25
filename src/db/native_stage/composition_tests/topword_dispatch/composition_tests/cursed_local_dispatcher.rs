//! One audited fresh-empty V8 local owner. Real existing dispatcher and
//! worker fixtures share its one archive/inbox/revision owner. No actual
//! production listener, providers, startup or first-comment producer.
use super::super::{
    gemma_embeddings::CursedGemmaFixture,
    rag_empty::{self, EmptyInputs},
};
use super::*;
use crate::{
    db::personal_words::ComposedPersonalMode,
    features::{
        jobs::worker::WorkerSupervisor,
        memory::{
            embedding::EMBEDDINGGEMMA2_MODEL_ID,
            service::{
                native_history::tests::CursedRagFixture, spawn_selected_staged_history_worker,
            },
        },
        search_turso::readiness::{self, NativeSearchPublisher, ProjectionMode, ShadowPin},
    },
};

const MODE: ProjectionMode = ProjectionMode::Composed(ComposedPersonalMode::CursedLocalV1);

#[test]
#[ignore = "requires independent fresh empty receipt, disposable PG lexical oracle and local RAG/Gemma/voice/stats wire"]
fn actual_cursed_local_v8_one_owner_dispatcher_stats_voice_gemma_rag() {
    run_on_stack(run);
}
async fn run() {
    let EmptyInputs {
        receipt_path,
        receipt_bytes,
        receipt,
        activated,
        expected,
        plan,
        receipt_sha,
        snapshot,
        ..
    } = rag_empty::empty_inputs();
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    let projected = dir.path().join("cursed-local-v8.db");
    copy_pair(&activated, &copy);
    {
        let db = database(&copy).await;
        let c = db.connect().unwrap();
        create_projection(&c, &projected, plan, &expected).await;
    }
    let native = database(&projected).await;
    let proof = AuditedProjectionProof::from_durable_witness(
        native.clone(),
        plan,
        snapshot.into(),
        0,
        CHAT,
        receipt_sha.into(),
    );
    proof.validate_initial().await.unwrap();
    let pin = ShadowPin {
        instance_id: "cursed-local-v8".into(),
        scope_chat_id: CHAT,
        snapshot_id: snapshot.into(),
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
    assert_eq!(envelope["version"], 8);
    let reader = publisher.open_revision_current().await.unwrap();
    let activation = gate.personal_activation().unwrap();
    assert!(
        activation.supports_activity_days()
            && activation.supports_reaction_totals()
            && activation.base_plan().unwrap().rag.is_some()
    );
    let rag = CursedRagFixture::start().await;
    let gemma = CursedGemmaFixture::start().await;
    let mut cfg = personal_config();
    rag.configure(&mut cfg);
    gemma.configure(&mut cfg);
    // Synthetic local profile intentionally has no public listener. An
    // actual config requesting the unsupported listener is refused, not masked.
    assert!(!cfg.community.public_mcp.enabled);
    assert!(
        cfg.rag_enabled && cfg.chat_retrieval_shadow_enabled && cfg.chat_retrieval_evidence_enabled
    );
    let mut state =
        crate::features::voice::pipeline::exercise_cursed_local_voice(cfg, &reader, CHAT, BOT_ID)
            .await;
    assert!(
        state
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    assert!(
        state.config.voice.send_full_file
            && !state.config.voice.auto_transcribe
            && state.config.voice.asr_provider == "gemini"
    );
    assert!(
        state.config.rag_enabled
            && state.config.chat_retrieval_embeddings_enabled
            && state.config.chat_retrieval_shadow_enabled
            && state.config.chat_retrieval_evidence_enabled
    );
    assert!(state.staged_voice_repo().unwrap().is_some());
    assert!(crate::app::require_postgres_worker_registration(&state).is_err());
    // Original immutable config stays pinned on all entrypoints. A mutated
    // clone must not execute a Telegram/provider call or select another worker.
    for domain in 0..7 {
        let mut bad = state.clone();
        let c = Arc::make_mut(&mut bad.config);
        match domain {
            0 => c.community.first_comment.enabled = true,
            1 => c.ask_enabled = true,
            2 => c.rag_enabled = false,
            3 => c.chat_retrieval_shadow_enabled = false,
            4 => c.chat_retrieval_evidence_enabled = false,
            5 => c.community.public_mcp.enabled = true,
            _ => c.chat_retrieval_embedding_url = "http://192.0.2.1:1".into(),
        }
        assert!(
            crate::telegram::updates::archive_delivery_guard(&bad)
                .await
                .is_err()
        );
        assert!(bad.staged_voice_repo().is_err());
        assert!(
            crate::features::chat_retrieval::process_next_selected_embedding_batch(&bad)
                .await
                .is_err()
        );
        let mut supervisor = WorkerSupervisor::new();
        assert!(spawn_selected_staged_history_worker(&mut supervisor, &bad).is_err());
    }
    assert_eq!(gemma.calls(), 0);
    assert_eq!(rag.counts(), (0, 0));
    publisher.refresh().await.unwrap();
    let current = publisher.open_revision_current().await.unwrap();
    let mut unsupported = state.config.as_ref().clone();
    unsupported.community.public_mcp.enabled = true;
    assert!(
        fresh_state(unsupported)
            .await
            .with_staged_native_cursed_local_at(&current, CHAT, Utc::now)
            .await
            .is_err()
    );
    assert!(
        fresh_state(state.config.as_ref().clone())
            .await
            .with_staged_native_composed_reaction_reports_voice_at(&current, CHAT, Utc::now)
            .await
            .is_err()
    );
    drop(current);
    exercise_startup_members(&state, &native).await;
    let before = gate.current().await.unwrap();
    // Actual independently observed idle RAG and later local synthetic job
    // use exactly the archive owner already selected by the voice fixture.
    rag.exercise(
        &state,
        CHAT,
        DateTime::from_timestamp(1767225540, 0).unwrap(),
    )
    .await;
    assert_eq!(gate.current().await.unwrap(), before);
    state.command_usernames = Arc::from(["fixture_bot".into()]);
    let nw = Local::start_for(CHAT).await;
    {
        let mut w = nw.wire.lock().unwrap();
        w.personal_report = true;
        w.accepted = 700;
    }
    for payload in [
        message(999110, PERSONAL_A, "combineddispatchersource alpha alpha"),
        message(999111, PERSONAL_A, "alpha beta"),
        message(999113, PERSONAL_B, "foreign actor words"),
        json!({"update_id":996001,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":999110,"date":1767225600,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":7}]}}),
        json!({"update_id":996002,"message_reaction":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":999111,"date":1767225600,"user":{"id":PERSONAL_A,"is_bot":false,"first_name":"Fixture","username":format!("fixture_user_{PERSONAL_A}")},"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"emoji","emoji":"👍"}]}}),
    ] {
        dispatch_to(&state, &nw, payload).await.unwrap();
    }
    let me = personal_command(999120, "/me -p", Some(PERSONAL_B));
    let before = personal_io(&nw);
    personal_refresh(&nw, PERSONAL_A, true);
    nw.script(Outcome::Confirmed);
    dispatch_to(&state, &nw, me.clone()).await.unwrap();
    assert_personal_refresh(&nw, before, PERSONAL_A);
    assert_eq!(
        intent(&state, 999120).await,
        ("confirmed".into(), 1, Some(996201), "done".into())
    );
    {
        let w = nw.wire.lock().unwrap();
        let (method, body) = &w.requests[0];
        assert_eq!(method, "sendmessage");
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("Profile 999101") && !text.contains("Profile 999102"));
        super::reaction_dispatcher::assert_html_reactions(text, 7, 2);
    }
    let before = personal_io(&nw);
    dispatch_to(&state, &nw, me).await.unwrap();
    assert_eq!(personal_io(&nw), before);
    let mut conn = native.connect().unwrap();
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await
        .unwrap();
    assert_eq!(
        activation.reaction_totals(&tx, PERSONAL_A).await.unwrap(),
        Some((7, 2))
    );
    assert!(
        activation
            .activity_totals(&tx, PERSONAL_A)
            .await
            .unwrap()
            .is_some()
    );
    tx.commit().await.unwrap();
    drop(conn);
    // Same selected V8 owner; startup one-pass maintenance only, no second
    // scheduler or production listener. Includes actual archive/poll replay.
    exercise_selected_replay_and_poll_maintenance(&state, &nw, &native).await;
    exercise_supervised_maintenance(&state, &native).await;
    exercise_selected_local_health(&mut state, &native).await;
    // The existing real document-worker loopback wire starts only after the
    // archive owner has handled voice and stats; it consumes their queued jobs
    // plus the explicit incoming/edit probe on the same underlying source.
    gemma.exercise(&state).await;
    publisher.refresh().await.unwrap();
    let mut vector_pin = pin.clone();
    vector_pin.gemma2_model = Some(EMBEDDINGGEMMA2_MODEL_ID.into());
    let vector_out = dir.path().join("vector-generations");
    std::fs::create_dir(&vector_out).unwrap();
    let vector_publisher = NativeSearchPublisher::new_revision(
        gate.clone(),
        vector_pin,
        &vector_out,
        &dir.path().join("vector-ready.json"),
    )
    .unwrap();
    vector_publisher.refresh().await.unwrap();
    let vector_reader = vector_publisher.open_revision_current().await.unwrap();
    gemma.verify_vector(&vector_reader).await;
    let last = gate.current().await.unwrap();
    let restart_config = state.config.as_ref().clone();
    drop(vector_reader);
    drop(vector_publisher);
    drop(state);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(native);
    let native = database(&projected).await;
    for wrong in [
        ProjectionMode::Composed(ComposedPersonalMode::ReactionV3),
        ProjectionMode::Composed(ComposedPersonalMode::RagActivityV1),
    ] {
        assert!(
            readiness::reopen_durable_projection_mode(
                native.clone(),
                pin.clone(),
                &out,
                &ready,
                &witness,
                &witness_sha,
                receipt_sha,
                &receipt_bytes,
                wrong
            )
            .await
            .is_err()
        );
    }
    let reopened = readiness::reopen_durable_projection_mode(
        native,
        pin,
        &out,
        &ready,
        &witness,
        &witness_sha,
        receipt_sha,
        &receipt_bytes,
        MODE,
    )
    .await
    .unwrap();
    let r = reopened.open_revision_current().await.unwrap();
    assert_eq!(
        r.qualified_writer_gate(CHAT)
            .await
            .unwrap()
            .current()
            .await
            .unwrap(),
        last
    );
    let mut restarted = fresh_state(restart_config)
        .await
        .with_staged_native_cursed_local_at(&r, CHAT, Utc::now)
        .await
        .unwrap();
    restarted.command_usernames = Arc::from(["fixture_bot".into()]);
    assert!(
        restarted
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    let before = personal_io(&nw);
    let (bot, me) = nw.bot();
    let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
    assert_eq!(
        crate::telegram::updates::replay_pending_inbox(bot, restarted.clone(), queue, me)
            .await
            .unwrap(),
        0
    );
    assert_eq!(personal_io(&nw), before);
    let report = selected_poll_maintenance(&restarted).await.unwrap();
    assert_eq!(
        (report.expired, report.consumed, report.deferred_parents),
        (0, 0, 0)
    );
    verify_replay_and_maintenance_state(&restarted, 2).await;
    let c = restarted
        .native_archive_database()
        .unwrap()
        .connect()
        .unwrap();
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=996742",
            (BOT_ID,)
        )
        .await,
        0
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=996741 AND status='pending'",(BOT_ID+1,)).await,1);
    rag_empty::audit_files(&receipt_path, &receipt);
}

// Exact archived authors selected in ascending ID order, not chat-user
// membership or ranking. Compare against an independently folded row list.
async fn exercise_startup_members(state: &AppState, native: &turso::Database) {
    let c = native.connect().unwrap();
    let mut rows = c
        .query(
            "SELECT user_id FROM telegram_messages WHERE chat_id=?1 AND user_id IS NOT NULL",
            (CHAT,),
        )
        .await
        .unwrap();
    let mut expected = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        expected.push(row.get::<i64>(0).unwrap());
    }
    drop(rows);
    expected.sort_unstable();
    expected.dedup();
    expected.truncate(250);
    expected.retain(|id| *id >= 0);
    assert!(expected.len() >= 2);
    let local = Local::start_for(CHAT).await;
    let (bot, _) = local.bot();
    let fail = expected[0];
    let last = *expected.last().unwrap();
    let events_before = count(&c, "SELECT count(*) FROM telegram_chat_member_events", ()).await;
    let failed_before = count(&c,
        "SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2",
        (CHAT, fail)).await;
    let mut responses = Vec::new();
    for user in &expected {
        let response = if *user == fail {
            None
        } else {
            let is_bot = count(&c,
                "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?1 AND is_bot=1",
                (*user,)).await == 1;
            let mut member = ranked_member(*user, "left");
            member["user"]["is_bot"] = json!(is_bot);
            Some(member)
        };
        responses.push((*user, response));
    }
    local.wire.lock().unwrap().ranked_members.extend(responses);
    // A changed config and mismatched bot identity may not issue any I/O.
    let mut wrong = state.clone();
    Arc::make_mut(&mut wrong.config).rag_enabled = false;
    assert!(
        crate::app::refresh_selected_staged_startup_members(&bot, &wrong)
            .await
            .is_err()
    );
    let mut wrong = state.clone();
    wrong.archive_bot_id = Some(BOT_ID + 1);
    assert!(
        crate::app::refresh_selected_staged_startup_members(&bot, &wrong)
            .await
            .is_err()
    );
    assert!(local.wire.lock().unwrap().ranked_queries.is_empty());
    crate::app::refresh_selected_staged_startup_members(&bot, state)
        .await
        .unwrap();
    {
        let wire = local.wire.lock().unwrap();
        assert_eq!(wire.ranked_queries, expected);
        assert!(wire.ranked_members.is_empty());
        assert_eq!(wire.max_member_in_flight, 1);
        assert!(wire.requests.is_empty());
        assert!(wire.profile_queries.is_empty());
    }
    assert_eq!(count(&c,
        "SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2",
        (CHAT, fail)).await, failed_before);
    assert_eq!(count(&c,
        "SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2 AND status='left' AND is_present=0",
        (CHAT, last)).await, 1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?1 AND username=?2",
            (last, format!("refreshed_{last}"))
        )
        .await,
        1
    );
    assert_eq!(
        count(&c, "SELECT count(*) FROM telegram_chat_member_events", ()).await,
        events_before
    );

    // Reject a wrong Telegram identity before any profile/snapshot write.
    let alien = 999998888_i64;
    let local = Local::start_for(CHAT).await;
    let (bot, _) = local.bot();
    local
        .wire
        .lock()
        .unwrap()
        .ranked_members
        .push_back((fail, Some(ranked_member(alien, "member"))));
    assert!(
        crate::app::refresh_selected_staged_startup_members(&bot, state)
            .await
            .is_err()
    );
    assert_eq!(local.wire.lock().unwrap().ranked_queries, vec![fail]);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=?1",
            (alien,)
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_chat_member_snapshots WHERE telegram_user_id=?1",
            (alien,)
        )
        .await,
        0
    );
}

const REPLAY_OK: i64 = 996501;
const REPLAY_BAD: i64 = 996502;
const REPLAY_DEAD: i64 = 996503;
const REPLAY_RECENT: i64 = 996504;
const REPLAY_FOREIGN: i64 = 996505;
const POLL_PARENT: i64 = 996510;
const POLL_SEQ: i64 = 996520;
const POLL_ID: &str = "startup-local-v8-maintenance";

async fn selected_poll_maintenance(
    state: &AppState,
) -> anyhow::Result<crate::db::polls::maintenance_store::MaintenanceReport> {
    state
        .archive_ingress
        .maintain_selected_startup_polls(&state.inbox, state.archive_bot_id, &state.config)
        .await
}

async fn verify_replay_and_maintenance_state(state: &AppState, bad_attempts: i64) {
    let native = state.native_archive_database().unwrap();
    let c = native.connect().unwrap();
    for (id, status) in [
        (REPLAY_OK, "done"),
        (REPLAY_BAD, "pending"),
        (REPLAY_RECENT, "done"),
    ] {
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND status=?3", (BOT_ID,id,status)).await,1);
    }
    // The independently imported same-bot pending update is part of the
    // startup work, not a row to delete to simplify the fixture.
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=990001 AND status='done'",(BOT_ID,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=9901 AND user_id=900111 AND text='combined import pending runtime'",(CHAT,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=7001 AND update_id=21 AND status='pending' AND attempts=2",()).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target IN ('message:-1004242:101','poll:fixture')",()).await,0);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND status='pending' AND attempts=?3 AND last_error='kind_mismatch'", (BOT_ID,REPLAY_BAD,bad_attempts)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id IN (999120,?2)", (BOT_ID,REPLAY_DEAD)).await,0);
    assert_eq!(count(&c,"SELECT count(*) FROM native_topword_reply_intents WHERE bot_id=?1 AND update_id=999120", (BOT_ID,)).await,0,"actual aged command receipt must cascade");
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND status='pending' AND attempts=0", (BOT_ID+1,REPLAY_FOREIGN)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (CHAT, REPLAY_OK)
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id IN (?2,?3)",
            (CHAT, REPLAY_BAD, REPLAY_FOREIGN)
        )
        .await,
        0
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND poll_update_id=?3 AND json_extract(raw_json,'$.poll.total_voter_count')=9", (CHAT,POLL_PARENT,POLL_SEQ)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target IN ('poll:startup-expired','poll:startup-rollback','poll:startup-local-v8-maintenance')", ()).await,0);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:startup-future-orphan'",
            ()
        )
        .await,
        1
    );
}

async fn exercise_selected_replay_and_poll_maintenance(
    state: &AppState,
    local: &Local,
    native: &turso::Database,
) {
    use crate::db::inbox::{InboxDecision, MAX_INBOX_ATTEMPTS};
    use crate::db::polls::inbox_store::{PollInbox, embedded::Transaction};
    // Ordinary source ingress is intentionally left pending as if the
    // process stopped between durable record and handler. A kind mismatch
    // remains pending with one recorded error; never manufacture a done row.
    for (bot, id, kind) in [
        (BOT_ID, REPLAY_OK, "message"),
        (BOT_ID, REPLAY_BAD, "edited_message"),
        (BOT_ID, REPLAY_DEAD, "message"),
        (BOT_ID, REPLAY_RECENT, "message"),
        (BOT_ID + 1, REPLAY_FOREIGN, "message"),
    ] {
        let wire = message(id, PERSONAL_A, "startup replay synthetic text");
        let update: teloxide::types::Update = serde_json::from_value(wire).unwrap();
        assert_eq!(
            state
                .inbox
                .record_update(bot, id, kind, serde_json::to_value(update).unwrap())
                .await
                .unwrap(),
            InboxDecision::Recorded
        );
    }
    state.inbox.mark_done(BOT_ID, REPLAY_RECENT).await.unwrap();
    for _ in 0..MAX_INBOX_ATTEMPTS {
        state
            .inbox
            .record_failure(BOT_ID, REPLAY_DEAD, "fixture")
            .await
            .unwrap();
    }
    let mut c = native.connect().unwrap();
    // Fixture-only age injection into the actual confirmed /me receipt's
    // owner inbox row and an actual dead row. The old pending row is not
    // retention-eligible; it still has to dispatch exactly once.
    assert_eq!(count(&c,"SELECT count(*) FROM native_topword_reply_intents WHERE bot_id=?1 AND update_id=999120 AND state='confirmed'",(BOT_ID,)).await,1);
    let old = "2020-01-02 03:04:05+00:00";
    assert_eq!(c.execute("UPDATE telegram_update_inbox SET processed_at=?1 WHERE bot_id=?2 AND update_id=999120 AND status='done'",(old,BOT_ID)).await.unwrap(),1);
    assert_eq!(c.execute("UPDATE telegram_update_inbox SET received_at=?1 WHERE bot_id=?2 AND update_id IN (?3,?4,?5) AND status IN ('pending','dead')",(old,BOT_ID,REPLAY_OK,REPLAY_BAD,REPLAY_DEAD)).await.unwrap(),3);

    // Poll parent through the real selected dispatcher. Stage the actual
    // wire via existing PollInbox trait to model an interrupted durable
    // projection, not a bespoke test table or a second archive owner.
    let poll = |votes| json!({"id":POLL_ID,"question":"Startup poll","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":votes,"options":[{"persistent_id":"orig0","text":"Zero","voter_count":2},{"persistent_id":"orig1","text":"One","voter_count":3}]});
    let parent = json!({"update_id":POLL_PARENT,"message":{"message_id":POLL_PARENT,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture"},"poll":poll(0)}});
    dispatch_to(state, local, parent).await.unwrap();
    let event = json!({"update_id":POLL_SEQ,"poll":poll(9)});
    let event: teloxide::types::Update = serde_json::from_value(event).unwrap();
    let event = serde_json::to_value(event).unwrap();
    {
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut inbox = Transaction::new(&tx, Utc::now()).unwrap();
        inbox
            .stage(
                "poll:startup-rollback",
                POLL_SEQ,
                Some(BOT_ID),
                event.clone(),
            )
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:startup-rollback'",
            ()
        )
        .await,
        0
    );
    {
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut inbox = Transaction::new(&tx, Utc::now()).unwrap();
        inbox
            .stage(
                "poll:startup-local-v8-maintenance",
                POLL_SEQ,
                Some(BOT_ID),
                event.clone(),
            )
            .await
            .unwrap();
        // Keep a future orphan to prove expiry and parent resolution are
        // distinct. The payload's poll ID also matches its staged target.
        let mut orphan = event.clone();
        orphan["poll"]["id"] = json!("startup-future-orphan");
        inbox
            .stage("poll:startup-future-orphan", POLL_SEQ, Some(BOT_ID), orphan)
            .await
            .unwrap();
        let mut old_inbox = Transaction::new(&tx, Utc::now() - chrono::Duration::days(2)).unwrap();
        let mut expired = event.clone();
        expired["poll"]["id"] = json!("startup-expired");
        for seq in 996600..996729 {
            expired["update_id"] = json!(seq);
            old_inbox
                .stage("poll:startup-expired", seq, Some(BOT_ID), expired.clone())
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=990001 AND status='pending' AND attempts=0",(BOT_ID,)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=9901",
            (CHAT,)
        )
        .await,
        0
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target IN ('message:-1004242:101','poll:fixture') AND expires_at<'2026-01-05 00:00:00+00:00'",()).await,2);
    let before = personal_io(local);
    for domain in 0..2 {
        let mut wrong = state.clone();
        if domain == 0 {
            Arc::make_mut(&mut wrong.config).rag_enabled = false;
        } else {
            wrong.archive_bot_id = Some(BOT_ID + 1);
        }
        let (bot, me) = local.bot();
        let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
        assert!(
            crate::telegram::updates::replay_pending_inbox(bot, wrong.clone(), queue, me)
                .await
                .is_err()
        );
        assert!(selected_poll_maintenance(&wrong).await.is_err());
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id IN (999120,?2)",(BOT_ID,REPLAY_DEAD)).await,2,"rejected startup must not prune");
    assert_eq!(count(&c,"SELECT count(*) FROM native_topword_reply_intents WHERE bot_id=?1 AND update_id=999120",(BOT_ID,)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:startup-expired'",
            ()
        )
        .await,
        129
    );
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id IN (?2,?3) AND status='pending' AND attempts=0",(BOT_ID,REPLAY_OK,REPLAY_BAD)).await,2);
    assert_eq!(personal_io(local), before);

    let (bot, me) = local.bot();
    let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
    assert_eq!(
        crate::telegram::updates::replay_pending_inbox(bot, state.clone(), queue, me)
            .await
            .unwrap(),
        2
    );
    assert_eq!(personal_io(local), before);
    // Duplicate actual update after replay, not after aged receipt deletion.
    dispatch_to(
        state,
        local,
        message(REPLAY_OK, PERSONAL_A, "startup replay synthetic text"),
    )
    .await
    .unwrap();
    assert_eq!(personal_io(local), before);
    let report = selected_poll_maintenance(state).await.unwrap();
    assert_eq!(
        (
            report.expired,
            report.valid_parents,
            report.consumed,
            report.deferred_parents
        ),
        (128, 1, 1, 0)
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:startup-expired'",
            ()
        )
        .await,
        3
    );
    // Two older imported rows consumed part of the global first batch.
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target IN ('message:-1004242:101','poll:fixture')",()).await,0);
    let report = selected_poll_maintenance(state).await.unwrap();
    assert_eq!(
        (report.expired, report.consumed, report.deferred_parents),
        (3, 0, 0)
    );
    verify_replay_and_maintenance_state(state, 1).await;
}

/// First real maintenance tick through the same shared supervisor used by
/// app::run. Foreground completion drains both workers (no wall-time sixty
/// second wait). The previous direct fixture proves bounded expiry/replay;
/// here we prove registration, owner validation, progress and cancellation.
async fn exercise_supervised_maintenance(state: &AppState, native: &turso::Database) {
    use crate::db::polls::inbox_store::{PollInbox, embedded::Transaction};
    use crate::features::jobs::worker::WorkerId;
    const OLD_DONE: i64 = 996740;
    const PENDING: i64 = 996741;
    const AFTER_DRAIN: i64 = 996742;
    const ORPHAN: &str = "poll:supervised-startup-expired";
    let mut c = native.connect().unwrap();
    for (bot_id, id) in [(BOT_ID, OLD_DONE), (BOT_ID + 1, PENDING)] {
        state
            .inbox
            .record_update(
                bot_id,
                id,
                "message",
                message(id, PERSONAL_A, "synthetic supervisor retention"),
            )
            .await
            .unwrap();
    }
    state.inbox.mark_done(BOT_ID, OLD_DONE).await.unwrap();
    let old = "2020-01-02 03:04:05+00:00";
    c.execute(
        "UPDATE telegram_update_inbox SET processed_at=?1 WHERE bot_id=?2 AND update_id=?3",
        (old, BOT_ID, OLD_DONE),
    )
    .await
    .unwrap();
    c.execute(
        "UPDATE telegram_update_inbox SET received_at=?1 WHERE bot_id=?2 AND update_id=?3",
        (old, BOT_ID + 1, PENDING),
    )
    .await
    .unwrap();
    {
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut inbox = Transaction::new(&tx, Utc::now() - chrono::Duration::days(2)).unwrap();
        let event = json!({"update_id":996743,"poll":{"id":"supervised-startup-expired","question":"Synthetic maintenance","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":0,"options":[{"persistent_id":"orig0","text":"Zero","voter_count":0},{"persistent_id":"orig1","text":"One","voter_count":0}]}});
        inbox
            .stage(ORPHAN, 996743, Some(BOT_ID), event)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let mut workers = WorkerSupervisor::new();
    for domain in 0..2 {
        let mut wrong = state.clone();
        if domain == 0 {
            Arc::make_mut(&mut wrong.config).rag_enabled = false;
        } else {
            wrong.archive_bot_id = Some(BOT_ID + 1);
        }
        assert!(crate::app::register_selected_staged_maintenance(&mut workers, &wrong).is_err());
    }
    assert_eq!(workers.registered_count(WorkerId::PollInbox), 0);
    assert_eq!(workers.registered_count(WorkerId::UpdateInboxPrune), 0);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2",
            (BOT_ID, OLD_DONE)
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target=?1",
            (ORPHAN,)
        )
        .await,
        1
    );
    crate::app::register_selected_staged_maintenance(&mut workers, state).unwrap();
    assert!(crate::app::register_selected_staged_maintenance(&mut workers, state).is_err());
    assert_eq!(workers.registered_count(WorkerId::PollInbox), 1);
    assert_eq!(workers.registered_count(WorkerId::UpdateInboxPrune), 1);
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        workers.supervise_until(async {
            loop {
                if count(
                    &c,
                    "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2",
                    (BOT_ID, OLD_DONE),
                )
                .await
                    == 0
                    && count(
                        &c,
                        "SELECT count(*) FROM telegram_poll_inbox WHERE target=?1",
                        (ORPHAN,),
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
    assert_eq!(workers.registered_count(WorkerId::PollInbox), 0);
    assert_eq!(workers.registered_count(WorkerId::UpdateInboxPrune), 0);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND status='pending'",(BOT_ID+1,PENDING)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:startup-future-orphan'",
            ()
        )
        .await,
        1
    );
    state
        .inbox
        .record_update(
            BOT_ID,
            AFTER_DRAIN,
            "message",
            message(AFTER_DRAIN, PERSONAL_A, "synthetic retention after drain"),
        )
        .await
        .unwrap();
    state.inbox.mark_done(BOT_ID, AFTER_DRAIN).await.unwrap();
    c.execute(
        "UPDATE telegram_update_inbox SET processed_at=?1 WHERE bot_id=?2 AND update_id=?3",
        (old, BOT_ID, AFTER_DRAIN),
    )
    .await
    .unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND status='done'",(BOT_ID,AFTER_DRAIN)).await,1);
    // The existing next startup replay prunes this newly aged terminal
    // row. No detached task remains active after the supervisor drain.
}

const PING_COMMAND: i64 = 996800;
const PING_ACK: i64 = 996810;
const PING_UNKNOWN: i64 = 996801;
/// Direct selected local /ping component (existing handler/drafter and
/// actual wire), not a dispatcher admission or a durable ping receipt.
async fn exercise_selected_local_health(state: &mut AppState, native: &turso::Database) {
    use crate::features::health::HealthStatus;
    use crate::telegram::archive::HealthArchive;
    use axum::{
        Json as ResponseJson, Router,
        body::Bytes as BodyBytes,
        http::{HeaderMap, StatusCode, Uri},
        response::IntoResponse,
        routing::post,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut workers = WorkerSupervisor::new();
    for domain in 0..3 {
        let mut bad = state.clone();
        match domain {
            0 => Arc::make_mut(&mut bad.config).chat_retrieval_embeddings_enabled = false,
            1 => Arc::make_mut(&mut bad.config).voice.enabled = false,
            _ => bad.archive_bot_id = Some(BOT_ID + 1),
        }
        assert!(crate::app::prevalidate_selected_local_workers(&bad).is_err());
        assert!(HealthArchive::spawn_selected_staged(&mut workers, &bad).is_err());
        assert!(
            crate::features::chat_retrieval::spawn_selected_embedding_worker(&mut workers, bad)
                .is_err()
        );
    }
    crate::app::prevalidate_selected_local_workers(state).unwrap();
    state.health_archive = Some(HealthArchive::spawn_selected_staged(&mut workers, state).unwrap());
    assert!(HealthArchive::spawn_selected_staged(&mut workers, state).is_err());
    assert!(crate::app::prevalidate_selected_local_workers(state).is_err());
    let calls = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let wire_calls = calls.clone();
    let unknown = Arc::new(AtomicBool::new(false));
    let wire_unknown = unknown.clone();
    let command = message(PING_COMMAND, PERSONAL_A, "/ping");
    let reply = command["message"].clone();
    let app=Router::new().fallback(post(move |uri:Uri,headers:HeaderMap,body:BodyBytes|{
        let calls=wire_calls.clone();let unknown=wire_unknown.clone();let reply=reply.clone();
        async move {
            let method=uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
            // Telorite's rich edit helper uses Bot API editMessageText
            // with a rich_message multipart payload, not a separate method.
            assert!(matches!(method.as_str(),"sendrichmessage"|"editmessagetext"),"unexpected health wire method: {method}");
            let body=crate::telegram::test_wire::wire_body(&headers,&body);
            assert_eq!(body["chat_id"].as_i64(),Some(CHAT));
            let html=body["rich_message"]["html"].as_str().unwrap().to_owned();
            let edit=method=="editmessagetext";
            if edit {assert!(body["message_id"].as_i64()==Some(PING_ACK)||body["message_id"].as_str().and_then(|v|v.parse::<i64>().ok())==Some(PING_ACK));}
            calls.lock().unwrap().push((method,html.clone()));
            if !edit && unknown.load(Ordering::SeqCst) {return (StatusCode::OK,"{accepted-but-unparseable").into_response();}
            let mut ack=json!({"message_id":PING_ACK,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture"},"text":crate::telegram::service_messages::html_to_plain_text(&html),"reply_to_message":reply});
            if edit {ack["edit_date"]=json!(1767225610);}
            ResponseJson(json!({"ok":true,"result":ack})).into_response()
        }
    }));
    let loopback = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let bot = Bot::with_client(format!("{BOT_ID}:LOCAL_HEALTH_FIXTURE"), client)
        .set_api_url(
            format!("http://{}/", loopback.local_addr().unwrap())
                .parse()
                .unwrap(),
        )
        .parse_mode(ParseMode::Html);
    let server = tokio::spawn(async move { axum::serve(loopback, app).await.unwrap() });
    let msg: teloxide::types::Message = serde_json::from_value(command["message"].clone()).unwrap();
    let mut wrong = state.clone();
    Arc::make_mut(&mut wrong.config).rag_enabled = false;
    assert!(
        crate::telegram::ping::handle_selected_staged(&bot, &msg, &wrong, "")
            .await
            .is_err()
    );
    let mut foreign = command["message"].clone();
    foreign["chat"]["id"] = json!(CHAT - 1);
    let foreign = serde_json::from_value(foreign).unwrap();
    assert!(
        crate::telegram::ping::handle_selected_staged(&bot, &foreign, state, "")
            .await
            .is_err()
    );
    for shape in ["private", "bot"] {
        let mut denied = command["message"].clone();
        if shape == "private" {
            denied["chat"] = json!({"id":PERSONAL_A,"type":"private","first_name":"fixture"});
        } else {
            denied["from"]["is_bot"] = json!(true);
        }
        let denied = serde_json::from_value(denied).unwrap();
        assert!(
            crate::telegram::ping::handle_selected_staged(&bot, &denied, state, "")
                .await
                .is_err()
        );
    }
    assert!(
        crate::telegram::ping::handle(&bot, &msg, state, "")
            .await
            .is_err(),
        "ordinary route remains PG-only"
    );
    assert!(calls.lock().unwrap().is_empty());
    tokio::time::timeout(
        std::time::Duration::from_secs(12),
        crate::telegram::ping::handle_selected_staged(&bot, &msg, state, ""),
    )
    .await
    .unwrap()
    .unwrap();
    // This source independently contains four delivery-unknown voice
    // jobs. Keep their uncertainty visible: DEGRADED takes priority over
    // the unqualified queue age/expiry status UNKNOWN.
    let probe_conn = native.connect().unwrap();
    assert_eq!(count(&probe_conn,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=?1 AND status='delivery_unknown' AND id IN (3,7,13,14)",(CHAT,)).await,4);
    drop(probe_conn);
    let observed = state.health.snapshot();
    assert_eq!(observed.checks["turso"].status, HealthStatus::Healthy);
    assert_eq!(observed.checks["queues"].status, HealthStatus::Unknown);
    assert_eq!(observed.checks["voice"].status, HealthStatus::Degraded);
    assert!(!observed.checks.contains_key("postgres"));
    {
        let requests = calls.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|(m, _)| m == "sendrichmessage")
                .count(),
            1
        );
        assert!(requests.iter().any(|(m, h)| m == "editmessagetext"
            && h.contains("Turso: OK")
            && h.contains("Очереди: UNKNOWN")
            && h.contains("Итог: DEGRADED")));
        assert!(
            requests
                .iter()
                .all(|(_, h)| !h.contains("PostgreSQL") && !h.contains("selected counts:"))
        );
    }
    // A real ambiguous initial send returns no addressable message. No
    // speculative edit/resend, no best-effort command write for that call.
    unknown.store(true, Ordering::SeqCst);
    let msg_unknown =
        serde_json::from_value(message(PING_UNKNOWN, PERSONAL_A, "/ping")["message"].clone())
            .unwrap();
    let before = calls.lock().unwrap().len();
    crate::telegram::ping::handle_selected_staged(&bot, &msg_unknown, state, "")
        .await
        .unwrap();
    {
        let requests = calls.lock().unwrap();
        assert_eq!(requests.len(), before + 1);
        assert_eq!(requests.last().unwrap().0, "sendrichmessage");
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        workers.shutdown_and_drain(),
    )
    .await
    .unwrap();
    let before = calls.lock().unwrap().len();
    assert!(
        crate::telegram::ping::handle_selected_staged(&bot, &msg, state, "")
            .await
            .is_err()
    );
    assert_eq!(calls.lock().unwrap().len(), before);
    state.health_archive = None;
    let c = native.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND user_id=?3 AND text='/ping'",(CHAT,PING_COMMAND,PERSONAL_A)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND user_id=?3 AND edited_at IS NOT NULL AND text LIKE '%Turso: OK%' AND text NOT LIKE '%PostgreSQL%'",(CHAT,PING_ACK,BOT_ID)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (CHAT, PING_UNKNOWN)
        )
        .await,
        0
    );
    assert!(
        state
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    server.abort();
}
