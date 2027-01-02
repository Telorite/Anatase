//! Actual local HTTP worker over one native queue/archive database. Source
//! audio rows are staged through the canonical archive repository (the
//! archive-only dispatch selector still refuses media/active voice config).
use super::*;
use crate::{
    db::{
        inbox::{InboxStore, TursoInbox},
        telegram::{
            NATIVE_CHAT_USERS_DDL, NATIVE_EDITS_DDL, NATIVE_MEMBER_EVENTS_DDL,
            NATIVE_MEMBER_SNAPSHOTS_DDL, NATIVE_MESSAGES_DDL, NATIVE_PROFILE_REFRESH_INTENTS_DDL,
            NATIVE_REACTION_COUNTS_DDL, NATIVE_REACTION_EVENT_INDEX_DDL, NATIVE_REACTIONS_DDL,
            NATIVE_USER_PROFILES_DDL, NATIVE_USERNAME_ALIASES_DDL, NativeArchiveFloors,
            TursoArchiveRepository,
        },
        url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
    },
    features::voice::repo::{
        claim_voice_job,
        embedded::{NATIVE_VOICE_INDEXES, NATIVE_VOICE_JOBS_DDL, TursoVoiceRepository},
    },
};
use chrono::{DateTime, Utc};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
struct NativeFixture {
    path: PathBuf,
    clock: Arc<AtomicI64>,
    full_file: bool,
}
impl NativeFixture {
    async fn prepare(path: &Path) -> Self {
        Self::prepare_mode(path, false).await
    }
    async fn prepare_mode(path: &Path, full_file: bool) -> Self {
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let c = db.connect().unwrap();
            for ddl in [
                NATIVE_MESSAGES_DDL,
                NATIVE_EDITS_DDL,
                NATIVE_CHAT_USERS_DDL,
                NATIVE_USER_PROFILES_DDL,
                NATIVE_USERNAME_ALIASES_DDL,
                NATIVE_PROFILE_REFRESH_INTENTS_DDL,
                NATIVE_REACTIONS_DDL,
                NATIVE_REACTION_COUNTS_DDL,
                NATIVE_REACTION_EVENT_INDEX_DDL,
                NATIVE_MEMBER_EVENTS_DDL,
                NATIVE_MEMBER_SNAPSHOTS_DDL,
                NATIVE_URL_EVIDENCE_DDL,
                NATIVE_URL_EVIDENCE_RUNS_DDL,
            ] {
                c.execute(ddl, ()).await.unwrap();
            }
            let voice_ddl = if full_file {
                crate::features::voice::repo::embedded::native_voice_jobs_v3_ddl()
            } else {
                NATIVE_VOICE_JOBS_DDL.to_owned()
            };
            c.execute(&voice_ddl, ()).await.unwrap();
            for ddl in NATIVE_VOICE_INDEXES {
                c.execute(ddl, ()).await.unwrap();
            }
            c.execute_batch(include_str!("../../../../../tools/turso-migration/real-schema/post_comment_jobs_read_dependency.sql")).await.unwrap();
        }
        drop(
            TursoArchiveRepository::open(path, CHAT, 0, 0)
                .await
                .unwrap(),
        );
        drop(TursoInbox::open(path).await.unwrap());
        Self {
            path: path.to_owned(),
            clock: Arc::new(AtomicI64::new(1767225900)),
            full_file,
        }
    }
    async fn state(&self, local: &Local) -> AppState {
        let mut config = local.config();
        config.new_user_audit_enabled = false;
        config.chat_retrieval_embeddings_enabled = false;
        config.ask_enabled = false;
        config.community.voice.enabled = false;
        config.voice.enabled = false;
        config.voice.auto_transcribe = false;
        config.voice.asr_shadow_enabled = false;
        config.community.first_comment.enabled = false;
        let chat = config.community.chats.get_mut("main").unwrap();
        chat.ingest = true;
        chat.moderation = false;
        chat.ask = false;
        chat.voice = false;
        chat.stats = false;
        chat.review_destination = false;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/voice_native_fixture")
            .unwrap();
        pool.close().await;
        let mut state = AppState::new(pool, config);
        state.archive_bot_id =
            Some(i64::try_from(local.bot().get_me().await.unwrap().id.0).unwrap());
        let mut state = state
            .with_staged_archive(
                &self.path,
                CHAT,
                NativeArchiveFloors {
                    message: 0,
                    edit: 0,
                    reaction: 0,
                    member: 0,
                },
            )
            .await
            .unwrap();
        // Direct staged worker only. No expansion of the production selector.
        let config = Arc::make_mut(&mut state.config);
        config.voice.enabled = true;
        config.voice.auto_transcribe = true;
        config.community.voice.enabled = true;
        config.community.chats.get_mut("main").unwrap().voice = true;
        local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Native {
            db: state.native_archive_database().unwrap(),
            clock: self.clock.clone(),
        });
        state
    }
    async fn bound_state(&self, local: &Local) -> AppState {
        self.bound_state_mode(local, true).await
    }
    async fn bound_state_mode(&self, local: &Local, auto: bool) -> AppState {
        self.bound_state_provider(local, auto, "groq").await
    }
    async fn bound_state_provider(&self, local: &Local, auto: bool, provider: &str) -> AppState {
        let mut config = local.config();
        config.voice.auto_transcribe = auto;
        config.voice.asr_provider = provider.into();
        config.voice.send_full_file = self.full_file;
        if provider == "gemini" {
            config.voice.asr_model = "fixture-gemini-asr".into();
        }
        config.new_user_audit_enabled = false;
        config.chat_retrieval_embeddings_enabled = false;
        config.ask_enabled = false;
        config.community.first_comment.enabled = false;
        let chat = config.community.chats.get_mut("main").unwrap();
        chat.ingest = true;
        chat.moderation = false;
        chat.ask = false;
        chat.stats = false;
        chat.review_destination = false;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/voice_native_dispatch_fixture")
            .unwrap();
        pool.close().await;
        let mut state = AppState::new(pool, config);
        state.archive_bot_id =
            Some(i64::try_from(local.bot().get_me().await.unwrap().id.0).unwrap());
        let clock = self.clock.clone();
        let state = state
            .with_staged_voice_archive_with_clock(
                &self.path,
                CHAT,
                NativeArchiveFloors {
                    message: 0,
                    edit: 0,
                    reaction: 0,
                    member: 0,
                },
                0,
                move || DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap(),
            )
            .await
            .unwrap();
        local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Native {
            db: state.native_archive_database().unwrap(),
            clock: self.clock.clone(),
        });
        state
    }

    async fn queue(&self, state: &AppState) -> TursoVoiceRepository {
        let clock = self.clock.clone();
        TursoVoiceRepository::from_database_with_clock(
            state.native_archive_database().unwrap(),
            &[CHAT],
            0,
            move || DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap(),
        )
        .await
        .unwrap()
    }
    fn advance(&self, seconds: i64) {
        self.clock.fetch_add(seconds, Ordering::SeqCst);
    }
}
#[tokio::test]
async fn voice_registration_rejects_unbound_storage_before_spawn() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("registration.db")).await;
    let mut state = fixture.state(&local).await;
    let mut workers = WorkerSupervisor::new();
    assert!(
        spawn_transcription_worker_with_execution(
            &mut workers,
            local.bot(),
            state.clone(),
            local.execution()
        )
        .is_err()
    );
    assert_eq!(workers.registered_count(WorkerId::VoiceTranscription), 0);
    Arc::make_mut(&mut state.config).voice.enabled = false;
    spawn_transcription_worker_with_execution(&mut workers, local.bot(), state, local.execution())
        .unwrap();
    assert_eq!(workers.registered_count(WorkerId::VoiceTranscription), 0);
    let qualified = fixture.bound_state(&local).await;
    spawn_transcription_worker_with_execution(
        &mut workers,
        local.bot(),
        qualified,
        local.execution(),
    )
    .unwrap();
    assert_eq!(workers.registered_count(WorkerId::VoiceTranscription), 1);
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        workers.shutdown_and_drain(),
    )
    .await
    .unwrap();
}

async fn enqueue_native(
    state: &AppState,
    repo: &TursoVoiceRepository,
    id: i32,
    duration: u32,
) -> i64 {
    let source = audio_message(id, duration);
    // Hydrate an existing media source through the actual archive row
    // projector. This is not a claim that the staged dispatcher supports
    // media ingestion; the real selector explicitly rejects that route.
    let db = state.native_archive_database().unwrap();
    let archive = TursoArchiveRepository::from_database(db.clone(), CHAT, 0, 0)
        .await
        .unwrap();
    archive
        .persist_incoming(&source, &state.config, Some(i64::from(id)))
        .await
        .unwrap();
    {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT has_audio,user_id FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(id)]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
            (1, USER_ID as i64)
        );
    }
    let VoiceEnqueueOutcome::Enqueued { job_id } =
        maybe_transcribe_voice_with_repo(&source, state, repo)
            .await
            .unwrap()
    else {
        panic!("native voice admission must enqueue");
    };
    assert_eq!(
        maybe_transcribe_voice_with_repo(&source, state, repo)
            .await
            .unwrap(),
        VoiceEnqueueOutcome::AlreadyPresent
    );
    job_id
}
async fn stored(state: &AppState, id: i64) -> JobState {
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rs=c.query("SELECT status,attempts,failure_count,progress_message_id,raw_transcript,cleaned_text,final_html,error_kind,lease_expires_at IS NOT NULL,asr_provider,asr_request_id,cleanup_provider FROM voice_transcription_jobs WHERE id=?1",turso::params![id]).await.unwrap();
    let r = rs.next().await.unwrap().unwrap();
    JobState {
        status: r.get(0).unwrap(),
        attempts: i32::try_from(r.get::<i64>(1).unwrap()).unwrap(),
        failure_count: i32::try_from(r.get::<i64>(2).unwrap()).unwrap(),
        progress_message_id: r
            .get::<Option<i64>>(3)
            .unwrap()
            .map(|v| i32::try_from(v).unwrap()),
        raw_transcript: r.get(4).unwrap(),
        cleaned_text: r.get(5).unwrap(),
        final_html: r.get(6).unwrap(),
        error_kind: r.get(7).unwrap(),
        lease: r.get::<i64>(8).unwrap() != 0,
        asr_provider: r.get(9).unwrap(),
        asr_request_id: r.get(10).unwrap(),
        cleanup_provider: r.get(11).unwrap(),
    }
}
async fn confirmed_edit(state: &AppState, progress: i32, source: i32, text: &str) {
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rs=c.query("SELECT user_id,text,reply_to_message_id,created_at,edited_at,edit_count, (SELECT count(*) FROM telegram_message_edits e WHERE e.chat_id=m.chat_id AND e.message_id=m.message_id), (SELECT count(*) FROM telegram_message_url_evidence_runs e WHERE e.chat_id=m.chat_id AND e.message_id=m.message_id) FROM telegram_messages m WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(progress)]).await.unwrap();
    let row = rs.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), BOT_ID as i64);
    assert_eq!(row.get::<String>(1).unwrap(), text);
    assert_eq!(row.get::<i64>(2).unwrap(), i64::from(source));
    assert_ne!(row.get::<String>(3).unwrap(), row.get::<String>(4).unwrap());
    // First-seen Telegram edit, not a fictional earlier archived preview.
    assert_eq!(
        (
            row.get::<i64>(5).unwrap(),
            row.get::<i64>(6).unwrap(),
            row.get::<i64>(7).unwrap()
        ),
        (0, 0, 0)
    );
}
async fn unarchived(state: &AppState, progress: i32) {
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rows = c
        .query(
            "SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            turso::params![CHAT, i64::from(progress)],
        )
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().is_none());
}
#[test]
fn native_actual_voice_loopback_runtime() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run())
        })
        .unwrap()
        .join()
        .unwrap();
}
async fn run() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("voice.db")).await;
    let state = fixture.state(&local).await;
    let repo = fixture.queue(&state).await;
    let bot = local.bot();
    let exec = local.execution();
    let id = enqueue_native(&state, &repo, 201, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let sent = stored(&state, id).await;
    assert_eq!(
        (
            sent.status.as_str(),
            sent.failure_count,
            sent.attempts,
            sent.lease
        ),
        ("sent", 0, 1, false)
    );
    assert_eq!(sent.raw_transcript.as_deref(), Some(SPEECH));
    assert_eq!(sent.cleaned_text.as_deref(), Some(SPEECH));
    assert_eq!(sent.final_html.as_deref(), Some(SPEECH));
    assert_eq!(sent.asr_request_id.as_deref(), Some("fixture-asr-response"));
    confirmed_edit(&state, sent.progress_message_id.unwrap(), 201, SPEECH).await;
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));

    let id = enqueue_native(&state, &repo, 202, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Unknown,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let uncertain = stored(&state, id).await;
    assert_eq!(
        (uncertain.status.as_str(), uncertain.error_kind.as_deref()),
        ("delivery_unknown", Some("delivery_unknown"))
    );
    unarchived(&state, uncertain.progress_message_id.unwrap()).await;

    let id = enqueue_native(&state, &repo, 203, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Silence),
        EditCase::UnverifiedBot,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let gap = stored(&state, id).await;
    assert_eq!(
        (
            gap.status.as_str(),
            gap.attempts,
            gap.failure_count,
            gap.lease
        ),
        ("transcribing", 1, 0, true)
    );
    let progress = gap.progress_message_id.unwrap();
    unarchived(&state, progress).await;
    fixture.advance(601);
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Silence),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let retry = stored(&state, id).await;
    assert_eq!(
        (
            retry.status.as_str(),
            retry.attempts,
            retry.failure_count,
            retry.progress_message_id
        ),
        ("skipped", 2, 0, Some(progress))
    );
    confirmed_edit(&state, progress, 203, NO_SPEECH_MESSAGE).await;
    assert_eq!(local.counts(), (3, 4, 4, 4, 2));

    for (source, case) in [
        (204, PreviewCase::UnknownAfterAcceptance),
        (205, PreviewCase::AcceptedWithoutId),
    ] {
        let id = enqueue_native(&state, &repo, source, 1).await;
        local.wire.lock().unwrap().preview.push_back(case);
        assert!(
            process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
                .await
                .unwrap()
        );
        let uncertain = stored(&state, id).await;
        assert_eq!(
            (
                uncertain.status.as_str(),
                uncertain.progress_message_id,
                uncertain.error_kind.as_deref(),
                uncertain.failure_count
            ),
            (
                "delivery_unknown",
                None,
                Some("preview_delivery_unknown"),
                0
            )
        );
    }
    assert_eq!(local.counts(), (5, 4, 4, 4, 2));

    let id = enqueue_native(&state, &repo, 206, 1).await;
    local
        .wire
        .lock()
        .unwrap()
        .preview
        .push_back(PreviewCase::RateLimited);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let rejected = stored(&state, id).await;
    assert_eq!(
        (
            rejected.status.as_str(),
            rejected.failure_count,
            rejected.error_kind.as_deref()
        ),
        ("retry_wait", 1, Some("preview_rejected"))
    );
    fixture.advance(899);
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    fixture.advance(1);
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &repo, &exec)
            .await
            .unwrap()
    );
    let sent = stored(&state, id).await;
    assert_eq!(
        (sent.status.as_str(), sent.attempts, sent.failure_count),
        ("sent", 2, 1)
    );
    confirmed_edit(&state, sent.progress_message_id.unwrap(), 206, SPEECH).await;
    assert_eq!(local.counts(), (7, 5, 5, 5, 3));

    // Cancellation after begin but before any acknowledgment: cross-process
    // recovery never turns this persisted uncertain marker into a new send.
    let id = enqueue_native(&state, &repo, 207, 1).await;
    let owner = claim_voice_job(&repo, id).await.unwrap().unwrap();
    assert!(repo.begin_voice_preview(&owner).await.unwrap());
    local.wire.lock().unwrap().preview_fence = None;
    drop(repo);
    drop(state);
    fixture.advance(601);
    let restarted = fixture.state(&local).await;
    let repo = fixture.queue(&restarted).await;
    assert!(
        !process_next_voice_job_with_execution(&bot, &restarted, &repo, &exec)
            .await
            .unwrap()
    );
    let recovered = stored(&restarted, id).await;
    assert_eq!(
        (
            recovered.status.as_str(),
            recovered.error_kind.as_deref(),
            recovered.failure_count,
            recovered.progress_message_id
        ),
        (
            "delivery_unknown",
            Some("preview_delivery_unknown"),
            0,
            None
        )
    );
    assert_eq!(local.counts(), (7, 5, 5, 5, 3));
    let wire = local.wire.lock().unwrap();
    for source in 201..=206 {
        assert_eq!(wire.replies.values().filter(|v| **v == source).count(), 1);
    }
    assert!(
        wire.preview.is_empty()
            && wire.asr.is_empty()
            && wire.edit.is_empty()
            && wire.file.is_empty()
    );
}

async fn dispatch_voice(
    router: &crate::telegram::router::Handler,
    local: &Local,
    state: &AppState,
    update: Value,
) -> teloxide::prelude::ResponseResult<()> {
    use std::ops::ControlFlow;
    use teloxide::dptree;
    let bot = local.bot();
    // Decode the update through the actual Bot API client / local HTTP,
    // then send it through the unmodified production dptree graph.
    local.wire.lock().unwrap().updates.push_back(vec![update]);
    let update = bot.get_updates().await.unwrap().into_iter().next().unwrap();
    let me = bot.get_me().await.unwrap();
    let (queue, _receiver) =
        crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
    match router
        .dispatch(dptree::deps![update, bot, me, state.clone(), queue])
        .await
    {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(_) => panic!("actual voice dispatcher failed to match"),
    }
}

async fn inbox_and_source(state: &AppState, update: i64, source: i32) -> (String, i64, i64, i64) {
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rs=c.query("SELECT status,attempts,(SELECT count(*) FROM telegram_messages WHERE chat_id=?2 AND message_id=?3),(SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=?2 AND message_id=?3) FROM telegram_update_inbox WHERE bot_id=?4 AND update_id=?1",turso::params![update,CHAT,i64::from(source),BOT_ID as i64]).await.unwrap();
    let r = rs.next().await.unwrap().unwrap();
    (
        r.get(0).unwrap(),
        r.get(1).unwrap(),
        r.get(2).unwrap(),
        r.get(3).unwrap(),
    )
}
async fn job_id(state: &AppState, source: i32) -> i64 {
    scoped_job_id(state, CHAT, source).await
}
async fn scoped_job_id(state: &AppState, chat_id: i64, source: i32) -> i64 {
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rs = c
        .query(
            "SELECT id FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=?2",
            turso::params![chat_id, i64::from(source)],
        )
        .await
        .unwrap();
    let id = rs.next().await.unwrap().unwrap().get(0).unwrap();
    assert!(rs.next().await.unwrap().is_none());
    id
}

#[test]
fn native_actual_voice_dispatcher_inbox_worker_runtime() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(dispatch_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
async fn dispatch_run() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("dispatcher.db")).await;
    let state = fixture.bound_state(&local).await;
    let router = crate::app::production_update_router();
    let before = json!({"update_id":1001,"message":audio_wire(301,1)});
    // The actual repository rejects an unexpected local trigger under its
    // transaction guard. Archive may already be durable, but this must not
    // acknowledge the inbox until the voice queue also commits.
    {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        c.execute("CREATE TRIGGER fixture_enqueue_guard BEFORE INSERT ON voice_transcription_jobs BEGIN SELECT RAISE(ABORT,'fixture queue failure'); END",()).await.unwrap();
    }
    assert!(
        dispatch_voice(&router, &local, &state, before.clone())
            .await
            .is_err()
    );
    assert_eq!(
        inbox_and_source(&state, 1001, 301).await,
        ("pending".into(), 1, 1, 0)
    );
    {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        c.execute("DROP TRIGGER fixture_enqueue_guard", ())
            .await
            .unwrap();
    }
    // Real reopen; pending update is resumed through the production router,
    // not by injecting a row or calling the queue directly.
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    let state = fixture.bound_state(&local).await;
    assert!(
        dispatch_voice(&router, &local, &state, before.clone())
            .await
            .is_ok()
    );
    assert_eq!(
        inbox_and_source(&state, 1001, 301).await,
        ("done".into(), 2, 1, 1)
    );
    let before_id = job_id(&state, 301).await;
    assert!(
        dispatch_voice(&router, &local, &state, before)
            .await
            .is_ok()
    );
    assert!(
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":1002,"message":audio_wire(301,1)})
        )
        .await
        .is_ok()
    );
    assert_eq!(
        inbox_and_source(&state, 1002, 301).await,
        ("done".into(), 0, 1, 1)
    );
    assert_eq!(job_id(&state, 301).await, before_id);

    // Refuse mismatched bound inbox or unsupported provider, before
    // running any worker or issuing Telegram requests.
    let mut mismatch = state.clone();
    mismatch.inbox = InboxStore::Postgres(
        mismatch
            .fixture_postgres_origin()
            .expect("closed fixture PostgreSQL origin")
            .clone(),
    );
    assert!(
        process_next_selected_voice_job_with_execution(&local.bot(), &mismatch, &local.execution())
            .await
            .is_err()
    );
    let mut unsupported = state.clone();
    Arc::make_mut(&mut unsupported.config).voice.asr_provider = "gemini".into();
    assert!(
        process_next_selected_voice_job_with_execution(
            &local.bot(),
            &unsupported,
            &local.execution()
        )
        .await
        .is_err()
    );
    drop(mismatch);
    drop(unsupported);
    assert_eq!(local.counts(), (0, 0, 0, 0, 0));
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    let done = stored(&state, before_id).await;
    assert_eq!(
        (
            done.status.as_str(),
            done.attempts,
            done.final_html.as_deref()
        ),
        ("sent", 1, Some(SPEECH))
    );
    confirmed_edit(&state, done.progress_message_id.unwrap(), 301, SPEECH).await;
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));
    let source = json!({"update_id":1003,"message":audio_wire(302,1)});
    assert!(
        dispatch_voice(&router, &local, &state, source.clone())
            .await
            .is_ok()
    );
    local
        .wire
        .lock()
        .unwrap()
        .preview
        .push_back(PreviewCase::UnknownAfterAcceptance);
    assert!(
        process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    let id = job_id(&state, 302).await;
    assert_eq!(
        stored(&state, id).await.error_kind.as_deref(),
        Some("preview_delivery_unknown")
    );
    // Replayed update and lease expiry cannot cause another initial send.
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    fixture.advance(601);
    let restarted = fixture.bound_state(&local).await;
    assert!(
        dispatch_voice(&router, &local, &restarted, source)
            .await
            .is_ok()
    );
    assert!(
        !process_next_selected_voice_job_with_execution(
            &local.bot(),
            &restarted,
            &local.execution()
        )
        .await
        .unwrap()
    );
    assert_eq!(local.counts(), (2, 1, 1, 1, 1));
    assert_eq!(stored(&restarted, id).await.status, "delivery_unknown");
    assert_eq!(
        local
            .wire
            .lock()
            .unwrap()
            .replies
            .values()
            .filter(|v| **v == 302)
            .count(),
        1
    );
    // A provider can produce more text than Telegram's plain message can
    // represent. No rich/document request is allowed in this stage;
    // terminal failure still requires the actual archived progress edit.
    assert!(
        dispatch_voice(
            &router,
            &local,
            &restarted,
            json!({"update_id":1004,"message":audio_wire(303,1)})
        )
        .await
        .is_ok()
    );
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::LongSpeech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_selected_voice_job_with_execution(
            &local.bot(),
            &restarted,
            &local.execution()
        )
        .await
        .unwrap()
    );
    let long = stored(&restarted, job_id(&restarted, 303).await).await;
    assert_eq!(
        (
            long.status.as_str(),
            long.error_kind.as_deref(),
            long.final_html.as_deref()
        ),
        ("failed", Some("unsupported_native_voice_projection"), None)
    );
    confirmed_edit(
        &restarted,
        long.progress_message_id.unwrap(),
        303,
        "Этот формат расшифровки пока недоступен.",
    )
    .await;
    let (send, edit, file, asr, _) = local.counts();
    assert_eq!((send, edit, file, asr), (3, 2, 2, 2));
}

#[cfg(feature = "ask")]
#[test]
fn native_manual_voice_actual_dispatcher_and_delivery_fence() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(manual_dispatch_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
#[cfg(feature = "ask")]
async fn manual_dispatch_run() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("manual-dispatch.db")).await;
    let state = fixture.bound_state_mode(&local, false).await;
    let router = crate::app::production_update_router();
    let source = audio_wire(401, 1);
    let incoming = json!({"update_id":2001,"message":source.clone()});
    dispatch_voice(&router, &local, &state, incoming)
        .await
        .unwrap();
    assert_eq!(
        inbox_and_source(&state, 2001, 401).await,
        ("done".into(), 0, 1, 0)
    );
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    let command = |id: i32, reply: Value| json!({"message_id":id,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"text":"/transcribe","entities":[{"type":"bot_command","offset":0,"length":11}],"reply_to_message":reply});
    let valid = json!({"update_id":2002,"message":command(402,source.clone())});
    {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        c.execute("CREATE TRIGGER fixture_manual_guard BEFORE INSERT ON voice_transcription_jobs BEGIN SELECT RAISE(ABORT,'fixture queue failure'); END",()).await.unwrap();
    }
    assert!(
        dispatch_voice(&router, &local, &state, valid.clone())
            .await
            .is_err()
    );
    assert_eq!(
        inbox_and_source(&state, 2002, 401).await,
        ("pending".into(), 1, 1, 0)
    );
    {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        c.execute("DROP TRIGGER fixture_manual_guard", ())
            .await
            .unwrap();
    }
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    let state = fixture.bound_state_mode(&local, false).await;
    dispatch_voice(&router, &local, &state, valid.clone())
        .await
        .unwrap();
    assert_eq!(
        inbox_and_source(&state, 2002, 401).await,
        ("done".into(), 2, 1, 1)
    );
    let id = job_id(&state, 401).await;
    dispatch_voice(&router, &local, &state, valid)
        .await
        .unwrap();
    dispatch_voice(
        &router,
        &local,
        &state,
        json!({"update_id":2003,"message":command(403,source.clone())}),
    )
    .await
    .unwrap();
    assert_eq!(job_id(&state, 401).await, id);
    let mut stale = source;
    stale["audio"]["file_unique_id"] = json!("different-unqualified");
    assert!(
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":2004,"message":command(404,stale)})
        )
        .await
        .is_err()
    );
    assert_eq!(
        inbox_and_source(&state, 2004, 401).await,
        ("pending".into(), 1, 1, 1)
    );
    assert_eq!(local.counts(), (0, 0, 0, 0, 0));
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    let done = stored(&state, id).await;
    assert_eq!(
        (
            done.status.as_str(),
            done.attempts,
            done.final_html.as_deref()
        ),
        ("sent", 1, Some(SPEECH))
    );
    confirmed_edit(&state, done.progress_message_id.unwrap(), 401, SPEECH).await;
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
}

#[cfg(feature = "ask")]
#[test]
fn native_manual_gemini_actual_speechkit_dispatcher_and_delivery_fence() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(manual_gemini_dispatch_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
#[cfg(feature = "ask")]
async fn manual_gemini_dispatch_run() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("manual-gemini.db")).await;
    let state = fixture.bound_state_provider(&local, false, "gemini").await;
    let router = crate::app::production_update_router();
    let audio = audio_wire(501, 1);
    dispatch_voice(
        &router,
        &local,
        &state,
        json!({"update_id":3001,"message":audio.clone()}),
    )
    .await
    .unwrap();
    assert_eq!(
        inbox_and_source(&state, 3001, 501).await,
        ("done".into(), 0, 1, 0)
    );
    let command = |id: i32, reply: Value| json!({"message_id":id,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"text":"/transcribe","entities":[{"type":"bot_command","offset":0,"length":11}],"reply_to_message":reply});
    let valid = json!({"update_id":3002,"message":command(502,audio.clone())});
    dispatch_voice(&router, &local, &state, valid.clone())
        .await
        .unwrap();
    dispatch_voice(&router, &local, &state, valid)
        .await
        .unwrap();
    let id = job_id(&state, 501).await;
    // Arbitrary MIME fallback on an audio object remains unqualified;
    // typed video notes are covered independently by actual local MP4.
    let mut unsupported = audio_wire(503, 1);
    unsupported["audio"]["mime_type"] = json!("application/octet-stream");
    dispatch_voice(
        &router,
        &local,
        &state,
        json!({"update_id":3003,"message":unsupported.clone()}),
    )
    .await
    .unwrap();
    assert!(
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":3004,"message":command(504,unsupported)})
        )
        .await
        .is_err()
    );
    assert_eq!(
        inbox_and_source(&state, 3004, 503).await,
        ("pending".into(), 1, 1, 0)
    );
    assert_eq!(local.counts(), (0, 0, 0, 0, 0));
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    let done = stored(&state, id).await;
    assert_eq!(
        (
            done.status.as_str(),
            done.asr_provider.as_deref(),
            done.asr_request_id.as_deref(),
            done.final_html.as_deref()
        ),
        ("sent", Some("gemini"), None, Some(SPEECH))
    );
    confirmed_edit(&state, done.progress_message_id.unwrap(), 501, SPEECH).await;
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));
    {
        let wire = local.wire.lock().unwrap();
        assert_eq!(wire.gemini_calls, 1);
        assert!(wire.asr_calls.is_empty());
    }
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
}

#[cfg(feature = "ask")]
#[test]
fn native_manual_gemini_full_transcript_document_fence() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(native_document_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
#[cfg(feature = "ask")]
async fn native_document_run() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare_mode(&dir.path().join("manual-gemini-v3.db"), true).await;
    let state = fixture.bound_state_provider(&local, false, "gemini").await;
    let router = crate::app::production_update_router();
    for (i, case, expected) in [
        (0, DocumentCase::Confirmed, "confirmed"),
        (1, DocumentCase::Rejected, "rejected"),
        (2, DocumentCase::UnknownAfterAcceptance, "unknown"),
    ] {
        let source_id = 601 + i * 2;
        let source = audio_wire(source_id, 1);
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":4001+i*2,"message":source.clone()}),
        )
        .await
        .unwrap();
        let command = json!({"message_id":source_id+1,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"text":"/transcribe","entities":[{"type":"bot_command","offset":0,"length":11}],"reply_to_message":source});
        let update = json!({"update_id":4002+i*2,"message":command});
        dispatch_voice(&router, &local, &state, update.clone())
            .await
            .unwrap();
        dispatch_voice(&router, &local, &state, update)
            .await
            .unwrap();
        local.script(
            Some(FileCase::Audio),
            Some(AsrCase::LongSpeech),
            EditCase::Confirmed,
        );
        {
            let mut w = local.wire.lock().unwrap();
            w.document_cases.push_back(case);
            if expected != "confirmed" {
                w.edit.push_back(EditCase::Confirmed);
            }
        }
        assert!(
            process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT status,full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(source_id)]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(1).unwrap(), expected);
        assert_eq!(
            row.get::<String>(0).unwrap(),
            if expected == "confirmed" {
                "sent"
            } else {
                "delivery_unknown"
            }
        );
        let doc = row.get::<Option<i64>>(2).unwrap();
        let file = row.get::<Option<String>>(3).unwrap();
        drop(rows);
        if expected == "confirmed" {
            let doc = doc.unwrap();
            assert!(doc > 0);
            assert_eq!(
                file.as_deref(),
                Some(format!("fixture-document-{doc}").as_str())
            );
            let mut rows=c.query("SELECT has_document,reply_to_message_id,user_id,raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,doc]).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(
                (
                    row.get::<i64>(0).unwrap(),
                    row.get::<i64>(1).unwrap(),
                    row.get::<i64>(2).unwrap()
                ),
                (1, i64::from(source_id), BOT_ID as i64)
            );
            let raw: Value = serde_json::from_str(&row.get::<String>(3).unwrap()).unwrap();
            assert_eq!(raw["document"]["file_id"], file.unwrap());
        } else {
            assert_eq!((doc, file), (None, None));
        }
        assert!(
            !process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
    }
    let counts = {
        let w = local.wire.lock().unwrap();
        (
            w.rich_rejections,
            w.fallback_calls,
            w.document_calls.len(),
            w.gemini_calls,
            w.asr_calls.len(),
        )
    };
    assert_eq!(counts, (3, 3, 3, 3, 0));
    // Explicit simulated process exit after the durable attempt (before a
    // response), with no Telegram request. This is a conservative lease
    // recovery witness, not a fictional successful upload.
    let source = audio_wire(609, 1);
    dispatch_voice(
        &router,
        &local,
        &state,
        json!({"update_id":4010,"message":source.clone()}),
    )
    .await
    .unwrap();
    let command = json!({"message_id":610,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"text":"/transcribe","entities":[{"type":"bot_command","offset":0,"length":11}],"reply_to_message":source});
    dispatch_voice(
        &router,
        &local,
        &state,
        json!({"update_id":4011,"message":command}),
    )
    .await
    .unwrap();
    let repo = state.staged_voice_repo().unwrap().unwrap();
    let crash_job = repo
        .claim_voice_job(job_id(&state, 609).await)
        .await
        .unwrap()
        .unwrap();
    assert!(repo.begin_voice_preview(&crash_job).await.unwrap());
    assert!(
        repo.save_progress_message(&crash_job, 1900000609)
            .await
            .unwrap()
    );
    assert!(
        repo.mark_voice_job_phase(&crash_job, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert!(repo.begin_voice_file(&crash_job).await.unwrap());
    assert!(!repo.begin_voice_file(&crash_job).await.unwrap());
    // Reopen after all three outcomes; none is retryable or allocates a new
    // document. The independently persisted terminal certainty survives.
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    fixture.advance(3600);
    let reopened = fixture.bound_state_provider(&local, false, "gemini").await;
    assert!(
        !process_next_selected_voice_job_with_execution(
            &local.bot(),
            &reopened,
            &local.execution()
        )
        .await
        .unwrap()
    );
    assert_eq!(local.wire.lock().unwrap().document_calls.len(), 3);
    let repo = reopened.staged_voice_repo().unwrap().unwrap();
    assert!(
        !repo
            .resolve_voice_file(
                &crash_job,
                crate::features::voice::repo::VoiceFileOutcome::Confirmed {
                    message_id: 123,
                    file_id: "fixture-late"
                }
            )
            .await
            .unwrap()
    );
    let db = reopened.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    let mut rows=c.query("SELECT status,full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=609",(CHAT,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<Option<i64>>(2).unwrap(),
            row.get::<Option<String>>(3).unwrap()
        ),
        ("delivery_unknown".into(), "unknown".into(), None, None)
    );
}

/// Deliberately slow archive write after an actual valid document response.
/// The existing scope budget, not a mock malformed response or synthetic
/// journal status, must stop finalization and preserve terminal uncertainty.
/// Test-only delay; production deadline and runtime selector unchanged.
#[cfg(feature = "ask")]
#[test]
fn native_confirmed_document_archive_budget_exhaustion_never_replays() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(native_document_budget_exhaustion_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
#[cfg(feature = "ask")]
async fn native_document_budget_exhaustion_run() {
    use crate::telegram::archive::probe::{self, Event, Transition, WriteOutcome};
    use crate::telegram::delivery::DeliveryCertainty;
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare_mode(&dir.path().join("document-budget.db"), true).await;
    let state = fixture.bound_state_provider(&local, false, "gemini").await;
    let router = crate::app::production_update_router();
    let source = audio_wire(611, 1);
    let incoming = json!({"update_id":4021,"message":source.clone()});
    let command = json!({"update_id":4022,"message":video_command_wire(612,source)});
    dispatch_voice(&router, &local, &state, incoming)
        .await
        .unwrap();
    dispatch_voice(&router, &local, &state, command.clone())
        .await
        .unwrap();
    dispatch_voice(&router, &local, &state, command.clone())
        .await
        .unwrap();
    let id = job_id(&state, 611).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::LongSpeech),
        EditCase::Confirmed,
    );
    local
        .wire
        .lock()
        .unwrap()
        .document_cases
        .push_back(DocumentCase::Confirmed);
    let bot = local.bot();
    let execution = local.execution();
    let (processed, trace) = probe::collect(
        true,
        process_next_selected_voice_job_with_execution(&bot, &state, &execution),
    )
    .await;
    assert!(processed.unwrap());
    eprintln!("synthetic confirmed document archive timeout typed trace: {trace:?}");
    assert!(!trace.truncated);
    assert!(trace.events.contains(&Event::InjectDocumentDelay));
    assert!(
        trace
            .events
            .contains(&Event::DocumentEffect(DeliveryCertainty::Confirmed))
    );
    assert!(trace.events.iter().any(|e| matches!(
        e,
        Event::ArchiveWrite {
            document: true,
            outcome: WriteOutcome::Timeout,
            remaining_ms: 0,
            ..
        }
    )));
    assert!(trace.events.contains(&Event::DocumentAck {
        valid: true,
        archived: false
    }));
    assert!(trace.events.contains(&Event::DocumentResolve {
        certainty: DeliveryCertainty::Unknown,
        transition: Transition::Applied
    }));
    assert!(
        !trace
            .events
            .iter()
            .any(|e| matches!(e, Event::FinalSave(_)))
    );
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));
    let counts = {
        let w = local.wire.lock().unwrap();
        (
            w.rich_rejections,
            w.fallback_calls,
            w.document_calls.len(),
            w.gemini_calls,
            w.asr_calls.len(),
        )
    };
    assert_eq!(counts, (1, 1, 1, 1, 0));
    async fn assert_terminal(state: &AppState, id: i64) {
        let done = stored(state, id).await;
        assert_eq!(done.status, "delivery_unknown");
        assert_eq!(done.error_kind.as_deref(), Some("delivery_unknown"));
        assert_eq!(done.attempts, 1);
        assert!(!done.lease);
        assert!(done.raw_transcript.is_some());
        assert!(done.progress_message_id.is_some());
        assert!(done.cleaned_text.is_none() && done.final_html.is_none());
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE id=?1",(id,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<String>(0).unwrap(),
                row.get::<Option<i64>>(1).unwrap(),
                row.get::<Option<String>>(2).unwrap()
            ),
            ("unknown".into(), None, None)
        );
        drop(rows);
        let mut rows=c.query("SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id IN (1800000001,1820000001)",(CHAT,)).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2,
            "confirmed preview and fallback already archived"
        );
        drop(rows);
        let mut rows = c
            .query(
                "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=1810000001",
                (CHAT,),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0,
            "timed-out document write cannot claim receipt"
        );
    }
    assert_terminal(&state, id).await;
    dispatch_voice(&router, &local, &state, command.clone())
        .await
        .unwrap();
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    fixture.advance(3600);
    let reopened = fixture.bound_state_provider(&local, false, "gemini").await;
    dispatch_voice(&router, &local, &reopened, command)
        .await
        .unwrap();
    assert!(
        !process_next_selected_voice_job_with_execution(
            &local.bot(),
            &reopened,
            &local.execution()
        )
        .await
        .unwrap()
    );
    assert_terminal(&reopened, id).await;
    let w = local.wire.lock().unwrap();
    assert_eq!(
        (
            w.rich_rejections,
            w.fallback_calls,
            w.document_calls.len(),
            w.gemini_calls,
            w.asr_calls.len()
        ),
        counts
    );
    assert_eq!((w.send_calls.len(), w.edit_calls.len()), (1, 1));
}

#[cfg(feature = "ask")]
#[test]
fn native_manual_gemini_video_actual_groq_fallback() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(native_video_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
#[cfg(feature = "ask")]
async fn native_video_run() {
    let _lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture =
        NativeFixture::prepare_mode(&dir.path().join("manual-gemini-video.db"), true).await;
    let state = fixture.bound_state_provider(&local, false, "gemini").await;
    let router = crate::app::production_update_router();
    // One exact typed source, duplicate real command/update, then existing
    // worker. All provider requests are loopback actual wire; comparison
    // remains disabled, video must use the existing configured Groq model.
    for (i, (asr, edit, doc, status)) in video_scenarios().into_iter().enumerate() {
        let source_id = 801 + i as i32 * 2;
        let update_id = 5001 + i as i64 * 2;
        let source = video_wire(source_id);
        local.wire.lock().unwrap().video_sources.insert(source_id);
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":update_id,"message":source.clone()}),
        )
        .await
        .unwrap();
        assert_eq!(
            inbox_and_source(&state, update_id, source_id).await,
            ("done".into(), 0, 1, 0)
        );
        let cmd = json!({"update_id":update_id+1,"message":video_command_wire(source_id+1,source.clone())});
        dispatch_voice(&router, &local, &state, cmd.clone())
            .await
            .unwrap();
        dispatch_voice(&router, &local, &state, cmd).await.unwrap();
        assert_eq!(
            inbox_and_source(&state, update_id + 1, source_id).await,
            ("done".into(), 0, 1, 1)
        );
        let id = job_id(&state, source_id).await;
        local.script_video(asr, edit, doc);
        assert!(
            process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
        let first = stored(&state, id).await;
        if matches!(edit, EditCase::RateLimited) {
            assert_eq!(first.status, "retry_wait");
            assert_eq!(first.failure_count, 1);
            let progress = first.progress_message_id.unwrap();
            unarchived(&state, progress).await;
            assert!(
                !process_next_selected_voice_job_with_execution(
                    &local.bot(),
                    &state,
                    &local.execution()
                )
                .await
                .unwrap()
            );
            fixture.advance(3600);
            local.script_video(AsrCase::Speech, EditCase::Confirmed, None);
            assert!(
                process_next_selected_voice_job_with_execution(
                    &local.bot(),
                    &state,
                    &local.execution()
                )
                .await
                .unwrap()
            );
            assert_eq!(stored(&state, id).await.progress_message_id, Some(progress));
        }
        let done = stored(&state, id).await;
        assert_eq!(done.status, status);
        assert_eq!(done.asr_provider.as_deref(), Some("groq"));
        let progress = done.progress_message_id.unwrap();
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT media_kind,mime_type,asr_model,full_text_delivery_state,full_text_message_id FROM voice_transcription_jobs WHERE id=?1",(id,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<String>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<String>(2).unwrap()
            ),
            (
                "video_note".into(),
                "video/mp4".into(),
                "fixture-video-fallback".into()
            )
        );
        let file_state = row.get::<Option<String>>(3).unwrap();
        let document = row.get::<Option<i64>>(4).unwrap();
        drop(rows);
        let mut rows = c
            .query(
                "SELECT raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
                turso::params![CHAT, i64::from(source_id)],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let raw: Value = serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap();
        assert_eq!(
            raw["video_note"]["file_id"],
            source["video_note"]["file_id"]
        );
        drop(rows);
        match doc {
            Some(DocumentCase::Confirmed) => {
                assert_eq!(file_state.as_deref(), Some("confirmed"));
                let document = document.unwrap();
                let mut rows=c.query("SELECT raw_json,reply_to_message_id FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,document]).await.unwrap();
                let row = rows.next().await.unwrap().unwrap();
                let raw: Value = serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap();
                assert_eq!(row.get::<i64>(1).unwrap(), i64::from(source_id));
                assert!(
                    raw["document"]["file_id"]
                        .as_str()
                        .unwrap()
                        .starts_with("fixture-document-")
                );
                assert_eq!(
                    raw["reply_to_message"]["video_note"]["file_id"],
                    source["video_note"]["file_id"]
                );
            }
            Some(DocumentCase::Rejected) => {
                assert_eq!(file_state.as_deref(), Some("rejected"));
                assert!(document.is_none());
                let mut rows=c.query("SELECT edit_count,(SELECT count(*) FROM telegram_message_edits e WHERE e.chat_id=m.chat_id AND e.message_id=m.message_id),reply_to_message_id FROM telegram_messages m WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(progress)]).await.unwrap();
                let row = rows.next().await.unwrap().unwrap();
                assert_eq!(
                    (
                        row.get::<i64>(0).unwrap(),
                        row.get::<i64>(1).unwrap(),
                        row.get::<i64>(2).unwrap()
                    ),
                    (1, 1, i64::from(source_id))
                );
            }
            Some(DocumentCase::UnknownAfterAcceptance) => unreachable!(),
            None if matches!(edit, EditCase::Unknown) => {
                unarchived(&state, progress).await;
                assert!(file_state.is_none());
            }
            None => {
                confirmed_edit(&state, progress, source_id, SPEECH).await;
                assert!(file_state.is_none());
            }
        }
        assert!(
            !process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
    }
    let counts = {
        let w = local.wire.lock().unwrap();
        (
            w.send_calls.len(),
            w.asr_calls.len(),
            w.gemini_calls,
            w.document_calls.len(),
        )
    };
    assert_eq!(counts, (5, 6, 0, 2));
    local.wire.lock().unwrap().preview_fence = None;
    drop(state);
    fixture.advance(3600);
    let reopened = fixture.bound_state_provider(&local, false, "gemini").await;
    assert!(
        !process_next_selected_voice_job_with_execution(
            &local.bot(),
            &reopened,
            &local.execution()
        )
        .await
        .unwrap()
    );
    let w = local.wire.lock().unwrap();
    assert_eq!(
        (
            w.send_calls.len(),
            w.asr_calls.len(),
            w.gemini_calls,
            w.document_calls.len()
        ),
        counts
    );
    for source in [801, 803, 805, 807, 809] {
        assert_eq!(w.replies.values().filter(|v| **v == source).count(), 1);
    }
}

/// The same actual local Telegram/ASR wire used by the independent voice
/// tests, now attached to the caller's audited single combined owner. No
/// imported job is rewritten or operator-owned pending work drained.
#[cfg(all(feature = "search-turso", feature = "ask"))]
pub(crate) async fn exercise_composed_voice(
    config: Config,
    reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
    chat_id: i64,
    bot_id: i64,
    activity_days: bool,
) -> AppState {
    let mode = if activity_days {
        crate::db::personal_words::ComposedPersonalMode::ActivityV2
    } else {
        crate::db::personal_words::ComposedPersonalMode::WordsV1
    };
    exercise_composed_voice_cases(config, reader, chat_id, bot_id, false, mode).await
}

/// Test-only post-ack rehearsal extends the existing real mock scenario with
/// one document accepted by Telegram but without a confirmed local receipt.
#[cfg(all(feature = "search-turso", feature = "ask"))]
pub(crate) async fn exercise_composed_voice_for_reverse(
    config: Config,
    reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
    chat_id: i64,
    bot_id: i64,
) -> AppState {
    exercise_composed_voice_cases(
        config,
        reader,
        chat_id,
        bot_id,
        true,
        crate::db::personal_words::ComposedPersonalMode::WordsV1,
    )
    .await
}

/// Existing strict loopback voice fixture bound to the caller's owner and
/// supervisor. No production endpoint or alternate storage.
#[cfg(all(feature = "search-turso", feature = "ask"))]
pub(crate) struct CursedVoiceFixture {
    local: Local,
    _key: FixtureKey,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}
#[cfg(all(feature = "search-turso", feature = "ask"))]
impl CursedVoiceFixture {
    pub(crate) async fn start(chat: i64, bot: i64) -> Self {
        let lock = FIXTURE_LOCK.lock().await;
        let key = FixtureKey::new();
        Self {
            local: Local::start_for(chat, u64::try_from(bot).unwrap()).await,
            _key: key,
            _lock: lock,
        }
    }
    pub(crate) fn configure(&self, config: &mut Config) {
        let mut local = self.local.config();
        config.voice = local.voice;
        let mut profiles = local.llm_profiles.take().unwrap();
        let memory = config.llm_profiles.take().expect("existing memory route");
        for (k, v) in memory.providers {
            assert!(profiles.providers.insert(k, v).is_none());
        }
        for (k, v) in memory.models {
            assert!(profiles.models.insert(k, v).is_none());
        }
        for (k, v) in memory.routes {
            assert!(profiles.routes.insert(k, v).is_none());
        }
        config.llm_profiles = Some(profiles);
        config.llm_proxy_url = local.llm_proxy_url;
        config.groq_api_key.clear();
        config.voice.asr_provider = "gemini".into();
        config.voice.asr_model = "fixture-gemini-asr".into();
        config.voice.auto_transcribe = false;
        config.voice.send_full_file = true;
        config.community.voice.enabled = true;
        config.community.chats.get_mut("main").unwrap().voice = true;
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    }
    pub(crate) fn assert_idle_mock_clean(&self) {
        self.local.request_probe.assert_clean();
        assert_eq!(
            self.local.request_probe.requests(),
            0,
            "historical voice wire was not idle"
        );
    }
    pub(crate) fn register(
        &self,
        supervisor: &mut crate::features::jobs::worker::WorkerSupervisor,
        state: &AppState,
        clock: Arc<AtomicI64>,
    ) -> anyhow::Result<()> {
        use crate::features::jobs::worker::WorkerId;
        anyhow::ensure!(
            state.staged_voice_repo()?.is_some()
                && state.config.voice.enabled
                && !state.config.voice.auto_transcribe
                && supervisor.registered_count(WorkerId::VoiceTranscription) == 0,
            "selected local voice worker binding mismatch"
        );
        self.local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Native {
            db: state.native_archive_database().unwrap(),
            clock,
        });
        spawn_transcription_worker_with_execution(
            supervisor,
            self.local.bot(),
            state.clone(),
            self.local.execution(),
        )?;
        anyhow::ensure!(
            supervisor.registered_count(WorkerId::VoiceTranscription) == 1,
            "selected local voice worker was not registered exactly once"
        );
        Ok(())
    }
    pub(crate) async fn exercise(
        &self,
        state: &AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        chat: i64,
        bot_id: i64,
    ) {
        use std::ops::ControlFlow;
        let router = crate::app::production_update_router();
        for (index, video, expected_provider) in [(0, false, "gemini"), (1, true, "groq")] {
            let source_id = 998901 + 2 * index;
            let update_id = i64::from(source_id);
            let mut source = if video {
                video_wire(source_id)
            } else {
                audio_wire(source_id, 1)
            };
            source["chat"]["id"] = json!(chat);
            if video {
                self.local
                    .wire
                    .lock()
                    .unwrap()
                    .video_sources
                    .insert(source_id);
                self.local.script_video(
                    AsrCase::LongSpeech,
                    EditCase::Confirmed,
                    Some(DocumentCase::Confirmed),
                );
            } else {
                self.local.script(
                    Some(FileCase::Audio),
                    Some(AsrCase::Speech),
                    EditCase::Confirmed,
                );
            }
            let mut cmd = video_command_wire(source_id + 1, source.clone());
            cmd["chat"]["id"] = json!(chat);
            let cmd = json!({"update_id":update_id+1,"message":cmd});
            for payload in [
                json!({"update_id":update_id,"message":source}),
                cmd.clone(),
                cmd,
            ] {
                let bot = self.local.bot();
                self.local
                    .wire
                    .lock()
                    .unwrap()
                    .updates
                    .push_back(vec![payload]);
                let update = bot.get_updates().await.unwrap().into_iter().next().unwrap();
                let me = bot.get_me().await.unwrap();
                match router
                    .dispatch(teloxide::dptree::deps![
                        state.clone(),
                        update,
                        bot,
                        me,
                        queue.clone()
                    ])
                    .await
                {
                    ControlFlow::Break(v) => v.unwrap(),
                    ControlFlow::Continue(_) => panic!("missing grouped voice route"),
                }
            }
            let id = scoped_job_id(state, chat, source_id).await;
            let done = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                loop {
                    let row = stored(state, id).await;
                    if row.status == "sent" {
                        break row;
                    }
                    assert!(
                        !matches!(row.status.as_str(), "failed" | "delivery_unknown" | "dead"),
                        "unexpected grouped voice state {}",
                        row.status
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(done.asr_provider.as_deref(), Some(expected_provider));
            assert_eq!(done.attempts, 1);
            assert!(!done.lease);
            if video {
                let db = state.native_archive_database().unwrap();
                let c = db.connect().unwrap();
                let mut rows=c.query("SELECT j.full_text_delivery_state,j.full_text_message_id,j.full_text_file_id,m.has_document,m.reply_to_message_id,m.user_id FROM voice_transcription_jobs j JOIN telegram_messages m ON m.chat_id=j.chat_id AND m.message_id=j.full_text_message_id WHERE j.id=?1",(id,)).await.unwrap();
                let row = rows.next().await.unwrap().unwrap();
                assert_eq!(row.get::<String>(0).unwrap(), "confirmed");
                assert!(
                    row.get::<i64>(1).unwrap() > 0 && !row.get::<String>(2).unwrap().is_empty()
                );
                assert_eq!(
                    (
                        row.get::<i64>(3).unwrap(),
                        row.get::<i64>(4).unwrap(),
                        row.get::<i64>(5).unwrap()
                    ),
                    (1, i64::from(source_id), bot_id)
                );
                assert!(rows.next().await.unwrap().is_none());
            }
        }
        let w = self.local.wire.lock().unwrap();
        assert_eq!(
            (
                w.send_calls.len(),
                w.gemini_calls,
                w.asr_calls.len(),
                w.document_calls.len()
            ),
            (2, 1, 1, 1)
        );
    }
    pub(crate) fn detach_owner(&self) {
        self.local.wire.lock().unwrap().preview_fence = None;
    }
}

#[cfg(all(feature = "search-turso", feature = "ask"))]
pub(crate) async fn exercise_cursed_local_voice(
    config: Config,
    reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
    chat_id: i64,
    bot_id: i64,
) -> AppState {
    exercise_composed_voice_cases(
        config,
        reader,
        chat_id,
        bot_id,
        false,
        crate::db::personal_words::ComposedPersonalMode::CursedLocalV1,
    )
    .await
}

#[cfg(all(feature = "search-turso", feature = "ask"))]
async fn exercise_composed_voice_cases(
    mut config: Config,
    reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
    chat_id: i64,
    bot_id: i64,
    include_unknown: bool,
    mode: crate::db::personal_words::ComposedPersonalMode,
) -> AppState {
    use crate::db::personal_words::ComposedPersonalMode;
    let activity_days = mode.activity_days();
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start_for(chat_id, u64::try_from(bot_id).unwrap()).await;
    let local_config = local.config();
    config.voice = local_config.voice;
    if mode == ComposedPersonalMode::CursedLocalV1 {
        let rag = config
            .llm_profiles
            .take()
            .expect("Cursed fixture local memory route");
        let mut voice = local_config.llm_profiles.expect("local voice route");
        for (k, v) in rag.providers {
            assert!(voice.providers.insert(k, v).is_none());
        }
        for (k, v) in rag.models {
            assert!(voice.models.insert(k, v).is_none());
        }
        for (k, v) in rag.routes {
            assert!(voice.routes.insert(k, v).is_none());
        }
        config.llm_profiles = Some(voice);
    } else {
        config.llm_profiles = local_config.llm_profiles;
    }
    config.llm_proxy_url = local_config.llm_proxy_url;
    config.groq_api_key.clear();
    config.voice.asr_provider = "gemini".into();
    config.voice.asr_model = "fixture-gemini-asr".into();
    config.voice.auto_transcribe = false;
    config.voice.send_full_file = true;
    config.community.voice.enabled = true;
    config.community.chats.get_mut("main").unwrap().voice = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/composed_voice_fixture")
        .unwrap();
    pool.close().await;
    let mut state = AppState::new(pool, config);
    state.archive_bot_id = Some(i64::try_from(local.bot().get_me().await.unwrap().id.0).unwrap());
    // Same audited imported fixture clock as composition_tests: precedes
    // all historical imported pending rows. Do not edit imported deadlines.
    let clock = Arc::new(AtomicI64::new(1767225540));
    let use_clock = clock.clone();
    let clock_fn =
        move || DateTime::<Utc>::from_timestamp(use_clock.load(Ordering::SeqCst), 0).unwrap();
    let state = match mode {
        ComposedPersonalMode::CursedLocalV1 => state
            .with_staged_native_cursed_local_at(reader, chat_id, clock_fn)
            .await
            .unwrap(),
        ComposedPersonalMode::ActivityV2 => state
            .with_staged_native_composed_activity_reports_voice_at(reader, chat_id, clock_fn)
            .await
            .unwrap(),
        ComposedPersonalMode::WordsV1 => state
            .with_staged_native_composed_reports_voice_at(reader, chat_id, clock_fn)
            .await
            .unwrap(),
        _ => panic!("unqualified voice fixture mode"),
    };
    local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Native {
        db: state.native_archive_database().unwrap(),
        clock,
    });
    let router = crate::app::production_update_router();
    let mut cases = vec![(0, false, false, "gemini"), (1, true, false, "groq")];
    if include_unknown {
        cases.push((2, true, true, "groq"));
    }
    for (index, video, unknown, expected_provider) in cases {
        let source_id = 998901 + 2 * index;
        let update_id = 998901 + 2 * i64::from(index);
        let mut source = if video {
            video_wire(source_id)
        } else {
            audio_wire(source_id, 1)
        };
        source["chat"]["id"] = json!(chat_id);
        if video {
            local.wire.lock().unwrap().video_sources.insert(source_id);
        }
        dispatch_voice(
            &router,
            &local,
            &state,
            json!({"update_id":update_id,"message":source.clone()}),
        )
        .await
        .unwrap();
        let mut command = video_command_wire(source_id + 1, source.clone());
        command["chat"]["id"] = json!(chat_id);
        let cmd = json!({"update_id":update_id+1,"message":command});
        dispatch_voice(&router, &local, &state, cmd.clone())
            .await
            .unwrap();
        dispatch_voice(&router, &local, &state, cmd).await.unwrap();
        let id = scoped_job_id(&state, chat_id, source_id).await;
        if video {
            local.script_video(
                AsrCase::LongSpeech,
                EditCase::Confirmed,
                Some(if unknown {
                    DocumentCase::UnknownAfterAcceptance
                } else {
                    DocumentCase::Confirmed
                }),
            );
            if unknown {
                // The terminal status edit is separate from the ambiguous
                // document response and must not resend the document.
                local
                    .wire
                    .lock()
                    .unwrap()
                    .edit
                    .push_back(EditCase::Confirmed);
            }
        } else {
            local.script(
                Some(FileCase::Audio),
                Some(AsrCase::Speech),
                EditCase::Confirmed,
            );
        }
        let worker_started = std::time::Instant::now();
        let bot = local.bot();
        let execution = local.execution();
        let (processed, delivery_probe) = crate::telegram::archive::probe::collect(
            false,
            process_next_selected_voice_job_with_execution(&bot, &state, &execution),
        )
        .await;
        assert!(processed.unwrap());
        let worker_elapsed_ms = worker_started.elapsed().as_millis();
        let done = stored(&state, id).await;
        let expected_status = if unknown { "delivery_unknown" } else { "sent" };
        if done.status != expected_status {
            let counts = {
                let w = local.wire.lock().unwrap();
                (
                    w.send_calls.len(),
                    w.edit_calls.len(),
                    w.get_file_calls,
                    w.asr_calls.len(),
                    w.gemini_calls,
                    w.cleanup_calls.len(),
                    w.document_calls.len(),
                    w.rich_rejections,
                    w.fallback_calls,
                )
            };
            // Typed status, elapsed time and counts only; no payloads or credentials.
            eprintln!("composed voice typed delivery trace: {delivery_probe:?}");
            eprintln!(
                "composed voice fixture video={video} activity_days={activity_days} unknown={unknown} worker_ms={worker_elapsed_ms} status={} error_kind={:?} attempts={} lease={} progress={} raw_present={} cleaned_present={} final_present={} provider_present={} counts(send,edit,getfile,asr,gemini,cleanup,document,richreject,fallback)={counts:?}",
                done.status,
                done.error_kind,
                done.attempts,
                done.lease,
                done.progress_message_id.is_some(),
                done.raw_transcript.is_some(),
                done.cleaned_text.is_some(),
                done.final_html.is_some(),
                done.asr_provider.is_some()
            );
        }
        assert_eq!(done.status, expected_status);
        assert_eq!(done.asr_provider.as_deref(), Some(expected_provider));
        assert_eq!(done.attempts, 1);
        assert!(!done.lease);
        if video {
            let db = state.native_archive_database().unwrap();
            let c = db.connect().unwrap();
            let mut rows=c.query("SELECT full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE id=?1",(id,)).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            if unknown {
                assert_eq!(row.get::<String>(0).unwrap(), "unknown");
                assert_eq!(row.get::<Option<i64>>(1).unwrap(), None);
                assert_eq!(row.get::<Option<String>>(2).unwrap(), None);
                continue;
            }
            assert_eq!(row.get::<String>(0).unwrap(), "confirmed");
            let doc = row.get::<i64>(1).unwrap();
            let file = row.get::<String>(2).unwrap();
            drop(rows);
            let mut rows=c.query("SELECT has_document,reply_to_message_id,user_id,raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",(chat_id,doc)).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(
                (
                    row.get::<i64>(0).unwrap(),
                    row.get::<i64>(1).unwrap(),
                    row.get::<i64>(2).unwrap()
                ),
                (1, i64::from(source_id), bot_id)
            );
            let raw: Value = serde_json::from_str(&row.get::<String>(3).unwrap()).unwrap();
            assert_eq!(raw["document"]["file_id"], file);
        }
    }
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    {
        let w = local.wire.lock().unwrap();
        assert_eq!(
            (
                w.send_calls.len(),
                w.gemini_calls,
                w.asr_calls.len(),
                w.document_calls.len()
            ),
            if include_unknown {
                (3, 1, 2, 2)
            } else {
                (2, 1, 1, 1)
            }
        );
    }
    state
}
