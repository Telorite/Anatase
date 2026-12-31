//! Combine only after native archive::scope writer/selector is integrated.
use super::*;
use crate::{
    db::{
        inbox::TursoInbox,
        telegram::{
            NATIVE_CHAT_USERS_DDL, NATIVE_EDITS_DDL, NATIVE_FIRST_COMMENT_DERIVED_FIXTURE_DDL,
            NATIVE_MEMBER_EVENTS_DDL, NATIVE_MEMBER_SNAPSHOTS_DDL, NATIVE_MESSAGES_DDL,
            NATIVE_PROFILE_REFRESH_INTENTS_DDL, NATIVE_REACTION_COUNTS_DDL,
            NATIVE_REACTION_EVENT_INDEX_DDL, NATIVE_REACTIONS_DDL, NATIVE_USER_PROFILES_DDL,
            NATIVE_USERNAME_ALIASES_DDL, NativeArchiveFloors, TursoArchiveRepository,
        },
        url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
    },
    features::first_comment::repo::embedded::{
        CommentIdentityFloors, NATIVE_SCHEMA, TursoCommentQueue,
    },
};
use chrono::{DateTime, Utc};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};

struct NativeFixture {
    path: PathBuf,
    clock: Arc<AtomicI64>,
    derived: bool,
}
impl NativeFixture {
    async fn prepare(path: &Path) -> Self {
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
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
                conn.execute(ddl, ()).await.unwrap();
            }
            // Same exact four-table native comment schema, not the read-only
            // archive dependency fixture; all allocator floors empty/zero.
            conn.execute_batch(NATIVE_SCHEMA).await.unwrap();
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
            derived: false,
        }
    }
    async fn prepare_derived(path: &Path) -> Self {
        let mut fixture = Self::prepare(path).await;
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        // Exact existing derived revision layout; no worker config is enabled.
        for ddl in NATIVE_FIRST_COMMENT_DERIVED_FIXTURE_DDL {
            conn.execute(ddl, ()).await.unwrap();
        }
        fixture.derived = true;
        fixture
    }
    async fn state(&self, local: &Loopback) -> AppState {
        let mut config = local.config();
        config.new_user_audit_enabled = false;
        config.ask_enabled = false;
        config.community.voice.enabled = false;
        config.voice.asr_shadow_enabled = false;
        config.community.first_comment.enabled = false;
        let chat = config.community.chats.get_mut("main").unwrap();
        chat.moderation = false;
        chat.ask = false;
        chat.voice = false;
        chat.stats = false;
        chat.review_destination = false;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(100))
            .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/comment_native_fixture")
            .unwrap();
        pool.close().await;
        let mut state = AppState::new(pool, config);
        let identity = local.bot().get_me().await.unwrap();
        state.archive_bot_id = Some(i64::try_from(identity.id.0).unwrap());
        let floors = NativeArchiveFloors {
            message: 0,
            edit: 0,
            reaction: 0,
            member: 0,
        };
        let mut state = if self.derived {
            state
                .with_staged_archive_derived(&self.path, CHAT, floors, 0)
                .await
                .unwrap()
        } else {
            state
                .with_staged_archive(&self.path, CHAT, floors)
                .await
                .unwrap()
        };
        // Test-only explicit override for direct private staged worker
        // invocation; production selector still refuses first_comment.
        Arc::make_mut(&mut state.config)
            .community
            .first_comment
            .enabled = true;
        state
    }
    async fn queue(&self, state: &AppState) -> TursoCommentQueue {
        let clock = self.clock.clone();
        let db = state
            .native_archive_database()
            .expect("native archive handle");
        TursoCommentQueue::from_database_with_clock(
            db,
            &[(CHAT, CHANNEL)],
            CommentIdentityFloors {
                jobs: 0,
                audit: 0,
                generations: 0,
                history: 0,
            },
            move || DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap(),
        )
        .await
        .unwrap()
    }
    async fn source(&self, state: &AppState, id: i32, text: &str) {
        let msg = forwarded(id, CHANNEL, text, true);
        state
            .archive_ingress
            .ingest_message(&msg, &state.config, Some(i64::from(id)))
            .await
            .unwrap();
    }
}

#[test]
fn native_actual_first_comment_loopback_runtime() {
    fixture_runtime(run_native_actual_first_comment_loopback_runtime);
}
async fn run_native_actual_first_comment_loopback_runtime() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_environment = FixtureEnvironment::new();
    let local = Loopback::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("combined.db")).await;
    let state = fixture.state(&local).await;
    let repo = fixture.queue(&state).await;
    for id in 100..=103 {
        fixture
            .source(
                &state,
                id,
                "Проверка поста о памяти и заводах\nfixture marker",
            )
            .await;
    }
    let out = exercise_runtime(&local, &state, &repo, PreparationMode::StagedNoContext).await;
    {
        let database = state.native_archive_database().unwrap();
        let c = database.connect().unwrap();
        let mut rows=c.query("SELECT message_id,user_id,text,reply_to_message_id FROM telegram_messages WHERE chat_id=?1 AND message_id BETWEEN ?2 AND ?2+4",turso::params![CHAT,i64::from(out.archived_message)]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), i64::from(out.archived_message));
        assert_eq!(row.get::<i64>(1).unwrap(), BOT_ID as i64);
        assert_eq!(row.get::<String>(2).unwrap(), ARCHIVED_TEXT);
        assert_eq!(row.get::<i64>(3).unwrap(), 100);
        assert!(
            rows.next().await.unwrap().is_none(),
            "no archive for rejected/uncertain/unverified outcomes"
        );
        drop(rows);
        let mut rows=c.query("SELECT e.kind,e.source,e.host,e.display_hint,e.target_sha256,e.privacy_sensitive,r.target_count FROM telegram_message_url_evidence e JOIN telegram_message_url_evidence_runs r USING(chat_id,message_id,parser_version) WHERE e.chat_id=?1 AND e.message_id BETWEEN ?2 AND ?2+4",turso::params![CHAT,i64::from(out.archived_message)]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<String>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<String>(2).unwrap(),
                row.get::<String>(3).unwrap(),
                row.get::<String>(4).unwrap(),
                row.get::<i64>(5).unwrap(),
                row.get::<i64>(6).unwrap()
            ),
            expected_url_evidence()
        );
        assert!(
            rows.next().await.unwrap().is_none(),
            "only confirmed real text_link creates URL evidence"
        );
        drop(rows);
        let mut rows=c.query("SELECT (SELECT count(*) FROM llm_generations WHERE post_comment_job_id=?1),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id=?1),(SELECT count(*) FROM llm_generations WHERE post_comment_job_id IN (?2,?3,?4,?5)),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id IN (?2,?3,?4,?5))",turso::params![out.confirmed,out.rejected,out.unknown,out.unverified,out.invalid_model]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap()
            ),
            (1, 1, 0, 0)
        );
    }
    // Same file reopened, both native owners share new single DB handle.
    drop(repo);
    drop(state);
    let restarted = fixture.state(&local).await;
    let repo = fixture.queue(&restarted).await;
    assert!(
        !process_next_comment_with_repo(
            &local.bot(),
            &restarted,
            &repo,
            PreparationMode::StagedNoContext
        )
        .await
        .unwrap()
    );
    assert_eq!(local.wire.lock().unwrap().send_calls.len(), 4);
    // Staged archive ingress still rejects media-bearing messages. Seed the
    // existing supported archive source projection for these synthetic IDs;
    // the real photo-bearing queue input below covers the worker of an
    // already imported job, not native live photo ingestion.
    for id in 400..=404 {
        fixture
            .source(
                &restarted,
                id,
                "Проверка поста с фото о памяти\nfixture marker",
            )
            .await;
    }
    exercise_photo_runtime(&local, &restarted, &repo, PreparationMode::StagedNoContext).await;
}

#[test]
fn native_derived_actual_first_comment_photo_ingress_and_worker_loopback() {
    fixture_runtime(run_native_derived_actual_first_comment_photo_ingress_and_worker_loopback);
}
async fn run_native_derived_actual_first_comment_photo_ingress_and_worker_loopback() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_environment = FixtureEnvironment::new();
    let local = Loopback::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare_derived(&dir.path().join("derived-comment.db")).await;
    let state = fixture.state(&local).await;
    let repo = fixture.queue(&state).await;
    // Real incoming, photo-bearing automatic forwards through the unchanged
    // archive ingress selector. No direct SQL substitutes for media rows.
    let photos = photo_messages();
    for msg in &photos {
        state
            .archive_ingress
            .ingest_message(msg, &state.config, Some(i64::from(msg.id.0)))
            .await
            .unwrap();
    }
    let database = state.native_archive_database().unwrap();
    let conn = database.connect().unwrap();
    let mut rows = conn.query("SELECT message_id, has_photo, source_channel_id, source_message_id, is_automatic_forward, text, raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id BETWEEN 400 AND 404 ORDER BY message_id", (CHAT,)).await.unwrap();
    for msg in &photos {
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), i64::from(msg.id.0));
        assert_eq!(row.get::<i64>(1).unwrap(), 1);
        assert_eq!(row.get::<i64>(2).unwrap(), CHANNEL);
        assert_eq!(row.get::<i64>(3).unwrap(), i64::from(msg.id.0) + 1000);
        assert_eq!(row.get::<i64>(4).unwrap(), 1);
        assert_eq!(row.get::<String>(5).unwrap(), msg.caption().unwrap());
        let raw: Value = serde_json::from_str(&row.get::<String>(6).unwrap()).unwrap();
        assert_eq!(
            raw["photo"],
            serde_json::to_value(msg.photo().unwrap()).unwrap()
        );
    }
    assert!(rows.next().await.unwrap().is_none());
    drop(rows);
    // Derived tables exist for the selector, not to enable any QR/Gemma2
    // providers or queue workers. Preserve the explicitly disabled config.
    assert!(!state.config.chat_retrieval_embeddings_enabled);
    assert!(!state.config.community.moderation.qr_evidence_enabled);
    let mut rows = conn.query("SELECT (SELECT count(*) FROM telegram_qr_scan_jobs), (SELECT count(*) FROM telegram_message_embeddings_gemma2)", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
        (0, 0)
    );
    drop(rows);
    drop(conn);
    exercise_photo_runtime(&local, &state, &repo, PreparationMode::StagedNoContext).await;
}

#[test]
fn native_actual_first_comment_uncertain_sending_recovery_without_replay() {
    fixture_runtime(run_native_actual_first_comment_uncertain_sending_recovery_without_replay);
}
async fn run_native_actual_first_comment_uncertain_sending_recovery_without_replay() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_environment = FixtureEnvironment::new();
    let local = Loopback::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare(&dir.path().join("combined.db")).await;
    let state = fixture.state(&local).await;
    let repo = fixture.queue(&state).await;
    let text = "Проверка поста о памяти и заводах\nfixture marker";
    fixture.source(&state, 300, text).await;
    let msg = forwarded(300, CHANNEL, text, true);
    let id = maybe_comment_post_with_repo(&msg, &state, &repo)
        .await
        .unwrap()
        .unwrap();
    let claim = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!(claim.id, id);
    assert_eq!(
        begin_post_comment_delivery(&repo, &claim).await.unwrap(),
        CasResult::Applied
    );
    // Simulate process failure after durable sending marker and unknown
    // external outcome, with no external request in this fixture.
    fixture.clock.fetch_add(60, Ordering::SeqCst);
    drop(repo);
    drop(state);
    let restarted = fixture.state(&local).await;
    let repo = fixture.queue(&restarted).await;
    assert!(
        !process_next_comment_with_repo(
            &local.bot(),
            &restarted,
            &repo,
            PreparationMode::StagedNoContext
        )
        .await
        .unwrap()
    );
    assert_eq!(
        inspect_post_comment_job(&repo, id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "delivery_unknown"
    );
    assert_eq!(local.wire.lock().unwrap().send_calls.len(), 0);
    assert_eq!(local.wire.lock().unwrap().model_calls.len(), 0);
}
