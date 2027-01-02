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
        CommentIdentityFloors, NATIVE_SCHEMA, ResearchIdentityFloors, TursoCommentQueue,
        research_schema,
    },
};
use chrono::{DateTime, Utc};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};

struct NativeFixture {
    path: PathBuf,
    clock: Arc<AtomicI64>,
    derived: bool,
    research: bool,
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
            research: false,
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
    async fn prepare_research(path: &Path) -> Self {
        let mut fixture = Self::prepare_derived(path).await;
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch(research_schema()).await.unwrap();
        // Independent source fixture allocator floors. A retained nullable
        // historical research row must not be changed by job upserts.
        conn.execute(
            "INSERT INTO sqlite_sequence(name,seq) VALUES('search_runs',11)",
            (),
        )
        .await
        .unwrap();
        conn.execute("INSERT INTO chat_research_runs(id,created_at,updated_at) VALUES(13,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
        // A genuine imported historical row outside this fixture's route.
        conn.execute("INSERT INTO post_comment_jobs(id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,created_at,updated_at,next_attempt_at,attempts) VALUES(5,?1,800,?2,1800,'foreign fixture','failed','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00',1)",(CHAT+10,CHANNEL-99)).await.unwrap();
        fixture.research = true;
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
        let repo = TursoCommentQueue::from_database_with_clock(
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
        .unwrap();
        if self.research {
            repo.with_research(ResearchIdentityFloors {
                searches: 11,
                research: 13,
            })
            .await
            .unwrap()
        } else {
            repo
        }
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

/// Compare all semantic fields including SQL-null bits. Runtime elapsed
/// duration is measured by each real clock: compare nonnegative validity,
/// and separately check exact injected elapsed values on repeated records.
async fn native_worker_research_rows(conn: &turso::Connection) -> Vec<Value> {
    let mut rows=conn.query("SELECT j.discussion_message_id,s.status,s.skipped_reason,s.latency_ms,s.queries,s.results,r.plan,r.retrieval_candidates,r.expanded_contexts,r.used_chat_message_ids,r.evidence_rejection_reason FROM post_comment_jobs j JOIN search_runs s ON s.post_comment_job_id=j.id JOIN chat_research_runs r ON r.post_comment_job_id=j.id WHERE j.discussion_message_id BETWEEN 100 AND 404 ORDER BY j.discussion_message_id,s.id",()).await.unwrap();
    let mut result = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let reason = row.get::<Option<String>>(2).unwrap();
        let plan = row.get::<Option<String>>(6).unwrap();
        let json_at = |i| serde_json::from_str::<Value>(&row.get::<String>(i).unwrap()).unwrap();
        result.push(json!([
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            reason,
            reason.is_none(),
            row.get::<i64>(3).unwrap() >= 0,
            json_at(4),
            json_at(5),
            plan.as_deref()
                .map(|value| serde_json::from_str::<Value>(value).unwrap()),
            plan.is_none(),
            json_at(7),
            json_at(8),
            json_at(9),
            row.get::<Option<String>>(10).unwrap()
        ]));
    }
    result
}

async fn pg_worker_research_rows(pool: &sqlx::PgPool) -> Vec<Value> {
    sqlx::query_scalar("SELECT jsonb_build_array(j.discussion_message_id,s.status,s.skipped_reason,s.skipped_reason IS NULL,s.latency_ms>=0,s.queries,s.results,r.plan,r.plan IS NULL,r.retrieval_candidates,r.expanded_contexts,r.used_chat_message_ids,r.evidence_rejection_reason) FROM post_comment_jobs j JOIN search_runs s ON s.post_comment_job_id=j.id JOIN chat_research_runs r ON r.post_comment_job_id=j.id WHERE j.discussion_message_id BETWEEN 100 AND 404 ORDER BY j.discussion_message_id,s.id").fetch_all(pool).await.unwrap()
}

#[test]
fn native_actual_first_comment_research_storage_worker() {
    fixture_runtime(run_native_actual_first_comment_research_storage_worker);
}
async fn run_native_actual_first_comment_research_storage_worker() {
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_environment = FixtureEnvironment::new();
    verify_native_research_worker_and_pg(None).await;
}

pub(super) async fn verify_native_research_worker_and_pg(pg: Option<&sqlx::PgPool>) {
    // Canonical source fragment is byte-for-byte identical to Rules79 storage.
    let rules79 = include_str!(
        "../../../../../tools/turso-migration/real-schema/unified_ordered_rules_v1_native.sql"
    );
    for stmt in research_schema()
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        assert!(rules79.contains(&format!("{stmt};")));
    }
    let local = Loopback::start().await;
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare_research(&dir.path().join("research.db")).await;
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
    exercise_runtime(&local, &state, &repo, PreparationMode::StagedNoContext).await;
    for msg in photo_messages() {
        state
            .archive_ingress
            .ingest_message(&msg, &state.config, Some(i64::from(msg.id.0)))
            .await
            .unwrap();
    }
    exercise_photo_runtime(&local, &state, &repo, PreparationMode::StagedNoContext).await;
    let db = state.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let rows = native_worker_research_rows(&conn).await;
    let expected = [100, 101, 102, 103, 200, 400].map(|id| {
        json!([
            id,
            "skipped",
            "disabled",
            false,
            true,
            [],
            [],
            null,
            false,
            [],
            [],
            [],
            if id == 200 {
                None
            } else {
                Some("evidence_disabled")
            }
        ])
    });
    assert_eq!(rows, expected);
    let mut all=conn.query("SELECT (SELECT count(*) FROM search_runs),(SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id IS NOT NULL),(SELECT count(*) FROM chat_research_runs WHERE id=13 AND post_comment_job_id IS NULL AND plan IS NULL),(SELECT min(id) FROM search_runs),(SELECT min(id) FROM chat_research_runs WHERE post_comment_job_id IS NOT NULL)",()).await.unwrap();
    let row = all.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
            row.get::<i64>(3).unwrap(),
            row.get::<i64>(4).unwrap()
        ),
        (6, 6, 1, 12, 14)
    );
    drop(all);
    if let Some(pg) = pg {
        assert_eq!(pg_worker_research_rows(pg).await, rows);
    }

    // Repeated same real claimed job: append twice, retain one plan identity
    // and existing evidence outcome. Deterministic latency input is exact.
    let msg = forwarded(
        601,
        CHANNEL,
        "Проверка повторной записи\nfixture marker",
        true,
    );
    let id = maybe_comment_post_with_repo(&msg, &state, &repo)
        .await
        .unwrap()
        .unwrap();
    let job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!(job.id, id);
    repo.record_staged_search(&job, &SearchContext::skipped("disabled", 7))
        .await
        .unwrap();
    repo.record_staged_evidence_disabled(&job, &[], Some("evidence_disabled"))
        .await
        .unwrap();
    repo.record_staged_search(&job, &SearchContext::skipped("disabled", 9))
        .await
        .unwrap();
    let mut repeated=conn.query("SELECT s.latency_ms,r.plan,r.plan IS NULL,r.used_chat_message_ids,r.evidence_rejection_reason,r.id FROM search_runs s JOIN chat_research_runs r USING(post_comment_job_id) WHERE s.post_comment_job_id=?1 ORDER BY s.id",(id,)).await.unwrap();
    let mut values = Vec::new();
    let mut plan_id = None;
    while let Some(row) = repeated.next().await.unwrap() {
        let this_id = row.get::<i64>(5).unwrap();
        assert_eq!(*plan_id.get_or_insert(this_id), this_id);
        values.push(json!([
            row.get::<i64>(0).unwrap(),
            serde_json::from_str::<Value>(&row.get::<String>(1).unwrap()).unwrap(),
            row.get::<i64>(2).unwrap() != 0,
            serde_json::from_str::<Value>(&row.get::<String>(3).unwrap()).unwrap(),
            row.get::<Option<String>>(4).unwrap()
        ]));
    }
    drop(repeated);
    assert_eq!(
        values,
        [
            json!([7, null, false, [], "evidence_disabled"]),
            json!([9, null, false, [], "evidence_disabled"])
        ]
    );
    let mut missing = job.clone();
    missing.id = -99;
    let foreign = PostCommentJob {
        id: 5,
        discussion_chat_id: CHAT + 10,
        discussion_message_id: 800,
        source_channel_id: CHANNEL - 99,
        source_message_id: 1800,
        cleaned_post_text: "foreign fixture".into(),
        image_file_id: None,
        attempts: 1,
        operator_retry_only: false,
    };
    for other in [&missing, &foreign] {
        assert!(
            repo.record_staged_search(other, &SearchContext::skipped("disabled", 0))
                .await
                .unwrap_err()
                .to_string()
                .contains("outside scoped attempt")
        );
        assert!(
            repo.record_staged_evidence_disabled(other, &[], Some("evidence_disabled"))
                .await
                .is_err()
        );
    }
    let mut rejected=conn.query("SELECT (SELECT count(*) FROM search_runs WHERE post_comment_job_id IN(-99,5)),(SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id IN(-99,5))",()).await.unwrap();
    let row = rejected.next().await.unwrap().unwrap();
    assert_eq!(
        (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
        (0, 0)
    );
    drop(rejected);

    let failed_msg = forwarded(
        602,
        CHANNEL,
        "Проверка отказа хранилища\nfixture marker",
        true,
    );
    let failed_id = maybe_comment_post_with_repo(&failed_msg, &state, &repo)
        .await
        .unwrap()
        .unwrap();
    let failed_job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!(failed_job.id, failed_id);
    // The actual append commits; then a schema drift in this disposable
    // fixture makes the actual second statement refuse without exceptions.
    let err = repo
        .record_staged_search_after_append(
            &failed_job,
            &SearchContext::skipped("disabled", 7),
            || async {
                conn.execute(
                    "CREATE INDEX fixture_research_drift ON chat_research_runs(updated_at)",
                    (),
                )
                .await?;
                Ok(())
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unexpected research index"));
    conn.execute("DROP INDEX fixture_research_drift", ())
        .await
        .unwrap();
    repo.record_staged_evidence_disabled(&failed_job, &[], Some("evidence_disabled"))
        .await
        .unwrap();
    let mut failed=conn.query("SELECT (SELECT count(*) FROM search_runs WHERE post_comment_job_id=?1 AND latency_ms=7),(SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id=?1)",(failed_id,)).await.unwrap();
    let row = failed.next().await.unwrap().unwrap();
    assert_eq!(
        (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
        (1, 0)
    );
    drop(failed);
    if let Some(pg) = pg {
        let pg_state = AppState::new(pg.clone(), local.config());
        let pg_id = maybe_comment_post_with_repo(&msg, &pg_state, pg)
            .await
            .unwrap()
            .unwrap();
        let pg_job = claim_next_post_comment_job(pg).await.unwrap().unwrap();
        assert_eq!(pg_job.id, pg_id);
        insert_search_run(pg, pg_id, &SearchContext::skipped("disabled", 7))
            .await
            .unwrap();
        save_chat_evidence_outcome(pg, pg_id, &[], Some("evidence_disabled"))
            .await
            .unwrap();
        insert_search_run(pg, pg_id, &SearchContext::skipped("disabled", 9))
            .await
            .unwrap();
        let pg_rows:Vec<Value>=sqlx::query_scalar("SELECT jsonb_build_array(s.latency_ms,r.plan,r.plan IS NULL,r.used_chat_message_ids,r.evidence_rejection_reason) FROM search_runs s JOIN chat_research_runs r USING(post_comment_job_id) WHERE s.post_comment_job_id=$1 ORDER BY s.id").bind(pg_id).fetch_all(pg).await.unwrap();
        assert_eq!(pg_rows, values);
        let pg_failed = maybe_comment_post_with_repo(&failed_msg, &pg_state, pg)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            claim_next_post_comment_job(pg).await.unwrap().unwrap().id,
            pg_failed
        );
        // Existing JSON-null rows aren't revalidated; the next plan insert
        // genuinely fails while the first PG autocommit has succeeded.
        sqlx::query("ALTER TABLE chat_research_runs ADD CONSTRAINT fixture_disabled_plan_refusal CHECK(plan IS DISTINCT FROM 'null'::jsonb) NOT VALID").execute(pg).await.unwrap();
        assert!(
            insert_search_run(pg, pg_failed, &SearchContext::skipped("disabled", 7))
                .await
                .is_err()
        );
        sqlx::query("ALTER TABLE chat_research_runs DROP CONSTRAINT fixture_disabled_plan_refusal")
            .execute(pg)
            .await
            .unwrap();
        save_chat_evidence_outcome(pg, pg_failed, &[], Some("evidence_disabled"))
            .await
            .unwrap();
        let result:(i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM search_runs WHERE post_comment_job_id=$1 AND latency_ms=7),(SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id=$1)").bind(pg_failed).fetch_one(pg).await.unwrap();
        assert_eq!(result, (1, 0));
        assert!(
            insert_search_run(pg, -99, &SearchContext::skipped("disabled", 0))
                .await
                .is_err()
        );
    }
}

async fn prepared_research_native_rows(conn: &turso::Connection, job: i64) -> Vec<Value> {
    let mut rows = conn.query("SELECT s.status,s.skipped_reason,s.latency_ms,s.queries,s.results,r.plan,r.plan IS NULL,r.retrieval_candidates,r.expanded_contexts,r.used_chat_message_ids,r.evidence_rejection_reason FROM search_runs s JOIN chat_research_runs r USING(post_comment_job_id) WHERE s.post_comment_job_id=?1 ORDER BY s.id", (job,)).await.unwrap();
    let mut result = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let json_at = |i| serde_json::from_str::<Value>(&row.get::<String>(i).unwrap()).unwrap();
        result.push(json!([
            row.get::<String>(0).unwrap(),
            row.get::<Option<String>>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
            json_at(3),
            json_at(4),
            row.get::<Option<String>>(5)
                .unwrap()
                .map(|plan| serde_json::from_str::<Value>(&plan).unwrap()),
            row.get::<i64>(6).unwrap() != 0,
            json_at(7),
            json_at(8),
            json_at(9),
            row.get::<Option<String>>(10).unwrap()
        ]));
    }
    result
}

/// Exercise only the ordinary data persistence component with a genuinely
/// prepared synthetic queue and typed context, no AppState selection, HTTP,
/// provider, retrieval, model draft, or delivery.
async fn exercise_prepared_research_context(pg: Option<&sqlx::PgPool>) {
    use crate::features::{
        chat_read_api::types::{ChatMediaFlags, ChatMessage},
        chat_retrieval::{ExpandedChatContext, RetrievalCandidate},
        search::types::{ResearchPlan, SearchQuery, SearchResult, SearchSource},
    };
    let dir = tempfile::tempdir().unwrap();
    let fixture = NativeFixture::prepare_research(&dir.path().join("prepared-research.db")).await;
    let db = turso::Builder::new_local(fixture.path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let clock = fixture.clock.clone();
    let repo = TursoCommentQueue::from_database_with_clock(
        db.clone(),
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
    .with_research(ResearchIdentityFloors {
        searches: 11,
        research: 13,
    })
    .await
    .unwrap();
    let params = || CreatePostCommentJobParams {
        discussion_chat_id: CHAT,
        discussion_message_id: 601,
        source_channel_id: CHANNEL,
        source_message_id: 1601,
        cleaned_post_text: "synthetic prepared context",
        image_file_id: None,
        image_file_unique_id: None,
    };
    let id = create_post_comment_job(&repo, params())
        .await
        .unwrap()
        .unwrap();
    let job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!(job.id, id);
    let plan = ResearchPlan {
        primary_subject: "synthetic subject".into(),
        chat_semantic_queries: vec!["synthetic query".into()],
        ..Default::default()
    };
    let context = SearchContext {
        plan: Some(plan),
        queries: vec![
            SearchQuery {
                source: SearchSource::Web,
                text: "synthetic query".into(),
            },
            SearchQuery {
                source: SearchSource::Github,
                text: "synthetic query 2".into(),
            },
        ],
        results: vec![SearchResult {
            source: SearchSource::Web,
            title: "synthetic result".into(),
            url: "https://example.test/fixture".into(),
            snippet: "sample only".into(),
        }],
        skipped_reason: None,
        latency_ms: 19,
    };
    // The disabled-only staged path must keep refusing completed research.
    assert!(repo.record_staged_search(&job, &context).await.is_err());
    let candidates = [RetrievalCandidate {
        message_id: 101,
        text: "synthetic retrieval".into(),
        semantic_score: 0.625,
        lexical_score: 0.25,
        exact_score: 0.5,
        freshness_score: 0.75,
        total_score: 0.6875,
    }];
    let contexts = [ExpandedChatContext {
        anchor_message_id: 101,
        kind: "neighbor_context",
        messages: vec![ChatMessage {
            message_id: 101,
            user_id: Some(7001),
            via_bot_id: None,
            author_name: "fixture".into(),
            author: "fixture".into(),
            author_url: None,
            is_forwarded: false,
            forwarded_from: None,
            text: "synthetic retrieval".into(),
            rich_message: None,
            poll: None,
            media: ChatMediaFlags::default(),
            transcription: None,
            reply_to_message_id: None,
            created_at: "2026-01-01T00:00:00Z".into(),
            relevance: 1,
            source_id: "fixture-101".into(),
            message_url: None,
        }],
    }];
    repo.record_prepared_search(&job, &context).await.unwrap();
    repo.record_prepared_retrieval(&job, &candidates)
        .await
        .unwrap();
    repo.record_prepared_contexts(&job, &contexts)
        .await
        .unwrap();
    repo.record_prepared_evidence(&job, &[101], None)
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let expected = vec![json!([
        "completed",
        null,
        19,
        context.queries,
        context.results,
        context.plan,
        false,
        candidates,
        contexts,
        [101],
        null
    ])];
    assert_eq!(prepared_research_native_rows(&conn, id).await, expected);
    let skipped = SearchContext::skipped("fixture-skipped", 23);
    repo.record_prepared_search(&job, &skipped).await.unwrap();
    let expected_after = vec![
        json!([
            "completed",
            null,
            19,
            context.queries,
            context.results,
            null,
            false,
            candidates,
            contexts,
            [101],
            null
        ]),
        json!([
            "skipped",
            "fixture-skipped",
            23,
            [],
            [],
            null,
            false,
            candidates,
            contexts,
            [101],
            null
        ]),
    ];
    assert_eq!(
        prepared_research_native_rows(&conn, id).await,
        expected_after
    );
    if let Some(pg) = pg {
        let pg_id = create_post_comment_job(pg, params())
            .await
            .unwrap()
            .unwrap();
        let pg_job = claim_next_post_comment_job(pg).await.unwrap().unwrap();
        assert_eq!(pg_job.id, pg_id);
        insert_search_run(pg, pg_id, &context).await.unwrap();
        save_chat_retrieval_candidates(pg, pg_id, &candidates)
            .await
            .unwrap();
        save_expanded_chat_contexts(pg, pg_id, &contexts)
            .await
            .unwrap();
        save_chat_evidence_outcome(pg, pg_id, &[101], None)
            .await
            .unwrap();
        let snapshot = |pool: &sqlx::PgPool| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_,Value>("SELECT jsonb_build_array(s.status,s.skipped_reason,s.latency_ms,s.queries,s.results,r.plan,r.plan IS NULL,r.retrieval_candidates,r.expanded_contexts,r.used_chat_message_ids,r.evidence_rejection_reason) FROM search_runs s JOIN chat_research_runs r USING(post_comment_job_id) WHERE s.post_comment_job_id=$1 ORDER BY s.id").bind(pg_id).fetch_all(&pool).await.unwrap()
            }
        };
        assert_eq!(snapshot(pg).await, expected);
        insert_search_run(pg, pg_id, &skipped).await.unwrap();
        assert_eq!(snapshot(pg).await, expected_after);
    }
    let mut foreign = job.clone();
    foreign.discussion_chat_id = CHAT + 10;
    let mut stale = job.clone();
    stale.attempts += 1;
    for wrong in [&foreign, &stale] {
        assert!(repo.record_prepared_search(wrong, &context).await.is_err());
        assert!(
            repo.record_prepared_retrieval(wrong, &candidates)
                .await
                .is_err()
        );
        assert!(
            repo.record_prepared_contexts(wrong, &contexts)
                .await
                .is_err()
        );
        assert!(
            repo.record_prepared_evidence(wrong, &[101], None)
                .await
                .is_err()
        );
    }
    // Exact lease-deadline equality closes ordinary writes. Reclaim creates
    // a new attempt; the old attempt still cannot mutate any research row.
    fixture.clock.fetch_add(600, Ordering::SeqCst);
    assert!(repo.record_prepared_search(&job, &context).await.is_err());
    assert!(
        repo.record_prepared_retrieval(&job, &candidates)
            .await
            .is_err()
    );
    assert!(
        repo.record_prepared_contexts(&job, &contexts)
            .await
            .is_err()
    );
    assert!(
        repo.record_prepared_evidence(&job, &[101], None)
            .await
            .is_err()
    );
    assert_eq!(
        prepared_research_native_rows(&conn, id).await,
        expected_after
    );
    let new_job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!((new_job.id, new_job.attempts), (job.id, job.attempts + 1));
    assert!(repo.record_prepared_search(&job, &context).await.is_err());
    assert!(
        repo.record_prepared_evidence(&job, &[], Some("fixture-stale"))
            .await
            .is_err()
    );
    assert_eq!(
        prepared_research_native_rows(&conn, id).await,
        expected_after
    );
    repo.record_prepared_evidence(&new_job, &[], Some("fixture-new-attempt"))
        .await
        .unwrap();
    let mut row=conn.query("SELECT used_chat_message_ids,evidence_rejection_reason FROM chat_research_runs WHERE post_comment_job_id=?1",(id,)).await.unwrap();
    let row = row.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String>(0).unwrap()).unwrap(),
        json!([])
    );
    assert_eq!(row.get::<String>(1).unwrap(), "fixture-new-attempt");
}

#[test]
fn native_prepared_research_context_scoped_attempt() {
    fixture_runtime(|| async { exercise_prepared_research_context(None).await });
}

#[test]
#[ignore = "requires fresh dedicated local PG fixture"]
fn native_prepared_research_context_actual_pg_differential() {
    fixture_runtime(|| async {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert_eq!(url.scheme(), "postgres");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/archive_mock_fixture");
        assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        let version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version / 10000, 16);
        let empty: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(empty, "fixture must be empty");
        crate::db::migrate(&pool).await.unwrap();
        exercise_prepared_research_context(Some(&pool)).await;
        pool.close().await;
    });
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
