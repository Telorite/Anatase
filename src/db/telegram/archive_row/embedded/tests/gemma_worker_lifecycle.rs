//! Actual corrected PG generation contract versus the staged native worker.
//! Synthetic vectors only; no provider, ANN or live search generation.
use super::*;
use crate::{
    db::url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
    features::{
        chat_retrieval::{
            EmbeddingJob, claim_embedding_jobs, mark_embedding_failed, mark_embedding_ready,
        },
        jobs::claim::CasResult,
    },
};
use serde_json::Value as Json;
const FLOOR: i64 = 40;
async fn prepare_v2(path: &Path) {
    prepare_v2_at(path, FLOOR).await;
}
async fn prepare_v2_at(path: &Path, floor: i64) {
    prepare(path).await;
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    for ddl in [
        NATIVE_URL_EVIDENCE_DDL,
        NATIVE_URL_EVIDENCE_RUNS_DDL,
        derived::NATIVE_QR_JOBS_DDL,
        derived::NATIVE_GEMMA2_V2_DDL,
        derived::NATIVE_GEMMA2_CLOCK_DDL,
    ] {
        conn.execute(ddl, ()).await.unwrap();
    }
    conn.execute(
        "INSERT INTO telegram_gemma2_claim_clock(singleton,generation) VALUES(1,?)",
        (floor,),
    )
    .await
    .unwrap();
}
async fn open_v2(path: &Path) -> TursoArchiveRepository {
    open_v2_at(path, FLOOR).await
}
async fn open_v2_at(path: &Path, floor: i64) -> TursoArchiveRepository {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    TursoArchiveRepository::from_database_with_gemma2_worker(
        db, CHAT, MSG_FLOOR, EDIT_FLOOR, 0, floor,
    )
    .await
    .unwrap()
}
async fn both(pool: &PgPool, repo: &TursoArchiveRepository, msg: &Message, cfg: &Config) {
    let pg = if msg.edit_date().is_some() {
        save_edited_telegram_message(pool, msg, cfg).await.unwrap()
    } else {
        save_telegram_message(pool, msg, cfg).await.unwrap()
    };
    let native = repo.persist_incoming(msg, cfg, None).await.unwrap();
    assert_eq!((pg.inserted, pg.applied), (native.inserted, native.applied));
}
async fn claim(pool: &PgPool, repo: &TursoArchiveRepository) -> (EmbeddingJob, EmbeddingJob) {
    let pg = claim_embedding_jobs(pool, 1).await.unwrap().pop().unwrap();
    let native = repo.claim_gemma2_jobs(1).await.unwrap().pop().unwrap();
    assert_eq!(
        (
            pg.chat_id,
            pg.message_id,
            &pg.text,
            pg.attempts,
            pg.claim_generation,
            pg.revision_edited_at
        ),
        (
            native.chat_id,
            native.message_id,
            &native.text,
            native.attempts,
            native.claim_generation,
            native.revision_edited_at
        )
    );
    (pg, native)
}
async fn compare(pool: &PgPool, repo: &TursoArchiveRepository) -> (i64, Vec<Json>) {
    compare_in_chat(pool, repo, CHAT).await
}
async fn compare_in_chat(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
    chat: i64,
) -> (i64, Vec<Json>) {
    let pg_clock: i64 =
        sqlx::query_scalar("SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1")
            .fetch_one(pool)
            .await
            .unwrap();
    let pg:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,status,attempts,lease_reclaim_count,claim_generation,embedding::text,embedding_model,(processing_started_at IS NOT NULL)::int,(lease_expires_at IS NOT NULL)::int,error_kind) FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 ORDER BY message_id").bind(chat).fetch_all(pool).await.unwrap();
    let conn = repo.connect().unwrap();
    let mut clock = conn
        .query(
            "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
            (),
        )
        .await
        .unwrap();
    let native_clock = clock.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    drop(clock);
    assert_eq!(pg_clock, native_clock);
    let mut rows=conn.query("SELECT message_id,status,attempts,lease_reclaim_count,claim_generation,embedding,embedding_model,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL,error_kind FROM telegram_message_embeddings_gemma2 WHERE chat_id=? ORDER BY message_id",(chat,)).await.unwrap();
    let mut native = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut cells = Vec::new();
        for i in 0..row.column_count() {
            cells.push(match row.get_value(i).unwrap() {
                Value::Null => Json::Null,
                Value::Integer(v) => json!(v),
                Value::Text(v) => json!(v),
                other => panic!("unexpected Gemma2 worker fixture cell {other:?}"),
            });
        }
        native.push(Json::Array(cells));
    }
    // Compare source vectors by exact f32 values, not engine-specific float
    // textual formatting. No ANN read or provider output is claimed.
    let normalize = |mut rows: Vec<Json>| {
        for row in &mut rows {
            if let Some(s) = row[5].as_str() {
                let vector: Vec<f32> = serde_json::from_str(s).unwrap();
                assert_eq!(vector.len(), 512);
                row[5] = json!(vector.into_iter().map(f32::to_bits).collect::<Vec<_>>());
            }
        }
        rows
    };
    let pg = normalize(pg);
    let native = normalize(native);
    assert_eq!(pg, native);
    (native_clock, native)
}

async fn exercise_common_document_workers(pool: Option<&PgPool>, ordinary_data: bool) {
    use crate::features::{
        chat_retrieval::{
            spawn_embedding_worker, spawn_native_document_data_worker, spawn_native_document_worker,
        },
        jobs::worker::{WorkerId, WorkerSupervisor},
        memory::embedding::{EMBEDDINGGEMMA2_MODEL_ID, EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX},
    };
    use axum::{Json as AxumJson, Router, routing::post};
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("common-document-worker.db");
    prepare_v2(&path).await;
    let repo = Arc::new(open_v2(&path).await);
    let calls = Arc::new(Mutex::new(Vec::<Vec<String>>::new()));
    let observed = calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new().route(
        "/embed",
        post(move |AxumJson(body): AxumJson<Json>| {
            let observed = observed.clone();
            async move {
                assert_eq!(body["truncate"], true);
                let inputs: Vec<String> = serde_json::from_value(body["inputs"].clone()).unwrap();
                let n = inputs.len();
                observed.lock().unwrap().push(inputs);
                AxumJson(json!(vec![vec![0.125_f32; 512]; n]))
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.discussion_chat_id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.chat_retrieval_embedding_batch_size = 1;
    cfg.chat_retrieval_embedding_poll_sec = 1;
    cfg.chat_retrieval_embedding_timeout_sec = 3;
    cfg.chat_retrieval_embedding_url = format!("http://{addr}");
    let mut native_workers = WorkerSupervisor::new();
    for invalid in 0..5 {
        let mut bad = cfg.clone();
        match invalid {
            0 => bad.chat_retrieval_embeddings_enabled = false,
            1 => bad.discussion_chat_id = CHAT - 1,
            2 => bad.chat_retrieval_embedding_model = "different-model".into(),
            3 => bad.chat_retrieval_embedding_document_prefix = "other-prefix".into(),
            _ => bad.chat_retrieval_embedding_url = "http://192.0.2.1:1234".into(),
        }
        assert!(
            spawn_native_document_worker(&mut native_workers, repo.clone(), Arc::new(bad)).is_err()
        );
        assert_eq!(
            native_workers.registered_count(WorkerId::ChatRetrievalEmbedding),
            0
        );
    }
    assert!(calls.lock().unwrap().is_empty());
    let msg = fixture(801, None, Some("synthetic document worker"));
    if let Some(pg) = pool {
        sqlx::query("UPDATE telegram_gemma2_claim_clock SET generation=$1 WHERE singleton=1")
            .bind(FLOOR)
            .execute(pg)
            .await
            .unwrap();
        both(pg, &repo, &msg, &cfg).await;
    } else {
        repo.persist_incoming(&msg, &cfg, None).await.unwrap();
    }
    let cfg = Arc::new(cfg);
    if ordinary_data {
        let conn = repo.connect().unwrap();
        conn.execute("CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait')",()).await.unwrap();
        conn.execute(
            "CREATE TABLE additional_native_worker_data (id INTEGER PRIMARY KEY)",
            (),
        )
        .await
        .unwrap();
        drop(conn);
        assert!(
            OrdinaryGemma2QueueData::bind(repo.db.clone(), &cfg, MSG_FLOOR, FLOOR + 1)
                .await
                .is_err()
        );
        let data = Arc::new(
            OrdinaryGemma2QueueData::bind(repo.db.clone(), &cfg, MSG_FLOOR, FLOOR)
                .await
                .unwrap(),
        );
        spawn_native_document_data_worker(&mut native_workers, data.clone(), cfg.clone()).unwrap();
        assert!(spawn_native_document_data_worker(&mut native_workers, data, cfg.clone()).is_err());
    } else {
        spawn_native_document_worker(&mut native_workers, repo.clone(), cfg.clone()).unwrap();
    }
    assert_eq!(
        native_workers.registered_count(WorkerId::ChatRetrievalEmbedding),
        1
    );
    let mut pg_workers = WorkerSupervisor::new();
    if let Some(pg) = pool {
        spawn_embedding_worker(&mut pg_workers, pg.clone(), cfg.clone());
        assert_eq!(
            pg_workers.registered_count(WorkerId::ChatRetrievalEmbedding),
            1
        );
    }
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let conn = repo.connect().unwrap();
            let mut rows = conn.query("SELECT status FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=801", (CHAT,)).await.unwrap();
            let state = rows.next().await.unwrap().unwrap().get::<String>(0).unwrap();
            let pg_ready = if let Some(pg) = pool {
                sqlx::query_scalar::<_, String>("SELECT status FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 AND message_id=801").bind(CHAT).fetch_one(pg).await.unwrap() == "ready"
            } else { true };
            if state == "ready" && pg_ready { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("both ordinary workers must finalize the synthetic document");
    tokio::time::timeout(Duration::from_secs(2), async {
        native_workers.shutdown_and_drain().await;
        pg_workers.shutdown_and_drain().await;
    })
    .await
    .expect("document workers must drain promptly");
    let conn = repo.connect().unwrap();
    let mut rows = conn.query("SELECT status,attempts,claim_generation,embedding,embedding_model FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=801", (CHAT,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "ready");
    assert_eq!(row.get::<i64>(1).unwrap(), 1);
    assert_eq!(row.get::<i64>(2).unwrap(), FLOOR + 1);
    let embedding: Vec<f32> = serde_json::from_str(&row.get::<String>(3).unwrap()).unwrap();
    assert_eq!(embedding, vec![0.125_f32; 512]);
    assert_eq!(row.get::<String>(4).unwrap(), EMBEDDINGGEMMA2_MODEL_ID);
    drop(rows);
    if let Some(pg) = pool {
        assert_eq!(compare(pg, &repo).await.0, FLOOR + 1);
    }
    let expected = vec![format!(
        "{EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX}synthetic document worker"
    )];
    assert_eq!(
        *calls.lock().unwrap(),
        vec![expected; if pool.is_some() { 2 } else { 1 }]
    );
    server.abort();
}

#[tokio::test]
async fn ordinary_native_document_worker_uses_common_loop() {
    exercise_common_document_workers(None, false).await;
}

#[tokio::test]
async fn ordinary_native_document_data_worker_uses_common_loop() {
    exercise_common_document_workers(None, true).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn ordinary_document_worker_actual_pg_native_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert_eq!(url.scheme(), "postgres");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(url.path(), "/archive_mock_fixture");
    assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    let empty: bool =
        sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public')")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(empty, "fixture must be empty");
    crate::db::migrate(&pool).await.unwrap();
    exercise_common_document_workers(Some(&pool), true).await;
    pool.close().await;
}

#[cfg(feature = "search-turso")]
async fn exercise_native_semantic_shadow(pool: Option<&PgPool>) {
    use crate::features::chat_retrieval::RetrievalCandidate;
    use crate::features::memory::embedding::{EMBEDDINGGEMMA2_MODEL_ID, pgvector_literal};
    async fn pg_ready(pool: Option<&PgPool>, id: i32, vec: &[f32]) {
        if let Some(pg) = pool {
            let changed = sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET status='ready',embedding=$1::vector,embedding_model=$2 WHERE chat_id=$3 AND message_id=$4").bind(pgvector_literal(vec).unwrap()).bind(EMBEDDINGGEMMA2_MODEL_ID).bind(CHAT).bind(id).execute(pg).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
        }
    }
    async fn compare_pg(
        pool: Option<&PgPool>,
        got: &[RetrievalCandidate],
        query: &[f32],
        now: DateTime<Utc>,
        cutoff: DateTime<Utc>,
    ) {
        if let Some(pg) = pool {
            let expected: Vec<(i32,String,f64,f64)> = sqlx::query_as("SELECT m.message_id,m.text,(1.0-(e.embedding <=> $1::vector))::double precision,(extract(epoch from ($2::timestamptz-m.created_at))/86400.0)::double precision FROM telegram_messages m JOIN telegram_message_embeddings_gemma2 e ON e.chat_id=m.chat_id AND e.message_id=m.message_id AND e.status='ready' LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=$3 AND m.created_at>=$4 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL AND m.is_automatic_forward=false AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,false)=false AND e.embedding IS NOT NULL ORDER BY e.embedding <=> $1::vector,m.created_at DESC,m.message_id DESC LIMIT 12").bind(pgvector_literal(query).unwrap()).bind(now).bind(CHAT).bind(cutoff).fetch_all(pg).await.unwrap();
            assert_eq!(
                got.iter()
                    .map(|r| (
                        r.message_id,
                        r.text.clone(),
                        r.semantic_score,
                        r.freshness_score
                    ))
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("semantic-shadow.db");
    prepare_v2(&path).await;
    let repo = open_v2(&path).await;
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.discussion_chat_id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.chat_retrieval_shadow_enabled = true;
    let now = DateTime::from_timestamp(1700000000, 0).unwrap();
    let cutoff = now - chrono::Duration::days(cfg.chat_retrieval_window_days);
    let basis = |x: f32, y: f32| {
        let mut v = vec![0.0; 512];
        v[0] = x;
        v[1] = y;
        v
    };
    let query = basis(1.0, 0.0);
    for id in 1..=8 {
        let msg = fixture(id, None, Some("synthetic vector"));
        repo.persist_incoming(&msg, &cfg, None).await.unwrap();
        if let Some(pg) = pool {
            save_telegram_message(pg, &msg, &cfg).await.unwrap();
        }
    }
    let jobs = repo.claim_gemma2_jobs(64).await.unwrap();
    assert_eq!(jobs.len(), 8);
    for job in &jobs {
        if job.message_id == 8 {
            continue;
        } // processing, not visible
        let vector = match job.message_id {
            2 => basis(0.0, 1.0),
            3 => basis(-1.0, 0.0),
            _ => query.clone(),
        };
        assert_eq!(
            repo.mark_gemma2_ready(job, &vector, EMBEDDINGGEMMA2_MODEL_ID)
                .await
                .unwrap(),
            CasResult::Applied
        );
        pg_ready(pool, job.message_id, &vector).await;
    }
    let conn = repo.connect().unwrap();
    // Each archive writer stamps ingestion independently. Pin fixture time in
    // both stores before comparing numeric scores and timestamp ties.
    conn.execute(
        "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2",
        (time_text(now), CHAT),
    )
    .await
    .unwrap();
    if let Some(pg) = pool {
        sqlx::query("UPDATE telegram_messages SET created_at=$1 WHERE chat_id=$2")
            .bind(now)
            .bind(CHAT)
            .execute(pg)
            .await
            .unwrap();
    }
    conn.execute(
        "UPDATE telegram_messages SET deleted_by_bot_at=?1 WHERE chat_id=?2 AND message_id=4",
        (time_text(now), CHAT),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_messages SET spam_marked_at=?1 WHERE chat_id=?2 AND message_id=5",
        (time_text(now), CHAT),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_messages SET is_automatic_forward=1 WHERE chat_id=?1 AND message_id=6",
        (CHAT,),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id=7",
        (time_text(cutoff - chrono::Duration::microseconds(1)), CHAT),
    )
    .await
    .unwrap();
    if let Some(pg) = pool {
        sqlx::query("UPDATE telegram_messages SET deleted_by_bot_at=CASE WHEN message_id=4 THEN $1 ELSE deleted_by_bot_at END,spam_marked_at=CASE WHEN message_id=5 THEN $1 ELSE spam_marked_at END,is_automatic_forward=CASE WHEN message_id=6 THEN true ELSE is_automatic_forward END,created_at=CASE WHEN message_id=7 THEN $2 ELSE created_at END WHERE chat_id=$3 AND message_id BETWEEN 4 AND 7").bind(now).bind(cutoff-chrono::Duration::microseconds(1)).bind(CHAT).execute(pg).await.unwrap();
    }
    let candidates = repo
        .semantic_shadow_candidates(CHAT, &cfg, &query, now)
        .await
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|r| (r.message_id, r.semantic_score))
            .collect::<Vec<_>>(),
        [(1, 1.0), (2, 0.0), (3, -1.0)]
    );
    assert!(
        candidates.iter().all(|r| r.text == "synthetic vector"
            && r.lexical_score == 0.0
            && r.exact_score == 0.0)
    );
    compare_pg(pool, &candidates, &query, now, cutoff).await;
    // Populate ties beyond the cap. Equal timestamp and distance retain newest IDs.
    for id in 9..=22 {
        let msg = fixture(id, None, Some("synthetic tie"));
        repo.persist_incoming(&msg, &cfg, None).await.unwrap();
        if let Some(pg) = pool {
            save_telegram_message(pg, &msg, &cfg).await.unwrap();
        }
    }
    conn.execute("UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id BETWEEN 9 AND 22",(time_text(now),CHAT)).await.unwrap();
    if let Some(pg) = pool {
        sqlx::query("UPDATE telegram_messages SET created_at=$1 WHERE chat_id=$2 AND message_id BETWEEN 9 AND 22").bind(now).bind(CHAT).execute(pg).await.unwrap();
    }
    let jobs = repo.claim_gemma2_jobs(64).await.unwrap();
    assert_eq!(jobs.len(), 14);
    for job in &jobs {
        assert_eq!(
            repo.mark_gemma2_ready(job, &query, EMBEDDINGGEMMA2_MODEL_ID)
                .await
                .unwrap(),
            CasResult::Applied
        );
        pg_ready(pool, job.message_id, &query).await;
    }
    let candidates = repo
        .semantic_shadow_candidates(CHAT, &cfg, &query, now)
        .await
        .unwrap();
    assert_eq!(
        candidates.iter().map(|r| r.message_id).collect::<Vec<_>>(),
        (11..=22).rev().collect::<Vec<_>>()
    );
    compare_pg(pool, &candidates, &query, now, cutoff).await;
    assert!(
        repo.semantic_shadow_candidates(CHAT + 1, &cfg, &query, now)
            .await
            .is_err()
    );
    assert!(
        repo.semantic_shadow_candidates(CHAT, &cfg, &[0.0; 512], now)
            .await
            .is_err()
    );
    assert!(
        repo.semantic_shadow_candidates(CHAT, &cfg, &[1.0; 511], now)
            .await
            .is_err()
    );
    // An incompatible embedding outside the winning top-K is still rejected.
    conn.execute("UPDATE telegram_message_embeddings_gemma2 SET embedding_model='different' WHERE chat_id=?1 AND message_id=1", (CHAT,)).await.unwrap();
    assert!(
        repo.semantic_shadow_candidates(CHAT, &cfg, &query, now)
            .await
            .is_err()
    );
}

#[cfg(feature = "search-turso")]
#[tokio::test]
async fn ordinary_native_semantic_shadow_reads_ready_scoped_vectors() {
    exercise_native_semantic_shadow(None).await;
}

#[cfg(feature = "search-turso")]
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn ordinary_semantic_shadow_actual_pg_native_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert_eq!(url.scheme(), "postgres");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(url.path(), "/archive_mock_fixture");
    assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    let empty: bool =
        sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public')")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(empty, "fixture must be empty");
    crate::db::migrate(&pool).await.unwrap();
    exercise_native_semantic_shadow(Some(&pool)).await;
    pool.close().await;
}

/// Authored local queue shape only: not an imported receipt, revision
/// activation, runtime startup, provider or real-corpus qualification.
#[tokio::test]
async fn native_gemma2_legacy_ready_zero_clock_first_claim_reopen() {
    use crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID;
    async fn clock(repo: &TursoArchiveRepository) -> i64 {
        let conn = repo.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
                (),
            )
            .await
            .unwrap();
        let value = rows.next().await.unwrap().unwrap().get(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        value
    }
    async fn row(repo: &TursoArchiveRepository, id: i32) -> Vec<Json> {
        let conn = repo.connect().unwrap();
        let mut rows = conn.query("SELECT status,claim_generation,attempts,embedding,embedding_model,processing_started_at,lease_expires_at,error_kind,created_at,updated_at,next_attempt_at,lease_reclaim_count FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=?",(CHAT,i64::from(id))).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let values = (0..row.column_count())
            .map(|i| match row.get_value(i).unwrap() {
                Value::Null => Json::Null,
                Value::Integer(v) => json!(v),
                Value::Text(v) => json!(v),
                _ => panic!("unexpected synthetic Gemma2 value"),
            })
            .collect();
        assert!(rows.next().await.unwrap().is_none());
        values
    }
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("legacy-gemma-zero.db");
    prepare_v2_at(&path, 0).await;
    let repo = open_v2_at(&path, 0).await;
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    for id in [801, 802] {
        repo.persist_incoming(&fixture(id, None, Some("legacy source")), &cfg, None)
            .await
            .unwrap();
    }
    // Author the pre-generation state in this synthetic fixture. No worker
    // claim ever yields zero and no migration witness is constructed.
    let literal = serde_json::to_string(&vec![0.125_f32; 512]).unwrap();
    repo.connect().unwrap().execute("UPDATE telegram_message_embeddings_gemma2 SET status='ready',embedding=?1,embedding_model=?2,attempts=1 WHERE chat_id=?3",(literal.as_str(),EMBEDDINGGEMMA2_MODEL_ID,CHAT)).await.unwrap();
    let retained = row(&repo, 801).await;
    let other = row(&repo, 802).await;
    assert_eq!(
        (&retained[0], &retained[1], &retained[3], &retained[4]),
        (
            &json!("ready"),
            &json!(0),
            &json!(literal),
            &json!(EMBEDDINGGEMMA2_MODEL_ID)
        )
    );
    assert_eq!(clock(&repo).await, 0);
    drop(repo);
    let repo = open_v2_at(&path, 0).await;
    assert!(repo.claim_gemma2_jobs(64).await.unwrap().is_empty());
    assert_eq!(clock(&repo).await, 0);
    assert_eq!(row(&repo, 801).await, retained);
    assert_eq!(row(&repo, 802).await, other);
    // First new event allocates +1 without modifying either ready-zero row.
    repo.persist_incoming(&fixture(803, None, Some("fresh source")), &cfg, None)
        .await
        .unwrap();
    let mut fresh = repo.claim_gemma2_jobs(1).await.unwrap().pop().unwrap();
    assert_eq!((fresh.message_id, fresh.claim_generation), (803, 1));
    fresh.claim_generation = 0;
    assert_eq!(
        repo.mark_gemma2_ready(&fresh, &vec![0.25; 512], EMBEDDINGGEMMA2_MODEL_ID)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    fresh.claim_generation = 1;
    assert_eq!(
        repo.mark_gemma2_ready(&fresh, &vec![0.25; 512], EMBEDDINGGEMMA2_MODEL_ID)
            .await
            .unwrap(),
        CasResult::Applied
    );
    let fresh_ready = row(&repo, 803).await;
    assert_eq!(row(&repo, 801).await, retained);
    assert_eq!(row(&repo, 802).await, other);
    // Accepted edit revokes only its own old vector in the archive commit;
    // it becomes pending and no longer joins the ready-vector relation.
    repo.persist_incoming(
        &fixture(801, Some(1700000010), Some("edited source")),
        &cfg,
        None,
    )
    .await
    .unwrap();
    let pending = row(&repo, 801).await;
    assert_eq!(
        (&pending[0], &pending[1], &pending[3], &pending[4]),
        (&json!("pending"), &json!(0), &Json::Null, &Json::Null)
    );
    assert_eq!(row(&repo, 802).await, other);
    assert_eq!(row(&repo, 803).await, fresh_ready);
    let edited = repo.claim_gemma2_jobs(1).await.unwrap().pop().unwrap();
    assert_eq!(
        (
            edited.message_id,
            edited.claim_generation,
            edited.text.as_str()
        ),
        (801, 2, "edited source")
    );
    let processing = row(&repo, 801).await;
    drop(repo);
    let repo = open_v2_at(&path, 0).await;
    assert_eq!(clock(&repo).await, 2);
    assert_eq!(row(&repo, 801).await, processing);
    assert_eq!(
        repo.mark_gemma2_ready(&edited, &vec![0.5; 512], EMBEDDINGGEMMA2_MODEL_ID)
            .await
            .unwrap(),
        CasResult::Applied
    );
    let edited_ready = row(&repo, 801).await;
    assert_eq!(
        (&edited_ready[0], &edited_ready[1], &edited_ready[4]),
        (&json!("ready"), &json!(2), &json!(EMBEDDINGGEMMA2_MODEL_ID))
    );
    assert_eq!(
        serde_json::from_str::<Vec<f32>>(edited_ready[3].as_str().unwrap()).unwrap(),
        vec![0.5; 512]
    );
    assert!(repo.claim_gemma2_jobs(64).await.unwrap().is_empty());
    drop(repo);
    let repo = open_v2_at(&path, 0).await;
    assert_eq!(clock(&repo).await, 2);
    assert_eq!(row(&repo, 801).await, edited_ready);
    assert_eq!(row(&repo, 802).await, other);
    assert_eq!(row(&repo, 803).await, fresh_ready);
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn native_gemma2_generation_worker_actual_pg_lifecycle_differential() {
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&ds).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "fresh test DB only");
    sqlx::query("UPDATE telegram_gemma2_claim_clock SET generation=$1 WHERE singleton=1")
        .bind(FLOOR)
        .execute(&pool)
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("gemma-worker.db");
    prepare_v2(&path).await;
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err(),
        "ordinary selector must not open new worker schema"
    );
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    assert!(
        TursoArchiveRepository::from_database_with_derived(
            db.clone(),
            CHAT,
            MSG_FLOOR,
            EDIT_FLOOR,
            0
        )
        .await
        .is_err(),
        "old revision schema cannot accept new worker clock"
    );
    assert!(
        TursoArchiveRepository::from_database_with_gemma2_worker(
            db,
            CHAT,
            MSG_FLOOR,
            EDIT_FLOOR,
            0,
            FLOOR + 1
        )
        .await
        .is_err(),
        "clock below audited source floor rejected"
    );
    let repo = open_v2(&path).await;
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    both(
        &pool,
        &repo,
        &fixture(801, None, Some("same wording")),
        &cfg,
    )
    .await;
    let (old_pg, old_native) = claim(&pool, &repo).await;
    assert_eq!((old_pg.attempts, old_pg.claim_generation), (1, FLOOR + 1));
    both(
        &pool,
        &repo,
        &fixture(801, Some(1700000010), Some("intermediate")),
        &cfg,
    )
    .await;
    both(
        &pool,
        &repo,
        &fixture(801, Some(1700000020), Some("same wording")),
        &cfg,
    )
    .await;
    let (current_pg, current_native) = claim(&pool, &repo).await;
    assert_eq!(
        (current_pg.attempts, current_pg.claim_generation),
        (1, FLOOR + 2)
    );
    assert_eq!(
        mark_embedding_ready(&pool, &old_pg, &vec![0.125; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_ready(&old_native, &vec![0.125; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_embedding_failed(&pool, &old_pg, "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_failed(&old_native, "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    compare(&pool, &repo).await;
    // The generation and exact source revision survive worker/repository restart.
    drop(repo);
    let repo = open_v2(&path).await;
    assert_eq!(
        mark_embedding_ready(&pool, &current_pg, &vec![0.25; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_ready(&current_native, &vec![0.25; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let (_, state) = compare(&pool, &repo).await;
    assert_eq!(state[0][1], "ready");
    assert_eq!(state[0][6], "fixture-ready");
    both(
        &pool,
        &repo,
        &fixture(802, None, Some("retry fixture")),
        &cfg,
    )
    .await;
    let (retry_pg, retry_native) = claim(&pool, &repo).await;
    assert_eq!(
        mark_embedding_failed(&pool, &retry_pg, "fixture_retry")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_failed(&retry_native, "fixture_retry")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let (_, state) = compare(&pool, &repo).await;
    assert_eq!(state[1][1], "retry_wait");
    assert_eq!(state[1][2], 1);
    let pg_delay:i64=sqlx::query_scalar("SELECT extract(epoch from (next_attempt_at-updated_at))::bigint FROM telegram_message_embeddings_gemma2 WHERE message_id=802").fetch_one(&pool).await.unwrap();
    assert_eq!(pg_delay, 15);
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT next_attempt_at,updated_at FROM telegram_message_embeddings_gemma2 WHERE message_id=802",()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (parse_time(&row.get::<String>(0).unwrap()).unwrap()
            - parse_time(&row.get::<String>(1).unwrap()).unwrap())
        .num_seconds(),
        15
    );
    drop(rows);
    sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=now()-interval '1 second' WHERE message_id=802").execute(&pool).await.unwrap();
    conn.execute(
        "UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=? WHERE message_id=802",
        (time_text(Utc::now() - chrono::Duration::seconds(1)),),
    )
    .await
    .unwrap();
    drop(conn);
    let (claim2_pg, claim2_native) = claim(&pool, &repo).await;
    assert_eq!(claim2_pg.attempts, 2);
    sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET lease_expires_at=now()-interval '1 second' WHERE message_id=802").execute(&pool).await.unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_message_embeddings_gemma2 SET lease_expires_at=? WHERE message_id=802",
            (time_text(Utc::now() - chrono::Duration::seconds(1)),),
        )
        .await
        .unwrap();
    let (claim3_pg, claim3_native) = claim(&pool, &repo).await;
    assert_eq!(claim3_pg.attempts, 3);
    assert_eq!(
        mark_embedding_failed(&pool, &claim2_pg, "stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_failed(&claim2_native, "stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_embedding_ready(&pool, &claim3_pg, &vec![0.5; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_ready(&claim3_native, &vec![0.5; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let (_, state) = compare(&pool, &repo).await;
    assert_eq!(state[1][3], 1);
    both(&pool, &repo, &fixture(803, None, Some("old source")), &cfg).await;
    let (owned_pg, owned_native) = claim(&pool, &repo).await;
    both(
        &pool,
        &repo,
        &fixture(803, None, Some("changed source")),
        &cfg,
    )
    .await;
    assert_eq!(
        mark_embedding_ready(&pool, &owned_pg, &vec![0.125; 512], "stale")
            .await
            .unwrap(),
        CasResult::Stale
    );
    assert_eq!(
        repo.mark_gemma2_ready(&owned_native, &vec![0.125; 512], "stale")
            .await
            .unwrap(),
        CasResult::Stale
    );
    let (_, state) = compare(&pool, &repo).await;
    assert_eq!(state[2][1], "pending");
    let (visible_pg, visible_native) = claim(&pool, &repo).await;
    crate::db::telegram::mark_message_deleted_by_bot(&pool, CHAT, 803, Some(7002), Some("fixture"))
        .await
        .unwrap();
    repo.mark_message_deleted_by_bot_for_test(CHAT, 803, Some(7002), Some("fixture"))
        .await
        .unwrap();
    let pg: (Option<i64>, Option<String>, bool) = sqlx::query_as("SELECT deleted_by_bot_actor_id,deleted_by_bot_reason,deleted_by_bot_at=updated_at FROM telegram_messages WHERE chat_id=$1 AND message_id=803").bind(CHAT).fetch_one(&pool).await.unwrap();
    let conn = repo.connect().unwrap();
    let mut rows = conn.query("SELECT deleted_by_bot_actor_id,deleted_by_bot_reason,deleted_by_bot_at=updated_at FROM telegram_messages WHERE chat_id=? AND message_id=803", (CHAT,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(
        pg,
        (
            row.get::<Option<i64>>(0).unwrap(),
            row.get::<Option<String>>(1).unwrap(),
            row.get::<i64>(2).unwrap() == 1
        )
    );
    assert_eq!(pg, (Some(7002), Some("fixture".into()), true));
    drop(rows);
    drop(conn);
    assert_eq!(
        mark_embedding_failed(&pool, &visible_pg, "stale")
            .await
            .unwrap(),
        CasResult::Stale
    );
    assert_eq!(
        repo.mark_gemma2_failed(&visible_native, "stale")
            .await
            .unwrap(),
        CasResult::Stale
    );
    let before = compare(&pool, &repo).await;
    assert_eq!(before.1[2][1], "ignored");
    assert!(claim_embedding_jobs(&pool, 64).await.unwrap().is_empty());
    assert!(repo.claim_gemma2_jobs(64).await.unwrap().is_empty());
    assert_eq!(
        compare(&pool, &repo).await,
        before,
        "idle poll cannot mutate clock"
    );
    for id in [804, 805] {
        both(
            &pool,
            &repo,
            &fixture(id, None, Some("overflow fixture")),
            &cfg,
        )
        .await;
    }
    sqlx::query("UPDATE telegram_gemma2_claim_clock SET generation=$1 WHERE singleton=1")
        .bind(i64::MAX - 1)
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_gemma2_claim_clock SET generation=? WHERE singleton=1",
            (i64::MAX - 1,),
        )
        .await
        .unwrap();
    let before = compare(&pool, &repo).await;
    assert!(claim_embedding_jobs(&pool, 2).await.is_err());
    assert!(repo.claim_gemma2_jobs(2).await.is_err());
    assert_eq!(
        compare(&pool, &repo).await,
        before,
        "checked range allocation must roll back whole claim"
    );
}

/// The independent source migration produces this exact subset on PG16.14.
/// This test never opens or changes the immutable artifact itself.
#[tokio::test]
#[ignore = "requires copied synthetic selected20 artifact and independently seeded local PG16 fixture"]
async fn native_gemma2_imported_selected20_actual_pg_lifecycle() {
    const C: i64 = -1004242;
    const SOURCE_CLOCK: i64 = 11;
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&ds).await.unwrap();
    let version: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version, "160014");
    // The pinned baseline migrator and exact generated source fixture were
    // executed independently, including the additive Gemma migration.
    // Do not change the source journal or migrate again.
    let original = std::path::PathBuf::from(std::env::var_os("TEST_TURSO_GEMMA2_V2_PATH").unwrap());
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("imported-gemma.db");
    std::fs::copy(&original, &path).unwrap();
    let wal = |p: &Path| std::path::PathBuf::from(format!("{}-wal", p.display()));
    std::fs::copy(wal(&original), wal(&path)).unwrap();
    assert!(!std::path::PathBuf::from(format!("{}-shm", original.display())).exists());
    async fn open_import(path: &Path, floor: i64) -> anyhow::Result<TursoArchiveRepository> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        TursoArchiveRepository::from_database_with_gemma2_worker(db, C, 17, 3, 5, floor).await
    }
    assert!(
        open_import(&path, SOURCE_CLOCK + 1).await.is_err(),
        "below audited source clock must refuse"
    );
    let repo = open_import(&path, SOURCE_CLOCK).await.unwrap();
    let initial = compare_in_chat(&pool, &repo, C).await;
    assert_eq!(initial.0, SOURCE_CLOCK);
    assert_eq!(initial.1.len(), 3);
    assert_eq!(
        (
            initial.1[0][0].clone(),
            initial.1[0][1].clone(),
            initial.1[0][4].clone()
        ),
        (json!(201), json!("ready"), json!(0))
    );
    assert_eq!(
        (
            initial.1[1][0].clone(),
            initial.1[1][1].clone(),
            initial.1[1][4].clone()
        ),
        (json!(203), json!("retry_wait"), json!(7))
    );
    assert_eq!(
        (
            initial.1[2][0].clone(),
            initial.1[2][1].clone(),
            initial.1[2][4].clone()
        ),
        (json!(207), json!("processing"), json!(0))
    );
    let (legacy_text,legacy_raw,legacy_edit):(String,String,Option<DateTime<Utc>>)=sqlx::query_as("SELECT text,raw_json::text,edited_at FROM telegram_messages WHERE chat_id=$1 AND message_id=207").bind(C).fetch_one(&pool).await.unwrap();
    let legacy = EmbeddingJob {
        chat_id: C,
        message_id: 207,
        text: legacy_text,
        attempts: 3,
        claim_generation: 0,
        revision_raw: legacy_raw,
        revision_edited_at: legacy_edit,
    };
    // A generation-zero legacy claim cannot finish under the protected
    // runtime even before expiry/reclaim; no guessed old owner.
    assert_eq!(
        mark_embedding_failed(&pool, &legacy, "legacy")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_failed(&legacy, "legacy").await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(compare_in_chat(&pool, &repo, C).await, initial);

    let (old_pg, old_native) = claim(&pool, &repo).await;
    assert_eq!(
        (
            old_pg.chat_id,
            old_pg.message_id,
            old_pg.attempts,
            old_pg.claim_generation
        ),
        (C, 203, 3, 12)
    );
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.community.moderation.qr_evidence_enabled = false;
    // Unified fixture's imported row203 intentionally has minimal legacy
    // raw_json and actual archived text, not the QR19 typed photo fixture.
    let (source_text, source_raw, source_user): (String, Json, i64) = sqlx::query_as(
        "SELECT text,raw_json,user_id FROM telegram_messages WHERE chat_id=$1 AND message_id=203",
    )
    .bind(C)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (source_text.as_str(), source_raw, source_user),
        ("synthetic pending", json!({}), 7002)
    );
    for (date, body) in [
        (1767225900, "synthetic changed text"),
        (1767225901, "synthetic pending"),
    ] {
        let wire = json!({"message_id":203,"date":1767225602,"edit_date":date,"chat":{"id":C,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"text":body});
        let message: Message = serde_json::from_value(wire).unwrap();
        both(&pool, &repo, &message, &cfg).await;
    }
    let (fresh_pg, fresh_native) = claim(&pool, &repo).await;
    assert_eq!(
        (
            fresh_pg.message_id,
            fresh_pg.attempts,
            fresh_pg.claim_generation
        ),
        (203, 1, 13)
    );
    assert_eq!(
        mark_embedding_ready(&pool, &old_pg, &vec![0.125; 512], "old")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_ready(&old_native, &vec![0.125; 512], "old")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_embedding_failed(&pool, &old_pg, "old").await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_failed(&old_native, "old").await.unwrap(),
        CasResult::LeaseLost
    );
    let held = compare_in_chat(&pool, &repo, C).await;
    drop(repo);
    let repo = open_import(&path, SOURCE_CLOCK).await.unwrap();
    assert_eq!(compare_in_chat(&pool, &repo, C).await, held);
    assert_eq!(
        mark_embedding_ready(&pool, &fresh_pg, &vec![0.5; 512], "fixture-current")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_ready(&fresh_native, &vec![0.5; 512], "fixture-current")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let (legacy_pg, legacy_native) = claim(&pool, &repo).await;
    assert_eq!(
        (
            legacy_pg.message_id,
            legacy_pg.attempts,
            legacy_pg.claim_generation
        ),
        (207, 4, 14)
    );
    assert_eq!(
        mark_embedding_failed(&pool, &legacy, "legacy")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_failed(&legacy, "legacy").await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_embedding_ready(&pool, &legacy_pg, &vec![0.375; 512], "fixture-reclaimed")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_ready(&legacy_native, &vec![0.375; 512], "fixture-reclaimed")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let final_state = compare_in_chat(&pool, &repo, C).await;
    assert_eq!(final_state.0, 14);
    assert_eq!(
        final_state.1[0], initial.1[0],
        "ready vector201 and generation-zero source history untouched"
    );
    assert!(claim_embedding_jobs(&pool, 1).await.unwrap().is_empty());
    assert!(repo.claim_gemma2_jobs(1).await.unwrap().is_empty());
    assert_eq!(compare_in_chat(&pool, &repo, C).await, final_state);
    drop(repo);
    let repo = open_import(&path, SOURCE_CLOCK).await.unwrap();
    assert_eq!(compare_in_chat(&pool, &repo, C).await, final_state);
    eprintln!(
        "PASS imported selected20 source clock=11/max7, legacy gen0 refused then reclaimed, actual legacy text edited A-B-A, generation 12..14, exact vectors/history and restart"
    );
}

/// Test-only exact catalogue composition. Uses the existing independent
/// guard bits and repository writer transaction, not a new selected mode.
/// No observations, legacy/sticker tables, triggers, index or imported receipt.
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn native_gemma2_qr_shadow_one_owner_actual_pg_differential() {
    use super::derived_worker_lifecycle as qr;
    use crate::db::url_evidence::{self, QrUrlEvidence, QrUrlRelation};
    use std::collections::{BTreeMap, BTreeSet};
    async fn prepare_both(path: &Path) {
        prepare_v2(path).await;
        // Existing V2 owner prepares exactly the poll children before adding
        // the additional existing shadow queue; no admitted handle survives.
        drop(open_v2(path).await);
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(derived::NATIVE_URL_SHADOW_JOBS_DDL, ())
            .await
            .unwrap();
    }
    async fn catalogue(path: &Path) -> BTreeMap<(String, String), Vec<String>> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .read_only(true)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT type,name,sql FROM sqlite_schema WHERE sql IS NOT NULL",
                (),
            )
            .await
            .unwrap();
        let mut result = BTreeMap::new();
        while let Some(row) = rows.next().await.unwrap() {
            let key = (row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap());
            let ddl = row.get::<String>(2).unwrap();
            assert!(
                result
                    .insert(key, crate::db::turso_native::norm_ddl(&ddl))
                    .is_none()
            );
        }
        let mut expected = BTreeSet::new();
        for table in [
            "telegram_messages",
            "telegram_message_edits",
            "telegram_user_profiles",
            "telegram_username_aliases",
            "telegram_chat_users",
            "telegram_profile_refresh_intents",
            "post_comment_jobs",
            "telegram_message_url_evidence",
            "telegram_message_url_evidence_runs",
            "telegram_qr_scan_jobs",
            "telegram_message_embeddings_gemma2",
            "telegram_gemma2_claim_clock",
            "telegram_url_shadow_refresh_jobs",
            "telegram_poll_answers",
            "telegram_poll_inbox",
            "telegram_poll_option_events",
            "sqlite_sequence",
        ] {
            expected.insert(("table".to_owned(), table.to_owned()));
        }
        for table in [
            "telegram_messages",
            "telegram_message_edits",
            "post_comment_jobs",
            "telegram_qr_scan_jobs",
            "telegram_url_shadow_refresh_jobs",
        ] {
            expected.insert((
                "table".to_owned(),
                format!("__turso_internal_seq___turso_internal_autoincrement_{table}"),
            ));
        }
        expected.insert(("index".to_owned(), "telegram_poll_inbox_expiry".to_owned()));
        assert_eq!(
            result.keys().cloned().collect::<BTreeSet<_>>(),
            expected,
            "exact synthetic dual-worker catalogue only"
        );
        result
    }
    async fn open_both(
        path: &Path,
        reference: &BTreeMap<(String, String), Vec<String>>,
    ) -> TursoArchiveRepository {
        assert_eq!(&catalogue(path).await, reference);
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        TursoArchiveRepository::from_database_inner(
            db,
            CHAT,
            MSG_FLOOR,
            EDIT_FLOOR,
            Some(derived::DerivedRevisionEffects::with_both_workers_for_test(
                0, 0, FLOOR,
            )),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
        .unwrap()
    }
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&ds).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_messages")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("UPDATE telegram_gemma2_claim_clock SET generation=$1 WHERE singleton=1")
        .bind(FLOOR)
        .execute(&pool)
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let reference = tempfile::tempdir().unwrap();
    let path = tmp.path().join("dual-worker.db");
    let reference_path = reference.path().join("dual-worker.db");
    prepare_both(&path).await;
    prepare_both(&reference_path).await;
    let expected = catalogue(&reference_path).await;
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err()
    );
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    assert!(
        TursoArchiveRepository::from_database_with_qr_worker(
            db.clone(),
            CHAT,
            MSG_FLOOR,
            EDIT_FLOOR,
            0,
            0
        )
        .await
        .is_err()
    );
    assert!(
        TursoArchiveRepository::from_database_with_gemma2_worker(
            db, CHAT, MSG_FLOOR, EDIT_FLOOR, 0, FLOOR
        )
        .await
        .is_err()
    );
    let repo = open_both(&path, &expected).await;
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.community.moderation.qr_evidence_enabled = true;
    cfg.community.chats.get_mut("main").unwrap().moderation = true;
    let instance = cfg.community.instance.id.as_str();
    let urls = [QrUrlEvidence {
        target: "https://example.invalid/fixture".into(),
        relation: QrUrlRelation::External,
    }];
    both(
        &pool,
        &repo,
        &qr::photo(990, "dual-old", "prior text", None),
        &cfg,
    )
    .await;
    let (old_qr_pg, old_qr) = qr::claim(&pool, &repo).await;
    let (old_gemma_pg, old_gemma) = claim(&pool, &repo).await;
    both(
        &pool,
        &repo,
        &qr::photo(990, "dual-new", "new text", Some(1700000010)),
        &cfg,
    )
    .await;
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &old_qr_pg, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repo.complete_qr_scan_job(instance, &old_qr, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        mark_embedding_ready(&pool, &old_gemma_pg, &vec![0.125; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_ready(&old_gemma, &vec![0.125; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    qr::compare(&pool, &repo).await;
    compare(&pool, &repo).await;
    let (qr_pg, qr_job) = qr::claim(&pool, &repo).await;
    let (gemma_pg, gemma) = claim(&pool, &repo).await;
    assert_eq!(qr_job.file_unique_id, "dual-new");
    assert_eq!(gemma.claim_generation, FLOOR + 2);
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &qr_pg, &urls)
            .await
            .unwrap(),
        repo.complete_qr_scan_job(instance, &qr_job, &urls)
            .await
            .unwrap()
    );
    let (shadow_pg, shadow) = qr::claim_shadow_both(&pool, &repo, instance).await;
    url_evidence::finish_url_shadow_refresh_job(&pool, &shadow_pg, Some("fixture_retry"))
        .await
        .unwrap();
    repo.fail_url_shadow_refresh_job(instance, &shadow, "fixture_retry")
        .await
        .unwrap();
    assert_eq!(
        mark_embedding_failed(&pool, &gemma_pg, "fixture_retry")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_failed(&gemma, "fixture_retry")
            .await
            .unwrap(),
        CasResult::Applied
    );
    qr::compare(&pool, &repo).await;
    compare(&pool, &repo).await;
    // Synthetic deadline control only; actual typed claim/reclaim/fail APIs
    // make every state transition. No artificial success or receipt.
    let past = time_text(Utc::now() - chrono::Duration::seconds(1));
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET retry_at=now()-interval '1 second' WHERE id=$1").bind(shadow_pg.id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=now()-interval '1 second' WHERE message_id=990").execute(&pool).await.unwrap();
    let conn = repo.connect().unwrap();
    conn.execute(
        "UPDATE telegram_url_shadow_refresh_jobs SET retry_at=? WHERE id=?",
        (past.as_str(), shadow.id),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=? WHERE message_id=990",
        (past.as_str(),),
    )
    .await
    .unwrap();
    drop(conn);
    let (shadow_pg2, shadow2) = qr::claim_shadow_both(&pool, &repo, instance).await;
    let (gemma_pg2, gemma2) = claim(&pool, &repo).await;
    assert_eq!(gemma2.claim_generation, FLOOR + 3);
    assert_eq!(shadow2.lease_generation, 2);
    drop(repo);
    let repo = open_both(&path, &expected).await;
    // Reclaimed generations fence earlier jobs after reopen.
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(shadow_pg2.id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET lease_expires_at=now()-interval '1 second' WHERE message_id=990").execute(&pool).await.unwrap();
    let conn = repo.connect().unwrap();
    conn.execute(
        "UPDATE telegram_url_shadow_refresh_jobs SET lease_expires_at=? WHERE id=?",
        (past.as_str(), shadow2.id),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_message_embeddings_gemma2 SET lease_expires_at=? WHERE message_id=990",
        (past.as_str(),),
    )
    .await
    .unwrap();
    drop(conn);
    let (shadow_pg3, shadow3) = qr::claim_shadow_both(&pool, &repo, instance).await;
    let (gemma_pg3, gemma3) = claim(&pool, &repo).await;
    assert_eq!(shadow3.lease_generation, 3);
    assert_eq!(gemma3.claim_generation, FLOOR + 4);
    assert!(
        url_evidence::finish_url_shadow_refresh_job(&pool, &shadow_pg2, Some("stale"))
            .await
            .is_err()
    );
    assert!(
        repo.fail_url_shadow_refresh_job(instance, &shadow2, "stale")
            .await
            .is_err()
    );
    assert_eq!(
        mark_embedding_ready(&pool, &gemma_pg2, &vec![0.25; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        repo.mark_gemma2_ready(&gemma2, &vec![0.25; 512], "fixture-stale")
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_embedding_ready(&pool, &gemma_pg3, &vec![0.5; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        repo.mark_gemma2_ready(&gemma3, &vec![0.5; 512], "fixture-ready")
            .await
            .unwrap(),
        CasResult::Applied
    );
    url_evidence::finish_url_shadow_refresh_job(&pool, &shadow_pg3, Some("fixture_retry"))
        .await
        .unwrap();
    repo.fail_url_shadow_refresh_job(instance, &shadow3, "fixture_retry")
        .await
        .unwrap();
    let (clock, gemma_rows) = compare(&pool, &repo).await;
    assert_eq!(clock, FLOOR + 4);
    assert_eq!(gemma_rows[0][1], "ready");
    let queue_state = qr::compare(&pool, &repo).await;
    assert_eq!(queue_state.3.len(), 1);
    assert_eq!(queue_state.3[0][3], "pending");
    drop(repo);
    let repo = open_both(&path, &expected).await;
    assert_eq!(compare(&pool, &repo).await, (clock, gemma_rows));
    assert_eq!(qr::compare(&pool, &repo).await, queue_state);
    assert!(repo.claim_gemma2_jobs(1).await.unwrap().is_empty());
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    drop(repo);
    assert_eq!(catalogue(&path).await, expected);
}
