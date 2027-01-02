//! Actual PostgreSQL archive writer versus staged native derived transaction.
//! No QR scan, embedding provider, moderation worker or live search index.
use super::*;
use crate::db::url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL};
use serde_json::Value as Json;
const QR_FLOOR: i64 = 3;
const BOT: i64 = 123456;

fn photo(id: i32, unique: &str, caption: &str, edit: Option<i64>) -> Message {
    let mut wire = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":9876543210_u64,"is_bot":false,"first_name":"Fixture","username":"fixture_user"},
        "photo":[{"file_id":format!("file-{unique}"),"file_unique_id":unique,"width":10,"height":10}],"caption":caption});
    if let Some(ts) = edit {
        wire["edit_date"] = json!(ts);
    }
    serde_json::from_value(wire).unwrap()
}
fn bot_text(id: i32, caption: &str, edit: Option<i64>) -> Message {
    let mut wire = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":BOT,"is_bot":true,"first_name":"Fixture Bot"},"text":caption});
    if let Some(ts) = edit {
        wire["edit_date"] = json!(ts);
    }
    serde_json::from_value(wire).unwrap()
}
fn enabled_config() -> Config {
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.community.moderation.qr_evidence_enabled = true;
    cfg.community.chats.get_mut("main").unwrap().moderation = true;
    assert!(cfg.chat_allows(CHAT, |c| c.moderation));
    cfg
}
async fn prepare_derived(path: &Path) {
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
        derived::NATIVE_GEMMA2_DDL,
    ] {
        conn.execute(ddl, ()).await.unwrap();
    }
    conn.execute(
        "INSERT INTO sqlite_sequence(name,seq) VALUES ('telegram_qr_scan_jobs',?)",
        (QR_FLOOR,),
    )
    .await
    .unwrap();
}
async fn open_derived(path: &Path) -> TursoArchiveRepository {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    TursoArchiveRepository::from_database_with_derived(db, CHAT, MSG_FLOOR, EDIT_FLOOR, QR_FLOOR)
        .await
        .unwrap()
}
async fn both(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
    msg: &Message,
    cfg: &Config,
    expected_applied: bool,
) {
    let pg = if msg.edit_date().is_some() {
        save_edited_telegram_message(pool, msg, cfg).await.unwrap()
    } else {
        save_telegram_message(pool, msg, cfg).await.unwrap()
    };
    let native = repo.persist_incoming(msg, cfg, None).await.unwrap();
    assert_eq!((pg.inserted, pg.applied), (native.inserted, native.applied));
    assert_eq!(native.applied, expected_applied);
}
async fn native_rows(conn: &Connection, sql: &str) -> Vec<Json> {
    let mut rows = conn.query(sql, (CHAT,)).await.unwrap();
    let mut result = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut cells = Vec::new();
        for i in 0..row.column_count() {
            cells.push(match row.get_value(i).unwrap() {
                Value::Null => Json::Null,
                Value::Integer(v) => json!(v),
                Value::Text(v) => json!(v),
                other => panic!("unexpected staged derived cell {other:?}"),
            });
        }
        result.push(Json::Array(cells));
    }
    result
}
async fn compare(pool: &PgPool, repo: &TursoArchiveRepository) -> (Vec<Json>, Vec<Json>) {
    let pg_qr:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at IS NOT NULL,reference_count,error_kind) FROM telegram_qr_scan_jobs WHERE chat_id=$1 ORDER BY message_id,file_unique_id").bind(CHAT).fetch_all(pool).await.unwrap();
    let pg_vectors:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,status,attempts,lease_reclaim_count,embedding IS NOT NULL,embedding_model,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL,error_kind) FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 ORDER BY message_id").bind(CHAT).fetch_all(pool).await.unwrap();
    let conn = repo.connect().unwrap();
    let mut native_qr=native_rows(&conn,"SELECT message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at IS NOT NULL,reference_count,error_kind FROM telegram_qr_scan_jobs WHERE chat_id=? ORDER BY message_id,file_unique_id").await;
    let mut native_vectors=native_rows(&conn,"SELECT message_id,status,attempts,lease_reclaim_count,embedding IS NOT NULL,embedding_model,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL,error_kind FROM telegram_message_embeddings_gemma2 WHERE chat_id=? ORDER BY message_id").await;
    for row in &mut native_qr {
        row[6] = json!(row[6].as_i64().unwrap() == 1);
    }
    for row in &mut native_vectors {
        for index in [4, 6, 7] {
            row[index] = json!(row[index].as_i64().unwrap() == 1);
        }
    }
    assert_eq!(native_qr, pg_qr, "QR revision effects diverge");
    assert_eq!(
        native_vectors, pg_vectors,
        "Gemma2 revision effects diverge"
    );
    let pg_urls:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int,qr_relation) FROM telegram_message_url_evidence WHERE chat_id=$1 ORDER BY message_id,parser_version,source,item_index").bind(CHAT).fetch_all(pool).await.unwrap();
    let pg_runs:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,source_fingerprint,target_count) FROM telegram_message_url_evidence_runs WHERE chat_id=$1 ORDER BY message_id,parser_version").bind(CHAT).fetch_all(pool).await.unwrap();
    assert_eq!(native_rows(&conn,"SELECT message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation FROM telegram_message_url_evidence WHERE chat_id=? ORDER BY message_id,parser_version,source,item_index").await,pg_urls,"URL/QR evidence revision diverge");
    assert_eq!(native_rows(&conn,"SELECT message_id,parser_version,source_fingerprint,target_count FROM telegram_message_url_evidence_runs WHERE chat_id=? ORDER BY message_id,parser_version").await,pg_runs,"URL/QR evidence run diverge");
    (native_qr, native_vectors)
}
async fn lease_fixture(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
    id: i32,
    lease_generation: i32,
) {
    sqlx::query("UPDATE telegram_qr_scan_jobs SET status='leased',attempts=2,lease_generation=$3,lease_expires_at='2026-01-02T00:00:00Z' WHERE chat_id=$1 AND message_id=$2 AND status='pending'").bind(CHAT).bind(id).bind(lease_generation).execute(pool).await.unwrap();
    sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET status='processing',attempts=3,lease_reclaim_count=2,processing_started_at='2026-01-01T00:00:00Z',lease_expires_at='2026-01-02T00:00:00Z' WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(id).execute(pool).await.unwrap();
    let conn = repo.connect().unwrap();
    let lease = time_text(DateTime::from_timestamp(1767312000, 0).unwrap());
    let started = time_text(DateTime::from_timestamp(1767225600, 0).unwrap());
    conn.execute("UPDATE telegram_qr_scan_jobs SET status='leased',attempts=2,lease_generation=?3,lease_expires_at=?4 WHERE chat_id=?1 AND message_id=?2 AND status='pending'",(CHAT,i64::from(id),i64::from(lease_generation),lease.as_str())).await.unwrap();
    conn.execute("UPDATE telegram_message_embeddings_gemma2 SET status='processing',attempts=3,lease_reclaim_count=2,processing_started_at=?3,lease_expires_at=?4 WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(id),started,lease)).await.unwrap();
}
async fn install_ready_vector(pool: &PgPool, repo: &TursoArchiveRepository, id: i32) {
    // Synthetic vector value, no provider or live search index.
    let vector = format!(
        "[{}]",
        std::iter::repeat_n("0.125", 512)
            .collect::<Vec<_>>()
            .join(",")
    );
    sqlx::query("INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,embedding,embedding_model,status) VALUES ($1,$2,$3::text::vector,'fixture-512','ready') ON CONFLICT(chat_id,message_id) DO UPDATE SET embedding=excluded.embedding,embedding_model=excluded.embedding_model,status='ready',processing_started_at=NULL,lease_expires_at=NULL").bind(CHAT).bind(id).bind(&vector).execute(pool).await.unwrap();
    let stamp = time_text(Utc::now());
    repo.connect().unwrap().execute("INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,embedding,embedding_model,status,next_attempt_at,created_at,updated_at) VALUES (?1,?2,?3,'fixture-512','ready',?4,?4,?4) ON CONFLICT(chat_id,message_id) DO UPDATE SET embedding=excluded.embedding,embedding_model=excluded.embedding_model,status='ready',processing_started_at=NULL,lease_expires_at=NULL",(CHAT,i64::from(id),vector,stamp)).await.unwrap();
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn native_qr_gemma2_archive_revision_actual_pg_differential() {
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&ds).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0, "fresh test DB only");
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("derived-revisions.db");
    prepare_derived(&path).await;
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err(),
        "ordinary selector remains fail-closed"
    );
    let repo = open_derived(&path).await;
    let cfg = enabled_config();
    let initial = photo(601, "old", "https://example.com/fixture", None);
    both(&pool, &repo, &initial, &cfg, true).await;
    both(&pool, &repo, &initial, &cfg, true).await;
    let (qr, vectors) = compare(&pool, &repo).await;
    assert_eq!(qr.len(), 1);
    assert_eq!(vectors.len(), 1);
    let conn = repo.connect().unwrap();
    let mut ids = conn
        .query("SELECT id FROM telegram_qr_scan_jobs", ())
        .await
        .unwrap();
    assert_eq!(
        ids.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        QR_FLOOR + 1
    );
    drop(ids);
    drop(conn);
    // Seed a completed historical QR extraction in both synthetic stores;
    // only the evidence materializer is exercised (not download/scanner/lease
    // completion worker). Subsequent actual archive edits must preserve or
    // clear this evidence depending on the media identity.
    let qr_target = "https://example.org/historical-qr".to_owned();
    crate::db::url_evidence::replace_message_url_evidence_with_qr(
        &pool,
        &initial,
        Some(std::slice::from_ref(&qr_target)),
    )
    .await
    .unwrap();
    {
        let mut conn = repo.connect().unwrap();
        enable_archive_fk(&conn).await.unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        crate::db::url_evidence::embedded::materialize(
            &tx,
            &initial,
            Some(&[crate::db::url_evidence::QrUrlEvidence {
                target: qr_target,
                relation: crate::db::url_evidence::QrUrlRelation::Unresolved,
            }]),
            Utc::now(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    compare(&pool, &repo).await;
    lease_fixture(&pool, &repo, 601, 7).await;
    let same = photo(
        601,
        "old",
        "same media changed https://example.com/next",
        Some(1700000100),
    );
    both(&pool, &repo, &same, &cfg, true).await;
    let (qr, vectors) = compare(&pool, &repo).await;
    assert_eq!(qr[0][3], "leased");
    assert_eq!(qr[0][5], 7);
    assert_eq!(vectors[0][1], "pending");
    assert_eq!(vectors[0][2], 0);
    assert_eq!(vectors[0][3], 0);
    assert_eq!(native_rows(&repo.connect().unwrap(),"SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=601 AND source='qr'").await,vec![json!([1])]);

    let replacement = photo(601, "new", "replacement", Some(1700000200));
    both(&pool, &repo, &replacement, &cfg, true).await;
    both(&pool, &repo, &replacement, &cfg, false).await;
    let (qr, _) = compare(&pool, &repo).await;
    assert_eq!(qr.len(), 2);
    assert_eq!(qr[0][2], "new");
    assert_eq!(qr[0][3], "pending");
    assert_eq!(qr[1][2], "old");
    assert_eq!(qr[1][3], "failed");
    assert_eq!(qr[1][5], 8);
    assert_eq!(qr[1][6], false);
    assert_eq!(qr[1][8], "message_media_superseded");
    assert_eq!(native_rows(&repo.connect().unwrap(),"SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=601 AND source='qr'").await,vec![json!([0])]);

    lease_fixture(&pool, &repo, 601, 1).await;
    install_ready_vector(&pool, &repo, 601).await;
    let mut disabled = cfg.clone();
    disabled.community.moderation.qr_evidence_enabled = false;
    disabled.chat_retrieval_embeddings_enabled = false;
    let plain = fixture(601, Some(1700000300), Some("plain replacement"));
    both(&pool, &repo, &plain, &disabled, true).await;
    both(&pool, &repo, &replacement, &disabled, false).await;
    let (qr, vectors) = compare(&pool, &repo).await;
    assert_eq!(qr[0][3], "failed");
    assert_eq!(qr[0][5], 2);
    assert!(vectors.is_empty());
    let bot = bot_text(602, "confirmed bot text", None);
    save_confirmed(&pool, &bot, &cfg, None).await.unwrap();
    repo.persist_confirmed_text(&bot, &cfg, BOT, None)
        .await
        .unwrap();
    assert!(compare(&pool, &repo).await.1.is_empty());
    install_ready_vector(&pool, &repo, 602).await;
    let bot_edit = bot_text(602, "edited bot text", Some(1700000400));
    save_confirmed(&pool, &bot_edit, &cfg, None).await.unwrap();
    repo.persist_confirmed_text(&bot_edit, &cfg, BOT, None)
        .await
        .unwrap();
    assert!(
        compare(&pool, &repo).await.1.is_empty(),
        "legacy ready bot vector fenced without new bot queue"
    );
    let overflow = photo(603, "overflow-old", "overflow fixture", None);
    both(&pool, &repo, &overflow, &cfg, true).await;
    lease_fixture(&pool, &repo, 603, i32::MAX).await;
    let before = compare(&pool, &repo).await;
    let changed = photo(
        603,
        "overflow-new",
        "must not be committed",
        Some(1700000500),
    );
    assert!(
        save_edited_telegram_message(&pool, &changed, &cfg)
            .await
            .is_err()
    );
    assert!(repo.persist_incoming(&changed, &cfg, None).await.is_err());
    assert_eq!(
        compare(&pool, &repo).await,
        before,
        "lease-generation overflow must roll back archive-derived transaction"
    );
    let pg_text: String = sqlx::query_scalar(
        "SELECT text FROM telegram_messages WHERE chat_id=$1 AND message_id=603",
    )
    .bind(CHAT)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pg_text, "overflow fixture");
    drop(repo);
    let reopened = open_derived(&path).await;
    assert_eq!(compare(&pool, &reopened).await, before);
    let reopened_conn = reopened.connect().unwrap();
    let mut rows = reopened_conn
        .query(
            "SELECT text FROM telegram_messages WHERE chat_id=? AND message_id=603",
            (CHAT,),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "overflow fixture"
    );
}
