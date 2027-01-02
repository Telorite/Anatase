//! Actual PostgreSQL QR repository versus explicitly staged native worker
//! repository. Synthetic classified results only, no download/provider.
use super::*;
use crate::db::url_evidence::{
    self, QrScanJob, QrUrlEvidence, QrUrlRelation,
    embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
};
use serde_json::Value as Json;

async fn prepare_worker(path: &Path, shadow: bool) {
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
    if shadow {
        conn.execute(derived::NATIVE_URL_SHADOW_JOBS_DDL, ())
            .await
            .unwrap();
    }
}
async fn open_worker(path: &Path) -> TursoArchiveRepository {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    TursoArchiveRepository::from_database_with_qr_worker(db, CHAT, MSG_FLOOR, EDIT_FLOOR, 0, 0)
        .await
        .unwrap()
}
pub(super) fn photo(id: i32, unique: &str, caption: &str, edit: Option<i64>) -> Message {
    let mut wire = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":7002,"first_name":"fixture user","is_bot":false},"photo":[{"file_id":format!("file-{unique}"),"file_unique_id":unique,"width":64,"height":64}],"caption":caption});
    if let Some(ts) = edit {
        wire["edit_date"] = json!(ts);
    }
    serde_json::from_value(wire).unwrap()
}
fn worker_cfg() -> Config {
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.community.moderation.qr_evidence_enabled = true;
    cfg.community.chats.get_mut("main").unwrap().moderation = true;
    cfg
}
async fn save_both(pool: &PgPool, repo: &TursoArchiveRepository, msg: &Message, cfg: &Config) {
    let pg = if msg.edit_date().is_some() {
        save_edited_telegram_message(pool, msg, cfg).await.unwrap()
    } else {
        save_telegram_message(pool, msg, cfg).await.unwrap()
    };
    let native = repo.persist_incoming(msg, cfg, None).await.unwrap();
    assert_eq!((pg.inserted, pg.applied), (native.inserted, native.applied));
}
/// Incoming persistence intentionally stamps arrival time (not wire date).
/// Install the same synthetic imported/historical timestamp on both sides
/// when qualifying source windows and equal-time selection boundaries.
async fn fixture_created_at(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
    id: i32,
    at: DateTime<Utc>,
) {
    assert_eq!(
        sqlx::query(
            "UPDATE telegram_messages SET created_at=$3 WHERE chat_id=$1 AND message_id=$2"
        )
        .bind(CHAT)
        .bind(id)
        .bind(at)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected(),
        1
    );
    assert_eq!(
        repo.connect()
            .unwrap()
            .execute(
                "UPDATE telegram_messages SET created_at=?3 WHERE chat_id=?1 AND message_id=?2",
                (CHAT, i64::from(id), time_text(at))
            )
            .await
            .unwrap(),
        1
    );
}

async fn rows(conn: &Connection, sql: &str) -> Vec<Json> {
    let mut cursor = conn.query(sql, (CHAT,)).await.unwrap();
    let mut result = Vec::new();
    while let Some(row) = cursor.next().await.unwrap() {
        let mut cells = Vec::new();
        for i in 0..row.column_count() {
            cells.push(match row.get_value(i).unwrap() {
                Value::Null => Json::Null,
                Value::Integer(v) => json!(v),
                Value::Text(v) => json!(v),
                other => panic!("unexpected QR worker cell {other:?}"),
            });
        }
        result.push(Json::Array(cells));
    }
    result
}
pub(super) async fn compare(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
) -> (Vec<Json>, Vec<Json>, Vec<Json>, Vec<Json>) {
    let pg_qr:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,file_id,file_unique_id,status,attempts,lease_generation,(lease_expires_at IS NOT NULL)::int,reference_count,error_kind) FROM telegram_qr_scan_jobs WHERE chat_id=$1 ORDER BY message_id,file_unique_id").bind(CHAT).fetch_all(pool).await.unwrap();
    let pg_ev:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int,qr_relation) FROM telegram_message_url_evidence WHERE chat_id=$1 ORDER BY message_id,parser_version,source,item_index").bind(CHAT).fetch_all(pool).await.unwrap();
    let pg_runs:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,source_fingerprint,target_count) FROM telegram_message_url_evidence_runs WHERE chat_id=$1 ORDER BY message_id,parser_version").bind(CHAT).fetch_all(pool).await.unwrap();
    let pg_shadow:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(instance_id,telegram_user_id,evidence_revision,status,attempts,lease_generation,(lease_expires_at IS NOT NULL)::int,error_kind) FROM telegram_url_shadow_refresh_jobs WHERE chat_id=$1 ORDER BY evidence_revision").bind(CHAT).fetch_all(pool).await.unwrap();
    let conn = repo.connect().unwrap();
    let qr=rows(&conn,"SELECT message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at IS NOT NULL,reference_count,error_kind FROM telegram_qr_scan_jobs WHERE chat_id=? ORDER BY message_id,file_unique_id").await;
    let ev=rows(&conn,"SELECT message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation FROM telegram_message_url_evidence WHERE chat_id=? ORDER BY message_id,parser_version,source,item_index").await;
    let runs=rows(&conn,"SELECT message_id,parser_version,source_fingerprint,target_count FROM telegram_message_url_evidence_runs WHERE chat_id=? ORDER BY message_id,parser_version").await;
    let shadow=rows(&conn,"SELECT instance_id,telegram_user_id,evidence_revision,status,attempts,lease_generation,lease_expires_at IS NOT NULL,error_kind FROM telegram_url_shadow_refresh_jobs WHERE chat_id=? ORDER BY evidence_revision").await;
    assert_eq!(qr, pg_qr);
    assert_eq!(ev, pg_ev);
    assert_eq!(runs, pg_runs);
    assert_eq!(shadow, pg_shadow);
    (qr, ev, runs, shadow)
}
pub(super) async fn claim(pool: &PgPool, repo: &TursoArchiveRepository) -> (QrScanJob, QrScanJob) {
    let pg = url_evidence::claim_next_qr_scan_job(pool)
        .await
        .unwrap()
        .unwrap();
    let native = repo.claim_qr_scan_job().await.unwrap().unwrap();
    assert_eq!(
        (
            pg.chat_id,
            pg.message_id,
            &pg.file_id,
            &pg.file_unique_id,
            pg.attempts,
            pg.lease_generation
        ),
        (
            native.chat_id,
            native.message_id,
            &native.file_id,
            &native.file_unique_id,
            native.attempts,
            native.lease_generation
        )
    );
    (pg, native)
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn native_qr_worker_actual_pg_lifecycle_differential() {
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
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("qr-worker.db");
    prepare_worker(&path, true).await;
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err(),
        "ordinary selector cannot accept shadow queue"
    );
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    let instance = "fixture-worker";
    save_both(
        &pool,
        &repo,
        &photo(701, "old", "https://example.com/original", None),
        &cfg,
    )
    .await;
    let (old_pg, old_native) = claim(&pool, &repo).await;
    assert_eq!(old_pg.attempts, 1);
    assert_eq!(old_pg.lease_generation, 1);
    url_evidence::finish_qr_scan_job(&pool, &old_pg, None, Some("fixture_retry"))
        .await
        .unwrap();
    repo.fail_qr_scan_job(&old_native, "fixture_retry")
        .await
        .unwrap();
    let (qr, _, _, shadow) = compare(&pool, &repo).await;
    assert_eq!(qr[0][3], "pending");
    assert_eq!(qr[0][8], "fixture_retry");
    assert!(shadow.is_empty());
    assert!(
        url_evidence::claim_next_qr_scan_job(&pool)
            .await
            .unwrap()
            .is_none()
    );
    assert!(repo.claim_qr_scan_job().await.unwrap().is_none());
    // Retry deadline is actually scheduled; make it due without sleeping.
    let retry:i64=sqlx::query_scalar("SELECT extract(epoch from (retry_at-updated_at))::bigint FROM telegram_qr_scan_jobs WHERE message_id=701").fetch_one(&pool).await.unwrap();
    assert_eq!(retry, 10);
    let conn = repo.connect().unwrap();
    let mut retry_rows = conn
        .query(
            "SELECT retry_at,updated_at FROM telegram_qr_scan_jobs WHERE message_id=701",
            (),
        )
        .await
        .unwrap();
    let row = retry_rows.next().await.unwrap().unwrap();
    assert_eq!(
        (parse_time(&row.get::<String>(0).unwrap()).unwrap()
            - parse_time(&row.get::<String>(1).unwrap()).unwrap())
        .num_seconds(),
        10
    );
    drop(retry_rows);
    sqlx::query(
        "UPDATE telegram_qr_scan_jobs SET retry_at=now()-interval '1 second' WHERE message_id=701",
    )
    .execute(&pool)
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_qr_scan_jobs SET retry_at=? WHERE message_id=701",
        (time_text(Utc::now() - chrono::Duration::seconds(1)),),
    )
    .await
    .unwrap();
    drop(conn);
    drop(repo);
    let repo = open_worker(&path).await;
    let (current_pg, current_native) = claim(&pool, &repo).await;
    assert_eq!((current_pg.attempts, current_pg.lease_generation), (2, 2));
    let urls = [QrUrlEvidence {
        target: "https://example.org/fixture-qr".into(),
        relation: QrUrlRelation::External,
    }];
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &old_pg, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repo.complete_qr_scan_job(instance, &old_native, &urls)
            .await
            .unwrap(),
        None
    );
    assert!(
        url_evidence::finish_qr_scan_job(&pool, &old_pg, None, Some("stale"))
            .await
            .is_err()
    );
    assert!(repo.fail_qr_scan_job(&old_native, "stale").await.is_err());
    // Same media revision is still valid, but result must materialize the
    // actual current edited caption, not the stale original content.
    save_both(
        &pool,
        &repo,
        &photo(701, "old", "https://example.com/revised", Some(1700000010)),
        &cfg,
    )
    .await;
    let pg_count = url_evidence::replace_qr_evidence_for_job(&pool, instance, &current_pg, &urls)
        .await
        .unwrap();
    let native_count = repo
        .complete_qr_scan_job(instance, &current_native, &urls)
        .await
        .unwrap();
    assert_eq!(pg_count, native_count);
    assert_eq!(native_count, Some(2));
    let (qr, ev, runs, shadow) = compare(&pool, &repo).await;
    assert_eq!(qr[0][3], "succeeded");
    assert_eq!(qr[0][7], 2);
    assert_eq!(ev.len(), 2);
    assert_eq!(runs.len(), 1);
    assert_eq!(shadow.len(), 1);
    assert_eq!(shadow[0][2], runs[0][2]);
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &current_pg, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repo.complete_qr_scan_job(instance, &current_native, &urls)
            .await
            .unwrap(),
        None
    );
    compare(&pool, &repo).await;
    // Changed media revokes old lease; a legacy imported inconsistency is
    // also detected by the actual current media check before evidence.
    save_both(&pool, &repo, &photo(702, "a", "plain", None), &cfg).await;
    let (a_pg, a_native) = claim(&pool, &repo).await;
    save_both(
        &pool,
        &repo,
        &photo(702, "b", "plain revised", Some(1700000020)),
        &cfg,
    )
    .await;
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &a_pg, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repo.complete_qr_scan_job(instance, &a_native, &urls)
            .await
            .unwrap(),
        None
    );
    let (b_pg, b_native) = claim(&pool, &repo).await;
    assert_eq!(b_pg.file_unique_id, "b");
    let raw = serde_json::to_value(photo(
        702,
        "c",
        "legacy imported media mismatch",
        Some(1700000030),
    ))
    .unwrap();
    sqlx::query("UPDATE telegram_messages SET raw_json=$1 WHERE chat_id=$2 AND message_id=702")
        .bind(&raw)
        .bind(CHAT)
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_messages SET raw_json=? WHERE chat_id=? AND message_id=702",
            (serde_json::to_string(&raw).unwrap(), CHAT),
        )
        .await
        .unwrap();
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &b_pg, &urls)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repo.complete_qr_scan_job(instance, &b_native, &urls)
            .await
            .unwrap(),
        None
    );
    compare(&pool, &repo).await;
    // Expired terminal lease and terminal failure use the same bounded
    // attempt/reclaim policy; no scanning or provider invocation.
    save_both(&pool, &repo, &photo(703, "expired", "plain", None), &cfg).await;
    sqlx::query("UPDATE telegram_qr_scan_jobs SET status='leased',attempts=5,lease_generation=5,lease_expires_at=now()-interval '1 second' WHERE message_id=703").execute(&pool).await.unwrap();
    repo.connect().unwrap().execute("UPDATE telegram_qr_scan_jobs SET status='leased',attempts=5,lease_generation=5,lease_expires_at=? WHERE message_id=703",(time_text(Utc::now()-chrono::Duration::seconds(1)),)).await.unwrap();
    assert!(
        url_evidence::claim_next_qr_scan_job(&pool)
            .await
            .unwrap()
            .is_none()
    );
    assert!(repo.claim_qr_scan_job().await.unwrap().is_none());
    save_both(&pool, &repo, &photo(704, "terminal", "plain", None), &cfg).await;
    sqlx::query("UPDATE telegram_qr_scan_jobs SET attempts=4 WHERE message_id=704")
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_qr_scan_jobs SET attempts=4 WHERE message_id=704",
            (),
        )
        .await
        .unwrap();
    let (term_pg, term_native) = claim(&pool, &repo).await;
    assert_eq!(term_pg.attempts, 5);
    url_evidence::finish_qr_scan_job(&pool, &term_pg, None, Some("fixture_terminal"))
        .await
        .unwrap();
    repo.fail_qr_scan_job(&term_native, "fixture_terminal")
        .await
        .unwrap();
    compare(&pool, &repo).await;
    // Invalid downstream enqueue or reference_count must roll back all
    // materialization and leave the exact claimed lease intact.
    save_both(
        &pool,
        &repo,
        &photo(705, "atomic", "https://example.com/visible", None),
        &cfg,
    )
    .await;
    let (atomic_pg, atomic_native) = claim(&pool, &repo).await;
    let before = compare(&pool, &repo).await;
    assert!(
        url_evidence::replace_qr_evidence_for_job(&pool, "", &atomic_pg, &urls)
            .await
            .is_err()
    );
    assert!(
        repo.complete_qr_scan_job("", &atomic_native, &urls)
            .await
            .is_err()
    );
    assert_eq!(compare(&pool, &repo).await, before);
    let over: Vec<_> = (0..64)
        .map(|i| QrUrlEvidence {
            target: format!("https://example.org/qr-{i}"),
            relation: QrUrlRelation::Unresolved,
        })
        .collect();
    assert!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &atomic_pg, &over)
            .await
            .is_err()
    );
    assert!(
        repo.complete_qr_scan_job(instance, &atomic_native, &over)
            .await
            .is_err()
    );
    assert_eq!(compare(&pool, &repo).await, before);
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &atomic_pg, &urls)
            .await
            .unwrap(),
        repo.complete_qr_scan_job(instance, &atomic_native, &urls)
            .await
            .unwrap()
    );
    let final_state = compare(&pool, &repo).await;
    drop(repo);
    let reopened = open_worker(&path).await;
    assert_eq!(compare(&pool, &reopened).await, final_state);
    let old_path = tmp.path().join("no-shadow.db");
    prepare_worker(&old_path, false).await;
    let db = turso::Builder::new_local(old_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let old_repo =
        TursoArchiveRepository::from_database_with_derived(db, CHAT, MSG_FLOOR, EDIT_FLOOR, 0)
            .await
            .unwrap();
    assert!(
        old_repo.claim_qr_scan_job().await.is_err(),
        "QR19 cannot succeed without shadow queue"
    );
}

// Full queue row image for the bounded synthetic fixture, including foreign
// scope and timestamps; no row values are emitted outside this test.
async fn all_shadow_rows(repo: &TursoArchiveRepository) -> Vec<Json> {
    rows(&repo.connect().unwrap(), "SELECT id,instance_id,chat_id,telegram_user_id,evidence_revision,status,attempts,lease_generation,lease_expires_at,retry_at,error_kind,created_at,updated_at FROM telegram_url_shadow_refresh_jobs WHERE chat_id=?1 OR chat_id<>?1 ORDER BY id").await
}

#[allow(clippy::too_many_arguments)]
async fn seed_native_shadow(
    repo: &TursoArchiveRepository,
    id: i64,
    instance: &str,
    chat: i64,
    status: &str,
    attempts: i32,
    generation: i32,
    retry: &str,
    lease: Option<&str>,
) {
    let conn = repo.connect().unwrap();
    let revision = format!("{id:064x}");
    conn.execute("INSERT INTO telegram_url_shadow_refresh_jobs(id,instance_id,chat_id,telegram_user_id,evidence_revision,status,attempts,lease_generation,retry_at,lease_expires_at,created_at,updated_at) VALUES(?1,?2,?3,7002,?4,?5,?6,?7,?8,?9,?8,?8)", params_from_iter(vec![Value::Integer(id),text_value(instance),Value::Integer(chat),text_value(&revision),text_value(status),Value::Integer(i64::from(attempts)),Value::Integer(i64::from(generation)),text_value(retry),lease.map_or(Value::Null,text_value)])).await.unwrap();
}

async fn inspect_native_shadow(
    repo: &TursoArchiveRepository,
    id: i64,
) -> (
    String,
    i64,
    i64,
    Option<String>,
    String,
    Option<String>,
    String,
) {
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT status,attempts,lease_generation,lease_expires_at,retry_at,error_kind,updated_at FROM telegram_url_shadow_refresh_jobs WHERE id=?1",(id,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let result = (
        row.get(0).unwrap(),
        row.get(1).unwrap(),
        row.get(2).unwrap(),
        row.get(3).unwrap(),
        row.get(4).unwrap(),
        row.get(5).unwrap(),
        row.get(6).unwrap(),
    );
    assert!(rows.next().await.unwrap().is_none());
    result
}

#[tokio::test]
async fn native_shadow_queue_scope_order_failure_reclaim_rollback_and_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("shadow-queue.db");
    prepare_worker(&path, true).await;
    let repo = open_worker(&path).await;
    let instance = "fixture-shadow";
    let foreign = "other-instance";
    let max = url_evidence::MAX_URL_SHADOW_REFRESH_ATTEMPTS;
    let now = Utc::now();
    let old = time_text(now - chrono::Duration::seconds(1000));
    let due = time_text(now - chrono::Duration::seconds(10));
    let future = time_text(now + chrono::Duration::hours(1));
    seed_native_shadow(&repo, 1, instance, CHAT, "pending", 0, 0, &old, None).await;
    seed_native_shadow(&repo, 2, instance, CHAT, "pending", 0, 0, &old, None).await;
    seed_native_shadow(
        &repo,
        3,
        instance,
        CHAT,
        "leased",
        max - 1,
        max - 1,
        &due,
        Some(&old),
    )
    .await;
    seed_native_shadow(
        &repo,
        4,
        instance,
        CHAT,
        "leased",
        max,
        max,
        &due,
        Some(&old),
    )
    .await;
    seed_native_shadow(&repo, 5, instance, CHAT, "pending", 0, 0, &future, None).await;
    seed_native_shadow(&repo, 6, instance, CHAT, "pending", max, max, &due, None).await;
    seed_native_shadow(
        &repo,
        7,
        instance,
        CHAT,
        "leased",
        1,
        1,
        &due,
        Some(&future),
    )
    .await;
    seed_native_shadow(
        &repo,
        8,
        instance,
        CHAT - 1,
        "leased",
        max,
        max,
        &old,
        Some(&old),
    )
    .await;
    seed_native_shadow(
        &repo,
        9,
        foreign,
        CHAT,
        "leased",
        max,
        max,
        &old,
        Some(&old),
    )
    .await;
    let foreign_before = (
        inspect_native_shadow(&repo, 8).await,
        inspect_native_shadow(&repo, 9).await,
    );
    assert!(repo.claim_url_shadow_refresh_job("").await.is_err());
    let first = repo
        .claim_url_shadow_refresh_job(instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (first.id, first.attempts, first.lease_generation),
        (1, 1, 1)
    );
    let leased = inspect_native_shadow(&repo, 1).await;
    assert_eq!(
        (parse_time(leased.3.as_deref().unwrap()).unwrap() - parse_time(&leased.6).unwrap())
            .num_seconds(),
        120
    );
    assert_eq!(inspect_native_shadow(&repo, 4).await.0, "failed");
    assert_eq!(
        inspect_native_shadow(&repo, 4).await.5.as_deref(),
        Some("lease_exhausted")
    );
    repo.fail_url_shadow_refresh_job(instance, &first, "fixture_retry")
        .await
        .unwrap();
    let pending = inspect_native_shadow(&repo, 1).await;
    assert_eq!(
        (pending.0.as_str(), pending.3.as_ref(), pending.5.as_deref()),
        ("pending", None, Some("fixture_retry"))
    );
    assert_eq!(
        (parse_time(&pending.4).unwrap() - parse_time(&pending.6).unwrap()).num_seconds(),
        10
    );
    let before = all_shadow_rows(&repo).await;
    assert!(
        repo.fail_url_shadow_refresh_job(instance, &first, "stale")
            .await
            .is_err()
    );
    assert_eq!(all_shadow_rows(&repo).await, before);
    let second = repo
        .claim_url_shadow_refresh_job(instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.id, 2);
    let before = all_shadow_rows(&repo).await;
    for wrong in [
        url_evidence::UrlShadowRefreshJob {
            instance_id: foreign.into(),
            ..second.clone()
        },
        url_evidence::UrlShadowRefreshJob {
            chat_id: CHAT - 1,
            ..second.clone()
        },
        url_evidence::UrlShadowRefreshJob {
            telegram_user_id: 9999,
            ..second.clone()
        },
        url_evidence::UrlShadowRefreshJob {
            evidence_revision: "a".repeat(64),
            ..second.clone()
        },
        url_evidence::UrlShadowRefreshJob {
            attempts: 2,
            ..second.clone()
        },
        url_evidence::UrlShadowRefreshJob {
            lease_generation: 2,
            ..second.clone()
        },
    ] {
        assert!(
            repo.fail_url_shadow_refresh_job(instance, &wrong, "wrong")
                .await
                .is_err()
        );
    }
    assert_eq!(all_shadow_rows(&repo).await, before);
    repo.fail_url_shadow_refresh_job(instance, &second, "fixture_retry")
        .await
        .unwrap();
    let terminal = repo
        .claim_url_shadow_refresh_job(instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (terminal.id, terminal.attempts, terminal.lease_generation),
        (3, max, max)
    );
    let deadline = inspect_native_shadow(&repo, 3).await.4;
    repo.fail_url_shadow_refresh_job(instance, &terminal, "fixture_terminal")
        .await
        .unwrap();
    let failed = inspect_native_shadow(&repo, 3).await;
    assert_eq!(
        (failed.0.as_str(), failed.4.as_str(), failed.5.as_deref()),
        ("failed", deadline.as_str(), Some("fixture_terminal"))
    );
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(inspect_native_shadow(&repo, 6).await.0, "pending");
    assert_eq!(inspect_native_shadow(&repo, 7).await.0, "leased");
    assert_eq!(
        (
            inspect_native_shadow(&repo, 8).await,
            inspect_native_shadow(&repo, 9).await
        ),
        foreign_before
    );
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_url_shadow_refresh_jobs SET retry_at=?1 WHERE id=1",
            (old.as_str(),),
        )
        .await
        .unwrap();
    drop(repo);
    let repo = open_worker(&path).await;
    let again = repo
        .claim_url_shadow_refresh_job(instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (again.id, again.attempts, again.lease_generation),
        (1, 2, 2)
    );
    assert!(
        repo.fail_url_shadow_refresh_job(instance, &first, "stale")
            .await
            .is_err()
    );
    repo.fail_url_shadow_refresh_job(instance, &again, "fixture_retry")
        .await
        .unwrap();

    // Claim overflow must roll back terminal cleanup in same transaction.
    seed_native_shadow(
        &repo,
        10,
        instance,
        CHAT,
        "pending",
        1,
        i32::MAX,
        &old,
        None,
    )
    .await;
    seed_native_shadow(
        &repo,
        11,
        instance,
        CHAT,
        "leased",
        max,
        max,
        &old,
        Some(&old),
    )
    .await;
    let before = all_shadow_rows(&repo).await;
    assert!(repo.claim_url_shadow_refresh_job(instance).await.is_err());
    assert_eq!(all_shadow_rows(&repo).await, before);
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_url_shadow_refresh_jobs SET status='failed' WHERE id=10",
            (),
        )
        .await
        .unwrap();
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(inspect_native_shadow(&repo, 11).await.0, "failed");

    // Imported malformed due-time must fail before terminal/claim writes;
    // a foreign invalid value does not enter the selected scope.
    seed_native_shadow(
        &repo,
        12,
        foreign,
        CHAT,
        "pending",
        0,
        0,
        "invalid-foreign",
        None,
    )
    .await;
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    seed_native_shadow(
        &repo,
        13,
        instance,
        CHAT,
        "pending",
        0,
        0,
        "invalid-local",
        None,
    )
    .await;
    let before = all_shadow_rows(&repo).await;
    assert!(repo.claim_url_shadow_refresh_job(instance).await.is_err());
    assert_eq!(all_shadow_rows(&repo).await, before);
    assert_eq!(
        (
            inspect_native_shadow(&repo, 8).await,
            inspect_native_shadow(&repo, 9).await
        ),
        foreign_before
    );
    assert!(
        all_shadow_rows(&repo)
            .await
            .iter()
            .all(|row| row[5] != "completed")
    );

    let no_shadow = tmp.path().join("no-shadow.db");
    prepare_worker(&no_shadow, false).await;
    let db = turso::Builder::new_local(no_shadow.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let repo2 =
        TursoArchiveRepository::from_database_with_derived(db, CHAT, MSG_FLOOR, EDIT_FLOOR, 0)
            .await
            .unwrap();
    assert!(repo2.claim_url_shadow_refresh_job(instance).await.is_err());
    assert!(
        repo2
            .fail_url_shadow_refresh_job(instance, &again, "not-admitted")
            .await
            .is_err()
    );
}

pub(super) async fn claim_shadow_both(
    pool: &PgPool,
    repo: &TursoArchiveRepository,
    instance: &str,
) -> (
    url_evidence::UrlShadowRefreshJob,
    url_evidence::UrlShadowRefreshJob,
) {
    let pg = url_evidence::claim_next_url_shadow_refresh_job(pool, instance)
        .await
        .unwrap()
        .unwrap();
    let native = repo
        .claim_url_shadow_refresh_job(instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            &pg.instance_id,
            pg.chat_id,
            pg.telegram_user_id,
            &pg.evidence_revision,
            pg.attempts,
            pg.lease_generation
        ),
        (
            &native.instance_id,
            native.chat_id,
            native.telegram_user_id,
            &native.evidence_revision,
            native.attempts,
            native.lease_generation
        )
    );
    let pg_lease:i64=sqlx::query_scalar("SELECT extract(epoch from (lease_expires_at-updated_at))::bigint FROM telegram_url_shadow_refresh_jobs WHERE id=$1").bind(pg.id).fetch_one(pool).await.unwrap();
    let observed = inspect_native_shadow(repo, native.id).await;
    assert_eq!(pg_lease, 120);
    assert_eq!(
        (parse_time(observed.3.as_deref().unwrap()).unwrap() - parse_time(&observed.6).unwrap())
            .num_seconds(),
        pg_lease
    );
    (pg, native)
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture; no observation/provider calls"]
async fn native_shadow_queue_actual_pg_failure_lifecycle_differential() {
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
    let path = tmp.path().join("shadow-worker.db");
    prepare_worker(&path, true).await;
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    let instance = "fixture-shadow-diff";
    let urls = [QrUrlEvidence {
        target: "https://example.org/synthetic-shadow".into(),
        relation: QrUrlRelation::External,
    }];
    save_both(
        &pool,
        &repo,
        &photo(711, "same", "https://example.com/original", None),
        &cfg,
    )
    .await;
    let (pg_qr, native_qr) = claim(&pool, &repo).await;
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &pg_qr, &urls)
            .await
            .unwrap(),
        repo.complete_qr_scan_job(instance, &native_qr, &urls)
            .await
            .unwrap()
    );
    let (_, _, _, queued) = compare(&pool, &repo).await;
    assert_eq!(queued.len(), 1);
    // PG accepted edit updates evidence but does NOT cancel queued wakeup.
    // Full shadow observation refresh is a separate handler/worker and is
    // deliberately not invoked by this isolated queue-only fixture.
    save_both(
        &pool,
        &repo,
        &photo(711, "same", "https://example.com/edited", Some(1700000010)),
        &cfg,
    )
    .await;
    let (_, _, _, after_edit) = compare(&pool, &repo).await;
    assert_eq!(after_edit, queued);
    let (pg, first) = claim_shadow_both(&pool, &repo, instance).await;
    url_evidence::finish_url_shadow_refresh_job(&pool, &pg, Some("fixture_retry"))
        .await
        .unwrap();
    repo.fail_url_shadow_refresh_job(instance, &first, "fixture_retry")
        .await
        .unwrap();
    compare(&pool, &repo).await;
    let pg_delay:i64=sqlx::query_scalar("SELECT extract(epoch from (retry_at-updated_at))::bigint FROM telegram_url_shadow_refresh_jobs WHERE id=$1").bind(pg.id).fetch_one(&pool).await.unwrap();
    let observed = inspect_native_shadow(&repo, first.id).await;
    assert_eq!(pg_delay, 10);
    assert_eq!(
        (parse_time(&observed.4).unwrap() - parse_time(&observed.6).unwrap()).num_seconds(),
        pg_delay
    );
    assert!(
        url_evidence::claim_next_url_shadow_refresh_job(&pool, instance)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    let past = time_text(Utc::now() - chrono::Duration::seconds(10));
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET retry_at=now()-interval '10 seconds' WHERE id=$1").bind(pg.id).execute(&pool).await.unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_url_shadow_refresh_jobs SET retry_at=?1 WHERE id=?2",
            (past.as_str(), first.id),
        )
        .await
        .unwrap();
    drop(repo);
    let repo = open_worker(&path).await;
    let (pg2, native2) = claim_shadow_both(&pool, &repo, instance).await;
    assert_eq!((native2.attempts, native2.lease_generation), (2, 2));
    assert!(
        url_evidence::finish_url_shadow_refresh_job(&pool, &pg, Some("stale"))
            .await
            .is_err()
    );
    assert!(
        repo.fail_url_shadow_refresh_job(instance, &first, "stale")
            .await
            .is_err()
    );
    compare(&pool, &repo).await;
    let max = url_evidence::MAX_URL_SHADOW_REFRESH_ATTEMPTS;
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET attempts=$1,lease_generation=$1,lease_expires_at=now()-interval '10 seconds' WHERE id=$2").bind(max-1).bind(pg2.id).execute(&pool).await.unwrap();
    repo.connect().unwrap().execute("UPDATE telegram_url_shadow_refresh_jobs SET attempts=?1,lease_generation=?1,lease_expires_at=?2 WHERE id=?3",(i64::from(max-1),past.as_str(),native2.id)).await.unwrap();
    let (pg3, native3) = claim_shadow_both(&pool, &repo, instance).await;
    assert_eq!((native3.attempts, native3.lease_generation), (max, max));
    let old_retry = inspect_native_shadow(&repo, native3.id).await.4;
    url_evidence::finish_url_shadow_refresh_job(&pool, &pg3, Some("fixture_terminal"))
        .await
        .unwrap();
    repo.fail_url_shadow_refresh_job(instance, &native3, "fixture_terminal")
        .await
        .unwrap();
    let observed = inspect_native_shadow(&repo, native3.id).await;
    assert_eq!(
        (observed.0.as_str(), observed.4.as_str()),
        ("failed", old_retry.as_str())
    );
    compare(&pool, &repo).await;
    // Another actual QR enqueue and expired terminal cleanup, with no
    // observation completion and no fake successful job receipt.
    save_both(&pool, &repo, &photo(712, "second", "plain", None), &cfg).await;
    let (pg_qr, native_qr) = claim(&pool, &repo).await;
    assert_eq!(
        url_evidence::replace_qr_evidence_for_job(&pool, instance, &pg_qr, &urls)
            .await
            .unwrap(),
        repo.complete_qr_scan_job(instance, &native_qr, &urls)
            .await
            .unwrap()
    );
    let (ex_pg, ex_native) = claim_shadow_both(&pool, &repo, instance).await;
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET attempts=$1,lease_generation=$1,lease_expires_at=now()-interval '10 seconds' WHERE id=$2").bind(max).bind(ex_pg.id).execute(&pool).await.unwrap();
    repo.connect().unwrap().execute("UPDATE telegram_url_shadow_refresh_jobs SET attempts=?1,lease_generation=?1,lease_expires_at=?2 WHERE id=?3",(i64::from(max),past.as_str(),ex_native.id)).await.unwrap();
    assert!(
        url_evidence::claim_next_url_shadow_refresh_job(&pool, instance)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repo.claim_url_shadow_refresh_job(instance)
            .await
            .unwrap()
            .is_none()
    );
    let (_, _, _, final_queue) = compare(&pool, &repo).await;
    assert_eq!(final_queue.len(), 2);
    assert!(final_queue.iter().all(|row| row[3] == "failed"));
    drop(repo);
    let reopened = open_worker(&path).await;
    assert_eq!(compare(&pool, &reopened).await.3, final_queue);
}

/// Qualifies only the first real refresh input. Neither an observation nor
/// a successful job acknowledgement is produced by this fixture.
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
#[cfg(feature = "moderation")]
async fn staged_latest_shadow_link_source_pg_differential() {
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
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("shadow-link-source.db");
    prepare_worker(&path, true).await;
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    let now = Utc::now().timestamp();
    let user = 7002_i64;
    let version = crate::db::url_evidence::URL_EVIDENCE_PARSER_VERSION;
    async fn compare_source(
        pool: &PgPool,
        repo: &TursoArchiveRepository,
        user: i64,
    ) -> Option<(i32, Option<String>)> {
        // Intentionally use the real PG query (not a rewritten oracle).
        let pg = crate::features::new_user_analysis::load_latest_link_evidence(pool, CHAT, user)
            .await
            .unwrap();
        let native = repo.staged_latest_shadow_link_evidence(user).await.unwrap();
        assert_eq!(native, pg);
        native
    }
    assert!(compare_source(&pool, &repo, user).await.is_none());
    // Typed incoming messages, including equal creation times. Old data and
    // later forwarded source-channel rows must not mask the latest link.
    for (id, age, caption) in [
        (701, 30 * 3600, "https://example.org/old"),
        (702, 3600, "https://example.org/first"),
        (703, 3600, "https://example.org/second"),
        (704, 10, "https://example.org/forwarded"),
        (705, 1, "plain fixture text"),
    ] {
        let mut raw =
            serde_json::to_value(photo(id, &format!("latest-{id}"), caption, None)).unwrap();
        raw["date"] = json!(now - age);
        let message: Message = serde_json::from_value(raw).unwrap();
        save_both(&pool, &repo, &message, &cfg).await;
        fixture_created_at(
            &pool,
            &repo,
            id,
            DateTime::from_timestamp(now - age, 0).unwrap(),
        )
        .await;
    }
    let conn = repo.connect().unwrap();
    sqlx::query("UPDATE telegram_messages SET source_channel_id=-100001 WHERE chat_id=$1 AND message_id=704").bind(CHAT).execute(&pool).await.unwrap();
    conn.execute(
        "UPDATE telegram_messages SET source_channel_id=-100001 WHERE chat_id=? AND message_id=704",
        (CHAT,),
    )
    .await
    .unwrap();
    let selected = compare_source(&pool, &repo, user).await.unwrap();
    assert_eq!(selected.0, 703);
    // Duplicate target evidence across two parser sources does not change
    // the canonical target digest; a different parser version is excluded.
    sqlx::query("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation) SELECT chat_id,message_id,parser_version,125,kind,'qr',target_sha256,host,display_hint,privacy_sensitive,'external' FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=703 AND parser_version=$2 AND kind='url' LIMIT 1").bind(CHAT).bind(version).execute(&pool).await.unwrap();
    conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation,created_at) SELECT chat_id,message_id,parser_version,125,kind,'qr',target_sha256,host,display_hint,privacy_sensitive,'external',created_at FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=703 AND parser_version=?2 AND kind='url' LIMIT 1",(CHAT,i64::from(version))).await.unwrap();
    sqlx::query("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,display_hint,privacy_sensitive) VALUES($1,703,$2,126,'url','qr',$3,'https://example.invalid/…',true)").bind(CHAT).bind(version+1).bind("f".repeat(64)).execute(&pool).await.unwrap();
    conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,display_hint,privacy_sensitive,created_at) VALUES(?1,703,?2,126,'url','qr',?3,'https://example.invalid/…',1,?4)",(CHAT,i64::from(version+1),"f".repeat(64),time_text(DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap()))).await.unwrap();
    assert_eq!(compare_source(&pool, &repo, user).await, Some(selected));
    // Explicitly remove latest qualifying evidence, simulating a committed
    // source replacement. The query must select the previous current link.
    sqlx::query("DELETE FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=703 AND parser_version=$2").bind(CHAT).bind(version).execute(&pool).await.unwrap();
    conn.execute("DELETE FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=703 AND parser_version=?",(CHAT,i64::from(version))).await.unwrap();
    assert_eq!(compare_source(&pool, &repo, user).await.unwrap().0, 702);
    drop(conn);
    drop(repo);
    let repo = open_worker(&path).await;
    assert_eq!(compare_source(&pool, &repo, user).await.unwrap().0, 702);
    // A malformed native timestamp is a refusal, not an apparently empty
    // source or a stale completion. No observation writer is present.
    let conn = repo.connect().unwrap();
    assert_eq!(conn.execute("UPDATE telegram_messages SET created_at='not-canonical' WHERE chat_id=? AND message_id=702",(CHAT,)).await.unwrap(),1);
    assert!(repo.staged_latest_shadow_link_evidence(user).await.is_err());
    assert!(repo.staged_latest_shadow_link_evidence(0).await.is_err());
    let mut rows = conn
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name='telegram_url_shadow_observations'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    // Distinct *relationship summary* source query has no digest tie-break
    // at LIMIT 128. Demonstrate two legal tie selections with different
    // counts. No arbitrary tie choice is accepted as native parity.
    let source_user = 7003_i64;
    sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json,created_at) VALUES($1,721,$2,'{}',now()-interval '1 hour'),($1,722,$2,'{}',now()-interval '1 hour')").bind(CHAT).bind(source_user).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive) SELECT $1,CASE WHEN n < 64 THEN 721 ELSE 722 END,$2,CASE WHEN n < 64 THEN n ELSE n-64 END,'url','visible_text',CASE WHEN n=128 THEN repeat('f',64) ELSE lpad(n::text,64,'0') END,CASE WHEN n=128 THEN 'example.invalid' ELSE 't.me' END,CASE WHEN n=128 THEN 'https://example.invalid/…' ELSE 'https://t.me/…' END,true FROM generate_series(0,128) n").bind(CHAT).bind(version).execute(&pool).await.unwrap();
    let tie_groups:(i64,i64)=sqlx::query_as("SELECT count(*),count(DISTINCT latest) FROM (SELECT max(message.created_at) latest FROM telegram_message_url_evidence evidence JOIN telegram_messages message ON message.chat_id=evidence.chat_id AND message.message_id=evidence.message_id WHERE message.chat_id=$1 AND message.user_id=$2 AND message.created_at>=now()-interval '24 hours' AND evidence.parser_version=$3 AND evidence.kind='url' GROUP BY evidence.target_sha256) g").bind(CHAT).bind(source_user).bind(version).fetch_one(&pool).await.unwrap();
    assert_eq!(tie_groups, (129, 1));
    let asc:i64=sqlx::query_scalar("SELECT count(*) FILTER(WHERE host='example.invalid') FROM (SELECT min(evidence.host) host FROM telegram_message_url_evidence evidence JOIN telegram_messages message ON message.chat_id=evidence.chat_id AND message.message_id=evidence.message_id WHERE message.chat_id=$1 AND message.user_id=$2 AND message.created_at>=now()-interval '24 hours' AND evidence.parser_version=$3 AND evidence.kind='url' GROUP BY evidence.target_sha256 ORDER BY max(message.created_at) DESC,evidence.target_sha256 ASC LIMIT 128) g").bind(CHAT).bind(source_user).bind(version).fetch_one(&pool).await.unwrap();
    let desc:i64=sqlx::query_scalar("SELECT count(*) FILTER(WHERE host='example.invalid') FROM (SELECT min(evidence.host) host FROM telegram_message_url_evidence evidence JOIN telegram_messages message ON message.chat_id=evidence.chat_id AND message.message_id=evidence.message_id WHERE message.chat_id=$1 AND message.user_id=$2 AND message.created_at>=now()-interval '24 hours' AND evidence.parser_version=$3 AND evidence.kind='url' GROUP BY evidence.target_sha256 ORDER BY max(message.created_at) DESC,evidence.target_sha256 DESC LIMIT 128) g").bind(CHAT).bind(source_user).bind(version).fetch_one(&pool).await.unwrap();
    assert_eq!((asc, desc), (0, 1));
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
#[cfg(feature = "moderation")]
async fn staged_native_shadow_relationship_source_pg_differential() {
    use crate::db::telegram::linked_refresh_native::{LINK_DDL, LINK_INDEX};
    use crate::features::{
        decision_audit::repo::embedded::NATIVE_SPAM_LABEL_EVENTS_DDL,
        url_feeds::{FeedSnapshot, MatchScope},
    };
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
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("shadow-relations.db");
    prepare_worker(&path, true).await;
    let repo = open_worker(&path).await;
    let mut cfg = worker_cfg();
    let user = 7002_i64;
    let source = -1_000_000_000_123_i64;
    let linked = -1_000_000_000_456_i64;
    let stale_source = -1_000_000_000_777_i64;
    let stale_linked = -1_000_000_000_789_i64;
    for id in [source, stale_source] {
        cfg.community
            .first_comment
            .routes
            .push(crate::config_file::FirstCommentRoute {
                source_channel_id: id,
                discussion_chat: "main".into(),
                post_signature_marker: String::new(),
                post_signature_aliases: vec![],
                blocked_post_terms: vec![],
                invite_label: String::new(),
                invite_url_env: None,
                prompt_profile: None,
            });
    }
    assert!(
        repo.staged_shadow_relationship_summary(&cfg, user, None)
            .await
            .is_err(),
        "missing source tables must not masquerade as empty"
    );
    assert!(
        repo.native_link_shadow_projection(&cfg, CHAT, user, None)
            .await
            .is_err(),
        "combined source must also refuse missing tables"
    );
    let conn = repo.connect().unwrap();
    for ddl in [LINK_DDL, LINK_INDEX, NATIVE_SPAM_LABEL_EVENTS_DDL] {
        conn.execute(ddl, ()).await.unwrap();
    }
    async fn pair(
        pool: &PgPool,
        repo: &TursoArchiveRepository,
        cfg: &Config,
        user: i64,
        feed: Option<&FeedSnapshot>,
    ) -> Json {
        let pg = crate::features::url_relations::recent_link_relationship_summary(
            pool, cfg, CHAT, user, feed,
        )
        .await
        .unwrap();
        let native = repo
            .staged_shadow_relationship_summary(cfg, user, feed)
            .await
            .unwrap();
        assert_eq!(native, pg);
        // Actual native read projection versus the existing PG observation
        // path, not two copies of the fixture's projection algorithm.
        let projection = repo
            .native_link_shadow_projection(cfg, CHAT, user, feed)
            .await
            .unwrap();
        crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
            pool, cfg, CHAT, user, feed,
        )
        .await
        .unwrap();
        let pg: (String, i16, Json) = sqlx::query_as(
            "SELECT source_fingerprint,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=$1 AND telegram_user_id=$2"
        ).bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(projection.relationships, native);
        assert_eq!(projection.observation.source_fingerprint, pg.0);
        assert_eq!(projection.observation.shadow_score, pg.1);
        assert_eq!(
            json!({"relationships":projection.relationships,"analysis":projection.observation.analysis}),
            pg.2
        );
        // A read projection neither admits a writer nor creates a queue or
        // observation table. The ordinary repository must remain unchanged.
        let conn = repo.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE name='telegram_url_shadow_observations'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        native
    }
    assert!(
        repo.native_link_shadow_projection(&cfg, CHAT - 1, user, None)
            .await
            .is_err()
    );
    let mut disabled = cfg.clone();
    disabled.community.moderation.qr_evidence_enabled = false;
    assert!(
        repo.native_link_shadow_projection(&disabled, CHAT, user, None)
            .await
            .is_err()
    );
    let empty = pair(&pool, &repo, &cfg, user, None).await;
    assert_eq!(empty["scanned_target_count"], 0);
    let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let recent = now - chrono::Duration::hours(1);
    let aged = now - chrono::Duration::days(31);
    let stamp = time_text(recent);
    for (s, l, t) in [(source, linked, recent), (stale_source, stale_linked, aged)] {
        sqlx::query("INSERT INTO telegram_linked_chat_cache(source_channel_id,linked_chat_id,observed_at,checked_at) VALUES($1,$2,$3,$3)").bind(s).bind(l).bind(t).execute(&pool).await.unwrap();
        conn.execute("INSERT INTO telegram_linked_chat_cache(source_channel_id,linked_chat_id,observed_at,checked_at) VALUES(?1,?2,?3,?3)",(s,l,time_text(t))).await.unwrap();
    }
    // Same typed message ingress populates real archive/chat-user/evidence
    // relations; synthetic labels and memberships below are source facts.
    fn text_msg(id: i32, user: i64, text: &str, at: DateTime<Utc>) -> Json {
        json!({"message_id":id,"date":at.timestamp(),"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":user,"first_name":"synthetic","is_bot":false},"text":text})
    }
    for (offset, peer, status, present, observed, spammer) in [
        (0, 8101, "member", true, recent, false),
        (1, 8102, "left", false, recent, true),
        (2, 8103, "banned", false, recent, false),
        (3, 8104, "member", true, aged, false),
    ] {
        let message: Message =
            serde_json::from_value(text_msg(800 + offset, peer, "fixture member", recent)).unwrap();
        save_both(&pool, &repo, &message, &cfg).await;
        sqlx::query("UPDATE telegram_chat_users SET member_status=$3,is_present=$4,member_observed_at=$5,membership_first_confirmed_at=$6,membership_last_confirmed_at=$6,is_spammer=$7 WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(peer).bind(status).bind(present).bind(observed).bind(aged).bind(spammer).execute(&pool).await.unwrap();
        conn.execute("UPDATE telegram_chat_users SET member_status=?3,is_present=?4,member_observed_at=?5,membership_first_confirmed_at=?6,membership_last_confirmed_at=?6,is_spammer=?7 WHERE chat_id=?1 AND telegram_user_id=?2",turso::params![CHAT,peer,status,i64::from(present),time_text(observed),time_text(aged),i64::from(spammer)]).await.unwrap();
    }
    // Same-time operator label tie resolves by ID; system event is excluded.
    for (peer, label, provider) in [
        (8102, "not_spam", "owner_review"),
        (8102, "spam", "owner_manual"),
        (8102, "not_spam", "system"),
        (8101, "not_spam", "legacy_backfill"),
    ] {
        sqlx::query("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,created_at) VALUES($1,$2,$3,$4,'fixture',$5)").bind(CHAT).bind(peer).bind(label).bind(provider).bind(recent).execute(&pool).await.unwrap();
        conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,created_at) VALUES(?1,?2,?3,?4,'fixture',?5)",(CHAT,peer,label,provider,stamp.as_str())).await.unwrap();
    }
    let mut mention = text_msg(820, user, "Current Former Banned Stale", recent);
    mention["entities"]=Json::Array([(0,7,8101),(8,6,8102),(15,6,8103),(22,5,8104)].into_iter().map(|(offset,length,peer)|json!({"type":"text_mention","offset":offset,"length":length,"user":{"id":peer,"first_name":"fixture","is_bot":false}})).collect());
    let links = "https://t.me/c/123/9 https://t.me/c/456/9 https://t.me/c/789/9 https://t.me/freshchan/42 https://t.me/freshbot?start=fixture https://t.me/ambiguousname https://t.me/stalealias https://t.me/inactivealias https://t.me/unknownfixture";
    for raw in [
        mention,
        text_msg(821, user, links, recent),
        text_msg(822, user, "https://example.invalid/visible", recent),
        text_msg(823, user, "https://example.invalid/forwarded", recent),
        text_msg(824, user, "https://example.invalid/old", aged),
        text_msg(825, 9999, "https://example.invalid/foreign", recent),
    ] {
        let id = i32::try_from(raw["message_id"].as_i64().unwrap()).unwrap();
        let created = DateTime::from_timestamp(raw["date"].as_i64().unwrap(), 0).unwrap();
        save_both(&pool, &repo, &serde_json::from_value(raw).unwrap(), &cfg).await;
        fixture_created_at(&pool, &repo, id, created).await;
    }
    sqlx::query(
        "UPDATE telegram_messages SET source_channel_id=$2 WHERE chat_id=$1 AND message_id=823",
    )
    .bind(CHAT)
    .bind(source)
    .execute(&pool)
    .await
    .unwrap();
    conn.execute(
        "UPDATE telegram_messages SET source_channel_id=?2 WHERE chat_id=?1 AND message_id=823",
        (CHAT, source),
    )
    .await
    .unwrap();
    for (name, peer, kind, provider, observed, active) in [
        ("freshbot", 8101, "bot", "user_update", recent, true),
        ("freshbot", 8101, "bot", "known_bot_refresh", recent, true),
        (
            "freshchan",
            linked,
            "channel",
            "configured_chat_refresh",
            recent,
            true,
        ),
        ("ambiguousname", 8102, "user", "user_update", recent, true),
        (
            "ambiguousname",
            8103,
            "user",
            "profile_refresh",
            recent,
            true,
        ),
        ("stalealias", 8104, "user", "user_update", aged, true),
        ("inactivealias", 8104, "user", "user_update", recent, false),
    ] {
        sqlx::query("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES($1,$2,$3,$4,$5,$6)").bind(name).bind(peer).bind(kind).bind(provider).bind(observed).bind(active).execute(&pool).await.unwrap();
        conn.execute("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES(?1,?2,?3,?4,?5,?6)",(name,peer,kind,provider,time_text(observed),i64::from(active))).await.unwrap();
    }
    let feed = FeedSnapshot::from_lines(
        "fixture",
        "CC0",
        "synthetic-relations",
        u64::try_from(now.timestamp()).unwrap(),
        3600,
        MatchScope::ExactUrl,
        "https://example.invalid/forwarded",
    )
    .unwrap();
    let current = pair(&pool, &repo, &cfg, user, Some(&feed)).await;
    assert_eq!(current["affiliated_telegram_message_links"], 3);
    assert_eq!(current["external_telegram_message_links"], 1);
    assert_eq!(current["locally_resolved_bots"], 1);
    assert_eq!(current["locally_resolved_chats"], 1);
    assert_eq!(current["locally_resolved_current_usernames"], 2);
    assert!(current["unresolved_telegram_links"].as_u64().unwrap() >= 4);
    assert_eq!(current["linked_user_id_targets"]["current_members"], 1);
    assert_eq!(current["linked_user_id_targets"]["former_members"], 1);
    assert_eq!(current["linked_user_id_targets"]["banned_members"], 1);
    assert_eq!(current["linked_user_id_targets"]["unresolved"], 1);
    assert_eq!(current["currently_flagged_spammer_user_links"], 1);
    assert_eq!(current["operator_confirmed_spammer_user_links"], 1);
    assert_eq!(current["operator_confirmed_normal_user_links"], 1);
    assert_eq!(current["unique_external_url_count"], 2);
    assert_eq!(
        current["verified_threat_feed_hit"], false,
        "forwarded raw URL must not be scanned"
    );
    let version = crate::db::url_evidence::URL_EVIDENCE_PARSER_VERSION;
    // Same canonical digest in visible and QR does not increase unique
    // count. QR feed hash lookup intentionally includes source-channel rows.
    sqlx::query("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation) SELECT chat_id,message_id,parser_version,125,kind,'qr',target_sha256,host,display_hint,privacy_sensitive,'external' FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=823 AND parser_version=$2 AND kind='url' LIMIT 1").bind(CHAT).bind(version).execute(&pool).await.unwrap();
    conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation,created_at) SELECT chat_id,message_id,parser_version,125,kind,'qr',target_sha256,host,display_hint,privacy_sensitive,'external',created_at FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=823 AND parser_version=?2 AND kind='url' LIMIT 1",(CHAT,i64::from(version))).await.unwrap();
    let qr = pair(&pool, &repo, &cfg, user, Some(&feed)).await;
    assert_eq!(qr["unique_external_url_count"], 2);
    assert_eq!(qr["external_qr_url_count"], 1);
    assert_eq!(qr["verified_threat_feed_hit"], true);
    // Different hints for one digest need a reviewed collation policy.
    conn.execute("UPDATE telegram_message_url_evidence SET display_hint='https://fixture-different.invalid/…' WHERE chat_id=? AND message_id=823 AND source='qr'",(CHAT,)).await.unwrap();
    assert!(
        repo.staged_shadow_relationship_summary(&cfg, user, Some(&feed))
            .await
            .unwrap_err()
            .to_string()
            .contains("collation")
    );
    conn.execute("UPDATE telegram_message_url_evidence SET display_hint=(SELECT display_hint FROM telegram_message_url_evidence v WHERE v.chat_id=?1 AND v.message_id=823 AND v.source='visible_text' LIMIT 1) WHERE chat_id=?1 AND message_id=823 AND source='qr'",(CHAT,)).await.unwrap();
    assert_eq!(pair(&pool, &repo, &cfg, user, Some(&feed)).await, qr);
    // Native digest and QR cutoff refusal (different existing source limits).
    for id in [830, 831, 832, 833] {
        let cutoff_user = if id < 832 { 7010 } else { 7011 };
        let at = if id == 833 {
            now - chrono::Duration::minutes(20)
        } else {
            recent
        };
        let msg: Message =
            serde_json::from_value(text_msg(id, cutoff_user, "fixture cutoff", at)).unwrap();
        repo.persist_incoming(&msg, &cfg, None).await.unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE telegram_messages SET created_at=?3 WHERE chat_id=?1 AND message_id=?2",
                (CHAT, i64::from(id), time_text(at))
            )
            .await
            .unwrap(),
            1
        );
    }
    for n in 0..129_i64 {
        let id = if n < 64 { 830 } else { 831 };
        let idx = if n < 64 { n } else { n - 64 };
        conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,created_at) VALUES(?1,?2,?3,?4,'url','visible_text',?5,'example.invalid','https://example.invalid/…',1,?6)",(CHAT,id,i64::from(version),idx,format!("{n:064x}"),stamp.as_str())).await.unwrap();
    }
    assert!(
        repo.staged_shadow_relationship_summary(&cfg, 7010, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("digest cutoff tie")
    );
    for n in 0..129_i64 {
        let id = if n < 128 { 832 } else { 833 };
        let idx = if n < 128 { n } else { 0 };
        conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation,created_at) VALUES(?1,?2,?3,?4,'url','qr',?5,'example.invalid','https://example.invalid/…',1,'external',?6)",(CHAT,id,i64::from(version),idx,"d".repeat(64),stamp.as_str())).await.unwrap();
    }
    assert_eq!(
        repo.staged_shadow_relationship_summary(&cfg, 7011, None)
            .await
            .unwrap()["unique_external_url_count"],
        1
    );
    assert!(
        repo.staged_shadow_relationship_summary(&cfg, 7011, Some(&feed))
            .await
            .unwrap_err()
            .to_string()
            .contains("QR evidence cutoff tie")
    );
    drop(conn);
    drop(repo);
    let repo = open_worker(&path).await;
    assert_eq!(pair(&pool, &repo, &cfg, user, Some(&feed)).await, qr);
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
#[cfg(feature = "moderation")]
async fn staged_native_shadow_promotional_source_pg_differential() {
    use crate::features::decision_audit::repo::embedded::authored_age_seconds;
    use crate::features::new_user_analysis::shadow_context_native::{self, ShadowPromoInputs};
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
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("shadow-promo-source.db");
    prepare_worker(&path, true).await;
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    async fn pair(
        pool: &PgPool,
        repo: &TursoArchiveRepository,
        cfg: &Config,
        user: i64,
    ) -> Option<ShadowPromoInputs> {
        let pg = shadow_context_native::pg_inputs(pool, CHAT, user, &cfg.community.instance.id)
            .await
            .unwrap();
        let native = repo.staged_shadow_promo_inputs(cfg, user).await.unwrap();
        match (&pg, &native) {
            (None, None) => {}
            (Some(p), Some(n)) => {
                assert_eq!(p.promotional_content(), n.promotional_content());
                // Both use the same PG rounding; independently pinned times
                // below test exact half-seconds. Actual loader clocks differ
                // by the two sequential synthetic transactions.
                match (p.chat_age_sec, n.chat_age_sec) {
                    (Some(p), Some(n)) => assert!((p - n).abs() <= 1),
                    (None, None) => {}
                    pair => panic!("age presence mismatch {pair:?}"),
                };
                let mut p = p.clone();
                let mut n = n.clone();
                p.chat_age_sec = None;
                n.chat_age_sec = None;
                assert_eq!(p, n);
            }
            _ => panic!("promotional source presence mismatch"),
        }
        native
    }
    let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let base = now - chrono::Duration::hours(1);
    let old = now - chrono::Duration::days(31);
    // Real PG numeric -> bigint, including negative values and half ties.
    let fixed = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    for (delta, rounded) in [
        (-1_500_001, -2),
        (-1_500_000, -2),
        (-1_499_999, -1),
        (-500_001, -1),
        (-500_000, -1),
        (-499_999, 0),
        (0, 0),
        (499_999, 0),
        (500_000, 1),
        (500_001, 1),
        (1_499_999, 1),
        (1_500_000, 2),
    ] {
        let finish = fixed + chrono::Duration::microseconds(delta);
        let pg: i64 = sqlx::query_scalar(
            "SELECT extract(epoch FROM ($1::timestamptz-$2::timestamptz))::bigint",
        )
        .bind(finish)
        .bind(fixed)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(pg, rounded);
        assert_eq!(authored_age_seconds(finish, fixed).unwrap(), pg);
    }
    assert!(pair(&pool, &repo, &cfg, 7002).await.is_none());
    assert!(
        pair(
            &pool,
            &repo,
            &cfg,
            crate::telegram::identity::CHANNEL_SENDER_PROXY_ID
        )
        .await
        .is_none()
    );
    async fn save_text(
        pool: &PgPool,
        repo: &TursoArchiveRepository,
        cfg: &Config,
        id: i32,
        user: i64,
        body: &str,
        at: DateTime<Utc>,
    ) {
        let message:Message=serde_json::from_value(json!({"message_id":id,"date":at.timestamp(),"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":user,"first_name":"fixture","is_bot":false},"text":body})).unwrap();
        save_both(pool, repo, &message, cfg).await;
        fixture_created_at(pool, repo, id, at).await;
    }
    // Real archive ingress establishes exact profile and chat-user source.
    // The following raw-source modifications represent synthetic imported
    // historical/service rows, including explicit key presence with NULL.
    let user = 7002;
    let review = "плачу за отзывы, 10к за 10 отзывов💵😉";
    for (id, body, at) in [
        (900, "fixture old service", old),
        (901, "Всем привет", base),
        (902, "fixture media", base + chrono::Duration::seconds(1)),
        (
            903,
            "fixture raw fallback",
            base + chrono::Duration::seconds(2),
        ),
        (904, review, base + chrono::Duration::seconds(3)),
        (
            905,
            "fixture blank media",
            base + chrono::Duration::seconds(4),
        ),
        (906, "fixture source channel", base),
        (907, "fixture sender chat", base),
        (908, "fixture automatic", base),
        (909, "fixture left event", old),
        (910, "fixture empty", base),
    ] {
        save_text(&pool, &repo, &cfg, id, user, body, at).await;
    }
    let conn = repo.connect().unwrap();
    for (id, text, raw, source, sender, automatic) in [
        (
            900,
            Some("fixture old service"),
            json!({"new_chat_members":null}),
            None,
            None,
            false,
        ),
        (902, None, json!({"photo":null}), None, None, false),
        (
            903,
            None,
            json!({"text":"raw fallback only"}),
            None,
            None,
            false,
        ),
        (905, Some("   "), json!({"photo":null}), None, None, false),
        (
            906,
            Some("fixture source channel"),
            json!({}),
            Some(-10077_i64),
            None,
            false,
        ),
        (
            907,
            Some("fixture sender chat"),
            json!({}),
            None,
            Some(-10078_i64),
            false,
        ),
        (908, Some("fixture automatic"), json!({}), None, None, true),
        (
            909,
            Some("fixture left event"),
            json!({"left_chat_member":null}),
            None,
            None,
            false,
        ),
        (910, Some("   "), json!({}), None, None, false),
    ] {
        sqlx::query("UPDATE telegram_messages SET text=$3,raw_json=$4,source_channel_id=$5,sender_chat_id=$6,is_automatic_forward=$7 WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(id).bind(text).bind(&raw).bind(source).bind(sender).bind(automatic).execute(&pool).await.unwrap();
        conn.execute("UPDATE telegram_messages SET text=?3,raw_json=?4,source_channel_id=?5,sender_chat_id=?6,is_automatic_forward=?7 WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(id),text,serde_json::to_string(&raw).unwrap(),source,sender,i64::from(automatic)]).await.unwrap();
    }
    let current = pair(&pool, &repo, &cfg, user).await.unwrap();
    assert_eq!(current.message_count, 5);
    assert_eq!(current.first_message_text.as_deref(), Some("Всем привет"));
    assert_eq!(
        current.recent_message_texts,
        vec!["   ", review, "Всем привет"]
    );
    assert!(
        current
            .chat_age_sec
            .is_some_and(|age| (3599..=3660).contains(&age))
    );
    assert!(
        current.promotional_content(),
        "review-only later message included"
    );
    for id in 911..916 {
        save_text(
            &pool,
            &repo,
            &cfg,
            id,
            user,
            "fixture neutral",
            base + chrono::Duration::seconds(i64::from(id - 900)),
        )
        .await;
    }
    let later = pair(&pool, &repo, &cfg, user).await.unwrap();
    assert_eq!(later.message_count, 10);
    assert_eq!(later.recent_message_texts, vec!["fixture neutral"; 5]);
    assert!(
        !later.promotional_content(),
        "later campaign outside exact recent five must not survive"
    );
    let other = 7003;
    save_text(&pool, &repo, &cfg, 920, other, "Всем привет", base).await;
    save_text(
        &pool,
        &repo,
        &cfg,
        921,
        other,
        "ДАМ В ДОЛГ!!!",
        base + chrono::Duration::seconds(1),
    )
    .await;
    let legacy_late = pair(&pool, &repo, &cfg, other).await.unwrap();
    assert!(
        !legacy_late.promotional_content(),
        "legacy short-circuit classifier not applied to later messages"
    );
    for (observed, expected) in [(Some(old), false), (Some(base), true), (None, false)] {
        sqlx::query("UPDATE telegram_user_profiles SET personal_channel_has_adult_links=true,personal_channel_refreshed_at=$2 WHERE telegram_user_id=$1").bind(other).bind(observed).execute(&pool).await.unwrap();
        conn.execute("UPDATE telegram_user_profiles SET personal_channel_has_adult_links=1,personal_channel_refreshed_at=?2 WHERE telegram_user_id=?1",(other,observed.map(time_text))).await.unwrap();
        let actual = pair(&pool, &repo, &cfg, other).await.unwrap();
        assert_eq!(actual.personal_channel_has_adult_links, expected);
        assert_eq!(actual.promotional_content(), expected);
    }
    // PG first nonblank text tie has no ID tie-break. Refuse distinct
    // candidate texts; identical text tie remains an exact input.
    save_text(&pool, &repo, &cfg, 930, 7004, "fixture A", base).await;
    save_text(&pool, &repo, &cfg, 931, 7004, "fixture B", base).await;
    assert!(
        repo.staged_shadow_promo_inputs(&cfg, 7004)
            .await
            .unwrap_err()
            .to_string()
            .contains("first authored text tie")
    );
    save_text(&pool, &repo, &cfg, 932, 7005, "fixture same", base).await;
    save_text(&pool, &repo, &cfg, 933, 7005, "fixture same", base).await;
    assert_eq!(
        pair(&pool, &repo, &cfg, 7005)
            .await
            .unwrap()
            .first_message_text
            .as_deref(),
        Some("fixture same")
    );
    drop(conn);
    drop(repo);
    let repo = open_worker(&path).await;
    assert_eq!(
        pair(&pool, &repo, &cfg, user)
            .await
            .unwrap()
            .recent_message_texts,
        vec!["fixture neutral"; 5]
    );
    let conn = repo.connect().unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE telegram_messages SET raw_json='[]' WHERE chat_id=? AND message_id=933",
            (CHAT,)
        )
        .await
        .unwrap(),
        1
    );
    assert!(repo.staged_shadow_promo_inputs(&cfg, 7005).await.is_err());
    let mut obs = conn
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name='telegram_url_shadow_observations'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(obs.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
#[cfg(feature = "moderation")]
async fn staged_native_shadow_atomic_observation_owner_pg_differential() {
    use super::super::derived_workers::shadow_materialization_fixture::{
        FIXTURE_DB, ShadowMaterializationOwner, SyntheticShadowReceipt,
    };
    use crate::db::telegram::linked_refresh_native::{LINK_DDL, LINK_INDEX};
    use crate::features::{
        decision_audit::repo::embedded::NATIVE_SPAM_LABEL_EVENTS_DDL,
        url_feeds::{FeedSnapshot, MatchScope},
    };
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
    use std::os::unix::fs::PermissionsExt;
    let private_dir = || {
        tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    };
    let tmp = private_dir();
    let reference = private_dir();
    let bad_reference = private_dir();
    let path = tmp.path().join(FIXTURE_DB);
    let reference_path = reference.path().join(FIXTURE_DB);
    let bad_reference_path = bad_reference.path().join(FIXTURE_DB);
    // Same exact predefined fixture DDL, separately prepared empty reference
    // and real source fixture. No imported witness or copied runtime file.
    for path in [&path, &reference_path, &bad_reference_path] {
        prepare_worker(path, true).await;
        let repo = open_worker(path).await;
        // Original archive/QR stage only. The standalone label read table
        // is installed after the last real edit, because the ordinary edit
        // writer correctly refuses a partial Decision revocation closure.
        drop(repo);
    }
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    let instance = cfg.community.instance.id.clone();
    let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let base = now - chrono::Duration::minutes(10);
    let feed = FeedSnapshot::from_lines(
        "fixture",
        "CC0",
        "synthetic-owner-revision",
        u64::try_from(now.timestamp()).unwrap(),
        3600,
        MatchScope::ExactUrl,
        "https://example.invalid/positive\nhttps://example.invalid/obsolete",
    )
    .unwrap();
    fn synthetic_photo(
        id: i32,
        user: i64,
        unique: &str,
        caption: &str,
        created: DateTime<Utc>,
        edit: Option<i64>,
    ) -> Message {
        let mut raw = serde_json::to_value(photo(id, unique, caption, edit)).unwrap();
        raw["from"]["id"] = json!(user);
        raw["date"] = json!(created.timestamp());
        serde_json::from_value(raw).unwrap()
    }
    // Real QR completion enqueues both shadow jobs; one actor retains
    // current links, another edits away the old media before handoff.
    for (id, user, unique, caption, target) in [
        (
            950,
            7002,
            "positive-photo",
            "ДАМ В ДОЛГ!!! https://example.invalid/positive",
            "https://example.invalid/positive",
        ),
        (
            951,
            7003,
            "old-photo",
            "https://example.invalid/obsolete",
            "https://example.invalid/obsolete",
        ),
    ] {
        save_both(
            &pool,
            &repo,
            &synthetic_photo(id, user, unique, caption, base, None),
            &cfg,
        )
        .await;
        fixture_created_at(&pool, &repo, id, base).await;
        let (pg, native) = claim(&pool, &repo).await;
        let urls = [QrUrlEvidence {
            target: target.into(),
            relation: QrUrlRelation::External,
        }];
        assert_eq!(
            url_evidence::replace_qr_evidence_for_job(&pool, &instance, &pg, &urls)
                .await
                .unwrap(),
            repo.complete_qr_scan_job(&instance, &native, &urls)
                .await
                .unwrap()
        );
    }
    let old_pg = url_evidence::claim_next_url_shadow_refresh_job(&pool, &instance)
        .await
        .unwrap()
        .unwrap();
    let old_native = repo
        .claim_url_shadow_refresh_job(&instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_pg.telegram_user_id, 7002);
    assert_eq!(old_native.telegram_user_id, 7002);
    assert_eq!(old_pg.evidence_revision, old_native.evidence_revision);
    // Accepted source revision changes the second actor's content and media,
    // retaining the historical queued wakeup but clearing its obsolete URLs.
    save_both(
        &pool,
        &repo,
        &synthetic_photo(
            951,
            7003,
            "new-photo",
            "fixture neutral",
            base,
            Some(now.timestamp()),
        ),
        &cfg,
    )
    .await;
    assert!(
        repo.staged_latest_shadow_link_evidence(7003)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        crate::features::new_user_analysis::load_latest_link_evidence(&pool, CHAT, 7003)
            .await
            .unwrap()
            .is_none()
    );
    let conn = repo.connect().unwrap();
    // Expired lease is a source fixture fact before handoff, not a bypass
    // through the observation owner. Pin explicit due ordering on both.
    let expired = now - chrono::Duration::minutes(1);
    for (user, retry) in [
        (7002, now - chrono::Duration::hours(2)),
        (7003, now - chrono::Duration::hours(1)),
    ] {
        sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET retry_at=$3 WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).bind(retry).execute(&pool).await.unwrap();
        conn.execute("UPDATE telegram_url_shadow_refresh_jobs SET retry_at=?3 WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user,time_text(retry))).await.unwrap();
    }
    sqlx::query("UPDATE telegram_url_shadow_refresh_jobs SET lease_expires_at=$2 WHERE id=$1")
        .bind(old_pg.id)
        .bind(expired)
        .execute(&pool)
        .await
        .unwrap();
    conn.execute(
        "UPDATE telegram_url_shadow_refresh_jobs SET lease_expires_at=?2 WHERE id=?1",
        (old_native.id, time_text(expired)),
    )
    .await
    .unwrap();
    drop(conn);
    drop(repo);
    // Prepare the exact observation schema offline, then close these fixture
    // handles. The ordinary and full writer remain forbidden on this file.
    for path in [&path, &reference_path, &bad_reference_path] {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [LINK_DDL, LINK_INDEX, NATIVE_SPAM_LABEL_EVENTS_DDL] {
            conn.execute(ddl, ()).await.unwrap();
        }
        conn.execute(derived::NATIVE_URL_SHADOW_OBSERVATIONS_DDL, ())
            .await
            .unwrap();
        conn.execute(derived::NATIVE_URL_SHADOW_OBSERVATIONS_INDEX, ())
            .await
            .unwrap();
    }
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err()
    );
    let ordinary = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    assert!(
        TursoArchiveRepository::from_database_with_qr_worker(
            ordinary, CHAT, MSG_FLOOR, EDIT_FLOOR, 0, 0
        )
        .await
        .is_err()
    );
    let floors = [MSG_FLOOR, EDIT_FLOOR, 0, 0];
    // A separate deliberately wrong reference never mutates the good
    // independent fixture or relies on DROP restoring catalogue state.
    {
        let db = turso::Builder::new_local(bad_reference_path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute("CREATE TABLE wrong_fixture_schema(x INTEGER)", ())
            .await
            .unwrap();
    }
    assert!(
        SyntheticShadowReceipt::seal(&tmp, &bad_reference, &cfg, CHAT, floors, Some(feed.clone()))
            .await
            .is_err()
    );
    let receipt =
        SyntheticShadowReceipt::seal(&tmp, &reference, &cfg, CHAT, floors, Some(feed.clone()))
            .await
            .unwrap();
    let mut wrong_cfg = cfg.clone();
    wrong_cfg.community.instance.id = "wrong-fixture-instance".into();
    assert!(
        ShadowMaterializationOwner::open(&receipt, &wrong_cfg)
            .await
            .is_err()
    );
    assert!(
        ShadowMaterializationOwner::open(&receipt.wrong_schema_for_test(), &cfg)
            .await
            .is_err()
    );
    let owner = ShadowMaterializationOwner::open(&receipt, &cfg)
        .await
        .unwrap();
    assert!(
        ShadowMaterializationOwner::open(&receipt, &cfg)
            .await
            .is_err(),
        "second owner must not acquire lock"
    );
    assert!(owner.observation(7002).await.unwrap().is_none());
    let positive = owner.claim().await.unwrap().unwrap();
    let pg_positive = url_evidence::claim_next_url_shadow_refresh_job(&pool, &instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(positive.telegram_user_id, 7002);
    assert_eq!(positive.evidence_revision, old_native.evidence_revision);
    assert!(positive.lease_generation > old_native.lease_generation);
    assert_eq!(
        (
            positive.telegram_user_id,
            &positive.evidence_revision,
            positive.attempts,
            positive.lease_generation
        ),
        (
            pg_positive.telegram_user_id,
            &pg_positive.evidence_revision,
            pg_positive.attempts,
            pg_positive.lease_generation
        )
    );
    assert!(owner.complete(&old_native, false).await.is_err());
    assert!(owner.fail(&old_native, "stale").await.is_err());
    let before = owner.queue_state(&positive).await.unwrap();
    assert_eq!(before.0, "leased");
    assert!(
        owner
            .complete(&positive, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("rollback after observation upsert")
    );
    assert!(owner.observation(7002).await.unwrap().is_none());
    assert_eq!(owner.queue_state(&positive).await.unwrap(), before);
    owner.complete(&positive, false).await.unwrap();
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7002,
        Some(&feed),
    )
    .await
    .unwrap();
    url_evidence::finish_url_shadow_refresh_job(&pool, &pg_positive, None)
        .await
        .unwrap();
    async fn assert_pg(
        pool: &PgPool,
        owner: &ShadowMaterializationOwner<'_>,
        user: i64,
    ) -> super::super::derived_workers::shadow_materialization_fixture::FixtureObservation {
        let pg:(String,i16,Json)=sqlx::query_as("SELECT source_fingerprint::text,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
        let native = owner.observation(user).await.unwrap().unwrap();
        assert_eq!(
            (&native.fingerprint, native.score, &native.evidence),
            (&pg.0, pg.1, &pg.2)
        );
        native
    }
    let observed_positive = assert_pg(&pool, &owner, 7002).await;
    assert!(observed_positive.score > 0);
    assert_eq!(owner.queue_state(&positive).await.unwrap().0, "completed");
    assert!(
        owner.complete(&positive, false).await.is_err(),
        "cannot acknowledge twice"
    );
    assert_eq!(
        owner.observation(7002).await.unwrap().unwrap(),
        observed_positive
    );
    let negative = owner.claim().await.unwrap().unwrap();
    let pg_negative = url_evidence::claim_next_url_shadow_refresh_job(&pool, &instance)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(negative.telegram_user_id, 7003);
    assert_eq!(negative.evidence_revision, pg_negative.evidence_revision);
    owner.complete(&negative, false).await.unwrap();
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7003,
        Some(&feed),
    )
    .await
    .unwrap();
    url_evidence::finish_url_shadow_refresh_job(&pool, &pg_negative, None)
        .await
        .unwrap();
    let observed_zero = assert_pg(&pool, &owner, 7003).await;
    assert_eq!(observed_zero.score, 0);
    assert_eq!(
        observed_zero.evidence["relationships"]["unique_external_url_count"],
        0
    );
    let positive_final = owner.queue_state(&positive).await.unwrap();
    let negative_final = owner.queue_state(&negative).await.unwrap();
    assert_eq!(negative_final.0, "completed");
    assert!(owner.claim().await.unwrap().is_none());
    drop(owner);
    let owner = ShadowMaterializationOwner::open(&receipt, &cfg)
        .await
        .unwrap();
    assert_eq!(
        owner.observation(7002).await.unwrap().unwrap(),
        observed_positive
    );
    assert_eq!(
        owner.observation(7003).await.unwrap().unwrap(),
        observed_zero
    );
    assert_eq!(owner.queue_state(&positive).await.unwrap(), positive_final);
    assert_eq!(owner.queue_state(&negative).await.unwrap(), negative_final);
    assert!(owner.complete(&old_native, false).await.is_err());
    assert!(owner.claim().await.unwrap().is_none());
    drop(owner);
    // An outside synthetic source change after owner shutdown invalidates
    // this frozen receipt before any writable builder can be reopened.
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "UPDATE telegram_messages SET text='fixture tamper' WHERE chat_id=? AND message_id=950",
            (CHAT,),
        )
        .await
        .unwrap();
    }
    assert!(
        ShadowMaterializationOwner::open(&receipt, &cfg)
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
#[cfg(feature = "moderation")]
async fn staged_native_shadow_mutable_observation_owner_pg_differential() {
    use super::super::derived_workers::shadow_materialization_fixture::{
        FIXTURE_DB, MutableShadowFixture, MutableShadowOwner,
    };
    use crate::db::telegram::linked_refresh_native::{LINK_DDL, LINK_INDEX};
    use crate::features::decision_audit::repo::embedded::revocation::prepare_revocation_fixture;
    use crate::features::url_feeds::{FeedSnapshot, MatchScope};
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
    use std::os::unix::fs::PermissionsExt;
    let private_dir = || {
        tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    };
    let tmp = private_dir();
    let reference = private_dir();
    let path = tmp.path().join(FIXTURE_DB);
    for path in [&path, &reference.path().join(FIXTURE_DB)] {
        prepare_worker(path, true).await;
        // Same initial exact archive/poll schema preparation as the sealed
        // observation fixture, before installing the Decision complement.
        drop(open_worker(path).await);
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [
            LINK_DDL,
            LINK_INDEX,
            derived::NATIVE_URL_SHADOW_OBSERVATIONS_DDL,
            derived::NATIVE_URL_SHADOW_OBSERVATIONS_INDEX,
        ] {
            conn.execute(ddl, ()).await.unwrap();
        }
        prepare_revocation_fixture(&conn).await.unwrap();
    }
    let cfg = worker_cfg();
    let instance = cfg.community.instance.id.clone();
    let now = Utc::now();
    let feed = FeedSnapshot::from_lines(
        "fixture",
        "CC0",
        "mutable-fixture",
        u64::try_from(now.timestamp()).unwrap(),
        3600,
        MatchScope::ExactUrl,
        "https://example.invalid/positive\nhttps://example.invalid/new",
    )
    .unwrap();
    let fixture = MutableShadowFixture::seal_empty(
        &tmp,
        &reference,
        &cfg,
        CHAT,
        [MSG_FLOOR, EDIT_FLOOR, 0, 0],
        Some(feed.clone()),
    )
    .await
    .unwrap();
    assert!(
        TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .is_err()
    );
    let owner = MutableShadowOwner::open(&fixture, &cfg).await.unwrap();
    assert!(MutableShadowOwner::open(&fixture, &cfg).await.is_err());
    let make = |unique: &str, caption: &str, edit: Option<i64>| {
        let mut raw = serde_json::to_value(photo(980, unique, caption, edit)).unwrap();
        raw["date"] = json!(now.timestamp() - 120);
        serde_json::from_value::<Message>(raw).unwrap()
    };
    let msg = make("old", "https://example.invalid/positive", None);
    let native = owner.persist(&msg, false).await.unwrap();
    let pg = save_telegram_message(&pool, &msg, &cfg).await.unwrap();
    assert_eq!(
        (native.0.inserted, native.0.applied, native.1),
        (pg.inserted, pg.applied, false)
    );
    let qr = owner.claim_qr().await.unwrap().unwrap();
    let pqr = url_evidence::claim_next_qr_scan_job(&pool)
        .await
        .unwrap()
        .unwrap();
    let urls = [QrUrlEvidence {
        target: "https://example.invalid/positive".into(),
        relation: QrUrlRelation::External,
    }];
    assert_eq!(
        owner.complete_qr(&qr, &urls).await.unwrap(),
        url_evidence::replace_qr_evidence_for_job(&pool, &instance, &pqr, &urls)
            .await
            .unwrap()
    );
    let first = owner.claim().await.unwrap().unwrap();
    let pfirst = url_evidence::claim_next_url_shadow_refresh_job(&pool, &instance)
        .await
        .unwrap()
        .unwrap();
    owner.complete(&first, false).await.unwrap();
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7002,
        Some(&feed),
    )
    .await
    .unwrap();
    url_evidence::finish_url_shadow_refresh_job(&pool, &pfirst, None)
        .await
        .unwrap();
    let initial = owner.observation(7002).await.unwrap().unwrap();
    assert!(initial.score > 0);
    // Real accepted edit after observation, followed by new QR wakeup.
    let edited = make(
        "next",
        "https://example.invalid/new",
        Some(now.timestamp() - 30),
    );
    let native = owner.persist(&edited, false).await.unwrap();
    let pg = save_edited_telegram_message(&pool, &edited, &cfg)
        .await
        .unwrap();
    assert!(native.0.applied && native.1 && pg.applied);
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7002,
        Some(&feed),
    )
    .await
    .unwrap();
    let qr = owner.claim_qr().await.unwrap().unwrap();
    let pqr = url_evidence::claim_next_qr_scan_job(&pool)
        .await
        .unwrap()
        .unwrap();
    let urls = [QrUrlEvidence {
        target: "https://example.invalid/new".into(),
        relation: QrUrlRelation::External,
    }];
    assert_eq!(
        owner.complete_qr(&qr, &urls).await.unwrap(),
        url_evidence::replace_qr_evidence_for_job(&pool, &instance, &pqr, &urls)
            .await
            .unwrap()
    );
    let old = owner.claim().await.unwrap().unwrap();
    let pold = url_evidence::claim_next_url_shadow_refresh_job(&pool, &instance)
        .await
        .unwrap()
        .unwrap();
    let before = owner.observation(7002).await.unwrap().unwrap();
    // Archive commit remains accepted when the distinct direct refresh fails.
    let neutral = make("neutral", "fixture neutral", Some(now.timestamp() - 20));
    let native = owner.persist(&neutral, true).await.unwrap();
    let pg = save_edited_telegram_message(&pool, &neutral, &cfg)
        .await
        .unwrap();
    assert!(native.0.applied && !native.1 && pg.applied);
    assert_eq!(owner.observation(7002).await.unwrap().unwrap(), before);
    let rejected = owner.persist(&edited, false).await.unwrap();
    let pg = save_edited_telegram_message(&pool, &edited, &cfg)
        .await
        .unwrap();
    assert!(!rejected.0.applied && !rejected.1 && !pg.applied);
    assert_eq!(owner.observation(7002).await.unwrap().unwrap(), before);
    // Direct current refresh does not acknowledge the still claimed wakeup.
    let neutral = make(
        "neutral",
        "fixture neutral again",
        Some(now.timestamp() - 10),
    );
    let native = owner.persist(&neutral, false).await.unwrap();
    let pg = save_edited_telegram_message(&pool, &neutral, &cfg)
        .await
        .unwrap();
    assert!(native.0.applied && native.1 && pg.applied);
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7002,
        Some(&feed),
    )
    .await
    .unwrap();
    let zero = owner.observation(7002).await.unwrap().unwrap();
    assert_eq!(zero.score, 0);
    assert!(owner.complete(&first, false).await.is_err());
    assert!(
        owner
            .complete(&old, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("synthetic claimed refresh rollback")
    );
    assert_eq!(owner.observation(7002).await.unwrap().unwrap(), zero);
    owner.complete(&old, false).await.unwrap();
    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
        &pool,
        &cfg,
        CHAT,
        7002,
        Some(&feed),
    )
    .await
    .unwrap();
    url_evidence::finish_url_shadow_refresh_job(&pool, &pold, None)
        .await
        .unwrap();
    let expected:(String,i16,Json)=sqlx::query_as("SELECT source_fingerprint::text,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(7002_i64).fetch_one(&pool).await.unwrap();
    let committed = owner.observation(7002).await.unwrap().unwrap();
    assert_eq!(
        (&committed.fingerprint, committed.score, &committed.evidence),
        (&expected.0, expected.1, &expected.2)
    );
    assert!(owner.complete(&old, false).await.is_err());
    drop(owner);
    let owner = MutableShadowOwner::open(&fixture, &cfg).await.unwrap();
    assert_eq!(owner.observation(7002).await.unwrap().unwrap(), committed);
}

#[cfg(feature = "moderation")]
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn native_qr_common_scan_and_media_freshness_actual_pg_differential() {
    use crate::db::telegram::linked_refresh_native::{LINK_DDL, LINK_INDEX};
    use crate::features::qr_url::{
        fixture_qr_freshness_both, fixture_scan_both, fixture_scan_both_with_bot,
    };
    use axum::{
        Json as AxumJson, Router,
        routing::{get, post},
    };
    use teloxide::prelude::*;

    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&ds).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "160014"
    );
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_messages")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("qr-common.db");
    prepare_worker(&path, true).await;
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [LINK_DDL, LINK_INDEX] {
            conn.execute(ddl, ()).await.unwrap();
        }
    }
    let repo = open_worker(&path).await;
    let cfg = worker_cfg();
    repo.validate_qr_scan_profile(&cfg).await.unwrap();
    let now = Utc::now();
    let stale = now - chrono::TimeDelta::hours(25);
    for (name, peer_id, kind, at, active) in [
        ("fixturechat", CHAT, "supergroup", now, true),
        ("fixtureoutside", -1006666, "channel", now, true),
        ("fixtureambiguous", CHAT, "supergroup", now, true),
        ("fixtureambiguous", -1006666, "channel", now, true),
        ("fixturestale", CHAT, "supergroup", stale, true),
        ("fixtureinactive", CHAT, "supergroup", now, false),
        ("fixture_qr_alias", CHAT, "supergroup", now, true),
    ] {
        sqlx::query("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES($1,$2,$3,'configured_chat_refresh',$4,$5)").bind(name).bind(peer_id).bind(kind).bind(at).bind(active).execute(&pool).await.unwrap();
        repo.connect().unwrap().execute("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES(?1,?2,?3,'configured_chat_refresh',?4,?5)",
            (name,peer_id,kind,time_text(at),i64::from(active))).await.unwrap();
    }
    let current = photo(1701, "fixture-current", "caption", None);
    save_both(&pool, &repo, &current, &cfg).await;
    let changed = photo(1701, "other-file", "caption", None);
    for (msg, want) in [
        (&current, true),
        (&changed, false),
        (&photo(1702, "missing", "caption", None), false),
    ] {
        let (p, n) = fixture_qr_freshness_both(&pool, &repo, msg).await;
        assert_eq!(p.unwrap(), want);
        assert_eq!(n.unwrap(), want);
    }
    let mut protected_wire = serde_json::to_value(&current).unwrap();
    protected_wire["has_protected_content"] = json!(true);
    let protected: Message = serde_json::from_value(protected_wire.clone()).unwrap();
    let (p, n) = fixture_qr_freshness_both(&pool, &repo, &protected).await;
    assert!(!p.unwrap() && !n.unwrap());
    let mut other_wire = serde_json::to_value(&current).unwrap();
    other_wire["chat"]["id"] = json!(CHAT - 1);
    let other: Message = serde_json::from_value(other_wire).unwrap();
    let (p, n) = fixture_qr_freshness_both(&pool, &repo, &other).await;
    assert!(
        !p.unwrap() && n.is_err(),
        "native source refuses a foreign chat"
    );

    // Policy changes in the persisted current message must hide a previously
    // valid snapshot. These are isolated fixture rows, not Telegram traffic.
    sqlx::query("UPDATE telegram_messages SET raw_json=$3 WHERE chat_id=$1 AND message_id=$2")
        .bind(CHAT)
        .bind(1701)
        .bind(&protected_wire)
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_messages SET raw_json=?3 WHERE chat_id=?1 AND message_id=?2",
            (CHAT, 1701_i64, protected_wire.to_string()),
        )
        .await
        .unwrap();
    let (p, n) = fixture_qr_freshness_both(&pool, &repo, &current).await;
    assert!(!p.unwrap() && !n.unwrap());
    let malformed = json!(["synthetic wrong media shape"]);
    sqlx::query("UPDATE telegram_messages SET raw_json=$3 WHERE chat_id=$1 AND message_id=$2")
        .bind(CHAT)
        .bind(1701)
        .bind(&malformed)
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_messages SET raw_json=?3 WHERE chat_id=?1 AND message_id=?2",
            (CHAT, 1701_i64, malformed.to_string()),
        )
        .await
        .unwrap();
    let (p, n) = fixture_qr_freshness_both(&pool, &repo, &current).await;
    assert!(
        p.is_err() && n.is_err(),
        "invalid stored media must fail closed"
    );
    let original_wire = serde_json::to_value(&current).unwrap();
    sqlx::query("UPDATE telegram_messages SET raw_json=$3 WHERE chat_id=$1 AND message_id=$2")
        .bind(CHAT)
        .bind(1701)
        .bind(&original_wire)
        .execute(&pool)
        .await
        .unwrap();
    repo.connect()
        .unwrap()
        .execute(
            "UPDATE telegram_messages SET raw_json=?3 WHERE chat_id=?1 AND message_id=?2",
            (CHAT, 1701_i64, original_wire.to_string()),
        )
        .await
        .unwrap();

    let payloads = [
        "https://t.me/fixturechat/1",
        "https://t.me/fixtureoutside/2",
        "https://t.me/fixtureambiguous/3",
        "https://t.me/fixturestale/4",
        "https://t.me/fixtureinactive/5",
        "https://example.org/qr",
        "https://t.me/fixturechat/1",
    ]
    .map(|s| s.as_bytes().to_vec())
    .to_vec();
    let (pg, native) = fixture_scan_both(&pool, &repo, &cfg, payloads, false).await;
    assert_eq!(pg, Ok(true));
    assert_eq!(native, Ok(true));
    let (qr, ev, _runs, shadow) = compare(&pool, &repo).await;
    assert_eq!(qr[0][3], "succeeded");
    assert_eq!(shadow.len(), 1);
    let relations: Vec<_> = ev
        .iter()
        .filter(|row| row[4] == "qr")
        .map(|row| row[9].as_str().unwrap())
        .collect();
    assert_eq!(
        relations,
        vec![
            "affiliated",
            "external",
            "unresolved",
            "unresolved",
            "unresolved",
            "external"
        ]
    );

    // Second scan fails through the exact shared retry loop; neither store
    // commits QR evidence or another shadow request for this failed decode.
    let second = photo(1702, "fixture-failure", "caption", None);
    save_both(&pool, &repo, &second, &cfg).await;
    let (pg, native) = fixture_scan_both(&pool, &repo, &cfg, vec![], true).await;
    assert_eq!((pg, native), (Ok(true), Ok(true)));
    let (qr, ev, _, shadow) = compare(&pool, &repo).await;
    assert_eq!(qr[1][3], "pending");
    assert_eq!(qr[1][8], "image_decode_failed");
    assert!(ev.iter().all(|row| row[0] != 1702 || row[4] != "qr"));
    assert_eq!(shadow.len(), 1);
    assert_eq!(
        fixture_scan_both(&pool, &repo, &cfg, vec![], false).await,
        (Ok(false), Ok(false))
    );

    // Real bounded download and actual QR decoder, via the same in-process
    // loopback Bot API fixture for both stores. No production Telegram.
    const PNG: &[u8] = include_bytes!("../../../../../../tests/fixtures/deep_audit_qr.png");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/botfixture/GetFile",
            post(|| async {
                AxumJson(json!({"ok":true,"result":{
                    "file_id":"fixture","file_unique_id":"fixture-wire",
                    "file_size":PNG.len(),"file_path":"fixture.png"
                }}))
            }),
        )
        .route("/file/botfixture/fixture.png", get(|| async { PNG }));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let bot = Bot::new("fixture").set_api_url(format!("http://{address}/").parse().unwrap());
    save_both(
        &pool,
        &repo,
        &photo(1703, "fixture-wire", "caption", None),
        &cfg,
    )
    .await;
    let (p, n) = fixture_scan_both_with_bot(&pool, &repo, &cfg, &bot).await;
    server.abort();
    assert_eq!((p, n), (Ok(true), Ok(true)));
    let (qr, ev, runs, shadow) = compare(&pool, &repo).await;
    assert_eq!(qr[2][3], "succeeded");
    let wire = ev
        .iter()
        .filter(|row| row[0] == 1703 && row[4] == "qr")
        .collect::<Vec<_>>();
    assert_eq!(wire.len(), 1);
    assert_eq!(wire[0][9], "affiliated");
    assert_eq!(shadow.len(), 2);

    // Refuse the wrong feature profile or incomplete exact link schema
    // before ever claiming another native QR job.
    let mut disabled = cfg.clone();
    disabled.community.moderation.qr_evidence_enabled = false;
    assert!(repo.validate_qr_scan_profile(&disabled).await.is_err());
    repo.connect()
        .unwrap()
        .execute("DROP INDEX telegram_linked_chat_cache_fresh_idx", ())
        .await
        .unwrap();
    assert!(repo.validate_qr_scan_profile(&cfg).await.is_err());
    assert_eq!(compare(&pool, &repo).await, (qr, ev, runs, shadow));
}

#[cfg(feature = "moderation")]
async fn exercise_ordinary_audit_activity(pool: Option<&PgPool>) {
    use crate::features::new_user_analysis::audit_activity_native::{
        pg_authored_activity, pg_long_evidence,
    };
    use crate::features::new_user_analysis::audit_profile_native::{
        pg_full_snapshot_for_test, pg_profile_facts,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ordinary-audit-activity.db");
    prepare(&path).await;
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL] {
            conn.execute(ddl, ()).await.unwrap();
        }
        const PROFILE_SCHEMA: &str = include_str!(
            "../../../../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
        );
        for table in [
            "telegram_profile_identity_observations",
            "shared_spam_reputation",
            "telegram_chat_member_events",
            "telegram_chat_member_snapshots",
        ] {
            let prefix = format!("CREATE TABLE {table} (");
            let ddl = PROFILE_SCHEMA
                .split(';')
                .map(str::trim)
                .find(|s| s.starts_with(&prefix))
                .unwrap();
            conn.execute(ddl, ()).await.unwrap();
        }
    }
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let mut cfg = fixture_config();
    cfg.community.moderation.enabled = true;
    cfg.community.chats.get_mut("main").unwrap().moderation = true;
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let user = 7002_i64;
    assert!(
        repo.ordinary_audit_source(&cfg, user, now)
            .await
            .unwrap()
            .is_none()
    );
    let short = "ё".repeat(219);
    let long = "ё".repeat(220);
    let longer = "🦀".repeat(220);
    // Ingress creates real archive/identity facts; only historical arrival
    // times and the independent synthetic comment-job facts are installed below.
    for (id, age, body, parent, media, author) in [
        (90, 100000, "parent", None, false, 7003),
        (91, 99000, "first", Some(90), false, user),
        (92, 3700, "https://example.org/a", Some(91), true, user),
        (93, 3000, short.as_str(), Some(90), false, user),
        (94, 2000, long.as_str(), None, false, user),
        (95, 2000, longer.as_str(), None, false, user),
        (96, 1000, "https://example.org/b", Some(92), false, user),
        (97, 900, "last", None, true, user),
    ] {
        let mut wire = serde_json::to_value(photo(id, &format!("audit-{id}"), body, None)).unwrap();
        wire["from"]["id"] = json!(author);
        wire["date"] = json!(now.timestamp() - age);
        if !media {
            wire.as_object_mut().unwrap().remove("photo");
            wire.as_object_mut().unwrap().remove("caption");
            wire["text"] = json!(body);
        }
        if let Some(parent) = parent {
            wire["reply_to_message"] = json!({"message_id":parent,"date":now.timestamp()-100000,
                "chat":{"id":CHAT,"type":"supergroup"},"from":{"id":7003,"first_name":"parent","is_bot":false},"text":"parent"});
        }
        let msg: Message = serde_json::from_value(wire).unwrap();
        let at = now - chrono::Duration::seconds(age);
        if let Some(pool) = pool {
            save_both(pool, &repo, &msg, &cfg).await;
            fixture_created_at(pool, &repo, id, at).await;
        } else {
            repo.persist_incoming(&msg, &cfg, None).await.unwrap();
            repo.connect()
                .unwrap()
                .execute(
                    "UPDATE telegram_messages SET created_at=?3 WHERE chat_id=?1 AND message_id=?2",
                    (CHAT, i64::from(id), time_text(at)),
                )
                .await
                .unwrap();
        }
    }
    for (source, discussion, comment) in [(1_i64, 90_i64, Some(91_i64)), (2, 89, None)] {
        let at = time_text(now);
        repo.connect().unwrap().execute("INSERT INTO post_comment_jobs (discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,created_at,updated_at,attempts,next_attempt_at,operator_retry_only,lease_reclaim_count) VALUES (?1,?2,-1008001,?3,'synthetic','pending',?4,?5,?5,0,?5,0,0)", params_from_iter([Value::Integer(CHAT),Value::Integer(discussion),Value::Integer(source),nullable_int(comment),text_value(&at)])).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("INSERT INTO post_comment_jobs (discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id) VALUES ($1,$2,-1008001,$3,'synthetic','pending',$4)")
                .bind(CHAT).bind(i32::try_from(discussion).unwrap()).bind(i32::try_from(source).unwrap()).bind(comment.map(|c|i32::try_from(c).unwrap())).execute(pool).await.unwrap();
        }
    }
    // Actual scoped profile and membership source facts; all strings and
    // IDs are synthetic. Pin the observation clock in both databases.
    let first = now - chrono::Duration::days(2);
    let at = time_text(now);
    let first_at = time_text(first);
    let conn = repo.connect().unwrap();
    conn.execute("UPDATE telegram_chat_users SET first_seen_at=?1,last_seen_at=?2,membership_first_confirmed_at=?1,membership_last_confirmed_at=?2 WHERE chat_id=?3 AND telegram_user_id=?4",(first_at.as_str(),at.as_str(),CHAT,user)).await.unwrap();
    conn.execute("UPDATE telegram_user_profiles SET username='Fixture_User',first_name='  Имя ',last_name=' Фамилия ',is_premium=1,bio='synthetic bio',profile_photo_file_id='photo',profile_photo_file_unique_id='photo-unique',profile_photo_count=2,profile_photo_width=40,profile_photo_height=60,profile_accent_color_id=7,personal_channel_chat_id=-1009988,personal_channel_title='Synthetic channel',personal_channel_username='fixture_channel',personal_channel_message_count=3,personal_channel_last_message_id=8,personal_channel_last_message_at=?1,personal_channel_last_text='synthetic channel text',personal_channel_has_adult_links=0,personal_channel_refreshed_at=?2,personal_channel_fetch_error='fixture' WHERE telegram_user_id=?3",(first_at.as_str(),at.as_str(),user)).await.unwrap();
    conn.execute("UPDATE telegram_user_profiles SET username=' fixture_user ',first_name='имя   фамилия',last_name=NULL,personal_channel_title=' SYNTHETIC CHANNEL ',profile_photo_file_unique_id='photo-unique' WHERE telegram_user_id=7003",()).await.unwrap();
    conn.execute(
        "DELETE FROM telegram_profile_identity_observations WHERE telegram_user_id=?1",
        (user,),
    )
    .await
    .unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE telegram_chat_users SET first_seen_at=$1,last_seen_at=$2,membership_first_confirmed_at=$1,membership_last_confirmed_at=$2 WHERE chat_id=$3 AND telegram_user_id=$4").bind(first).bind(now).bind(CHAT).bind(user).execute(pool).await.unwrap();
        sqlx::query("UPDATE telegram_user_profiles SET username='Fixture_User',first_name='  Имя ',last_name=' Фамилия ',is_premium=true,bio='synthetic bio',profile_photo_file_id='photo',profile_photo_file_unique_id='photo-unique',profile_photo_count=2,profile_photo_width=40,profile_photo_height=60,profile_accent_color_id=7,personal_channel_chat_id=-1009988,personal_channel_title='Synthetic channel',personal_channel_username='fixture_channel',personal_channel_message_count=3,personal_channel_last_message_id=8,personal_channel_last_message_at=$1,personal_channel_last_text='synthetic channel text',personal_channel_has_adult_links=false,personal_channel_refreshed_at=$2,personal_channel_fetch_error='fixture' WHERE telegram_user_id=$3").bind(first).bind(now).bind(user).execute(pool).await.unwrap();
        sqlx::query("UPDATE telegram_user_profiles SET username=' fixture_user ',first_name='имя   фамилия',last_name=NULL,personal_channel_title=' SYNTHETIC CHANNEL ',profile_photo_file_unique_id='photo-unique' WHERE telegram_user_id=7003").execute(pool).await.unwrap();
        sqlx::query("DELETE FROM telegram_profile_identity_observations WHERE telegram_user_id=$1")
            .bind(user)
            .execute(pool)
            .await
            .unwrap();
    }
    for (id, key, username, name) in [
        (500_i64, "a", Some("fixture"), Some("имя")),
        (501, "b", Some("fixture"), Some("другое")),
        (502, "c", None, None),
    ] {
        conn.execute("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,username_normalized,display_name_normalized,first_seen_at,last_seen_at,observation_id) VALUES (?1,?2,?3,?4,?5,?5,?6)",params_from_iter([Value::Integer(user),text_value(key),nullable_text(username),nullable_text(name),text_value(&at),Value::Integer(id)])).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,username_normalized,display_name_normalized,first_seen_at,last_seen_at,observation_id) VALUES ($1,$2,$3,$4,$5,$5,$6)").bind(user).bind(key).bind(username).bind(name).bind(now).bind(id).execute(pool).await.unwrap();
        }
    }
    // Same-instance and remote facts must remain distinct.
    for source in [cfg.community.instance.id.as_str(), "synthetic-remote"] {
        conn.execute("INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at) VALUES (?1,?2,?3)",(user,source,at.as_str())).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at) VALUES ($1,$2,$3)").bind(user).bind(source).bind(now).execute(pool).await.unwrap();
        }
    }
    conn.execute("INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at) VALUES (?1,?2,'member',0,1,'{}',?3)",(CHAT,user,at.as_str())).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at) VALUES ($1,$2,'member',false,true,'{}',$3)").bind(CHAT).bind(user).bind(now).execute(pool).await.unwrap();
    }
    conn.execute(
        "UPDATE telegram_chat_users SET is_spammer=1 WHERE chat_id=?1 AND telegram_user_id=7003",
        (CHAT,),
    )
    .await
    .unwrap();
    conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,username,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES (7004,'FIXTURE_USER',0,?1,?1,0,0)",(at.as_str(),)).await.unwrap();
    conn.execute("INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at) VALUES (7004,?1,?2)",(cfg.community.instance.id.as_str(),at.as_str())).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE telegram_chat_users SET is_spammer=true WHERE chat_id=$1 AND telegram_user_id=7003").bind(CHAT).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,username,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES (7004,'FIXTURE_USER',false,$1,$1,false,0)").bind(now).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at) VALUES (7004,$1,$2)").bind(&cfg.community.instance.id).bind(now).execute(pool).await.unwrap();
    }
    // Tie of true joins, later leave and non-boolean restricted evidence.
    for (id, age, chat, old, new, invite, folder, raw) in [
        (
            1_i64,
            1000,
            CHAT,
            "left",
            "member",
            Some("first"),
            false,
            json!({}),
        ),
        (
            2,
            1000,
            CHAT,
            "restricted",
            "restricted",
            Some("second"),
            true,
            json!({"old_chat_member":{"is_member":false},"new_chat_member":{"is_member":true}}),
        ),
        (
            3,
            1,
            CHAT,
            "member",
            "left",
            Some("leave"),
            false,
            json!({}),
        ),
        (
            4,
            1,
            CHAT,
            "restricted",
            "restricted",
            Some("not-boolean"),
            false,
            json!({"old_chat_member":{"is_member":0},"new_chat_member":{"is_member":1}}),
        ),
        (
            5,
            1,
            CHAT - 1,
            "left",
            "member",
            Some("other-chat"),
            false,
            json!({}),
        ),
    ] {
        let event_at = now - chrono::Duration::seconds(age);
        let text = time_text(event_at);
        conn.execute("INSERT INTO telegram_chat_member_events(id,chat_id,telegram_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?9)",params_from_iter([Value::Integer(id),Value::Integer(chat),Value::Integer(user),text_value(old),text_value(new),nullable_text(invite),Value::Integer(i64::from(folder)),text_value(&raw.to_string()),text_value(&text)])).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("INSERT INTO telegram_chat_member_events(id,chat_id,telegram_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)").bind(id).bind(chat).bind(user).bind(old).bind(new).bind(invite).bind(folder).bind(raw).bind(event_at).execute(pool).await.unwrap();
        }
    }
    drop(conn);
    let instance = cfg.community.instance.id.as_str();
    let observed = if let Some(pool) = pool {
        let (snapshot_now, pg) = pg_authored_activity(pool, CHAT, user, instance)
            .await
            .unwrap()
            .unwrap();
        let observed = repo
            .ordinary_audit_source(&cfg, user, snapshot_now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.activity, pg);
        let (profile_now, pg_profile) = pg_profile_facts(pool, CHAT, user, instance)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            repo.ordinary_audit_source(&cfg, user, profile_now)
                .await
                .unwrap()
                .unwrap()
                .profile,
            pg_profile
        );
        assert_eq!(
            observed.latest_long,
            pg_long_evidence(pool, CHAT, user).await.unwrap()
        );
        assert_eq!(
            observed.latest_link,
            crate::features::new_user_analysis::load_latest_link_evidence(pool, CHAT, user)
                .await
                .unwrap()
        );
        observed
    } else {
        repo.ordinary_audit_source(&cfg, user, now)
            .await
            .unwrap()
            .unwrap()
    };
    let p = &observed.profile;
    assert_eq!(p.account_seen_age_sec, Some(172800));
    assert_eq!(p.first_seen_at, Some(first));
    assert_eq!(p.display_name.as_deref(), Some("Имя   Фамилия"));
    assert_eq!(p.profile_photo_reuse_count, 1);
    assert_eq!(
        (
            p.reuse.username,
            p.reuse.username_spammer,
            p.reuse.display_name,
            p.reuse.display_name_spammer,
            p.reuse.personal_channel_title,
            p.reuse.personal_channel_title_spammer
        ),
        (2, 2, 1, 1, 1, 1)
    );
    assert_eq!(
        (
            p.identity_snapshot_count,
            p.identity_username_count,
            p.identity_display_name_count
        ),
        (3, 1, 2)
    );
    assert!(p.shared_spammer_identity);
    assert_eq!(p.member_status.as_deref(), Some("member"));
    assert_eq!(
        p.membership_context,
        crate::db::membership::MembershipContext::CurrentMember
    );
    assert_eq!(p.invite_link.as_deref(), Some("second"));
    assert!(p.via_chat_folder_invite_link);
    assert_eq!(p.personal_channel_chat_id, Some(-1009988));
    let a = &observed.activity;
    assert_eq!(a.message_count, 7);
    assert_eq!(a.message_count_24h, 6);
    assert_eq!(a.first_message_id, Some(91));
    assert_eq!(a.first_message_text.as_deref(), Some("first"));
    assert_eq!(a.first_message_reply_context.as_deref(), Some("parent"));
    assert_eq!(a.last_message_id, Some(97));
    assert_eq!(a.reply_to_channel_post_count, 2);
    assert_eq!(a.reply_to_bot_count, 1);
    // PostgreSQL NOT IN over a NULL bot-comment id yields UNKNOWN.
    assert_eq!(a.reply_to_comment_count, 0);
    assert_eq!(a.media_count, 2);
    assert_eq!(a.top_level_message_count, 3);
    assert_eq!(observed.latest_long, Some((95, Some(longer))));
    assert_eq!(observed.latest_link.as_ref().map(|(id, _)| *id), Some(96));
    if pool.is_none() {
        // SQLite's OR would coerce malformed integers into true; the
        // typed projection must reject them instead of inventing facts.
        let conn = repo.connect().unwrap();
        conn.execute("UPDATE telegram_chat_users SET is_spammer=2 WHERE chat_id=?1 AND telegram_user_id=7003",(CHAT,)).await.unwrap();
        assert!(repo.ordinary_audit_source(&cfg, user, now).await.is_err());
        conn.execute("UPDATE telegram_chat_users SET is_spammer=1 WHERE chat_id=?1 AND telegram_user_id=7003",(CHAT,)).await.unwrap();
        conn.execute(
            "UPDATE telegram_user_profiles SET is_bot=2 WHERE telegram_user_id=7004",
            (),
        )
        .await
        .unwrap();
        assert!(repo.ordinary_audit_source(&cfg, user, now).await.is_err());
        conn.execute(
            "UPDATE telegram_user_profiles SET is_bot=0 WHERE telegram_user_id=7004",
            (),
        )
        .await
        .unwrap();
    }
    let before = repo.ordinary_audit_source(&cfg, user, now).await.unwrap();
    cfg.new_user_audit_enabled = false;
    assert!(repo.ordinary_audit_source(&cfg, user, now).await.is_err());
    cfg.new_user_audit_enabled = true;
    assert_eq!(
        repo.ordinary_audit_source(&cfg, user, now).await.unwrap(),
        before
    );
    // Equal arrival timestamps used to have no stable tie-break in PG.
    // Pin both ends on both backends using the archive key.
    for (id, age) in [(92_i32, 99000), (96, 900)] {
        let at = now - chrono::Duration::seconds(age);
        if let Some(pool) = pool {
            fixture_created_at(pool, &repo, id, at).await;
        } else {
            repo.connect()
                .unwrap()
                .execute(
                    "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id=?3",
                    (time_text(at), CHAT, i64::from(id)),
                )
                .await
                .unwrap();
        }
    }
    let tied = if let Some(pool) = pool {
        let (snapshot_now, pg) = pg_authored_activity(pool, CHAT, user, &cfg.community.instance.id)
            .await
            .unwrap()
            .unwrap();
        let actual = repo
            .ordinary_audit_source(&cfg, user, snapshot_now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual.activity, pg);
        actual
    } else {
        repo.ordinary_audit_source(&cfg, user, now)
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!(tied.activity.first_message_id, Some(91));
    assert_eq!(tied.activity.last_message_id, Some(97));
    let stale_at = now - chrono::Duration::days(31);
    let conn = repo.connect().unwrap();
    conn.execute("UPDATE telegram_user_profiles SET personal_channel_refreshed_at=?1 WHERE telegram_user_id=?2",(time_text(stale_at),user)).await.unwrap();
    conn.execute("UPDATE telegram_chat_member_snapshots SET observed_at=?1 WHERE chat_id=?2 AND telegram_user_id=?3",(time_text(stale_at),CHAT,user)).await.unwrap();
    drop(conn);
    if let Some(pool) = pool {
        sqlx::query("UPDATE telegram_user_profiles SET personal_channel_refreshed_at=$1 WHERE telegram_user_id=$2").bind(stale_at).bind(user).execute(pool).await.unwrap();
        sqlx::query("UPDATE telegram_chat_member_snapshots SET observed_at=$1 WHERE chat_id=$2 AND telegram_user_id=$3").bind(stale_at).bind(CHAT).bind(user).execute(pool).await.unwrap();
        let (snapshot_now, pg) = pg_profile_facts(pool, CHAT, user, &cfg.community.instance.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            repo.ordinary_audit_source(&cfg, user, snapshot_now)
                .await
                .unwrap()
                .unwrap()
                .profile,
            pg
        );
    }
    let stale = repo
        .ordinary_audit_source(&cfg, user, now)
        .await
        .unwrap()
        .unwrap()
        .profile;
    assert!(stale.personal_channel_chat_id.is_none());
    assert!(stale.personal_channel_title.is_none());
    assert!(stale.member_status.is_none());
    assert!(stale.member_is_admin.is_none());
    assert_eq!(
        stale.membership_context,
        crate::db::membership::MembershipContext::Unknown
    );
    assert!(stale.join_event_seen);
    // Reuse counts derive from the current stored raw title, even when
    // presentation masks the stale channel itself.
    assert_eq!(stale.reuse.personal_channel_title, 1);
    assert_eq!(stale.reuse.personal_channel_title_spammer, 1);
    assert_eq!(stale.invite_link.as_deref(), Some("second"));
    // Left join on a missing profile must not synthesize facts; retain the
    // ordinary archived subject and its own member context.
    let conn = repo.connect().unwrap();
    conn.execute(
        "DELETE FROM telegram_user_profiles WHERE telegram_user_id=7003",
        (),
    )
    .await
    .unwrap();
    drop(conn);
    if let Some(pool) = pool {
        sqlx::query("DELETE FROM telegram_user_profiles WHERE telegram_user_id=7003")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("UPDATE telegram_chat_users SET first_seen_at=$1,last_seen_at=$2 WHERE chat_id=$3 AND telegram_user_id=7003").bind(first).bind(now).bind(CHAT).execute(pool).await.unwrap();
    }
    repo.connect().unwrap().execute("UPDATE telegram_chat_users SET first_seen_at=?1,last_seen_at=?2 WHERE chat_id=?3 AND telegram_user_id=7003",(time_text(first),time_text(now),CHAT)).await.unwrap();
    let no_profile = repo
        .ordinary_audit_source(&cfg, 7003, now)
        .await
        .unwrap()
        .unwrap()
        .profile;
    assert!(!no_profile.is_bot);
    assert!(no_profile.username.is_none());
    assert!(no_profile.display_name.is_none());
    assert!(no_profile.is_premium.is_none());
    if let Some(pool) = pool {
        let (snapshot_now, pg) = pg_profile_facts(pool, CHAT, 7003, &cfg.community.instance.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            repo.ordinary_audit_source(&cfg, 7003, snapshot_now)
                .await
                .unwrap()
                .unwrap()
                .profile,
            pg
        );
    }

    // Actual loader query: whitespace normalization is independent of DB
    // collation and SQL escaping. Literal backslash+s is not whitespace.
    for (id, age, body) in [
        (98, 600, "  Метрика   тест!"),
        (99, 500, " Метрика\tтест!"),
        (100, 400, " Метрика\u{a0}тест!"),
        (101, 300, " Метрика\\sss тест!"),
    ] {
        let mut wire =
            serde_json::to_value(photo(id, &format!("audit-text-{id}"), body, None)).unwrap();
        wire.as_object_mut().unwrap().remove("photo");
        wire.as_object_mut().unwrap().remove("caption");
        wire["from"]["username"] = json!("Fixture_User");
        wire["from"]["first_name"] = json!("  Имя ");
        wire["from"]["last_name"] = json!(" Фамилия ");
        wire["text"] = json!(body);
        wire["date"] = json!(now.timestamp() - age);
        let msg: Message = serde_json::from_value(wire).unwrap();
        let at = now - chrono::Duration::seconds(age);
        if let Some(pool) = pool {
            save_both(pool, &repo, &msg, &cfg).await;
            fixture_created_at(pool, &repo, id, at).await;
        } else {
            repo.persist_incoming(&msg, &cfg, None).await.unwrap();
            repo.connect()
                .unwrap()
                .execute(
                    "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id=?3",
                    (time_text(at), CHAT, i64::from(id)),
                )
                .await
                .unwrap();
        }
    }
    let metric_observed = if let Some(pool) = pool {
        let (snapshot_now, pg) = pg_authored_activity(pool, CHAT, user, &cfg.community.instance.id)
            .await
            .unwrap()
            .unwrap();
        let native = repo
            .ordinary_audit_source(&cfg, user, snapshot_now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(native.activity, pg);
        native
    } else {
        repo.ordinary_audit_source(&cfg, user, now)
            .await
            .unwrap()
            .unwrap()
    };
    let m = &metric_observed.activity.metrics.texture;
    assert_eq!(
        (
            m.normalized_count,
            m.distinct_normalized_count,
            m.duplicate_normalized_count,
            m.max_reuse_count
        ),
        (11, 9, 2, 3)
    );
    assert!(m.repetitive_pattern);
    assert_eq!(metric_observed.activity.message_count, 11);
    // Exhaustive typed projection consumed by the ordinary planner.
    let full = metric_observed.into_full_snapshot();
    assert_eq!(full.features.chat_id, CHAT);
    assert_eq!(full.features.telegram_user_id, user);
    assert_eq!(full.features.username_reuse_count, 1);
    assert_eq!(full.features.username_reuse_spammer_count, 1);
    assert_eq!(full.features.message_count, 11);
    if let Some(pool) = pool {
        let (snapshot_now, pg, member) =
            pg_full_snapshot_for_test(pool, CHAT, user, &cfg.community.instance.id)
                .await
                .unwrap()
                .unwrap();
        let actual = repo
            .ordinary_audit_source(&cfg, user, snapshot_now)
            .await
            .unwrap()
            .unwrap()
            .into_full_snapshot();
        assert_eq!(format!("{:?}", actual.features), pg);
        assert_eq!(actual.membership_context, member);
        assert_eq!(
            actual.latest_link,
            crate::features::new_user_analysis::load_latest_link_evidence(pool, CHAT, user)
                .await
                .unwrap()
        );
    }

    use crate::features::new_user_analysis::audit_preparation::{
        AuditPriorFacts, pg_preparation_for_test,
    };
    let prior = AuditPriorFacts::default();
    let planned = full.prepare_audit(&cfg, &prior).unwrap();
    // Independently expected identity and evidence IDs, not copied from the
    // planner's output. No provider, review, or delivery is involved.
    assert_eq!(planned.input_json["subject"]["chat_id"], json!(CHAT));
    assert_eq!(
        planned.input_json["subject"]["telegram_user_id"],
        json!(user)
    );
    assert_eq!(planned.input_json["latest_link_message_id"], json!(96));
    assert_eq!(planned.input_json["latest_long_message_id"], json!(95));
    assert_eq!(planned.snapshot_hash.len(), 64);
    let same = AuditPriorFacts {
        previous_avatar_file_unique_id: full.features.profile_photo_file_unique_id.clone(),
        previous_trigger: planned.trigger_fingerprint.clone().map(|f| {
            (
                f,
                crate::features::new_user_audit::repo::NewUserAuditStatus::Processing,
                false,
            )
        }),
        previous_link_message_id: full.latest_link.as_ref().map(|(id, _)| *id),
        first_message_materialized: true,
    };
    assert!(!full.prepare_audit(&cfg, &same).unwrap().avatar_changed);
    let mut wrong_cfg = cfg.clone();
    wrong_cfg.community.instance.id.push_str("-other");
    assert!(full.prepare_audit(&wrong_cfg, &prior).is_err());
    if let Some(pool) = pool {
        for prior in [&prior, &same] {
            let (snapshot_now, pg) = pg_preparation_for_test(pool, CHAT, user, &cfg, prior)
                .await
                .unwrap()
                .unwrap();
            let native = repo
                .ordinary_audit_source(&cfg, user, snapshot_now)
                .await
                .unwrap()
                .unwrap()
                .into_full_snapshot();
            assert_eq!(
                native.prepare_audit(&cfg, prior).unwrap().test_projection(),
                pg
            );
        }
    }

    assert_eq!(
        tied.activity
            .recent_message_texts
            .first()
            .map(String::as_str),
        Some("last")
    );

    // The complete ordinary data path uses source+prior from the held archive
    // transaction; no supplied feature vector, hash, prior, or relationship
    // data can replace them. Use a test-only risk profile to ensure all four
    // ordinary rows exist and exercise rollback on the review floor.
    use crate::features::new_user_analysis::{
        ProfileAuditOutcome, materialize_profile_refresh_audit_observed,
    };
    cfg.community.moderation.risk_profile = "ordinary-fixture".into();
    cfg.community.risk_profiles.insert(
        "ordinary-fixture".into(),
        crate::config_file::RiskProfile {
            version: "fixture".into(),
            old_user_message_threshold: 100,
            review_threshold: 0,
            telegram_id: None,
            telegram_id_time: None,
        },
    );
    // Finish the archive writer phase before installing the audit-storage
    // schema. The original archive-writer refusal remains in force.
    drop(repo);
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    const AUDIT_SCHEMA: &str = include_str!(
        "../../../../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
    );
    for table in [
        "moderation_decision_jobs",
        "new_user_audit_jobs",
        "telegram_new_user_profile_audits",
        "spam_review_requests",
        "telegram_url_shadow_observations",
        "telegram_linked_chat_cache",
        "spam_label_events",
    ] {
        let prefix = format!("CREATE TABLE {table} (");
        let ddl = AUDIT_SCHEMA
            .split(';')
            .map(str::trim)
            .find(|s| s.starts_with(&prefix))
            .unwrap();
        conn.execute(ddl, ()).await.unwrap();
    }
    for index in [
        "telegram_linked_chat_cache_fresh_idx",
        "telegram_url_shadow_observations_recent_idx",
    ] {
        let prefix = format!("CREATE INDEX {index} ");
        let ddl = AUDIT_SCHEMA
            .split(';')
            .map(str::trim)
            .find(|s| s.starts_with(&prefix))
            .unwrap();
        conn.execute(ddl, ()).await.unwrap();
    }
    drop(conn);
    drop(db);
    let refused = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .err()
        .unwrap();
    assert!(
        refused
            .to_string()
            .contains("unported derived projection tables")
    );
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let floors = audit_activity::OrdinaryAuditFloors {
        message: MSG_FLOOR,
        edits: EDIT_FLOOR,
        jobs: 0,
        reviews: 0,
    };
    let store =
        audit_activity::OrdinaryProfileAuditStore::new(db.clone(), &cfg, CHAT, floors).unwrap();
    let wrong_floor_store = audit_activity::OrdinaryProfileAuditStore::new(
        db.clone(),
        &cfg,
        CHAT,
        audit_activity::OrdinaryAuditFloors {
            reviews: 999,
            ..floors
        },
    )
    .unwrap();
    let count_rows = |_: ()| async {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT (SELECT count(*) FROM telegram_new_user_profile_audits),(SELECT count(*) FROM new_user_audit_jobs),(SELECT count(*) FROM spam_review_requests),(SELECT count(*) FROM telegram_url_shadow_observations)",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        [
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
            row.get::<i64>(3).unwrap(),
        ]
    };
    assert!(
        store
            .materialize(&cfg, 999999, None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(count_rows(()).await, [0, 0, 0, 0]);
    assert!(
        wrong_floor_store
            .materialize_with_clock(&cfg, user, None, || now)
            .await
            .is_err()
    );
    assert_eq!(count_rows(()).await, [0, 0, 0, 0]);
    for pass in 1..=2 {
        let at = if let Some(pool) = pool {
            let (outcome, at) =
                materialize_profile_refresh_audit_observed(pool, &cfg, CHAT, user, None)
                    .await
                    .unwrap();
            assert_eq!(outcome, ProfileAuditOutcome::Materialized);
            at.unwrap()
        } else {
            now + chrono::Duration::seconds(pass)
        };
        let receipt = store
            .materialize_with_clock(&cfg, user, None, || at)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.generation, pass);
        assert!(receipt.target_job_id.is_some());
        // Compare actual persisted relational obligations, not a second call
        // to the shared planner or a synthesized expected native receipt.
        let c = db.connect().unwrap();
        let mut baseline=c.query("SELECT unified_audit_generation,unified_audit_snapshot_hash,risk_score,risk_signal_breakdown,profile_photo_file_unique_id FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user)).await.unwrap();
        let b = baseline.next().await.unwrap().unwrap();
        let mut job=c.query("SELECT id,snapshot_hash,input_json,audit_generation,status FROM new_user_audit_jobs WHERE id=?1",(receipt.target_job_id.unwrap(),)).await.unwrap();
        let j = job.next().await.unwrap().unwrap();
        let mut review=c.query("SELECT id,risk_score,risk_signals,notification_status FROM spam_review_requests WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user)).await.unwrap();
        let r = review.next().await.unwrap().unwrap();
        let mut url=c.query("SELECT source_fingerprint,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user)).await.unwrap();
        let u = url.next().await.unwrap().unwrap();
        assert_eq!(b.get::<i64>(0).unwrap(), pass);
        assert_eq!(j.get::<i64>(3).unwrap(), pass);
        assert_eq!(b.get::<String>(1).unwrap(), j.get::<String>(1).unwrap());
        assert_eq!(r.get::<i64>(1).unwrap(), b.get::<i64>(2).unwrap());
        assert_eq!(
            serde_json::from_str::<Json>(&r.get::<String>(2).unwrap()).unwrap(),
            serde_json::from_str::<Json>(&b.get::<String>(3).unwrap()).unwrap()
        );
        if let Some(pool) = pool {
            use sqlx::Row;
            let pg=sqlx::query("SELECT unified_audit_generation,unified_audit_snapshot_hash,risk_score,risk_signal_breakdown,profile_photo_file_unique_id FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
            assert_eq!(b.get::<i64>(0).unwrap(), pg.get::<i64, _>(0));
            assert_eq!(b.get::<String>(1).unwrap(), pg.get::<String, _>(1));
            assert_eq!(b.get::<i64>(2).unwrap(), i64::from(pg.get::<i32, _>(2)));
            assert_eq!(
                serde_json::from_str::<Json>(&b.get::<String>(3).unwrap()).unwrap(),
                pg.get::<Json, _>(3)
            );
            assert_eq!(
                b.get::<Option<String>>(4).unwrap(),
                pg.get::<Option<String>, _>(4)
            );
            let pg=sqlx::query("SELECT id,snapshot_hash,input_json,audit_generation,status FROM new_user_audit_jobs WHERE chat_id=$1 AND telegram_user_id=$2 AND audit_generation=$3").bind(CHAT).bind(user).bind(pass).fetch_one(pool).await.unwrap();
            assert_eq!(j.get::<i64>(0).unwrap(), pg.get::<i64, _>(0));
            assert_eq!(j.get::<String>(1).unwrap(), pg.get::<String, _>(1));
            assert_eq!(
                serde_json::from_str::<Json>(&j.get::<String>(2).unwrap()).unwrap(),
                pg.get::<Json, _>(2)
            );
            assert_eq!(j.get::<i64>(3).unwrap(), pg.get::<i64, _>(3));
            assert_eq!(j.get::<String>(4).unwrap(), pg.get::<String, _>(4));
            let pg=sqlx::query("SELECT id,risk_score,risk_signals,notification_status FROM spam_review_requests WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
            assert_eq!(r.get::<i64>(0).unwrap(), pg.get::<i64, _>(0));
            assert_eq!(r.get::<i64>(1).unwrap(), i64::from(pg.get::<i32, _>(1)));
            assert_eq!(
                serde_json::from_str::<Json>(&r.get::<String>(2).unwrap()).unwrap(),
                pg.get::<Json, _>(2)
            );
            assert_eq!(r.get::<String>(3).unwrap(), pg.get::<String, _>(3));
            let pg=sqlx::query("SELECT source_fingerprint,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
            assert_eq!(u.get::<String>(0).unwrap(), pg.get::<String, _>(0));
            assert_eq!(u.get::<i64>(1).unwrap(), i64::from(pg.get::<i16, _>(1)));
            assert_eq!(
                serde_json::from_str::<Json>(&u.get::<String>(2).unwrap()).unwrap(),
                pg.get::<Json, _>(2)
            );
        }
    }
    assert_eq!(count_rows(()).await, [1, 1, 1, 1]);

    // Internal profile work is already present from actual fixture ingress.
    // Test its completion separately from Telegram update admission.
    use audit_activity::OrdinaryIntentOutcome as Intent;
    let c = db.connect().unwrap();
    let instance = cfg.community.instance.id.as_str();
    let clock = Utc::now() + chrono::Duration::seconds(1);
    let at = crate::db::turso_time::canonical_pg_timestamp(clock).unwrap();
    let due = crate::db::turso_time::canonical_pg_timestamp(clock - chrono::Duration::seconds(10))
        .unwrap();
    let future =
        crate::db::turso_time::canonical_pg_timestamp(clock + chrono::Duration::days(1)).unwrap();
    c.execute("UPDATE telegram_profile_refresh_intents SET next_attempt_at=CASE WHEN telegram_user_id=?1 THEN ?2 ELSE ?3 END WHERE instance_id=?4 AND chat_id=?5",
        (user,due.as_str(),future.as_str(),instance,CHAT)).await.unwrap();
    let mut rows=c.query("SELECT revision,attempts FROM telegram_profile_refresh_intents WHERE instance_id=?1 AND chat_id=?2 AND telegram_user_id=?3",(instance,CHAT,user)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let rev = row.get::<i64>(0).unwrap();
    assert!(rev > 0);
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
    drop(rows);
    if let Some(pool) = pool {
        sqlx::query("UPDATE telegram_profile_refresh_intents SET next_attempt_at=CASE WHEN telegram_user_id=$1 THEN $2 ELSE $3 END WHERE instance_id=$4 AND chat_id=$5")
            .bind(user).bind(clock-chrono::Duration::seconds(10)).bind(clock+chrono::Duration::days(1)).bind(instance).bind(CHAT).execute(pool).await.unwrap();
        assert_eq!(
            crate::features::user_profiles::enrichment::reconcile_profile_refresh_intents(
                pool, &cfg, None, 32
            )
            .await
            .unwrap(),
            1
        );
    }
    let (a, b) = tokio::join!(
        store.process_due_intent_with_clock(&cfg, None, None, || clock),
        store.process_due_intent_with_clock(&cfg, Some(user), None, || clock),
    );
    let completed = Intent::Materialized {
        user,
        revision: rev,
        attempt: 1,
    };
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(
        (a == completed && b == Intent::Idle) || (b == completed && a == Intent::Idle),
        "same internal revision was not completed exactly once"
    );
    let read_state = |_: ()| async {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT revision,attempts,completed_revision,failed_at,last_error,next_attempt_at FROM telegram_profile_refresh_intents WHERE instance_id=?1 AND chat_id=?2 AND telegram_user_id=?3",(instance,CHAT,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<Option<i64>>(2).unwrap(),
            row.get::<Option<String>>(3).unwrap(),
            row.get::<Option<String>>(4).unwrap(),
            row.get::<String>(5).unwrap(),
        )
    };
    let state = read_state(()).await;
    assert_eq!(
        (state.0, state.1, state.2, state.3, state.4),
        (rev, 1, Some(rev), None, None)
    );
    if let Some(pool) = pool {
        let pg:(i64,i32,Option<i64>,Option<DateTime<Utc>>,Option<String>)=sqlx::query_as("SELECT revision,attempts,completed_revision,failed_at,last_error FROM telegram_profile_refresh_intents WHERE instance_id=$1 AND chat_id=$2 AND telegram_user_id=$3").bind(instance).bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(pg, (rev, 1, Some(rev), None, None));
    }
    let generation = |_: ()| async {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT unified_audit_generation FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user)).await.unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };
    assert_eq!(generation(()).await, 3);
    assert_eq!(
        store
            .process_due_intent_with_clock(&cfg, Some(user), None, || clock)
            .await
            .unwrap(),
        Intent::Idle
    );
    assert_eq!(generation(()).await, 3);
    // Synthetic newer revision and changed profile photo cause URL, baseline
    // and job writes before the review allocator refuses. The savepoint
    // must roll all of them back but retain the internal retry record.
    let before_counts = count_rows(()).await;
    let before_observations = |_: ()| async {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT a.profile_photo_file_unique_id,a.unified_audit_snapshot_hash,u.source_fingerprint,(SELECT COALESCE(seq,0) FROM sqlite_sequence WHERE name='new_user_audit_jobs') FROM telegram_new_user_profile_audits a JOIN telegram_url_shadow_observations u USING(chat_id,telegram_user_id) WHERE a.chat_id=?1 AND a.telegram_user_id=?2",(CHAT,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (
            row.get::<Option<String>>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<String>(2).unwrap(),
            row.get::<Option<i64>>(3).unwrap(),
        )
    };
    let before = before_observations(()).await;
    assert_ne!(before.0.as_deref(), Some("new-fixture-avatar"));
    c.execute("UPDATE telegram_user_profiles SET profile_photo_file_unique_id='new-fixture-avatar' WHERE telegram_user_id=?1",(user,)).await.unwrap();
    c.execute("UPDATE telegram_profile_refresh_intents SET revision=revision+1,attempts=0,next_attempt_at=?1,failed_at=NULL,last_error=NULL WHERE instance_id=?2 AND chat_id=?3 AND telegram_user_id=?4",
        (at.as_str(),instance,CHAT,user)).await.unwrap();
    assert_eq!(
        wrong_floor_store
            .process_due_intent_with_clock(&cfg, Some(user), None, || clock)
            .await
            .unwrap(),
        Intent::Retry {
            user,
            revision: rev + 1,
            attempt: 1
        }
    );
    assert_eq!(count_rows(()).await, before_counts);
    assert_eq!(before_observations(()).await, before);
    let state = read_state(()).await;
    assert_eq!(
        (state.0, state.1, state.2, state.3, state.4),
        (
            rev + 1,
            1,
            Some(rev),
            None,
            Some("audit_materialization_failed".into())
        )
    );
    assert_eq!(
        state.5,
        crate::db::turso_time::canonical_pg_timestamp(clock + chrono::Duration::seconds(15))
            .unwrap()
    );
    assert_eq!(generation(()).await, 3);
    assert_eq!(
        store
            .process_due_intent_with_clock(&cfg, Some(user), None, || clock
                + chrono::Duration::seconds(14))
            .await
            .unwrap(),
        Intent::Idle
    );
    assert_eq!(
        store
            .process_due_intent_with_clock(&cfg, Some(user), None, || clock
                + chrono::Duration::seconds(15))
            .await
            .unwrap(),
        Intent::Materialized {
            user,
            revision: rev + 1,
            attempt: 2
        }
    );
    assert_eq!(generation(()).await, 4);
    c.execute("UPDATE telegram_profile_refresh_intents SET revision=revision+1,attempts=8,next_attempt_at=?1,failed_at=NULL,last_error=NULL WHERE instance_id=?2 AND chat_id=?3 AND telegram_user_id=?4",
        (at.as_str(),instance,CHAT,user)).await.unwrap();
    assert_eq!(
        store
            .process_due_intent_with_clock(&cfg, Some(user), None, || clock
                + chrono::Duration::seconds(16))
            .await
            .unwrap(),
        Intent::Exhausted {
            user,
            revision: rev + 2,
            attempt: 8
        }
    );
    let state = read_state(()).await;
    assert_eq!(
        (state.0, state.1, state.2, state.3.is_some(), state.4),
        (
            rev + 2,
            8,
            Some(rev + 1),
            true,
            Some("lease_exhausted".into())
        )
    );
    assert_eq!(generation(()).await, 4);

    // Exercise the existing real profile fetch through the same ordinary
    // audit data store. The independent synthetic observation allocator
    // and exact authored indexes are installed before any profile write.
    for stmt in AUDIT_SCHEMA.split(';').map(str::trim).filter(|s| {
        (s.starts_with("CREATE INDEX ") || s.starts_with("CREATE UNIQUE INDEX "))
            && s.contains(" ON telegram_profile_identity_observations(")
    }) {
        c.execute(stmt, ()).await.unwrap();
    }
    c.execute("CREATE SEQUENCE anatase_profile_observation_ids START WITH 503 INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807",()).await.unwrap();
    cfg.profile_refresh_concurrency = 2;
    cfg.avatar_embeddings_enabled = true;
    let avatar_ddl = AUDIT_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE spammer_avatar_embeddings ("))
        .unwrap();
    c.execute(avatar_ddl, ()).await.unwrap();
    c.execute(
        "UPDATE telegram_chat_users SET is_spammer=1 WHERE chat_id=?1 AND telegram_user_id=?2",
        (CHAT, user),
    )
    .await
    .unwrap();

    c.execute("UPDATE telegram_user_profiles SET profile_refreshed_at=NULL,personal_channel_refreshed_at=NULL,profile_refresh_error=NULL,profile_refresh_retry_at=NULL,profile_refresh_failure_count=0 WHERE telegram_user_id=?1",(user,)).await.unwrap();
    c.execute("UPDATE telegram_profile_refresh_intents SET revision=revision+1,attempts=0,next_attempt_at=?1,failed_at=NULL,last_error=NULL WHERE instance_id=?2 AND chat_id=?3 AND telegram_user_id=?4",
        (due.as_str(),instance,CHAT,user)).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE telegram_chat_users SET is_spammer=true WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).execute(pool).await.unwrap();
        sqlx::query("SELECT setval(pg_get_serial_sequence('telegram_profile_identity_observations','observation_id'),503,false)").execute(pool).await.unwrap();
        sqlx::query("UPDATE telegram_user_profiles SET profile_refreshed_at=NULL,personal_channel_refreshed_at=NULL,profile_refresh_error=NULL,profile_refresh_retry_at=NULL,profile_refresh_failure_count=0 WHERE telegram_user_id=$1").bind(user).execute(pool).await.unwrap();
    }
    use crate::features::user_profiles::enrichment::OrdinaryProfileFetchOutcome;
    use axum::{Json as WireJson, Router, body::Bytes, http::Uri, routing::post};
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let handler = {
        let calls = calls.clone();
        move |uri: Uri, body: Bytes| {
            let calls = calls.clone();
            async move {
                let method = uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                let payload: Json = serde_json::from_slice(&body).unwrap();
                assert_eq!(
                    payload[if method == "getchat" {
                        "chat_id"
                    } else {
                        "user_id"
                    }]
                    .as_i64(),
                    Some(user)
                );
                calls.lock().unwrap().push(method.clone());
                let result = match method.as_str() {
                    "getchat" => {
                        json!({"id":user,"type":"private","first_name":"Native fixture","username":"native_fixture","active_usernames":["fixture_alias"],"max_reaction_count":0,"accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}})
                    }
                    "getuserprofilephotos" => {
                        json!({"total_count":1,"photos":[[{"file_id":"fixture-new-photo","file_unique_id":"fixture-new-unique","width":40,"height":60}]]})
                    }
                    "getuserpersonalchatmessages" => json!([]),
                    other => panic!("unexpected profile fixture method {other}"),
                };
                WireJson(json!({"ok":true,"result":result}))
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(post(handler)))
            .await
            .unwrap();
    });
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    assert_eq!(
        store
            .refresh_profile_and_audit_data(&bot, &cfg, user, 503, None)
            .await
            .unwrap(),
        (
            OrdinaryProfileFetchOutcome::Stored,
            audit_activity::OrdinaryAvatarRefreshOutcome::Queued(1),
            audit_activity::OrdinaryDecisionRefreshOutcome::Disabled,
            Intent::Materialized {
                user,
                revision: rev + 3,
                attempt: 1
            }
        )
    );
    assert_eq!(generation(()).await, 5);
    // A fresh profile and already completed internal revision produce no
    // second transport call, no second materialization.
    assert_eq!(
        store
            .refresh_profile_and_audit_data(&bot, &cfg, user, 503, None)
            .await
            .unwrap(),
        (
            OrdinaryProfileFetchOutcome::NotDue,
            audit_activity::OrdinaryAvatarRefreshOutcome::NotRefreshed,
            audit_activity::OrdinaryDecisionRefreshOutcome::Disabled,
            Intent::Idle
        )
    );
    let mut actual = calls.lock().unwrap().clone();
    actual.sort();
    assert_eq!(
        actual,
        [
            "getchat",
            "getuserpersonalchatmessages",
            "getuserprofilephotos"
        ]
    );
    let mut rows=c.query("SELECT username,first_name,profile_photo_count,profile_refreshed_at,personal_channel_refreshed_at FROM telegram_user_profiles WHERE telegram_user_id=?1",(user,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "native_fixture");
    assert_eq!(row.get::<String>(1).unwrap(), "Native fixture");
    assert_eq!(row.get::<i64>(2).unwrap(), 1);
    assert!(parse_canonical_timestamp(&row.get::<String>(3).unwrap()).is_some());
    assert!(parse_canonical_timestamp(&row.get::<String>(4).unwrap()).is_some());
    drop(rows);
    let mut avatar=c.query("SELECT avatar_file_unique_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=?1 AND telegram_user_id=?2",(CHAT,user)).await.unwrap();
    let row = avatar.next().await.unwrap().unwrap();
    let avatar_pair = (row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap());
    assert_eq!(
        avatar_pair,
        ("fixture-new-unique".into(), "fixture-new-photo".into())
    );
    assert!(avatar.next().await.unwrap().is_none());
    drop(avatar);
    let mut rows=c.query("SELECT observation_id,username_normalized,display_name_normalized FROM telegram_profile_identity_observations WHERE telegram_user_id=?1 ORDER BY observation_id DESC LIMIT 1",(user,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 503);
    assert_eq!(row.get::<String>(1).unwrap(), "native_fixture");
    if let Some(pool) = pool {
        crate::features::user_profiles::service::refresh_profile(&bot, pool, user)
            .await
            .unwrap();
        assert_eq!(
            crate::features::spammer_avatar_embeddings::enqueue_refreshed_spammer_avatars(
                pool, true, user
            )
            .await
            .unwrap(),
            1
        );
        let pg_avatar:(String,String)=sqlx::query_as("SELECT avatar_file_unique_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=$1 AND telegram_user_id=$2").bind(CHAT).bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(avatar_pair, pg_avatar);
        let pg:(i64,String,String)=sqlx::query_as("SELECT observation_id,username_normalized,display_name_normalized FROM telegram_profile_identity_observations WHERE telegram_user_id=$1 ORDER BY observation_id DESC LIMIT 1").bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(
            (
                row.get::<i64>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<String>(2).unwrap()
            ),
            pg
        );
    }
    // The enabled profile lane must not silently disappear. First prove
    // missing binding fails before transport even with a fresh profile,
    // then bind the exact shared fixture and independently supplied floors.
    cfg.community.moderation.decision.enabled = true;
    cfg.community.moderation.decision.avatar_enabled = true;
    cfg.community
        .moderation
        .decision
        .external_processing_allowed = true;
    cfg.community.moderation.decision.mode = crate::config_file::DecisionMode::Shadow;
    let err = store
        .refresh_profile_and_audit_data(&bot, &cfg, user, 503, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("unbound native Decision profile observer")
    );
    for prefix in [
        "CREATE TABLE moderation_decision_budget (",
        "CREATE TABLE moderation_text_observations (",
        "CREATE INDEX moderation_decision_ready_idx ",
        "CREATE INDEX moderation_decision_action_ready_idx ",
    ] {
        let ddl = AUDIT_SCHEMA
            .split(';')
            .map(str::trim)
            .find(|s| s.starts_with(prefix))
            .unwrap();
        c.execute(ddl, ()).await.unwrap();
    }
    let store = store
        .with_decision_profile_observation(&cfg, 0, 0)
        .await
        .unwrap();
    let mut drift = cfg.clone();
    drift.community.moderation.decision.mode = crate::config_file::DecisionMode::ScoreCaptcha;
    assert!(
        store
            .refresh_profile_and_audit_data(&bot, &drift, user, 503, None)
            .await
            .is_err()
    );
    let before = calls.lock().unwrap().len();
    // Existing fixture has 11 authored messages, outside the 10-message
    // ordinary eligibility window. PG should also persist no observation.
    assert_eq!(
        store
            .refresh_profile_and_audit_data(&bot, &cfg, user, 503, None)
            .await
            .unwrap(),
        (
            OrdinaryProfileFetchOutcome::NotDue,
            audit_activity::OrdinaryAvatarRefreshOutcome::NotRefreshed,
            audit_activity::OrdinaryDecisionRefreshOutcome::Skipped,
            Intent::Idle
        )
    );
    assert_eq!(calls.lock().unwrap().len(), before);
    let mut rows = c
        .query("SELECT count(*) FROM moderation_text_observations", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(rows);
    if let Some(pool) = pool {
        crate::features::decision_audit::service::observe_latest_author_message(
            pool, &cfg, CHAT, user,
        )
        .await
        .unwrap();
        let pg: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM moderation_text_observations WHERE instance_id=$1 AND chat_id=$2",
        )
        .bind(&cfg.community.instance.id)
        .bind(CHAT)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(pg, 0);
    }
    server.abort();
}

#[cfg(feature = "moderation")]
#[tokio::test]
async fn ordinary_audit_authored_activity_native() {
    exercise_ordinary_audit_activity(None).await;
}

#[cfg(feature = "moderation")]
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn ordinary_audit_authored_activity_actual_pg_differential() {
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
    exercise_ordinary_audit_activity(Some(&pool)).await;
}
