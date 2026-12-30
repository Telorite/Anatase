#![cfg(all(feature = "turso-ops", feature = "auto-comment"))]
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};
use tg_ai_bot_teloxide::features::{
    first_comment::repo::{
        embedded::{CommentIdentityFloors, NATIVE_SCHEMA, TursoCommentQueue},
        *,
    },
    jobs::claim::CasResult,
};

const ROUTE: (i64, i64) = (-1004242, -1005252);
const FLOORS: CommentIdentityFloors = CommentIdentityFloors {
    jobs: 16,
    audit: 8,
    generations: 9,
    history: 10,
};
fn time(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(&s.replace(' ', "T"))
        .unwrap()
        .with_timezone(&Utc)
}
async fn db(path: &Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}
async fn open(
    path: &Path,
    routes: &[(i64, i64)],
    floors: CommentIdentityFloors,
    clock: &Arc<AtomicI64>,
) -> TursoCommentQueue {
    let clock = clock.clone();
    TursoCommentQueue::open_with_clock(path, routes, floors, move || {
        DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
    })
    .await
    .unwrap()
}
fn params(chat: i64, channel: i64, message: i32, text: &str) -> CreatePostCommentJobParams<'_> {
    CreatePostCommentJobParams {
        discussion_chat_id: chat,
        discussion_message_id: message,
        source_channel_id: channel,
        source_message_id: message + 1000,
        cleaned_post_text: text,
        image_file_id: Some("synthetic"),
        image_file_unique_id: Some("unique"),
    }
}
fn audit() -> OperatorAuditParams<'static> {
    OperatorAuditParams {
        actor: "синтетический",
        reason: "offline fixture only",
    }
}
type Rows = BTreeMap<(String, i64), Value>;
const TABLES: &[(&str, &str)] = &[
    (
        "post_comment_jobs",
        "id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,error,bot_comment_message_id,created_at,updated_at,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,image_file_id,image_file_unique_id,sent_at,sending_started_at,operator_retry_only,lease_reclaim_count",
    ),
    (
        "post_comment_job_operator_audit",
        "id,post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at",
    ),
    (
        "llm_generations",
        "id,post_comment_job_id,provider,model,prompt,image_used,response,final_html,created_at,attempts,used_search_result_id,used_chat_message_ids",
    ),
    (
        "post_history_entries",
        "id,post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,summary,entities,used_angle,external_fact,external_source_url,skip_reason,status,attempts,next_attempt_at,processing_started_at,provider,model,embedding,embedding_model,error_kind,created_at,updated_at,lease_expires_at,lease_reclaim_count,embedding_gemma2,embedding_gemma2_model",
    ),
];
async fn actual_rows(path: &Path) -> Rows {
    let database = db(path).await;
    let c = database.connect().unwrap();
    let mut result = Rows::new();
    for (table, cols) in TABLES {
        // Only fixed source-controlled names are interpolated.
        let projection = cols
            .split(',')
            .map(|col| format!("'{col}',{col}"))
            .collect::<Vec<_>>()
            .join(",");
        let mut rows = c
            .query(
                &format!("SELECT id,json_object({projection}) FROM {table} ORDER BY id"),
                (),
            )
            .await
            .unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            assert!(
                result
                    .insert(
                        ((*table).into(), row.get(0).unwrap()),
                        serde_json::from_str(&row.get::<String>(1).unwrap()).unwrap()
                    )
                    .is_none()
            );
        }
    }
    result
}
fn copy_actual() -> (tempfile::TempDir, PathBuf, Rows) {
    let source = PathBuf::from(
        std::env::var("ANATASE_MIGRATED_COMMENT_FIXTURE").expect("synthetic fixture required"),
    );
    let temp = tempfile::tempdir().unwrap();
    for name in ["final-target.db", "final-target.db-wal"] {
        std::fs::copy(source.join(name), temp.path().join(name)).unwrap();
    }
    let lines = std::fs::read_to_string(source.join("final.jsonl")).unwrap();
    let mut expected = Rows::new();
    for entry in lines
        .lines()
        .skip(1)
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
    {
        let table = entry["table"].as_str().unwrap();
        let data = entry["values"].as_object().unwrap();
        let row = Value::Object(
            data.iter()
                .map(|(name, val)| {
                    let value = match val["k"].as_str().unwrap() {
                        "null" => Value::Null,
                        "bool" => json!(i64::from(val["v"].as_bool().unwrap())),
                        "int" | "text" => val["v"].clone(),
                        tag => panic!("unexpected import kind {tag}"),
                    };
                    (name.clone(), value)
                })
                .collect(),
        );
        let id = row["id"].as_i64().unwrap();
        assert!(expected.insert((table.into(), id), row).is_none());
    }
    assert_eq!(expected.len(), 32);
    let path = temp.path().join("final-target.db");
    (temp, path, expected)
}
fn change(rows: &mut Rows, table: &str, id: i64, fields: Value) {
    let row = rows
        .get_mut(&(table.to_owned(), id))
        .unwrap()
        .as_object_mut()
        .unwrap();
    row.extend(fields.as_object().unwrap().clone());
}
#[tokio::test]
#[ignore = "requires closed synthetic first-comment migration artifact"]
async fn actual_imported_comment_queue_atomic_claim_and_reconciliation() {
    let (_temp, path, mut expected) = copy_actual();
    assert_eq!(actual_rows(&path).await, expected);
    let clock = Arc::new(AtomicI64::new(
        time("2026-01-01 00:05:00+00:00").timestamp(),
    ));
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    let unknown_before = list_delivery_unknown_post_comment_jobs(&repo, 100)
        .await
        .unwrap();
    assert_eq!(
        unknown_before.iter().map(|j| j.id).collect::<Vec<_>>(),
        [7, 12]
    );
    let mut claims = Vec::new();
    for (id, attempts, operator, reclaims) in [
        (1, 1, false, 0),
        (2, 3, false, 0),
        (4, 3, false, 2),
        (10, 5, true, 2),
    ] {
        let job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
        assert_eq!(
            (job.id, job.attempts, job.operator_retry_only),
            (id, attempts, operator)
        );
        change(
            &mut expected,
            "post_comment_jobs",
            id,
            json!({"status":"processing","attempts":attempts,"lease_reclaim_count":reclaims,"processing_started_at":"2026-01-01 00:05:00+00:00","sending_started_at":null,"lease_expires_at":"2026-01-01 00:15:00+00:00","updated_at":"2026-01-01 00:05:00+00:00"}),
        );
        claims.push(job);
    }
    assert!(claim_next_post_comment_job(&repo).await.unwrap().is_none());
    drop(repo);
    for id in [6, 11] {
        change(
            &mut expected,
            "post_comment_jobs",
            id,
            json!({"status":"delivery_unknown","error_kind":"delivery_unknown","lease_expires_at":null,"updated_at":"2026-01-01 00:05:00+00:00"}),
        );
    }
    let mut actual = actual_rows(&path).await;
    let extra = actual
        .keys()
        .filter(|key| !expected.contains_key(*key))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(extra.len(), 1);
    assert_eq!(extra[0].0, "post_comment_job_operator_audit");
    assert!(extra[0].1 > FLOORS.audit);
    assert_eq!(
        actual.remove(&extra[0]).unwrap(),
        json!({"id":extra[0].1,"post_comment_job_id":11,"action":"retry","actor":"operator-retry","reason":"operator retry outcome: delivery_unknown (expired sending lease)","previous_status":"sending","resulting_status":"delivery_unknown","created_at":"2026-01-01 00:05:00+00:00"})
    );
    assert_eq!(
        actual, expected,
        "all 32 rows unchanged except exact expected job transitions and new audit"
    );
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    assert!(claim_next_post_comment_job(&repo).await.unwrap().is_none());
    assert_eq!(
        list_delivery_unknown_post_comment_jobs(&repo, 100)
            .await
            .unwrap()
            .iter()
            .map(|j| j.id)
            .collect::<Vec<_>>(),
        [7, 12, 6, 11]
    );
    // Operator retry is audited and cannot be automatically re-queued
    // after a possible delivery. No request is executed by this fixture.
    let operator = claim_delivery_unknown_post_comment_for_operator_retry(&repo, 7, audit())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((operator.attempts, operator.operator_retry_only), (2, true));
    assert!(
        claim_delivery_unknown_post_comment_for_operator_retry(&repo, 7, audit())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        begin_post_comment_delivery(&repo, &operator).await.unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_post_comment_delivery_unknown(&repo, &operator)
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_post_comment_delivery_unknown(&repo, &operator)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert!(claim_next_post_comment_job(&repo).await.unwrap().is_none());
    // Known non-delivery attested by operator is reconciliation, not a send.
    assert_eq!(
        mark_delivery_unknown_post_comment_failed(&repo, 7, audit())
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_delivery_unknown_post_comment_failed(&repo, 7, audit())
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    let failed = inspect_post_comment_job(&repo, 7).await.unwrap().unwrap();
    assert_eq!(
        (failed.status.as_str(), failed.operator_retry_only),
        ("failed", false)
    );
    // Terminal retry has an audit rather than ordinary retry budget.
    assert_eq!(
        mark_operator_retry_post_comment_terminal_failed(
            &repo,
            &claims[3],
            CommentErrorKind::Transient
        )
        .await
        .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        inspect_post_comment_job(&repo, 10)
            .await
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    let id = create_post_comment_job(&repo, params(ROUTE.0, ROUTE.1, 999, "new"))
        .await
        .unwrap()
        .unwrap();
    assert!(id > FLOORS.jobs);
    assert!(
        create_post_comment_job(&repo, params(ROUTE.0, ROUTE.1, 999, "replacement"))
            .await
            .unwrap()
            .is_none()
    );
    let mut collision = params(ROUTE.0, ROUTE.1, 998, "source collision");
    collision.source_message_id = 1999;
    assert!(
        create_post_comment_job(&repo, collision)
            .await
            .unwrap()
            .is_none()
    );
    let job = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!((job.id, job.cleaned_post_text.as_str()), (id, "new"));
    let mut forged = job.clone();
    forged.source_channel_id = -1000000;
    assert_eq!(
        begin_post_comment_delivery(&repo, &forged).await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_post_comment_pre_send_failed(&repo, &forged, CommentErrorKind::Transient)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    forged = job.clone();
    forged.operator_retry_only = true;
    assert_eq!(
        mark_operator_retry_post_comment_terminal_failed(
            &repo,
            &forged,
            CommentErrorKind::Transient
        )
        .await
        .unwrap(),
        CasResult::LeaseLost
    );
    // An ambiguous fixture never invokes finalize or a real provider/sender.
    assert_eq!(
        begin_post_comment_delivery(&repo, &job).await.unwrap(),
        CasResult::Applied
    );
    drop(repo);
    // Expire only this sending lease at equality. Other claims remain active.
    clock.fetch_add(60, Ordering::SeqCst);
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    assert!(claim_next_post_comment_job(&repo).await.unwrap().is_none());
    assert_eq!(
        inspect_post_comment_job(&repo, id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "delivery_unknown"
    );
    assert_eq!(
        mark_post_comment_send_rejected(&repo, &job, CommentErrorKind::Transient, None)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    drop(repo);
    let rows = actual_rows(&path).await;
    // Claim/reconcile lane never writes generation/history.
    for (key, row) in &expected {
        if matches!(key.0.as_str(), "llm_generations" | "post_history_entries") {
            assert_eq!(rows.get(key), Some(row));
        }
    }
    let audits = rows
        .values()
        .filter(|r| {
            r.get("post_comment_job_id") == Some(&json!(7))
                && r.get("action") == Some(&json!("retry"))
        })
        .collect::<Vec<_>>();
    assert_eq!(audits.len(), 2);
}

#[tokio::test]
#[ignore = "requires closed synthetic first-comment migration artifact"]
async fn imported_recovery_rolls_back_with_failed_claim_and_route_scope() {
    let (_temp, path, mut expected) = copy_actual();
    {
        let database = db(&path).await;
        let c = database.connect().unwrap();
        c.execute(
            "UPDATE post_comment_jobs SET attempts=?1 WHERE id=1",
            (i64::from(i32::MAX),),
        )
        .await
        .unwrap();
    }
    change(
        &mut expected,
        "post_comment_jobs",
        1,
        json!({"attempts":i32::MAX}),
    );
    let clock = Arc::new(AtomicI64::new(
        time("2026-01-01 00:05:00+00:00").timestamp(),
    ));
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    assert!(claim_next_post_comment_job(&repo).await.is_err());
    drop(repo);
    assert_eq!(
        actual_rows(&path).await,
        expected,
        "failed candidate overflow rolls back both expiry transitions and operator audit"
    );
    // Scope deliberately provides individually matching IDs in two distinct
    // pairs; original route is not admitted by Cartesian product.
    let repo = open(
        &path,
        &[(ROUTE.0, -1000000), (-1000001, ROUTE.1)],
        FLOORS,
        &clock,
    )
    .await;
    assert!(claim_next_post_comment_job(&repo).await.unwrap().is_none());
    assert!(
        list_delivery_unknown_post_comment_jobs(&repo, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(inspect_post_comment_job(&repo, 7).await.unwrap().is_none());
    assert!(
        claim_delivery_unknown_post_comment_for_operator_retry(&repo, 7, audit())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        mark_delivery_unknown_post_comment_failed(&repo, 7, audit())
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_delivery_unknown_post_comment_delivered(&repo, 7, 100, audit())
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert!(
        create_post_comment_job(&repo, params(ROUTE.0, ROUTE.1, 999, "denied"))
            .await
            .is_err()
    );
    drop(repo);
    assert_eq!(
        actual_rows(&path).await,
        expected,
        "denied route cannot change existing jobs or audit"
    );
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    assert!(
        claim_delivery_unknown_post_comment_for_operator_retry(
            &repo,
            7,
            OperatorAuditParams {
                actor: "\0",
                reason: "synthetic"
            }
        )
        .await
        .is_err()
    );
    drop(repo);
    assert_eq!(actual_rows(&path).await, expected);
}

trait TestQueue {
    type Repo: CommentQueueRepository;
    fn repo(&self) -> &Self::Repo;
    async fn pass_processing_deadline(&self, job: i64);
    async fn pass_sending_deadline(&self, job: i64);
    async fn make_retry_ready(&self, job: i64);
}
async fn exercise(h: &mut impl TestQueue) {
    let id = create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 100, "original"))
        .await
        .unwrap()
        .unwrap();
    assert!(
        create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 100, "duplicate"))
            .await
            .unwrap()
            .is_none()
    );
    let mut collision = params(ROUTE.0, ROUTE.1, 101, "source duplicate");
    collision.source_message_id = 1100;
    assert!(
        create_post_comment_job(h.repo(), collision)
            .await
            .unwrap()
            .is_none()
    );
    let (a, b) = tokio::join!(
        claim_next_post_comment_job(h.repo()),
        claim_next_post_comment_job(h.repo())
    );
    let claims = [a.unwrap(), b.unwrap()];
    assert_eq!(claims.iter().filter(|j| j.is_some()).count(), 1);
    let first = claims.into_iter().flatten().next().unwrap();
    assert_eq!(
        (first.id, first.attempts, first.cleaned_post_text.as_str()),
        (id, 1, "original")
    );
    h.pass_processing_deadline(id).await;
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &first).await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_post_comment_pre_send_failed(h.repo(), &first, CommentErrorKind::Transient)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    let second = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((second.id, second.attempts), (id, 2));
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &first).await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &second)
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_post_comment_send_rejected(
            h.repo(),
            &second,
            CommentErrorKind::RateLimited,
            Some(120)
        )
        .await
        .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        inspect_post_comment_job(h.repo(), id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "retry_wait"
    );
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
    h.make_retry_ready(id).await;
    let third = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((third.id, third.attempts), (id, 3));
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &third).await.unwrap(),
        CasResult::Applied
    );
    h.pass_sending_deadline(id).await;
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        inspect_post_comment_job(h.repo(), id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "delivery_unknown"
    );
    assert_eq!(
        mark_post_comment_send_rejected(h.repo(), &third, CommentErrorKind::Transient, None)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_post_comment_delivery_unknown(h.repo(), &third)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    let operator = claim_delivery_unknown_post_comment_for_operator_retry(h.repo(), id, audit())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((operator.attempts, operator.operator_retry_only), (4, true));
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
    h.pass_processing_deadline(id).await;
    let recovered = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            recovered.id,
            recovered.attempts,
            recovered.operator_retry_only
        ),
        (id, 5, true)
    );
    assert_eq!(
        mark_operator_retry_post_comment_terminal_failed(
            h.repo(),
            &operator,
            CommentErrorKind::Transient
        )
        .await
        .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        mark_operator_retry_post_comment_terminal_failed(
            h.repo(),
            &recovered,
            CommentErrorKind::Transient
        )
        .await
        .unwrap(),
        CasResult::Applied
    );
    let failed = inspect_post_comment_job(h.repo(), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            failed.status.as_str(),
            failed.operator_retry_only,
            failed.error_kind.as_deref()
        ),
        ("failed", false, Some("transient"))
    );
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
    let other = create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 200, "unknown"))
        .await
        .unwrap()
        .unwrap();
    let claim = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.id, other);
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &claim).await.unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_post_comment_delivery_unknown(h.repo(), &claim)
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        mark_delivery_unknown_post_comment_delivered(h.repo(), other, 123, audit())
            .await
            .unwrap(),
        CasResult::Applied
    );
    let delivered = inspect_post_comment_job(h.repo(), other)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (delivered.status.as_str(), delivered.bot_comment_message_id),
        ("sent", Some(123))
    );
    assert_eq!(
        mark_delivery_unknown_post_comment_failed(h.repo(), other, audit())
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
}
struct Pg(sqlx::PgPool);
impl TestQueue for Pg {
    type Repo = sqlx::PgPool;
    fn repo(&self) -> &Self::Repo {
        &self.0
    }
    async fn pass_processing_deadline(&self, id: i64) {
        sqlx::query(
            "UPDATE post_comment_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1",
        )
        .bind(id)
        .execute(&self.0)
        .await
        .unwrap();
    }
    async fn pass_sending_deadline(&self, id: i64) {
        self.pass_processing_deadline(id).await
    }
    async fn make_retry_ready(&self, id: i64) {
        sqlx::query(
            "UPDATE post_comment_jobs SET next_attempt_at=now()-interval '1 second' WHERE id=$1",
        )
        .bind(id)
        .execute(&self.0)
        .await
        .unwrap();
    }
}
#[tokio::test]
#[ignore = "requires disposable PostgreSQL queue contract DB"]
async fn postgres_original_comment_queue_contract() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "poll_contract"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.post_comment_jobs') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    sqlx::raw_sql("CREATE SCHEMA mcp_public")
        .execute(&pool)
        .await
        .unwrap();
    for sql in [
        include_str!("../migrations/20260629190000_messages_and_comments.sql"),
        include_str!("../migrations/20260709190000_llm_generation_attempts.sql"),
        include_str!("../migrations/20260713193000_llm_generation_search_provenance.sql"),
        include_str!("../migrations/20260722020000_post_history_rag.sql"),
        include_str!("../migrations/20260722023000_post_history_failed_status.sql"),
        include_str!("../migrations/20260724150000_llm_generation_chat_provenance.sql"),
        include_str!("../migrations/20260729111000_post_history_entry_leases.sql"),
        include_str!("../migrations/20261007120000_embeddinggemma2_rag_embeddings.sql")
            .split("alter table public.telegram_new_user_profile_audits")
            .next()
            .unwrap(),
        include_str!("../migrations/20260726110000_post_comment_job_lifecycle.sql"),
        include_str!("../migrations/20260728100000_post_comment_sent_at.sql"),
        include_str!("../migrations/20260728101000_post_comment_sent_at_constraint.sql"),
        include_str!("../migrations/20260729110000_post_comment_delivery_lifecycle.sql"),
        include_str!("../migrations/20260729120000_post_comment_reconciliation.sql"),
        // Exact first statement is the comment-table migration; remaining
        // observability statements affect unrelated tables.
        include_str!("../migrations/20260729121000_job_lifecycle_observability.sql")
            .split(';')
            .next()
            .unwrap(),
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.unwrap();
    }
    // Exact history observability statement from the multi-domain migration.
    let history_alter =
        include_str!("../migrations/20260729121000_job_lifecycle_observability.sql")
            .split(';')
            .find(|s| s.contains("alter table public.post_history_entries"))
            .unwrap();
    sqlx::raw_sql(history_alter).execute(&pool).await.unwrap();
    let mut h = Pg(pool);
    exercise(&mut h).await;
    exercise_finalizer(&mut h).await;
}
struct Native {
    repo: Option<TursoCommentQueue>,
    clock: Arc<AtomicI64>,
    path: PathBuf,
}
impl Native {
    fn close(&mut self) {
        drop(self.repo.take());
    }
    async fn reopen(&mut self) {
        let zero = CommentIdentityFloors {
            jobs: 0,
            audit: 0,
            generations: 0,
            history: 0,
        };
        self.repo = Some(open(&self.path, &[ROUTE], zero, &self.clock).await);
    }
}
impl TestQueue for Native {
    type Repo = TursoCommentQueue;
    fn repo(&self) -> &Self::Repo {
        self.repo.as_ref().unwrap()
    }
    async fn pass_processing_deadline(&self, _: i64) {
        self.clock.fetch_add(600, Ordering::SeqCst);
    }
    async fn pass_sending_deadline(&self, _: i64) {
        self.clock.fetch_add(60, Ordering::SeqCst);
    }
    async fn make_retry_ready(&self, _: i64) {
        self.clock.fetch_add(120, Ordering::SeqCst);
    }
}
#[tokio::test]
async fn native_comment_queue_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh.db");
    {
        let database = db(&path).await;
        let conn = database.connect().unwrap();
        let sql = NATIVE_SCHEMA
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            conn.execute(statement, ()).await.unwrap();
        }
    }
    let clock = Arc::new(AtomicI64::new(
        time("2026-01-01 00:05:00+00:00").timestamp(),
    ));
    let zero = CommentIdentityFloors {
        jobs: 0,
        audit: 0,
        generations: 0,
        history: 0,
    };
    let repo = open(&path, &[ROUTE], zero, &clock).await;
    let mut h = Native {
        repo: Some(repo),
        clock,
        path,
    };
    exercise(&mut h).await;
    exercise_finalizer(&mut h).await;
}

/// Exact local mock of one confirmed/unknown Telegram response. It never
/// constructs a Bot or opens a socket; only its explicit call count changes.
struct MockCommentSender {
    result: tg_ai_bot_teloxide::telegram::delivery::DeliveryEffect<teloxide::types::Message>,
    calls: std::sync::atomic::AtomicUsize,
}
impl MockCommentSender {
    fn new(
        result: tg_ai_bot_teloxide::telegram::delivery::DeliveryEffect<teloxide::types::Message>,
    ) -> Self {
        Self {
            result,
            calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}
#[async_trait::async_trait]
impl tg_ai_bot_teloxide::telegram::delivery::TelegramSendPort for MockCommentSender {
    async fn send_html_reply(
        &self,
        _: teloxide::types::ChatId,
        _: teloxide::types::MessageId,
        _: String,
    ) -> tg_ai_bot_teloxide::telegram::delivery::DeliveryEffect<teloxide::types::Message> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.result.clone()
    }
    async fn send_rich_message_reply(
        &self,
        _: teloxide::types::ChatId,
        _: teloxide::types::MessageId,
        _: teloxide::types::InputRichMessage,
    ) -> tg_ai_bot_teloxide::telegram::delivery::DeliveryEffect<teloxide::types::Message> {
        panic!("unexpected rich send")
    }
    async fn send_document_reply(
        &self,
        _: teloxide::types::ChatId,
        _: teloxide::types::MessageId,
        _: String,
        _: String,
    ) -> tg_ai_bot_teloxide::telegram::delivery::DeliveryEffect<teloxide::types::Message> {
        panic!("unexpected document send")
    }
}
fn mock_message(chat: i64, id: i32) -> teloxide::types::Message {
    serde_json::from_value(json!({"message_id":id,"date":1700000000,"chat":{"id":chat,"type":"supergroup","title":"synthetic"},"text":"fixture comment"})).unwrap()
}
async fn confirmed_mock<'a, R: CommentDeliveryRepository>(
    repo: &'a R,
    job: &PostCommentJob,
    id: i32,
) -> (MockCommentSender, ArchivedCommentReceipt<'a, R>) {
    use tg_ai_bot_teloxide::telegram::delivery::{DeliveryEffect, TelegramSendPort};
    let mock = MockCommentSender::new(DeliveryEffect::Confirmed(mock_message(
        job.discussion_chat_id,
        id,
    )));
    let effect = mock
        .send_html_reply(
            teloxide::types::ChatId(job.discussion_chat_id),
            teloxide::types::MessageId(job.discussion_message_id),
            "fixture comment".into(),
        )
        .await;
    assert!(ArchivedCommentReceipt::from_effect(repo, job, &effect, false).is_none());
    // Local synthetic archive records a single confirmed response for the
    // requested address. This is explicit fixture evidence, not a real
    // archive commit and never used by production.
    let mut recorded = Vec::new();
    if let DeliveryEffect::Confirmed(message) = &effect {
        recorded.push((message.chat.id.0, message.id.0));
    }
    let archived = recorded.contains(&(job.discussion_chat_id, id));
    let receipt = ArchivedCommentReceipt::from_effect(repo, job, &effect, archived).unwrap();
    (mock, receipt)
}
fn completed<'a>(
    job: &'a PostCommentJob,
    id: i32,
    attempts: &'a Value,
    search: &'a Value,
) -> FinalizePostCommentSent<'a> {
    FinalizePostCommentSent {
        bot_comment_message_id: id,
        generation: LlmGenerationInsert {
            job_id: job.id,
            provider: "synthetic-provider",
            model: "synthetic-model",
            prompt: "fixture prompt",
            image_used: true,
            response: "fixture response",
            final_html: "<b>fixture comment</b>",
            attempts,
            used_search_result_id: Some(4),
            used_chat_message_ids: &[i32::MIN, 9, i32::MAX],
        },
        history_used_search_result: Some(search),
        source_channel_id: job.source_channel_id,
        source_message_id: job.source_message_id,
        cleaned_post_text: &job.cleaned_post_text,
        bot_comment: "fixture comment",
    }
}

#[tokio::test]
#[ignore = "requires closed synthetic first-comment migration artifact"]
async fn actual_imported_comment_finalizer_preserves_existing_payloads_and_audits() {
    let (_temp, path, initial) = copy_actual();
    let clock = Arc::new(AtomicI64::new(
        time("2026-01-01 00:05:00+00:00").timestamp(),
    ));
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    let attempts = json!([{"status":"synthetic"}]);
    let search = json!({"precision":9007199254740993_i64});
    let first = claim_next_post_comment_job(&repo).await.unwrap().unwrap();
    assert_eq!(first.id, 1);
    assert_eq!(
        begin_post_comment_delivery(&repo, &first).await.unwrap(),
        CasResult::Applied
    );
    let (mock, receipt) = confirmed_mock(&repo, &first, 3001).await;
    {
        let (_other_temp, other_path, _) = copy_actual();
        let other = open(&other_path, &[ROUTE], FLOORS, &clock).await;
        let other_job = claim_next_post_comment_job(&other).await.unwrap().unwrap();
        assert_eq!(
            (other_job.id, other_job.attempts),
            (first.id, first.attempts)
        );
        assert_eq!(
            begin_post_comment_delivery(&other, &other_job)
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(
            finalize_archived_post_comment_sent(
                &other,
                &other_job,
                &receipt,
                completed(&other_job, 3001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            inspect_post_comment_job(&other, other_job.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "sending"
        );
    }
    assert_eq!(
        finalize_archived_post_comment_sent(
            &repo,
            &first,
            &receipt,
            completed(&first, 3001, &attempts, &search)
        )
        .await
        .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        finalize_archived_post_comment_sent(
            &repo,
            &first,
            &receipt,
            completed(&first, 3001, &attempts, &search)
        )
        .await
        .unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(mock.count(), 1);
    // Operator retry of an existing unknown job has no prior generation/
    // history and must insert all three dependent records atomically.
    let operator = claim_delivery_unknown_post_comment_for_operator_retry(&repo, 12, audit())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        begin_post_comment_delivery(&repo, &operator).await.unwrap(),
        CasResult::Applied
    );
    let (operator_mock, operator_receipt) = confirmed_mock(&repo, &operator, 3012).await;
    assert_eq!(
        finalize_archived_post_comment_sent(
            &repo,
            &operator,
            &operator_receipt,
            completed(&operator, 3012, &attempts, &search)
        )
        .await
        .unwrap(),
        CasResult::Applied
    );
    assert_eq!(operator_mock.count(), 1);
    assert_eq!(
        finalize_archived_post_comment_sent(
            &repo,
            &operator,
            &operator_receipt,
            completed(&operator, 3012, &attempts, &search)
        )
        .await
        .unwrap(),
        CasResult::LeaseLost
    );
    let recent = load_recent_bot_comments(&repo, ROUTE.0, ROUTE.1)
        .await
        .unwrap();
    assert_eq!(recent.first().map(String::as_str), Some("fixture response"));
    assert!(
        load_recent_bot_comments(&repo, ROUTE.0, -123)
            .await
            .is_err()
    );
    drop(repo);
    let rows = actual_rows(&path).await;
    // All imported generation/history rows exact; new writes above source
    // floor only for operator retry. Prior result/history never overwritten.
    for (key, row) in &initial {
        if matches!(key.0.as_str(), "llm_generations" | "post_history_entries") {
            assert_eq!(rows.get(key), Some(row));
        }
    }
    let generation = rows
        .iter()
        .find(|(k, r)| k.0 == "llm_generations" && r["post_comment_job_id"] == 12)
        .unwrap();
    assert!(generation.0.1 > FLOORS.generations);
    assert_eq!(generation.1["provider"], "synthetic-provider");
    assert_eq!(generation.1["response"], "fixture response");
    assert_eq!(generation.1["final_html"], "<b>fixture comment</b>");
    assert_eq!(generation.1["image_used"], 1);
    assert_eq!(
        serde_json::from_str::<Value>(generation.1["attempts"].as_str().unwrap()).unwrap(),
        attempts
    );
    assert_eq!(
        serde_json::from_str::<Value>(generation.1["used_chat_message_ids"].as_str().unwrap())
            .unwrap(),
        json!([i32::MIN, 9, i32::MAX])
    );
    let history = rows
        .iter()
        .find(|(k, r)| k.0 == "post_history_entries" && r["post_comment_job_id"] == 12)
        .unwrap();
    assert!(history.0.1 > FLOORS.history);
    assert_eq!(history.1["status"], "pending");
    assert_eq!(history.1["bot_comment"], "fixture comment");
    assert_eq!(history.1["post_text"], operator.cleaned_post_text);
    assert_eq!(history.1["summary"], Value::Null);
    assert_eq!(history.1["embedding"], Value::Null);
    assert_eq!(history.1["embedding_gemma2"], Value::Null);
    assert_eq!(
        serde_json::from_str::<Value>(history.1["used_search_result"].as_str().unwrap()).unwrap(),
        search
    );
    let audit_rows = rows
        .iter()
        .filter(|(k, r)| {
            k.0 == "post_comment_job_operator_audit"
                && r["post_comment_job_id"] == 12
                && r["resulting_status"] == "sent"
        })
        .collect::<Vec<_>>();
    assert_eq!(audit_rows.len(), 1);
    assert!(audit_rows[0].0.1 > FLOORS.audit);
    assert_eq!(audit_rows[0].1["reason"], "operator retry outcome: sent");
    assert_eq!(audit_rows[0].1["previous_status"], "sending");
    assert_eq!(
        rows[&("post_comment_jobs".into(), 12)]["operator_retry_only"],
        0
    );
    assert_eq!(
        rows[&("post_comment_jobs".into(), 12)]["bot_comment_message_id"],
        3012
    );
    let repo = open(&path, &[ROUTE], FLOORS, &clock).await;
    assert_eq!(
        inspect_post_comment_job(&repo, 12)
            .await
            .unwrap()
            .unwrap()
            .status,
        "sent"
    );
    assert_eq!(operator_mock.count(), 1);
}

trait FinalizerHarness: TestQueue
where
    Self::Repo: CommentDeliveryRepository,
{
    async fn inject_conflicting_history(&mut self, job: &PostCommentJob);
    async fn dependent_counts(&mut self, job: i64) -> (i64, i64, i64);
}
async fn exercise_finalizer<H: FinalizerHarness>(h: &mut H)
where
    H::Repo: CommentDeliveryRepository,
{
    use tg_ai_bot_teloxide::telegram::delivery::{
        DeliveryEffect, DeliveryErrorKind, DeliveryFailure,
    };
    let attempts = json!([{"synthetic":true}]);
    let search = json!({"large_integer":9007199254740993_i64});

    let id = create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 300, "confirmed"))
        .await
        .unwrap()
        .unwrap();
    let job = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.id, id);
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &job).await.unwrap(),
        CasResult::Applied
    );
    let unknown = DeliveryEffect::Unknown(DeliveryFailure {
        kind: DeliveryErrorKind::Transport,
        retry_after_seconds: None,
    });
    assert!(ArchivedCommentReceipt::from_effect(h.repo(), &job, &unknown, true).is_none());
    assert!(
        ArchivedCommentReceipt::from_effect(
            h.repo(),
            &job,
            &DeliveryEffect::Confirmed(mock_message(ROUTE.0, 0)),
            true
        )
        .is_none()
    );
    assert!(
        ArchivedCommentReceipt::from_effect(
            h.repo(),
            &job,
            &DeliveryEffect::Confirmed(mock_message(-345, 4001)),
            true
        )
        .is_none()
    );
    assert_eq!(h.dependent_counts(id).await, (0, 0, 0));
    {
        let (mock, receipt) = confirmed_mock(h.repo(), &job, 4001).await;
        let mut stale = job.clone();
        stale.attempts += 1;
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &stale,
                &receipt,
                completed(&stale, 4001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        let mut forged = job.clone();
        forged.source_channel_id = -567;
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &forged,
                &receipt,
                completed(&forged, 4001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4002, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        // Even a receipt minted for the fabricated job must be rejected by
        // persisted identity checks, not only caller-side receipt matching.
        let (forged_mock, forged_receipt) = confirmed_mock(h.repo(), &forged, 4001).await;
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &forged,
                &forged_receipt,
                completed(&forged, 4001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(forged_mock.count(), 1);
        // Source PG CAS permits a confirmed receipt to win despite expiry
        // if recovery has not yet changed state. Preserve both race orders.
        h.pass_sending_deadline(id).await;
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::Applied
        );
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4001, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(mock.count(), 1);
    }
    assert_eq!(h.dependent_counts(id).await, (1, 1, 0));

    let id = create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 301, "recovery wins"))
        .await
        .unwrap()
        .unwrap();
    let job = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.id, id);
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &job).await.unwrap(),
        CasResult::Applied
    );
    let mock = {
        let (mock, receipt) = confirmed_mock(h.repo(), &job, 4002).await;
        h.pass_sending_deadline(id).await;
        assert!(
            claim_next_post_comment_job(h.repo())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            inspect_post_comment_job(h.repo(), id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "delivery_unknown"
        );
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4002, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        // A real newer operator generation can enter sending, but the prior
        // receipt remains stale even before the new outcome is persisted.
        let operator =
            claim_delivery_unknown_post_comment_for_operator_retry(h.repo(), id, audit())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            begin_post_comment_delivery(h.repo(), &operator)
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4002, &attempts, &search)
            )
            .await
            .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            mark_operator_retry_post_comment_terminal_failed(
                h.repo(),
                &operator,
                CommentErrorKind::Transient
            )
            .await
            .unwrap(),
            CasResult::Applied
        );
        mock
    };
    assert_eq!(h.dependent_counts(id).await, (0, 0, 2));
    assert_eq!(mock.count(), 1);

    let id = create_post_comment_job(h.repo(), params(ROUTE.0, ROUTE.1, 302, "rollback"))
        .await
        .unwrap()
        .unwrap();
    let job = claim_next_post_comment_job(h.repo())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.id, id);
    assert_eq!(
        begin_post_comment_delivery(h.repo(), &job).await.unwrap(),
        CasResult::Applied
    );
    // Existing history points to this job but deliberately has mismatching
    // source tuple. This is a true DB UNIQUE(job_id) failure, not the
    // idempotent UNIQUE(source_channel,source_message) branch. It occurs
    // after the sent CAS and generation insertion, exercising rollback.
    h.inject_conflicting_history(&job).await;
    assert_eq!(h.dependent_counts(id).await, (0, 1, 0));
    let mock = {
        let (mock, receipt) = confirmed_mock(h.repo(), &job, 4003).await;
        assert!(
            finalize_archived_post_comment_sent(
                h.repo(),
                &job,
                &receipt,
                completed(&job, 4003, &attempts, &search)
            )
            .await
            .is_err()
        );
        mock
    };
    assert_eq!(h.dependent_counts(id).await, (0, 1, 0));
    let state = inspect_post_comment_job(h.repo(), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (state.status.as_str(), state.bot_comment_message_id),
        ("sending", None)
    );
    h.pass_sending_deadline(id).await;
    assert!(
        claim_next_post_comment_job(h.repo())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        inspect_post_comment_job(h.repo(), id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "delivery_unknown"
    );
    assert_eq!(mock.count(), 1);
}

impl FinalizerHarness for Pg {
    async fn inject_conflicting_history(&mut self, job: &PostCommentJob) {
        sqlx::query("INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment) VALUES($1,$2,$3,'existing','existing')")
            .bind(job.id).bind(job.source_channel_id).bind(job.source_message_id+5000).execute(&self.0).await.unwrap();
    }
    async fn dependent_counts(&mut self, id: i64) -> (i64, i64, i64) {
        sqlx::query_as("SELECT (SELECT count(*) FROM llm_generations WHERE post_comment_job_id=$1),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id=$1),(SELECT count(*) FROM post_comment_job_operator_audit WHERE post_comment_job_id=$1)").bind(id).fetch_one(&self.0).await.unwrap()
    }
}
impl FinalizerHarness for Native {
    async fn inject_conflicting_history(&mut self, job: &PostCommentJob) {
        self.close();
        {
            let database = db(&self.path).await;
            let conn = database.connect().unwrap();
            conn.execute("INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,next_attempt_at,created_at,updated_at) VALUES(?1,?2,?3,'existing','existing','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",turso::params![job.id,job.source_channel_id,i64::from(job.source_message_id)+5000]).await.unwrap();
        }
        self.reopen().await;
    }
    async fn dependent_counts(&mut self, id: i64) -> (i64, i64, i64) {
        self.close();
        let counts = {
            let database = db(&self.path).await;
            let conn = database.connect().unwrap();
            let mut rows=conn.query("SELECT (SELECT count(*) FROM llm_generations WHERE post_comment_job_id=?1),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id=?1),(SELECT count(*) FROM post_comment_job_operator_audit WHERE post_comment_job_id=?1)",turso::params![id]).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            (
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
            )
        };
        self.reopen().await;
        counts
    }
}
