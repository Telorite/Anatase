use super::*;
use serde_json::json;
use std::sync::Mutex;

const USER: i64 = 7001;

fn config() -> Config {
    let mut config = crate::config::test_config();
    config.new_user_audit_enabled = true;
    config.community.moderation.enabled = true;
    let main = config.community.chats.get_mut("main").unwrap();
    main.ingest = true;
    main.moderation = true;
    config
}

fn raw_case(left: Option<&str>, right: Option<&str>) -> bool {
    let raw = |x: Option<&str>| x.map(|s| RawValue::from_string(s.into()).unwrap());
    let left = raw(left);
    let right = raw(right);
    jsonb_equal(left.as_deref(), right.as_deref(), 0).unwrap()
}

const JSON_CASES: &[(Option<&str>, Option<&str>, bool)] = &[
    (None, None, true),
    (None, Some("null"), false),
    (Some("null"), Some("null"), true),
    (Some("1"), Some("1.0"), true),
    (Some("-0.000"), Some("0"), true),
    (Some("0.00120"), Some("12e-4"), true),
    (Some("1000"), Some("1e3"), true),
    (Some("9007199254740992"), Some("9007199254740993"), false),
    (
        Some("0.123456789012345678901"),
        Some("0.123456789012345678902"),
        false,
    ),
    (Some("1e1000"), Some("10e999"), true),
    (Some("1e-1000"), Some("10e-1001"), true),
    (
        Some(r#"{"a":1,"b":[null,true,"\u0061"]}"#),
        Some(r#"{"b":[null,true,"a"],"a":1.00}"#),
        true,
    ),
    (Some(r#"{"a":null}"#), Some("{}"), false),
    (Some("[1,2]"), Some("[2,1]"), false),
    (Some(r#""1""#), Some("1"), false),
    (Some("true"), Some("1"), false),
    (Some(r#"{"a":1,"a":2}"#), Some(r#"{"a":2}"#), true),
];

#[test]
fn jsonb_numeric_equality_retains_precision_and_missing_null() {
    for &(left, right, expected) in JSON_CASES {
        assert_eq!(raw_case(left, right), expected, "{left:?} versus {right:?}");
    }
}

#[test]
fn reset_predicates_are_independent_and_campaign_is_retained() {
    let old = r#"{"text":{"first_message_preview":"old","max_pairwise_similarity":0.0},"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"rule"}"#;
    let same = json!({"text":{"first_message_preview":"old","max_pairwise_similarity":0},"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"rule"});
    let omitted = json!({"text":{"max_pairwise_similarity":0,"first_message_preview":"old"},"audit_trigger_fingerprint":"finger"});
    for (input, error, version, generation, material) in [
        (
            same.clone(),
            None,
            CURRENT_MATERIALIZATION_VERSION,
            false,
            false,
        ),
        (
            omitted.clone(),
            None,
            CURRENT_MATERIALIZATION_VERSION,
            false,
            false,
        ),
        (same.clone(), None, "old-version", false, true),
        (
            same.clone(),
            Some("audit_not_required"),
            CURRENT_MATERIALIZATION_VERSION,
            true,
            true,
        ),
        (
            json!({"text":same["text"],"audit_trigger_fingerprint":"different","deterministic_campaign_rule":"rule"}),
            None,
            CURRENT_MATERIALIZATION_VERSION,
            true,
            true,
        ),
        (
            json!({"text":same["text"],"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"different"}),
            None,
            CURRENT_MATERIALIZATION_VERSION,
            true,
            true,
        ),
        (
            json!({"text":null,"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"rule"}),
            None,
            CURRENT_MATERIALIZATION_VERSION,
            true,
            true,
        ),
    ] {
        let plan = prepare_input(Some((old, error, version)), &input).unwrap();
        assert_eq!(
            (plan.generation_reset, plan.materialization_reset),
            (generation, material)
        );
        if input.get("deterministic_campaign_rule").is_none() {
            assert_eq!(
                serde_json::from_str::<Value>(&plan.json).unwrap()["deterministic_campaign_rule"],
                json!("rule")
            );
        }
    }
    assert!(
        prepare_input(
            Some((old, None, CURRENT_MATERIALIZATION_VERSION)),
            &json!({"audit_trigger_fingerprint":true})
        )
        .is_err()
    );
}

async fn fixture() -> (tempfile::TempDir, turso::Database) {
    let root = tempfile::tempdir().unwrap();
    let db = turso::Builder::new_local(root.path().join("prepared-audit.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(DDL, ()).await.unwrap();
    conn.execute(baseline_ddl().unwrap(), ()).await.unwrap();
    (root, db)
}

fn params<'a>(
    chat: i64,
    hash: &'a str,
    input: &'a Value,
    threshold: i32,
) -> NewUserAuditJobParams<'a> {
    NewUserAuditJobParams {
        chat_id: chat,
        telegram_user_id: USER,
        snapshot_hash: hash,
        prompt_version: "fixture-prompt",
        input_json: input,
        avatar_file_id: Some("fixture-avatar"),
        avatar_file_unique_id: Some("fixture-unique"),
        review_threshold: threshold,
    }
}

async fn native_state(conn: &Connection, chat: i64) -> Value {
    let mut rows=conn.query(
        "SELECT id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,
         status,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,created_at,updated_at,avatar_file_id,avatar_file_unique_id,
         assessment_json,assessment_json IS NOT NULL,provider,model,completed_at,materialization_version,materialization_status,materialized_at,
         materialization_error_kind,materialization_attempts,materialization_next_attempt_at,materialization_processing_started_at,materialization_lease_expires_at,
         review_threshold,generation_fence,materialization_fence,audit_generation
         FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2 ORDER BY id",
        (chat,USER)).await.unwrap();
    let mut jobs = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut fields = Vec::new();
        for i in 0..33 {
            let value = row.get_value(i).unwrap();
            let item = match value {
                turso::Value::Null => Value::Null,
                turso::Value::Integer(n) => json!(n),
                turso::Value::Text(s) if matches!(i, 5 | 16) => serde_json::from_str(&s).unwrap(),
                turso::Value::Text(s)
                    if matches!(i, 8 | 9 | 10 | 12 | 13 | 20 | 23 | 26 | 27 | 28) =>
                {
                    json!(parse_canonical_timestamp(&s).unwrap().timestamp_micros())
                }
                turso::Value::Text(s) => json!(s),
                other => panic!("invalid audit fixture row {other:?}"),
            };
            fields.push(item);
        }
        jobs.push(fields);
    }
    drop(rows);
    let mut rows=conn.query("SELECT unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(chat,USER)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let baseline = json!([
        row.get::<i64>(0).unwrap(),
        row.get::<Option<String>>(1).unwrap()
    ]);
    assert!(rows.next().await.unwrap().is_none());
    json!({"baseline":baseline,"jobs":jobs})
}

async fn pg_state(pool: &PgPool, chat: i64) -> Value {
    let jobs:Value=sqlx::query_scalar(
        "SELECT coalesce(jsonb_agg(jsonb_build_array(id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,
         status,attempts,(extract(epoch from next_attempt_at)*1000000)::bigint,(extract(epoch from processing_started_at)*1000000)::bigint,
         (extract(epoch from lease_expires_at)*1000000)::bigint,error_kind,(extract(epoch from created_at)*1000000)::bigint,
         (extract(epoch from updated_at)*1000000)::bigint,avatar_file_id,avatar_file_unique_id,
         assessment_json,(assessment_json IS NOT NULL)::int,provider,model,(extract(epoch from completed_at)*1000000)::bigint,
         materialization_version,materialization_status,(extract(epoch from materialized_at)*1000000)::bigint,materialization_error_kind,
         materialization_attempts,(extract(epoch from materialization_next_attempt_at)*1000000)::bigint,(extract(epoch from materialization_processing_started_at)*1000000)::bigint,
         (extract(epoch from materialization_lease_expires_at)*1000000)::bigint,review_threshold,generation_fence,materialization_fence,audit_generation)
         ORDER BY id),'[]') FROM new_user_audit_jobs WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(USER).fetch_one(pool).await.unwrap();
    let baseline:Value=sqlx::query_scalar("SELECT jsonb_build_array(unified_audit_generation,unified_audit_snapshot_hash) FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(USER).fetch_one(pool).await.unwrap();
    json!({"baseline":baseline,"jobs":jobs})
}

async fn compare(conn: &Connection, pool: Option<&PgPool>, chat: i64) -> Value {
    let native = native_state(conn, chat).await;
    if let Some(pool) = pool {
        let pg = pg_state(pool, chat).await;
        // PostgreSQL itself judges structural/numeric equality independently
        // of the Rust equality helper being tested.
        let equal: bool = sqlx::query_scalar("SELECT $1::jsonb=$2::jsonb")
            .bind(&native)
            .bind(&pg)
            .fetch_one(pool)
            .await
            .unwrap();
        assert!(equal, "native: {native}; PG: {pg}");
    }
    native
}

async fn enqueue_both(
    queue: &NativeAuditQueue,
    clock: &Mutex<DateTime<Utc>>,
    pool: Option<&PgPool>,
    params: NewUserAuditJobParams<'_>,
    baseline: AuditBaselineWitness<'_>,
) -> NativeAuditSnapshotReceipt {
    let expected_pg = if let Some(pool) = pool {
        let mut tx = pool.begin().await.unwrap();
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        *clock.lock().unwrap() = now;
        enqueue_new_user_audit_job_in_transaction(&mut tx, params)
            .await
            .unwrap();
        record_new_user_audit_snapshot_in_transaction(&mut tx, params)
            .await
            .unwrap();
        let row:(i64,i64)=sqlx::query_as("SELECT id,audit_generation FROM new_user_audit_jobs WHERE chat_id=$1 AND telegram_user_id=$2 AND snapshot_hash=$3 AND prompt_version=$4")
            .bind(params.chat_id).bind(params.telegram_user_id).bind(params.snapshot_hash).bind(params.prompt_version).fetch_one(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        Some(row)
    } else {
        *clock.lock().unwrap() += TimeDelta::seconds(1);
        None
    };
    let receipt = queue
        .enqueue_prepared_snapshot(params, baseline)
        .await
        .unwrap();
    if let Some(expected) = expected_pg {
        assert_eq!((receipt.job_id, receipt.audit_generation), expected);
    }
    receipt
}

async fn seed_completed(conn: &Connection, pool: Option<&PgPool>, chat: i64, version: &str) {
    let time = DateTime::from_timestamp(1700000000, 0).unwrap();
    let at = canonical_pg_timestamp(time).unwrap();
    conn.execute("UPDATE new_user_audit_jobs SET status='succeeded',attempts=2,generation_fence=generation_fence+3,processing_started_at=?1,lease_expires_at=NULL,error_kind=NULL,assessment_json='{\"fixture\":1}',provider='fixture',model='fixture-model',completed_at=?1,materialization_version=?2,materialization_status='processing',materialization_attempts=3,materialization_fence=materialization_fence+4,materialization_processing_started_at=?1,materialization_lease_expires_at=?1,materialization_error_kind='fixture_material',materialized_at=?1 WHERE chat_id=?3 AND telegram_user_id=?4 AND snapshot_hash='snap1'",(at.as_str(),version,chat,USER)).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE new_user_audit_jobs SET status='succeeded',attempts=2,generation_fence=generation_fence+3,processing_started_at=$1,lease_expires_at=NULL,error_kind=NULL,assessment_json='{\"fixture\":1}',provider='fixture',model='fixture-model',completed_at=$1,materialization_version=$2,materialization_status='processing',materialization_attempts=3,materialization_fence=materialization_fence+4,materialization_processing_started_at=$1,materialization_lease_expires_at=$1,materialization_error_kind='fixture_material',materialized_at=$1 WHERE chat_id=$3 AND telegram_user_id=$4 AND snapshot_hash='snap1'").bind(time).bind(version).bind(chat).bind(USER).execute(pool).await.unwrap();
    }
}

async fn exercise(pool: Option<&PgPool>) {
    let (_temp, db) = fixture().await;
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let conn = db.connect().unwrap();
    let at = DateTime::from_timestamp(1700000000, 0).unwrap();
    let clock = Arc::new(Mutex::new(at));
    conn.execute("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at) VALUES(?1,?2,?3)",(chat,USER,canonical_pg_timestamp(at).unwrap())).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at) VALUES($1,$2,$3)").bind(chat).bind(USER).bind(at).execute(pool).await.unwrap();
        for &(left, right, expected) in JSON_CASES {
            let actual: bool =
                sqlx::query_scalar("SELECT $1::text::jsonb IS NOT DISTINCT FROM $2::text::jsonb")
                    .bind(left)
                    .bind(right)
                    .fetch_one(pool)
                    .await
                    .unwrap();
            assert_eq!(
                actual, expected,
                "PostgreSQL JSON equality {left:?} vs {right:?}"
            );
            assert_eq!(raw_case(left, right), actual);
        }
    }
    let mut queue = NativeAuditQueue::from_database(db, &cfg, 0).await.unwrap();
    let clock_reader = clock.clone();
    queue.clock = Arc::new(move || *clock_reader.lock().unwrap());
    let witness = |generation| AuditBaselineWitness {
        generation,
        snapshot_hash: (generation > 0).then_some("snap1"),
    };
    let input = json!({"text":{"first_message_preview":"first","max_pairwise_similarity":0},"audit_trigger_fingerprint":"fingerprint","deterministic_campaign_rule":"fixture-rule"});
    let first = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &input, 70),
        witness(0),
    )
    .await;
    assert_eq!(
        first,
        NativeAuditSnapshotReceipt {
            job_id: 1,
            audit_generation: 1,
            generation_reset: false,
            materialization_reset: false
        }
    );
    compare(&conn, pool, chat).await;
    seed_completed(&conn, pool, chat, CURRENT_MATERIALIZATION_VERSION).await;
    let equivalent = json!({"text":{"max_pairwise_similarity":0.0,"first_message_preview":"first"},"audit_trigger_fingerprint":"fingerprint"});
    let unchanged = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &equivalent, 80),
        witness(1),
    )
    .await;
    assert_eq!(
        unchanged,
        NativeAuditSnapshotReceipt {
            job_id: 1,
            audit_generation: 2,
            generation_reset: false,
            materialization_reset: false
        }
    );
    let state = compare(&conn, pool, chat).await;
    assert_eq!(
        state["jobs"][0][5]["deterministic_campaign_rule"],
        json!("fixture-rule")
    );
    assert_eq!(state["jobs"][0][6], json!("succeeded"));
    assert_eq!(state["jobs"][0][7], json!(2));
    assert_eq!(state["jobs"][0][16], json!({"fixture":1}));
    assert_eq!(state["jobs"][0][30], json!(3));
    assert_eq!(state["jobs"][0][31], json!(4));

    let changed = json!({"text":{"first_message_preview":"changed","max_pairwise_similarity":0},"audit_trigger_fingerprint":"fingerprint","deterministic_campaign_rule":null});
    let reopened = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &changed, 75),
        witness(2),
    )
    .await;
    assert_eq!(
        reopened,
        NativeAuditSnapshotReceipt {
            job_id: 1,
            audit_generation: 3,
            generation_reset: true,
            materialization_reset: true
        }
    );
    let reset = compare(&conn, pool, chat).await;
    assert_eq!(reset["jobs"][0][6], json!("pending"));
    assert_eq!(reset["jobs"][0][7], json!(0));
    assert_eq!(reset["jobs"][0][16], Value::Null);
    assert_eq!(reset["jobs"][0][17], json!(0));
    assert_eq!(reset["jobs"][0][30], json!(4));
    assert_eq!(reset["jobs"][0][31], json!(5));

    // Materializer version alone invalidates only materialization, preserving
    // stored assessment and the monotonic generation fence.
    seed_completed(&conn, pool, chat, "fixture-old-version").await;
    let material = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &changed, 75),
        witness(3),
    )
    .await;
    assert_eq!(
        material,
        NativeAuditSnapshotReceipt {
            job_id: 1,
            audit_generation: 4,
            generation_reset: false,
            materialization_reset: true
        }
    );
    let state = compare(&conn, pool, chat).await;
    assert_eq!(state["jobs"][0][6], json!("succeeded"));
    assert_eq!(state["jobs"][0][16], json!({"fixture":1}));
    assert_eq!(state["jobs"][0][22], json!("pending"));
    assert_eq!(state["jobs"][0][30], json!(7));
    assert_eq!(state["jobs"][0][31], json!(10));

    conn.execute("UPDATE new_user_audit_jobs SET status='failed',error_kind='audit_not_required',assessment_json=NULL WHERE id=1",()).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE new_user_audit_jobs SET status='failed',error_kind='audit_not_required',assessment_json=NULL WHERE id=1").execute(pool).await.unwrap();
    }
    let reopen_local = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &changed, 75),
        witness(4),
    )
    .await;
    assert!(reopen_local.generation_reset && reopen_local.materialization_reset);
    assert_eq!(reopen_local.audit_generation, 5);
    compare(&conn, pool, chat).await;
    let missing = json!({"audit_trigger_fingerprint":"fingerprint"});
    let missing_receipt = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &missing, 75),
        witness(5),
    )
    .await;
    assert!(missing_receipt.generation_reset && missing_receipt.materialization_reset);
    compare(&conn, pool, chat).await;
    let explicit_null = json!({"text":null,"audit_trigger_fingerprint":"fingerprint"});
    let null_receipt = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &explicit_null, 75),
        witness(6),
    )
    .await;
    assert!(null_receipt.generation_reset && null_receipt.materialization_reset);
    compare(&conn, pool, chat).await;

    // New identity after repeated conflicting upserts exercises the allocated
    // ID sequence, not merely the existing row's state.
    let second = enqueue_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap2", &input, 70),
        witness(7),
    )
    .await;
    assert_eq!(second.audit_generation, 8);
    assert_eq!(second.job_id, 8);
    let before = compare(&conn, pool, chat).await;
    assert!(
        queue
            .enqueue_prepared_snapshot(params(chat, "snap3", &input, 70), witness(7))
            .await
            .is_err()
    );
    assert!(
        queue
            .enqueue_prepared_snapshot(
                params(chat - 1, "snap3", &input, 70),
                AuditBaselineWitness {
                    generation: 0,
                    snapshot_hash: None
                }
            )
            .await
            .is_err()
    );
    let mut unknown = params(chat, "snap3", &input, 70);
    unknown.telegram_user_id = USER + 1;
    assert!(
        queue
            .enqueue_prepared_snapshot(
                unknown,
                AuditBaselineWitness {
                    generation: 0,
                    snapshot_hash: None
                }
            )
            .await
            .is_err()
    );
    assert_eq!(before, compare(&conn, pool, chat).await);
    // An exhausted fence must refuse, preserving both the baseline identity
    // and all job state. No native scope or moderation permission is inferred.
    conn.execute(
        "UPDATE new_user_audit_jobs SET generation_fence=9223372036854775807 WHERE id=1",
        (),
    )
    .await
    .unwrap();
    let frozen = native_state(&conn, chat).await;
    assert!(
        queue
            .enqueue_prepared_snapshot(
                params(chat, "snap1", &input, 70),
                AuditBaselineWitness {
                    generation: 8,
                    snapshot_hash: Some("snap2")
                }
            )
            .await
            .is_err()
    );
    assert_eq!(frozen, native_state(&conn, chat).await);
}

#[tokio::test]
async fn native_prepared_audit_enqueue_preserves_fences_and_baseline() {
    exercise(None).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_prepared_audit_enqueue_actual_pg_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM new_user_audit_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    exercise(Some(&pool)).await;
}

use crate::features::new_user_audit::repo::native::planned::{
    PreparedJobDisposition, PreparedJobReceipt,
};

#[test]
fn common_planner_preserves_all_flag_combinations() {
    assert_eq!(
        PreparedJobPlan::from_flags(true, true),
        PreparedJobPlan::Generate
    );
    assert_eq!(
        PreparedJobPlan::from_flags(true, false),
        PreparedJobPlan::Generate
    );
    assert_eq!(
        PreparedJobPlan::from_flags(false, true),
        PreparedJobPlan::ReuseOnly
    );
    assert_eq!(
        PreparedJobPlan::from_flags(false, false),
        PreparedJobPlan::LocalOnly
    );
}

async fn plan_both(
    queue: &NativeAuditQueue,
    clock: &Mutex<DateTime<Utc>>,
    pool: Option<&PgPool>,
    params: NewUserAuditJobParams<'_>,
    baseline: AuditBaselineWitness<'_>,
    plan: PreparedJobPlan,
) -> PreparedJobReceipt {
    let expected_pg = if let Some(pool) = pool {
        let mut tx = pool.begin().await.unwrap();
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        *clock.lock().unwrap() = now;
        let reused = match plan {
            PreparedJobPlan::Generate | PreparedJobPlan::ReuseOnly => {
                let reused = refresh_in_flight_audit_snapshot_in_transaction(&mut tx, params)
                    .await
                    .unwrap();
                if !reused && plan == PreparedJobPlan::Generate {
                    enqueue_new_user_audit_job_in_transaction(&mut tx, params)
                        .await
                        .unwrap();
                }
                reused
            }
            PreparedJobPlan::LocalOnly => {
                reopen_obsolete_materialization_in_transaction(&mut tx, params)
                    .await
                    .unwrap();
                supersede_unneeded_new_user_audit_jobs_in_transaction(
                    &mut tx,
                    params.chat_id,
                    params.telegram_user_id,
                )
                .await
                .unwrap();
                false
            }
        };
        record_new_user_audit_snapshot_in_transaction(&mut tx, params)
            .await
            .unwrap();
        let target:Option<(i64,i64)>=sqlx::query_as("SELECT id,audit_generation FROM new_user_audit_jobs WHERE chat_id=$1 AND telegram_user_id=$2 AND snapshot_hash=$3 AND prompt_version=$4")
            .bind(params.chat_id).bind(params.telegram_user_id).bind(params.snapshot_hash).bind(params.prompt_version).fetch_optional(&mut *tx).await.unwrap();
        let generation:i64=sqlx::query_scalar("SELECT unified_audit_generation FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2").bind(params.chat_id).bind(params.telegram_user_id).fetch_one(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        Some((reused, target, generation))
    } else {
        *clock.lock().unwrap() += TimeDelta::seconds(1);
        None
    };
    let receipt = queue
        .apply_prepared_job_plan(params, baseline, plan)
        .await
        .unwrap();
    if let Some((reused, target, generation)) = expected_pg {
        assert_eq!(receipt.generation, generation);
        assert_eq!(receipt.target_job_id, target.map(|(id, _)| id));
        if let Some((_, target_generation)) = target {
            assert_eq!(target_generation, generation);
        }
        assert_eq!(
            matches!(receipt.disposition, PreparedJobDisposition::Reused(_)),
            reused
        );
    }
    receipt
}

async fn claim_both(
    queue: &NativeAuditQueue,
    clock: &Mutex<DateTime<Utc>>,
    pool: Option<&PgPool>,
) -> NewUserAuditJob {
    let expected_pg = if let Some(pool) = pool {
        let job = claim_next_new_user_audit_job(pool).await.unwrap().unwrap();
        let start:DateTime<Utc>=sqlx::query_scalar(
            "SELECT CASE WHEN $2 THEN materialization_processing_started_at ELSE processing_started_at END FROM new_user_audit_jobs WHERE id=$1")
            .bind(job.id).bind(job.is_materialization_replay).fetch_one(pool).await.unwrap();
        *clock.lock().unwrap() = start;
        Some(job)
    } else {
        *clock.lock().unwrap() += TimeDelta::seconds(1);
        None
    };
    let held = queue.claim().await.unwrap().unwrap();
    if let Some(job) = expected_pg {
        assert_eq!(
            (
                held.id,
                held.snapshot_hash.as_str(),
                held.audit_generation,
                held.generation_fence,
                held.materialization_fence,
                held.is_materialization_replay
            ),
            (
                job.id,
                job.snapshot_hash.as_str(),
                job.audit_generation,
                job.generation_fence,
                job.materialization_fence,
                job.is_materialization_replay
            )
        );
    }
    held
}

async fn current(queue: &NativeAuditQueue, pool: Option<&PgPool>, job: &NewUserAuditJob) -> bool {
    let native = queue.is_current_job_snapshot(job).await.unwrap();
    if let Some(pool) = pool {
        let pg:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2 AND unified_audit_snapshot_hash=$3 AND unified_audit_generation=$4)")
            .bind(job.chat_id).bind(job.telegram_user_id).bind(&job.snapshot_hash).bind(job.audit_generation).fetch_one(pool).await.unwrap();
        assert_eq!(native, pg);
    }
    native
}

async fn exercise_plans(pool: Option<&PgPool>) {
    let (_temp, db) = fixture().await;
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let conn = db.connect().unwrap();
    let at = DateTime::from_timestamp(1700000000, 0).unwrap();
    let clock = Arc::new(Mutex::new(at));
    conn.execute("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at) VALUES(?1,?2,?3)",(chat,USER,canonical_pg_timestamp(at).unwrap())).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at) VALUES($1,$2,$3)").bind(chat).bind(USER).bind(at).execute(pool).await.unwrap();
    }
    let mut queue = NativeAuditQueue::from_database(db, &cfg, 0).await.unwrap();
    let reader = clock.clone();
    queue.clock = Arc::new(move || *reader.lock().unwrap());
    let input = json!({"text":{"first_message_preview":"first"},"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"rule"});
    let first = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap1", &input, 70),
        AuditBaselineWitness {
            generation: 0,
            snapshot_hash: None,
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!(
        first,
        PreparedJobReceipt {
            generation: 1,
            target_job_id: Some(1),
            disposition: PreparedJobDisposition::Enqueued(1)
        }
    );
    let original = claim_both(&queue, &clock, pool).await;
    assert!(current(&queue, pool, &original).await);
    compare(&conn, pool, chat).await;

    let compatible = json!({"text":{"first_message_preview":"updated context"},"audit_trigger_fingerprint":"finger","deterministic_campaign_rule":"rule"});
    let reused = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap2", &compatible, 80),
        AuditBaselineWitness {
            generation: 1,
            snapshot_hash: Some("snap1"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!(
        reused,
        PreparedJobReceipt {
            generation: 2,
            target_job_id: Some(1),
            disposition: PreparedJobDisposition::Reused(1)
        }
    );
    let moved = compare(&conn, pool, chat).await;
    assert_eq!(moved["jobs"][0][6], json!("processing"));
    assert_eq!(moved["jobs"][0][30], json!(original.generation_fence));
    assert_eq!(moved["jobs"][0][7], json!(original.attempts));
    assert!(!current(&queue, pool, &original).await);
    let incompatible =
        json!({"audit_trigger_fingerprint":"other","deterministic_campaign_rule":"rule"});
    let local = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap3", &incompatible, 70),
        AuditBaselineWitness {
            generation: 2,
            snapshot_hash: Some("snap2"),
        },
        PreparedJobPlan::LocalOnly,
    )
    .await;
    assert_eq!(
        local,
        PreparedJobReceipt {
            generation: 3,
            target_job_id: None,
            disposition: PreparedJobDisposition::LocalOnly {
                reopened_materializer: false,
                superseded: 1
            }
        }
    );
    let state = compare(&conn, pool, chat).await;
    assert_eq!(state["jobs"][0][6], json!("failed"));
    assert_eq!(state["jobs"][0][11], json!("audit_not_required"));
    assert_eq!(state["jobs"][0][30], json!(original.generation_fence));

    let reuse_only = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap4", &input, 70),
        AuditBaselineWitness {
            generation: 3,
            snapshot_hash: Some("snap3"),
        },
        PreparedJobPlan::ReuseOnly,
    )
    .await;
    assert_eq!(
        reuse_only,
        PreparedJobReceipt {
            generation: 4,
            target_job_id: None,
            disposition: PreparedJobDisposition::NoCompatibleGeneration
        }
    );
    assert_eq!(
        compare(&conn, pool, chat).await["jobs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let restarted = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap2", &compatible, 80),
        AuditBaselineWitness {
            generation: 4,
            snapshot_hash: Some("snap4"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!(
        restarted,
        PreparedJobReceipt {
            generation: 5,
            target_job_id: Some(1),
            disposition: PreparedJobDisposition::Enqueued(1)
        }
    );
    assert_eq!(
        compare(&conn, pool, chat).await["jobs"][0][6],
        json!("pending")
    );

    // Stored assessment with old materializer rules, plus another currently
    // pending generation that the local-only decision must obsolete.
    conn.execute("UPDATE new_user_audit_jobs SET status='succeeded',assessment_json='{\"fixture\":1}',materialization_version='fixture-old',materialization_status='succeeded',materialization_fence=4 WHERE id=1",()).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE new_user_audit_jobs SET status='succeeded',assessment_json='{\"fixture\":1}',materialization_version='fixture-old',materialization_status='succeeded',materialization_fence=4 WHERE id=1").execute(pool).await.unwrap();
    }
    let fresh = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap5", &incompatible, 70),
        AuditBaselineWitness {
            generation: 5,
            snapshot_hash: Some("snap2"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!(
        fresh,
        PreparedJobReceipt {
            generation: 6,
            target_job_id: Some(3),
            disposition: PreparedJobDisposition::Enqueued(3)
        }
    );
    let local = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap2", &compatible, 80),
        AuditBaselineWitness {
            generation: 6,
            snapshot_hash: Some("snap5"),
        },
        PreparedJobPlan::LocalOnly,
    )
    .await;
    assert_eq!(
        local,
        PreparedJobReceipt {
            generation: 7,
            target_job_id: Some(1),
            disposition: PreparedJobDisposition::LocalOnly {
                reopened_materializer: true,
                superseded: 1
            }
        }
    );
    let state = compare(&conn, pool, chat).await;
    assert_eq!(state["jobs"][0][22], json!("pending"));
    assert_eq!(state["jobs"][0][31], json!(5));
    assert_eq!(state["jobs"][0][16], json!({"fixture":1}));
    assert_eq!(state["jobs"][1][6], json!("failed"));
    let replay = claim_both(&queue, &clock, pool).await;
    assert!(replay.is_materialization_replay);
    assert!(current(&queue, pool, &replay).await);
    compare(&conn, pool, chat).await;

    // Two historical in-flight rows now match the same fingerprint and time.
    // The source selects the latest ID, not arbitrary insertion order.
    let a = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap6", &input, 70),
        AuditBaselineWitness {
            generation: 7,
            snapshot_hash: Some("snap2"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    let b = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap7", &incompatible, 70),
        AuditBaselineWitness {
            generation: 8,
            snapshot_hash: Some("snap6"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!((a.target_job_id, b.target_job_id), (Some(4), Some(5)));
    let aligned = DateTime::from_timestamp(1700000010, 123000000).unwrap();
    conn.execute(
        "UPDATE new_user_audit_jobs SET input_json=?1,updated_at=?2 WHERE id IN (4,5)",
        (input.to_string(), canonical_pg_timestamp(aligned).unwrap()),
    )
    .await
    .unwrap();
    if let Some(pool) = pool {
        sqlx::query("UPDATE new_user_audit_jobs SET input_json=$1,updated_at=$2 WHERE id IN (4,5)")
            .bind(&input)
            .bind(aligned)
            .execute(pool)
            .await
            .unwrap();
    }
    let tie = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap8", &compatible, 70),
        AuditBaselineWitness {
            generation: 9,
            snapshot_hash: Some("snap7"),
        },
        PreparedJobPlan::ReuseOnly,
    )
    .await;
    assert_eq!(
        tie,
        PreparedJobReceipt {
            generation: 10,
            target_job_id: Some(5),
            disposition: PreparedJobDisposition::Reused(5)
        }
    );
    let existing = plan_both(
        &queue,
        &clock,
        pool,
        params(chat, "snap6", &compatible, 75),
        AuditBaselineWitness {
            generation: 10,
            snapshot_hash: Some("snap8"),
        },
        PreparedJobPlan::Generate,
    )
    .await;
    assert_eq!(
        existing,
        PreparedJobReceipt {
            generation: 11,
            target_job_id: Some(4),
            disposition: PreparedJobDisposition::Enqueued(4)
        }
    );
    let before = compare(&conn, pool, chat).await;
    assert!(!current(&queue, pool, &replay).await);
    assert!(
        queue
            .apply_prepared_job_plan(
                params(chat, "snap9", &input, 70),
                AuditBaselineWitness {
                    generation: 10,
                    snapshot_hash: Some("snap8")
                },
                PreparedJobPlan::LocalOnly
            )
            .await
            .is_err()
    );
    assert_eq!(before, compare(&conn, pool, chat).await);
    // Stale baseline or exhausted materializer fence must never partially
    // supersede another job or advance baseline generation.
    conn.execute("UPDATE new_user_audit_jobs SET materialization_version='old',materialization_fence=9223372036854775807 WHERE id=1",()).await.unwrap();
    let frozen = native_state(&conn, chat).await;
    assert!(
        queue
            .apply_prepared_job_plan(
                params(chat, "snap2", &compatible, 70),
                AuditBaselineWitness {
                    generation: 11,
                    snapshot_hash: Some("snap6")
                },
                PreparedJobPlan::LocalOnly
            )
            .await
            .is_err()
    );
    assert_eq!(frozen, native_state(&conn, chat).await);
}

#[tokio::test]
async fn native_prepared_job_plan_reuses_supersedes_and_preserves_generation() {
    exercise_plans(None).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_prepared_job_plan_actual_pg_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM new_user_audit_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    exercise_plans(Some(&pool)).await;
}
