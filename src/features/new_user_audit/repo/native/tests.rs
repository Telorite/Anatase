use super::*;
use serde_json::json;
use std::sync::Mutex as StdMutex;

fn config() -> Config {
    let mut config = crate::config::test_config();
    config.new_user_audit_enabled = true;
    config.community.moderation.enabled = true;
    let main = config.community.chats.get_mut("main").unwrap();
    main.ingest = true;
    main.moderation = true;
    config
}

async fn db_fixture() -> (tempfile::TempDir, turso::Database) {
    let temp = tempfile::tempdir().unwrap();
    let db = turso::Builder::new_local(temp.path().join("audit.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    db.connect().unwrap().execute(DDL, ()).await.unwrap();
    (temp, db)
}

fn seed_sql(
    chat: i64,
    now: DateTime<Utc>,
    id: i32,
    user: i32,
    replay: bool,
    due: DateTime<Utc>,
) -> String {
    let at = canonical_pg_timestamp(now).unwrap();
    let ready = canonical_pg_timestamp(due).unwrap();
    let (status, assessment, attempts, generation_fence) = if replay {
        ("succeeded", "'{\"assessment\":1}'", 1, 1)
    } else {
        ("pending", "NULL", 0, 0)
    };
    // Fixed fixture constants and canonical UTC timestamps only.
    format!(
        "INSERT INTO new_user_audit_jobs(id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,attempts,generation_fence,next_attempt_at,created_at,updated_at,assessment_json,materialization_version,materialization_next_attempt_at,audit_generation) VALUES({id},{chat},{user},'snapshot','prompt','{{\"input\":1}}','{status}',{attempts},{generation_fence},'{ready}','{at}','{at}',{assessment},'{CURRENT_MATERIALIZATION_VERSION}','{ready}',7)"
    )
}

fn assert_job(native: &NewUserAuditJob, pg: &NewUserAuditJob) {
    assert_eq!(
        (
            native.id,
            native.chat_id,
            native.telegram_user_id,
            &native.snapshot_hash,
            &native.prompt_version,
            &native.input_json
        ),
        (
            pg.id,
            pg.chat_id,
            pg.telegram_user_id,
            &pg.snapshot_hash,
            &pg.prompt_version,
            &pg.input_json
        )
    );
    assert_eq!(
        (
            &native.avatar_file_id,
            &native.avatar_file_unique_id,
            &native.assessment_json,
            native.status,
            native.materialization_status,
            native.review_threshold
        ),
        (
            &pg.avatar_file_id,
            &pg.avatar_file_unique_id,
            &pg.assessment_json,
            pg.status,
            pg.materialization_status,
            pg.review_threshold
        )
    );
    assert_eq!(
        (
            native.attempts,
            native.generation_fence,
            native.materialization_attempts,
            native.materialization_fence,
            native.audit_generation,
            native.is_materialization_replay
        ),
        (
            pg.attempts,
            pg.generation_fence,
            pg.materialization_attempts,
            pg.materialization_fence,
            pg.audit_generation,
            pg.is_materialization_replay
        )
    );
}

async fn state(
    conn: &Connection,
    id: i64,
) -> (
    String,
    i64,
    i64,
    Option<String>,
    String,
    i64,
    i64,
    Option<String>,
) {
    let mut rows=conn.query("SELECT status,attempts,generation_fence,assessment_json,materialization_status,materialization_attempts,materialization_fence,materialization_error_kind FROM new_user_audit_jobs WHERE id=?",(id,)).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    (
        r.get(0).unwrap(),
        r.get(1).unwrap(),
        r.get(2).unwrap(),
        r.get(3).unwrap(),
        r.get(4).unwrap(),
        r.get(5).unwrap(),
        r.get(6).unwrap(),
        r.get(7).unwrap(),
    )
}

#[tokio::test]
async fn native_audit_queue_phase_boundaries_and_scope() {
    let (_temp, db) = db_fixture().await;
    let conn = db.connect().unwrap();
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let now = DateTime::parse_from_rfc3339("2027-01-01T10:00:00.123456Z")
        .unwrap()
        .with_timezone(&Utc);
    // Replay is earlier but generation has priority; equal-time generated
    // jobs use ascending IDs. Foreign chat is deliberately even earlier.
    for (id, user, replay, scope, due) in [
        (1, 1, true, chat, now - TimeDelta::hours(1)),
        (2, 2, false, chat, now),
        (3, 3, false, chat, now + TimeDelta::microseconds(1)),
        (4, 4, false, chat - 1, now - TimeDelta::hours(2)),
    ] {
        conn.execute(&seed_sql(scope, now, id, user, replay, due), ())
            .await
            .unwrap();
    }
    let mut queue = NativeAuditQueue::from_database(db.clone(), &cfg, 4)
        .await
        .unwrap();
    let clock = Arc::new(StdMutex::new(now));
    let c = clock.clone();
    queue.clock = Arc::new(move || *c.lock().unwrap());
    let set = |at| *clock.lock().unwrap() = at;
    let first = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (first.id, first.attempts, first.generation_fence),
        (2, 1, 1)
    );
    let old_replay = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (
            old_replay.id,
            old_replay.is_materialization_replay,
            old_replay.attempts,
            old_replay.materialization_attempts
        ),
        (1, true, 1, 1)
    );
    assert!(queue.claim().await.unwrap().is_none());
    // Retry budget cannot be shortened by a provider's retry value.
    assert_eq!(
        queue
            .generation_retry(&first, "timeout", Some(1))
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        queue
            .replay_retry(&old_replay, "db_unavailable")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert_eq!(
        queue.generation_failed(&first, "late").await.unwrap(),
        CasResult::LeaseLost
    );
    set(now + TimeDelta::microseconds(1));
    let third = queue.claim().await.unwrap().unwrap();
    assert_eq!(third.id, 3);
    assert_eq!(
        queue
            .generation_failed(&third, "fixture_terminal")
            .await
            .unwrap(),
        CasResult::Applied
    );
    set(now + TimeDelta::seconds(15) - TimeDelta::microseconds(1));
    assert!(queue.claim().await.unwrap().is_none());
    set(now + TimeDelta::seconds(15));
    let second = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (second.id, second.attempts, second.generation_fence),
        (2, 2, 2)
    );
    let replay = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (
            replay.id,
            replay.materialization_attempts,
            replay.materialization_fence
        ),
        (1, 2, 2)
    );
    let data = json!({"assessment":2});
    let outcome = || NewUserAuditOutcome {
        assessment_json: &data,
        provider: "fixture",
        model: "model",
    };
    // At exact expiration success must be refused even before reclaim.
    set(now + TimeDelta::seconds(615));
    assert_eq!(
        queue.finalize(&second, outcome()).await.unwrap(),
        CasResult::LeaseLost
    );
    let reclaimed = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (reclaimed.id, reclaimed.attempts, reclaimed.generation_fence),
        (2, 3, 3)
    );
    assert_eq!(
        queue.finalize(&second, outcome()).await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        queue.finalize(&reclaimed, outcome()).await.unwrap(),
        CasResult::Applied
    );
    let next_replay = queue.claim().await.unwrap().unwrap();
    // Replay of id1 is older, and its generation counter is unchanged.
    assert_eq!(
        (
            next_replay.id,
            next_replay.materialization_attempts,
            next_replay.materialization_fence,
            next_replay.generation_fence
        ),
        (1, 3, 3, 1)
    );
    assert_eq!(
        queue.replay_stale(&replay, "late").await.unwrap(),
        CasResult::LeaseLost
    );
    assert_eq!(
        queue
            .replay_stale(&next_replay, "fixture_stale")
            .await
            .unwrap(),
        CasResult::Applied
    );
    let new_replay = queue.claim().await.unwrap().unwrap();
    assert_eq!(
        (
            new_replay.id,
            new_replay.is_materialization_replay,
            new_replay.attempts,
            new_replay.generation_fence
        ),
        (2, true, 3, 3)
    );
    assert_eq!(new_replay.assessment_json, Some(data.clone()));
    assert_eq!(
        queue
            .replay_stale(&new_replay, "fixture_stale")
            .await
            .unwrap(),
        CasResult::Applied
    );
    assert!(queue.claim().await.unwrap().is_none());
    assert_eq!(state(&conn, 4).await.0, "pending");
    assert_eq!(
        state(&conn, 2).await,
        (
            "succeeded".into(),
            3,
            3,
            Some(data.to_string()),
            "stale".into(),
            1,
            1,
            Some("fixture_stale".into())
        )
    );
    let mut foreign = new_replay.clone();
    foreign.chat_id = chat - 1;
    assert!(queue.replay_stale(&foreign, "refused").await.is_err());
    let mut disabled = cfg.clone();
    disabled.new_user_audit_enabled = false;
    assert!(
        NativeAuditQueue::from_database(db.clone(), &disabled, 4)
            .await
            .is_err()
    );
    assert!(
        NativeAuditQueue::from_database(db.clone(), &cfg, 5)
            .await
            .is_err()
    );
    conn.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,materialization_next_attempt_at) VALUES(?1,10,'s','p','{}','invalid',?2,?2,?2)",(chat,canonical_pg_timestamp(now).unwrap())).await.unwrap();
    assert!(
        queue.claim().await.is_err(),
        "malformed pending deadline must not be hidden"
    );
}

#[tokio::test]
async fn native_audit_queue_competing_handles_and_exhaustion() {
    let (_temp, db) = db_fixture().await;
    let conn = db.connect().unwrap();
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let now = Utc::now();
    conn.execute(
        &seed_sql(chat, now, 1, 1, false, now - TimeDelta::seconds(1)),
        (),
    )
    .await
    .unwrap();
    let a = NativeAuditQueue::from_database(db.clone(), &cfg, 1)
        .await
        .unwrap();
    let b = NativeAuditQueue::from_database(db.clone(), &cfg, 1)
        .await
        .unwrap();
    // Independently bound database handles use the real write transaction.
    let (a_claim, b_claim) = tokio::join!(a.claim(), b.claim());
    let a_claim = a_claim.unwrap();
    let b_claim = b_claim.unwrap();
    assert_eq!(
        usize::from(a_claim.is_some()) + usize::from(b_claim.is_some()),
        1
    );
    let winner = a_claim.or(b_claim).unwrap();
    assert_eq!((winner.attempts, winner.generation_fence), (1, 1));
    assert_eq!(state(&conn, 1).await.1, 1);
    assert_eq!(
        a.generation_failed(&winner, "fixture_terminal")
            .await
            .unwrap(),
        CasResult::Applied
    );
    conn.execute(
        &seed_sql(chat, now, 2, 2, false, now - TimeDelta::seconds(1)),
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE new_user_audit_jobs SET generation_fence=9223372036854775807 WHERE id=2",
        (),
    )
    .await
    .unwrap();
    assert!(a.claim().await.is_err());
    let exhausted = state(&conn, 2).await;
    assert_eq!(
        (exhausted.0, exhausted.1, exhausted.2),
        ("pending".into(), 0, i64::MAX)
    );
    conn.execute(
        "UPDATE new_user_audit_jobs SET status='failed' WHERE id=2",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        &seed_sql(chat, now, 3, 3, true, now - TimeDelta::seconds(1)),
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE new_user_audit_jobs SET materialization_attempts=5 WHERE id=3",
        (),
    )
    .await
    .unwrap();
    let replay = a.claim().await.unwrap().unwrap();
    assert_eq!(replay.materialization_attempts, 6);
    assert_eq!(
        a.replay_retry(&replay, "fixture_db").await.unwrap(),
        CasResult::Applied
    );
    let final_state = state(&conn, 3).await;
    assert_eq!(
        (
            final_state.0,
            final_state.1,
            final_state.2,
            final_state.4,
            final_state.7
        ),
        (
            "succeeded".into(),
            1,
            1,
            "stale".into(),
            Some("retry_exhausted".into())
        )
    );
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_audit_queue_actual_pg_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&dsn).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "160014"
    );
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM new_user_audit_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let (_temp, db) = db_fixture().await;
    let conn = db.connect().unwrap();
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let now = Utc::now();
    let due = now - TimeDelta::minutes(1);
    for (id, user, replay) in [(1, 1, true), (2, 2, false), (3, 3, false)] {
        let sql = seed_sql(chat, now, id, user, replay, due);
        conn.execute(&sql, ()).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&pool)
            .await
            .unwrap();
    }
    let queue = NativeAuditQueue::from_database(db, &cfg, 3).await.unwrap();
    let first_pg = claim_next_new_user_audit_job(&pool).await.unwrap().unwrap();
    let first = queue.claim().await.unwrap().unwrap();
    assert_job(&first, &first_pg);
    assert_eq!(first.id, 2);
    // The failed first claim returns to pending; job3 must run before replay.
    assert_eq!(
        mark_new_user_audit_retry(&pool, &first_pg, "fixture_timeout", Some(120))
            .await
            .unwrap(),
        queue
            .generation_retry(&first, "fixture_timeout", Some(120))
            .await
            .unwrap()
    );
    let second_pg = claim_next_new_user_audit_job(&pool).await.unwrap().unwrap();
    let second = queue.claim().await.unwrap().unwrap();
    assert_job(&second, &second_pg);
    assert_eq!(second.id, 3);
    let data = json!({"assessment":3});
    let outcome = || NewUserAuditOutcome {
        assessment_json: &data,
        provider: "fixture",
        model: "model",
    };
    assert_eq!(
        finalize_new_user_audit_job(&pool, &second_pg, outcome())
            .await
            .unwrap(),
        queue.finalize(&second, outcome()).await.unwrap()
    );
    let replay_pg = claim_next_new_user_audit_job(&pool).await.unwrap().unwrap();
    let replay = queue.claim().await.unwrap().unwrap();
    assert_job(&replay, &replay_pg);
    assert_eq!(replay.id, 1);
    assert_eq!(
        mark_new_user_audit_materialization_retry(&pool, &replay_pg, "fixture_db")
            .await
            .unwrap(),
        queue.replay_retry(&replay, "fixture_db").await.unwrap()
    );
    let second_replay_pg = claim_next_new_user_audit_job(&pool).await.unwrap().unwrap();
    let second_replay = queue.claim().await.unwrap().unwrap();
    assert_job(&second_replay, &second_replay_pg);
    assert_eq!(second_replay.id, 3);
    assert_eq!(
        mark_new_user_audit_materialization_stale(&pool, &second_replay_pg, "fixture_stale")
            .await
            .unwrap(),
        queue
            .replay_stale(&second_replay, "fixture_stale")
            .await
            .unwrap()
    );
    assert_eq!(
        queue.replay_stale(&second_replay, "late").await.unwrap(),
        CasResult::LeaseLost
    );
    assert!(queue.claim().await.unwrap().is_none());
    assert!(
        claim_next_new_user_audit_job(&pool)
            .await
            .unwrap()
            .is_none()
    );
    // Compare the actual durable state, not just the claim representation.
    for id in [1, 2, 3] {
        let pg:(String,i32,i64,Option<serde_json::Value>,String,i32,i64,Option<String>)=sqlx::query_as("SELECT status,attempts,generation_fence,assessment_json,materialization_status,materialization_attempts,materialization_fence,materialization_error_kind FROM new_user_audit_jobs WHERE id=$1").bind(id).fetch_one(&pool).await.unwrap();
        let n = state(&conn, id).await;
        assert_eq!(
            (
                n.0,
                n.1,
                n.2,
                n.3.map(|x| serde_json::from_str::<serde_json::Value>(&x).unwrap()),
                n.4,
                n.5,
                n.6,
                n.7
            ),
            (
                pg.0,
                i64::from(pg.1),
                pg.2,
                pg.3,
                pg.4,
                i64::from(pg.5),
                pg.6,
                pg.7
            )
        );
    }
}

struct HistoryFixture {
    id: i64,
    chat: i64,
    user: i64,
    status: &'static str,
    material: &'static str,
    updated: DateTime<Utc>,
    input: Value,
    assessment: Option<Value>,
}

fn history_fixtures(chat: i64) -> Vec<HistoryFixture> {
    let epoch = DateTime::parse_from_rfc3339("2027-01-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    // Distinct snapshots intentionally include SQL NULL, JSON-null root,
    // missing assessment key, explicit null, and an actual assessment.
    [
        (1, chat, 1, "succeeded", "succeeded", 0, json!({"audit_trigger_fingerprint":"old","latest_link_message_id":1,"text":{"first_message_preview":"alpha"}}), Some(json!({"first_message_assessment":{"confidence":1}}))),
        (2, chat, 1, "succeeded", "succeeded", 1, json!({"text":{"first_message_preview":"beta"}}), Some(json!({}))),
        (3, chat, 1, "succeeded", "succeeded", 2, json!({"text":{"first_message_preview":null}}), Some(json!({"first_message_assessment":null}))),
        (4, chat, 1, "pending", "pending", 3, json!({"audit_trigger_fingerprint":"tie-a","latest_link_message_id":42}), None),
        (5, chat, 1, "succeeded", "pending", 3, json!({"audit_trigger_fingerprint":"tie-b","latest_link_message_id":""}), Some(Value::Null)),
        (6, chat, 1, "succeeded", "pending", 4, json!({"audit_trigger_fingerprint":null,"latest_link_message_id":999}), None),
        (7, chat, 2, "succeeded", "succeeded", 1, json!({}), Some(json!({}))),
        (8, chat, 2, "succeeded", "succeeded", 2, json!({"text":{"first_message_preview":null}}), None),
        (9, chat, 2, "succeeded", "succeeded", 3, json!({"text":{"first_message_preview":null}}), Some(Value::Null)),
        (10, chat, 3, "succeeded", "pending", 1, json!({"text":{"first_message_preview":"alpha"}}), Some(json!({"first_message_assessment":{}}))),
        (11, chat, 3, "succeeded", "succeeded", 2, json!({"text":{"first_message_preview":"alpha"}}), Some(json!({"first_message_assessment":null}))),
        (12, chat - 1, 1, "succeeded", "succeeded", 5, json!({"audit_trigger_fingerprint":"foreign","latest_link_message_id":999,"text":{"first_message_preview":"foreign"}}), Some(json!({"first_message_assessment":{}}))),
        (13, chat, 4, "failed", "pending", 1, json!({"audit_trigger_fingerprint":"latest-id","latest_link_message_id":" +17 "}), None),
        (14, chat, 5, "pending", "pending", 1, json!({"audit_trigger_fingerprint":"numeric","latest_link_message_id":123}), None),
        (15, chat, 6, "succeeded", "succeeded", 1, json!({"audit_trigger_fingerprint":"null","latest_link_message_id":null,"text":{"first_message_preview":""}}), Some(json!({"first_message_assessment":{}}))),
    ].into_iter().map(|(id,chat,user,status,material,micros,input,assessment)| HistoryFixture {
        id,chat,user,status,material,updated:epoch+TimeDelta::microseconds(micros),input,assessment,
    }).collect()
}

async fn insert_history_native(conn: &Connection, fixture: &HistoryFixture) {
    let at = canonical_pg_timestamp(fixture.updated).unwrap();
    let hash = format!("fixture-{}", fixture.id);
    let input = fixture.input.to_string();
    let assessment = fixture.assessment.as_ref().map(Value::to_string);
    conn.execute(
        "INSERT INTO new_user_audit_jobs(id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,materialization_status,assessment_json,next_attempt_at,materialization_next_attempt_at,created_at,updated_at) VALUES(?1,?2,?3,?4,'fixture',?5,?6,?7,?8,?9,?9,?9,?9)",
        (fixture.id, fixture.chat, fixture.user,hash.as_str(), input.as_str(),fixture.status,fixture.material,assessment.as_deref(), at.as_str())
    ).await.unwrap();
}

async fn insert_history_pg(pool: &PgPool, fixture: &HistoryFixture) {
    sqlx::query("INSERT INTO new_user_audit_jobs(id,chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,materialization_status,assessment_json,next_attempt_at,materialization_next_attempt_at,created_at,updated_at) VALUES($1,$2,$3,$4,'fixture',$5,$6,$7,$8,$9,$9,$9,$9)")
        .bind(fixture.id)
        .bind(fixture.chat)
        .bind(fixture.user)
        .bind(format!("fixture-{}",fixture.id))
        .bind(&fixture.input)
        .bind(fixture.status)
        .bind(fixture.material)
        .bind(&fixture.assessment)
        .bind(fixture.updated)
        .execute(pool).await.unwrap();
}

#[tokio::test]
async fn native_audit_history_preserves_scope_order_and_json_null() {
    let (_temp, db) = db_fixture().await;
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    let conn = db.connect().unwrap();
    // Insert out of order so ordering cannot be inferred from insertion.
    for fixture in history_fixtures(chat).iter().rev() {
        insert_history_native(&conn, fixture).await;
    }
    let queue = NativeAuditQueue::from_database(db.clone(), &cfg, 15)
        .await
        .unwrap();
    let expected = (String::from("tie-b"), NewUserAuditStatus::Succeeded, true);
    for (preview, covered) in [
        (Some("alpha"), true),
        (Some("beta"), false),
        (None, true),
        (Some("foreign"), false),
    ] {
        assert_eq!(
            queue.history(chat, 1, preview).await.unwrap(),
            NativeAuditHistory {
                previous_trigger: Some(expected.clone()),
                previous_link_message_id: None,
                first_message_materialized: covered,
            }
        );
    }
    assert_eq!(
        queue.history(chat, 2, None).await.unwrap(),
        NativeAuditHistory::default()
    );
    assert_eq!(
        queue.history(chat, 3, Some("alpha")).await.unwrap(),
        NativeAuditHistory::default()
    );
    let last = queue.history(chat, 4, None).await.unwrap();
    assert_eq!(last.previous_link_message_id, Some(17));
    assert_eq!(
        last.previous_trigger,
        Some(("latest-id".into(), NewUserAuditStatus::Failed, false))
    );
    assert_eq!(
        queue
            .history(chat, 5, None)
            .await
            .unwrap()
            .previous_link_message_id,
        Some(123)
    );
    assert!(
        queue
            .history(chat, 6, Some(""))
            .await
            .unwrap()
            .first_message_materialized
    );
    assert!(
        !queue
            .history(chat, 6, None)
            .await
            .unwrap()
            .first_message_materialized
    );
    assert_eq!(
        queue.history(chat, 999, None).await.unwrap(),
        NativeAuditHistory::default()
    );
    assert!(queue.history(chat - 1, 1, None).await.is_err());
    assert!(queue.history(chat, 0, None).await.is_err());

    // Invalid persisted fields must not turn into zero/absent evidence.
    conn.execute(
        "UPDATE new_user_audit_jobs SET input_json=?1 WHERE id=13",
        (r#"{"audit_trigger_fingerprint":"latest-id","latest_link_message_id":"99999999999"}"#,),
    )
    .await
    .unwrap();
    assert!(queue.history(chat, 4, None).await.is_err());
    conn.execute(
        "UPDATE new_user_audit_jobs SET updated_at='invalid' WHERE id=4",
        (),
    )
    .await
    .unwrap();
    assert!(queue.history(chat, 1, None).await.is_err());
    conn.execute(
        "UPDATE new_user_audit_jobs SET input_json=?1 WHERE id=14",
        (r#"{"audit_trigger_fingerprint":true}"#,),
    )
    .await
    .unwrap();
    assert!(queue.history(chat, 5, None).await.is_err());
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_audit_history_actual_pg_differential() {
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
    let (_temp, db) = db_fixture().await;
    let conn = db.connect().unwrap();
    let cfg = config();
    let chat = cfg.discussion_chat_id;
    for fixture in history_fixtures(chat).iter().rev() {
        insert_history_native(&conn, fixture).await;
        insert_history_pg(&pool, fixture).await;
    }
    let queue = NativeAuditQueue::from_database(db, &cfg, 15).await.unwrap();
    for user in [1, 2, 3, 4, 5, 6, 999] {
        for preview in [None, Some(""), Some("alpha"), Some("beta"), Some("foreign")] {
            assert_eq!(
                queue.history(chat, user, preview).await.unwrap(),
                NativeAuditHistory {
                    previous_trigger: latest_audit_trigger_fingerprint(&pool, chat, user)
                        .await
                        .unwrap(),
                    previous_link_message_id: latest_audit_link_message_id(&pool, chat, user)
                        .await
                        .unwrap(),
                    first_message_materialized: has_materialized_audit_for_first_message(
                        &pool, chat, user, preview
                    )
                    .await
                    .unwrap(),
                },
                "user {user} preview {preview:?}"
            );
        }
    }
}
