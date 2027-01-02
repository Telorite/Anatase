use super::*;
use chrono::TimeDelta;

async fn fixture() -> (tempfile::TempDir, turso::Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = turso::Builder::new_local(dir.path().join("health.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    db.connect().unwrap().execute_batch(SCHEMA).await.unwrap();
    (dir, db)
}

fn config() -> Arc<Config> {
    let mut config = crate::config::test_config();
    config.discussion_chat_id = -1001;
    config.community.instance.id = "health-fixture".into();
    Arc::new(config)
}

fn seed_sql(now: DateTime<Utc>) -> String {
    use std::fmt::Write as _;
    let now = canonical_pg_timestamp(now).unwrap();
    let at = chrono::DateTime::parse_from_rfc3339(&now.replace(' ', "T"))
        .unwrap()
        .with_timezone(&Utc);
    let recent = canonical_pg_timestamp(at - TimeDelta::minutes(1)).unwrap();
    let future = canonical_pg_timestamp(at + TimeDelta::hours(2)).unwrap();
    let old = canonical_pg_timestamp(at - TimeDelta::hours(2)).unwrap();
    let mut sql = String::new();
    for (chat, id, status, time) in [
        (-1001, 1, "completed", &recent),
        (-1001, 2, "failed", &recent),
        (-1001, 3, "delivery_pending", &recent),
        (-1001, 4, "failed", &old),
        (-1002, 5, "failed", &recent),
        (-1001, 6, "processing", &recent),
    ] {
        writeln!(sql,"INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES({chat},{id},1,'fixture','{status}','{time}');").unwrap();
    }
    for (chat, id, status, time) in [
        (-1001, 1, "pending", &recent),
        (-1002, 2, "retry_wait", &recent),
        (-1001, 3, "pending", &future),
        (-1001, 4, "failed", &future),
        (-1001, 5, "delivery_unknown", &future),
        (-1001, 6, "processing", &old),
    ] {
        writeln!(sql,"INSERT INTO voice_transcription_jobs(chat_id,message_id,file_id,media_kind,status,next_attempt_at,created_at,updated_at) VALUES({chat},{id},'file','voice','{status}','{time}','{recent}','{recent}');").unwrap();
    }
    for (instance, id, status, time) in [
        ("health-fixture", 1, "pending", &recent),
        ("health-fixture", 2, "retry_wait", &recent),
        ("health-fixture", 3, "pending", &future),
        ("other", 4, "pending", &recent),
        ("health-fixture", 5, "processing", &old),
    ] {
        writeln!(sql,"INSERT INTO moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json,status,next_attempt_at,created_at,action_next_attempt_at) VALUES('{instance}',-1001,{id},1,'snapshot','source',1,'q','n','p','model','{{}}','{status}','{time}','{recent}','{recent}');").unwrap();
    }
    for (chat, id, status, time) in [
        (-1001, 1, "pending", &recent),
        (-1001, 2, "retry_wait", &recent),
        (-1001, 3, "pending", &future),
        (-1002, 4, "pending", &recent),
        (-1001, 5, "processing", &old),
    ] {
        writeln!(sql,"INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,next_attempt_at,created_at,updated_at,materialization_next_attempt_at) VALUES({chat},{id},'s','p','{{}}','{status}','{time}','{recent}','{recent}','{recent}');").unwrap();
    }
    for (chat, id, status, time) in [
        (-1001, 1, "pending", &recent),
        (-1002, 2, "pending", &recent),
        (-1001, 3, "pending", &future),
        (-1001, 4, "leased", &old),
    ] {
        writeln!(sql,"INSERT INTO telegram_messages(chat_id,message_id,is_automatic_forward,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES({chat},{id},FALSE,'{{}}',FALSE,FALSE,FALSE,FALSE,FALSE,FALSE,FALSE,FALSE,FALSE,'{recent}','{recent}',0);").unwrap();
        writeln!(sql,"INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id,status,retry_at,created_at,updated_at) VALUES({chat},{id},'f','u','{status}','{time}','{recent}','{recent}');").unwrap();
    }
    for (instance, chat, user, status, time) in [
        ("health-fixture", -1001, 1, "pending", &recent),
        ("health-fixture", -1002, 2, "pending", &recent),
        ("health-fixture", -1001, 3, "pending", &future),
        ("other", -1001, 4, "pending", &recent),
        ("health-fixture", -1001, 5, "leased", &old),
    ] {
        writeln!(sql,"INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision,status,retry_at,created_at,updated_at) VALUES('{instance}',{chat},{user},'r','{status}','{time}','{recent}','{recent}');").unwrap();
    }
    // A future item counts as queued but never due. An expired processing
    // item degrades the queue without affecting ready/queued counts.
    writeln!(sql,"INSERT INTO post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,created_at,updated_at,next_attempt_at) VALUES(-1001,1,-1010,1,'fixture','pending','{recent}','{recent}','{future}');").unwrap();
    writeln!(sql,"INSERT INTO post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at) VALUES(-1001,2,-1010,2,'fixture','processing','{old}','{old}','{old}','{old}','{recent}');").unwrap();
    sql
}

fn assert_expected(snapshot: &HealthSnapshot) {
    let expected = [
        (
            "queues",
            HealthStatus::Degraded,
            "first-comments=1 queued oldest_due=0s expired=1; embeddings=0 queued oldest_due=0s expired=0; post-history=0 queued oldest_due=0s expired=0; reviews=0 queued oldest_due=0s expired=0",
        ),
        (
            "ask",
            HealthStatus::Degraded,
            "1h completed=1 failed=1 delivery_pending=1",
        ),
        (
            "voice",
            HealthStatus::Degraded,
            "ready=2 failed_total=1 delivery_unknown=1",
        ),
        (
            "moderation",
            HealthStatus::Healthy,
            "decision_ready=2 new_user_ready=2",
        ),
        ("qr", HealthStatus::Healthy, "qr_ready=1 url_shadow_ready=2"),
    ];
    for (id, status, detail) in expected {
        assert_eq!(snapshot.checks[id].status, status, "{id}");
        assert_eq!(snapshot.checks[id].detail, detail, "{id}");
    }
}

async fn wait_refresh(registry: &HealthRegistry) -> HealthSnapshot {
    let mut changes = registry.subscribe();
    tokio::time::timeout(Duration::from_secs(8), async {
        while registry.is_busy() {
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    registry.snapshot()
}

#[test]
fn shared_health_thresholds_are_inclusive_only_where_documented() {
    assert_eq!(ask_summary((0, 0, 20)).0, HealthStatus::Healthy);
    assert_eq!(ask_summary((0, 1, 0)).0, HealthStatus::Degraded);
    assert_eq!(voice_summary((20, 200, 0)).0, HealthStatus::Healthy);
    assert_eq!(voice_summary((21, 0, 0)).0, HealthStatus::Degraded);
    assert_eq!(voice_summary((0, 0, 1)).0, HealthStatus::Degraded);
    assert_eq!(moderation_summary((20, 20)).0, HealthStatus::Healthy);
    assert_eq!(moderation_summary((21, 0)).0, HealthStatus::Degraded);
    assert_eq!(moderation_summary((0, 21)).0, HealthStatus::Degraded);
    assert_eq!(qr_summary((50, 50)).0, HealthStatus::Healthy);
    assert_eq!(qr_summary((51, 0)).0, HealthStatus::Degraded);
    assert_eq!(qr_summary((0, 51)).0, HealthStatus::Degraded);
    let queue = |age, expired| JobQueueMetrics {
        queue: "fixture",
        statuses: Vec::new(),
        oldest_ready_age_seconds: age,
        oldest_processing_age_seconds: Some(999.0),
        expired_lease_count: expired,
        lease_reclaim_count: 7,
        errors: Vec::new(),
        embedding_batch_cardinality_failures: None,
    };
    assert_eq!(queue_summary(vec![queue(None, 0)]).0, HealthStatus::Healthy);
    assert_eq!(
        queue_summary(vec![queue(Some(600.0), 0)]).0,
        HealthStatus::Healthy
    );
    assert_eq!(
        queue_summary(vec![queue(Some(600.000001), 0)]).0,
        HealthStatus::Degraded
    );
    assert_eq!(
        queue_summary(vec![queue(None, 1)]).0,
        HealthStatus::Degraded
    );
}

#[tokio::test]
async fn native_runtime_health_exact_boundaries_and_partial_failure() {
    let (_dir, db) = fixture().await;
    let conn = db.connect().unwrap();
    let now = chrono::DateTime::parse_from_rfc3339("2027-01-01T10:00:00.123456Z")
        .unwrap()
        .with_timezone(&Utc);
    conn.execute_batch(seed_sql(now)).await.unwrap();
    let hour = canonical_pg_timestamp(now - TimeDelta::hours(1)).unwrap();
    let hour_after =
        canonical_pg_timestamp(now - TimeDelta::hours(1) + TimeDelta::microseconds(1)).unwrap();
    let at = canonical_pg_timestamp(now).unwrap();
    let after = canonical_pg_timestamp(now + TimeDelta::microseconds(1)).unwrap();
    for (i, time) in [(7, &hour), (8, &hour_after)] {
        conn.execute("INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(-1001,?1,1,'fixture','completed',?2)", (i,time.as_str())).await.unwrap();
    }
    for (i, time) in [(7, &at), (8, &after)] {
        conn.execute("INSERT INTO voice_transcription_jobs(chat_id,message_id,file_id,media_kind,status,next_attempt_at,created_at,updated_at) VALUES(-1001,?1,'file','voice','pending',?2,?2,?2)", (i,time.as_str())).await.unwrap();
    }
    let before = counts::<1>(&conn, "SELECT count(*) FROM voice_transcription_jobs", ())
        .await
        .unwrap();
    let samples = collect(&db, &config(), now).await.unwrap();
    assert!(samples.contains(&(
        "ask",
        HealthStatus::Degraded,
        "1h completed=2 failed=1 delivery_pending=1".into()
    )));
    assert!(samples.contains(&(
        "voice",
        HealthStatus::Degraded,
        "ready=3 failed_total=1 delivery_unknown=1".into()
    )));
    assert_eq!(
        counts::<1>(&conn, "SELECT count(*) FROM voice_transcription_jobs", ())
            .await
            .unwrap(),
        before
    );
    conn.execute("DROP TABLE moderation_decision_jobs", ())
        .await
        .unwrap();
    let samples = collect(&db, &config(), now).await.unwrap();
    assert!(samples.contains(&(
        "moderation",
        HealthStatus::Unavailable,
        "moderation metrics unavailable".into()
    )));
    assert!(samples.contains(&(
        "voice",
        HealthStatus::Degraded,
        "ready=3 failed_total=1 delivery_unknown=1".into()
    )));
    assert_eq!(samples.len(), IDS.len());
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_runtime_health_actual_pg_differential() {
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
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let (_dir, db) = fixture().await;
    let conn = db.connect().unwrap();
    let sql = seed_sql(Utc::now());
    conn.execute_batch(&sql).await.unwrap();
    // Only fixed synthetic values and canonical UTC timestamps are interpolated.
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&pool)
        .await
        .unwrap();
    let config = config();
    let pg = Arc::new(HealthRegistry::new());
    let native = Arc::new(HealthRegistry::new());
    pg.refresh(pool, Arc::clone(&config));
    native.refresh_native(db.clone(), Arc::clone(&config));
    let (pg, first) = tokio::join!(wait_refresh(&pg), wait_refresh(&native));
    assert_expected(&pg);
    assert_expected(&first);
    assert_eq!(first.checks["turso"].status, HealthStatus::Healthy);
    assert!(!first.checks.contains_key("postgres"));
    for id in ["queues", "ask", "voice", "moderation", "qr"] {
        assert_eq!(pg.checks[id].status, first.checks[id].status);
        assert_eq!(pg.checks[id].detail, first.checks[id].detail);
    }
    // Coalescing must also be shared with the existing collector.
    native.refresh_native(db, config);
    let later = wait_refresh(&native).await;
    assert_eq!(later.revision, first.revision);
}

#[test]
fn dropping_native_refresh_reservation_finishes_busy_and_marks_cancelled() {
    let registry = Arc::new(HealthRegistry::new());
    let refresh = NativeRefresh::reserve(&registry).unwrap();
    assert!(registry.is_busy());
    assert!(NativeRefresh::reserve(&registry).is_none());
    drop(refresh);
    let snapshot = registry.snapshot();
    assert!(!snapshot.busy);
    for &id in IDS {
        assert_eq!(snapshot.checks[id].status, HealthStatus::Unavailable);
        assert_eq!(
            snapshot.checks[id].detail,
            "native health refresh cancelled"
        );
    }
}

fn expire_refresh_cooldown(registry: &HealthRegistry) {
    *registry
        .last_refresh
        .lock()
        .unwrap_or_else(|err| err.into_inner()) =
        Instant::now().checked_sub(Duration::from_secs(11));
}

#[tokio::test]
async fn retained_native_health_reader_refreshes_same_database_and_respects_cooldown() {
    let (_dir, db) = fixture().await;
    let registry = Arc::new(HealthRegistry::new());
    let reader = NativeHealthReader::new(db.clone(), config(), registry.clone());
    db.connect()
        .unwrap()
        .execute_batch(&seed_sql(Utc::now()))
        .await
        .unwrap();
    reader.refresh_once().await;
    let first = registry.snapshot();
    assert_expected(&first);
    assert_eq!(first.checks["turso"].status, HealthStatus::Healthy);
    assert!(!first.checks.contains_key("postgres"));
    db.connect()
        .unwrap()
        .execute(
            "DELETE FROM ask_runs WHERE chat_id=-1001 AND command_message_id=2",
            (),
        )
        .await
        .unwrap();
    reader.clone().refresh();
    let coalesced = registry.snapshot();
    assert_eq!(coalesced.revision, first.revision);
    assert_eq!(
        coalesced.checks["ask"].detail,
        "1h completed=1 failed=1 delivery_pending=1"
    );
    expire_refresh_cooldown(&registry);
    reader.refresh();
    let second = wait_refresh(&registry).await;
    assert!(second.revision > first.revision);
    assert_eq!(second.checks["ask"].status, HealthStatus::Healthy);
    assert_eq!(
        second.checks["ask"].detail,
        "1h completed=1 failed=0 delivery_pending=1"
    );
    assert!(!second.checks.contains_key("postgres"));
}

#[tokio::test]
async fn retained_native_health_reader_coalesces_busy_and_recovers_after_cancellation() {
    let (_dir, db) = fixture().await;
    let registry = Arc::new(HealthRegistry::new());
    let reader = NativeHealthReader::new(db, config(), registry.clone());
    let hold = NativeRefresh::reserve(&registry).unwrap();
    let busy = registry.snapshot();
    reader.clone().refresh_once().await;
    assert_eq!(registry.snapshot().revision, busy.revision);
    drop(hold);
    let cancelled = registry.snapshot();
    assert!(!cancelled.busy);
    for &id in IDS {
        assert_eq!(cancelled.checks[id].status, HealthStatus::Unavailable);
    }
    reader.refresh_once().await;
    assert_eq!(registry.snapshot().revision, cancelled.revision);
    expire_refresh_cooldown(&registry);
    reader.refresh_once().await;
    let recovered = registry.snapshot();
    assert_eq!(recovered.checks["turso"].status, HealthStatus::Healthy);
    assert!(!recovered.checks.contains_key("postgres"));
}
