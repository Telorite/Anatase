use super::*;
use crate::{
    community::ChatRegistry,
    db::telegram::{
        NATIVE_CHAT_USERS_DDL, NATIVE_MEMBER_SNAPSHOTS_DDL, NATIVE_MESSAGES_DDL,
        NATIVE_USER_PROFILES_DDL,
    },
};
use serde_json::json;
use std::sync::Mutex as SyncMutex;

const CHAT: i64 = -1004242;
const USER: i64 = 7001;
type PgRetryRow = (String, i32, i64, Option<String>, Option<DateTime<Utc>>);

fn config(instance: &str, chat: i64, limit: i32) -> Config {
    let mut c = crate::config::test_config();
    let main = c.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    c.community.instance.id = instance.into();
    c.chat_registry = ChatRegistry::new(&c.community).unwrap();
    c.community.moderation.enabled = true;
    c.community.moderation.decision.enabled = true;
    c.community.moderation.decision.external_processing_allowed = true;
    c.community.moderation.decision.max_calls_per_hour = limit;
    c.community.moderation.decision.max_pending_jobs = 100;
    c
}
fn assessment() -> DecisionAssessment {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/decision_response.json"
    ))
    .unwrap()
}
fn job(c: &Config, id: i32, text: &str) -> DecisionJob {
    DecisionJob {
        id: 0,
        instance_id: c.community.instance.id.clone(),
        chat_id: c.community.chats["main"].id,
        message_id: id,
        user_id: USER,
        snapshot_hash: format!("fixture-{id}"),
        source_hash: hash_bytes(text.as_bytes()),
        source_edited_at: None,
        label_event_id: 0,
        question_version: hash_bytes(QUESTIONS.as_bytes()),
        normalization_version: teloxide_antispam::preprocess::PREPROCESSING_VERSION.into(),
        policy_version: POLICY_VERSION.into(),
        model: c.community.moderation.decision.model.clone(),
        status: DecisionJobStatus::Pending,
        input_json: json!({"configuration_hash":configuration_hash(c),"score_captcha":true}),
        avatar_file_id: None,
        avatar_unique_id: None,
        attempts: 0,
        fence: 0,
    }
}
fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T00:01:00Z")
        .unwrap()
        .with_timezone(&Utc)
}
async fn create_native(path: &Path, source: bool) -> turso::Database {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    let ddl = NATIVE_DECISION_SCHEMA
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for statement in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        c.execute(statement, ()).await.unwrap();
    }
    if source {
        for ddl in [
            NATIVE_MESSAGES_DDL,
            NATIVE_CHAT_USERS_DDL,
            NATIVE_USER_PROFILES_DDL,
            NATIVE_MEMBER_SNAPSHOTS_DDL,
            source::NATIVE_SPAM_LABEL_EVENTS_DDL,
        ] {
            c.execute(ddl, ()).await.unwrap();
        }
    }
    db
}
async fn archive_user(c: &Connection, chat: i64, user: i64, seen: &str) {
    c.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,?3,1,0,0,0,0,0,0,0,?3,?3,0,0,0,'{}','[]')",turso::params![chat,user,seen]).await.unwrap();
}
async fn archive_message(
    c: &Connection,
    chat: i64,
    user: i64,
    message: i32,
    text: Option<&str>,
    raw: &str,
    at: &str,
) {
    c.execute("INSERT INTO telegram_messages(chat_id,user_id,message_id,text,raw_json,is_automatic_forward,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(?1,?2,?3,?4,?5,0,0,0,0,0,0,0,0,0,0,?6,?6,0)",turso::params![chat,user,i64::from(message),text,raw,at]).await.unwrap();
}
async fn count_budget(c: &Connection, instance: &str) -> i64 {
    let mut r = c
        .query(
            "SELECT coalesce(sum(calls),0) FROM moderation_decision_budget WHERE instance_id=?",
            (instance,),
        )
        .await
        .unwrap();
    r.next().await.unwrap().unwrap().get(0).unwrap()
}

#[tokio::test]
#[ignore = "actual read-only imported 3-table fixture path supplied explicitly"]
async fn imported_decision_storage_scope_budget_and_dual_fence() {
    // The verified artifact remains untouched. WAL must be copied too.
    let original = std::env::var("ANATASE_TEST_DECISION_IMPORTED_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    std::fs::copy(&original, &path).unwrap();
    let original_wal = format!("{original}-wal");
    if Path::new(&original_wal).is_file() {
        std::fs::copy(&original_wal, dir.path().join("decision.db-wal")).unwrap();
    }
    let mut c = config("synthetic", CHAT, 120);
    c.community.moderation.decision.model = "synthetic-model".into();
    let repo = TursoDecisionRepository::open_with_clock(&path, &c, 10, None, now)
        .await
        .unwrap();
    let observation = repo.inspect_observation(CHAT, 101).await.unwrap().unwrap();
    assert!(observation.eligible && observation.local_candidate);
    assert_eq!(observation.features["n"].as_u64(), Some(9007199254740993));
    assert!(
        repo.inspect_observation(CHAT - 1, 101)
            .await
            .unwrap()
            .is_none()
    );
    let recorded = repo.inspect(5).await.unwrap().unwrap();
    assert_eq!(recorded.action_status, DecisionActionStatus::Processing);
    assert_eq!((recorded.action_attempts, recorded.action_fence), (3, 9));
    assert_eq!(recorded.metrics_json.unwrap()["captcha_authorized"], true);
    let imported = repo.inspect(3).await.unwrap().unwrap();
    assert_eq!((imported.job.attempts, imported.job.fence), (3, 4));
    let before = count_budget(&repo.connect().unwrap(), "synthetic").await;
    assert!(
        repo.claim()
            .await
            .unwrap_err()
            .to_string()
            .contains("source closure unavailable")
    );
    assert!(
        repo.complete(&imported.job, &assessment(), 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("source closure unavailable")
    );
    assert_eq!(
        count_budget(&repo.connect().unwrap(), "synthetic").await,
        before
    );
    assert_eq!(
        repo.inspect(3).await.unwrap().unwrap().job.status,
        DecisionJobStatus::Processing
    );
    let mut wrong = imported.job.clone();
    wrong.fence -= 1;
    assert!(!repo.fail(&wrong, Failure::Timeout).await.unwrap());
    assert!(repo.fail(&imported.job, Failure::Timeout).await.unwrap());
    let failed = repo.inspect(3).await.unwrap().unwrap();
    assert_eq!(failed.job.status, DecisionJobStatus::RetryWait);
    assert_eq!(failed.job.fence, 4);
    assert_eq!(failed.next_attempt_at, now() + Duration::seconds(60));
    assert_eq!(failed.action_status, DecisionActionStatus::NotRequested);
    assert!(!repo.fail(&imported.job, Failure::Timeout).await.unwrap());
    let new = job(&c, 999, "synthetic");
    assert!(matches!(
        repo.enqueue(&new).await.unwrap(),
        EnqueueResult::Queued
    ));
    assert_eq!(repo.inspect(11).await.unwrap().unwrap().job.message_id, 999);
    assert!(matches!(
        repo.enqueue(&new).await.unwrap(),
        EnqueueResult::Duplicate
    ));
    let mut foreign = new.clone();
    foreign.instance_id = "foreign".into();
    assert!(matches!(
        repo.enqueue(&foreign).await.unwrap(),
        EnqueueResult::ForeignInstance
    ));
    foreign.instance_id = c.community.instance.id.clone();
    foreign.chat_id = CHAT - 1;
    assert!(matches!(
        repo.enqueue(&foreign).await.unwrap(),
        EnqueueResult::Disabled
    ));
    let after = repo.inspect(5).await.unwrap().unwrap();
    assert_eq!((after.action_attempts, after.action_fence), (3, 9));
    assert_eq!(after.action_status, DecisionActionStatus::Processing);
    assert_eq!(
        count_budget(&repo.connect().unwrap(), "synthetic").await,
        before
    );
}

#[tokio::test]
async fn native_decision_actual_archive_age_budget_retry_and_ham_fence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let c = config("native-fixture", CHAT, 1);
    let instant = now();
    let old = canonical_timestamp(instant - Duration::days(8));
    let at = canonical_timestamp(instant - Duration::seconds(30));
    archive_user(&conn, CHAT, USER, &old).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        1,
        None,
        "{\"new_chat_members\":[]}",
        &old,
    )
    .await;
    archive_message(&conn, CHAT, USER, 2, Some("ordinary message"), "{}", &at).await;
    archive_message(&conn, CHAT, USER, 3, Some("second message"), "{}", &at).await;
    drop(conn);
    drop(db);
    let clock = Arc::new(SyncMutex::new(instant));
    let now_clock = Arc::clone(&clock);
    let repo = TursoDecisionRepository::open_with_clock(
        &path,
        &c,
        0,
        Some(DecisionSourceFloors {
            messages: 3,
            label_events: 0,
        }),
        move || *now_clock.lock().unwrap(),
    )
    .await
    .unwrap();
    assert!(matches!(
        repo.enqueue(&job(&c, 2, "ordinary message")).await.unwrap(),
        EnqueueResult::Queued
    ));
    assert!(matches!(
        repo.enqueue(&job(&c, 3, "second message")).await.unwrap(),
        EnqueueResult::Queued
    ));
    let lease = repo.claim().await.unwrap().unwrap();
    assert_eq!((lease.message_id, lease.attempts, lease.fence), (2, 1, 1));
    assert_eq!(
        repo.inspect(lease.id)
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at,
        Some(instant + Duration::seconds(EXTERNAL_REQUEST_LEASE.seconds()))
    );
    assert!(repo.complete(&lease, &assessment(), 1).await.unwrap());
    assert_eq!(
        repo.inspect(lease.id).await.unwrap().unwrap().action_status,
        DecisionActionStatus::Pending
    );
    assert!(
        repo.claim().await.unwrap().is_none(),
        "per-hour budget depleted"
    );
    let second = repo.inspect(2).await.unwrap().unwrap();
    assert_eq!(
        (second.job.status, second.job.attempts, second.job.fence),
        (DecisionJobStatus::RetryWait, 0, 0)
    );
    assert_eq!(second.error_kind.as_deref(), Some("budget"));
    let next = DateTime::parse_from_rfc3339("2026-01-01T01:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    assert_eq!(second.next_attempt_at, next);
    assert_eq!(
        count_budget(&repo.connect().unwrap(), &c.community.instance.id).await,
        1
    );

    *clock.lock().unwrap() = next;
    let second = repo.claim().await.unwrap().unwrap();
    assert_eq!(
        (second.message_id, second.attempts, second.fence),
        (3, 1, 1)
    );
    let conn = repo.connect().unwrap();
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'not_spam','owner_manual','fixture','[]',?3)",turso::params![CHAT,USER,canonical_timestamp(next)]).await.unwrap();
    assert!(
        !repo.complete(&second, &assessment(), 1).await.unwrap(),
        "manual normal label revokes persisted lease"
    );
    let second_record = repo.inspect(second.id).await.unwrap().unwrap();
    assert_eq!(second_record.job.status, DecisionJobStatus::Stale);
    assert_eq!(
        second_record.action_status,
        DecisionActionStatus::NotRequested
    );
    assert_eq!(count_budget(&conn, &c.community.instance.id).await, 2);
}

#[tokio::test]
async fn native_decision_repeat_provenance_and_current_author_veto() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let c = config("native-veto", CHAT, 100);
    let at = canonical_timestamp(now() - Duration::seconds(30));
    let old = canonical_timestamp(now() - Duration::days(8));
    let repeated = "+150$ к бюджету? Почему бы и нет! пишите @fixture_contact";
    archive_user(&conn, CHAT, USER, &old).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        10,
        Some("old ordinary contribution"),
        "{}",
        &old,
    )
    .await;
    for id in 11..=13 {
        archive_message(&conn, CHAT, USER, id, Some(repeated), "{}", &at).await;
    }
    let admin = USER + 1;
    let bot = USER + 2;
    let normal = USER + 3;
    for (user, id) in [(admin, 21), (bot, 22), (normal, 23)] {
        archive_user(&conn, CHAT, user, &old).await;
        archive_message(
            &conn,
            CHAT,
            user,
            id,
            Some("ordinary authored contribution"),
            "{}",
            &at,
        )
        .await;
    }
    conn.execute("INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at) VALUES(?1,?2,'administrator',1,1,'{}',?3)",turso::params![CHAT,admin,at.as_str()]).await.unwrap();
    conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,1,?2,?2,0,0)",turso::params![bot,at.as_str()]).await.unwrap();
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'not_spam','owner_manual','fixture','[]',?3)",turso::params![CHAT,normal,at.as_str()]).await.unwrap();
    drop(conn);
    drop(db);
    let repo = TursoDecisionRepository::open_with_clock(
        &path,
        &c,
        0,
        Some(DecisionSourceFloors {
            messages: 7,
            label_events: 1,
        }),
        now,
    )
    .await
    .unwrap();
    let mut repeated_job = job(&c, 13, repeated);
    repeated_job.input_json["_repeated_offer"] = json!({"version":crate::features::decision_audit::repeated_offer::VERSION,"prior_ids":[11,12]});
    assert!(matches!(
        repo.enqueue(&repeated_job).await.unwrap(),
        EnqueueResult::Queued
    ));
    let lease = repo.claim().await.unwrap().unwrap();
    assert_eq!(lease.message_id, 13);
    let conn = repo.connect().unwrap();
    conn.execute(
        "UPDATE telegram_messages SET text='different' WHERE chat_id=? AND message_id=11",
        (CHAT,),
    )
    .await
    .unwrap();
    assert!(
        !repo.complete(&lease, &assessment(), 1).await.unwrap(),
        "prior author's message was edited"
    );
    assert_eq!(
        repo.inspect(lease.id).await.unwrap().unwrap().job.status,
        DecisionJobStatus::Stale
    );
    for (user, id, label) in [(admin, 21, 0), (bot, 22, 0), (normal, 23, 1)] {
        let mut candidate = job(&c, id, "ordinary authored contribution");
        candidate.user_id = user;
        candidate.label_event_id = label;
        assert!(matches!(
            repo.enqueue(&candidate).await.unwrap(),
            EnqueueResult::Queued
        ));
        assert!(repo.claim().await.unwrap().is_none());
    }
    for id in 2..=4 {
        let stale = repo.inspect(id).await.unwrap().unwrap();
        assert_eq!(stale.job.status, DecisionJobStatus::Stale);
        assert_eq!(stale.job.attempts, 0);
        assert_eq!(stale.job.fence, 0);
    }
    // Vetoed snapshots neither acquire a lease nor consume provider budget.
    assert_eq!(count_budget(&conn, &c.community.instance.id).await, 1);
}

#[tokio::test]
async fn native_decision_example_and_topic_provenance_revoke() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let c = config("native-provenance", CHAT, 100);
    let at = canonical_timestamp(now() - Duration::seconds(30));
    let author = USER + 10;
    archive_user(&conn, CHAT, USER, &at).await;
    archive_user(&conn, CHAT, author, &at).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        30,
        Some("ordinary original text"),
        "{}",
        &at,
    )
    .await;
    let example = "synthetic labeled advertisement";
    archive_message(&conn, CHAT, author, 31, Some(example), "{}", &at).await;
    conn.execute("UPDATE telegram_messages SET spam_marked_at=?1,spam_source='manual_owner_confirmation' WHERE chat_id=?2 AND message_id=31",turso::params![at.as_str(),CHAT]).await.unwrap();
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'spam','owner_manual','fixture','[]',?3)",turso::params![CHAT,author,at.as_str()]).await.unwrap();
    let topic = "synthetic topic post";
    archive_message(&conn, CHAT, USER, 32, Some(topic), "{}", &at).await;
    conn.execute("UPDATE telegram_messages SET source_channel_id=-10088,is_automatic_forward=1 WHERE chat_id=? AND message_id=32",(CHAT,)).await.unwrap();
    let mut candidate = job(&c, 30, "ordinary original text");
    candidate.input_json["spam_examples"] = json!([example]);
    candidate.input_json["_spam_example_sources"] = json!([{"author_id":author,"label_event_id":1,"message_id":31,"source_hash":hash_bytes(example.as_bytes())}]);
    candidate.input_json["_post_context"] = json!({"message_id":32,"source_channel_id":-10088,"source_hash":hash_bytes(topic.as_bytes())});
    assert!(source::current(&conn, &candidate, now()).await.unwrap());
    conn.execute(
        "UPDATE telegram_messages SET text='edited topic' WHERE chat_id=? AND message_id=32",
        (CHAT,),
    )
    .await
    .unwrap();
    assert!(!source::current(&conn, &candidate, now()).await.unwrap());
    conn.execute(
        "UPDATE telegram_messages SET text=?1 WHERE chat_id=?2 AND message_id=32",
        turso::params![topic, CHAT],
    )
    .await
    .unwrap();
    assert!(source::current(&conn, &candidate, now()).await.unwrap());
    // Current owner-label provenance, not a historic spam marker, is authority.
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'not_spam','owner_review','fixture','[]',?3)",turso::params![CHAT,author,canonical_timestamp(now())]).await.unwrap();
    assert!(!source::current(&conn, &candidate, now()).await.unwrap());
}

#[tokio::test]
async fn native_profile_latest_author_observation_uses_exact_scoped_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile-decision.db");
    let mut cfg = config("profile-decision-fixture", CHAT, 100);
    cfg.community.moderation.decision.avatar_enabled = true;
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let recent = canonical_timestamp(now() - Duration::seconds(30));
    let earlier = canonical_timestamp(now() - Duration::seconds(40));
    let later = canonical_timestamp(now() - Duration::seconds(10));
    for (chat, user) in [(CHAT, USER), (CHAT, USER + 1), (CHAT - 1, USER)] {
        archive_user(&conn, chat, user, &earlier).await;
    }
    for (chat, user, id, text, stamp) in [
        (CHAT, USER, 90, "older high ID", earlier.as_str()),
        (CHAT, USER, 21, "first tie", recent.as_str()),
        (CHAT, USER, 22, "latest tie", recent.as_str()),
        (CHAT, USER, 23, "forwarded channel", later.as_str()),
        (CHAT, USER + 1, 24, "other author", later.as_str()),
        (CHAT - 1, USER, 25, "other chat", later.as_str()),
    ] {
        archive_message(&conn, chat, user, id, Some(text), "{}", stamp).await;
    }
    conn.execute(
        "UPDATE telegram_messages SET source_channel_id=?1 WHERE chat_id=?2 AND message_id=23",
        (CHAT - 9, CHAT),
    )
    .await
    .unwrap();
    let floors = DecisionSourceFloors {
        messages: 6,
        label_events: 0,
    };
    let repo =
        TursoDecisionRepository::from_database_with_clock(db.clone(), &cfg, 0, Some(floors), now)
            .await
            .unwrap();
    assert!(matches!(
        repo.observe_latest_author_message(&cfg, CHAT, USER)
            .await
            .unwrap(),
        NativeObservationOutcome::Observed(_)
    ));
    let selected = repo.inspect_observation(CHAT, 22).await.unwrap().unwrap();
    assert_eq!(selected.user_id, USER);
    assert_eq!(selected.source_hash, hash_bytes(b"latest tie"));
    for id in [21, 23, 24, 90] {
        assert!(repo.inspect_observation(CHAT, id).await.unwrap().is_none());
    }
    assert!(matches!(
        repo.observe_latest_author_message(&cfg, CHAT, USER + 123)
            .await
            .unwrap(),
        NativeObservationOutcome::Skipped
    ));
    let mut drift = cfg.clone();
    drift.community.moderation.decision.model = "different-model".into();
    assert!(
        repo.observe_latest_author_message(&drift, CHAT, USER)
            .await
            .is_err()
    );
    let mut disabled = cfg.clone();
    disabled.community.moderation.decision.avatar_enabled = false;
    assert!(matches!(
        repo.observe_latest_author_message(&disabled, CHAT, USER)
            .await
            .unwrap(),
        NativeObservationOutcome::Skipped
    ));
    assert!(matches!(
        repo.observe_latest_author_message(&cfg, CHAT - 1, USER)
            .await
            .unwrap(),
        NativeObservationOutcome::Skipped
    ));
    assert!(
        repo.observe_latest_author_message(&cfg, CHAT, 0)
            .await
            .is_err()
    );
    let storage_only = TursoDecisionRepository::from_database_with_clock(db, &cfg, 0, None, now)
        .await
        .unwrap();
    assert!(
        storage_only
            .observe_latest_author_message(&cfg, CHAT, USER)
            .await
            .is_err()
    );
}

/// Dedicated migrated localhost DB only. Differential against the actual PG
/// repo functions, not a second hand-written SQL queue oracle.
#[tokio::test]
#[ignore = "requires isolated migrated localhost ANATASE_TEST_DECISION_PG_URL/decision_fixture"]
async fn native_decision_real_postgres_generation_differential() {
    let url = std::env::var("ANATASE_TEST_DECISION_PG_URL").unwrap();
    let parsed = url::Url::parse(&url).unwrap();
    assert!(matches!(parsed.host_str(), Some("127.0.0.1" | "localhost")));
    assert_eq!(parsed.path(), "/decision_fixture");
    let pg = PgPool::connect(&url).await.unwrap();
    let actual_db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pg)
        .await
        .unwrap();
    assert_eq!(actual_db, "decision_fixture");
    let chat = CHAT - 1;
    let c = config("decision-pg-native-differential", chat, 100);
    let at: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&pg)
        .await
        .unwrap();
    let old = at - Duration::days(8);
    let authored = at - Duration::seconds(30);
    sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,message_count) VALUES($1,$2,$3,3)")
        .bind(chat).bind(USER).bind(old).execute(&pg).await.unwrap();
    for (message, text, raw, created) in [
        (1, None, json!({"new_chat_members":[]}), old),
        (2, Some("first authored text"), json!({}), authored),
        (3, Some("second authored text"), json!({}), authored),
    ] {
        sqlx::query("INSERT INTO telegram_messages(chat_id,user_id,message_id,text,raw_json,created_at) VALUES($1,$2,$3,$4,$5,$6)")
            .bind(chat).bind(USER).bind(message).bind(text).bind(raw).bind(created).execute(&pg).await.unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    archive_user(&conn, chat, USER, &canonical_timestamp(old)).await;
    for (message, text, raw, created) in [
        (1, None, "{\"new_chat_members\":[]}", old),
        (2, Some("first authored text"), "{}", authored),
        (3, Some("second authored text"), "{}", authored),
    ] {
        archive_message(
            &conn,
            chat,
            USER,
            message,
            text,
            raw,
            &canonical_timestamp(created),
        )
        .await;
    }
    drop(conn);
    drop(db);
    let clock = Arc::new(SyncMutex::new(at));
    let native_clock = Arc::clone(&clock);
    let native = TursoDecisionRepository::open_with_clock(
        &path,
        &c,
        0,
        Some(DecisionSourceFloors {
            messages: 3,
            label_events: 0,
        }),
        move || *native_clock.lock().unwrap(),
    )
    .await
    .unwrap();

    for message in [1, 2, 3] {
        let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&pg)
            .await
            .unwrap();
        let mut a = crate::features::decision_audit::service::load_observation_inputs_pg(
            &pg, chat, message,
        )
        .await
        .unwrap()
        .unwrap();
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&pg)
            .await
            .unwrap();
        let mut b = native
            .inspect_observation_inputs(chat, message)
            .await
            .unwrap()
            .unwrap();
        // Native uses the injected fixture clock, while PG uses the source
        // statement clock. Bound the latter independently, including numeric
        // rounding, rather than assuming I/O completes within two seconds.
        assert_eq!(b.age_seconds, Some(30));
        let lower = before.signed_duration_since(authored).num_seconds();
        let upper = after.signed_duration_since(authored).num_seconds() + 1;
        assert!((lower..=upper).contains(&a.age_seconds.unwrap()));
        a.age_seconds = None;
        b.age_seconds = None;
        assert_eq!(a, b);
        assert_eq!(b.message_count, 2);
    }

    // Actual observer success-path parity: inspect persisted observation and
    // immutable generation payload, then clear only this synthetic instance
    // before exercising the separate low-level queue transition contract.
    for _ in 0..2 {
        crate::features::decision_audit::service::observe_message(&pg, &c, chat, 2)
            .await
            .unwrap();
        native.observe_archived_message(&c, chat, 2).await.unwrap();
        let pg_observation:(String,bool,String,bool,Value)=sqlx::query_as("SELECT source_hash,eligible,reason,local_candidate,features FROM moderation_text_observations WHERE instance_id=$1 AND chat_id=$2 AND message_id=2").bind(&c.community.instance.id).bind(chat).fetch_one(&pg).await.unwrap();
        let n = native.inspect_observation(chat, 2).await.unwrap().unwrap();
        assert_eq!(
            pg_observation,
            (
                n.source_hash,
                n.eligible,
                n.reason,
                n.local_candidate,
                n.features
            )
        );
        let pg_job:(String,String,i64,Value)=sqlx::query_as("SELECT snapshot_hash,source_hash,label_event_id,input_json FROM moderation_decision_jobs WHERE instance_id=$1 AND chat_id=$2 AND message_id=2").bind(&c.community.instance.id).bind(chat).fetch_one(&pg).await.unwrap();
        let conn = native.connect().unwrap();
        let mut rows=conn.query("SELECT id FROM moderation_decision_jobs WHERE instance_id=?1 AND chat_id=?2 AND message_id=2",(c.community.instance.id.as_str(),chat)).await.unwrap();
        let id = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        let n = native.inspect(id).await.unwrap().unwrap().job;
        assert_eq!(
            pg_job,
            (
                n.snapshot_hash,
                n.source_hash,
                n.label_event_id,
                n.input_json
            )
        );
    }
    let conn = native.connect().unwrap();
    for table in ["moderation_text_observations", "moderation_decision_jobs"] {
        let pg_sql = format!("DELETE FROM {table} WHERE instance_id=$1");
        sqlx::query(sqlx::AssertSqlSafe(pg_sql))
            .bind(&c.community.instance.id)
            .execute(&pg)
            .await
            .unwrap();
        conn.execute(
            &format!("DELETE FROM {table} WHERE instance_id=?"),
            (c.community.instance.id.as_str(),),
        )
        .await
        .unwrap();
    }
    drop(conn);

    let first = job(&c, 2, "first authored text");
    for _ in 0..2 {
        let p = super::super::enqueue(&pg, &c, &first).await.unwrap();
        let n = native.enqueue(&first).await.unwrap();
        assert_eq!(
            serde_json::to_value(p).unwrap(),
            serde_json::to_value(n).unwrap()
        );
    }
    let p = super::super::claim(&pg, &c).await.unwrap().unwrap();
    let n = native.claim().await.unwrap().unwrap();
    assert_eq!(
        (p.message_id, p.attempts, p.fence, p.status),
        (n.message_id, n.attempts, n.fence, n.status)
    );
    assert_eq!(
        super::super::complete(&pg, &p, &assessment(), 41)
            .await
            .unwrap(),
        native.complete(&n, &assessment(), 41).await.unwrap()
    );
    let pg_row:(String,String,Value,String,i64)=sqlx::query_as("SELECT status,action_status,assessment_json,shadow_verdict,api_latency_ms FROM moderation_decision_jobs WHERE id=$1")
        .bind(p.id).fetch_one(&pg).await.unwrap();
    let nr = native.inspect(n.id).await.unwrap().unwrap();
    assert_eq!(
        (pg_row.0.as_str(), pg_row.1.as_str()),
        (nr.job.status.as_str(), nr.action_status.as_str())
    );
    assert_eq!(
        (pg_row.2, pg_row.3, pg_row.4),
        (
            nr.assessment_json.unwrap(),
            nr.shadow_verdict.unwrap(),
            nr.api_latency_ms.unwrap()
        )
    );

    let second = job(&c, 3, "second authored text");
    let p = super::super::enqueue(&pg, &c, &second).await.unwrap();
    let n = native.enqueue(&second).await.unwrap();
    assert_eq!(
        serde_json::to_value(p).unwrap(),
        serde_json::to_value(n).unwrap()
    );
    let p = super::super::claim(&pg, &c).await.unwrap().unwrap();
    let n = native.claim().await.unwrap().unwrap();
    assert!(super::super::fail(&pg, &p, Failure::Timeout).await.unwrap());
    assert!(native.fail(&n, Failure::Timeout).await.unwrap());
    assert!(!super::super::fail(&pg, &p, Failure::Timeout).await.unwrap());
    assert!(!native.fail(&n, Failure::Timeout).await.unwrap());
    let pg_retry:PgRetryRow=sqlx::query_as("SELECT status,attempts,fence,error_kind,lease_expires_at FROM moderation_decision_jobs WHERE id=$1").bind(p.id).fetch_one(&pg).await.unwrap();
    let nr = native.inspect(n.id).await.unwrap().unwrap();
    assert_eq!(
        (
            pg_retry.0.as_str(),
            pg_retry.1,
            pg_retry.2,
            pg_retry.3,
            pg_retry.4
        ),
        (
            nr.job.status.as_str(),
            nr.job.attempts,
            nr.job.fence,
            nr.error_kind,
            nr.lease_expires_at
        )
    );
    // Make the same retry due on each engine; only the timestamp itself is
    // normalized because source PG worker uses server now().
    sqlx::query(
        "UPDATE moderation_decision_jobs SET next_attempt_at=now()-interval '1 second' WHERE id=$1",
    )
    .bind(p.id)
    .execute(&pg)
    .await
    .unwrap();
    *clock.lock().unwrap() = at + Duration::seconds(16);
    let p = super::super::claim(&pg, &c).await.unwrap().unwrap();
    let n = native.claim().await.unwrap().unwrap();
    assert_eq!((p.attempts, p.fence), (n.attempts, n.fence));
    sqlx::query("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence) VALUES($1,$2,'not_spam','owner_manual','fixture','[]'::jsonb)").bind(chat).bind(USER).execute(&pg).await.unwrap();
    let conn = native.connect().unwrap();
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'not_spam','owner_manual','fixture','[]',?3)",turso::params![chat,USER,canonical_timestamp(at+Duration::seconds(16))]).await.unwrap();
    assert!(
        !super::super::complete(&pg, &p, &assessment(), 1)
            .await
            .unwrap()
    );
    assert!(!native.complete(&n, &assessment(), 1).await.unwrap());
    let pg_final: (String, String, Option<String>) = sqlx::query_as(
        "SELECT status,action_status,error_kind FROM moderation_decision_jobs WHERE id=$1",
    )
    .bind(p.id)
    .fetch_one(&pg)
    .await
    .unwrap();
    let nr = native.inspect(n.id).await.unwrap().unwrap();
    assert_eq!(
        (pg_final.0.as_str(), pg_final.1.as_str(), pg_final.2),
        (
            nr.job.status.as_str(),
            nr.action_status.as_str(),
            nr.error_kind
        )
    );
    let pg_budget:i64=sqlx::query_scalar("SELECT coalesce(sum(calls),0)::bigint FROM moderation_decision_budget WHERE instance_id=$1").bind(&c.community.instance.id).fetch_one(&pg).await.unwrap();
    assert_eq!(
        pg_budget,
        count_budget(&conn, &c.community.instance.id).await
    );
    assert_eq!(pg_budget, 3);
    pg.close().await;
}

#[tokio::test]
async fn staged_challenge_source_is_read_only_scoped_and_revokes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("challenge.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let c = config("native-challenge", CHAT, 100);
    let at = canonical_timestamp(now() - Duration::days(8));
    archive_user(&conn, CHAT, USER, &at).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        501,
        Some("fixed synthetic contribution"),
        "{}",
        &at,
    )
    .await;
    drop(conn);
    drop(db);
    let repo = TursoDecisionRepository::open_with_clock(
        &path,
        &c,
        0,
        Some(DecisionSourceFloors {
            messages: 1,
            label_events: 0,
        }),
        now,
    )
    .await
    .unwrap();
    let candidate = job(&c, 501, "fixed synthetic contribution");
    assert!(matches!(
        repo.enqueue(&candidate).await.unwrap(),
        EnqueueResult::Queued
    ));
    let conn = repo.connect().unwrap();
    // Synthetic persisted successful model verdict, not fabricated action success.
    conn.execute("UPDATE moderation_decision_jobs SET status='succeeded',shadow_verdict='review_candidate',action_status='pending' WHERE id=1", ()).await.unwrap();
    let before = repo.inspect(1).await.unwrap().unwrap();
    assert!(
        repo.inspect_challenge_source(1, CHAT, USER).await.unwrap(),
        "an existing challenge source does not expire with newcomer age"
    );
    assert!(
        !repo
            .inspect_challenge_source(1, CHAT - 1, USER)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .inspect_challenge_source(1, CHAT, USER + 1)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .inspect_challenge_source(999, CHAT, USER)
            .await
            .unwrap()
    );
    let after = repo.inspect(1).await.unwrap().unwrap();
    assert_eq!(before.action_status, after.action_status);
    assert_eq!(before.action_fence, after.action_fence);
    assert_eq!(before.metrics_json, after.metrics_json);
    assert!(after.metrics_json.is_none());
    conn.execute("INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at) VALUES(?1,?2,'administrator',1,0,'{}',?3)",turso::params![CHAT,USER,at.as_str()]).await.unwrap();
    assert!(
        !repo.inspect_challenge_source(1, CHAT, USER).await.unwrap(),
        "even an old absent admin snapshot revokes an active challenge source"
    );
    conn.execute("DELETE FROM telegram_chat_member_snapshots", ())
        .await
        .unwrap();
    conn.execute(
        "UPDATE telegram_messages SET text='edited' WHERE message_id=501",
        (),
    )
    .await
    .unwrap();
    assert!(!repo.inspect_challenge_source(1, CHAT, USER).await.unwrap());
    conn.execute(
        "UPDATE telegram_messages SET text='fixed synthetic contribution' WHERE message_id=501",
        (),
    )
    .await
    .unwrap();
    let mut newer = candidate.clone();
    newer.snapshot_hash.push_str("-new");
    assert!(matches!(
        repo.enqueue(&newer).await.unwrap(),
        EnqueueResult::Queued
    ));
    conn.execute(
        "UPDATE moderation_decision_jobs SET status='succeeded',shadow_verdict='no_signal' WHERE id=2",
        (),
    )
    .await
    .unwrap();
    assert!(!repo.inspect_challenge_source(1, CHAT, USER).await.unwrap());
    conn.execute("DELETE FROM moderation_decision_jobs WHERE id=2", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(?1,?2,'not_spam','owner_manual','fixture','[]',?3)",turso::params![CHAT,USER,at.as_str()]).await.unwrap();
    assert!(!repo.inspect_challenge_source(1, CHAT, USER).await.unwrap());
    assert_eq!(count_budget(&conn, &c.community.instance.id).await, 0);
}

#[tokio::test]
async fn staged_native_observation_inputs_preserve_authored_activity_and_scope() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("observations.db");
    let db = create_native(&path, true).await;
    let conn = db.connect().unwrap();
    let mut c = config("native-observation", CHAT, 100);
    // Local-only observation scope remains available even when external
    // Decision is explicitly disabled, with no external queue authority.
    c.community.moderation.decision.external_processing_allowed = false;
    c.community.moderation.local_cascade.mode = crate::config_file::LocalCascadeMode::ReviewOnly;
    let old = canonical_timestamp(now() - Duration::days(8));
    let at = canonical_timestamp(now() - Duration::seconds(30));
    archive_user(&conn, CHAT, USER, &old).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        1,
        None,
        r#"{"new_chat_members":[]}"#,
        &old,
    )
    .await;
    archive_message(&conn, CHAT, USER, 2, None, r#"{"photo":[]}"#, &at).await;
    archive_message(
        &conn,
        CHAT,
        USER,
        3,
        Some("authored"),
        r#"{"entities":null,"caption_entities":[]}"#,
        &at,
    )
    .await;
    archive_message(
        &conn,
        CHAT,
        USER,
        4,
        None,
        r#"{"left_chat_member":{}}"#,
        &at,
    )
    .await;
    conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,username,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,'fixture_user',0,?2,?2,0,0)",turso::params![USER+1,at.as_str()]).await.unwrap();
    conn.execute("INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at) VALUES(?1,?2,'member',0,1,'{}',?3)",turso::params![CHAT,USER+1,at.as_str()]).await.unwrap();
    archive_message(
        &conn,
        CHAT,
        USER,
        5,
        Some("💵 @fixture_user"),
        r#"{"entities":[{"type":"mention","offset":3,"length":13}]}"#,
        &at,
    )
    .await;
    drop(conn);
    drop(db);
    let repo = TursoDecisionRepository::open_with_clock(
        &path,
        &c,
        0,
        Some(DecisionSourceFloors {
            messages: 5,
            label_events: 0,
        }),
        now,
    )
    .await
    .unwrap();
    let observed = repo
        .inspect_observation_inputs(CHAT, 3)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            observed.message_count,
            observed.text_ordinal,
            observed.age_seconds
        ),
        (3, 1, Some(30))
    );
    assert!(observed.entities.is_null(), "JSON null is not SQL missing");
    assert!(!observed.normal_veto && !observed.trusted);
    assert!(
        repo.inspect_observation_inputs(CHAT - 1, 3)
            .await
            .unwrap()
            .is_none()
    );
    assert!(repo.inspect_observation(CHAT, 3).await.unwrap().is_none());
    assert!(matches!(
        repo.observe_archived_message(&c, CHAT, 3).await.unwrap(),
        NativeObservationOutcome::Observed(None)
    ));
    let stored = repo.inspect_observation(CHAT, 3).await.unwrap().unwrap();
    assert!(stored.eligible);
    assert!(stored.features.get("decision_enqueue").is_none());

    let contacts = repo
        .inspect_observation_contacts(CHAT, 5)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(contacts.total, 1);
    assert_eq!(contacts.known_participants, 1);
    assert!(!contacts.external_candidate());
    assert!(
        repo.inspect_observation_contacts(CHAT, 3)
            .await
            .unwrap()
            .unwrap()
            .invalid_entities
    );
    assert!(matches!(
        repo.enqueue(&job(&c, 3, "authored")).await.unwrap(),
        EnqueueResult::Disabled
    ));
}

#[tokio::test]
#[ignore = "actual combined22 imported fixture and independently verified allocator floors supplied explicitly"]
async fn actual_imported_decision_source_and_generation_gate() {
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED_DB").unwrap();
    let floor = |name| std::env::var(name).unwrap().parse::<i64>().unwrap();
    let job_floor = floor("ANATASE_TEST_DECISION_JOB_FLOOR");
    let source_floors = DecisionSourceFloors {
        messages: floor("ANATASE_TEST_DECISION_MESSAGE_FLOOR"),
        label_events: floor("ANATASE_TEST_DECISION_LABEL_FLOOR"),
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decision.db");
    std::fs::copy(&original, &path).unwrap();
    let wal = format!("{original}-wal");
    if Path::new(&wal).is_file() {
        std::fs::copy(&wal, dir.path().join("decision.db-wal")).unwrap();
    }
    let c = config("native-imported-closure-proof", CHAT, 100);
    let repo =
        TursoDecisionRepository::open_with_clock(&path, &c, job_floor, Some(source_floors), now)
            .await
            .unwrap();
    let conn = repo.connect().unwrap();
    for (message, user, expected_label, normal, trusted) in [
        (501, 7001, 8, false, false),
        (502, 7101, 0, false, false),
        (503, 7102, 9, true, false),
        (504, 7103, 0, false, true),
        (505, 7104, 0, false, true),
    ] {
        let source = repo
            .inspect_observation_inputs(CHAT, message)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                source.user_id,
                source.label_id,
                source.normal_veto,
                source.trusted
            ),
            (user, expected_label, normal, trusted)
        );
        assert_eq!(
            source.age_seconds,
            Some(60),
            "service-only historic membership must not age authored activity"
        );
        assert!(source.message_count >= 1);
        assert_eq!(source.text_ordinal, 1);
        let outcome = repo
            .observe_archived_message(&c, CHAT, message)
            .await
            .unwrap();
        if normal || trusted {
            assert!(matches!(outcome, NativeObservationOutcome::Skipped));
            assert!(
                repo.inspect_observation(CHAT, message)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(repo.claim().await.unwrap().is_none());
        } else {
            assert!(matches!(
                outcome,
                NativeObservationOutcome::Observed(Some(EnqueueResult::Queued))
            ));
            assert!(matches!(
                repo.observe_archived_message(&c, CHAT, message)
                    .await
                    .unwrap(),
                NativeObservationOutcome::Observed(Some(EnqueueResult::Duplicate))
            ));
            let observation = repo
                .inspect_observation(CHAT, message)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(observation.source_hash, hash_bytes(source.text.as_bytes()));
            assert_eq!(observation.features["decision_enqueue"], "duplicate");
            let lease = repo.claim().await.unwrap().unwrap();
            assert_eq!(lease.message_id, message);
            assert_eq!(lease.label_event_id, source.label_id);
            assert_eq!(lease.source_hash, observation.source_hash);
            assert_eq!(
                lease.input_json["configuration_hash"],
                configuration_hash(&c)
            );
            assert!(repo.complete(&lease, &assessment(), 1).await.unwrap());
            let r = repo.inspect(lease.id).await.unwrap().unwrap();
            assert_eq!(r.job.status, DecisionJobStatus::Succeeded);
            assert!(r.metrics_json.is_none());
            assert_eq!(r.action_fence, 0);
        }
    }
    assert_eq!(count_budget(&conn, &c.community.instance.id).await, 2);
    assert!(
        repo.inspect(job_floor).await.unwrap().is_none(),
        "imported foreign instance is not visible"
    );
    assert_eq!(
        repo.inspect(job_floor + 1)
            .await
            .unwrap()
            .unwrap()
            .job
            .message_id,
        501
    );
}

#[tokio::test]
#[ignore = "actual combined22 imported fixture; test-only source mutation and label hook"]
async fn actual_imported_decision_revocation_shared_transaction() {
    use super::revocation::*;
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("revocation.db");
    std::fs::copy(&original, &path).unwrap();
    std::fs::copy(
        format!("{original}-wal"),
        dir.path().join("revocation.db-wal"),
    )
    .unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    // Recreate the independently proven source trigger case in a disposable
    // copy, including existing challenge source link. Never run a worker.
    tx.execute(
        "UPDATE moderation_decision_jobs SET message_id=501 WHERE id=5",
        (),
    )
    .await
    .unwrap();
    tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=5,risk_decision_message_id=501,risk_decision_score=82,risk_contact_score=15,risk_decision_signals='[\"synthetic decision\"]',risk_contact_signals='[\"synthetic contact\"]',risk_score=97,risk_level='high' WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    tx.execute("UPDATE telegram_risk_captcha_challenges SET status='failed',setup_error_kind=NULL WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let old = before_message_change(&tx, CHAT, 501).await.unwrap();
    tx.execute("UPDATE telegram_messages SET text=text,edited_at=edited_at WHERE chat_id=? AND message_id=501",(CHAT,)).await.unwrap();
    after_message_change(&tx, old, now()).await.unwrap();
    let mut r=tx.query("SELECT risk_decision_job_id,risk_score FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
        (5, 97)
    );
    drop(r);
    let old = before_message_change(&tx, CHAT, 501).await.unwrap();
    tx.execute("UPDATE telegram_messages SET text='revised synthetic text',edited_at=?1 WHERE chat_id=?2 AND message_id=501",turso::params![canonical_timestamp(now()),CHAT]).await.unwrap();
    after_message_change(&tx, old, now()).await.unwrap();
    let mut r=tx.query("SELECT risk_decision_job_id,risk_contact_score,risk_score,risk_level,risk_labels FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<Option<i64>>(0).unwrap(), None);
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
    assert_eq!(row.get::<i64>(2).unwrap(), 0);
    assert_eq!(row.get::<String>(3).unwrap(), "low");
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String>(4).unwrap()).unwrap(),
        json!(["fixture"])
    );
    drop(r);
    let mut r=tx.query("SELECT status,setup_error_kind,setup_next_attempt_at FROM telegram_risk_captcha_challenges WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "pending");
    assert_eq!(row.get::<String>(1).unwrap(), "decision_recheck");
    assert_eq!(row.get::<String>(2).unwrap(), canonical_timestamp(now()));
    drop(r);
    // Zero-old-decision guard: the historical legacy aggregate survives a
    // linkage clear, exactly as the source trigger does for user7002.
    tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=4,risk_decision_message_id=104 WHERE chat_id=? AND telegram_user_id=7002",(CHAT,)).await.unwrap();
    let old = before_message_change(&tx, CHAT, 104).await.unwrap();
    tx.execute(
        "DELETE FROM telegram_messages WHERE chat_id=? AND message_id=104",
        (CHAT,),
    )
    .await
    .unwrap();
    after_message_change(&tx, old, now()).await.unwrap();
    let mut r=tx.query("SELECT risk_decision_job_id,risk_score FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=7002",(CHAT,)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<Option<i64>>(0).unwrap(), None);
    assert_eq!(row.get::<i64>(1).unwrap(), 12);
    drop(r);
    // This is a local synthetic event only; production label writer remains
    // pending and must own the same transaction plus all label materialization.
    tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=5,risk_decision_message_id=501,risk_decision_score=82,risk_contact_score=15,risk_score=97,risk_level='high' WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    tx.execute("UPDATE telegram_risk_captcha_challenges SET status='failed' WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    tx.execute("INSERT INTO spam_label_events(id,chat_id,telegram_user_id,label,source,reason,evidence,created_at) VALUES(10,?1,?2,'not_spam','owner_review','synthetic','[]',?3)",turso::params![CHAT,USER,canonical_timestamp(now())]).await.unwrap();
    after_label_insert(&tx, 10, now()).await.unwrap();
    let mut r=tx.query("SELECT risk_decision_job_id,risk_score FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<Option<i64>>(0).unwrap(), None);
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
    drop(r);
    let mut r=tx.query("SELECT status,setup_error_kind FROM telegram_risk_captcha_challenges WHERE chat_id=? AND telegram_user_id=?",(CHAT,USER)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "pending");
    assert_eq!(row.get::<String>(1).unwrap(), "decision_recheck");
    drop(r);
    tx.rollback().await.unwrap();
    let mut r = conn
        .query("SELECT count(*) FROM spam_label_events WHERE id=10", ())
        .await
        .unwrap();
    assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0);
}

#[derive(Clone)]
struct FixtureShadowAssessor {
    calls: Arc<SyncMutex<Vec<String>>>,
    fail_retry: bool,
}

impl crate::features::decision_audit::service::DecisionAssessor for FixtureShadowAssessor {
    async fn assess(
        &self,
        input: &Value,
        avatar: Option<&str>,
    ) -> Result<(DecisionAssessment, u64), Failure> {
        assert!(
            avatar.is_none(),
            "this fixture has no external image traffic"
        );
        let text = input["author_message"].as_str().unwrap().to_owned();
        self.calls.lock().unwrap().push(text.clone());
        if self.fail_retry && text == "retry fixture" {
            Err(Failure::Timeout)
        } else {
            Ok((assessment(), 7))
        }
    }
}

#[derive(Debug, PartialEq, sqlx::FromRow)]
struct ShadowJobFacts {
    message_id: i32,
    status: String,
    attempts: i32,
    fence: i64,
    error_kind: Option<String>,
    action_status: String,
    action_attempts: i32,
    action_fence: i64,
    assessment_json: Option<Value>,
    api_latency_ms: Option<i64>,
}

async fn shadow_pg_facts(pg: &PgPool, instance: &str) -> Vec<ShadowJobFacts> {
    sqlx::query_as("SELECT message_id,status,attempts,fence,error_kind,action_status,action_attempts,action_fence,assessment_json,api_latency_ms FROM moderation_decision_jobs WHERE instance_id=$1 ORDER BY message_id")
        .bind(instance).fetch_all(pg).await.unwrap()
}

async fn shadow_native_facts(native: &TursoDecisionRepository, id: i64) -> ShadowJobFacts {
    let n = native.inspect(id).await.unwrap().unwrap();
    ShadowJobFacts {
        message_id: n.job.message_id,
        status: n.job.status.as_str().into(),
        attempts: n.job.attempts,
        fence: n.job.fence,
        error_kind: n.error_kind,
        action_status: n.action_status.as_str().into(),
        action_attempts: n.action_attempts,
        action_fence: n.action_fence,
        assessment_json: n.assessment_json,
        api_latency_ms: n.api_latency_ms,
    }
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_decision_shadow_worker_actual_pg_differential() {
    use crate::features::{
        decision_audit::service::{DecisionWorkerStore, spawn_decision_worker},
        jobs::worker::{WorkerId, WorkerSupervisor},
    };
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let parsed = url::Url::parse(&url).unwrap();
    assert!(matches!(
        parsed.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(parsed.path(), "/archive_mock_fixture");
    let pg = PgPool::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&pg)
            .await
            .unwrap(),
        "160014"
    );
    crate::db::migrate(&pg).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM moderation_decision_jobs")
            .fetch_one(&pg)
            .await
            .unwrap(),
        0
    );

    let chat = CHAT;
    let mut c = config("shadow-worker-fixture", chat, 100);
    c.community.moderation.decision.mode = crate::config_file::DecisionMode::Shadow;
    c.community.moderation.decision.avatar_enabled = true;
    let dir = tempfile::tempdir().unwrap();
    c.static_files_dir = dir.path().to_str().unwrap().to_owned();
    // Deterministically disable avatar storage without touching permissions
    // or issuing a Telegram request. The actual downloader fails at mkdir.
    std::fs::write(dir.path().join("avatars"), b"fixture file").unwrap();
    let c = Arc::new(c);
    let at: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&pg)
        .await
        .unwrap();
    let timestamp = at - Duration::seconds(30);
    sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,message_count) VALUES($1,$2,$3,4)")
        .bind(chat).bind(USER).bind(timestamp).execute(&pg).await.unwrap();
    let db = create_native(&dir.path().join("decision.db"), true).await;
    let conn = db.connect().unwrap();
    archive_user(&conn, chat, USER, &canonical_timestamp(timestamp)).await;
    sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id) VALUES($1,false,$2,$2,'fixture-avatar','fixture-unique')")
        .bind(USER).bind(timestamp).execute(&pg).await.unwrap();
    conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,'fixture-avatar','fixture-unique',0,0)",turso::params![USER,canonical_timestamp(timestamp)]).await.unwrap();
    for (id, text) in [
        (1, "good fixture"),
        (2, "retry fixture"),
        (3, "malformed action fixture"),
        (4, "avatar unavailable fixture"),
    ] {
        sqlx::query("INSERT INTO telegram_messages(chat_id,user_id,message_id,text,raw_json,created_at) VALUES($1,$2,$3,$4,'{}'::jsonb,$5)")
            .bind(chat).bind(USER).bind(id).bind(text).bind(timestamp).execute(&pg).await.unwrap();
        archive_message(
            &conn,
            chat,
            USER,
            id,
            Some(text),
            "{}",
            &canonical_timestamp(timestamp),
        )
        .await;
    }
    drop(conn);
    let clock = Arc::new(SyncMutex::new(at));
    let now_clock = clock.clone();
    let native = Arc::new(
        TursoDecisionRepository::from_database_with_clock(
            db.clone(),
            &c,
            0,
            Some(DecisionSourceFloors {
                messages: 4,
                label_events: 0,
            }),
            move || *now_clock.lock().unwrap(),
        )
        .await
        .unwrap(),
    );
    let bot = teloxide::Bot::new("123456:fixture")
        .set_api_url(url::Url::parse("http://127.0.0.1:1/").unwrap());

    // Verify refusal before worker registration/claim, not after a provider failure.
    let storage_only = Arc::new(
        TursoDecisionRepository::from_database_with_clock(db.clone(), &c, 0, None, now)
            .await
            .unwrap(),
    );
    let refused_calls = Arc::new(SyncMutex::new(Vec::new()));
    let mut wrong_mode = (*c).clone();
    wrong_mode.community.moderation.decision.mode = crate::config_file::DecisionMode::ScoreCaptcha;
    let mut wrong_instance = (*c).clone();
    wrong_instance.community.instance.id = "different-instance".into();
    for (store, config) in [
        (storage_only, c.clone()),
        (native.clone(), Arc::new(wrong_mode)),
        (native.clone(), Arc::new(wrong_instance)),
    ] {
        let mut supervisor = WorkerSupervisor::new();
        assert!(
            spawn_decision_worker(
                &mut supervisor,
                bot.clone(),
                DecisionWorkerStore::NativeShadow(store),
                config,
                FixtureShadowAssessor {
                    calls: refused_calls.clone(),
                    fail_retry: false
                }
            )
            .is_err()
        );
        assert_eq!(supervisor.registered_count(WorkerId::DecisionAudit), 0);
    }
    assert!(refused_calls.lock().unwrap().is_empty());
    assert_eq!(
        count_budget(&native.connect().unwrap(), &c.community.instance.id).await,
        0
    );

    for (id, text) in [
        (1, "good fixture"),
        (2, "retry fixture"),
        (3, "malformed action fixture"),
        (4, "avatar unavailable fixture"),
    ] {
        let mut j = job(&c, id, text);
        j.input_json["author_message"] = json!(text);
        j.input_json["score_captcha"] = json!(id == 3);
        if id == 4 {
            j.avatar_file_id = Some("fixture-avatar".into());
            j.avatar_unique_id = Some("fixture-unique".into());
        }
        assert!(matches!(
            native.enqueue(&j).await.unwrap(),
            EnqueueResult::Queued
        ));
        if id != 3 {
            assert!(matches!(
                super::super::enqueue(&pg, &c, &j).await.unwrap(),
                EnqueueResult::Queued
            ));
        }
    }
    for phase in 0..2 {
        let calls_pg = Arc::new(SyncMutex::new(Vec::new()));
        let calls_native = Arc::new(SyncMutex::new(Vec::new()));
        let mut pg_supervisor = WorkerSupervisor::new();
        let mut native_supervisor = WorkerSupervisor::new();
        spawn_decision_worker(
            &mut pg_supervisor,
            bot.clone(),
            DecisionWorkerStore::Postgres(pg.clone()),
            c.clone(),
            FixtureShadowAssessor {
                calls: calls_pg.clone(),
                fail_retry: phase == 0,
            },
        )
        .unwrap();
        spawn_decision_worker(
            &mut native_supervisor,
            bot.clone(),
            DecisionWorkerStore::NativeShadow(native.clone()),
            c.clone(),
            FixtureShadowAssessor {
                calls: calls_native.clone(),
                fail_retry: phase == 0,
            },
        )
        .unwrap();
        let expected_retry = if phase == 0 {
            "retry_wait"
        } else {
            "succeeded"
        };
        let observed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let p = shadow_pg_facts(&pg, &c.community.instance.id).await;
                let n1 = shadow_native_facts(&native, 1).await;
                let n2 = shadow_native_facts(&native, 2).await;
                let bad = shadow_native_facts(&native, 3).await;
                let image = shadow_native_facts(&native, 4).await;
                if p.len() == 3
                    && p[2].status == "retry_wait"
                    && p[2].attempts == phase + 1
                    && image.status == "retry_wait"
                    && image.attempts == phase + 1
                    && p[0].status == "succeeded"
                    && p[1].status == expected_retry
                    && n1.status == "succeeded"
                    && n2.status == expected_retry
                    && bad.status == "failed"
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await;
        pg_supervisor.shutdown_and_drain().await;
        native_supervisor.shutdown_and_drain().await;
        observed.expect("both real assessment worker loops completed");
        let p = shadow_pg_facts(&pg, &c.community.instance.id).await;
        let n = vec![
            shadow_native_facts(&native, 1).await,
            shadow_native_facts(&native, 2).await,
            shadow_native_facts(&native, 4).await,
        ];
        assert_eq!(p, n);
        assert_eq!(n[0].api_latency_ms, Some(7));
        assert_eq!(n[0].attempts, 1);
        assert_eq!(n[1].attempts, phase + 1);
        assert_eq!(
            n[1].error_kind.as_deref(),
            if phase == 0 { Some("timeout") } else { None }
        );
        assert_eq!(n[2].attempts, phase + 1);
        assert_eq!(n[2].error_kind.as_deref(), Some("image_unavailable"));
        assert!(n[2].assessment_json.is_none());
        for j in &n {
            assert_eq!(j.action_status, "not_requested");
            assert_eq!((j.action_attempts, j.action_fence), (0, 0));
        }
        let bad = shadow_native_facts(&native, 3).await;
        assert_eq!(bad.error_kind.as_deref(), Some("configuration"));
        assert_eq!(bad.action_status, "not_requested");
        assert!(bad.assessment_json.is_none());
        let expected_calls = if phase == 0 {
            vec!["good fixture", "retry fixture"]
        } else {
            vec!["retry fixture"]
        };
        assert_eq!(*calls_pg.lock().unwrap(), expected_calls);
        assert_eq!(*calls_native.lock().unwrap(), expected_calls);
        if phase == 0 {
            // Make the scheduled retry due in each independent source; the
            // next fresh supervisor must not rerun completed/invalid jobs.
            sqlx::query("UPDATE moderation_decision_jobs SET next_attempt_at=now() WHERE instance_id=$1 AND message_id IN (2,4)").bind(&c.community.instance.id).execute(&pg).await.unwrap();
            *clock.lock().unwrap() = at + Duration::seconds(16);
        }
    }
}
