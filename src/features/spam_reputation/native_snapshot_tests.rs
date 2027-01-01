//! Same native repository and shared worker used by the compiled feature.
//! All data and the shared reputation file belong to disposable fixtures.
use super::native::{INDEX, NativeReputationSnapshot, SNAPSHOT};
use super::*;
use crate::{config::Config, db::telegram::NATIVE_CHAT_USERS_DDL};
use chrono::{DateTime, Utc};
use std::sync::Arc;

struct FixtureOwner {
    config: Config,
    db: turso::Database,
    repo: Arc<NativeReputationSnapshot>,
}

impl FixtureOwner {
    async fn sync(
        &self,
        store: &SpamReputationStore,
        now: DateTime<Utc>,
    ) -> anyhow::Result<SyncSummary> {
        self.repo.synchronize_at(store, now).await
    }

    async fn state(&self) -> Vec<(i64, String, String)> {
        let conn = self.db.connect().unwrap();
        let mut rows = conn.query("SELECT telegram_user_id,source_instance_id,synced_at FROM shared_spam_reputation ORDER BY telegram_user_id,source_instance_id", ()).await.unwrap();
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            result.push((
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
            ));
        }
        result
    }
}

async fn owner(path: &Path, instance: &str, chat_id: i64, review: Option<i64>) -> FixtureOwner {
    let mut config = crate::config::test_config();
    config.community.instance.id = instance.into();
    config.community.spam_reputation.enabled = true;
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat_id;
    main.review_destination = false;
    if let Some(review_id) = review {
        let mut second = main.clone();
        second.id = review_id;
        second.ingest = false;
        second.moderation = false;
        second.manual_moderation = false;
        second.review_destination = true;
        config.community.chats.insert("review".into(), second);
    }
    config.chat_registry =
        crate::community::registry::ChatRegistry::new(&config.community).unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    for ddl in [NATIVE_CHAT_USERS_DDL, SNAPSHOT, INDEX] {
        conn.execute(ddl, ()).await.unwrap();
    }
    let repo = Arc::new(
        NativeReputationSnapshot::from_database(db.clone(), &config)
            .await
            .unwrap(),
    );
    FixtureOwner { config, db, repo }
}
async fn record(owner: &FixtureOwner, chat: i64, user: i64, flag: i64) {
    let conn = owner.db.connect().unwrap();
    conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,?3,1,0,0,0,0,0,0,0,?3,?3,?4,0,0,'{}','[]')", turso::params![chat,user,"2026-01-01 00:00:00+00:00",flag]).await.unwrap();
}

#[tokio::test]
async fn synthetic_native_reputation_snapshot_two_owners() {
    let dir = tempfile::tempdir().unwrap();
    let shared = dir.path().join("shared.sqlite");
    let first = owner(&dir.path().join("first.db"), "first", -1001, None).await;
    let mut second = owner(&dir.path().join("second.db"), "second", -1002, Some(-1003)).await;
    let a = SpamReputationStore::connect(&shared).await.unwrap();
    let b = SpamReputationStore::connect(&shared).await.unwrap();
    let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let later = now + chrono::Duration::seconds(1);
    record(&first, -1001, 21, 1).await;
    record(&first, -1001, 22, 1).await;
    record(&first, -1999, 99, 1).await;
    record(&second, -1002, 21, 0).await;
    record(&second, -1003, 21, 1).await;
    record(&second, -1002, 23, 1).await;
    let _ = first.sync(&a, now).await.unwrap();
    let _ = second.sync(&b, now).await.unwrap();
    assert_eq!(
        first.sync(&a, now).await.unwrap(),
        SyncSummary {
            spammer_count: 3,
            source_decision_count: 4
        }
    );
    let expected = vec![
        (21, "first".into()),
        (21, "second".into()),
        (22, "first".into()),
        (23, "second".into()),
    ];
    assert_eq!(a.active_decisions().await.unwrap(), expected);
    let before = first.state().await;
    first
        .sync(&a, later + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert_eq!(
        first.state().await,
        before,
        "unchanged snapshots retain exact timestamps"
    );
    second.sync(&b, later).await.unwrap();
    assert_eq!(second.state().await, before);
    // Duplicate synthetic primary key after deletion tests rollback of a
    // partially written local snapshot without modifying permissions.
    let invalid = vec![expected[0].clone(), expected[0].clone()];
    assert!(first.repo.replace(&invalid, later).await.is_err());
    assert_eq!(first.state().await, before);
    // Explicit false retracts only own decision; absence remains distinct.
    let c = first.db.connect().unwrap();
    c.execute(
        "UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=-1001 AND telegram_user_id=21",
        (),
    )
    .await
    .unwrap();
    c.execute(
        "DELETE FROM telegram_chat_users WHERE chat_id=-1001 AND telegram_user_id=22",
        (),
    )
    .await
    .unwrap();
    first.sync(&a, later).await.unwrap();
    second.sync(&b, later).await.unwrap();
    assert_eq!(first.state().await, second.state().await);
    assert_eq!(
        a.active_decisions().await.unwrap(),
        vec![
            (21, "second".into()),
            (22, "first".into()),
            (23, "second".into())
        ]
    );
    second.config.community.spam_reputation.enabled = false;
    let unchanged = second.state().await;
    assert!(
        NativeReputationSnapshot::from_database(second.db.clone(), &second.config)
            .await
            .is_err()
    );
    assert_eq!(second.state().await, unchanged);
    drop(a);
    drop(b);
    let reopened = SpamReputationStore::connect(&shared).await.unwrap();
    assert_eq!(reopened.active_decisions().await.unwrap().len(), 3);
}

#[tokio::test]
async fn native_reputation_batch_rollback_and_schema_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let owner = owner(&dir.path().join("native.db"), "owner", -1001, Some(-1002)).await;
    let shared = SpamReputationStore::connect(dir.path().join("shared.db"))
        .await
        .unwrap();
    let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let rows = (1..=1001_i64)
        .map(|id| (id, format!("source-{id}")))
        .collect::<Vec<_>>();
    owner.repo.replace(&rows, now).await.unwrap();
    let before = owner.state().await;
    assert_eq!(before.len(), rows.len());
    assert_eq!(
        before
            .iter()
            .map(|(id, s, _)| (*id, s.clone()))
            .collect::<Vec<_>>(),
        rows
    );
    let mut invalid = rows
        .iter()
        .map(|(id, s)| (*id + 2000, s.clone()))
        .collect::<Vec<_>>();
    invalid.push(invalid[0].clone());
    assert!(owner.repo.replace(&invalid, now).await.is_err());
    assert_eq!(
        owner.state().await,
        before,
        "late-batch duplicate must roll back entire replacement"
    );

    // A valid true in another configured chat must not mask a malformed
    // stored boolean, and the shared source must not be changed on refusal.
    record(&owner, -1001, 21, 1).await;
    record(&owner, -1002, 21, 2).await;
    let conn = owner.db.connect().unwrap();
    assert!(owner.sync(&shared, now).await.is_err());
    assert!(shared.active_decisions().await.unwrap().is_empty());
    assert_eq!(owner.state().await, before);
    conn.execute(
        "UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=-1002 AND telegram_user_id=21",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "CREATE TRIGGER unexpected_rep AFTER INSERT ON shared_spam_reputation BEGIN SELECT 1; END",
        (),
    )
    .await
    .unwrap();
    assert!(owner.sync(&shared, now).await.is_err());
    assert_eq!(owner.state().await, before);
    assert!(
        shared.active_decisions().await.unwrap().is_empty(),
        "schema refusal precedes shared reconciliation"
    );
}

async fn pg_snapshot(pool: &PgPool) -> Vec<(i64, String, DateTime<Utc>)> {
    sqlx::query_as("SELECT telegram_user_id,source_instance_id,synced_at FROM shared_spam_reputation ORDER BY telegram_user_id,source_instance_id").fetch_all(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn native_reputation_shared_worker_actual_pg_differential() {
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
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_chat_users")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    let dir = tempfile::tempdir().unwrap();
    let native = owner(&dir.path().join("native.db"), "same", -1001, Some(-1002)).await;
    let pg_shared = Arc::new(
        SpamReputationStore::connect(dir.path().join("pg-shared.db"))
            .await
            .unwrap(),
    );
    let native_shared = Arc::new(
        SpamReputationStore::connect(dir.path().join("native-shared.db"))
            .await
            .unwrap(),
    );
    for store in [&pg_shared, &native_shared] {
        store
            .reconcile_instance_decisions("other", &[(21, true), (24, true)])
            .await
            .unwrap();
    }
    for (chat, user, flag) in [
        (-1001, 21, 0),
        (-1002, 21, 1),
        (-1001, 22, 1),
        (-1999, 99, 1),
    ] {
        record(&native, chat, user, flag).await;
        sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,created_at,updated_at,is_spammer) VALUES($1,$2,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',$3)")
            .bind(chat).bind(user).bind(flag == 1).execute(&pool).await.unwrap();
    }
    let config = Arc::new(native.config.clone());
    let expected_first = vec![
        (21, "other".to_string()),
        (21, "same".into()),
        (22, "same".into()),
        (24, "other".into()),
    ];
    let expected_second = vec![
        (21, "other".to_string()),
        (22, "same".into()),
        (24, "other".into()),
    ];
    for (iteration, expected) in [expected_first, expected_second].into_iter().enumerate() {
        let mut pg_workers = WorkerSupervisor::new();
        let mut native_workers = WorkerSupervisor::new();
        spawn_sync_worker(
            &mut pg_workers,
            Some(pg_shared.clone()),
            pool.clone(),
            config.clone(),
        );
        spawn_native_sync_worker(
            &mut native_workers,
            native_shared.clone(),
            native.repo.clone(),
        );
        let observed = tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let p = pg_snapshot(&pool)
                    .await
                    .into_iter()
                    .map(|(id, s, _)| (id, s))
                    .collect::<Vec<_>>();
                let n = native
                    .state()
                    .await
                    .into_iter()
                    .map(|(id, s, _)| (id, s))
                    .collect::<Vec<_>>();
                if p == expected && n == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
        pg_workers.shutdown_and_drain().await;
        native_workers.shutdown_and_drain().await;
        observed.expect("both actual worker loops converge");
        assert_eq!(pg_shared.active_decisions().await.unwrap(), expected);
        assert_eq!(native_shared.active_decisions().await.unwrap(), expected);
        let pg_before = pg_snapshot(&pool).await;
        let native_before = native.state().await;
        let expected_summary = summarize(&expected);
        assert_eq!(
            pg_shared
                .synchronize_instance(&pool, "same", &reputation_chat_ids(&config))
                .await
                .unwrap(),
            expected_summary
        );
        assert_eq!(
            native.repo.synchronize(&native_shared).await.unwrap(),
            expected_summary
        );
        assert_eq!(pg_snapshot(&pool).await, pg_before);
        assert_eq!(native.state().await, native_before);
        if iteration == 0 {
            // Explicit false retracts own source; an absent member does not.
            sqlx::query("UPDATE telegram_chat_users SET is_spammer=false WHERE chat_id=-1002 AND telegram_user_id=21").execute(&pool).await.unwrap();
            sqlx::query(
                "DELETE FROM telegram_chat_users WHERE chat_id=-1001 AND telegram_user_id=22",
            )
            .execute(&pool)
            .await
            .unwrap();
            let conn = native.db.connect().unwrap();
            conn.execute("UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=-1002 AND telegram_user_id=21",()).await.unwrap();
            conn.execute(
                "DELETE FROM telegram_chat_users WHERE chat_id=-1001 AND telegram_user_id=22",
                (),
            )
            .await
            .unwrap();
        }
    }

    // Rolling migration: real PG and native workers use the *same* shared
    // SQLite file from separate connections. Their local DBs remain distinct.
    let mixed = owner(
        &dir.path().join("mixed-native.db"),
        "native-rollout",
        -2001,
        None,
    )
    .await;
    record(&mixed, -2001, 21, 1).await;
    record(&mixed, -2001, 25, 1).await;
    for id in [25_i64, 26] {
        sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,created_at,updated_at,is_spammer) VALUES(-1001,$1,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',true)").bind(id).execute(&pool).await.unwrap();
    }
    let mut pg_config = (*config).clone();
    pg_config.community.instance.id = "pg-rollout".into();
    let pg_config = Arc::new(pg_config);
    let common = dir.path().join("mixed-shared.db");
    let mixed_pg = Arc::new(SpamReputationStore::connect(&common).await.unwrap());
    let mixed_native = Arc::new(SpamReputationStore::connect(&common).await.unwrap());
    let initial = vec![
        (21, "native-rollout".to_string()),
        (25, "native-rollout".into()),
        (25, "pg-rollout".into()),
        (26, "pg-rollout".into()),
    ];
    let retracted = vec![
        (21, "native-rollout".to_string()),
        (25, "pg-rollout".into()),
        (26, "pg-rollout".into()),
    ];
    for (phase, expected) in [initial, retracted].into_iter().enumerate() {
        // First tick publishes both independent sources; their local
        // snapshots may legitimately see different intermediate unions.
        // On restart with the union fixed, both must converge immediately.
        for verify_local in [false, true] {
            let mut pg_workers = WorkerSupervisor::new();
            let mut native_workers = WorkerSupervisor::new();
            spawn_sync_worker(
                &mut pg_workers,
                Some(mixed_pg.clone()),
                pool.clone(),
                pg_config.clone(),
            );
            spawn_native_sync_worker(
                &mut native_workers,
                mixed_native.clone(),
                mixed.repo.clone(),
            );
            let observed = tokio::time::timeout(Duration::from_secs(12), async {
                loop {
                    let union = mixed_pg.active_decisions().await.unwrap();
                    if union == expected {
                        let p = pg_snapshot(&pool)
                            .await
                            .into_iter()
                            .map(|(id, s, _)| (id, s))
                            .collect::<Vec<_>>();
                        let n = mixed
                            .state()
                            .await
                            .into_iter()
                            .map(|(id, s, _)| (id, s))
                            .collect::<Vec<_>>();
                        if !verify_local || (p == expected && n == expected) {
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await;
            pg_workers.shutdown_and_drain().await;
            native_workers.shutdown_and_drain().await;
            observed.expect("mixed backend shared SQLite convergence");
            assert_eq!(mixed_native.active_decisions().await.unwrap(), expected);
        }
        if phase == 0 {
            mixed.db.connect().unwrap().execute("UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=-2001 AND telegram_user_id=25",()).await.unwrap();
        }
    }
}
