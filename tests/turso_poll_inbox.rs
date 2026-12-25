#![cfg(feature = "turso-ops")]
use serde_json::json;
use tg_ai_bot_teloxide::db::polls::inbox_store::{PollInbox, embedded};

async fn exercise(store: &mut impl PollInbox) {
    let keys = ["poll:synthetic".to_owned(), "option:-10:7".to_owned()];
    store
        .stage(&keys[0], 4, Some(12), json!({"n":4}))
        .await
        .unwrap();
    store
        .stage(&keys[1], 1, None, json!({"n":1}))
        .await
        .unwrap();
    store
        .stage(&keys[0], 1, Some(12), json!({"n":10}))
        .await
        .unwrap();
    store
        .stage(&keys[0], 4, Some(99), json!({"n":"duplicate"}))
        .await
        .unwrap();
    store
        .stage("poll:unrelated", 0, None, json!({"n":0}))
        .await
        .unwrap();
    let rows = store.pending(&keys).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.target.as_str(), r.seq))
            .collect::<Vec<_>>(),
        vec![
            ("option:-10:7", 1),
            ("poll:synthetic", 1),
            ("poll:synthetic", 4)
        ]
    );
    assert_eq!(rows[2].bot_id, Some(12));
    assert_eq!(rows[2].event, json!({"n":4}));
    assert!(rows.iter().all(|r| !r.expired));
    store.quarantine(&keys[1], 1).await.unwrap();
    store.consume(&keys[0], 1).await.unwrap();
    assert_eq!(store.pending(&keys).await.unwrap().len(), 1);
}

async fn open(path: &std::path::Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn embedded_reopen_transaction_and_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("polls.db");
    let keys = ["poll:synthetic".to_owned(), "option:-10:7".to_owned()];
    {
        let db = open(&path).await;
        let mut conn = db.connect().unwrap();
        embedded::init(&conn).await.unwrap();
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store =
            embedded::Transaction::new(&tx, chrono::DateTime::from_timestamp_millis(100).unwrap())
                .unwrap();
        exercise(&mut store).await;
        tx.commit().await.unwrap();

        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store =
            embedded::Transaction::new(&tx, chrono::DateTime::from_timestamp_millis(200).unwrap())
                .unwrap();
        store.consume(&keys[0], 4).await.unwrap();
        store.stage(&keys[1], 9, None, json!({})).await.unwrap();
        tx.rollback().await.unwrap();
    }
    {
        let db = open(&path).await;
        let mut conn = db.connect().unwrap();
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(
            &tx,
            chrono::DateTime::from_timestamp_millis(86_400_100).unwrap(),
        )
        .unwrap();
        let rows = store.pending(&keys).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, 4);
        assert!(rows[0].expired);
        store.consume(&keys[0], 4).await.unwrap();
        assert!(store.pending(&keys).await.unwrap().is_empty());
        // Quarantined and unrelated expired rows are reclaimed too.
        assert_eq!(store.prune_expired().await.unwrap(), 2);
        assert_eq!(store.prune_expired().await.unwrap(), 0);
        tx.commit().await.unwrap();
    }
}

// Intentionally requires explicit disposable local database test target.
// Creates a temporary relation, not the public production inbox.
#[tokio::test]
#[ignore = "run only against disposable PostgreSQL"]
async fn postgres_same_contract() {
    use sqlx::Connection;
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(
        "CREATE TEMP TABLE telegram_poll_inbox(
        target text not null, seq bigint not null, bot_id bigint, event jsonb not null,
        expires_at timestamptz not null default now()+interval '24 hours',
        rejected_at timestamptz, primary key(target,seq))",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let mut tx = conn.begin().await.unwrap();
    exercise(&mut *tx).await;
    tx.commit().await.unwrap();
    let keys = ["poll:synthetic".to_owned(), "option:-10:7".to_owned()];
    sqlx::query("update telegram_poll_inbox set expires_at=now()-interval '1 second'")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    let rows = tx.pending(&keys).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].seq, 4);
    assert!(rows[0].expired);
    tx.consume(&keys[0], 4).await.unwrap();
    assert_eq!(tx.prune_expired().await.unwrap(), 2);
    assert_eq!(tx.prune_expired().await.unwrap(), 0);
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn embedded_rejects_noncanonical_timestamp_schema() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir.path().join("wrong.db")).await;
    let conn = db.connect().unwrap();
    conn.execute(
        "CREATE TABLE telegram_poll_inbox (
        target TEXT NOT NULL, seq INTEGER NOT NULL, bot_id INTEGER, event TEXT NOT NULL,
        expires_at INTEGER NOT NULL, rejected_at INTEGER, PRIMARY KEY(target,seq))",
        (),
    )
    .await
    .unwrap();
    let err = embedded::init(&conn).await.unwrap_err();
    assert!(err.to_string().contains("incompatible poll inbox schema"));
}

#[tokio::test]
async fn embedded_rejects_noncanonical_imported_timestamp_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir.path().join("wrong-values.db")).await;
    let conn = db.connect().unwrap();
    embedded::init(&conn).await.unwrap();
    conn.execute("INSERT INTO telegram_poll_inbox(target,seq,event,expires_at) VALUES('poll:synthetic',1,'{}','2026-01-01 01:00:00+01:00')", ()).await.unwrap();
    let err = embedded::init(&conn).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("invalid imported poll inbox timestamp")
    );
}
