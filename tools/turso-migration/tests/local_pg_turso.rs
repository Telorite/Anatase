//! Local disposable PostgreSQL -> local embedded Turso integration proof.
//!
//! This test is intentionally ignored in ordinary runs because it needs a
//! disposable local PostgreSQL database. Run it through
//! `tools/turso-migration/run-local-test.sh`, which creates a dedicated
//! synthetic database in the repository's local dev PostgreSQL container.
//! It never uses production credentials or data.

use anatase_turso_migration::{
    audit_live, audit_snapshot_data, export_snapshot, import_snapshot, install_capture,
    replay_changes, ImportOptions, ReplayOptions,
};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Row};
use std::collections::BTreeMap;
use turso::Value;

const TABLES: [&str; 7] = [
    "telegram_chats",
    "telegram_users",
    "telegram_messages",
    "telegram_chat_users",
    "pk_parent",
    "pk_child",
    "employees",
];

fn pg_url() -> String {
    std::env::var("ANATASE_TURSO_A_TEST_DATABASE_URL").expect(
        "ANATASE_TURSO_A_TEST_DATABASE_URL must point at a disposable local PostgreSQL database",
    )
}

fn table_names() -> Vec<String> {
    TABLES.iter().map(|s| s.to_string()).collect()
}

async fn exec(conn: &mut PgConnection, sql: &'static str) {
    sqlx::raw_sql(sql)
        .execute(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {sql}\n{e:?}"));
}

async fn setup(conn: &mut PgConnection) {
    exec(
        conn,
        "DROP SCHEMA IF EXISTS turso_migration_capture CASCADE",
    )
    .await;
    exec(
        conn,
        "DROP TABLE IF EXISTS pk_child, pk_parent, employees, telegram_chat_users, telegram_messages, telegram_users, telegram_chats CASCADE",
    ).await;
    exec(
        conn,
        r#"
        CREATE TABLE telegram_users (
            id bigint PRIMARY KEY,
            telegram_user_id bigint NOT NULL UNIQUE,
            username text,
            is_admin boolean NOT NULL DEFAULT false,
            payload jsonb NOT NULL DEFAULT '{}'::jsonb,
            avatar bytea,
            created_at timestamptz NOT NULL DEFAULT timestamptz '2026-01-01T00:00:00Z'
        );
        CREATE TABLE telegram_chats (
            id bigint PRIMARY KEY,
            telegram_chat_id bigint NOT NULL UNIQUE,
            title text,
            kind text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT timestamptz '2026-01-01T00:00:00Z'
        );
        CREATE TABLE telegram_messages (
            id bigint PRIMARY KEY,
            chat_id bigint NOT NULL REFERENCES telegram_chats(id),
            message_id integer NOT NULL,
            user_id bigint REFERENCES telegram_users(id),
            text text,
            reply_to_message_id integer,
            raw_json jsonb NOT NULL DEFAULT '{}'::jsonb,
            created_at timestamptz NOT NULL DEFAULT timestamptz '2026-01-01T00:00:00Z',
            UNIQUE (chat_id, message_id)
        );
        CREATE TABLE telegram_chat_users (
            chat_id bigint NOT NULL REFERENCES telegram_chats(id),
            telegram_user_id bigint NOT NULL REFERENCES telegram_users(telegram_user_id),
            message_count bigint NOT NULL DEFAULT 0,
            PRIMARY KEY (chat_id, telegram_user_id)
        );
        CREATE TABLE pk_parent (
            id bigint PRIMARY KEY,
            name text
        );
        CREATE TABLE pk_child (
            id bigint PRIMARY KEY,
            parent_id bigint NOT NULL REFERENCES pk_parent(id) ON UPDATE CASCADE,
            label text
        );
        CREATE TABLE employees (
            id bigint PRIMARY KEY,
            manager_id bigint REFERENCES employees(id),
            name text
        );
        "#,
    )
    .await;
    exec(
        conn,
        r#"
        INSERT INTO telegram_users (id, telegram_user_id, username, is_admin, payload, avatar) VALUES
            (1, 111, 'alice', true, '{"role":"admin"}'::jsonb, decode('00ff', 'hex')),
            (2, 222, 'bob', false, '{}'::jsonb, NULL);
        INSERT INTO telegram_chats (id, telegram_chat_id, title, kind) VALUES
            (10, -100123, 'Synthetic Group', 'supergroup'),
            (20, 42, 'Alice DM', 'private');
        INSERT INTO telegram_messages (id, chat_id, message_id, user_id, text, raw_json) VALUES
            (1000, 10, 1, 2, 'hello', '{"entities":[]}'::jsonb),
            (1001, 10, 2, 1, 'root', '{}'::jsonb),
            (1002, 20, 1, 2, 'dm', '{}'::jsonb);
        INSERT INTO telegram_chat_users (chat_id, telegram_user_id, message_count) VALUES
            (10, 222, 1),
            (10, 111, 1),
            (20, 111, 0);
        INSERT INTO employees (id, manager_id, name) VALUES
            (1, 2, 'worker'),
            (2, NULL, 'boss');
        "#,
    ).await;
}

fn turso_path() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "anatase-turso-a-test-{}-{}.db",
        std::process::id(),
        nanos
    ));
    let _ = std::fs::remove_file(&path);
    path.to_string_lossy().into_owned()
}

async fn turso_query_text_int_pairs(path: &str, sql: &str) -> BTreeMap<i64, String> {
    let db = turso::Builder::new_local(path).build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn.query(sql, ()).await.unwrap();
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let id = match row.get_value(0).unwrap() {
            Value::Integer(v) => v,
            other => panic!("expected integer id, got {other:?}"),
        };
        let text = match row.get_value(1).unwrap() {
            Value::Text(s) => s,
            Value::Null => String::new(),
            other => panic!("expected text, got {other:?}"),
        };
        out.insert(id, text);
    }
    out
}

#[tokio::test]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-local-test.sh"]
async fn snapshot_import_replay_resume_and_parity_on_local_pg_and_turso() {
    let url = pg_url();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    setup(&mut conn).await;
    install_capture(&url, "public", &table_names())
        .await
        .unwrap();

    // Race at the snapshot boundary: a writer transaction that already
    // entered a captured table holds the capture advisory lock. The
    // exporter must wait for it, so the committed change is inside the
    // snapshot/watermark rather than lost between snapshot and replay.
    exec(&mut conn, "BEGIN").await;
    exec(
        &mut conn,
        "UPDATE telegram_users SET username = 'blocked-writer' WHERE id = 2",
    )
    .await;
    let export_url = url.clone();
    let export_tables = table_names();
    let export_task =
        tokio::spawn(async move { export_snapshot(&export_url, "public", &export_tables).await });
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    exec(&mut conn, "COMMIT").await;

    let snapshot = export_task.await.unwrap().unwrap();
    assert!(snapshot.header.watermark_change_seq >= 1);
    let snap_users = snapshot.rows_by_table.get("telegram_users").unwrap();
    // The exporter waited for the blocked writer, so its committed change
    // is included in the snapshot at the watermark.
    assert!(snap_users.iter().any(|r| {
        r.values
            .get("username")
            .is_some_and(|v| matches!(v, anatase_turso_migration::LogicalValue::Text(s) if s == "blocked-writer"))
    }));

    // Changes after the snapshot watermark: PG remains the only writer.
    exec(
        &mut conn,
        "UPDATE telegram_users SET username = 'robert' WHERE telegram_user_id = 222",
    )
    .await;
    exec(&mut conn, "DELETE FROM telegram_messages WHERE id = 1000").await;
    exec(
        &mut conn,
        "UPDATE telegram_chat_users SET message_count = 9 WHERE chat_id = 10 AND telegram_user_id = 222",
    ).await;
    exec(
        &mut conn,
        "DELETE FROM telegram_chat_users WHERE chat_id = 20 AND telegram_user_id = 111",
    )
    .await;
    exec(
        &mut conn,
        "INSERT INTO telegram_messages (id, chat_id, message_id, user_id, text) VALUES (1003, 10, 3, 2, 'after-snapshot')",
    ).await;
    // PK change with ON UPDATE CASCADE: parent and child updates are
    // separate captured changes and must commit together in Turso.
    exec(
        &mut conn,
        "INSERT INTO pk_parent (id, name) VALUES (1, 'p')",
    )
    .await;
    exec(
        &mut conn,
        "INSERT INTO pk_child (id, parent_id, label) VALUES (10, 1, 'c')",
    )
    .await;
    exec(&mut conn, "UPDATE pk_parent SET id = 2 WHERE id = 1").await;
    // Plain PK move for a childless row.
    exec(
        &mut conn,
        "INSERT INTO telegram_users (id, telegram_user_id, username) VALUES (3, 333, 'pkchange')",
    )
    .await;
    exec(&mut conn, "UPDATE telegram_users SET id = 33 WHERE id = 3").await;
    // Writer-session TZ differs from the exporter session (UTC): the
    // timestamptz/jsonb replay path must canonicalize to the same UTC
    // instant and sorted JSON keys as a fresh snapshot.
    let mut tz_conn = PgConnection::connect(&url).await.unwrap();
    exec(&mut tz_conn, "SET TIME ZONE 'America/New_York'").await;
    exec(
        &mut tz_conn,
        "UPDATE telegram_users SET payload = '{\"b\":1,\"a\":2}'::jsonb, created_at = timestamptz '2026-01-02 00:00:00+00' WHERE id = 2",
    ).await;

    let path = turso_path();

    // Fully interrupted snapshot import: one batch commits, then resume.
    let interrupted = import_snapshot(
        &snapshot,
        &path,
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: Some(1),
        },
    )
    .await;
    assert!(
        interrupted.is_err(),
        "fault injection must interrupt import"
    );
    let partial_audit = audit_snapshot_data(&snapshot, &path).await.unwrap();
    assert!(
        !partial_audit.ok,
        "one-batch import must not audit as complete"
    );
    assert!(
        partial_audit
            .tables
            .iter()
            .any(|t| t.turso_rows < t.snapshot_rows),
        "partial import should leave at least one table incomplete: {partial_audit:?}"
    );

    import_snapshot(
        &snapshot,
        &path,
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: None,
        },
    )
    .await
    .unwrap();
    let snapshot_audit = audit_snapshot_data(&snapshot, &path).await.unwrap();
    assert!(
        snapshot_audit.ok,
        "snapshot audit must pass after resume: {snapshot_audit:?}"
    );

    // Replay is resumable and idempotent.
    let interrupted_replay = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 2,
            fail_after_changes: Some(1),
        },
    )
    .await;
    assert!(
        interrupted_replay.is_err(),
        "fault injection must interrupt replay"
    );
    let replayed = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 2,
            fail_after_changes: None,
        },
    )
    .await
    .unwrap();
    assert!(replayed.changes_applied >= 1);
    let replay_again = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 2,
            fail_after_changes: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(replay_again.changes_applied, 0, "replay must be idempotent");

    // Post-replay parity is checked against PG at head, not the snapshot.
    let live_audit = audit_live(&url, &snapshot, &path).await.unwrap();
    assert!(
        live_audit.ok,
        "live audit must pass after replay: {live_audit:?}"
    );

    // Independent literal oracle over Turso after replay.
    let turso_users =
        turso_query_text_int_pairs(&path, "SELECT id, username FROM telegram_users ORDER BY id")
            .await;
    assert_eq!(
        turso_users,
        BTreeMap::from([
            (1, "alice".to_string()),
            (2, "robert".to_string()),
            (33, "pkchange".to_string())
        ])
    );
    let turso_messages =
        turso_query_text_int_pairs(&path, "SELECT id, text FROM telegram_messages ORDER BY id")
            .await;
    assert_eq!(
        turso_messages,
        BTreeMap::from([
            (1001, "root".to_string()),
            (1002, "dm".to_string()),
            (1003, "after-snapshot".to_string())
        ])
    );

    // Counts agree with PG for the same post-replay state.
    let pg_user_count: i64 = sqlx::query("SELECT count(*)::bigint FROM telegram_users")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get(0)
        .unwrap();
    let pg_message_count: i64 = sqlx::query("SELECT count(*)::bigint FROM telegram_messages")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get(0)
        .unwrap();
    let turso_employees =
        turso_query_text_int_pairs(&path, "SELECT id, name FROM employees ORDER BY id").await;
    assert_eq!(
        turso_employees,
        BTreeMap::from([(1, "worker".to_string()), (2, "boss".to_string())])
    );
    let turso_pk_child = turso_query_text_int_pairs(
        &path,
        "SELECT id, CAST(parent_id AS TEXT) FROM pk_child ORDER BY id",
    )
    .await;
    assert_eq!(turso_pk_child, BTreeMap::from([(10, "2".to_string())]));
    let turso_user2_meta = turso_query_text_int_pairs(
        &path,
        "SELECT id, payload || '|' || created_at FROM telegram_users WHERE id = 2",
    )
    .await;
    assert_eq!(
        turso_user2_meta,
        BTreeMap::from([(2, "{\"a\":2,\"b\":1}|2026-01-02 00:00:00+00:00".to_string())])
    );
    assert_eq!(pg_user_count, 3);
    assert_eq!(pg_message_count, 3);

    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let turso = db.connect().unwrap();
    let mut fk = turso.query("PRAGMA foreign_key_check", ()).await.unwrap();
    assert!(fk.next().await.unwrap().is_none(), "FK check must be clean");

    let mut tomb = turso
        .query(
            "SELECT table_name, pk_json FROM _turso_migration_tombstones ORDER BY table_name, pk_json",
            (),
        )
        .await
        .unwrap();
    let mut tombstones = Vec::new();
    while let Some(row) = tomb.next().await.unwrap() {
        let table = match row.get_value(0).unwrap() {
            Value::Text(s) => s,
            other => panic!("tombstone table unexpected {other:?}"),
        };
        let pk = match row.get_value(1).unwrap() {
            Value::Text(s) => s,
            other => panic!("tombstone pk unexpected {other:?}"),
        };
        tombstones.push((table, pk));
    }
    assert!(tombstones.iter().any(
        |(t, pk)| t == "telegram_messages" && pk.contains("\"id\":{\"k\":\"int\",\"v\":1000}")
    ));
    assert!(tombstones.iter().any(|(t, pk)| {
        t == "telegram_chat_users"
            && pk.contains("\"chat_id\":{\"k\":\"int\",\"v\":20}")
            && pk.contains("\"telegram_user_id\":{\"k\":\"int\",\"v\":111}")
    }));
    assert!(
        tombstones
            .iter()
            .any(|(t, pk)| t == "telegram_users" && pk.contains("\"id\":{\"k\":\"int\",\"v\":3}")),
        "PK move must tombstone the old id: {tombstones:?}"
    );

    let _ = std::fs::remove_file(&path);
}
