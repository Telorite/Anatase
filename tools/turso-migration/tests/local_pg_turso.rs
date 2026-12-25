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

async fn wait_for_pg_activity(conn: &mut PgConnection, app: &str, replay: bool) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let observed: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND \
                 CASE WHEN $2 THEN state = 'idle in transaction' AND query LIKE '%FROM turso_migration_capture.change_log%' \
                      ELSE wait_event_type = 'Lock' AND wait_event = 'advisory' END)",
            )
            .bind(app)
            .bind(replay)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
            if observed {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fixture did not reach expected checkpoint for {app}"));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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

    // Two FK-consistent changes in one source transaction, spanning
    // pages of size one. The next source transaction must remain unapplied.
    exec(
        &mut conn,
        "BEGIN; UPDATE telegram_users SET username='paired-alice' WHERE id=1;",
    )
    .await;
    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        let mut writer = PgConnection::connect(&writer_url).await.unwrap();
        exec(
            &mut writer,
            "SET application_name = 'anatase_capture_second_writer'",
        )
        .await;
        // A distinct source row avoids any row-lock overlap; only the
        // advisory capture lock can block this write.
        exec(
            &mut writer,
            "UPDATE employees SET name = 'concurrent-worker' WHERE id=1",
        )
        .await;
    });
    let mut observer = PgConnection::connect(&url).await.unwrap();
    wait_for_pg_activity(&mut observer, "anatase_capture_second_writer", false).await;
    exec(
        &mut conn,
        "UPDATE telegram_users SET username='paired-bob' WHERE id=2; COMMIT;",
    )
    .await;
    writer.await.unwrap();
    let logged = anatase_turso_migration::fetch_changes(
        &url,
        "public",
        &table_names(),
        snapshot.header.watermark_change_seq,
        5,
    )
    .await
    .unwrap();
    assert_eq!(logged.len(), 3);
    assert_eq!(
        logged
            .iter()
            .map(|row| row.table.as_str())
            .collect::<Vec<_>>(),
        ["telegram_users", "telegram_users", "employees"]
    );
    assert_eq!(logged[0].txid, logged[1].txid);
    assert_ne!(logged[1].txid, logged[2].txid);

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

    // A snapshot can have a valid header while the row body is truncated.
    // Even an internally consistent different body must not resume a claimed shadow.
    let mut changed = snapshot.clone();
    changed
        .rows_by_table
        .get_mut("telegram_messages")
        .unwrap()
        .pop()
        .unwrap();
    let forbidden_path = turso_path();
    let opts = ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    };
    assert!(import_snapshot(&changed, &forbidden_path, &opts)
        .await
        .unwrap_err()
        .to_string()
        .contains("checksum mismatch"));
    assert!(!std::path::Path::new(&forbidden_path).exists());
    changed.header.rows_sha256 = anatase_turso_migration::model::compute_rows_sha256(
        &changed.header.tables,
        &changed.rows_by_table,
    );
    let snapshot_file = format!("{}.jsonl", turso_path());
    anatase_turso_migration::write_snapshot_file(&snapshot, &snapshot_file).unwrap();
    assert_eq!(
        anatase_turso_migration::read_snapshot_file(&snapshot_file).unwrap(),
        snapshot
    );
    let initial_file = std::fs::read_to_string(&snapshot_file).unwrap();
    let mut lines = initial_file.lines();
    let mut header: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    header["rows_sha256"] = serde_json::Value::String(String::new());
    let modified = format!("{}\n{}", header, lines.collect::<Vec<_>>().join("\n"));
    std::fs::write(&snapshot_file, modified).unwrap();
    assert!(anatase_turso_migration::read_snapshot_file(&snapshot_file).is_err());
    let cli = std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
        .args([
            "import",
            "--snapshot",
            &snapshot_file,
            "--turso-path",
            &forbidden_path,
        ])
        .output()
        .unwrap();
    assert!(!cli.status.success());
    assert!(String::from_utf8_lossy(&cli.stderr).contains("checksum mismatch"));
    assert!(!std::path::Path::new(&forbidden_path).exists());
    std::fs::remove_file(&snapshot_file).unwrap();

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
    assert!(import_snapshot(&changed, &path, &opts)
        .await
        .unwrap_err()
        .to_string()
        .contains("checksum"));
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

    let incomplete = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None,
        },
    )
    .await
    .unwrap_err();
    assert!(
        incomplete.to_string().contains("complete import"),
        "{incomplete:#}"
    );

    let mut legacy = snapshot.clone();
    legacy.header.format = "anatase-turso-snapshot-v1".into();
    let legacy_error = import_snapshot(
        &legacy,
        &path,
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: None,
        },
    )
    .await
    .unwrap_err();
    assert!(
        legacy_error
            .to_string()
            .contains("unsupported snapshot format"),
        "{legacy_error:#}"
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
    assert!(replay_changes(
        &url,
        &changed,
        &path,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None
        }
    )
    .await
    .is_err());
    assert!(audit_live(&url, &changed, &path).await.is_err());
    let snapshot_audit = audit_snapshot_data(&snapshot, &path).await.unwrap();
    assert!(
        snapshot_audit.ok,
        "snapshot audit must pass after resume: {snapshot_audit:?}"
    );
    let missing_marker_db = turso::Builder::new_local(&path).build().await.unwrap();
    let missing_marker_conn = missing_marker_db.connect().unwrap();
    missing_marker_conn
        .execute(
            "DELETE FROM _turso_migration_meta WHERE key='snapshot_import_complete'",
            (),
        )
        .await
        .unwrap();
    assert!(!audit_snapshot_data(&snapshot, &path).await.unwrap().ok);
    drop(missing_marker_conn);
    drop(missing_marker_db);
    import_snapshot(&snapshot, &path, &opts).await.unwrap();
    assert!(audit_snapshot_data(&snapshot, &path).await.unwrap().ok);

    // Replay is resumable and idempotent.
    let interrupted_replay = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: Some(1),
        },
    )
    .await;
    assert!(
        interrupted_replay.is_err(),
        "fault injection must interrupt replay"
    );
    assert!(
        interrupted_replay
            .unwrap_err()
            .to_string()
            .contains("after 2 applied changes"),
        "fault injection must occur after the whole first source transaction"
    );
    let checkpoint_users =
        turso_query_text_int_pairs(&path, "SELECT id, username FROM telegram_users ORDER BY id")
            .await;
    assert_eq!(
        checkpoint_users,
        BTreeMap::from([
            (1, "paired-alice".to_string()),
            (2, "paired-bob".to_string()),
        ])
    );
    assert!(
        !audit_live(&url, &snapshot, &path).await.unwrap().ok,
        "the checkpoint must still lag the later source transactions"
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
            (1, "paired-alice".to_string()),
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
        BTreeMap::from([
            (1, "concurrent-worker".to_string()),
            (2, "boss".to_string())
        ])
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

    drop(tomb);
    drop(fk);
    drop(turso);
    drop(db);

    // Every selected table must be guarded; verify the source itself
    // rejects plain and cascading TRUNCATE, not merely a later parity audit.
    for sql in [
        "TRUNCATE telegram_messages",
        "TRUNCATE telegram_chats CASCADE",
    ] {
        let rejected = sqlx::raw_sql(sql).execute(&mut conn).await.unwrap_err();
        assert_eq!(
            rejected
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("0A000")
        );
        assert!(
            rejected.to_string().contains("TRUNCATE is unsupported"),
            "{rejected:#}"
        );
    }
    assert!(audit_live(&url, &snapshot, &path).await.unwrap().ok);

    // Hold the target writer lock so the replay has a PG checkpoint
    // but cannot yet apply the queued change. A distinct PG writer
    // commits another event after that checkpoint; it must be left
    // for the next replay rather than extending this run in flight.
    exec(
        &mut conn,
        "UPDATE employees SET name='first-checkpoint' WHERE id=1",
    )
    .await;
    let held_db = turso::Builder::new_local(&path).build().await.unwrap();
    let held = held_db.connect().unwrap();
    held.execute_batch("BEGIN IMMEDIATE").await.unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let replay_url = format!("{url}{sep}application_name=anatase_pinned_replay");
    let pinned_snapshot = snapshot.clone();
    let pinned_path = path.clone();
    let pinned_run = tokio::spawn(async move {
        replay_changes(
            &replay_url,
            &pinned_snapshot,
            &pinned_path,
            &ReplayOptions {
                batch_size: 1,
                fail_after_changes: None,
            },
        )
        .await
    });
    wait_for_pg_activity(&mut observer, "anatase_pinned_replay", true).await;
    exec(
        &mut observer,
        "UPDATE employees SET name='late-checkpoint' WHERE id=1",
    )
    .await;
    held.execute_batch("ROLLBACK").await.unwrap();
    drop(held);
    drop(held_db);
    let pinned = pinned_run.await.unwrap().unwrap();
    assert_eq!(pinned.changes_applied, 1);
    let pinned_employees =
        turso_query_text_int_pairs(&path, "SELECT id, name FROM employees WHERE id=1").await;
    assert_eq!(
        pinned_employees,
        BTreeMap::from([(1, "first-checkpoint".into())])
    );
    let next = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(next.from_seq, pinned.to_seq);
    assert_eq!(next.changes_applied, 1);
    assert!(audit_live(&url, &snapshot, &path).await.unwrap().ok);

    exec(
        &mut conn,
        "ALTER TABLE telegram_messages DISABLE TRIGGER turso_migration_reject_truncate",
    )
    .await;
    let missing_guard = replay_changes(
        &url,
        &snapshot,
        &path,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None,
        },
    )
    .await
    .unwrap_err();
    assert!(
        missing_guard.to_string().contains("telegram_messages"),
        "{missing_guard:#}"
    );
    let missing_export = export_snapshot(&url, "public", &table_names())
        .await
        .unwrap_err();
    assert!(
        missing_export.to_string().contains("telegram_messages"),
        "{missing_export:#}"
    );

    exec(
        &mut conn,
        "CREATE TABLE partitioned_fixture (id bigint PRIMARY KEY) PARTITION BY RANGE (id); \
         CREATE TABLE leaf_fixture PARTITION OF partitioned_fixture FOR VALUES FROM (0) TO (10); \
         CREATE TABLE inherited_fixture (id bigint PRIMARY KEY); \
         CREATE TABLE inheritor_fixture () INHERITS (inherited_fixture);",
    )
    .await;
    for table in [
        "partitioned_fixture",
        "leaf_fixture",
        "inherited_fixture",
        "inheritor_fixture",
    ] {
        let rejected = install_capture(&url, "public", &[table.to_string()])
            .await
            .unwrap_err();
        assert!(
            rejected
                .to_string()
                .contains("ordinary tables without inheritance"),
            "{rejected:#}"
        );
    }

    let _ = std::fs::remove_file(&path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn quiesced_sequence_manifest_preserves_allocation_state_and_rejects_drift() {
    use anatase_turso_migration::sequences::{
        audit_sequence_manifest, capture_sequence_manifest, read_sequence_manifest,
        write_sequence_manifest,
    };
    let url = pg_url();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut conn,
        r#"
        DROP SCHEMA IF EXISTS seq_fixture CASCADE;
        CREATE SCHEMA seq_fixture;
        CREATE TABLE seq_fixture.serial_rows(
            id bigserial PRIMARY KEY, label text NOT NULL
        );
        CREATE TABLE seq_fixture.identity_rows(
            id bigint GENERATED ALWAYS AS IDENTITY
                (START WITH 20 INCREMENT BY 3 MINVALUE 5 MAXVALUE 200 CACHE 5 CYCLE) PRIMARY KEY,
            label text NOT NULL
        );
        CREATE TABLE seq_fixture.descending_rows(
            id integer GENERATED BY DEFAULT AS IDENTITY
                (START WITH -4 INCREMENT BY -2 MINVALUE -100 MAXVALUE -2 NO CYCLE) PRIMARY KEY
        );
        CREATE TABLE seq_fixture.not_selected(id serial PRIMARY KEY);
        CREATE SEQUENCE seq_fixture.unowned_seq;
        CREATE TABLE seq_fixture.manual_owned(id bigint PRIMARY KEY);
        CREATE SEQUENCE seq_fixture.manual_allocator AS bigint
            START WITH 90 MINVALUE 1 MAXVALUE 1000 OWNED BY seq_fixture.manual_owned.id;
        "#,
    )
    .await;
    let tables: Vec<String> = [
        "serial_rows",
        "identity_rows",
        "descending_rows",
        "manual_owned",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    install_capture(&url, "seq_fixture", &tables).await.unwrap();
    exec(
        &mut conn,
        r#"
        INSERT INTO seq_fixture.serial_rows(label) VALUES ('keep'),('delete');
        DELETE FROM seq_fixture.serial_rows WHERE id=2;
        "#,
    )
    .await;
    // PostgreSQL groups a multi-statement simple query in an implicit
    // transaction; use distinct protocol calls to commit the initial
    // rows before the deliberately rolled-back allocation.
    exec(&mut conn, "BEGIN").await;
    exec(
        &mut conn,
        "INSERT INTO seq_fixture.serial_rows(label) VALUES ('rollback')",
    )
    .await;
    exec(&mut conn, "ROLLBACK").await;
    exec(
        &mut conn,
        "INSERT INTO seq_fixture.identity_rows(label) VALUES ('cached')",
    )
    .await;
    let max_id: i64 = sqlx::query_scalar("SELECT max(id) FROM seq_fixture.serial_rows")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(max_id, 1);
    // Drop the sequence allocation session so its cached reservations
    // are abandoned before the operator's asserted quiescence.
    drop(conn);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let snapshot = export_snapshot(&url, "seq_fixture", &tables).await.unwrap();
    // False quiescence assertion rejects even an unreachable URL before I/O.
    assert!(capture_sequence_manifest("not-a-url", &snapshot, false)
        .await
        .unwrap_err()
        .to_string()
        .contains("quiesced"));
    let manifest = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    let e = &manifest.evidence;
    assert!(!e.writable_target_supported);
    assert_eq!(e.snapshot_id, snapshot.header.snapshot_id);
    assert_eq!(e.snapshot_rows_sha256, snapshot.header.rows_sha256);
    assert_eq!(e.watermark_change_seq, snapshot.header.watermark_change_seq);
    assert_eq!(e.sequences.len(), 4);
    let serial = e
        .sequences
        .iter()
        .find(|s| s.table_name == "serial_rows")
        .unwrap();
    assert_eq!(
        (
            serial.ownership.as_str(),
            serial.identity.as_str(),
            serial.last_value,
            serial.is_called
        ),
        ("a", "", 3, true)
    );
    assert_eq!(
        (
            serial.start,
            serial.minimum,
            serial.maximum,
            serial.increment,
            serial.cache,
            serial.cycle
        ),
        (1, 1, i64::MAX, 1, 1, false)
    );
    let identity = e
        .sequences
        .iter()
        .find(|s| s.table_name == "identity_rows")
        .unwrap();
    assert_eq!(
        (identity.ownership.as_str(), identity.identity.as_str()),
        ("i", "a")
    );
    assert_eq!(
        (
            identity.start,
            identity.minimum,
            identity.maximum,
            identity.increment,
            identity.cache,
            identity.cycle,
            identity.last_value,
            identity.is_called
        ),
        (20, 5, 200, 3, 5, true, 32, true)
    );
    let descending = e
        .sequences
        .iter()
        .find(|s| s.table_name == "descending_rows")
        .unwrap();
    assert_eq!(
        (
            descending.ownership.as_str(),
            descending.identity.as_str(),
            descending.data_type.as_str()
        ),
        ("i", "d", "integer")
    );
    assert_eq!(
        (
            descending.start,
            descending.minimum,
            descending.maximum,
            descending.increment,
            descending.last_value,
            descending.is_called
        ),
        (-4, -100, -2, -2, -4, false)
    );
    let owned = e
        .sequences
        .iter()
        .find(|s| s.table_name == "manual_owned")
        .unwrap();
    assert_eq!(
        (
            owned.sequence_name.as_str(),
            owned.ownership.as_str(),
            owned.last_value,
            owned.is_called
        ),
        ("manual_allocator", "a", 90, false)
    );
    audit_sequence_manifest(&url, &snapshot, &manifest, true)
        .await
        .unwrap();

    let manifest_file = format!("{}.sequences.json", turso_path());
    write_sequence_manifest(&manifest, &manifest_file).unwrap();
    assert_eq!(read_sequence_manifest(&manifest_file).unwrap(), manifest);
    assert!(write_sequence_manifest(&manifest, &manifest_file).is_err());
    let snap_file = format!("{}.jsonl", turso_path());
    anatase_turso_migration::write_snapshot_file(&snapshot, &snap_file).unwrap();
    let cli_file = format!("{}.sequences.json", turso_path());
    let cli = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .env("DATABASE_URL", &url)
            .args(args)
            .output()
            .unwrap()
    };
    let out = cli(&[
        "capture-sequences",
        "--snapshot",
        &snap_file,
        "--source-quiesced",
        "true",
        "--out",
        &cli_file,
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(read_sequence_manifest(&cli_file).unwrap(), manifest);
    let out = cli(&[
        "audit-sequences",
        "--snapshot",
        &snap_file,
        "--source-quiesced",
        "true",
        "--manifest",
        &cli_file,
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Sequence allocation advances even without changes to the row
    // snapshot or capture watermark. A previously captured manifest must fail audit.
    exec(
        &mut conn,
        "SELECT nextval('seq_fixture.serial_rows_id_seq')",
    )
    .await;
    let current_snapshot = export_snapshot(&url, "seq_fixture", &tables).await.unwrap();
    assert_eq!(
        current_snapshot.header.rows_sha256,
        snapshot.header.rows_sha256
    );
    assert_eq!(
        current_snapshot.header.watermark_change_seq,
        snapshot.header.watermark_change_seq
    );
    assert!(audit_sequence_manifest(&url, &snapshot, &manifest, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("differs"));
    let updated = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    assert_eq!(
        updated
            .evidence
            .sequences
            .iter()
            .find(|s| s.table_name == "serial_rows")
            .unwrap()
            .last_value,
        4
    );

    // DDL metadata changes must also invalidate the source evidence, even
    // when the logical table schema and rows have not changed.
    exec(
        &mut conn,
        "ALTER SEQUENCE seq_fixture.serial_rows_id_seq CACHE 2",
    )
    .await;
    assert!(audit_sequence_manifest(&url, &snapshot, &updated, true)
        .await
        .is_err());
    exec(
        &mut conn,
        "UPDATE seq_fixture.serial_rows SET label='changed' WHERE id=1",
    )
    .await;
    assert!(capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("snapshot"));
    let mut corrupt = manifest.clone();
    corrupt.evidence.sequences[0].last_value += 1;
    assert!(corrupt.validate().is_err());
    for path in [manifest_file, snap_file, cli_file] {
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn wal_id_floor_rehearsal_preserves_committed_high_water_but_not_pg_rollback() {
    use anatase_turso_migration::{
        id_floor::seed_wal_id_floors, sequences::capture_sequence_manifest,
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg, r#"
        DROP SCHEMA IF EXISTS floor_fixture CASCADE;
        CREATE SCHEMA floor_fixture;
        CREATE TABLE floor_fixture.alpha_rows(id bigserial PRIMARY KEY, label text NOT NULL);
        CREATE TABLE floor_fixture.beta_rows(id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, label text NOT NULL);
        CREATE TABLE floor_fixture.gamma_rows(id bigserial PRIMARY KEY, label text NOT NULL);
        CREATE TABLE floor_fixture.composite_rows(observation_id bigint GENERATED BY DEFAULT AS IDENTITY, owner_id bigint NOT NULL, snapshot_key text NOT NULL, PRIMARY KEY(owner_id,snapshot_key));
        CREATE TABLE floor_fixture.step_rows(id bigint GENERATED BY DEFAULT AS IDENTITY(INCREMENT BY 2 CYCLE) PRIMARY KEY);
        CREATE TABLE floor_fixture.always_rows(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY);
        CREATE TABLE floor_fixture.owned_only(id bigint PRIMARY KEY);
        CREATE SEQUENCE floor_fixture.owned_only_alloc OWNED BY floor_fixture.owned_only.id;
        CREATE TABLE floor_fixture.small_rows(id serial PRIMARY KEY);
        CREATE TABLE floor_fixture.exhausted_rows(id bigserial PRIMARY KEY);
        SELECT setval('floor_fixture.exhausted_rows_id_seq',9223372036854775807,true);
    "#).await;
    let tables = vec!["alpha_rows".into(), "beta_rows".into(), "gamma_rows".into()];
    install_capture(&url, "floor_fixture", &tables)
        .await
        .unwrap();
    exec(&mut pg, "INSERT INTO floor_fixture.alpha_rows(label) VALUES ('keep'),('remove'); DELETE FROM floor_fixture.alpha_rows WHERE id=2").await;
    exec(&mut pg, "BEGIN").await;
    exec(
        &mut pg,
        "INSERT INTO floor_fixture.alpha_rows(label) VALUES ('rolled back')",
    )
    .await;
    exec(&mut pg, "ROLLBACK").await;
    exec(
        &mut pg,
        "INSERT INTO floor_fixture.beta_rows(id,label) VALUES (50,'explicit')",
    )
    .await;
    let snapshot = export_snapshot(&url, "floor_fixture", &tables)
        .await
        .unwrap();
    let manifest = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    let source_alpha = manifest
        .evidence
        .sequences
        .iter()
        .find(|s| s.table_name == "alpha_rows")
        .unwrap();
    assert!(source_alpha.default_is_owned_nextval);
    assert_eq!(source_alpha.last_value, 3);
    let source_beta = manifest
        .evidence
        .sequences
        .iter()
        .find(|s| s.table_name == "beta_rows")
        .unwrap();
    assert_eq!(
        (
            source_beta.identity.as_str(),
            source_beta.last_value,
            source_beta.is_called
        ),
        ("d", 1, false)
    );

    async fn floor_value(conn: &turso::Connection, table: &str) -> i64 {
        let mut rows = conn
            .query("SELECT seq FROM sqlite_sequence WHERE name=?1", (table,))
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let Value::Integer(n) = row.get_value(0).unwrap() else {
            panic!("unexpected seq type")
        };
        assert!(rows.next().await.unwrap().is_none());
        n
    }
    async fn one_i64(conn: &turso::Connection, sql: &str) -> i64 {
        let mut rows = conn.query(sql, ()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let Value::Integer(n) = row.get_value(0).unwrap() else {
            panic!("unexpected allocation type")
        };
        assert!(rows.next().await.unwrap().is_none());
        n
    }

    // Generic read-model import is explicitly not a writable schema,
    // even if its keys/rows are identical to the final snapshot.
    let generic = turso_path();
    import_snapshot(
        &snapshot,
        &generic,
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: None,
        },
    )
    .await
    .unwrap();
    assert!(seed_wal_id_floors(&snapshot, &manifest, &generic, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("generic migration shadow"));

    // An incompatible second table must prevent any update of the first.
    // The string literal mentions AUTOINCREMENT but is not a PK constraint.
    let bad = turso_path();
    let bad_db = turso::Builder::new_local(&bad).build().await.unwrap();
    let bad_conn = bad_db.connect().unwrap();
    bad_conn
        .execute_batch(
            "CREATE TABLE alpha_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       CREATE TABLE beta_rows(id INTEGER PRIMARY KEY,label TEXT NOT NULL DEFAULT 'AUTOINCREMENT');
       CREATE TABLE gamma_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       INSERT INTO alpha_rows(id,label) VALUES(1,'keep');
       INSERT INTO beta_rows(id,label) VALUES(50,'explicit');",
        )
        .await
        .unwrap();
    assert_eq!(floor_value(&bad_conn, "alpha_rows").await, 1);
    drop(bad_conn);
    drop(bad_db);
    assert!(seed_wal_id_floors(&snapshot, &manifest, &bad, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("AUTOINCREMENT"));
    let bad_db = turso::Builder::new_local(&bad).build().await.unwrap();
    let bad_conn = bad_db.connect().unwrap();
    assert_eq!(floor_value(&bad_conn, "alpha_rows").await, 1);
    drop(bad_conn);
    drop(bad_db);

    // Erased/lowered sqlite_sequence state on a nonempty native table
    // is corruption, not permission to infer the history from MAX(id).
    let corrupt_floor = turso_path();
    let db = turso::Builder::new_local(&corrupt_floor)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(
        "CREATE TABLE alpha_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       CREATE TABLE beta_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       CREATE TABLE gamma_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       INSERT INTO alpha_rows(id,label) VALUES(1,'keep');
       INSERT INTO beta_rows(id,label) VALUES(50,'explicit');
       DELETE FROM sqlite_sequence WHERE name='alpha_rows';",
    )
    .await
    .unwrap();
    drop(conn);
    drop(db);
    assert!(
        seed_wal_id_floors(&snapshot, &manifest, &corrupt_floor, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("floor missing")
    );
    let db = turso::Builder::new_local(&corrupt_floor)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(
        "INSERT INTO sqlite_sequence(name,seq) VALUES('alpha_rows',0)",
        (),
    )
    .await
    .unwrap();
    drop(conn);
    drop(db);
    assert!(
        seed_wal_id_floors(&snapshot, &manifest, &corrupt_floor, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("below existing key")
    );

    // Independent, real writable schema fixture; activation does not
    // rewrite its schema or copy/replace user data.
    let path = turso_path();
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(
        "CREATE TABLE alpha_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       CREATE TABLE beta_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       CREATE TABLE gamma_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL);
       INSERT INTO alpha_rows(id,label) VALUES(1,'keep');
       INSERT INTO beta_rows(id,label) VALUES(50,'explicit');
       INSERT INTO beta_rows(id,label) VALUES(51,'foreign key-set change');",
    )
    .await
    .unwrap();
    drop(conn);
    drop(db);
    assert!(seed_wal_id_floors(&snapshot, &manifest, &path, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("key sets differ"));
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    assert_eq!(floor_value(&conn, "alpha_rows").await, 1);
    conn.execute("DELETE FROM beta_rows WHERE id=51", ())
        .await
        .unwrap();
    drop(conn);
    drop(db);
    assert!(
        seed_wal_id_floors(&snapshot, &manifest, "/nonexistent", false)
            .await
            .is_err()
    );
    let reports = seed_wal_id_floors(&snapshot, &manifest, &path, true)
        .await
        .unwrap();
    assert_eq!(
        (
            reports[0].table.as_str(),
            reports[0].source_high_water,
            reports[0].target_max_id,
            reports[0].installed_floor
        ),
        ("alpha_rows", 3, Some(1), 3)
    );
    assert_eq!(
        (
            reports[1].table.as_str(),
            reports[1].source_high_water,
            reports[1].target_max_id,
            reports[1].prior_target_floor,
            reports[1].installed_floor
        ),
        ("beta_rows", 1, Some(50), Some(51), 51)
    );
    assert_eq!(
        turso_query_text_int_pairs(&path, "SELECT id,label FROM alpha_rows").await,
        BTreeMap::from([(1, "keep".into())])
    );
    assert_eq!(
        turso_query_text_int_pairs(&path, "SELECT id,label FROM beta_rows").await,
        BTreeMap::from([(50, "explicit".into())])
    );
    assert_eq!(
        (
            reports[2].table.as_str(),
            reports[2].prior_target_floor,
            reports[2].target_max_id,
            reports[2].installed_floor
        ),
        ("gamma_rows", None, None, 1)
    );
    let repeated = seed_wal_id_floors(&snapshot, &manifest, &path, true)
        .await
        .unwrap();
    assert_eq!(repeated[0].prior_target_floor, Some(3));
    assert_eq!(repeated[1].prior_target_floor, Some(51));

    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    assert_eq!(
        one_i64(
            &conn,
            "INSERT INTO alpha_rows(label) VALUES('new') RETURNING id"
        )
        .await,
        4
    );
    assert_eq!(
        one_i64(
            &conn,
            "INSERT INTO beta_rows(label) VALUES('new') RETURNING id"
        )
        .await,
        52
    );
    assert_eq!(
        one_i64(
            &conn,
            "INSERT INTO gamma_rows(label) VALUES('first') RETURNING id"
        )
        .await,
        2
    );
    conn.execute_batch("DELETE FROM alpha_rows WHERE id=4; DELETE FROM beta_rows WHERE id=52; DELETE FROM gamma_rows WHERE id=2")
        .await
        .unwrap();
    drop(conn);
    drop(db);
    let resumed = seed_wal_id_floors(&snapshot, &manifest, &path, true)
        .await
        .unwrap();
    assert_eq!(resumed[0].installed_floor, 4);
    assert_eq!(resumed[1].installed_floor, 52);
    assert_eq!(resumed[2].installed_floor, 2);

    // Pin the actual semantic gap with PostgreSQL: rolled-back allocation
    // is reused by WAL AUTOINCREMENT and ordinary named sequences.
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch("BEGIN").await.unwrap();
    let rollback_id = one_i64(
        &conn,
        "INSERT INTO alpha_rows(label) VALUES('rolled back') RETURNING id",
    )
    .await;
    assert_eq!(rollback_id, 5);
    conn.execute_batch("ROLLBACK").await.unwrap();
    drop(conn);
    drop(db);
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    assert_eq!(
        one_i64(
            &conn,
            "INSERT INTO alpha_rows(label) VALUES('after rollback') RETURNING id"
        )
        .await,
        rollback_id
    );
    conn.execute_batch("CREATE SEQUENCE rb_seq START 1 INCREMENT 1; BEGIN")
        .await
        .unwrap();
    let seq_id = one_i64(&conn, "SELECT nextval('rb_seq')").await;
    conn.execute_batch("ROLLBACK").await.unwrap();
    assert_eq!(one_i64(&conn, "SELECT nextval('rb_seq')").await, seq_id);
    conn.execute_batch("DELETE FROM alpha_rows WHERE id=5")
        .await
        .unwrap();
    drop(conn);
    drop(db);
    let resumed = seed_wal_id_floors(&snapshot, &manifest, &path, true)
        .await
        .unwrap();
    assert_eq!(resumed[0].installed_floor, 5);

    // Actual CLI entry point uses the same checks, and never claims
    // writable readiness. Repeat with exact keys, preserved high water.
    let snap_file = format!("{}.jsonl", turso_path());
    let manifest_file = format!("{}.sequences.json", turso_path());
    anatase_turso_migration::write_snapshot_file(&snapshot, &snap_file).unwrap();
    anatase_turso_migration::sequences::write_sequence_manifest(&manifest, &manifest_file).unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
        .args([
            "seed-wal-id-floors",
            "--snapshot",
            &snap_file,
            "--manifest",
            &manifest_file,
            "--target-path",
            &path,
            "--target-quiesced",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("writable_target_supported=false"));
    for file in [snap_file, manifest_file] {
        std::fs::remove_file(file).unwrap();
    }

    // Fail source layouts before touching any target: non-PK identity
    // (the actual Anatase observation_id shape), custom step/cycle,
    // GENERATED ALWAYS, owned-but-not-a-default, and narrower sequence.
    for table in [
        "composite_rows",
        "step_rows",
        "always_rows",
        "owned_only",
        "small_rows",
        "exhausted_rows",
    ] {
        let selected = vec![table.to_string()];
        install_capture(&url, "floor_fixture", &selected)
            .await
            .unwrap();
        let snap = export_snapshot(&url, "floor_fixture", &selected)
            .await
            .unwrap();
        let seqs = capture_sequence_manifest(&url, &snap, true).await.unwrap();
        let nonexistent = turso_path();
        assert!(seed_wal_id_floors(&snap, &seqs, &nonexistent, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("unsupported source-owned sequence"));
        assert!(!std::path::Path::new(&nonexistent).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn non_pk_identity_native_sequence_preserves_committed_public_keys() {
    // Reproduce the actual observation layout: natural composite PK,
    // separately generated bigint public key, and UPSERT preserving the
    // old observation_id. This fixture is not a target activation path.
    use anatase_turso_migration::sequences::capture_sequence_manifest;
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        r#"
        DROP SCHEMA IF EXISTS observation_fixture CASCADE;
        CREATE SCHEMA observation_fixture;
        CREATE TABLE observation_fixture.telegram_profile_identity_observations (
            telegram_user_id bigint NOT NULL, snapshot_key text NOT NULL,
            last_seen_at bigint NOT NULL,
            observation_id bigint GENERATED BY DEFAULT AS IDENTITY,
            PRIMARY KEY (telegram_user_id,snapshot_key));
        CREATE UNIQUE INDEX observation_public_id_idx
            ON observation_fixture.telegram_profile_identity_observations(observation_id);
    "#,
    )
    .await;
    let table = "telegram_profile_identity_observations";
    let tables = vec![table.to_string()];
    install_capture(&url, "observation_fixture", &tables)
        .await
        .unwrap();
    exec(&mut pg, "INSERT INTO observation_fixture.telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES (1,'synthetic-a',1),(2,'synthetic-deleted',1); DELETE FROM observation_fixture.telegram_profile_identity_observations WHERE telegram_user_id=2").await;
    exec(&mut pg, "BEGIN").await;
    exec(&mut pg,"INSERT INTO observation_fixture.telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(3,'synthetic-rolled-back',1)").await;
    exec(&mut pg, "ROLLBACK").await;
    exec(&mut pg,"INSERT INTO observation_fixture.telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at,observation_id) VALUES(4,'synthetic-explicit',1,100)").await;
    let snapshot = export_snapshot(&url, "observation_fixture", &tables)
        .await
        .unwrap();
    let manifest = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    let seq = &manifest.evidence.sequences[0];
    assert_eq!(
        (
            seq.column_name.as_str(),
            seq.identity.as_str(),
            seq.last_value
        ),
        ("observation_id", "d", 3)
    );
    let source_rows = &snapshot.rows_by_table[table];
    let ids: std::collections::BTreeSet<i64> = source_rows
        .iter()
        .map(|r| match r.values["observation_id"] {
            anatase_turso_migration::LogicalValue::Int(id) => id,
            _ => panic!("expected integer observation ID"),
        })
        .collect();
    assert_eq!(ids, std::collections::BTreeSet::from([1, 100]));
    let floor = seq.last_value.max(*ids.last().unwrap());
    assert_eq!(floor, 100);
    let path = turso_path();
    assert!(anatase_turso_migration::id_floor::seed_wal_id_floors(
        &snapshot, &manifest, &path, true
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("unsupported source-owned sequence"));
    assert!(!std::path::Path::new(&path).exists());

    // A native named sequence can supply a non-PK unique default on an
    // independently authored fixture. Start above BOTH source watermark
    // and max copied observation ID; merely importing table rows will
    // not configure this generator.
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    // floor+1 is a validated synthetic i64 value; this is fresh DDL,
    // not an attempt to mutate or reset an existing named sequence.
    let sequence_ddl = format!(
        "CREATE SEQUENCE obs_ids START WITH {} INCREMENT BY 1",
        floor.checked_add(1).unwrap()
    );
    conn.execute_batch(&sequence_ddl).await.unwrap();
    conn.execute_batch("CREATE TABLE telegram_profile_identity_observations (
        telegram_user_id INTEGER NOT NULL, snapshot_key TEXT NOT NULL, last_seen_at INTEGER NOT NULL,
        observation_id INTEGER NOT NULL UNIQUE DEFAULT (nextval('obs_ids')),
        PRIMARY KEY (telegram_user_id,snapshot_key));
        INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at,observation_id)
        VALUES(1,'synthetic-a',1,1),(4,'synthetic-explicit',1,100);").await.unwrap();
    async fn allocated(conn: &turso::Connection, sql: &str) -> i64 {
        let mut rows = conn.query(sql, ()).await.unwrap();
        let value = rows.next().await.unwrap().unwrap().get_value(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        let Value::Integer(id) = value else {
            panic!("expected observation ID")
        };
        id
    }
    let old=allocated(&conn,"INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(1,'synthetic-a',2) ON CONFLICT(telegram_user_id,snapshot_key) DO UPDATE SET last_seen_at=excluded.last_seen_at RETURNING observation_id").await;
    assert_eq!(
        old, 1,
        "refresh must not replace the published observation ID"
    );
    let new_id=allocated(&conn,"INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(5,'synthetic-new',2) RETURNING observation_id").await;
    assert!(new_id > floor);
    assert!(conn.execute("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at,observation_id) VALUES(6,'synthetic-conflict',2,1)",()).await.is_err());
    conn.execute(
        "DELETE FROM telegram_profile_identity_observations WHERE telegram_user_id=5",
        (),
    )
    .await
    .unwrap();
    drop(conn);
    drop(db);
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    let after_delete=allocated(&conn,"INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(6,'synthetic-after-delete',2) RETURNING observation_id").await;
    assert!(after_delete > new_id, "never recycle a deleted public ID");
    conn.execute_batch("BEGIN").await.unwrap();
    let private_attempt=allocated(&conn,"INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(7,'synthetic-private-attempt',2) RETURNING observation_id").await;
    conn.execute_batch("ROLLBACK").await.unwrap();
    drop(conn);
    drop(db);
    let db = turso::Builder::new_local(&path).build().await.unwrap();
    let conn = db.connect().unwrap();
    let committed=allocated(&conn,"INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,last_seen_at) VALUES(8,'synthetic-committed',2) RETURNING observation_id").await;
    assert_eq!(
        committed, private_attempt,
        "pinned WAL allocator reuses private aborted allocation"
    );
    assert!(committed > after_delete);
    // Exact lookup and ordered list mirror the local MCP public key
    // contract; only successfully committed values are published.
    assert_eq!(allocated(&conn,"SELECT telegram_user_id FROM telegram_profile_identity_observations WHERE observation_id=1").await,1);
    let mut deleted=conn.query("SELECT observation_id FROM telegram_profile_identity_observations WHERE observation_id=?1",(new_id,)).await.unwrap();
    assert!(deleted.next().await.unwrap().is_none());
    drop(deleted);
    let mut rows=conn.query("SELECT observation_id FROM telegram_profile_identity_observations ORDER BY observation_id",()).await.unwrap();
    let mut ordered = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let Value::Integer(id) = row.get_value(0).unwrap() else {
            panic!("unexpected ID")
        };
        ordered.push(id);
    }
    assert_eq!(ordered, vec![1, 100, after_delete, committed]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn native_schema_import_replay_resume_and_direct_id_floor() {
    use anatase_turso_migration::{
        id_floor::seed_wal_id_floors,
        native_schema::{
            capture_native_schema_manifest, read_native_schema_manifest,
            write_native_schema_manifest,
        },
        sequences::capture_sequence_manifest,
        turso::{import_native_snapshot, replay_native_changes},
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,r#"
        DROP SCHEMA IF EXISTS native_fixture CASCADE;
        CREATE SCHEMA native_fixture;
        CREATE TABLE native_fixture.parent_rows(
            id bigserial PRIMARY KEY, label text NOT NULL UNIQUE,
            status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','inactive')));
        CREATE TABLE native_fixture.child_rows(
            id bigserial PRIMARY KEY, parent_id bigint NOT NULL,
            label text NOT NULL DEFAULT 'new', amount bigint NOT NULL DEFAULT 1 CHECK(amount>=0),
            UNIQUE(parent_id,label), FOREIGN KEY(parent_id) REFERENCES native_fixture.parent_rows(id)
            DEFERRABLE INITIALLY DEFERRED);
        CREATE INDEX child_parent_amount_idx ON native_fixture.child_rows(parent_id,amount);
    "#).await;
    let tables = vec!["parent_rows".into(), "child_rows".into()];
    install_capture(&url, "native_fixture", &tables)
        .await
        .unwrap();
    exec(&mut pg,"INSERT INTO native_fixture.parent_rows(label) VALUES('parent-a'),('parent-b'); INSERT INTO native_fixture.child_rows(parent_id,label,amount) VALUES(1,'child-a',10),(2,'child-b',20)").await;
    exec(&mut pg, "BEGIN").await;
    exec(
        &mut pg,
        "INSERT INTO native_fixture.parent_rows(label) VALUES('rolled back')",
    )
    .await;
    exec(&mut pg, "ROLLBACK").await;
    let snapshot = export_snapshot(&url, "native_fixture", &tables)
        .await
        .unwrap();
    let seqs = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    let ddl="CREATE TABLE parent_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL UNIQUE,status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','inactive')));
        CREATE TABLE child_rows(id INTEGER PRIMARY KEY AUTOINCREMENT,parent_id INTEGER NOT NULL,label TEXT NOT NULL DEFAULT 'new',amount INTEGER NOT NULL DEFAULT 1 CHECK(amount>=0),UNIQUE(parent_id,label),FOREIGN KEY(parent_id) REFERENCES parent_rows(id) DEFERRABLE INITIALLY DEFERRED);
        CREATE INDEX child_parent_amount_idx ON child_rows(parent_id,amount);";
    async fn create_native(path: &str, ddl: &str) {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch(ddl).await.unwrap();
    }
    async fn scalar_i64(con: &turso::Connection, sql: &str) -> i64 {
        let mut rows = con.query(sql, ()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let Value::Integer(n) = row.get_value(0).unwrap() else {
            panic!("expected integer")
        };
        assert!(rows.next().await.unwrap().is_none());
        n
    }
    let reference = turso_path();
    create_native(&reference, ddl).await;
    let manifest = capture_native_schema_manifest(&snapshot, &reference)
        .await
        .unwrap();
    let manifest_file = format!("{}.native.json", turso_path());
    write_native_schema_manifest(&manifest, &manifest_file).unwrap();
    assert_eq!(
        read_native_schema_manifest(&manifest_file).unwrap(),
        manifest
    );
    let snap_file = format!("{}.jsonl", turso_path());
    anatase_turso_migration::write_snapshot_file(&snapshot, &snap_file).unwrap();
    let opts = ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    };
    let mut bad_manifest = manifest.clone();
    bad_manifest.evidence.objects[0].name.push_str("_changed");
    assert!(bad_manifest.validate().is_err());

    // Actual immediate cross-table FK can be used only for parent-first
    // direct-final import. Keep replay's original all-deferred restriction.
    let immediate_ddl = ddl.replace("DEFERRABLE INITIALLY DEFERRED", "NOT DEFERRABLE");
    let immediate_ref = turso_path();
    create_native(&immediate_ref, &immediate_ddl).await;
    let immediate_manifest = capture_native_schema_manifest(&snapshot, &immediate_ref)
        .await
        .unwrap();
    let immediate_target = turso_path();
    create_native(&immediate_target, &immediate_ddl).await;
    let immediate_import = import_native_snapshot(
        &snapshot,
        &immediate_manifest,
        &immediate_target,
        &opts,
        true,
    )
    .await
    .unwrap();
    assert_eq!(immediate_import.rows_imported, 4);
    let err = replay_native_changes(
        &url,
        &snapshot,
        &immediate_manifest,
        &immediate_target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None,
        },
        true,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("direct-final only"));
    // Missing source uniqueness is never admissible, even if frozen.

    let bad_ref = turso_path();
    create_native(
        &bad_ref,
        &ddl.replace("label TEXT NOT NULL UNIQUE", "label TEXT NOT NULL"),
    )
    .await;
    assert!(capture_native_schema_manifest(&snapshot, &bad_ref)
        .await
        .is_err());

    // Exact frozen target schema must match before creating any metadata.
    let wrong = turso_path();
    create_native(
        &wrong,
        &ddl.replace("DEFAULT 'active'", "DEFAULT 'inactive'"),
    )
    .await;
    assert!(
        import_native_snapshot(&snapshot, &manifest, &wrong, &opts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("frozen manifest")
    );
    let db = turso::Builder::new_local(&wrong).build().await.unwrap();
    let con = db.connect().unwrap();
    assert_eq!(
        scalar_i64(
            &con,
            "SELECT count(*) FROM sqlite_schema WHERE name='_turso_migration_meta'"
        )
        .await,
        0
    );
    drop(con);
    drop(db);
    let existing = turso_path();
    create_native(&existing, ddl).await;
    let db = turso::Builder::new_local(&existing).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute(
        "INSERT INTO parent_rows(id,label) VALUES(1,'foreign-data')",
        (),
    )
    .await
    .unwrap();
    drop(con);
    drop(db);
    assert!(
        import_native_snapshot(&snapshot, &manifest, &existing, &opts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("pre-existing")
    );
    assert_eq!(
        turso_query_text_int_pairs(&existing, "SELECT id,label FROM parent_rows").await,
        BTreeMap::from([(1, "foreign-data".into())])
    );
    let history = turso_path();
    create_native(&history, ddl).await;
    let db = turso::Builder::new_local(&history).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute_batch(
        "INSERT INTO parent_rows(id,label) VALUES(88,'deleted-history'); DELETE FROM parent_rows",
    )
    .await
    .unwrap();
    drop(con);
    drop(db);
    assert!(
        import_native_snapshot(&snapshot, &manifest, &history, &opts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("allocator history")
    );

    let target = turso_path();
    create_native(&target, ddl).await;
    assert!(import_native_snapshot(
        &snapshot,
        &manifest,
        &target,
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: Some(1)
        },
        true
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("interruption"));
    assert!(!audit_snapshot_data(&snapshot, &target).await.unwrap().ok);
    // Generic updater is forbidden on the native claim; batch identity is
    // fixed, and a tampered prefix may not be repaired by upsert.
    assert!(import_snapshot(&snapshot, &target, &opts)
        .await
        .unwrap_err()
        .to_string()
        .contains("native import mode"));
    assert!(import_native_snapshot(
        &snapshot,
        &manifest,
        &target,
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: None
        },
        true
    )
    .await
    .is_err());
    let db = turso::Builder::new_local(&target).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute("UPDATE parent_rows SET label='tampered' WHERE id=1", ())
        .await
        .unwrap();
    drop(con);
    drop(db);
    assert!(
        import_native_snapshot(&snapshot, &manifest, &target, &opts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("committed import prefix")
    );
    assert_eq!(
        turso_query_text_int_pairs(&target, "SELECT id,label FROM parent_rows").await,
        BTreeMap::from([(1, "tampered".into())])
    );
    let db = turso::Builder::new_local(&target).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute("UPDATE parent_rows SET label='parent-a' WHERE id=1", ())
        .await
        .unwrap();
    drop(con);
    drop(db);
    let report = import_native_snapshot(&snapshot, &manifest, &target, &opts, true)
        .await
        .unwrap();
    assert_eq!((report.batches_skipped, report.batches_imported), (1, 3));
    assert!(audit_snapshot_data(&snapshot, &target).await.unwrap().ok);
    assert_eq!(
        import_native_snapshot(&snapshot, &manifest, &target, &opts, true)
            .await
            .unwrap()
            .batches_imported,
        0
    );

    // Independent final-snapshot target proves the actual native DDL
    // survives import and supports the WAL ID-floor gate. Exercise the
    // real CLI entry and then native defaults/constraint enforcement.
    let direct = turso_path();
    create_native(&direct, ddl).await;
    let cli = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .env("DATABASE_URL", &url)
            .args(args)
            .output()
            .unwrap()
    };
    let out = cli(&[
        "import-native",
        "--snapshot",
        &snap_file,
        "--native-manifest",
        &manifest_file,
        "--turso-path",
        &direct,
        "--target-quiesced",
        "true",
        "--batch-size",
        "1",
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(audit_snapshot_data(&snapshot, &direct).await.unwrap().ok);
    let floor = seed_wal_id_floors(&snapshot, &seqs, &direct, true)
        .await
        .unwrap();
    let parent_floor = floor.iter().find(|r| r.table == "parent_rows").unwrap();
    assert_eq!(parent_floor.installed_floor, 3);
    let db = turso::Builder::new_local(&direct).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    let new_parent = scalar_i64(
        &con,
        "INSERT INTO parent_rows(label) VALUES('parent-c') RETURNING id",
    )
    .await;
    assert_eq!(new_parent, 4);
    assert_eq!(
        turso_query_text_int_pairs(&direct, "SELECT id,status FROM parent_rows WHERE id=4").await,
        BTreeMap::from([(4, "active".into())])
    );
    let child_id = scalar_i64(
        &con,
        "INSERT INTO child_rows(parent_id) VALUES(4) RETURNING id",
    )
    .await;
    assert!(child_id > 2);
    assert_eq!(
        scalar_i64(&con, "SELECT amount FROM child_rows WHERE parent_id=4").await,
        1
    );
    assert!(con
        .execute(
            "INSERT INTO parent_rows(label,status) VALUES('invalid','bad')",
            ()
        )
        .await
        .is_err());
    assert!(con
        .execute("INSERT INTO parent_rows(label) VALUES('parent-a')", ())
        .await
        .is_err());
    assert!(con
        .execute("INSERT INTO child_rows(parent_id,amount) VALUES(4,-1)", ())
        .await
        .is_err());
    assert!(con
        .execute(
            "INSERT INTO child_rows(parent_id,label) VALUES(999,'missing-parent')",
            ()
        )
        .await
        .is_err());
    // Native indexes still exist (not synthesized by importer).
    assert_eq!(scalar_i64(&con,"SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='child_parent_amount_idx'").await,1);
    drop(con);
    drop(db);

    // Strict native replay preserves source transaction grouping and
    // rejects target before-image divergence instead of overwriting.
    exec(&mut pg, "BEGIN").await;
    exec(
        &mut pg,
        "UPDATE native_fixture.parent_rows SET status='inactive' WHERE id=1",
    )
    .await;
    exec(
        &mut pg,
        "UPDATE native_fixture.child_rows SET amount=11 WHERE id=1",
    )
    .await;
    exec(&mut pg, "COMMIT").await;
    exec(
        &mut pg,
        "UPDATE native_fixture.child_rows SET amount=21 WHERE id=2",
    )
    .await;
    assert!(replay_changes(
        &url,
        &snapshot,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None
        }
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("explicit native mode"));
    let stopped = replay_native_changes(
        &url,
        &snapshot,
        &manifest,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: Some(1),
        },
        true,
    )
    .await
    .unwrap_err();
    assert!(stopped.to_string().contains("2 applied changes"));
    assert!(!audit_live(&url, &snapshot, &target).await.unwrap().ok);
    let report = replay_native_changes(
        &url,
        &snapshot,
        &manifest,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None,
        },
        true,
    )
    .await
    .unwrap();
    assert_eq!(report.changes_applied, 1);
    assert!(audit_live(&url, &snapshot, &target).await.unwrap().ok);
    // A replayed base cannot be quietly passed off as direct-final ID-floor readiness.
    assert!(seed_wal_id_floors(&snapshot, &seqs, &target, true)
        .await
        .is_err());
    exec(
        &mut pg,
        "UPDATE native_fixture.child_rows SET amount=22 WHERE id=2",
    )
    .await;
    let db = turso::Builder::new_local(&target).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute("UPDATE child_rows SET amount=99 WHERE id=2", ())
        .await
        .unwrap();
    drop(con);
    drop(db);
    assert!(replay_native_changes(
        &url,
        &snapshot,
        &manifest,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None
        },
        true
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("before-image differs"));
    let db = turso::Builder::new_local(&target).build().await.unwrap();
    let con = db.connect().unwrap();
    assert_eq!(
        scalar_i64(&con, "SELECT amount FROM child_rows WHERE id=2").await,
        99
    );
    con.execute("UPDATE child_rows SET amount=21 WHERE id=2", ())
        .await
        .unwrap();
    con.execute("DROP INDEX child_parent_amount_idx", ())
        .await
        .unwrap();
    drop(con);
    drop(db);
    assert!(replay_native_changes(
        &url,
        &snapshot,
        &manifest,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: None
        },
        true
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("frozen manifest"));
    let db = turso::Builder::new_local(&target).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute(
        "CREATE INDEX child_parent_amount_idx ON child_rows(parent_id,amount)",
        (),
    )
    .await
    .unwrap();
    drop(con);
    drop(db);
    let out = cli(&[
        "replay-native",
        "--snapshot",
        &snap_file,
        "--native-manifest",
        &manifest_file,
        "--turso-path",
        &target,
        "--target-quiesced",
        "true",
        "--batch-size",
        "1",
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(audit_live(&url, &snapshot, &target).await.unwrap().ok);
    for f in [snap_file, manifest_file] {
        std::fs::remove_file(f).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn bounded_native_cascade_replay_and_action_bearing_direct_final_import() {
    use anatase_turso_migration::{
        id_floor::seed_wal_id_floors,
        native_schema::capture_native_schema_manifest,
        sequences::capture_sequence_manifest,
        turso::{import_native_snapshot, replay_native_cascade_rehearsal, replay_native_changes},
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,r#"
        DROP SCHEMA IF EXISTS cascade_fixture CASCADE;
        CREATE SCHEMA cascade_fixture;
        CREATE TABLE cascade_fixture.p(id bigserial PRIMARY KEY);
        CREATE TABLE cascade_fixture.c(id bigint PRIMARY KEY,pid bigint NOT NULL REFERENCES cascade_fixture.p(id) ON DELETE CASCADE);
        CREATE TABLE cascade_fixture.g(id bigint PRIMARY KEY,cid bigint NOT NULL REFERENCES cascade_fixture.c(id) ON DELETE CASCADE);
        CREATE TABLE cascade_fixture.n(id bigint PRIMARY KEY,pid bigint REFERENCES cascade_fixture.p(id) ON DELETE SET NULL);
        CREATE TABLE cascade_fixture.r(id bigint PRIMARY KEY,pid bigint NOT NULL REFERENCES cascade_fixture.p(id) ON DELETE RESTRICT);
        CREATE TABLE cascade_fixture.n2(id bigint PRIMARY KEY,pid_a bigint REFERENCES cascade_fixture.p(id) ON DELETE SET NULL,pid_b bigint REFERENCES cascade_fixture.p(id) ON DELETE SET NULL);
        CREATE TABLE cascade_fixture.unrelated(id bigint PRIMARY KEY,label text NOT NULL);
    "#).await;
    let tables = ["p", "c", "g", "n", "r", "n2", "unrelated"]
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    install_capture(&url, "cascade_fixture", &tables)
        .await
        .unwrap();
    exec(&mut pg,"INSERT INTO cascade_fixture.p DEFAULT VALUES; INSERT INTO cascade_fixture.p DEFAULT VALUES; INSERT INTO cascade_fixture.c VALUES(11,1),(22,2); INSERT INTO cascade_fixture.g VALUES(111,11),(222,22); INSERT INTO cascade_fixture.n VALUES(12,1),(23,2); INSERT INTO cascade_fixture.r VALUES(13,1); INSERT INTO cascade_fixture.n2 VALUES(24,2,2); INSERT INTO cascade_fixture.unrelated VALUES(7,'keep')").await;
    exec(&mut pg, "BEGIN").await;
    exec(&mut pg, "INSERT INTO cascade_fixture.p DEFAULT VALUES").await;
    exec(&mut pg, "ROLLBACK").await;
    let base = export_snapshot(&url, "cascade_fixture", &tables)
        .await
        .unwrap();
    let ddl="CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT);
        CREATE TABLE c(id INTEGER PRIMARY KEY,pid INTEGER NOT NULL REFERENCES p(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED);
        CREATE TABLE g(id INTEGER PRIMARY KEY,cid INTEGER NOT NULL REFERENCES c(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED);
        CREATE TABLE n(id INTEGER PRIMARY KEY,pid INTEGER REFERENCES p(id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED);
        CREATE TABLE r(id INTEGER PRIMARY KEY,pid INTEGER NOT NULL REFERENCES p(id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED);
        CREATE TABLE n2(id INTEGER PRIMARY KEY,pid_a INTEGER REFERENCES p(id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,pid_b INTEGER REFERENCES p(id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED);
        CREATE TABLE unrelated(id INTEGER PRIMARY KEY,label TEXT NOT NULL);";
    async fn create(path: &str, ddl: &str) {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn change_target(path: &str, sql: &str) {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        db.connect().unwrap().execute_batch(sql).await.unwrap();
    }
    async fn count(path: &str, sql: &str) -> i64 {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut rows = con.query(sql, ()).await.unwrap();
        let Value::Integer(v) = rows.next().await.unwrap().unwrap().get_value(0).unwrap() else {
            panic!("expected integer")
        };
        assert!(rows.next().await.unwrap().is_none());
        v
    }
    let reference = turso_path();
    create(&reference, ddl).await;
    let manifest = capture_native_schema_manifest(&base, &reference)
        .await
        .unwrap();
    let target = turso_path();
    create(&target, ddl).await;
    let import_opts = ImportOptions {
        batch_size: 2,
        fail_after_batches: None,
    };
    import_native_snapshot(&base, &manifest, &target, &import_opts, true)
        .await
        .unwrap();
    assert!(audit_snapshot_data(&base, &target).await.unwrap().ok);
    // RESTRICT rejects a parent with a surviving child on PostgreSQL;
    // aborted statement has no committed capture rows.
    let restricted = sqlx::query("DELETE FROM cascade_fixture.p WHERE id=1")
        .execute(&mut pg)
        .await
        .unwrap_err();
    assert_eq!(
        restricted
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );
    assert!(anatase_turso_migration::fetch_changes(
        &url,
        "cascade_fixture",
        &tables,
        base.header.watermark_change_seq,
        100
    )
    .await
    .unwrap()
    .is_empty());
    exec(&mut pg, "BEGIN").await;
    exec(&mut pg, "DELETE FROM cascade_fixture.r WHERE id=13").await;
    exec(&mut pg, "DELETE FROM cascade_fixture.p WHERE id=1").await;
    exec(&mut pg, "COMMIT").await;
    exec(&mut pg, "DELETE FROM cascade_fixture.p WHERE id=2").await;
    let captures = anatase_turso_migration::fetch_changes(
        &url,
        "cascade_fixture",
        &tables,
        base.header.watermark_change_seq,
        100,
    )
    .await
    .unwrap();
    assert_eq!(captures.len(), 11);
    assert_eq!((&captures[0].table[..], &captures[1].table[..]), ("r", "p"));
    assert_eq!(
        (&captures[5].table[..], &captures[5].operation[..]),
        ("p", "delete")
    );
    assert_eq!(captures.iter().filter(|c| c.table == "n2").count(), 2);
    let ropts = ReplayOptions {
        batch_size: 1,
        fail_after_changes: None,
    };
    assert!(
        replay_native_changes(&url, &base, &manifest, &target, &ropts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("bounded cascade rehearsal")
    );

    // Even unrelated target drift must fail before replay. A full base
    // or resumed source checkpoint, not just touched FK rows, is pinned.
    change_target(&target, "INSERT INTO unrelated VALUES(99,'extra')").await;
    assert!(
        replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("complete source checkpoint")
    );
    assert_eq!(count(&target, "SELECT count(*) FROM p").await, 2);
    change_target(
        &target,
        "DELETE FROM unrelated WHERE id=99; DELETE FROM unrelated WHERE id=7",
    )
    .await;
    assert!(
        replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("complete source checkpoint")
    );
    change_target(&target, "INSERT INTO unrelated VALUES(7,'keep')").await;

    // Synthetic fault injection: erase one captured child deletion while
    // keeping source tx order. An actual native cascade then has no
    // matching captured effect; the entire target transaction must roll back.
    exec(&mut pg,"CREATE TEMP TABLE saved_cascade_capture AS SELECT * FROM turso_migration_capture.change_log WHERE table_schema='cascade_fixture' AND table_name='c' AND old_row_json->>'id'='11'").await;
    exec(&mut pg,"DELETE FROM turso_migration_capture.change_log WHERE table_schema='cascade_fixture' AND table_name='c' AND old_row_json->>'id'='11'").await;
    let missing = replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
        .await
        .unwrap_err();
    assert!(
        missing.to_string().contains("captured post-image chain"),
        "{missing:#}"
    );
    assert!(audit_snapshot_data(&base, &target).await.unwrap().ok);
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM _turso_migration_applied_changes"
        )
        .await,
        0
    );
    exec(&mut pg,"INSERT INTO turso_migration_capture.change_log OVERRIDING SYSTEM VALUE SELECT * FROM saved_cascade_capture").await;

    // Page size one and injected failure after one change must commit
    // the whole source transaction, including transitive CASCADE and
    // SET NULL, never a partial parent/child effect.
    let interrupted = replay_native_cascade_rehearsal(
        &url,
        &base,
        &manifest,
        &target,
        &ReplayOptions {
            batch_size: 1,
            fail_after_changes: Some(1),
        },
        true,
    )
    .await
    .unwrap_err();
    assert!(
        interrupted.to_string().contains("5 applied changes"),
        "{interrupted:#}"
    );
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM _turso_migration_applied_changes"
        )
        .await,
        5
    );
    assert_eq!(count(&target, "SELECT count(*) FROM p WHERE id=1").await, 0);
    assert_eq!(
        count(&target, "SELECT count(*) FROM c WHERE id=11").await,
        0
    );
    assert_eq!(
        count(&target, "SELECT count(*) FROM g WHERE id=111").await,
        0
    );
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM n WHERE id=12 AND pid IS NULL"
        )
        .await,
        1
    );
    assert_eq!(count(&target, "SELECT count(*) FROM p WHERE id=2").await, 1);
    // Resume replays source history against recorded checksums and
    // detects unrelated drift even after a valid prior checkpoint.
    change_target(&target, "UPDATE unrelated SET label='tampered' WHERE id=7").await;
    assert!(
        replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("complete source checkpoint")
    );
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM _turso_migration_applied_changes"
        )
        .await,
        5
    );
    change_target(&target, "UPDATE unrelated SET label='keep' WHERE id=7").await;
    let resumed = replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
        .await
        .unwrap();
    assert_eq!(resumed.replay.changes_applied, 6);
    assert_eq!(resumed.native_effects_deduplicated, 5);
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM _turso_migration_applied_changes"
        )
        .await,
        11
    );
    assert_eq!(
        count(
            &target,
            "SELECT count(*) FROM n2 WHERE pid_a IS NULL AND pid_b IS NULL"
        )
        .await,
        1
    );
    assert_eq!(count(&target, "SELECT count(*) FROM p").await, 0);
    assert_eq!(count(&target, "SELECT count(*) FROM c").await, 0);
    assert_eq!(count(&target, "SELECT count(*) FROM g").await, 0);
    assert_eq!(
        count(&target, "SELECT count(*) FROM n WHERE pid IS NULL").await,
        2
    );
    assert!(audit_live(&url, &base, &target).await.unwrap().ok);
    let repeat = replay_native_cascade_rehearsal(&url, &base, &manifest, &target, &ropts, true)
        .await
        .unwrap();
    assert_eq!(repeat.replay.changes_applied, 0);

    // Independent practical lane: no cascade replay at cutover. Export
    // exact final rows after source fence, import into fresh native DDL
    // with all actions intact, verify direct-final sequence floor.
    let final_snapshot = export_snapshot(&url, "cascade_fixture", &tables)
        .await
        .unwrap();
    let seqs = capture_sequence_manifest(&url, &final_snapshot, true)
        .await
        .unwrap();
    let final_target = turso_path();
    create(&final_target, ddl).await;
    import_native_snapshot(
        &final_snapshot,
        &manifest,
        &final_target,
        &import_opts,
        true,
    )
    .await
    .unwrap();
    assert!(
        audit_snapshot_data(&final_snapshot, &final_target)
            .await
            .unwrap()
            .ok
    );
    let floor = seed_wal_id_floors(&final_snapshot, &seqs, &final_target, true)
        .await
        .unwrap();
    assert_eq!(
        (
            floor[0].table.as_str(),
            floor[0].source_high_water,
            floor[0].installed_floor
        ),
        ("p", 3, 3)
    );
    let db = turso::Builder::new_local(&final_target)
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON; INSERT INTO p DEFAULT VALUES; INSERT INTO c VALUES(44,4); INSERT INTO r VALUES(45,4)").await.unwrap();
    assert!(con.execute("DELETE FROM p WHERE id=4", ()).await.is_err());
    con.execute_batch("DELETE FROM r WHERE id=45; DELETE FROM p WHERE id=4")
        .await
        .unwrap();
    drop(con);
    drop(db);
    assert_eq!(
        count(&final_target, "SELECT count(*) FROM c WHERE id=44").await,
        0
    );
}

#[tokio::test]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn streamed_export_uses_v2_digest_validates_before_atomic_publish() {
    use anatase_turso_migration::{
        export_snapshot_to_file, read_snapshot_file, validate_streamed_snapshot,
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg, "DROP SCHEMA IF EXISTS turso_migration_capture CASCADE; DROP SCHEMA IF EXISTS streamed_export CASCADE; CREATE SCHEMA streamed_export; CREATE TABLE streamed_export.a_empty(id bigint PRIMARY KEY); CREATE TABLE streamed_export.b_rows(id bigint PRIMARY KEY, label text, data bytea, metadata jsonb, ok boolean); CREATE TABLE streamed_export.c_empty(id text PRIMARY KEY); INSERT INTO streamed_export.b_rows SELECT n, CASE WHEN n % 17 = 0 THEN NULL ELSE 'строка ' || n || E'\\n' END, decode('00abff','hex'), jsonb_build_object('id',n), n % 2 = 0 FROM generate_series(-100, 1000) n;").await;
    let tables = ["a_empty", "b_rows", "c_empty"]
        .map(str::to_string)
        .to_vec();
    install_capture(&url, "streamed_export", &tables)
        .await
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot.jsonl");
    let filename = path.to_str().unwrap();
    let expected = export_snapshot(&url, "streamed_export", &tables)
        .await
        .unwrap();
    let (header, count) = export_snapshot_to_file(&url, "streamed_export", &tables, filename)
        .await
        .unwrap();
    assert_eq!(count, 1101);
    assert_eq!(header.rows_sha256, expected.header.rows_sha256);
    let read = read_snapshot_file(filename).unwrap();
    assert_eq!(read.header, header);
    assert_eq!(read.rows_by_table, expected.rows_by_table);
    assert_eq!(
        validate_streamed_snapshot(std::io::BufReader::new(std::fs::File::open(&path).unwrap()))
            .unwrap(),
        (header, count)
    );
    let before = std::fs::read(&path).unwrap();
    let mut damaged = before.clone();
    damaged.truncate(damaged.len() - 20);
    assert!(validate_streamed_snapshot(std::io::Cursor::new(damaged)).is_err());

    exec(
        &mut pg,
        "CREATE TABLE streamed_export.uncaptured(id bigint PRIMARY KEY)",
    )
    .await;
    assert!(
        export_snapshot_to_file(&url, "streamed_export", &["uncaptured".into()], filename)
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn streamed_native_import_resume_and_complete_membership() {
    use anatase_turso_migration::{
        export_snapshot_to_file,
        native_schema::capture_native_schema_manifest_streamed,
        read_snapshot_file,
        turso::{import_native_snapshot, import_native_streamed_snapshot},
        write_snapshot_file,
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    // Lexicographic source table order puts children before parents. Explicit
    // topological seek must restore parent-first native insertion; self-FK
    // row order references later PK and remains one source-table transaction.
    exec(&mut pg, "DROP SCHEMA IF EXISTS turso_migration_capture CASCADE; DROP SCHEMA IF EXISTS streamnative CASCADE; CREATE SCHEMA streamnative; CREATE TABLE streamnative.z_parent(id bigint PRIMARY KEY, label text NOT NULL); CREATE TABLE streamnative.a_child(id bigint PRIMARY KEY, parent_id bigint REFERENCES streamnative.z_parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED, flag boolean, data bytea); CREATE TABLE streamnative.m_self(id bigint PRIMARY KEY, supervisor bigint REFERENCES streamnative.m_self(id) DEFERRABLE INITIALLY DEFERRED); INSERT INTO streamnative.z_parent VALUES (1,'one'),(2,'two'),(3,'three'); INSERT INTO streamnative.a_child VALUES(11,2,true,decode('aaff','hex')),(12,1,NULL,NULL),(13,3,false,decode('00','hex')); INSERT INTO streamnative.m_self VALUES(1,2),(2,NULL)").await;
    let tables = ["a_child", "m_self", "z_parent"]
        .map(str::to_string)
        .to_vec();
    install_capture(&url, "streamnative", &tables)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let snapshot_path = dir.path().join("snapshot.jsonl");
    let file = snapshot_path.to_str().unwrap();
    export_snapshot_to_file(&url, "streamnative", &tables, file)
        .await
        .unwrap();
    let snapshot = read_snapshot_file(file).unwrap();
    let ddl="CREATE TABLE z_parent(id INTEGER PRIMARY KEY,label TEXT NOT NULL); CREATE TABLE a_child(id INTEGER PRIMARY KEY,parent_id INTEGER,flag INTEGER,data BLOB,FOREIGN KEY(parent_id) REFERENCES z_parent(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED); CREATE TABLE m_self(id INTEGER PRIMARY KEY,supervisor INTEGER,FOREIGN KEY(supervisor) REFERENCES m_self(id) DEFERRABLE INITIALLY DEFERRED)";
    async fn create(path: &str, ddl: &str) {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = dir.path().join("reference.db");
    let target = dir.path().join("target.db");
    let fresh = dir.path().join("fresh.db");
    let (ref_file, target_file, fresh_file) = (
        reference.to_str().unwrap(),
        target.to_str().unwrap(),
        fresh.to_str().unwrap(),
    );
    create(ref_file, ddl).await;
    create(target_file, ddl).await;
    create(fresh_file, ddl).await;
    // The relaxed direct-final policy is only for cross-table dependency
    // order. A self-reference still needs one deferred table transaction.
    let immediate_self = ddl.replace(
        "REFERENCES m_self(id) DEFERRABLE INITIALLY DEFERRED",
        "REFERENCES m_self(id)",
    );
    assert_ne!(immediate_self, ddl);
    let bad_self = dir.path().join("bad-self.db");
    create(bad_self.to_str().unwrap(), &immediate_self).await;
    let err = capture_native_schema_manifest_streamed(file, bad_self.to_str().unwrap())
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("native self-FK table must use initially deferred FKs"),
        "{err:#}"
    );
    let manifest = capture_native_schema_manifest_streamed(file, ref_file)
        .await
        .unwrap();
    let opts = ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    };
    let interrupted = ImportOptions {
        batch_size: 1,
        fail_after_batches: Some(2),
    };
    assert!(
        import_native_streamed_snapshot(file, &manifest, target_file, &interrupted, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("injected interruption")
    );

    // Old native importer resumes the same checksummed batch contract.
    let old_report = import_native_snapshot(&snapshot, &manifest, target_file, &opts, true)
        .await
        .unwrap();
    assert_eq!(
        (old_report.batches_skipped, old_report.rows_imported),
        (2, 5)
    );
    let report = import_native_streamed_snapshot(file, &manifest, target_file, &opts, true)
        .await
        .unwrap();
    assert_eq!((report.batches_imported, report.batches_skipped), (0, 7));
    assert!(import_native_streamed_snapshot(
        file,
        &manifest,
        target_file,
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: None
        },
        true
    )
    .await
    .is_err());
    let mut altered = snapshot.clone();
    altered.rows_by_table.get_mut("z_parent").unwrap()[0]
        .values
        .insert(
            "label".into(),
            anatase_turso_migration::LogicalValue::Text("different".into()),
        );
    altered.header.rows_sha256 = anatase_turso_migration::model::compute_rows_sha256(
        &altered.header.tables,
        &altered.rows_by_table,
    );
    let alternate = dir.path().join("different-valid.jsonl");
    write_snapshot_file(&altered, alternate.to_str().unwrap()).unwrap();
    assert!(import_native_streamed_snapshot(
        alternate.to_str().unwrap(),
        &manifest,
        target_file,
        &opts,
        true
    )
    .await
    .is_err());
    let db = turso::Builder::new_local(target_file)
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute("UPDATE z_parent SET label='wrong' WHERE id=2", ())
        .await
        .unwrap();
    assert!(
        import_native_streamed_snapshot(file, &manifest, target_file, &opts, true)
            .await
            .is_err()
    );
    con.execute("UPDATE z_parent SET label='two' WHERE id=2", ())
        .await
        .unwrap();
    con.execute("INSERT INTO z_parent VALUES(99,'extra')", ())
        .await
        .unwrap();
    assert!(
        import_native_streamed_snapshot(file, &manifest, target_file, &opts, true)
            .await
            .is_err()
    );
    con.execute("DELETE FROM z_parent WHERE id=99", ())
        .await
        .unwrap();
    con.execute("DELETE FROM m_self WHERE id=1", ())
        .await
        .unwrap();
    assert!(
        import_native_streamed_snapshot(file, &manifest, target_file, &opts, true)
            .await
            .is_err()
    );
    con.execute("INSERT INTO m_self VALUES(1,2)", ())
        .await
        .unwrap();
    con.execute(
        "UPDATE _turso_migration_batches SET checksum='wrong' WHERE batch_no=1",
        (),
    )
    .await
    .unwrap();
    assert!(
        import_native_streamed_snapshot(file, &manifest, target_file, &opts, true)
            .await
            .is_err()
    );

    // A duplicate with a correctly recomputed digest must still fail before
    // the fresh target is claimed, not just at a late PK conflict.
    let mut duplicate = snapshot.clone();
    let rows = duplicate.rows_by_table.get_mut("a_child").unwrap();
    rows.push(rows[0].clone());
    duplicate.header.rows_sha256 = anatase_turso_migration::model::compute_rows_sha256(
        &duplicate.header.tables,
        &duplicate.rows_by_table,
    );
    let broken = dir.path().join("duplicate.jsonl");
    write_snapshot_file(&duplicate, broken.to_str().unwrap()).unwrap();
    assert!(import_native_streamed_snapshot(
        broken.to_str().unwrap(),
        &manifest,
        fresh_file,
        &opts,
        true
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("duplicate or invalid source primary key"));
    let db = turso::Builder::new_local(fresh_file).build().await.unwrap();
    let con = db.connect().unwrap();
    let mut rows = con
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name='_turso_migration_meta'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
        Value::Integer(0)
    );
    drop(rows);
    let original = std::fs::read(file).unwrap();
    let corrupt = dir.path().join("truncated.jsonl");
    std::fs::write(&corrupt, &original[..original.len() - 20]).unwrap();
    assert!(import_native_streamed_snapshot(
        corrupt.to_str().unwrap(),
        &manifest,
        fresh_file,
        &opts,
        true
    )
    .await
    .is_err());
    drop(con);
    drop(db);
    assert!(
        import_native_streamed_snapshot(file, &manifest, fresh_file, &interrupted, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("injected interruption")
    );
    {
        let db = turso::Builder::new_local(fresh_file).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut rows = con
            .query(
                "SELECT count(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
            Value::Integer(0)
        );
    }
    let complete = import_native_streamed_snapshot(file, &manifest, fresh_file, &opts, true)
        .await
        .unwrap();
    assert_eq!((complete.batches_imported, complete.rows_imported), (5, 5));
    let audit = audit_snapshot_data(&snapshot, fresh_file).await.unwrap();
    assert!(audit.ok);
}

#[tokio::test]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn streamed_sequence_floor_matches_legacy_and_requires_exact_final_reconciliation() {
    use anatase_turso_migration::{
        export_snapshot_to_file,
        id_floor::{seed_wal_id_floors, seed_wal_id_floors_streamed},
        native_schema::{capture_native_schema_manifest_streamed, write_native_schema_manifest},
        read_snapshot_file,
        sequences::{
            audit_sequence_manifest_streamed, capture_sequence_manifest,
            capture_sequence_manifest_streamed, read_sequence_manifest,
        },
        turso::{import_native_snapshot, import_native_streamed_snapshot},
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,"DROP SCHEMA IF EXISTS turso_migration_capture CASCADE; DROP SCHEMA IF EXISTS streamseq CASCADE; CREATE SCHEMA streamseq; CREATE TABLE streamseq.alloc(id bigserial PRIMARY KEY,label text NOT NULL); CREATE TABLE streamseq.empty_alloc(id bigint GENERATED BY DEFAULT AS IDENTITY (START WITH 7) PRIMARY KEY,label text NOT NULL)").await;
    let tables = ["alloc", "empty_alloc"].map(str::to_string).to_vec();
    install_capture(&url, "streamseq", &tables).await.unwrap();
    exec(&mut pg,"INSERT INTO streamseq.alloc(label) VALUES('keep'),('delete'); DELETE FROM streamseq.alloc WHERE id=2").await;
    exec(&mut pg, "BEGIN").await;
    exec(
        &mut pg,
        "INSERT INTO streamseq.alloc(label) VALUES('rolled back')",
    )
    .await;
    exec(&mut pg, "ROLLBACK").await;
    // Sequence high-water 3, extant max 1, empty identity reserves uncalled 7.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("final.jsonl");
    let path = file.to_str().unwrap();
    export_snapshot_to_file(&url, "streamseq", &tables, path)
        .await
        .unwrap();
    let snapshot = read_snapshot_file(path).unwrap();
    let old = capture_sequence_manifest(&url, &snapshot, true)
        .await
        .unwrap();
    let streamed = capture_sequence_manifest_streamed(&url, path, true)
        .await
        .unwrap();
    assert_eq!(streamed, old);
    assert_eq!(
        streamed
            .evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value, s.is_called))
            .collect::<Vec<_>>(),
        vec![("alloc", 3, true), ("empty_alloc", 7, false)]
    );
    audit_sequence_manifest_streamed(&url, path, &streamed, true)
        .await
        .unwrap();

    let ref_path = dir.path().join("reference.db");
    let legacy_path = dir.path().join("legacy.db");
    let target_path = dir.path().join("target.db");
    let incomplete_path = dir.path().join("incomplete.db");
    let ddl="CREATE TABLE alloc(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL); CREATE TABLE empty_alloc(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL)";
    for db_path in [&ref_path, &legacy_path, &target_path, &incomplete_path] {
        let db = turso::Builder::new_local(db_path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let native = capture_native_schema_manifest_streamed(path, ref_path.to_str().unwrap())
        .await
        .unwrap();
    let opts = ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    };
    import_native_snapshot(
        &snapshot,
        &native,
        legacy_path.to_str().unwrap(),
        &opts,
        true,
    )
    .await
    .unwrap();
    import_native_streamed_snapshot(path, &native, target_path.to_str().unwrap(), &opts, true)
        .await
        .unwrap();
    assert!(import_native_streamed_snapshot(
        path,
        &native,
        incomplete_path.to_str().unwrap(),
        &ImportOptions {
            batch_size: 1,
            fail_after_batches: Some(1)
        },
        true
    )
    .await
    .is_err());
    assert!(seed_wal_id_floors_streamed(
        path,
        &streamed,
        &native,
        incomplete_path.to_str().unwrap(),
        true
    )
    .await
    .is_err());

    // Tampered non-key content with unchanged keys/counts must still block
    // activation and leave allocator high-water unchanged.
    async fn floor(db: &str) -> i64 {
        let db = turso::Builder::new_local(db).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut rows = con
            .query("SELECT seq FROM sqlite_sequence WHERE name='alloc'", ())
            .await
            .unwrap();
        let Value::Integer(n) = rows.next().await.unwrap().unwrap().get_value(0).unwrap() else {
            panic!("missing baseline floor")
        };
        n
    }
    let target = target_path.to_str().unwrap();
    let before = floor(target).await;
    {
        let db = turso::Builder::new_local(target).build().await.unwrap();
        db.connect()
            .unwrap()
            .execute("UPDATE alloc SET label='tampered' WHERE id=1", ())
            .await
            .unwrap();
    }
    assert!(
        seed_wal_id_floors_streamed(path, &streamed, &native, target, true)
            .await
            .is_err()
    );
    assert_eq!(floor(target).await, before);
    {
        let db = turso::Builder::new_local(target).build().await.unwrap();
        db.connect()
            .unwrap()
            .execute("UPDATE alloc SET label='keep' WHERE id=1", ())
            .await
            .unwrap();
    }
    let old_floors = seed_wal_id_floors(&snapshot, &old, legacy_path.to_str().unwrap(), true)
        .await
        .unwrap();
    let new_floors = seed_wal_id_floors_streamed(path, &streamed, &native, target, true)
        .await
        .unwrap();
    assert_eq!(old_floors, new_floors);
    assert_eq!(
        new_floors
            .iter()
            .map(|f| f.installed_floor)
            .collect::<Vec<_>>(),
        vec![3, 7]
    );

    // Exercise the real operator subcommands as well as library APIs.
    let seqfile = dir.path().join("seq-cli.json");
    let nativefile = dir.path().join("native-cli.json");
    write_native_schema_manifest(&native, nativefile.to_str().unwrap()).unwrap();
    let run = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "CLI failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run(&[
        "capture-sequences-streamed",
        "--snapshot",
        path,
        "--source-quiesced",
        "true",
        "--out",
        seqfile.to_str().unwrap(),
    ]);
    assert_eq!(
        read_sequence_manifest(seqfile.to_str().unwrap()).unwrap(),
        streamed
    );
    run(&[
        "audit-sequences-streamed",
        "--snapshot",
        path,
        "--source-quiesced",
        "true",
        "--manifest",
        seqfile.to_str().unwrap(),
    ]);
    run(&[
        "seed-wal-id-floors-streamed",
        "--snapshot",
        path,
        "--manifest",
        seqfile.to_str().unwrap(),
        "--native-manifest",
        nativefile.to_str().unwrap(),
        "--target-path",
        target,
        "--target-quiesced",
        "true",
    ]);
    let db = turso::Builder::new_local(target).build().await.unwrap();
    let con = db.connect().unwrap();
    con.execute("INSERT INTO alloc(label) VALUES('new')", ())
        .await
        .unwrap();
    con.execute("INSERT INTO empty_alloc(label) VALUES('new')", ())
        .await
        .unwrap();
    let mut rows = con
        .query("SELECT id FROM alloc WHERE label='new'", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
        Value::Integer(4)
    );
    let mut rows = con
        .query("SELECT id FROM empty_alloc WHERE label='new'", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
        Value::Integer(8)
    );
    exec(&mut pg, "SELECT nextval('streamseq.alloc_id_seq')").await;
    assert!(
        audit_sequence_manifest_streamed(&url, path, &streamed, true)
            .await
            .is_err()
    );
    assert!(
        seed_wal_id_floors_streamed(path, &streamed, &native, target, true)
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires disposable local PostgreSQL; run tools/turso-migration/run-isolated-test.sh"]
async fn numeric_pk_export_fast_native_reconciliation_and_legacy_fallback() {
    use anatase_turso_migration::{
        export_snapshot_to_file, export_snapshot_to_file_ordered,
        native_schema::capture_native_schema_manifest_streamed,
        read_snapshot_file,
        sequences::{audit_sequence_manifest_streamed, capture_sequence_manifest_streamed},
        turso::import_native_streamed_snapshot,
        write_snapshot_file, SnapshotRowOrder,
    };
    let url = pg_url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,"DROP SCHEMA IF EXISTS turso_migration_capture CASCADE; DROP SCHEMA IF EXISTS numericfast CASCADE; CREATE SCHEMA numericfast; CREATE TABLE numericfast.single(id bigserial PRIMARY KEY,label text NOT NULL); CREATE TABLE numericfast.compound(a bigint,b bigint,label text,PRIMARY KEY(a,b)); CREATE TABLE numericfast.mixed(id bigint,tag text,PRIMARY KEY(id,tag)); INSERT INTO numericfast.single(id,label) VALUES(-10,'a'),(10,'b'),(2,'c'),(-2,'d'),(100,'e'),(0,'f'); INSERT INTO numericfast.compound VALUES(-2,10,'a'),(-2,-3,'b'),(10,2,'c'),(2,10,NULL),(2,-10,'d'); INSERT INTO numericfast.mixed VALUES(10,'a'),(2,'а'),(-2,'a'),(2,'z')").await;
    let tables = ["single", "compound", "mixed"].map(str::to_string).to_vec();
    install_capture(&url, "numericfast", &tables).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ordered = dir.path().join("ordered.jsonl");
    let legacy = dir.path().join("legacy.jsonl");
    export_snapshot_to_file_ordered(&url, "numericfast", &tables, ordered.to_str().unwrap())
        .await
        .unwrap();
    export_snapshot_to_file(&url, "numericfast", &tables, legacy.to_str().unwrap())
        .await
        .unwrap();
    let snapshot = read_snapshot_file(ordered.to_str().unwrap()).unwrap();
    let old = read_snapshot_file(legacy.to_str().unwrap()).unwrap();
    assert_eq!(
        snapshot.header.row_order,
        SnapshotRowOrder::IntegerPkNumericV1
    );
    assert_eq!(old.header.row_order, SnapshotRowOrder::Legacy);
    assert_ne!(snapshot.header.rows_sha256, old.header.rows_sha256);
    let ints = |name: &str| {
        let table = snapshot.table(name).unwrap();
        snapshot.rows_by_table[name]
            .iter()
            .map(|r| table.integer_key(&r.values).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ints("single"),
        vec![vec![-10], vec![-2], vec![0], vec![2], vec![10], vec![100]]
    );
    assert_eq!(
        ints("compound"),
        vec![
            vec![-2, -3],
            vec![-2, 10],
            vec![2, -10],
            vec![2, 10],
            vec![10, 2]
        ]
    );
    assert_eq!(snapshot.rows_by_table["mixed"], old.rows_by_table["mixed"]);
    // Final sequence capture must reproduce the numeric source digest, not
    // silently use the legacy text-ordered source query.
    let seq = capture_sequence_manifest_streamed(&url, ordered.to_str().unwrap(), true)
        .await
        .unwrap();
    audit_sequence_manifest_streamed(&url, ordered.to_str().unwrap(), &seq, true)
        .await
        .unwrap();
    let reference = dir.path().join("reference.db");
    let target = dir.path().join("target.db");
    let fresh = dir.path().join("fresh.db");
    let ddl="CREATE TABLE single(id INTEGER PRIMARY KEY AUTOINCREMENT,label TEXT NOT NULL); CREATE TABLE compound(a INTEGER NOT NULL,b INTEGER NOT NULL,label TEXT,PRIMARY KEY(a,b)); CREATE TABLE mixed(id INTEGER NOT NULL,tag TEXT NOT NULL,PRIMARY KEY(id,tag))";
    for path in [&reference, &target, &fresh] {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let source = ordered.to_str().unwrap();
    let manifest = capture_native_schema_manifest_streamed(source, reference.to_str().unwrap())
        .await
        .unwrap();
    let opts = ImportOptions {
        batch_size: 2,
        fail_after_batches: None,
    };
    let dst = target.to_str().unwrap();
    assert!(import_native_streamed_snapshot(
        source,
        &manifest,
        dst,
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: Some(1)
        },
        true
    )
    .await
    .is_err());
    let report = import_native_streamed_snapshot(source, &manifest, dst, &opts, true)
        .await
        .unwrap();
    assert_eq!(report.batches_skipped, 1);
    assert_eq!(report.rows_imported, 13);
    assert!(audit_snapshot_data(&snapshot, dst).await.unwrap().ok);
    {
        let db = turso::Builder::new_local(dst).build().await.unwrap();
        let con = db.connect().unwrap();
        for (table, sql) in [
            (
                "single",
                "EXPLAIN QUERY PLAN SELECT id,label FROM single ORDER BY id ASC",
            ),
            (
                "compound",
                "EXPLAIN QUERY PLAN SELECT a,b,label FROM compound ORDER BY a ASC,b ASC",
            ),
        ] {
            let mut rows = con.query(sql, ()).await.unwrap();
            let mut plan = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                plan.push(format!("{:?}", row.get_value(3).unwrap()));
            }
            println!("numeric reconciliation plan {table}: {plan:?}");
            assert!(!plan.is_empty());
            if table == "single" {
                assert!(!plan
                    .iter()
                    .any(|d| d.contains("USE SORTER") || d.contains("TEMP B-TREE")));
            }
        }
    }

    // Exact cursor rejects a changed numeric row, a deleted tuple, and an
    // extra one; mixed-key table still uses conservative PK proof.
    {
        let db = turso::Builder::new_local(dst).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute("UPDATE single SET label='wrong' WHERE id=-2", ())
            .await
            .unwrap();
    }
    assert!(
        import_native_streamed_snapshot(source, &manifest, dst, &opts, true)
            .await
            .is_err()
    );
    {
        let db = turso::Builder::new_local(dst).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute("UPDATE single SET label='d' WHERE id=-2", ())
            .await
            .unwrap();
        con.execute("DELETE FROM compound WHERE a=-2 AND b=10", ())
            .await
            .unwrap();
    }
    assert!(
        import_native_streamed_snapshot(source, &manifest, dst, &opts, true)
            .await
            .is_err()
    );
    {
        let db = turso::Builder::new_local(dst).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute("INSERT INTO compound VALUES(-2,10,'a')", ())
            .await
            .unwrap();
        con.execute("INSERT INTO single VALUES(999,'extra')", ())
            .await
            .unwrap();
    }
    assert!(
        import_native_streamed_snapshot(source, &manifest, dst, &opts, true)
            .await
            .is_err()
    );
    {
        let db = turso::Builder::new_local(dst).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute("DELETE FROM single WHERE id=999", ())
            .await
            .unwrap();
        con.execute("INSERT INTO mixed VALUES(999,'extra')", ())
            .await
            .unwrap();
    }
    assert!(
        import_native_streamed_snapshot(source, &manifest, dst, &opts, true)
            .await
            .is_err()
    );

    for (name, duplicate, numeric) in [
        ("single", true, true),
        ("compound", false, true),
        ("mixed", true, false),
    ] {
        let mut malformed = snapshot.clone();
        let rows = malformed.rows_by_table.get_mut(name).unwrap();
        if duplicate {
            rows.insert(1, rows[0].clone());
        } else {
            rows.swap(0, 1);
        }
        malformed.header.rows_sha256 = anatase_turso_migration::model::compute_rows_sha256(
            &malformed.header.tables,
            &malformed.rows_by_table,
        );
        let file = dir.path().join(format!("malformed-{name}.jsonl"));
        write_snapshot_file(&malformed, file.to_str().unwrap()).unwrap();
        let err = import_native_streamed_snapshot(
            file.to_str().unwrap(),
            &manifest,
            fresh.to_str().unwrap(),
            &opts,
            true,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains(if numeric {
                "non-increasing numeric source primary key"
            } else {
                "duplicate or invalid source primary key"
            }),
            "{err:#}"
        );
    }
    // Changing the mode without changing the snapshot ID is invalid.
    let mut forged = snapshot.clone();
    forged.header.row_order = SnapshotRowOrder::Legacy;
    let file = dir.path().join("forged.jsonl");
    write_snapshot_file(&forged, file.to_str().unwrap()).unwrap();
    assert!(read_snapshot_file(file.to_str().unwrap()).is_err());
    let db = turso::Builder::new_local(fresh.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    let mut rows = con
        .query(
            "SELECT count(*) FROM sqlite_schema WHERE name='_turso_migration_meta'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
        Value::Integer(0)
    );
    drop(rows);
    drop(con);
    drop(db);
    // Legacy lexical snapshot remains readable and importable through
    // the conservative path. Its sequence audit still uses legacy order.
    let report = import_native_streamed_snapshot(
        legacy.to_str().unwrap(),
        &manifest,
        fresh.to_str().unwrap(),
        &opts,
        true,
    )
    .await
    .unwrap();
    assert_eq!(report.rows_imported, 15);
    let legacy_seq = capture_sequence_manifest_streamed(&url, legacy.to_str().unwrap(), true)
        .await
        .unwrap();
    audit_sequence_manifest_streamed(&url, legacy.to_str().unwrap(), &legacy_seq, true)
        .await
        .unwrap();
}

/// Exact source rows from the pinned b1327e8b migrator, not a toy replica.
/// The real-schema script provides a disposable PostgreSQL and extracts
/// actual runtime DDL from the pinned integrated source. Preserve the final
/// imported/seeded target for a separate staged runtime open test.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run tools/turso-migration/run-real-schema-test.sh"]
async fn actual_migrated_schema_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered,
        native_schema::{capture_native_schema_manifest_streamed, read_native_schema_manifest},
        read_snapshot_file,
        sequences::read_sequence_manifest,
        turso::{
            import_native_streamed_snapshot, replay_native_cascade_rehearsal, replay_native_changes,
        },
        write_snapshot_file, LogicalValue, SnapshotData,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(
        std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").expect("real schema script output path"),
    );
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "telegram_update_inbox",
        "telegram_poll_inbox",
        "telegram_messages",
        "telegram_message_edits",
        "telegram_poll_answers",
        "telegram_poll_option_events",
        "telegram_user_profiles",
        "telegram_chat_users",
        "telegram_username_aliases",
        "telegram_profile_refresh_intents",
        "post_comment_jobs",
    ]
    .map(str::to_string)
    .to_vec();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    let snapshot = read_snapshot_file(path).unwrap();
    assert_eq!(snapshot.header.tables.len(), 11);
    assert_eq!(count, 21);
    for (name, expected) in [
        ("telegram_update_inbox", 3),
        ("telegram_poll_inbox", 2),
        ("telegram_messages", 2),
        ("telegram_message_edits", 1),
        ("telegram_poll_answers", 2),
        ("telegram_poll_option_events", 2),
        ("telegram_user_profiles", 2),
        ("telegram_chat_users", 2),
        ("telegram_username_aliases", 2),
        ("telegram_profile_refresh_intents", 1),
        ("post_comment_jobs", 2),
    ] {
        assert_eq!(snapshot.rows_by_table[name].len(), expected);
    }
    // Runtime canonical timestamp domain is narrower than PG timestamptz
    // (finite four-digit UTC year). Check all selected fixture timestamps;
    // JSON and integer/boolean representation remains exact, no default
    // values invented by the importer.
    fn validate_fixture_domain(snapshot: &SnapshotData) -> anyhow::Result<()> {
        for table in &snapshot.header.tables {
            for row in &snapshot.rows_by_table[&table.name] {
                for col in &table.columns {
                    let value = &row.values[&col.name];
                    if col.data_type == "timestamp with time zone" {
                        if *value == LogicalValue::Null {
                            continue;
                        }
                        let LogicalValue::Text(s) = value else {
                            anyhow::bail!("timestamp not text")
                        };
                        let b = s.as_bytes();
                        anyhow::ensure!(
                            b.len() >= 25
                                && b[..4].iter().all(u8::is_ascii_digit)
                                && b.get(4) == Some(&b'-')
                                && b.get(10) == Some(&b' '),
                            "unsupported runtime timestamp"
                        );
                        let parsed =
                            chrono::DateTime::parse_from_rfc3339(&s.replacen(' ', "T", 1))?
                                .with_timezone(&chrono::Utc);
                        anyhow::ensure!(
                            format!("{}+00:00", parsed.format("%Y-%m-%d %H:%M:%S%.f")) == *s,
                            "noncanonical runtime timestamp"
                        );
                    }
                    if col.is_json() && *value != LogicalValue::Null {
                        let LogicalValue::Text(s) = value else {
                            anyhow::bail!("JSON not text")
                        };
                        serde_json::from_str::<serde_json::Value>(s)?;
                    }
                }
            }
        }
        Ok(())
    }
    validate_fixture_domain(&snapshot).unwrap();
    let table = snapshot.table("telegram_messages").unwrap();
    let source_created = table
        .columns
        .iter()
        .position(|c| c.name == "created_at")
        .unwrap();
    assert_eq!(source_created, 9);
    assert_eq!(
        snapshot
            .table("telegram_poll_answers")
            .unwrap()
            .foreign_keys[0]
            .ref_table,
        "telegram_messages"
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let bad_missing = out.join("bad-missing.db");
    let bad_extra = out.join("bad-extra.db");
    let missing = ddl.replace(
        ", last_error TEXT,\n            received_at",
        ",\n            received_at",
    );
    let extra = ddl.replace(
        "payload TEXT NOT NULL,",
        "payload TEXT NOT NULL, extra_field TEXT,",
    );
    assert_ne!(missing, ddl);
    assert_ne!(extra, ddl);
    for (p, d) in [
        (&reference, ddl.as_str()),
        (&target, ddl.as_str()),
        (&bad_missing, missing.as_str()),
        (&bad_extra, extra.as_str()),
    ] {
        create(p, d).await;
    }
    for p in [&bad_missing, &bad_extra] {
        assert!(
            capture_native_schema_manifest_streamed(path, p.to_str().unwrap())
                .await
                .is_err()
        );
    }
    // Real operator CLI through complete direct-final path. Target DB must
    // remain untouched after final exact audit for independent runtime gates.
    let native_path = out.join("native-manifest.json");
    let sequences_path = out.join("sequences.json");
    let run = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "CLI failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        print!("{}", String::from_utf8_lossy(&result.stdout));
    };
    run(&[
        "capture-native-schema-streamed",
        "--snapshot",
        path,
        "--reference-path",
        reference.to_str().unwrap(),
        "--out",
        native_path.to_str().unwrap(),
    ]);
    run(&[
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native_path.to_str().unwrap(),
        "--turso-path",
        target.to_str().unwrap(),
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
    ]);
    run(&[
        "capture-sequences-streamed",
        "--snapshot",
        path,
        "--source-quiesced",
        "true",
        "--out",
        sequences_path.to_str().unwrap(),
    ]);
    run(&[
        "audit-sequences-streamed",
        "--snapshot",
        path,
        "--source-quiesced",
        "true",
        "--manifest",
        sequences_path.to_str().unwrap(),
    ]);
    run(&[
        "seed-wal-id-floors-streamed",
        "--snapshot",
        path,
        "--manifest",
        sequences_path.to_str().unwrap(),
        "--native-manifest",
        native_path.to_str().unwrap(),
        "--target-path",
        target.to_str().unwrap(),
        "--target-quiesced",
        "true",
    ]);
    run(&[
        "audit",
        "--snapshot",
        path,
        "--turso-path",
        target.to_str().unwrap(),
    ]);
    let native = read_native_schema_manifest(native_path.to_str().unwrap()).unwrap();
    let seq = read_sequence_manifest(sequences_path.to_str().unwrap()).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![
            ("post_comment_jobs", 2),
            ("telegram_message_edits", 3),
            ("telegram_messages", 4)
        ]
    );
    // No replay or cascade rehearsal on immediate native FKs.
    let replay_opts = ReplayOptions {
        batch_size: 2,
        fail_after_changes: None,
    };
    for err in [
        replay_native_changes(
            &url,
            &snapshot,
            &native,
            target.to_str().unwrap(),
            &replay_opts,
            true,
        )
        .await
        .unwrap_err(),
        replay_native_cascade_rehearsal(
            &url,
            &snapshot,
            &native,
            target.to_str().unwrap(),
            &replay_opts,
            true,
        )
        .await
        .unwrap_err(),
    ] {
        assert!(err.to_string().contains("direct-final only"), "{err:#}");
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut rows = con.query(sql, ()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let Value::Integer(n) = row.get_value(0).unwrap() else {
            panic!("expected scalar int")
        };
        n
    }
    {
        let db = turso::Builder::new_local(target.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_messages'"
            )
            .await,
            4
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_message_edits'"
            )
            .await,
            3
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='post_comment_jobs'"
            )
            .await,
            2
        );
        let mut rows = con
            .query("PRAGMA table_info(telegram_messages)", ())
            .await
            .unwrap();
        let mut actual = None;
        while let Some(row) = rows.next().await.unwrap() {
            if row.get_value(1).unwrap() == Value::Text("created_at".into()) {
                actual = Some(row.get_value(0).unwrap());
            }
        }
        assert_ne!(actual, Some(Value::Integer(source_created as i64)));
        assert_eq!(actual, Some(Value::Integer(22)));
    }
    // Recomputed corrupted snapshot with one valid and one orphan poll
    // child in a single batch: immediate FK must roll back BOTH child rows
    // and that batch's ledger; earlier parent groups may remain incomplete.
    let mut broken = snapshot.clone();
    broken
        .rows_by_table
        .get_mut("telegram_poll_answers")
        .unwrap()[1]
        .values
        .insert("message_id".into(), LogicalValue::Int(999));
    broken.header.rows_sha256 = anatase_turso_migration::model::compute_rows_sha256(
        &broken.header.tables,
        &broken.rows_by_table,
    );
    let broken_path = out.join("orphan-fixture.jsonl");
    write_snapshot_file(&broken, broken_path.to_str().unwrap()).unwrap();
    let orphan_target = out.join("orphan-target.db");
    create(&orphan_target, &ddl).await;
    let err = import_native_streamed_snapshot(
        broken_path.to_str().unwrap(),
        &native,
        orphan_target.to_str().unwrap(),
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: None,
        },
        true,
    )
    .await
    .unwrap_err();
    println!("orphan rejected: {err:#}");
    assert!(
        format!("{err:#}")
            .to_ascii_uppercase()
            .contains("FOREIGN KEY"),
        "{err:#}"
    );
    {
        let db = turso::Builder::new_local(orphan_target.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(&con, "SELECT count(*) FROM telegram_poll_answers").await,
            0
        );
        assert_eq!(scalar(&con,"SELECT count(*) FROM _turso_migration_batches WHERE table_name='telegram_poll_answers'").await,0);
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'"
            )
            .await,
            0
        );
        assert_eq!(
            scalar(&con, "SELECT count(*) FROM telegram_messages").await,
            2
        );
    }
    // Separate disposable mutation target; pristine final target is not
    // reused after native writes. Exercise exact real DDL checks and IDs.
    let mutation_target = out.join("mutation-target.db");
    create(&mutation_target, &ddl).await;
    import_native_streamed_snapshot(
        path,
        &native,
        mutation_target.to_str().unwrap(),
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: None,
        },
        true,
    )
    .await
    .unwrap();
    let floors = anatase_turso_migration::id_floor::seed_wal_id_floors_streamed(
        path,
        &seq,
        &native,
        mutation_target.to_str().unwrap(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        floors.iter().map(|f| f.installed_floor).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    {
        let db = turso::Builder::new_local(mutation_target.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        con.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        for bad in [
            "UPDATE telegram_update_inbox SET kind='unknown' WHERE update_id=21",
            "UPDATE telegram_update_inbox SET status='unknown' WHERE update_id=21",
            "UPDATE telegram_poll_inbox SET event='not json' WHERE seq=31",
            "UPDATE telegram_username_aliases SET peer_type='unknown'",
            "UPDATE telegram_username_aliases SET source='unknown'",
            "UPDATE telegram_chat_users SET membership_last_confirmed_at=NULL WHERE telegram_user_id=7002",
            "UPDATE post_comment_jobs SET sent_at=NULL WHERE status='sent'",
            "UPDATE post_comment_jobs SET attempts=-1",
            "UPDATE post_comment_jobs SET lease_reclaim_count=-1",
            "UPDATE post_comment_jobs SET status='unknown'",
        ] {
            assert!(con.execute(bad,()).await.is_err(),"expected real runtime constraint rejection: {bad}");
        }
        con.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(-1004242,106,7002,0,'native','{}',0,0,0,0,0,0,0,0,0,'2026-01-02 00:00:00+00:00','2026-01-02 00:00:00+00:00',0)",()).await.unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM telegram_messages WHERE message_id=106"
            )
            .await,
            5
        );
        con.execute("INSERT INTO telegram_message_edits(chat_id,message_id,new_raw_json,edited_at,observed_at) VALUES(-1004242,106,'{}','2026-01-02 00:00:00+00:00','2026-01-02 00:00:00+00:00')",()).await.unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM telegram_message_edits WHERE message_id=106"
            )
            .await,
            4
        );
        con.execute(
            "DELETE FROM telegram_messages WHERE chat_id=-1004242 AND message_id=101",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            scalar(&con, "SELECT count(*) FROM telegram_poll_answers").await,
            0
        );
        assert_eq!(
            scalar(&con, "SELECT count(*) FROM telegram_poll_option_events").await,
            0
        );
    }
    // PG admits infinity; runtime's canonical timestamp domain does not.
    // Prove the rehearsal's explicit domain check refuses rather than
    // rounding a valid PG but unsupported runtime timestamp.
    let mut unsupported = snapshot.clone();
    unsupported
        .rows_by_table
        .get_mut("telegram_poll_inbox")
        .unwrap()[0]
        .values
        .insert("expires_at".into(), LogicalValue::Text("infinity".into()));
    assert!(validate_fixture_domain(&unsupported).is_err());
    println!(
        "REAL_SCHEMA_PASS tables=11 rows={count} sequences=3 target={}",
        target.display()
    );
}

/// Actual PG voice schema and exact staged adapter DDL. Keep the final
/// target pristine for a separate staged repository open and claim gate.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --voice"]
async fn actual_voice_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = vec!["voice_transcription_jobs".to_string()];
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 7);
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for p in [&reference, &target, &probe] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let result = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            result.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        print!("{}", String::from_utf8_lossy(&result.stdout));
        String::from_utf8_lossy(&result.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequences_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequences_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "voice-v1",
    ];
    let interrupted = [args.as_slice(), &["--fail-after-batches", "1"]].concat();
    assert!(run(&interrupted, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true); // exact idempotent resume
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(seq.evidence.sequences.len(), 1);
    assert_eq!(seq.evidence.sequences[0].last_value, 10);
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut rows=con.query("SELECT id,status,attempts,failure_count,error_kind,progress_message_id FROM voice_transcription_jobs ORDER BY id",()).await.unwrap();
        let mut got = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            got.push((
                row.get::<i64>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap(),
                row.get::<Option<String>>(4).unwrap(),
                row.get::<Option<i64>>(5).unwrap(),
            ));
        }
        assert_eq!(
            got,
            vec![
                (1, "pending".into(), 0, 0, None, None),
                (2, "processing".into(), 2, 1, None, Some(1020)),
                (
                    3,
                    "delivery_unknown".into(),
                    1,
                    0,
                    Some("delivery_unknown".into()),
                    Some(1030)
                ),
                (4, "sent".into(), 1, 0, None, Some(1040)),
                (5, "delivering".into(), 3, 2, None, Some(1050)),
                (6, "delivering".into(), 1, 0, None, Some(1060)),
                (
                    7,
                    "retry_wait".into(),
                    2,
                    2,
                    Some("rate_limit".into()),
                    None
                )
            ]
        );
        let mut rows = con
            .query(
                "SELECT seq FROM sqlite_sequence WHERE name='voice_transcription_jobs'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            10
        );
        let mut rows = con
            .query(
                "SELECT created_at FROM voice_transcription_jobs WHERE id=2",
                (),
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
            "2026-01-01 00:00:00.123456+00:00"
        );
    }
    // Native source snapshot supports wider PG timestamp and media_kind
    // domains; voice runtime must refuse these before claiming the target.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected) in [
       ("UPDATE public.voice_transcription_jobs SET created_at='infinity' WHERE id=1","voice created_at"),
       ("UPDATE public.voice_transcription_jobs SET created_at='2026-01-01 00:00:00+00',media_kind='future' WHERE id=1","unknown imported voice media kind"),
    ] {
       exec(&mut pg,sql).await;
       let bad=out.join("bad-voice.jsonl");
       if bad.exists(){std::fs::remove_file(&bad).unwrap();}
       export_snapshot_to_file_ordered(&url,"public",&names,bad.to_str().unwrap()).await.unwrap();
       let err=run(&["import-native-streamed","--snapshot",bad.to_str().unwrap(),"--native-manifest",native,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","voice-v1"],false);
       assert!(err.contains(expected),"{err}");
       let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();
       let con=db.connect().unwrap();
       let mut r=con.query("SELECT COUNT(*) FROM voice_transcription_jobs",()).await.unwrap();assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),0);
       let mut r=con.query("SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'",()).await.unwrap();assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),0);
    }
    // A native reference must reject missing uniqueness/columns. Exact
    // named performance index and CHECK contracts are checked by Python
    // against the authored DDL before the real PG test starts.
    println!("actual_voice_native_direct_final=pass rows=7 floor=10 domain_refusal=2 target_untouched=true");
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --reaction"]
async fn actual_reaction_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "telegram_message_reactions",
        "telegram_message_reaction_counts",
        "telegram_user_profiles",
        "telegram_username_aliases",
        "telegram_chat_users",
        "telegram_profile_refresh_intents",
        "post_comment_jobs",
    ]
    .map(str::to_string)
    .to_vec();
    // Exact historical Desktop export and canonical Bot API keys with
    // same actor/message/time are distinct JSONB identities. Reordered
    // object fields (and changed old/raw) dedup within each shape.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let historical = r#"[{"document_id":"90071992547409931234","type":"custom_emoji"},{"emoji":"👍","type":"emoji"}]"#;
    let mixed = r#"[{"document_id":"90071992547409931234","type":"custom_emoji"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]"#;
    let reordered = r#"[{"type":"custom_emoji","document_id":"90071992547409931234"},{"type":"emoji","emoji":"👍"}]"#;
    let insert = "INSERT INTO telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at) VALUES(-1004242,101,7002,$1::jsonb,$2::jsonb,'{}','2026-01-01 00:00:00+00') ON CONFLICT DO NOTHING";
    for (old, new, expected) in [
        ("[]", historical, 1),
        (historical, mixed, 1),
        (mixed, reordered, 0),
    ] {
        assert_eq!(
            sqlx::query(insert)
                .bind(old)
                .bind(new)
                .execute(&mut pg)
                .await
                .unwrap()
                .rows_affected(),
            expected
        );
    }
    drop(pg);
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 17);
    let snapshot = read_snapshot_file(path).unwrap();
    assert_eq!(
        snapshot.rows_by_table["telegram_message_reactions"].len(),
        6
    );
    assert_eq!(
        snapshot.rows_by_table["telegram_message_reaction_counts"].len(),
        2
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for p in [&reference, &target, &probe] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let result = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            result.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        print!("{}", String::from_utf8_lossy(&result.stdout));
        String::from_utf8_lossy(&result.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "reaction-v1",
    ];
    let fail = [args.as_slice(), &["--fail-after-batches", "1"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![("post_comment_jobs", 2), ("telegram_message_reactions", 11)]
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut r=con.query("SELECT id,user_id,actor_chat_id,new_reactions,event_at FROM telegram_message_reactions ORDER BY id",()).await.unwrap();
        let mut got = Vec::new();
        while let Some(row) = r.next().await.unwrap() {
            got.push((
                row.get::<i64>(0).unwrap(),
                row.get::<Option<i64>>(1).unwrap(),
                row.get::<Option<i64>>(2).unwrap(),
                row.get::<String>(3).unwrap(),
                row.get::<String>(4).unwrap(),
            ));
        }
        let original = r#"[{"emoji":"👍","type":"emoji"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]"#;
        let reverse = r#"[{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"},{"emoji":"👍","type":"emoji"}]"#;
        let time = "2026-01-01 00:00:00+00:00";
        assert_eq!(
            got,
            vec![
                (1, Some(7002), None, original.into(), time.into()),
                (3, None, Some(-1007777), original.into(), time.into()),
                (4, Some(7002), None, reverse.into(), time.into()),
                (5, None, None, r#"[{"type":"paid"}]"#.into(), time.into()),
                (9, Some(7002), None, historical.into(), time.into()),
                (10, Some(7002), None, mixed.into(), time.into())
            ]
        );
        let mut r = con
            .query(
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_message_reactions'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 11);
    }
    // Prove actual index semantics on an isolated copy; preserve original
    // for the staged repository open and event projection gate.
    let copied = out.join("dedup-copy.db");
    std::fs::copy(&target, &copied).unwrap();
    let wal = out.join("final-target.db-wal");
    if wal.exists() {
        std::fs::copy(&wal, out.join("dedup-copy.db-wal")).unwrap();
    }
    {
        let db = turso::Builder::new_local(copied.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        let insert="INSERT OR IGNORE INTO telegram_message_reactions(chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at,created_at) VALUES(-1004242,101,?1,?2,'[]',?3,'{}',?4,?4)";
        let paid = r#"[{"type":"paid"}]"#;
        let time = "2026-01-01 00:00:00+00:00";
        assert_eq!(
            con.execute(insert, turso::params![7003i64, Value::Null, paid, time])
                .await
                .unwrap(),
            1
        );
        let mut r = con
            .query(
                "SELECT id FROM telegram_message_reactions WHERE user_id=7003",
                (),
            )
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 12);
        drop(r);
        let original = r#"[{"emoji":"👍","type":"emoji"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]"#;
        assert_eq!(
            con.execute(insert, turso::params![7002i64, Value::Null, original, time])
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            con.execute(
                insert,
                turso::params![Value::Null, -1007777i64, original, time]
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            con.execute(insert, turso::params![0i64, Value::Null, paid, time])
                .await
                .unwrap(),
            0
        );
        for key in [historical, mixed] {
            assert_eq!(
                con.execute(insert, turso::params![7002i64, Value::Null, key, time])
                    .await
                    .unwrap(),
                0
            );
        }
        let mut r = con
            .query("SELECT COUNT(*) FROM telegram_message_reactions", ())
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 7);
    }
    // A valid manifest without the expression index is insufficient;
    // even an empty target must not be claimed in that domain.
    let no_index = out.join("missing-index.db");
    let no_index_manifest = out.join("missing-index.json");
    create(&no_index, &ddl).await;
    {
        let db = turso::Builder::new_local(no_index.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect()
            .unwrap()
            .execute("DROP INDEX telegram_message_reactions_unique_event_idx", ())
            .await
            .unwrap();
    }
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            no_index.to_str().unwrap(),
            "--out",
            no_index_manifest.to_str().unwrap(),
        ],
        true,
    );
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            path,
            "--native-manifest",
            no_index_manifest.to_str().unwrap(),
            "--turso-path",
            no_index.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "reaction-v1"
        ],
        false
    )
    .contains("missing native reaction expression index"));
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected) in [
      ("UPDATE public.telegram_message_reactions SET new_reactions='[{\"type\":\"future\"}]' WHERE id=1","outside supported typed Telegram"),
      ("UPDATE public.telegram_message_reactions SET new_reactions='[{\"type\":\"custom_emoji\",\"custom_emoji_id\":123}]' WHERE id=1","outside supported typed Telegram"),
      ("UPDATE public.telegram_message_reactions SET new_reactions='[]',event_at='infinity' WHERE id=1","reaction event_at"),
    ]{
       exec(&mut pg,sql).await;let bad=out.join("bad-reaction.jsonl");if bad.exists(){std::fs::remove_file(&bad).unwrap();}export_snapshot_to_file_ordered(&url,"public",&names,bad.to_str().unwrap()).await.unwrap();
       assert!(run(&["import-native-streamed","--snapshot",bad.to_str().unwrap(),"--native-manifest",native,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","reaction-v1"],false).contains(expected));
       let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();let con=db.connect().unwrap();
       let mut r=con.query("SELECT COUNT(*) FROM telegram_message_reactions",()).await.unwrap();assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),0);
       let mut r=con.query("SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'",()).await.unwrap();assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),0);
    }
    println!("actual_reaction_native_direct_final=pass rows=17 floor=11 first_id=12 dedup_refusals=5 domain_refusals=4 target_untouched=true");
}

/// Data transfer only: no native decision worker exists in this reference.
/// Reverse FK dependencies are deliberately excluded and audited by script.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --decision"]
async fn actual_decision_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "moderation_decision_jobs",
        "moderation_decision_budget",
        "moderation_text_observations",
    ]
    .map(str::to_string)
    .to_vec();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 11);
    let snapshot = read_snapshot_file(path).unwrap();
    for (n, c) in [
        ("moderation_decision_jobs", 7),
        ("moderation_decision_budget", 2),
        ("moderation_text_observations", 2),
    ] {
        assert_eq!(snapshot.rows_by_table[n].len(), c);
        assert!(snapshot.table(n).unwrap().foreign_keys.is_empty());
    }
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    for p in [&reference, &target] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
    ];
    let fail = [args.as_slice(), &["--fail-after-batches", "2"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(seq.evidence.sequences.len(), 1);
    assert_eq!(seq.evidence.sequences[0].last_value, 10);
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut r=con.query("SELECT id,status,attempts,fence,action_status,action_attempts,action_fence FROM moderation_decision_jobs ORDER BY id",()).await.unwrap();
        let mut got = Vec::new();
        while let Some(row) = r.next().await.unwrap() {
            got.push((
                row.get::<i64>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap(),
                row.get::<String>(4).unwrap(),
                row.get::<i64>(5).unwrap(),
                row.get::<i64>(6).unwrap(),
            ));
        }
        assert_eq!(
            got,
            vec![
                (1, "pending".into(), 0, 0, "not_requested".into(), 0, 0),
                (2, "retry_wait".into(), 2, 3, "not_requested".into(), 0, 0),
                (3, "processing".into(), 3, 4, "not_requested".into(), 0, 0),
                (4, "succeeded".into(), 1, 1, "pending".into(), 0, 0),
                (5, "succeeded".into(), 2, 5, "processing".into(), 3, 9),
                (6, "stale".into(), 1, 1, "skipped".into(), 0, 0),
                (7, "failed".into(), 4, 4, "failed".into(), 2, 3)
            ]
        );
        let mut r = con
            .query(
                "SELECT source_edited_at FROM moderation_decision_jobs WHERE id=2",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
            "2026-01-01 00:00:00.123456+00:00"
        );
        drop(r);
        let mut r = con
            .query(
                "SELECT lease_expires_at FROM moderation_decision_jobs WHERE id=3",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
            "2026-01-01 00:05:00+00:00"
        );
        drop(r);
        let mut r=con.query("SELECT action_lease_expires_at,metrics_json FROM moderation_decision_jobs WHERE id=5",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "2026-01-01 00:02:00+00:00");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.get::<String>(1).unwrap()).unwrap()
                ["captcha_authorized"],
            true
        );
        drop(r);
        let mut r = con
            .query(
                "SELECT calls FROM moderation_decision_budget WHERE instance_id='synthetic'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 120);
        drop(r);
        let mut r=con.query("SELECT eligible,local_candidate,features FROM moderation_text_observations WHERE message_id=101",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 1);
        assert_eq!(row.get::<i64>(1).unwrap(), 1);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.get::<String>(2).unwrap()).unwrap()["n"]
                .as_i64(),
            Some(9007199254740993)
        );
        drop(r);
        let mut r = con
            .query(
                "SELECT seq FROM sqlite_sequence WHERE name='moderation_decision_jobs'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 10);
    }
    // Disposable copy verifies only native schema constraints/ID floor, no
    // claim, completion, CAPTCHA, API, or worker side effect is executed.
    let copy = out.join("constraint-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = out.join("final-target.db-wal");
    if wal.exists() {
        std::fs::copy(wal, out.join("constraint-copy.db-wal")).unwrap();
    }
    {
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        let base="INSERT INTO moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json,next_attempt_at,created_at,action_next_attempt_at) SELECT instance_id,chat_id,?1,user_id,?2,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json,next_attempt_at,created_at,action_next_attempt_at FROM moderation_decision_jobs WHERE id=1";
        assert_eq!(con.execute(base, (108i64, "copy-only")).await.unwrap(), 1);
        let mut r = con
            .query(
                "SELECT id FROM moderation_decision_jobs WHERE message_id=108",
                (),
            )
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 11);
        drop(r);
        assert!(con.execute(base, (101i64, "s1")).await.is_err());
        for invalid in [
            "UPDATE moderation_decision_jobs SET status='future' WHERE id=1",
            "UPDATE moderation_decision_jobs SET action_status='future' WHERE id=1",
            "UPDATE moderation_decision_jobs SET attempts=-1 WHERE id=1",
            "UPDATE moderation_decision_jobs SET action_attempts=-1 WHERE id=1",
            "UPDATE moderation_decision_jobs SET shadow_verdict='future' WHERE id=1",
            "UPDATE moderation_decision_jobs SET input_json='not json' WHERE id=1",
            "UPDATE moderation_decision_budget SET calls=-1 WHERE instance_id='synthetic'",
            "UPDATE moderation_text_observations SET eligible=2 WHERE message_id=101",
        ] {
            assert!(con.execute(invalid, ()).await.is_err(), "{invalid}");
        }
        let mut r = con
            .query("SELECT COUNT(*) FROM moderation_decision_jobs", ())
            .await
            .unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 8);
    }
    println!("actual_decision_storage_direct_final=pass rows=11 floor=10 first_id=11 constraint_refusals=9 writable_runtime_supported=false target_untouched=true");
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --membership"]
async fn actual_membership_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_user_profiles",
        "telegram_username_aliases",
        "telegram_chat_users",
        "telegram_profile_refresh_intents",
        "post_comment_jobs",
    ]
    .map(str::to_string)
    .to_vec();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 15);
    let snapshot = read_snapshot_file(path).unwrap();
    assert_eq!(
        snapshot.rows_by_table["telegram_chat_member_events"].len(),
        4
    );
    assert_eq!(
        snapshot.rows_by_table["telegram_chat_member_snapshots"].len(),
        2
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for p in [&reference, &target, &probe] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "membership-v1",
    ];
    let fail = [args.as_slice(), &["--fail-after-batches", "1"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![("post_comment_jobs", 2), ("telegram_chat_member_events", 6)]
    );
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut r=con.query("SELECT id,actor_user_id,old_status,new_status,event_at FROM telegram_chat_member_events ORDER BY id",()).await.unwrap();
        let mut got = Vec::new();
        while let Some(row) = r.next().await.unwrap() {
            got.push((
                row.get::<i64>(0).unwrap(),
                row.get::<Option<i64>>(1).unwrap(),
                row.get::<String>(2).unwrap(),
                row.get::<String>(3).unwrap(),
                row.get::<String>(4).unwrap(),
            ));
        }
        let time = "2026-01-01 00:00:00.123456+00:00";
        assert_eq!(
            got,
            vec![
                (1, Some(7001), "left".into(), "member".into(), time.into()),
                (2, Some(7001), "left".into(), "member".into(), time.into()),
                (3, Some(7003), "left".into(), "member".into(), time.into()),
                (
                    4,
                    None,
                    "member".into(),
                    "left".into(),
                    "2026-01-01 00:00:00.123457+00:00".into()
                )
            ]
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_chat_member_events'"
            )
            .await,
            6
        );
        let mut r=con.query("SELECT status,is_admin,is_present,observed_at FROM telegram_chat_member_snapshots WHERE telegram_user_id=7002",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "left");
        assert_eq!(row.get::<i64>(1).unwrap(), 0);
        assert_eq!(row.get::<i64>(2).unwrap(), 0);
        assert_eq!(
            row.get::<String>(3).unwrap(),
            "2026-01-01 00:00:00.123457+00:00"
        );
        drop(r);
        let mut r=con.query("SELECT member_status,member_observed_at,first_joined_at,last_left_at FROM telegram_chat_users WHERE telegram_user_id=7002",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "left");
        assert_eq!(
            row.get::<String>(1).unwrap(),
            "2026-01-01 00:00:00.123457+00:00"
        );
        assert_eq!(row.get::<String>(2).unwrap(), time);
        assert_eq!(
            row.get::<String>(3).unwrap(),
            "2026-01-01 00:00:00.123457+00:00"
        );
    }
    // Disposable copy: reproduce the exact new-event NOT EXISTS predicate,
    // not the full runtime projection or any welcome/farewell side effect.
    let copy = out.join("dedup-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = out.join("final-target.db-wal");
    if wal.exists() {
        std::fs::copy(wal, out.join("dedup-copy.db-wal")).unwrap();
    }
    {
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        let sql="INSERT INTO telegram_chat_member_events(chat_id,telegram_user_id,actor_user_id,old_status,new_status,via_chat_folder_invite_link,raw_json,event_at,created_at) SELECT -1004242,7002,?1,'left','member',0,'{}',?2,?2 WHERE NOT EXISTS (SELECT 1 FROM telegram_chat_member_events WHERE chat_id=-1004242 AND telegram_user_id=7002 AND actor_user_id=?1 AND old_status='left' AND new_status='member' AND event_at=?2)";
        let time = "2026-01-01 00:00:00.123456+00:00";
        assert_eq!(con.execute(sql, (7004i64, time)).await.unwrap(), 1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM telegram_chat_member_events WHERE actor_user_id=7004"
            )
            .await,
            7
        );
        for actor in [7001i64, 7003, 7004] {
            assert_eq!(con.execute(sql, (actor, time)).await.unwrap(), 0);
        }
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_chat_member_events WHERE actor_user_id=7001"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM telegram_chat_member_events").await,
            5
        );
    }
    // A caller-authored manifest with a missing lookup or extra UNIQUE
    // index is not the vetted membership domain; refuse before claim.
    for (name, mutation) in [
        (
            "missing-index",
            "DROP INDEX telegram_chat_member_events_dedup_idx",
        ),
        (
            "extra-unique",
            "CREATE UNIQUE INDEX invented_unique_event ON telegram_chat_member_events(id)",
        ),
    ] {
        let bad = out.join(format!("{name}.db"));
        let bad_manifest = out.join(format!("{name}.json"));
        create(&bad, &ddl).await;
        {
            let db = turso::Builder::new_local(bad.to_str().unwrap())
                .build()
                .await
                .unwrap();
            db.connect().unwrap().execute(mutation, ()).await.unwrap();
        }
        let result = run(
            &[
                "capture-native-schema-streamed",
                "--snapshot",
                path,
                "--reference-path",
                bad.to_str().unwrap(),
                "--out",
                bad_manifest.to_str().unwrap(),
            ],
            true,
        );
        assert!(result.is_empty());
        assert!(run(
            &[
                "import-native-streamed",
                "--snapshot",
                path,
                "--native-manifest",
                bad_manifest.to_str().unwrap(),
                "--turso-path",
                bad.to_str().unwrap(),
                "--target-quiesced",
                "true",
                "--domain",
                "membership-v1"
            ],
            false
        )
        .contains("incompatible native membership nonunique indexes"));
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected) in [
      ("UPDATE public.telegram_chat_member_events SET event_at='infinity' WHERE id=1","membership telegram_chat_member_events.event_at"),
      ("UPDATE public.telegram_chat_member_events SET event_at='2026-01-01 00:00:00.123456+00' WHERE id=1; UPDATE public.telegram_chat_member_snapshots SET observed_at='infinity' WHERE telegram_user_id=7002","membership telegram_chat_member_snapshots.observed_at"),
      ("UPDATE public.telegram_chat_member_snapshots SET observed_at='2026-01-01 00:00:00.123457+00' WHERE telegram_user_id=7002; UPDATE public.telegram_chat_users SET member_observed_at='infinity' WHERE telegram_user_id=7002","membership telegram_chat_users.member_observed_at"),
      ("UPDATE public.telegram_chat_users SET member_observed_at='2026-01-01 00:00:00.123457+00' WHERE telegram_user_id=7002; UPDATE public.telegram_user_profiles SET last_seen_at='infinity' WHERE telegram_user_id=7002","membership telegram_user_profiles.last_seen_at"),
    ]{
       exec(&mut pg,sql).await;let bad=out.join("bad-membership.jsonl");if bad.exists(){std::fs::remove_file(&bad).unwrap();}export_snapshot_to_file_ordered(&url,"public",&names,bad.to_str().unwrap()).await.unwrap();
       assert!(run(&["import-native-streamed","--snapshot",bad.to_str().unwrap(),"--native-manifest",native,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","membership-v1"],false).contains(expected));
       let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();let con=db.connect().unwrap();assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_chat_member_events").await,0);assert_eq!(scalar(&con,"SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'").await,0);
    }
    println!("actual_membership_native_direct_final=pass rows=15 floor=6 first_id=7 historical_duplicates=2 new_dedup_refusals=3 domain_refusals=6 target_untouched=true");
}

/// Data transfer and native constraint rehearsal only. No worker, authority
/// claim, delivery transition, provider/network side effect or vector search.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --first-comment"]
async fn actual_first_comment_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
        LogicalValue,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "post_comment_jobs",
        "post_comment_job_operator_audit",
        "llm_generations",
        "post_history_entries",
    ]
    .map(str::to_string)
    .to_vec();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 32);
    let snapshot = read_snapshot_file(path).unwrap();
    for (n, c, fks) in [
        ("post_comment_jobs", 13, 0),
        ("post_comment_job_operator_audit", 6, 1),
        ("llm_generations", 6, 1),
        ("post_history_entries", 7, 1),
    ] {
        assert_eq!(snapshot.rows_by_table[n].len(), c);
        assert_eq!(snapshot.table(n).unwrap().foreign_keys.len(), fks);
    }
    // PG vector column type/dimensions come from the frozen source contract;
    // the existing importer treats their serialized source text as opaque
    // logical values. Verify this fixture's values, not ANN/vector parity.
    let mut vectors = Vec::new();
    for row in &snapshot.rows_by_table["post_history_entries"] {
        for (name, dim) in [("embedding", 312), ("embedding_gemma2", 512)] {
            match &row.values[name] {
                LogicalValue::Null => {}
                LogicalValue::Text(s) => {
                    let v: Vec<f32> = serde_json::from_str(s).unwrap();
                    assert_eq!(v.len(), dim);
                    assert!(v.iter().all(|n| n.is_finite() && *n == v[0]));
                    vectors.push((dim, v[0]));
                }
                other => panic!("unexpected vector representation {other:?}"),
            }
        }
    }
    assert_eq!(vectors, vec![(312, 0.125), (512, -0.25), (512, 0.5)]);
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    for p in [&reference, &target] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "3",
    ];
    let fail = [args.as_slice(), &["--fail-after-batches", "2"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![
            ("llm_generations", 9),
            ("post_comment_job_operator_audit", 8),
            ("post_comment_jobs", 16),
            ("post_history_entries", 10)
        ]
    );
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    // Reopen target; inspect exact imported state without changing a row.
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        let mut r=con.query("SELECT id,status,attempts,lease_reclaim_count,operator_retry_only FROM post_comment_jobs ORDER BY id",()).await.unwrap();
        let mut got = Vec::new();
        while let Some(row) = r.next().await.unwrap() {
            got.push((
                row.get::<i64>(0).unwrap(),
                row.get::<String>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap(),
                row.get::<i64>(4).unwrap(),
            ));
        }
        assert_eq!(
            got,
            vec![
                (1, "pending".into(), 0, 0, 0),
                (2, "retry_wait".into(), 2, 0, 0),
                (3, "processing".into(), 1, 0, 0),
                (4, "processing".into(), 2, 1, 0),
                (5, "sending".into(), 1, 0, 0),
                (6, "sending".into(), 1, 0, 0),
                (7, "delivery_unknown".into(), 1, 0, 0),
                (8, "sent".into(), 1, 0, 0),
                (9, "failed".into(), 3, 1, 0),
                (10, "processing".into(), 4, 1, 1),
                (11, "sending".into(), 4, 1, 1),
                (12, "delivery_unknown".into(), 4, 1, 1),
                (13, "sent".into(), 2, 0, 0)
            ]
        );
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM post_comment_jobs WHERE status='delivery_unknown' AND lease_expires_at IS NULL AND sending_started_at IS NOT NULL AND error_kind='delivery_unknown'").await,2);
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM post_comment_jobs WHERE status='sent' AND sent_at IS NOT NULL AND bot_comment_message_id IS NOT NULL").await,2);
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM post_comment_job_operator_audit WHERE post_comment_job_id=12 AND resulting_status='delivery_unknown'").await,1);
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM llm_generations WHERE post_comment_job_id IS NULL"
            )
            .await,
            2
        );
        let mut r = con
            .query(
                "SELECT created_at,lease_expires_at FROM post_comment_jobs WHERE id=5",
                (),
            )
            .await
            .unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(
            row.get::<String>(0).unwrap(),
            "2026-01-01 00:00:00.123456+00:00"
        );
        assert_eq!(row.get::<String>(1).unwrap(), "2026-01-01 01:00:00+00:00");
        drop(r);
        let mut r = con
            .query(
                "SELECT used_chat_message_ids FROM llm_generations WHERE post_comment_job_id=1",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<i64>>(
                &r.next().await.unwrap().unwrap().get::<String>(0).unwrap()
            )
            .unwrap(),
            vec![101, i64::from(i32::MIN), i64::from(i32::MAX)]
        );
        drop(r);
        let mut r=con.query("SELECT entities,used_search_result,embedding,embedding_gemma2 FROM post_history_entries WHERE post_comment_job_id=8",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<String>>(&row.get::<String>(0).unwrap()).unwrap(),
            vec!["синтетика", "ordered"]
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.get::<String>(1).unwrap()).unwrap()
                ["fixture"]
                .as_i64(),
            Some(9007199254740993)
        );
        assert_eq!(
            serde_json::from_str::<Vec<f32>>(&row.get::<String>(2).unwrap()).unwrap(),
            vec![0.125; 312]
        );
        assert_eq!(
            serde_json::from_str::<Vec<f32>>(&row.get::<String>(3).unwrap()).unwrap(),
            vec![-0.25; 512]
        );
        drop(r);
        for (table, floor) in [
            ("llm_generations", 9),
            ("post_comment_job_operator_audit", 8),
            ("post_comment_jobs", 16),
            ("post_history_entries", 10),
        ] {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
    }
    // Disposable copy: only schema/allocator tests; no worker claim or valid
    // status transition is executed. External reverse FK children excluded.
    let copy = out.join("constraint-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = out.join("final-target.db-wal");
    if wal.exists() {
        std::fs::copy(wal, out.join("constraint-copy.db-wal")).unwrap();
    }
    {
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        // Unlike the migration CLI's open_target, a raw connection must
        // explicitly enable FK checks. Certify this before any probe write.
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        let sql="INSERT INTO post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,created_at,updated_at,next_attempt_at) VALUES(-1004242,900,-1005252,1900,'copy-only','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')";
        assert_eq!(con.execute(sql, ()).await.unwrap(), 1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM post_comment_jobs WHERE discussion_message_id=900"
            )
            .await,
            17
        );
        assert!(con.execute(sql, ()).await.is_err());
        assert_eq!(con.execute("INSERT INTO post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at) VALUES(17,'retry','copy only','synthetic schema check','pending','pending','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM post_comment_job_operator_audit WHERE post_comment_job_id=17"
            )
            .await,
            9
        );
        assert_eq!(con.execute("INSERT INTO llm_generations(provider,model,prompt,created_at) VALUES('copy','copy','copy third null','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM llm_generations WHERE prompt='copy third null'"
            )
            .await,
            10
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM llm_generations WHERE post_comment_job_id IS NULL"
            )
            .await,
            3
        );
        assert_eq!(con.execute("INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,next_attempt_at,created_at,updated_at) VALUES(17,-1005252,1900,'copy','copy','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM post_history_entries WHERE post_comment_job_id=17"
            )
            .await,
            11
        );
        // Existing audit RESTRICT must prevent deletion atomically even if
        // CASCADE children are eligible. No source/target original mutation.
        assert!(con
            .execute("DELETE FROM post_comment_jobs WHERE id=8", ())
            .await
            .is_err());
        for table in [
            "llm_generations",
            "post_history_entries",
            "post_comment_job_operator_audit",
        ] {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT COUNT(*) FROM {table} WHERE post_comment_job_id=8")
                )
                .await,
                1
            );
        }
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM post_comment_jobs WHERE id=8").await,
            1
        );
        // Unaudited parent with both dependent rows in this *four-table* copy.
        assert_eq!(
            con.execute("DELETE FROM post_comment_jobs WHERE id=1", ())
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM llm_generations WHERE post_comment_job_id=1"
            )
            .await,
            0
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM post_history_entries WHERE post_comment_job_id=1"
            )
            .await,
            0
        );
        for invalid in [
          "INSERT INTO llm_generations(post_comment_job_id,provider,model,prompt,created_at) VALUES(8,'x','x','duplicate','2026-01-01 00:00:00+00:00')",
          "INSERT INTO llm_generations(post_comment_job_id,provider,model,prompt,created_at) VALUES(99999,'x','x','missing parent','2026-01-01 00:00:00+00:00')",
          "INSERT INTO post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at) VALUES(99999,'retry','x','x','unknown','unknown','2026-01-01 00:00:00+00:00')",
          "INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,next_attempt_at,created_at,updated_at) VALUES(99999,-1,999,'x','x','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
          "UPDATE post_comment_jobs SET status='sent' WHERE id=17", // must fail: no sent_at
          "UPDATE post_comment_jobs SET status='future' WHERE id=17",
          "UPDATE post_comment_jobs SET attempts=-1 WHERE id=17",
          "UPDATE post_comment_jobs SET operator_retry_only=2 WHERE id=17",
          "UPDATE post_comment_job_operator_audit SET actor='' WHERE post_comment_job_id=17",
          "UPDATE post_comment_job_operator_audit SET reason='' WHERE post_comment_job_id=17",
          "UPDATE llm_generations SET used_chat_message_ids='{}' WHERE id=10",
          "UPDATE post_history_entries SET status='ready' WHERE post_comment_job_id=17",
          "UPDATE post_history_entries SET status='ignored',summary='x' WHERE post_comment_job_id=17",
        ]{assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM post_comment_jobs WHERE status='sent'"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM post_comment_jobs WHERE status='delivery_unknown'"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM post_comment_jobs WHERE id=17 AND status='pending'"
            )
            .await,
            1
        );
    }
    println!("actual_first_comment_storage_direct_final=pass rows=32 floors=4 first_ids=10/9/17/11 constraint_refusals=15 vectors_text_only=true writable_runtime_supported=false target_untouched=true");
}

/// The exact source admits a nullable immediate self-FK, including legacy
/// self-reference/cycles constructed by source updates. This is a storage-only
/// policy rehearsal; no action/operation/Telegram execution or handler.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --manual-moderation"]
async fn actual_manual_moderation_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, model::compute_rows_sha256, read_snapshot_file,
        sequences::read_sequence_manifest, write_snapshot_file, LogicalValue,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = [
        "manual_moderation_actions",
        "manual_moderation_batches",
        "manual_moderation_events",
        "manual_moderation_operations",
        "manual_sender_chat_operations",
    ]
    .map(str::to_string)
    .to_vec();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 24);
    let snapshot = read_snapshot_file(path).unwrap();
    for (n, c, fks) in [
        ("manual_moderation_actions", 7, 2),
        ("manual_moderation_batches", 5, 0),
        ("manual_moderation_events", 4, 2),
        ("manual_moderation_operations", 4, 2),
        ("manual_sender_chat_operations", 4, 0),
    ] {
        assert_eq!(snapshot.rows_by_table[n].len(), c);
        assert_eq!(snapshot.table(n).unwrap().foreign_keys.len(), fks);
    }
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    async fn enable_fk(con: &turso::Connection) {
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(con, "PRAGMA foreign_keys").await, 1);
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    let orphan = out.join("orphan-target.db");
    for p in [&reference, &target, &probe, &orphan] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    assert!(run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native
        ],
        false
    )
    .contains("self-FK table must use initially deferred"));
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
            "--domain",
            "manual-moderation-v1",
        ],
        true,
    );
    // Opt-in policy is frozen in the checksummed manifest; a normal import
    // cannot silently acquire it. Ordinary/materialized import is refused.
    let m = anatase_turso_migration::native_schema::read_native_schema_manifest(native).unwrap();
    assert_eq!(
        m.evidence.import_policy,
        Some(anatase_turso_migration::native_schema::NativeImportPolicy::ManualModerationV1)
    );
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            path,
            "--native-manifest",
            native,
            "--turso-path",
            t,
            "--target-quiesced",
            "true"
        ],
        false
    )
    .contains("native import policy and explicit domain must match"));
    assert!(run(
        &[
            "import-native",
            "--snapshot",
            path,
            "--native-manifest",
            native,
            "--turso-path",
            t,
            "--target-quiesced",
            "true"
        ],
        false
    )
    .contains("requires explicit streamed"));
    for (name, mutation) in [
        (
            "missing-partial-unique",
            "DROP INDEX manual_moderation_one_inflight_action_idx",
        ),
        (
            "extra-index",
            "CREATE INDEX extra_manual_index ON manual_moderation_actions(supersedes_action_id)",
        ),
    ] {
        let bad = out.join(format!("{name}.db"));
        let bad_manifest = out.join(format!("{name}.json"));
        create(&bad, &ddl).await;
        {
            let db = turso::Builder::new_local(bad.to_str().unwrap())
                .build()
                .await
                .unwrap();
            db.connect().unwrap().execute(mutation, ()).await.unwrap();
        }
        assert!(run(
            &[
                "capture-native-schema-streamed",
                "--snapshot",
                path,
                "--reference-path",
                bad.to_str().unwrap(),
                "--out",
                bad_manifest.to_str().unwrap(),
                "--domain",
                "manual-moderation-v1"
            ],
            false
        )
        .contains("requires exact authored native DDL and indexes"));
    }
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "manual-moderation-v1",
    ];
    // Parent groups precede the whole action batch (5 batches of parents,
    // then action batch, then dependent events/operations). Crash before and
    // after the action ledger, never commit temporary NULL pointers.
    let fail = [args.as_slice(), &["--fail-after-batches", "5"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        enable_fk(&con).await;
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM manual_moderation_actions").await,
            0
        );
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM _turso_migration_batches").await,
            5
        );
    }
    let fail = [args.as_slice(), &["--fail-after-batches", "1"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        enable_fk(&con).await;
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM manual_moderation_actions").await,
            7
        );
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM _turso_migration_batches WHERE table_name='manual_moderation_actions'").await,1);
        assert_eq!(
            scalar(
                &con,
                "SELECT supersedes_action_id FROM manual_moderation_actions WHERE id=1"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT supersedes_action_id FROM manual_moderation_actions WHERE id=2"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT supersedes_action_id FROM manual_moderation_actions WHERE id=6"
            )
            .await,
            6
        );
    }
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![
            ("manual_moderation_actions", 9),
            ("manual_moderation_batches", 7),
            ("manual_moderation_events", 6),
            ("manual_moderation_operations", 6),
            ("manual_sender_chat_operations", 6)
        ]
    );
    for cmd in ["replay-native", "replay-native-cascade-rehearsal"] {
        assert!(run(
            &[
                cmd,
                "--snapshot",
                path,
                "--native-manifest",
                native,
                "--turso-path",
                t,
                "--target-quiesced",
                "true"
            ],
            false
        )
        .contains("direct-final only"));
    }
    // A forged missing pointer is independently recomputed with valid row
    // digest. First scan can insert all rows; second scan fails after one
    // successful pointer update. Entire action transaction+ledger must roll back.
    let mut broken = snapshot.clone();
    broken
        .rows_by_table
        .get_mut("manual_moderation_actions")
        .unwrap()[1]
        .values
        .insert("supersedes_action_id".into(), LogicalValue::Int(99999));
    broken.header.rows_sha256 = compute_rows_sha256(&broken.header.tables, &broken.rows_by_table);
    let bad = out.join("broken-pointer.jsonl");
    write_snapshot_file(&broken, bad.to_str().unwrap()).unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            bad.to_str().unwrap(),
            "--native-manifest",
            native,
            "--turso-path",
            orphan.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--batch-size",
            "2",
            "--domain",
            "manual-moderation-v1"
        ],
        false
    )
    .contains("self-FK fill failed"));
    {
        let db = turso::Builder::new_local(orphan.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        enable_fk(&con).await;
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM manual_moderation_batches").await,
            5
        );
        assert_eq!(
            scalar(&con, "SELECT COUNT(*) FROM manual_moderation_actions").await,
            0
        );
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM _turso_migration_batches WHERE table_name='manual_moderation_actions'").await,0);
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'"
            )
            .await,
            0
        );
    }
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            path,
            "--native-manifest",
            native,
            "--turso-path",
            orphan.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--batch-size",
            "2",
            "--domain",
            "manual-moderation-v1"
        ],
        false
    )
    .contains("another import"));
    // Source PG accepts infinite expiry; lexical ordering only admitted for
    // finite canonical times. This must refuse before target claim.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE public.manual_moderation_actions SET expires_at='infinity' WHERE id=1",
    )
    .await;
    let bad_time = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, bad_time.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            bad_time.to_str().unwrap(),
            "--native-manifest",
            native,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "manual-moderation-v1"
        ],
        false
    )
    .contains("manual moderation manual_moderation_actions.expires_at"));
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    // Reopen independent copy for allocator and SQL constraint evidence only;
    // no actual action/status transition is executed and original is untouched.
    let copy = out.join("constraint-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = out.join("final-target.db-wal");
    if wal.exists() {
        std::fs::copy(wal, out.join("constraint-copy.db-wal")).unwrap();
    }
    {
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        enable_fk(&con).await;
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM manual_moderation_actions WHERE status='unknown'"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM manual_moderation_operations WHERE status='unknown'"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM manual_moderation_batches WHERE status='unknown'"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM manual_sender_chat_operations WHERE status='unknown'"
            )
            .await,
            1
        );
        assert_eq!(con.execute("INSERT INTO manual_moderation_batches(chat_id,actor_user_id,source_message_id,command,created_at,updated_at) VALUES(-1004242,7001,999,'copy','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM manual_moderation_batches WHERE source_message_id=999"
            )
            .await,
            8
        );
        assert_eq!(con.execute("INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at) VALUES(8,-1004242,7999,7001,'warn','unknown','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM manual_moderation_actions WHERE target_user_id=7999"
            )
            .await,
            10
        );
        assert_eq!(con.execute("INSERT INTO manual_moderation_events(batch_id,action_id,chat_id,target_user_id,actor_user_id,event,created_at) VALUES(8,10,-1004242,7999,7001,'unknown','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM manual_moderation_events WHERE action_id=10"
            )
            .await,
            7
        );
        assert_eq!(con.execute("INSERT INTO manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,created_at,updated_at) VALUES(8,10,-1004242,7999,7001,'apply','unknown','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM manual_moderation_operations WHERE action_id=10"
            )
            .await,
            7
        );
        assert_eq!(con.execute("INSERT INTO manual_sender_chat_operations(chat_id,command_message_id,sender_chat_id,actor_user_id,action,status,created_at) VALUES(-1004242,999,-1005999,7001,'ban','unknown','2026-01-01 00:00:00+00:00')",()).await.unwrap(),1);
        assert_eq!(
            scalar(
                &con,
                "SELECT id FROM manual_sender_chat_operations WHERE command_message_id=999"
            )
            .await,
            7
        );
        // Five partial unique safety indexes, immediate pointer restriction,
        // expiry and reconciliation source CHECKs must actually enforce.
        for invalid in [
          "INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at) VALUES(8,-1004242,7005,7001,'ban','applied','2026-01-01 00:00:00+00:00')",
          "INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at) VALUES(8,-1004242,7004,7001,'warn','pending','2026-01-01 00:00:00+00:00')",
          "INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at) VALUES(2,-1004242,7003,7001,'mute','failed','2026-01-01 00:00:00+00:00')",
          "INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at) VALUES(1,-1004242,7002,7001,'warn','failed','2026-01-01 00:00:00+00:00')",
          "INSERT INTO manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,created_at,updated_at) VALUES(3,4,-1004242,7004,7001,'legacy','pending','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
          "DELETE FROM manual_moderation_actions WHERE id=2",
          "UPDATE manual_moderation_actions SET supersedes_action_id=99999 WHERE id=1",
          "UPDATE manual_moderation_actions SET expires_at=created_at WHERE id=1",
          "UPDATE manual_sender_chat_operations SET reconciled_at=created_at WHERE command_message_id=202",
        ]{assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT supersedes_action_id FROM manual_moderation_actions WHERE id=1"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT supersedes_action_id FROM manual_moderation_actions WHERE id=2"
            )
            .await,
            1
        );
        // Action 7 has no event/self-reference, one CASCADE operation only.
        assert_eq!(
            con.execute("DELETE FROM manual_moderation_actions WHERE id=7", ())
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM manual_moderation_operations WHERE action_id=7"
            )
            .await,
            0
        );
    }
    println!("actual_manual_moderation_storage_direct_final=pass rows=24 floors=5 cycle_self_preserved=true interrupted_before_after_action=true pointer_fill_rollback=true uniqueness_refusals=5 writable_runtime_supported=false target_untouched=true");
}

/// One physical forward-FK-closed archive fixture, not complete production
/// schema. Exact staged selector DDL pinned independently; no handler, mock
/// dispatch, Telegram/provider/network I/O here. Runtime gate uses a copy.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-archive"]
async fn actual_combined_archive_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let expected = [
        ("post_comment_jobs", 2),
        ("telegram_chat_member_events", 4),
        ("telegram_chat_member_snapshots", 2),
        ("telegram_chat_users", 2),
        ("telegram_message_edits", 1),
        ("telegram_message_reaction_counts", 2),
        ("telegram_message_reactions", 4),
        ("telegram_messages", 2),
        ("telegram_poll_answers", 2),
        ("telegram_poll_inbox", 2),
        ("telegram_poll_option_events", 2),
        ("telegram_profile_refresh_intents", 1),
        ("telegram_update_inbox", 4),
        ("telegram_user_profiles", 2),
        ("telegram_username_aliases", 2),
    ];
    let names = expected
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 34);
    let snapshot = read_snapshot_file(path).unwrap();
    assert_eq!(snapshot.header.tables.len(), 15);
    for (n, c) in expected {
        assert_eq!(snapshot.rows_by_table[n].len(), c);
    }
    let fks = snapshot
        .header
        .tables
        .iter()
        .flat_map(|t| {
            t.foreign_keys
                .iter()
                .map(|f| (t.name.as_str(), f.ref_table.as_str(), f.on_delete.as_str()))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        fks,
        vec![
            ("telegram_poll_answers", "telegram_messages", "CASCADE"),
            (
                "telegram_poll_option_events",
                "telegram_messages",
                "CASCADE"
            )
        ]
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for p in [&reference, &target, &probe] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native_path = out.join("native-manifest.json");
    let sequence_path = out.join("sequences.json");
    let native = native_path.to_str().unwrap();
    let sequences = sequence_path.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            native,
        ],
        true,
    );
    // Individual domains are not silently broadened to combined selections.
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            path,
            "--native-manifest",
            native,
            "--turso-path",
            t,
            "--target-quiesced",
            "true",
            "--domain",
            "reaction-v1"
        ],
        false
    )
    .contains("incompatible source table set"));
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        native,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "archive-combined-v1",
    ];
    let fail = [args.as_slice(), &["--fail-after-batches", "3"]].concat();
    assert!(run(&fail, false).contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            sequences,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            sequences,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            sequences,
            "--native-manifest",
            native,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let seq = read_sequence_manifest(sequences).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        vec![
            ("post_comment_jobs", 2),
            ("telegram_chat_member_events", 6),
            ("telegram_message_edits", 3),
            ("telegram_message_reactions", 8),
            ("telegram_messages", 4)
        ]
    );
    // Reopen physical file and observe all prior fixtures together. No
    // dispatch/ACK or activation; keep exact artifact for independent gate.
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in [
            ("post_comment_jobs", 2),
            ("telegram_chat_member_events", 6),
            ("telegram_message_edits", 3),
            ("telegram_message_reactions", 8),
            ("telegram_messages", 4),
        ] {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id=9901"
            )
            .await,
            0
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_update_inbox WHERE bot_id=7001 AND status='pending'"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_update_inbox WHERE bot_id=7001 AND status='done'"
            )
            .await,
            1
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_update_inbox WHERE bot_id=7002 AND status='dead'"
            )
            .await,
            1
        );
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001 AND status='pending' AND attempts=0").await,1);
        let mut r=con.query("SELECT payload FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001",()).await.unwrap();
        let payload = serde_json::from_str::<serde_json::Value>(
            &r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
        )
        .unwrap();
        assert_eq!(payload["message"]["message_id"], 9901);
        assert_eq!(payload["message"]["chat"]["id"], -1004242);
        assert_eq!(payload["message"]["from"]["id"], 900111);
        assert_eq!(
            payload["message"]["text"],
            "combined import pending runtime"
        );
        drop(r);
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_chat_member_events WHERE actor_user_id=7001 AND old_status='left' AND new_status='member'").await,2);
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM telegram_chat_member_events WHERE actor_user_id IS NULL"
            )
            .await,
            1
        );
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_message_reactions WHERE user_id IS NULL AND actor_chat_id IS NULL").await,1);
        let mut r=con.query("SELECT message_count,member_status,member_observed_at FROM telegram_chat_users WHERE chat_id=-1004242 AND telegram_user_id=7002",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 2);
        assert_eq!(row.get::<String>(1).unwrap(), "left");
        assert_eq!(
            row.get::<String>(2).unwrap(),
            "2026-01-01 00:00:00.123457+00:00"
        );
        drop(r);
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_poll_answers WHERE chat_id=-1004242 AND message_id=101").await,2);
        assert_eq!(scalar(&con,"SELECT COUNT(*) FROM telegram_poll_option_events WHERE chat_id=-1004242 AND message_id=101").await,2);
        assert_eq!(
            scalar(
                &con,
                "SELECT COUNT(*) FROM post_comment_jobs WHERE status='sent'"
            )
            .await,
            1
        );
    }
    // Combined domain requires BOTH independently proven index contracts.
    for (name, mutation, expected_error) in [
        (
            "reaction-index",
            "DROP INDEX telegram_message_reactions_unique_event_idx",
            "missing native reaction expression index",
        ),
        (
            "membership-index",
            "DROP INDEX telegram_chat_member_events_dedup_idx",
            "incompatible native membership nonunique indexes",
        ),
    ] {
        let bad = out.join(format!("missing-{name}.db"));
        let bad_manifest = out.join(format!("missing-{name}.json"));
        create(&bad, &ddl).await;
        {
            let db = turso::Builder::new_local(bad.to_str().unwrap())
                .build()
                .await
                .unwrap();
            db.connect().unwrap().execute(mutation, ()).await.unwrap();
        }
        run(
            &[
                "capture-native-schema-streamed",
                "--snapshot",
                path,
                "--reference-path",
                bad.to_str().unwrap(),
                "--out",
                bad_manifest.to_str().unwrap(),
            ],
            true,
        );
        assert!(run(
            &[
                "import-native-streamed",
                "--snapshot",
                path,
                "--native-manifest",
                bad_manifest.to_str().unwrap(),
                "--turso-path",
                bad.to_str().unwrap(),
                "--target-quiesced",
                "true",
                "--domain",
                "archive-combined-v1"
            ],
            false
        )
        .contains(expected_error));
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected_error) in [
      ("UPDATE public.telegram_poll_inbox SET expires_at='infinity' WHERE target='poll:fixture'","combined archive telegram_poll_inbox.expires_at"),
      ("UPDATE public.telegram_poll_inbox SET expires_at='2026-01-03 00:00:00.000001+00' WHERE target='poll:fixture'; UPDATE public.telegram_message_reactions SET new_reactions='[{\"type\":\"future\"}]' WHERE id=1","outside supported typed Telegram"),
    ]{
       exec(&mut pg,sql).await;let bad=out.join("bad-combined.jsonl");if bad.exists(){std::fs::remove_file(&bad).unwrap();}export_snapshot_to_file_ordered(&url,"public",&names,bad.to_str().unwrap()).await.unwrap();
       assert!(run(&["import-native-streamed","--snapshot",bad.to_str().unwrap(),"--native-manifest",native,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","archive-combined-v1"],false).contains(expected_error));
       let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();let con=db.connect().unwrap();assert_eq!(scalar(&con,"SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'").await,0);
    }
    println!("actual_combined_archive_native_direct_final=pass tables=15 rows=34 floors=5 typed_pending=1 legacy_other_bots=3 external_reverse_fks=17 domain_refusals=5 target_untouched=true");
}

/// Actual derived storage schema: direct-final transfer only. No workers,
/// providers, real Telegram, native vector index or live replay.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --derived-storage"]
async fn actual_derived_archive_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("sticker_message_embeddings", 2),
        ("telegram_linked_chat_cache", 2),
        ("telegram_message_embeddings", 2),
        ("telegram_message_embeddings_gemma", 1),
        ("telegram_message_embeddings_gemma2", 2),
        ("telegram_message_url_evidence", 2),
        ("telegram_message_url_evidence_runs", 2),
        ("telegram_messages", 3),
        ("telegram_qr_scan_jobs", 3),
        ("telegram_url_shadow_observations", 1),
        ("telegram_url_shadow_refresh_jobs", 3),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let path = file.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &names, path)
        .await
        .unwrap();
    assert_eq!(count, 23);
    let snap = read_snapshot_file(path).unwrap();
    assert_eq!(snap.header.tables.len(), 11);
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    let fks = snap
        .header
        .tables
        .iter()
        .flat_map(|t| t.foreign_keys.iter())
        .collect::<Vec<_>>();
    assert_eq!(fks.len(), 7);
    for fk in fks {
        assert_eq!(fk.ref_table, "telegram_messages");
        assert_eq!(fk.on_delete, "CASCADE");
    }
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for p in [&reference, &target, &probe] {
        create(p, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        path,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "archive-derived-storage-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            path,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            path,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", path, "--turso-path", t], true);
    let floors = [
        ("telegram_messages", 5),
        ("telegram_qr_scan_jobs", 5),
        ("telegram_url_shadow_refresh_jobs", 5),
    ];
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        // Confirm no empty run/drop/superseded job/invalidated embedding was
        // manufactured or repaired by import; source facts survive unchanged.
        for sql in [
            "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=201 AND source='telegram_entity' AND length(target_sha256)=64",
            "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=201 AND source='qr' AND qr_relation='external' AND privacy_sensitive=1",
            "SELECT count(*) FROM telegram_message_url_evidence_runs WHERE message_id=202 AND target_count=0 AND source_fingerprint='ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'",
            "SELECT count(*) FROM telegram_qr_scan_jobs WHERE message_id=202 AND status='failed' AND error_kind='message_media_superseded' AND lease_generation=8 AND lease_expires_at IS NULL",
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=203 AND status='retry_wait' AND lease_reclaim_count=1",
            "SELECT count(*) FROM telegram_url_shadow_refresh_jobs WHERE instance_id='fixture-a' AND status='leased' AND lease_generation=5",
            "SELECT count(*) FROM telegram_url_shadow_refresh_jobs WHERE instance_id='fixture-b' AND status='pending'",
            "SELECT count(*) FROM telegram_linked_chat_cache WHERE linked_chat_id IS NULL",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        for sql in [
            "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=202",
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=202",
        ] {
            assert_eq!(scalar(&con, sql).await, 0, "{sql}");
        }
        // Each stored vector is still the exact PostgreSQL textual value,
        // compared by full import audit. Check explicit dimensionality and
        // finite coordinates against the actual vector and halfvec types.
        for (table, dim) in [
            ("telegram_message_embeddings", 312),
            ("telegram_message_embeddings_gemma", 768),
            ("telegram_message_embeddings_gemma2", 512),
            ("sticker_message_embeddings", 512),
        ] {
            let mut rows = con
                .query(
                    &format!("SELECT embedding FROM {table} WHERE status='ready'"),
                    (),
                )
                .await
                .unwrap();
            let text = rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap();
            let values: Vec<f32> = serde_json::from_str(&text).unwrap();
            assert_eq!(values.len(), dim);
            assert!(values.iter().all(|v| v.is_finite()));
            assert!(rows.next().await.unwrap().is_none());
        }
    }
    // A compatible-looking manifest without a source-required index may
    // be captured generically, but exact derived domain refuses it preclaim.
    let bad_schema = out.join("missing-required-index.db");
    let bad_manifest = out.join("missing-required-index.json");
    create(&bad_schema, &ddl).await;
    {
        let db = turso::Builder::new_local(bad_schema.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect()
            .unwrap()
            .execute("DROP INDEX telegram_qr_scan_jobs_ready_idx", ())
            .await
            .unwrap();
    }
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            path,
            "--reference-path",
            bad_schema.to_str().unwrap(),
            "--out",
            bad_manifest.to_str().unwrap(),
        ],
        true,
    );
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            path,
            "--native-manifest",
            bad_manifest.to_str().unwrap(),
            "--turso-path",
            bad_schema.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "archive-derived-storage-v1"
        ],
        false
    )
    .contains("authored domain requires exact native DDL and indexes"));
    // Fresh probe rejects malformed source domain before target ownership.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected_error) in [
      ("UPDATE telegram_message_url_evidence SET target_sha256='short' WHERE source='telegram_entity'","unsupported derived archive hash representation"),
      ("UPDATE telegram_message_url_evidence SET target_sha256=repeat('a',64) WHERE source='telegram_entity'; UPDATE telegram_qr_scan_jobs SET lease_expires_at='infinity' WHERE status='pending'","derived archive telegram_qr_scan_jobs.lease_expires_at"),
    ] {
        exec(&mut pg,sql).await;
        let bad=out.join("bad-derived.jsonl");
        if bad.exists(){std::fs::remove_file(&bad).unwrap();}
        export_snapshot_to_file_ordered(&url,"public",&names,bad.to_str().unwrap()).await.unwrap();
        assert!(run(&["import-native-streamed","--snapshot",bad.to_str().unwrap(),"--native-manifest",n,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","archive-derived-storage-v1"],false).contains(expected_error));
        let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();
        let con=db.connect().unwrap();
        assert_eq!(scalar(&con,"SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'").await,0);
        assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_messages").await,0);
    }
    // Only on a separate copied target. Do not mutate final-target or run
    // worker code; foreign keys are per-connection and must be enabled.
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    // Exact first new IDs are beyond both retained rows and allocated/
    // rolled-back source sequence high water. No workers start.
    con.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,source_channel_id,source_message_id,is_automatic_forward,text,raw_json,created_at,reply_to_message_id,reply_to_user_id,sender_chat_id,via_bot_id,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,edited_at,edit_count,deleted_by_bot_at,deleted_by_bot_reason,deleted_by_bot_actor_id,spam_marked_at,spam_reason,spam_source,spam_marked_by_user_id,updated_at,spam_type,is_forwarded,poll_previous_text,poll_options,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at) SELECT chat_id,999,user_id,source_channel_id,source_message_id,is_automatic_forward,text,raw_json,created_at,reply_to_message_id,reply_to_user_id,sender_chat_id,via_bot_id,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,edited_at,edit_count,deleted_by_bot_at,deleted_by_bot_reason,deleted_by_bot_actor_id,spam_marked_at,spam_reason,spam_source,spam_marked_by_user_id,updated_at,spam_type,is_forwarded,poll_previous_text,poll_options,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at FROM telegram_messages WHERE chat_id=-1004242 AND message_id=203",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM telegram_messages WHERE message_id=999"
        )
        .await,
        6
    );
    con.execute("INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id,retry_at,created_at,updated_at) VALUES(-1004242,999,'new-qr','new-unique','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM telegram_qr_scan_jobs WHERE file_unique_id='new-unique'"
        )
        .await,
        6
    );
    con.execute("INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision,retry_at,created_at,updated_at) VALUES('fixture-new',-1004242,7001,'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM telegram_url_shadow_refresh_jobs WHERE instance_id='fixture-new'"
        )
        .await,
        6
    );
    // Stale old lease must not affect persisted superseded job. SQL
    // predicate matches old PG finalizer; this is storage-only rehearsal.
    assert_eq!(con.execute("UPDATE telegram_qr_scan_jobs SET status='succeeded' WHERE message_id=202 AND status='leased' AND lease_generation=7",()).await.unwrap(),0);
    for invalid in [
        "UPDATE telegram_qr_scan_jobs SET reference_count=65 WHERE message_id=203",
        "UPDATE telegram_qr_scan_jobs SET lease_generation=-1 WHERE message_id=203",
        "UPDATE telegram_message_url_evidence SET qr_relation='external' WHERE source='telegram_entity'",
        "UPDATE telegram_message_url_evidence_runs SET target_count=-1 WHERE message_id=202",
        "UPDATE telegram_message_embeddings_gemma2 SET status='ready' WHERE message_id=203",
        "UPDATE telegram_message_embeddings_gemma SET lease_reclaim_count=-1 WHERE message_id=201",
        "UPDATE telegram_url_shadow_refresh_jobs SET instance_id='' WHERE status='pending'",
        "UPDATE telegram_url_shadow_observations SET evidence='[]'",
        "UPDATE telegram_message_url_evidence SET message_id=999999 WHERE source='telegram_entity'",
    ] {assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
    assert_eq!(
        con.execute(
            "DELETE FROM telegram_messages WHERE chat_id=-1004242 AND message_id=201",
            ()
        )
        .await
        .unwrap(),
        1
    );
    for table in [
        "telegram_message_url_evidence",
        "telegram_message_url_evidence_runs",
        "telegram_message_embeddings",
        "telegram_message_embeddings_gemma",
        "telegram_message_embeddings_gemma2",
        "sticker_message_embeddings",
        "telegram_qr_scan_jobs",
    ] {
        assert_eq!(
            scalar(
                &con,
                &format!("SELECT count(*) FROM {table} WHERE chat_id=-1004242 AND message_id=201")
            )
            .await,
            0
        );
    }
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_derived_archive_storage_direct_final=pass tables=11 rows=23 floors=3 fk_cascade=7 stale_lease_refused=true domain_refusals=3 first_ids=6/6/6 vector_text_only=true target_untouched=true");
}

/// Actual source label events are a provenance input, not action authority.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --spam-label"]
async fn actual_spam_label_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = vec!["spam_label_events".to_owned()];
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        5
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "spam-label-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "1"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        [("spam_label_events", 7)]
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='spam_label_events'"
            )
            .await,
            7
        );
        let mut rows=con.query("SELECT id,label,source FROM spam_label_events WHERE chat_id=-1004242 AND telegram_user_id=7001 ORDER BY created_at DESC,id DESC LIMIT 1",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 3);
        assert_eq!(row.get::<String>(1).unwrap(), "not_spam");
        assert_eq!(row.get::<String>(2).unwrap(), "owner_review");
        assert!(rows.next().await.unwrap().is_none());
        let mut r = con
            .query("SELECT evidence FROM spam_label_events WHERE id=1", ())
            .await
            .unwrap();
        let v: serde_json::Value =
            serde_json::from_str(&r.next().await.unwrap().unwrap().get::<String>(0).unwrap())
                .unwrap();
        assert_eq!(v[0]["exact"].as_i64(), Some(9007199254740993));
        drop(r);
        assert_eq!(scalar(&con,"SELECT count(*) FROM spam_label_events WHERE id=4 AND source='legacy_backfill' AND operator_telegram_user_id IS NULL AND json_type(evidence)='object'").await,1);
        assert_eq!(scalar(&con,"SELECT count(*) FROM spam_label_events WHERE chat_id=-1004243 AND telegram_user_id=7001 AND label='spam'").await,1);
    }
    // Before ownership, refuse missing ordered source index / nonfinite time.
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect()
            .unwrap()
            .execute("DROP INDEX spam_label_events_subject_idx", ())
            .await
            .unwrap();
    }
    let bad_manifest = out.join("missing-index.json");
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            probe.to_str().unwrap(),
            "--out",
            bad_manifest.to_str().unwrap(),
        ],
        true,
    );
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            p,
            "--native-manifest",
            bad_manifest.to_str().unwrap(),
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "spam-label-v1"
        ],
        false
    )
    .contains("authored domain requires exact native DDL and indexes"));
    let bad = out.join("bad-time.db");
    create(&bad, &ddl).await;
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE spam_label_events SET created_at='infinity' WHERE id=1",
    )
    .await;
    let badfile = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            bad.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "spam-label-v1"
        ],
        false
    )
    .contains("spam-label created_at"));
    {
        let db = turso::Builder::new_local(bad.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    // Only on a physically independent copy; first new label never reuses
    // either a deleted or rolled-back PG sequence allocation.
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason,created_at) VALUES(-1004242,7001,'not_spam','owner_manual','synthetic new','2026-01-02 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM spam_label_events WHERE reason='synthetic new'"
        )
        .await,
        8
    );
    for invalid in [
        "UPDATE spam_label_events SET label='future' WHERE id=8",
        "UPDATE spam_label_events SET source='future' WHERE id=8",
        "UPDATE spam_label_events SET evidence='not-json' WHERE id=8",
    ] {
        assert!(con.execute(invalid, ()).await.is_err(), "{invalid}");
    }
    println!("actual_spam_label_native_direct_final=pass rows=5 floor=7 first_new_id=8 latest_tie=ham domain_refusals=2 target_untouched=true");
}

/// Synthetic actual audit/action relations. Storage transfer only: no
/// challenge solving, real restrictions, workers, providers or Telegram.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --audit-action"]
async fn actual_audit_action_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("moderation_decision_budget", 2),
        ("moderation_decision_jobs", 7),
        ("moderation_text_observations", 2),
        ("new_user_audit_jobs", 4),
        ("telegram_new_user_profile_audits", 3),
        ("telegram_risk_captcha_challenges", 3),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        21
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .map(|t| t.columns.len())
            .sum::<usize>(),
        230
    );
    let fk = snap
        .header
        .tables
        .iter()
        .flat_map(|t| {
            t.foreign_keys
                .iter()
                .map(move |f| (t.name.as_str(), f.ref_table.as_str(), f.on_delete.as_str()))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        fk,
        [
            (
                "telegram_new_user_profile_audits",
                "moderation_decision_jobs",
                "SET NULL"
            ),
            (
                "telegram_risk_captcha_challenges",
                "moderation_decision_jobs",
                "NO ACTION"
            )
        ]
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "audit-action-storage-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        [("moderation_decision_jobs", 10), ("new_user_audit_jobs", 6)]
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for sql in [
            "SELECT count(*) FROM new_user_audit_jobs WHERE id=1 AND status='processing' AND generation_fence=7 AND audit_generation=2",
            "SELECT count(*) FROM new_user_audit_jobs WHERE id=2 AND status='succeeded' AND materialization_status='processing' AND generation_fence=8 AND materialization_fence=4 AND audit_generation=3",
            "SELECT count(*) FROM telegram_new_user_profile_audits WHERE telegram_user_id=7001 AND message_count=9007199254740993 AND telegram_user_id_spam_probability='0.875' AND risk_decision_job_id=5",
            "SELECT count(*) FROM telegram_new_user_profile_audits WHERE telegram_user_id=7002 AND avg_message_len='NaN' AND risk_decision_job_id=4",
            "SELECT count(*) FROM telegram_risk_captcha_challenges WHERE telegram_user_id=7001 AND decision_job_id=5 AND audit_job_id IS NULL AND status='pending' AND ban_on_failure=1",
            "SELECT count(*) FROM telegram_risk_captcha_challenges WHERE telegram_user_id=7002 AND decision_job_id IS NULL AND audit_job_id=2 AND status='setting_up'",
            "SELECT count(*) FROM telegram_risk_captcha_challenges WHERE telegram_user_id=7003 AND audit_job_id=3 AND status='setup_failed'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='moderation_decision_jobs'"
            )
            .await,
            10
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='new_user_audit_jobs'"
            )
            .await,
            6
        );
    }
    // Actual source nonfinite lease refuses before target ownership.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE new_user_audit_jobs SET lease_expires_at='infinity' WHERE id=1",
    )
    .await;
    let badfile = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "audit-action-storage-v1"
        ],
        false
    )
    .contains("audit-action new_user_audit_jobs.lease_expires_at"));
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    // Physical copy only; all action statuses remain recorded data, no
    // calls to provider or handler. Per-connection FK enforcement checked.
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    // Deletion of challenged decision cannot null profile pointer. A
    // different unchallenged parent can SET NULL.
    assert!(con
        .execute("DELETE FROM moderation_decision_jobs WHERE id=5", ())
        .await
        .is_err());
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_new_user_profile_audits WHERE risk_decision_job_id=5"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM moderation_decision_jobs WHERE id=5"
        )
        .await,
        1
    );
    assert_eq!(
        con.execute("DELETE FROM moderation_decision_jobs WHERE id=4", ())
            .await
            .unwrap(),
        1
    );
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_new_user_profile_audits WHERE telegram_user_id=7002 AND risk_decision_job_id IS NULL").await,1);
    // audit_job_id is intentionally logical only: do not invent a source
    // FK. Existing challenge is preserved unchanged; this is not authority.
    assert_eq!(
        con.execute("DELETE FROM new_user_audit_jobs WHERE id=3", ())
            .await
            .unwrap(),
        1
    );
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_risk_captcha_challenges WHERE audit_job_id=3 AND status='setup_failed'").await,1);
    assert_eq!(con.execute("UPDATE new_user_audit_jobs SET status='failed' WHERE id=1 AND generation_fence=6 AND status='processing'",()).await.unwrap(),0);
    assert_eq!(con.execute("UPDATE new_user_audit_jobs SET materialization_status='succeeded' WHERE id=2 AND materialization_fence=3 AND materialization_status='processing'",()).await.unwrap(),0);
    con.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,materialization_next_attempt_at) VALUES(-1004242,7005,'new','fixture','{}','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM new_user_audit_jobs WHERE snapshot_hash='new'"
        )
        .await,
        7
    );
    for invalid in [
        "UPDATE telegram_risk_captcha_challenges SET audit_job_id=1 WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET decision_job_id=NULL WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET decision_job_id=99999 WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET correct_option=4 WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET restore_permissions='[]' WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET options='{}' WHERE telegram_user_id=7001",
        "UPDATE telegram_risk_captcha_challenges SET risk_score=101 WHERE telegram_user_id=7001",
        "UPDATE telegram_new_user_profile_audits SET telegram_user_id_spam_probability='not numeric' WHERE telegram_user_id=7001",
        "UPDATE telegram_new_user_profile_audits SET telegram_user_id_spam_probability='NaN' WHERE telegram_user_id=7001",
        "UPDATE telegram_new_user_profile_audits SET telegram_user_id_spam_probability='1.1' WHERE telegram_user_id=7001",
        "UPDATE telegram_new_user_profile_audits SET risk_contact_signals='{}' WHERE telegram_user_id=7001",
        "UPDATE telegram_new_user_profile_audits SET risk_contact_score=16 WHERE telegram_user_id=7001",
        "UPDATE new_user_audit_jobs SET generation_fence=-1 WHERE id=1",
        "UPDATE new_user_audit_jobs SET materialization_fence=-1 WHERE id=2",
    ] {assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_audit_action_storage_direct_final=pass tables=6 columns=230 rows=21 floors=2 first_audit_id=7 fk_atomic=true logical_audit_link_preserved=true stale_fence_refusals=2 vector_text_only=true target_untouched=true");
}

/// Actual forward-closed archive + Decision source + label + action storage
/// in one file. Source triggers verified/exercised upstream; no equivalent
/// target trigger or runtime writer/handler activation in this proof.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-decision"]
async fn actual_combined_decision_storage_direct_final_rehearsal() {
    actual_combined_decision_storage(false).await;
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-decision-avatar-review"]
async fn actual_combined_decision_avatar_review_storage_direct_final_rehearsal() {
    actual_combined_decision_storage(true).await;
}

async fn actual_combined_decision_storage(expanded: bool) {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let mut counts = vec![
        ("moderation_decision_budget", 2),
        ("moderation_decision_jobs", 7),
        ("moderation_text_observations", 2),
        ("new_user_audit_jobs", 4),
        ("post_comment_jobs", 2),
        ("spam_label_events", 7),
        ("telegram_chat_member_events", 4),
        ("telegram_chat_member_snapshots", 6),
        ("telegram_chat_users", 6),
        ("telegram_message_edits", 1),
        ("telegram_message_reaction_counts", 2),
        ("telegram_message_reactions", 4),
        ("telegram_messages", 9),
        ("telegram_new_user_profile_audits", 3),
        ("telegram_poll_answers", 2),
        ("telegram_poll_inbox", 2),
        ("telegram_poll_option_events", 2),
        ("telegram_profile_refresh_intents", 1),
        ("telegram_risk_captcha_challenges", 3),
        ("telegram_update_inbox", 4),
        ("telegram_user_profiles", 6),
        ("telegram_username_aliases", 2),
    ];
    if expanded {
        *counts
            .iter_mut()
            .find(|(name, _)| *name == "telegram_chat_users")
            .unwrap() = ("telegram_chat_users", 7);
        counts.extend([
            ("avatar_analysis_jobs", 3),
            ("avatar_image_analyses", 2),
            ("avatar_profile_assessments", 2),
            ("spammer_avatar_embeddings", 4),
            ("admin_events", 2),
            ("first_message_spam_analysis_jobs", 2),
            ("shared_spam_reputation", 3),
            ("spam_review_requests", 4),
            ("telegram_reports", 3),
            ("telegram_report_deliveries", 5),
        ]);
    }
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        if expanded { 112 } else { 81 }
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        if expanded { 8 } else { 4 }
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    for path in [&reference, &target] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "3",
        "--domain",
        if expanded {
            "combined-decision-avatar-review-storage-v1"
        } else {
            "combined-decision-storage-v1"
        },
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "4"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    let mut expected_floors = vec![
        ("moderation_decision_jobs", 10),
        ("new_user_audit_jobs", 6),
        ("post_comment_jobs", 2),
        ("spam_label_events", 9),
        ("telegram_chat_member_events", 6),
        ("telegram_message_edits", 3),
        ("telegram_message_reactions", 8),
        ("telegram_messages", 11),
    ];
    if expanded {
        expected_floors.extend([
            ("admin_events", 4),
            ("avatar_analysis_jobs", 5),
            ("first_message_spam_analysis_jobs", 4),
            ("spam_review_requests", 6),
            ("telegram_reports", 5),
        ]);
        expected_floors.sort_unstable();
    }
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        expected_floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in expected_floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        for sql in [
            "SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND user_id=7001 AND message_id=501 AND text='synthetic authored contribution' AND edited_at IS NULL AND created_at='2026-01-01 00:00:00+00:00' AND source_channel_id IS NULL AND sender_chat_id IS NULL",
            "SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND user_id=7001 AND message_id=500 AND json_type(raw_json,'$.new_chat_members')='array' AND created_at='2025-12-24 00:00:00+00:00'",
            "SELECT count(*) FROM telegram_chat_users WHERE chat_id=-1004242 AND telegram_user_id=7001 AND message_count=1 AND first_seen_at='2026-01-01 00:00:00+00:00' AND is_admin=0",
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7001 AND is_bot=0",
            "SELECT count(*) FROM telegram_chat_member_snapshots WHERE chat_id=-1004242 AND telegram_user_id=7001 AND is_present=1 AND is_admin=0",
            "SELECT count(*) FROM spam_label_events WHERE id=8 AND telegram_user_id=7001 AND label='spam' AND source='owner_manual'",
            "SELECT count(*) FROM telegram_new_user_profile_audits WHERE telegram_user_id=7001 AND risk_decision_job_id IS NULL AND risk_score=0 AND risk_decision_score=0 AND risk_contact_score=0",
            "SELECT count(*) FROM telegram_risk_captcha_challenges WHERE telegram_user_id=7001 AND decision_job_id=5 AND status='pending' AND setup_error_kind='decision_recheck'",
            "SELECT count(*) FROM telegram_new_user_profile_audits WHERE telegram_user_id=7002 AND risk_decision_job_id IS NULL",
            "SELECT count(*) FROM telegram_messages WHERE message_id=104 AND text='synthetic revised source'",
            "SELECT count(*) FROM spam_label_events WHERE telegram_user_id=7102 AND label='not_spam'",
            "SELECT count(*) FROM telegram_chat_member_snapshots WHERE telegram_user_id=7103 AND is_present=1 AND is_admin=1",
            "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7104 AND is_bot=1",
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001 AND status='pending'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(scalar(&con,"SELECT id FROM spam_label_events WHERE chat_id=-1004242 AND telegram_user_id=7001 ORDER BY created_at DESC,id DESC LIMIT 1").await,8);
        for table in [
            "spam_label_events",
            "telegram_new_user_profile_audits",
            "telegram_risk_captcha_challenges",
        ] {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT count(*) FROM {table} WHERE telegram_user_id=7101")
                )
                .await,
                0
            );
        }
        if expanded {
            for sql in [
                "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7001 AND profile_photo_file_id='synthetic-current-avatar-file' AND profile_photo_file_unique_id='synthetic-current-avatar-unique'",
                "SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7001 AND status='ready' AND embedding IS NOT NULL AND avatar_file_id IS NULL",
                "SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7001 AND status='processing' AND avatar_file_id='synthetic-running-file'",
                "SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7002 AND status='failed'",
                "SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004243 AND telegram_user_id=7001 AND status='pending'",
                "SELECT count(*) FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7002 AND status='pending' AND risk_score=30 AND notification_status='sent' AND notified_risk_score=85 AND notification_message_id=9202",
                "SELECT count(*) FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7003 AND status='confirmed_not_spam' AND notification_status='sent'",
                "SELECT count(*) FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7001 AND status='pending' AND notification_status='processing' AND risk_score=20 AND notification_delivery_risk_score=80 AND notification_delivery_review_threshold=75",
                "SELECT count(*) FROM new_user_audit_jobs WHERE id=2 AND telegram_user_id=7002 AND snapshot_hash='g2' AND audit_generation=3 AND materialization_fence=4 AND materialization_attempts=2",
            ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
            assert_eq!(scalar(&con,"SELECT count(*) FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7101").await,0);
        }
        // The native target contains no trigger implementations and cannot
        // be treated as authorization/action-ready storage.
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE type='trigger'"
            )
            .await,
            0
        );
    }
    if expanded {
        // Preserve the audited original. On a private copy only, exercise
        // actual cross-chat parent FK cascade with other subjects intact.
        let copy = out.join("mutation-copy.db");
        std::fs::copy(&target, &copy).unwrap();
        let wal = target.with_extension("db-wal");
        if wal.exists() {
            std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
        }
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert_eq!(
            con.execute(
                "DELETE FROM telegram_chat_users WHERE chat_id=-1004243 AND telegram_user_id=7001",
                ()
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(scalar(&con,"SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004243 AND telegram_user_id=7001").await,0);
        assert_eq!(scalar(&con,"SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7001").await,2);
        assert_eq!(scalar(&con,"SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7002").await,1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        drop(con);
        drop(db);
        run(&["audit", "--snapshot", p, "--turso-path", t], true);
        println!("actual_combined_decision_avatar_review_storage_direct_final=pass tables=32 rows=112 floors=13 source_trigger_revoke_edit_and_review_verified=true scoped_avatar_controls=true review_notification_history=true copy_fk=true target_storage_only=true target_untouched=true");
    } else {
        println!("actual_combined_decision_storage_direct_final=pass tables=22 rows=81 floors=8 source_trigger_revoke_and_edit_verified=true primary_7001=501,label8 clean_7101=502 ham_7102=503 admin_7103=504 bot_7104=505 target_storage_only=true target_untouched=true");
    }
}

/// Actual verified archive+URL pair, one physical target. Runtime gate is
/// independent, no QR/vector/shadow workers in this selected schema.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-url"]
async fn actual_combined_url_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("post_comment_jobs", 2),
        ("telegram_chat_member_events", 4),
        ("telegram_chat_member_snapshots", 2),
        ("telegram_chat_users", 2),
        ("telegram_message_edits", 1),
        ("telegram_message_reaction_counts", 2),
        ("telegram_message_reactions", 4),
        ("telegram_message_url_evidence", 2),
        ("telegram_message_url_evidence_runs", 2),
        ("telegram_messages", 4),
        ("telegram_poll_answers", 2),
        ("telegram_poll_inbox", 2),
        ("telegram_poll_option_events", 2),
        ("telegram_profile_refresh_intents", 1),
        ("telegram_update_inbox", 4),
        ("telegram_user_profiles", 2),
        ("telegram_username_aliases", 2),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        40
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        4
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "archive-combined-url-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    let expected_floors = [
        ("post_comment_jobs", 2),
        ("telegram_chat_member_events", 6),
        ("telegram_message_edits", 3),
        ("telegram_message_reactions", 8),
        ("telegram_messages", 6),
    ];
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        expected_floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in expected_floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        for sql in [
            "SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id=201 AND json_extract(raw_json,'$.entities[0].type')='text_link'",
            "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=201 AND source='telegram_entity' AND length(target_sha256)=64",
            "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=201 AND source='qr' AND qr_relation='external'",
            "SELECT count(*) FROM telegram_message_url_evidence_runs WHERE message_id=202 AND target_count=0",
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001 AND status='pending'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM telegram_message_url_evidence WHERE message_id=202"
            )
            .await,
            0
        );
        assert_eq!(scalar(&con,"SELECT count(*) FROM sqlite_schema WHERE name IN ('telegram_qr_scan_jobs','telegram_message_embeddings_gemma2','telegram_url_shadow_refresh_jobs')").await,0);
    }
    // Fail-closed on a noncanonical historical URL hash before target claim.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,"UPDATE telegram_message_url_evidence SET target_sha256='short' WHERE source='telegram_entity'").await;
    let badfile = out.join("bad-hash.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "archive-combined-url-v1"
        ],
        false
    )
    .contains("unsupported derived archive hash representation"));
    let db = turso::Builder::new_local(probe.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
        )
        .await,
        0
    );
    println!("actual_combined_url_native_direct_final=pass tables=17 rows=40 floors=5 url_history=2 empty_run=1 typed_pending=1 excluded_unsupported_workers=true target_untouched=true");
}

/// Actual Ask memory, gateway and notes storage plus audit dependencies.
/// No provider, MCP, chat/Telegram actions, or runtime activation.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --ask-storage"]
async fn actual_ask_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("ask_conversation_memory", 5),
        ("ask_conversation_memory_epochs", 3),
        ("ask_gateway_invocations", 4),
        ("ask_runs", 3),
        ("ask_tool_calls", 3),
        ("telegram_chat_notes", 2),
        ("telegram_user_notes", 3),
        ("telegram_user_profiles", 2),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        25
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .map(|t| t.columns.len())
            .sum::<usize>(),
        117
    );
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        4
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "ask-storage-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    let floors = [
        ("ask_runs", 5),
        ("ask_tool_calls", 5),
        ("telegram_chat_notes", 4),
        ("telegram_user_notes", 5),
    ];
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        for sql in [
            "SELECT count(*) FROM ask_conversation_memory WHERE instance_id='fixture-a' AND profile_key='profile-a' AND chat_id=-1004242 AND thread_root_message_id=0 AND participant_user_id=7001 AND command_message_id=102 AND reply_to_message_id=101",
            "SELECT count(*) FROM ask_conversation_memory_epochs WHERE instance_id='fixture-a' AND profile_key='forgotten-profile' AND epoch=4",
            "SELECT count(*) FROM ask_gateway_invocations WHERE instance_id='fixture-a' AND message_id=103 AND completed_at IS NOT NULL",
            "SELECT count(*) FROM ask_runs WHERE id=2 AND status='completed' AND delivery_certainty='unknown' AND delivery_outcome='delivery_unknown'",
            "SELECT count(*) FROM telegram_user_notes WHERE chat_id=-1004242 AND telegram_user_id=7002 AND status='retracted'",
            "SELECT count(*) FROM telegram_user_notes WHERE chat_id=-1004243 AND telegram_user_id=7001 AND status='active'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(scalar(&con,"SELECT count(*) FROM ask_conversation_memory WHERE profile_key='forgotten-profile'").await,0);
        let mut rows = con
            .query("SELECT arguments FROM ask_tool_calls WHERE id=1", ())
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_str(
            &rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(value["exact"].as_i64(), Some(9007199254740993));
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    for (sql,expected_error) in [
        ("UPDATE ask_gateway_invocations SET lease_until='infinity' WHERE instance_id='fixture-a' AND message_id=101","Ask storage ask_gateway_invocations.lease_until"),
        ("UPDATE ask_gateway_invocations SET lease_until='2026-01-01 00:10:00+00' WHERE instance_id='fixture-a' AND message_id=101; UPDATE telegram_user_notes SET source_message_ids='{}' WHERE id=1","unsupported Ask note source message IDs"),
    ] {
        exec(&mut pg,sql).await;
        let badfile=out.join("bad-domain.jsonl");if badfile.exists(){std::fs::remove_file(&badfile).unwrap();}
        export_snapshot_to_file_ordered(&url,"public",&names,badfile.to_str().unwrap()).await.unwrap();
        assert!(run(&["import-native-streamed","--snapshot",badfile.to_str().unwrap(),"--native-manifest",n,"--turso-path",probe.to_str().unwrap(),"--target-quiesced","true","--domain","ask-storage-v1"],false).contains(expected_error));
        let db=turso::Builder::new_local(probe.to_str().unwrap()).build().await.unwrap();let con=db.connect().unwrap();
        assert_eq!(scalar(&con,"SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'").await,0);
    }
    // Independent copy, all identity floors and source FK actions.
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    con.execute("INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(-1004242,106,7001,'synthetic new','running','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM ask_runs WHERE question='synthetic new'"
        )
        .await,
        6
    );
    con.execute("INSERT INTO ask_tool_calls(ask_run_id,step_number,tool_name,status,created_at) VALUES(6,1,'synthetic new','ok','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM ask_tool_calls WHERE tool_name='synthetic new'"
        )
        .await,
        6
    );
    con.execute("INSERT INTO telegram_chat_notes(chat_id,note,created_by_user_id,created_at) VALUES(-1004242,'synthetic new',7001,'2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM telegram_chat_notes WHERE note='synthetic new'"
        )
        .await,
        5
    );
    con.execute("INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id,created_at) VALUES(-1004242,7002,'synthetic new',7001,'2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM telegram_user_notes WHERE note='synthetic new'"
        )
        .await,
        6
    );
    assert_eq!(
        con.execute("DELETE FROM ask_runs WHERE id=2", ())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM ask_tool_calls WHERE ask_run_id=2"
        )
        .await,
        0
    );
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_chat_notes WHERE id IN (1,2) AND source_ask_run_id IS NULL").await,2);
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_user_notes WHERE id IN (1,2) AND source_ask_run_id IS NULL").await,2);
    assert_eq!(
        con.execute(
            "DELETE FROM telegram_user_profiles WHERE telegram_user_id=7001",
            ()
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_user_notes WHERE telegram_user_id=7001"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM ask_conversation_memory WHERE participant_user_id=7001"
        )
        .await,
        4
    );
    for invalid in [
        "UPDATE ask_conversation_memory SET source_message_ids='{}' WHERE command_message_id=101",
        "UPDATE ask_conversation_memory_epochs SET epoch=-1 WHERE profile_key='forgotten-profile'",
        "UPDATE ask_gateway_invocations SET claim_token='short' WHERE message_id=101",
        "UPDATE telegram_chat_notes SET status='future' WHERE id=1",
        "UPDATE telegram_user_notes SET source_ask_run_id=99999 WHERE id=2",
        "UPDATE ask_tool_calls SET ask_run_id=99999 WHERE id=3",
    ] {
        assert!(con.execute(invalid, ()).await.is_err(), "{invalid}");
    }
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_ask_storage_direct_final=pass tables=8 rows=25 floors=4 first_ids=6/6/5/6 scope_epoch_lease=true uncertain_delivery_preserved=true storage_only=true target_untouched=true");
}

/// Actual incremental source voice preview ambiguity quarantine. Old
/// fixture before upgrade, no ASR or outbound I/O in migration.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --voice-v2"]
async fn actual_voice_v2_legacy_upgrade_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = vec!["voice_transcription_jobs".to_owned()];
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        7
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "voice-v2-legacy-upgrade",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "1"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    assert_eq!(
        read_sequence_manifest(s).unwrap().evidence.sequences[0].last_value,
        10
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='voice_transcription_jobs'"
            )
            .await,
            10
        );
        for sql in [
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=7 AND status='delivery_unknown' AND error_kind='legacy_preview_delivery_unknown' AND processing_started_at IS NULL AND lease_expires_at IS NULL AND progress_message_id IS NULL",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=1 AND status='pending' AND attempts=0 AND progress_message_id IS NULL",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=2 AND status='processing' AND progress_message_id=1020",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=3 AND status='delivery_unknown' AND progress_message_id=1030",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=4 AND status='sent' AND progress_message_id=1040",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=5 AND status='delivering' AND progress_message_id=1050",
            "SELECT count(*) FROM voice_transcription_jobs WHERE id=6 AND status='delivering' AND progress_message_id=1060",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
    }
    // A legacy state deliberately restored in disposable source must be
    // refused before ownership; never silently repair during target import.
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE voice_transcription_jobs SET status='retry_wait' WHERE id=7",
    )
    .await;
    let badfile = out.join("bad-legacy.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "voice-v2-legacy-upgrade"
        ],
        false
    )
    .contains("unquarantined legacy ambiguous voice preview"));
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute("INSERT INTO voice_transcription_jobs(chat_id,message_id,file_id,media_kind,status,attempts,next_attempt_at,created_at,updated_at,processing_started_at,lease_expires_at) VALUES(-1004242,110,'synthetic-v2','voice','preview_sending',1,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:10:00+00:00')",()).await.unwrap();
    assert_eq!(scalar(&con,"SELECT id FROM voice_transcription_jobs WHERE message_id=110 AND status='preview_sending'").await,11);
    println!("actual_voice_v2_legacy_upgrade=pass rows=7 floor=10 copied_next=11 legacy_ambiguous_quarantined=1 old_unquarantined_refused=true target_untouched=true");
}

/// Actual archive+URL+selected QR/Gemma2 revision storage closure.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-qr-gemma2"]
async fn actual_combined_qr_gemma2_native_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("post_comment_jobs", 2),
        ("telegram_chat_member_events", 4),
        ("telegram_chat_member_snapshots", 2),
        ("telegram_chat_users", 2),
        ("telegram_message_edits", 1),
        ("telegram_message_embeddings_gemma2", 2),
        ("telegram_message_reaction_counts", 2),
        ("telegram_message_reactions", 4),
        ("telegram_message_url_evidence", 2),
        ("telegram_message_url_evidence_runs", 2),
        ("telegram_messages", 5),
        ("telegram_poll_answers", 2),
        ("telegram_poll_inbox", 2),
        ("telegram_poll_option_events", 2),
        ("telegram_profile_refresh_intents", 1),
        ("telegram_qr_scan_jobs", 3),
        ("telegram_update_inbox", 4),
        ("telegram_user_profiles", 2),
        ("telegram_username_aliases", 2),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        46
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        6
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "archive-combined-qr-gemma2-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    let expected_floors = [
        ("post_comment_jobs", 2),
        ("telegram_chat_member_events", 6),
        ("telegram_message_edits", 3),
        ("telegram_message_reactions", 8),
        ("telegram_messages", 7),
        ("telegram_qr_scan_jobs", 5),
    ];
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        expected_floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in expected_floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        for sql in [
            "SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id=203 AND has_photo=1 AND json_extract(raw_json,'$.photo[0].file_unique_id')='synthetic-photo-unique-203'",
            "SELECT count(*) FROM telegram_qr_scan_jobs WHERE message_id=203 AND file_unique_id='synthetic-photo-unique-203' AND status='pending' AND lease_generation=0",
            "SELECT count(*) FROM telegram_qr_scan_jobs WHERE message_id=202 AND status='failed' AND error_kind='message_media_superseded' AND lease_generation=8 AND lease_expires_at IS NULL",
            "SELECT count(*) FROM telegram_qr_scan_jobs WHERE message_id=201 AND status='succeeded' AND reference_count=1",
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=201 AND status='ready' AND embedding_model='synthetic-512'",
            "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=203 AND status='retry_wait' AND attempts=2 AND lease_reclaim_count=1",
            "SELECT count(*) FROM telegram_message_url_evidence_runs WHERE message_id=202 AND target_count=0",
            "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001 AND status='pending'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=202"
            )
            .await,
            0
        );
        assert_eq!(scalar(&con,"SELECT count(*) FROM sqlite_schema WHERE name IN ('telegram_message_embeddings','telegram_message_embeddings_gemma','sticker_message_embeddings','telegram_url_shadow_refresh_jobs','telegram_url_shadow_observations')").await,0);
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE telegram_qr_scan_jobs SET lease_expires_at='infinity' WHERE message_id=203",
    )
    .await;
    let badfile = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "archive-combined-qr-gemma2-v1"
        ],
        false
    )
    .contains("combined archive telegram_qr_scan_jobs.lease_expires_at"));
    let db = turso::Builder::new_local(probe.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
        )
        .await,
        0
    );
    println!("actual_combined_qr_gemma2_native_direct_final=pass tables=19 rows=46 floors=6 media_source203=true qr_superseded=true vector_invalidated=true selected_revision_only=true target_untouched=true");
}

/// Actual core legacy identity/configuration. Public non-PK observation
/// allocation is intentionally unsupported; capture source sequence evidence
/// and prove full storage import with fail-closed native floor seeding.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --core-identity"]
async fn actual_core_identity_storage_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("bot_settings", 2),
        ("telegram_chats", 2),
        ("telegram_profile_identity_observations", 3),
        ("telegram_user_profiles", 2),
        ("telegram_users", 2),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        11
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        1
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        "core-identity-storage-v1",
    ];
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "2"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    // Source sidecar includes unsupported non-PK public identity. Require
    // all-or-nothing refusal, not partial activation of earlier serials.
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.column_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        [
            ("telegram_chats", "id", 4),
            (
                "telegram_profile_identity_observations",
                "observation_id",
                5
            ),
            ("telegram_users", "id", 4)
        ]
    );
    let public_id = &seq.evidence.sequences[1];
    assert_eq!(
        (
            public_id.ownership.as_str(),
            public_id.identity.as_str(),
            public_id.is_called
        ),
        ("i", "d", true)
    );
    assert_eq!(public_id.increment, 1);
    assert!(!public_id.cycle);
    assert!(run(&["seed-wal-id-floors-streamed","--snapshot",p,"--manifest",s,"--native-manifest",n,"--target-path",t,"--target-quiesced","true"],false).contains("unsupported source-owned sequence layout or bounds for telegram_profile_identity_observations.observation_id"));
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_chats'"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_users'"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT max(observation_id) FROM telegram_profile_identity_observations"
            )
            .await,
            50
        );
        assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=1 AND telegram_user_id=7001 AND first_seen_at='2026-01-01 00:00:00+00:00' AND last_seen_at='2026-01-01 00:00:02+00:00'").await,1);
        assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=50 AND telegram_user_id=7002").await,1);
    }
    // The original storage artifact retains no runtime allocator and remains
    // exact; activate only an independently copied database, one time.
    let activated = out.join("allocator-copy.db");
    std::fs::copy(&target, &activated).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(&wal, activated.with_extension("db-wal")).unwrap();
    }
    let activation = |path: &str, ok: bool| {
        run(
            &[
                "seed-core-observation-id-floor-streamed",
                "--snapshot",
                p,
                "--manifest",
                s,
                "--native-manifest",
                n,
                "--target-path",
                path,
                "--target-quiesced",
                "true",
            ],
            ok,
        )
    };
    // No incomplete reference/empty target may obtain an allocator or serial floors.
    activation(probe.to_str().unwrap(), false);
    let a = activated.to_str().unwrap();
    // Explicit typed writer cannot bypass stage activation; raw storage
    // imports use explicit column binding independently.
    {
        let db = turso::Builder::new_local(a).build().await.unwrap();
        let mut con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        let tx = con
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let not_activated = anatase_turso_migration::id_floor::CoreObservation {
            telegram_user_id: 7001,
            snapshot_key: "synthetic-before-activation",
            username_normalized: None,
            display_name_normalized: None,
            profile_photo_file_unique_id: None,
        };
        assert!(
            anatase_turso_migration::id_floor::upsert_core_observation_in_transaction(
                &tx,
                &not_activated,
                "2026-01-02 00:00:00+00:00",
                Some(80)
            )
            .await
            .is_err()
        );
        tx.rollback().await.unwrap();
    }
    activation(a, true);
    activation(a, false); // never recreate/reset an existing named sequence
    use anatase_turso_migration::id_floor::{
        upsert_core_observation_in_transaction, CoreObservation,
    };
    use turso::transaction::TransactionBehavior;
    let db = turso::Builder::new_local(a).build().await.unwrap();
    let mut con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    assert_eq!(
        scalar(
            &con,
            "SELECT seq FROM sqlite_sequence WHERE name='telegram_chats'"
        )
        .await,
        4
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT seq FROM sqlite_sequence WHERE name='telegram_users'"
        )
        .await,
        4
    );
    fn observation<'a>(user: i64, key: &'a str) -> CoreObservation<'a> {
        CoreObservation {
            telegram_user_id: user,
            snapshot_key: key,
            username_normalized: Some("fresh-name"),
            display_name_normalized: None,
            profile_photo_file_unique_id: None,
        }
    }
    const NOW: &str = "2026-01-02 00:00:00+00:00";
    let first = {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let id = upsert_core_observation_in_transaction(
            &tx,
            &observation(7001, "synthetic-new-default"),
            NOW,
            None,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        id
    };
    assert_eq!(first, 51); // > source allocation5 and explicit retained50
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            upsert_core_observation_in_transaction(
                &tx,
                &observation(7001, "opaque-fixture-a"),
                NOW,
                None
            )
            .await
            .unwrap(),
            1
        );
        tx.commit().await.unwrap();
    }
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=1 AND first_seen_at='2026-01-01 00:00:00+00:00' AND last_seen_at='2026-01-02 00:00:00+00:00' AND username_normalized IS NOT 'fresh-name'").await,1);
    // Explicit BY DEFAULT is independent of generated sequence: preserve a
    // valid caller-supplied ID, reject a duplicate ID owned by a different key.
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            upsert_core_observation_in_transaction(
                &tx,
                &observation(7002, "synthetic-explicit-runtime"),
                NOW,
                Some(80)
            )
            .await
            .unwrap(),
            80
        );
        tx.commit().await.unwrap();
    }
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert!(upsert_core_observation_in_transaction(
            &tx,
            &observation(7002, "synthetic-duplicate"),
            NOW,
            Some(50)
        )
        .await
        .is_err());
        tx.rollback().await.unwrap();
    }
    let private_attempt = {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let id = upsert_core_observation_in_transaction(
            &tx,
            &observation(7002, "synthetic-aborted"),
            NOW,
            None,
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        id
    };
    assert_eq!(private_attempt, 53); // one committed existing-key default consumed52; explicit80 did not consume
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE snapshot_key='synthetic-aborted'").await,0);
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert!(upsert_core_observation_in_transaction(
            &tx,
            &observation(99999, "synthetic-missing-profile"),
            NOW,
            None
        )
        .await
        .is_err());
        tx.rollback().await.unwrap();
    }
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let id = upsert_core_observation_in_transaction(
            &tx,
            &observation(7002, "synthetic-committed-next"),
            NOW,
            None,
        )
        .await
        .unwrap();
        assert_eq!(id, private_attempt); // aborted private native allocation can be reused
        tx.commit().await.unwrap();
    }
    con.execute(
        "DELETE FROM telegram_profile_identity_observations WHERE observation_id=?1",
        (private_attempt,),
    )
    .await
    .unwrap();
    drop(con);
    drop(db);
    let db = turso::Builder::new_local(a).build().await.unwrap();
    let mut con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    {
        let tx = con
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            upsert_core_observation_in_transaction(
                &tx,
                &observation(7002, "synthetic-after-reopen"),
                NOW,
                None
            )
            .await
            .unwrap(),
            54
        );
        tx.commit().await.unwrap();
    }
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=80 AND snapshot_key='synthetic-explicit-runtime'").await,1);
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=53"
        )
        .await,
        0
    );
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    drop(con);
    drop(db);
    // The original artifact still reconciles exactly; separate activated
    // artifact cannot be reimported using its pre-activation manifest.
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    activation(a, false);
    // Independent actual PostgreSQL behavior after the frozen snapshot and
    // sequence audit: exercise the same BY DEFAULT insert/upsert pattern.
    // Do not reset source sequence to the imported MAX: PG explicit values
    // legitimately do not advance it. The native start51 is a deliberate
    // cutover floor, compared here by relative allocation behavior.
    async fn pg_observation_high_water(pg: &mut PgConnection) -> i64 {
        sqlx::query_scalar("SELECT pg_sequence_last_value(pg_get_serial_sequence('public.telegram_profile_identity_observations','observation_id')::regclass)").fetch_one(pg).await.unwrap()
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    assert_eq!(pg_observation_high_water(&mut pg).await, 5);
    let first_pg: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7001,'synthetic-pg-default') RETURNING observation_id").fetch_one(&mut pg).await.unwrap();
    assert_eq!(first_pg, 6);
    let old_pg: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7001,'opaque-fixture-a') ON CONFLICT(telegram_user_id,snapshot_key) DO UPDATE SET last_seen_at=now() RETURNING observation_id").fetch_one(&mut pg).await.unwrap();
    assert_eq!(old_pg, 1);
    assert_eq!(pg_observation_high_water(&mut pg).await, 7);
    let explicit_pg: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,observation_id) VALUES(7002,'synthetic-pg-explicit',80) RETURNING observation_id").fetch_one(&mut pg).await.unwrap();
    assert_eq!(explicit_pg, 80);
    assert_eq!(pg_observation_high_water(&mut pg).await, 7);
    let private_pg = {
        let mut tx = pg.begin().await.unwrap();
        let attempt: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7002,'synthetic-pg-aborted') RETURNING observation_id").fetch_one(&mut *tx).await.unwrap();
        tx.rollback().await.unwrap();
        attempt
    };
    assert_eq!(private_pg, 8);
    assert_eq!(pg_observation_high_water(&mut pg).await, 8);
    let absent: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM telegram_profile_identity_observations WHERE snapshot_key='synthetic-pg-aborted')").fetch_one(&mut pg).await.unwrap();
    assert!(absent);
    let committed_pg: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7002,'synthetic-pg-committed-next') RETURNING observation_id").fetch_one(&mut pg).await.unwrap();
    assert_eq!(committed_pg, 9); // PG nextval is nontransactional
    exec(&mut pg,"DELETE FROM telegram_profile_identity_observations WHERE snapshot_key='synthetic-pg-committed-next'").await;
    drop(pg);
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let after_reopen_pg: i64 = sqlx::query_scalar("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7002,'synthetic-pg-after-reopen') RETURNING observation_id").fetch_one(&mut pg).await.unwrap();
    assert_eq!(after_reopen_pg, 10);
    println!("core_observation_allocator_differential pg_first={first_pg} pg_private_rolled_back={private_pg} pg_next_committed={committed_pg} pg_after_delete_reopen={after_reopen_pg} native_first={first} native_private_rolled_back={private_attempt} native_next_committed={private_attempt} native_after_delete_reopen=54 explicit_id=80 explicit_advance=false committed_generated_reuse=false");
    // The source is intentionally synthetic and altered after the original
    // fence; these oracle operations are not part of the frozen artifact.
    exec(&mut pg,"UPDATE telegram_profile_identity_observations SET last_seen_at='infinity' WHERE observation_id=1").await;

    let badfile = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            "core-identity-storage-v1"
        ],
        false
    )
    .contains("core identity telegram_profile_identity_observations.last_seen_at"));
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    // Independent copy, exact unique public ID and composite PK. No
    // allocation: public non-PK identity explicitly lacks native default.
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    for invalid in [
        "INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,observation_id,first_seen_at,last_seen_at) VALUES(7001,'duplicate-public-id',50,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
        "INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,observation_id,first_seen_at,last_seen_at) VALUES(7001,'opaque-fixture-a',51,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
        "INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,first_seen_at,last_seen_at) VALUES(7001,'no-allocator','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
        "INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,observation_id,first_seen_at,last_seen_at) VALUES(99999,'missing-profile',51,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",
    ] {assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
    assert_eq!(
        con.execute(
            "DELETE FROM telegram_user_profiles WHERE telegram_user_id=7001",
            ()
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(scalar(&con,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=7001").await,0);
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=50"
        )
        .await,
        1
    );
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_core_identity_storage_direct_final=pass tables=5 rows=11 source_sequence_evidence=3 observation_highwater=5 retained_max=50 native_floor_refused_all=true named_sequence_copy=true first_generated=51 rollback_private_reuse=true explicit_by_default=true target_untouched=true");
}

/// Actual report/review/reputation storage closure; source threshold
/// transition trigger exercised on synthetic source, never on a worker.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --moderation-reports"]
async fn actual_moderation_reports_storage_direct_final_rehearsal() {
    report_delivery_storage_rehearsal(false).await;
}

#[tokio::test]
#[ignore = "requires actual local migrated PostgreSQL 16 source fixture"]
async fn actual_report_delivery_v2_direct_final_rehearsal() {
    report_delivery_storage_rehearsal(true).await;
}

async fn report_delivery_storage_rehearsal(v2: bool) {
    let domain = if v2 {
        "report-delivery-v2"
    } else {
        "moderation-reports-storage-v1"
    };
    let report_floor = if v2 { 8 } else { 5 };
    let inserted_message = if v2 { 109 } else { 106 };
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    use std::{path::Path, process::Command};
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let counts = [
        ("admin_events", 2),
        ("first_message_spam_analysis_jobs", 2),
        ("shared_spam_reputation", 3),
        ("spam_review_requests", 4),
        ("telegram_report_deliveries", if v2 { 13 } else { 5 }),
        ("telegram_reports", if v2 { 6 } else { 3 }),
    ];
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        if v2 { 30 } else { 19 }
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[n].len(), c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        1
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    let capture = [
        "capture-native-schema-streamed",
        "--snapshot",
        p,
        "--reference-path",
        reference.to_str().unwrap(),
        "--out",
        n,
    ];
    if v2 {
        assert!(run(&capture, false).contains("report delivery v2 schema requires explicit"));
        run(&[capture.as_slice(), &["--domain", domain]].concat(), true);
    } else {
        run(&capture, true);
    }
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        domain,
    ];
    if v2 {
        let mut wrong = args;
        wrong[12] = "moderation-reports-storage-v1";
        assert!(run(&wrong, false).contains("native import policy and explicit domain must match"));
    }
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "2"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    let floors = [
        ("admin_events", 4),
        ("first_message_spam_analysis_jobs", 4),
        ("spam_review_requests", 6),
        ("telegram_reports", report_floor),
    ];
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in floors {
            assert_eq!(
                scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                floor
            );
        }
        for sql in [
            "SELECT count(*) FROM spam_review_requests WHERE telegram_user_id=7001 AND risk_score=20 AND notification_status='processing' AND notification_delivery_risk_score=80 AND notification_delivery_review_threshold=75",
            "SELECT count(*) FROM spam_review_requests WHERE telegram_user_id=7002 AND risk_score=30 AND notification_status='pending' AND review_threshold=50",
            "SELECT count(*) FROM spam_review_requests WHERE telegram_user_id=7003 AND status='confirmed_not_spam' AND notification_status='sent' AND notification_message_id=9001",
            "SELECT count(*) FROM telegram_reports WHERE id=2 AND status='partial' AND resolution='accepted'",
            "SELECT count(*) FROM telegram_report_deliveries WHERE report_id=2 AND admin_user_id=9001 AND status='sent' AND telegram_message_id=9201",
            "SELECT count(*) FROM first_message_spam_analysis_jobs WHERE telegram_user_id=7002 AND status='failed'",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM shared_spam_reputation WHERE telegram_user_id=7001"
            )
            .await,
            2
        );
        if v2 {
            for (sql,expected) in [
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='delivery_unknown' AND lease_expires_at IS NULL AND error_kind='legacy_report_delivery_unknown'",3),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE report_id=1 AND admin_user_id=9003 AND status='delivery_unknown' AND attempt_count=4 AND telegram_message_id=9303",1),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='unreachable' AND attempt_count=5 AND error_kind='telegram_retry_exhausted'",2),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='accepted_unaddressable' AND error_kind='legacy_report_address_missing'",2),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE report_id=8 AND status='sending' AND lease_expires_at IS NOT NULL",1),
                ("SELECT count(*) FROM telegram_reports WHERE (id IN (1,3,8) AND status='pending') OR (id=2 AND status='partial') OR (id=6 AND status='failed') OR (id=7 AND status='sent')",6),
            ] {assert_eq!(scalar(&con,sql).await,expected,"{sql}");}
        }
        // Native target deliberately omits source transition trigger; no
        // worker claim may rely solely upon storage artifact admission.
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE type='trigger'"
            )
            .await,
            0
        );
    }
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,"UPDATE telegram_report_deliveries SET lease_expires_at='infinity' WHERE report_id=1 AND admin_user_id=9001").await;
    let badfile = out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&url, "public", &names, badfile.to_str().unwrap())
        .await
        .unwrap();
    assert!(run(
        &[
            "import-native-streamed",
            "--snapshot",
            badfile.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--domain",
            domain
        ],
        false
    )
    .contains("moderation reports telegram_report_deliveries.lease_expires_at"));
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    let copy = out.join("mutation-copy.db");
    std::fs::copy(&target, &copy).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
    }
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let con = db.connect().unwrap();
    con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
    assert_eq!(scalar(&con, "PRAGMA foreign_keys").await, 1);
    con.execute("INSERT INTO admin_events(event_type,created_at) VALUES('fixture new','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    con.execute("INSERT INTO first_message_spam_analysis_jobs(chat_id,telegram_user_id,next_attempt_at,created_at,updated_at) VALUES(-1004242,7997,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    con.execute("INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,notified_at,notification_next_attempt_at) VALUES(-1004242,7997,60,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    con.execute(&format!("INSERT INTO telegram_reports(chat_id,message_id,reporter_user_id,reported_user_id,target_created_at,created_at,updated_at) VALUES(-1004242,{inserted_message},7001,7002,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')"),()).await.unwrap();
    let report_id_sql =
        format!("SELECT id FROM telegram_reports WHERE message_id={inserted_message}");
    for (sql, id) in [
        (
            "SELECT id FROM admin_events WHERE event_type='fixture new'",
            5,
        ),
        (
            "SELECT id FROM first_message_spam_analysis_jobs WHERE telegram_user_id=7997",
            5,
        ),
        (
            "SELECT id FROM spam_review_requests WHERE telegram_user_id=7997",
            7,
        ),
        (report_id_sql.as_str(), report_floor + 1),
    ] {
        assert_eq!(scalar(&con, sql).await, id);
    }
    assert_eq!(
        con.execute("DELETE FROM telegram_reports WHERE id=2", ())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_report_deliveries WHERE report_id=2"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM telegram_report_deliveries WHERE report_id=1"
        )
        .await,
        if v2 { 4 } else { 2 }
    );
    for invalid in [
        "UPDATE spam_review_requests SET notification_lease_reclaim_count=-1 WHERE id=1",
        "UPDATE spam_review_requests SET notification_status='future' WHERE id=1",
        "UPDATE telegram_reports SET resolution='future' WHERE id=1",
        "UPDATE telegram_report_deliveries SET report_id=99999 WHERE report_id=1 AND admin_user_id=9001",
        "UPDATE telegram_report_deliveries SET status='future' WHERE report_id=1 AND admin_user_id=9001",
    ] {assert!(con.execute(invalid,()).await.is_err(),"{invalid}");}
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    if v2 {
        println!("actual_report_delivery_v2_direct_final=pass tables=6 rows=30 floors=4 first_ids=5/5/7/9 legacy_quarantine_verified=true target_storage_only=true target_untouched=true");
    } else {
        println!("actual_moderation_reports_storage_direct_final=pass tables=6 rows=19 floors=4 first_ids=5/5/7/6 source_threshold_transition_verified=true retained_low_risk_claim=true target_storage_only=true target_untouched=true");
    }
}

/// Common actual direct-final storage gate for the final small relation
/// groups: exact source snapshot, interruption/resume, identity floors,
/// physical-file audit. No application activation.
struct RemainingActualStorage {
    url: String,
    out: std::path::PathBuf,
    target: std::path::PathBuf,
    native: std::path::PathBuf,
    probe: std::path::PathBuf,
    names: Vec<String>,
}
impl RemainingActualStorage {
    fn run(&self, args: &[&str], ok: bool) -> String {
        let r = std::process::Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &self.url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    }
    async fn create(path: &std::path::Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(con: &turso::Connection, sql: &str) -> i64 {
        let mut r = con.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    async fn open_copy(&self) -> (turso::Database, turso::Connection) {
        let copy = self.out.join("mutation-copy.db");
        std::fs::copy(&self.target, &copy).unwrap();
        let wal = self.target.with_extension("db-wal");
        if wal.exists() {
            std::fs::copy(wal, copy.with_extension("db-wal")).unwrap();
        }
        let db = turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(Self::scalar(&con, "PRAGMA foreign_keys").await, 1);
        (db, con)
    }
}
async fn remaining_actual_storage(
    counts: &[(&str, usize)],
    floors: &[(&str, i64)],
    domain: &str,
    fk_count: usize,
) -> RemainingActualStorage {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, read_snapshot_file, sequences::read_sequence_manifest,
    };
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let names = counts
        .iter()
        .map(|(n, _)| n.to_string())
        .collect::<Vec<_>>();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        counts.iter().map(|(_, n)| *n).sum::<usize>()
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in counts {
        assert_eq!(snap.rows_by_table[*n].len(), *c);
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .flat_map(|t| t.foreign_keys.iter())
            .count(),
        fk_count
    );
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        RemainingActualStorage::create(path, &ddl).await;
    }
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let r = RemainingActualStorage {
        url,
        out,
        target,
        native,
        probe,
        names,
    };
    let n = r.native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = r.target.to_str().unwrap();
    r.run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--out",
            n,
        ],
        true,
    );
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        domain,
    ];
    assert!(r
        .run(
            &[args.as_slice(), &["--fail-after-batches", "2"]].concat(),
            false
        )
        .contains("injected interruption"));
    r.run(&args, true);
    r.run(&args, true);
    r.run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    r.run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    r.run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    r.run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.as_str(), s.last_value))
            .collect::<Vec<_>>(),
        floors
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let con = db.connect().unwrap();
        con.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(
            RemainingActualStorage::scalar(&con, "PRAGMA foreign_keys").await,
            1
        );
        assert!(con
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        for (table, floor) in floors {
            assert_eq!(
                RemainingActualStorage::scalar(
                    &con,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{table}'")
                )
                .await,
                *floor
            );
        }
    }
    r
}
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --avatar-storage"]
async fn actual_avatar_storage_direct_final_rehearsal() {
    use anatase_turso_migration::export_snapshot_to_file_ordered;
    let r = remaining_actual_storage(
        &[
            ("avatar_analysis_jobs", 3),
            ("avatar_image_analyses", 2),
            ("avatar_profile_assessments", 2),
            ("spammer_avatar_embeddings", 3),
            ("telegram_chat_users", 2),
            ("telegram_user_profiles", 2),
        ],
        &[("avatar_analysis_jobs", 5)],
        "avatar-storage-v1",
        3,
    )
    .await;
    let scalar = RemainingActualStorage::scalar;
    {
        let db = turso::Builder::new_local(r.target.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        for sql in [
            "SELECT count(*) FROM avatar_analysis_jobs WHERE status='processing' AND attempts=2 AND lease_expires_at IS NOT NULL",
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE avatar_file_unique_id='synthetic-ready' AND status='ready' AND avatar_file_id IS NULL AND dataset_avatar_file_id='synthetic-dataset-file'",
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE avatar_file_unique_id='synthetic-running' AND status='processing' AND lease_reclaim_count=2",
        ] {assert_eq!(scalar(&con,sql).await,1,"{sql}");}
        assert_eq!(scalar(&con,"SELECT count(*) FROM avatar_image_analyses WHERE profile_photo_file_unique_id='synthetic-avatar-unique'").await,2);
        let mut rows = con
            .query(
                "SELECT embedding FROM spammer_avatar_embeddings WHERE status='ready'",
                (),
            )
            .await
            .unwrap();
        let v: Vec<f32> = serde_json::from_str(
            &rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(v.len(), 512);
        assert!(v.iter().all(|v| *v == 0.125));
    }
    let mut pg = PgConnection::connect(&r.url).await.unwrap();
    exec(
        &mut pg,
        "UPDATE avatar_analysis_jobs SET lease_expires_at='infinity' WHERE id=1",
    )
    .await;
    let bad = r.out.join("bad-time.jsonl");
    export_snapshot_to_file_ordered(&r.url, "public", &r.names, bad.to_str().unwrap())
        .await
        .unwrap();
    assert!(r
        .run(
            &[
                "import-native-streamed",
                "--snapshot",
                bad.to_str().unwrap(),
                "--native-manifest",
                r.native.to_str().unwrap(),
                "--turso-path",
                r.probe.to_str().unwrap(),
                "--target-quiesced",
                "true",
                "--domain",
                "avatar-storage-v1"
            ],
            false
        )
        .contains("remaining storage avatar_analysis_jobs.lease_expires_at"));
    {
        let db = turso::Builder::new_local(r.probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    let (_db, con) = r.open_copy().await;
    con.execute("INSERT INTO avatar_analysis_jobs(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version,next_attempt_at,created_at,updated_at) VALUES(7002,'new','new','new','new','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM avatar_analysis_jobs WHERE features_snapshot_hash='new'"
        )
        .await,
        6
    );
    for invalid in [
        "UPDATE spammer_avatar_embeddings SET avatar_file_id='invalid' WHERE status='ready'",
        "UPDATE spammer_avatar_embeddings SET avatar_file_id=NULL WHERE status='processing'",
        "UPDATE spammer_avatar_embeddings SET embedding=NULL WHERE status='ready'",
        "UPDATE avatar_analysis_jobs SET attempts=-1 WHERE id=1",
        "UPDATE spammer_avatar_embeddings SET lease_reclaim_count=-1 WHERE status='processing'",
    ] {
        assert!(con.execute(invalid, ()).await.is_err(), "{invalid}");
    }
    assert_eq!(
        con.execute(
            "DELETE FROM telegram_user_profiles WHERE telegram_user_id=7001",
            ()
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM avatar_analysis_jobs WHERE telegram_user_id=7001"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM avatar_profile_assessments WHERE telegram_user_id=7001"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(&con, "SELECT count(*) FROM avatar_image_analyses").await,
        2
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE telegram_user_id=7001"
        )
        .await,
        2
    );
    assert_eq!(
        con.execute(
            "DELETE FROM telegram_chat_users WHERE chat_id=-1004242 AND telegram_user_id=7001",
            ()
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE telegram_user_id=7001"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE telegram_user_id=7002"
        )
        .await,
        1
    );
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_avatar_storage_direct_final=pass tables=6 rows=14 floor=5 first_new_id=6 vector_text_only=true target_storage_only=true target_untouched=true");
}
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --research-storage"]
async fn actual_research_storage_direct_final_rehearsal() {
    use anatase_turso_migration::export_snapshot_to_file_ordered;
    let r = remaining_actual_storage(
        &[
            ("chat_research_runs", 4),
            ("llm_generations", 6),
            ("post_comment_job_operator_audit", 6),
            ("post_comment_jobs", 13),
            ("post_history_entries", 7),
            ("search_runs", 3),
        ],
        &[
            ("chat_research_runs", 6),
            ("llm_generations", 9),
            ("post_comment_job_operator_audit", 8),
            ("post_comment_jobs", 16),
            ("post_history_entries", 10),
            ("search_runs", 5),
        ],
        "research-storage-v1",
        5,
    )
    .await;
    let scalar = RemainingActualStorage::scalar;
    {
        let db = turso::Builder::new_local(r.target.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let con = db.connect().unwrap();
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id IS NULL"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM search_runs WHERE post_comment_job_id=1"
            )
            .await,
            2
        );
        assert_eq!(
            scalar(
                &con,
                "SELECT count(*) FROM post_comment_jobs WHERE status='delivery_unknown'"
            )
            .await,
            2
        );
        let mut rows = con
            .query(
                "SELECT used_chat_message_ids FROM chat_research_runs WHERE post_comment_job_id=1",
                (),
            )
            .await
            .unwrap();
        let ids: Vec<i32> = serde_json::from_str(
            &rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ids, [101, i32::MIN, i32::MAX]);
    }
    // Same-RR source guard catches all three actual array columns BEFORE
    // JSON conversion could discard lower bounds or admit invalid Vec.
    let mut pg = PgConnection::connect(&r.url).await.unwrap();
    for (i,(mutate,restore,expected)) in [
        ("UPDATE chat_research_runs SET used_chat_message_ids='[0:1]={1,2}'::integer[] WHERE id=1","UPDATE chat_research_runs SET used_chat_message_ids=ARRAY[101,-2147483648,2147483647] WHERE id=1","chat_research_runs.used_chat_message_ids"),
        ("UPDATE llm_generations SET used_chat_message_ids=ARRAY[1,NULL]::integer[] WHERE id=1","UPDATE llm_generations SET used_chat_message_ids=ARRAY[101,-2147483648,2147483647] WHERE id=1","llm_generations.used_chat_message_ids"),
        ("UPDATE post_history_entries SET entities=ARRAY[['a','b'],['c','d']]::text[] WHERE id=1","UPDATE post_history_entries SET entities=ARRAY[]::text[] WHERE id=1","post_history_entries.entities"),
    ].into_iter().enumerate() {
        exec(&mut pg,mutate).await;
        let bad=r.out.join(format!("bad-array-{i}.jsonl"));
        let error=export_snapshot_to_file_ordered(&r.url,"public",&r.names,bad.to_str().unwrap()).await.unwrap_err();
        assert!(format!("{error:#}").contains(expected),"{error:#}");
        assert!(!bad.exists(),"failed array export published a snapshot");
        exec(&mut pg,restore).await;
    }
    let (_db, con) = r.open_copy().await;
    con.execute("INSERT INTO search_runs(post_comment_job_id,status,created_at) VALUES(1,'fixture-new','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    con.execute("INSERT INTO chat_research_runs(evidence_rejection_reason,created_at,updated_at) VALUES('fixture-new','2026-01-01 00:00:00+00:00','2026-01-01 00:00:00+00:00')",()).await.unwrap();
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM search_runs WHERE status='fixture-new'"
        )
        .await,
        6
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT id FROM chat_research_runs WHERE evidence_rejection_reason='fixture-new'"
        )
        .await,
        7
    );
    // Source audit RESTRICT must prevent any research-child deletion.
    assert!(con
        .execute("DELETE FROM post_comment_jobs WHERE id=8", ())
        .await
        .is_err());
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM search_runs WHERE post_comment_job_id=8"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id=8"
        )
        .await,
        1
    );
    // Un-audited parent cascades all real search/history children.
    assert_eq!(
        con.execute("DELETE FROM post_comment_jobs WHERE id=1", ())
            .await
            .unwrap(),
        1
    );
    for table in [
        "search_runs",
        "chat_research_runs",
        "llm_generations",
        "post_history_entries",
    ] {
        assert_eq!(
            scalar(
                &con,
                &format!("SELECT count(*) FROM {table} WHERE post_comment_job_id=1")
            )
            .await,
            0
        );
    }
    assert_eq!(
        scalar(
            &con,
            "SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id IS NULL"
        )
        .await,
        3
    );
    assert!(con
        .query("PRAGMA foreign_key_check", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    println!("actual_research_storage_direct_final=pass tables=6 rows=39 floors=6 new_search6_research7 source_array_refusals=3 fk_atomic=true target_storage_only=true target_untouched=true");
}

/// One coherent actual source snapshot of all 64 canonical app-data tables.
/// Source journals and public view/trigger/ACL evidence are separate. No
/// provider, handler, Telegram side effect or writable runtime activation.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --unified-data"]
async fn actual_unified_data_direct_final_rehearsal() {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered,
        id_floor::{upsert_core_observation_in_transaction, CoreObservation},
        model::compute_rows_sha256,
        read_snapshot_file,
        sequences::read_sequence_manifest,
        topological_order, write_snapshot_file, LogicalValue,
    };
    use std::{path::Path, process::Command};
    #[derive(serde::Deserialize)]
    struct Floor {
        table: String,
        column: String,
        last_value: i64,
    }
    #[derive(serde::Deserialize)]
    struct Expectations {
        table_counts: BTreeMap<String, usize>,
        total_rows: usize,
        source_sequence_floors: Vec<Floor>,
    }
    let expected: Expectations =
        serde_json::from_str(include_str!("../real-schema/unified-fixture-expected.json")).unwrap();
    assert_eq!(
        (
            expected.table_counts.len(),
            expected.total_rows,
            expected.source_sequence_floors.len()
        ),
        (64, 237, 33)
    );
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    let tables = expected.table_counts.keys().cloned().collect::<Vec<_>>();
    install_capture(&url, "public", &tables).await.unwrap();
    let snapshot = out.join("final.jsonl");
    let p = snapshot.to_str().unwrap();
    let (_, count) = export_snapshot_to_file_ordered(&url, "public", &tables, p)
        .await
        .unwrap();
    assert_eq!(count, expected.total_rows);
    let snap = read_snapshot_file(p).unwrap();
    let actual_counts = snap
        .rows_by_table
        .iter()
        .map(|(n, rows)| (n.clone(), rows.len()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual_counts, expected.table_counts);
    assert_eq!(
        snap.header
            .tables
            .iter()
            .map(|t| t.foreign_keys.len())
            .sum::<usize>(),
        31
    );
    assert_eq!(
        snap.header
            .tables
            .iter()
            .filter(|t| t.foreign_keys.iter().any(|f| f.ref_table == t.name))
            .map(|t| t.name.as_str())
            .collect::<Vec<_>>(),
        ["manual_moderation_actions"]
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(c: &turso::Connection, sql: &str) -> i64 {
        let mut r = c.query(sql, ()).await.unwrap();
        r.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    async fn enable_fk(c: &turso::Connection) {
        c.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(c, "PRAGMA foreign_keys").await, 1);
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let orphan = out.join("orphan-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &orphan, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            reference.to_str().unwrap(),
            "--domain",
            "unified-data-v1",
            "--out",
            n,
        ],
        true,
    );
    // Explicit policy mismatch must refuse before any target ownership.
    let failure = run(
        &[
            "import-native-streamed",
            "--snapshot",
            p,
            "--native-manifest",
            n,
            "--turso-path",
            probe.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--batch-size",
            "3",
        ],
        false,
    );
    assert!(failure.contains("policy and explicit domain"), "{failure}");
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
    }
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "3",
        "--domain",
        "unified-data-v1",
    ];
    let topological = topological_order(&snap.header.tables).unwrap();
    let before = topological
        .iter()
        .take_while(|name| name.as_str() != "manual_moderation_actions")
        .map(|name| expected.table_counts[name].div_ceil(3))
        .sum::<usize>();
    assert!(before > 0);
    assert!(run(
        &[
            args.as_slice(),
            &["--fail-after-batches", before.to_string().as_str()]
        ]
        .concat(),
        false
    )
    .contains("injected interruption"));
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let c = db.connect().unwrap();
        assert_eq!(
            scalar(&c, "SELECT count(*) FROM manual_moderation_actions").await,
            0
        );
        assert_eq!(scalar(&c,"SELECT count(*) FROM _turso_migration_batches WHERE table_name='manual_moderation_actions'").await,0);
    }
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "1"]].concat(),
        false
    )
    .contains("injected interruption"));
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let c = db.connect().unwrap();
        enable_fk(&c).await;
        assert_eq!(
            scalar(&c, "SELECT count(*) FROM manual_moderation_actions").await,
            7
        );
        assert_eq!(scalar(&c,"SELECT count(*) FROM _turso_migration_batches WHERE table_name='manual_moderation_actions'").await,1);
        assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_actions WHERE (id=1 AND supersedes_action_id=2) OR (id=2 AND supersedes_action_id=1) OR (id=6 AND supersedes_action_id=6)").await,3);
        assert!(c
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
    }
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|seq| (&seq.table_name, &seq.column_name, seq.last_value))
            .collect::<Vec<_>>(),
        expected
            .source_sequence_floors
            .iter()
            .map(|f| (&f.table, &f.column, f.last_value))
            .collect::<Vec<_>>()
    );
    let refuse = run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        false,
    );
    assert!(
        refuse.contains("unsupported source-owned sequence layout"),
        "{refuse}"
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    // Missing self pointer with valid payload hash must roll back entire
    // manual action batch/ledger even when earlier unrelated tables exist.
    let mut broken = snap.clone();
    broken
        .rows_by_table
        .get_mut("manual_moderation_actions")
        .unwrap()[1]
        .values
        .insert("supersedes_action_id".into(), LogicalValue::Int(99999));
    broken.header.rows_sha256 = compute_rows_sha256(&broken.header.tables, &broken.rows_by_table);
    let bad = out.join("broken-pointer.jsonl");
    write_snapshot_file(&broken, bad.to_str().unwrap()).unwrap();
    let denied = run(
        &[
            "import-native-streamed",
            "--snapshot",
            bad.to_str().unwrap(),
            "--native-manifest",
            n,
            "--turso-path",
            orphan.to_str().unwrap(),
            "--target-quiesced",
            "true",
            "--batch-size",
            "3",
            "--domain",
            "unified-data-v1",
        ],
        false,
    );
    assert!(denied.contains("self-FK fill failed"), "{denied}");
    {
        let db = turso::Builder::new_local(orphan.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        enable_fk(&c).await;
        assert_eq!(
            scalar(&c, "SELECT count(*) FROM manual_moderation_actions").await,
            0
        );
        assert_eq!(scalar(&c,"SELECT count(*) FROM _turso_migration_batches WHERE table_name='manual_moderation_actions'").await,0);
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM _turso_migration_meta WHERE key='snapshot_import_complete'"
            )
            .await,
            0
        );
    }
    // Independently copied full fixture: install all 33 source allocator
    // mappings atomically; preserve unactivated exact native source artifact.
    let activated = out.join("allocator-copy.db");
    std::fs::copy(&target, &activated).unwrap();
    let wal = target.with_extension("db-wal");
    if wal.exists() {
        std::fs::copy(wal, activated.with_extension("db-wal")).unwrap();
    }
    let a = activated.to_str().unwrap();
    let activation = [
        "seed-unified-data-id-floors-streamed",
        "--snapshot",
        p,
        "--manifest",
        s,
        "--native-manifest",
        n,
        "--target-path",
        a,
        "--target-quiesced",
        "true",
    ];
    run(&activation, true);
    run(&activation, false);
    {
        let db = turso::Builder::new_local(a).build().await.unwrap();
        let mut c = db.connect().unwrap();
        enable_fk(&c).await;
        for floor in &expected.source_sequence_floors {
            if floor.column == "observation_id" {
                continue;
            }
            assert_eq!(
                scalar(
                    &c,
                    &format!(
                        "SELECT seq FROM sqlite_sequence WHERE name='{}'",
                        floor.table
                    )
                )
                .await,
                floor.last_value,
                "{}",
                floor.table
            );
        }
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let observation = CoreObservation {
            telegram_user_id: 7001,
            snapshot_key: "synthetic-unified-next",
            username_normalized: None,
            display_name_normalized: None,
            profile_photo_file_unique_id: None,
        };
        assert_eq!(
            upsert_core_observation_in_transaction(
                &tx,
                &observation,
                "2026-01-03 00:00:00+00:00",
                None
            )
            .await
            .unwrap(),
            51
        );
        tx.commit().await.unwrap();
        assert_eq!(scalar(&c,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=51").await,1);
        assert!(c
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
    }
    // Preserve representative cross-group references, legacy uncertainty,
    // public source labels and typed arrays/vectors in the original target.
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let c = db.connect().unwrap();
        enable_fk(&c).await;
        for sql in ["SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id=501 AND user_id=7001","SELECT count(*) FROM spam_label_events WHERE id=8 AND telegram_user_id=7001","SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=-1004243 AND telegram_user_id=7001","SELECT count(*) FROM spam_review_requests WHERE telegram_user_id=7002 AND notification_status='sent' AND notified_risk_score=85","SELECT count(*) FROM voice_transcription_jobs WHERE id=7 AND status='delivery_unknown' AND error_kind='legacy_preview_delivery_unknown'","SELECT count(*) FROM post_comment_jobs WHERE id=1 AND discussion_chat_id=-1004242 AND bot_comment_message_id=102","SELECT count(*) FROM post_comment_jobs WHERE id=10 AND discussion_chat_id=-1004244 AND status='sent'","SELECT count(*) FROM chat_research_runs WHERE post_comment_job_id=3 AND json_array_length(used_chat_message_ids)=3","SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id=50 AND telegram_user_id=7002","SELECT count(*) FROM telegram_qr_scan_jobs WHERE message_id=202 AND status='failed' AND lease_generation=8"] {assert_eq!(scalar(&c,sql).await,1,"{sql}");}
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM sqlite_schema WHERE type='trigger' OR type='view'"
            )
            .await,
            0,
            "native public trigger/view implementation is deliberately absent"
        );
        assert!(c
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
    }
    // Source is synthetic and native capture was complete. A subsequent
    // committed source transaction makes the old snapshot stale; unified
    // actual native live replay is expressly refused (array domain + self FK).
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(&mut pg,"BEGIN; UPDATE telegram_messages SET text='synthetic post-freeze change',edited_at='2026-01-04 00:00:00+00' WHERE chat_id=-1004242 AND message_id=501; COMMIT").await;
    for cmd in ["replay-native", "replay-native-cascade-rehearsal"] {
        let denied = run(
            &[
                cmd,
                "--snapshot",
                p,
                "--native-manifest",
                n,
                "--turso-path",
                t,
                "--target-quiesced",
                "true",
            ],
            false,
        );
        assert!(denied.contains("direct-final only"), "{denied}");
    }
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    println!("actual_unified_data_direct_final=pass tables=64 rows=237 fk_edges=31 source_allocators=33 named_observation_copy=51 manual_actions_interruption_and_rollback=true replay_refused=true source_provenance_separate=true native_runtime_supported=false target_untouched=true");
}

/// One real coherent source snapshot for the staged native Ask dispatcher.
/// Independent source scoped fixture, not a combination of existing DB files.
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --combined-ask-dispatch"]
async fn actual_combined_ask_dispatch_direct_final_rehearsal() {
    actual_ask_dispatch_source(false).await;
}
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --ask-delivery-v2"]
async fn actual_ask_delivery_v2_direct_final_rehearsal() {
    actual_ask_dispatch_source(true).await;
}
async fn actual_ask_dispatch_source(delivery: bool) {
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, model::compute_rows_sha256, read_snapshot_file,
        sequences::read_sequence_manifest, write_snapshot_file, LogicalValue,
    };
    use std::{path::Path, process::Command};
    #[derive(serde::Deserialize)]
    struct Floor {
        table: String,
        column: String,
        last_value: i64,
    }
    #[derive(serde::Deserialize)]
    struct Expectations {
        table_counts: BTreeMap<String, usize>,
        total_rows: usize,
        source_sequence_floors: Vec<Floor>,
        fk_count: usize,
    }
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let expected: Expectations = serde_json::from_slice(
        &std::fs::read(out.join(if delivery {
            "ask-delivery-fixture-expected.json"
        } else {
            "ask-dispatch-fixture-expected.json"
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (
            expected.table_counts.len(),
            expected.total_rows,
            expected.source_sequence_floors.len(),
            expected.fk_count
        ),
        if delivery {
            (26, 143, 10, 9)
        } else {
            (25, 107, 10, 8)
        }
    );
    let names = expected.table_counts.keys().cloned().collect::<Vec<_>>();
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        expected.total_rows
    );
    let snap = read_snapshot_file(p).unwrap();
    for (name, count) in &expected.table_counts {
        assert_eq!(snap.rows_by_table[name].len(), *count, "{name}");
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .map(|t| t.foreign_keys.len())
            .sum::<usize>(),
        expected.fk_count
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(c: &turso::Connection, sql: &str) -> i64 {
        let mut rows = c.query(sql, ()).await.unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    let domain = if delivery {
        "ask-delivery-v2"
    } else {
        "archive-ask-dispatch-v1"
    };
    let mut capture = vec![
        "capture-native-schema-streamed",
        "--snapshot",
        p,
        "--reference-path",
        reference.to_str().unwrap(),
        "--out",
        n,
    ];
    if delivery {
        let generic = out.join("refused-generic-manifest.json");
        let bad = capture
            .iter()
            .map(|v| {
                if *v == n {
                    generic.to_str().unwrap()
                } else {
                    *v
                }
            })
            .collect::<Vec<_>>();
        assert!(run(&bad, false)
            .contains("Ask delivery ledger requires explicit matching versioned import policy"));
        assert!(!generic.exists());
        capture.extend(["--domain", domain]);
    }
    run(&capture, true);
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "2",
        "--domain",
        domain,
    ];
    if delivery {
        for (name, column, value, command, reason) in [
            (
                "wrong-token",
                "claim_token",
                LogicalValue::Text("11111111-1111-1111-1111-111111111111".into()),
                720003,
                "missing exact completed gateway owner",
            ),
            (
                "wrong-audit",
                "ask_run_id",
                LogicalValue::Int(1),
                720003,
                "retained audit owner mismatch",
            ),
            (
                "missing-live-audit",
                "ask_run_id",
                LogicalValue::Int(99999),
                720004,
                "active intent audit owner missing",
            ),
        ] {
            let mut bad = snap.clone();
            let row = bad
                .rows_by_table
                .get_mut("ask_gateway_delivery")
                .unwrap()
                .iter_mut()
                .find(|r| r.values.get("message_id") == Some(&LogicalValue::Int(command)))
                .unwrap();
            row.values.insert(column.into(), value);
            bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
            let badfile = out.join(format!("{name}.jsonl"));
            write_snapshot_file(&bad, badfile.to_str().unwrap()).unwrap();
            let badargs = args
                .iter()
                .map(|v| match *v {
                    x if x == t => probe.to_str().unwrap(),
                    x if x == p => badfile.to_str().unwrap(),
                    x => x,
                })
                .collect::<Vec<_>>();
            assert!(run(&badargs, false).contains(reason));
        }
        let mut bad = snap.clone();
        let parent = bad
            .rows_by_table
            .get_mut("ask_gateway_invocations")
            .unwrap()
            .iter_mut()
            .find(|r| r.values.get("message_id") == Some(&LogicalValue::Int(720003)))
            .unwrap();
        parent
            .values
            .insert("completed_at".into(), LogicalValue::Null);
        bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
        let badfile = out.join("reclaimable-parent.jsonl");
        write_snapshot_file(&bad, badfile.to_str().unwrap()).unwrap();
        let badargs = args
            .iter()
            .map(|v| match *v {
                x if x == t => probe.to_str().unwrap(),
                x if x == p => badfile.to_str().unwrap(),
                x => x,
            })
            .collect::<Vec<_>>();
        assert!(run(&badargs, false).contains("missing exact completed gateway owner"));
        {
            let db = turso::Builder::new_local(probe.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let c = db.connect().unwrap();
            assert_eq!(
                scalar(
                    &c,
                    "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
                )
                .await,
                0
            );
            assert_eq!(
                scalar(&c, "SELECT count(*) FROM ask_gateway_delivery").await,
                0
            );
        }
    }
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    run(
        &[
            "seed-wal-id-floors-streamed",
            "--snapshot",
            p,
            "--manifest",
            s,
            "--native-manifest",
            n,
            "--target-path",
            t,
            "--target-quiesced",
            "true",
        ],
        true,
    );
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    let seq = read_sequence_manifest(s).unwrap();
    assert_eq!(
        seq.evidence
            .sequences
            .iter()
            .map(|v| (v.table_name.as_str(), v.column_name.as_str(), v.last_value))
            .collect::<Vec<_>>(),
        expected
            .source_sequence_floors
            .iter()
            .map(|v| (v.table.as_str(), v.column.as_str(), v.last_value))
            .collect::<Vec<_>>()
    );
    {
        let db = turso::Builder::new_local(t).build().await.unwrap();
        let c = db.connect().unwrap();
        c.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&c, "PRAGMA foreign_keys").await, 1);
        assert!(c
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        if delivery {
            for (column, count) in [
                ("preview_state", 7_i64),
                ("rich_state", 6),
                ("fallback_state", 6),
            ] {
                assert_eq!(
                    scalar(
                        &c,
                        &format!("SELECT count(DISTINCT {column}) FROM ask_gateway_delivery")
                    )
                    .await,
                    count
                );
            }
            assert_eq!(
                scalar(&c, "SELECT count(*) FROM ask_gateway_delivery").await,
                13
            );
            assert_eq!(scalar(&c,"SELECT count(*) FROM ask_gateway_delivery d JOIN ask_gateway_invocations g USING(instance_id,chat_id,message_id) WHERE d.claim_token=g.claim_token AND g.completed_at IS NOT NULL").await,13);
            assert_eq!(scalar(&c,"SELECT count(*) FROM ask_gateway_invocations g WHERE g.instance_id='fixture-a' AND g.chat_id=-1004242 AND g.message_id=103 AND g.completed_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ask_gateway_delivery d WHERE d.instance_id=g.instance_id AND d.chat_id=g.chat_id AND d.message_id=g.message_id)").await,1);
        }
        for f in &expected.source_sequence_floors {
            assert_eq!(
                scalar(
                    &c,
                    &format!("SELECT seq FROM sqlite_sequence WHERE name='{}'", f.table)
                )
                .await,
                f.last_value
            );
        }
        for sql in ["SELECT count(*) FROM telegram_messages WHERE chat_id=-1002 AND user_id=700001 AND text='native ask orchid fixture'","SELECT count(*) FROM telegram_messages WHERE chat_id=-1003 AND user_id=700001 AND text='native ask orchid fixture foreign source never visible'","SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=700001 AND first_name='Fixture' AND is_bot=0"] {assert_eq!(scalar(&c,sql).await,1,"{sql}");}
        for sql in ["SELECT count(*) FROM telegram_messages WHERE chat_id=-1002 AND message_id=700002","SELECT count(*) FROM telegram_update_inbox WHERE bot_id=123456 AND status='pending'","SELECT count(*) FROM sqlite_schema WHERE name IN ('telegram_message_embeddings','telegram_message_embeddings_gemma','telegram_message_embeddings_gemma2','telegram_qr_scan_jobs','telegram_url_shadow_refresh_jobs')"] {assert_eq!(scalar(&c,sql).await,0,"{sql}");}
    }
    // Wrong narrower domain must refuse without creating target ledger.
    let wrong = args
        .iter()
        .map(|v| match *v {
            x if x == t => probe.to_str().unwrap(),
            x if x == domain => {
                if delivery {
                    "archive-ask-dispatch-v1"
                } else {
                    "archive-combined-url-v1"
                }
            }
            x => x,
        })
        .collect::<Vec<_>>();
    assert!(run(&wrong, false).contains(if delivery {
        "native import policy and explicit domain must match"
    } else {
        "exact seventeen-table source set"
    }));
    let db = turso::Builder::new_local(probe.to_str().unwrap())
        .build()
        .await
        .unwrap();
    assert_eq!(
        scalar(
            &db.connect().unwrap(),
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
        )
        .await,
        0
    );
    if delivery {
        println!("actual_ask_delivery_v2_direct_final=pass tables=26 rows=143 floors=10 fk=9 classes_all=true legacy_completion_preserved=true corrupt_source_refusals=4 native_runtime_supported=false");
    } else {
        println!("actual_combined_ask_dispatch_direct_final=pass tables=25 rows=107 floors=10 fk=8 hidden_scope_source=true command_absent=true pending_bot_absent=true native_runtime_supported=false");
    }
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --gemma2-v2-selected"]
async fn actual_gemma2_v2_selected_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_rehearsal(false, false, false).await;
}
#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --gemma2-v2-unified"]
async fn actual_gemma2_v2_unified_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_rehearsal(true, false, false).await;
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --unified-composite-v2"]
async fn actual_unified_composite_v2_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_rehearsal(true, true, false).await;
}

#[tokio::test]
#[ignore = "requires actual disposable migrated PG; run-real-schema-test.sh --unified-composite-voice-v3"]
async fn actual_unified_composite_voice_v3_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_rehearsal(true, true, true).await;
}

/// Separate source epoch, exact immutable source clock+row transfer. No
/// mixed worker, provider, Telegram or source runtime activation.
async fn actual_gemma2_v2_direct_final_rehearsal(unified: bool, composite: bool, voice_v3: bool) {
    actual_gemma2_v2_direct_final_mode(unified, composite, voice_v3, false, false).await;
}

#[tokio::test]
#[ignore = "requires fresh disposable migrated PG; run-real-schema-test.sh --cursed-empty-rag"]
async fn actual_cursed_empty_rag_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_mode(true, true, true, true, false).await;
}

#[tokio::test]
#[ignore = "requires fresh independently authored terminal-legacy PG; run-real-schema-test.sh --cursed-terminal-legacy"]
async fn actual_cursed_terminal_legacy_direct_final_rehearsal() {
    actual_gemma2_v2_direct_final_mode(true, true, true, true, true).await;
}

async fn actual_gemma2_v2_direct_final_mode(
    unified: bool,
    composite: bool,
    voice_v3: bool,
    cursed_empty_rag: bool,
    terminal_legacy: bool,
) {
    assert!(!terminal_legacy || cursed_empty_rag);
    use anatase_turso_migration::{
        export_snapshot_to_file_ordered, model::compute_rows_sha256, read_snapshot_file,
        sequences::read_sequence_manifest, write_snapshot_file, LogicalValue,
    };
    use std::{path::Path, process::Command};
    #[derive(serde::Deserialize)]
    struct Floor {
        table: String,
        column: String,
        last_value: i64,
        #[serde(default)]
        is_called: Option<bool>,
    }
    #[derive(serde::Deserialize)]
    struct Expectations {
        table_counts: BTreeMap<String, usize>,
        total_rows: usize,
        source_sequence_floors: Vec<Floor>,
        fk_count: usize,
        clock_floor: i64,
    }
    let url = pg_url();
    let out = std::path::PathBuf::from(std::env::var("ANATASE_REAL_SCHEMA_OUTPUT").unwrap());
    let expected: Expectations = serde_json::from_slice(
        &std::fs::read(out.join(if terminal_legacy {
            "cursed-terminal-legacy-fixture-expected.json"
        } else if cursed_empty_rag {
            "cursed-empty-rag-fixture-expected.json"
        } else if voice_v3 {
            "composite-voice-v3-fixture-expected.json"
        } else if composite {
            "composite-v2-fixture-expected.json"
        } else {
            "gemma2-v2-fixture-expected.json"
        }))
        .unwrap(),
    )
    .unwrap();
    let shape = if cursed_empty_rag {
        (66, 251, 33, 32)
    } else if voice_v3 {
        (66, 292, 33, 32)
    } else if composite {
        (66, 287, 33, 32)
    } else if unified {
        (65, 240, 33, 31)
    } else {
        (20, 82, 6, 6)
    };
    assert_eq!(
        (
            expected.table_counts.len(),
            expected.total_rows,
            expected.source_sequence_floors.len(),
            expected.fk_count
        ),
        shape
    );
    assert_eq!(expected.clock_floor, 11);
    let names = expected.table_counts.keys().cloned().collect::<Vec<_>>();
    let ddl = std::fs::read_to_string(out.join("native-runtime.sql")).unwrap();
    install_capture(&url, "public", &names).await.unwrap();
    let file = out.join("final.jsonl");
    let p = file.to_str().unwrap();
    assert_eq!(
        export_snapshot_to_file_ordered(&url, "public", &names, p)
            .await
            .unwrap()
            .1,
        expected.total_rows
    );
    let snap = read_snapshot_file(p).unwrap();
    for (n, c) in &expected.table_counts {
        assert_eq!(snap.rows_by_table[n].len(), *c, "{n}");
    }
    assert_eq!(
        snap.header
            .tables
            .iter()
            .map(|t| t.foreign_keys.len())
            .sum::<usize>(),
        expected.fk_count
    );
    async fn create(path: &Path, ddl: &str) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect().unwrap().execute_batch(ddl).await.unwrap();
    }
    async fn scalar(c: &turso::Connection, sql: &str) -> i64 {
        let mut rows = c.query(sql, ()).await.unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }
    let reference = out.join("reference.db");
    let target = out.join("final-target.db");
    let probe = out.join("probe-target.db");
    for path in [&reference, &target, &probe] {
        create(path, &ddl).await;
    }
    let run = |args: &[&str], ok: bool| {
        let r = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .env("DATABASE_URL", &url)
            .output()
            .unwrap();
        assert_eq!(
            r.status.success(),
            ok,
            "CLI result: {}",
            String::from_utf8_lossy(&r.stderr)
        );
        if args.first() == Some(&"seed-unified-composite-voice-v3-id-floors-streamed") && ok {
            std::fs::write(out.join("post-floor-seed.stdout"), &r.stdout).unwrap();
        }
        print!("{}", String::from_utf8_lossy(&r.stdout));
        String::from_utf8_lossy(&r.stderr).into_owned()
    };
    let native = out.join("native-manifest.json");
    let sequences = out.join("sequences.json");
    let n = native.to_str().unwrap();
    let s = sequences.to_str().unwrap();
    let t = target.to_str().unwrap();
    let domain = if voice_v3 {
        "unified-composite-voice-v3"
    } else if composite {
        "unified-composite-v2"
    } else if unified {
        "unified-data-gemma2-v2"
    } else {
        "gemma2-generation-v2"
    };
    let old = if voice_v3 {
        "unified-composite-v2"
    } else if composite {
        "unified-data-gemma2-v2"
    } else if unified {
        "unified-data-v1"
    } else {
        "archive-combined-qr-gemma2-v1"
    };
    let ref_path = reference.to_str().unwrap();
    let generic = out.join("refused-generic-manifest.json");
    assert!(run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            ref_path,
            "--out",
            generic.to_str().unwrap()
        ],
        false
    )
    .contains("Gemma2 generation schema requires explicit matching versioned import policy"));
    assert!(!generic.exists());
    if composite {
        for policy in [
            "unified-data-gemma2-v2",
            "ask-delivery-v2",
            "report-delivery-v2",
        ] {
            run(
                &[
                    "capture-native-schema-streamed",
                    "--snapshot",
                    p,
                    "--reference-path",
                    ref_path,
                    "--out",
                    generic.to_str().unwrap(),
                    "--domain",
                    policy,
                ],
                false,
            );
            assert!(!generic.exists());
        }
    }

    run(
        &[
            "capture-native-schema-streamed",
            "--snapshot",
            p,
            "--reference-path",
            ref_path,
            "--out",
            n,
            "--domain",
            domain,
        ],
        true,
    );
    if voice_v3 {
        assert!(run(
            &[
                "capture-native-schema-streamed",
                "--snapshot",
                p,
                "--reference-path",
                ref_path,
                "--out",
                generic.to_str().unwrap(),
                "--domain",
                "unified-composite-v2"
            ],
            false
        )
        .contains("voice document schema requires exact explicit matching v3 import policy"));
        assert!(!generic.exists());
    }
    let args = [
        "import-native-streamed",
        "--snapshot",
        p,
        "--native-manifest",
        n,
        "--turso-path",
        t,
        "--target-quiesced",
        "true",
        "--batch-size",
        "3",
        "--domain",
        domain,
    ];
    let wrong = args
        .iter()
        .map(|v| match *v {
            x if x == t => probe.to_str().unwrap(),
            x if x == domain => old,
            x => x,
        })
        .collect::<Vec<_>>();
    assert!(run(&wrong, false).contains("native import policy and explicit domain must match"));
    // Valid-digest corrupt source snapshots must refuse before target claim,
    // including missing/low/negative/exhausted source clock. Preserve the
    // original exact snapshot and reference manifest for all tests.
    for (name, clock, reason) in [
        ("missing-clock", None, "clock singleton missing"),
        (
            "low-clock",
            Some(6),
            "clock below retained claim high-water",
        ),
        (
            "negative-clock",
            Some(-1),
            "clock exhausted, negative or duplicate",
        ),
        (
            "exhausted-clock",
            Some(i64::MAX),
            "clock exhausted, negative or duplicate",
        ),
    ] {
        let mut bad = snap.clone();
        let rows = bad
            .rows_by_table
            .get_mut("telegram_gemma2_claim_clock")
            .unwrap();
        match clock {
            Some(value) => {
                rows[0]
                    .values
                    .insert("generation".into(), LogicalValue::Int(value));
            }
            None => rows.clear(),
        }
        bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
        let path = out.join(format!("{name}.jsonl"));
        write_snapshot_file(&bad, path.to_str().unwrap()).unwrap();
        let badargs = args
            .iter()
            .map(|v| match *v {
                x if x == t => probe.to_str().unwrap(),
                x if x == p => path.to_str().unwrap(),
                x => x,
            })
            .collect::<Vec<_>>();
        let refusal = run(&badargs, false);
        assert!(refusal.contains(reason), "{name}: {refusal}");
    }
    {
        let db = turso::Builder::new_local(probe.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
            )
            .await,
            0
        );
        assert_eq!(
            scalar(&c, "SELECT count(*) FROM telegram_gemma2_claim_clock").await,
            0
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT count(*) FROM telegram_message_embeddings_gemma2"
            )
            .await,
            0
        );
    }
    if composite {
        for (name, column, value, command, reason) in [
            (
                "wrong-token",
                "claim_token",
                LogicalValue::Text("11111111-1111-1111-1111-111111111111".into()),
                720003,
                "missing exact completed gateway owner",
            ),
            (
                "wrong-audit",
                "ask_run_id",
                LogicalValue::Int(1),
                720003,
                "retained audit owner mismatch",
            ),
            (
                "missing-live-audit",
                "ask_run_id",
                LogicalValue::Int(99999),
                720004,
                "active intent audit owner missing",
            ),
        ] {
            let mut bad = snap.clone();
            let row = bad
                .rows_by_table
                .get_mut("ask_gateway_delivery")
                .unwrap()
                .iter_mut()
                .find(|r| r.values.get("message_id") == Some(&LogicalValue::Int(command)))
                .unwrap();
            row.values.insert(column.into(), value);
            bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
            let badfile = out.join(format!("{name}.jsonl"));
            write_snapshot_file(&bad, badfile.to_str().unwrap()).unwrap();
            let badargs = args
                .iter()
                .map(|v| match *v {
                    x if x == t => probe.to_str().unwrap(),
                    x if x == p => badfile.to_str().unwrap(),
                    x => x,
                })
                .collect::<Vec<_>>();
            assert!(run(&badargs, false).contains(reason));
        }
        let mut bad = snap.clone();
        let parent = bad
            .rows_by_table
            .get_mut("ask_gateway_invocations")
            .unwrap()
            .iter_mut()
            .find(|r| r.values.get("message_id") == Some(&LogicalValue::Int(720003)))
            .unwrap();
        parent
            .values
            .insert("completed_at".into(), LogicalValue::Null);
        bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
        let badfile = out.join("reclaimable-parent.jsonl");
        write_snapshot_file(&bad, badfile.to_str().unwrap()).unwrap();
        let badargs = args
            .iter()
            .map(|v| match *v {
                x if x == t => probe.to_str().unwrap(),
                x if x == p => badfile.to_str().unwrap(),
                x => x,
            })
            .collect::<Vec<_>>();
        assert!(run(&badargs, false).contains("missing exact completed gateway owner"));
        {
            let db = turso::Builder::new_local(probe.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let c = db.connect().unwrap();
            assert_eq!(
                scalar(
                    &c,
                    "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
                )
                .await,
                0
            );
            assert_eq!(
                scalar(&c, "SELECT count(*) FROM ask_gateway_delivery").await,
                0
            );
        }
    }
    if voice_v3 {
        // Independent source export already proved exact catalog. Corrupt
        // typed rows with a recomputed valid digest must fail before target
        // claim, not merely hit a late INSERT CHECK after durable mutation.
        for (name, msg, column, value) in [
            (
                "zero-document-id",
                111,
                "full_text_message_id",
                LogicalValue::Int(0),
            ),
            (
                "missing-document-file",
                111,
                "full_text_file_id",
                LogicalValue::Null,
            ),
            (
                "invented-legacy-receipt",
                110,
                "full_text_message_id",
                LogicalValue::Int(8100),
            ),
            (
                "rejected-with-file",
                112,
                "full_text_file_id",
                LogicalValue::Text("not-sent".into()),
            ),
            (
                "sending-terminal",
                114,
                "status",
                LogicalValue::Text("sent".into()),
            ),
            (
                "unknown-state",
                113,
                "full_text_delivery_state",
                LogicalValue::Text("invented".into()),
            ),
        ] {
            let mut bad = snap.clone();
            let row = bad
                .rows_by_table
                .get_mut("voice_transcription_jobs")
                .unwrap()
                .iter_mut()
                .find(|r| r.values.get("message_id") == Some(&LogicalValue::Int(msg)))
                .unwrap();
            row.values.insert(column.into(), value);
            bad.header.rows_sha256 = compute_rows_sha256(&bad.header.tables, &bad.rows_by_table);
            let badfile = out.join(format!("{name}.jsonl"));
            write_snapshot_file(&bad, badfile.to_str().unwrap()).unwrap();
            let badargs = args
                .iter()
                .map(|v| match *v {
                    x if x == t => probe.to_str().unwrap(),
                    x if x == p => badfile.to_str().unwrap(),
                    x => x,
                })
                .collect::<Vec<_>>();
            assert!(run(&badargs, false).contains("invalid voice v3 document receipt or phase"));
            let db = turso::Builder::new_local(probe.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let c = db.connect().unwrap();
            assert_eq!(
                scalar(
                    &c,
                    "SELECT count(*) FROM sqlite_schema WHERE name LIKE '_turso_migration_%'"
                )
                .await,
                0
            );
            assert_eq!(
                scalar(&c, "SELECT count(*) FROM voice_transcription_jobs").await,
                0
            );
        }
    }
    assert!(run(
        &[args.as_slice(), &["--fail-after-batches", "3"]].concat(),
        false
    )
    .contains("injected interruption"));
    run(&args, true);
    run(&args, true);
    run(
        &[
            "capture-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--out",
            s,
        ],
        true,
    );
    run(
        &[
            "audit-sequences-streamed",
            "--snapshot",
            p,
            "--source-quiesced",
            "true",
            "--manifest",
            s,
        ],
        true,
    );
    let sequence = read_sequence_manifest(s).unwrap();
    assert_eq!(
        sequence
            .evidence
            .sequences
            .iter()
            .map(|v| (v.table_name.as_str(), v.column_name.as_str(), v.last_value))
            .collect::<Vec<_>>(),
        expected
            .source_sequence_floors
            .iter()
            .map(|v| (v.table.as_str(), v.column.as_str(), v.last_value))
            .collect::<Vec<_>>()
    );
    if cursed_empty_rag {
        let empty = [
            "chat_research_runs",
            "llm_generations",
            "post_comment_job_operator_audit",
            "post_comment_jobs",
            "post_history_entries",
            "search_runs",
        ];
        for f in &expected.source_sequence_floors {
            let is_empty = empty.contains(&f.table.as_str());
            assert_eq!(f.is_called, is_empty.then_some(false));
            if is_empty {
                assert_eq!(expected.table_counts[&f.table], 0);
                assert_eq!(f.last_value, 1);
                let seq = sequence
                    .evidence
                    .sequences
                    .iter()
                    .find(|seq| seq.table_name == f.table && seq.column_name == f.column)
                    .unwrap();
                assert_eq!(
                    (
                        seq.last_value,
                        seq.is_called,
                        seq.start,
                        seq.increment,
                        seq.cache,
                        seq.cycle
                    ),
                    (1, false, 1, 1, 1, false)
                );
            }
        }
    }
    let activated = if unified {
        let floor_copy = out.join("floor-only-copy.db");
        std::fs::copy(&target, &floor_copy).unwrap();
        let wal = target.with_extension("db-wal");
        std::fs::copy(wal, floor_copy.with_extension("db-wal")).unwrap();
        let a = floor_copy.to_str().unwrap();
        run(
            &[
                if voice_v3 {
                    "seed-unified-composite-voice-v3-id-floors-streamed"
                } else if composite {
                    "seed-unified-composite-v2-id-floors-streamed"
                } else {
                    "seed-unified-gemma2-v2-id-floors-streamed"
                },
                "--snapshot",
                p,
                "--manifest",
                s,
                "--native-manifest",
                n,
                "--target-path",
                a,
                "--target-quiesced",
                "true",
            ],
            true,
        );
        floor_copy
    } else {
        run(
            &[
                "seed-wal-id-floors-streamed",
                "--snapshot",
                p,
                "--manifest",
                s,
                "--native-manifest",
                n,
                "--target-path",
                t,
                "--target-quiesced",
                "true",
            ],
            true,
        );
        target.clone()
    };
    if voice_v3 {
        use anatase_turso_migration::turso::post_floor::{
            audit_offline_cursed_rag, audit_offline_cursed_rag_vectors, audit_post_floor_composite_voice_v3, create_offline_stats_index_copy, FilePin, PostFloorAuditInputs, PostFloorPins,
            POST_FLOOR_PINS_FORMAT,
        };
        use sha2::{Digest, Sha256};
        fn fp(path: &Path) -> FilePin {
            let bytes = std::fs::read(path).unwrap();
            FilePin {
                sha256: anatase_turso_migration::model::hex_encode(&Sha256::digest(&bytes)),
                bytes: bytes.len() as u64,
            }
        }
        let report = out.join("post-floor-seed.stdout");
        let pins_path = out.join("post-floor-pins.json");
        // Independent expected pin derives from this disposable test artifact;
        // production must supply its external reviewed pin, not self-pin.
        let pin_for = |target: &Path, report: &Path| PostFloorPins {
            format: POST_FLOOR_PINS_FORMAT.into(),
            snapshot: fp(&file),
            native_manifest: fp(&native),
            sequences: fp(&sequences),
            floor_report: fp(report),
            main: fp(target),
            wal: Some(fp(&target.with_extension("db-wal"))),
        };
        let make_pins = |target: &Path, report: &Path| {
            let p = pin_for(target, report);
            std::fs::write(&pins_path, serde_json::to_vec(&p).unwrap()).unwrap();
            fp(&pins_path).sha256
        };
        let before = pin_for(&activated, &report);
        let digest = make_pins(&activated, &report);
        let inputs = PostFloorAuditInputs {
            snapshot: &file,
            native_manifest: &native,
            sequences: &sequences,
            floor_report: &report,
            target: &activated,
            pins: &pins_path,
            approved_pins_sha256: &digest,
            target_quiesced: true,
        };
        let actual = audit_post_floor_composite_voice_v3(&inputs).await.unwrap();
        assert_eq!(actual.rows, expected.total_rows);
        assert_eq!(actual.table_counts, expected.table_counts);
        assert_eq!(actual.foreign_keys, expected.fk_count);
        assert_eq!(actual.serial_floors, 32);
        assert!(actual.observation_allocator_verified && !actual.writable_target_supported);
        // Freeze the old aggregate JSON wire contract independently of
        // serializing the new internal origin representation.
        let expected_storage_json = format!(
            r#"{{"format":"anatase-composite-voice-v3-post-floor-storage-audit-v1","writable_target_supported":false,"approved_pins_sha256":"{}","rows":{},"batches":{},"table_counts":{},"foreign_keys":{},"serial_floors":32,"observation_allocator_verified":true}}"#,
            digest, expected.total_rows, actual.batches,
            serde_json::to_string(&expected.table_counts).unwrap(), expected.fk_count,
        );
        assert_eq!(serde_json::to_string(&actual).unwrap(), expected_storage_json);
        assert_eq!(fp(&activated), before.main);
        assert_eq!(Some(fp(&activated.with_extension("db-wal"))), before.wal);
        let rag = audit_offline_cursed_rag(&inputs).await.unwrap();
        assert_eq!(rag.storage, actual);
        assert!(!rag.runtime_admission && !rag.writable_target_supported);
        assert!(rag.detail.source_vector_dimensions_and_finiteness_verified);
        assert!(!rag.detail.native_revision_epoch_qualified);
        assert_eq!(rag.detail.historical_jobs_empty, cursed_empty_rag);
        assert_eq!(rag.detail.historical_job_counts["post_history_entries"], expected.table_counts["post_history_entries"]);
        assert_eq!(rag.detail.gemma2_clock, 11);
        assert_eq!(rag.detail.gemma2_max_retained_generation, 7);
        assert!(rag.detail.ready_wrong_model >= 1);
        assert!(rag.detail.processing_incomplete_claim >= 1);
        assert_eq!(rag.detail.ready_missing_payload, 0);
        assert!(rag.detail.zero_generation_rows >= 1);
        assert_eq!(rag.detail.gemma2_status_counts.values().sum::<i64>(), expected.table_counts["telegram_message_embeddings_gemma2"] as i64);
        let vectors = audit_offline_cursed_rag_vectors(&inputs).await.unwrap();
        assert_eq!(vectors.rag.storage, actual);
        assert!(!vectors.runtime_admission && !vectors.writable_target_supported);
        assert_eq!(vectors.vectors.all_ready_rows_checked, 1);
        assert_eq!(vectors.vectors.ready_exact_app_projectable, 0);
        assert_eq!(vectors.vectors.ready_projection_rejections, std::collections::BTreeMap::from([("Gemma2 embedding model differs from configured exact model", 1)]));
        assert!(!vectors.vectors.selected_scope_read_qualified);
        run(
            &[
                "audit-offline-cursed-rag-vectors",
                "--snapshot", p, "--native-manifest", n, "--manifest", s,
                "--floor-report", report.to_str().unwrap(), "--target-path", activated.to_str().unwrap(),
                "--pins", pins_path.to_str().unwrap(), "--pins-sha256", &digest, "--target-quiesced", "true",
            ],
            true,
        );
        let bad_rag_pin = "0".repeat(64);
        assert!(audit_offline_cursed_rag(&PostFloorAuditInputs { approved_pins_sha256: &bad_rag_pin, ..inputs }).await.unwrap_err().to_string().contains("post-floor approved pin digest mismatch"));
        assert_eq!(fp(&activated), before.main);
        assert_eq!(Some(fp(&activated.with_extension("db-wal"))), before.wal);
        run(
            &[
                "audit-offline-cursed-rag",
                "--snapshot", p, "--native-manifest", n, "--manifest", s,
                "--floor-report", report.to_str().unwrap(), "--target-path", activated.to_str().unwrap(),
                "--pins", pins_path.to_str().unwrap(), "--pins-sha256", &digest, "--target-quiesced", "true",
            ],
            true,
        );
        let cli = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args([
                "audit-post-floor-composite-voice-v3",
                "--snapshot", p, "--native-manifest", n, "--manifest", s,
                "--floor-report", report.to_str().unwrap(), "--target-path", activated.to_str().unwrap(),
                "--pins", pins_path.to_str().unwrap(), "--pins-sha256", &digest,
                "--target-quiesced", "true",
            ])
            // This audit must not depend on even the disposable PG URL.
            .env_remove("DATABASE_URL")
            .output().unwrap();
        assert!(cli.status.success(), "post-floor CLI failed");
        assert_eq!(cli.stdout, format!("{expected_storage_json}\n").as_bytes());

        // Independently proven index-only artifact: same original pins and
        // all source rows, ledger, FKs and floors. No activation/repinning.
        let derived = out.join("offline-index-test.db");
        let indexed = create_offline_stats_index_copy(&inputs, &derived)
            .await
            .unwrap();
        assert!(!indexed.runtime_admission && !indexed.writable_target_supported);
        assert_eq!(indexed.baseline_rows, expected.total_rows);
        assert_eq!(indexed.table_counts, expected.table_counts);
        assert_eq!(indexed.foreign_keys, expected.fk_count);
        assert_eq!(indexed.serial_floors, 32);
        assert_eq!(fp(&derived), indexed.main);
        assert_eq!(fp(&activated), before.main);
        assert_eq!(Some(fp(&activated.with_extension("db-wal"))), before.wal);
        assert!(
            create_offline_stats_index_copy(&inputs, &derived)
                .await
                .is_err(),
            "existing derived file must refuse"
        );
        assert!(
            create_offline_stats_index_copy(&inputs, &activated)
                .await
                .is_err(),
            "source path must refuse"
        );
        // Even a synthetic re-pinned derived file must still fail the strict
        // baseline audit. The original validator has not been broadened.
        let mut synthetic_derived_pin = before.clone();
        synthetic_derived_pin.main = indexed.main.clone();
        synthetic_derived_pin.wal = indexed.wal.clone();
        std::fs::write(
            &pins_path,
            serde_json::to_vec(&synthetic_derived_pin).unwrap(),
        )
        .unwrap();
        let derived_digest = fp(&pins_path).sha256;
        assert!(
            audit_post_floor_composite_voice_v3(&PostFloorAuditInputs {
                target: &derived,
                approved_pins_sha256: &derived_digest,
                ..inputs
            })
            .await
            .unwrap_err()
            .to_string()
            .contains("post-floor schema rejected")
        );
        assert_eq!(fp(&derived), indexed.main);
        make_pins(&activated, &report);
        // Wrong independent pin, correct re-pinned pre-floor target, and
        // correct re-pinned but corrupt seed report all refuse with no bytes changed.
        let wrong = "0".repeat(64);
        assert!(audit_post_floor_composite_voice_v3(&PostFloorAuditInputs {
            approved_pins_sha256: &wrong,
            ..inputs
        })
        .await
        .unwrap_err()
        .to_string()
        .contains("post-floor approved pin digest mismatch"));
        let pre_digest = make_pins(&target, &report);
        let pre_before = fp(&target);
        let pre_wal = fp(&target.with_extension("db-wal"));
        assert!(audit_post_floor_composite_voice_v3(&PostFloorAuditInputs {
            target: &target,
            approved_pins_sha256: &pre_digest,
            ..inputs
        })
        .await
        .unwrap_err()
        .to_string()
        .contains("post-floor schema rejected"));
        assert_eq!(fp(&target), pre_before);
        assert_eq!(fp(&target.with_extension("db-wal")), pre_wal);
        let bad_report = out.join("post-floor-bad-seed.stdout");
        let text = std::fs::read_to_string(&report).unwrap();
        let raw = text
            .trim_end_matches('\n')
            .strip_prefix("unified_composite_voice_v3_id_floors=")
            .unwrap()
            .strip_suffix(" writable_target_supported=false")
            .unwrap();
        let mut bad: serde_json::Value = serde_json::from_str(raw).unwrap();
        bad["observation_first_candidate"] = serde_json::json!(1);
        std::fs::write(
            &bad_report,
            format!(
                "unified_composite_voice_v3_id_floors={} writable_target_supported=false\n",
                bad
            ),
        )
        .unwrap();
        let bad_digest = make_pins(&activated, &bad_report);
        assert!(audit_post_floor_composite_voice_v3(&PostFloorAuditInputs {
            floor_report: &bad_report,
            approved_pins_sha256: &bad_digest,
            ..inputs
        })
        .await
        .unwrap_err()
        .to_string()
        .contains("post-floor allocator proof rejected"));
        assert_eq!(fp(&activated), before.main);
        assert_eq!(Some(fp(&activated.with_extension("db-wal"))), before.wal);
        // A newly re-pinned synthetic allocator report is still not
        // verified origin evidence when one original source field differs.
        let bad_serial_report = out.join("post-floor-bad-serial-source.stdout");
        let mut bad_serial: serde_json::Value = serde_json::from_str(raw).unwrap();
        let original = bad_serial["serial_floors"][0]["source_high_water"].as_i64().unwrap();
        bad_serial["serial_floors"][0]["source_high_water"] = serde_json::json!(original.checked_add(1).unwrap());
        std::fs::write(&bad_serial_report, format!(
            "unified_composite_voice_v3_id_floors={} writable_target_supported=false\n",
            bad_serial,
        )).unwrap();
        let bad_serial_digest = make_pins(&activated, &bad_serial_report);
        assert!(audit_post_floor_composite_voice_v3(&PostFloorAuditInputs {
            floor_report: &bad_serial_report,
            approved_pins_sha256: &bad_serial_digest,
            ..inputs
        }).await.unwrap_err().to_string().contains("post-floor allocator proof rejected"));
        assert_eq!(fp(&activated), before.main);
        assert_eq!(Some(fp(&activated.with_extension("db-wal"))), before.wal);
        for (label,sql,reason) in [
            ("ledger", "UPDATE _turso_migration_batches SET checksum='synthetic-invalid' WHERE batch_no=0", "post-floor row or ledger reconciliation rejected"),
            ("row", "UPDATE telegram_messages SET text='synthetic-modified' WHERE id=(SELECT MIN(id) FROM telegram_messages)", "post-floor row or ledger reconciliation rejected"),
            ("serial", "UPDATE sqlite_sequence SET seq=seq-1 WHERE name='telegram_messages'", "post-floor allocator proof rejected"),
        ] {
            let copy=out.join(format!("post-floor-tamper-{label}.db"));
            std::fs::copy(&activated,&copy).unwrap();
            std::fs::copy(activated.with_extension("db-wal"),copy.with_extension("db-wal")).unwrap();
            {
                let db=turso::Builder::new_local(copy.to_str().unwrap()).build().await.unwrap();
                let conn=db.connect().unwrap();
                assert_eq!(conn.execute(sql,()).await.unwrap(),1);
            }
            let tampered_before=pin_for(&copy,&report);
            let tampered_digest=make_pins(&copy,&report);
            let err=audit_post_floor_composite_voice_v3(&PostFloorAuditInputs{target:&copy,approved_pins_sha256:&tampered_digest,..inputs}).await.unwrap_err();
            assert!(err.to_string().contains(reason),"expected {label} rejection, got {err}");
            assert_eq!(fp(&copy),tampered_before.main);
            assert_eq!(Some(fp(&copy.with_extension("db-wal"))),tampered_before.wal);
        }
        // Restore only the synthetic evidence pin, never touch DB bytes.
        assert_eq!(make_pins(&activated, &report), digest);
        assert_eq!(serde_json::to_vec(&pin_for(&activated, &report)).unwrap(), serde_json::to_vec(&before).unwrap());
        for suffix in ["db-shm", "db-journal"] {
            assert!(!activated.with_extension(suffix).exists());
        }
    }
    run(&["audit", "--snapshot", p, "--turso-path", t], true);
    if composite {
        // A named sequence is a new schema object. Frozen preactivation
        // manifest audit must reject it rather than silently ignore objects.
        assert!(run(
            &[
                "audit",
                "--snapshot",
                p,
                "--turso-path",
                activated.to_str().unwrap()
            ],
            false,
        )
        .contains("native schema differs from frozen manifest"));
        // Compare every typed application row against the independently
        // audited preactivation copy after allocator seeding. Both retain
        // the exact source PK order and no other object is made acceptable.
        {
            let before = turso::Builder::new_local(t).build().await.unwrap();
            let after = turso::Builder::new_local(activated.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let b = before.connect().unwrap();
            let a = after.connect().unwrap();
            for table in &snap.header.tables {
                let cols = table
                    .columns
                    .iter()
                    .map(|c| format!("\"{}\"", c.name))
                    .collect::<Vec<_>>()
                    .join(",");
                let pk = table
                    .primary_key
                    .iter()
                    .map(|c| format!("\"{c}\""))
                    .collect::<Vec<_>>()
                    .join(",");
                let sql = format!("SELECT {cols} FROM \"{}\" ORDER BY {pk}", table.name);
                let mut br = b.query(&sql, ()).await.unwrap();
                let mut ar = a.query(&sql, ()).await.unwrap();
                let mut count = 0;
                loop {
                    match (br.next().await.unwrap(), ar.next().await.unwrap()) {
                        (None, None) => break,
                        (Some(brow), Some(arow)) => {
                            for k in 0..table.columns.len() {
                                assert_eq!(
                                    brow.get_value(k).unwrap(),
                                    arow.get_value(k).unwrap(),
                                    "{} column {}",
                                    table.name,
                                    table.columns[k].name
                                );
                            }
                            count += 1;
                        }
                        _ => panic!("allocator copy row count changed: {}", table.name),
                    }
                }
                assert_eq!(count, expected.table_counts[&table.name]);
            }
        }
        let observation_probe = out.join("observation-next-probe.db");
        std::fs::copy(&activated, &observation_probe).unwrap();
        std::fs::copy(
            activated.with_extension("db-wal"),
            observation_probe.with_extension("db-wal"),
        )
        .unwrap();
        {
            let db = turso::Builder::new_local(observation_probe.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let c = db.connect().unwrap();
            assert_eq!(
                scalar(&c, "SELECT nextval('anatase_profile_observation_ids')").await,
                51
            );
        }
        run(
            &[
                "replay-native",
                "--snapshot",
                p,
                "--native-manifest",
                n,
                "--turso-path",
                t,
                "--target-quiesced",
                "true",
            ],
            false,
        );
    }

    for path in [&target, &activated] {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        c.execute_batch("PRAGMA foreign_keys=ON").await.unwrap();
        assert_eq!(scalar(&c, "PRAGMA foreign_keys").await, 1);
        assert!(c
            .query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            scalar(
                &c,
                "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1"
            )
            .await,
            11
        );
        assert_eq!(
            scalar(
                &c,
                "SELECT MAX(claim_generation) FROM telegram_message_embeddings_gemma2"
            )
            .await,
            7
        );
        for sql in ["SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1004242 AND message_id=207 AND status='processing' AND claim_generation=0","SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1004242 AND message_id=203 AND status='retry_wait' AND claim_generation=7","SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1004242 AND message_id=201 AND status='ready' AND claim_generation=0"] {assert_eq!(scalar(&c,sql).await,1,"{sql}");}
        if composite {
            for (sql,expected) in [
                ("SELECT count(*) FROM ask_gateway_delivery",13),
                ("SELECT count(*) FROM ask_gateway_delivery WHERE message_id=720003 AND rich_state='confirmed' AND rich_message_id=730003",1),
                ("SELECT count(*) FROM ask_gateway_delivery WHERE message_id=720004 AND rich_state='sending' AND rich_message_id IS NULL",1),
                ("SELECT count(*) FROM ask_gateway_delivery WHERE message_id=720005 AND fallback_state='unknown'",1),
                ("SELECT count(*) FROM ask_gateway_delivery WHERE message_id=720006 AND rich_state='accepted_without_id' AND fallback_state IS NULL",1),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='delivery_unknown' AND lease_expires_at IS NULL AND error_kind='legacy_report_delivery_unknown'",3),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE report_id=1 AND admin_user_id=9003 AND status='delivery_unknown' AND attempt_count=4 AND telegram_message_id=9303",1),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='unreachable' AND attempt_count=5 AND error_kind='telegram_retry_exhausted'",2),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE status='accepted_unaddressable' AND error_kind='legacy_report_address_missing'",2),
                ("SELECT count(*) FROM telegram_report_deliveries WHERE report_id=8 AND status='sending' AND lease_expires_at IS NOT NULL",1),
                ("SELECT count(*) FROM telegram_reports WHERE (id IN (1,3,8) AND status='pending') OR (id=2 AND status='partial') OR (id=6 AND status='failed') OR (id=7 AND status='sent')",6),
            ] {assert_eq!(scalar(&c,sql).await,expected,"{sql}");}
        }
        if voice_v3 {
            for (sql,expected) in [
                ("SELECT count(*) FROM voice_transcription_jobs WHERE full_text_delivery_state IS NULL AND full_text_message_id IS NULL",8),
                ("SELECT count(*) FROM voice_transcription_jobs WHERE message_id=110 AND full_text_delivery_state IS NULL AND full_text_message_id IS NULL AND full_text_file_id='old-file-identity'",1),
                ("SELECT count(*) FROM voice_transcription_jobs WHERE message_id=111 AND status='sent' AND full_text_delivery_state='confirmed' AND full_text_message_id=8111 AND full_text_file_id='confirmed-file-identity'",1),
                ("SELECT count(*) FROM voice_transcription_jobs WHERE message_id=112 AND status='delivery_unknown' AND full_text_delivery_state='rejected' AND full_text_message_id IS NULL AND full_text_file_id IS NULL",1),
                ("SELECT count(*) FROM voice_transcription_jobs WHERE message_id=113 AND status='delivery_unknown' AND full_text_delivery_state='unknown' AND full_text_message_id IS NULL AND full_text_file_id IS NULL",1),
                ("SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivering' AND full_text_delivery_state='sending' AND attempts=3 AND progress_message_id=7114",1),
            ]{assert_eq!(scalar(&c,sql).await,expected,"{sql}");}
        }
        if terminal_legacy {
            for (sql, expected_count) in [
                ("SELECT count(*) FROM telegram_update_inbox", 4),
                ("SELECT count(*) FROM telegram_update_inbox WHERE status='pending'", 0),
                ("SELECT count(*) FROM telegram_update_inbox WHERE status='done'", 1),
                ("SELECT count(*) FROM telegram_update_inbox WHERE status='dead'", 3),
                ("SELECT count(*) FROM telegram_update_inbox WHERE ((bot_id=7001 AND update_id=21) OR (bot_id=123456 AND update_id=990001)) AND status='dead' AND attempts=10 AND last_error='fixture_terminal_no_replay' AND processed_at IS NULL", 2),
                ("SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id=9901", 0),
            ] {
                assert_eq!(scalar(&c, sql).await, expected_count, "{sql}");
            }
        }
        if path == &activated {
            for f in &expected.source_sequence_floors {
                if f.column == "observation_id" {
                    continue;
                }
                assert_eq!(
                    scalar(
                        &c,
                        &format!("SELECT seq FROM sqlite_sequence WHERE name='{}'", f.table)
                    )
                    .await,
                    f.last_value
                );
            }
        }
        if !unified {
            assert_eq!(scalar(&c,"SELECT count(*) FROM sqlite_schema WHERE name IN ('telegram_message_embeddings','telegram_message_embeddings_gemma','sticker_message_embeddings','telegram_url_shadow_refresh_jobs','telegram_url_shadow_observations')").await,0);
        }
    }
    if terminal_legacy {
        println!("actual_cursed_terminal_legacy_direct_final=pass tables=66 rows=251 floors=33 fk=32 legacy_terminal=4 legacy_pending=0 six_uncalled_source_sequences=true native_runtime_supported=false");
    } else if cursed_empty_rag {
        println!("actual_cursed_empty_rag_direct_final=pass tables=66 rows=251 floors=33 fk=32 six_uncalled_source_sequences=true native_floor_conservative=1 native_runtime_supported=false");
    } else if voice_v3 {
        println!("actual_unified_composite_voice_v3_direct_final=pass tables=66 rows=292 floors=33 fk=32 historic_null=8 corrupt_source_refusals=14 native_runtime_supported=false");
    } else if composite {
        println!("actual_unified_composite_v2_direct_final=pass tables=66 rows=287 floors=33 fk=32 clock=11 retained_max=7 corrupt_source_refusals=8 ask_owner=true report_quarantine=true replay_refused=true native_runtime_supported=false");
    } else {
        println!("actual_gemma2_v2_direct_final=pass tables={} rows={} floors={} fk={} clock=11 retained_max=7 legacy_zero=true corrupt_source_refusals=4 native_runtime_supported=false",shape.0,shape.1,shape.2,shape.3);
    }
}
