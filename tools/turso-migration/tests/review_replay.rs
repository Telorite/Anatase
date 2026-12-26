//! PR22 reviewer reproductions. All are ignored by default; run only on a
//! fresh dedicated `review22_synthetic` local disposable PostgreSQL DB.
use anatase_turso_migration::*;
use sqlx::{Connection, PgConnection};

fn url() -> String {
    let url = std::env::var("ANATASE_TURSO_A_TEST_DATABASE_URL").unwrap();
    let port = ["postgres", "tg_ai_bot_dev"].into_iter().find_map(|user| {
        url.strip_prefix(&format!("postgres://{user}@127.0.0.1:"))?
            .strip_suffix("/review22_synthetic")?
            .parse::<u16>()
            .ok()
    });
    assert!(
        port.is_some_and(|p| p > 0),
        "expected disposable loopback database"
    );
    url
}
fn import_options() -> ImportOptions {
    ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    }
}
fn replay_options() -> ReplayOptions {
    ReplayOptions {
        batch_size: 1,
        fail_after_changes: None,
    }
}
async fn exec(pg: &mut PgConnection, sql: &'static str) {
    sqlx::raw_sql(sql).execute(pg).await.unwrap();
}
async fn setup(
    url: &str,
    pg: &mut PgConnection,
    name: &str,
    ddl: &'static str,
    path: &str,
) -> SnapshotData {
    exec(pg, ddl).await;
    let tables = vec![name.to_owned()];
    install_capture(url, "public", &tables).await.unwrap();
    let snap = export_snapshot(url, "public", &tables).await.unwrap();
    import_snapshot(&snap, path, &import_options())
        .await
        .unwrap();
    assert!(audit_snapshot_data(&snap, path).await.unwrap().ok);
    snap
}
async fn cells(path: &str, sql: &'static str) -> Vec<Vec<::turso::Value>> {
    let db = ::turso::Builder::new_local(path).build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut query = conn.query(sql, ()).await.unwrap();
    let mut out = vec![];
    while let Some(row) = query.next().await.unwrap() {
        out.push(
            (0..row.column_count())
                .map(|i| row.get_value(i).unwrap())
                .collect(),
        );
    }
    out
}
async fn last_seq(path: &str) -> i64 {
    let rows = cells(
        path,
        "SELECT value FROM _turso_migration_meta WHERE key='last_change_seq'",
    )
    .await;
    assert_eq!(rows.len(), 1);
    let ::turso::Value::Text(v) = &rows[0][0] else {
        panic!("last seq is not text")
    };
    v.parse().unwrap()
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn json_null() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shadow.db");
    let path = file.to_str().unwrap();
    let snap=setup(&url,&mut pg,"rjson","CREATE TABLE rjson(id bigint primary key, v jsonb); INSERT INTO rjson VALUES(1,NULL),(2,'null'),(3,'{}')",path).await;
    exec(&mut pg,"BEGIN; UPDATE rjson SET v='null'::jsonb WHERE id=1; UPDATE rjson SET v=NULL WHERE id=2; DELETE FROM rjson WHERE id=3; INSERT INTO rjson VALUES(4,'null'); COMMIT").await;
    let report = replay_changes(&url, &snap, path, &replay_options())
        .await
        .unwrap();
    assert_eq!(report.changes_applied, 4);
    assert_eq!(
        cells(path, "SELECT id,v FROM rjson ORDER BY id").await,
        vec![
            vec![
                ::turso::Value::Integer(1),
                ::turso::Value::Text("null".into())
            ],
            vec![::turso::Value::Integer(2), ::turso::Value::Null],
            vec![
                ::turso::Value::Integer(4),
                ::turso::Value::Text("null".into())
            ]
        ]
    );
    assert!(audit_live(&url, &snap, path).await.unwrap().ok);
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn bytea_format() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shadow.db");
    let path = file.to_str().unwrap();
    let snap = setup(
        &url,
        &mut pg,
        "rblob",
        "CREATE TABLE rblob(id bigint primary key, v bytea)",
        path,
    )
    .await;
    exec(&mut pg,"SET bytea_output='escape'; INSERT INTO rblob VALUES(1,convert_to('abcd','UTF8')); SET bytea_output='hex'; INSERT INTO rblob VALUES(2,decode('00ff5c61626364','hex')); SET bytea_output='escape'; INSERT INTO rblob VALUES(3,decode('','hex'))").await;
    let records = fetch_changes(
        &url,
        "public",
        &["rblob".into()],
        snap.header.watermark_change_seq,
        10,
    )
    .await
    .unwrap();
    assert_eq!(records.len(), 3);
    for r in &records {
        assert!(r.new_row.as_ref().unwrap()["v"]
            .as_str()
            .unwrap()
            .starts_with("\\x"));
    }
    assert_eq!(
        replay_changes(&url, &snap, path, &replay_options())
            .await
            .unwrap()
            .changes_applied,
        3
    );
    assert_eq!(
        cells(path, "SELECT v FROM rblob ORDER BY id").await,
        vec![
            vec![::turso::Value::Blob(b"abcd".to_vec())],
            vec![::turso::Value::Blob(vec![0, 255, 92, 97, 98, 99, 100])],
            vec![::turso::Value::Blob(vec![])]
        ]
    );
    assert!(audit_live(&url, &snap, path).await.unwrap().ok);
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn live_checkpoint() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shadow.db");
    let path = file.to_str().unwrap();
    let snap=setup(&url,&mut pg,"rhead","CREATE TABLE rhead(id bigint primary key,v text); INSERT INTO rhead VALUES(1,'a'); CREATE TABLE rother(id bigint primary key)",path).await;
    install_capture(&url, "public", &["rother".into()])
        .await
        .unwrap();
    exec(&mut pg, "INSERT INTO rother VALUES(1)").await;
    let unrelated = audit_live(&url, &snap, path).await.unwrap();
    assert!(
        unrelated.ok
            && unrelated.rows_match
            && unrelated.journal_position_match
            && unrelated.watermark > snap.header.watermark_change_seq
    );
    assert_eq!(
        unrelated.expected_change_seq,
        Some(snap.header.watermark_change_seq)
    );
    exec(
        &mut pg,
        "UPDATE rhead SET v='b'; UPDATE rhead SET v='a'; INSERT INTO rother VALUES(2)",
    )
    .await;
    let before = audit_live(&url, &snap, path).await.unwrap();
    assert!(!before.ok && before.rows_match && !before.journal_position_match);
    assert_eq!(
        before.last_change_seq,
        Some(snap.header.watermark_change_seq)
    );
    assert!(before.expected_change_seq.unwrap() < before.watermark);
    let report = replay_changes(&url, &snap, path, &replay_options())
        .await
        .unwrap();
    assert_eq!(report.changes_applied, 2);
    let after = audit_live(&url, &snap, path).await.unwrap();
    assert!(after.ok && after.rows_match && after.journal_position_match);
    assert_eq!(after.last_change_seq, Some(report.to_seq));
    assert_eq!(after.expected_change_seq, after.last_change_seq);
    // Forged/ahead cursor cannot claim current source checkpoint even if rows equal.
    let db = ::turso::Builder::new_local(path).build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute(
        "UPDATE _turso_migration_meta SET value=?1 WHERE key='last_change_seq'",
        (after.watermark.to_string(),),
    )
    .await
    .unwrap();
    drop(conn);
    drop(db);
    let ahead = audit_live(&url, &snap, path).await.unwrap();
    assert!(!ahead.ok && ahead.rows_match && !ahead.journal_position_match);
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn source_column_added() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shadow.db");
    let path = file.to_str().unwrap();
    let snap = setup(
        &url,
        &mut pg,
        "rddl",
        "CREATE TABLE rddl(id bigint primary key)",
        path,
    )
    .await;
    exec(
        &mut pg,
        "ALTER TABLE rddl ADD COLUMN note text; INSERT INTO rddl VALUES(1,'new')",
    )
    .await;
    assert!(replay_changes(&url, &snap, path, &replay_options())
        .await
        .is_err());
    assert_eq!(last_seq(path).await, snap.header.watermark_change_seq);
    assert!(cells(path, "SELECT id FROM rddl").await.is_empty());
    assert!(audit_live(&url, &snap, path).await.is_err());
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn native_json_null_and_sql_null() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    exec(
        &mut pg,
        "CREATE TABLE rn(id bigint primary key, v jsonb); INSERT INTO rn VALUES(1,NULL),(2,'null')",
    )
    .await;
    let tables = vec!["rn".to_string()];
    install_capture(&url, "public", &tables).await.unwrap();
    let snap = export_snapshot(&url, "public", &tables).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let reference = dir.path().join("reference.db");
    let path = dir.path().join("native.db");
    for file in [&reference, &path] {
        let db = ::turso::Builder::new_local(file.to_str().unwrap())
            .build()
            .await
            .unwrap();
        db.connect()
            .unwrap()
            .execute_batch("CREATE TABLE rn(id INTEGER PRIMARY KEY, v TEXT)")
            .await
            .unwrap();
    }
    let manifest =
        native_schema::capture_native_schema_manifest(&snap, reference.to_str().unwrap())
            .await
            .unwrap();
    let path = path.to_str().unwrap();
    turso::import_native_snapshot(&snap, &manifest, path, &import_options(), true)
        .await
        .unwrap();
    assert!(audit_snapshot_data(&snap, path).await.unwrap().ok);
    exec(
        &mut pg,
        "BEGIN; UPDATE rn SET v='null'::jsonb WHERE id=1; UPDATE rn SET v=NULL WHERE id=2; COMMIT",
    )
    .await;
    let report =
        turso::replay_native_changes(&url, &snap, &manifest, path, &replay_options(), true)
            .await
            .unwrap();
    assert_eq!(report.changes_applied, 2);
    assert_eq!(
        cells(path, "SELECT id,v FROM rn ORDER BY id").await,
        vec![
            vec![
                ::turso::Value::Integer(1),
                ::turso::Value::Text("null".into())
            ],
            vec![::turso::Value::Integer(2), ::turso::Value::Null]
        ]
    );
    assert!(audit_live(&url, &snap, path).await.unwrap().ok);
}

#[tokio::test]
#[ignore = "requires fresh local review22_synthetic DB"]
async fn legacy_ambiguous_capture_refuses_without_advancing_checkpoint() {
    let url = url();
    let mut pg = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shadow.db");
    let path = file.to_str().unwrap();
    let snap=setup(&url,&mut pg,"rlegacy","CREATE TABLE rlegacy(id bigint primary key,v jsonb,b bytea); INSERT INTO rlegacy VALUES(1,'{}',decode('6162','hex')),(2,'{}',decode('6364','hex'))",path).await;
    // The first legacy event has an unambiguous JSON object and canonical
    // bytea; it is applied to the held target transaction before the
    // second legacy event's ambiguous nullable JSON null is encountered.
    exec(&mut pg,"BEGIN; UPDATE rlegacy SET v='{\"first\":true}'::jsonb WHERE id=1; UPDATE rlegacy SET v='null'::jsonb WHERE id=2; COMMIT; UPDATE turso_migration_capture.change_log SET old_row_json=old_row_json-'__anatase_capture_v2_sql_nulls',new_row_json=new_row_json-'__anatase_capture_v2_sql_nulls' WHERE table_name='rlegacy'").await;
    let changes = fetch_changes(
        &url,
        "public",
        &["rlegacy".into()],
        snap.header.watermark_change_seq,
        10,
    )
    .await
    .unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].txid, changes[1].txid);
    assert_eq!(
        changes[0].new_row.as_ref().unwrap()["v"],
        serde_json::json!({"first":true})
    );
    assert_eq!(
        changes[1].new_row.as_ref().unwrap()["v"],
        serde_json::Value::Null
    );
    let error = replay_changes(&url, &snap, path, &replay_options())
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("ambiguous JSON/SQL NULL"));
    assert_eq!(last_seq(path).await, snap.header.watermark_change_seq);
    assert_eq!(
        cells(
            path,
            "SELECT COUNT(*) FROM _turso_migration_applied_changes"
        )
        .await,
        vec![vec![::turso::Value::Integer(0)]]
    );
    assert_eq!(
        cells(path, "SELECT id,v,b FROM rlegacy ORDER BY id").await,
        vec![
            vec![
                ::turso::Value::Integer(1),
                ::turso::Value::Text("{}".into()),
                ::turso::Value::Blob(b"ab".to_vec())
            ],
            vec![
                ::turso::Value::Integer(2),
                ::turso::Value::Text("{}".into()),
                ::turso::Value::Blob(b"cd".to_vec())
            ]
        ]
    );
    let audit = audit_snapshot_data(&snap, path).await.unwrap();
    assert!(audit.ok && audit.rows_match);
    assert_eq!(
        audit.expected_change_seq, None,
        "snapshot audit does not check the live journal position"
    );
}
