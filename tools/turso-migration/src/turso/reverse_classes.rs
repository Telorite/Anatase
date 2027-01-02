//! Narrow generated-only reverse data-class rehearsal. No full profile,
//! deployment, general reverse API, or external effect execution.
use super::*;
use crate::model::{hex_decode, hex_encode, normalize_timestamp_text, TargetKind};

const SOURCE_SCHEMA: &str = "reverse_classes_source";
const FALLBACK_SCHEMA: &str = "reverse_classes_fallback";
const NAMES: &[&str] = &["children", "parents", "receipts"];

// Check original raw timestamp before any parser/normalizer can trim a
// fraction. This lane accepts canonical finite UTC timestamptz <=6 digits.
fn strict_stamp(s: &str) -> Result<()> {
    let core = s
        .strip_suffix("+00:00")
        .context("noncanonical UTC timestamp")?;
    let b = core.as_bytes();
    ensure!(
        b.len() >= 19 && b.len() <= 26,
        "unrepresentable timestamp precision"
    );
    ensure!(
        b[..4].iter().all(u8::is_ascii_digit)
            && &b[..4] != b"0000"
            && b[4] == b'-'
            && b[7] == b'-'
            && b[10] == b' '
            && b[13] == b':'
            && b[16] == b':',
        "invalid canonical timestamp shape"
    );
    if b.len() > 19 {
        ensure!(
            b[19] == b'.' && b.len() > 20 && b[20..].iter().all(u8::is_ascii_digit),
            "invalid timestamp fraction"
        );
    }
    let time = chrono::DateTime::parse_from_rfc3339(&s.replacen(' ', "T", 1))
        .context("invalid finite timestamp")?;
    ensure!(
        time.timestamp_subsec_nanos() < 1_000_000_000 && time.timestamp_subsec_nanos() % 1000 == 0,
        "unrepresentable PG timestamp"
    );
    ensure!(
        normalize_timestamp_text(s) == s,
        "noncanonical source timestamp"
    );
    Ok(())
}
async fn strict_native(conn: &Connection, tables: &[TableSchema]) -> Result<Tables> {
    // Reuse original typed native reader after a STRICT raw precision guard;
    // don't modify that older exact gate or normalize our invalid source.
    for t in tables {
        for c in t.columns.iter().filter(|c| c.is_timestamp_like()) {
            ensure!(c.udt_name == "timestamptz", "unqualified timestamp type");
            let sql = format!(
                "SELECT {} FROM {}",
                quote_identifier(&c.name)?,
                quote_identifier(&t.name)?
            );
            let mut rows = conn.query(&sql, ()).await?;
            while let Some(row) = rows.next().await? {
                match row.get_value(0)? {
                    Value::Text(s) => strict_stamp(&s)?,
                    Value::Null if c.nullable => {}
                    _ => bail!("wrong native timestamp storage"),
                }
            }
        }
    }
    read_native(conn, tables).await
}
fn classes_json(t: &TableSchema, row: &Row) -> Result<Json> {
    ensure!(row.len() == t.columns.len(), "partial row");
    let mut out = serde_json::Map::new();
    for c in &t.columns {
        let value = row.get(&c.name).context("missing typed field")?;
        let json = match value {
            LogicalValue::Null if c.nullable => Json::Null,
            LogicalValue::Int(n) if c.target == TargetKind::Integer && c.udt_name == "int8" => {
                json!(n)
            }
            LogicalValue::Text(s) if c.target == TargetKind::Text && c.udt_name == "text" => {
                json!(s)
            }
            LogicalValue::Text(s)
                if c.target == TargetKind::Text && c.udt_name == "timestamptz" =>
            {
                strict_stamp(s)?;
                json!(s)
            }
            LogicalValue::BytesHex(hex)
                if c.target == TargetKind::Blob && c.udt_name == "bytea" =>
            {
                let bytes = hex_decode(hex)?;
                ensure!(hex_encode(&bytes) == *hex, "noncanonical bytea hex");
                // PG bytea hex input, not UTF8 or SQL literal interpolation.
                // jsonb_populate_record uses the type input function.
                json!(format!("\\x{hex}"))
            }
            _ => bail!("unqualified type or nullability in {}", c.name),
        };
        out.insert(c.name.clone(), json);
    }
    Ok(Json::Object(out))
}
fn require_schema(tables: &[TableSchema]) -> Result<()> {
    let names: BTreeSet<_> = tables.iter().map(|t| t.name.as_str()).collect();
    ensure!(
        tables.len() == NAMES.len() && names == NAMES.iter().copied().collect(),
        "wrong synthetic relation set"
    );
    for t in tables {
        ensure!(
            t.schema == SOURCE_SCHEMA || t.schema == FALLBACK_SCHEMA,
            "wrong fixture schema"
        );
        ensure!(
            t.primary_key == ["id"] && t.has_integer_primary_key(),
            "unqualified key"
        );
        for fk in &t.foreign_keys {
            ensure!(
                fk.ref_table != t.name
                    && names.contains(fk.ref_table.as_str())
                    && matches!(fk.on_delete.as_str(), "RESTRICT" | "NO ACTION")
                    && matches!(fk.on_update.as_str(), "RESTRICT" | "NO ACTION"),
                "unqualified FK action/scope"
            );
            ensure!(
                !fk.columns.is_empty() && fk.columns.len() == fk.ref_columns.len(),
                "invalid FK metadata"
            );
        }
    }
    topological_order(tables)?;
    Ok(())
}
fn require_rows(tables: &[TableSchema], rows: &Tables) -> Result<()> {
    ensure!(
        rows.keys().map(String::as_str).collect::<BTreeSet<_>>() == NAMES.iter().copied().collect(),
        "partial fixture table set"
    );
    for t in tables {
        for (key, row) in &rows[&t.name] {
            classes_json(t, row)?;
            ensure!(t.pk_json(row)? == *key, "key mismatch");
            for fk in &t.foreign_keys {
                let values = fk
                    .columns
                    .iter()
                    .map(|c| row.get(c).context("missing FK value"))
                    .collect::<Result<Vec<_>>>()?;
                // This narrow generated fixture only uses nonnull FK columns.
                ensure!(
                    values.iter().all(|v| **v != LogicalValue::Null),
                    "unqualified nullable FK"
                );
                ensure!(
                    rows[&fk.ref_table].values().any(|parent| {
                        fk.ref_columns
                            .iter()
                            .zip(&values)
                            .all(|(c, v)| parent.get(c) == Some(*v))
                    }),
                    "orphaned post-checkpoint FK"
                );
            }
        }
    }
    Ok(())
}
fn expected_classes(
    tables: &[TableSchema],
    frozen: &Tables,
    before: &Tables,
    after: &Tables,
) -> Result<Tables> {
    require_schema(tables)?;
    require_rows(tables, before)?;
    require_rows(tables, after)?;
    ensure!(
        frozen == before,
        "fallback differs from complete frozen checkpoint"
    );
    // No fabricated send or erased unknown receipt. This fixture has one
    // fixed sentinel unknown effect; no actual outbound effect takes place.
    ensure!(
        before["receipts"] == after["receipts"] && before["receipts"].len() == 1,
        "effect receipt change not qualified"
    );
    let receipt = before["receipts"]
        .values()
        .next()
        .context("missing sentinel receipt")?;
    ensure!(
        receipt.get("id") == Some(&LogicalValue::Int(50))
            && receipt.get("parent_id") == Some(&LogicalValue::Int(3))
            && receipt.get("state") == Some(&LogicalValue::Text("unknown".into()))
            && receipt.get("telegram_message_id") == Some(&LogicalValue::Null),
        "unknown effect fence drift"
    );
    Ok(after.clone())
}
async fn upsert_classes(
    conn: &mut PgConnection,
    t: &TableSchema,
    old: Option<&Row>,
    new: &Row,
) -> Result<()> {
    let table = qualified(&t.schema, &t.name)?;
    let names = t
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let from = format!("jsonb_populate_record(NULL::{table}, $1::jsonb) AS src");
    let sql = if let Some(old) = old {
        ensure!(
            t.pk_json(old)? == t.pk_json(new)?,
            "PK mutation not qualified"
        );
        let fields = t
            .columns
            .iter()
            .zip(&names)
            .filter(|(c, _)| old.get(&c.name) != new.get(&c.name))
            .map(|(_, n)| format!("{n}=src.{n}"))
            .collect::<Vec<_>>()
            .join(", ");
        ensure!(!fields.is_empty(), "empty fixture update");
        format!("UPDATE {table} AS dst SET {fields} FROM {from} WHERE dst.id IS NOT DISTINCT FROM src.id")
    } else {
        format!(
            "INSERT INTO {table} ({}) SELECT {} FROM {from}",
            names.join(", "),
            names
                .iter()
                .map(|n| format!("src.{n}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    ensure!(
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(classes_json(t, new)?)
            .execute(conn)
            .await?
            .rows_affected()
            == 1,
        "unexpected upsert count"
    );
    Ok(())
}
async fn delete_classes(conn: &mut PgConnection, t: &TableSchema, old: &Row) -> Result<()> {
    let table = qualified(&t.schema, &t.name)?;
    let sql=format!("DELETE FROM {table} AS dst USING jsonb_populate_record(NULL::{table}, $1::jsonb) AS src WHERE dst.id IS NOT DISTINCT FROM src.id");
    ensure!(
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(classes_json(t, old)?)
            .execute(conn)
            .await?
            .rows_affected()
            == 1,
        "unexpected delete count"
    );
    Ok(())
}
async fn no_owned_sequences(conn: &mut PgConnection, tables: &[TableSchema]) -> Result<()> {
    for t in tables {
        let seq: Option<String> = sqlx::query_scalar("SELECT pg_get_serial_sequence($1,'id')")
            .bind(format!("{}.{}", t.schema, t.name))
            .fetch_one(&mut *conn)
            .await?;
        ensure!(seq.is_none(), "allocator unsupported in this separate lane");
    }
    Ok(())
}
async fn require_fallback_inventory(conn: &mut PgConnection, tables: &[TableSchema]) -> Result<()> {
    let names:Vec<String>=sqlx::query_scalar("SELECT table_name::text FROM information_schema.tables WHERE table_schema=$1 AND table_type='BASE TABLE' ORDER BY table_name")
        .bind(FALLBACK_SCHEMA).fetch_all(&mut *conn).await?;
    ensure!(
        names == NAMES.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
        "extra/missing fallback relation"
    );
    let triggers:i64=sqlx::query_scalar("SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND NOT t.tgisinternal")
        .bind(FALLBACK_SCHEMA).fetch_one(&mut *conn).await?;
    ensure!(triggers == 0, "unqualified fallback trigger");
    let actual = pg::discover_schema(conn, FALLBACK_SCHEMA, &names).await?;
    ensure!(actual == tables, "fallback schema metadata drift");
    Ok(())
}
async fn apply_classes(
    conn: &mut PgConnection,
    tables: &[TableSchema],
    before: &Tables,
    after: &Tables,
) -> Result<()> {
    require_schema(tables)?;
    ensure!(
        tables.iter().all(|t| t.schema == FALLBACK_SCHEMA),
        "not synthetic fallback"
    );
    for name in NAMES {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
            qualified(FALLBACK_SCHEMA, name)?
        )))
        .execute(&mut *conn)
        .await?;
    }
    require_fallback_inventory(conn, tables).await?;
    no_owned_sequences(conn, tables).await?;
    let actual = read_pg(conn, tables).await?;
    let expected = expected_classes(tables, &actual, before, after)?;
    let order = topological_order(tables)?;
    let table = |name: &str| {
        tables
            .iter()
            .find(|t| t.name == name)
            .context("missing table")
    };
    // Insert/reparent/update parent-first BEFORE deletes. In particular a
    // surviving child may move from deleted parent to newly inserted parent.
    for name in &order {
        let t = table(name)?;
        for (key, row) in &after[name] {
            let old = before[name].get(key);
            if old != Some(row) {
                upsert_classes(conn, t, old, row).await?;
            }
        }
    }
    // Delete child-first. No disabling constraints, triggers, or cascade.
    // Unique/swap/cycle conflicts remain explicit errors, not reordered
    // speculative recovery.
    for name in order.iter().rev() {
        let t = table(name)?;
        for (key, row) in &before[name] {
            if !after[name].contains_key(key) {
                delete_classes(conn, t, row).await?;
            }
        }
    }
    ensure!(
        read_pg(conn, tables).await? == expected,
        "post-reverse typed parity mismatch"
    );
    no_owned_sequences(conn, tables).await?;
    Ok(())
}

#[test]
fn reverse_classes_strict_timestamp_rejects_nonrepresentable_before_normalization() {
    for s in [
        "2026-01-02 03:04:05+00:00",
        "2026-01-02 03:04:05.123456+00:00",
        "2026-01-02 03:04:05.100+00:00",
    ] {
        assert!(strict_stamp(s).is_ok(), "{s}");
    }
    for s in [
        "2026-01-02 03:04:05.123456789+00:00",
        "2026-01-02 03:04:05.1234560001+00:00",
        "2026-01-02 03:04:05.1234560+00:00",
        "2026-01-02 03:04:05+01:00",
        "2026-01-02T03:04:05Z",
        "2026-01-02 03:04:60+00:00",
        "0000-01-02 03:04:05+00:00",
        "infinity",
    ] {
        assert!(strict_stamp(s).is_err(), "{s}");
    }
}
#[test]
fn reverse_classes_bytea_json_preserves_null_empty_binary_and_rejects_bad_hex() {
    let t = TableSchema {
        schema: SOURCE_SCHEMA.into(),
        name: "parents".into(),
        columns: vec![ColumnSchema {
            name: "value".into(),
            data_type: "bytea".into(),
            udt_name: "bytea".into(),
            nullable: true,
            target: TargetKind::Blob,
        }],
        primary_key: vec![],
        uniques: vec![],
        foreign_keys: vec![],
    };
    for (value, expected) in [
        (LogicalValue::Null, Json::Null),
        (LogicalValue::bytes(&[]), json!("\\x")),
        (LogicalValue::bytes(&[0, 128, 255]), json!("\\x0080ff")),
    ] {
        let row = Row::from([("value".into(), value)]);
        assert_eq!(classes_json(&t, &row).unwrap()["value"], expected);
    }
    for value in [
        LogicalValue::BytesHex("0".into()),
        LogicalValue::BytesHex("zz".into()),
        LogicalValue::BytesHex("FF".into()),
        LogicalValue::Text("00ff".into()),
    ] {
        assert!(classes_json(&t, &Row::from([("value".into(), value)])).is_err());
    }
}

async fn setup(conn: &mut PgConnection, schema: &str) -> Result<()> {
    ensure!(
        matches!(schema, SOURCE_SCHEMA | FALLBACK_SCHEMA),
        "wrong fixture schema"
    );
    let q = quote_identifier(schema)?;
    // Fixed generated synthetic schema only. No DROP of existing objects.
    let sql=format!("CREATE SCHEMA {q};
        CREATE TABLE {q}.parents (id bigint PRIMARY KEY, payload bytea NOT NULL, stamp timestamptz NOT NULL);
        CREATE TABLE {q}.children (id bigint PRIMARY KEY, parent_id bigint NOT NULL REFERENCES {q}.parents(id) ON DELETE RESTRICT ON UPDATE RESTRICT, payload bytea, stamp timestamptz NOT NULL);
        CREATE TABLE {q}.receipts (id bigint PRIMARY KEY, parent_id bigint NOT NULL REFERENCES {q}.parents(id) ON DELETE RESTRICT, state text NOT NULL CHECK(state IN ('unknown','confirmed')), telegram_message_id bigint, CHECK((state='unknown' AND telegram_message_id IS NULL) OR (state='confirmed' AND telegram_message_id IS NOT NULL AND telegram_message_id>0)));
        INSERT INTO {q}.parents VALUES (1,decode('aa','hex'),'2026-01-01 00:00:00+00'::timestamptz),(2,decode('00ff','hex'),'2026-01-01 00:00:00.1+00'::timestamptz),(3,decode('','hex'),'2026-01-01 00:00:00+00'::timestamptz);
        INSERT INTO {q}.children VALUES (10,1,decode('0000','hex'),'2026-01-01 00:00:00+00'::timestamptz),(11,1,NULL,'2026-01-01 00:00:00+00'::timestamptz),(12,3,decode('','hex'),'2026-01-01 00:00:00+00'::timestamptz);
        INSERT INTO {q}.receipts VALUES (50,3,'unknown',NULL);");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "fresh dedicated synthetic loopback PG16.14 source/fallback only; no production socket"]
async fn reverse_classes_actual_pg_turso_deletes_bytea_and_precision_gate() -> Result<()> {
    let url = std::env::var("ANATASE_SYNTHETIC_REVERSE_CLASSES_PG_URL")?;
    let port = url
        .strip_prefix("postgres://postgres:synthetic-local-only@127.0.0.1:")
        .and_then(|u| u.strip_suffix("/anatase_reverse_classes_probe"))
        .context("only dedicated synthetic loopback PG")?;
    ensure!(port.parse::<u16>().is_ok(), "invalid fixture port");
    let mut pg = pg::connect_pg(&url).await?;
    let profile:(String,String,String,String,String,String,String,String)=sqlx::query_as("SELECT current_database()::text,current_setting('server_version_num'),current_setting('server_encoding'),datlocprovider::text,datcollate,datctype,datcollversion,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()").fetch_one(&mut pg).await?;
    ensure!(
        profile
            == (
                "anatase_reverse_classes_probe".into(),
                "160014".into(),
                "UTF8".into(),
                "c".into(),
                "en_US.utf8".into(),
                "en_US.utf8".into(),
                "2.36".into(),
                "2.36".into()
            ),
        "PG profile drift"
    );
    let existing:Vec<String>=sqlx::query_scalar("SELECT nspname::text FROM pg_namespace WHERE nspname IN ('reverse_classes_source','reverse_classes_fallback','turso_migration_capture')").fetch_all(&mut pg).await?;
    ensure!(
        existing.is_empty(),
        "fresh fixture database required, never overwrite"
    );
    let mut tx = pg.begin().await?;
    setup(&mut tx, SOURCE_SCHEMA).await?;
    setup(&mut tx, FALLBACK_SCHEMA).await?;
    tx.commit().await?;
    let names = NAMES.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    ensure!(pg::install_capture(&url, SOURCE_SCHEMA, &names).await? == NAMES.len());
    let snapshot = pg::export_snapshot(&url, SOURCE_SCHEMA, &names).await?;
    snapshot.validate_payload()?;
    let schema = &snapshot.header.tables;
    require_schema(schema)?;
    no_owned_sequences(&mut pg, schema).await?;
    let frozen = snapshot_rows(&snapshot)?;
    let fallback = pg::discover_schema(&mut pg, FALLBACK_SCHEMA, &names).await?;
    let mut comparable = fallback.clone();
    for t in &mut comparable {
        t.schema = SOURCE_SCHEMA.into();
    }
    ensure!(
        comparable == *schema,
        "source/fallback schema metadata drift"
    );
    no_owned_sequences(&mut pg, &fallback).await?;
    ensure!(
        read_pg(&mut pg, &fallback).await? == frozen,
        "initial fallback mismatch"
    );

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("classes.db");
    let path = path.to_str().context("fixture path")?;
    let report = import_snapshot(
        &snapshot,
        path,
        &ImportOptions {
            batch_size: 2,
            fail_after_batches: None,
        },
    )
    .await?;
    ensure!(report.rows_imported == 7);
    let mut native = open_target(path, false).await?;
    let before = strict_native(&native.conn, schema).await?;
    ensure!(before == frozen, "actual typed import mismatch");
    let tx = native
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    tx.execute(
        "UPDATE parents SET payload=?,stamp=? WHERE id=2",
        turso::params![vec![0u8, 128, 255], "2026-01-02 03:04:05.123456+00:00"],
    )
    .await?;
    tx.execute(
        "INSERT INTO parents VALUES(?,?,?)",
        turso::params![4i64, Vec::<u8>::new(), "2026-01-02 03:04:05.100+00:00"],
    )
    .await?;
    tx.execute(
        "UPDATE children SET parent_id=4,payload=? WHERE id=11",
        turso::params![vec![0xffu8, 0]],
    )
    .await?;
    tx.execute("UPDATE children SET payload=NULL WHERE id=12", ())
        .await?;
    tx.execute(
        "INSERT INTO children VALUES(?,?,?,?)",
        turso::params![13i64, 4i64, Vec::<u8>::new(), "2026-01-02 03:04:05+00:00"],
    )
    .await?;
    tx.execute("DELETE FROM children WHERE id=10", ()).await?;
    tx.execute("DELETE FROM parents WHERE id=1", ()).await?;
    tx.commit().await?;
    let after = strict_native(&native.conn, schema).await?;
    ensure!(before != after);
    let expected = expected_classes(schema, &frozen, &before, &after)?;
    ensure!(expected == after);
    // Exact receipt fence: deletion and invented positive receipt refused.
    let mut erased = after.clone();
    erased.get_mut("receipts").unwrap().clear();
    assert!(expected_classes(schema, &frozen, &before, &erased).is_err());
    let mut invented = after.clone();
    let receipt = invented
        .get_mut("receipts")
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    receipt.insert("state".into(), LogicalValue::Text("confirmed".into()));
    receipt.insert("telegram_message_id".into(), LogicalValue::Int(123));
    assert!(expected_classes(schema, &frozen, &before, &invented).is_err());

    // Unrepresentable native raw values fail before any PG write; rollback
    // disposable native mutation and keep exact post-checkpoint evidence.
    for raw in [
        "2026-01-02 03:04:05.123456789+00:00",
        "2026-01-02 03:04:05.1234560001+00:00",
    ] {
        let tx = native
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("UPDATE parents SET stamp=? WHERE id=2", (raw,))
            .await?;
        assert!(strict_native(&tx, schema).await.is_err());
        tx.rollback().await?;
        assert_eq!(strict_native(&native.conn, schema).await?, after);
        assert_eq!(read_pg(&mut pg, &fallback).await?, frozen);
    }
    // Wrong delete order fails actual PG FK with SQLSTATE23503.
    let mut tx = pg.begin().await?;
    let err = sqlx::query("DELETE FROM reverse_classes_fallback.parents WHERE id=1")
        .execute(&mut *tx)
        .await
        .unwrap_err();
    ensure!(
        err.as_database_error().and_then(|e| e.code()).as_deref() == Some("23503"),
        "wrong FK negative"
    );
    tx.rollback().await?;
    ensure!(read_pg(&mut pg, &fallback).await? == frozen);

    // All real writes in bounded exclusive transaction; verify abort then
    // commit, exact typed BYTEA/timestamp readback and stale retry rejection.
    let mut tx = pg.begin().await?;
    apply_classes(&mut tx, &fallback, &before, &after).await?;
    tx.rollback().await?;
    ensure!(
        read_pg(&mut pg, &fallback).await? == frozen,
        "abort changed fallback"
    );
    let mut tx = pg.begin().await?;
    apply_classes(&mut tx, &fallback, &before, &after).await?;
    tx.commit().await?;
    ensure!(
        read_pg(&mut pg, &fallback).await? == expected,
        "commit parity"
    );
    let mut tx = pg.begin().await?;
    ensure!(
        apply_classes(&mut tx, &fallback, &before, &after)
            .await
            .is_err(),
        "stale checkpoint accepted"
    );
    tx.rollback().await?;
    ensure!(
        read_pg(&mut pg, &fallback).await? == expected,
        "stale retry changed fallback"
    );
    ensure!(
        read_pg(&mut pg, schema).await? == frozen,
        "original synthetic source changed"
    );
    no_owned_sequences(&mut pg, &fallback).await?;
    ensure!(
        strict_native(&native.conn, schema).await? == after,
        "native post-checkpoint changed"
    );
    Ok(())
}
