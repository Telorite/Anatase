//! Independent disposable-backend test of the existing reverse row writer.
use super::*;

#[tokio::test]
#[ignore = "fresh dedicated synthetic loopback PostgreSQL and embedded Turso only"]
async fn reverse_json_null_preserves_native_value_classes() -> Result<()> {
    let url = std::env::var("ANATASE_SYNTHETIC_REVERSE_JSON_PG_URL")?;
    let port = url
        .strip_prefix("postgres://postgres:synthetic-local-only@127.0.0.1:")
        .and_then(|u| u.strip_suffix("/anatase_reverse_json_probe"))
        .context("only dedicated synthetic loopback PG")?;
    ensure!(port.parse::<u16>().is_ok(), "invalid fixture port");
    let mut pg = pg::connect_pg(&url).await?;
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut pg)
        .await?;
    ensure!(
        database == "anatase_reverse_json_probe",
        "wrong fixture database"
    );
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'reverse_json_probe')",
    )
    .fetch_one(&mut pg)
    .await?;
    ensure!(!exists, "fresh synthetic database required");

    let mut tx = pg.begin().await?;
    sqlx::raw_sql("CREATE SCHEMA reverse_json_probe; CREATE TABLE reverse_json_probe.values_fixture (id bigint PRIMARY KEY, payload jsonb, required_payload jsonb NOT NULL, label text)")
        .execute(&mut *tx).await?;
    let names = vec!["values_fixture".to_owned()];
    let schemas = pg::discover_schema(&mut tx, "reverse_json_probe", &names).await?;
    let table = &schemas[0];
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("native.db");
    let native = open_target(file.to_str().context("native path")?, true).await?;
    native.conn.execute_batch("CREATE TABLE values_fixture(id INTEGER PRIMARY KEY, payload TEXT, required_payload TEXT NOT NULL, label TEXT);").await?;
    let inputs = [
        None,
        Some("null"),
        Some("\"null\""),
        Some("false"),
        Some("0"),
        Some("[null,1]"),
        Some("{\"a\":null}"),
        Some("\"\""),
    ];
    let mut expected = Tables::new();
    let mut rows = Rows::new();
    for (i, input) in inputs.iter().enumerate() {
        let id = (i + 1) as i64;
        let payload = input.map_or(Value::Null, |v| Value::Text(v.to_owned()));
        native
            .conn
            .execute(
                "INSERT INTO values_fixture VALUES (?1,?2,?3,?4)",
                params_from_iter([
                    Value::Integer(id),
                    payload,
                    Value::Text("true".into()),
                    Value::Null,
                ]),
            )
            .await?;
        let row = Row::from([
            ("id".into(), LogicalValue::Int(id)),
            (
                "payload".into(),
                input.map_or(LogicalValue::Null, |v| LogicalValue::Text(v.to_owned())),
            ),
            ("required_payload".into(), LogicalValue::Text("true".into())),
            ("label".into(), LogicalValue::Null),
        ]);
        rows.insert(table.pk_json(&row)?, row);
    }
    expected.insert(table.name.clone(), rows);
    let native_before = read_native(&native.conn, &schemas).await?;
    assert_eq!(native_before, expected, "native input classifications");
    for row in native_before[&table.name].values() {
        write_row(&mut tx, table, None, row).await?;
    }
    assert_eq!(
        read_pg(&mut tx, &schemas).await?,
        expected,
        "reverse insert must distinguish SQL NULL from JSON null"
    );
    // Rotate nullable SQL/JSON null and update a non-nullable column to JSON null.
    for (i, input) in inputs.iter().enumerate() {
        let id = (i + 1) as i64;
        let next = inputs[(i + 1) % inputs.len()];
        let payload = next.map_or(Value::Null, |v| Value::Text(v.to_owned()));
        let required = input.unwrap_or("null");
        native
            .conn
            .execute(
                "UPDATE values_fixture SET payload=?1, required_payload=?2,label=?3 WHERE id=?4",
                params_from_iter([
                    payload,
                    Value::Text(required.to_owned()),
                    Value::Text("changed".into()),
                    Value::Integer(id),
                ]),
            )
            .await?;
        let new = Row::from([
            ("id".into(), LogicalValue::Int(id)),
            (
                "payload".into(),
                next.map_or(LogicalValue::Null, |v| LogicalValue::Text(v.to_owned())),
            ),
            (
                "required_payload".into(),
                LogicalValue::Text(required.to_owned()),
            ),
            ("label".into(), LogicalValue::Text("changed".into())),
        ]);
        let key = table.pk_json(&new)?;
        let old = &native_before[&table.name][&key];
        write_row(&mut tx, table, Some(old), &new).await?;
        expected
            .get_mut(&table.name)
            .context("fixture rows")?
            .insert(key, new);
    }
    assert_eq!(
        read_native(&native.conn, &schemas).await?,
        expected,
        "native updated classifications"
    );
    assert_eq!(
        read_pg(&mut tx, &schemas).await?,
        expected,
        "reverse update must preserve each JSON value class"
    );
    tx.rollback().await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'reverse_json_probe')",
    )
    .fetch_one(&mut pg)
    .await?;
    ensure!(!exists, "fixture rollback did not remove schema");
    Ok(())
}
