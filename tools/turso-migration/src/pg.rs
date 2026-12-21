//! PostgreSQL side of the migration boundary.
//!
//! Capture is an explicit, opt-in trigger change log owned by this tool.
//! It is not a claim that logical-decoding CDC is configured. The snapshot
//! protocol is:
//!
//! 1. verify capture triggers exist for every selected table;
//! 2. take the session advisory lock that capture triggers take
//!    transaction-locally (this waits for any writer transaction that has
//!    already entered a captured table);
//! 3. start a REPEATABLE READ READ ONLY transaction and read the maximum
//!    visible `change_seq` — that is the stable watermark;
//! 4. release the advisory lock and export all selected tables from the
//!    same RR snapshot.
//!
//! Writers that start after step 3 commit changes with `change_seq`
//! greater than the watermark and are delivered by replay. Writers that
//! entered a captured table before the lock was granted have committed
//! or aborted before the snapshot is taken.

use crate::model::{
    compute_rows_sha256, normalize_float_text, normalize_json_for_column, normalize_timestamp_text,
    quote_identifier, validate_identifier, ColumnSchema, ForeignKey, LogicalValue, SnapshotData,
    SnapshotHeader, SnapshotRow, TableSchema, TargetKind, CAPTURE_LOCK_KEY, CAPTURE_SCHEMA,
    SNAPSHOT_FORMAT,
};
use anyhow::{bail, Context, Result};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Row};
use std::collections::{BTreeMap, BTreeSet};

pub async fn connect_pg(url: &str) -> Result<PgConnection> {
    let mut conn = PgConnection::connect(url)
        .await
        .context("connect to local PostgreSQL")?;
    sqlx::query("SET TIME ZONE 'UTC'")
        .execute(&mut conn)
        .await
        .context("set PostgreSQL session timezone to UTC")?;
    Ok(conn)
}

fn target_kind(data_type: &str, udt_name: &str) -> TargetKind {
    let dt = data_type.to_ascii_lowercase();
    let udt = udt_name.to_ascii_lowercase();
    match dt.as_str() {
        "boolean" => TargetKind::BooleanAsInteger,
        "bytea" => TargetKind::Blob,
        "smallint" | "integer" | "bigint" => TargetKind::Integer,
        _ if matches!(udt.as_str(), "int2" | "int4" | "int8" | "oid") => TargetKind::Integer,
        _ => TargetKind::Text,
    }
}

pub async fn discover_schema(
    conn: &mut PgConnection,
    schema: &str,
    tables: &[String],
) -> Result<Vec<TableSchema>> {
    validate_identifier(schema, "schema")?;
    for table in tables {
        validate_identifier(table, "table")?;
    }
    if tables.is_empty() {
        bail!("at least one table must be selected");
    }
    let unique_tables: BTreeSet<&str> = tables.iter().map(|s| s.as_str()).collect();
    if unique_tables.len() != tables.len() {
        bail!("duplicate table selection");
    }

    // Columns, in catalog ordinal order.
    let column_rows = sqlx::query(
        "SELECT table_name, column_name, data_type, udt_name, is_nullable, \
                is_generated, ordinal_position \
         FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = ANY($2) \
         ORDER BY table_name, ordinal_position",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("discover PostgreSQL columns")?;

    let mut columns_by_table: BTreeMap<String, Vec<ColumnSchema>> = BTreeMap::new();
    for row in column_rows {
        let table: String = row.try_get(0)?;
        let column: String = row.try_get(1)?;
        let data_type: String = row.try_get(2)?;
        let udt_name: String = row.try_get(3)?;
        let is_nullable: String = row.try_get(4)?;
        let is_generated: String = row.try_get(5)?;
        if is_generated != "NEVER" {
            bail!("generated column {table}.{column} is not supported by this migration slice");
        }
        validate_identifier(&column, "column")?;
        columns_by_table
            .entry(table)
            .or_default()
            .push(ColumnSchema {
                target: target_kind(&data_type, &udt_name),
                name: column,
                data_type,
                udt_name,
                nullable: is_nullable == "YES",
            });
    }
    for table in tables {
        if !columns_by_table.contains_key(table) {
            bail!("selected table {schema}.{table} not found or has no columns");
        }
    }

    // Primary keys (required logical key for upsert/delete).
    let pk_rows = sqlx::query(
        "SELECT kcu.table_name, kcu.column_name \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.constraint_name = kcu.constraint_name \
          AND tc.table_schema = kcu.table_schema \
          AND tc.table_name = kcu.table_name \
         WHERE tc.table_schema = $1 \
           AND tc.constraint_type = 'PRIMARY KEY' \
           AND kcu.table_name = ANY($2) \
         ORDER BY kcu.table_name, kcu.ordinal_position",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("discover PostgreSQL primary keys")?;
    let mut pks: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in pk_rows {
        let table: String = row.try_get(0)?;
        let column: String = row.try_get(1)?;
        pks.entry(table).or_default().push(column);
    }

    // Unique constraints.
    let unique_rows = sqlx::query(
        "SELECT kcu.table_name, tc.constraint_name, kcu.column_name \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.constraint_name = kcu.constraint_name \
          AND tc.table_schema = kcu.table_schema \
          AND tc.table_name = kcu.table_name \
         WHERE tc.table_schema = $1 \
           AND tc.constraint_type = 'UNIQUE' \
           AND kcu.table_name = ANY($2) \
         ORDER BY kcu.table_name, tc.constraint_name, kcu.ordinal_position",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("discover PostgreSQL unique constraints")?;
    let mut uniques: BTreeMap<String, Vec<Vec<String>>> = BTreeMap::new();
    let mut unique_groups: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in unique_rows {
        let table: String = row.try_get(0)?;
        let constraint: String = row.try_get(1)?;
        let column: String = row.try_get(2)?;
        unique_groups
            .entry((table, constraint))
            .or_default()
            .push(column);
    }
    for ((table, _), cols) in unique_groups {
        uniques.entry(table).or_default().push(cols);
    }

    // Foreign keys, grouped by constraint. Referenced tables must be part
    // of the selected set, otherwise the target would lose the reference.
    let fk_rows = sqlx::query(
        "SELECT tc.table_name, tc.constraint_name, kcu.column_name, \
                ccu.table_name, ccu.column_name, rc.delete_rule, rc.update_rule \
         FROM information_schema.table_constraints tc \
         JOIN information_schema.key_column_usage kcu \
           ON tc.constraint_schema = kcu.constraint_schema \
          AND tc.constraint_name = kcu.constraint_name \
          AND tc.table_schema = kcu.table_schema \
          AND tc.table_name = kcu.table_name \
         JOIN information_schema.referential_constraints rc \
           ON tc.constraint_schema = rc.constraint_schema \
          AND tc.constraint_name = rc.constraint_name \
         JOIN information_schema.key_column_usage ccu \
           ON ccu.constraint_schema = rc.unique_constraint_schema \
          AND ccu.constraint_name = rc.unique_constraint_name \
          AND ccu.ordinal_position = kcu.ordinal_position \
         WHERE tc.table_schema = $1 \
           AND tc.constraint_type = 'FOREIGN KEY' \
           AND kcu.table_name = ANY($2) \
         ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("discover PostgreSQL foreign keys")?;
    let mut fk_groups: BTreeMap<(String, String), ForeignKey> = BTreeMap::new();
    for row in fk_rows {
        let table: String = row.try_get(0)?;
        let constraint: String = row.try_get(1)?;
        let column: String = row.try_get(2)?;
        let ref_table: String = row.try_get(3)?;
        let ref_column: String = row.try_get(4)?;
        let delete_rule: String = row.try_get(5)?;
        let update_rule: String = row.try_get(6)?;
        let fk = fk_groups
            .entry((table.clone(), constraint.clone()))
            .or_insert_with(|| ForeignKey {
                name: constraint.clone(),
                columns: vec![],
                ref_table: ref_table.clone(),
                ref_columns: vec![],
                on_delete: delete_rule,
                on_update: update_rule,
            });
        if fk.ref_table != ref_table {
            bail!("inconsistent foreign key {constraint} on {table}");
        }
        fk.columns.push(column);
        fk.ref_columns.push(ref_column);
    }
    let mut fks_by_table: BTreeMap<String, Vec<ForeignKey>> = BTreeMap::new();
    for ((table, _), fk) in fk_groups {
        fks_by_table.entry(table).or_default().push(fk);
    }

    let selected: BTreeSet<String> = tables.iter().cloned().collect();
    let mut out = Vec::with_capacity(tables.len());
    for table in tables {
        let primary_key = pks
            .get(table)
            .cloned()
            .filter(|pk| !pk.is_empty())
            .with_context(|| {
                format!(
                    "selected table {schema}.{table} has no primary key; a logical PK is required"
                )
            })?;
        let foreign_keys = fks_by_table.get(table).cloned().unwrap_or_default();
        for fk in &foreign_keys {
            if fk.ref_table != *table && !selected.contains(&fk.ref_table) {
                bail!(
                    "table {table} references unselected table {}; include it or remove the FK from the migration slice",
                    fk.ref_table
                );
            }
        }
        out.push(TableSchema {
            schema: schema.to_string(),
            name: table.clone(),
            columns: columns_by_table.remove(table).unwrap_or_default(),
            primary_key,
            uniques: uniques.remove(table).unwrap_or_default(),
            foreign_keys,
        });
    }
    Ok(out)
}

pub async fn capture_missing_tables(
    conn: &mut PgConnection,
    schema: &str,
    tables: &[String],
) -> Result<Vec<String>> {
    validate_identifier(schema, "schema")?;
    // Expected PK args come from catalog discovery, not from the caller.
    let discovered = discover_schema(conn, schema, tables).await?;
    let expected_pk: BTreeMap<String, Vec<String>> = discovered
        .iter()
        .map(|t| (t.name.clone(), t.primary_key.clone()))
        .collect();

    let rows = sqlx::query(
        "SELECT c.relname, t.tgenabled::text, t.tgtype::int, \
                p.pronamespace::regnamespace::text, p.proname, encode(t.tgargs, 'hex') \
         FROM pg_trigger t \
         JOIN pg_class c ON c.oid = t.tgrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_proc p ON p.oid = t.tgfoid \
         WHERE NOT t.tgisinternal \
           AND t.tgname = 'turso_migration_capture' \
           AND n.nspname = $1 \
           AND c.relname = ANY($2)",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("check migration capture triggers")?;

    let mut valid: BTreeSet<String> = BTreeSet::new();
    for row in rows {
        let table: String = row.try_get(0)?;
        let enabled: String = row.try_get(1)?;
        let tgtype: i32 = row.try_get(2)?;
        let func_schema: String = row.try_get(3)?;
        let func_name: String = row.try_get(4)?;
        let args_hex: String = row.try_get(5)?;
        // tgtype 29 = ROW(1) | INSERT(4) | DELETE(8) | UPDATE(16), i.e.
        // AFTER row triggers for exactly the captured events. BEFORE (2)
        // and INSTEAD OF (64) bits must be absent; tgtype equality covers it.
        let args_bytes = crate::model::hex_decode(&args_hex)?;
        let args: Vec<String> = args_bytes
            .split(|b| *b == 0)
            .filter(|part| !part.is_empty())
            .map(|part| String::from_utf8(part.to_vec()))
            .collect::<std::result::Result<_, _>>()
            .context("decode capture trigger arguments")?;
        let expected = expected_pk.get(&table).cloned().unwrap_or_default();
        if enabled == "O"
            && tgtype == 29
            && func_schema == CAPTURE_SCHEMA
            && func_name == "capture_change"
            && args == expected
        {
            valid.insert(table);
        }
    }
    Ok(tables
        .iter()
        .filter(|t| !valid.contains(*t))
        .cloned()
        .collect())
}

const CAPTURE_FUNCTION_SQL: &str = r#"
CREATE OR REPLACE FUNCTION turso_migration_capture.capture_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    pk_old jsonb := '{}'::jsonb;
    pk_new jsonb := '{}'::jsonb;
    old_json jsonb := NULL;
    new_json jsonb := NULL;
    col text;
BEGIN
    PERFORM pg_advisory_xact_lock(727271001);
    IF TG_OP = 'DELETE' THEN
        FOREACH col IN ARRAY TG_ARGV LOOP
            pk_old := pk_old || jsonb_build_object(col, (to_jsonb(OLD) -> col));
        END LOOP;
        old_json := to_jsonb(OLD);
    ELSIF TG_OP = 'UPDATE' THEN
        FOREACH col IN ARRAY TG_ARGV LOOP
            pk_old := pk_old || jsonb_build_object(col, (to_jsonb(OLD) -> col));
            pk_new := pk_new || jsonb_build_object(col, (to_jsonb(NEW) -> col));
        END LOOP;
        old_json := to_jsonb(OLD);
        new_json := to_jsonb(NEW);
    ELSIF TG_OP = 'INSERT' THEN
        FOREACH col IN ARRAY TG_ARGV LOOP
            pk_new := pk_new || jsonb_build_object(col, (to_jsonb(NEW) -> col));
        END LOOP;
        new_json := to_jsonb(NEW);
    END IF;

    INSERT INTO turso_migration_capture.change_log (
        table_schema, table_name, operation, pk_old_json, pk_new_json,
        old_row_json, new_row_json, txid
    ) VALUES (
        TG_TABLE_SCHEMA, TG_TABLE_NAME, lower(TG_OP),
        CASE WHEN TG_OP = 'INSERT' THEN NULL ELSE pk_old END,
        CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE pk_new END,
        old_json, new_json, txid_current()
    );

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;
"#;

/// Install the opt-in capture schema, function, and per-table triggers.
/// This mutates only the explicitly targeted local/source database and
/// only migration-owned objects. It does not switch writers.
pub async fn install_capture(url: &str, schema: &str, tables: &[String]) -> Result<usize> {
    let mut conn = connect_pg(url).await?;
    let discovered = discover_schema(&mut conn, schema, tables).await?;
    // Install atomically: triggers become visible only at COMMIT, so a
    // concurrent writer cannot observe a half-installed capture set.
    // (On error the connection drops and PostgreSQL rolls back.)
    sqlx::query("BEGIN")
        .execute(&mut conn)
        .await
        .context("begin capture install transaction")?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS turso_migration_capture")
        .execute(&mut conn)
        .await
        .context("create migration capture schema")?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS turso_migration_capture.change_log (\
            change_seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
            table_schema text NOT NULL, \
            table_name text NOT NULL, \
            operation text NOT NULL CHECK (operation IN ('insert','update','delete')), \
            pk_old_json jsonb, \
            pk_new_json jsonb, \
            old_row_json jsonb, \
            new_row_json jsonb, \
            txid bigint NOT NULL, \
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()\
        )",
    )
    .execute(&mut conn)
    .await
    .context("create migration change log")?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS turso_migration_capture_change_seq_idx \
         ON turso_migration_capture.change_log (change_seq)",
    )
    .execute(&mut conn)
    .await
    .context("create migration change log index")?;
    sqlx::query(CAPTURE_FUNCTION_SQL)
        .execute(&mut conn)
        .await
        .context("install migration capture function")?;

    for table in &discovered {
        let qualified = format!(
            "{}.{}",
            quote_identifier(&table.schema)?,
            quote_identifier(&table.name)?
        );
        // `qualified` and PK args contain only catalog identifiers that
        // passed validate_identifier/quote_identifier above.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TRIGGER IF EXISTS turso_migration_capture ON {qualified}"
        )))
        .execute(&mut conn)
        .await
        .context("replace migration capture trigger")?;
        let mut pk_parts: Vec<String> = Vec::with_capacity(table.primary_key.len());
        for c in &table.primary_key {
            validate_identifier(c, "primary-key column")?;
            pk_parts.push(format!("'{c}'"));
        }
        let pk_args = pk_parts.join(", ");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER turso_migration_capture \
             AFTER INSERT OR UPDATE OR DELETE ON {qualified} \
             FOR EACH ROW EXECUTE FUNCTION turso_migration_capture.capture_change({pk_args})"
        )))
        .execute(&mut conn)
        .await
        .with_context(|| format!("install capture trigger on {}", table.name))?;
    }
    sqlx::query("COMMIT")
        .execute(&mut conn)
        .await
        .context("commit capture install transaction")?;
    Ok(discovered.len())
}

fn logical_from_snapshot_text(col: &ColumnSchema, text: Option<String>) -> Result<LogicalValue> {
    let Some(text) = text else {
        return Ok(LogicalValue::Null);
    };
    match col.target {
        TargetKind::Integer => Ok(LogicalValue::Int(text.parse::<i64>().with_context(
            || format!("column {} value {text:?} is not an integer", col.name),
        )?)),
        TargetKind::BooleanAsInteger => match text.as_str() {
            "true" | "t" | "1" => Ok(LogicalValue::Bool(true)),
            "false" | "f" | "0" => Ok(LogicalValue::Bool(false)),
            _ => bail!(
                "column {} boolean value {text:?} is not recognized",
                col.name
            ),
        },
        TargetKind::Blob => {
            let bytes = crate::model::hex_decode(&text)?;
            Ok(LogicalValue::bytes(&bytes))
        }
        TargetKind::Text => {
            if col.is_json() || col.is_array() {
                let value: serde_json::Value = serde_json::from_str(&text)
                    .with_context(|| format!("column {} JSON value is invalid", col.name))?;
                Ok(LogicalValue::Text(serde_json::to_string(
                    &normalize_json_for_column(col, &value),
                )?))
            } else if col.is_timestamp_like() {
                Ok(LogicalValue::Text(normalize_timestamp_text(&text)))
            } else if col.is_float() {
                Ok(LogicalValue::Text(normalize_float_text(&text)))
            } else {
                Ok(LogicalValue::Text(text))
            }
        }
    }
}

pub fn logical_from_json_value(
    col: &ColumnSchema,
    value: &serde_json::Value,
) -> Result<LogicalValue> {
    if value.is_null() {
        return Ok(LogicalValue::Null);
    }
    match col.target {
        TargetKind::BooleanAsInteger => match value {
            serde_json::Value::Bool(b) => Ok(LogicalValue::Bool(*b)),
            serde_json::Value::String(s) => logical_from_snapshot_text(col, Some(s.clone())),
            _ => bail!("column {} expected boolean in change log", col.name),
        },
        TargetKind::Blob => match value {
            serde_json::Value::String(s) => {
                let bytes = crate::model::hex_decode(s)?;
                Ok(LogicalValue::bytes(&bytes))
            }
            _ => bail!(
                "column {} expected bytea hex string in change log",
                col.name
            ),
        },
        TargetKind::Integer => {
            let text = match value {
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::String(s) => s.clone(),
                _ => bail!("column {} expected integer in change log", col.name),
            };
            Ok(LogicalValue::Int(text.parse::<i64>().with_context(
                || format!("column {} integer value {text:?} is invalid", col.name),
            )?))
        }
        TargetKind::Text => {
            if col.is_json() || col.is_array() {
                Ok(LogicalValue::Text(serde_json::to_string(
                    &normalize_json_for_column(col, value),
                )?))
            } else if col.is_timestamp_like() {
                match value {
                    serde_json::Value::String(s) => {
                        Ok(LogicalValue::Text(normalize_timestamp_text(s)))
                    }
                    _ => bail!(
                        "column {} expected timestamp string in change log",
                        col.name
                    ),
                }
            } else if col.is_float() {
                let text = match value {
                    serde_json::Value::Number(n) => n.to_string(),
                    serde_json::Value::String(s) => s.clone(),
                    _ => bail!("column {} expected float in change log", col.name),
                };
                Ok(LogicalValue::Text(normalize_float_text(&text)))
            } else {
                let text = match value {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Number(n) => n.to_string(),
                    serde_json::Value::Bool(b) => b.to_string(),
                    serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
                        serde_json::to_string(value)?
                    }
                    serde_json::Value::Null => unreachable!("null handled above"),
                };
                Ok(LogicalValue::Text(text))
            }
        }
    }
}

pub fn row_from_json_object(
    table: &TableSchema,
    object: &serde_json::Value,
) -> Result<BTreeMap<String, LogicalValue>> {
    let Some(map) = object.as_object() else {
        bail!("change-log row for {} is not a JSON object", table.name);
    };
    let mut out = BTreeMap::new();
    for col in &table.columns {
        let value = map.get(&col.name).with_context(|| {
            format!(
                "change-log row for {} is missing column {}",
                table.name, col.name
            )
        })?;
        out.insert(col.name.clone(), logical_from_json_value(col, value)?);
    }
    Ok(out)
}

fn snapshot_select_sql(table: &TableSchema) -> Result<String> {
    let mut cols = Vec::with_capacity(table.columns.len());
    for col in &table.columns {
        let q = quote_identifier(&col.name)?;
        let expr = if col.target == TargetKind::Blob {
            format!("encode({q}, 'hex')")
        } else if col.is_array() {
            format!("to_jsonb({q})::text")
        } else {
            format!("{q}::text")
        };
        cols.push(format!("{expr} AS {q}"));
    }
    let order = table
        .primary_key
        .iter()
        .map(|c| quote_identifier(c))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    Ok(format!(
        "SELECT {} FROM {}.{} ORDER BY {order}",
        cols.join(", "),
        quote_identifier(&table.schema)?,
        quote_identifier(&table.name)?
    ))
}

/// Export one consistent snapshot. See the module docs for the lock and
/// watermark protocol. The returned snapshot is in-memory; use
/// `crate::write_snapshot_file` to persist it for resumable import.
pub async fn export_snapshot(url: &str, schema: &str, tables: &[String]) -> Result<SnapshotData> {
    validate_identifier(schema, "schema")?;
    // Capture must exist before any lock/snapshot work.
    {
        let mut conn = connect_pg(url).await?;
        let missing = capture_missing_tables(&mut conn, schema, tables).await?;
        if !missing.is_empty() {
            bail!(
                "migration capture triggers are missing for: {}; run install-capture first",
                missing.join(", ")
            );
        }
    }

    // Session lock holder. Capture triggers take the same key as a
    // transaction-local lock, so acquiring it here waits for writers that
    // already entered captured tables.
    let mut lock_conn = connect_pg(url).await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(CAPTURE_LOCK_KEY)
        .execute(&mut lock_conn)
        .await
        .context("acquire migration capture advisory lock")?;

    let mut snap_conn = match connect_pg(url).await {
        Ok(conn) => conn,
        Err(e) => {
            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(CAPTURE_LOCK_KEY)
                .execute(&mut lock_conn)
                .await;
            return Err(e);
        }
    };

    // Re-verify strictly (enabled/function/args) after acquiring the lock
    // and before establishing the RR snapshot.
    match capture_missing_tables(&mut snap_conn, schema, tables).await {
        Ok(missing) if missing.is_empty() => {}
        Ok(missing) => {
            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(CAPTURE_LOCK_KEY)
                .execute(&mut lock_conn)
                .await;
            bail!(
                "migration capture triggers are missing or invalid for: {}; run install-capture first",
                missing.join(", ")
            );
        }
        Err(e) => {
            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(CAPTURE_LOCK_KEY)
                .execute(&mut lock_conn)
                .await;
            return Err(e);
        }
    }

    let export_result = async {
        sqlx::query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut snap_conn)
            .await
            .context("begin repeatable-read snapshot transaction")?;

        let watermark_row = sqlx::query(
            "SELECT COALESCE(max(change_seq), 0)::bigint, pg_current_wal_lsn()::text \
             FROM turso_migration_capture.change_log \
             WHERE table_schema = $1",
        )
        .bind(schema)
        .fetch_one(&mut snap_conn)
        .await
        .context("read snapshot watermark")?;
        let watermark: i64 = watermark_row.try_get(0)?;
        let wal_lsn: String = watermark_row.try_get(1)?;

        // Release writers as soon as the RR snapshot/watermark are fixed.
        // Later commits get higher change_seq values and are not visible
        // to this RR transaction; replay delivers them.
        let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(CAPTURE_LOCK_KEY)
            .execute(&mut lock_conn)
            .await;

        let discovered = discover_schema(&mut snap_conn, schema, tables).await?;

        let mut rows_by_table = BTreeMap::new();
        for table in &discovered {
            let sql = snapshot_select_sql(table)?;
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut snap_conn)
                .await
                .with_context(|| format!("export snapshot table {}", table.name))?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                // Rebuild by column name using the aliases emitted above.
                let mut values = BTreeMap::new();
                for col in &table.columns {
                    let raw: Option<String> =
                        row.try_get(col.name.as_str()).with_context(|| {
                            format!("read exported column {}.{}", table.name, col.name)
                        })?;
                    values.insert(col.name.clone(), logical_from_snapshot_text(col, raw)?);
                }
                out.push(SnapshotRow {
                    table: table.name.clone(),
                    values,
                });
            }
            rows_by_table.insert(table.name.clone(), out);
        }

        sqlx::query("COMMIT")
            .execute(&mut snap_conn)
            .await
            .context("commit snapshot read transaction")?;

        let snapshot_id =
            crate::model::compute_snapshot_id(schema, watermark, &wal_lsn, &discovered)?;
        let rows_sha256 = compute_rows_sha256(&discovered, &rows_by_table);
        Ok(SnapshotData {
            header: SnapshotHeader {
                format: SNAPSHOT_FORMAT.to_string(),
                snapshot_id,
                source_schema: schema.to_string(),
                watermark_change_seq: watermark,
                wal_lsn,
                rows_sha256,
                tables: discovered,
            },
            rows_by_table,
        })
    }
    .await;

    // Best-effort unlock if the early unlock path was not taken (error path).
    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(CAPTURE_LOCK_KEY)
        .execute(&mut lock_conn)
        .await;
    if export_result.is_err() {
        let _ = sqlx::query("ROLLBACK").execute(&mut snap_conn).await;
    }
    export_result
}

#[derive(Debug, Clone, PartialEq)]
pub struct RawChange {
    pub seq: i64,
    pub table: String,
    pub operation: String,
    pub old_row: Option<serde_json::Value>,
    pub new_row: Option<serde_json::Value>,
}

pub async fn fetch_changes(
    url: &str,
    schema: &str,
    tables: &[String],
    after_seq: i64,
    limit: i64,
) -> Result<Vec<RawChange>> {
    let mut conn = connect_pg(url).await?;
    let rows = sqlx::query(
        "SELECT change_seq, table_name, operation, old_row_json::text, new_row_json::text \
         FROM turso_migration_capture.change_log \
         WHERE table_schema = $1 AND table_name = ANY($2) AND change_seq > $3 \
         ORDER BY change_seq \
         LIMIT $4",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .bind(after_seq)
    .bind(limit.max(1))
    .fetch_all(&mut conn)
    .await
    .context("fetch migration changes")?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let seq: i64 = row.try_get(0)?;
        let table: String = row.try_get(1)?;
        let operation: String = row.try_get(2)?;
        let old_text: Option<String> = row.try_get(3)?;
        let new_text: Option<String> = row.try_get(4)?;
        out.push(RawChange {
            seq,
            table,
            operation,
            old_row: old_text.as_deref().map(serde_json::from_str).transpose()?,
            new_row: new_text.as_deref().map(serde_json::from_str).transpose()?,
        });
    }
    Ok(out)
}
