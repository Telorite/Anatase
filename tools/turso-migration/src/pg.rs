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
    normalize_float_text, normalize_json_for_column, normalize_timestamp_text, quote_identifier,
    validate_identifier, ColumnSchema, ForeignKey, LogicalValue, SnapshotData, SnapshotHeader,
    SnapshotRow, SnapshotRowOrder, TableSchema, TargetKind, CAPTURE_LOCK_KEY, CAPTURE_SCHEMA,
    SNAPSHOT_FORMAT,
};
use crate::turso::post_floor::FilePin;
use anyhow::{bail, Context, Result};
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Row};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufReader, BufWriter, Seek, Write};
use std::path::Path;

pub(crate) mod rules79_source_fence;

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

    // A partition/inheritance child can be targeted directly, bypassing
    // both the parent's statement trigger and its capture-table identity.
    let unsupported: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = ANY($2) \
           AND (c.relkind <> 'r' OR EXISTS (SELECT 1 FROM pg_inherits i \
                WHERE i.inhrelid = c.oid OR i.inhparent = c.oid)) ORDER BY c.relname",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("check selected PostgreSQL relation kinds")?;
    if !unsupported.is_empty() {
        bail!(
            "migration requires ordinary tables without inheritance: {}",
            unsupported.join(", ")
        );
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

// A versioned field in captured row images (not in snapshot records or PK
// objects). Keep old journal bytes/checksums readable; legacy ambiguous
// nullable JSON null is refused rather than reconstructed. The reserved
// name cannot be a source column, including after DDL.
const CAPTURE_V2_SQL_NULLS: &str = "__anatase_capture_v2_sql_nulls";
fn require_capture_row_domain(tables: &[TableSchema]) -> Result<()> {
    for table in tables {
        if table.column(CAPTURE_V2_SQL_NULLS).is_some() {
            bail!(
                "source table {} uses reserved capture row field",
                table.name
            );
        }
    }
    Ok(())
}

pub async fn capture_missing_tables(
    conn: &mut PgConnection,
    schema: &str,
    tables: &[String],
) -> Result<Vec<String>> {
    validate_identifier(schema, "schema")?;
    // Expected PK args come from catalog discovery, not from the caller.
    let discovered = discover_schema(conn, schema, tables).await?;
    require_capture_row_domain(&discovered)?;
    let expected_pk: BTreeMap<String, Vec<String>> = discovered
        .iter()
        .map(|t| (t.name.clone(), t.primary_key.clone()))
        .collect();

    let rows = sqlx::query(
        "SELECT c.relname, t.tgenabled::text, t.tgtype::int, \
                p.pronamespace::regnamespace::text, p.proname, encode(t.tgargs, 'hex'), t.tgname::text \
         FROM pg_trigger t \
         JOIN pg_class c ON c.oid = t.tgrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_proc p ON p.oid = t.tgfoid \
         WHERE NOT t.tgisinternal \
           AND t.tgname IN ('turso_migration_capture', 'turso_migration_reject_truncate') \
           AND n.nspname = $1 \
           AND c.relname = ANY($2)",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("check migration capture triggers")?;

    let mut row_capture = BTreeSet::new();
    let mut truncate_guard = BTreeSet::new();
    for row in rows {
        let table: String = row.try_get(0)?;
        let enabled: String = row.try_get(1)?;
        let tgtype: i32 = row.try_get(2)?;
        let func_schema: String = row.try_get(3)?;
        let func_name: String = row.try_get(4)?;
        let args_hex: String = row.try_get(5)?;
        let name: String = row.try_get(6)?;
        if name == "turso_migration_reject_truncate" {
            // 34 = BEFORE(2) | TRUNCATE(32), statement trigger, ALWAYS.
            if enabled == "A"
                && tgtype == 34
                && func_schema == CAPTURE_SCHEMA
                && func_name == "reject_truncate"
                && args_hex.is_empty()
            {
                truncate_guard.insert(table);
            }
            continue;
        }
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
            row_capture.insert(table);
        }
    }
    Ok(tables
        .iter()
        .filter(|t| !row_capture.contains(*t) || !truncate_guard.contains(*t))
        .cloned()
        .collect())
}

const CAPTURE_FUNCTION_SQL: &str = r#"
CREATE OR REPLACE FUNCTION turso_migration_capture.capture_change()
RETURNS trigger
LANGUAGE plpgsql
SET bytea_output TO 'hex'
AS $$
DECLARE
    pk_old jsonb := '{}'::jsonb;
    pk_new jsonb := '{}'::jsonb;
    old_json jsonb := NULL;
    new_json jsonb := NULL;
    old_sql_nulls jsonb := '[]'::jsonb;
    new_sql_nulls jsonb := '[]'::jsonb;
    sql_null boolean;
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

    -- to_jsonb alone conflates SQL NULL and a top-level JSON null. Inspect
    -- the actual typed composite for every null-valued member. Only these
    -- columns need dynamic SQL; identifiers are quoted by format(%I), the
    -- actual OLD/NEW tuple is a typed bound value, never interpolated.
    IF old_json IS NOT NULL THEN
        IF old_json ? '__anatase_capture_v2_sql_nulls' THEN
            RAISE EXCEPTION 'reserved migration capture row field';
        END IF;
        FOR col IN SELECT key FROM jsonb_each(old_json) WHERE value = 'null'::jsonb ORDER BY key COLLATE "C" LOOP
            EXECUTE format('SELECT ($1::%I.%I).%I IS NULL', TG_TABLE_SCHEMA, TG_TABLE_NAME, col)
                INTO sql_null USING OLD;
            IF sql_null THEN old_sql_nulls := old_sql_nulls || jsonb_build_array(col); END IF;
        END LOOP;
        old_json := old_json || jsonb_build_object('__anatase_capture_v2_sql_nulls', old_sql_nulls);
    END IF;
    IF new_json IS NOT NULL THEN
        IF new_json ? '__anatase_capture_v2_sql_nulls' THEN
            RAISE EXCEPTION 'reserved migration capture row field';
        END IF;
        FOR col IN SELECT key FROM jsonb_each(new_json) WHERE value = 'null'::jsonb ORDER BY key COLLATE "C" LOOP
            EXECUTE format('SELECT ($1::%I.%I).%I IS NULL', TG_TABLE_SCHEMA, TG_TABLE_NAME, col)
                INTO sql_null USING NEW;
            IF sql_null THEN new_sql_nulls := new_sql_nulls || jsonb_build_array(col); END IF;
        END LOOP;
        new_json := new_json || jsonb_build_object('__anatase_capture_v2_sql_nulls', new_sql_nulls);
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

const TRUNCATE_GUARD_SQL: &str = r#"
CREATE OR REPLACE FUNCTION turso_migration_capture.reject_truncate()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'TRUNCATE is unsupported on captured migration table %.%', TG_TABLE_SCHEMA, TG_TABLE_NAME
        USING ERRCODE = '0A000';
END;
$$;
"#;

/// Install the opt-in capture schema, function, and per-table triggers.
/// This mutates only the explicitly targeted local/source database and
/// only migration-owned objects. It does not switch writers.
pub async fn install_capture(url: &str, schema: &str, tables: &[String]) -> Result<usize> {
    let mut conn = connect_pg(url).await?;
    let discovered = discover_schema(&mut conn, schema, tables).await?;
    require_capture_row_domain(&discovered)?;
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
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS turso_migration_capture_txid_seq_idx \
         ON turso_migration_capture.change_log (txid, change_seq)",
    )
    .execute(&mut conn)
    .await
    .context("create migration transaction index")?;
    sqlx::query(CAPTURE_FUNCTION_SQL)
        .execute(&mut conn)
        .await
        .context("install migration capture function")?;

    sqlx::query(TRUNCATE_GUARD_SQL)
        .execute(&mut conn)
        .await
        .context("install TRUNCATE guard function")?;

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
        for sql in [
            format!("DROP TRIGGER IF EXISTS turso_migration_reject_truncate ON {qualified}"),
            format!(
                "CREATE TRIGGER turso_migration_reject_truncate BEFORE TRUNCATE ON {qualified} \
                 FOR EACH STATEMENT EXECUTE FUNCTION turso_migration_capture.reject_truncate()"
            ),
            format!(
                "ALTER TABLE {qualified} ENABLE ALWAYS TRIGGER turso_migration_reject_truncate"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut conn)
                .await
                .with_context(|| format!("install TRUNCATE guard on {}", table.name))?;
        }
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
                // The old escape representation may look like valid hex
                // (e.g. ASCII abcd), so accepting a missing prefix is loss.
                let hex = s.strip_prefix("\\x").context("captured bytea is not PostgreSQL hex; take a fresh snapshot after reinstalling capture")?;
                if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    bail!("invalid captured PostgreSQL hex bytea");
                }
                let bytes = crate::model::hex_decode(hex)?;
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
    if table.column(CAPTURE_V2_SQL_NULLS).is_some() {
        bail!(
            "source table {} uses reserved capture row field",
            table.name
        );
    }
    let sql_nulls = map
        .get(CAPTURE_V2_SQL_NULLS)
        .map(|marker| {
            let values = marker
                .as_array()
                .context("invalid v2 capture SQL NULL marker")?;
            let mut names = BTreeSet::new();
            for value in values {
                let name = value
                    .as_str()
                    .context("invalid v2 capture SQL NULL column")?;
                if !names.insert(name)
                    || table.column(name).is_none()
                    || map.get(name) != Some(&serde_json::Value::Null)
                {
                    bail!("v2 capture SQL NULL marker has duplicate, unknown or non-null column");
                }
            }
            Ok::<_, anyhow::Error>(names)
        })
        .transpose()?;
    let mut out = BTreeMap::new();
    for col in &table.columns {
        let value = map.get(&col.name).with_context(|| {
            format!(
                "change-log row for {} is missing column {}",
                table.name, col.name
            )
        })?;
        let logical = if value.is_null() {
            match &sql_nulls {
                Some(names) if names.contains(col.name.as_str()) => {
                    if !col.nullable {
                        bail!("v2 capture SQL NULL in non-nullable column {}", col.name);
                    }
                    LogicalValue::Null
                }
                Some(_) if col.is_json() => LogicalValue::Text("null".into()),
                Some(_) => bail!(
                    "v2 capture null column {} missing SQL NULL marker",
                    col.name
                ),
                None if col.is_json() && col.nullable => bail!(
                    "legacy capture has ambiguous JSON/SQL NULL in {}; take a fresh snapshot after reinstalling capture",
                    col.name
                ),
                None if col.is_json() => LogicalValue::Text("null".into()),
                None => LogicalValue::Null,
            }
        } else {
            logical_from_json_value(col, value)?
        };
        out.insert(col.name.clone(), logical);
    }
    if map.len() != table.columns.len() + usize::from(sql_nulls.is_some()) {
        bail!("change-log row for {} has unexpected columns", table.name);
    }
    Ok(out)
}

/// Actual application array columns are Rust Vec fields. A PostgreSQL
/// array can encode non-1 lower bounds, multiple dimensions and NULL
/// elements; to_jsonb alone loses lower bounds. Refuse out-of-domain rows
/// in the same RR transaction BEFORE constructing a direct-final snapshot.
/// No source data is returned by this preflight. Existing generic replay
/// does not carry dimensions in its change log; these actual relations
/// remain direct-final only until a lossless array replay contract exists.
pub(crate) async fn validate_actual_source_array_domain(
    conn: &mut PgConnection,
    table: &TableSchema,
) -> Result<()> {
    if table.schema != "public" {
        return Ok(());
    }
    let field = match table.name.as_str() {
        "chat_research_runs" | "llm_generations" => "used_chat_message_ids",
        "post_history_entries" => "entities",
        _ => return Ok(()),
    };
    let column = table
        .column(field)
        .context("missing actual source array field")?;
    if !column.is_array() {
        bail!(
            "actual source array type drift for {}.{}",
            table.name,
            field
        );
    }
    let name = quote_identifier(field)?;
    let table_sql = format!(
        "{}.{}",
        quote_identifier(&table.schema)?,
        quote_identifier(&table.name)?
    );
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM {table_sql} WHERE CASE          WHEN {name} IS NULL OR cardinality({name})=0 THEN false          WHEN array_ndims({name})<>1 OR array_lower({name},1)<>1 THEN true          ELSE array_position({name},NULL) IS NOT NULL END)"
    );
    let incompatible: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(conn)
        .await?;
    if incompatible {
        bail!(
            "unsupported source array shape or NULL element in {}.{}",
            table.name,
            field
        );
    }
    Ok(())
}

fn snapshot_projection(table: &TableSchema) -> Result<String> {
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
    Ok(cols.join(", "))
}

pub(crate) fn snapshot_select_sql(table: &TableSchema, order: SnapshotRowOrder) -> Result<String> {
    let numeric = order == SnapshotRowOrder::IntegerPkNumericV1 && table.has_integer_primary_key();
    let order = table
        .primary_key
        .iter()
        .map(|c| {
            if numeric {
                Ok(format!(
                    "{}.{}",
                    quote_identifier(&table.name)?,
                    quote_identifier(c)?
                ))
            } else {
                quote_identifier(c)
            }
        })
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    Ok(format!(
        "SELECT {} FROM {}.{} ORDER BY {order}",
        snapshot_projection(table)?,
        quote_identifier(&table.schema)?,
        quote_identifier(&table.name)?
    ))
}

/// Same exact projection, with typed lookup for a known non-null primary
/// key. A mixed text/timestamp tuple may sort differently after a restore
/// with different collation; exact key membership avoids assuming that order.
pub(crate) fn fallback_snapshot_select_by_key(table: &TableSchema) -> Result<String> {
    let rel = format!(
        "{}.{}",
        quote_identifier(&table.schema)?,
        quote_identifier(&table.name)?
    );
    let pk = table
        .primary_key
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>>>()?;
    anyhow::ensure!(!pk.is_empty(), "fallback primary key required");
    let inner = pk
        .iter()
        .map(|q| format!("k.{q}"))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!("SELECT {} FROM {rel} WHERE ({})=(SELECT {inner} FROM jsonb_populate_record(NULL::{rel},$1::jsonb) AS k) LIMIT 2",snapshot_projection(table)?,pk.join(", ")))
}

/// Shared typed decode of the snapshot's exact SQL projection. Private to
/// migration crate; never an operator-facing raw-data reader.
pub(crate) fn decode_snapshot_row(
    table: &TableSchema,
    row: &sqlx::postgres::PgRow,
) -> Result<BTreeMap<String, LogicalValue>> {
    table
        .columns
        .iter()
        .map(|col| {
            let text = row.try_get::<Option<String>, _>(col.name.as_str())?;
            Ok((col.name.clone(), logical_from_snapshot_text(col, text)?))
        })
        .collect()
}

/// Export one consistent snapshot into memory for existing API users.
pub async fn export_snapshot(url: &str, schema: &str, tables: &[String]) -> Result<SnapshotData> {
    Ok(export_snapshot_with_selected_watermark(url, schema, tables)
        .await?
        .0)
}

/// The selected journal highwater is read in the exact same RR snapshot as
/// the schema-wide snapshot watermark and rows. No later writer can move it.
pub(crate) async fn export_snapshot_with_selected_watermark(
    url: &str,
    schema: &str,
    tables: &[String],
) -> Result<(SnapshotData, i64)> {
    let mut rows_by_table: BTreeMap<String, Vec<SnapshotRow>> = BTreeMap::new();
    let (header, _, selected_watermark, _) = export_snapshot_rows(
        url,
        schema,
        tables,
        SnapshotRowOrder::Legacy,
        false,
        |table, row| {
            let rows = rows_by_table.entry(table.to_string()).or_default();
            if let Some(row) = row {
                rows.push(row);
            }
            Ok(())
        },
    )
    .await?;
    Ok((
        SnapshotData {
            header,
            rows_by_table,
        },
        selected_watermark,
    ))
}

/// Re-read an exact PostgreSQL snapshot and compute only its header/digest,
/// using the same streaming capture protocol without storing payload rows.
pub(crate) async fn export_snapshot_header(
    url: &str,
    schema: &str,
    tables: &[String],
    order: SnapshotRowOrder,
) -> Result<SnapshotHeader> {
    let (header, _, _, _) =
        export_snapshot_rows(url, schema, tables, order, false, |_, _| Ok(())).await?;
    Ok(header)
}

/// Stream an identical v2 snapshot to a private spool, then atomically publish
/// the header followed by the body only after the source RR transaction succeeds.
/// Memory scales with the largest row and SQLx buffers, not total row count.
pub async fn export_snapshot_to_file(
    url: &str,
    schema: &str,
    tables: &[String],
    path: &str,
) -> Result<(SnapshotHeader, usize)> {
    Ok(export_snapshot_to_file_with_order(
        url,
        schema,
        tables,
        path,
        SnapshotRowOrder::Legacy,
        false,
    )
    .await?
    .0)
}

/// Explicit numeric integer-PK ordering, bound to the snapshot ID.
/// Non-integer or mixed primary keys retain the legacy ordering.
pub async fn export_snapshot_to_file_ordered(
    url: &str,
    schema: &str,
    tables: &[String],
    path: &str,
) -> Result<(SnapshotHeader, usize)> {
    Ok(export_snapshot_to_file_with_order(
        url,
        schema,
        tables,
        path,
        SnapshotRowOrder::IntegerPkNumericV1,
        false,
    )
    .await?
    .0)
}

/// The independently stored source scope observed in the exact captured
/// PostgreSQL snapshot. Historical data only: this is neither permission to
/// serve a chat nor evidence of its current provisioning after that snapshot.
/// The snapshot digest does not cover this separately read metadata; an
/// independent reviewer must pin these facts before using them as evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedSourceScope {
    instance_id: String,
    discussion_chat_id: i64,
    source_channel_id: Option<i64>,
    snapshot_id: String,
    rows_sha256: String,
    watermark_change_seq: i64,
    wal_lsn: String,
    snapshot_file: FilePin,
}
impl CapturedSourceScope {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }
    pub fn discussion_chat_id(&self) -> i64 {
        self.discussion_chat_id
    }
    pub fn source_channel_id(&self) -> Option<i64> {
        self.source_channel_id
    }
    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }
    pub fn rows_sha256(&self) -> &str {
        &self.rows_sha256
    }
    pub fn watermark_change_seq(&self) -> i64 {
        self.watermark_change_seq
    }

    pub fn wal_lsn(&self) -> &str {
        &self.wal_lsn
    }
    pub fn snapshot_file(&self) -> &FilePin {
        &self.snapshot_file
    }

    /// Check association with an independently validated snapshot header.
    /// Not a validation of the scope itself against current configuration.
    pub fn matches_header(&self, header: &SnapshotHeader) -> bool {
        header.source_schema == "public"
            && self.snapshot_id == header.snapshot_id
            && self.rows_sha256 == header.rows_sha256
            && self.watermark_change_seq == header.watermark_change_seq
            && self.wal_lsn == header.wal_lsn
    }
}

/// Same ordinary streamed ordered export, with opt-in read of the singleton
/// scope in its existing RR READ ONLY transaction. Requires the source role
/// already to have SELECT on mcp_private.instance_scope; never grants it.
/// Scope is kept out of the v2 snapshot format and returned separately.
pub async fn export_snapshot_to_file_ordered_with_scope(
    url: &str,
    schema: &str,
    tables: &[String],
    path: &str,
) -> Result<(SnapshotHeader, usize, CapturedSourceScope)> {
    anyhow::ensure!(
        schema == "public",
        "instance scope requires public source schema"
    );
    let ((header, rows), scope) = export_snapshot_to_file_with_order(
        url,
        schema,
        tables,
        path,
        SnapshotRowOrder::IntegerPkNumericV1,
        true,
    )
    .await?;
    Ok((
        header,
        rows,
        scope.context("missing captured instance scope")?,
    ))
}

pub(crate) async fn read_instance_scope(
    conn: &mut PgConnection,
) -> Result<(String, i64, Option<i64>)> {
    // Do not filter by scope_key: a malformed catalogue containing extra
    // keys must not be interpreted as a valid singleton.
    let rows = sqlx::query_as::<_, (bool, String, i64, Option<i64>)>(
        "SELECT scope_key, instance_id, discussion_chat_id, source_channel_id FROM mcp_private.instance_scope LIMIT 2",
    ).fetch_all(conn).await.context("read source instance scope")?;
    let [(key, instance, discussion, channel)] = rows.as_slice() else {
        bail!("source instance scope must be a singleton");
    };
    anyhow::ensure!(
        *key && !instance.trim().is_empty()
            && *discussion != 0
            && channel.is_none_or(|id| id != 0 && id != *discussion),
        "invalid source instance scope"
    );
    Ok((instance.clone(), *discussion, *channel))
}

async fn export_snapshot_to_file_with_order(
    url: &str,
    schema: &str,
    tables: &[String],
    path: &str,
    order: SnapshotRowOrder,
    capture_scope: bool,
) -> Result<((SnapshotHeader, usize), Option<CapturedSourceScope>)> {
    let path = Path::new(path);
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut spool = BufWriter::new(tempfile::tempfile_in(parent)?);
    let (header, rows, _, scope) =
        export_snapshot_rows(url, schema, tables, order, capture_scope, |_, row| {
            if let Some(row) = row {
                serde_json::to_writer(&mut spool, &row)?;
                spool.write_all(b"\n")?;
            }
            Ok(())
        })
        .await?;
    spool.flush()?;
    let mut spool = spool.into_inner()?;
    spool.rewind()?;
    let mut complete = tempfile::NamedTempFile::new_in(parent)?;
    {
        let mut output = BufWriter::new(complete.as_file_mut());
        serde_json::to_writer(&mut output, &header)?;
        output.write_all(b"\n")?;
        std::io::copy(&mut spool, &mut output)?;
        output.flush()?;
    }
    complete.as_file().sync_all()?;
    complete.as_file_mut().rewind()?;
    let checked = crate::validate_streamed_snapshot(BufReader::new(complete.as_file_mut()))?;
    if checked != (header.clone(), rows) {
        bail!("completed spool readback differs from captured snapshot");
    }
    let scope = if let Some((instance_id, discussion_chat_id, source_channel_id)) = scope {
        let file = complete.as_file_mut();
        file.rewind()?;
        let snapshot_file =
            crate::turso::post_floor::pin_opened_file(file, file.metadata()?.len())?;
        Some(CapturedSourceScope {
            instance_id,
            discussion_chat_id,
            source_channel_id,
            snapshot_id: header.snapshot_id.clone(),
            rows_sha256: header.rows_sha256.clone(),
            watermark_change_seq: header.watermark_change_seq,
            wal_lsn: header.wal_lsn.clone(),
            snapshot_file,
        })
    } else {
        None
    };
    complete
        .persist(path)
        .context("publish complete snapshot")?;
    Ok(((header, rows), scope))
}

/// Shared capture lock / RR protocol and streaming digest. The sink is called
/// once per table with None (including empty tables), then once per row.
async fn export_snapshot_rows(
    url: &str,
    schema: &str,
    tables: &[String],
    order: SnapshotRowOrder,
    capture_scope: bool,
    mut sink: impl FnMut(&str, Option<SnapshotRow>) -> Result<()>,
) -> Result<(
    SnapshotHeader,
    usize,
    i64,
    Option<(String, i64, Option<i64>)>,
)> {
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
            "SELECT COALESCE(max(change_seq), 0)::bigint, pg_current_wal_lsn()::text, \
                    COALESCE(max(change_seq) FILTER (WHERE table_name = ANY($2)), 0)::bigint \
             FROM turso_migration_capture.change_log \
             WHERE table_schema = $1",
        )
        .bind(schema)
        .bind(tables.to_vec())
        .fetch_one(&mut snap_conn)
        .await
        .context("read snapshot watermark")?;
        let watermark: i64 = watermark_row.try_get(0)?;
        let wal_lsn: String = watermark_row.try_get(1)?;
        let selected_watermark: i64 = watermark_row.try_get(2)?;
        if selected_watermark < 0 || selected_watermark > watermark {
            bail!("invalid selected source journal watermark");
        }

        // Release writers as soon as the RR snapshot/watermark are fixed.
        // Later commits get higher change_seq values and are not visible
        // to this RR transaction; replay delivers them.
        let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(CAPTURE_LOCK_KEY)
            .execute(&mut lock_conn)
            .await;

        let scope = if capture_scope {
            Some(read_instance_scope(&mut snap_conn).await?)
        } else {
            None
        };
        let discovered = discover_schema(&mut snap_conn, schema, tables).await?;

        let mut digest = Sha256::new();
        let mut count = 0usize;
        for table in &discovered {
            validate_actual_source_array_domain(&mut snap_conn, table).await?;
            digest.update(table.name.as_bytes());
            digest.update(b"\0");
            sink(&table.name, None)?;
            let sql = snapshot_select_sql(table, order)?;
            let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch(&mut snap_conn);
            while let Some(row) = rows
                .try_next()
                .await
                .with_context(|| format!("export snapshot table {}", table.name))?
            {
                let values = decode_snapshot_row(table, &row)?;
                digest.update(serde_json::to_vec(&values)?);
                digest.update(b"\0");
                sink(
                    &table.name,
                    Some(SnapshotRow {
                        table: table.name.clone(),
                        values,
                    }),
                )?;
                count = count
                    .checked_add(1)
                    .context("snapshot row count overflow")?;
            }
        }

        sqlx::query("COMMIT")
            .execute(&mut snap_conn)
            .await
            .context("commit snapshot read transaction")?;

        let snapshot_id = crate::model::compute_snapshot_id_with_order(
            schema,
            watermark,
            &wal_lsn,
            &discovered,
            order,
        )?;
        let rows_sha256 = crate::model::hex_encode(&digest.finalize());
        Ok((
            SnapshotHeader {
                format: SNAPSHOT_FORMAT.to_string(),
                row_order: order,
                snapshot_id,
                source_schema: schema.to_string(),
                watermark_change_seq: watermark,
                wal_lsn,
                rows_sha256,
                tables: discovered,
            },
            count,
            selected_watermark,
            scope,
        ))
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
    pub txid: i64,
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
    fetch_changes_on(&mut conn, schema, tables, after_seq, limit).await
}

pub(crate) async fn fetch_changes_on(
    conn: &mut PgConnection,
    schema: &str,
    tables: &[String],
    after_seq: i64,
    limit: i64,
) -> Result<Vec<RawChange>> {
    let rows = sqlx::query(
        "SELECT change_seq, table_name, operation, old_row_json::text, new_row_json::text, txid \
         FROM turso_migration_capture.change_log \
         WHERE table_schema = $1 AND table_name = ANY($2) AND change_seq > $3 \
         ORDER BY change_seq \
         LIMIT $4",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .bind(after_seq)
    .bind(limit.max(1))
    .fetch_all(conn)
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
            txid: row.try_get(5)?,
            table,
            operation,
            old_row: old_text.as_deref().map(serde_json::from_str).transpose()?,
            new_row: new_text.as_deref().map(serde_json::from_str).transpose()?,
        });
    }
    Ok(out)
}

pub(crate) async fn source_tx_has_later_change(
    conn: &mut PgConnection,
    schema: &str,
    tables: &[String],
    txid: i64,
    seq: i64,
) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM turso_migration_capture.change_log \
         WHERE txid = $1 AND change_seq > $2 AND table_schema = $3 AND table_name = ANY($4))",
    )
    .bind(txid)
    .bind(seq)
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_one(conn)
    .await
    .context("verify final source transaction row")
}

#[cfg(test)]
pub(crate) async fn recovery_read_rows_on(
    conn: &mut PgConnection,
    table: &TableSchema,
) -> Result<BTreeMap<String, BTreeMap<String, LogicalValue>>> {
    validate_actual_source_array_domain(conn, table).await?;
    let sql = snapshot_select_sql(table, SnapshotRowOrder::Legacy)?;
    let mut found = BTreeMap::new();
    for row in sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_all(conn)
        .await?
    {
        let values = decode_snapshot_row(table, &row)?;
        anyhow::ensure!(
            found.insert(table.pk_json(&values)?, values).is_none(),
            "duplicate PG key"
        );
    }
    Ok(found)
}

#[cfg(test)]
mod replay_row_tests {
    use super::*;
    use serde_json::json;

    fn table() -> TableSchema {
        let column = |name: &str, data_type: &str, target, nullable| ColumnSchema {
            name: name.into(),
            data_type: data_type.into(),
            udt_name: data_type.into(),
            target,
            nullable,
        };
        TableSchema {
            schema: "fixture".into(),
            name: "r".into(),
            primary_key: vec!["id".into()],
            columns: vec![
                column("id", "bigint", TargetKind::Integer, false),
                column("j", "jsonb", TargetKind::Text, true),
                column("n", "json", TargetKind::Text, false),
                column("b", "bytea", TargetKind::Blob, true),
            ],
            uniques: vec![],
            foreign_keys: vec![],
        }
    }

    #[test]
    fn row_capture_v2_distinguishes_top_level_json_and_sql_null() {
        let t = table();
        let json_null = row_from_json_object(
            &t,
            &json!({"id":1,"j":null,"n":null,"b":null,"__anatase_capture_v2_sql_nulls":["b"]}),
        )
        .unwrap();
        assert_eq!(json_null["j"], LogicalValue::Text("null".into()));
        assert_eq!(json_null["n"], LogicalValue::Text("null".into()));
        assert_eq!(json_null["b"], LogicalValue::Null);
        let sql_null = row_from_json_object(
            &t,
            &json!({"id":1,"j":null,"n":null,"b":null,"__anatase_capture_v2_sql_nulls":["b","j"]}),
        )
        .unwrap();
        assert_eq!(sql_null["j"], LogicalValue::Null);
        assert!(row_from_json_object(&t, &json!({"id":1,"j":null,"n":null,"b":null})).is_err());
        let legacy =
            row_from_json_object(&t, &json!({"id":1,"j":"null","n":null,"b":"\\x6162"})).unwrap();
        assert_eq!(legacy["j"], LogicalValue::Text("\"null\"".into()));
        assert_eq!(legacy["n"], LogicalValue::Text("null".into()));
        assert_eq!(legacy["b"], LogicalValue::bytes(b"ab"));
    }

    #[test]
    fn row_capture_v2_rejects_bad_markers_and_missing_or_extra_fields() {
        let t = table();
        for marker in [
            json!(["b", "b"]),
            json!(["x"]),
            json!(["id"]),
            json!(["n"]),
            json!([]),
            json!(false),
        ] {
            assert!(row_from_json_object(
                &t,
                &json!({"id":1,"j":null,"n":null,"b":null,"__anatase_capture_v2_sql_nulls":marker})
            )
            .is_err());
        }
        assert!(row_from_json_object(
            &t,
            &json!({"id":1,"j":{},"n":null,"__anatase_capture_v2_sql_nulls":[]})
        )
        .is_err());
        assert!(row_from_json_object(&t,&json!({"id":1,"j":{},"n":null,"b":null,"extra":"lost","__anatase_capture_v2_sql_nulls":["b"]})).is_err());
    }

    #[test]
    fn captured_bytea_requires_exact_postgres_hex_and_all_bytes_roundtrip() {
        let t = table();
        let col = t.column("b").unwrap();
        let expected = (0..=255).collect::<Vec<u8>>();
        let hex = crate::model::hex_encode(&expected);
        assert_eq!(
            logical_from_json_value(col, &json!(format!("\\x{hex}"))).unwrap(),
            LogicalValue::bytes(&expected)
        );
        assert_eq!(
            logical_from_json_value(col, &json!("\\x")).unwrap(),
            LogicalValue::bytes(&[])
        );
        for bad in ["abcd", "", "\\x+1", "\\x0", "\\x\\x00", "\\xGG", "\\\\x12"] {
            assert!(
                logical_from_json_value(col, &json!(bad)).is_err(),
                "accepted {bad:?}"
            );
        }
        assert!(crate::model::hex_decode("+1").is_err());
        assert_eq!(
            logical_from_snapshot_text(col, Some(hex)).unwrap(),
            LogicalValue::bytes(&expected)
        );
    }
}

#[cfg(all(test, unix))]
mod source_scope_capture_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    #[ignore = "requires dedicated local synthetic PostgreSQL scope fixture"]
    async fn captured_source_scope_exact_snapshot_and_rejection() -> Result<()> {
        let url = std::env::var("ANATASE_SYNTHETIC_SCOPE_PG_URL")?;
        let options: sqlx::postgres::PgConnectOptions = url.parse()?;
        anyhow::ensure!(
            options.get_host() == "127.0.0.1"
                && options.get_database() == Some("synthetic_scope_capture"),
            "dedicated local synthetic scope fixture required"
        );
        let mut conn = connect_pg(&url).await?;
        let database: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&mut conn)
            .await?;
        anyhow::ensure!(
            database == "synthetic_scope_capture",
            "wrong synthetic scope database"
        );
        sqlx::raw_sql("CREATE TABLE public.scope_capture_fixture(id bigint PRIMARY KEY, label text NOT NULL); INSERT INTO public.scope_capture_fixture VALUES(1,'synthetic'); CREATE SCHEMA mcp_private;").execute(&mut conn).await?;
        let tables = vec!["scope_capture_fixture".to_owned()];
        install_capture(&url, "public", &tables).await?;
        sqlx::query("INSERT INTO public.scope_capture_fixture VALUES (2,'synthetic 2')")
            .execute(&mut conn)
            .await?;
        let temp = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let ordinary = temp.path().join("ordinary.jsonl");
        let scoped = temp.path().join("scoped.jsonl");
        let ordinary = ordinary.to_str().context("ordinary fixture path")?;
        let scoped_path = scoped.to_str().context("scoped fixture path")?;
        let ordinary_result =
            export_snapshot_to_file_ordered(&url, "public", &tables, ordinary).await?;
        assert_eq!(ordinary_result.1, 2);
        assert!(
            export_snapshot_to_file_ordered_with_scope(&url, "public", &tables, scoped_path)
                .await
                .is_err()
        );
        assert!(!scoped.exists());
        // Deliberately omit the singleton check constraint here so negative
        // cases exercise the exporter, not merely PostgreSQL DDL checks.
        sqlx::raw_sql("CREATE TABLE mcp_private.instance_scope(scope_key boolean NOT NULL, instance_id text NOT NULL, discussion_chat_id bigint NOT NULL, source_channel_id bigint);").execute(&mut conn).await?;
        for insert in [
            None,
            Some("INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic',-10,NULL),(false,'other',-20,NULL)"),
            Some("INSERT INTO mcp_private.instance_scope VALUES(false,'synthetic',-10,NULL)"),
            Some("INSERT INTO mcp_private.instance_scope VALUES(true,'  ',-10,NULL)"),
            Some("INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic',0,NULL)"),
            Some("INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic',-10,-10)"),
            Some("INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic',-10,0)"),
        ] {
            sqlx::query("DELETE FROM mcp_private.instance_scope").execute(&mut conn).await?;
            if let Some(insert) = insert { sqlx::query(sqlx::AssertSqlSafe(insert)).execute(&mut conn).await?; }
            assert!(export_snapshot_to_file_ordered_with_scope(&url,"public",&tables,scoped_path).await.is_err());
            assert!(!scoped.exists());
        }
        sqlx::raw_sql("DELETE FROM mcp_private.instance_scope; INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic instance',-10,-11);").execute(&mut conn).await?;
        let (header, rows, fact) =
            export_snapshot_to_file_ordered_with_scope(&url, "public", &tables, scoped_path)
                .await?;
        assert_eq!(
            (
                fact.instance_id(),
                fact.discussion_chat_id(),
                fact.source_channel_id()
            ),
            ("synthetic instance", -10, Some(-11))
        );
        assert_eq!(
            (
                fact.snapshot_id(),
                fact.rows_sha256(),
                fact.watermark_change_seq()
            ),
            (
                header.snapshot_id.as_str(),
                header.rows_sha256.as_str(),
                header.watermark_change_seq
            )
        );
        assert!(fact.watermark_change_seq() > 0);
        assert_eq!(rows, 2);
        let checked =
            crate::validate_streamed_snapshot(BufReader::new(std::fs::File::open(&scoped)?))?;
        assert_eq!((header.clone(), rows), checked);
        assert!(fact.matches_header(&checked.0));
        let scope_artifact = temp.path().join("scope.json");
        crate::turso::post_floor::write_captured_source_scope(&fact, &scope_artifact)?;
        let bytes = std::fs::read(&scope_artifact)?;
        let stored: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(
            stored["snapshot_file"]["sha256"],
            crate::model::hex_encode(&Sha256::digest(std::fs::read(&scoped)?))
        );
        assert_eq!(
            stored["snapshot_file"]["bytes"],
            std::fs::metadata(&scoped)?.len()
        );
        assert_eq!(stored["snapshot_id"], header.snapshot_id);
        assert_eq!(stored["rows_sha256"], header.rows_sha256);
        assert_eq!(stored["watermark_change_seq"], header.watermark_change_seq);
        assert_eq!(stored["wal_lsn"], header.wal_lsn);
        assert_eq!(
            std::fs::metadata(&scope_artifact)?.permissions().mode() & 0o777,
            0o600
        );
        assert!(
            crate::turso::post_floor::write_captured_source_scope(&fact, &scope_artifact).is_err()
        );
        assert_eq!(std::fs::read(&scope_artifact)?, bytes);
        for field in 0..4 {
            let mut changed = header.clone();
            match field {
                0 => changed.snapshot_id.push('x'),
                1 => changed.rows_sha256.push('x'),
                2 => changed.watermark_change_seq += 1,
                _ => changed.source_schema.push('x'),
            }
            assert!(!fact.matches_header(&changed));
        }
        // Existing ordinary exporter still accepts the same source; v2 body
        // is exactly unchanged (header LSN can advance due to scope writes).
        let ordinary_body = std::fs::read_to_string(ordinary)?;
        let scoped_body = std::fs::read_to_string(scoped_path)?;
        assert_eq!(
            ordinary_body.split_once('\n').unwrap().1,
            scoped_body.split_once('\n').unwrap().1
        );
        let first: serde_json::Value = serde_json::from_str(scoped_body.lines().next().unwrap())?;
        assert!(first.get("instance_scope").is_none());
        // A scope reprovision concurrent with capture must not substitute a
        // later scope. Block its SELECT after the RR watermark is fixed,
        // then commit the changed scope before that SELECT can proceed.
        sqlx::raw_sql("BEGIN; LOCK TABLE mcp_private.instance_scope IN ACCESS EXCLUSIVE MODE; UPDATE mcp_private.instance_scope SET discussion_chat_id=-20, source_channel_id=NULL")
            .execute(&mut conn).await?;
        let (task_url, task_tables, task_path) =
            (url.clone(), tables.clone(), scoped_path.to_owned());
        let task = tokio::spawn(async move {
            export_snapshot_to_file_ordered_with_scope(
                &task_url,
                "public",
                &task_tables,
                &task_path,
            )
            .await
        });
        let mut monitor = connect_pg(&url).await?;
        let blocked = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT scope_key, instance_id, discussion_chat_id, source_channel_id FROM mcp_private.instance_scope%')").fetch_one(&mut monitor).await?;
                if blocked { return Ok::<(), sqlx::Error>(()); }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await;
        sqlx::query("COMMIT").execute(&mut conn).await?;
        blocked.context("scope capture did not wait for concurrent reprovision")??;
        let (during_header, _, during) =
            tokio::time::timeout(std::time::Duration::from_secs(5), task).await???;
        assert_eq!(
            (during.discussion_chat_id(), during.source_channel_id()),
            (-10, Some(-11))
        );
        assert!(during.matches_header(&during_header));
        let (next_header, _, next) =
            export_snapshot_to_file_ordered_with_scope(&url, "public", &tables, scoped_path)
                .await?;
        assert_eq!(
            (next.discussion_chat_id(), next.source_channel_id()),
            (-20, None)
        );
        assert_eq!(fact.discussion_chat_id(), -10);
        assert!(!fact.matches_header(&next_header));
        assert_ne!(fact.snapshot_file(), next.snapshot_file());
        let next_artifact = temp.path().join("next-scope.json");
        crate::turso::post_floor::write_captured_source_scope(&next, &next_artifact)?;
        assert_ne!(
            std::fs::read(&scope_artifact)?,
            std::fs::read(&next_artifact)?
        );
        Ok(())
    }
}
