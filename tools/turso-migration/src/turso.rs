//! Turso (embedded) target side: schema creation, resumable snapshot
//! import, change replay with tombstones, and parity audit.
//!
//! PostgreSQL remains the only writer for application data. This module
//! writes only to the local Turso shadow database and only migration-owned
//! namespace tables (`_turso_migration_*`) besides the mirrored tables.

use crate::model::{
    hex_decode, quote_identifier, sha256_hex, ColumnSchema, ForeignKey, LogicalValue, SnapshotData,
    SnapshotHeader, TableSchema, TargetKind,
};
use crate::pg::{export_snapshot, fetch_changes, row_from_json_object, RawChange};
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use turso::{params_from_iter, transaction::TransactionBehavior, Connection, Database, Value};

const META_TABLES_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _turso_migration_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS _turso_migration_batches (
    snapshot_id TEXT NOT NULL,
    batch_no INTEGER NOT NULL,
    table_name TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    checksum TEXT NOT NULL,
    PRIMARY KEY (snapshot_id, batch_no)
);
CREATE TABLE IF NOT EXISTS _turso_migration_applied_changes (
    change_seq INTEGER PRIMARY KEY,
    table_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    pk_json TEXT NOT NULL,
    checksum TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS _turso_migration_tombstones (
    table_name TEXT NOT NULL,
    pk_json TEXT NOT NULL,
    change_seq INTEGER NOT NULL,
    PRIMARY KEY (table_name, pk_json)
);
"#;

struct Target {
    _db: Database,
    conn: Connection,
}

async fn open_target(path: &str, create: bool) -> Result<Target> {
    if !create && !Path::new(path).exists() {
        bail!("Turso database does not exist: {path}");
    }
    let db = turso::Builder::new_local(path)
        .build()
        .await
        .with_context(|| format!("open Turso database {path}"))?;
    let conn = db.connect().context("connect to Turso database")?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA foreign_keys = ON;").await?;
    Ok(Target { _db: db, conn })
}

fn turso_value(col: &ColumnSchema, value: &LogicalValue) -> Result<Value> {
    match value {
        LogicalValue::Null => Ok(Value::Null),
        LogicalValue::Int(v) => {
            if col.target == TargetKind::Integer {
                Ok(Value::Integer(*v))
            } else {
                bail!(
                    "column {} received integer value for non-integer target",
                    col.name
                )
            }
        }
        LogicalValue::Bool(v) => {
            if col.target == TargetKind::BooleanAsInteger {
                Ok(Value::Integer(if *v { 1 } else { 0 }))
            } else {
                bail!(
                    "column {} received boolean value for non-boolean target",
                    col.name
                )
            }
        }
        LogicalValue::Text(s) => {
            if col.target == TargetKind::Text {
                Ok(Value::Text(s.clone()))
            } else {
                bail!(
                    "column {} received text value for non-text target",
                    col.name
                )
            }
        }
        LogicalValue::BytesHex(hex) => {
            if col.target == TargetKind::Blob {
                Ok(Value::Blob(hex_decode(hex)?))
            } else {
                bail!(
                    "column {} received blob value for non-blob target",
                    col.name
                )
            }
        }
    }
}

fn logical_from_turso(col: &ColumnSchema, value: &Value) -> Result<LogicalValue> {
    match value {
        Value::Null => Ok(LogicalValue::Null),
        Value::Integer(v) => match col.target {
            TargetKind::BooleanAsInteger => match *v {
                0 => Ok(LogicalValue::Bool(false)),
                1 => Ok(LogicalValue::Bool(true)),
                other => bail!("column {} boolean integer {other} is invalid", col.name),
            },
            TargetKind::Integer => Ok(LogicalValue::Int(*v)),
            _ => bail!("column {} stored INTEGER for non-integer target", col.name),
        },
        Value::Text(s) => {
            if col.target == TargetKind::Text {
                Ok(LogicalValue::Text(s.clone()))
            } else {
                bail!("column {} stored TEXT for non-text target", col.name)
            }
        }
        Value::Blob(bytes) => {
            if col.target == TargetKind::Blob {
                Ok(LogicalValue::bytes(bytes))
            } else {
                bail!("column {} stored BLOB for non-blob target", col.name)
            }
        }
        Value::Real(v) => {
            if col.target == TargetKind::Text {
                Ok(LogicalValue::Text(crate::model::normalize_float_text(
                    &v.to_string(),
                )))
            } else {
                bail!("column {} stored REAL for non-real target", col.name)
            }
        }
    }
}

fn sqlite_type(target: TargetKind) -> &'static str {
    match target {
        TargetKind::Integer | TargetKind::BooleanAsInteger => "INTEGER",
        TargetKind::Text => "TEXT",
        TargetKind::Blob => "BLOB",
    }
}

fn fk_rule(rule: &str) -> &'static str {
    match rule.to_ascii_uppercase().as_str() {
        "CASCADE" => "CASCADE",
        "SET NULL" => "SET NULL",
        "SET DEFAULT" => "SET DEFAULT",
        "RESTRICT" => "RESTRICT",
        _ => "NO ACTION",
    }
}

fn fk_ddl(fk: &ForeignKey) -> Result<String> {
    let cols = fk
        .columns
        .iter()
        .map(|c| quote_identifier(c))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let ref_cols = fk
        .ref_columns
        .iter()
        .map(|c| quote_identifier(c))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    Ok(format!(
        "FOREIGN KEY ({cols}) REFERENCES {}({ref_cols}) \
         ON DELETE {} ON UPDATE {} DEFERRABLE INITIALLY DEFERRED",
        quote_identifier(&fk.ref_table)?,
        fk_rule(&fk.on_delete),
        fk_rule(&fk.on_update),
    ))
}

fn create_table_ddl(table: &TableSchema) -> Result<String> {
    let pk_set: BTreeSet<&str> = table.primary_key.iter().map(|s| s.as_str()).collect();
    let mut parts: Vec<String> = Vec::new();
    for col in &table.columns {
        let not_null = if !col.nullable || pk_set.contains(col.name.as_str()) {
            " NOT NULL"
        } else {
            ""
        };
        parts.push(format!(
            "{} {}{}",
            quote_identifier(&col.name)?,
            sqlite_type(col.target),
            not_null
        ));
    }
    let pk = table
        .primary_key
        .iter()
        .map(|c| quote_identifier(c))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    parts.push(format!("PRIMARY KEY ({pk})"));
    for uniq in &table.uniques {
        let cols = uniq
            .iter()
            .map(|c| quote_identifier(c))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        parts.push(format!("UNIQUE ({cols})"));
    }
    for fk in &table.foreign_keys {
        parts.push(fk_ddl(fk)?);
    }
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {} ({});",
        quote_identifier(&table.name)?,
        parts.join(", ")
    ))
}

fn target_ddl(header: &SnapshotHeader) -> Result<String> {
    let mut sql = String::from(META_TABLES_SQL);
    for table in &header.tables {
        sql.push_str(&create_table_ddl(table)?);
        sql.push('\n');
        for fk in &table.foreign_keys {
            if let Some(first) = fk.columns.first() {
                let idx_name = format!("idx_{}_{}", table.name, first);
                sql.push_str(&format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {}({});\n",
                    quote_identifier(&idx_name)?,
                    quote_identifier(&table.name)?,
                    quote_identifier(first)?
                ));
            }
        }
    }
    Ok(sql)
}

async fn meta_get(conn: &Connection, key: &str) -> Result<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT value FROM _turso_migration_meta WHERE key = ?1",
            (key,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => match row.get_value(0)? {
            Value::Text(s) => Ok(Some(s)),
            Value::Null => Ok(None),
            other => bail!("migration meta {key} has unexpected value {other:?}"),
        },
        None => Ok(None),
    }
}

async fn meta_set(conn: &Connection, key: &str, value: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO _turso_migration_meta (key, value) VALUES (?1, ?2) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )
    .await?;
    Ok(())
}

async fn init_for_snapshot(target: &Target, header: &SnapshotHeader) -> Result<()> {
    target.conn.execute_batch(META_TABLES_SQL).await?;
    if let Some(existing) = meta_get(&target.conn, "snapshot_id").await? {
        if existing != header.snapshot_id {
            bail!(
                "Turso database already belongs to snapshot {existing}; refusing snapshot {}",
                header.snapshot_id
            );
        }
    }
    // Claim the snapshot in meta before creating target tables, so a
    // crash cannot leave an unclaimed mixed-schema database behind.
    if meta_get(&target.conn, "snapshot_id").await?.is_none() {
        meta_set(&target.conn, "snapshot_id", &header.snapshot_id).await?;
        meta_set(
            &target.conn,
            "snapshot_watermark",
            &header.watermark_change_seq.to_string(),
        )
        .await?;
        meta_set(
            &target.conn,
            "last_change_seq",
            &header.watermark_change_seq.to_string(),
        )
        .await?;
        meta_set(
            &target.conn,
            "snapshot_schema_json",
            &serde_json::to_string(&header.tables)?,
        )
        .await?;
    }
    target.conn.execute_batch(&target_ddl(header)?).await?;
    Ok(())
}

fn upsert_sql(table: &TableSchema) -> Result<String> {
    let cols: Vec<String> = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let placeholders: Vec<String> = (1..=cols.len()).map(|i| format!("?{i}")).collect();
    let pk: Vec<String> = table
        .primary_key
        .iter()
        .map(|c| quote_identifier(c))
        .collect::<Result<Vec<_>>>()?;
    let update_cols: Vec<String> = table
        .columns
        .iter()
        .filter(|c| !table.primary_key.contains(&c.name))
        .map(|c| {
            let q = quote_identifier(&c.name)?;
            Ok(format!("{q} = excluded.{q}"))
        })
        .collect::<Result<Vec<_>>>()?;
    let conflict_action = if update_cols.is_empty() {
        "DO NOTHING".to_string()
    } else {
        format!("DO UPDATE SET {}", update_cols.join(", "))
    };
    Ok(format!(
        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT({}) {conflict_action}",
        quote_identifier(&table.name)?,
        cols.join(", "),
        placeholders.join(", "),
        pk.join(", ")
    ))
}

fn delete_sql(table: &TableSchema) -> Result<String> {
    let conds = table
        .primary_key
        .iter()
        .enumerate()
        .map(|(i, c)| Ok(format!("{} = ?{}", quote_identifier(c)?, i + 1)))
        .collect::<Result<Vec<_>>>()?
        .join(" AND ");
    Ok(format!(
        "DELETE FROM {} WHERE {conds}",
        quote_identifier(&table.name)?
    ))
}

fn row_params(table: &TableSchema, values: &BTreeMap<String, LogicalValue>) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(table.columns.len());
    for col in &table.columns {
        let value = values
            .get(&col.name)
            .with_context(|| format!("row for {} is missing column {}", table.name, col.name))?;
        out.push(turso_value(col, value)?);
    }
    Ok(out)
}

fn pk_params(table: &TableSchema, values: &BTreeMap<String, LogicalValue>) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(table.primary_key.len());
    for pk in &table.primary_key {
        let col = table
            .column(pk)
            .with_context(|| format!("PK column {pk} not in schema for {}", table.name))?;
        let value = values
            .get(pk)
            .with_context(|| format!("row for {} is missing PK column {pk}", table.name))?;
        out.push(turso_value(col, value)?);
    }
    Ok(out)
}

async fn upsert_row(
    conn: &Connection,
    table: &TableSchema,
    values: &BTreeMap<String, LogicalValue>,
) -> Result<()> {
    conn.execute(
        &upsert_sql(table)?,
        params_from_iter(row_params(table, values)?),
    )
    .await?;
    let pk_json = table.pk_json(values)?;
    conn.execute(
        "DELETE FROM _turso_migration_tombstones WHERE table_name = ?1 AND pk_json = ?2",
        (table.name.as_str(), pk_json.as_str()),
    )
    .await?;
    Ok(())
}

async fn delete_row_by_values(
    conn: &Connection,
    table: &TableSchema,
    values: &BTreeMap<String, LogicalValue>,
) -> Result<()> {
    conn.execute(
        &delete_sql(table)?,
        params_from_iter(pk_params(table, values)?),
    )
    .await?;
    Ok(())
}

async fn put_tombstone(
    conn: &Connection,
    table_name: &str,
    pk_json: &str,
    change_seq: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO _turso_migration_tombstones (table_name, pk_json, change_seq) \
         VALUES (?1, ?2, ?3) \
         ON CONFLICT(table_name, pk_json) DO UPDATE SET change_seq = excluded.change_seq",
        (table_name, pk_json, change_seq),
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportOptions {
    pub batch_size: usize,
    pub fail_after_batches: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    pub snapshot_id: String,
    pub batches_seen: usize,
    pub batches_imported: usize,
    pub batches_skipped: usize,
    pub rows_imported: usize,
}

pub async fn import_snapshot(
    snapshot: &SnapshotData,
    turso_path: &str,
    opts: &ImportOptions,
) -> Result<ImportReport> {
    if opts.batch_size == 0 {
        bail!("batch_size must be positive");
    }
    if opts.fail_after_batches == Some(0) {
        bail!("injected interruption before snapshot import batches");
    }
    let mut target = open_target(turso_path, true).await?;
    init_for_snapshot(&target, &snapshot.header).await?;

    let order = crate::model::topological_order(&snapshot.header.tables)?;
    let mut batches: Vec<(String, Vec<crate::model::SnapshotRow>)> = Vec::new();
    for table_name in &order {
        let rows = snapshot
            .rows_by_table
            .get(table_name)
            .cloned()
            .unwrap_or_default();
        // Self-referential tables are imported as one transaction:
        // splitting them by batch_size could commit a child row whose
        // manager row is in a later batch and fail the deferred FK
        // check even though the snapshot as a whole is consistent.
        let self_referencing = snapshot
            .table(table_name)
            .map(|t| t.foreign_keys.iter().any(|fk| fk.ref_table == *table_name))
            .unwrap_or(false);
        if self_referencing {
            if !rows.is_empty() {
                batches.push((table_name.clone(), rows));
            }
        } else {
            for chunk in rows.chunks(opts.batch_size.max(1)) {
                batches.push((table_name.clone(), chunk.to_vec()));
            }
        }
    }

    let mut report = ImportReport {
        snapshot_id: snapshot.header.snapshot_id.clone(),
        batches_seen: batches.len(),
        batches_imported: 0,
        batches_skipped: 0,
        rows_imported: 0,
    };

    for (batch_no, (table_name, rows)) in batches.iter().enumerate() {
        let table = snapshot
            .table(table_name)
            .with_context(|| format!("snapshot table {table_name} missing from header"))?;
        let checksum = snapshot.row_checksum(table_name, rows);

        let mut existing = target
            .conn
            .query(
                "SELECT table_name, row_count, checksum FROM _turso_migration_batches \
             WHERE snapshot_id = ?1 AND batch_no = ?2",
                (snapshot.header.snapshot_id.as_str(), batch_no as i64),
            )
            .await?;
        if let Some(row) = existing.next().await? {
            let recorded_table = match row.get_value(0)? {
                Value::Text(s) => s,
                other => bail!("recorded batch table_name has unexpected value {other:?}"),
            };
            let recorded_count = match row.get_value(1)? {
                Value::Integer(v) => v,
                other => bail!("recorded batch row_count has unexpected value {other:?}"),
            };
            let recorded_checksum = match row.get_value(2)? {
                Value::Text(s) => s,
                other => bail!("recorded batch checksum has unexpected value {other:?}"),
            };
            if recorded_table != *table_name
                || recorded_count != rows.len() as i64
                || recorded_checksum != checksum
            {
                bail!(
                    "recorded batch {batch_no} does not match snapshot table {table_name}; refusing resume"
                );
            }
            report.batches_skipped += 1;
            continue;
        }

        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        for row in rows {
            upsert_row(&tx, table, &row.values).await?;
        }
        tx.execute(
            "INSERT INTO _turso_migration_batches (snapshot_id, batch_no, table_name, row_count, checksum) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            (
                snapshot.header.snapshot_id.as_str(),
                batch_no as i64,
                table_name.as_str(),
                rows.len() as i64,
                checksum.as_str(),
            ),
        )
        .await?;
        tx.commit().await?;

        report.batches_imported += 1;
        report.rows_imported += rows.len();
        if opts.fail_after_batches == Some(report.batches_imported) {
            bail!(
                "injected interruption after {} committed snapshot batches",
                report.batches_imported
            );
        }
    }
    Ok(report)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayOptions {
    pub batch_size: usize,
    pub fail_after_changes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayReport {
    pub from_seq: i64,
    pub to_seq: i64,
    pub changes_applied: usize,
}

async fn apply_change(
    conn: &Connection,
    snapshot: &SnapshotData,
    change: &RawChange,
) -> Result<String> {
    let table = snapshot
        .table(&change.table)
        .with_context(|| format!("change for unselected table {}", change.table))?;
    match change.operation.as_str() {
        "insert" => {
            let new_values = row_from_json_object(
                table,
                change
                    .new_row
                    .as_ref()
                    .context("insert change is missing new row")?,
            )?;
            let pk_json = table.pk_json(&new_values)?;
            upsert_row(conn, table, &new_values).await?;
            Ok(pk_json)
        }
        "update" => {
            let old_values = row_from_json_object(
                table,
                change
                    .old_row
                    .as_ref()
                    .context("update change is missing old row")?,
            )?;
            let new_values = row_from_json_object(
                table,
                change
                    .new_row
                    .as_ref()
                    .context("update change is missing new row")?,
            )?;
            let old_pk = table.pk_json(&old_values)?;
            let new_pk = table.pk_json(&new_values)?;
            if old_pk != new_pk {
                delete_row_by_values(conn, table, &old_values).await?;
                put_tombstone(conn, &table.name, &old_pk, change.seq).await?;
            }
            upsert_row(conn, table, &new_values).await?;
            Ok(new_pk)
        }
        "delete" => {
            let old_values = row_from_json_object(
                table,
                change
                    .old_row
                    .as_ref()
                    .context("delete change is missing old row")?,
            )?;
            let pk_json = table.pk_json(&old_values)?;
            delete_row_by_values(conn, table, &old_values).await?;
            put_tombstone(conn, &table.name, &pk_json, change.seq).await?;
            Ok(pk_json)
        }
        other => bail!("unknown captured operation {other:?}"),
    }
}

/// Count FK violations visible inside the current transaction.
/// `PRAGMA foreign_key_check` is not used here: on this engine it does
/// not report deferred violations from the in-flight transaction, so
/// replay would commit a group that the deferred check then rejects.
/// Explicit anti-joins over the snapshot schema see uncommitted rows.
async fn fk_violation_count(conn: &Connection, snapshot: &SnapshotData) -> Result<usize> {
    let mut total = 0usize;
    for table in &snapshot.header.tables {
        for fk in &table.foreign_keys {
            let join_cond = fk
                .columns
                .iter()
                .zip(&fk.ref_columns)
                .map(|(c, rc)| {
                    Ok(format!(
                        "p.{} = c.{}",
                        quote_identifier(rc)?,
                        quote_identifier(c)?
                    ))
                })
                .collect::<Result<Vec<_>>>()?
                .join(" AND ");
            let not_null = fk
                .columns
                .iter()
                .map(|c| Ok(format!("c.{} IS NOT NULL", quote_identifier(c)?)))
                .collect::<Result<Vec<_>>>()?
                .join(" AND ");
            let first_ref = quote_identifier(&fk.ref_columns[0])?;
            let sql = format!(
                "SELECT count(*) FROM {} c LEFT JOIN {} p ON {join_cond} \
                 WHERE {not_null} AND p.{first_ref} IS NULL",
                quote_identifier(&table.name)?,
                quote_identifier(&fk.ref_table)?
            );
            let mut rows = conn.query(&sql, ()).await?;
            if let Some(row) = rows.next().await? {
                match row.get_value(0)? {
                    Value::Integer(v) if v >= 0 => total += v as usize,
                    other => bail!("FK violation count has unexpected value {other:?}"),
                }
            }
        }
    }
    Ok(total)
}

pub async fn replay_changes(
    pg_url: &str,
    snapshot: &SnapshotData,
    turso_path: &str,
    opts: &ReplayOptions,
) -> Result<ReplayReport> {
    if opts.batch_size == 0 {
        bail!("batch_size must be positive");
    }
    let mut target = open_target(turso_path, false).await?;
    init_for_snapshot(&target, &snapshot.header).await?;
    let from_seq = meta_get(&target.conn, "last_change_seq")
        .await?
        .map(|v| {
            v.parse::<i64>()
                .context("stored last_change_seq is not an integer")
        })
        .transpose()?
        .unwrap_or(snapshot.header.watermark_change_seq);
    let mut last = from_seq;
    let mut applied_total = 0usize;
    let table_names: Vec<String> = snapshot
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();

    // Commit groups adapt to FK consistency instead of blindly splitting
    // every batch_size changes: a parent PK update and its cascaded child
    // updates must land in one Turso transaction, otherwise the deferred
    // FK check at commit wedges replay on the same group forever. The
    // group grows until foreign_key_check is clean (or PG head is
    // reached, which must be consistent for a committed PG state).
    'commit_groups: loop {
        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut applied_in_tx = 0usize;
        let committed: bool = loop {
            let changes = fetch_changes(
                pg_url,
                &snapshot.header.source_schema,
                &table_names,
                last,
                opts.batch_size.min(i64::MAX as usize) as i64,
            )
            .await?;
            if changes.is_empty() {
                if applied_in_tx == 0 {
                    let _ = tx.rollback().await;
                    break 'commit_groups;
                }
                if fk_violation_count(&tx, snapshot).await? == 0 {
                    tx.commit().await?;
                    break true;
                }
                let seq = last;
                let _ = tx.rollback().await;
                bail!(
                    "foreign-key violations remain after applying captured changes through seq {seq}; replay group rolled back"
                );
            }
            for change in &changes {
                let pk_json = apply_change(&tx, snapshot, change).await?;
                let old_json = change
                    .old_row
                    .as_ref()
                    .map(|v| v.to_string())
                    .unwrap_or_default();
                let new_json = change
                    .new_row
                    .as_ref()
                    .map(|v| v.to_string())
                    .unwrap_or_default();
                let seq_text = change.seq.to_string();
                let checksum = sha256_hex(&[
                    seq_text.as_bytes(),
                    change.table.as_bytes(),
                    change.operation.as_bytes(),
                    pk_json.as_bytes(),
                    old_json.as_bytes(),
                    new_json.as_bytes(),
                ]);
                tx.execute(
                    "INSERT INTO _turso_migration_applied_changes (change_seq, table_name, operation, pk_json, checksum) \
                     VALUES (?1, ?2, ?3, ?4, ?5) \
                     ON CONFLICT(change_seq) DO NOTHING",
                    (
                        change.seq,
                        change.table.as_str(),
                        change.operation.as_str(),
                        pk_json.as_str(),
                        checksum.as_str(),
                    ),
                )
                .await?;
                meta_set(&tx, "last_change_seq", &change.seq.to_string()).await?;
                last = change.seq;
                applied_in_tx += 1;
                applied_total += 1;
            }
            if applied_in_tx >= opts.batch_size && fk_violation_count(&tx, snapshot).await? == 0 {
                tx.commit().await?;
                break true;
            }
        };
        if committed {
            if let Some(limit) = opts.fail_after_changes {
                if applied_total >= limit {
                    bail!("injected interruption after {applied_total} applied changes");
                }
            }
        }
    }

    Ok(ReplayReport {
        from_seq,
        to_seq: last,
        changes_applied: applied_total,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAudit {
    pub table: String,
    pub snapshot_rows: usize,
    pub turso_rows: usize,
    pub matched_rows: usize,
    pub missing: Vec<String>,
    pub extra: Vec<String>,
    pub mismatched: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditReport {
    pub ok: bool,
    pub mode: String,
    pub meta_matches: bool,
    pub snapshot_id: String,
    pub watermark: i64,
    pub tables: Vec<TableAudit>,
    pub fk_violations: Vec<String>,
    pub batch_rows_match: bool,
    pub tombstones_absent: bool,
    pub tombstone_count: usize,
}

fn canonical_values(values: &BTreeMap<String, LogicalValue>) -> String {
    serde_json::to_string(values).unwrap_or_else(|_| "\"<unserializable>\"".into())
}

async fn batch_rows_match(target: &Target, snapshot: &SnapshotData) -> Result<bool> {
    let mut rows = target
        .conn
        .query(
            "SELECT table_name, SUM(row_count) FROM _turso_migration_batches \
         WHERE snapshot_id = ?1 GROUP BY table_name",
            (snapshot.header.snapshot_id.as_str(),),
        )
        .await?;
    let mut recorded: BTreeMap<String, i64> = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let table = match row.get_value(0)? {
            Value::Text(s) => s,
            other => bail!("batch table_name has unexpected value {other:?}"),
        };
        let total = match row.get_value(1)? {
            Value::Integer(v) => v,
            Value::Null => 0,
            other => bail!("batch row_count sum has unexpected value {other:?}"),
        };
        recorded.insert(table, total);
    }
    for table in &snapshot.header.tables {
        let expected = snapshot
            .rows_by_table
            .get(&table.name)
            .map(|r| r.len() as i64)
            .unwrap_or(0);
        if recorded.get(&table.name).copied().unwrap_or(0) != expected {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn tombstone_audit(target: &Target, snapshot: &SnapshotData) -> Result<(bool, usize)> {
    let mut rows = target
        .conn
        .query(
            "SELECT table_name, pk_json FROM _turso_migration_tombstones ORDER BY table_name, pk_json",
            (),
        )
        .await?;
    let mut tombstones: Vec<(String, String)> = Vec::new();
    while let Some(row) = rows.next().await? {
        let table = match row.get_value(0)? {
            Value::Text(s) => s,
            other => bail!("tombstone table_name has unexpected value {other:?}"),
        };
        let pk_json = match row.get_value(1)? {
            Value::Text(s) => s,
            other => bail!("tombstone pk_json has unexpected value {other:?}"),
        };
        tombstones.push((table, pk_json));
    }

    let mut ok = true;
    for (table_name, pk_json) in &tombstones {
        let Some(table) = snapshot.table(table_name) else {
            ok = false;
            continue;
        };
        let pk_values: BTreeMap<String, LogicalValue> = serde_json::from_str(pk_json)?;
        let params = pk_params(table, &pk_values)?;
        let sql = format!(
            "SELECT 1 FROM {} WHERE {} LIMIT 1",
            quote_identifier(&table.name)?,
            table
                .primary_key
                .iter()
                .enumerate()
                .map(|(i, c)| Ok(format!("{} = ?{}", quote_identifier(c)?, i + 1)))
                .collect::<Result<Vec<_>>>()?
                .join(" AND ")
        );
        let mut found = target.conn.query(&sql, params_from_iter(params)).await?;
        if found.next().await?.is_some() {
            ok = false;
        }
    }
    Ok((ok, tombstones.len()))
}

/// Compare Turso rows against `snapshot` without mutating the target
/// schema. In snapshot mode the Turso meta snapshot_id must equal the
/// snapshot's id and import batch records must cover its rows. In live
/// mode (post-replay) `expected_meta_snapshot=None` means "any
/// initialized migration database" and batch records are not required;
/// the comparison snapshot is a fresh PG export at head.
async fn audit_inner(
    snapshot: &SnapshotData,
    turso_path: &str,
    mode: &str,
    expected_meta_snapshot: Option<&str>,
    check_batches: bool,
) -> Result<AuditReport> {
    let target = open_target(turso_path, false).await?;
    let meta_snapshot = meta_get(&target.conn, "snapshot_id").await?;
    let meta_matches = match expected_meta_snapshot {
        Some(expected) => meta_snapshot.as_deref() == Some(expected),
        None => meta_snapshot.is_some(),
    };

    // Target table set (excluding migration-owned tables).
    let mut master = target
        .conn
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_turso_migration_%'",
            (),
        )
        .await?;
    let mut target_tables: BTreeSet<String> = BTreeSet::new();
    while let Some(row) = master.next().await? {
        if let Value::Text(s) = row.get_value(0)? {
            target_tables.insert(s);
        }
    }
    let expected_tables: BTreeSet<String> = snapshot
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let table_set_ok = target_tables == expected_tables;

    let mut table_audits = Vec::new();
    for table in &snapshot.header.tables {
        let snapshot_rows = snapshot
            .rows_by_table
            .get(&table.name)
            .cloned()
            .unwrap_or_default();
        let mut snapshot_map: BTreeMap<String, String> = BTreeMap::new();
        for row in &snapshot_rows {
            snapshot_map.insert(table.pk_json(&row.values)?, canonical_values(&row.values));
        }

        let select_cols = table
            .columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let order = table
            .primary_key
            .iter()
            .map(|c| quote_identifier(c))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let sql = format!(
            "SELECT {select_cols} FROM {} ORDER BY {order}",
            quote_identifier(&table.name)?
        );
        let mut rows = target.conn.query(&sql, ()).await?;
        let mut turso_map: BTreeMap<String, String> = BTreeMap::new();
        while let Some(row) = rows.next().await? {
            let mut values = BTreeMap::new();
            for (idx, col) in table.columns.iter().enumerate() {
                values.insert(
                    col.name.clone(),
                    logical_from_turso(col, &row.get_value(idx)?)?,
                );
            }
            turso_map.insert(table.pk_json(&values)?, canonical_values(&values));
        }

        let mut matched = 0usize;
        let mut mismatched = Vec::new();
        for (pk, svals) in &snapshot_map {
            match turso_map.get(pk) {
                Some(tvals) if tvals == svals => matched += 1,
                Some(_) => mismatched.push(pk.clone()),
                None => {}
            }
        }
        let missing: Vec<String> = snapshot_map
            .keys()
            .filter(|pk| !turso_map.contains_key(*pk))
            .take(10)
            .cloned()
            .collect();
        let extra: Vec<String> = turso_map
            .keys()
            .filter(|pk| !snapshot_map.contains_key(*pk))
            .take(10)
            .cloned()
            .collect();
        let mismatched_truncated: Vec<String> = mismatched.into_iter().take(10).collect();

        table_audits.push(TableAudit {
            table: table.name.clone(),
            snapshot_rows: snapshot_map.len(),
            turso_rows: turso_map.len(),
            matched_rows: matched,
            missing,
            extra,
            mismatched: mismatched_truncated,
        });
    }

    let mut fk_rows = target.conn.query("PRAGMA foreign_key_check", ()).await?;
    let mut fk_violations = Vec::new();
    while let Some(row) = fk_rows.next().await? {
        let mut fields = Vec::new();
        for idx in 0..4 {
            fields.push(format!("{:?}", row.get_value(idx)?));
        }
        fk_violations.push(fields.join(":"));
        if fk_violations.len() >= 20 {
            break;
        }
    }

    let batches_ok =
        !check_batches || (meta_matches && batch_rows_match(&target, snapshot).await?);
    let (tombstones_ok, tombstone_count) = tombstone_audit(&target, snapshot).await?;
    let rows_ok = table_audits.iter().all(|a| {
        a.snapshot_rows == a.turso_rows
            && a.matched_rows == a.snapshot_rows
            && a.missing.is_empty()
            && a.extra.is_empty()
            && a.mismatched.is_empty()
    });

    Ok(AuditReport {
        ok: meta_matches
            && table_set_ok
            && rows_ok
            && fk_violations.is_empty()
            && batches_ok
            && tombstones_ok,
        mode: mode.to_string(),
        meta_matches,
        snapshot_id: snapshot.header.snapshot_id.clone(),
        watermark: snapshot.header.watermark_change_seq,
        tables: table_audits,
        fk_violations,
        batch_rows_match: batches_ok,
        tombstones_absent: tombstones_ok,
        tombstone_count,
    })
}

pub async fn audit_snapshot_data(snapshot: &SnapshotData, turso_path: &str) -> Result<AuditReport> {
    audit_inner(
        snapshot,
        turso_path,
        "snapshot",
        Some(snapshot.header.snapshot_id.as_str()),
        true,
    )
    .await
}

/// Audit Turso against a fresh PG snapshot at head. Use after replay;
/// `base_snapshot` supplies the schema/table selection (its watermark
/// is not the comparison point). Requires capture to still be installed
/// so the fresh export can take its watermark.
pub async fn audit_live(
    pg_url: &str,
    base_snapshot: &SnapshotData,
    turso_path: &str,
) -> Result<AuditReport> {
    let table_names: Vec<String> = base_snapshot
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let live = export_snapshot(pg_url, &base_snapshot.header.source_schema, &table_names).await?;
    audit_inner(&live, turso_path, "live", None, false).await
}
