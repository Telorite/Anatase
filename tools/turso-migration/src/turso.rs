//! Turso (embedded) target side: schema creation, resumable snapshot
//! import, change replay with tombstones, and parity audit.
//!
//! PostgreSQL remains the only writer for application data. This module
//! writes only to the local Turso shadow database and only migration-owned
//! namespace tables (`_turso_migration_*`) besides the mirrored tables.

#[cfg(test)]
mod avatar_claim_v2_tests;
mod cascade;
mod fallback_preflight;
pub mod post_floor;
mod reverse_data;
mod runtime_domain;
mod streaming;
pub use streaming::{
    import_native_streamed_snapshot, import_native_streamed_snapshot_domain, NativeImportDomain,
};
pub(crate) use streaming::{verify_native_streamed_direct_final, PreparedSource};

use crate::model::{
    hex_decode, quote_identifier, sha256_hex, ColumnSchema, ForeignKey, LogicalValue, SnapshotData,
    SnapshotHeader, TableSchema, TargetKind, SNAPSHOT_FORMAT,
};
use crate::native_schema::{self, NativeSchemaManifest, NATIVE_META_KEY};
use crate::pg::{
    capture_missing_tables, connect_pg, fetch_changes_on, row_from_json_object,
    source_tx_has_later_change, RawChange,
};
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
    require_target_fk(&conn).await?;
    Ok(Target { _db: db, conn })
}

/// Mode is per connection, not persisted in the database file. Refuse a
/// target write if enabling FK enforcement did not actually take effect.
async fn require_target_fk(conn: &Connection) -> Result<()> {
    let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
    if rows
        .next()
        .await?
        .context("missing target FK mode")?
        .get::<i64>(0)?
        != 1
        || rows.next().await?.is_some()
    {
        bail!("native target requires foreign_keys=ON");
    }
    Ok(())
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

pub(crate) async fn meta_get(conn: &Connection, key: &str) -> Result<Option<String>> {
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

fn require_current_snapshot(header: &SnapshotHeader) -> Result<()> {
    if header.format != SNAPSHOT_FORMAT {
        bail!(
            "unsupported snapshot format {:?}; re-export and import into a fresh shadow",
            header.format
        );
    }
    Ok(())
}

async fn init_for_snapshot(target: &mut Target, header: &SnapshotHeader) -> Result<()> {
    require_current_snapshot(header)?;
    target.conn.execute_batch(META_TABLES_SQL).await?;
    let tx = target
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    if meta_get(&tx, NATIVE_META_KEY).await?.is_some() {
        bail!("native target requires explicit native import mode");
    }
    if let Some(existing) = meta_get(&tx, "snapshot_id").await? {
        if existing != header.snapshot_id
            || meta_get(&tx, "snapshot_rows_sha256").await?.as_deref()
                != Some(header.rows_sha256.as_str())
        {
            bail!(
                "Turso database already belongs to snapshot {existing}; refusing snapshot {} or changed/missing payload checksum",
                header.snapshot_id
            );
        }
    }
    // Claim the snapshot in meta before creating target tables, so a
    // crash cannot leave an unclaimed mixed-schema database behind.
    if meta_get(&tx, "snapshot_id").await?.is_none() {
        meta_set(&tx, "snapshot_id", &header.snapshot_id).await?;
        meta_set(&tx, "snapshot_rows_sha256", &header.rows_sha256).await?;
        meta_set(
            &tx,
            "snapshot_watermark",
            &header.watermark_change_seq.to_string(),
        )
        .await?;
        meta_set(
            &tx,
            "last_change_seq",
            &header.watermark_change_seq.to_string(),
        )
        .await?;
        meta_set(
            &tx,
            "snapshot_schema_json",
            &serde_json::to_string(&header.tables)?,
        )
        .await?;
    }
    tx.commit().await?;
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

fn strict_insert_sql(table: &TableSchema) -> Result<String> {
    let columns = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let placeholders = (1..=columns.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>();
    // OR ABORT overrides any table-level IGNORE/REPLACE conflict policy.
    Ok(format!(
        "INSERT OR ABORT INTO {} ({}) VALUES ({})",
        quote_identifier(&table.name)?,
        columns.join(", "),
        placeholders.join(", ")
    ))
}

async fn insert_row_strict(
    conn: &Connection,
    table: &TableSchema,
    values: &BTreeMap<String, LogicalValue>,
) -> Result<()> {
    let sql = strict_insert_sql(table)?;
    if conn
        .execute(&sql, params_from_iter(row_params(table, values)?))
        .await?
        != 1
    {
        bail!("native insert did not insert exactly one row");
    }
    Ok(())
}

async fn read_table_map(
    conn: &Connection,
    table: &TableSchema,
) -> Result<BTreeMap<String, String>> {
    let cols = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let sql = format!("SELECT {cols} FROM {}", quote_identifier(&table.name)?);
    let mut rows = conn.query(&sql, ()).await?;
    let mut found = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let mut values = BTreeMap::new();
        for (i, col) in table.columns.iter().enumerate() {
            values.insert(
                col.name.clone(),
                logical_from_turso(col, &row.get_value(i)?)?,
            );
        }
        if found
            .insert(table.pk_json(&values)?, canonical_values(&values))
            .is_some()
        {
            bail!("duplicate target primary key during native readback");
        }
    }
    Ok(found)
}

async fn row_at_pk(
    conn: &Connection,
    table: &TableSchema,
    values: &BTreeMap<String, LogicalValue>,
) -> Result<Option<BTreeMap<String, LogicalValue>>> {
    let cols = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let where_clause = table
        .primary_key
        .iter()
        .enumerate()
        .map(|(i, k)| Ok(format!("{}=?{}", quote_identifier(k)?, i + 1)))
        .collect::<Result<Vec<_>>>()?
        .join(" AND ");
    let sql = format!(
        "SELECT {cols} FROM {} WHERE {where_clause}",
        quote_identifier(&table.name)?
    );
    let mut rows = conn
        .query(&sql, params_from_iter(pk_params(table, values)?))
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let mut map = BTreeMap::new();
    for (i, col) in table.columns.iter().enumerate() {
        map.insert(
            col.name.clone(),
            logical_from_turso(col, &row.get_value(i)?)?,
        );
    }
    if rows.next().await?.is_some() {
        bail!("duplicate native primary key")
    }
    Ok(Some(map))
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

type SnapshotBatch = (String, Vec<crate::model::SnapshotRow>);
fn snapshot_batches(snapshot: &SnapshotData, batch_size: usize) -> Result<Vec<SnapshotBatch>> {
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
            for chunk in rows.chunks(batch_size.max(1)) {
                batches.push((table_name.clone(), chunk.to_vec()));
            }
        }
    }

    Ok(batches)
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
    require_current_snapshot(&snapshot.header)?;
    snapshot.validate_payload()?;
    let mut target = open_target(turso_path, true).await?;
    init_for_snapshot(&mut target, &snapshot.header).await?;

    let batches = snapshot_batches(snapshot, opts.batch_size)?;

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
    meta_set(&target.conn, "snapshot_import_complete", SNAPSHOT_FORMAT).await?;
    Ok(report)
}

/// Read and validate the claimed native manifest if this is a native target.
pub(crate) async fn recorded_native_manifest(
    conn: &Connection,
    snapshot: &SnapshotData,
) -> Result<Option<NativeSchemaManifest>> {
    recorded_native_manifest_header(conn, &snapshot.header).await
}

async fn recorded_native_manifest_header(
    conn: &Connection,
    header: &SnapshotHeader,
) -> Result<Option<NativeSchemaManifest>> {
    let Some(json) = meta_get(conn, NATIVE_META_KEY).await? else {
        return Ok(None);
    };
    let manifest: NativeSchemaManifest = serde_json::from_str(&json)?;
    manifest.require_header(header)?;
    if native_schema::validate_current_schema(conn, &manifest).await? != 4 {
        bail!("native target migration metadata incomplete");
    }
    Ok(Some(manifest))
}

async fn native_completed_batches(
    conn: &Connection,
    snapshot: &SnapshotData,
    batches: &[SnapshotBatch],
) -> Result<usize> {
    let mut records=conn.query(
        "SELECT snapshot_id,batch_no,table_name,row_count,checksum FROM _turso_migration_batches ORDER BY batch_no",()
    ).await?;
    let mut n = 0usize;
    while let Some(row) = records.next().await? {
        let (table, rows) = batches.get(n).context("extra native import ledger batch")?;
        if row.get_value(0)? != Value::Text(snapshot.header.snapshot_id.clone())
            || row.get_value(1)? != Value::Integer(n as i64)
            || row.get_value(2)? != Value::Text(table.clone())
            || row.get_value(3)? != Value::Integer(rows.len() as i64)
            || row.get_value(4)? != Value::Text(snapshot.row_checksum(table, rows))
        {
            bail!("native import ledger does not match contiguous snapshot prefix");
        }
        n += 1;
    }
    if meta_get(conn, "snapshot_import_complete").await?.is_some() && n != batches.len() {
        bail!("native complete marker has incomplete ledger");
    }
    Ok(n)
}

async fn verify_native_prefix(
    conn: &Connection,
    snapshot: &SnapshotData,
    batches: &[SnapshotBatch],
    n: usize,
) -> Result<()> {
    let mut expected: BTreeMap<&str, BTreeMap<String, String>> = BTreeMap::new();
    for (name, rows) in &batches[..n] {
        let table = snapshot
            .table(name)
            .context("snapshot batch table missing")?;
        let map = expected.entry(name.as_str()).or_default();
        for row in rows {
            if map
                .insert(table.pk_json(&row.values)?, canonical_values(&row.values))
                .is_some()
            {
                bail!("duplicate source key in native import prefix");
            }
        }
    }
    for table in &snapshot.header.tables {
        let actual = read_table_map(conn, table).await?;
        if actual != expected.remove(table.name.as_str()).unwrap_or_default() {
            bail!(
                "native target rows differ from committed import prefix for {}",
                table.name
            );
        }
    }
    Ok(())
}

pub(crate) async fn verify_native_direct_final(
    conn: &Connection,
    snapshot: &SnapshotData,
) -> Result<()> {
    let size = meta_get(conn, "native_batch_size")
        .await?
        .context("native batch size missing")?
        .parse::<usize>()?;
    if size == 0 {
        bail!("invalid native batch size")
    }
    let batches = snapshot_batches(snapshot, size)?;
    let n = native_completed_batches(conn, snapshot, &batches).await?;
    if n != batches.len() {
        bail!("native final import ledger incomplete")
    }
    verify_native_prefix(conn, snapshot, &batches, n).await?;
    if fk_violation_count(conn, snapshot).await? != 0 {
        bail!("native final snapshot has FK violations")
    }
    Ok(())
}

async fn claim_native_import(
    conn: &mut Connection,
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
    batch_size: usize,
) -> Result<()> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    let meta = native_schema::validate_current_schema(&tx, manifest).await?;
    if meta == 0 {
        native_schema::require_empty_reference(&tx, &header.tables, &manifest.evidence.objects)
            .await?;
        // Only migration-owned metadata DDL, in the same transaction
        // as claiming the target. Native application schema is frozen.
        tx.execute_batch(META_TABLES_SQL).await?;
        meta_set(&tx, NATIVE_META_KEY, &serde_json::to_string(manifest)?).await?;
        meta_set(&tx, "snapshot_id", &header.snapshot_id).await?;
        meta_set(&tx, "snapshot_rows_sha256", &header.rows_sha256).await?;
        meta_set(
            &tx,
            "snapshot_schema_json",
            &serde_json::to_string(&header.tables)?,
        )
        .await?;
        let watermark = header.watermark_change_seq.to_string();
        meta_set(&tx, "snapshot_watermark", &watermark).await?;
        meta_set(&tx, "last_change_seq", &watermark).await?;
        meta_set(&tx, "native_batch_size", &batch_size.to_string()).await?;
    } else {
        if meta != 4
            || recorded_native_manifest_header(&tx, header).await?.as_ref() != Some(manifest)
            || meta_get(&tx, "snapshot_id").await?.as_deref() != Some(header.snapshot_id.as_str())
            || meta_get(&tx, "snapshot_rows_sha256").await?.as_deref()
                != Some(header.rows_sha256.as_str())
            || meta_get(&tx, "native_batch_size").await?.as_deref()
                != Some(batch_size.to_string().as_str())
            || meta_get(&tx, "last_change_seq").await?.as_deref()
                != Some(header.watermark_change_seq.to_string().as_str())
        {
            bail!("native target belongs to another import, batch size or replay checkpoint");
        }
    }
    tx.commit().await?;
    Ok(())
}

/// Insert-only snapshot import into explicitly prebuilt, externally
/// quiesced native schema. The reference manifest is independent of the
/// target. No application DDL is executed and no existing rows overwritten.
pub async fn import_native_snapshot(
    snapshot: &SnapshotData,
    manifest: &NativeSchemaManifest,
    turso_path: &str,
    opts: &ImportOptions,
    target_quiesced: bool,
) -> Result<ImportReport> {
    if !target_quiesced {
        bail!("native import requires externally quiesced target")
    }
    if opts.batch_size == 0 || opts.fail_after_batches == Some(0) {
        bail!("invalid native import batch options")
    }
    snapshot.validate_payload()?;
    manifest.require_source(snapshot)?;
    if manifest.evidence.import_policy.is_some() {
        bail!("manual moderation policy requires explicit streamed direct-final import");
    }
    let batches = snapshot_batches(snapshot, opts.batch_size)?;
    native_schema::require_existing_file(turso_path)?;
    let mut target = open_target(turso_path, false).await?;
    claim_native_import(
        &mut target.conn,
        &snapshot.header,
        manifest,
        opts.batch_size,
    )
    .await?;
    let n = native_completed_batches(&target.conn, snapshot, &batches).await?;
    verify_native_prefix(&target.conn, snapshot, &batches, n).await?;
    let mut report = ImportReport {
        snapshot_id: snapshot.header.snapshot_id.clone(),
        batches_seen: batches.len(),
        batches_imported: 0,
        batches_skipped: n,
        rows_imported: 0,
    };
    for (batch_no, (name, rows)) in batches.iter().enumerate().skip(n) {
        let table = snapshot
            .table(name)
            .context("native snapshot table missing")?;
        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        // Constraint violation rolls back both rows and ledger.
        for row in rows {
            insert_row_strict(&tx, table, &row.values).await?;
        }
        let checksum = snapshot.row_checksum(name, rows);
        tx.execute("INSERT INTO _turso_migration_batches (snapshot_id,batch_no,table_name,row_count,checksum) VALUES (?1,?2,?3,?4,?5)",
            (snapshot.header.snapshot_id.as_str(),batch_no as i64,name.as_str(),rows.len() as i64,checksum.as_str())).await?;
        tx.commit().await?;
        report.batches_imported += 1;
        report.rows_imported += rows.len();
        if opts.fail_after_batches == Some(report.batches_imported) {
            bail!(
                "injected interruption after {} committed native snapshot batches",
                report.batches_imported
            );
        }
    }
    // Completion marker certifies exact imported rows, not just ledger totals.
    let tx = target
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    native_schema::validate_current_schema(&tx, manifest).await?;
    let n = native_completed_batches(&tx, snapshot, &batches).await?;
    if n != batches.len() {
        bail!("native import ledger incomplete")
    }
    verify_native_prefix(&tx, snapshot, &batches, n).await?;
    if fk_violation_count(&tx, snapshot).await? != 0 {
        bail!("native import has FK violations")
    }
    meta_set(&tx, "snapshot_import_complete", SNAPSHOT_FORMAT).await?;
    tx.commit().await?;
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

async fn clear_native_tombstone(
    conn: &Connection,
    table: &TableSchema,
    values: &BTreeMap<String, LogicalValue>,
) -> Result<()> {
    conn.execute(
        "DELETE FROM _turso_migration_tombstones WHERE table_name=?1 AND pk_json=?2",
        (table.name.as_str(), table.pk_json(values)?.as_str()),
    )
    .await?;
    Ok(())
}

async fn update_native_row(
    conn: &Connection,
    table: &TableSchema,
    old: &BTreeMap<String, LogicalValue>,
    new: &BTreeMap<String, LogicalValue>,
) -> Result<()> {
    let set = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| Ok(format!("{}=?{}", quote_identifier(&c.name)?, i + 1)))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let cond = table
        .primary_key
        .iter()
        .enumerate()
        .map(|(i, k)| {
            Ok(format!(
                "{}=?{}",
                quote_identifier(k)?,
                table.columns.len() + i + 1
            ))
        })
        .collect::<Result<Vec<_>>>()?
        .join(" AND ");
    let sql = format!(
        "UPDATE OR ABORT {} SET {set} WHERE {cond}",
        quote_identifier(&table.name)?
    );
    let mut params = row_params(table, new)?;
    params.extend(pk_params(table, old)?);
    if conn.execute(&sql, params_from_iter(params)).await? != 1 {
        bail!("native replay update did not affect exactly one source row");
    }
    Ok(())
}

async fn apply_change(
    conn: &Connection,
    snapshot: &SnapshotData,
    change: &RawChange,
    native: bool,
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
            if native {
                if row_at_pk(conn, table, &new_values).await?.is_some() {
                    bail!("native replay insert collides with existing target row")
                }
                insert_row_strict(conn, table, &new_values).await?;
                clear_native_tombstone(conn, table, &new_values).await?;
            } else {
                upsert_row(conn, table, &new_values).await?;
            }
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
            if native {
                if row_at_pk(conn, table, &old_values).await?.as_ref() != Some(&old_values) {
                    bail!("native replay update before-image differs from target");
                }
                if old_pk != new_pk && row_at_pk(conn, table, &new_values).await?.is_some() {
                    bail!("native replay PK move collides with existing target row");
                }
            }
            if old_pk != new_pk {
                delete_row_by_values(conn, table, &old_values).await?;
                put_tombstone(conn, &table.name, &old_pk, change.seq).await?;
            }
            if native {
                if old_pk != new_pk {
                    insert_row_strict(conn, table, &new_values).await?;
                } else {
                    update_native_row(conn, table, &old_values, &new_values).await?;
                }
                clear_native_tombstone(conn, table, &new_values).await?;
            } else {
                upsert_row(conn, table, &new_values).await?;
            }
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
            if native && row_at_pk(conn, table, &old_values).await?.as_ref() != Some(&old_values) {
                bail!("native replay delete before-image differs from target");
            }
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
    fk_violation_count_for_tables(conn, &snapshot.header.tables).await
}

async fn fk_violation_count_for_tables(conn: &Connection, tables: &[TableSchema]) -> Result<usize> {
    let mut total = 0usize;
    for table in tables {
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
    replay_changes_impl(pg_url, snapshot, turso_path, opts, None, false)
        .await
        .map(|(r, _)| r)
}

pub async fn replay_native_changes(
    pg_url: &str,
    snapshot: &SnapshotData,
    manifest: &NativeSchemaManifest,
    turso_path: &str,
    opts: &ReplayOptions,
    target_quiesced: bool,
) -> Result<ReplayReport> {
    if !target_quiesced {
        bail!("native replay requires externally quiesced target")
    }
    manifest.require_source(snapshot)?;
    native_schema::require_deferred_replay(manifest)?;
    native_schema::require_existing_file(turso_path)?;
    replay_changes_impl(pg_url, snapshot, turso_path, opts, Some(manifest), false)
        .await
        .map(|(r, _)| r)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CascadeReplayReport {
    pub replay: ReplayReport,
    pub native_effects_deduplicated: usize,
}

/// Bounded research oracle only: full-state staging cannot be used for
/// production-scale migration. The dedicated command and hard limits
/// prevent silently selecting this slow path in ordinary native replay.
pub async fn replay_native_cascade_rehearsal(
    pg_url: &str,
    snapshot: &SnapshotData,
    manifest: &NativeSchemaManifest,
    turso_path: &str,
    opts: &ReplayOptions,
    target_quiesced: bool,
) -> Result<CascadeReplayReport> {
    if !target_quiesced {
        bail!("cascade rehearsal requires externally quiesced target")
    }
    manifest.require_source(snapshot)?;
    native_schema::require_deferred_replay(manifest)?;
    native_schema::require_existing_file(turso_path)?;
    let (replay, native_effects_deduplicated) =
        replay_changes_impl(pg_url, snapshot, turso_path, opts, Some(manifest), true).await?;
    Ok(CascadeReplayReport {
        replay,
        native_effects_deduplicated,
    })
}

fn replay_checksum(change: &RawChange, pk_json: &str) -> String {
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
    sha256_hex(&[
        seq_text.as_bytes(),
        change.table.as_bytes(),
        change.operation.as_bytes(),
        pk_json.as_bytes(),
        old_json.as_bytes(),
        new_json.as_bytes(),
    ])
}

async fn record_replayed_change(
    conn: &Connection,
    change: &RawChange,
    pk_json: &str,
    native: bool,
) -> Result<()> {
    let seq_text = change.seq.to_string();
    let checksum = replay_checksum(change, pk_json);
    let sql = if native {
        "INSERT OR ABORT INTO _turso_migration_applied_changes(change_seq,table_name,operation,pk_json,checksum) VALUES(?1,?2,?3,?4,?5)"
    } else {
        "INSERT INTO _turso_migration_applied_changes(change_seq,table_name,operation,pk_json,checksum) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(change_seq) DO NOTHING"
    };
    let affected = conn
        .execute(
            sql,
            (
                change.seq,
                change.table.as_str(),
                change.operation.as_str(),
                pk_json,
                checksum.as_str(),
            ),
        )
        .await?;
    if native && affected != 1 {
        bail!("native replay ledger did not record exactly one source event")
    }
    meta_set(conn, "last_change_seq", &seq_text).await
}

async fn reconstruct_cascade_checkpoint(
    source: &mut sqlx::PgConnection,
    target: &Connection,
    snapshot: &SnapshotData,
    tables: &[String],
    from_seq: i64,
    page_size: i64,
) -> Result<cascade::State> {
    let mut model = cascade::base_state(snapshot)?;
    let mut cursor = snapshot.header.watermark_change_seq;
    let mut replayed = 0usize;
    let mut last_txid = None;
    let mut seen_txids = BTreeSet::new();
    let mut ledger=target.query("SELECT change_seq,table_name,operation,pk_json,checksum FROM _turso_migration_applied_changes ORDER BY change_seq",()).await?;
    while cursor < from_seq {
        let page = fetch_changes_on(
            source,
            &snapshot.header.source_schema,
            tables,
            cursor,
            page_size,
        )
        .await?;
        if page.is_empty() {
            bail!("missing source capture history for bounded cascade checkpoint")
        }
        let previous = cursor;
        for change in page {
            if change.seq > from_seq {
                break;
            }
            if replayed >= cascade::MAX_HISTORY_CHANGES {
                bail!("bounded cascade history reconstruction limit exceeded")
            }
            if last_txid != Some(change.txid) {
                if !seen_txids.insert(change.txid) {
                    bail!("interleaved source history at cascade checkpoint")
                }
                last_txid = Some(change.txid);
            }
            let pk = cascade::advance_model(snapshot, &mut model, &change)?;
            let record = ledger
                .next()
                .await?
                .context("missing target cascade ledger event")?;
            if record.get_value(0)? != Value::Integer(change.seq)
                || record.get_value(1)? != Value::Text(change.table.clone())
                || record.get_value(2)? != Value::Text(change.operation.clone())
                || record.get_value(3)? != Value::Text(pk.clone())
                || record.get_value(4)? != Value::Text(replay_checksum(&change, &pk))
            {
                bail!("target cascade ledger differs from exact source capture history")
            }
            cursor = change.seq;
            replayed += 1;
        }
        if cursor == previous {
            bail!("bounded cascade checkpoint is not a captured source position")
        }
    }
    if cursor != from_seq || ledger.next().await?.is_some() {
        bail!("bounded cascade target ledger exceeds checkpoint")
    }
    drop(ledger);
    if let Some(txid) = last_txid {
        if source_tx_has_later_change(
            source,
            &snapshot.header.source_schema,
            tables,
            txid,
            from_seq,
        )
        .await?
        {
            bail!("bounded cascade checkpoint splits a source transaction");
        }
    }
    cascade::verify_state(target, snapshot, &model).await?;
    Ok(model)
}

async fn replay_changes_impl(
    pg_url: &str,
    snapshot: &SnapshotData,
    turso_path: &str,
    opts: &ReplayOptions,
    requested_native: Option<&NativeSchemaManifest>,
    cascade_rehearsal: bool,
) -> Result<(ReplayReport, usize)> {
    if opts.batch_size == 0 {
        bail!("batch_size must be positive");
    }
    require_current_snapshot(&snapshot.header)?;
    snapshot.validate_payload()?;
    let table_names: Vec<String> = snapshot
        .header
        .tables
        .iter()
        .map(|table| table.name.clone())
        .collect();
    let schema = &snapshot.header.source_schema;
    let mut source = connect_pg(pg_url).await?;
    // Pin one committed source checkpoint for this replay run. The
    // transaction-local capture lock serializes sequence allocation across
    // writers, so selected records for a source transaction are contiguous.
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut source)
        .await
        .context("pin source replay checkpoint")?;
    let missing = capture_missing_tables(&mut source, schema, &table_names).await?;
    if !missing.is_empty() {
        bail!(
            "migration capture or TRUNCATE guard missing for: {}",
            missing.join(", ")
        );
    }

    let mut target = open_target(turso_path, false).await?;
    if meta_get(&target.conn, "snapshot_id").await?.as_deref()
        != Some(snapshot.header.snapshot_id.as_str())
        || meta_get(&target.conn, "snapshot_rows_sha256")
            .await?
            .as_deref()
            != Some(snapshot.header.rows_sha256.as_str())
        || meta_get(&target.conn, "snapshot_import_complete")
            .await?
            .as_deref()
            != Some(SNAPSHOT_FORMAT)
    {
        bail!("replay requires a complete import of the current snapshot into a fresh shadow");
    }
    let native_manifest = recorded_native_manifest(&target.conn, snapshot).await?;
    if native_manifest.as_ref() != requested_native {
        bail!("native replay requires the exact recorded manifest and explicit native mode");
    }
    let native = native_manifest.is_some();
    let action_bearing = snapshot.header.tables.iter().any(|t| {
        t.foreign_keys.iter().any(|f| {
            !f.on_delete.eq_ignore_ascii_case("NO ACTION")
                || !f.on_update.eq_ignore_ascii_case("NO ACTION")
        })
    });
    if native && action_bearing && !cascade_rehearsal {
        bail!(
            "action-bearing native replay requires separate bounded cascade rehearsal; direct-final import is supported"
        );
    }
    if cascade_rehearsal && (!native || !action_bearing) {
        bail!("bounded cascade rehearsal requires native action-bearing schema");
    }

    if crate::pg::discover_schema(&mut source, schema, &table_names).await?
        != snapshot.header.tables
    {
        bail!("source logical schema changed since snapshot");
    }
    let from_seq = meta_get(&target.conn, "last_change_seq")
        .await?
        .context("snapshot has no last_change_seq")?
        .parse::<i64>()
        .context("stored last_change_seq is not an integer")?;
    if from_seq < snapshot.header.watermark_change_seq {
        bail!("stored last_change_seq precedes the snapshot watermark");
    }
    let mut last = from_seq;
    let mut applied_total = 0usize;
    let mut dedup_total = 0usize;
    let page_size = opts
        .batch_size
        .min(if cascade_rehearsal { 64 } else { 1024 }) as i64;
    let mut expected_cascade = if cascade_rehearsal {
        Some(
            reconstruct_cascade_checkpoint(
                &mut source,
                &target.conn,
                snapshot,
                &table_names,
                from_seq,
                page_size,
            )
            .await?,
        )
    } else {
        None
    };
    let mut page = VecDeque::new();

    loop {
        if page.is_empty() {
            page = fetch_changes_on(&mut source, schema, &table_names, last, page_size)
                .await?
                .into();
        }
        let Some(source_txid) = page.front().map(|change| change.txid) else {
            break;
        };
        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        if cascade_rehearsal {
            // Stage a complete contiguous source transaction before any
            // application write. Page boundaries cannot split commits.
            let mut cursor = last;
            let mut staged = Vec::new();
            let mut bytes = 0usize;
            loop {
                if page.is_empty() {
                    page = fetch_changes_on(&mut source, schema, &table_names, cursor, page_size)
                        .await?
                        .into();
                }
                if !page
                    .front()
                    .is_some_and(|change| change.txid == source_txid)
                {
                    break;
                }
                if staged.len() >= cascade::MAX_CHANGES {
                    bail!("bounded cascade source change limit exceeded")
                }
                let change = page
                    .pop_front()
                    .expect("checked cascade source transaction");
                cursor = change.seq;
                bytes = bytes
                    .saturating_add(change.table.len())
                    .saturating_add(
                        change
                            .old_row
                            .as_ref()
                            .map(|v| v.to_string().len())
                            .unwrap_or(0),
                    )
                    .saturating_add(
                        change
                            .new_row
                            .as_ref()
                            .map(|v| v.to_string().len())
                            .unwrap_or(0),
                    );
                if bytes > cascade::MAX_BYTES {
                    bail!("bounded cascade source byte limit exceeded")
                }
                staged.push(change);
            }
            if source_tx_has_later_change(&mut source, schema, &table_names, source_txid, cursor)
                .await?
            {
                bail!("interleaved source transaction in bounded cascade rehearsal");
            }
            let (ids, dedup, final_model) = cascade::apply_staged(
                &tx,
                snapshot,
                &staged,
                expected_cascade
                    .as_ref()
                    .context("missing cascade checkpoint model")?,
            )
            .await?;
            expected_cascade = Some(final_model);
            for (change, pk) in staged.iter().zip(ids.iter()) {
                record_replayed_change(&tx, change, pk, true).await?;
                last = change.seq;
                applied_total += 1;
            }
            dedup_total += dedup;
        } else {
            // Existing streaming source transaction path: batch_size
            // bounds pagination, not commit size.
            loop {
                if page.is_empty() {
                    page = fetch_changes_on(&mut source, schema, &table_names, last, page_size)
                        .await?
                        .into();
                }
                if !page
                    .front()
                    .is_some_and(|change| change.txid == source_txid)
                {
                    break;
                }
                let change = page.pop_front().expect("checked source transaction");
                let pk = apply_change(&tx, snapshot, &change, native).await?;
                record_replayed_change(&tx, &change, &pk, native).await?;
                last = change.seq;
                applied_total += 1;
            }
        }
        // A later matching row would mean capture order is corrupt.
        if source_tx_has_later_change(&mut source, schema, &table_names, source_txid, last).await? {
            tx.rollback().await?;
            bail!(
                "source transaction {source_txid} has interleaved capture rows; replay transaction rolled back"
            );
        }
        if fk_violation_count(&tx, snapshot).await? != 0 {
            tx.rollback().await?;
            bail!(
                "foreign-key violations after source transaction {source_txid}; replay transaction rolled back"
            );
        }
        tx.commit().await?;
        if opts
            .fail_after_changes
            .is_some_and(|limit| applied_total >= limit)
        {
            bail!("injected interruption after {applied_total} applied changes");
        }
    }

    sqlx::query("COMMIT").execute(&mut source).await?;
    Ok((
        ReplayReport {
            from_seq,
            to_seq: last,
            changes_applied: applied_total,
        },
        dedup_total,
    ))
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
    /// Independent row parity, not a proof of replay progress.
    pub rows_match: bool,
    pub last_change_seq: Option<i64>,
    /// Live audit's exact selected-table checkpoint (None for snapshot audit).
    pub expected_change_seq: Option<i64>,
    /// Whether the live cursor matches its expected position. For snapshot
    /// audits no live checkpoint is requested (`expected_change_seq=None`),
    /// so this is neutral true, not a live readiness assertion.
    pub journal_position_match: bool,
    pub tables: Vec<TableAudit>,
    pub fk_violations: Vec<String>,
    pub batch_rows_match: bool,
    pub tombstones_absent: bool,
    pub tombstone_count: usize,
}

fn canonical_values(values: &BTreeMap<String, LogicalValue>) -> String {
    serde_json::to_string(values).unwrap_or_else(|_| "\"<unserializable>\"".into())
}

async fn batch_rows_match(conn: &Connection, snapshot: &SnapshotData) -> Result<bool> {
    let mut rows = conn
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

async fn tombstone_audit(conn: &Connection, snapshot: &SnapshotData) -> Result<(bool, usize)> {
    let mut rows = conn.query(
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
        let mut found = conn.query(&sql, params_from_iter(params)).await?;
        if found.next().await?.is_some() {
            ok = false;
        }
    }
    Ok((ok, tombstones.len()))
}

/// Compare Turso rows against `snapshot` without mutating the target
/// schema. In snapshot mode the Turso meta snapshot_id must equal the
/// snapshot's id and import batch records must cover its rows. In live
/// mode (post-replay) the exact base metadata and selected journal cursor
/// must match, while the comparison rows come from the fresh PG export.
/// Meta, rows and tombstones are observed through one target read transaction.
async fn audit_inner(
    snapshot: &SnapshotData,
    turso_path: &str,
    mode: &str,
    expected_base: &SnapshotHeader,
    expected_change_seq: Option<i64>,
    check_batches: bool,
) -> Result<AuditReport> {
    let mut target = open_target(turso_path, false).await?;
    let tx = target
        .conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let meta_matches = meta_get(&tx, "snapshot_id").await?.as_deref()
        == Some(expected_base.snapshot_id.as_str())
        && meta_get(&tx, "snapshot_rows_sha256").await?.as_deref()
            == Some(expected_base.rows_sha256.as_str())
        && meta_get(&tx, "snapshot_import_complete").await?.as_deref() == Some(SNAPSHOT_FORMAT);
    let last_change_seq = meta_get(&tx, "last_change_seq")
        .await?
        .and_then(|s| s.parse::<i64>().ok());
    let journal_position_match =
        expected_change_seq.is_none_or(|expected| last_change_seq == Some(expected));

    let native_manifest = recorded_native_manifest(&tx, snapshot).await?;
    let table_set_ok = if native_manifest.is_some() {
        // Exact frozen-native schema validation above checks the user
        // table set and legitimate native internal AUTOINCREMENT objects.
        true
    } else {
        // Target table set (excluding migration-owned tables).
        let mut master = tx.query(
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
        target_tables == expected_tables
    };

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
        let mut rows = tx.query(&sql, ()).await?;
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

    let mut fk_rows = tx.query("PRAGMA foreign_key_check", ()).await?;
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

    drop(fk_rows);
    let batches_ok = if check_batches && native_manifest.is_some() {
        let size = meta_get(&tx, "native_batch_size")
            .await?
            .context("native batch size missing")?
            .parse::<usize>()?;
        if size == 0 {
            bail!("invalid native batch size");
        }
        let batches = snapshot_batches(snapshot, size)?;
        meta_matches && native_completed_batches(&tx, snapshot, &batches).await? == batches.len()
    } else {
        !check_batches || (meta_matches && batch_rows_match(&tx, snapshot).await?)
    };
    let (tombstones_ok, tombstone_count) = tombstone_audit(&tx, snapshot).await?;
    let rows_ok = table_audits.iter().all(|a| {
        a.snapshot_rows == a.turso_rows
            && a.matched_rows == a.snapshot_rows
            && a.missing.is_empty()
            && a.extra.is_empty()
            && a.mismatched.is_empty()
    });

    tx.commit().await?;
    Ok(AuditReport {
        ok: meta_matches
            && journal_position_match
            && table_set_ok
            && rows_ok
            && fk_violations.is_empty()
            && batches_ok
            && tombstones_ok,
        mode: mode.to_string(),
        meta_matches,
        snapshot_id: snapshot.header.snapshot_id.clone(),
        watermark: snapshot.header.watermark_change_seq,
        rows_match: rows_ok,
        last_change_seq,
        expected_change_seq,
        journal_position_match,
        tables: table_audits,
        fk_violations,
        batch_rows_match: batches_ok,
        tombstones_absent: tombstones_ok,
        tombstone_count,
    })
}

pub async fn audit_snapshot_data(snapshot: &SnapshotData, turso_path: &str) -> Result<AuditReport> {
    snapshot.validate_payload()?;
    audit_inner(
        snapshot,
        turso_path,
        "snapshot",
        &snapshot.header,
        None,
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
    base_snapshot.validate_payload()?;
    let target = open_target(turso_path, false).await?;
    if meta_get(&target.conn, "snapshot_id").await?.as_deref()
        != Some(base_snapshot.header.snapshot_id.as_str())
        || meta_get(&target.conn, "snapshot_rows_sha256")
            .await?
            .as_deref()
            != Some(base_snapshot.header.rows_sha256.as_str())
        || meta_get(&target.conn, "snapshot_import_complete")
            .await?
            .as_deref()
            != Some(SNAPSHOT_FORMAT)
    {
        bail!("live audit requires a complete import of the exact base snapshot");
    }
    drop(target);
    let table_names: Vec<String> = base_snapshot
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let (live, selected_watermark) = crate::pg::export_snapshot_with_selected_watermark(
        pg_url,
        &base_snapshot.header.source_schema,
        &table_names,
    )
    .await?;
    if live.header.tables != base_snapshot.header.tables
        || live.header.watermark_change_seq < base_snapshot.header.watermark_change_seq
    {
        bail!("live audit source schema or journal watermark differs from base");
    }
    // Replay only consumes selected-table events. An unrelated table's
    // schema-wide watermark must not make an otherwise complete replay lag.
    let expected = selected_watermark.max(base_snapshot.header.watermark_change_seq);
    audit_inner(
        &live,
        turso_path,
        "live",
        &base_snapshot.header,
        Some(expected),
        false,
    )
    .await
}

#[cfg(test)]
mod reverse_rehearsal;
