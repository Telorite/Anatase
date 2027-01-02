//! Local-only Anatase PostgreSQL -> Turso migration tool (Stream A).
//!
//! PostgreSQL remains the only writer. This crate exports a consistent
//! snapshot at a stable trigger change-log watermark, imports it into a
//! local embedded Turso database in resumable batches, replays captured
//! insert/update/delete changes with tombstones, and audits logical
//! parity. It is not a production runtime backend and makes no cutover
//! claim.

mod core_observation;
pub mod id_floor;
pub mod model;
pub mod native_schema;
pub mod pg;
pub mod sequences;
pub mod turso;

pub use model::{
    compute_snapshot_id, topological_order, ColumnSchema, ForeignKey, LogicalValue, SnapshotData,
    SnapshotHeader, SnapshotRow, SnapshotRowOrder, TableSchema, TargetKind, CAPTURE_SCHEMA,
    SNAPSHOT_FORMAT,
};
pub use pg::{
    export_snapshot, export_snapshot_to_file, export_snapshot_to_file_ordered, fetch_changes,
    install_capture,
};
pub use turso::{
    audit_live, audit_snapshot_data, import_snapshot, replay_changes, AuditReport, ImportOptions,
    ImportReport, ReplayOptions, ReplayReport, TableAudit,
};

use anyhow::{bail, Context, Result};
use sqlx::Row;
use std::collections::BTreeMap;
use std::path::Path;

pub fn write_snapshot_file(snapshot: &SnapshotData, path: &str) -> Result<()> {
    let target = Path::new(path);
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create snapshot directory {}", parent.display()))?;
        }
    }
    let tmp_path = target.with_extension("jsonl.tmp");
    let mut text = String::new();
    text.push_str(&serde_json::to_string(&snapshot.header)?);
    text.push('\n');
    for table in &snapshot.header.tables {
        if let Some(rows) = snapshot.rows_by_table.get(&table.name) {
            for row in rows {
                text.push_str(&serde_json::to_string(row)?);
                text.push('\n');
            }
        }
    }
    std::fs::write(&tmp_path, text)
        .with_context(|| format!("write temporary snapshot {}", tmp_path.display()))?;
    std::fs::rename(&tmp_path, target)
        .with_context(|| format!("publish snapshot {}", target.display()))?;
    Ok(())
}

pub fn read_snapshot_file(path: &str) -> Result<SnapshotData> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("read snapshot file {path}"))?;
    let mut lines = text.lines().filter(|line| !line.trim().is_empty());
    let header_line = lines.next().context("snapshot file is empty")?;
    let header: SnapshotHeader =
        serde_json::from_str(header_line).context("parse snapshot header")?;
    if header.format != SNAPSHOT_FORMAT {
        bail!("unsupported snapshot format {:?}", header.format);
    }
    let recomputed = model::compute_snapshot_id_with_order(
        &header.source_schema,
        header.watermark_change_seq,
        &header.wal_lsn,
        &header.tables,
        header.row_order,
    )?;
    if recomputed != header.snapshot_id {
        bail!(
            "snapshot header checksum mismatch: stored {}, recomputed {recomputed}",
            header.snapshot_id
        );
    }

    let known: std::collections::BTreeSet<String> =
        header.tables.iter().map(|t| t.name.clone()).collect();
    let mut rows_by_table: BTreeMap<String, Vec<SnapshotRow>> = BTreeMap::new();
    for table in &header.tables {
        rows_by_table.insert(table.name.clone(), Vec::new());
    }
    for line in lines {
        let row: SnapshotRow = serde_json::from_str(line).context("parse snapshot row")?;
        if !known.contains(&row.table) {
            bail!("snapshot row references unknown table {}", row.table);
        }
        rows_by_table
            .entry(row.table.clone())
            .or_default()
            .push(row);
    }
    let snapshot = SnapshotData {
        header,
        rows_by_table,
    };
    snapshot.validate_payload()?;
    Ok(snapshot)
}

/// Validate the canonical, table-ordered v2 JSONL written by the streaming
/// exporter without retaining payload rows. Empty tables participate in the
/// digest. Existing materialized reader remains compatible with older files
/// whose rows may be interleaved by table.
pub fn validate_streamed_snapshot(
    mut input: impl std::io::BufRead,
) -> Result<(SnapshotHeader, usize)> {
    use sha2::{Digest, Sha256};
    let mut line = String::new();
    if input.read_line(&mut line)? == 0 {
        bail!("snapshot file is empty");
    }
    let header: SnapshotHeader = serde_json::from_str(&line).context("parse snapshot header")?;
    if header.format != SNAPSHOT_FORMAT
        || model::compute_snapshot_id_with_order(
            &header.source_schema,
            header.watermark_change_seq,
            &header.wal_lsn,
            &header.tables,
            header.row_order,
        )? != header.snapshot_id
    {
        bail!("streamed snapshot header checksum or format mismatch");
    }
    let positions: BTreeMap<&str, usize> = header
        .tables
        .iter()
        .enumerate()
        .map(|(i, t)| (t.name.as_str(), i))
        .collect();
    if positions.len() != header.tables.len() {
        bail!("duplicate streamed snapshot table");
    }
    let mut digest = Sha256::new();
    let mut next_table = 0usize;
    let mut count = 0usize;
    let mut previous = None;
    let mut previous_integer_key: Option<Vec<i64>> = None;
    loop {
        line.clear();
        if input.read_line(&mut line)? == 0 {
            break;
        }
        let row: SnapshotRow =
            serde_json::from_str(&line).context("parse streamed snapshot row")?;
        let i = *positions
            .get(row.table.as_str())
            .context("unknown streamed snapshot table")?;
        if previous.is_some_and(|p| i < p) {
            bail!("streamed snapshot table order mismatch");
        }
        while next_table <= i {
            digest.update(header.tables[next_table].name.as_bytes());
            digest.update(b"\0");
            next_table += 1;
        }
        if previous != Some(i) {
            previous_integer_key = None;
        }
        let table = &header.tables[i];
        if header.row_order == SnapshotRowOrder::IntegerPkNumericV1
            && table.has_integer_primary_key()
        {
            let key = table.integer_key(&row.values)?;
            if previous_integer_key.as_ref().is_some_and(|p| p >= &key) {
                bail!(
                    "non-increasing numeric source primary key for {}",
                    table.name
                );
            }
            previous_integer_key = Some(key);
        }
        previous = Some(i);
        digest.update(serde_json::to_vec(&row.values)?);
        digest.update(b"\0");
        count = count
            .checked_add(1)
            .context("snapshot row count overflow")?;
    }
    while next_table < header.tables.len() {
        digest.update(header.tables[next_table].name.as_bytes());
        digest.update(b"\0");
        next_table += 1;
    }
    if model::hex_encode(&digest.finalize()) != header.rows_sha256 {
        bail!("streamed snapshot row checksum mismatch");
    }
    Ok((header, count))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanTable {
    pub table: TableSchema,
    pub estimated_rows: i64,
    pub estimated_batches: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationPlan {
    pub source_schema: String,
    pub wal_lsn: String,
    pub watermark_change_seq: i64,
    pub batch_size: usize,
    pub capture_missing: Vec<String>,
    pub order_error: Option<String>,
    pub tables: Vec<PlanTable>,
}

pub async fn build_plan(
    pg_url: &str,
    schema: &str,
    tables: &[String],
    batch_size: usize,
) -> Result<MigrationPlan> {
    if batch_size == 0 {
        bail!("batch_size must be positive");
    }
    let mut conn = pg::connect_pg(pg_url).await?;
    sqlx::query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut conn)
        .await
        .context("begin plan read transaction")?;

    let plan_result = async {
        let discovered = pg::discover_schema(&mut conn, schema, tables).await?;
        let capture_missing = pg::capture_missing_tables(&mut conn, schema, tables).await?;
        let capture_exists_row =
            sqlx::query("SELECT to_regclass('turso_migration_capture.change_log') IS NOT NULL")
                .fetch_one(&mut conn)
                .await
                .context("check migration change log")?;
        let capture_exists: bool = capture_exists_row.try_get(0)?;
        let (watermark_change_seq, wal_lsn) = if capture_exists {
            let watermark_row = sqlx::query(
                "SELECT COALESCE(max(change_seq), 0)::bigint, pg_current_wal_lsn()::text \
                 FROM turso_migration_capture.change_log \
                 WHERE table_schema = $1",
            )
            .bind(schema)
            .fetch_one(&mut conn)
            .await
            .context("read dry-run watermark")?;
            let watermark: i64 = watermark_row.try_get(0)?;
            let lsn: String = watermark_row.try_get(1)?;
            (watermark, lsn)
        } else {
            let wal_row = sqlx::query("SELECT pg_current_wal_lsn()::text")
                .fetch_one(&mut conn)
                .await
                .context("read dry-run WAL LSN")?;
            let lsn: String = wal_row.try_get(0)?;
            (0, lsn)
        };

        let source_tables = match topological_order(&discovered) {
            Ok(order) => {
                let by_name: BTreeMap<String, TableSchema> = discovered
                    .iter()
                    .map(|t| (t.name.clone(), t.clone()))
                    .collect();
                (
                    order
                        .iter()
                        .map(|name| by_name[name].clone())
                        .collect::<Vec<_>>(),
                    None,
                )
            }
            Err(e) => (discovered.clone(), Some(e.to_string())),
        };
        let (source_tables, order_error) = source_tables;

        let mut plan_tables = Vec::new();
        for table in source_tables {
            let sql = format!(
                "SELECT count(*)::bigint FROM {}.{}",
                crate::model::quote_identifier(&table.schema)?,
                crate::model::quote_identifier(&table.name)?
            );
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await
                .with_context(|| format!("count rows in {}", table.name))?;
            let estimated_rows: i64 = row.try_get(0)?;
            let estimated_batches =
                (estimated_rows.max(0) as usize).div_ceil(batch_size.max(1)) as i64;
            plan_tables.push(PlanTable {
                table,
                estimated_rows,
                estimated_batches,
            });
        }

        Ok::<MigrationPlan, anyhow::Error>(MigrationPlan {
            source_schema: schema.to_string(),
            wal_lsn,
            watermark_change_seq,
            batch_size,
            capture_missing,
            order_error,
            tables: plan_tables,
        })
    }
    .await;

    match plan_result {
        Ok(plan) => {
            let _ = sqlx::query("COMMIT").execute(&mut conn).await;
            Ok(plan)
        }
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut conn).await;
            Err(e)
        }
    }
}

pub fn render_plan(plan: &MigrationPlan, turso_path: Option<&str>) -> String {
    let mut out = String::new();
    out.push_str("anatase-turso-migration dry-run plan\n");
    out.push_str(&format!("source_schema={}\n", plan.source_schema));
    out.push_str(&format!(
        "watermark_change_seq={}\n",
        plan.watermark_change_seq
    ));
    out.push_str(&format!("wal_lsn_diagnostic_only={}\n", plan.wal_lsn));
    out.push_str(&format!("batch_size={}\n", plan.batch_size));
    if let Some(path) = turso_path {
        out.push_str(&format!(
            "turso_target={path} (dry-run: not opened for writing)\n"
        ));
    }
    if plan.capture_missing.is_empty() {
        out.push_str("capture=trigger_change_log_installed\n");
    } else {
        out.push_str(&format!(
            "capture=BLOCKED missing_triggers_for={}\n",
            plan.capture_missing.join(",")
        ));
        out.push_str("prerequisite=run install-capture on the local disposable/source DB before snapshot export\n");
    }
    if let Some(err) = &plan.order_error {
        out.push_str(&format!("table_order=BLOCKED {err}\n"));
    } else {
        out.push_str("table_order=referenced_tables_first\n");
    }
    out.push_str("writer=postgresql_only (this tool writes only the local Turso shadow)\n");
    for (idx, item) in plan.tables.iter().enumerate() {
        let t = &item.table;
        out.push_str(&format!(
            "{}. {}.{} rows={} batches={} pk={} columns={} uniques={} fks={}\n",
            idx + 1,
            t.schema,
            t.name,
            item.estimated_rows,
            item.estimated_batches,
            t.primary_key.join("+"),
            t.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>()
                .join(","),
            t.uniques.len(),
            t.foreign_keys.len(),
        ));
        for fk in &t.foreign_keys {
            out.push_str(&format!(
                "   fk {} ({}) -> {}({}) on_delete={} on_update={}\n",
                fk.name,
                fk.columns.join("+"),
                fk.ref_table,
                fk.ref_columns.join("+"),
                fk.on_delete,
                fk.on_update,
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_plan() -> MigrationPlan {
        MigrationPlan {
            source_schema: "public".into(),
            wal_lsn: "0/123".into(),
            watermark_change_seq: 42,
            batch_size: 2,
            capture_missing: vec![],
            order_error: None,
            tables: vec![PlanTable {
                table: TableSchema {
                    schema: "public".into(),
                    name: "telegram_users".into(),
                    columns: vec![ColumnSchema {
                        name: "id".into(),
                        data_type: "bigint".into(),
                        udt_name: "int8".into(),
                        nullable: false,
                        target: TargetKind::Integer,
                    }],
                    primary_key: vec!["id".into()],
                    uniques: vec![vec!["telegram_user_id".into()]],
                    foreign_keys: vec![],
                },
                estimated_rows: 3,
                estimated_batches: 2,
            }],
        }
    }

    #[test]
    fn dry_run_render_contains_watermark_order_and_writer_boundary() {
        let rendered = render_plan(&sample_plan(), Some("/tmp/local.db"));
        assert!(rendered.contains("watermark_change_seq=42"));
        assert!(rendered.contains("telegram_users"));
        assert!(rendered.contains("writer=postgresql_only"));
        assert!(rendered.contains("dry-run: not opened for writing"));
    }
}
