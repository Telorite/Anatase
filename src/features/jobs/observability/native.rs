//! Read-only operator report over the canonical Turso schema. Opening this
//! report does not activate a backend, qualify a runtime, or acquire jobs.
use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use turso::Connection;

use super::{JobQueueMetrics, JobStatusMetrics, QUEUES, QueueDefinition, normalize_error_metrics};
use crate::db::turso_time::{canonical_timestamp, parse_canonical_timestamp};

pub async fn load_native_job_lifecycle_report(path: &Path) -> Result<Vec<JobQueueMetrics>> {
    load_at(path, Utc::now()).await
}

async fn load_at(path: &Path, now: DateTime<Utc>) -> Result<Vec<JobQueueMetrics>> {
    anyhow::ensure!(
        path.is_file(),
        "Turso report requires an existing database file"
    );
    let db = turso::Builder::new_local(path.to_str().context("non-UTF8 database path")?)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("BEGIN", ()).await?;
    let report = load_native_job_lifecycle_snapshot(&conn, now).await?;
    conn.execute("COMMIT", ()).await?;
    Ok(report)
}

/// The caller holds a consistent read transaction on the selected database.
/// Used by both the operator CLI and the native health collector.
pub(crate) async fn load_native_job_lifecycle_snapshot(
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Vec<JobQueueMetrics>> {
    let mut report = Vec::with_capacity(QUEUES.len());
    let cutoff = canonical_timestamp(now);
    for definition in &QUEUES {
        report.push(load_queue(conn, definition, now, &cutoff).await?);
    }
    Ok(report)
}

async fn load_queue(
    conn: &Connection,
    definition: &QueueDefinition,
    now: DateTime<Utc>,
    cutoff: &str,
) -> Result<JobQueueMetrics> {
    let queries = &definition.native;
    let mut statuses = Vec::new();
    let mut rows = conn.query(queries.statuses, ()).await?;
    while let Some(row) = rows.next().await? {
        statuses.push(JobStatusMetrics {
            status: row.get(0)?,
            jobs: row.get(1)?,
            attempts: row.get(2)?,
        });
    }
    drop(rows);
    let mut raw_errors = Vec::new();
    let mut rows = conn.query(queries.errors, ()).await?;
    while let Some(row) = rows.next().await? {
        raw_errors.push((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?));
    }
    drop(rows);
    let errors = normalize_error_metrics(raw_errors);
    let mut rows = conn.query(queries.ready_age, (cutoff,)).await?;
    let oldest_ready_age_seconds = age(
        now,
        rows.next()
            .await?
            .context("missing ready age aggregate")?
            .get(0)?,
    )?;
    drop(rows);
    let mut rows = conn.query(queries.processing_age, ()).await?;
    let oldest_processing_age_seconds = age(
        now,
        rows.next()
            .await?
            .context("missing processing age aggregate")?
            .get(0)?,
    )?;
    drop(rows);
    let mut rows = conn.query(queries.expired_leases, (cutoff,)).await?;
    let expired_lease_count = rows
        .next()
        .await?
        .context("missing expired lease aggregate")?
        .get(0)?;
    drop(rows);
    let mut rows = conn.query(queries.reclaims, ()).await?;
    let lease_reclaim_count = rows
        .next()
        .await?
        .context("missing reclaim aggregate")?
        .get(0)?;
    let embedding_batch_cardinality_failures = definition.cardinality_failures(&errors);
    Ok(JobQueueMetrics {
        queue: definition.name,
        statuses,
        oldest_ready_age_seconds,
        oldest_processing_age_seconds,
        expired_lease_count,
        lease_reclaim_count,
        errors,
        embedding_batch_cardinality_failures,
    })
}

fn age(now: DateTime<Utc>, time: Option<String>) -> Result<Option<f64>> {
    time.map(|text| {
        let at = parse_canonical_timestamp(&text).context("invalid canonical queue timestamp")?;
        Ok(now.signed_duration_since(at).as_seconds_f64())
    })
    .transpose()
}

#[cfg(test)]
mod tests;
