use std::collections::BTreeMap;

use sqlx::{PgPool, Postgres, Transaction};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStatusMetrics {
    pub status: String,
    pub jobs: i64,
    pub attempts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobErrorMetrics {
    pub error_kind: String,
    pub jobs: i64,
    pub attempts: i64,
    pub terminal_failures: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JobQueueMetrics {
    pub queue: &'static str,
    pub statuses: Vec<JobStatusMetrics>,
    /// Seconds since the earliest due initial/retry delivery, excluding expired leases.
    pub oldest_ready_age_seconds: Option<f64>,
    /// Age of the oldest currently processing claim, independent of lease expiry.
    pub oldest_processing_age_seconds: Option<f64>,
    /// Processing claims whose lease has elapsed and can be reclaimed.
    pub expired_lease_count: i64,
    pub lease_reclaim_count: i64,
    pub errors: Vec<JobErrorMetrics>,
    /// Present only for the embeddings queue. This is a subset of `errors`.
    pub embedding_batch_cardinality_failures: Option<i64>,
}

/// Closed relation/column vocabulary for both SQL engines. Reviews have a
/// distinct notification lifecycle and ready predicate. `concat!` produces
/// only static SQL literals; no runtime identifiers or user input enter SQL.
struct QueueDefinition {
    name: &'static str,
    postgres: QueueQueries,
    #[cfg(feature = "turso-ops")]
    native: QueueQueries,
    is_embedding: bool,
}

struct QueueQueries {
    statuses: &'static str,
    errors: &'static str,
    ready_age: &'static str,
    processing_age: &'static str,
    expired_leases: &'static str,
    reclaims: &'static str,
}

macro_rules! queue_now {
    (postgres) => {
        "now()"
    };
    (native) => {
        "?1"
    };
}
macro_rules! count_cast {
    (postgres) => {
        "::bigint"
    };
    (native) => {
        ""
    };
}
macro_rules! queue_age {
    (postgres, $prefix:literal, $column:literal) => {
        concat!(
            "extract(epoch from now() - min(",
            $prefix,
            $column,
            "))::double precision"
        )
    };
    // Native returns a canonical timestamp; Rust uses a single exact cutoff.
    (native, $prefix:literal, $column:literal) => {
        concat!("min(", $prefix, $column, ")")
    };
}
macro_rules! queue_queries {
    ($engine:ident, $table:literal, $p:literal, $retry:literal, $guard:literal) => {
        QueueQueries {
            statuses: concat!(
                "select ",
                $p,
                "status, count(*)",
                count_cast!($engine),
                ", coalesce(sum(",
                $p,
                "attempts), 0)",
                count_cast!($engine),
                " from ",
                $table,
                " group by ",
                $p,
                "status order by ",
                $p,
                "status"
            ),
            errors: concat!(
                "select ",
                $p,
                "error_kind, count(*)",
                count_cast!($engine),
                ", coalesce(sum(",
                $p,
                "attempts), 0)",
                count_cast!($engine),
                ", count(*) filter (where ",
                $p,
                "status = 'failed')",
                count_cast!($engine),
                " from ",
                $table,
                " where ",
                $p,
                "error_kind is not null group by ",
                $p,
                "error_kind order by ",
                $p,
                "error_kind"
            ),
            ready_age: concat!(
                "select ",
                queue_age!($engine, $p, "next_attempt_at"),
                " from ",
                $table,
                " where ",
                $guard,
                $p,
                "status in ('pending', '",
                $retry,
                "') and ",
                $p,
                "next_attempt_at <= ",
                queue_now!($engine)
            ),
            processing_age: concat!(
                "select ",
                queue_age!($engine, $p, "processing_started_at"),
                " from ",
                $table,
                " where ",
                $p,
                "status = 'processing' and ",
                $p,
                "processing_started_at is not null"
            ),
            expired_leases: concat!(
                "select count(*)",
                count_cast!($engine),
                " from ",
                $table,
                " where ",
                $p,
                "status = 'processing' and ",
                $p,
                "lease_expires_at <= ",
                queue_now!($engine)
            ),
            reclaims: concat!(
                "select coalesce(sum(",
                $p,
                "lease_reclaim_count), 0)",
                count_cast!($engine),
                " from ",
                $table
            ),
        }
    };
}
macro_rules! queue_definition {
    ($name:literal,$table:literal,$p:literal,$retry:literal,$guard:literal,$embedding:literal) => {
        QueueDefinition {
            name: $name,
            postgres: queue_queries!(postgres, $table, $p, $retry, $guard),
            #[cfg(feature = "turso-ops")]
            native: queue_queries!(native, $table, $p, $retry, $guard),
            is_embedding: $embedding,
        }
    };
}

const QUEUES: [QueueDefinition; 4] = [
    queue_definition!(
        "first-comments",
        "post_comment_jobs",
        "",
        "retry_wait",
        "",
        false
    ),
    queue_definition!(
        "embeddings",
        "telegram_message_embeddings_gemma2",
        "",
        "retry_wait",
        "",
        true
    ),
    queue_definition!(
        "post-history",
        "post_history_entries",
        "",
        "retry",
        "",
        false
    ),
    queue_definition!(
        "reviews",
        "spam_review_requests",
        "notification_",
        "retry_wait",
        "status = 'pending' and risk_score >= review_threshold and ",
        false
    ),
];

impl QueueDefinition {
    fn cardinality_failures(&self, errors: &[JobErrorMetrics]) -> Option<i64> {
        self.is_embedding.then(|| {
            errors
                .iter()
                .find(|metric| metric.error_kind == "embedding_batch_cardinality")
                .map_or(0, |metric| metric.jobs)
        })
    }
}

/// Loads the operational lifecycle projection in one read-only transaction.
/// SQL is fixed here rather than accepted from CLI input.
pub async fn load_job_lifecycle_report(pool: &PgPool) -> anyhow::Result<Vec<JobQueueMetrics>> {
    let mut transaction = pool.begin().await?;
    sqlx::query("set transaction read only")
        .execute(&mut *transaction)
        .await?;

    let mut report = Vec::with_capacity(QUEUES.len());
    for definition in &QUEUES {
        report.push(load_queue_metrics(&mut transaction, definition).await?);
    }
    transaction.commit().await?;
    Ok(report)
}

async fn load_queue_metrics(
    transaction: &mut Transaction<'_, Postgres>,
    definition: &QueueDefinition,
) -> anyhow::Result<JobQueueMetrics> {
    let queries = &definition.postgres;
    let statuses = sqlx::query_as::<_, (String, i64, i64)>(queries.statuses)
        .fetch_all(&mut **transaction)
        .await?
        .into_iter()
        .map(|(status, jobs, attempts)| JobStatusMetrics {
            status,
            jobs,
            attempts,
        })
        .collect();
    let errors = normalize_error_metrics(
        sqlx::query_as::<_, (String, i64, i64, i64)>(queries.errors)
            .fetch_all(&mut **transaction)
            .await?,
    );
    let oldest_ready_age_seconds = sqlx::query_scalar::<_, Option<f64>>(queries.ready_age)
        .fetch_one(&mut **transaction)
        .await?;
    let oldest_processing_age_seconds =
        sqlx::query_scalar::<_, Option<f64>>(queries.processing_age)
            .fetch_one(&mut **transaction)
            .await?;
    let expired_lease_count = sqlx::query_scalar::<_, i64>(queries.expired_leases)
        .fetch_one(&mut **transaction)
        .await?;
    let lease_reclaim_count = sqlx::query_scalar::<_, i64>(queries.reclaims)
        .fetch_one(&mut **transaction)
        .await?;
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

#[cfg(feature = "turso-ops")]
mod native;
#[cfg(feature = "turso-ops")]
pub use native::load_native_job_lifecycle_report;
#[cfg(feature = "turso-ops")]
pub(crate) use native::load_native_job_lifecycle_snapshot;

fn normalize_error_metrics(rows: Vec<(String, i64, i64, i64)>) -> Vec<JobErrorMetrics> {
    let mut grouped = BTreeMap::<String, JobErrorMetrics>::new();
    for (error_kind, jobs, attempts, terminal_failures) in rows {
        let error_kind = safe_error_kind(&error_kind).to_string();
        let metric = grouped
            .entry(error_kind.clone())
            .or_insert(JobErrorMetrics {
                error_kind,
                jobs: 0,
                attempts: 0,
                terminal_failures: 0,
            });
        metric.jobs += jobs;
        metric.attempts += attempts;
        metric.terminal_failures += terminal_failures;
    }
    grouped.into_values().collect()
}

const SAFE_ERROR_KINDS: &[&str] = &[
    "configuration",
    "invalid_input",
    "image_unavailable",
    "rate_limited",
    "transient",
    "delivery_unknown",
    "http_429",
    "embedding_failed",
    "embedding_batch_cardinality",
    "timeout",
    "validation_failed",
    "error",
    "telegram_invalid_token",
    "telegram_forbidden",
    "telegram_send_failed",
    "telegram_retry_exhausted",
    "telegram_message_missing",
    "operator_marked_failed",
];

fn safe_error_kind(error_kind: &str) -> &'static str {
    SAFE_ERROR_KINDS
        .iter()
        .copied()
        .find(|known| *known == error_kind)
        .unwrap_or("other")
}

#[cfg(test)]
mod tests {
    use super::{normalize_error_metrics, safe_error_kind};

    #[test]
    fn redacts_unknown_persisted_error_kinds() {
        assert_eq!(safe_error_kind("provider body: secret"), "other");
        let metrics = normalize_error_metrics(vec![
            ("provider body: secret".to_string(), 1, 2, 1),
            ("unclassified".to_string(), 2, 3, 0),
        ]);
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].error_kind, "other");
        assert_eq!(metrics[0].jobs, 3);
        assert_eq!(metrics[0].attempts, 5);
        assert_eq!(metrics[0].terminal_failures, 1);
    }
}
