use tg_ai_bot_teloxide::{
    db::build_pool,
    features::jobs::observability::{JobErrorMetrics, JobQueueMetrics, load_job_lifecycle_report},
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut arguments = std::env::args_os().skip(1);
    let report = match arguments.next() {
        None => {
            tg_ai_bot_teloxide::app::load_env_file()?;
            let pool = build_pool().await?;
            load_job_lifecycle_report(&pool).await?
        }
        Some(option) if option == "-h" || option == "--help" => {
            println!(
                "Usage: job_lifecycle_report [--turso PATH]\n\nRead-only lifecycle report; without options uses DATABASE_URL. --turso requires an existing local database and the turso-ops feature."
            );
            return Ok(());
        }
        #[cfg(feature = "turso-ops")]
        Some(option) if option == "--turso" => {
            let path = arguments
                .next()
                .ok_or_else(|| anyhow::anyhow!("--turso requires a database path"))?;
            anyhow::ensure!(arguments.next().is_none(), "unexpected extra arguments");
            tg_ai_bot_teloxide::features::jobs::observability::load_native_job_lifecycle_report(
                std::path::Path::new(&path),
            )
            .await?
        }
        _ => anyhow::bail!("unknown option; use --help"),
    };
    for queue in &report {
        print_queue(queue);
    }
    Ok(())
}

fn print_queue(queue: &JobQueueMetrics) {
    println!("{}:", queue.queue);
    println!(
        "  oldest_ready_age_seconds={}",
        format_age(queue.oldest_ready_age_seconds)
    );
    println!(
        "  oldest_processing_age_seconds={}",
        format_age(queue.oldest_processing_age_seconds)
    );
    println!("  expired_lease_count={}", queue.expired_lease_count);
    println!("  lease_reclaim_count={}", queue.lease_reclaim_count);
    for status in &queue.statuses {
        println!(
            "  status={} jobs={} attempts={}",
            status.status, status.jobs, status.attempts
        );
    }
    for error in &queue.errors {
        print_error(error);
    }
    if let Some(failures) = queue.embedding_batch_cardinality_failures {
        println!("  embedding_batch_cardinality_failures={failures}");
    }
}

fn print_error(error: &JobErrorMetrics) {
    println!(
        "  error_kind={} jobs={} attempts={} terminal_failures={}",
        error.error_kind, error.jobs, error.attempts, error.terminal_failures
    );
}

fn format_age(age: Option<f64>) -> String {
    age.map(|seconds| format!("{seconds:.0}"))
        .unwrap_or_else(|| "-".to_string())
}
