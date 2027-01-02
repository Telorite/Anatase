use super::*;
use crate::features::jobs::observability::JobErrorMetrics;

#[tokio::test]
async fn report_preserves_queue_populations_and_microsecond_boundaries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("jobs.db");
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await?;
    let conn = db.connect()?;
    // Minimal projection of four real schemas, independently specified. In
    // particular history retries use 'retry', reviews have two statuses.
    for table in [
        "post_comment_jobs",
        "telegram_message_embeddings_gemma2",
        "post_history_entries",
    ] {
        conn.execute(&format!("CREATE TABLE {table}(status TEXT NOT NULL, attempts INTEGER NOT NULL, next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT, lease_reclaim_count INTEGER NOT NULL)"), ()).await?;
    }
    conn.execute("CREATE TABLE spam_review_requests(status TEXT NOT NULL, risk_score INTEGER NOT NULL, review_threshold INTEGER NOT NULL, notification_status TEXT NOT NULL, notification_attempts INTEGER NOT NULL, notification_next_attempt_at TEXT NOT NULL, notification_processing_started_at TEXT, notification_lease_expires_at TEXT, notification_error_kind TEXT, notification_lease_reclaim_count INTEGER NOT NULL)", ()).await?;
    let now = parse_canonical_timestamp("2026-12-31 12:00:00.123456+00:00").unwrap();
    let before = "2026-12-31 12:00:00.123455+00:00";
    let exact = "2026-12-31 12:00:00.123456+00:00";
    let after = "2026-12-31 12:00:00.123457+00:00";
    let old = "2026-12-30 12:00:00.123456+00:00";
    for (table, retry) in [
        ("post_comment_jobs", "retry_wait"),
        ("telegram_message_embeddings_gemma2", "retry_wait"),
        ("post_history_entries", "retry"),
    ] {
        let insert = format!("INSERT INTO {table} VALUES(?1,?2,?3,?4,?5,?6,?7)");
        conn.execute(
            &insert,
            (
                "pending",
                0,
                after,
                None::<&str>,
                None::<&str>,
                None::<&str>,
                0,
            ),
        )
        .await?;
        conn.execute(
            &insert,
            (
                retry,
                2,
                before,
                None::<&str>,
                None::<&str>,
                Some("timeout"),
                1,
            ),
        )
        .await?;
        conn.execute(
            &insert,
            (
                "processing",
                3,
                old,
                Some(old),
                Some(exact),
                None::<&str>,
                2,
            ),
        )
        .await?;
        conn.execute(
            &insert,
            (
                "processing",
                1,
                old,
                Some(before),
                Some(after),
                None::<&str>,
                0,
            ),
        )
        .await?;
        conn.execute(
            &insert,
            (
                "failed",
                4,
                old,
                None::<&str>,
                None::<&str>,
                Some("unclassified-a"),
                0,
            ),
        )
        .await?;
        conn.execute(
            &insert,
            (
                "failed",
                5,
                old,
                None::<&str>,
                None::<&str>,
                Some("unclassified-b"),
                0,
            ),
        )
        .await?;
    }
    conn.execute("UPDATE telegram_message_embeddings_gemma2 SET error_kind='embedding_batch_cardinality' WHERE attempts=4", ()).await?;
    let insert = "INSERT INTO spam_review_requests VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)";
    // Low risk and resolved reviews must not contribute to due age.
    for (status, risk, notification, at) in [
        ("pending", 69, "pending", old),
        ("confirmed_spam", 90, "retry_wait", old),
        ("pending", 70, "pending", exact),
        ("pending", 90, "retry_wait", after),
    ] {
        conn.execute(
            insert,
            (
                status,
                risk,
                70,
                notification,
                1,
                at,
                None::<&str>,
                None::<&str>,
                None::<&str>,
                0,
            ),
        )
        .await?;
    }
    conn.execute(
        insert,
        (
            "pending",
            80,
            70,
            "processing",
            3,
            old,
            Some(old),
            Some(before),
            Some("timeout"),
            2,
        ),
    )
    .await?;
    drop(conn);
    drop(db);
    let report = load_at(&path, now).await?;
    assert_eq!(
        report.iter().map(|q| q.queue).collect::<Vec<_>>(),
        ["first-comments", "embeddings", "post-history", "reviews"]
    );
    for q in &report[..3] {
        assert_eq!(q.oldest_ready_age_seconds, Some(0.000001));
        assert_eq!(q.oldest_processing_age_seconds, Some(86400.0));
        assert_eq!(q.expired_lease_count, 1);
        assert_eq!(q.lease_reclaim_count, 3);
        let totals = q
            .statuses
            .iter()
            .map(|s| (s.jobs, s.attempts))
            .fold((0, 0), |(j, a), (x, y)| (j + x, a + y));
        assert_eq!(totals, (6, 15));
    }
    assert_eq!(
        report[0].errors,
        [
            JobErrorMetrics {
                error_kind: "other".into(),
                jobs: 2,
                attempts: 9,
                terminal_failures: 2
            },
            JobErrorMetrics {
                error_kind: "timeout".into(),
                jobs: 1,
                attempts: 2,
                terminal_failures: 0
            }
        ]
    );
    assert_eq!(report[1].embedding_batch_cardinality_failures, Some(1));
    assert_eq!(report[0].embedding_batch_cardinality_failures, None);
    assert_eq!(report[2].embedding_batch_cardinality_failures, None);
    let reviews = &report[3];
    assert_eq!(reviews.oldest_ready_age_seconds, Some(0.0));
    assert_eq!(reviews.oldest_processing_age_seconds, Some(86400.0));
    assert_eq!(reviews.expired_lease_count, 1);
    assert_eq!(reviews.lease_reclaim_count, 2);
    assert_eq!(reviews.statuses.iter().map(|s| s.jobs).sum::<i64>(), 5);
    assert!(age(now, Some("invalid".into())).is_err());
    assert_eq!(age(now, None)?, None);
    assert!(load_at(&dir.path().join("missing.db"), now).await.is_err());
    assert!(!dir.path().join("missing.db").exists());
    Ok(())
}
