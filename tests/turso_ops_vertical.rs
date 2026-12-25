//! Stream-B integration tests: Turso ops vertical (opt-in).
//! All stores are temp files; time is injected, never wall-clock.
#![cfg(feature = "turso-ops")]

use std::path::PathBuf;

use tg_ai_bot_teloxide::db::turso_ops::{
    AckOutcome, InboxEvent, OpsBackend, OpsError, OpsStore, OutboxSpec, TursoOpsStore,
    ops_backend_from_value,
};

const NOW: i64 = 1_700_000_000_000;

fn temp_path(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("anatase-turso-ops-{}-{tag}.db", std::process::id()));
    let _ = std::fs::remove_file(&dir);
    let _ = std::fs::remove_file(format!("{}-wal", dir.display()));
    let _ = std::fs::remove_file(format!("{}-shm", dir.display()));
    let _ = std::fs::remove_file(format!("{}.db-log", dir.display()));
    dir
}

fn event(key: &str, kinds: &[&str]) -> InboxEvent {
    InboxEvent {
        event_key: key.to_string(),
        chat_id: 4242,
        message_id: 7,
        payload: Some("synthetic".to_string()),
        received_at_ms: NOW,
        actor: "test".to_string(),
        outbox: kinds
            .iter()
            .map(|k| OutboxSpec {
                kind: (*k).to_string(),
                payload: Some(format!("p-{k}")),
            })
            .collect(),
    }
}

#[tokio::test]
async fn ingest_claim_ack_and_restart_persistence() {
    let path = temp_path("happy");
    let store = TursoOpsStore::open(&path).await.unwrap();
    let caps = store.capabilities();
    assert!(caps.atomic_multi_write && caps.leases && caps.cas && !caps.mvcc);
    let out = store
        .ingest(event("e1", &["notify", "audit"]))
        .await
        .unwrap();
    assert!(!out.duplicate);
    // Duplicate ingest: idempotent, no second outbox/trail rows.
    let dup = store
        .ingest(event("e1", &["notify", "audit"]))
        .await
        .unwrap();
    assert!(dup.duplicate);
    let stats = store.stats().await.unwrap();
    assert_eq!(stats.inbox_total, 1);
    assert_eq!(stats.outbox_pending, 2);
    assert_eq!(stats.trail_total, 1);
    let lease = store
        .claim_next("worker-a", 60_000, NOW + 1_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.kind, "notify", "claims in id order");
    assert_eq!(
        store.ack(&lease, NOW + 2_000).await.unwrap(),
        AckOutcome::Applied
    );
    assert_eq!(
        store.ack(&lease, NOW + 3_000).await.unwrap(),
        AckOutcome::AlreadyDone
    );
    let trail = store.trail("e1").await.unwrap();
    let actions: Vec<&str> = trail.iter().map(|t| t.action.as_str()).collect();
    assert_eq!(
        actions,
        ["ingested", "claimed", "acked"],
        "ack retry writes no second trail row"
    );
    drop(store);
    // Restart: fresh open of the same file sees durable state.
    let reopened = TursoOpsStore::open(&path).await.unwrap();
    let stats = reopened.stats().await.unwrap();
    assert_eq!(stats.inbox_total, 1);
    assert_eq!(stats.outbox_done, 1);
    assert_eq!(stats.outbox_pending, 1);
    assert_eq!(reopened.trail("e1").await.unwrap().len(), 3);
}

#[tokio::test]
async fn ingest_rolls_back_entirely_on_outbox_unique_violation() {
    let path = temp_path("rollback");
    let store = TursoOpsStore::open(&path).await.unwrap();
    // Duplicate kind within one ingest violates UNIQUE(event_key,kind)
    // on the second outbox row: the whole tx (inbox included) rolls back.
    let result = store.ingest(event("e2", &["notify", "notify"])).await;
    assert!(
        matches!(result, Err(OpsError::InvalidInput(_))),
        "duplicate outbox kind rejected before any write: {result:?}"
    );
    let stats = store.stats().await.unwrap();
    assert_eq!(stats.inbox_total, 0, "inbox insert rolled back with the tx");
    assert_eq!(stats.outbox_pending, 0);
    assert_eq!(stats.trail_total, 0);
    // And the event can be ingested cleanly afterwards.
    let ok = store.ingest(event("e2", &["notify"])).await.unwrap();
    assert!(!ok.duplicate);
}

#[tokio::test]
async fn concurrent_claimants_exactly_one_wins_and_stale_ack_rejected() {
    let path = temp_path("claim");
    let store = TursoOpsStore::open(&path).await.unwrap();
    store.ingest(event("e3", &["notify"])).await.unwrap();
    let a = std::sync::Arc::clone(&store);
    let b = std::sync::Arc::clone(&store);
    let (first, second) = tokio::join!(
        a.claim_next("worker-a", 1_000, NOW),
        b.claim_next("worker-b", 1_000, NOW),
    );
    let leases: Vec<_> = [first, second]
        .into_iter()
        .filter_map(|r| r.unwrap())
        .collect();
    assert_eq!(
        leases.len(),
        1,
        "exactly one claimant wins the single entry"
    );
    let winner = leases.into_iter().next().unwrap();
    // Loser sees nothing claimable (entry leased, unexpired).
    assert!(
        store
            .claim_next("worker-b", 1_000, NOW)
            .await
            .unwrap()
            .is_none()
    );
    // After expiry, the other worker reclaims with a higher generation.
    let reclaimed = store
        .claim_next("worker-b", 1_000, NOW + 2_000)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(reclaimed.generation, winner.generation);
    assert!(reclaimed.generation > winner.generation);
    // Stale ack from the dispossessed owner is rejected.
    let stale = store.ack(&winner, NOW + 2_500).await;
    assert_eq!(stale, Err(OpsError::StaleLease));
    // Current owner's ack applies exactly once.
    assert_eq!(
        store.ack(&reclaimed, NOW + 2_500).await.unwrap(),
        AckOutcome::Applied
    );
    assert_eq!(
        store.ack(&reclaimed, NOW + 2_600).await.unwrap(),
        AckOutcome::AlreadyDone
    );
    let acked: Vec<_> = store
        .trail("e3")
        .await
        .unwrap()
        .into_iter()
        .filter(|t| t.action == "acked")
        .collect();
    assert_eq!(
        acked.len(),
        1,
        "exactly one acked trail row despite retries"
    );
}

#[tokio::test]
async fn ack_after_lease_expiry_is_stale_even_without_reclaim() {
    let path = temp_path("expiry");
    let store = TursoOpsStore::open(&path).await.unwrap();
    store.ingest(event("e4", &["notify"])).await.unwrap();
    let lease = store
        .claim_next("worker-a", 1_000, NOW)
        .await
        .unwrap()
        .unwrap();
    // now == expires is already stale (live iff now < expires).
    assert_eq!(
        store.ack(&lease, NOW + 1_000).await,
        Err(OpsError::StaleLease)
    );
    assert_eq!(store.stats().await.unwrap().outbox_done, 0);
}

#[tokio::test]
async fn backend_selection_defaults_to_postgres_and_mvcc_is_unsupported() {
    assert_eq!(
        ops_backend_from_value(None).unwrap(),
        OpsBackend::PostgresDefault
    );
    assert_eq!(
        ops_backend_from_value(Some("postgres")).unwrap(),
        OpsBackend::PostgresDefault
    );
    assert_eq!(
        ops_backend_from_value(Some("turso")).unwrap(),
        OpsBackend::Turso
    );
    assert!(ops_backend_from_value(Some("sqlite")).is_err());
    let path = temp_path("mvcc");
    match TursoOpsStore::open_mvcc(&path).await {
        Err(OpsError::Unsupported(_)) => {}
        Ok(_) => panic!("MVCC must be explicit Unsupported, got Ok"),
        Err(e) => panic!("MVCC must be explicit Unsupported, got Err({e:?})"),
    }
}

#[tokio::test]
async fn ack_rejections_boundaries_and_restart_lease() {
    let path = temp_path("ack-reject");
    let store = TursoOpsStore::open(&path).await.unwrap();
    // Empty queue claims nothing; unknown trail is empty.
    assert!(store.claim_next("w", 1_000, NOW).await.unwrap().is_none());
    assert!(store.trail("nope").await.unwrap().is_empty());
    // Validation.
    let mut bad = event("bad", &["notify"]);
    bad.event_key = String::new();
    assert!(matches!(
        store.ingest(bad).await,
        Err(OpsError::InvalidInput(_))
    ));
    store.ingest(event("e5", &["notify"])).await.unwrap();
    assert!(matches!(
        store.claim_next("", 1_000, NOW).await,
        Err(OpsError::InvalidInput(_))
    ));
    assert!(matches!(
        store.claim_next("w", 0, NOW).await,
        Err(OpsError::InvalidInput(_))
    ));
    // Nonexistent outbox id must NOT masquerade as AlreadyDone.
    let ghost = tg_ai_bot_teloxide::db::turso_ops::Lease {
        outbox_id: 999_999,
        event_key: "e5".to_string(),
        kind: "notify".to_string(),
        payload: None,
        owner: "w".to_string(),
        generation: 1,
        expires_at_ms: NOW + 60_000,
    };
    assert!(
        matches!(store.ack(&ghost, NOW).await, Err(OpsError::NotFound(_))),
        "ack of unknown id must be NotFound, not AlreadyDone"
    );
    // Live lease: wrong owner rejected; expires-1 ack succeeds.
    let lease = store
        .claim_next("worker-a", 1_000, NOW)
        .await
        .unwrap()
        .unwrap();
    let mut forged = lease.clone();
    forged.owner = "worker-b".to_string();
    assert_eq!(
        store.ack(&forged, NOW + 999).await,
        Err(OpsError::StaleLease)
    );
    assert_eq!(
        store.ack(&lease, NOW + 999).await.unwrap(),
        AckOutcome::Applied
    );
    // Done-by-other is stale, not AlreadyDone.
    let mut other = lease.clone();
    other.owner = "worker-b".to_string();
    assert_eq!(
        store.ack(&other, NOW + 999).await,
        Err(OpsError::StaleLease)
    );
    // Reclaim boundary: at exactly expires the lease is claimable.
    store.ingest(event("e6", &["notify"])).await.unwrap();
    let first = store
        .claim_next("worker-a", 1_000, NOW)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .claim_next("worker-b", 1_000, NOW + 999)
            .await
            .unwrap()
            .is_none()
    );
    let reclaimed = store
        .claim_next("worker-b", 1_000, NOW + 1_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.generation, first.generation + 1);
    assert_eq!(reclaimed.outbox_id, first.outbox_id);
    // Unacked lease survives restart and can still ack after reopen.
    drop(store);
    let reopened = TursoOpsStore::open(&path).await.unwrap();
    assert_eq!(
        reopened.ack(&reclaimed, NOW + 1_500).await.unwrap(),
        AckOutcome::Applied
    );
    // Payload None round-trips as None through claim.
    let mut ev = event("e7", &["notify"]);
    ev.payload = None;
    ev.outbox[0].payload = None;
    reopened.ingest(ev).await.unwrap();
    let l7 = reopened
        .claim_next("worker-a", 1_000, NOW + 2_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(l7.payload, None);
}

#[cfg(not(feature = "moderation"))]
#[path = "../src/db/native_decision_change.rs"]
#[allow(dead_code)]
mod no_moderation_decision_change;

#[cfg(not(feature = "moderation"))]
#[tokio::test]
async fn archive_only_edit_without_moderation_accepts_no_decision_closure() -> anyhow::Result<()> {
    use no_moderation_decision_change as change;
    let db = turso::Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, text TEXT)",
        (),
    )
    .await?;
    conn.execute("INSERT INTO telegram_messages VALUES(1,2,'before')", ())
        .await?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    assert!(!change::has_closure(&tx).await?);
    let old = change::before_message_change(&tx, 1, 2).await?;
    assert!(old.is_none());
    tx.execute("UPDATE telegram_messages SET text='after'", ())
        .await?;
    change::after_message_change(&tx, old, chrono::Utc::now()).await?;
    tx.commit().await?;
    let mut rows = conn.query("SELECT text FROM telegram_messages", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "after");
    Ok(())
}

#[cfg(not(feature = "moderation"))]
#[tokio::test]
async fn archive_edit_without_moderation_refuses_any_decision_closure_shape() -> anyhow::Result<()>
{
    use no_moderation_decision_change as change;
    let names = [
        "moderation_decision_jobs",
        "spam_label_events",
        "telegram_new_user_profile_audits",
        "telegram_risk_captcha_challenges",
    ];
    // Every individual sentinel is enough; the four together are not an
    // admission proof either. SQLite identifier case must not hide a table.
    for selected in names
        .iter()
        .map(|name| vec![*name])
        .chain([names.to_vec(), vec!["SPAM_LABEL_EVENTS"]])
    {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute(
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, text TEXT)",
            (),
        )
        .await?;
        conn.execute("INSERT INTO telegram_messages VALUES(1,2,'before')", ())
            .await?;
        for name in selected {
            conn.execute(&format!("CREATE TABLE {name}(id INTEGER)"), ())
                .await?;
        }
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        assert!(change::has_closure(&tx).await.is_err());
        assert!(change::before_message_change(&tx, 1, 2).await.is_err());
        assert!(
            change::after_message_change(&tx, None, chrono::Utc::now())
                .await
                .is_err()
        );
        tx.rollback().await?;
        let mut rows = conn.query("SELECT text FROM telegram_messages", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "before");
    }
    Ok(())
}
