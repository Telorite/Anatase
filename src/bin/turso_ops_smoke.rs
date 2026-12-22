//! Stream-B runtime entry point for the opt-in Turso ops store.
//! Synthetic data only; opens a local Turso file DB, runs the
//! inbox -> claim -> ack vertical, then reopens the same file
//! (process-level restart proof) and verifies persisted state.
//! PostgreSQL remains the bot's default backend; this binary
//! exists to demonstrate the Turso selection explicitly.
//!
//! Usage: turso_ops_smoke --path=<db-file> [--phase ingest|claim-ack|verify|all]

use std::path::PathBuf;

use tg_ai_bot_teloxide::db::turso_ops::{
    InboxEvent, OpsStore, OutboxSpec, TursoOpsStore, ops_backend_from_value,
};

const NOW: i64 = 1_700_000_000_000;

fn synthetic_event() -> InboxEvent {
    InboxEvent {
        event_key: "smoke-event-1".to_string(),
        chat_id: 4242,
        message_id: 1,
        payload: Some(r#"{"update_id":1,"text":"synthetic"}"#.to_string()),
        received_at_ms: NOW,
        actor: "smoke".to_string(),
        outbox: vec![
            OutboxSpec {
                kind: "notify".to_string(),
                payload: Some("hello".to_string()),
            },
            OutboxSpec {
                kind: "audit".to_string(),
                payload: None,
            },
        ],
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let get = |name: &str| {
        args.iter()
            .find_map(|a| a.strip_prefix(&format!("--{name}=")).map(|v| v.to_string()))
    };
    let path = PathBuf::from(
        get("path")
            .ok_or("usage: turso_ops_smoke --path=<db> [--phase=ingest|claim-ack|verify|all]")?,
    );
    let phase = get("phase").unwrap_or_else(|| "all".to_string());
    let selection = ops_backend_from_value(Some("turso"))?;
    println!(
        "OPS_SELECTION backend={selection:?} engine=turso-fork-0.9.0-pre.8@8e0e3964 path={}",
        path.display()
    );

    let store = TursoOpsStore::open(&path).await?;
    match phase.as_str() {
        "ingest" => {
            let out = store.ingest(synthetic_event()).await?;
            println!(
                "INGESTED event={} duplicate={}",
                out.event_key, out.duplicate
            );
            println!("STATS {:?}", store.stats().await?);
        }
        "claim-ack" => {
            let lease = store
                .claim_next("worker-smoke", 60_000, NOW + 1_000)
                .await?
                .ok_or("no claimable outbox entry")?;
            println!(
                "CLAIMED outbox={} kind={} gen={}",
                lease.outbox_id, lease.kind, lease.generation
            );
            let ack = store.ack(&lease, NOW + 2_000).await?;
            println!("ACKED outcome={ack:?}");
            println!("STATS {:?}", store.stats().await?);
        }
        "verify" => {
            println!("STATS {:?}", store.stats().await?);
            println!("TRAIL {:?}", store.trail("smoke-event-1").await?);
        }
        "all" => {
            let out = store.ingest(synthetic_event()).await?;
            println!(
                "INGESTED event={} duplicate={}",
                out.event_key, out.duplicate
            );
            let dup = store.ingest(synthetic_event()).await?;
            println!("REINGESTED_DUPLICATE={}", dup.duplicate);
            let lease = store
                .claim_next("worker-smoke", 60_000, NOW + 1_000)
                .await?
                .ok_or("no claimable outbox entry")?;
            println!(
                "CLAIMED outbox={} kind={} gen={}",
                lease.outbox_id, lease.kind, lease.generation
            );
            println!("ACKED outcome={:?}", store.ack(&lease, NOW + 2_000).await?);
            println!(
                "ACK_AGAIN outcome={:?}",
                store.ack(&lease, NOW + 3_000).await?
            );
            println!("STATS {:?}", store.stats().await?);
            drop(store);
            // Restart: fresh process-equivalent open of the same file.
            let reopened = TursoOpsStore::open(&path).await?;
            let stats = reopened.stats().await?;
            println!("REOPEN_STATS {stats:?}");
            println!("REOPEN_TRAIL {:?}", reopened.trail("smoke-event-1").await?);
            assert_eq!(stats.inbox_total, 1);
            assert_eq!(stats.outbox_done, 1);
            assert_eq!(
                stats.outbox_pending, 1,
                "second outbox row (audit) still pending"
            );
            println!("RESTART_OK");
        }
        other => return Err(format!("unknown phase {other}").into()),
    }
    Ok(())
}
