//! Private unscoped aggregate diagnostic. No production admission or config loading.
use super::{audit_exact_post_floor, LegacyAuditSelection, PostFloorAuditInputs};
use anyhow::{ensure, Context, Result};
use std::{env, path::PathBuf};

fn path(name: &str) -> Result<PathBuf> {
    Ok(PathBuf::from(
        env::var_os(name).context("missing diagnostic path")?,
    ))
}

async fn diagnostic() -> Result<()> {
    ensure!(
        env::var("ANATASE_OFFLINE_DISPOSITION_TARGET_QUIESCED").as_deref() == Ok("true")
            && env::var("ANATASE_OFFLINE_DISPOSITION_MODE").as_deref() == Ok("global"),
        "explicit quiescent global diagnostic required"
    );
    let snapshot = path("ANATASE_OFFLINE_DISPOSITION_SNAPSHOT")?;
    let native_manifest = path("ANATASE_OFFLINE_DISPOSITION_NATIVE_MANIFEST")?;
    let sequences = path("ANATASE_OFFLINE_DISPOSITION_SEQUENCES")?;
    let floor_report = path("ANATASE_OFFLINE_DISPOSITION_FLOOR_REPORT")?;
    let target = path("ANATASE_OFFLINE_DISPOSITION_TARGET")?;
    let pins = path("ANATASE_OFFLINE_DISPOSITION_PINS")?;
    let pins_sha = env::var("ANATASE_OFFLINE_DISPOSITION_PINS_SHA256")?;
    let expected_rows: usize = env::var("ANATASE_OFFLINE_DISPOSITION_EXPECTED_ROWS")?.parse()?;
    ensure!(
        expected_rows > 0,
        "missing independently observed row census"
    );
    let inputs = PostFloorAuditInputs {
        snapshot: &snapshot,
        native_manifest: &native_manifest,
        sequences: &sequences,
        floor_report: &floor_report,
        target: &target,
        pins: &pins,
        approved_pins_sha256: &pins_sha,
        target_quiesced: true,
    };
    // A single existing full exact reconciliation. Do not select or infer
    // a bot/chat. This proves global storage census only.
    let (mut origin, rag, _) =
        audit_exact_post_floor(&inputs, true, false, None, LegacyAuditSelection::Unscoped).await?;
    let legacy = origin
        .reconciled
        .legacy_disposition
        .take()
        .context("missing legacy aggregate")?;
    let storage = origin.into_storage_audit()?;
    let rag = rag.context("missing global RAG aggregate")?;
    ensure!(
        !storage.writable_target_supported
            && !rag.native_revision_epoch_qualified
            && storage.rows == expected_rows
            && storage.table_counts.len() == 66
            && storage.foreign_keys == 32
            && storage.serial_floors == 32
            && storage.observation_allocator_verified
            && storage.table_counts.get("telegram_update_inbox") == Some(&legacy.total)
            && legacy.total
                == legacy
                    .done
                    .checked_add(legacy.dead)
                    .and_then(|x| x.checked_add(legacy.pending))
                    .context("legacy count overflow")?
            && legacy.pending_selected_envelope_uncertain == 0
            && legacy.pending_foreign_scope_uncertain == 0
            && legacy.pending
                == legacy
                    .pending_unscoped_envelope_uncertain
                    .checked_add(legacy.pending_malformed_envelope_uncertain)
                    .context("legacy pending count overflow")?,
        "aggregate contract mismatch"
    );
    // No selected/foreign claims, no row identities, no typed row hash.
    println!("offline_disposition scope=global rows={} tables={} foreign_keys={} serial_floors={} named_allocator_verified={} total={} done={} dead={} pending={} unscoped_uncertain={} malformed_uncertain={} requires_reconciliation={} ready_wrong_model={} ready_missing_payload={} nonready_payload_retained={} processing_incomplete_claim={} nonprocessing_retained_lease={} negative_attempts={} zero_generation_rows={} gemma2_clock={} max_retained_generation={} ready_gemma2={} rag_parent_rows={} rag_history_rows={} runtime_supported=false",
        storage.rows, storage.table_counts.len(), storage.foreign_keys, storage.serial_floors,
        storage.observation_allocator_verified, legacy.total, legacy.done, legacy.dead, legacy.pending,
        legacy.pending_unscoped_envelope_uncertain, legacy.pending_malformed_envelope_uncertain,
        legacy.requires_reconciliation(), rag.ready_wrong_model, rag.ready_missing_payload,
        rag.nonready_payload_retained, rag.processing_incomplete_claim, rag.nonprocessing_retained_lease,
        rag.negative_attempts, rag.zero_generation_rows, rag.gemma2_clock, rag.gemma2_max_retained_generation,
        rag.gemma2_status_counts.get("ready").context("missing ready count")?,
        rag.historical_job_counts.get("post_comment_jobs").context("missing RAG parent count")?,
        rag.historical_job_counts.get("post_history_entries").context("missing RAG history count")?);
    Ok(())
}

#[tokio::test]
#[ignore = "requires independently approved immutable post-floor artifacts; read-only isolated namespace"]
async fn offline_cursed_legacy_and_rag_disposition() {
    // No raw errors, paths, identifiers, payloads or model names.
    assert!(
        diagnostic().await.is_ok(),
        "offline disposition audit refused"
    );
}
