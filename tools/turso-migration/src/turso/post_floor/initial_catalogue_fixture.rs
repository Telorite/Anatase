//! Existing independently pinned synthetic 251-row origin only.
//! No application owner, actual source, receipt mint, or serving.
use super::{verify_cursed_read_only_origin_with_legacy, PostFloorAuditInputs};
use anyhow::{ensure, Context, Result};
use std::{fs, path::PathBuf};
use turso::transaction::TransactionBehavior;

#[tokio::test]
#[ignore = "requires exact existing independent synthetic251 post-floor fixture"]
async fn synthetic_initial_catalogue_transaction_refuses_drift_and_rolls_back() -> Result<()> {
    let dir = PathBuf::from(std::env::var(
        "ANATASE_TEST_INITIAL_CATALOGUE_SYNTHETIC_DIR",
    )?);
    let digest = std::env::var("ANATASE_TEST_INITIAL_CATALOGUE_PINS_SHA256")?;
    ensure!(
        dir.is_absolute()
            && dir.canonicalize()? == dir
            && matches!(
                digest.as_str(),
                "683c7c2db7e40c483e30f8f3fecdcb1cbb32c158433363d9c12740e72c2d253d"
                    | "abfb22c750ca62c85548ee3c0a0a477cd1384620ae772725654d473aa8c510ef"
            ),
        "expected independently pinned synthetic251 fixture"
    );
    let snapshot = dir.join("final.jsonl");
    let manifest = dir.join("native-manifest.json");
    let sequences = dir.join("sequences.json");
    let floor = dir.join("post-floor-seed.stdout");
    let source = dir.join("floor-only-copy.db");
    let pins = dir.join("post-floor-pins.json");
    let origin = verify_cursed_read_only_origin_with_legacy(
        &PostFloorAuditInputs {
            snapshot: &snapshot,
            native_manifest: &manifest,
            sequences: &sequences,
            floor_report: &floor,
            target: &source,
            pins: &pins,
            approved_pins_sha256: &digest,
            target_quiesced: true,
        },
        123456,
        -1004242,
    )
    .await?;
    ensure!(
        origin.storage().rows == 251
            && origin.rag().ready_wrong_model == 1
            && origin.rag().processing_incomplete_claim == 1,
        "unexpected synthetic origin; storage test is not runtime compatibility"
    );
    origin.require_same_quiescent_target_bytes(&source)?;
    let tmp = tempfile::tempdir()?;
    let stage = tmp.path().join("stage.db");
    fs::copy(&source, &stage)?;
    fs::copy(
        source.with_extension("db-wal"),
        stage.with_extension("db-wal"),
    )?;
    origin.require_same_quiescent_target_bytes(&stage)?;
    {
        let db = turso::Builder::new_local(stage.to_str().context("non-UTF8 synthetic copy")?)
            .experimental_multiprocess_wal(false)
            .read_only(true)
            .build()
            .await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        origin.verify_initial_catalogue_on(&tx).await?;
        tx.commit().await?;
    }
    origin.require_same_quiescent_target_bytes(&stage)?;
    // The following mutations are confined to the typed disposable fixture,
    // with an explicit rollback at each boundary, not the approved artifacts.
    {
        let db = turso::Builder::new_local(stage.to_str().context("non-UTF8 synthetic copy")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        for sql in [
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_id'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_rows_sha256'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='snapshot_watermark'",
            "UPDATE _turso_migration_meta SET value='synthetic-invalid' WHERE key='last_change_seq'",
            "DELETE FROM _turso_migration_meta WHERE key='snapshot_import_complete'",
            "UPDATE _turso_migration_meta SET value='0'||value WHERE key='native_batch_size'",
            "UPDATE _turso_migration_batches SET checksum='synthetic-invalid' WHERE batch_no=0",
            "DELETE FROM _turso_migration_batches WHERE batch_no=0",
            "UPDATE sqlite_sequence SET seq=seq-1 WHERE name='telegram_messages'",
            "DROP INDEX telegram_message_reactions_unique_event_idx",
            "CREATE TABLE synthetic_unexpected_catalogue(id INTEGER PRIMARY KEY)",
        ] {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).await?;
            origin.verify_initial_catalogue_on(&tx).await?;
            tx.execute(sql, ()).await?;
            assert!(origin.verify_initial_catalogue_on(&tx).await.is_err(), "initial catalogue accepted synthetic corruption");
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        {
            let mut rows = tx
                .query("SELECT nextval('anatase_profile_observation_ids')", ())
                .await?;
            assert!(rows.next().await?.is_some());
            assert!(rows.next().await?.is_none());
        }
        assert!(origin.verify_initial_catalogue_on(&tx).await.is_err());
        tx.rollback().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        origin.verify_initial_catalogue_on(&tx).await?;
        tx.commit().await?;
    }
    origin.require_same_quiescent_target_bytes(&source)?;
    Ok(())
}
