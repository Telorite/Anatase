//! The exact pinned full synthetic import is retained, not stripped to the
//! selected owner. Its storage proof does not authorize an archive writer.
use super::*;
use crate::db::{
    telegram::TursoArchiveRepository, url_evidence::embedded::validate_archive_worker_mode,
};
use anyhow::{Context, ensure};
use std::fs::File;

const BLOCKED: &[(&str, RelationCapability)] = &[
    (
        "telegram_message_embeddings",
        RelationCapability::LegacyVectorOrSticker,
    ),
    (
        "telegram_message_embeddings_gemma",
        RelationCapability::LegacyVectorOrSticker,
    ),
    (
        "sticker_message_embeddings",
        RelationCapability::LegacyVectorOrSticker,
    ),
    (
        "telegram_url_shadow_observations",
        RelationCapability::UrlShadowStorageOnly,
    ),
    (
        "telegram_url_shadow_refresh_jobs",
        RelationCapability::UrlShadowStorageOnly,
    ),
];
const REFUSAL: &str =
    "native archive stage cannot select file with unported derived projection tables";

#[test]
#[ignore = "requires independent full synthetic Cursed receipt; no PG/provider/serving"]
fn exact_full_cursed_synthetic_archive_writer_refuses_without_side_effects() {
    run_on_stack(run);
}

async fn run() {
    exercise().await.unwrap();
}

async fn exercise() -> anyhow::Result<()> {
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("full.db");
    copy_pair(&source.activated, &path);
    // Test containment only, not a production owner lock. Single private
    // owner handle on the writable clone; no live source is ever opened.
    let lock = File::options()
        .write(true)
        .create_new(true)
        .open(dir.path().join("owner.lock"))?;
    lock.try_lock()?;
    let original = owner_checkpoint::closed_image(&path);
    let before = owner_checkpoint::full_state(&path, &source, plan).await?;
    ensure!(
        owner_checkpoint::closed_image(&path) == original,
        "read-only full synthetic sanity changed bytes"
    );
    let expected = expected_rows(&source.expected);
    let roles: BTreeMap<_, _> = corrective_relations().collect();
    ensure!(
        roles.len() == 66
            && expected.keys().map(String::as_str).collect::<BTreeSet<_>>()
                == roles.keys().copied().collect()
            && plan.tables().len() == 23,
        "canonical full/selected relation inventory mismatch"
    );
    for (name, role) in BLOCKED {
        ensure!(
            roles.get(name) == Some(role) && !plan.tables().contains(name),
            "unexpected derived relation coverage"
        );
    }
    let db = database(&path).await;
    {
        let conn = db.connect()?;
        let reason = plan
            .validate_relations(&conn)
            .await
            .err()
            .context("selected projection admitted full import")?
            .to_string();
        ensure!(
            reason.contains("native runtime projection refusal"),
            "unexpected selected projection refusal class"
        );
        // Every blocked canonical relation is installed in this exact full
        // import, independent of whether it currently contains any rows.
        for (name, _) in BLOCKED {
            ensure!(
                conn.query(
                    "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1",
                    (*name,)
                )
                .await?
                .next()
                .await?
                .is_some(),
                "missing retained derived relation"
            );
        }
        // All existing combinations are checked, including the QR shadow
        // enqueue and Gemma generation flags. None owns all five domains.
        for qr in [false, true] {
            for queue in [false, true] {
                for generation in [false, true] {
                    let err = validate_archive_worker_mode(&conn, qr, queue, generation)
                        .await
                        .err()
                        .context("full derived closure unexpectedly admitted")?;
                    ensure!(
                        err.to_string() == REFUSAL,
                        "unexpected full-derived refusal class"
                    );
                }
            }
        }
    }
    // Existing direct repository boundaries: no bypass by opening a lower
    // adapter. They must fail before any archive write or poll initialization.
    let plain = TursoArchiveRepository::from_database(
        db.clone(),
        CHAT,
        plan.archive.message,
        plan.archive.edit,
    )
    .await;
    ensure!(
        plain
            .err()
            .context("full plain archive writer admitted")?
            .to_string()
            == REFUSAL,
        "unexpected plain archive refusal class"
    );
    let derived = TursoArchiveRepository::from_database_with_gemma2_worker(
        db.clone(),
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("missing QR floor")?,
        plan.gemma_generation_floor.context("missing Gemma floor")?,
    )
    .await;
    ensure!(
        derived
            .err()
            .context("full Gemma archive writer admitted")?
            .to_string()
            == REFUSAL,
        "unexpected Gemma archive refusal class"
    );
    drop(db);
    // Engine close on disposable writable handle can checkpoint WAL. Exact
    // typed rows, full DDL, import ledger, all source floors and FKs remain
    // checked, and original independently pinned artifacts are unchanged.
    ensure!(
        owner_checkpoint::full_state(&path, &source, plan).await? == before,
        "refused full writer changed retained data/schema/allocators"
    );
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
    drop(lock);
    println!(
        "synthetic_full_import_writer_refusal relations=66 rows=251 selected_projection_relations=23 derived_blocked=5 guard_modes=8 direct_constructor_refusals=2 typed_state_unchanged=true writable_target_supported=false runtime_admission=false"
    );
    Ok(())
}
