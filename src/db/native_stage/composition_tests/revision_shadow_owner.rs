//! Independent exact synthetic full66 document-v3 source to a new selected
//! queue-only revision owner. Separate version-13 synthetic activation
//! witness provenance only; no actual data,
//! observation materialization, provider, ordinary startup or public server.
use super::*;
use crate::{
    db::{
        telegram::TursoArchiveRepository,
        url_evidence::{QrUrlEvidence, QrUrlRelation},
    },
    features::{
        jobs::claim::CasResult,
        search_turso::readiness::{self, NativeSearchPublisher, ShadowPin},
    },
};
use anyhow::{Context, ensure};

#[tokio::test]
#[ignore = "requires independent corrective66 document v3 synthetic receipt and disposable PG16 lexical fixture; no serving"]
async fn actual_synthetic_revision_dual_worker_queue_owner() -> anyhow::Result<()> {
    run(false, false).await
}

#[tokio::test]
#[ignore = "requires independent corrective66 document v3 synthetic receipt and disposable PG16 lexical fixture; no serving"]
async fn actual_synthetic_revision_dual_worker_durable_witness() -> anyhow::Result<()> {
    run(true, false).await
}

#[tokio::test]
#[ignore = "requires independent corrective66 document v3 synthetic receipt and disposable PG16 lexical fixture; no serving"]
async fn actual_synthetic_revision_dual_worker_soft_delete_metadata() -> anyhow::Result<()> {
    run(false, true).await
}

async fn run(durable: bool, deletion_metadata: bool) -> anyhow::Result<()> {
    let (source, activated, pins, expected, base, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    let before = [
        hash(&source),
        hash(&wal(&source)),
        hash(&activated),
        hash(&wal(&activated)),
    ];
    ensure!(before == pins, "independent synthetic source pin mismatch");
    let floor = expected_floors(&expected)["telegram_url_shadow_refresh_jobs"];
    let plan = NativeProjectionPlan {
        shadow_queue_floor: Some(floor),
        ..base
    };
    ensure!(
        plan.tables().len() == 22 && base.tables().len() == 21,
        "unexpected combined synthetic table count"
    );
    ensure!(
        plan.tables()
            .difference(&base.tables())
            .copied()
            .collect::<Vec<_>>()
            == ["telegram_url_shadow_refresh_jobs"],
        "unexpected combined synthetic source selection"
    );
    ensure!(
        NativeProjectionPlan {
            shadow_queue_floor: Some(floor - 1),
            ..plan
        }
        .objects()
        .is_err(),
        "wrong independent floor accepted"
    );
    let dir = tempfile::tempdir()?;
    let immutable = dir.path().join("pristine.db");
    let full = dir.path().join("floor-only.db");
    let path = dir.path().join("selected.db");
    copy_pair(&source, &immutable);
    copy_pair(&activated, &full);
    let a = database(&immutable).await;
    let b = database(&full).await;
    let ac = a.connect()?;
    let bc = b.connect()?;
    let mut total = 0;
    for (name, n) in expected_rows(&expected) {
        let src = row_bag(&ac, &name).await;
        let dst = row_bag(&bc, &name).await;
        ensure!(
            src == dst && src.values().sum::<usize>() == n,
            "independent synthetic typed bag mismatch: {name}"
        );
        total += n;
    }
    ensure!(
        total == 292,
        "unexpected independent synthetic source row census"
    );
    ensure!(
        plan.validate_relations(&bc).await.is_err(),
        "full import was admitted by selected plan"
    );
    let n = plan
        .tables()
        .iter()
        .map(|name| expected_rows(&expected)[*name])
        .sum::<usize>();
    ensure!(
        create_projection(&bc, &path, plan, &expected).await == n && n < total,
        "selected typed source projection mismatch"
    );
    let legacy_path = dir.path().join("legacy-selected.db");
    if durable {
        let count = base
            .tables()
            .iter()
            .map(|name| expected_rows(&expected)[*name])
            .sum::<usize>();
        ensure!(
            create_projection(&bc, &legacy_path, base, &expected).await == count,
            "legacy selected typed projection mismatch"
        );
    }
    async fn meta(c: &Connection, key: &str) -> anyhow::Result<String> {
        let mut r = c
            .query(
                "SELECT value FROM _turso_migration_meta WHERE key=?",
                (key,),
            )
            .await?;
        let v = r
            .next()
            .await?
            .context("missing independent source metadata")?
            .get::<String>(0)?;
        ensure!(r.next().await?.is_none(), "duplicate source metadata");
        Ok(v)
    }
    let snapshot = meta(&ac, "snapshot_id").await?;
    let capture = meta(&ac, "last_change_seq").await?.parse::<i64>()?;
    ensure!(
        snapshot == origin.snapshot
            && snapshot == meta(&bc, "snapshot_id").await?
            && capture == 0
            && capture == meta(&bc, "last_change_seq").await?.parse::<i64>()?,
        "independent source identity mismatch"
    );
    drop(ac);
    drop(bc);
    drop(a);
    drop(b);
    let native = database(&path).await;
    ensure!(
        base.validate_relations(&native.connect()?).await.is_err(),
        "old selected plan admitted combined catalogue"
    );
    let proof = AuditedProjectionProof {
        native: native.clone(),
        plan,
        origin_snapshot: snapshot.clone(),
        capture_seq: capture,
        scope: CHAT,
        receipt_sha256: origin.receipt_sha,
    };
    proof.validate_initial().await?;
    let wrong = AuditedProjectionProof {
        receipt_sha256: "0".repeat(64),
        ..proof.clone()
    };
    ensure!(
        wrong.validate_initial().await.is_err(),
        "wrong source receipt admitted"
    );
    drop(wrong);
    let pin = ShadowPin {
        instance_id: "fixture-a".into(),
        scope_chat_id: CHAT,
        snapshot_id: snapshot,
        capture_seq: capture,
        public_metadata: true,
        gemma2_model: Some("synthetic-512".into()),
        pg_lexical_profile: Some(revision_writer::profile().await?),
    };
    let out = dir.path().join("generations");
    std::fs::create_dir(&out)?;
    let manifest = dir.path().join("ready.json");
    let generic = NativeSearchPublisher::new(native.clone(), pin.clone(), &out, &manifest)?;
    ensure!(
        generic.refresh().await.is_err() && !manifest.exists(),
        "partial projection masqueraded as import"
    );
    drop(generic);
    let (publisher, gate) =
        readiness::activate_verified_projection(proof.clone(), pin.clone(), &out, &manifest)
            .await?;
    publisher.refresh().await?;
    let baseline_reader = publisher.open_revision_current().await?;
    let receipt_bytes = std::fs::read(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")?)?;
    ensure!(
        proof.receipt_sha256() == CORRECTIVE_V3_RECEIPT_SHA,
        "independent V3 receipt differs"
    );
    let receipt_sha = CORRECTIVE_V3_RECEIPT_SHA;
    let witness = dir.path().join("selected13-activation.json");
    let approved = if durable {
        // Seal only before mutation; the returned digest is the retained
        // independent test approval, not recomputed to admit disk content.
        let digest =
            readiness::seal_projection_witness(&pin, &publisher, &receipt_bytes, &witness).await?;
        let bytes = std::fs::read(&witness)?;
        ensure!(hash(&witness) == digest, "new witness pin mismatch");
        let envelope: Json = serde_json::from_slice(&bytes)?;
        ensure!(
            envelope["version"] == 13
                && envelope["plan"]["shadow_queue_floor"] == floor
                && envelope["receipt_sha256"] == receipt_sha,
            "new selected witness encoding mismatch"
        );
        ensure!(
            readiness::seal_projection_witness(&pin, &publisher, &receipt_bytes, &witness)
                .await
                .is_err(),
            "witness overwritten"
        );
        // All of these files are deliberately invalid synthetic negatives;
        // even giving the fixture digest cannot turn an old version, wrong
        // plan/floor or wrong epoch into a legitimate selected witness.
        for (label, bad) in [
            ("old-version", {
                let mut b = envelope.clone();
                b["version"] = json!(2);
                b
            }),
            ("missing-queue-plan", {
                let mut b = envelope.clone();
                b["plan"]
                    .as_object_mut()
                    .unwrap()
                    .remove("shadow_queue_floor");
                b
            }),
            ("wrong-floor", {
                let mut b = envelope.clone();
                b["plan"]["shadow_queue_floor"] = json!(floor - 1);
                b
            }),
            ("wrong-epoch", {
                let mut b = envelope.clone();
                b["activation"]["epoch"] = json!("0".repeat(64));
                b
            }),
        ] {
            let negative = dir.path().join(format!("negative-{label}.json"));
            std::fs::write(&negative, serde_json::to_vec(&bad)?)?;
            let fake_negative_pin = hash(&negative);
            ensure!(
                readiness::reopen_durable_projection(
                    native.clone(),
                    pin.clone(),
                    &out,
                    &manifest,
                    &negative,
                    &fake_negative_pin,
                    receipt_sha,
                    &receipt_bytes
                )
                .await
                .is_err(),
                "invalid synthetic witness admitted: {label}"
            );
        }
        let missing = dir.path().join("absent-witness.json");
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &missing,
                &digest,
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "missing witness admitted"
        );
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &witness,
                &"0".repeat(64),
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "wrong witness pin admitted"
        );
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &witness,
                &digest,
                &"0".repeat(64),
                &receipt_bytes
            )
            .await
            .is_err(),
            "wrong approved receipt admitted"
        );
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &witness,
                &digest,
                receipt_sha,
                b"synthetic wrong source receipt"
            )
            .await
            .is_err(),
            "wrong source receipt bytes admitted"
        );
        let mut wrong_snapshot = pin.clone();
        wrong_snapshot.snapshot_id = "0".repeat(64);
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                wrong_snapshot,
                &out,
                &manifest,
                &witness,
                &digest,
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "wrong snapshot pin admitted"
        );
        let mut wrong_pin = pin.clone();
        wrong_pin.scope_chat_id -= 1;
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                wrong_pin,
                &out,
                &manifest,
                &witness,
                &digest,
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "wrong witness scope admitted"
        );
        ensure!(
            readiness::reopen_durable_composed_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &witness,
                &digest,
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "composed mode admitted plain queue witness"
        );
        // Actual old plan on a separately prepared exact selected21 file.
        // The original document-v3 witness remains version 2/no queue field.
        let old_native = database(&legacy_path).await;
        let old_proof = AuditedProjectionProof {
            native: old_native.clone(),
            plan: base,
            ..proof.clone()
        };
        old_proof.validate_initial().await?;
        let old_out = dir.path().join("legacy-generations");
        std::fs::create_dir(&old_out)?;
        let old_manifest = dir.path().join("legacy-ready.json");
        let old_witness = dir.path().join("legacy-activation.json");
        let (old_publisher, old_gate) = readiness::activate_verified_projection(
            old_proof.clone(),
            pin.clone(),
            &old_out,
            &old_manifest,
        )
        .await?;
        old_publisher.refresh().await?;
        let old_digest =
            readiness::seal_projection_witness(&pin, &old_publisher, &receipt_bytes, &old_witness)
                .await?;
        let old_envelope: Json = serde_json::from_slice(&std::fs::read(&old_witness)?)?;
        ensure!(
            old_envelope["version"] == 2
                && old_envelope["plan"].get("shadow_queue_floor").is_none(),
            "old selected witness encoding changed"
        );
        let reason = readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &manifest,
            &old_witness,
            &old_digest,
            receipt_sha,
            &receipt_bytes,
        )
        .await
        .err()
        .context("legacy witness admitted selected22")?;
        ensure!(
            reason
                .to_string()
                .contains("native runtime projection refusal"),
            "legacy witness did not refuse selected22 catalogue: {reason}"
        );
        let reason = readiness::reopen_durable_projection(
            old_native.clone(),
            pin.clone(),
            &old_out,
            &old_manifest,
            &witness,
            &digest,
            receipt_sha,
            &receipt_bytes,
        )
        .await
        .err()
        .context("selected22 witness admitted legacy selected21")?;
        ensure!(
            reason
                .to_string()
                .contains("native runtime projection refusal"),
            "selected22 witness did not refuse legacy catalogue: {reason}"
        );
        drop(old_publisher);
        drop(old_gate);
        drop(old_proof);
        drop(old_native);
        Some(digest)
    } else {
        None
    };
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_dual_workers_for_test(
            &baseline_reader,
            CHAT - 1
        )
        .await
        .is_err(),
        "wrong scope received dual writer"
    );
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
            &baseline_reader,
            CHAT,
            plan.archive.message,
            plan.archive.edit,
            plan.qr_revision_floor.unwrap(),
            plan.gemma_generation_floor.unwrap()
        )
        .await
        .is_err(),
        "old revision writer admitted shadow queue"
    );
    let repo = TursoArchiveRepository::from_revision_reader_with_dual_workers_for_test(
        &baseline_reader,
        CHAT,
    )
    .await?;
    let mut cfg = config();
    cfg.community.instance.id = "fixture-a".into();
    cfg.community.moderation.qr_evidence_enabled = true;
    cfg.community.chats.get_mut("main").unwrap().moderation = true;
    cfg.chat_retrieval_embeddings_enabled = true;
    let message = |media: &str, text: &str, edited: Option<i64>| {
        let mut raw = json!({"message_id":850099,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":900000001_u64,"first_name":"synthetic dual revision fixture","is_bot":false},"photo":[{"file_id":format!("fixture-{media}"),"file_unique_id":media,"width":64,"height":64}],"caption":text});
        if let Some(ts) = edited {
            raw["edit_date"] = json!(ts);
        }
        serde_json::from_value::<Message>(raw).unwrap()
    };
    let query = |text| revision_writer::request(text);
    let initial = gate.current().await?;
    let saved = repo
        .persist_incoming(&message("old-photo", "dualgenerationold", None), &cfg, None)
        .await?;
    ensure!(
        saved.inserted && saved.applied && gate.current().await?.revision() > initial.revision(),
        "archive did not invalidate search source"
    );
    ensure!(
        baseline_reader
            .search_messages(&query("dualgenerationold"))
            .await
            .is_err(),
        "stale pre-insert reader accepted"
    );
    drop(baseline_reader);
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    ensure!(
        reader
            .search_messages(&query("dualgenerationold"))
            .await?
            .total_count
            == 1,
        "missing accepted source search projection"
    );
    // Existing imported QR jobs may precede the new one. Defer those known
    // synthetic jobs via actual failure, not raw deletion or claim forgery.
    let mut selected = None;
    for _ in 0..16 {
        let job = repo
            .claim_qr_scan_job()
            .await?
            .context("missing synthetic QR candidate")?;
        if job.message_id == 850099 {
            selected = Some(job);
            break;
        }
        repo.fail_qr_scan_job(&job, "fixture_defer").await?;
    }
    let qr = selected.context("new synthetic QR was not claimed")?;
    let urls = [QrUrlEvidence {
        target: "https://example.invalid/revision-owner".into(),
        relation: QrUrlRelation::External,
    }];
    let before_qr = gate.current().await?;
    ensure!(
        repo.complete_qr_scan_job("fixture-a", &qr, &urls).await? == Some(1),
        "actual QR completion missing"
    );
    ensure!(
        gate.current().await? == before_qr
            && reader
                .search_messages(&query("dualgenerationold"))
                .await?
                .total_count
                == 1,
        "non-search QR queue/evidence invalidated generation"
    );
    let conn = native.connect()?;
    let foreign = row_bag(&conn, "telegram_url_shadow_refresh_jobs").await;
    // Bound old source instance has an imported due lease plus new wakeup.
    // Real scoped failure, no observation success. Preserve foreign instance
    // exactly by comparing its row separately before and after the claims.
    let mut rows=conn.query("SELECT id,status,attempts,lease_generation FROM telegram_url_shadow_refresh_jobs WHERE instance_id='fixture-b'",()).await?;
    let row = rows
        .next()
        .await?
        .context("missing foreign fixture queue")?;
    let foreign_key = typed_key(
        &(0..row.column_count())
            .map(|i| row.get_value(i))
            .collect::<Result<Vec<_>, _>>()?,
    );
    drop(rows);
    drop(conn);
    let shadow = repo
        .claim_url_shadow_refresh_job("fixture-a")
        .await?
        .context("missing scoped shadow claim")?;
    repo.fail_url_shadow_refresh_job("fixture-a", &shadow, "fixture_defer")
        .await?;
    ensure!(
        gate.current().await? == before_qr,
        "shadow queue is not search input"
    );
    let conn = native.connect()?;
    ensure!(
        row_bag(&conn, "telegram_url_shadow_refresh_jobs").await != foreign,
        "actual shadow queue did not change"
    );
    let mut rows=conn.query("SELECT id,status,attempts,lease_generation FROM telegram_url_shadow_refresh_jobs WHERE instance_id='fixture-b'",()).await?;
    let row = rows
        .next()
        .await?
        .context("foreign fixture queue missing")?;
    ensure!(
        typed_key(
            &(0..row.column_count())
                .map(|i| row.get_value(i))
                .collect::<Result<Vec<_>, _>>()?
        ) == foreign_key,
        "foreign instance queue changed"
    );
    drop(rows);
    drop(conn);
    let mut job = None;
    for candidate in repo.claim_gemma2_jobs(64).await? {
        if candidate.message_id == 850099 {
            job = Some(candidate);
        } else {
            repo.mark_gemma2_failed(&candidate, "fixture_defer").await?;
        }
    }
    let job = job.context("new actual Gemma claim missing")?;
    ensure!(
        gate.current().await?.revision() > before_qr.revision()
            && reader
                .search_messages(&query("dualgenerationold"))
                .await
                .is_err(),
        "Gemma source mutation did not fence reader"
    );
    let vector = vec![0.125_f32; 512];
    ensure!(
        repo.mark_gemma2_ready(&job, &vector, "synthetic-512")
            .await?
            == CasResult::Applied,
        "actual synthetic vector ready failed"
    );
    publisher.refresh().await?;
    let ready_reader = publisher.open_revision_current().await?;
    ready_reader
        .verify_published_gemma_vector(850099, "synthetic-512", &vector)
        .await?;
    let saved = repo
        .persist_incoming(
            &message("new-photo", "dualgenerationnew", Some(1700000010)),
            &cfg,
            None,
        )
        .await?;
    ensure!(
        saved.applied
            && ready_reader
                .search_messages(&query("dualgenerationold"))
                .await
                .is_err(),
        "accepted edit did not fence previous index"
    );
    ensure!(
        repo.mark_gemma2_ready(&job, &vector, "synthetic-512")
            .await?
            == CasResult::LeaseLost,
        "stale source embedding token accepted"
    );
    drop(ready_reader);
    if let Some(digest) = approved.as_ref() {
        ensure!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin.clone(),
                &out,
                &manifest,
                &witness,
                digest,
                receipt_sha,
                &receipt_bytes
            )
            .await
            .is_err(),
            "stale ready manifest admitted after accepted edit"
        );
    }
    publisher.refresh().await?;
    let current = publisher.open_revision_current().await?;
    ensure!(
        current
            .search_messages(&query("dualgenerationold"))
            .await?
            .total_count
            == 0
            && current
                .search_messages(&query("dualgenerationnew"))
                .await?
                .total_count
                == 1,
        "edited source index parity mismatch"
    );
    ensure!(
        current
            .verify_published_gemma_vector(850099, "synthetic-512", &vector)
            .await
            .is_err(),
        "edited old vector remained current"
    );
    drop(current);
    drop(reader);
    drop(repo);
    drop(publisher);
    drop(gate);
    let reopened = if let Some(digest) = approved.as_ref() {
        drop(proof);
        drop(native);
        readiness::reopen_durable_projection(
            database(&path).await,
            pin.clone(),
            &out,
            &manifest,
            &witness,
            digest,
            receipt_sha,
            &receipt_bytes,
        )
        .await?
    } else {
        let reopened =
            readiness::reopen_verified_projection(proof.clone(), pin.clone(), &out, &manifest)
                .await?;
        drop(proof);
        drop(native);
        reopened
    };
    let reader = reopened.open_revision_current().await?;
    ensure!(
        reader
            .search_messages(&query("dualgenerationnew"))
            .await?
            .total_count
            == 1,
        "reopened current selected generation stale"
    );
    let repo =
        TursoArchiveRepository::from_revision_reader_with_dual_workers_for_test(&reader, CHAT)
            .await?;
    ensure!(
        repo.mark_gemma2_ready(&job, &vector, "synthetic-512")
            .await?
            == CasResult::LeaseLost,
        "reopened stale vector token accepted"
    );
    if deletion_metadata {
        // Metadata update on the actual same owner, not a physical delete
        // or a new observer/Telegram route. A ready vector is retained in
        // archive storage but cannot be returned by the refreshed index.
        let gate = reader.qualified_writer_gate(CHAT).await?;
        let db = gate.database();
        let mut current_job = None;
        for candidate in repo.claim_gemma2_jobs(64).await? {
            if candidate.message_id == 850099 {
                current_job = Some(candidate);
            } else {
                repo.mark_gemma2_failed(&candidate, "fixture_defer").await?;
            }
        }
        let current_job = current_job.context("missing current synthetic Gemma claim")?;
        ensure!(
            repo.mark_gemma2_ready(&current_job, &vector, "synthetic-512")
                .await?
                == CasResult::Applied,
            "current fixture vector not ready"
        );
        reopened.refresh().await?;
        let ready = reopened.open_revision_current().await?;
        ready
            .verify_published_gemma_vector(850099, "synthetic-512", &vector)
            .await?;
        let conn = db.connect()?;
        let retained = row_bag(&conn, "telegram_message_embeddings_gemma2").await;
        let evidence = row_bag(&conn, "telegram_message_url_evidence").await;
        let before = gate.current().await?;
        repo.mark_message_deleted_by_bot_for_test(CHAT, i32::MAX, None, None)
            .await?;
        ensure!(
            gate.current().await? == before,
            "missing parent advanced revision"
        );
        ensure!(
            repo.mark_message_deleted_by_bot_for_test(CHAT + 1, 850099, None, None)
                .await
                .is_err(),
            "foreign deletion metadata accepted"
        );
        ensure!(
            gate.current().await? == before,
            "foreign parent advanced revision"
        );
        repo.mark_message_deleted_by_bot_for_test(CHAT, 850099, Some(7002), Some("fixture-delete"))
            .await?;
        ensure!(
            gate.current().await?.revision() > before.revision()
                && ready
                    .search_messages(&query("dualgenerationnew"))
                    .await
                    .is_err(),
            "deletion metadata did not fence prior generation"
        );
        // A repeated PG metadata write replaces actor/reason even if the row
        // is already hidden. Raw child bags and parent content are immutable.
        repo.mark_message_deleted_by_bot_for_test(CHAT, 850099, None, None)
            .await?;
        let mut rows = conn.query("SELECT text,deleted_by_bot_at,deleted_by_bot_actor_id,deleted_by_bot_reason,updated_at FROM telegram_messages WHERE chat_id=? AND message_id=850099", (CHAT,)).await?;
        let row = rows
            .next()
            .await?
            .context("soft-deleted archive parent missing")?;
        ensure!(
            row.get::<String>(0)? == "dualgenerationnew"
                && row.get::<Option<String>>(1)?.is_some()
                && row.get::<Option<i64>>(2)?.is_none()
                && row.get::<Option<String>>(3)?.is_none()
                && row.get::<Option<String>>(1)? == row.get::<Option<String>>(4)?,
            "repeated deletion metadata mismatch"
        );
        drop(rows);
        ensure!(
            row_bag(&conn, "telegram_message_embeddings_gemma2").await == retained
                && row_bag(&conn, "telegram_message_url_evidence").await == evidence,
            "soft-delete mutated historical child bags"
        );
        drop(conn);
        drop(ready);
        reopened.refresh().await?;
        let hidden = reopened.open_revision_current().await?;
        ensure!(
            hidden
                .search_messages(&query("dualgenerationnew"))
                .await?
                .total_count
                == 0
                && hidden
                    .verify_published_gemma_vector(850099, "synthetic-512", &vector)
                    .await
                    .is_err(),
            "soft-deleted source searchable"
        );
    }
    drop(repo);
    drop(reader);
    drop(reopened);
    ensure!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ] == pins,
        "independent source pair changed"
    );
    Ok(())
}
