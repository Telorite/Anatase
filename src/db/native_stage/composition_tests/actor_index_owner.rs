//! Distinct V12 synthetic owner witness; no active AppState selector, no
//! production route or source mutation outside disposable fixture copies.
use super::*;
use crate::{
    db::{personal_words::ComposedPersonalMode, telegram::TursoArchiveRepository},
    features::{
        search_turso::readiness::{self, ProjectionMode, ShadowPin},
        stats::turso::{verify_owned_actor_index_snapshot, verify_v5_rank_projection_snapshot},
    },
};

#[test]
#[ignore = "requires independent empty-Cursed fixture receipt and disposable PG lexical oracle; no provider"]
fn actual_cursed_v12_actor_index_witness_and_same_owner_rank() {
    run_on_stack(run);
}

async fn run() {
    let source = rag_empty::empty_inputs();
    let mut plan = source.plan;
    plan.profile_observation_floor = Some(51);
    let dir = tempfile::tempdir().unwrap();
    let copied = dir.path().join("source-copy.db");
    copy_pair(&source.activated, &copied);
    let profile = revision_writer::profile().await.unwrap();
    let old_mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedV1);
    let new_mode = ProjectionMode::Composed(ComposedPersonalMode::CursedUnifiedActorIndexV1);
    let mut witnesses = Vec::new();
    for (name, mode, version) in [("v11", old_mode, 11), ("v12", new_mode, 12)] {
        let projected = dir.path().join(format!("{name}.db"));
        {
            let source_db = database(&copied).await;
            create_projection(
                &source_db.connect().unwrap(),
                &projected,
                plan,
                &source.expected,
            )
            .await;
        }
        let db = database(&projected).await;
        let proof = AuditedProjectionProof::from_durable_witness(
            db.clone(),
            plan,
            source.snapshot.into(),
            0,
            CHAT,
            source.receipt_sha.into(),
        );
        proof.validate_initial().await.unwrap();
        let pin = ShadowPin {
            instance_id: format!("synthetic-actor-index-{name}"),
            scope_chat_id: CHAT,
            snapshot_id: source.snapshot.into(),
            capture_seq: 0,
            public_metadata: true,
            gemma2_model: None,
            pg_lexical_profile: Some(profile.clone()),
        };
        let out = dir.path().join(format!("generations-{name}"));
        std::fs::create_dir(&out).unwrap();
        let ready = dir.path().join(format!("ready-{name}.json"));
        let witness = dir.path().join(format!("witness-{name}.json"));
        let (publisher, gate) =
            readiness::activate_verified_projection_mode(proof, pin.clone(), &out, &ready, mode)
                .await
                .unwrap();
        publisher.refresh().await.unwrap();
        let witness_sha = readiness::seal_projection_witness_mode(
            &pin,
            &publisher,
            &source.receipt_bytes,
            &witness,
            mode,
        )
        .await
        .unwrap();
        let envelope: Json = serde_json::from_slice(&std::fs::read(&witness).unwrap()).unwrap();
        assert_eq!(envelope["version"], version);
        let activation = gate.personal_activation().unwrap();
        assert_eq!(activation.supports_actor_index(), version == 12);
        let reader = publisher.open_revision_current().await.unwrap();
        assert!(reader.qualified_writer_gate(CHAT + 1).await.is_err());
        {
            let c = gate.database().connect().unwrap();
            c.execute("BEGIN", ()).await.unwrap();
            gate.require_live_owner_snapshot(&c).await.unwrap();
            activation.validate(&c).await.unwrap();
            let mut rows=c.query("SELECT count(*) FROM sqlite_schema WHERE name='native_offline_stats_actor_created'",()).await.unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                i64::from(version == 12)
            );
            drop(rows);
            verify_v5_rank_projection_snapshot(&c, CHAT, &activation)
                .await
                .unwrap();
            if version == 12 {
                verify_owned_actor_index_snapshot(&c, CHAT, &activation)
                    .await
                    .unwrap();
                assert!(
                    verify_owned_actor_index_snapshot(&c, CHAT + 1, &activation)
                        .await
                        .is_err()
                );
            }
            c.execute("COMMIT", ()).await.unwrap();
        }
        if version == 12 {
            // Live source write via the actual same-gate archive writer. The
            // profile placeholder deliberately exercises name fallback even
            // with a profile row; a second incoming message changes the live
            // profile and rank, never a cached or offline label.
            let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
                &reader,
                CHAT,
                plan.archive.message,
                plan.archive.edit,
                plan.qr_revision_floor.unwrap(),
                plan.gemma_generation_floor.unwrap(),
            )
            .await
            .unwrap();
            let cfg = config();
            let before = gate.current().await.unwrap();
            for (id, name) in [(999981, "пользователь"), (999982, "current synthetic name")]
            {
                let m:Message=serde_json::from_value(json!({"message_id":id,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"synthetic"},"from":{"id":999983,"is_bot":false,"first_name":name},"text":"synthetic owned actor name"})).unwrap();
                archive.persist_incoming(&m, &cfg, Some(id)).await.unwrap();
                let c = gate.database().connect().unwrap();
                c.execute("BEGIN", ()).await.unwrap();
                gate.require_live_owner_snapshot(&c).await.unwrap();
                let fallbacks = verify_owned_actor_index_snapshot(&c, CHAT, &activation)
                    .await
                    .unwrap();
                if id == 999981 {
                    assert!(fallbacks > 0, "fixture must exercise forced name fallback");
                }
                let (_, top, _) = verify_v5_rank_projection_snapshot(&c, CHAT, &activation)
                    .await
                    .unwrap();
                assert_eq!(
                    top.iter()
                        .find(|r| r.user_id == 999983)
                        .unwrap()
                        .first_name
                        .as_deref(),
                    Some(name)
                );
                c.execute("COMMIT", ()).await.unwrap();
            }
            assert!(gate.current().await.unwrap().revision() > before.revision());
            drop(archive);
            publisher.refresh().await.unwrap();
            // Reject exact schema drift even on same connection before forced
            // read. Roll back DDL on disposable owner, then revalidate.
            let c = gate.database().connect().unwrap();
            c.execute("BEGIN IMMEDIATE", ()).await.unwrap();
            c.execute("DROP INDEX native_offline_stats_actor_created", ())
                .await
                .unwrap();
            assert!(activation.validate(&c).await.is_err());
            assert!(gate.require_live_owner_snapshot(&c).await.is_err());
            c.execute("ROLLBACK", ()).await.unwrap();
            gate.current().await.unwrap();
            c.execute("BEGIN IMMEDIATE", ()).await.unwrap();
            c.execute("DROP INDEX native_offline_stats_actor_created", ())
                .await
                .unwrap();
            c.execute("CREATE INDEX native_offline_stats_actor_created ON telegram_messages(chat_id,created_at,user_id)",()).await.unwrap();
            assert!(activation.validate(&c).await.is_err());
            assert!(gate.require_live_owner_snapshot(&c).await.is_err());
            c.execute("ROLLBACK", ()).await.unwrap();
            gate.current().await.unwrap();
        }
        drop(reader);
        drop(publisher);
        drop(gate);
        drop(db);
        let db = database(&projected).await;
        let wrong = if version == 12 { old_mode } else { new_mode };
        assert!(
            readiness::reopen_durable_projection_mode(
                db.clone(),
                pin.clone(),
                &out,
                &ready,
                &witness,
                &witness_sha,
                source.receipt_sha,
                &source.receipt_bytes,
                wrong
            )
            .await
            .is_err()
        );
        let reopened = readiness::reopen_durable_projection_mode(
            db,
            pin,
            &out,
            &ready,
            &witness,
            &witness_sha,
            source.receipt_sha,
            &source.receipt_bytes,
            mode,
        )
        .await
        .unwrap();
        let reader = reopened.open_revision_current().await.unwrap();
        let gate = reader.qualified_writer_gate(CHAT).await.unwrap();
        let activation = gate.personal_activation().unwrap();
        assert_eq!(activation.supports_actor_index(), version == 12);
        let c = gate.database().connect().unwrap();
        c.execute("BEGIN", ()).await.unwrap();
        gate.require_live_owner_snapshot(&c).await.unwrap();
        verify_v5_rank_projection_snapshot(&c, CHAT, &activation)
            .await
            .unwrap();
        if version == 12 {
            verify_owned_actor_index_snapshot(&c, CHAT, &activation)
                .await
                .unwrap();
        }
        c.execute("COMMIT", ()).await.unwrap();
        assert_eq!(hash(&witness), witness_sha);
        witnesses.push((witness, witness_sha));
    }
    for (path, digest) in witnesses {
        assert_eq!(hash(&path), digest);
    }
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}
