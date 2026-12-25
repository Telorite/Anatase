//! Exact synthetic selected32 retention, QR/moderation disabled. No active
//! historical worker, materializer, durable witness, public or actual profile.
use super::*;
use crate::{
    db::{
        polls::inbox_store::{PollInbox, embedded::Transaction as PollTransaction},
        telegram::TursoArchiveRepository,
    },
    features::{
        jobs::claim::CasResult,
        search_turso::readiness::{self, ShadowPin},
    },
};
use anyhow::{Context, ensure};
use teloxide::types::Update;
use turso::transaction::TransactionBehavior;

fn owner_config() -> crate::config::Config {
    let mut cfg = config();
    cfg.community.instance.id = "fixture-a".into();
    cfg.source_channel_id = 0;
    cfg.community.first_comment.routes.clear();
    let m = &mut cfg.community.moderation;
    m.enabled = false;
    m.decision.enabled = false;
    m.decision.sticker_embeddings_enabled = false;
    m.decision.avatar_enabled = false;
    m.qr_evidence_enabled = false;
    m.captcha_enabled = false;
    m.enforce_enabled = false;
    m.url_feed_enabled = false;
    cfg.community.manual_moderation.enabled = false;
    cfg.new_user_audit_enabled = false;
    cfg.flood_shadow_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg
}
fn edit(id: i32, text: &str, ts: i64) -> Message {
    serde_json::from_value(json!({"message_id":id,"date":1767225600,"edit_date":ts,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":text})).unwrap()
}
const POLL_PARENT: i32 = 850200;
const PID: &str = "selected32-synthetic-poll";
fn poll_wire(count: u32) -> Json {
    json!({"id":PID,"question":"Selected32","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":count,"options":[{"persistent_id":"orig0","text":"Zero","voter_count":2},{"persistent_id":"orig1","text":"One","voter_count":3}]})
}
fn poll_snapshot(seq: u32, count: u32) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll":poll_wire(count)})).unwrap()
}
fn poll_parent() -> Message {
    serde_json::from_value(json!({"message_id":POLL_PARENT,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"Synthetic"},"poll":poll_wire(0)})).unwrap()
}
fn option() -> Message {
    serde_json::from_value(json!({"message_id":850201,"date":1767225601,"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":900000002_u64,"is_bot":false,"first_name":"Synthetic"},"poll_option_added":{"poll_message":{"chat":{"id":CHAT,"type":"supergroup"},"message_id":POLL_PARENT,"date":0},"option_persistent_id":"late","option_text":"Late"}})).unwrap()
}
async fn poll_state(conn: &Connection) -> anyhow::Result<(i64, i64, String)> {
    let mut r=conn.query("SELECT CAST(json_extract(raw_json,'$.poll.total_voter_count') AS INTEGER),poll_update_id,text FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,i64::from(POLL_PARENT))).await?;
    let row = r.next().await?.context("missing synthetic poll parent")?;
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}
async fn unchanged_bags(c: &Connection) -> BTreeMap<&'static str, BTreeMap<Vec<u8>, usize>> {
    let mut result = BTreeMap::new();
    for name in PASSIVE_HISTORICAL_TABLES.into_iter().chain([
        "telegram_url_shadow_observations",
        "telegram_url_shadow_refresh_jobs",
        "telegram_linked_chat_cache",
        "spam_label_events",
        "new_user_audit_jobs",
    ]) {
        result.insert(name, row_bag(c, name).await);
    }
    result
}
async fn rows_filtered(c: &Connection, sql: &str) -> anyhow::Result<BTreeMap<Vec<u8>, usize>> {
    let mut rows = c.query(sql, ()).await?;
    let mut bag = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let typed = (0..row.column_count())
            .map(|i| row.get_value(i))
            .collect::<Result<Vec<_>, _>>()?;
        *bag.entry(typed_key(&typed)).or_default() += 1;
    }
    Ok(bag)
}

#[tokio::test]
#[ignore = "requires independently pinned V3 synthetic source and fresh loopback PG16 lexical fixture; no serving"]
async fn actual_synthetic_selected32_passive_shadow_revocation_poll_owner() -> anyhow::Result<()> {
    let (source, activated, pins, expected, base, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    let hashes = || {
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated)),
        ]
    };
    ensure!(
        hashes() == pins && origin.receipt_sha == CORRECTIVE_V3_RECEIPT_SHA,
        "independent V3 pins mismatch"
    );
    let old = NativeProjectionPlan {
        shadow_queue_floor: Some(expected_floors(&expected)["telegram_url_shadow_refresh_jobs"]),
        passive_historical: true,
        ..base
    };
    let plan = NativeProjectionPlan {
        shadow_observation_retention: true,
        ingress_receipt_v7: false,
        ingress_receipt_v8: false,
        ingress_receipt_v9: false,
        ingress_receipt_v10: false,
        ingress_receipt_v11: false,
        ingress_receipt_v12: false,
        ..old
    };
    ensure!(
        plan.tables().len() == 32
            && old.tables().len() == 25
            && plan
                .tables()
                .difference(&old.tables())
                .copied()
                .collect::<BTreeSet<_>>()
                == SHADOW_RETENTION_TABLES
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect(),
        "exact selected32 catalogue mismatch"
    );
    ensure!(
        NativeProjectionPlan {
            passive_historical: false,
            ..plan
        }
        .objects()
        .is_err(),
        "selected32 without passive closure accepted"
    );
    let tmp = tempfile::tempdir()?;
    let pristine = tmp.path().join("pristine.db");
    let full = tmp.path().join("floor.db");
    let path = tmp.path().join("selected32.db");
    copy_pair(&source, &pristine);
    copy_pair(&activated, &full);
    let a = database(&pristine).await;
    let b = database(&full).await;
    let ac = a.connect()?;
    let bc = b.connect()?;
    let mut total = 0;
    for (name, n) in expected_rows(&expected) {
        let bag = row_bag(&ac, &name).await;
        ensure!(
            bag == row_bag(&bc, &name).await && bag.values().sum::<usize>() == n,
            "independent V3 typed bag mismatch: {name}"
        );
        total += n;
    }
    ensure!(
        total == 292 && plan.validate_relations(&bc).await.is_err(),
        "full import masqueraded as selected32"
    );
    let n = plan
        .tables()
        .iter()
        .map(|name| expected_rows(&expected)[*name])
        .sum::<usize>();
    ensure!(
        create_projection(&bc, &path, plan, &expected).await == n && n < total,
        "typed selected32 copy mismatch"
    );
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
            .context("missing independent metadata")?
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
    let db = database(&path).await;
    ensure!(
        old.validate_relations(&db.connect()?).await.is_err(),
        "old selected25 admitted selected32"
    );
    let proof = AuditedProjectionProof {
        native: db.clone(),
        plan,
        origin_snapshot: snapshot.clone(),
        capture_seq: capture,
        scope: CHAT,
        receipt_sha256: origin.receipt_sha,
    };
    let pin = ShadowPin {
        instance_id: "fixture-a".into(),
        scope_chat_id: CHAT,
        snapshot_id: snapshot,
        capture_seq: capture,
        public_metadata: true,
        gemma2_model: Some("synthetic-512".into()),
        pg_lexical_profile: Some(revision_writer::profile().await?),
    };
    let out = tmp.path().join("gens");
    std::fs::create_dir(&out)?;
    let manifest = tmp.path().join("ready.json");
    let witness = tmp.path().join("forbidden-witness.json");
    let receipt = std::fs::read(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")?)?;
    let (publisher, gate) =
        readiness::activate_verified_projection(proof.clone(), pin.clone(), &out, &manifest)
            .await?;
    publisher.refresh().await?;
    ensure!(
        readiness::seal_projection_witness(&pin, &publisher, &receipt, &witness)
            .await
            .is_err()
            && !witness.exists(),
        "unqualified durable selected32 witness written"
    );
    let baseline = publisher.open_revision_current().await?;
    let cfg = owner_config();
    let mut active = cfg.clone();
    active.community.moderation.qr_evidence_enabled = true;
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_shadow_retention_for_test(
            &baseline, CHAT, &active
        )
        .await
        .is_err(),
        "active QR profile admitted"
    );
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
            &baseline, CHAT, &cfg
        )
        .await
        .is_err(),
        "selected25 writer admitted selected32"
    );
    #[cfg(feature = "public-mcp")]
    ensure!(
        baseline
            .qualify_public_scope(&crate::features::chat_read_api::types::ChatReadScope::new(
                "fixture-a",
                CHAT,
                None
            )?)
            .await
            .is_err(),
        "selected32 public scope admitted"
    );
    let repo = TursoArchiveRepository::from_revision_reader_with_shadow_retention_for_test(
        &baseline, CHAT, &cfg,
    )
    .await?;
    let conn = db.connect()?;
    let retained = unchanged_bags(&conn).await;
    let mut rows=conn.query("SELECT evidence FROM telegram_url_shadow_observations WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?;
    let raw = rows
        .next()
        .await?
        .context("missing opaque historical observation")?
        .get::<String>(0)?;
    let value: Json = serde_json::from_str(&raw)?;
    ensure!(
        value["exact"].as_u64() == Some(9007199254740993),
        "historical integer not exact"
    );
    drop(rows);
    let before = gate.current().await?;
    ensure!(
        repo.claim_qr_scan_job().await.is_err()
            && repo
                .claim_url_shadow_refresh_job("fixture-a")
                .await
                .is_err()
            && repo
                .claim_url_shadow_refresh_job("fixture-b")
                .await
                .is_err()
            && gate.current().await? == before
            && unchanged_bags(&conn).await == retained,
        "disabled QR worker changed source"
    );
    // Real same gate, all three current private inputs; never publish an
    // observation because explicit QR/moderation flags are false.
    repo.staged_latest_shadow_link_evidence(7001).await?;
    ensure!(
        repo.staged_shadow_promo_inputs(&cfg, 7001).await?.is_some(),
        "missing actual synthetic promotional context"
    );
    repo.staged_shadow_relationship_summary(&cfg, 7001, None)
        .await?;
    let other_decisions = rows_filtered(
        &conn,
        "SELECT * FROM moderation_decision_jobs WHERE id<>5 ORDER BY id",
    )
    .await?;
    let other_profiles=rows_filtered(&conn,"SELECT * FROM telegram_new_user_profile_audits WHERE telegram_user_id<>7001 ORDER BY telegram_user_id").await?;
    let other_challenges=rows_filtered(&conn,"SELECT * FROM telegram_risk_captcha_challenges WHERE telegram_user_id<>7001 ORDER BY telegram_user_id").await?;
    // Same exact re-arm as the independently proved combined22 revocation
    // fixture, after imported typed comparison and private gate activation.
    // The historical V3 rows already have zero risk due prior source triggers.
    {
        let mut c = db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        crate::features::decision_audit::repo::embedded::revocation::require_revision_closure_for_test(&tx,CHAT,&gate).await?;
        ensure!(
            tx.execute(
                "UPDATE moderation_decision_jobs SET message_id=501 WHERE id=5",
                ()
            )
            .await?
                == 1,
            "synthetic rearm job missing"
        );
        ensure!(tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=5,risk_decision_message_id=501,risk_decision_score=82,risk_contact_score=15,risk_decision_signals='[\"synthetic decision\"]',risk_contact_signals='[\"synthetic contact\"]',risk_score=97,risk_level='high' WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?==1,"synthetic rearm profile missing");
        ensure!(tx.execute("UPDATE telegram_risk_captcha_challenges SET status='failed',setup_error_kind=NULL WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?==1,"synthetic rearm challenge missing");
        tx.commit().await?;
    }
    ensure!(
        gate.current().await? == before,
        "historical synthetic setup advanced search source"
    );
    ensure!(
        repo.persist_incoming(&edit(501, "selected32revoked", 1767225610), &cfg, None)
            .await?
            .applied,
        "actual source edit not applied"
    );
    let mut r=conn.query("SELECT risk_decision_job_id,risk_contact_score,risk_score,risk_level,risk_labels FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?;
    let row = r.next().await?.context("missing revoked profile")?;
    ensure!(
        row.get::<Option<i64>>(0)?.is_none()
            && row.get::<i64>(1)? == 0
            && row.get::<i64>(2)? == 0
            && row.get::<String>(3)? == "low"
            && serde_json::from_str::<Json>(&row.get::<String>(4)?)? == json!(["fixture"]),
        "actual revision-bound Decision revocation mismatch"
    );
    drop(r);
    let mut r=conn.query("SELECT status,setup_error_kind FROM telegram_risk_captcha_challenges WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?;
    let row = r.next().await?.context("missing historical challenge")?;
    ensure!(
        row.get::<String>(0)? == "pending" && row.get::<String>(1)? == "decision_recheck",
        "actual historical challenge recheck mismatch"
    );
    drop(r);
    let mut q = revision_writer::request("selected32revoked");
    q.user_id = Some(7001);
    ensure!(
        gate.current().await?.revision() > before.revision()
            && baseline.search_messages(&q).await.is_err(),
        "accepted source edit did not fence index"
    );
    // Real poll inbox early stage, incoming replay, direct snapshot, option
    // rebuild and maintenance replay all exercise exact gate-bound capture.
    ensure!(
        repo.apply_poll_update(&poll_snapshot(20, 5), BOT_ID, &cfg)
            .await?
            == 0,
        "unexpected early poll mutation"
    );
    ensure!(
        repo.persist_incoming(&poll_parent(), &cfg, Some(10))
            .await?
            .inserted,
        "poll parent not inserted"
    );
    ensure!(
        poll_state(&conn).await?.0 == 5 && poll_state(&conn).await?.1 == 20,
        "early poll replay missing"
    );
    ensure!(
        repo.apply_poll_update(&poll_snapshot(40, 8), BOT_ID, &cfg)
            .await?
            == 1,
        "live poll snapshot missing"
    );
    ensure!(
        repo.persist_incoming(&option(), &cfg, Some(45))
            .await?
            .inserted
            && poll_state(&conn).await?.2.contains("Late"),
        "real poll option rebuild missing"
    );
    {
        let mut c = db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut store = PollTransaction::new(&tx, Utc::now())?
            .with_decision_revision_for_test(CHAT, &gate)
            .await?;
        store
            .stage(
                &format!("poll:{PID}"),
                60,
                Some(BOT_ID),
                serde_json::to_value(poll_snapshot(60, 9))?,
            )
            .await?;
        tx.commit().await?;
    }
    let report = repo.maintain_polls(&cfg).await?;
    ensure!(
        report.consumed == 1
            && report.deferred_parents == 0
            && poll_state(&conn).await? == (9, 60, "Selected32\nZero\nOne".into())
            && repo.maintain_polls(&cfg).await?.consumed == 0,
        "actual selected32 poll maintenance replay mismatch"
    );
    ensure!(unchanged_bags(&conn).await==retained&&rows_filtered(&conn,"SELECT * FROM moderation_decision_jobs WHERE id<>5 ORDER BY id").await?==other_decisions&&rows_filtered(&conn,"SELECT * FROM telegram_new_user_profile_audits WHERE telegram_user_id<>7001 ORDER BY telegram_user_id").await?==other_profiles&&rows_filtered(&conn,"SELECT * FROM telegram_risk_captcha_challenges WHERE telegram_user_id<>7001 ORDER BY telegram_user_id").await?==other_challenges,"unrelated historical or opaque observations changed");
    drop(baseline);
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    ensure!(
        reader.search_messages(&q).await?.total_count == 1,
        "edited source not visible after refresh"
    );
    // Active Gemma remains independent from QR. Legacy vectors/stickers are
    // historical facts; no provider is contacted by this synthetic test.
    let mut job = None;
    for candidate in repo.claim_gemma2_jobs(64).await? {
        if candidate.message_id == 501 {
            job = Some(candidate)
        } else {
            repo.mark_gemma2_failed(&candidate, "fixture_defer").await?;
        }
    }
    let job = job.context("new active edited Gemma candidate missing")?;
    let vector = vec![0.125_f32; 512];
    ensure!(
        repo.mark_gemma2_ready(&job, &vector, "synthetic-512")
            .await?
            == CasResult::Applied,
        "actual active Gemma ready missing"
    );
    drop(reader);
    publisher.refresh().await?;
    let ready = publisher.open_revision_current().await?;
    ready
        .verify_published_gemma_vector(501, "synthetic-512", &vector)
        .await?;
    repo.mark_message_deleted_by_bot_for_test(CHAT, 501, Some(7002), Some("synthetic-hidden"))
        .await?;
    ensure!(
        ready.search_messages(&q).await.is_err(),
        "soft delete did not fence selected32 reader"
    );
    drop(ready);
    publisher.refresh().await?;
    let hidden = publisher.open_revision_current().await?;
    ensure!(
        hidden.search_messages(&q).await?.total_count == 0
            && hidden
                .verify_published_gemma_vector(501, "synthetic-512", &vector)
                .await
                .is_err()
            && unchanged_bags(&conn).await == retained,
        "hidden source or passive history mismatch"
    );
    drop(hidden);
    drop(repo);
    drop(conn);
    drop(publisher);
    drop(gate);
    let reopened = readiness::reopen_verified_projection(proof, pin, &out, &manifest).await?;
    let reader = reopened.open_revision_current().await?;
    let repo = TursoArchiveRepository::from_revision_reader_with_shadow_retention_for_test(
        &reader, CHAT, &cfg,
    )
    .await?;
    ensure!(
        reader.search_messages(&q).await?.total_count == 0
            && unchanged_bags(&db.connect()?).await == retained
            && repo
                .claim_url_shadow_refresh_job("fixture-a")
                .await
                .is_err(),
        "in-memory reopen lost historical retention or scope"
    );
    drop(repo);
    drop(reader);
    drop(reopened);
    drop(db);
    ensure!(hashes() == pins, "independent V3 source pins changed");
    Ok(())
}
