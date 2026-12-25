//! Exact independent V3 synthetic passive historical selected25. No
//! producer/legacy API, peer scope, durable witness or production admission.
use super::*;
use crate::{
    db::telegram::{
        TursoArchiveRepository, mark_message_deleted_by_bot, save_edited_telegram_message,
    },
    features::{
        jobs::claim::CasResult,
        search_turso::readiness::{self, ShadowPin},
    },
};
use anyhow::{Context, ensure};
use sqlx::PgPool;

fn passive_config() -> crate::config::Config {
    let mut cfg = config();
    cfg.community.instance.id = "fixture-a".into();
    cfg.source_channel_id = 0;
    cfg.community.first_comment.routes.clear();
    cfg.community.moderation.enabled = false;
    cfg.community.moderation.decision.enabled = false;
    cfg.community.moderation.decision.sticker_embeddings_enabled = false;
    cfg.community.manual_moderation.enabled = false;
    cfg.community.moderation.qr_evidence_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg
}
fn edit() -> Message {
    serde_json::from_value(json!({"message_id":201,"date":1767225600,"edit_date":1767225610,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"passivehistoricaledit"})).unwrap()
}
async fn census(conn: &Connection) -> BTreeMap<String, BTreeMap<Vec<u8>, usize>> {
    let mut result = BTreeMap::new();
    for name in PASSIVE_HISTORICAL_TABLES {
        result.insert(name.to_owned(), row_bag(conn, name).await);
    }
    result
}
// Independently seeded actual PG using the three exact historical statements
// already used by the committed synthetic migration source. No full-source
// replay, no real record or provider; same retention predicate after typed edit.
async fn pg_fixture() -> anyhow::Result<PgPool> {
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "synthetic loopback fixture required"
    );
    let pool = PgPool::connect(&url).await?;
    ensure!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&pool)
            .await?
            == "160014",
        "unexpected synthetic PG version"
    );
    crate::db::migrate(&pool).await?;
    ensure!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_messages")
            .fetch_one(&pool)
            .await?
            == 0,
        "fresh synthetic PG only"
    );
    sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,has_links) VALUES ($1,201,7001,'see this',$2,'2026-01-01 02:00:00.123456+02','2026-01-01 02:00:00.123457+02',true),($1,203,7002,'synthetic pending','{}','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',false)").bind(CHAT).bind(json!({"message_id":201,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"see this","entities":[{"type":"text_link","offset":4,"length":4,"url":"https://example.invalid/path"}]})).execute(&pool).await?;
    let source =
        include_str!("../../../../tools/turso-migration/real-schema/unified_source_fixture.sql");
    for (name, count) in PASSIVE_HISTORICAL_TABLES.into_iter().zip([2, 1, 2]) {
        let marker = format!("INSERT INTO {name}(");
        let start = source
            .find(&marker)
            .context("missing exact historical fixture statement")?;
        let length = source[start..]
            .find(';')
            .context("missing historical fixture statement boundary")?;
        // Static slice of the preexisting committed synthetic fixture only.
        // No formatted SQL or caller-provided identifier reaches PostgreSQL.
        let statement: &'static str = &source[start..start + length];
        ensure!(
            sqlx::query(statement).execute(&pool).await?.rows_affected() == count,
            "historical fixture census mismatch"
        );
    }
    Ok(pool)
}
async fn pg_bags(pool: &PgPool) -> anyhow::Result<BTreeMap<String, Vec<Json>>> {
    let mut result = BTreeMap::new();
    for (name, statement) in PASSIVE_HISTORICAL_TABLES.into_iter().zip([
        "SELECT to_jsonb(t) FROM telegram_message_embeddings t ORDER BY message_id",
        "SELECT to_jsonb(t) FROM telegram_message_embeddings_gemma t ORDER BY message_id",
        "SELECT to_jsonb(t) FROM sticker_message_embeddings t ORDER BY message_id",
    ]) {
        let rows = sqlx::query_scalar::<_, Json>(statement)
            .fetch_all(pool)
            .await?;
        result.insert(name.to_owned(), rows);
    }
    Ok(result)
}
async fn compare_vectors(pool: &PgPool, conn: &Connection) -> anyhow::Result<()> {
    for ((name, dimension), statement) in PASSIVE_HISTORICAL_TABLES
        .into_iter()
        .zip([312, 768, 512])
        .zip([
            "SELECT embedding::text FROM telegram_message_embeddings ORDER BY message_id",
            "SELECT embedding::text FROM telegram_message_embeddings_gemma ORDER BY message_id",
            "SELECT embedding::text FROM sticker_message_embeddings ORDER BY message_id",
        ])
    {
        let pg = sqlx::query_scalar::<_, Option<String>>(statement)
            .fetch_all(pool)
            .await?;
        let mut rows = conn
            .query(
                &format!("SELECT embedding FROM {name} ORDER BY message_id"),
                (),
            )
            .await?;
        let mut native = Vec::new();
        while let Some(row) = rows.next().await? {
            native.push(row.get::<Option<String>>(0)?);
        }
        ensure!(pg.len() == native.len(), "historical vector count mismatch");
        for (a, b) in pg.into_iter().zip(native) {
            match (a, b) {
                (Some(a), Some(b)) => {
                    let a: Vec<f32> = serde_json::from_str(&a)?;
                    let b: Vec<f32> = serde_json::from_str(&b)?;
                    ensure!(
                        a.len() == dimension
                            && a.iter()
                                .map(|x| x.to_bits())
                                .eq(b.iter().map(|x| x.to_bits())),
                        "historical vector dimension/bit mismatch"
                    );
                }
                (None, None) => {}
                _ => anyhow::bail!("historical vector presence mismatch"),
            }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires independent corrective66 document V3 synthetic receipt and fresh isolated lexical PG16 fixture"]
async fn actual_synthetic_passive_historical_owner_pg_retention() -> anyhow::Result<()> {
    let (source, activated, pins, expected, base, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    let source_pins = || {
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated)),
        ]
    };
    ensure!(source_pins() == pins, "independent V3 source pins mismatch");
    let old = NativeProjectionPlan {
        shadow_queue_floor: Some(expected_floors(&expected)["telegram_url_shadow_refresh_jobs"]),
        ..base
    };
    let plan = NativeProjectionPlan {
        passive_historical: true,
        ..old
    };
    ensure!(
        plan.tables().len() == 25
            && old.tables().len() == 22
            && plan
                .tables()
                .difference(&old.tables())
                .copied()
                .collect::<BTreeSet<_>>()
                == PASSIVE_HISTORICAL_TABLES.into_iter().collect(),
        "exact passive selected25 catalogue mismatch"
    );
    ensure!(
        NativeProjectionPlan {
            shadow_queue_floor: None,
            ..plan
        }
        .objects()
        .is_err(),
        "passive source accepted without exact queue base"
    );
    let tmp = tempfile::tempdir()?;
    let pristine = tmp.path().join("pristine.db");
    let full = tmp.path().join("floor.db");
    let path = tmp.path().join("selected25.db");
    let old_path = tmp.path().join("selected22.db");
    copy_pair(&source, &pristine);
    copy_pair(&activated, &full);
    let a = database(&pristine).await;
    let b = database(&full).await;
    let ac = a.connect()?;
    let bc = b.connect()?;
    let mut total = 0;
    for (name, n) in expected_rows(&expected) {
        let rows = row_bag(&ac, &name).await;
        ensure!(
            rows == row_bag(&bc, &name).await && rows.values().sum::<usize>() == n,
            "independent full synthetic typed bag mismatch: {name}"
        );
        total += n;
    }
    ensure!(
        total == 292 && plan.validate_relations(&bc).await.is_err(),
        "full import masqueraded as selected25"
    );
    for (selected, dst) in [(plan, &path), (old, &old_path)] {
        let n = selected
            .tables()
            .iter()
            .map(|name| expected_rows(&expected)[*name])
            .sum::<usize>();
        ensure!(
            create_projection(&bc, dst, selected, &expected).await == n && n < total,
            "typed selected projection mismatch"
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
        ensure!(r.next().await?.is_none(), "duplicate metadata");
        Ok(v)
    }
    let snapshot = meta(&ac, "snapshot_id").await?;
    let capture = meta(&ac, "last_change_seq").await?.parse::<i64>()?;
    ensure!(
        snapshot == origin.snapshot
            && snapshot == meta(&bc, "snapshot_id").await?
            && capture == 0
            && capture == meta(&bc, "last_change_seq").await?.parse::<i64>()?
            && origin.receipt_sha == CORRECTIVE_V3_RECEIPT_SHA,
        "independent source identity mismatch"
    );
    drop(ac);
    drop(bc);
    drop(a);
    drop(b);
    let db = database(&path).await;
    let old_db = database(&old_path).await;
    ensure!(
        old.validate_relations(&db.connect()?).await.is_err()
            && plan.validate_relations(&old_db.connect()?).await.is_err(),
        "cross-plan catalogue admitted"
    );
    let proof = AuditedProjectionProof {
        native: db.clone(),
        plan,
        origin_snapshot: snapshot.clone(),
        capture_seq: capture,
        scope: CHAT,
        receipt_sha256: origin.receipt_sha.clone(),
    };
    let old_proof = AuditedProjectionProof {
        native: old_db.clone(),
        plan: old,
        ..proof.clone()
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
    let old_out = tmp.path().join("old-gens");
    std::fs::create_dir(&out)?;
    std::fs::create_dir(&old_out)?;
    let manifest = tmp.path().join("ready.json");
    let old_manifest = tmp.path().join("old-ready.json");
    let witness = tmp.path().join("passive-witness.json");
    let old_witness = tmp.path().join("old13-witness.json");
    let receipt = std::fs::read(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")?)?;
    let mut wrong_pin = pin.clone();
    wrong_pin.instance_id = "fixture-b".into();
    ensure!(
        readiness::activate_verified_projection(proof.clone(), wrong_pin, &out, &manifest)
            .await
            .is_err()
            && !manifest.exists(),
        "foreign instance pin admitted"
    );
    let (publisher, gate) =
        readiness::activate_verified_projection(proof.clone(), pin.clone(), &out, &manifest)
            .await?;
    publisher.refresh().await?;
    let (old_publisher, old_gate) =
        readiness::activate_verified_projection(old_proof, pin.clone(), &old_out, &old_manifest)
            .await?;
    old_publisher.refresh().await?;
    let old_digest =
        readiness::seal_projection_witness(&pin, &old_publisher, &receipt, &old_witness).await?;
    ensure!(
        readiness::seal_projection_witness(&pin, &publisher, &receipt, &witness)
            .await
            .is_err()
            && !witness.exists(),
        "unqualified durable passive witness written"
    );
    ensure!(
        readiness::reopen_durable_projection(
            db.clone(),
            pin.clone(),
            &out,
            &manifest,
            &old_witness,
            &old_digest,
            CORRECTIVE_V3_RECEIPT_SHA,
            &receipt
        )
        .await
        .is_err(),
        "old v13 witness admitted passive catalogue"
    );
    let baseline = publisher.open_revision_current().await?;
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
        "passive source admitted public scope"
    );
    let old_reader = old_publisher.open_revision_current().await?;
    let cfg = passive_config();
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
            &old_reader,
            CHAT,
            &cfg
        )
        .await
        .is_err(),
        "old catalogue admitted new passive owner"
    );
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_dual_workers_for_test(&baseline, CHAT)
            .await
            .is_err(),
        "ordinary selected22 owner admitted passive catalogue"
    );
    // Current selected25 owns canonical search triggers but does not own
    // Decision/relationship closure. Only the exact trigger-aware promo
    // source layout can pass. Neither missing component may be acknowledged
    // by a worker or selected by the poll mutation hook.
    let conn = db.connect()?;
    conn.execute("BEGIN", ()).await?;
    let now = Utc::now();
    #[cfg(feature = "moderation")]
    let absent = i64::MAX - 1;
    #[cfg(feature = "moderation")]
    {
        use crate::features::new_user_analysis::shadow_context_native::{
            native_inputs, native_inputs_for_revision_test,
        };
        ensure!(
            native_inputs(&conn, CHAT, absent, now).await.is_err(),
            "ordinary promo loader accepted source triggers"
        );
        ensure!(
            native_inputs_for_revision_test(&conn, CHAT, absent, now, &gate)
                .await?
                .is_none(),
            "exact gated promo loader returned nonexistent subject"
        );
        ensure!(
            native_inputs_for_revision_test(&conn, CHAT + 1, absent, now, &gate)
                .await
                .is_err(),
            "foreign promo scope accepted"
        );
        ensure!(
            native_inputs_for_revision_test(&conn, CHAT, absent, now, &old_gate)
                .await
                .is_err(),
            "different source epoch admitted to promo loader"
        );
        ensure!(
            crate::features::url_relations::staged_revision_link_relationship_summary_for_test(
                &conn, now, &cfg, CHAT, absent, None, &gate
            )
            .await
            .is_err(),
            "missing relationship closure accepted"
        );
    }
    ensure!(
        crate::db::native_decision_change::before_revision_message_change_for_test(
            &conn, CHAT, 201, &gate
        )
        .await
        .is_err(),
        "missing Decision closure accepted"
    );
    conn.execute("ROLLBACK", ()).await?;
    drop(conn);
    let mut conn = db.connect()?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    ensure!(
        crate::db::polls::inbox_store::embedded::Transaction::new(&tx, now)?
            .with_decision_revision_for_test(CHAT, &gate)
            .await
            .is_err(),
        "poll transaction accepted missing Decision closure"
    );
    tx.rollback().await?;
    drop(conn);
    drop(old_reader);
    drop(old_publisher);
    drop(old_gate);
    drop(old_db);
    let mut active = cfg.clone();
    active.community.moderation.enabled = true;
    let mut sticker = cfg.clone();
    sticker
        .community
        .moderation
        .decision
        .sticker_embeddings_enabled = true;
    let mut foreign = cfg.clone();
    foreign.community.instance.id = "fixture-b".into();
    let mut multi = cfg.clone();
    let mut chat = multi.community.chats["main"].clone();
    chat.id = CHAT + 1;
    multi.community.chats.insert("secondary".into(), chat);
    multi.chat_registry = crate::community::ChatRegistry::new(&multi.community)?;
    for wrong in [&active, &sticker, &foreign, &multi] {
        ensure!(
            TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
                &baseline, CHAT, wrong
            )
            .await
            .is_err(),
            "active or mismatched profile admitted"
        );
    }
    ensure!(
        TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
            &baseline,
            CHAT + 1,
            &cfg
        )
        .await
        .is_err(),
        "foreign scope admitted"
    );
    let repo = TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
        &baseline, CHAT, &cfg,
    )
    .await?;
    #[cfg(feature = "moderation")]
    ensure!(
        repo.staged_latest_shadow_link_evidence(absent)
            .await?
            .is_none()
            && repo
                .staged_shadow_promo_inputs(&cfg, absent)
                .await?
                .is_none()
            && repo
                .staged_shadow_relationship_summary(&cfg, absent, None)
                .await
                .is_err(),
        "same-owner source seams did not preserve missing/available input distinctions"
    );
    let conn = db.connect()?;
    let retained = census(&conn).await;
    let pool = pg_fixture().await?;
    let pg_before = pg_bags(&pool).await?;
    compare_vectors(&pool, &conn).await?;
    let query = |text: &str| {
        let mut q = revision_writer::request(text);
        q.user_id = Some(7001);
        q
    };
    baseline
        .verify_published_gemma_vector(201, "synthetic-512", &vec![-0.25; 512])
        .await?;
    let before = gate.current().await?;
    ensure!(
        repo.persist_incoming(&edit(), &sticker, None)
            .await
            .is_err()
            && gate.current().await? == before
            && census(&conn).await == retained,
        "profile drift allowed mutation"
    );
    ensure!(
        save_edited_telegram_message(&pool, &edit(), &cfg)
            .await?
            .applied
            && repo.persist_incoming(&edit(), &cfg, None).await?.applied,
        "actual accepted edit missing"
    );
    ensure!(
        gate.current().await?.revision() > before.revision()
            && baseline.search_messages(&query("see this")).await.is_err(),
        "accepted edit did not fence index"
    );
    ensure!(
        pg_bags(&pool).await? == pg_before && census(&conn).await == retained,
        "accepted edit changed passive history"
    );
    drop(baseline);
    publisher.refresh().await?;
    let edited = publisher.open_revision_current().await?;
    ensure!(
        edited
            .search_messages(&query("passivehistoricaledit"))
            .await?
            .total_count
            == 1
            && edited
                .verify_published_gemma_vector(201, "synthetic-512", &vec![-0.25; 512])
                .await
                .is_err(),
        "edited historical old active vector stayed current"
    );
    let mut job = None;
    for candidate in repo.claim_gemma2_jobs(64).await? {
        if candidate.message_id == 201 {
            job = Some(candidate)
        } else {
            repo.mark_gemma2_failed(&candidate, "fixture_defer").await?;
        }
    }
    let job = job.context("new active Gemma claim missing")?;
    let vector = vec![0.125_f32; 512];
    ensure!(
        repo.mark_gemma2_ready(&job, &vector, "synthetic-512")
            .await?
            == CasResult::Applied,
        "new active Gemma not ready"
    );
    drop(edited);
    publisher.refresh().await?;
    let current = publisher.open_revision_current().await?;
    current
        .verify_published_gemma_vector(201, "synthetic-512", &vector)
        .await?;
    for id in [201, 203] {
        mark_message_deleted_by_bot(&pool, CHAT, id, Some(7002), Some("synthetic-passive")).await?;
        repo.mark_message_deleted_by_bot_for_test(CHAT, id, Some(7002), Some("synthetic-passive"))
            .await?;
    }
    ensure!(
        current
            .search_messages(&query("passivehistoricaledit"))
            .await
            .is_err()
            && pg_bags(&pool).await? == pg_before
            && census(&conn).await == retained,
        "soft-delete removed passive history or retained stale index"
    );
    compare_vectors(&pool, &conn).await?;
    plan.validate_passive_historical_preservation(&conn).await?;
    drop(current);
    publisher.refresh().await?;
    let hidden = publisher.open_revision_current().await?;
    ensure!(
        hidden
            .search_messages(&query("passivehistoricaledit"))
            .await?
            .total_count
            == 0
            && hidden
                .verify_published_gemma_vector(201, "synthetic-512", &vector)
                .await
                .is_err(),
        "hidden source/vector searchable"
    );
    drop(hidden);
    drop(repo);
    drop(conn);
    drop(publisher);
    drop(gate);
    let reopened = readiness::reopen_verified_projection(proof, pin, &out, &manifest).await?;
    let reader = reopened.open_revision_current().await?;
    let repo = TursoArchiveRepository::from_revision_reader_with_passive_historical_for_test(
        &reader, CHAT, &cfg,
    )
    .await?;
    ensure!(
        census(&db.connect()?).await == retained
            && reader
                .search_messages(&query("passivehistoricaledit"))
                .await?
                .total_count
                == 0,
        "in-memory reopen lost passive history or visibility fence"
    );
    drop(repo);
    drop(reader);
    drop(reopened);
    drop(db);
    pool.close().await;
    ensure!(source_pins() == pins, "independent V3 source pins changed");
    Ok(())
}
