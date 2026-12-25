//! Test-staged native projection materialization under the real legacy audit
//! job CAS. Not a complete audit worker: review outbox, generation/replay
//! completion, optional embeddings and label integration remain separate gates.
use super::{
    risk::{RiskComponent, RiskProjection, merge_decision_risk_metrics},
    *,
};
use crate::features::new_user_audit::repo::{CURRENT_MATERIALIZATION_VERSION, NewUserAuditJob};
use teloxide_antispam::scoring::ScoreComponents;
use turso::transaction::Transaction;

#[derive(Debug, PartialEq, Eq)]
enum ProjectionOutcome {
    LeaseLost,
    SnapshotChanged,
    Applied,
}

/// Private projection write: requires the already claimed job identity and
/// exact current profile snapshot; never marks a job complete or queues review.
async fn materialize_projection(
    tx: &Transaction<'_>,
    config: &Config,
    job: &NewUserAuditJob,
    components: &ScoreComponents,
    audit_floor: i64,
) -> Result<ProjectionOutcome> {
    ensure!(
        config.community.moderation.enabled
            && config.chat_allows(job.chat_id, |c| c.ingest && c.moderation),
        "native profile outside moderation scope"
    );
    ensure!(
        revocation::has_closure(tx).await?,
        "native profile requires full Decision closure"
    );
    require_native_identity(
        tx,
        "new_user_audit_jobs",
        include_str!("audit_job_native.sql"),
        audit_floor,
    )
    .await?;
    // Exact current PG source stores the optional embedding as a vector. No
    // native vector-projection provider or validated codec in this lane yet.
    ensure!(
        components.first_message_embedding.is_none(),
        "native profile embedding materialization requires separate vector codec"
    );
    let mut r=tx.query("SELECT 1 FROM new_user_audit_jobs WHERE id=?1 AND chat_id=?2 AND telegram_user_id=?3 AND snapshot_hash=?4 AND audit_generation=?5 AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_status='processing' AND materialization_attempts=?6 AND materialization_fence=?7 AND materialization_version=?8",turso::params![job.id,job.chat_id,job.telegram_user_id,job.snapshot_hash.as_str(),job.audit_generation,i64::from(job.materialization_attempts),job.materialization_fence,CURRENT_MATERIALIZATION_VERSION]).await?;
    if r.next().await?.is_none() {
        return Ok(ProjectionOutcome::LeaseLost);
    }
    drop(r);
    let mut r=tx.query("SELECT risk_decision_score,risk_decision_signals,risk_contact_score,risk_contact_signals FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2 AND unified_audit_snapshot_hash=?3 AND unified_audit_generation=?4",turso::params![job.chat_id,job.telegram_user_id,job.snapshot_hash.as_str(),job.audit_generation]).await?;
    let Some(row) = r.next().await? else {
        return Ok(ProjectionOutcome::SnapshotChanged);
    };
    let decision = RiskComponent {
        score: i32::try_from(row.get::<i64>(0)?)?,
        signals: serde_json::from_str(&row.get::<String>(1)?)?,
    };
    let contact = RiskComponent {
        score: i32::try_from(row.get::<i64>(2)?)?,
        signals: serde_json::from_str(&row.get::<String>(3)?)?,
    };
    ensure!(
        r.next().await?.is_none(),
        "ambiguous native profile materialization"
    );
    drop(r);
    let component = |score: i32, signals: &Value| -> Result<RiskComponent> {
        Ok(RiskComponent {
            score: score.clamp(0, 100),
            signals: serde_json::from_value(signals.clone())?,
        })
    };
    let baseline = component(components.baseline_score, &components.baseline_signals)?;
    let first_message = component(
        components.first_message_score,
        &components.first_message_signals,
    )?;
    let avatar = component(components.avatar_score, &components.avatar_signals)?;
    let personal_channel = component(
        components.personal_channel_score,
        &components.personal_channel_signals,
    )?;
    let external = component(components.external_score, &components.external_signals)?;
    // Match the source materializer's independent write fields before the
    // trigger. It uses its own final-level calculation, not fixed 70 if
    // Decision's guard is inactive.
    let score = (baseline.score
        + first_message.score
        + avatar.score
        + personal_channel.score
        + external.score)
        .clamp(0, 100);
    let mut projection = RiskProjection {
        baseline,
        first_message,
        avatar,
        personal_channel,
        external,
        decision,
        contact,
        score,
        level: components.final_level().into(),
        breakdown: serde_json::from_value(components.final_signals())?,
    };
    merge_decision_risk_metrics(None, &mut projection)?;
    let encode = |c: &RiskComponent| serde_json::to_string(&c.signals);
    let changed=tx.execute("UPDATE telegram_new_user_profile_audits SET risk_baseline_score=?5,risk_baseline_signals=?6,risk_first_message_score=?7,risk_first_message_signals=?8,risk_avatar_score=?9,risk_avatar_signals=?10,risk_personal_channel_score=?11,risk_personal_channel_signals=?12,risk_external_score=?13,risk_external_signals=?14,risk_score=?15,risk_level=?16,risk_signal_breakdown=?17 WHERE chat_id=?1 AND telegram_user_id=?2 AND unified_audit_snapshot_hash=?3 AND unified_audit_generation=?4",turso::params![job.chat_id,job.telegram_user_id,job.snapshot_hash.as_str(),job.audit_generation,i64::from(projection.baseline.score),encode(&projection.baseline)?,i64::from(projection.first_message.score),encode(&projection.first_message)?,i64::from(projection.avatar.score),encode(&projection.avatar)?,i64::from(projection.personal_channel.score),encode(&projection.personal_channel)?,i64::from(projection.external.score),encode(&projection.external)?,i64::from(projection.score),projection.level,serde_json::to_string(&projection.breakdown)?]).await?;
    changed_one(changed)?;
    Ok(ProjectionOutcome::Applied)
}

#[tokio::test]
#[ignore = "actual combined22 imported fixture; test-only projection materialization"]
async fn actual_imported_profile_materialization_preserves_decision_and_lease() {
    use crate::features::new_user_audit::repo::{MaterializationStatus, NewUserAuditStatus};
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.db");
    std::fs::copy(&original, &path).unwrap();
    std::fs::copy(format!("{original}-wal"), dir.path().join("profile.db-wal")).unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let chat = -1004242;
    let user = 7002;
    let mut config = crate::config::test_config();
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    config.community.moderation.enabled = true;
    // This fixture was imported with historical materialization version;
    // emulate a local current-version claim without running the worker.
    tx.execute(
        "UPDATE new_user_audit_jobs SET materialization_version=? WHERE id=2",
        (CURRENT_MATERIALIZATION_VERSION,),
    )
    .await
    .unwrap();
    tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=4,risk_decision_message_id=104,risk_decision_score=60,risk_decision_signals='[\"legacy scalar\"]',risk_contact_score=5,risk_contact_signals='[]' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let mut job = NewUserAuditJob {
        id: 2,
        chat_id: chat,
        telegram_user_id: user,
        snapshot_hash: "g2".into(),
        prompt_version: "fixture".into(),
        input_json: serde_json::json!({}),
        avatar_file_id: None,
        avatar_file_unique_id: None,
        assessment_json: Some(serde_json::json!({})),
        status: NewUserAuditStatus::Succeeded,
        materialization_status: MaterializationStatus::Processing,
        review_threshold: 80,
        attempts: 1,
        generation_fence: 8,
        materialization_attempts: 2,
        materialization_fence: 4,
        audit_generation: 3,
        is_materialization_replay: false,
    };
    let components = ScoreComponents {
        baseline_score: 5,
        baseline_signals: serde_json::json!([]),
        first_message_score: 30,
        first_message_signals: serde_json::json!([]),
        avatar_score: 5,
        avatar_signals: serde_json::json!([]),
        personal_channel_score: 0,
        personal_channel_signals: serde_json::json!([]),
        review_threshold: 80,
        first_message_embedding: None,
        external_score: 0,
        external_signals: serde_json::json!([]),
    };
    job.materialization_fence = 3;
    assert_eq!(
        materialize_projection(&tx, &config, &job, &components, 6)
            .await
            .unwrap(),
        ProjectionOutcome::LeaseLost
    );
    job.materialization_fence = 4;
    assert_eq!(
        materialize_projection(&tx, &config, &job, &components, 6)
            .await
            .unwrap(),
        ProjectionOutcome::Applied
    );
    let mut r=tx.query("SELECT risk_score,risk_level,risk_decision_score,risk_contact_score,risk_signal_breakdown FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap().as_str(),
            row.get::<i64>(2).unwrap(),
            row.get::<i64>(3).unwrap()
        ),
        (75, "high", 60, 5)
    );
    assert_eq!(
        serde_json::from_str::<Value>(&row.get::<String>(4).unwrap()).unwrap(),
        serde_json::json!(["legacy scalar"])
    );
    drop(r);
    let mut r=tx.query("SELECT materialization_status,materialization_fence FROM new_user_audit_jobs WHERE id=2",()).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<String>(0).unwrap().as_str(),
            row.get::<i64>(1).unwrap()
        ),
        ("processing", 4)
    );
    drop(r);
    tx.rollback().await.unwrap();
}

#[derive(Clone, Copy)]
struct MaterializationFloors {
    audit: i64,
    review: i64,
    messages: i64,
    labels: i64,
}

/// The exact fixture oracle compares source jsonb on integer/string signals.
/// Float lexical precision is not yet a certified cross-engine equality
/// contract; fail closed rather than wrongly suppress a review refresh.
pub(crate) fn integer_json(value: &Value) -> bool {
    match value {
        Value::Number(n) => n.is_i64() || n.is_u64(),
        Value::Array(a) => a.iter().all(integer_json),
        Value::Object(o) => o.values().all(integer_json),
        _ => true,
    }
}

/// Native equivalent of PG upsert_spam_review_request_in_transaction,
/// limited to verified JSON comparison types. No notification delivery.
async fn refresh_review(
    tx: &Transaction<'_>,
    job: &NewUserAuditJob,
    components: &ScoreComponents,
    now: DateTime<Utc>,
) -> Result<()> {
    let score = (components.baseline_score.clamp(0, 100)
        + components.first_message_score.clamp(0, 100)
        + components.avatar_score.clamp(0, 100)
        + components.personal_channel_score.clamp(0, 100)
        + components.external_score.clamp(0, 100))
    .clamp(0, 100);
    let signals = components.final_signals();
    ensure!(
        integer_json(&signals),
        "native review JSON numeric equality requires exact float codec"
    );
    let mut r=tx.query("SELECT id,status,notification_status,notified_risk_score,notified_risk_signals FROM spam_review_requests WHERE chat_id=? AND telegram_user_id=?",(job.chat_id,job.telegram_user_id)).await?;
    let previous = if let Some(row) = r.next().await? {
        Some((
            row.get::<i64>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
            row.get::<Option<i64>>(3)?,
            row.get::<Option<String>>(4)?,
        ))
    } else {
        None
    };
    ensure!(r.next().await?.is_none(), "ambiguous native review row");
    drop(r);
    let encoded = serde_json::to_string(&signals)?;
    let threshold = i64::from(job.review_threshold.clamp(0, 100));
    let t = canonical_timestamp(now);
    let refresh = if let Some((_id, status, notification, notified_score, notified_signals)) =
        previous
    {
        if status == "pending" && matches!(notification.as_str(), "pending" | "retry_wait" | "sent")
        {
            if notified_score != Some(i64::from(score)) {
                true
            } else if let Some(raw) = notified_signals {
                let old: Value = serde_json::from_str(&raw)?;
                ensure!(
                    integer_json(&old),
                    "native review stored JSON numeric equality requires exact float codec"
                );
                old != signals
            } else {
                true
            }
        } else {
            false
        }
    } else {
        false
    };
    // Use real upsert rather than UPDATE-only on conflict so the allocator
    // is exercised as on the source's sequence-backed INSERT path.
    let changed=tx.execute("INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,review_threshold,risk_signals,notified_at,notification_next_attempt_at) VALUES(?1,?2,?3,?4,?5,?6,?6) ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET risk_score=excluded.risk_score,review_threshold=excluded.review_threshold,risk_signals=excluded.risk_signals,notification_status=CASE WHEN ?7=1 THEN 'retry_wait' ELSE notification_status END,notification_next_attempt_at=CASE WHEN ?7=1 THEN excluded.notification_next_attempt_at ELSE notification_next_attempt_at END",turso::params![job.chat_id,job.telegram_user_id,i64::from(score),threshold,encoded,t,i64::from(refresh)]).await?;
    changed_one(changed)?;
    Ok(())
}

/// Full source-only audit materialization success/lease/stale path, including
/// durable review queue and scoped deterministic label when the source guard
/// allows it. Caller owns the native transaction and must roll back on error.
/// This test-staged path cannot perform model, Telegram, or notification IO.
async fn materialize_job(
    tx: &Transaction<'_>,
    config: &Config,
    job: &NewUserAuditJob,
    components: &ScoreComponents,
    deterministic_label: Option<&crate::features::labels::SpamLabel>,
    floors: MaterializationFloors,
    now: DateTime<Utc>,
) -> Result<crate::features::jobs::claim::CasResult> {
    use crate::features::jobs::claim::CasResult;
    require_native_identity(
        tx,
        "spam_review_requests",
        include_str!("spam_review_native.sql"),
        floors.review,
    )
    .await?;
    // Reject unsupported signal comparison before any projection mutation.
    ensure!(
        integer_json(&components.final_signals()),
        "native review JSON numeric equality requires exact float codec"
    );
    let outcome = materialize_projection(tx, config, job, components, floors.audit).await?;
    if outcome == ProjectionOutcome::LeaseLost {
        return Ok(CasResult::LeaseLost);
    }
    let t = canonical_timestamp(now);
    if outcome == ProjectionOutcome::SnapshotChanged {
        // Source materializer schedules retry for same snapshot hash but
        // changed generation; otherwise marks the old assessment stale.
        let changed=tx.execute("UPDATE new_user_audit_jobs SET updated_at=?1,materialization_status=CASE WHEN EXISTS(SELECT 1 FROM telegram_new_user_profile_audits a WHERE a.chat_id=new_user_audit_jobs.chat_id AND a.telegram_user_id=new_user_audit_jobs.telegram_user_id AND a.unified_audit_snapshot_hash=new_user_audit_jobs.snapshot_hash) THEN 'retry_wait' ELSE 'stale' END,materialization_next_attempt_at=?2,materialized_at=?1,materialization_error_kind=CASE WHEN EXISTS(SELECT 1 FROM telegram_new_user_profile_audits a WHERE a.chat_id=new_user_audit_jobs.chat_id AND a.telegram_user_id=new_user_audit_jobs.telegram_user_id AND a.unified_audit_snapshot_hash=new_user_audit_jobs.snapshot_hash) THEN 'snapshot_generation_changed' ELSE 'snapshot_stale' END,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL WHERE id=?3 AND chat_id=?4 AND telegram_user_id=?5 AND status='succeeded' AND materialization_status='processing' AND materialization_attempts=?6 AND materialization_fence=?7 AND materialization_version=?8",turso::params![t.as_str(),after(now,5)?,job.id,job.chat_id,job.telegram_user_id,i64::from(job.materialization_attempts),job.materialization_fence,CURRENT_MATERIALIZATION_VERSION]).await?;
        return Ok(
            if CasResult::from_rows_affected(changed)? == CasResult::Applied {
                CasResult::Stale
            } else {
                CasResult::LeaseLost
            },
        );
    }
    if let Some(label) = deterministic_label {
        let mut r=tx.query("SELECT u.is_spammer,(SELECT e.label FROM spam_label_events e WHERE e.chat_id=u.chat_id AND e.telegram_user_id=u.telegram_user_id ORDER BY e.created_at DESC,e.id DESC LIMIT 1) FROM telegram_chat_users u WHERE chat_id=?1 AND telegram_user_id=?2",(job.chat_id,job.telegram_user_id)).await?;
        let state = if let Some(row) = r.next().await? {
            Some((row.get::<i64>(0)?, row.get::<Option<String>>(1)?))
        } else {
            None
        };
        drop(r);
        if let Some((0, latest)) = state
            && latest.as_deref() != Some("not_spam")
        {
            let writer = crate::features::labels::native_staged::ScopedWriter {
                config,
                chat: job.chat_id,
                user: job.telegram_user_id,
                message_floor: floors.messages,
                label_floor: floors.labels,
                now,
            };
            writer.spam(tx, label, false).await?;
        }
    }
    refresh_review(tx, job, components, now).await?;
    let changed=tx.execute("UPDATE new_user_audit_jobs SET updated_at=?1,materialization_status='succeeded',materialized_at=?1,materialization_error_kind=NULL,materialization_processing_started_at=NULL,materialization_lease_expires_at=NULL WHERE id=?2 AND chat_id=?3 AND telegram_user_id=?4 AND status='succeeded' AND assessment_json IS NOT NULL AND materialization_status='processing' AND materialization_attempts=?5 AND materialization_fence=?6 AND materialization_version=?7",turso::params![t,job.id,job.chat_id,job.telegram_user_id,i64::from(job.materialization_attempts),job.materialization_fence,CURRENT_MATERIALIZATION_VERSION]).await?;
    changed_one(changed)?;
    Ok(CasResult::Applied)
}

async fn profile_snapshot_pair(pg: &PgPool, native: &Connection) -> Result<()> {
    let queries = [
        (
            "SELECT jsonb_build_array(chat_id,telegram_user_id,risk_baseline_score,risk_baseline_signals,risk_first_message_score,risk_first_message_signals,risk_avatar_score,risk_avatar_signals,risk_personal_channel_score,risk_personal_channel_signals,risk_external_score,risk_external_signals,risk_decision_job_id,risk_decision_message_id,risk_decision_score,risk_decision_signals,risk_contact_score,risk_contact_signals,risk_score,risk_level,risk_signal_breakdown,unified_audit_snapshot_hash,unified_audit_generation) FROM telegram_new_user_profile_audits ORDER BY chat_id,telegram_user_id",
            "SELECT json_array(chat_id,telegram_user_id,risk_baseline_score,json(risk_baseline_signals),risk_first_message_score,json(risk_first_message_signals),risk_avatar_score,json(risk_avatar_signals),risk_personal_channel_score,json(risk_personal_channel_signals),risk_external_score,json(risk_external_signals),risk_decision_job_id,risk_decision_message_id,risk_decision_score,json(risk_decision_signals),risk_contact_score,json(risk_contact_signals),risk_score,risk_level,json(risk_signal_breakdown),unified_audit_snapshot_hash,unified_audit_generation) FROM telegram_new_user_profile_audits ORDER BY chat_id,telegram_user_id",
        ),
        (
            "SELECT jsonb_build_array(id,chat_id,telegram_user_id,risk_score,review_threshold,risk_signals,status,notification_status,notification_attempts,notification_message_id,notified_risk_score,notified_risk_signals,notification_delivery_risk_score,notification_delivery_risk_signals,notification_delivery_review_threshold) FROM spam_review_requests ORDER BY id",
            "SELECT json_array(id,chat_id,telegram_user_id,risk_score,review_threshold,json(risk_signals),status,notification_status,notification_attempts,notification_message_id,notified_risk_score,json(notified_risk_signals),notification_delivery_risk_score,json(notification_delivery_risk_signals),notification_delivery_review_threshold) FROM spam_review_requests ORDER BY id",
        ),
        (
            "SELECT jsonb_build_array(id,chat_id,telegram_user_id,snapshot_hash,status,attempts,generation_fence,materialization_version,materialization_status,materialization_attempts,materialization_fence,audit_generation,materialization_error_kind,(materialization_lease_expires_at IS NOT NULL)::int,(materialized_at IS NOT NULL)::int,assessment_json) FROM new_user_audit_jobs ORDER BY id",
            "SELECT json_array(id,chat_id,telegram_user_id,snapshot_hash,status,attempts,generation_fence,materialization_version,materialization_status,materialization_attempts,materialization_fence,audit_generation,materialization_error_kind,materialization_lease_expires_at IS NOT NULL,materialized_at IS NOT NULL,json(assessment_json)) FROM new_user_audit_jobs ORDER BY id",
        ),
    ];
    for (p, n) in queries {
        let source: Vec<Value> = sqlx::query_scalar(p).fetch_all(pg).await?;
        let mut r = native.query(n, ()).await?;
        let mut local = Vec::<Value>::new();
        while let Some(row) = r.next().await? {
            local.push(serde_json::from_str(&row.get::<String>(0)?)?);
        }
        assert_eq!(source, local, "synthetic audit projection mismatch: {p}");
    }
    let mut pg_conn = pg.acquire().await?;
    crate::features::labels::native_staged::label_snapshot_pair(&mut pg_conn, native).await?;
    Ok(())
}

/// The source materializer commits its own PG transaction; the native writer
/// commits only its copied fixture. Never use these calls for real users.
#[tokio::test]
#[ignore = "actual combined32 imported artifact plus independently seeded local PG16 source fixture"]
async fn actual_combined32_profile_review_materialization_postgres_differential() {
    use crate::features::{
        jobs::claim::CasResult,
        labels::{LabelSource, SpamLabel},
        new_user_audit::repo::{
            MaterializationStatus, NewUserAuditStatus, materialize_new_user_audit_job,
        },
    };
    let pg = crate::features::labels::native_staged::combined32_pg_fixture()
        .await
        .unwrap();
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED32_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile32.db");
    std::fs::copy(&original, &path).unwrap();
    std::fs::copy(
        format!("{original}-wal"),
        dir.path().join("profile32.db-wal"),
    )
    .unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    let chat = -1004242;
    let user = 7002;
    let mut config = crate::config::test_config();
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    config.community.moderation.enabled = true;
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    sqlx::query("UPDATE new_user_audit_jobs SET materialization_version=$1 WHERE id=2")
        .bind(CURRENT_MATERIALIZATION_VERSION)
        .execute(&pg)
        .await
        .unwrap();
    conn.execute(
        "UPDATE new_user_audit_jobs SET materialization_version=? WHERE id=2",
        (CURRENT_MATERIALIZATION_VERSION,),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=4,risk_decision_message_id=104,risk_decision_score=60,risk_decision_signals='[\"legacy scalar\"]',risk_contact_score=5,risk_contact_signals='[]' WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&pg).await.unwrap();
    conn.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=4,risk_decision_message_id=104,risk_decision_score=60,risk_decision_signals='[\"legacy scalar\"]',risk_contact_score=5,risk_contact_signals='[]',risk_score=65,risk_level='medium',risk_signal_breakdown='[\"legacy scalar\"]' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    let mut job = NewUserAuditJob {
        id: 2,
        chat_id: chat,
        telegram_user_id: user,
        snapshot_hash: "g2".into(),
        prompt_version: "fixture".into(),
        input_json: serde_json::json!({}),
        avatar_file_id: None,
        avatar_file_unique_id: None,
        assessment_json: Some(serde_json::json!({})),
        status: NewUserAuditStatus::Succeeded,
        materialization_status: MaterializationStatus::Processing,
        review_threshold: 80,
        attempts: 1,
        generation_fence: 8,
        materialization_attempts: 2,
        materialization_fence: 3,
        audit_generation: 3,
        is_materialization_replay: false,
    };
    let components = ScoreComponents {
        baseline_score: 5,
        baseline_signals: serde_json::json!([{"signal":"fixture","coefficient":5}]),
        first_message_score: 30,
        first_message_signals: serde_json::json!([]),
        avatar_score: 5,
        avatar_signals: serde_json::json!([]),
        personal_channel_score: 0,
        personal_channel_signals: serde_json::json!([]),
        review_threshold: 80,
        first_message_embedding: None,
        external_score: 0,
        external_signals: serde_json::json!([]),
    };
    let floors = MaterializationFloors {
        audit: 6,
        review: 6,
        messages: 11,
        labels: 9,
    };
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    assert_eq!(
        materialize_new_user_audit_job(&pg, &job, &components, "fixture", None)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    assert_eq!(
        materialize_job(&tx, &config, &job, &components, None, floors, before)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    tx.rollback().await.unwrap();
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    job.materialization_fence = 4;
    // Unsupported numeric comparison / vector payloads must not mutate the
    // projection or consume the current synthetic materialization lease.
    for unsupported in [
        ScoreComponents {
            baseline_signals: serde_json::json!([{"confidence":0.75}]),
            ..components.clone()
        },
        ScoreComponents {
            first_message_embedding: Some("[0.0]".into()),
            ..components.clone()
        },
    ] {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert!(
            materialize_job(&tx, &config, &job, &unsupported, None, floors, before)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        profile_snapshot_pair(&pg, &conn).await.unwrap();
    }
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    assert_eq!(
        materialize_new_user_audit_job(&pg, &job, &components, "fixture", None)
            .await
            .unwrap(),
        CasResult::Applied
    );
    let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    assert_eq!(
        materialize_job(&tx, &config, &job, &components, None, floors, after)
            .await
            .unwrap(),
        CasResult::Applied
    );
    tx.commit().await.unwrap();
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    let pg_materialized: DateTime<Utc> =
        sqlx::query_scalar("SELECT materialized_at FROM new_user_audit_jobs WHERE id=2")
            .fetch_one(&pg)
            .await
            .unwrap();
    assert!((before..=after).contains(&pg_materialized));
    let mut r = conn
        .query(
            "SELECT materialized_at FROM new_user_audit_jobs WHERE id=2",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        parse_time(&r.next().await.unwrap().unwrap().get::<String>(0).unwrap()).unwrap(),
        after
    );
    drop(r);
    let mut r=conn.query("SELECT risk_score,risk_level FROM telegram_new_user_profile_audits WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap().as_str()
        ),
        (75, "high")
    );
    drop(r);
    let mut r=conn.query("SELECT risk_score,notification_status,notification_delivery_risk_score,notification_message_id FROM spam_review_requests WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap().as_str(),
            row.get::<i64>(2).unwrap(),
            row.get::<i64>(3).unwrap()
        ),
        (40, "retry_wait", 85, 9202)
    );
    drop(r);
    // Same hash/new generation must retry; different hash becomes stale;
    // neither writes review, label or profile. Reset only synthetic claim.
    for (generation, hash, expected_status) in
        [(4_i64, "g2", "retry_wait"), (4_i64, "new-hash", "stale")]
    {
        job.materialization_fence += 1;
        sqlx::query("UPDATE new_user_audit_jobs SET materialization_status='processing',materialization_fence=$1 WHERE id=2").bind(job.materialization_fence).execute(&pg).await.unwrap();
        conn.execute("UPDATE new_user_audit_jobs SET materialization_status='processing',materialization_fence=? WHERE id=2",(job.materialization_fence,)).await.unwrap();
        sqlx::query("UPDATE telegram_new_user_profile_audits SET unified_audit_generation=$1,unified_audit_snapshot_hash=$2 WHERE chat_id=$3 AND telegram_user_id=$4").bind(generation).bind(hash).bind(chat).bind(user).execute(&pg).await.unwrap();
        conn.execute("UPDATE telegram_new_user_profile_audits SET unified_audit_generation=?1,unified_audit_snapshot_hash=?2 WHERE chat_id=?3 AND telegram_user_id=?4",turso::params![generation,hash,chat,user]).await.unwrap();
        assert_eq!(
            materialize_new_user_audit_job(&pg, &job, &components, "fixture", None)
                .await
                .unwrap(),
            CasResult::Stale
        );
        let t: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&pg)
            .await
            .unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            materialize_job(&tx, &config, &job, &components, None, floors, t)
                .await
                .unwrap(),
            CasResult::Stale
        );
        tx.commit().await.unwrap();
        profile_snapshot_pair(&pg, &conn).await.unwrap();
        let mut r = conn
            .query(
                "SELECT materialization_status FROM new_user_audit_jobs WHERE id=2",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
            expected_status
        );
        drop(r);
    }
    // Restore exact current source generation, explicitly normal-label this
    // synthetic subject on both engines, then verify deterministic label veto.
    let mut pg_tx = pg.begin().await.unwrap();
    let t: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *pg_tx)
        .await
        .unwrap();
    crate::features::labels::record_not_spam_in_transaction(
        &mut pg_tx,
        chat,
        user,
        "synthetic normal audit",
        &serde_json::json!([]),
        Some(901),
    )
    .await
    .unwrap();
    pg_tx.commit().await.unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let w = crate::features::labels::native_staged::ScopedWriter {
        config: &config,
        chat,
        user,
        message_floor: 11,
        label_floor: 9,
        now: t,
    };
    w.normal(
        &tx,
        "synthetic normal audit",
        &serde_json::json!([]),
        Some(901),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    job.materialization_fence += 1;
    sqlx::query("UPDATE new_user_audit_jobs SET materialization_status='processing',materialization_fence=$1 WHERE id=2").bind(job.materialization_fence).execute(&pg).await.unwrap();
    conn.execute("UPDATE new_user_audit_jobs SET materialization_status='processing',materialization_fence=? WHERE id=2",(job.materialization_fence,)).await.unwrap();
    sqlx::query("UPDATE telegram_new_user_profile_audits SET unified_audit_generation=3,unified_audit_snapshot_hash='g2' WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&pg).await.unwrap();
    conn.execute("UPDATE telegram_new_user_profile_audits SET unified_audit_generation=3,unified_audit_snapshot_hash='g2' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let label = SpamLabel {
        subtype: "fixture".into(),
        source: LabelSource::System,
        reason: "synthetic deterministic evidence".into(),
        evidence: serde_json::json!([]),
        operator_id: None,
    };
    assert_eq!(
        materialize_new_user_audit_job(&pg, &job, &components, "fixture", Some(&label))
            .await
            .unwrap(),
        CasResult::Applied
    );
    let t: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    assert_eq!(
        materialize_job(&tx, &config, &job, &components, Some(&label), floors, t)
            .await
            .unwrap(),
        CasResult::Applied
    );
    tx.commit().await.unwrap();
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    let mut r=conn.query("SELECT label FROM spam_label_events WHERE chat_id=? AND telegram_user_id=? ORDER BY created_at DESC,id DESC LIMIT 1",(chat,user)).await.unwrap();
    assert_eq!(
        r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
        "not_spam"
    );
    drop(r);
    // New review and allowed deterministic durable label for a distinct
    // synthetic subject, never a Telegram sanction or model action.
    let user = 7101;
    let t: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    sqlx::query("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at,unified_audit_snapshot_hash,unified_audit_generation) VALUES($1,$2,$3,'g-clean',1)").bind(chat).bind(user).bind(t).execute(&pg).await.unwrap();
    conn.execute("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at,unified_audit_snapshot_hash,unified_audit_generation) VALUES(?1,?2,?3,'g-clean',1)",turso::params![chat,user,canonical_timestamp(t)]).await.unwrap();
    let id:i64=sqlx::query_scalar("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,assessment_json,materialization_version,materialization_status,materialization_attempts,materialization_fence,audit_generation,review_threshold,next_attempt_at,created_at,updated_at,materialization_next_attempt_at) VALUES($1,$2,'g-clean','fixture','{}','succeeded','{}',$3,'processing',1,1,1,80,$4,$4,$4,$4) RETURNING id").bind(chat).bind(user).bind(CURRENT_MATERIALIZATION_VERSION).bind(t).fetch_one(&pg).await.unwrap();
    let mut r=conn.query("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,assessment_json,materialization_version,materialization_status,materialization_attempts,materialization_fence,audit_generation,review_threshold,next_attempt_at,created_at,updated_at,materialization_next_attempt_at) VALUES(?1,?2,'g-clean','fixture','{}','succeeded','{}',?3,'processing',1,1,1,80,?4,?4,?4,?4) RETURNING id",turso::params![chat,user,CURRENT_MATERIALIZATION_VERSION,canonical_timestamp(t)]).await.unwrap();
    assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), id);
    drop(r);
    job.id = id;
    job.attempts = 0;
    job.generation_fence = 0;
    job.telegram_user_id = user;
    job.snapshot_hash = "g-clean".into();
    job.audit_generation = 1;
    job.materialization_attempts = 1;
    job.materialization_fence = 1;
    assert_eq!(
        materialize_new_user_audit_job(&pg, &job, &components, "fixture", Some(&label))
            .await
            .unwrap(),
        CasResult::Applied
    );
    let t: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pg)
        .await
        .unwrap();
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    assert_eq!(
        materialize_job(&tx, &config, &job, &components, Some(&label), floors, t)
            .await
            .unwrap(),
        CasResult::Applied
    );
    tx.commit().await.unwrap();
    profile_snapshot_pair(&pg, &conn).await.unwrap();
    let mut r=conn.query("SELECT risk_score,status FROM spam_review_requests WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap().as_str()
        ),
        (40, "pending")
    );
    drop(r);
}
