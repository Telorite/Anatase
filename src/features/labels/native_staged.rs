//! Actual scoped journal/account/archive writes against synthetic native
//! source closure. No public setter or live authority. Native label routing
//! remains gated until combined avatar storage proof and operator route exist.
use super::*;
use crate::{
    config::Config,
    db::{
        telegram::{NATIVE_CHAT_USERS_DDL, NATIVE_MESSAGES_DDL},
        turso_native::require_native_identity,
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::decision_audit::repo::embedded::{
        NATIVE_SPAM_LABEL_EVENTS_DDL, require_definition,
        revocation::{after_label_insert, has_closure},
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use turso::transaction::Transaction as NativeTx;
const AVATAR_DDL: &str = include_str!("avatar_native_draft.sql");
const AVATAR_CLAIM_V2_DDL: &str = include_str!("avatar_native_claim_v2_draft.sql");

#[derive(Clone, Copy)]
#[allow(dead_code)] // Private storage seam; no current V2 authority or startup selector.
pub(crate) enum AvatarLabelLayout {
    HistoricalV1,
    ClaimTokenV2,
}
impl AvatarLabelLayout {
    fn ddl(self) -> &'static str {
        match self {
            Self::HistoricalV1 => AVATAR_DDL,
            Self::ClaimTokenV2 => AVATAR_CLAIM_V2_DDL,
        }
    }
}
const CONTENT_ROWS: &str = "json_type(raw_json,'$.new_chat_members') IS NULL AND json_type(raw_json,'$.left_chat_member') IS NULL";

pub(crate) struct ScopedWriter<'a> {
    pub(crate) config: &'a Config,
    pub(crate) chat: i64,
    pub(crate) user: i64,
    pub(crate) message_floor: i64,
    pub(crate) label_floor: i64,
    pub(crate) now: DateTime<Utc>,
}
impl ScopedWriter<'_> {
    async fn require(
        &self,
        tx: &NativeTx<'_>,
        avatar_required: bool,
        avatar_layout: AvatarLabelLayout,
    ) -> Result<()> {
        ensure!(
            self.config.community.moderation.enabled
                && self
                    .config
                    .chat_allows(self.chat, |chat| chat.ingest && chat.moderation),
            "native label writer outside configured moderation scope"
        );
        ensure!(
            !crate::telegram::identity::is_channel_sender_proxy(self.user),
            "invalid native label subject"
        );
        ensure!(
            has_closure(tx).await?,
            "native label writer requires full Decision revocation closure"
        );
        require_native_identity(
            tx,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.message_floor,
        )
        .await?;
        require_native_identity(
            tx,
            "spam_label_events",
            NATIVE_SPAM_LABEL_EVENTS_DDL,
            self.label_floor,
        )
        .await?;
        require_definition(tx, "table", "telegram_chat_users", NATIVE_CHAT_USERS_DDL).await?;
        if avatar_required {
            require_definition(
                tx,
                "table",
                "spammer_avatar_embeddings",
                avatar_layout.ddl(),
            )
            .await?;
        }
        Ok(())
    }
    async fn journal(&self, tx: &NativeTx<'_>, label: &str, spec: &SpamLabel) -> Result<i64> {
        let t = canonical_timestamp(self.now);
        let mut rows=tx.query("INSERT INTO spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) RETURNING id",turso::params![self.chat,self.user,label,spec.subtype.as_str(),spec.source.as_str(),spec.reason.as_str(),serde_json::to_string(&spec.evidence)?,spec.operator_id,t]).await?;
        let id = rows
            .next()
            .await?
            .context("native label id missing")?
            .get::<i64>(0)?;
        ensure!(
            rows.next().await?.is_none(),
            "native label returned multiple IDs"
        );
        drop(rows);
        after_label_insert(tx, id, self.now).await?;
        Ok(id)
    }
    pub(crate) async fn spam(
        &self,
        tx: &NativeTx<'_>,
        label: &SpamLabel,
        avatar_enabled: bool,
    ) -> Result<i64> {
        self.spam_with_avatar_layout(tx, label, avatar_enabled, AvatarLabelLayout::HistoricalV1)
            .await
    }

    pub(crate) async fn spam_with_avatar_layout(
        &self,
        tx: &NativeTx<'_>,
        label: &SpamLabel,
        avatar_enabled: bool,
        avatar_layout: AvatarLabelLayout,
    ) -> Result<i64> {
        let with_avatar = avatar_enabled && !matches!(&label.source, LabelSource::System);
        self.require(tx, with_avatar, avatar_layout).await?;
        let id = self.journal(tx, "spam", label).await?;
        let t = canonical_timestamp(self.now);
        tx.execute("UPDATE telegram_chat_users SET is_spammer=1,spam_score=max(spam_score,100),spam_last_marked_at=?3,spam_reason=?4,spam_type=?5,updated_at=?3 WHERE chat_id=?1 AND telegram_user_id=?2",turso::params![self.chat,self.user,t.as_str(),label.reason.as_str(),label.subtype.as_str()]).await?;
        let q = format!(
            "UPDATE telegram_messages SET spam_marked_at=coalesce(spam_marked_at,?3),spam_reason=?4,spam_source=?5,spam_type=coalesce(spam_type,?6) WHERE chat_id=?1 AND user_id=?2 AND source_channel_id IS NULL AND {CONTENT_ROWS}"
        );
        tx.execute(
            &q,
            turso::params![
                self.chat,
                self.user,
                t.as_str(),
                label.reason.as_str(),
                label.source.message_source(),
                label.subtype.as_str()
            ],
        )
        .await?;
        let q = format!(
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND spam_marked_at IS NOT NULL AND {CONTENT_ROWS}"
        );
        let mut r = tx.query(&q, (self.chat, self.user)).await?;
        let count = r
            .next()
            .await?
            .context("native label count missing")?
            .get::<i64>(0)?;
        drop(r);
        let mut r = tx
            .query(
                "SELECT spam_types FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
                (self.chat, self.user),
            )
            .await?;
        if let Some(row) = r.next().await? {
            let mut types: Value = serde_json::from_str(&row.get::<String>(0)?)?;
            let object = types
                .as_object_mut()
                .context("unsupported native spam_types shape")?;
            object.insert(label.subtype.clone(), serde_json::json!(count));
            drop(r);
            tx.execute("UPDATE telegram_chat_users SET spam_message_count=?3,spam_types=?4 WHERE chat_id=?1 AND telegram_user_id=?2",turso::params![self.chat,self.user,count,serde_json::to_string(&types)?]).await?;
        }
        if with_avatar {
            let mut rows = tx.query("SELECT created_at FROM new_user_audit_jobs WHERE chat_id=? AND telegram_user_id=?", (self.chat,self.user)).await?;
            while let Some(row) = rows.next().await? {
                ensure!(
                    parse_canonical_timestamp(&row.get::<String>(0)?).is_some(),
                    "noncanonical avatar audit timestamp"
                );
            }
            drop(rows);
            // No embedding/provider call. This is the exact durable queue
            // projection of the PG confirmed-avatar enqueue, same transaction.
            tx.execute("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at) SELECT cu.chat_id,cu.telegram_user_id,CASE WHEN p.profile_photo_file_id IS NOT NULL THEN coalesce(p.profile_photo_file_unique_id,p.profile_photo_file_id) ELSE coalesce(a.avatar_file_unique_id,a.avatar_file_id) END,coalesce(p.profile_photo_file_id,a.avatar_file_id),?3,?3,?3,?3 FROM telegram_chat_users cu LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=cu.telegram_user_id LEFT JOIN new_user_audit_jobs a ON a.id=(SELECT id FROM new_user_audit_jobs WHERE chat_id=cu.chat_id AND telegram_user_id=cu.telegram_user_id ORDER BY created_at DESC LIMIT 1) WHERE cu.chat_id=?1 AND cu.telegram_user_id=?2 AND cu.is_spammer=1 AND coalesce(p.profile_photo_file_id,a.avatar_file_id) IS NOT NULL ON CONFLICT(chat_id,telegram_user_id,avatar_file_unique_id) DO NOTHING",turso::params![self.chat,self.user,t]).await?;
        }
        Ok(id)
    }
    pub(crate) async fn normal(
        &self,
        tx: &NativeTx<'_>,
        reason: &str,
        evidence: &Value,
        operator: Option<i64>,
    ) -> Result<i64> {
        self.normal_with_avatar_layout(
            tx,
            reason,
            evidence,
            operator,
            AvatarLabelLayout::HistoricalV1,
        )
        .await
    }

    pub(crate) async fn normal_with_avatar_layout(
        &self,
        tx: &NativeTx<'_>,
        reason: &str,
        evidence: &Value,
        operator: Option<i64>,
        avatar_layout: AvatarLabelLayout,
    ) -> Result<i64> {
        // PG unconditionally removes avatar corpus entries even with current
        // feature disabled. Absent exact avatar table means refuse before journal.
        self.require(tx, true, avatar_layout).await?;
        let spec = SpamLabel {
            subtype: "confirmed_normal".into(),
            source: LabelSource::OwnerReview,
            reason: reason.into(),
            evidence: evidence.clone(),
            operator_id: operator,
        };
        let id = self.journal(tx, "not_spam", &spec).await?;
        tx.execute("UPDATE telegram_messages SET spam_marked_at=NULL,spam_reason=NULL,spam_source=NULL WHERE chat_id=?1 AND user_id=?2 AND source_channel_id IS NULL AND spam_source IN ('manual_owner_confirmation','system_automatic')",(self.chat,self.user)).await?;
        let q = format!(
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND spam_marked_at IS NOT NULL AND {CONTENT_ROWS}"
        );
        let mut r = tx.query(&q, (self.chat, self.user)).await?;
        let count = r
            .next()
            .await?
            .context("native label count missing")?
            .get::<i64>(0)?;
        drop(r);
        let q = format!(
            "SELECT spam_type,count(*) FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND spam_marked_at IS NOT NULL AND spam_type IS NOT NULL AND {CONTENT_ROWS} GROUP BY spam_type"
        );
        let mut r = tx.query(&q, (self.chat, self.user)).await?;
        let mut types = serde_json::Map::new();
        while let Some(row) = r.next().await? {
            types.insert(row.get::<String>(0)?, serde_json::json!(row.get::<i64>(1)?));
        }
        drop(r);
        tx.execute("UPDATE telegram_chat_users SET is_spammer=0,spam_score=0,spam_last_marked_at=NULL,spam_reason=NULL,spam_type=NULL,spam_message_count=?3,spam_types=?4,updated_at=?5 WHERE chat_id=?1 AND telegram_user_id=?2",turso::params![self.chat,self.user,count,serde_json::to_string(&types)?,canonical_timestamp(self.now)]).await?;
        tx.execute(
            "DELETE FROM spammer_avatar_embeddings WHERE chat_id=?1 AND telegram_user_id=?2",
            (self.chat, self.user),
        )
        .await?;
        Ok(id)
    }
}

#[tokio::test]
#[ignore = "actual combined22 imported fixture; no avatar table, so normal refuses"]
async fn staged_label_writer_actual_archive_and_missing_avatar_gate() {
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("label.db");
    std::fs::copy(&original, &path).unwrap();
    std::fs::copy(format!("{original}-wal"), dir.path().join("label.db-wal")).unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    let mut config = crate::config::test_config();
    let chat = -1004242;
    let user = 7001;
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    config.community.moderation.enabled = true;
    let now = DateTime::parse_from_rfc3339("2026-01-01T00:01:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let writer = ScopedWriter {
        config: &config,
        chat,
        user,
        message_floor: 11,
        label_floor: 9,
        now,
    };
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await
        .unwrap();
    let label = SpamLabel {
        subtype: "fixture".into(),
        source: LabelSource::OwnerManual,
        reason: "synthetic review".into(),
        evidence: serde_json::json!({"fixture":true}),
        operator_id: Some(901),
    };
    assert!(
        writer
            .normal(&tx, "synthetic", &serde_json::json!([]), Some(901))
            .await
            .is_err(),
        "normal cannot silently skip absent avatar corpus table"
    );
    assert!(
        writer.spam(&tx, &label, true).await.is_err(),
        "configured avatar queue cannot silently disappear"
    );
    let id = writer.spam(&tx, &label, false).await.unwrap();
    assert_eq!(id, 10);
    let mut r=tx.query("SELECT message_id,spam_marked_at,spam_source FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND message_id IN (500,501) ORDER BY message_id",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 500);
    assert!(row.get::<Option<String>>(1).unwrap().is_none());
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 501);
    assert!(row.get::<Option<String>>(1).unwrap().is_some());
    assert_eq!(row.get::<String>(2).unwrap(), "manual_owner_confirmation");
    drop(r);
    let mut r=tx.query("SELECT is_spammer,spam_message_count,spam_types FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    let row = r.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    let count = row.get::<i64>(1).unwrap();
    assert!(count >= 1);
    let types: Value = serde_json::from_str(&row.get::<String>(2).unwrap()).unwrap();
    assert_eq!(types["fixture"], count);
    drop(r);
    tx.rollback().await.unwrap();
}

/// Test-only source gate: the exact synthetic fixture must be seeded via
/// migration's actual source runner, never use arbitrary DATABASE_URL.
pub(crate) async fn combined32_pg_fixture() -> anyhow::Result<PgPool> {
    let url = std::env::var("ANATASE_TEST_DECISION_COMBINED32_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        matches!(parsed.host_str(), Some("127.0.0.1" | "localhost"))
            && parsed.path() == "/decision_label_fixture",
        "not the isolated Decision label fixture"
    );
    let pool = PgPool::connect(&url).await?;
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await?;
    let version: String = sqlx::query_scalar("SELECT current_setting('server_version_num')")
        .fetch_one(&pool)
        .await?;
    ensure!(
        name == "decision_label_fixture" && version == "160014",
        "wrong independent PG source engine"
    );
    let source_count:i64=sqlx::query_scalar("SELECT count(*) FROM telegram_messages WHERE chat_id=-1004242 AND message_id BETWEEN 500 AND 505").fetch_one(&pool).await?;
    ensure!(
        source_count == 6,
        "combined32 synthetic source fixture not present"
    );
    Ok(pool)
}

/// Scoped equality of source facts, with JSON values decoded on both engines.
/// Timestamp checks are separate to avoid conflating display formatting.
pub(crate) async fn label_snapshot_pair(
    pg: &mut sqlx::PgConnection,
    native: &turso::Connection,
) -> Result<()> {
    let queries = [
        (
            "SELECT jsonb_build_array(id,chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id) FROM spam_label_events ORDER BY id",
            "SELECT json_array(id,chat_id,telegram_user_id,label,subtype,source,reason,json(evidence),operator_telegram_user_id) FROM spam_label_events ORDER BY id",
        ),
        (
            "SELECT jsonb_build_array(chat_id,telegram_user_id,is_spammer::int,spam_score,spam_message_count,spam_reason,spam_type,spam_types) FROM telegram_chat_users ORDER BY chat_id,telegram_user_id",
            "SELECT json_array(chat_id,telegram_user_id,is_spammer,spam_score,spam_message_count,spam_reason,spam_type,json(spam_types)) FROM telegram_chat_users ORDER BY chat_id,telegram_user_id",
        ),
        (
            "SELECT jsonb_build_array(chat_id,message_id,user_id,(spam_marked_at IS NOT NULL)::int,spam_reason,spam_type,spam_source,raw_json) FROM telegram_messages ORDER BY chat_id,message_id",
            "SELECT json_array(chat_id,message_id,user_id,spam_marked_at IS NOT NULL,spam_reason,spam_type,spam_source,json(raw_json)) FROM telegram_messages ORDER BY chat_id,message_id",
        ),
        (
            "SELECT jsonb_build_array(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,lease_reclaim_count,error_kind,embedding_model,dataset_avatar_file_id) FROM spammer_avatar_embeddings ORDER BY chat_id,telegram_user_id,avatar_file_unique_id",
            "SELECT json_array(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,lease_reclaim_count,error_kind,embedding_model,dataset_avatar_file_id) FROM spammer_avatar_embeddings ORDER BY chat_id,telegram_user_id,avatar_file_unique_id",
        ),
        (
            "SELECT jsonb_build_array(chat_id,telegram_user_id,risk_decision_job_id,risk_decision_message_id,risk_decision_score,risk_contact_score,risk_score,risk_level,risk_signal_breakdown,risk_labels) FROM telegram_new_user_profile_audits ORDER BY chat_id,telegram_user_id",
            "SELECT json_array(chat_id,telegram_user_id,risk_decision_job_id,risk_decision_message_id,risk_decision_score,risk_contact_score,risk_score,risk_level,json(risk_signal_breakdown),json(risk_labels)) FROM telegram_new_user_profile_audits ORDER BY chat_id,telegram_user_id",
        ),
        (
            "SELECT jsonb_build_array(id::text,chat_id,telegram_user_id,status,decision_job_id,audit_job_id,setup_error_kind,attempts,setup_attempts) FROM telegram_risk_captcha_challenges ORDER BY id",
            "SELECT json_array(id,chat_id,telegram_user_id,status,decision_job_id,audit_job_id,setup_error_kind,attempts,setup_attempts) FROM telegram_risk_captcha_challenges ORDER BY id",
        ),
    ];
    for (p, n) in queries {
        let pg_rows: Vec<Value> = sqlx::query_scalar(p).fetch_all(&mut *pg).await?;
        let mut r = native.query(n, ()).await?;
        let mut native_rows = Vec::<Value>::new();
        while let Some(row) = r.next().await? {
            native_rows.push(serde_json::from_str(&row.get::<String>(0)?)?);
        }
        assert_eq!(
            pg_rows, native_rows,
            "synthetic label source projection mismatch: {p}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "actual combined32 imported artifact plus independently seeded local PG16 source fixture"]
async fn actual_combined32_scoped_label_avatar_postgres_differential() {
    let pg = combined32_pg_fixture().await.unwrap();
    let original = std::env::var("ANATASE_TEST_DECISION_COMBINED32_DB").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("label32.db");
    std::fs::copy(&original, &path).unwrap();
    std::fs::copy(format!("{original}-wal"), dir.path().join("label32.db-wal")).unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    let mut pg_tx = pg.begin().await.unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
        .fetch_one(&mut *pg_tx)
        .await
        .unwrap();
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await
        .unwrap();
    let chat = -1004242;
    let user = 7001;
    let mut config = crate::config::test_config();
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    config.community.moderation.enabled = true;
    let writer = ScopedWriter {
        config: &config,
        chat,
        user,
        message_floor: 11,
        label_floor: 9,
        now,
    };
    label_snapshot_pair(&mut pg_tx, &tx).await.unwrap();
    // Restore the source fixture's known active contribution and failed
    // challenge only in these disposable transactions to verify both hooks.
    sqlx::query("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=5,risk_decision_message_id=501,risk_decision_score=82,risk_contact_score=15,risk_decision_signals='[\"synthetic decision\"]',risk_contact_signals='[\"synthetic contact\"]' WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&mut *pg_tx).await.unwrap();
    tx.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=5,risk_decision_message_id=501,risk_decision_score=82,risk_contact_score=15,risk_decision_signals='[\"synthetic decision\"]',risk_contact_signals='[\"synthetic contact\"]',risk_score=97,risk_level='high',risk_signal_breakdown='[\"synthetic decision\",\"synthetic contact\"]' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    sqlx::query("UPDATE telegram_risk_captcha_challenges SET status='failed' WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&mut *pg_tx).await.unwrap();
    tx.execute("UPDATE telegram_risk_captcha_challenges SET status='failed' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
    label_snapshot_pair(&mut pg_tx, &tx).await.unwrap();
    let label = SpamLabel {
        subtype: "fixture".into(),
        source: LabelSource::OwnerManual,
        reason: "synthetic combined review".into(),
        evidence: serde_json::json!({"fixture":true,"exact":9007199254740993_u64}),
        operator_id: Some(901),
    };
    for expected in [10_i64, 11] {
        if expected == 11 {
            // Deliberately adversarial mix: audit has its own unique ID,
            // while profile has only a file ID. Never combine these.
            sqlx::query("UPDATE telegram_user_profiles SET profile_photo_file_unique_id=NULL WHERE telegram_user_id=$1").bind(user).execute(&mut *pg_tx).await.unwrap();
            tx.execute("UPDATE telegram_user_profiles SET profile_photo_file_unique_id=NULL WHERE telegram_user_id=?",(user,)).await.unwrap();
            sqlx::query("UPDATE new_user_audit_jobs SET avatar_file_unique_id='unrelated-audit-unique',avatar_file_id='unrelated-audit-file' WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&mut *pg_tx).await.unwrap();
            tx.execute("UPDATE new_user_audit_jobs SET avatar_file_unique_id='unrelated-audit-unique',avatar_file_id='unrelated-audit-file' WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
        }
        record_spam_in_transaction(&mut pg_tx, chat, user, &label, true)
            .await
            .unwrap();
        assert_eq!(writer.spam(&tx, &label, true).await.unwrap(), expected);
        label_snapshot_pair(&mut pg_tx, &tx).await.unwrap();
        let mut r=tx.query("SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=? AND avatar_file_unique_id='synthetic-current-avatar-unique'",(chat,user)).await.unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
        drop(r);
        if expected == 11 {
            let mut r = tx.query("SELECT avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=? AND avatar_file_unique_id='synthetic-current-avatar-file'",(chat,user)).await.unwrap();
            assert_eq!(
                r.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
                "synthetic-current-avatar-file"
            );
            assert!(r.next().await.unwrap().is_none());
        }
    }
    let evidence = serde_json::json!(["synthetic normal review"]);
    record_not_spam_in_transaction(
        &mut pg_tx,
        chat,
        user,
        "synthetic confirmed normal",
        &evidence,
        Some(901),
    )
    .await
    .unwrap();
    assert_eq!(
        writer
            .normal(&tx, "synthetic confirmed normal", &evidence, Some(901))
            .await
            .unwrap(),
        12
    );
    label_snapshot_pair(&mut pg_tx, &tx).await.unwrap();
    let pg_latest: DateTime<Utc> =
        sqlx::query_scalar("SELECT created_at FROM spam_label_events WHERE id=12")
            .fetch_one(&mut *pg_tx)
            .await
            .unwrap();
    let mut r = tx
        .query("SELECT created_at FROM spam_label_events WHERE id=12", ())
        .await
        .unwrap();
    let t = r.next().await.unwrap().unwrap().get::<String>(0).unwrap();
    assert_eq!(
        crate::db::turso_time::parse_canonical_timestamp(&t),
        Some(pg_latest)
    );
    drop(r);
    let mut r = tx
        .query(
            "SELECT count(*) FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=?",
            (chat, user),
        )
        .await
        .unwrap();
    assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0);
    drop(r);
    let mut r=tx.query("SELECT count(*) FROM spammer_avatar_embeddings WHERE (chat_id=-1004243 AND telegram_user_id=7001) OR (chat_id=-1004242 AND telegram_user_id=7002)",()).await.unwrap();
    assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 2);
    drop(r);
    pg_tx.rollback().await.unwrap();
    tx.rollback().await.unwrap();
}
