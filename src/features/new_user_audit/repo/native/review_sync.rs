//! Ordinary moderator queue data synchronization only. No notification,
//! callback, label mutation or sanction is performed by this module.
use super::baseline::validate_pg_raw_json;
use super::enqueue::{BASELINE_SCHEMA, jsonb_equal};
use super::*;
use serde_json::value::RawValue;
use turso::transaction::Transaction;

fn review_ddl() -> Result<&'static str> {
    BASELINE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE spam_review_requests ("))
        .context("missing authored native review table")
}

impl NativeAuditQueue {
    /// Port the existing PostgreSQL review-row sync in the same ordinary
    /// transaction. The allocator floor is independently supplied, never
    /// inferred from current retained IDs or a review status.
    pub(super) async fn sync_review_from_baseline_on(
        &self,
        tx: &Transaction<'_>,
        chat: i64,
        user: i64,
        threshold: i32,
        review_floor: i64,
        at: &str,
    ) -> Result<()> {
        ensure!(
            self.chats.contains(&chat) && user > 0,
            "native review sync scope mismatch"
        );
        self.require_baseline_layout(tx).await?;
        require_native_identity(tx, "spam_review_requests", review_ddl()?, review_floor).await?;
        parse_canonical_timestamp(at).context("invalid review sync time")?;
        let mut rows=tx.query("SELECT risk_score,risk_signal_breakdown FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?;
        let row = rows
            .next()
            .await?
            .context("missing native review source baseline")?;
        let score = i32::try_from(row.get::<i64>(0)?)?;
        let signals = row.get::<String>(1)?;
        let raw: &RawValue = serde_json::from_str(&signals)?;
        validate_pg_raw_json(raw)?;
        ensure!(
            rows.next().await?.is_none(),
            "ambiguous native review source"
        );
        drop(rows);
        let clipped_score = score.clamp(0, 100);
        let clipped_threshold = threshold.clamp(0, 100);
        if score < threshold {
            ensure!(tx.execute("UPDATE spam_review_requests SET risk_score=?3,review_threshold=?4,risk_signals=?5 WHERE chat_id=?1 AND telegram_user_id=?2 AND status='pending'",
                (chat,user,i64::from(clipped_score),i64::from(clipped_threshold),signals)).await?<=1,"ambiguous native lower review update");
            return Ok(());
        }
        let mut existing=tx.query("SELECT status,notification_status,notified_risk_score,notified_risk_signals FROM spam_review_requests WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?;
        let reset = if let Some(row) = existing.next().await? {
            let status = row.get::<String>(0)?;
            let notification = row.get::<String>(1)?;
            let notified_score = row.get::<Option<i64>>(2)?.map(i32::try_from).transpose()?;
            let notified_signals = row.get::<Option<String>>(3)?;
            let old_raw: Option<&RawValue> = notified_signals
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
            if let Some(raw) = old_raw {
                validate_pg_raw_json(raw)?;
            }
            ensure!(
                existing.next().await?.is_none(),
                "ambiguous native review row"
            );
            status == "pending"
                && matches!(notification.as_str(), "pending" | "retry_wait" | "sent")
                && (notified_score != Some(clipped_score) || !jsonb_equal(old_raw, Some(raw), 0)?)
        } else {
            false
        };
        drop(existing);
        // Keep INSERT ... ON CONFLICT, not UPDATE-on-existence: PostgreSQL
        // consumes a sequence value even when an existing row is refreshed.
        ensure!(tx.execute("INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,review_threshold,risk_signals,notified_at,notification_next_attempt_at)
            VALUES(?1,?2,?3,?4,?5,?6,?6) ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET
            risk_score=excluded.risk_score,review_threshold=excluded.review_threshold,risk_signals=excluded.risk_signals,
            notification_status=CASE WHEN ?7=1 THEN 'retry_wait' ELSE spam_review_requests.notification_status END,
            notification_next_attempt_at=CASE WHEN ?7=1 THEN excluded.notification_next_attempt_at ELSE spam_review_requests.notification_next_attempt_at END",
            turso::params![chat,user,i64::from(clipped_score),i64::from(clipped_threshold),signals,at,i64::from(reset)]).await?==1,"native review upsert lost");
        require_native_identity(tx, "spam_review_requests", review_ddl()?, review_floor).await?;
        Ok(())
    }
}

use super::enqueue::AuditBaselineWitness;
use super::planned::PreparedJobReceipt;
use crate::db::turso_native::require_native_definition;
use crate::features::new_user_analysis::audit_preparation::{
    PreparedProfileAudit, project_profile_audit_url_observation,
};

const URL_SHADOW_TABLE: &str = "telegram_url_shadow_observations";
const URL_SHADOW_INDEX: &str = "telegram_url_shadow_observations_recent_idx";

fn url_shadow_ddl() -> Result<&'static str> {
    BASELINE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE telegram_url_shadow_observations ("))
        .context("missing authored URL shadow table")
}
fn url_shadow_index_ddl() -> Result<&'static str> {
    BASELINE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE INDEX telegram_url_shadow_observations_recent_idx "))
        .context("missing authored URL shadow index")
}

/// Data-only inputs for storage of one ordinary audit snapshot. URL source
/// facts must come from the same observation used to prepare the audit;
/// this type neither authorizes a live startup nor a moderation action.
pub(crate) struct PreparedOrdinaryEffects<'a, 'f> {
    pub prepared: &'a PreparedProfileAudit<'f>,
    pub expected: Option<AuditBaselineWitness<'a>>,
    pub review_floor: i64,
    pub latest_link: Option<&'a (i32, Option<String>)>,
    pub relationships: &'a Value,
}

impl NativeAuditQueue {
    pub(super) async fn write_profile_url_shadow_on(
        &self,
        tx: &Transaction<'_>,
        prepared: &PreparedProfileAudit<'_>,
        latest_link: Option<&(i32, Option<String>)>,
        relationships: &Value,
        at: &str,
    ) -> Result<()> {
        let chat = prepared.features.chat_id;
        let user = prepared.features.telegram_user_id;
        ensure!(
            self.chats.contains(&chat) && user > 0,
            "native URL observation scope mismatch"
        );
        require_native_definition(tx, "table", URL_SHADOW_TABLE, url_shadow_ddl()?).await?;
        require_native_definition(tx, "index", URL_SHADOW_INDEX, url_shadow_index_ddl()?).await?;
        let mut triggers = tx
            .query(
                "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1 LIMIT 1",
                (URL_SHADOW_TABLE,),
            )
            .await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected native URL observation trigger"
        );
        drop(triggers);
        parse_canonical_timestamp(at).context("invalid URL observation time")?;
        ensure!(relationships.is_object(), "invalid URL observation shape");
        let projected = project_profile_audit_url_observation(
            prepared.trigger_fingerprint.as_deref(),
            latest_link,
            relationships,
            prepared.campaign_present || prepared.features.personal_channel_has_adult_links,
        )?;
        let evidence = serde_json::to_string(&serde_json::json!({
            "relationships": relationships,
            "analysis": projected.analysis,
        }))?;
        ensure!(tx.execute("INSERT INTO telegram_url_shadow_observations(chat_id,telegram_user_id,source_fingerprint,observed_at,shadow_score,evidence)
            VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET
            source_fingerprint=excluded.source_fingerprint,observed_at=excluded.observed_at,shadow_score=excluded.shadow_score,evidence=excluded.evidence",
            (chat,user,projected.source_fingerprint,at,i64::from(projected.shadow_score),evidence)).await? == 1, "native URL observation upsert lost");
        Ok(())
    }

    /// The four data obligations of the ordinary audit commit, with the
    /// existing review refresh rule and no notification/provider dispatch.
    #[allow(dead_code)]
    pub(crate) async fn persist_prepared_ordinary_audit_with_effects(
        &self,
        effects: PreparedOrdinaryEffects<'_, '_>,
    ) -> Result<PreparedJobReceipt> {
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let at = canonical_pg_timestamp((self.clock)())?;
        let receipt = self
            .persist_prepared_ordinary_audit_with_effects_on(&tx, effects, &at)
            .await?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub(crate) async fn persist_prepared_ordinary_audit_with_effects_on(
        &self,
        tx: &Transaction<'_>,
        effects: PreparedOrdinaryEffects<'_, '_>,
        at: &str,
    ) -> Result<PreparedJobReceipt> {
        let PreparedOrdinaryEffects {
            prepared,
            expected,
            review_floor,
            latest_link,
            relationships,
        } = effects;
        self.write_profile_url_shadow_on(tx, prepared, latest_link, relationships, at)
            .await?;
        let receipt = self
            .persist_prepared_ordinary_audit_on(tx, prepared, expected, at)
            .await?;
        if !prepared.run_audit_job || prepared.avatar_changed {
            self.sync_review_from_baseline_on(
                tx,
                prepared.features.chat_id,
                prepared.features.telegram_user_id,
                prepared.analysis_config.review_threshold,
                review_floor,
                at,
            )
            .await?;
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::super::baseline::decision_parent_ddl;
    use super::*;
    use crate::features::new_user_analysis::audit_materializer::save_audit_in_transaction;
    use crate::features::new_user_analysis::audit_preparation::{
        AuditPriorFacts, prepare_profile_audit,
    };
    use crate::features::new_user_analysis::record_url_shadow_observation_in_transaction;
    use serde_json::json;
    use sqlx::Row;
    use std::sync::Mutex;
    use turso::Value as T;

    const COLS: &[&str] = &[
        "id",
        "chat_id",
        "telegram_user_id",
        "risk_score",
        "risk_signals",
        "status",
        "notified_at",
        "reviewed_at",
        "reviewed_by_user_id",
        "notification_status",
        "notification_attempts",
        "notification_next_attempt_at",
        "notification_processing_started_at",
        "notification_lease_expires_at",
        "notification_error_kind",
        "notification_message_id",
        "notified_risk_score",
        "notified_risk_signals",
        "notification_consecutive_failures",
        "notification_lease_reclaim_count",
        "notification_delivery_risk_score",
        "notification_delivery_risk_signals",
        "review_threshold",
        "notification_delivery_review_threshold",
    ];

    fn is_json(i: usize) -> bool {
        matches!(i, 4 | 17 | 21)
    }
    fn is_time(i: usize) -> bool {
        matches!(i, 6 | 7 | 11 | 12 | 13)
    }
    fn is_bigint(i: usize) -> bool {
        matches!(i, 0 | 1 | 2 | 8)
    }
    fn is_integer(i: usize) -> bool {
        matches!(i, 3 | 10 | 15 | 16 | 18 | 19 | 20 | 22 | 23)
    }

    async fn compare(
        queue: &NativeAuditQueue,
        pool: Option<&PgPool>,
        chat: i64,
        user: i64,
    ) -> Option<(i64, String, i64)> {
        let conn = queue.connect().unwrap();
        let native_sql = format!(
            "SELECT {} FROM spam_review_requests WHERE chat_id=?1 AND telegram_user_id=?2",
            COLS.join(",")
        );
        let mut rows = conn.query(&native_sql, (chat, user)).await.unwrap();
        let native = rows.next().await.unwrap();
        assert!(rows.next().await.unwrap().is_none());
        let seq_native = {
            let mut rows = conn
                .query(
                    "SELECT seq FROM sqlite_sequence WHERE name='spam_review_requests'",
                    (),
                )
                .await
                .unwrap();
            rows.next()
                .await
                .unwrap()
                .map_or(0, |r| r.get::<i64>(0).unwrap())
        };
        if let Some(pool) = pool {
            let cols = COLS
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if is_json(i) {
                        format!("{c}::text")
                    } else {
                        (*c).to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            let pg_sql = format!(
                "SELECT {cols} FROM spam_review_requests WHERE chat_id=$1 AND telegram_user_id=$2"
            );
            let pg = sqlx::query(sqlx::AssertSqlSafe(pg_sql))
                .bind(chat)
                .bind(user)
                .fetch_optional(pool)
                .await
                .unwrap();
            assert_eq!(native.is_some(), pg.is_some());
            if let (Some(native), Some(pg)) = (&native, pg) {
                for (i, column) in COLS.iter().enumerate() {
                    let actual = native.get_value(i).unwrap();
                    if is_json(i) {
                        let native_raw = match actual {
                            T::Null => None,
                            T::Text(s) => Some(s),
                            _ => panic!("invalid native review JSON {column}"),
                        };
                        let pg_raw: Option<String> = pg.try_get(i).unwrap();
                        let equal: bool = sqlx::query_scalar(
                            "SELECT $1::text::jsonb IS NOT DISTINCT FROM $2::text::jsonb",
                        )
                        .bind(native_raw)
                        .bind(pg_raw)
                        .fetch_one(pool)
                        .await
                        .unwrap();
                        assert!(equal, "review JSON mismatch at {column}");
                        continue;
                    }
                    let expected = if is_time(i) {
                        pg.try_get::<Option<DateTime<Utc>>, _>(i)
                            .unwrap()
                            .map_or(T::Null, |at| T::Text(canonical_pg_timestamp(at).unwrap()))
                    } else if is_bigint(i) {
                        pg.try_get::<Option<i64>, _>(i)
                            .unwrap()
                            .map_or(T::Null, T::Integer)
                    } else if is_integer(i) {
                        pg.try_get::<Option<i32>, _>(i)
                            .unwrap()
                            .map_or(T::Null, |n| T::Integer(i64::from(n)))
                    } else {
                        pg.try_get::<Option<String>, _>(i)
                            .unwrap()
                            .map_or(T::Null, T::Text)
                    };
                    assert_eq!(actual, expected, "review column {column}");
                }
            }
            let (last, called): (i64, bool) =
                sqlx::query_as("SELECT last_value,is_called FROM spam_review_requests_id_seq")
                    .fetch_one(pool)
                    .await
                    .unwrap();
            assert_eq!(
                seq_native,
                if called { last } else { 0 },
                "review allocator high-water mismatch"
            );
        }
        native.map(|row| {
            (
                row.get::<i64>(0).unwrap(),
                row.get::<String>(9).unwrap(),
                seq_native,
            )
        })
    }

    async fn set_baseline(
        queue: &NativeAuditQueue,
        pool: Option<&PgPool>,
        chat: i64,
        user: i64,
        score: i32,
        signals: &str,
    ) {
        queue.connect().unwrap().execute("UPDATE telegram_new_user_profile_audits SET risk_score=?1,risk_signal_breakdown=?2 WHERE chat_id=?3 AND telegram_user_id=?4",turso::params![score,signals,chat,user]).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE telegram_new_user_profile_audits SET risk_score=$1,risk_signal_breakdown=$2::text::jsonb WHERE chat_id=$3 AND telegram_user_id=$4").bind(score).bind(signals).bind(chat).bind(user).execute(pool).await.unwrap();
        }
    }

    async fn sync_both(
        queue: &NativeAuditQueue,
        clock: &Mutex<DateTime<Utc>>,
        pool: Option<&PgPool>,
        chat: i64,
        user: i64,
        threshold: i32,
    ) -> Option<(i64, String, i64)> {
        let at = if let Some(pool) = pool {
            let mut tx = pool.begin().await.unwrap();
            let at: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            sync_spam_review_from_audit_in_transaction(&mut tx, chat, user, threshold)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            at
        } else {
            *clock.lock().unwrap() + chrono::TimeDelta::seconds(1)
        };
        *clock.lock().unwrap() = at;
        let mut conn = queue.connect().unwrap();
        conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        queue
            .sync_review_from_baseline_on(
                &tx,
                chat,
                user,
                threshold,
                0,
                &canonical_pg_timestamp(at).unwrap(),
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
        compare(queue, pool, chat, user).await
    }

    async fn compare_url(
        conn: &Connection,
        pool: Option<&PgPool>,
        chat: i64,
        user: i64,
    ) -> (String, i64) {
        let mut rows=conn.query("SELECT source_fingerprint,shadow_score,observed_at,evidence FROM telegram_url_shadow_observations WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let fingerprint = row.get::<String>(0).unwrap();
        let score = row.get::<i64>(1).unwrap();
        let at = row.get::<String>(2).unwrap();
        let evidence = row.get::<String>(3).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        if let Some(pool) = pool {
            let pg=sqlx::query("SELECT source_fingerprint,shadow_score,observed_at,evidence FROM telegram_url_shadow_observations WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).fetch_one(pool).await.unwrap();
            assert_eq!(fingerprint, pg.get::<String, _>(0));
            assert_eq!(score, i64::from(pg.get::<i16, _>(1)));
            assert_eq!(
                at,
                canonical_pg_timestamp(pg.get::<DateTime<Utc>, _>(2)).unwrap()
            );
            assert_eq!(
                serde_json::from_str::<Value>(&evidence).unwrap(),
                pg.get::<Value, _>(3)
            );
        }
        (fingerprint, score)
    }

    async fn exercise(pool: Option<&PgPool>) {
        let mut cfg = crate::config::test_config();
        cfg.new_user_audit_enabled = true;
        cfg.community.moderation.enabled = true;
        let chat = cfg.community.chats["main"].id;
        let user = 71001_i64;
        let dir = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(dir.path().join("review.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(DDL, ()).await.unwrap();
        conn.execute(decision_parent_ddl().unwrap(), ())
            .await
            .unwrap();
        conn.execute(super::super::enqueue::baseline_ddl().unwrap(), ())
            .await
            .unwrap();
        conn.execute(review_ddl().unwrap(), ()).await.unwrap();
        conn.execute(url_shadow_ddl().unwrap(), ()).await.unwrap();
        conn.execute(url_shadow_index_ddl().unwrap(), ())
            .await
            .unwrap();
        let mut queue = NativeAuditQueue::from_database(db, &cfg, 0).await.unwrap();
        let now = DateTime::from_timestamp(1700000000, 123456000).unwrap();
        let at = canonical_pg_timestamp(now).unwrap();
        let clock = Arc::new(Mutex::new(now));
        let reader = clock.clone();
        queue.clock = Arc::new(move || *reader.lock().unwrap());
        conn.execute("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at,risk_score,risk_signal_breakdown) VALUES(?1,?2,?3,20,'[]')",(chat,user,at.as_str())).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at,risk_score,risk_signal_breakdown) VALUES($1,$2,$3,20,'[]')").bind(chat).bind(user).bind(now).execute(pool).await.unwrap();
        }
        assert!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .is_none()
        );
        let signals = r#"{"b":9007199254740993,"a":1}"#;
        set_baseline(&queue, pool, chat, user, 80, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "pending".into(), 1)
        );
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "retry_wait".into(), 2)
        );
        // A semantically identical notified snapshot must not re-arm.
        let old = r#"{"a":1.00,"b":9007199254740993.0}"#;
        conn.execute("UPDATE spam_review_requests SET notification_status='sent',notified_risk_score=80,notified_risk_signals=?1,notification_next_attempt_at=?2,notification_message_id=77 WHERE chat_id=?3 AND telegram_user_id=?4",(old,at.as_str(),chat,user)).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE spam_review_requests SET notification_status='sent',notified_risk_score=80,notified_risk_signals=$1::text::jsonb,notification_next_attempt_at=$2,notification_message_id=77 WHERE chat_id=$3 AND telegram_user_id=$4").bind(old).bind(now).bind(chat).bind(user).execute(pool).await.unwrap();
        }
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "sent".into(), 3)
        );
        set_baseline(&queue, pool, chat, user, 81, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "retry_wait".into(), 4)
        );
        let end = now + chrono::TimeDelta::minutes(10);
        conn.execute("UPDATE spam_review_requests SET notification_status='processing',notification_attempts=3,notification_processing_started_at=?1,notification_lease_expires_at=?2,notification_delivery_risk_score=81,notification_delivery_risk_signals=?3,notification_delivery_review_threshold=70 WHERE chat_id=?4 AND telegram_user_id=?5",turso::params![at.as_str(),canonical_pg_timestamp(end).unwrap(),signals,chat,user]).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE spam_review_requests SET notification_status='processing',notification_attempts=3,notification_processing_started_at=$1,notification_lease_expires_at=$2,notification_delivery_risk_score=81,notification_delivery_risk_signals=$3::text::jsonb,notification_delivery_review_threshold=70 WHERE chat_id=$4 AND telegram_user_id=$5").bind(now).bind(end).bind(signals).bind(chat).bind(user).execute(pool).await.unwrap();
        }
        set_baseline(&queue, pool, chat, user, 82, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "processing".into(), 5)
        );
        set_baseline(&queue, pool, chat, user, 10, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "processing".into(), 5)
        );
        conn.execute("UPDATE spam_review_requests SET status='confirmed_not_spam',notification_status='sent',reviewed_at=?1,reviewed_by_user_id=99 WHERE chat_id=?2 AND telegram_user_id=?3",(at.as_str(),chat,user)).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE spam_review_requests SET status='confirmed_not_spam',notification_status='sent',reviewed_at=$1,reviewed_by_user_id=99 WHERE chat_id=$2 AND telegram_user_id=$3").bind(now).bind(chat).bind(user).execute(pool).await.unwrap();
        }
        set_baseline(&queue, pool, chat, user, 83, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "sent".into(), 6)
        );
        set_baseline(&queue, pool, chat, user, 9, signals).await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "sent".into(), 6)
        );
        // SQL NULL is not the notified JSON null value.
        conn.execute("UPDATE spam_review_requests SET status='pending',notification_status='sent',notified_risk_score=80,notified_risk_signals=NULL WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE spam_review_requests SET status='pending',notification_status='sent',notified_risk_score=80,notified_risk_signals=NULL WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(pool).await.unwrap();
        }
        set_baseline(&queue, pool, chat, user, 80, "null").await;
        assert_eq!(
            sync_both(&queue, &clock, pool, chat, user, 70)
                .await
                .unwrap(),
            (1, "retry_wait".into(), 7)
        );
        // Never create a partially committed baseline/job when a required
        // review allocator floor has not been installed.
        let features = teloxide_antispam::signals::NewUserFeatures {
            chat_id: chat,
            telegram_user_id: user + 1,
            message_count: 1,
            profile_photo_file_unique_id: Some("synthetic-avatar".into()),
            first_message_text: Some("synthetic".into()),
            ..Default::default()
        };
        // A test-only profile makes the actual combined review branch
        // deterministic without changing any production threshold.
        cfg.community.moderation.risk_profile = "fixture".into();
        cfg.community.risk_profiles.insert(
            "fixture".into(),
            crate::config_file::RiskProfile {
                version: "fixture".into(),
                old_user_message_threshold: 5,
                review_threshold: 0,
                telegram_id: None,
                telegram_id_time: None,
            },
        );
        let prepared = prepare_profile_audit(
            &features,
            crate::db::membership::MembershipContext::Unknown,
            &cfg,
            now,
            None,
            None,
            &AuditPriorFacts::default(),
        )
        .unwrap();
        assert!(prepared.avatar_changed);
        let relationships = json!({"unique_external_url_count":3,"verified_threat_feed_hit":true,"feed_snapshot":{"revision":"fixture"}});
        let effects = |review_floor| PreparedOrdinaryEffects {
            prepared: &prepared,
            expected: None,
            review_floor,
            latest_link: None,
            relationships: &relationships,
        };
        assert!(
            queue
                .persist_prepared_ordinary_audit_with_effects(effects(999))
                .await
                .is_err()
        );
        let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2),(SELECT count(*) FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2),(SELECT count(*) FROM telegram_url_shadow_observations WHERE chat_id=?1 AND telegram_user_id=?2)",(chat,user+1)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap()
            ),
            (0, 0, 0)
        );
        drop(rows);
        let params = NewUserAuditJobParams {
            chat_id: chat,
            telegram_user_id: user + 1,
            snapshot_hash: &prepared.snapshot_hash,
            prompt_version: crate::features::new_user_audit::prompt::PROMPT_VERSION,
            input_json: &prepared.input_json,
            avatar_file_id: features.profile_photo_file_id.as_deref(),
            avatar_file_unique_id: features.profile_photo_file_unique_id.as_deref(),
            review_threshold: prepared.analysis_config.review_threshold,
        };
        assert_eq!(prepared.job_plan, PreparedJobPlan::Generate);
        if let Some(pool) = pool {
            let mut tx = pool.begin().await.unwrap();
            let at: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            *clock.lock().unwrap() = at;
            let projection = project_profile_audit_url_observation(
                prepared.trigger_fingerprint.as_deref(),
                None,
                &relationships,
                prepared.campaign_present || features.personal_channel_has_adult_links,
            )
            .unwrap();
            record_url_shadow_observation_in_transaction(
                &mut tx,
                chat,
                user + 1,
                &projection.source_fingerprint,
                projection.shadow_score,
                &relationships,
                &projection.analysis,
            )
            .await
            .unwrap();
            enqueue_new_user_audit_job_in_transaction(&mut tx, params)
                .await
                .unwrap();
            save_audit_in_transaction(
                &mut tx,
                &features,
                &prepared.risk,
                &prepared.analysis_config,
                prepared.avatar_changed,
            )
            .await
            .unwrap();
            sync_spam_review_from_audit_in_transaction(
                &mut tx,
                chat,
                user + 1,
                prepared.analysis_config.review_threshold,
            )
            .await
            .unwrap();
            record_new_user_audit_snapshot_in_transaction(&mut tx, params)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let receipt = queue
            .persist_prepared_ordinary_audit_with_effects(effects(0))
            .await
            .unwrap();
        assert_eq!(receipt.generation, 1);
        assert!(receipt.target_job_id.is_some());
        assert_eq!(
            compare(&queue, pool, chat, user + 1).await.unwrap(),
            (8, "pending".into(), 8)
        );
        let initial = compare_url(&conn, pool, chat, user + 1).await;
        assert!(initial.1 > 0);
        // Current empty source must replace a prior positive observation,
        // not leave stale advisory evidence on the row.
        let empty = json!({});
        let cleared_at = if let Some(pool) = pool {
            let mut tx = pool.begin().await.unwrap();
            let at: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let expected = project_profile_audit_url_observation(
                prepared.trigger_fingerprint.as_deref(),
                None,
                &empty,
                prepared.campaign_present || features.personal_channel_has_adult_links,
            )
            .unwrap();
            record_url_shadow_observation_in_transaction(
                &mut tx,
                chat,
                user + 1,
                &expected.source_fingerprint,
                expected.shadow_score,
                &empty,
                &expected.analysis,
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            at
        } else {
            *clock.lock().unwrap() + chrono::TimeDelta::seconds(1)
        };
        let mut writer = queue.connect().unwrap();
        let tx = writer
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        queue
            .write_profile_url_shadow_on(
                &tx,
                &prepared,
                None,
                &empty,
                &canonical_pg_timestamp(cleared_at).unwrap(),
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let cleared = compare_url(&conn, pool, chat, user + 1).await;
        assert_ne!(cleared.0, initial.0);
        assert_eq!(cleared.1, 0);
    }

    #[tokio::test]
    async fn native_ordinary_review_sync_preserves_notification_state() {
        exercise(None).await;
    }
    #[tokio::test]
    #[ignore = "requires fresh dedicated local PG fixture"]
    async fn native_ordinary_review_sync_actual_pg_differential() {
        let ds = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = ds.parse().unwrap();
        assert!(matches!(
            url.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(url.path(), "/archive_mock_fixture");
        let pool = PgPool::connect(&ds).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM spam_review_requests")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        exercise(Some(&pool)).await;
    }
}
