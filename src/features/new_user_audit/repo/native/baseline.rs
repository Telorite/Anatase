//! Ordinary scoped baseline persistence, separate from reviews, labels,
//! provider calls or actual native runtime admission.
use super::enqueue::{AuditBaselineWitness, BASELINE_SCHEMA};
use super::planned::PreparedJobReceipt;
use super::*;
use crate::db::turso_native::require_native_definition;
use crate::features::new_user_analysis::audit_materializer::{
    audit_insert_columns, project_audit_baseline_values,
};
use crate::features::new_user_analysis::audit_preparation::PreparedProfileAudit;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use teloxide_antispam::signals::{NewUserAnalysisConfig, NewUserFeatures, RiskAnalysis};
use turso::{Value as T, params_from_iter, transaction::Transaction};

pub(super) fn decision_parent_ddl() -> Result<&'static str> {
    BASELINE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|sql| sql.starts_with("CREATE TABLE moderation_decision_jobs ("))
        .context("missing authored baseline foreign-key parent")
}

pub(super) fn validate_pg_raw_json(raw: &RawValue) -> Result<()> {
    let mut pending = vec![raw];
    while let Some(value) = pending.pop() {
        match value.get().trim_start().as_bytes().first() {
            Some(b'{') => {
                let map: BTreeMap<String, &RawValue> = serde_json::from_str(value.get())?;
                for (key, value) in map {
                    ensure!(!key.contains('\0'), "invalid imported audit JSON key");
                    pending.push(value);
                }
            }
            Some(b'[') => {
                let values: Vec<&RawValue> = serde_json::from_str(value.get())?;
                pending.extend(values);
            }
            Some(b'"') => {
                let text: String = serde_json::from_str(value.get())?;
                ensure!(!text.contains('\0'), "invalid imported audit JSON string");
            }
            _ => {}
        }
    }
    Ok(())
}

/// PostgreSQL JSONB || retains arbitrary precision decimal tokens and
/// distinguishes arrays, objects and scalar/JSON null. Avoid a lossy Value
/// conversion for already imported supplemental signal facts.
fn concat_jsonb(left: &str, right: &str) -> Result<String> {
    let a: Box<RawValue> = serde_json::from_str(left)?;
    let b: Box<RawValue> = serde_json::from_str(right)?;
    validate_pg_raw_json(&a)?;
    validate_pg_raw_json(&b)?;
    let kind = |v: &RawValue| v.get().trim_start().as_bytes().first().copied();
    if kind(&a) == Some(b'{') && kind(&b) == Some(b'{') {
        let mut a: BTreeMap<String, Box<RawValue>> = serde_json::from_str(a.get())?;
        let b: BTreeMap<String, Box<RawValue>> = serde_json::from_str(b.get())?;
        a.extend(b);
        return Ok(serde_json::to_string(&a)?);
    }
    fn items(v: Box<RawValue>) -> Result<Vec<Box<RawValue>>> {
        if v.get().trim_start().starts_with('[') {
            Ok(serde_json::from_str(v.get())?)
        } else {
            Ok(vec![v])
        }
    }
    let mut a = items(a)?;
    a.extend(items(b)?);
    Ok(serde_json::to_string(&a)?)
}

struct Supplemental {
    score: i32,
    signals: String,
}
impl Supplemental {
    fn zero() -> Self {
        Self {
            score: 0,
            signals: "[]".into(),
        }
    }
    fn from_row(row: &turso::Row, i: usize) -> Result<Self> {
        let score = i32::try_from(row.get::<i64>(i)?)?;
        let signals = row.get::<String>(i + 1)?;
        let raw: &RawValue = serde_json::from_str(&signals)?;
        validate_pg_raw_json(raw)?;
        Ok(Self { score, signals })
    }
}
struct CurrentBaseline {
    first: Supplemental,
    avatar: Supplemental,
    channel: Supplemental,
    external: Supplemental,
}

fn combine(
    risk_score: i32,
    risk_signals: &serde_json::Value,
    current: CurrentBaseline,
    reset_avatar: bool,
) -> Result<(i32, &'static str, String)> {
    let avatar = if reset_avatar {
        Supplemental::zero()
    } else {
        current.avatar
    };
    let mut score = risk_score;
    let mut signals = serde_json::to_string(risk_signals)?;
    for item in [current.first, avatar, current.channel, current.external] {
        score = score
            .checked_add(item.score)
            .context("baseline risk score overflow")?;
        signals = concat_jsonb(&signals, &item.signals)?;
    }
    let score = score.min(100);
    let level = if score >= 70 {
        "high"
    } else if score >= 40 {
        "medium"
    } else {
        "low"
    };
    Ok((score, level, signals))
}

fn unchanged_column(column: &str) -> bool {
    matches!(
        column,
        "chat_id"
            | "telegram_user_id"
            | "risk_first_message_score"
            | "risk_first_message_signals"
            | "risk_avatar_score"
            | "risk_avatar_signals"
            | "risk_personal_channel_score"
            | "risk_personal_channel_signals"
            | "risk_external_score"
            | "risk_external_signals"
            | "risk_score"
            | "risk_level"
            | "risk_signal_breakdown"
    )
}

pub(crate) struct BaselineWrite<'a> {
    pub features: &'a NewUserFeatures,
    pub risk: &'a RiskAnalysis,
    pub config: &'a NewUserAnalysisConfig,
    pub reset_avatar: bool,
    pub expected: Option<AuditBaselineWitness<'a>>,
}

impl NativeAuditQueue {
    /// Baseline data half inside an existing ordinary native transaction.
    /// Expected None precisely means no baseline row yet; Some requires the
    /// unchanged generation/hash witness. Supplemental fields are read and
    /// reduced under the same immediate transaction as the write.
    pub(super) async fn write_baseline_on(
        &self,
        tx: &Transaction<'_>,
        write: BaselineWrite<'_>,
        at: &str,
    ) -> Result<()> {
        let BaselineWrite {
            features,
            risk,
            config,
            reset_avatar,
            expected,
        } = write;
        ensure!(
            self.chats.contains(&features.chat_id) && features.telegram_user_id > 0,
            "native baseline scope mismatch"
        );
        self.require_baseline_layout(tx).await?;
        require_native_definition(
            tx,
            "table",
            "moderation_decision_jobs",
            decision_parent_ddl()?,
        )
        .await?;
        let mut fk = tx.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            fk.next()
                .await?
                .context("missing native foreign-key setting")?
                .get::<i64>(0)?
                == 1
                && fk.next().await?.is_none(),
            "native baseline requires foreign keys"
        );
        drop(fk);
        parse_canonical_timestamp(at).context("invalid native baseline clock")?;
        let mut rows=tx.query("SELECT unified_audit_generation,unified_audit_snapshot_hash,
        risk_first_message_score,risk_first_message_signals,risk_avatar_score,risk_avatar_signals,
        risk_personal_channel_score,risk_personal_channel_signals,risk_external_score,risk_external_signals
        FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",
            (features.chat_id,features.telegram_user_id)).await?;
        let current = rows.next().await?;
        let current = match (current, expected) {
            (None, None) => None,
            (Some(row), Some(expected)) => {
                ensure!(
                    expected.generation >= 0
                        && row.get::<i64>(0)? == expected.generation
                        && row.get::<Option<String>>(1)?.as_deref() == expected.snapshot_hash
                        && rows.next().await?.is_none(),
                    "stale native baseline witness"
                );
                Some(CurrentBaseline {
                    first: Supplemental::from_row(&row, 2)?,
                    avatar: Supplemental::from_row(&row, 4)?,
                    channel: Supplemental::from_row(&row, 6)?,
                    external: Supplemental::from_row(&row, 8)?,
                })
            }
            _ => anyhow::bail!("native baseline existence mismatch"),
        };
        drop(rows);
        let projected = project_audit_baseline_values(features, risk, config)?;
        let columns = audit_insert_columns();
        let mut binds = vec![T::Text(at.to_owned())];
        if let Some(current) = current {
            let (combined, level, signals) =
                combine(risk.score, &risk.signals, current, reset_avatar)?;
            let mut updates = vec!["analyzed_at=?".to_owned()];
            for (column, value) in columns.iter().copied().zip(projected.iter()) {
                if unchanged_column(column) {
                    continue;
                }
                updates.push(format!("{column}=?"));
                binds.push(value.native()?);
            }
            if reset_avatar {
                updates.extend([
                    "risk_avatar_score=?".to_owned(),
                    "risk_avatar_signals=?".to_owned(),
                ]);
                binds.extend([T::Integer(0), T::Text("[]".into())]);
            }
            updates.extend([
                "risk_score=?".to_owned(),
                "risk_level=?".to_owned(),
                "risk_signal_breakdown=?".to_owned(),
            ]);
            binds.extend([
                T::Integer(i64::from(combined)),
                T::Text(level.to_owned()),
                T::Text(signals),
            ]);
            binds.extend([
                T::Integer(features.chat_id),
                T::Integer(features.telegram_user_id),
            ]);
            let sql = format!(
                "UPDATE telegram_new_user_profile_audits SET {} WHERE chat_id=? AND telegram_user_id=?",
                updates.join(",")
            );
            ensure!(
                tx.execute(&sql, params_from_iter(binds)).await? == 1,
                "native baseline update lost"
            );
        } else {
            for v in projected.iter() {
                binds.push(v.native()?);
            }
            let placeholders = vec!["?"; binds.len()].join(",");
            let sql = format!(
                "INSERT INTO telegram_new_user_profile_audits(analyzed_at,{}) VALUES({placeholders})",
                columns.join(",")
            );
            ensure!(
                tx.execute(&sql, params_from_iter(binds)).await? == 1,
                "native baseline insert lost"
            );
        }
        Ok(())
    }

    /// Data-only ordinary baseline upsert. Its caller supplies an explicit
    /// prior-row witness; this does not schedule an audit job or change
    /// review/label state. A combined planner transaction can reuse the
    /// same private write_baseline_on without a second commit.
    #[allow(dead_code)]
    pub(crate) async fn persist_ordinary_baseline(&self, write: BaselineWrite<'_>) -> Result<()> {
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let at = canonical_pg_timestamp((self.clock)())?;
        self.write_baseline_on(&tx, write, &at).await?;
        tx.commit().await?;
        Ok(())
    }
}

impl NativeAuditQueue {
    /// Ordinary baseline and job-side generation transition commit together.
    /// The prepared value borrows the exact features used to calculate it.
    /// The caller still owes any URL/review writes and genuine runtime
    /// ownership; this data receipt is not an admission or action grant.
    #[allow(dead_code)]
    pub(crate) async fn persist_prepared_ordinary_audit(
        &self,
        prepared: &PreparedProfileAudit<'_>,
        expected: Option<AuditBaselineWitness<'_>>,
    ) -> Result<PreparedJobReceipt> {
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let at = canonical_pg_timestamp((self.clock)())?;
        let receipt = self
            .persist_prepared_ordinary_audit_on(&tx, prepared, expected, &at)
            .await?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub(super) async fn persist_prepared_ordinary_audit_on(
        &self,
        tx: &Transaction<'_>,
        prepared: &PreparedProfileAudit<'_>,
        expected: Option<AuditBaselineWitness<'_>>,
        at: &str,
    ) -> Result<PreparedJobReceipt> {
        let features = prepared.features;
        ensure!(
            prepared.input_json["subject"]["chat_id"].as_i64() == Some(features.chat_id)
                && prepared.input_json["subject"]["telegram_user_id"].as_i64()
                    == Some(features.telegram_user_id)
                && prepared.snapshot_hash.len() == 64
                && prepared
                    .snapshot_hash
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit()),
            "native prepared audit subject/hash mismatch"
        );
        let params = NewUserAuditJobParams {
            chat_id: features.chat_id,
            telegram_user_id: features.telegram_user_id,
            snapshot_hash: &prepared.snapshot_hash,
            prompt_version: crate::features::new_user_audit::prompt::PROMPT_VERSION,
            input_json: &prepared.input_json,
            avatar_file_id: features.profile_photo_file_id.as_deref(),
            avatar_file_unique_id: features.profile_photo_file_unique_id.as_deref(),
            review_threshold: prepared.analysis_config.review_threshold,
        };
        self.write_baseline_on(
            tx,
            BaselineWrite {
                features,
                risk: &prepared.risk,
                config: &prepared.analysis_config,
                reset_avatar: prepared.avatar_changed,
                expected,
            },
            at,
        )
        .await?;
        let baseline = expected.unwrap_or(AuditBaselineWitness {
            generation: 0,
            snapshot_hash: None,
        });
        let receipt = self
            .apply_prepared_job_plan_on(tx, params, baseline, prepared.job_plan, at)
            .await?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::new_user_analysis::audit_materializer::{
        AuditBaselineValue, save_audit_in_transaction,
    };
    use serde_json::json;
    use sqlx::Row;
    use std::sync::Mutex;

    fn fixture_risk(score: i32) -> RiskAnalysis {
        RiskAnalysis {
            score,
            level: (if score >= 70 {
                "high"
            } else if score >= 40 {
                "medium"
            } else {
                "low"
            })
            .into(),
            primary_class: None,
            class_scores: json!({"fixture":score}),
            labels: vec!["fixture".into()],
            reasons: vec!["synthetic".into()],
            signals: json!([{"fixture":score}]),
        }
    }
    fn fixture_features(chat: i64, user: i64, now: DateTime<Utc>) -> NewUserFeatures {
        NewUserFeatures {
            chat_id: chat,
            telegram_user_id: user,
            first_seen_at: Some(now - chrono::TimeDelta::hours(2)),
            last_seen_at: Some(now),
            account_seen_age_sec: Some(7200),
            chat_age_sec: Some(314),
            first_message_id: Some(7),
            last_message_id: Some(9),
            message_count: 8,
            reply_count: 3,
            link_count: 2,
            media_count: 1,
            voice_count: 1,
            message_count_24h: 7,
            link_count_24h: 2,
            burst_messages_per_min: Some(1.0 / 3.0),
            first_message_text: Some("Привет 🦀".into()),
            last_message_text: Some("synthetic".into()),
            recent_message_texts: vec!["Привет 🦀".into(), "synthetic".into()],
            id_rank_ratio: Some(0.1),
            username: Some("Fixture_01".into()),
            first_name: Some("Имя".into()),
            display_name: Some("Имя".into()),
            is_premium: Some(false),
            bio: Some("synthetic".into()),
            language_code: Some("ru".into()),
            profile_photo_file_id: Some("fixture".into()),
            profile_photo_file_unique_id: Some("fixture-unique".into()),
            profile_photo_count: Some(2),
            profile_photo_width: Some(40),
            profile_photo_height: Some(60),
            profile_accent_color_id: Some(3),
            personal_channel_chat_id: Some(-10077),
            personal_channel_title: Some("Synthetic channel".into()),
            personal_channel_last_message_id: Some(3),
            personal_channel_last_message_at: Some(now - chrono::TimeDelta::minutes(1)),
            personal_channel_refreshed_at: Some(now),
            member_status: Some("member".into()),
            member_is_present: Some(true),
            member_is_admin: Some(false),
            join_event_seen: true,
            invite_link: Some("synthetic".into()),
            ..Default::default()
        }
    }

    async fn compare_baselines(
        queue: &NativeAuditQueue,
        pool: &PgPool,
        features: &NewUserFeatures,
        risk: &RiskAnalysis,
        config: &NewUserAnalysisConfig,
    ) {
        let cols = audit_insert_columns();
        let markers = project_audit_baseline_values(features, risk, config).unwrap();
        let select = format!(
            "SELECT {},analyzed_at,unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2",
            cols.join(",")
        );
        let pg = sqlx::query(sqlx::AssertSqlSafe(select))
            .bind(features.chat_id)
            .bind(features.telegram_user_id)
            .fetch_one(pool)
            .await
            .unwrap();
        let conn = queue.connect().unwrap();
        let select = format!(
            "SELECT {},analyzed_at,unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",
            cols.join(",")
        );
        let mut rows = conn
            .query(&select, (features.chat_id, features.telegram_user_id))
            .await
            .unwrap();
        let native = rows.next().await.unwrap().unwrap();
        assert!(rows.next().await.unwrap().is_none());
        for (i, (column, kind)) in cols.iter().copied().zip(markers.iter()).enumerate() {
            let actual = native.get_value(i).unwrap();
            let expected = match kind {
                AuditBaselineValue::I16(_) => pg
                    .try_get::<Option<i16>, _>(column)
                    .unwrap()
                    .map_or(T::Null, |v| T::Integer(i64::from(v))),
                AuditBaselineValue::I32(_) => pg
                    .try_get::<Option<i32>, _>(column)
                    .unwrap()
                    .map_or(T::Null, |v| T::Integer(i64::from(v))),
                AuditBaselineValue::I64(_) => pg
                    .try_get::<Option<i64>, _>(column)
                    .unwrap()
                    .map_or(T::Null, T::Integer),
                AuditBaselineValue::Bool(_) => pg
                    .try_get::<Option<bool>, _>(column)
                    .unwrap()
                    .map_or(T::Null, |v| T::Integer(i64::from(v))),
                AuditBaselineValue::Time(_) => pg
                    .try_get::<Option<DateTime<Utc>>, _>(column)
                    .unwrap()
                    .map_or(T::Null, |v| T::Text(canonical_pg_timestamp(v).unwrap())),
                AuditBaselineValue::F64(_) => pg
                    .try_get::<Option<f64>, _>(column)
                    .unwrap()
                    .map_or(T::Null, |v| T::Text(format!("{v}"))),
                AuditBaselineValue::Text(_) => pg
                    .try_get::<Option<String>, _>(column)
                    .unwrap()
                    .map_or(T::Null, T::Text),
                AuditBaselineValue::Json(_) => {
                    let sql = format!(
                        "SELECT {column}::text FROM telegram_new_user_profile_audits WHERE chat_id=$1 AND telegram_user_id=$2"
                    );
                    let pg_raw: String = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                        .bind(features.chat_id)
                        .bind(features.telegram_user_id)
                        .fetch_one(pool)
                        .await
                        .unwrap();
                    let T::Text(native_raw) = actual else {
                        panic!("missing JSON for {column}")
                    };
                    let equal: bool = sqlx::query_scalar("SELECT $1::text::jsonb=$2::text::jsonb")
                        .bind(pg_raw)
                        .bind(&native_raw)
                        .fetch_one(pool)
                        .await
                        .unwrap();
                    assert!(equal, "JSON differs at {column}");
                    continue;
                }
            };
            assert_eq!(actual, expected, "baseline column {column}");
        }
        let pg_analyzed: DateTime<Utc> = pg.get("analyzed_at");
        assert_eq!(
            native.get::<String>(cols.len()).unwrap(),
            canonical_pg_timestamp(pg_analyzed).unwrap()
        );
        assert_eq!(
            native.get::<i64>(cols.len() + 1).unwrap(),
            pg.get::<i64, _>("unified_audit_generation")
        );
        assert_eq!(
            native.get::<Option<String>>(cols.len() + 2).unwrap(),
            pg.get::<Option<String>, _>("unified_audit_snapshot_hash")
        );
    }

    async fn persist_both(
        queue: &NativeAuditQueue,
        clock: &Mutex<DateTime<Utc>>,
        pool: Option<&PgPool>,
        write: BaselineWrite<'_>,
    ) {
        let (features, risk, config) = (write.features, write.risk, write.config);
        if let Some(pool) = pool {
            let mut tx = pool.begin().await.unwrap();
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            *clock.lock().unwrap() = now;
            save_audit_in_transaction(&mut tx, features, risk, config, write.reset_avatar)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        queue.persist_ordinary_baseline(write).await.unwrap();
        if let Some(pool) = pool {
            compare_baselines(queue, pool, features, risk, config).await;
        }
    }

    async fn exercise(pool: Option<&PgPool>) {
        let mut cfg = crate::config::test_config();
        cfg.new_user_audit_enabled = true;
        cfg.community.moderation.enabled = true;
        let chat = cfg.community.chats["main"].id;
        let user = 70001_i64;
        let dir = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(dir.path().join("baseline.db").to_str().unwrap())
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
        let mut queue = NativeAuditQueue::from_database(db, &cfg, 0).await.unwrap();
        let now = DateTime::from_timestamp(1700000000, 123456000).unwrap();
        let clock = Arc::new(Mutex::new(now));
        let reader = clock.clone();
        queue.clock = Arc::new(move || *reader.lock().unwrap());
        let mut features = fixture_features(chat, user, now);
        let config = NewUserAnalysisConfig::default();
        let risk = fixture_risk(12);
        persist_both(
            &queue,
            &clock,
            pool,
            BaselineWrite {
                features: &features,
                risk: &risk,
                config: &config,
                reset_avatar: false,
                expected: None,
            },
        )
        .await;

        // A later baseline refresh must retain independent supplemental
        // evidence, including arbitrary precision JSON numbers.
        let first = "[9007199254740993,{\"x\":123456789012345678901234567890.001}]";
        let avatar = "[{ } ]";
        let channel = "{\"channel\":1}";
        let external = "null";
        conn.execute("UPDATE telegram_new_user_profile_audits SET risk_first_message_score=10,risk_first_message_signals=?1,risk_avatar_score=20,risk_avatar_signals=?2,risk_personal_channel_score=30,risk_personal_channel_signals=?3,risk_external_score=40,risk_external_signals=?4,unified_audit_generation=8,unified_audit_snapshot_hash='previous' WHERE chat_id=?5 AND telegram_user_id=?6",params_from_iter([T::Text(first.into()),T::Text(avatar.into()),T::Text(channel.into()),T::Text(external.into()),T::Integer(chat),T::Integer(user)])).await.unwrap();
        if let Some(pool) = pool {
            sqlx::query("UPDATE telegram_new_user_profile_audits SET risk_first_message_score=10,risk_first_message_signals=$1::text::jsonb,risk_avatar_score=20,risk_avatar_signals=$2::text::jsonb,risk_personal_channel_score=30,risk_personal_channel_signals=$3::text::jsonb,risk_external_score=40,risk_external_signals=$4::text::jsonb,unified_audit_generation=8,unified_audit_snapshot_hash='previous' WHERE chat_id=$5 AND telegram_user_id=$6").bind(first).bind(avatar).bind(channel).bind(external).bind(chat).bind(user).execute(pool).await.unwrap();
        }
        let expected = AuditBaselineWitness {
            generation: 8,
            snapshot_hash: Some("previous"),
        };
        features.message_count = 9;
        features.username = Some("Updated".into());
        persist_both(
            &queue,
            &clock,
            pool,
            BaselineWrite {
                features: &features,
                risk: &fixture_risk(8),
                config: &config,
                reset_avatar: false,
                expected: Some(expected),
            },
        )
        .await;
        let mut rows=conn.query("SELECT risk_score,risk_level,risk_avatar_score,risk_signal_breakdown FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 100);
        assert_eq!(row.get::<String>(1).unwrap(), "high");
        assert_eq!(row.get::<i64>(2).unwrap(), 20);
        assert!(row.get::<String>(3).unwrap().contains("9007199254740993"));
        drop(rows);
        features.profile_photo_file_unique_id = Some("new-fixture-unique".into());
        persist_both(
            &queue,
            &clock,
            pool,
            BaselineWrite {
                features: &features,
                risk: &fixture_risk(5),
                config: &config,
                reset_avatar: true,
                expected: Some(expected),
            },
        )
        .await;
        let mut rows=conn.query("SELECT risk_score,risk_avatar_score,risk_avatar_signals,unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 85);
        assert_eq!(row.get::<i64>(1).unwrap(), 0);
        assert_eq!(row.get::<String>(2).unwrap(), "[]");
        assert_eq!(row.get::<i64>(3).unwrap(), 8);
        assert_eq!(row.get::<String>(4).unwrap(), "previous");
        drop(rows);
        if pool.is_none() {
            conn.execute("UPDATE telegram_new_user_profile_audits SET risk_external_signals=?1 WHERE chat_id=?2 AND telegram_user_id=?3",
                (r#""\u0000""#,chat,user)).await.unwrap();
            assert!(
                queue
                    .persist_ordinary_baseline(BaselineWrite {
                        features: &features,
                        risk: &fixture_risk(5),
                        config: &config,
                        reset_avatar: false,
                        expected: Some(expected)
                    })
                    .await
                    .is_err()
            );
            conn.execute("UPDATE telegram_new_user_profile_audits SET risk_external_signals='null' WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        }
        // Missing/stale witness leaves the exact prior row intact.
        for wrong in [
            None,
            Some(AuditBaselineWitness {
                generation: 7,
                snapshot_hash: Some("previous"),
            }),
        ] {
            assert!(
                queue
                    .persist_ordinary_baseline(BaselineWrite {
                        features: &features,
                        risk: &fixture_risk(99),
                        config: &config,
                        reset_avatar: false,
                        expected: wrong
                    })
                    .await
                    .is_err()
            );
        }
        if let Some(pool) = pool {
            compare_baselines(&queue, pool, &features, &fixture_risk(5), &config).await;
        }
        use crate::features::new_user_analysis::audit_preparation::{
            AuditPriorFacts, prepare_profile_audit,
        };
        let mut other = fixture_features(chat, user + 1, now);
        let prepared = prepare_profile_audit(
            &other,
            crate::db::membership::MembershipContext::CurrentMember,
            &cfg,
            now,
            None,
            None,
            &AuditPriorFacts::default(),
        )
        .unwrap();
        assert_eq!(prepared.job_plan, PreparedJobPlan::Generate);
        let params = NewUserAuditJobParams {
            chat_id: chat,
            telegram_user_id: user + 1,
            snapshot_hash: &prepared.snapshot_hash,
            prompt_version: crate::features::new_user_audit::prompt::PROMPT_VERSION,
            input_json: &prepared.input_json,
            avatar_file_id: other.profile_photo_file_id.as_deref(),
            avatar_file_unique_id: other.profile_photo_file_unique_id.as_deref(),
            review_threshold: prepared.analysis_config.review_threshold,
        };
        if let Some(pool) = pool {
            let mut tx = pool.begin().await.unwrap();
            let at: DateTime<Utc> = sqlx::query_scalar("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            *clock.lock().unwrap() = at;
            enqueue_new_user_audit_job_in_transaction(&mut tx, params)
                .await
                .unwrap();
            save_audit_in_transaction(
                &mut tx,
                &other,
                &prepared.risk,
                &prepared.analysis_config,
                prepared.avatar_changed,
            )
            .await
            .unwrap();
            record_new_user_audit_snapshot_in_transaction(&mut tx, params)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let receipt = queue
            .persist_prepared_ordinary_audit(&prepared, None)
            .await
            .unwrap();
        assert_eq!(receipt.generation, 1);
        assert!(matches!(
            receipt.disposition,
            super::super::planned::PreparedJobDisposition::Enqueued(_)
        ));
        let job_id = receipt.target_job_id.unwrap();
        if let Some(pool) = pool {
            compare_baselines(
                &queue,
                pool,
                &other,
                &prepared.risk,
                &prepared.analysis_config,
            )
            .await;
            let (id,hash,input,generation):(i64,String,serde_json::Value,i64)=sqlx::query_as("SELECT id,snapshot_hash,input_json,audit_generation FROM new_user_audit_jobs WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user+1).fetch_one(pool).await.unwrap();
            assert_eq!(id, job_id);
            assert_eq!(hash, prepared.snapshot_hash);
            assert_eq!(input, prepared.input_json);
            assert_eq!(generation, receipt.generation);
        }
        let mut rows=conn.query("SELECT snapshot_hash,input_json,audit_generation FROM new_user_audit_jobs WHERE id=?1",(job_id,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), prepared.snapshot_hash);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.get::<String>(1).unwrap()).unwrap(),
            prepared.input_json
        );
        assert_eq!(row.get::<i64>(2).unwrap(), 1);
        drop(rows);
        let previous_hash = prepared.snapshot_hash.clone();
        let previous_username = other.username.clone().unwrap();
        drop(prepared);
        // Force a failure after the baseline write, before the job-side
        // advance: the transaction must restore the exact previous data.
        conn.execute("UPDATE telegram_new_user_profile_audits SET unified_audit_generation=?1 WHERE chat_id=?2 AND telegram_user_id=?3",(i64::MAX,chat,user+1)).await.unwrap();
        other.username = Some("ShouldRollback".into());
        let next = prepare_profile_audit(
            &other,
            crate::db::membership::MembershipContext::CurrentMember,
            &cfg,
            now,
            None,
            None,
            &AuditPriorFacts::default(),
        )
        .unwrap();
        assert!(
            queue
                .persist_prepared_ordinary_audit(
                    &next,
                    Some(AuditBaselineWitness {
                        generation: i64::MAX,
                        snapshot_hash: Some(&previous_hash)
                    })
                )
                .await
                .is_err()
        );
        let mut rows=conn.query("SELECT username,unified_audit_generation,unified_audit_snapshot_hash FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user+1)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), previous_username);
        assert_eq!(row.get::<i64>(1).unwrap(), i64::MAX);
        assert_eq!(row.get::<String>(2).unwrap(), previous_hash);
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT count(*) FROM new_user_audit_jobs WHERE chat_id=?1 AND telegram_user_id=?2",
                (chat, user + 1),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
    }
    #[tokio::test]
    async fn native_ordinary_baseline_preserves_supplemental_and_witness() {
        exercise(None).await;
    }
    #[tokio::test]
    #[ignore = "requires fresh dedicated local PG fixture"]
    async fn native_ordinary_baseline_actual_pg_differential() {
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
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_new_user_profile_audits")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        exercise(Some(&pool)).await;
    }
}
