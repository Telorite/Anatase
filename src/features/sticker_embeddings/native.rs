//! Explicit private staged sticker observation repository. The active source
//! records historical sticker identities (including across edits); this store
//! does not reinterpret or delete those observations. No selector/provider
//! enabled by app startup. Both parent and queue DDL must be source-linked.
use super::*;
use crate::db::{
    telegram::NATIVE_MESSAGES_DDL,
    turso_native::{norm_ddl, require_native_identity},
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use turso::{Connection, Database, transaction::TransactionBehavior};

pub(crate) const NATIVE_STICKER_DDL: &str = r#"CREATE TABLE sticker_message_embeddings (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 sticker_file_unique_id TEXT NOT NULL, sticker_file_id TEXT NOT NULL, pack_name TEXT, embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id,sticker_file_unique_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)"#;

fn time(now: DateTime<Utc>) -> String {
    canonical_timestamp(now)
}
fn now() -> anyhow::Result<DateTime<Utc>> {
    DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).context("invalid sticker clock")
}
fn after(now: DateTime<Utc>, seconds: i64) -> anyhow::Result<String> {
    Ok(time(
        now.checked_add_signed(chrono::Duration::seconds(seconds))
            .context("sticker deadline overflow")?,
    ))
}

#[allow(dead_code)] // Not selected at startup; explicit staged repository.
pub(crate) struct NativeStickerStore {
    db: Database,
    message_floor: i64,
}
#[allow(dead_code)]
impl NativeStickerStore {
    pub(crate) async fn from_database(db: Database, message_floor: i64) -> anyhow::Result<Self> {
        let this = Self { db, message_floor };
        let conn = this.connect().await?;
        this.require_layout(&conn).await?;
        // Imported timestamps and counters are the authority, not inferred
        // from the engine's permissive affinities. Fail closed on bad rows.
        let mut rows=conn.query("SELECT next_attempt_at,processing_started_at,lease_expires_at,created_at,updated_at,attempts,lease_reclaim_count FROM sticker_message_embeddings",()).await?;
        while let Some(row) = rows.next().await? {
            for col in 0..5 {
                if let Some(value) = row.get::<Option<String>>(col)? {
                    ensure!(
                        parse_canonical_timestamp(&value).is_some(),
                        "noncanonical sticker timestamp"
                    );
                }
            }
            ensure!(
                row.get::<i64>(5)? >= 0 && row.get::<i64>(6)? >= 0,
                "negative legacy sticker attempt counter"
            );
        }
        Ok(this)
    }
    async fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("missing FK readback")?
                .get::<i64>(0)?
                == 1,
            "native sticker FK disabled"
        );
        drop(rows);
        Ok(conn)
    }
    async fn require_layout(&self, conn: &Connection) -> anyhow::Result<()> {
        require_native_identity(
            conn,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.message_floor,
        )
        .await?;
        let mut rows = conn
            .query(
                "SELECT type,sql FROM sqlite_schema WHERE name='sticker_message_embeddings'",
                (),
            )
            .await?;
        let row = rows.next().await?.context("missing native sticker table")?;
        ensure!(
            row.get::<String>(0)? == "table"
                && norm_ddl(&row.get::<String>(1)?) == norm_ddl(NATIVE_STICKER_DDL)
                && rows.next().await?.is_none(),
            "incompatible native sticker table DDL"
        );
        drop(rows);
        let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='sticker_message_embeddings' LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected sticker table trigger"
        );
        drop(rows);
        let mut rows = conn
            .query("PRAGMA foreign_key_check(sticker_message_embeddings)", ())
            .await?;
        ensure!(
            rows.next().await?.is_none(),
            "orphaned native sticker observation"
        );
        Ok(())
    }
    /// Called only after the actual moderation observer admits the author and
    /// uses the shared sticker_ref_from_object parser. Like PG, historical
    /// distinct stickers on the same message remain separate observations.
    pub(crate) async fn enqueue(
        &self,
        chat: i64,
        user: i64,
        id: i32,
        sticker: &StickerRef,
    ) -> anyhow::Result<u64> {
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let count = Self::enqueue_in_validated_tx(&tx, chat, user, id, sticker, now()?).await?;
        tx.commit().await?;
        Ok(count)
    }
    // Shared transaction kernel remains private: only a repository which
    // has validated its parent, exact sticker layout and FK mode may call
    // it. No acquisition of a second owner or observer admission here.
    async fn enqueue_in_validated_tx(
        tx: &Connection,
        chat: i64,
        user: i64,
        id: i32,
        sticker: &StickerRef,
        instant: DateTime<Utc>,
    ) -> anyhow::Result<u64> {
        let timestamp = time(instant);
        Ok(tx.execute("INSERT INTO sticker_message_embeddings(chat_id,telegram_user_id,message_id,sticker_file_unique_id,sticker_file_id,pack_name,next_attempt_at,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?7) ON CONFLICT(chat_id,message_id,sticker_file_unique_id) DO NOTHING",(chat,user,i64::from(id),sticker.file_unique_id.as_str(),sticker.file_id.as_str(),sticker.pack_name.as_deref(),timestamp.as_str())).await?)
    }
    pub(super) async fn claim(&self) -> anyhow::Result<Option<StickerEmbeddingJob>> {
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = now()?;
        let stamp = time(now);
        // Same PG queue order; final primary key tie-breaker is deterministic
        // only for equal timestamps (PG leaves that order unspecified).
        let mut rows=tx.query("SELECT chat_id,telegram_user_id,message_id,sticker_file_unique_id,sticker_file_id,attempts,lease_reclaim_count,status FROM sticker_message_embeddings WHERE (status IN ('pending','retry_wait') AND next_attempt_at<=?1) OR (status='processing' AND lease_expires_at<=?1) ORDER BY next_attempt_at,created_at,chat_id,message_id,sticker_file_unique_id LIMIT 1",(stamp.as_str(),)).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.commit().await?;
            return Ok(None);
        };
        let job = StickerEmbeddingJob {
            chat_id: row.get(0)?,
            user_id: row.get(1)?,
            message_id: i32::try_from(row.get::<i64>(2)?)?,
            file_unique_id: row.get(3)?,
            file_id: row.get(4)?,
            attempts: i32::try_from(row.get::<i64>(5)?)?
                .checked_add(1)
                .context("sticker attempts overflow")?,
        };
        let status = row.get::<String>(7)?;
        let reclaim = i32::try_from(row.get::<i64>(6)?)?
            .checked_add(i32::from(status == "processing"))
            .context("sticker reclaim overflow")?;
        ensure!(
            job.attempts > 0 && reclaim >= 0,
            "invalid sticker lease counters"
        );
        drop(rows);
        let deadline = after(now, STICKER_EMBEDDING_LEASE.seconds())?;
        let count=tx.execute("UPDATE sticker_message_embeddings SET status='processing',attempts=?4,lease_reclaim_count=?5,processing_started_at=?6,lease_expires_at=?7,updated_at=?6 WHERE chat_id=?1 AND message_id=?2 AND sticker_file_unique_id=?3",(job.chat_id,i64::from(job.message_id),job.file_unique_id.as_str(),i64::from(job.attempts),i64::from(reclaim),stamp.as_str(),deadline.as_str())).await?;
        ensure!(count == 1, "sticker claim changed");
        tx.commit().await?;
        Ok(Some(job))
    }
    pub(super) async fn ready(
        &self,
        config: &Config,
        job: &StickerEmbeddingJob,
        embedding: &str,
    ) -> anyhow::Result<CasResult> {
        let embedding = pgvector_literal(&parse_vector(embedding)?)?;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let stamp = time(now()?);
        let count=tx.execute("UPDATE sticker_message_embeddings SET embedding=?5,embedding_model=?6,status='ready',processing_started_at=NULL,lease_expires_at=NULL,error_kind=NULL,updated_at=?7 WHERE chat_id=?1 AND message_id=?2 AND sticker_file_unique_id=?3 AND attempts=?4 AND status='processing'",(job.chat_id,i64::from(job.message_id),job.file_unique_id.as_str(),i64::from(job.attempts),embedding.as_str(),config.rag_embedding_model.as_str(),stamp.as_str())).await?;
        tx.commit().await?;
        CasResult::from_rows_affected(count)
    }
    pub(super) async fn failed(
        &self,
        job: &StickerEmbeddingJob,
        error: &str,
    ) -> anyhow::Result<CasResult> {
        let (status, delay) = sticker_failure_policy(job.attempts, error);
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = now()?;
        let stamp = time(now);
        let deadline = after(now, delay)?;
        let count=tx.execute("UPDATE sticker_message_embeddings SET status=?5,error_kind=?6,next_attempt_at=?7,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?8 WHERE chat_id=?1 AND message_id=?2 AND sticker_file_unique_id=?3 AND attempts=?4 AND status='processing'",(job.chat_id,i64::from(job.message_id),job.file_unique_id.as_str(),i64::from(job.attempts),status,error,deadline.as_str(),stamp.as_str())).await?;
        tx.commit().await?;
        CasResult::from_rows_affected(count)
    }
    /// Full file-wide historical model/window scope, like PG, not a public
    /// per-chat search API. The caller must pass the complete per-instance
    /// history; a one-chat subset cannot qualify cross-chat cluster parity.
    pub(super) async fn peers(
        &self,
        embedding: &str,
        model: &str,
        exclude: i64,
    ) -> anyhow::Result<ClusterPeers> {
        let q = parse_vector(embedding)?;
        let cutoff = after(now()?, -CLUSTER_WINDOW_DAYS * 86400)?;
        let conn = self.connect().await?;
        self.require_layout(&conn).await?;
        let mut rows=conn.query("SELECT telegram_user_id,embedding FROM sticker_message_embeddings WHERE status='ready' AND embedding_model=?1 AND telegram_user_id<>?2 AND created_at>=?3",(model,exclude,cutoff.as_str())).await?;
        let mut authors = std::collections::HashSet::new();
        let mut nearest = 0.0_f64;
        while let Some(row) = rows.next().await? {
            let v = parse_vector(&row.get::<String>(1)?)?;
            let Some(sim) = pg_cosine(&q, &v)? else {
                continue;
            };
            // PG SIMD summation order depends on its build. A candidate near
            // the threshold is not a qualified decision until actual paired
            // numeric parity has been proved; refuse the shadow metric rather
            // than silently classify it. Never an automatic sanction.
            ensure!(
                (sim - CLUSTER_COSINE_THRESHOLD).abs() > 1e-5,
                "sticker cosine threshold numerically ambiguous"
            );
            if 1.0 - sim <= 1.0 - CLUSTER_COSINE_THRESHOLD {
                authors.insert(row.get::<i64>(0)?);
                nearest = nearest.max(sim);
            }
        }
        Ok(ClusterPeers {
            distinct_authors: i64::try_from(authors.len())?,
            nearest_cosine: nearest,
        })
    }
}
fn parse_vector(value: &str) -> anyhow::Result<Vec<f32>> {
    let v: Vec<f32> = serde_json::from_str(value)?;
    pgvector_literal(&v)?;
    Ok(v)
}
fn pg_cosine(a: &[f32], b: &[f32]) -> anyhow::Result<Option<f64>> {
    let (mut dot, mut aa, mut bb) = (0.0f32, 0.0f32, 0.0f32);
    for (&x, &y) in a.iter().zip(b) {
        dot += x * y;
        aa += x * x;
        bb += y * y;
    }
    ensure!(
        dot.is_finite() && aa.is_finite() && bb.is_finite(),
        "sticker cosine accumulation overflow"
    );
    if aa == 0.0 || bb == 0.0 {
        return Ok(None);
    }
    Ok(Some(
        (f64::from(dot) / (f64::from(aa) * f64::from(bb)).sqrt()).clamp(-1.0, 1.0),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::telegram::NATIVE_MESSAGES_DDL;
    use serde_json::json;

    pub(super) async fn state(pool: &PgPool, store: &NativeStickerStore) -> Vec<serde_json::Value> {
        let pg:Vec<serde_json::Value>=sqlx::query_scalar("SELECT jsonb_build_array(chat_id,telegram_user_id,message_id,sticker_file_unique_id,sticker_file_id,pack_name,embedding::text,embedding_model,status,attempts,lease_reclaim_count,error_kind,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL) FROM sticker_message_embeddings ORDER BY chat_id,message_id,sticker_file_unique_id").fetch_all(pool).await.unwrap();
        let conn = store.connect().await.unwrap();
        let mut rows=conn.query("SELECT chat_id,telegram_user_id,message_id,sticker_file_unique_id,sticker_file_id,pack_name,embedding,embedding_model,status,attempts,lease_reclaim_count,error_kind,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL FROM sticker_message_embeddings ORDER BY chat_id,message_id,sticker_file_unique_id",()).await.unwrap();
        let mut native = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            native.push(json!([
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<String>(3).unwrap(),
                row.get::<String>(4).unwrap(),
                row.get::<Option<String>>(5).unwrap(),
                row.get::<Option<String>>(6).unwrap(),
                row.get::<Option<String>>(7).unwrap(),
                row.get::<String>(8).unwrap(),
                row.get::<i64>(9).unwrap(),
                row.get::<i64>(10).unwrap(),
                row.get::<Option<String>>(11).unwrap(),
                row.get::<i64>(12).unwrap() != 0,
                row.get::<i64>(13).unwrap() != 0
            ]));
        }
        assert_eq!(native, pg);
        native
    }
    fn vec_for(shift: usize) -> Vec<f32> {
        let mut v = vec![0.0; 512];
        v[shift] = 1.0;
        v
    }
    fn sticker(id: &str) -> StickerRef {
        sticker_ref_from_object(&json!({"type":"regular","file_id":format!("synthetic-{id}"),"file_unique_id":id,"set_name":"fixture"})).unwrap()
    }
    #[tokio::test]
    async fn native_sticker_runs_shared_periodic_worker() {
        let tmp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(tmp.path().join("sticker.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MESSAGES_DDL, ()).await.unwrap();
        conn.execute(NATIVE_STICKER_DDL, ()).await.unwrap();
        let store = NativeStickerStore::from_database(db.clone(), 0)
            .await
            .unwrap();
        conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(?1,?2,?3,0,'fixture','{}',0,0,0,0,0,1,0,0,0,?4,?4,0)",(-1002i64,1i64,7001i64,"2026-01-01 00:00:00+00:00")).await.unwrap();
        assert_eq!(
            store
                .enqueue(-1002, 7001, 1, &sticker("shared-worker"))
                .await
                .unwrap(),
            1
        );
        struct FixtureProvider(std::sync::Arc<std::sync::atomic::AtomicUsize>);
        impl StickerProvider for FixtureProvider {
            fn embed<'a>(
                &'a self,
                _: &'a Config,
                file_id: String,
            ) -> impl std::future::Future<
                Output = Result<Vec<f32>, StickerEmbeddingFailureKind>,
            > + Send
            + 'a {
                assert_eq!(file_id, "synthetic-shared-worker");
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::future::ready(Ok(vec_for(0)))
            }
        }
        let mut cfg = crate::config::test_config();
        cfg.rag_embedding_model = "sticker-fixture".into();
        cfg.community.moderation.decision.sticker_embeddings_enabled = true;
        let cfg = std::sync::Arc::new(cfg);
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut supervisor = WorkerSupervisor::new();
        spawn_worker_with(
            &mut supervisor,
            FixtureProvider(calls.clone()),
            store.into(),
            cfg.clone(),
        );
        assert_eq!(supervisor.registered_count(WorkerId::StickerEmbedding), 1);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ready = conn
                    .query("SELECT status FROM sticker_message_embeddings", ())
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap();
                if ready == "ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("sticker worker must process its native queue");
        tokio::time::timeout(Duration::from_secs(5), supervisor.shutdown_and_drain())
            .await
            .expect("sticker supervisor must stop and drain");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut rows = conn
            .query(
                "SELECT status,attempts,embedding_model FROM sticker_message_embeddings",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "ready");
        assert_eq!(row.get::<i64>(1).unwrap(), 1);
        assert_eq!(row.get::<String>(2).unwrap(), cfg.rag_embedding_model);
        assert!(rows.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn native_sticker_processed_then_idle_and_bounded_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(tmp.path().join("sticker.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MESSAGES_DDL, ()).await.unwrap();
        conn.execute(NATIVE_STICKER_DDL, ()).await.unwrap();
        let store = NativeStickerStore::from_database(db.clone(), 0)
            .await
            .unwrap();
        conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(?1,?2,?3,0,'fixture','{}',0,0,0,0,0,1,0,0,0,?4,?4,0)",(-1002i64,1i64,7001i64,"2026-01-01 00:00:00+00:00")).await.unwrap();
        assert_eq!(
            store
                .enqueue(-1002, 7001, 1, &sticker("shared-worker"))
                .await
                .unwrap(),
            1
        );
        let mut cfg = crate::config::test_config();
        cfg.rag_embedding_model = "sticker-fixture".into();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (observed, mut events) = tokio::sync::mpsc::channel(4);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let ((), ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                run_sticker_poll_worker(shutdown, || async {
                    let result = process_next_sticker_embedding_with(
                        StickerStore::Native(&store),
                        &cfg,
                        |file_id| {
                            let calls = &calls;
                            async move {
                                assert_eq!(file_id, "synthetic-shared-worker");
                                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                Ok(vec_for(0))
                            }
                        },
                    )
                    .await;
                    observed
                        .try_send(result.as_ref().map(|value| *value).map_err(|_| ()))
                        .unwrap();
                    result
                }),
                async {
                    assert_eq!(events.recv().await, Some(Ok(true)));
                    assert_eq!(events.recv().await, Some(Ok(false)));
                    stop.send(true).unwrap();
                }
            )
        })
        .await
        .expect("sticker worker must drain and stop while idle");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(events.try_recv().is_err());
        let mut rows = conn
            .query(
                "SELECT status,attempts,embedding_model FROM sticker_message_embeddings",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "ready");
        assert_eq!(row.get::<i64>(1).unwrap(), 1);
        assert_eq!(row.get::<String>(2).unwrap(), cfg.rag_embedding_model);
        assert!(rows.next().await.unwrap().is_none());
    }

    #[tokio::test]
    #[ignore = "requires a fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn native_sticker_worker_actual_pg_lifecycle_differential() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert!(matches!(
            url.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(url.path(), "/archive_mock_fixture");
        let pool = PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW server_version_num")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "160014"
        );
        crate::db::migrate(&pool).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_messages")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sticker.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MESSAGES_DDL, ()).await.unwrap();
        conn.execute(NATIVE_STICKER_DDL, ()).await.unwrap();
        let store = NativeStickerStore::from_database(db.clone(), 0)
            .await
            .unwrap();
        let mut cfg = crate::config::test_config();
        cfg.rag_embedding_model = "sticker-fixture".into();
        let stamp = "2026-01-01 00:00:00+00:00";
        // Author diversity includes the second chat, exactly as PG's private
        // per-instance source query does. Multiple stickers by one author
        // must not inflate distinct author counts.
        for (chat, user, id) in [
            (-1002i64, 7001i64, 1i32),
            (-1003, 7002, 2),
            (-1003, 7002, 3),
            (-1003, 7003, 4),
            (-1002, 7004, 5),
        ] {
            sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,has_sticker) VALUES($1,$2,$3,'fixture','{}',true)").bind(chat).bind(id).bind(user).execute(&pool).await.unwrap();
            conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(?1,?2,?3,0,'fixture','{}',0,0,0,0,0,1,0,0,0,?4,?4,0)",(chat,i64::from(id),user,stamp)).await.unwrap();
        }
        for (chat, user, id, uid) in [
            (-1002i64, 7001i64, 1i32, "a"),
            (-1003, 7002, 2, "b"),
            (-1003, 7002, 3, "c"),
            (-1003, 7003, 4, "d"),
            (-1002, 7004, 5, "e"),
        ] {
            let item = sticker(uid);
            for expected in [1, 0] {
                assert_eq!(
                    enqueue_sticker_message(&pool, chat, user, id, &item)
                        .await
                        .unwrap(),
                    expected
                );
                assert_eq!(
                    store.enqueue(chat, user, id, &item).await.unwrap(),
                    expected
                );
            }
            // A deterministic distinct queue order; creation remains actual
            // now for the 90-day cluster window.
            let due = after(now().unwrap(), -100 + i64::from(id)).unwrap();
            sqlx::query("UPDATE sticker_message_embeddings SET next_attempt_at=$1::text::timestamptz WHERE chat_id=$2 AND message_id=$3").bind(&due).bind(chat).bind(id).execute(&pool).await.unwrap();
            conn.execute("UPDATE sticker_message_embeddings SET next_attempt_at=?1 WHERE chat_id=?2 AND message_id=?3",(due.as_str(),chat,i64::from(id))).await.unwrap();
        }
        // Real shared worker orchestration, deterministic provider result.
        for i in 1..=4 {
            for backend in [StickerStore::Postgres(&pool), StickerStore::Native(&store)] {
                assert!(
                    process_next_sticker_embedding_with(backend, &cfg, move |_| async move {
                        Ok(vec_for(usize::from(i == 4)))
                    })
                    .await
                    .unwrap()
                );
            }
            state(&pool, &store).await;
        }
        let query = pgvector_literal(&vec_for(0)).unwrap();
        let pg = cluster_peers(&pool, &query, &cfg.rag_embedding_model, 7001)
            .await
            .unwrap();
        let native = store
            .peers(&query, &cfg.rag_embedding_model, 7001)
            .await
            .unwrap();
        assert_eq!(pg, native);
        assert_eq!(pg.distinct_authors, 1);
        assert_eq!(pg.nearest_cosine, 1.0);
        // Preserve historical observations but apply the exact active model
        // and 90-day window when deriving the private cluster summary.
        let old = after(now().unwrap(), -91 * 86400).unwrap();
        sqlx::query("UPDATE sticker_message_embeddings SET created_at=$1::text::timestamptz WHERE message_id=2").bind(&old).execute(&pool).await.unwrap();
        conn.execute(
            "UPDATE sticker_message_embeddings SET created_at=? WHERE message_id=2",
            (old.as_str(),),
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE sticker_message_embeddings SET embedding_model='old-model' WHERE message_id=3",
        )
        .execute(&pool)
        .await
        .unwrap();
        conn.execute(
            "UPDATE sticker_message_embeddings SET embedding_model='old-model' WHERE message_id=3",
            (),
        )
        .await
        .unwrap();
        let pg = cluster_peers(&pool, &query, &cfg.rag_embedding_model, 7001)
            .await
            .unwrap();
        let native = store
            .peers(&query, &cfg.rag_embedding_model, 7001)
            .await
            .unwrap();
        assert_eq!(native, pg);
        assert_eq!(
            pg,
            ClusterPeers {
                distinct_authors: 0,
                nearest_cosine: 0.0
            }
        );
        assert_eq!(state(&pool, &store).await.len(), 5);
        // Current attempt failure and reclaim of an expired processing job.
        let old_pg = claim_next_job(&pool).await.unwrap().unwrap();
        let old_native = store.claim().await.unwrap().unwrap();
        assert_eq!((old_pg.message_id, old_native.message_id), (5, 5));
        let past = after(now().unwrap(), -1).unwrap();
        sqlx::query("UPDATE sticker_message_embeddings SET lease_expires_at=$1::text::timestamptz WHERE message_id=5").bind(&past).execute(&pool).await.unwrap();
        conn.execute(
            "UPDATE sticker_message_embeddings SET lease_expires_at=? WHERE message_id=5",
            (past.as_str(),),
        )
        .await
        .unwrap();
        let current_pg = claim_next_job(&pool).await.unwrap().unwrap();
        let current_native = store.claim().await.unwrap().unwrap();
        assert_eq!((current_pg.attempts, current_native.attempts), (2, 2));
        for (backend, job) in [
            (StickerStore::Postgres(&pool), &old_pg),
            (StickerStore::Native(&store), &old_native),
        ] {
            assert_eq!(
                backend.ready(&cfg, job, &query).await.unwrap(),
                CasResult::LeaseLost
            );
            assert_eq!(
                backend.failed(job, "download_failed").await.unwrap(),
                CasResult::LeaseLost
            );
        }
        assert_eq!(
            mark_failed(&pool, &current_pg, "download_failed")
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(
            store
                .failed(&current_native, "download_failed")
                .await
                .unwrap(),
            CasResult::Applied
        );
        state(&pool, &store).await;
        sqlx::query("UPDATE sticker_message_embeddings SET next_attempt_at=$1::text::timestamptz WHERE message_id=5").bind(&past).execute(&pool).await.unwrap();
        conn.execute(
            "UPDATE sticker_message_embeddings SET next_attempt_at=? WHERE message_id=5",
            (past.as_str(),),
        )
        .await
        .unwrap();
        // Terminal oversized failure via same worker policy.
        for backend in [StickerStore::Postgres(&pool), StickerStore::Native(&store)] {
            assert!(
                process_next_sticker_embedding_with(backend, &cfg, |_| async {
                    Err(StickerEmbeddingFailureKind::StickerTooLarge)
                })
                .await
                .unwrap()
            );
        }
        let before = state(&pool, &store).await;
        assert_eq!(before.len(), 5);
        // Distinct newly admitted sticker identity does not replace the old
        // historical observation. Full archive+Decision route wiring is
        // intentionally outside this direct repository/worker gate.
        let changed = sticker("a2");
        assert_eq!(
            enqueue_sticker_message(&pool, -1002, 7001, 1, &changed)
                .await
                .unwrap(),
            1
        );
        assert_eq!(store.enqueue(-1002, 7001, 1, &changed).await.unwrap(), 1);
        let retained = state(&pool, &store).await;
        assert_eq!(retained.len(), 6);
        drop(store);
        drop(conn);
        drop(db);
        let reopened = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let store = NativeStickerStore::from_database(reopened, 0)
            .await
            .unwrap();
        assert_eq!(state(&pool, &store).await, retained);
        let conn = store.connect().await.unwrap();
        // Source and native hard-delete cascade remove only the parent
        // observations, not the other author's history.
        sqlx::query("DELETE FROM telegram_messages WHERE chat_id=-1002 AND message_id=1")
            .execute(&pool)
            .await
            .unwrap();
        conn.execute(
            "DELETE FROM telegram_messages WHERE chat_id=-1002 AND message_id=1",
            (),
        )
        .await
        .unwrap();
        assert_eq!(state(&pool, &store).await.len(), 4);
    }
}

#[cfg(test)]
mod imported_tests {
    use super::*;
    use serde_json::json;
    use std::{
        collections::BTreeMap,
        path::{Path, PathBuf},
    };

    // Exact row multiset in the copied, entirely synthetic native database.
    // Avoid logging any raw rows. Including sqlite_sequence detects any
    // unintended allocation. Main file and WAL hashes are checked externally.
    async fn rows_except_sticker(conn: &Connection) -> BTreeMap<String, Vec<String>> {
        let mut names=conn.query("SELECT name FROM sqlite_schema WHERE type='table' AND name<>'sticker_message_embeddings' AND (name NOT LIKE 'sqlite_%' OR name='sqlite_sequence') ORDER BY name",()).await.unwrap();
        let mut tables = Vec::new();
        while let Some(row) = names.next().await.unwrap() {
            tables.push(row.get::<String>(0).unwrap());
        }
        drop(names);
        let mut snapshot = BTreeMap::new();
        for table in tables {
            assert!(table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
            let mut rows = conn
                .query(&format!("SELECT * FROM \"{table}\""), ())
                .await
                .unwrap();
            let mut data = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                let cells = (0..row.column_count())
                    .map(|i| format!("{:?}", row.get_value(i).unwrap()))
                    .collect::<Vec<_>>();
                data.push(serde_json::to_string(&cells).unwrap());
            }
            data.sort();
            snapshot.insert(table, data);
        }
        snapshot
    }
    async fn sticker_rows(conn: &Connection) -> Vec<Vec<String>> {
        let mut rows=conn.query("SELECT * FROM sticker_message_embeddings ORDER BY chat_id,message_id,sticker_file_unique_id",()).await.unwrap();
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            result.push(
                (0..row.column_count())
                    .map(|i| format!("{:?}", row.get_value(i).unwrap()))
                    .collect(),
            );
        }
        result
    }
    async fn open(path: &Path, floor: i64) -> anyhow::Result<NativeStickerStore> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        NativeStickerStore::from_database(db, floor).await
    }
    #[tokio::test]
    #[ignore = "requires copied unified65 artifact and independently seeded local PG16 fixture"]
    async fn native_sticker_imported_unified65_actual_pg_lifecycle() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let u: url::Url = dsn.parse().unwrap();
        assert!(matches!(
            u.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(u.path(), "/archive_mock_fixture");
        let pool = PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW server_version_num")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "160014"
        );
        // Source baseline migrator + exact unified fixture applied externally.
        // No journal rewriting, no migrate() here.
        let original = PathBuf::from(std::env::var_os("TEST_TURSO_STICKER_UNIFIED_PATH").unwrap());
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("unified-sticker.db");
        std::fs::copy(&original, &path).unwrap();
        let wal = |p: &Path| PathBuf::from(format!("{}-wal", p.display()));
        std::fs::copy(wal(&original), wal(&path)).unwrap();
        assert!(!PathBuf::from(format!("{}-shm", original.display())).exists());
        assert!(
            open(&path, 18).await.is_err(),
            "below exact imported message floor17"
        );
        let store = open(&path, 17).await.unwrap();
        let conn = store.connect().await.unwrap();
        let unrelated = rows_except_sticker(&conn).await;
        assert!(
            unrelated.len() >= 64,
            "use actual coherent imported unified65, not a toy subset"
        );
        assert!(unrelated.contains_key("telegram_message_embeddings"));
        assert!(unrelated.contains_key("telegram_message_embeddings_gemma"));
        assert!(unrelated.contains_key("telegram_gemma2_claim_clock"));
        let initial_rows = sticker_rows(&conn).await;
        assert_eq!(initial_rows.len(), 2);
        let before = tests::state(&pool, &store).await;
        assert_eq!(
            (
                before[0][0].clone(),
                before[0][2].clone(),
                before[0][8].clone()
            ),
            (json!(-1004242), json!(201), json!("ready"))
        );
        assert_eq!(
            (
                before[1][2].clone(),
                before[1][8].clone(),
                before[1][9].clone()
            ),
            (json!(203), json!("pending"), json!(0))
        );
        let mut cfg = crate::config::test_config();
        cfg.rag_embedding_model = "synthetic-512".into();
        for backend in [StickerStore::Postgres(&pool), StickerStore::Native(&store)] {
            assert!(
                process_next_sticker_embedding_with(backend, &cfg, |file_id| async move {
                    assert_eq!(file_id, "fixture-sticker-2");
                    Err(StickerEmbeddingFailureKind::DownloadFailed)
                })
                .await
                .unwrap()
            );
        }
        let failed = tests::state(&pool, &store).await;
        assert_eq!(failed[0], before[0]);
        assert_eq!(
            (
                failed[1][8].clone(),
                failed[1][9].clone(),
                failed[1][11].clone()
            ),
            (json!("retry_wait"), json!(1), json!("download_failed"))
        );
        assert!(claim_next_job(&pool).await.unwrap().is_none());
        assert!(store.claim().await.unwrap().is_none());
        let after_failure = sticker_rows(&conn).await;
        drop(conn);
        drop(store);
        let store = open(&path, 17).await.unwrap();
        let conn = store.connect().await.unwrap();
        assert_eq!(sticker_rows(&conn).await, after_failure);
        assert!(
            rows_except_sticker(&conn).await == unrelated,
            "sticker worker changed unrelated imported relations"
        );
        // Drive retry due via explicitly controlled synthetic timestamp, not
        // sleeping or changing the persisted historical created_at.
        let past = after(now().unwrap(), -1).unwrap();
        sqlx::query("UPDATE sticker_message_embeddings SET next_attempt_at=$1::text::timestamptz WHERE chat_id=-1004242 AND message_id=203").bind(&past).execute(&pool).await.unwrap();
        conn.execute("UPDATE sticker_message_embeddings SET next_attempt_at=? WHERE chat_id=-1004242 AND message_id=203",(past.as_str(),)).await.unwrap();
        for backend in [StickerStore::Postgres(&pool), StickerStore::Native(&store)] {
            assert!(
                process_next_sticker_embedding_with(backend, &cfg, |file_id| async move {
                    assert_eq!(file_id, "fixture-sticker-2");
                    Ok(vec![0.25; 512])
                })
                .await
                .unwrap()
            );
        }
        let final_state = tests::state(&pool, &store).await;
        assert_eq!(final_state[0], before[0]);
        assert_eq!(
            (
                final_state[1][8].clone(),
                final_state[1][9].clone(),
                final_state[1][7].clone()
            ),
            (json!("ready"), json!(2), json!("synthetic-512"))
        );
        let after_success = sticker_rows(&conn).await;
        assert_eq!(
            after_success[0], initial_rows[0],
            "untouched imported ready history including timestamps and vector"
        );
        assert!(
            rows_except_sticker(&conn).await == unrelated,
            "sticker worker changed unrelated imported relations"
        );
        let query = pgvector_literal(&vec![0.25; 512]).unwrap();
        let peers_pg = cluster_peers(&pool, &query, "synthetic-512", 7002)
            .await
            .unwrap();
        let peers_native = store.peers(&query, "synthetic-512", 7002).await.unwrap();
        assert_eq!(peers_native, peers_pg);
        // Both imported rows predate the active window. History is still
        // preserved (not interpreted as a fresh visual-spam cluster).
        assert_eq!(
            peers_native,
            ClusterPeers {
                distinct_authors: 0,
                nearest_cosine: 0.0
            }
        );
        drop(conn);
        drop(store);
        let store = open(&path, 17).await.unwrap();
        let conn = store.connect().await.unwrap();
        assert_eq!(sticker_rows(&conn).await, after_success);
        assert!(
            rows_except_sticker(&conn).await == unrelated,
            "reopen changed unrelated imported relations"
        );
        assert!(claim_next_job(&pool).await.unwrap().is_none());
        assert!(store.claim().await.unwrap().is_none());
        eprintln!(
            "PASS imported unified65: actual PG16 sticker retry/reopen/ready, exact historical row, all unrelated native row multisets and floors unchanged; old model history not a current cluster"
        );
    }
}
