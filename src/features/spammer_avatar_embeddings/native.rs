//! Queue storage for an explicitly scoped, already provisioned native file.
//! No startup, provider access, admission or label mutation here.
use super::*;
use crate::db::{
    telegram::{NATIVE_CHAT_USERS_DDL, NATIVE_USER_PROFILES_DDL},
    turso_native::norm_ddl,
    turso_time::{canonical_pg_timestamp, parse_canonical_timestamp},
};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use turso::{Connection, Database, transaction::TransactionBehavior};

const AUDIT_DDL: &str = include_str!("../decision_audit/repo/embedded/audit_job_native.sql");
const AVATAR_DDL: &str = include_str!("../labels/avatar_native_claim_v2_draft.sql");

pub(crate) struct NativeAvatarQueue {
    db: Database,
    chat: i64,
}

impl NativeAvatarQueue {
    #[allow(dead_code)]
    pub(crate) async fn from_database(
        db: Database,
        config: &Config,
        chat: i64,
    ) -> anyhow::Result<Self> {
        let repo = Self { db, chat };
        repo.require_config(config)?;
        let conn = repo.connect().await?;
        Self::require_layout(&conn).await?;
        let mut fk = conn
            .query("PRAGMA foreign_key_check(spammer_avatar_embeddings)", ())
            .await?;
        ensure!(
            fk.next().await?.is_none(),
            "orphaned native avatar queue row"
        );
        drop(fk);
        let mut rows = conn.query(
            "SELECT next_attempt_at,processing_started_at,lease_expires_at,confirmed_at,created_at,updated_at,attempts,lease_reclaim_count,claim_token,status FROM spammer_avatar_embeddings WHERE chat_id=?",
            (chat,),
        ).await?;
        while let Some(row) = rows.next().await? {
            for col in 0..6 {
                if let Some(value) = row.get::<Option<String>>(col)? {
                    ensure!(
                        parse_canonical_timestamp(&value).is_some(),
                        "noncanonical avatar queue timestamp"
                    );
                }
            }
            ensure!(
                row.get::<i64>(6)? >= 0 && row.get::<i64>(7)? >= 0,
                "negative avatar counter"
            );
            if let Some(token) = row.get::<Option<String>>(8)? {
                ensure!(
                    uuid::Uuid::parse_str(&token).is_ok_and(|id| id.to_string() == token)
                        && row.get::<String>(9)? == "processing",
                    "invalid native avatar claim identity"
                );
            }
        }
        drop(rows);
        repo.require_audit_time(&conn).await?;
        Ok(repo)
    }
    pub(super) fn require_config(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            config.avatar_embeddings_enabled
                && config.community.moderation.enabled
                && config.chat_allows(self.chat, |scope| scope.ingest && scope.moderation),
            "native avatar queue outside configured scope"
        );
        Ok(())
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
            "native avatar FK disabled"
        );
        drop(rows);
        Ok(conn)
    }
    async fn require_layout(conn: &Connection) -> anyhow::Result<()> {
        // A single catalog read retains exact table/trigger validation in each
        // write transaction; a mutable schema cookie alone is not a proof.
        let expected = [
            ("telegram_chat_users", NATIVE_CHAT_USERS_DDL),
            ("spammer_avatar_embeddings", AVATAR_DDL),
            ("telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
            ("new_user_audit_jobs", AUDIT_DDL),
        ];
        let mut seen = [false; 4];
        let mut rows = conn.query("SELECT type,name,sql FROM sqlite_schema WHERE (type='table' AND name IN ('telegram_chat_users','spammer_avatar_embeddings','telegram_user_profiles','new_user_audit_jobs')) OR (type='trigger' AND tbl_name='spammer_avatar_embeddings')", ()).await?;
        while let Some(row) = rows.next().await? {
            ensure!(
                row.get::<String>(0)? == "table",
                "unexpected avatar queue trigger"
            );
            let name = row.get::<String>(1)?;
            let i = expected
                .iter()
                .position(|(table, _)| *table == name)
                .context("unexpected avatar queue table")?;
            ensure!(
                !seen[i] && norm_ddl(&row.get::<String>(2)?) == norm_ddl(expected[i].1),
                "incompatible avatar queue layout"
            );
            seen[i] = true;
        }
        ensure!(seen.into_iter().all(|v| v), "missing avatar queue table");
        Ok(())
    }
    async fn require_audit_time(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut rows = conn.query("SELECT a.created_at FROM new_user_audit_jobs a JOIN telegram_chat_users cu ON cu.chat_id=a.chat_id AND cu.telegram_user_id=a.telegram_user_id WHERE a.chat_id=? AND cu.is_spammer=1", (self.chat,)).await?;
        while let Some(row) = rows.next().await? {
            ensure!(
                parse_canonical_timestamp(&row.get::<String>(0)?).is_some(),
                "noncanonical avatar audit timestamp"
            );
        }
        Ok(())
    }
    pub(super) async fn backfill(&self) -> anyhow::Result<u64> {
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        // A second IMMEDIATE writer cannot acquire an old write snapshot
        // while a normal-label transaction owns the native write lock.
        let count = self.backfill_in_immediate(&tx).await?;
        tx.commit().await?;
        Ok(count)
    }

    // Only the IMMEDIATE wrapper above and the isolated lock-order test
    // call this helper; no independent admission or deferred writer.
    async fn backfill_in_immediate(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> anyhow::Result<u64> {
        Self::require_layout(tx).await?;
        self.require_audit_time(tx).await?;
        let stamp = canonical_pg_timestamp(Utc::now())?;
        // Same confirmed-spammer and photo fallback predicates as PG,
        // restricted to the already bound chat; ties in audit time remain
        // unspecified just as the source's ORDER BY created_at DESC.
        let count = tx.execute(
            "INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at) SELECT cu.chat_id,cu.telegram_user_id,CASE WHEN p.profile_photo_file_id IS NOT NULL THEN coalesce(p.profile_photo_file_unique_id,p.profile_photo_file_id) ELSE coalesce(a.avatar_file_unique_id,a.avatar_file_id) END,coalesce(p.profile_photo_file_id,a.avatar_file_id),?2,?2,?2,?2 FROM telegram_chat_users cu LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=cu.telegram_user_id LEFT JOIN new_user_audit_jobs a ON a.id=(SELECT id FROM new_user_audit_jobs WHERE chat_id=cu.chat_id AND telegram_user_id=cu.telegram_user_id ORDER BY created_at DESC LIMIT 1) WHERE cu.chat_id=?1 AND cu.is_spammer=1 AND coalesce(p.profile_photo_file_id,a.avatar_file_id) IS NOT NULL ON CONFLICT(chat_id,telegram_user_id,avatar_file_unique_id) DO NOTHING",
            (self.chat,stamp.as_str()),
        ).await?;
        Ok(count)
    }

    /// Same refreshed-profile-only enqueue as PostgreSQL, restricted to
    /// the configured native chat. No audit-photo fallback, label change,
    /// provider request or activation. IMMEDIATE serializes label revocation.
    pub(crate) async fn enqueue_refreshed(
        &self,
        config: &Config,
        user: i64,
    ) -> anyhow::Result<u64> {
        if !config.avatar_embeddings_enabled {
            return Ok(0);
        }
        self.require_config(config)?;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let changed = self
            .enqueue_refreshed_in_immediate(&tx, user, Utc::now())
            .await?;
        tx.commit().await?;
        Ok(changed)
    }
    async fn enqueue_refreshed_in_immediate(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        user: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<u64> {
        Self::require_layout(tx).await?;
        ensure!(user > 0, "invalid refreshed avatar subject");
        let stamp = canonical_pg_timestamp(now)?;
        let changed=tx.execute("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at)
            SELECT cu.chat_id,cu.telegram_user_id,coalesce(p.profile_photo_file_unique_id,p.profile_photo_file_id),p.profile_photo_file_id,?3,?3,?3,?3
            FROM telegram_chat_users cu JOIN telegram_user_profiles p ON p.telegram_user_id=cu.telegram_user_id
            WHERE cu.chat_id=?1 AND cu.telegram_user_id=?2 AND cu.is_spammer=1 AND p.profile_photo_file_id IS NOT NULL
            ON CONFLICT(chat_id,telegram_user_id,avatar_file_unique_id) DO NOTHING",(self.chat,user,stamp.as_str())).await?;
        ensure!(changed <= 1, "ambiguous scoped refreshed avatar");
        Ok(changed)
    }

    pub(super) async fn claim(&self) -> anyhow::Result<Option<AvatarEmbeddingJob>> {
        self.claim_at(Utc::now()).await
    }
    async fn claim_at(&self, now: DateTime<Utc>) -> anyhow::Result<Option<AvatarEmbeddingJob>> {
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        Self::require_layout(&tx).await?;
        let stamp = canonical_pg_timestamp(now)?;
        let mut rows = tx.query(
            "SELECT e.chat_id,e.telegram_user_id,e.avatar_file_unique_id,e.avatar_file_id,e.attempts,e.lease_reclaim_count,e.status FROM spammer_avatar_embeddings e JOIN telegram_chat_users cu ON cu.chat_id=e.chat_id AND cu.telegram_user_id=e.telegram_user_id AND cu.is_spammer=1 WHERE e.chat_id=?1 AND ((e.status IN ('pending','retry_wait') AND e.next_attempt_at<=?2) OR (e.status='processing' AND e.lease_expires_at<=?2)) ORDER BY e.next_attempt_at,e.created_at,e.telegram_user_id,e.avatar_file_unique_id LIMIT 1",
            (self.chat,stamp.as_str()),
        ).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.commit().await?;
            return Ok(None);
        };
        let job = AvatarEmbeddingJob {
            chat_id: row.get(0)?,
            user_id: row.get(1)?,
            avatar_file_unique_id: row.get(2)?,
            avatar_file_id: row.get(3)?,
            attempts: i32::try_from(row.get::<i64>(4)?)?
                .checked_add(1)
                .context("avatar attempt overflow")?,
            claim_token: uuid::Uuid::new_v4(),
        };
        let reclaim = i32::try_from(row.get::<i64>(5)?)?
            .checked_add(i32::from(row.get::<String>(6)? == "processing"))
            .context("avatar reclaim overflow")?;
        ensure!(job.attempts > 0 && reclaim >= 0, "invalid avatar counters");
        drop(rows);
        let deadline = timestamp_after(now, SPAMMER_AVATAR_EMBEDDING_LEASE.seconds())?;
        let count = tx.execute(
            "UPDATE spammer_avatar_embeddings SET status='processing',attempts=?4,lease_reclaim_count=?5,processing_started_at=?6,lease_expires_at=?7,updated_at=?6,claim_token=?8 WHERE chat_id=?1 AND telegram_user_id=?2 AND avatar_file_unique_id=?3",
            turso::params![self.chat,job.user_id,job.avatar_file_unique_id.as_str(),i64::from(job.attempts),i64::from(reclaim),stamp.as_str(),deadline.as_str(),job.claim_token.to_string()]
        ).await?;
        ensure!(count == 1, "native avatar claim changed");
        tx.commit().await?;
        Ok(Some(job))
    }
    pub(super) async fn ready(
        &self,
        config: &Config,
        job: &AvatarEmbeddingJob,
        embedding: &str,
    ) -> anyhow::Result<CasResult> {
        ensure!(job.chat_id == self.chat, "native avatar job outside scope");
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        Self::require_layout(&tx).await?;
        let stamp = canonical_pg_timestamp(Utc::now())?;
        let count = tx.execute(
            "UPDATE spammer_avatar_embeddings AS e SET embedding=?5,embedding_model=?6,dataset_avatar_file_id=avatar_file_id,avatar_file_id=NULL,status='ready',processing_started_at=NULL,lease_expires_at=NULL,error_kind=NULL,claim_token=NULL,updated_at=?7 WHERE e.chat_id=?1 AND e.telegram_user_id=?2 AND e.avatar_file_unique_id=?3 AND e.attempts=?4 AND e.status='processing' AND e.claim_token=?8 AND EXISTS (SELECT 1 FROM telegram_chat_users cu WHERE cu.chat_id=e.chat_id AND cu.telegram_user_id=e.telegram_user_id AND cu.is_spammer=1)",
            turso::params![self.chat,job.user_id,job.avatar_file_unique_id.as_str(),i64::from(job.attempts),embedding,config.rag_embedding_model.as_str(),stamp.as_str(),job.claim_token.to_string()]
        ).await?;
        let result = CasResult::from_rows_affected(count)?;
        tx.commit().await?;
        Ok(result)
    }
    pub(super) async fn failed(
        &self,
        job: &AvatarEmbeddingJob,
        error: &str,
    ) -> anyhow::Result<CasResult> {
        ensure!(job.chat_id == self.chat, "native avatar job outside scope");
        let (status, delay) = avatar_failure_policy(job.attempts, error);
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        Self::require_layout(&tx).await?;
        let now = Utc::now();
        let stamp = canonical_pg_timestamp(now)?;
        let deadline = timestamp_after(now, delay)?;
        let count=tx.execute(
            "UPDATE spammer_avatar_embeddings SET status=?5,error_kind=?6,next_attempt_at=?7,processing_started_at=NULL,lease_expires_at=NULL,claim_token=NULL,updated_at=?8 WHERE chat_id=?1 AND telegram_user_id=?2 AND avatar_file_unique_id=?3 AND attempts=?4 AND status='processing' AND claim_token=?9",
            turso::params![self.chat,job.user_id,job.avatar_file_unique_id.as_str(),i64::from(job.attempts),status,error,deadline.as_str(),stamp.as_str(),job.claim_token.to_string()]
        ).await?;
        let result = CasResult::from_rows_affected(count)?;
        tx.commit().await?;
        Ok(result)
    }
}

fn timestamp_after(now: DateTime<Utc>, seconds: i64) -> anyhow::Result<String> {
    canonical_pg_timestamp(
        now.checked_add_signed(chrono::Duration::seconds(seconds))
            .context("avatar deadline overflow")?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_avatar_selected_worker_backfills_processes_and_drains() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct FixtureProvider(Arc<AtomicUsize>);
        impl AvatarProvider for FixtureProvider {
            fn embed<'a>(
                &'a self,
                _: &'a Config,
                file_id: String,
            ) -> impl std::future::Future<
                Output = Result<Vec<f32>, AvatarEmbeddingFailureKind>,
            > + Send
            + 'a {
                assert_eq!(file_id, "worker-file");
                self.0.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(vec![0.125; 512]))
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(tmp.path().join("avatar-worker.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [
            NATIVE_CHAT_USERS_DDL,
            AVATAR_DDL,
            NATIVE_USER_PROFILES_DDL,
            AUDIT_DDL,
        ] {
            conn.execute(ddl, ()).await.unwrap();
        }
        let mut cfg = crate::config::test_config();
        cfg.avatar_embeddings_enabled = true;
        cfg.community.moderation.enabled = true;
        cfg.rag_embedding_model = "avatar-worker-fixture".into();
        let chat = -1004242i64;
        let main = cfg.community.chats.get_mut("main").unwrap();
        main.id = chat;
        main.ingest = true;
        main.moderation = true;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        let stamp = canonical_pg_timestamp(Utc::now()).unwrap();
        for (c, user, spam, file, unique) in [
            (chat, 7001i64, 1i64, "worker-file", "worker-unique"),
            (chat, 7002, 0, "normal-file", "normal-unique"),
            (chat - 1, 7003, 1, "foreign-file", "foreign-unique"),
        ] {
            conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,0,0,0,0,0,0,0,0,?3,?3,?4,0,0,'[]','[]')",(c,user,stamp.as_str(),spam)).await.unwrap();
            conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,?3,?4,0,0)",(user,stamp.as_str(),file,unique)).await.unwrap();
        }
        let mismatch = NativeAvatarQueue::from_database(db.clone(), &cfg, chat)
            .await
            .unwrap();
        let mut wrong = cfg.clone();
        wrong.community.chats.get_mut("main").unwrap().id = chat - 1;
        wrong.chat_registry = crate::community::ChatRegistry::new(&wrong.community).unwrap();
        let mut rejected = WorkerSupervisor::new();
        assert!(
            spawn_selected_worker(
                &mut rejected,
                Bot::new("123456:synthetic"),
                mismatch,
                Arc::new(wrong)
            )
            .is_err()
        );
        assert_eq!(
            rejected.registered_count(WorkerId::SpammerAvatarEmbedding),
            0
        );
        {
            let mut rows = conn
                .query("SELECT count(*) FROM spammer_avatar_embeddings", ())
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                0
            );
        }
        let repo = NativeAvatarQueue::from_database(db.clone(), &cfg, chat)
            .await
            .unwrap();
        let cfg = Arc::new(cfg);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut workers = WorkerSupervisor::new();
        spawn_worker_with(
            &mut workers,
            FixtureProvider(calls.clone()),
            repo.into(),
            cfg.clone(),
        );
        assert_eq!(
            workers.registered_count(WorkerId::SpammerAvatarEmbedding),
            1
        );
        tokio::time::timeout(Duration::from_secs(5),async {
            loop {
                let mut rows = conn.query("SELECT status FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=7001", (chat,)).await.unwrap();
                if let Some(row) = rows.next().await.unwrap()
                    && row.get::<String>(0).unwrap() == "ready"
                {
                    break;
                }
                drop(rows);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("native avatar worker must backfill and process persisted scope");
        tokio::time::timeout(Duration::from_secs(5), workers.shutdown_and_drain())
            .await
            .expect("avatar worker must drain");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let mut rows=conn.query("SELECT chat_id,telegram_user_id,status,attempts,embedding_model,claim_token,avatar_file_id,dataset_avatar_file_id FROM spammer_avatar_embeddings",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
            (chat, 7001)
        );
        assert_eq!(row.get::<String>(2).unwrap(), "ready");
        assert_eq!(row.get::<i64>(3).unwrap(), 1);
        assert_eq!(row.get::<String>(4).unwrap(), cfg.rag_embedding_model);
        assert!(row.get::<Option<String>>(5).unwrap().is_none());
        assert!(row.get::<Option<String>>(6).unwrap().is_none());
        assert_eq!(row.get::<String>(7).unwrap(), "worker-file");
        assert!(
            rows.next().await.unwrap().is_none(),
            "normal and foreign rows must remain absent"
        );
    }

    #[tokio::test]
    async fn native_avatar_queue_scope_reclaim_and_shared_processor() {
        let temp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(temp.path().join("avatar.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_CHAT_USERS_DDL, ()).await.unwrap();
        conn.execute(AVATAR_DDL, ()).await.unwrap();
        conn.execute(NATIVE_USER_PROFILES_DDL, ()).await.unwrap();
        conn.execute(AUDIT_DDL, ()).await.unwrap();
        let mut config = crate::config::test_config();
        config.avatar_embeddings_enabled = true;
        config.community.moderation.enabled = true;
        let chat = -1004242i64;
        let main = config.community.chats.get_mut("main").unwrap();
        main.id = chat;
        main.ingest = true;
        main.moderation = true;
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
        let historical = turso::Builder::new_local(temp.path().join("old.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let historical_conn = historical.connect().unwrap();
        for ddl in [
            NATIVE_CHAT_USERS_DDL,
            NATIVE_USER_PROFILES_DDL,
            AUDIT_DDL,
            include_str!("../labels/avatar_native_draft.sql"),
        ] {
            historical_conn.execute(ddl, ()).await.unwrap();
        }
        assert!(
            NativeAvatarQueue::from_database(historical.clone(), &config, chat)
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("incompatible avatar queue layout")
        );
        let before = Utc::now()
            .checked_sub_signed(chrono::Duration::days(1))
            .unwrap();
        let stamp = canonical_pg_timestamp(before).unwrap();
        for (c, user, spam) in [(chat, 7001, 1), (chat, 7002, 0), (chat - 1, 7003, 1)] {
            conn.execute(
                "INSERT INTO telegram_chat_users(chat_id,telegram_user_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,0,0,0,0,0,0,0,0,?3,?3,?4,0,0,'[]','[]')",
                (c,user,stamp.as_str(),spam)
            ).await.unwrap();
            conn.execute(
                "INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at) VALUES(?1,?2,'synthetic-avatar','synthetic-file',?3,?3,?3,?3)",
                (c,user,stamp.as_str())
            ).await.unwrap();
        }
        let repo = NativeAvatarQueue::from_database(db.clone(), &config, chat)
            .await
            .unwrap();
        assert!(
            NativeAvatarQueue::from_database(db.clone(), &config, chat - 1)
                .await
                .is_err()
        );
        let old = repo.claim_at(before).await.unwrap().unwrap();
        assert_eq!(old.user_id, 7001);
        assert_eq!(old.attempts, 1);
        let fresh = repo.claim_at(Utc::now()).await.unwrap().unwrap();
        assert_eq!(fresh.user_id, 7001);
        assert_eq!(fresh.attempts, 2);
        assert_ne!(fresh.claim_token, old.claim_token);
        assert_eq!(
            repo.failed(&old, "embedding_failed").await.unwrap(),
            CasResult::LeaseLost
        );
        assert!(repo.claim().await.unwrap().is_none());
        assert_eq!(
            repo.failed(&fresh, "embedding_failed").await.unwrap(),
            CasResult::Applied
        );
        assert!(repo.claim().await.unwrap().is_none());
        // Make the scheduled retry due independently, without using the
        // implementation's own clock/policy as an oracle.
        conn.execute("UPDATE spammer_avatar_embeddings SET next_attempt_at=? WHERE chat_id=? AND telegram_user_id=7001",(stamp.as_str(),chat)).await.unwrap();
        assert!(
            process_next_avatar_embedding_with(
                AvatarStore::Native(&repo),
                &config,
                |file_id| async move {
                    assert_eq!(file_id, "synthetic-file");
                    let mut vec = vec![0.0; 512];
                    vec[0] = 1.0;
                    Ok(vec)
                }
            )
            .await
            .unwrap()
        );
        assert!(repo.claim().await.unwrap().is_none());
        let mut rows = conn.query("SELECT status,attempts,lease_reclaim_count,dataset_avatar_file_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=7001",(chat,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "ready");
        assert_eq!(row.get::<i64>(1).unwrap(), 3);
        assert_eq!(row.get::<i64>(2).unwrap(), 1);
        assert_eq!(row.get::<String>(3).unwrap(), "synthetic-file");
        assert!(row.get::<Option<String>>(4).unwrap().is_none());
        drop(rows);
        let mut rows=conn.query("SELECT count(*) FROM spammer_avatar_embeddings WHERE status='pending' AND attempts=0",()).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
        drop(rows);
        for user in [7004, 7005] {
            conn.execute(
                "INSERT INTO telegram_chat_users(chat_id,telegram_user_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,0,0,0,0,0,0,0,0,?3,?3,1,0,0,'[]','[]')",
                (chat,user,stamp.as_str())
            ).await.unwrap();
        }
        conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(7004,0,?1,?1,'profile-file','profile-unique',0,0)",(stamp.as_str(),)).await.unwrap();
        conn.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,avatar_file_id,avatar_file_unique_id,materialization_next_attempt_at) VALUES(?1,7005,'snapshot','prompt','{}',?2,?2,?2,'audit-file','audit-unique',?2)",(chat,stamp.as_str())).await.unwrap();
        assert_eq!(repo.backfill().await.unwrap(), 2);
        assert_eq!(repo.backfill().await.unwrap(), 0);
        let mut rows=conn.query("SELECT avatar_file_unique_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id>=7004 ORDER BY telegram_user_id",(chat,)).await.unwrap();
        for (unique, id) in [
            ("profile-unique", "profile-file"),
            ("audit-unique", "audit-file"),
        ] {
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(row.get::<String>(0).unwrap(), unique);
            assert_eq!(row.get::<String>(1).unwrap(), id);
        }
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        conn.execute("UPDATE new_user_audit_jobs SET created_at='2026-01-01T00:00:00Z' WHERE chat_id=? AND telegram_user_id=7005", (chat,)).await.unwrap();
        assert!(
            repo.backfill()
                .await
                .unwrap_err()
                .to_string()
                .contains("noncanonical avatar audit timestamp")
        );
        assert!(
            NativeAvatarQueue::from_database(db.clone(), &config, chat)
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("noncanonical avatar audit timestamp")
        );
        conn.execute(
            "UPDATE new_user_audit_jobs SET created_at=? WHERE chat_id=? AND telegram_user_id=7005",
            (stamp.as_str(), chat),
        )
        .await
        .unwrap();
        conn.execute("CREATE TRIGGER unexpected_avatar AFTER UPDATE ON spammer_avatar_embeddings BEGIN SELECT 1; END", ()).await.unwrap();
        assert!(
            repo.claim()
                .await
                .err()
                .unwrap()
                .to_string()
                .contains("unexpected avatar queue trigger")
        );
    }

    // Compare every durable field except the absolute statement-clock
    // timestamps, which necessarily differ between two independent engines.
    // Timing transitions are checked independently below.
    #[cfg(feature = "moderation")]
    async fn paired_rows(pool: &PgPool, conn: &Connection) -> Vec<serde_json::Value> {
        let pg = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT jsonb_build_array(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,dataset_avatar_file_id,embedding::text,embedding_model,status,attempts,lease_reclaim_count,error_kind,(processing_started_at IS NULL)::integer,(lease_expires_at IS NULL)::integer,(claim_token IS NULL)::integer) FROM spammer_avatar_embeddings ORDER BY chat_id,telegram_user_id,avatar_file_unique_id",
        ).fetch_all(pool).await.unwrap();
        let mut rows = conn.query(
            "SELECT json_array(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,dataset_avatar_file_id,embedding,embedding_model,status,attempts,lease_reclaim_count,error_kind,processing_started_at IS NULL,lease_expires_at IS NULL,claim_token IS NULL) FROM spammer_avatar_embeddings ORDER BY chat_id,telegram_user_id,avatar_file_unique_id",
            (),
        ).await.unwrap();
        let mut native = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            native.push(
                serde_json::from_str::<serde_json::Value>(&row.get::<String>(0).unwrap()).unwrap(),
            );
        }
        assert_eq!(native, pg);
        pg
    }

    #[cfg(feature = "moderation")]
    async fn paired_delay(pool: &PgPool, conn: &Connection, status: &str, expected: i64) {
        let pg = sqlx::query_scalar::<_, i64>("SELECT (extract(epoch FROM CASE WHEN status='processing' THEN lease_expires_at-processing_started_at ELSE next_attempt_at-updated_at END)*1000000)::bigint FROM spammer_avatar_embeddings WHERE telegram_user_id=7001 AND status=$1")
            .bind(status).fetch_one(pool).await.unwrap();
        let mut rows = conn.query("SELECT CASE WHEN status='processing' THEN lease_expires_at ELSE next_attempt_at END,CASE WHEN status='processing' THEN processing_started_at ELSE updated_at END FROM spammer_avatar_embeddings WHERE telegram_user_id=7001 AND status=?",(status,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let end = parse_canonical_timestamp(&row.get::<String>(0).unwrap()).unwrap();
        let start = parse_canonical_timestamp(&row.get::<String>(1).unwrap()).unwrap();
        assert_eq!(pg, expected * 1_000_000);
        assert_eq!((end - start).num_microseconds(), Some(expected * 1_000_000));
        assert!(rows.next().await.unwrap().is_none());
    }

    #[cfg(feature = "moderation")]
    async fn paired_seed(pool: &PgPool, conn: &Connection, chat: i64) {
        let stamp = "2026-01-01 00:00:00+00:00";
        for (user, spam) in [
            (7001i64, true),
            (7002, true),
            (7003, false),
            (7004, true),
            (7005, true),
        ] {
            sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,is_spammer) VALUES($1,$2,$3)").bind(chat).bind(user).bind(spam).execute(pool).await.unwrap();
            conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,0,0,0,0,0,0,0,0,?3,?3,?4,0,0,'{}','[]')",(chat,user,stamp,i64::from(spam))).await.unwrap();
        }
        for (user, unique, file) in [
            (7001i64, "profile-unique", "profile-file"),
            (7003, "excluded-unique", "excluded-file"),
        ] {
            sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id) VALUES($1,$2,$3)").bind(user).bind(file).bind(unique).execute(pool).await.unwrap();
            conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,?3,?4,0,0)",(user,stamp,file,unique)).await.unwrap();
        }
        for (hash, time, unique, file) in [
            (
                "older",
                "2026-01-01 00:00:01+00:00",
                "older-unique",
                "older-file",
            ),
            (
                "newer",
                "2026-01-01 00:00:02+00:00",
                "audit-unique",
                "audit-file",
            ),
        ] {
            sqlx::query("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,created_at,avatar_file_id,avatar_file_unique_id) VALUES($1,7002,$2,'prompt','{}',$3::text::timestamptz,$4,$5)").bind(chat).bind(hash).bind(time).bind(file).bind(unique).execute(pool).await.unwrap();
            conn.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,avatar_file_id,avatar_file_unique_id,materialization_next_attempt_at) VALUES(?1,7002,?2,'prompt','{}',?3,?4,?3,?5,?6,?3)",(chat,hash,stamp,time,file,unique)).await.unwrap();
        }
        // A missing unique ID must fall back within the selected source;
        // a dangling profile unique ID must not accompany the audit file.
        for (user, profile_file, profile_unique) in [
            (7004i64, Some("p-only"), None),
            (7005, None, Some("p-dangling")),
        ] {
            sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id) VALUES($1,$2,$3)").bind(user).bind(profile_file).bind(profile_unique).execute(pool).await.unwrap();
            conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,profile_photo_file_unique_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,?3,?4,0,0)", (user,stamp,profile_file,profile_unique)).await.unwrap();
            sqlx::query("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,created_at,avatar_file_id,avatar_file_unique_id) VALUES($1,$2,'mixed','prompt','{}',$3::text::timestamptz,'a-file','a-unique')").bind(chat).bind(user).bind(stamp).execute(pool).await.unwrap();
            conn.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,avatar_file_id,avatar_file_unique_id,materialization_next_attempt_at) VALUES(?1,?2,'mixed','prompt','{}',?3,?3,?3,'a-file','a-unique',?3)",(chat,user,stamp)).await.unwrap();
        }
        // Confirmed enqueue uses a separate production SQL statement.
        let mut tx = pool.begin().await.unwrap();
        for (user, id) in [(7004i64, "p-only"), (7005, "a-unique")] {
            enqueue_confirmed_avatar_in_transaction(&mut tx, chat, user)
                .await
                .unwrap();
            let actual: String = sqlx::query_scalar("SELECT avatar_file_unique_id FROM spammer_avatar_embeddings WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).fetch_one(&mut *tx).await.unwrap();
            assert_eq!(actual, id);
        }
        tx.rollback().await.unwrap();
    }

    #[cfg(feature = "moderation")]
    #[tokio::test]
    #[ignore = "requires a fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn native_avatar_queue_actual_pg_lifecycle_differential() {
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
        // Fresh dedicated fixture only, identical harness as sticker differential.
        crate::db::migrate(&pool).await.unwrap();
        for query in [
            "SELECT count(*) FROM telegram_chat_users",
            "SELECT count(*) FROM telegram_user_profiles",
            "SELECT count(*) FROM new_user_audit_jobs",
            "SELECT count(*) FROM spammer_avatar_embeddings",
        ] {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(query)
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
        }
        let temp = tempfile::tempdir().unwrap();
        let db =
            turso::Builder::new_local(temp.path().join("avatar-differential.db").to_str().unwrap())
                .build()
                .await
                .unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch(include_str!("../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql")).await.unwrap();
        conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let mut config = crate::config::test_config();
        config.avatar_embeddings_enabled = true;
        config.community.moderation.enabled = true;
        config.rag_embedding_model = "synthetic-avatar-model".into();
        let chat = -1004242i64;
        let main = config.community.chats.get_mut("main").unwrap();
        main.id = chat;
        main.ingest = true;
        main.moderation = true;
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
        paired_seed(&pool, &conn, chat).await;
        let repo = NativeAvatarQueue::from_database(db, &config, chat)
            .await
            .unwrap();
        for expected in [4, 0] {
            assert_eq!(
                enqueue_existing_spammer_avatars(&pool).await.unwrap(),
                expected
            );
            assert_eq!(repo.backfill().await.unwrap(), expected);
        }
        let rows = paired_rows(&pool, &conn).await;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[2][2], serde_json::json!("p-only"));
        assert_eq!(rows[2][3], serde_json::json!("p-only"));
        assert_eq!(rows[3][2], serde_json::json!("a-unique"));
        assert_eq!(rows[3][3], serde_json::json!("a-file"));
        assert_eq!(rows[0][2], serde_json::json!("profile-unique"));
        assert_eq!(rows[1][2], serde_json::json!("audit-unique"));
        paired_reclaim(&pool, &conn, &repo, &config).await;
        paired_finish(&pool, &conn, &repo, &config).await;
        // Both jobs eligible; distinct next-attempt times prescribe exact order.
        for (user, time) in [
            (7004i64, "2026-01-02 00:00:00+00:00"),
            (7005, "2026-01-01 00:00:00+00:00"),
        ] {
            sqlx::query("UPDATE spammer_avatar_embeddings SET next_attempt_at=$1::text::timestamptz WHERE telegram_user_id=$2").bind(time).bind(user).execute(&pool).await.unwrap();
            conn.execute(
                "UPDATE spammer_avatar_embeddings SET next_attempt_at=? WHERE telegram_user_id=?",
                (time, user),
            )
            .await
            .unwrap();
        }
        let literal = pgvector_literal(&vec![0.125f32; 512]).unwrap();
        for user in [7005i64, 7004] {
            let pg = claim_next_job(&pool).await.unwrap().unwrap();
            let native = repo.claim().await.unwrap().unwrap();
            assert_eq!((pg.user_id, native.user_id), (user, user));
            // Revocation after claim must prevent ready in both engines.
            sqlx::query("UPDATE telegram_chat_users SET is_spammer=false WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).execute(&pool).await.unwrap();
            conn.execute("UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
            for (backend, job) in [
                (AvatarStore::Postgres(&pool), &pg),
                (AvatarStore::Native(&repo), &native),
            ] {
                assert_eq!(
                    backend.ready(&config, job, &literal).await.unwrap(),
                    CasResult::LeaseLost
                );
            }
        }
        paired_rows(&pool, &conn).await;
        paired_recreated_claims(&pool, &conn, &repo, &config, chat).await;
        paired_legacy_null_claim(&pool, &conn, &repo, chat).await;
    }

    #[cfg(feature = "moderation")]
    async fn paired_legacy_null_claim(
        pool: &PgPool,
        conn: &Connection,
        repo: &NativeAvatarQueue,
        chat: i64,
    ) {
        // Additive migration intentionally leaves old in-flight rows NULL,
        // preserving attempts/lease. Only a genuine new expired-lease claim
        // acquires an identity, with no reset of the old retry budget.
        let past = "2026-01-01 00:00:00+00:00";
        sqlx::query("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,lease_reclaim_count,next_attempt_at,processing_started_at,lease_expires_at,confirmed_at,created_at,updated_at) VALUES($1,7001,'legacy-null','synthetic-legacy-file','processing',3,2,$2::text::timestamptz,$2::text::timestamptz,$2::text::timestamptz,$2::text::timestamptz,$2::text::timestamptz,$2::text::timestamptz)").bind(chat).bind(past).execute(pool).await.unwrap();
        conn.execute("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,lease_reclaim_count,next_attempt_at,processing_started_at,lease_expires_at,confirmed_at,created_at,updated_at) VALUES(?1,7001,'legacy-null','synthetic-legacy-file','processing',3,2,?2,?2,?2,?2,?2,?2)",(chat,past)).await.unwrap();
        let pg = claim_next_job(pool).await.unwrap().unwrap();
        let native = repo.claim().await.unwrap().unwrap();
        assert_eq!(pg.avatar_file_unique_id, "legacy-null");
        assert_eq!(native.avatar_file_unique_id, "legacy-null");
        assert_eq!((pg.attempts, native.attempts), (4, 4));
        paired_claim_tokens(pool, conn, &pg, &native).await;
        for (backend, job) in [
            (AvatarStore::Postgres(pool), &pg),
            (AvatarStore::Native(repo), &native),
        ] {
            assert_eq!(
                backend.failed(job, "avatar_too_large").await.unwrap(),
                CasResult::Applied
            );
        }
        let rows = paired_rows(pool, conn).await;
        let retained = rows
            .iter()
            .find(|r| r[2] == serde_json::json!("legacy-null"))
            .unwrap();
        assert_eq!(retained[7], serde_json::json!("failed"));
        assert_eq!(retained[8], serde_json::json!(4));
        assert_eq!(retained[9], serde_json::json!(3));
        assert_eq!(retained[13], serde_json::json!(1));
    }

    // Real normal/spam label paths in both engines, including physical corpus
    // deletion and confirmed-avatar enqueue. This is a private synthetic V2
    // layout seam, not a live label/owner route.
    #[cfg(feature = "moderation")]
    async fn paired_relabel(
        pool: &PgPool,
        repo: &NativeAvatarQueue,
        config: &Config,
        chat: i64,
        user: i64,
        spam: bool,
    ) {
        use crate::features::labels::{
            LabelSource, SpamLabel,
            native_staged::{AvatarLabelLayout, ScopedWriter},
            record_not_spam, record_spam,
        };
        let label = SpamLabel {
            subtype: "synthetic-aba".into(),
            source: LabelSource::OwnerManual,
            reason: "synthetic ABA fixture".into(),
            evidence: serde_json::json!({"synthetic":true}),
            operator_id: Some(901),
        };
        let mut native = repo.connect().await.unwrap();
        let tx = native
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let writer = ScopedWriter {
            config,
            chat,
            user,
            message_floor: 0,
            label_floor: 0,
            now: Utc::now(),
        };
        if spam {
            record_spam(pool, chat, user, &label, true).await.unwrap();
            writer
                .spam_with_avatar_layout(&tx, &label, true, AvatarLabelLayout::ClaimTokenV2)
                .await
                .unwrap();
        } else {
            // Historical entry must not silently acquire authority over V2
            // just because all other label closure tables happen to match.
            let mut rows = tx
                .query("SELECT COUNT(*) FROM spam_label_events", ())
                .await
                .unwrap();
            let before = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
            drop(rows);
            assert!(
                writer
                    .normal(&tx, &label.reason, &label.evidence, label.operator_id)
                    .await
                    .is_err()
            );
            let mut rows = tx
                .query("SELECT COUNT(*) FROM spam_label_events", ())
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                before
            );
            drop(rows);
            record_not_spam(
                pool,
                chat,
                user,
                &label.reason,
                &label.evidence,
                label.operator_id,
            )
            .await
            .unwrap();
            writer
                .normal_with_avatar_layout(
                    &tx,
                    &label.reason,
                    &label.evidence,
                    label.operator_id,
                    AvatarLabelLayout::ClaimTokenV2,
                )
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }

    #[cfg(feature = "moderation")]
    async fn assert_avatar_deleted(pool: &PgPool, conn: &Connection, chat: i64, user: i64) {
        let deleted: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spammer_avatar_embeddings WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(deleted, 0);
        let mut rows = conn.query("SELECT COUNT(*) FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        assert!(rows.next().await.unwrap().is_none());
    }

    // Exact per-engine row snapshots include absolute timestamp bytes and
    // each engine's own UUID. Never normalize a stale mutation away.
    #[cfg(feature = "moderation")]
    async fn exact_replacement_states(
        pool: &PgPool,
        conn: &Connection,
        chat: i64,
        user: i64,
    ) -> (serde_json::Value, Vec<turso::Value>) {
        let pg = sqlx::query_scalar::<_,serde_json::Value>("SELECT to_jsonb(e) FROM spammer_avatar_embeddings e WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).fetch_one(pool).await.unwrap();
        let mut rows=conn.query("SELECT chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,embedding,embedding_model,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,lease_reclaim_count,confirmed_at,created_at,updated_at,dataset_avatar_file_id,claim_token FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=?",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let native = (0..18).map(|i| row.get_value(i).unwrap()).collect();
        assert!(rows.next().await.unwrap().is_none());
        (pg, native)
    }

    #[cfg(feature = "moderation")]
    async fn paired_recreated_claims(
        pool: &PgPool,
        conn: &Connection,
        repo: &NativeAvatarQueue,
        config: &Config,
        chat: i64,
    ) {
        let literal = pgvector_literal(&vec![0.125f32; 512]).unwrap();
        let mut outcomes = Vec::new();
        let mut unchanged = Vec::new();
        for (user, success) in [(7004i64, true), (7005, false)] {
            // Previous revocation cases set is_spammer=false without deleting.
            // Real normal label removes the old row and reconfirmation queues
            // it again so the old provider call below has attempt exactly 1.
            paired_relabel(pool, repo, config, chat, user, false).await;
            assert_avatar_deleted(pool, conn, chat, user).await;
            paired_relabel(pool, repo, config, chat, user, true).await;
            let pg_old = claim_next_job(pool).await.unwrap().unwrap();
            let native_old = repo.claim().await.unwrap().unwrap();
            assert_eq!((pg_old.user_id, native_old.user_id), (user, user));
            assert_eq!((pg_old.attempts, native_old.attempts), (1, 1));
            paired_claim_tokens(pool, conn, &pg_old, &native_old).await;

            // The old call is still outstanding. Delete the real corpus row,
            // reconfirm and re-claim the same logical key and reset attempt.
            paired_relabel(pool, repo, config, chat, user, false).await;
            assert_avatar_deleted(pool, conn, chat, user).await;
            paired_relabel(pool, repo, config, chat, user, true).await;
            let pg_fresh = claim_next_job(pool).await.unwrap().unwrap();
            let native_fresh = repo.claim().await.unwrap().unwrap();
            assert_eq!((pg_fresh.user_id, native_fresh.user_id), (user, user));
            assert_eq!((pg_fresh.attempts, native_fresh.attempts), (1, 1));
            assert_eq!(pg_old.avatar_file_unique_id, pg_fresh.avatar_file_unique_id);
            assert_eq!(
                native_old.avatar_file_unique_id,
                native_fresh.avatar_file_unique_id
            );
            assert_ne!(pg_old.claim_token, pg_fresh.claim_token);
            assert_ne!(native_old.claim_token, native_fresh.claim_token);
            paired_claim_tokens(pool, conn, &pg_fresh, &native_fresh).await;
            let before = exact_replacement_states(pool, conn, chat, user).await;
            paired_rows(pool, conn).await;
            // Keep each stale CAS outcome; a successful stale update must
            // fail the oracle even if both engines make the same error.
            for (backend, old) in [
                (AvatarStore::Postgres(pool), &pg_old),
                (AvatarStore::Native(repo), &native_old),
            ] {
                outcomes.push(if success {
                    backend.ready(config, old, &literal).await.unwrap()
                } else {
                    backend.failed(old, "avatar_too_large").await.unwrap()
                });
            }
            unchanged.push(exact_replacement_states(pool, conn, chat, user).await == before);
            paired_rows(pool, conn).await;
            paired_claim_tokens(pool, conn, &pg_fresh, &native_fresh).await;
            // Positive control: the replacement itself can still finalize.
            for (backend, fresh) in [
                (AvatarStore::Postgres(pool), &pg_fresh),
                (AvatarStore::Native(repo), &native_fresh),
            ] {
                assert_eq!(
                    if success {
                        backend.ready(config, fresh, &literal).await.unwrap()
                    } else {
                        backend.failed(fresh, "avatar_too_large").await.unwrap()
                    },
                    CasResult::Applied
                );
            }
            let rows = paired_rows(pool, conn).await;
            let retained = rows
                .iter()
                .find(|row| row[1] == serde_json::json!(user))
                .unwrap();
            assert_eq!(
                retained[7],
                serde_json::json!(if success { "ready" } else { "failed" })
            );
            assert_eq!(retained[13], serde_json::json!(1)); // token cleared
        }
        assert_eq!(outcomes, vec![CasResult::LeaseLost; 4]);
        assert_eq!(unchanged, vec![true; 2]);
    }

    #[cfg(feature = "moderation")]
    #[derive(Debug, Clone, Copy)]
    enum PgEnqueuePath {
        Existing,
        Refreshed,
        Confirmed,
    }

    #[cfg(feature = "moderation")]
    async fn run_pg_enqueue(
        path: PgEnqueuePath,
        pool: &PgPool,
        chat: i64,
        user: i64,
    ) -> anyhow::Result<()> {
        match path {
            PgEnqueuePath::Existing => {
                enqueue_existing_spammer_avatars(pool).await?;
            }
            PgEnqueuePath::Refreshed => {
                enqueue_refreshed_spammer_avatars(pool, true, user).await?;
            }
            PgEnqueuePath::Confirmed => {
                let mut tx = pool.begin().await?;
                enqueue_confirmed_avatar_in_transaction(&mut tx, chat, user).await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }

    #[cfg(feature = "moderation")]
    async fn pg_pid(pool: &PgPool) -> i32 {
        sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[cfg(feature = "moderation")]
    async fn pg_wait_blocked(
        observer: &PgPool,
        blocker: i32,
        waiter: i32,
        task: &tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // A sleep is not the oracle. Observe PostgreSQL's actual
                // blocker identity before releasing the held transaction.
                assert!(!task.is_finished(), "contender passed the lock boundary");
                let blocked: bool =
                    sqlx::query_scalar("SELECT $1::integer=ANY(pg_blocking_pids($2::integer))")
                        .bind(blocker)
                        .bind(waiter)
                        .fetch_one(observer)
                        .await
                        .unwrap();
                if blocked {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("contender did not block on the expected transaction");
    }

    #[cfg(feature = "moderation")]
    async fn await_pg_task(task: tokio::task::JoinHandle<anyhow::Result<()>>) {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("PG contender did not finish after release")
            .unwrap()
            .unwrap();
    }

    #[cfg(feature = "moderation")]
    async fn seed_pg_privacy(pool: &PgPool, chat: i64, user: i64) {
        sqlx::query("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,is_spammer) VALUES($1,$2,true)")
            .bind(chat).bind(user).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,profile_photo_file_id) VALUES($1,'synthetic-profile-file')")
            .bind(user).execute(pool).await.unwrap();
    }

    #[cfg(feature = "moderation")]
    async fn seed_native_privacy(conn: &Connection, chat: i64, user: i64) {
        let stamp = "2026-01-01 00:00:00+00:00";
        conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,0,0,0,0,0,0,0,0,?3,?3,1,0,0,'{}','[]')",(chat,user,stamp)).await.unwrap();
        conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,profile_photo_file_id,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,'synthetic-profile-file',0,0)",(user,stamp)).await.unwrap();
    }

    #[cfg(feature = "moderation")]
    async fn assert_pg_privacy(pool: &PgPool, chat: i64, user: i64) {
        let state:(bool,i64)=sqlx::query_as("SELECT cu.is_spammer,(SELECT count(*) FROM spammer_avatar_embeddings e WHERE e.chat_id=cu.chat_id AND e.telegram_user_id=cu.telegram_user_id) FROM telegram_chat_users cu WHERE cu.chat_id=$1 AND cu.telegram_user_id=$2").bind(chat).bind(user).fetch_one(pool).await.unwrap();
        assert_eq!(state, (false, 0), "revoked subject retained a corpus row");
    }

    #[cfg(feature = "moderation")]
    async fn native_normal(
        tx: &turso::transaction::Transaction<'_>,
        config: &Config,
        chat: i64,
        user: i64,
    ) {
        use crate::features::labels::native_staged::{AvatarLabelLayout, ScopedWriter};
        let writer = ScopedWriter {
            config,
            chat,
            user,
            message_floor: 0,
            label_floor: 0,
            now: Utc::now(),
        };
        writer
            .normal_with_avatar_layout(
                tx,
                "synthetic privacy race",
                &serde_json::json!({"synthetic":true}),
                Some(901),
                AvatarLabelLayout::ClaimTokenV2,
            )
            .await
            .unwrap();
    }

    #[cfg(feature = "moderation")]
    async fn native_expect_busy(conn: &mut Connection) {
        conn.busy_timeout(Duration::ZERO).unwrap();
        match conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
        {
            Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => {}
            Err(other) => panic!("unexpected native second-writer result: {other}"),
            Ok(tx) => {
                tx.rollback().await.unwrap();
                panic!("second IMMEDIATE writer admitted while first holds write lock");
            }
        }
    }

    #[cfg(feature = "moderation")]
    async fn assert_native_privacy(conn: &Connection, chat: i64, user: i64) {
        let mut rows=conn.query("SELECT cu.is_spammer,(SELECT count(*) FROM spammer_avatar_embeddings e WHERE e.chat_id=cu.chat_id AND e.telegram_user_id=cu.telegram_user_id) FROM telegram_chat_users cu WHERE cu.chat_id=? AND cu.telegram_user_id=?",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
            (0, 0)
        );
        assert!(rows.next().await.unwrap().is_none());
    }

    #[cfg(feature = "moderation")]
    #[tokio::test]
    #[ignore = "requires a fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn avatar_enqueue_revocation_actual_pg_native_interleavings() {
        use crate::features::labels::{record_not_spam, record_not_spam_in_transaction};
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
        for table in [
            "telegram_chat_users",
            "spammer_avatar_embeddings",
            "telegram_user_profiles",
            "spam_label_events",
        ] {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT count(*) FROM {table}"
                )))
                .fetch_one(&pool)
                .await
                .unwrap(),
                0
            );
        }
        // A one-connection pool gives the exact backend PID used by each
        // actual enqueue/label path. The observer never shares those pools.
        let enqueue_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .unwrap();
        let revoke_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await
            .unwrap();
        let enqueuer_pid = pg_pid(&enqueue_pool).await;
        let revoker_pid = pg_pid(&revoke_pool).await;
        assert_ne!(enqueuer_pid, revoker_pid);
        let chat = -1004242i64;
        let paths = [
            PgEnqueuePath::Existing,
            PgEnqueuePath::Refreshed,
            PgEnqueuePath::Confirmed,
        ];

        for (i, path) in paths.into_iter().enumerate() {
            let user = 7401 + i as i64;
            seed_pg_privacy(&pool, chat, user).await;
            let mut revoke = revoke_pool.begin().await.unwrap();
            record_not_spam_in_transaction(
                &mut revoke,
                chat,
                user,
                "synthetic privacy race",
                &serde_json::json!({"synthetic":true}),
                Some(901),
            )
            .await
            .unwrap();
            let enqueue = enqueue_pool.clone();
            let task =
                tokio::spawn(async move { run_pg_enqueue(path, &enqueue, chat, user).await });
            pg_wait_blocked(&pool, revoker_pid, enqueuer_pid, &task).await;
            revoke.commit().await.unwrap();
            await_pg_task(task).await;
            assert_pg_privacy(&pool, chat, user).await;
        }

        // Synthetic BEFORE INSERT trigger pauses *after* the actual enqueue
        // selected+locked the subject but before the auto-commit statement
        // can finish. No source/production trigger is created.
        const BARRIER: i64 = 128_740_023;
        sqlx::raw_sql("CREATE FUNCTION public.synthetic_avatar_enqueue_gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(128740023); RETURN NEW; END $$; CREATE TRIGGER synthetic_avatar_enqueue_gate BEFORE INSERT ON public.spammer_avatar_embeddings FOR EACH ROW EXECUTE FUNCTION public.synthetic_avatar_enqueue_gate();").execute(&pool).await.unwrap();
        for (i, path) in paths.into_iter().enumerate() {
            let user = 7411 + i as i64;
            seed_pg_privacy(&pool, chat, user).await;
            let mut gate = pool.begin().await.unwrap();
            let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *gate)
                .await
                .unwrap();
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(BARRIER)
                .execute(&mut *gate)
                .await
                .unwrap();
            let enqueue = enqueue_pool.clone();
            let enqueued =
                tokio::spawn(async move { run_pg_enqueue(path, &enqueue, chat, user).await });
            pg_wait_blocked(&pool, gate_pid, enqueuer_pid, &enqueued).await;
            let revoke = revoke_pool.clone();
            let revoked = tokio::spawn(async move {
                record_not_spam(
                    &revoke,
                    chat,
                    user,
                    "synthetic privacy race",
                    &serde_json::json!({"synthetic":true}),
                    Some(901),
                )
                .await
            });
            pg_wait_blocked(&pool, enqueuer_pid, revoker_pid, &revoked).await;
            gate.commit().await.unwrap();
            await_pg_task(enqueued).await;
            await_pg_task(revoked).await;
            assert_pg_privacy(&pool, chat, user).await;
        }
        sqlx::raw_sql("DROP TRIGGER synthetic_avatar_enqueue_gate ON public.spammer_avatar_embeddings; DROP FUNCTION public.synthetic_avatar_enqueue_gate();").execute(&pool).await.unwrap();

        let temp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(temp.path().join("privacy.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch(include_str!("../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql")).await.unwrap();
        conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let mut config = crate::config::test_config();
        config.avatar_embeddings_enabled = true;
        config.community.moderation.enabled = true;
        let main = config.community.chats.get_mut("main").unwrap();
        main.id = chat;
        main.ingest = true;
        main.moderation = true;
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
        let repo = NativeAvatarQueue::from_database(db, &config, chat)
            .await
            .unwrap();

        // Native writer admission is stricter than PG row locking: another
        // IMMEDIATE write transaction cannot begin, so cannot establish a
        // stale write snapshot. Test both commit orders with actual writer
        // bodies, not timeouts pretending to prove exclusion.
        let user = 7421i64;
        seed_native_privacy(&conn, chat, user).await;
        let mut first = repo.connect().await.unwrap();
        let mut contender = repo.connect().await.unwrap();
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        native_normal(&tx, &config, chat, user).await;
        native_expect_busy(&mut contender).await;
        tx.commit().await.unwrap();
        assert_eq!(repo.backfill().await.unwrap(), 0);
        assert_native_privacy(&conn, chat, user).await;

        let user = 7422i64;
        seed_native_privacy(&conn, chat, user).await;
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(repo.backfill_in_immediate(&tx).await.unwrap(), 1);
        native_expect_busy(&mut contender).await;
        tx.commit().await.unwrap();
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        native_normal(&tx, &config, chat, user).await;
        tx.commit().await.unwrap();
        assert_native_privacy(&conn, chat, user).await;

        // The refreshed-only native lane has the same revocation
        // serialization and never falls back to an old audit photo.
        let user = 7423;
        seed_native_privacy(&conn, chat, user).await;
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        native_normal(&tx, &config, chat, user).await;
        native_expect_busy(&mut contender).await;
        tx.commit().await.unwrap();
        assert_eq!(repo.enqueue_refreshed(&config, user).await.unwrap(), 0);
        assert_native_privacy(&conn, chat, user).await;
        let user = 7424;
        seed_native_privacy(&conn, chat, user).await;
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            repo.enqueue_refreshed_in_immediate(&tx, user, Utc::now())
                .await
                .unwrap(),
            1
        );
        native_expect_busy(&mut contender).await;
        tx.commit().await.unwrap();
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        native_normal(&tx, &config, chat, user).await;
        tx.commit().await.unwrap();
        assert_native_privacy(&conn, chat, user).await;
        // Exact fresh single-user PG counterpart; preserve unique-ID fallback
        // and idempotence; clean up these synthetic rows before the existing
        // historical backfill test.
        let user = 7425;
        seed_pg_privacy(&pool, chat, user).await;
        seed_native_privacy(&conn, chat, user).await;
        assert_eq!(
            enqueue_refreshed_spammer_avatars(&pool, true, user)
                .await
                .unwrap(),
            1
        );
        assert_eq!(repo.enqueue_refreshed(&config, user).await.unwrap(), 1);
        assert_eq!(
            enqueue_refreshed_spammer_avatars(&pool, true, user)
                .await
                .unwrap(),
            0
        );
        assert_eq!(repo.enqueue_refreshed(&config, user).await.unwrap(), 0);
        let pg:(String,String)=sqlx::query_as("SELECT avatar_file_unique_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).fetch_one(&pool).await.unwrap();
        let mut rows=conn.query("SELECT avatar_file_unique_id,avatar_file_id FROM spammer_avatar_embeddings WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap()),
            pg
        );
        drop(rows);
        record_not_spam(
            &pool,
            chat,
            user,
            "synthetic privacy race",
            &serde_json::json!({"synthetic":true}),
            Some(901),
        )
        .await
        .unwrap();
        let tx = first
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        native_normal(&tx, &config, chat, user).await;
        tx.commit().await.unwrap();
        assert_pg_privacy(&pool, chat, user).await;
        assert_native_privacy(&conn, chat, user).await;

        paired_historical_mixed_keys(&pool, &conn, &repo, chat).await;
    }

    #[cfg(feature = "moderation")]
    async fn paired_historical_mixed_keys(
        pool: &PgPool,
        conn: &Connection,
        repo: &NativeAvatarQueue,
        chat: i64,
    ) {
        let user = 7431i64;
        seed_pg_privacy(pool, chat, user).await;
        seed_native_privacy(conn, chat, user).await;
        let stamp = "2026-01-01 00:00:00+00:00";
        sqlx::query("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,created_at,avatar_file_id,avatar_file_unique_id) VALUES($1,$2,'synthetic-mixed','prompt','{}',$3::text::timestamptz,'synthetic-audit-file','synthetic-audit-unique')").bind(chat).bind(user).bind(stamp).execute(pool).await.unwrap();
        conn.execute("INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,next_attempt_at,created_at,updated_at,avatar_file_id,avatar_file_unique_id,materialization_next_attempt_at) VALUES(?1,?2,'synthetic-mixed','prompt','{}',?3,?3,?3,'synthetic-audit-file','synthetic-audit-unique',?3)",(chat,user,stamp)).await.unwrap();
        // Pre-correction mixed identity: audit unique ID attached to the
        // profile file. Migration/backfill must not rewrite this historical
        // row or silently reconcile it; the corrected key may coexist.
        sqlx::query("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at) VALUES($1,$2,'synthetic-audit-unique','synthetic-profile-file',$3::text::timestamptz,$3::text::timestamptz,$3::text::timestamptz,$3::text::timestamptz)").bind(chat).bind(user).bind(stamp).execute(pool).await.unwrap();
        conn.execute("INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,next_attempt_at,confirmed_at,created_at,updated_at) VALUES(?1,?2,'synthetic-audit-unique','synthetic-profile-file',?3,?3,?3,?3)",(chat,user,stamp)).await.unwrap();
        let before = exact_replacement_states(pool, conn, chat, user).await;
        assert_eq!(enqueue_existing_spammer_avatars(pool).await.unwrap(), 1);
        assert_eq!(repo.backfill().await.unwrap(), 1);
        assert_eq!(enqueue_existing_spammer_avatars(pool).await.unwrap(), 0);
        assert_eq!(repo.backfill().await.unwrap(), 0);
        let actual_pg:serde_json::Value=sqlx::query_scalar("SELECT to_jsonb(e) FROM spammer_avatar_embeddings e WHERE chat_id=$1 AND telegram_user_id=$2 AND avatar_file_unique_id='synthetic-audit-unique'").bind(chat).bind(user).fetch_one(pool).await.unwrap();
        let mut rows=conn.query("SELECT chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,embedding,embedding_model,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,lease_reclaim_count,confirmed_at,created_at,updated_at,dataset_avatar_file_id,claim_token FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=? AND avatar_file_unique_id='synthetic-audit-unique'",(chat,user)).await.unwrap();
        let legacy = rows.next().await.unwrap().unwrap();
        let actual_native = (0..18)
            .map(|i| legacy.get_value(i).unwrap())
            .collect::<Vec<_>>();
        assert!(rows.next().await.unwrap().is_none());
        assert_eq!((actual_pg, actual_native), before);
        drop(rows);
        let actual = paired_rows(pool, conn).await;
        assert_eq!(actual.len(), 2);
        for (row, key) in actual
            .iter()
            .zip(["synthetic-audit-unique", "synthetic-profile-file"])
        {
            assert_eq!(row[2], serde_json::json!(key));
            assert_eq!(row[3], serde_json::json!("synthetic-profile-file"));
        }
    }

    #[cfg(feature = "moderation")]
    async fn paired_claim_tokens(
        pool: &PgPool,
        conn: &Connection,
        pg: &AvatarEmbeddingJob,
        native: &AvatarEmbeddingJob,
    ) {
        let pg_token: Option<uuid::Uuid> = sqlx::query_scalar(
            "SELECT claim_token FROM spammer_avatar_embeddings WHERE chat_id=$1 AND telegram_user_id=$2 AND avatar_file_unique_id=$3",
        ).bind(pg.chat_id).bind(pg.user_id).bind(&pg.avatar_file_unique_id).fetch_one(pool).await.unwrap();
        let mut rows = conn.query(
            "SELECT claim_token FROM spammer_avatar_embeddings WHERE chat_id=? AND telegram_user_id=? AND avatar_file_unique_id=?",
            (native.chat_id, native.user_id, native.avatar_file_unique_id.as_str()),
        ).await.unwrap();
        assert_eq!(pg_token, Some(pg.claim_token));
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<Option<String>>(0)
                .unwrap(),
            Some(native.claim_token.to_string())
        );
        assert!(rows.next().await.unwrap().is_none());
    }

    #[cfg(feature = "moderation")]
    async fn paired_reclaim(
        pool: &PgPool,
        conn: &Connection,
        repo: &NativeAvatarQueue,
        config: &Config,
    ) {
        let past = "2026-01-01 00:00:00+00:00";
        // Keep the second row ineligible until its own case.
        sqlx::query("UPDATE spammer_avatar_embeddings SET next_attempt_at=CASE WHEN telegram_user_id=7001 THEN $1::text::timestamptz ELSE '2099-01-01 00:00:00+00:00'::timestamptz END").bind(past).execute(pool).await.unwrap();
        conn.execute("UPDATE spammer_avatar_embeddings SET next_attempt_at=CASE WHEN telegram_user_id=7001 THEN ? ELSE '2099-01-01 00:00:00+00:00' END",(past,)).await.unwrap();
        let pg_old = claim_next_job(pool).await.unwrap().unwrap();
        let native_old = repo.claim().await.unwrap().unwrap();
        assert_eq!(
            (
                pg_old.user_id,
                native_old.user_id,
                pg_old.attempts,
                native_old.attempts
            ),
            (7001, 7001, 1, 1)
        );
        paired_claim_tokens(pool, conn, &pg_old, &native_old).await;
        paired_delay(pool, conn, "processing", 600).await;
        paired_rows(pool, conn).await;
        sqlx::query("UPDATE spammer_avatar_embeddings SET lease_expires_at=$1::text::timestamptz WHERE telegram_user_id=7001").bind(past).execute(pool).await.unwrap();
        conn.execute(
            "UPDATE spammer_avatar_embeddings SET lease_expires_at=? WHERE telegram_user_id=7001",
            (past,),
        )
        .await
        .unwrap();
        let pg_fresh = claim_next_job(pool).await.unwrap().unwrap();
        let native_fresh = repo.claim().await.unwrap().unwrap();
        assert_eq!((pg_fresh.attempts, native_fresh.attempts), (2, 2));
        assert_ne!(pg_old.claim_token, pg_fresh.claim_token);
        assert_ne!(native_old.claim_token, native_fresh.claim_token);
        paired_claim_tokens(pool, conn, &pg_fresh, &native_fresh).await;
        let vector = vec![0.125f32; 512];
        let literal = pgvector_literal(&vector).unwrap();
        for (backend, job, fresh) in [
            (AvatarStore::Postgres(pool), &pg_old, &pg_fresh),
            (AvatarStore::Native(repo), &native_old, &native_fresh),
        ] {
            assert_eq!(
                backend.ready(config, job, &literal).await.unwrap(),
                CasResult::LeaseLost
            );
            assert_eq!(
                backend.failed(job, "embedding_failed").await.unwrap(),
                CasResult::LeaseLost
            );
            assert_eq!(
                backend.failed(fresh, "embedding_failed").await.unwrap(),
                CasResult::Applied
            );
            assert!(backend.claim().await.unwrap().is_none());
        }
        paired_delay(pool, conn, "retry_wait", 30).await;
        paired_rows(pool, conn).await;
    }

    #[cfg(feature = "moderation")]
    async fn paired_finish(
        pool: &PgPool,
        conn: &Connection,
        repo: &NativeAvatarQueue,
        config: &Config,
    ) {
        let past = "2026-01-01 00:00:00+00:00";
        for (user, error) in [
            (7001i64, None),
            (7002, Some(AvatarEmbeddingFailureKind::AvatarTooLarge)),
        ] {
            sqlx::query("UPDATE spammer_avatar_embeddings SET next_attempt_at=$1::text::timestamptz WHERE telegram_user_id=$2").bind(past).bind(user).execute(pool).await.unwrap();
            conn.execute(
                "UPDATE spammer_avatar_embeddings SET next_attempt_at=? WHERE telegram_user_id=?",
                (past, user),
            )
            .await
            .unwrap();
            for backend in [AvatarStore::Postgres(pool), AvatarStore::Native(repo)] {
                assert!(
                    process_next_avatar_embedding_with(backend, config, |file_id| async move {
                        assert_eq!(
                            file_id,
                            if user == 7001 {
                                "profile-file"
                            } else {
                                "audit-file"
                            }
                        );
                        match error {
                            Some(error) => Err(error),
                            None => Ok(vec![0.125f32; 512]),
                        }
                    })
                    .await
                    .unwrap()
                );
                assert!(backend.claim().await.unwrap().is_none());
            }
            paired_rows(pool, conn).await;
        }
        let rows = paired_rows(pool, conn).await;
        assert_eq!(rows[0][7], serde_json::json!("ready"));
        assert_eq!(rows[0][8], serde_json::json!(3));
        assert_eq!(rows[0][9], serde_json::json!(1));
        assert_eq!(rows[1][7], serde_json::json!("failed"));
        assert_eq!(rows[1][10], serde_json::json!("avatar_too_large"));
    }
}
