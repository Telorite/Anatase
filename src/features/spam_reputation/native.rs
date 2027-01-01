//! Native instance snapshot. No database or process backend is selected here.
//! The caller supplies its already qualified, existing instance database.
//! This store never changes local labels or executes moderation actions.
use super::{SpamReputationStore, SyncSummary, reputation_chat_ids, summarize};
use crate::{
    config::Config,
    db::{
        telegram::NATIVE_CHAT_USERS_DDL,
        turso_native::require_native_definition as require_definition,
        turso_time::canonical_pg_timestamp,
    },
};
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use turso::{Connection, transaction::TransactionBehavior};

pub(super) const SNAPSHOT: &str = "CREATE TABLE shared_spam_reputation (
 telegram_user_id INTEGER NOT NULL,source_instance_id TEXT NOT NULL,synced_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,source_instance_id)
)";
pub(super) const INDEX: &str = "CREATE INDEX shared_spam_reputation_source_idx ON shared_spam_reputation(source_instance_id,telegram_user_id)";

pub(crate) struct NativeReputationSnapshot {
    db: turso::Database,
    instance: String,
    chats: Vec<i64>,
    gate: tokio::sync::Mutex<()>,
}

impl NativeReputationSnapshot {
    // Bind once to the owner's config, not to caller-selected chat IDs or
    // an independently opened path. Schema compatibility is not admission.
    #[allow(dead_code)] // The full native runtime factory is not yet admitted.
    pub(super) async fn from_database(db: turso::Database, config: &Config) -> Result<Self> {
        let instance = config.community.instance.id.clone();
        let chats = reputation_chat_ids(config);
        ensure!(
            config.community.spam_reputation.enabled
                && !instance.trim().is_empty()
                && !chats.is_empty()
                && chats.iter().all(|id| config.chat_by_id(*id).is_some()),
            "reputation requires its configured instance registry"
        );
        let store = Self {
            db,
            instance,
            chats,
            gate: tokio::sync::Mutex::new(()),
        };
        let conn = store.connect()?;
        require_layout(&conn).await?;
        Ok(store)
    }

    fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }

    pub(super) async fn synchronize(&self, store: &SpamReputationStore) -> Result<SyncSummary> {
        self.synchronize_with_clock(store, Utc::now).await
    }

    #[cfg(test)]
    pub(super) async fn synchronize_at(
        &self,
        store: &SpamReputationStore,
        now: DateTime<Utc>,
    ) -> Result<SyncSummary> {
        self.synchronize_with_clock(store, || now).await
    }

    async fn synchronize_with_clock(
        &self,
        store: &SpamReputationStore,
        clock: impl FnOnce() -> DateTime<Utc> + Send,
    ) -> Result<SyncSummary> {
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        require_layout(&tx).await?;
        let mut local = BTreeMap::<i64, bool>::new();
        // One consistent read, same bool_or and configured chats as PG.
        // Validate every flag, even if another row is already true.
        let chats = serde_json::to_string(&self.chats)?;
        let mut rows = tx
            .query(
                "SELECT telegram_user_id,is_spammer FROM telegram_chat_users
             WHERE chat_id IN (SELECT value FROM json_each(?1))",
                (chats,),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let user = row.get::<i64>(0)?;
            let value = row.get::<i64>(1)?;
            ensure!(matches!(value, 0 | 1), "invalid native reputation boolean");
            *local.entry(user).or_default() |= value == 1;
        }
        drop(rows);
        tx.commit().await?;
        // Cross-database reconciliation is deliberately retryable, not
        // claimed atomic. Same shared store and policy as PostgreSQL.
        let active = store
            .sync_shared_decisions(&self.instance, &local.into_iter().collect::<Vec<_>>())
            .await?;
        self.replace_with_clock(&active, clock).await?;
        Ok(summarize(&active))
    }

    #[cfg(test)]
    pub(super) async fn replace(
        &self,
        incoming: &[(i64, String)],
        now: DateTime<Utc>,
    ) -> Result<()> {
        self.replace_with_clock(incoming, || now).await
    }

    async fn replace_with_clock(
        &self,
        incoming: &[(i64, String)],
        clock: impl FnOnce() -> DateTime<Utc> + Send,
    ) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        require_layout(&tx).await?;
        let mut rows = tx.query("SELECT telegram_user_id,source_instance_id FROM shared_spam_reputation ORDER BY telegram_user_id,source_instance_id", ()).await?;
        let mut current = Vec::new();
        while let Some(row) = rows.next().await? {
            current.push((row.get::<i64>(0)?, row.get::<String>(1)?));
        }
        drop(rows);
        if current == incoming {
            tx.commit().await?;
            return Ok(());
        }
        let ts = canonical_pg_timestamp(clock())?;
        let result: Result<()> = async {
            tx.execute("DELETE FROM shared_spam_reputation", ()).await?;
            // Bound statement size. Parameters remain typed, and the entire
            // replacement is one transaction (duplicates fail all batches).
            for batch in incoming.chunks(500) {
                let payload = serde_json::to_string(batch)?;
                tx.execute(
                    "INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at)
                     SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),?2 FROM json_each(?1)",
                    turso::params![payload, ts.as_str()],
                ).await?;
            }
            Ok(())
        }.await;
        match result {
            Ok(()) => tx.commit().await?,
            Err(err) => {
                tx.rollback().await?;
                return Err(err);
            }
        }
        Ok(())
    }
}

async fn require_layout(conn: &Connection) -> Result<()> {
    require_definition(conn, "table", "telegram_chat_users", NATIVE_CHAT_USERS_DDL).await?;
    require_definition(conn, "table", "shared_spam_reputation", SNAPSHOT).await?;
    require_definition(conn, "index", "shared_spam_reputation_source_idx", INDEX).await?;
    let mut rows = conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='shared_spam_reputation' LIMIT 1", ()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected native reputation trigger"
    );
    Ok(())
}
