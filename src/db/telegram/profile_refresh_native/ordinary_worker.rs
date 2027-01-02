//! Profile-only worker data bound to an already selected Native79 database.
//! This does not open another database, grant archive ingress, or admit a
//! serving owner. The enclosing runtime retains independent source and lease
//! authority; the only mutation here is the typed profile reducer.
use super::*;
use crate::{config::Config, features::user_profiles::enrichment::OrdinaryProfileStorage};
use std::sync::atomic::{AtomicBool, Ordering};
use turso::{Database, transaction::TransactionBehavior};

#[allow(dead_code)] // A full native owner must supply the independently verified floors.
pub(crate) struct OrdinaryProfileWorkerStore {
    db: Database,
    instance: String,
    chat: i64,
    message_floor: i64,
    observation_floor: i64,
    registered: AtomicBool,
}

#[allow(dead_code)]
pub(crate) struct OrdinaryWorkerToken<'a> {
    store: &'a OrdinaryProfileWorkerStore,
    schema_cookie: i64,
    inner: RefreshToken,
}

#[allow(dead_code)]
impl OrdinaryProfileWorkerStore {
    pub(crate) async fn bind(
        db: Database,
        config: &Config,
        chat: i64,
        message_floor: i64,
        observation_floor: i64,
    ) -> anyhow::Result<Self> {
        let store = Self {
            db,
            instance: config.community.instance.id.clone(),
            chat,
            message_floor,
            observation_floor,
            registered: AtomicBool::new(false),
        };
        store.require_config(config)?;
        let mut conn = store.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        store.guard(&tx).await?;
        tx.commit().await?;
        Ok(store)
    }

    pub(crate) fn require_config(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            !self.instance.is_empty()
                && self.instance == config.community.instance.id
                && config.managed_chat_ids().eq(std::iter::once(self.chat))
                && config.chat_allows(self.chat, |c| c.ingest)
                && config.profile_refresh_concurrency > 0
                && !config.new_user_audit_enabled
                && !config.avatar_embeddings_enabled
                && !(config.community.moderation.enabled
                    && config.community.moderation.decision.enabled
                    && config.community.moderation.decision.avatar_enabled)
                && self.message_floor >= 0
                && self.observation_floor >= 0,
            "native ordinary profile-only worker requires exact scope and no unbound audit/avatar lane"
        );
        Ok(())
    }

    pub(crate) fn chat(&self) -> i64 {
        self.chat
    }
    pub(crate) fn observation_floor(&self) -> i64 {
        self.observation_floor
    }

    pub(crate) fn claim_registration(&self, config: &Config) -> anyhow::Result<()> {
        self.require_config(config)?;
        ensure!(
            self.registered
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "ordinary native profile worker already registered"
        );
        Ok(())
    }

    async fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        Ok(conn)
    }

    async fn guard(&self, tx: &Transaction<'_>) -> anyhow::Result<(i64, i64)> {
        crate::db::turso_native::require_native_identity(
            tx,
            "telegram_messages",
            crate::db::telegram::NATIVE_MESSAGES_DDL,
            self.message_floor,
        )
        .await?;
        ordinary_profile_preflight(tx, self.observation_floor).await
    }

    pub(crate) async fn recovery_page(
        &self,
        config: &Config,
        after: i64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Vec<(i64, bool)>> {
        self.require_config(config)?;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.guard(&tx).await?;
        let rows = recovery_page_on(&tx, self.chat, after, limit, now).await?;
        tx.commit().await?;
        Ok(rows)
    }
}

#[async_trait::async_trait]
impl OrdinaryProfileStorage for OrdinaryProfileWorkerStore {
    type Token<'a> = OrdinaryWorkerToken<'a>;
    async fn begin_ordinary<'a>(
        &'a self,
        config: &Config,
        user: i64,
        floor: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<Self::Token<'a>>> {
        self.require_config(config)?;
        ensure!(
            floor == self.observation_floor,
            "ordinary profile worker floor drift"
        );
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let (schema_cookie, _) = self.guard(&tx).await?;
        let inner = begin_profile_on(&tx, self.chat, user, now).await?;
        tx.commit().await?;
        Ok(inner.map(|inner| OrdinaryWorkerToken {
            store: self,
            schema_cookie,
            inner,
        }))
    }
    async fn finish_ordinary<'a>(
        &'a self,
        config: &Config,
        token: Self::Token<'a>,
        details: UserProfileDetails,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.require_config(config)?;
        ensure!(
            std::ptr::eq(self, token.store),
            "ordinary native profile worker token scope mismatch"
        );
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, high) = self.guard(&tx).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary native profile worker schema changed"
        );
        finish_profile_on(&tx, self.chat, high, token.inner, details, now).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn fail_ordinary<'a>(
        &'a self,
        config: &Config,
        token: Self::Token<'a>,
        error: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.require_config(config)?;
        ensure!(
            std::ptr::eq(self, token.store),
            "ordinary native profile worker token scope mismatch"
        );
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, _) = self.guard(&tx).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary native profile worker schema changed"
        );
        fail_profile_on(&tx, self.chat, token.inner, error, now).await?;
        tx.commit().await?;
        Ok(())
    }
}
