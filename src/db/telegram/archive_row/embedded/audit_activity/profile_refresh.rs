//! Profile refresh and ordinary audit data use the same scoped database.
//! This store never becomes an ingress writer or a live runtime owner.
use super::audit_intent::OrdinaryIntentOutcome;
use super::*;
use crate::{
    db::telegram::{
        UserProfileDetails,
        profile_refresh_native::{
            RefreshToken, begin_profile_on, fail_profile_on, finish_profile_on,
            ordinary_profile_preflight,
        },
    },
    features::user_profiles::enrichment::{
        OrdinaryProfileFetchOutcome, OrdinaryProfileStorage, refresh_ordinary_profile_details,
    },
};

#[derive(Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum OrdinaryAvatarRefreshOutcome {
    Disabled,
    NotRefreshed,
    Queued(u64),
    Failed,
}

#[allow(dead_code)] // Ordinary data composition is tested; runtime registration remains separate.
pub(crate) struct AuditProfileRefreshToken<'a> {
    store: &'a OrdinaryProfileAuditStore,
    floor: i64,
    schema_cookie: i64,
    inner: RefreshToken,
}

#[allow(dead_code)] // Do not register an unqualified owner merely to make these methods reachable.
impl OrdinaryProfileAuditStore {
    fn require_fetch_scope(&self, config: &Config) -> anyhow::Result<()> {
        self.require_scope(config)?;
        ensure!(
            config.profile_refresh_concurrency > 0,
            "ordinary profile refresh is disabled"
        );
        Ok(())
    }
    async fn profile_preflight(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        floor: i64,
    ) -> anyhow::Result<(i64, i64)> {
        self.require_read_layout(tx).await?;
        ordinary_profile_preflight(tx, floor).await
    }
    /// Compose the existing profile transport and the internal ordinary
    /// audit data stage; neither stage grants moderation effects or runtime
    /// registration. No database lock is kept over transport I/O.
    #[allow(dead_code)]
    pub(crate) async fn refresh_profile_and_audit_data(
        &self,
        bot: &Bot,
        config: &Config,
        user: i64,
        observation_floor: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    ) -> anyhow::Result<(
        OrdinaryProfileFetchOutcome,
        OrdinaryAvatarRefreshOutcome,
        OrdinaryIntentOutcome,
    )> {
        let refreshed =
            refresh_ordinary_profile_details(self, bot, config, user, observation_floor).await?;
        let avatar = if !config.avatar_embeddings_enabled {
            OrdinaryAvatarRefreshOutcome::Disabled
        } else if refreshed != OrdinaryProfileFetchOutcome::Stored {
            OrdinaryAvatarRefreshOutcome::NotRefreshed
        } else {
            use crate::features::spammer_avatar_embeddings::native::NativeAvatarQueue;
            let result = async {
                let queue =
                    NativeAvatarQueue::from_database(self.db.clone(), config, self.chat).await?;
                queue.enqueue_refreshed(config, user).await
            }
            .await;
            match result {
                Ok(count) => OrdinaryAvatarRefreshOutcome::Queued(count),
                Err(_) => OrdinaryAvatarRefreshOutcome::Failed,
            }
        };
        let audited = self.process_due_intent(config, Some(user), feed).await?;
        Ok((refreshed, avatar, audited))
    }
}
#[async_trait::async_trait]
impl OrdinaryProfileStorage for OrdinaryProfileAuditStore {
    type Token<'a> = AuditProfileRefreshToken<'a>;
    async fn begin_ordinary<'a>(
        &'a self,
        config: &Config,
        user: i64,
        floor: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<Self::Token<'a>>> {
        self.require_fetch_scope(config)?;
        ensure!(user > 0, "invalid ordinary profile subject");
        let mut conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let (schema_cookie, _) = self.profile_preflight(&tx, floor).await?;
        let token = begin_profile_on(&tx, self.chat, user, now).await?;
        tx.commit().await?;
        Ok(token.map(|inner| AuditProfileRefreshToken {
            store: self,
            floor,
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
        self.require_fetch_scope(config)?;
        ensure!(
            std::ptr::eq(self, token.store),
            "ordinary audit profile token scope mismatch"
        );
        let mut conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, high) = self.profile_preflight(&tx, token.floor).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary audit profile schema changed"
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
        self.require_fetch_scope(config)?;
        ensure!(
            std::ptr::eq(self, token.store),
            "ordinary audit profile token scope mismatch"
        );
        let mut conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, _) = self.profile_preflight(&tx, token.floor).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary audit profile schema changed"
        );
        fail_profile_on(&tx, self.chat, token.inner, error, now).await?;
        tx.commit().await?;
        Ok(())
    }
}
