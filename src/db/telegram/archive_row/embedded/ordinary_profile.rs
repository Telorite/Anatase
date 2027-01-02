//! Ordinary scoped profile storage. The existing archive repository owns the
//! database handle. No selected/test-only owner, application admission,
//! queue registration or external Telegram request is introduced here.
use super::*;
use crate::db::telegram::{
    UserProfileDetails,
    profile_refresh_native::{
        RefreshToken, begin_profile_on, fail_profile_on, finish_profile_on,
        ordinary_profile_preflight,
    },
};

/// One pre-fetch row witness, valid only for this same scoped archive instance.
/// Its observation sequence input comes from independent migration evidence.
pub(crate) struct OrdinaryProfileRefreshToken<'a> {
    archive: &'a TursoArchiveRepository,
    instance: String,
    floor: i64,
    schema_cookie: i64,
    inner: RefreshToken,
}

#[allow(dead_code)] // Ordinary native worker composition is still separate.
impl TursoArchiveRepository {
    fn require_ordinary_profile_scope(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            config.managed_chat_ids().eq(std::iter::once(self.chat_id))
                && config.chat_allows(self.chat_id, |c| c.ingest)
                && config.profile_refresh_concurrency > 0
                && self.personal_words.is_none(),
            "ordinary profile scope mismatch"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "selected archive requires its own profile gate"
        );
        Ok(())
    }

    async fn ordinary_profile_guard(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        floor: i64,
    ) -> anyhow::Result<(i64, i64)> {
        self.require_layout(tx).await?;
        self.require_archive_triggers(tx).await?;
        ordinary_profile_preflight(tx, floor).await
    }

    /// Check exact ordinary profile layout and eligibility in a single read
    /// snapshot. No new profile/network request is created by this method.
    pub(crate) async fn begin_ordinary_profile(
        &self,
        config: &Config,
        user: i64,
        floor: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<OrdinaryProfileRefreshToken<'_>>> {
        self.require_ordinary_profile_scope(config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let (schema_cookie, _) = self.ordinary_profile_guard(&tx, floor).await?;
        let inner = begin_profile_on(&tx, self.chat_id, user, now).await?;
        tx.commit().await?;
        Ok(inner.map(|inner| OrdinaryProfileRefreshToken {
            archive: self,
            instance: config.community.instance.id.clone(),
            floor,
            schema_cookie,
            inner,
        }))
    }

    fn require_ordinary_profile_token(
        &self,
        config: &Config,
        token: &OrdinaryProfileRefreshToken<'_>,
    ) -> anyhow::Result<()> {
        self.require_ordinary_profile_scope(config)?;
        ensure!(
            std::ptr::eq(self, token.archive) && config.community.instance.id == token.instance,
            "ordinary profile token scope mismatch"
        );
        Ok(())
    }

    /// Apply actual typed profile facts atomically, sharing the existing
    /// profile/alias/observation reducer. Re-check the current scope, DDL,
    /// source allocator and exact pre-fetch row before writing. A stale
    /// response cannot overwrite a newer archive/profile observation.
    pub(crate) async fn finish_ordinary_profile(
        &self,
        config: &Config,
        token: OrdinaryProfileRefreshToken<'_>,
        details: UserProfileDetails,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.require_ordinary_profile_token(config, &token)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, highest) = self.ordinary_profile_guard(&tx, token.floor).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary profile schema changed"
        );
        finish_profile_on(&tx, self.chat_id, highest, token.inner, details, now).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Persist only the existing refresh failure/backoff facts for a current
    /// row witness. Never creates a moderation assessment or review.
    pub(crate) async fn fail_ordinary_profile(
        &self,
        config: &Config,
        token: OrdinaryProfileRefreshToken<'_>,
        error: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.require_ordinary_profile_token(config, &token)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (cookie, _) = self.ordinary_profile_guard(&tx, token.floor).await?;
        ensure!(
            cookie == token.schema_cookie,
            "ordinary profile schema changed"
        );
        fail_profile_on(&tx, self.chat_id, token.inner, error, now).await?;
        tx.commit().await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::features::user_profiles::enrichment::OrdinaryProfileStorage for TursoArchiveRepository {
    type Token<'a> = OrdinaryProfileRefreshToken<'a>;
    async fn begin_ordinary<'a>(
        &'a self,
        config: &Config,
        user: i64,
        floor: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<Self::Token<'a>>> {
        self.begin_ordinary_profile(config, user, floor, now).await
    }
    async fn finish_ordinary<'a>(
        &'a self,
        config: &Config,
        token: Self::Token<'a>,
        details: UserProfileDetails,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.finish_ordinary_profile(config, token, details, now)
            .await
    }
    async fn fail_ordinary<'a>(
        &'a self,
        config: &Config,
        token: Self::Token<'a>,
        error: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.fail_ordinary_profile(config, token, error, now).await
    }
}
