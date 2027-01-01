use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use sqlx::{PgPool, Postgres, Row, Transaction};
use teloxide::prelude::Bot;

use crate::{
    config::Config,
    features::{
        jobs::{
            claim::CasResult,
            policy::{
                SPAMMER_AVATAR_EMBEDDING_LEASE, SPAMMER_AVATAR_EMBEDDING_POLL,
                SPAMMER_AVATAR_EMBEDDING_RETRY,
            },
        },
        memory::embedding::{embed_profile_image, pgvector_literal},
    },
};

const MAX_AVATAR_BYTES: usize = 10 * 1024 * 1024;
const AVATAR_REQUEST_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Debug)]
struct AvatarEmbeddingJob {
    chat_id: i64,
    user_id: i64,
    avatar_file_unique_id: String,
    avatar_file_id: String,
    attempts: i32,
    claim_token: uuid::Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AvatarEmbeddingFailureKind {
    AvatarTooLarge,
    EmbeddingFailed,
    AvatarDownloadFailed,
}

impl AvatarEmbeddingFailureKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::AvatarTooLarge => "avatar_too_large",
            Self::EmbeddingFailed => "embedding_failed",
            Self::AvatarDownloadFailed => "avatar_download_failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AvatarDownloadFailure {
    TooLarge,
    Failed,
}

// Avatar admission and normal-label revocation serialize on the same
// (chat_id, telegram_user_id) row. A plain SELECT can see a stale true flag
// after another transaction has already updated it and deleted corpus rows:
// the FK's KEY SHARE lock is compatible with a non-key update. Explicit
// ordered NO KEY UPDATE locks make READ COMMITTED recheck the selected row
// after waiting; if enqueue wins, revocation waits and deletes its insert.
// All three enqueue paths take the same key order. Known label callers
// already update one subject, and profile/audit lookups here take no locks.
//
// Historical mixed-source keys are not reconciled by enqueue or migration.
// Source-correct new keys may coexist with legacy entries until an ordinary
// normal-label operation removes the user's entire avatar corpus.

/// Adds the current photo to the positive dataset only after the moderation
/// transaction has set `is_spammer` to true.
pub async fn enqueue_confirmed_avatar_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into spammer_avatar_embeddings
            (chat_id, telegram_user_id, avatar_file_unique_id, avatar_file_id)
        select cu.chat_id,
               cu.telegram_user_id,
               case when p.profile_photo_file_id is not null
                    then coalesce(p.profile_photo_file_unique_id, p.profile_photo_file_id)
                    else coalesce(audit.avatar_file_unique_id, audit.avatar_file_id) end,
               coalesce(p.profile_photo_file_id, audit.avatar_file_id)
        from telegram_chat_users cu
        left join telegram_user_profiles p on p.telegram_user_id = cu.telegram_user_id
        left join lateral (
            select avatar_file_id, avatar_file_unique_id
            from new_user_audit_jobs
            where chat_id = cu.chat_id and telegram_user_id = cu.telegram_user_id
            order by created_at desc
            limit 1
        ) audit on true
        where cu.chat_id = $1
          and cu.telegram_user_id = $2
          and cu.is_spammer
          and coalesce(p.profile_photo_file_id, audit.avatar_file_id) is not null
        order by cu.chat_id, cu.telegram_user_id
        for no key update of cu
        on conflict (chat_id, telegram_user_id, avatar_file_unique_id) do nothing
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Captures any profile photo learned while an already-confirmed spammer is
/// refreshed. The caller uses the same feature gate as the worker startup.
pub async fn enqueue_refreshed_spammer_avatars(
    pool: &PgPool,
    enabled: bool,
    user_id: i64,
) -> anyhow::Result<u64> {
    if !enabled {
        return Ok(0);
    }
    let result = sqlx::query(
        r#"
        insert into spammer_avatar_embeddings
            (chat_id, telegram_user_id, avatar_file_unique_id, avatar_file_id)
        select cu.chat_id,
               cu.telegram_user_id,
               coalesce(p.profile_photo_file_unique_id, p.profile_photo_file_id),
               p.profile_photo_file_id
        from telegram_chat_users cu
        join telegram_user_profiles p on p.telegram_user_id = cu.telegram_user_id
        where cu.telegram_user_id = $1
          and cu.is_spammer
          and p.profile_photo_file_id is not null
        order by cu.chat_id, cu.telegram_user_id
        for no key update of cu
        on conflict (chat_id, telegram_user_id, avatar_file_unique_id) do nothing
        "#,
    )
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// Starts a bounded one-at-a-time backfill for photos already cached on
/// confirmed spammers. No rows are created while the feature is disabled.
pub async fn enqueue_existing_spammer_avatars(pool: &PgPool) -> anyhow::Result<u64> {
    let result = sqlx::query(
        r#"
        insert into spammer_avatar_embeddings
            (chat_id, telegram_user_id, avatar_file_unique_id, avatar_file_id)
        select cu.chat_id,
               cu.telegram_user_id,
               case when p.profile_photo_file_id is not null
                    then coalesce(p.profile_photo_file_unique_id, p.profile_photo_file_id)
                    else coalesce(audit.avatar_file_unique_id, audit.avatar_file_id) end,
               coalesce(p.profile_photo_file_id, audit.avatar_file_id)
        from telegram_chat_users cu
        left join telegram_user_profiles p on p.telegram_user_id = cu.telegram_user_id
        left join lateral (
            select avatar_file_id, avatar_file_unique_id
            from new_user_audit_jobs
            where chat_id = cu.chat_id and telegram_user_id = cu.telegram_user_id
            order by created_at desc
            limit 1
        ) audit on true
        where cu.is_spammer
          and coalesce(p.profile_photo_file_id, audit.avatar_file_id) is not null
        order by cu.chat_id, cu.telegram_user_id
        for no key update of cu
        on conflict (chat_id, telegram_user_id, avatar_file_unique_id) do nothing
        "#,
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

// One queue processor, independent of the selected storage engine. The
// native repository is available to an independently bound scoped owner;
// registration remains PostgreSQL until that owner exists.
#[cfg(feature = "turso-ops")]
pub(crate) mod native;

#[derive(Clone, Copy)]
enum AvatarStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(feature = "turso-ops")]
    Native(&'a native::NativeAvatarQueue),
}
impl AvatarStore<'_> {
    async fn claim(self) -> anyhow::Result<Option<AvatarEmbeddingJob>> {
        match self {
            Self::Postgres(pool) => claim_next_job(pool).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.claim().await,
        }
    }
    async fn ready(
        self,
        config: &Config,
        job: &AvatarEmbeddingJob,
        embedding: &str,
    ) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_ready(pool, config, job, embedding).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.ready(config, job, embedding).await,
        }
    }
    async fn failed(self, job: &AvatarEmbeddingJob, error: &str) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_failed(pool, job, error).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.failed(job, error).await,
        }
    }
}

pub async fn process_next_spammer_avatar_embedding(
    bot: &Bot,
    pool: &PgPool,
    config: &Config,
) -> anyhow::Result<bool> {
    process_next_avatar_embedding_from_store(bot, AvatarStore::Postgres(pool), config).await
}

async fn process_next_avatar_embedding_from_store(
    bot: &Bot,
    store: AvatarStore<'_>,
    config: &Config,
) -> anyhow::Result<bool> {
    process_next_avatar_embedding_with(store, config, |file_id| {
        fetch_avatar_embedding(bot, config, file_id)
    })
    .await
}

async fn fetch_avatar_embedding(
    bot: &Bot,
    config: &Config,
    file_id: String,
) -> Result<Vec<f32>, AvatarEmbeddingFailureKind> {
    let image_base64 =
        download_avatar_base64(bot, &file_id)
            .await
            .map_err(|error| match error {
                AvatarDownloadFailure::TooLarge => AvatarEmbeddingFailureKind::AvatarTooLarge,
                AvatarDownloadFailure::Failed => AvatarEmbeddingFailureKind::AvatarDownloadFailed,
            })?;
    embed_profile_image(config, &image_base64)
        .await
        .map_err(|_| AvatarEmbeddingFailureKind::EmbeddingFailed)
}

async fn process_next_avatar_embedding_with<F, Fut>(
    store: AvatarStore<'_>,
    config: &Config,
    provider: F,
) -> anyhow::Result<bool>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<f32>, AvatarEmbeddingFailureKind>>,
{
    let Some(mut job) = store.claim().await? else {
        return Ok(false);
    };
    let result = tokio::time::timeout(AVATAR_REQUEST_TIMEOUT, async {
        let embedding = provider(std::mem::take(&mut job.avatar_file_id)).await?;
        pgvector_literal(&embedding).map_err(|_| AvatarEmbeddingFailureKind::EmbeddingFailed)
    })
    .await;
    match result {
        Ok(Ok(embedding)) => {
            let finalized = store.ready(config, &job, &embedding).await?;
            if finalized == CasResult::LeaseLost {
                tracing::debug!(
                    chat_id = job.chat_id,
                    user_id = job.user_id,
                    "spammer avatar embedding finalization lost lease"
                );
            }
        }
        Ok(Err(error)) => {
            let error_kind = error.as_str();
            store.failed(&job, error_kind).await?;
            tracing::warn!(
                chat_id = job.chat_id,
                user_id = job.user_id,
                error_kind,
                "spammer avatar embedding job failed"
            );
        }
        Err(_) => {
            store.failed(&job, "request_timeout").await?;
            tracing::warn!(
                chat_id = job.chat_id,
                user_id = job.user_id,
                "spammer avatar embedding job timed out"
            );
        }
    }
    Ok(true)
}

pub fn worker_idle_seconds() -> u64 {
    SPAMMER_AVATAR_EMBEDDING_POLL.idle_seconds()
}

pub fn worker_error_seconds() -> u64 {
    SPAMMER_AVATAR_EMBEDDING_POLL.error_seconds()
}

async fn claim_next_job(pool: &PgPool) -> anyhow::Result<Option<AvatarEmbeddingJob>> {
    // Every acquired/reclaimed incarnation gets a new identity independent of
    // attempts and the logical key, which repeat after privacy deletion.
    let claim_token = uuid::Uuid::new_v4();
    let row = sqlx::query(
        r#"
        with candidate as (
            select e.chat_id, e.telegram_user_id, e.avatar_file_unique_id
            from spammer_avatar_embeddings e
            join telegram_chat_users cu
              on cu.chat_id = e.chat_id
             and cu.telegram_user_id = e.telegram_user_id
             and cu.is_spammer
            where (e.status in ('pending', 'retry_wait') and e.next_attempt_at <= now())
               or (e.status = 'processing' and e.lease_expires_at <= now())
            order by e.next_attempt_at, e.created_at
            for update of e skip locked
            limit 1
        )
        update spammer_avatar_embeddings e
        set status = 'processing',
            attempts = e.attempts + 1,
            lease_reclaim_count = e.lease_reclaim_count
                + case when e.status = 'processing' then 1 else 0 end,
            processing_started_at = now(),
            lease_expires_at = now() + ($1 * interval '1 second'),
            claim_token = $2,
            updated_at = now()
        from candidate
        where e.chat_id = candidate.chat_id
          and e.telegram_user_id = candidate.telegram_user_id
          and e.avatar_file_unique_id = candidate.avatar_file_unique_id
        returning e.chat_id, e.telegram_user_id, e.avatar_file_unique_id,
                  e.avatar_file_id, e.attempts, e.claim_token
        "#,
    )
    .bind(SPAMMER_AVATAR_EMBEDDING_LEASE.seconds())
    .bind(claim_token)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| AvatarEmbeddingJob {
        chat_id: row.get("chat_id"),
        user_id: row.get("telegram_user_id"),
        avatar_file_unique_id: row.get("avatar_file_unique_id"),
        avatar_file_id: row.get("avatar_file_id"),
        attempts: row.get("attempts"),
        claim_token: row.get("claim_token"),
    }))
}

async fn mark_ready(
    pool: &PgPool,
    config: &Config,
    job: &AvatarEmbeddingJob,
    embedding: &str,
) -> anyhow::Result<CasResult> {
    let update = sqlx::query(
        r#"
        update spammer_avatar_embeddings e
        set embedding = $5::vector,
            embedding_model = $6,
            dataset_avatar_file_id = avatar_file_id,
            avatar_file_id = null,
            status = 'ready',
            processing_started_at = null,
            lease_expires_at = null,
            error_kind = null,
            claim_token = null,
            updated_at = now()
        where e.chat_id = $1 and e.telegram_user_id = $2
          and e.avatar_file_unique_id = $3 and e.attempts = $4
          and e.status = 'processing' and e.claim_token = $7
          and exists (
              select 1 from telegram_chat_users cu
              where cu.chat_id = e.chat_id
                and cu.telegram_user_id = e.telegram_user_id
                and cu.is_spammer
          )
        "#,
    )
    .bind(job.chat_id)
    .bind(job.user_id)
    .bind(&job.avatar_file_unique_id)
    .bind(job.attempts)
    .bind(embedding)
    .bind(&config.rag_embedding_model)
    .bind(job.claim_token)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(update.rows_affected())
}

fn avatar_failure_policy(attempts: i32, error_kind: &str) -> (&'static str, i64) {
    if error_kind == "avatar_too_large" {
        ("failed", 0)
    } else {
        SPAMMER_AVATAR_EMBEDDING_RETRY
            .delay_seconds(attempts, None)
            .map(|delay| ("retry_wait", delay))
            .unwrap_or(("failed", 0))
    }
}

async fn mark_failed(
    pool: &PgPool,
    job: &AvatarEmbeddingJob,
    error_kind: &str,
) -> anyhow::Result<CasResult> {
    let (status, delay) = avatar_failure_policy(job.attempts, error_kind);
    let update = sqlx::query(
        r#"
        update spammer_avatar_embeddings
        set status = $4,
            error_kind = $5,
            next_attempt_at = now() + ($6 * interval '1 second'),
            processing_started_at = null,
            lease_expires_at = null,
            claim_token = null,
            updated_at = now()
        where chat_id = $1 and telegram_user_id = $2
          and avatar_file_unique_id = $3 and attempts = $7 and status = 'processing'
          and claim_token = $8
        "#,
    )
    .bind(job.chat_id)
    .bind(job.user_id)
    .bind(&job.avatar_file_unique_id)
    .bind(status)
    .bind(error_kind)
    .bind(delay)
    .bind(job.attempts)
    .bind(job.claim_token)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(update.rows_affected())
}

async fn download_avatar_base64(bot: &Bot, file_id: &str) -> Result<String, AvatarDownloadFailure> {
    let bytes = crate::telegram::media::download_file_bounded(bot, file_id, MAX_AVATAR_BYTES)
        .await
        .map_err(|error| match error {
            crate::telegram::media::BoundedDownloadError::TooLarge(_) => {
                AvatarDownloadFailure::TooLarge
            }
            crate::telegram::media::BoundedDownloadError::Failed(_)
            | crate::telegram::media::BoundedDownloadError::LookupFailed(_) => {
                AvatarDownloadFailure::Failed
            }
        })?;
    if bytes.is_empty() {
        return Err(AvatarDownloadFailure::Failed);
    }
    Ok(BASE64.encode(bytes))
}

use crate::features::jobs::policy::WorkerPollPolicy;
use crate::features::jobs::worker::{
    PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker,
};

/// Own the already selected repository for the entire worker lifetime.
/// This does not select or admit a native runtime at startup.
pub(crate) enum AvatarWorkerStore {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Native(native::NativeAvatarQueue),
}
impl From<PgPool> for AvatarWorkerStore {
    fn from(pool: PgPool) -> Self {
        Self::Postgres(pool)
    }
}

#[cfg(feature = "turso-ops")]
impl From<native::NativeAvatarQueue> for AvatarWorkerStore {
    fn from(repo: native::NativeAvatarQueue) -> Self {
        Self::Native(repo)
    }
}

impl AvatarWorkerStore {
    fn borrowed(&self) -> AvatarStore<'_> {
        match self {
            Self::Postgres(pool) => AvatarStore::Postgres(pool),
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => AvatarStore::Native(repo),
        }
    }
    async fn backfill(&self) -> anyhow::Result<u64> {
        match self {
            Self::Postgres(pool) => enqueue_existing_spammer_avatars(pool).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.backfill().await,
        }
    }
}

trait AvatarProvider: Send + Sync + 'static {
    fn embed<'a>(
        &'a self,
        config: &'a Config,
        file_id: String,
    ) -> impl std::future::Future<Output = Result<Vec<f32>, AvatarEmbeddingFailureKind>> + Send + 'a;
}

impl AvatarProvider for Bot {
    fn embed<'a>(
        &'a self,
        config: &'a Config,
        file_id: String,
    ) -> impl std::future::Future<Output = Result<Vec<f32>, AvatarEmbeddingFailureKind>> + Send + 'a
    {
        fetch_avatar_embedding(self, config, file_id)
    }
}

#[allow(dead_code)] // Not selected during ordinary startup until native owner qualification.
pub(crate) fn spawn_selected_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    store: impl Into<AvatarWorkerStore>,
    config: std::sync::Arc<Config>,
) -> anyhow::Result<()> {
    let store = store.into();
    if !config.avatar_embeddings_enabled {
        return Ok(());
    }
    match &store {
        AvatarWorkerStore::Postgres(_) => {}
        #[cfg(feature = "turso-ops")]
        AvatarWorkerStore::Native(repo) => repo.require_config(&config)?,
    }
    spawn_worker_with(supervisor, bot, store, config);
    Ok(())
}

pub fn spawn_worker(
    supervisor: &mut WorkerSupervisor,
    bot: teloxide::prelude::Bot,
    pool: sqlx::PgPool,
    config: std::sync::Arc<crate::config::Config>,
) {
    spawn_worker_with(supervisor, bot, pool.into(), config);
}

fn spawn_worker_with(
    supervisor: &mut WorkerSupervisor,
    provider: impl AvatarProvider,
    store: AvatarWorkerStore,
    config: std::sync::Arc<Config>,
) {
    if !config.avatar_embeddings_enabled {
        return;
    }
    supervisor.spawn(
        WorkerId::SpammerAvatarEmbedding,
        move |shutdown| async move {
            match store.backfill().await {
                Ok(queued) => {
                    tracing::info!(queued, "queued confirmed spammer avatars for embedding")
                }
                Err(_) => tracing::warn!(
                    error_kind = "enqueue_failed",
                    "failed to queue existing confirmed spammer avatars"
                ),
            }
            run_poll_worker(
                WorkerSpec::new(
                    WorkerId::SpammerAvatarEmbedding,
                    WorkerPollPolicy::new(worker_idle_seconds(), worker_error_seconds()),
                ),
                shutdown,
                || async {
                    match process_next_avatar_embedding_with(store.borrowed(), &config, |file_id| {
                        provider.embed(&config, file_id)
                    })
                    .await
                    {
                        Ok(true) => PollOutcome::Processed,
                        Ok(false) => PollOutcome::Idle,
                        Err(_) => PollOutcome::Failed("claim_or_process_failed"),
                    }
                },
            )
            .await;
        },
    );
}
