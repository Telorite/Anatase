//! Shadow-наблюдение эмбеддингов статичных стикеров свежих авторов.
//!
//! Рекламные кампании шлют стикер-картинку первым сообщением свежего
//! аккаунта: текста нет, в Decision такое сообщение не попадает. Имена
//! паков и `file_unique_id` у кампании одноразовые (пережатие меняет оба),
//! одинаковая сама картинка. Этот слой эмбеддит картинку локальной
//! EmbeddingGemma-моделью и группирует наблюдения по визуальной близости;
//! кластер разных свежих авторов — сигнал кампании, но в v1 только
//! наблюдение: санкций слой не разрешает.
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use serde_json::Value;
use sqlx::{PgPool, Row};
use teloxide::prelude::Bot;

use crate::{
    config::Config,
    features::{
        jobs::{
            claim::CasResult,
            policy::{STICKER_EMBEDDING_LEASE, STICKER_EMBEDDING_POLL, STICKER_EMBEDDING_RETRY},
            worker::{PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker},
        },
        memory::embedding::{embed_profile_image, pgvector_literal},
    },
};

#[cfg(feature = "turso-ops")]
pub(crate) mod native;

const MAX_STICKER_BYTES: usize = 2 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
const MAX_FILE_ID_CHARS: usize = 512;
const MAX_PACK_NAME_CHARS: usize = 128;
/// Cosine-сходство, начиная с которого наблюдения считаются одной
/// рекламной картинкой. На прод-выборке: внутри кампании 0.995+, до
/// легитимных стикеров <=0.64; легитимный один-паковый стикер даёт 0.85.
pub const CLUSTER_COSINE_THRESHOLD: f64 = 0.9;
const CLUSTER_WINDOW_DAYS: i64 = 90;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StickerRef {
    pub file_id: String,
    pub file_unique_id: String,
    pub pack_name: Option<String>,
}

/// Разбирает объект `raw_json->'sticker'` живого Bot API-сообщения.
/// Берём только статичные regular-стикеры с обоими file id: анимированные
/// и видео-стикеры, custom emoji и импортированные строки без объекта
/// стикера наблюдением не становятся.
pub fn sticker_ref_from_object(sticker: &Value) -> Option<StickerRef> {
    let object = sticker.as_object()?;
    if object.get("type").and_then(Value::as_str) != Some("regular") {
        return None;
    }
    if object.get("is_animated").and_then(Value::as_bool) == Some(true)
        || object.get("is_video").and_then(Value::as_bool) == Some(true)
    {
        return None;
    }
    let bounded = |key: &str| {
        let value = object.get(key)?.as_str()?;
        let trimmed = value.trim();
        (!trimmed.is_empty()
            && trimmed.chars().count() <= MAX_FILE_ID_CHARS
            && !trimmed.chars().any(char::is_control))
        .then(|| trimmed.to_owned())
    };
    let pack_name = object
        .get("set_name")
        .and_then(Value::as_str)
        .map(|name| name.chars().take(MAX_PACK_NAME_CHARS).collect::<String>())
        .filter(|name| !name.trim().is_empty());
    Some(StickerRef {
        file_id: bounded("file_id")?,
        file_unique_id: bounded("file_unique_id")?,
        pack_name,
    })
}

/// Ставит наблюдение в очередь; повторная постановка того же сообщения
/// идемпотентна.
pub async fn enqueue_sticker_message(
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
    message_id: i32,
    sticker: &StickerRef,
) -> anyhow::Result<u64> {
    let update = sqlx::query(
        r#"
        insert into sticker_message_embeddings
            (chat_id, telegram_user_id, message_id, sticker_file_unique_id,
             sticker_file_id, pack_name)
        values ($1, $2, $3, $4, $5, $6)
        on conflict (chat_id, message_id, sticker_file_unique_id) do nothing
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .bind(message_id)
    .bind(&sticker.file_unique_id)
    .bind(&sticker.file_id)
    .bind(&sticker.pack_name)
    .execute(pool)
    .await?;
    Ok(update.rows_affected())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClusterPeers {
    /// Сколько разных других авторов прислали визуально ту же картинку
    /// за окно наблюдения.
    pub distinct_authors: i64,
    pub nearest_cosine: f64,
}

/// Считает соседей переданного вектора среди готовых наблюдений других
/// авторов. Точный пороговый подсчёт, без top-K/ANN: частый автор не
/// вытесняет редких. Индекс сужает набор по модели и периоду, затем
/// cosine считается точно. Shadow-метрика только логируется.
pub async fn cluster_peers(
    pool: &PgPool,
    embedding_literal: &str,
    embedding_model: &str,
    exclude_user_id: i64,
) -> anyhow::Result<ClusterPeers> {
    let max_distance = 1.0_f64 - CLUSTER_COSINE_THRESHOLD;
    let row = sqlx::query(
        r#"
        select count(distinct telegram_user_id) as authors,
               coalesce(max(1 - (embedding <=> $1::vector)), 0.0) as nearest
        from sticker_message_embeddings
        where status = 'ready'
          and embedding_model = $2
          and telegram_user_id <> $3
          and created_at >= now() - ($4 * interval '1 day')
          and (embedding <=> $1::vector) <= $5
        "#,
    )
    .bind(embedding_literal)
    .bind(embedding_model)
    .bind(exclude_user_id)
    .bind(CLUSTER_WINDOW_DAYS)
    .bind(max_distance)
    .fetch_one(pool)
    .await?;
    Ok(ClusterPeers {
        distinct_authors: row.get("authors"),
        nearest_cosine: row.get("nearest"),
    })
}

#[derive(Debug)]
struct StickerEmbeddingJob {
    chat_id: i64,
    user_id: i64,
    message_id: i32,
    file_unique_id: String,
    file_id: String,
    attempts: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StickerEmbeddingFailureKind {
    StickerTooLarge,
    EmbeddingFailed,
    DownloadFailed,
}

impl StickerEmbeddingFailureKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::StickerTooLarge => "sticker_too_large",
            Self::EmbeddingFailed => "embedding_failed",
            Self::DownloadFailed => "download_failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StickerDownloadFailure {
    TooLarge,
    Failed,
}

// One worker policy/orchestration for PG and the explicitly staged native
// repository. Startup continues to select only PG. The independent provider
// closure permits deterministic fixture IO without any Telegram/model calls.
enum StickerStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(feature = "turso-ops")]
    Native(&'a native::NativeStickerStore),
}
impl StickerStore<'_> {
    async fn claim(&self) -> anyhow::Result<Option<StickerEmbeddingJob>> {
        match self {
            Self::Postgres(pool) => claim_next_job(pool).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.claim().await,
        }
    }
    async fn ready(
        &self,
        config: &Config,
        job: &StickerEmbeddingJob,
        embedding: &str,
    ) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_ready(pool, config, job, embedding).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.ready(config, job, embedding).await,
        }
    }
    async fn failed(&self, job: &StickerEmbeddingJob, error: &str) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_failed(pool, job, error).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.failed(job, error).await,
        }
    }
    async fn peers(
        &self,
        embedding: &str,
        model: &str,
        exclude: i64,
    ) -> anyhow::Result<ClusterPeers> {
        match self {
            Self::Postgres(pool) => cluster_peers(pool, embedding, model, exclude).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.peers(embedding, model, exclude).await,
        }
    }
}

async fn fetch_sticker_embedding(
    bot: &Bot,
    config: &Config,
    file_id: String,
) -> Result<Vec<f32>, StickerEmbeddingFailureKind> {
    let image_base64 =
        download_sticker_base64(bot, &file_id)
            .await
            .map_err(|error| match error {
                StickerDownloadFailure::TooLarge => StickerEmbeddingFailureKind::StickerTooLarge,
                StickerDownloadFailure::Failed => StickerEmbeddingFailureKind::DownloadFailed,
            })?;
    embed_profile_image(config, &image_base64)
        .await
        .map_err(|_| StickerEmbeddingFailureKind::EmbeddingFailed)
}

pub async fn process_next_sticker_embedding(
    bot: &Bot,
    pool: &PgPool,
    config: &Config,
) -> anyhow::Result<bool> {
    process_next_sticker_embedding_with(StickerStore::Postgres(pool), config, |file_id| {
        fetch_sticker_embedding(bot, config, file_id)
    })
    .await
}

async fn process_next_sticker_embedding_with<F, Fut>(
    store: StickerStore<'_>,
    config: &Config,
    provider: F,
) -> anyhow::Result<bool>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<f32>, StickerEmbeddingFailureKind>>,
{
    let Some(job) = store.claim().await? else {
        return Ok(false);
    };
    let result = tokio::time::timeout(REQUEST_TIMEOUT, async {
        let embedding = provider(job.file_id.clone()).await?;
        pgvector_literal(&embedding).map_err(|_| StickerEmbeddingFailureKind::EmbeddingFailed)
    })
    .await;
    match result {
        Ok(Ok(embedding)) => {
            let finalized = store.ready(config, &job, &embedding).await?;
            if finalized == CasResult::LeaseLost {
                tracing::debug!(
                    chat_id = job.chat_id,
                    message_id = job.message_id,
                    "sticker embedding finalization lost lease"
                );
            } else if let Ok(peers) = store
                .peers(&embedding, &config.rag_embedding_model, job.user_id)
                .await
                && peers.distinct_authors > 0
            {
                tracing::info!(
                    chat_id = job.chat_id,
                    message_id = job.message_id,
                    cluster_authors = peers.distinct_authors,
                    nearest_cosine = peers.nearest_cosine,
                    "sticker_embedding_cluster_shadow"
                );
            }
        }
        Ok(Err(error)) => {
            store.failed(&job, error.as_str()).await?;
            tracing::warn!(
                chat_id = job.chat_id,
                message_id = job.message_id,
                error_kind = error.as_str(),
                "sticker embedding job failed"
            );
        }
        Err(_) => {
            store.failed(&job, "request_timeout").await?;
            tracing::warn!(
                chat_id = job.chat_id,
                message_id = job.message_id,
                error_kind = "request_timeout",
                "sticker embedding job timed out"
            );
        }
    }
    Ok(true)
}

async fn claim_next_job(pool: &PgPool) -> anyhow::Result<Option<StickerEmbeddingJob>> {
    let row = sqlx::query(
        r#"
        with candidate as (
            select e.chat_id, e.message_id, e.sticker_file_unique_id
            from sticker_message_embeddings e
            where (e.status in ('pending', 'retry_wait') and e.next_attempt_at <= now())
               or (e.status = 'processing' and e.lease_expires_at <= now())
            order by e.next_attempt_at, e.created_at
            for update of e skip locked
            limit 1
        )
        update sticker_message_embeddings e
        set status = 'processing',
            attempts = e.attempts + 1,
            lease_reclaim_count = e.lease_reclaim_count
                + case when e.status = 'processing' then 1 else 0 end,
            processing_started_at = now(),
            lease_expires_at = now() + ($1 * interval '1 second'),
            updated_at = now()
        from candidate
        where e.chat_id = candidate.chat_id
          and e.message_id = candidate.message_id
          and e.sticker_file_unique_id = candidate.sticker_file_unique_id
        returning e.chat_id, e.telegram_user_id, e.message_id,
                  e.sticker_file_unique_id, e.sticker_file_id, e.attempts
        "#,
    )
    .bind(STICKER_EMBEDDING_LEASE.seconds())
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| StickerEmbeddingJob {
        chat_id: row.get("chat_id"),
        user_id: row.get("telegram_user_id"),
        message_id: row.get("message_id"),
        file_unique_id: row.get("sticker_file_unique_id"),
        file_id: row.get("sticker_file_id"),
        attempts: row.get("attempts"),
    }))
}

async fn mark_ready(
    pool: &PgPool,
    config: &Config,
    job: &StickerEmbeddingJob,
    embedding: &str,
) -> anyhow::Result<CasResult> {
    let update = sqlx::query(
        r#"
        update sticker_message_embeddings
        set embedding = $5::vector,
            embedding_model = $6,
            status = 'ready',
            processing_started_at = null,
            lease_expires_at = null,
            error_kind = null,
            updated_at = now()
        where chat_id = $1 and message_id = $2
          and sticker_file_unique_id = $3 and attempts = $4
          and status = 'processing'
        "#,
    )
    .bind(job.chat_id)
    .bind(job.message_id)
    .bind(&job.file_unique_id)
    .bind(job.attempts)
    .bind(embedding)
    .bind(&config.rag_embedding_model)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(update.rows_affected())
}

fn sticker_failure_policy(attempts: i32, error_kind: &str) -> (&'static str, i64) {
    if error_kind == "sticker_too_large" {
        ("failed", 0)
    } else {
        STICKER_EMBEDDING_RETRY
            .delay_seconds(attempts, None)
            .map(|delay| ("retry_wait", delay))
            .unwrap_or(("failed", 0))
    }
}

async fn mark_failed(
    pool: &PgPool,
    job: &StickerEmbeddingJob,
    error_kind: &str,
) -> anyhow::Result<CasResult> {
    let (status, delay) = sticker_failure_policy(job.attempts, error_kind);
    let update = sqlx::query(
        r#"
        update sticker_message_embeddings
        set status = $4,
            error_kind = $5,
            next_attempt_at = now() + ($6 * interval '1 second'),
            processing_started_at = null,
            lease_expires_at = null,
            updated_at = now()
        where chat_id = $1 and message_id = $2
          and sticker_file_unique_id = $3 and attempts = $7 and status = 'processing'
        "#,
    )
    .bind(job.chat_id)
    .bind(job.message_id)
    .bind(&job.file_unique_id)
    .bind(status)
    .bind(error_kind)
    .bind(delay)
    .bind(job.attempts)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(update.rows_affected())
}

async fn download_sticker_base64(
    bot: &Bot,
    file_id: &str,
) -> Result<String, StickerDownloadFailure> {
    let bytes = crate::telegram::media::download_file_bounded(bot, file_id, MAX_STICKER_BYTES)
        .await
        .map_err(|error| match error {
            crate::telegram::media::BoundedDownloadError::TooLarge(_) => {
                StickerDownloadFailure::TooLarge
            }
            crate::telegram::media::BoundedDownloadError::Failed(_)
            | crate::telegram::media::BoundedDownloadError::LookupFailed(_) => {
                StickerDownloadFailure::Failed
            }
        })?;
    if bytes.is_empty() {
        return Err(StickerDownloadFailure::Failed);
    }
    Ok(BASE64.encode(bytes))
}

// The store-specific operation is borrowed by the caller. Both backends
// can run the exact same policy without cloning the bot/pool per poll.
async fn run_sticker_poll_worker<F, Fut>(
    shutdown: tokio::sync::watch::Receiver<bool>,
    mut process: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<bool>>,
{
    run_poll_worker(
        WorkerSpec::new(WorkerId::StickerEmbedding, STICKER_EMBEDDING_POLL),
        shutdown,
        || {
            let iteration = process();
            async move {
                match iteration.await {
                    Ok(true) => PollOutcome::Processed,
                    Ok(false) => PollOutcome::Idle,
                    Err(_) => PollOutcome::Failed("claim_or_process_failed"),
                }
            }
        },
    )
    .await;
}

/// An already constructed worker repository, owned for the worker lifetime.
/// Native construction still requires the existing layout/identity checks;
/// selecting a repository here is not startup or observer admission.
pub(crate) enum StickerWorkerStore {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Native(native::NativeStickerStore),
}

impl From<PgPool> for StickerWorkerStore {
    fn from(pool: PgPool) -> Self {
        Self::Postgres(pool)
    }
}

#[cfg(feature = "turso-ops")]
impl From<native::NativeStickerStore> for StickerWorkerStore {
    fn from(store: native::NativeStickerStore) -> Self {
        Self::Native(store)
    }
}

impl StickerWorkerStore {
    fn borrowed(&self) -> StickerStore<'_> {
        match self {
            Self::Postgres(pool) => StickerStore::Postgres(pool),
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => StickerStore::Native(store),
        }
    }
}

trait StickerProvider: Send + Sync + 'static {
    fn embed<'a>(
        &'a self,
        config: &'a Config,
        file_id: String,
    ) -> impl std::future::Future<Output = Result<Vec<f32>, StickerEmbeddingFailureKind>> + Send + 'a;
}

impl StickerProvider for Bot {
    fn embed<'a>(
        &'a self,
        config: &'a Config,
        file_id: String,
    ) -> impl std::future::Future<Output = Result<Vec<f32>, StickerEmbeddingFailureKind>> + Send + 'a
    {
        fetch_sticker_embedding(self, config, file_id)
    }
}

fn spawn_worker_with(
    supervisor: &mut WorkerSupervisor,
    provider: impl StickerProvider,
    store: StickerWorkerStore,
    config: std::sync::Arc<Config>,
) {
    if !config
        .community
        .moderation
        .decision
        .sticker_embeddings_enabled
    {
        return;
    }
    supervisor.spawn(WorkerId::StickerEmbedding, move |shutdown| async move {
        run_sticker_poll_worker(shutdown, || {
            process_next_sticker_embedding_with(store.borrowed(), &config, |file_id| {
                provider.embed(&config, file_id)
            })
        })
        .await;
    });
}

pub(crate) fn spawn_selected_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    store: impl Into<StickerWorkerStore>,
    config: std::sync::Arc<Config>,
) {
    spawn_worker_with(supervisor, bot, store.into(), config);
}

pub fn spawn_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    pool: PgPool,
    config: std::sync::Arc<Config>,
) {
    spawn_selected_worker(supervisor, bot, pool, config);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn sticker_worker_honors_error_idle_and_shutdown() {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let (events, mut observed) = tokio::sync::mpsc::channel(8);
        let start = tokio::time::Instant::now();
        let mut n = 0;
        let ((), ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                run_sticker_poll_worker(shutdown, || {
                    let result = match n {
                        0 => Err(anyhow::anyhow!("synthetic iteration error")),
                        1 => Ok(true),
                        _ => Ok(false),
                    };
                    n += 1;
                    events
                        .try_send(tokio::time::Instant::now() - start)
                        .unwrap();
                    std::future::ready(result)
                }),
                async {
                    assert_eq!(observed.recv().await, Some(Duration::ZERO));
                    // Error waits ten seconds, processed work is immediately
                    // followed by another iteration, then idle waits five seconds.
                    let error_delay = Duration::from_secs(10);
                    let idle_delay = Duration::from_secs(5);
                    assert_eq!(observed.recv().await, Some(error_delay));
                    assert_eq!(observed.recv().await, Some(error_delay));
                    assert_eq!(observed.recv().await, Some(error_delay + idle_delay));
                    stop.send(true).unwrap();
                }
            )
        })
        .await
        .expect("sticker worker must make progress and stop");
        assert_eq!(n, 4);
        assert!(observed.try_recv().is_err());
    }

    fn sticker(overrides: Value) -> Value {
        let mut base = json!({
            "type": "regular",
            "is_animated": false,
            "is_video": false,
            "file_id": "CAACAgIAAxkBAAEC",
            "file_unique_id": "AgADAAAA",
            "set_name": "pack_42pf3m_4169",
            "emoji": "😀",
            "width": 512,
            "height": 512,
        });
        base.as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        base
    }

    #[test]
    fn static_regular_sticker_is_accepted_with_pack_name() {
        let parsed = sticker_ref_from_object(&sticker(json!({}))).unwrap();
        assert_eq!(parsed.file_id, "CAACAgIAAxkBAAEC");
        assert_eq!(parsed.file_unique_id, "AgADAAAA");
        assert_eq!(parsed.pack_name.as_deref(), Some("pack_42pf3m_4169"));
    }

    #[test]
    fn animated_video_and_custom_emoji_stickers_are_rejected() {
        assert!(sticker_ref_from_object(&sticker(json!({"is_animated": true}))).is_none());
        assert!(sticker_ref_from_object(&sticker(json!({"is_video": true}))).is_none());
        assert!(sticker_ref_from_object(&sticker(json!({"type": "custom_emoji"}))).is_none());
        assert!(sticker_ref_from_object(&json!({"type": "regular"})).is_none());
        assert!(sticker_ref_from_object(&Value::Null).is_none());
    }

    #[test]
    fn malformed_ids_are_rejected_and_pack_name_is_bounded() {
        assert!(sticker_ref_from_object(&sticker(json!({"file_id": " "}))).is_none());
        assert!(sticker_ref_from_object(&sticker(json!({"file_unique_id": 42}))).is_none());
        let long_pack = "p".repeat(500);
        let parsed = sticker_ref_from_object(&sticker(json!({"set_name": long_pack}))).unwrap();
        assert_eq!(
            parsed.pack_name.unwrap().chars().count(),
            MAX_PACK_NAME_CHARS
        );
    }
}
