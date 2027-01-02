use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use teloxide::RequestError;

use crate::features::first_comment::render::{ChatLinkTarget, strip_links_safe};
use crate::features::jobs::claim::CasResult;
use crate::llm::types::LlmTransportError;
use crate::text::normalize_ai_markers;

const POST_COMMENT_PROCESSING_LEASE_SECONDS: i64 = 10 * 60;
const POST_COMMENT_DELIVERY_LEASE_SECONDS: i64 = 60;
const MAX_COMMENT_JOB_ATTEMPTS: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommentErrorKind {
    Configuration,
    InvalidInput,
    ImageUnavailable,
    RateLimited,
    Transient,
}

impl CommentErrorKind {
    pub fn from_http_status(status: u16) -> Self {
        match status {
            400 | 404 => Self::InvalidInput,
            401 | 403 => Self::Configuration,
            429 => Self::RateLimited,
            _ => Self::Transient,
        }
    }

    pub fn from_llm_error(error: &anyhow::Error) -> Self {
        match error.downcast_ref::<LlmTransportError>() {
            Some(LlmTransportError::Configuration) => Self::Configuration,
            Some(
                LlmTransportError::Timeout
                | LlmTransportError::EmptyResponse
                | LlmTransportError::InvalidResponse
                | LlmTransportError::StructuredOutputRejected
                | LlmTransportError::UnsupportedFeature,
            ) => Self::Transient,
            Some(LlmTransportError::HttpStatus(status)) => Self::from_http_status(*status),
            None => Self::Transient,
        }
    }

    fn from_telegram_api_error(error: &teloxide::ApiError) -> Self {
        match error {
            teloxide::ApiError::InvalidToken => Self::Configuration,
            _ => Self::Transient,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Configuration => "configuration",
            Self::InvalidInput => "invalid_input",
            Self::ImageUnavailable => "image_unavailable",
            Self::RateLimited => "rate_limited",
            Self::Transient => "transient",
        }
    }

    fn is_retryable(self) -> bool {
        !matches!(self, Self::Configuration | Self::InvalidInput)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendFailure {
    Confirmed {
        error_kind: CommentErrorKind,
        retry_after_seconds: Option<i64>,
    },
    DeliveryUnknown,
}

pub fn classify_send_error(error: &RequestError) -> SendFailure {
    match error {
        RequestError::RetryAfter(seconds) => SendFailure::Confirmed {
            error_kind: CommentErrorKind::RateLimited,
            retry_after_seconds: Some(i64::from(seconds.seconds())),
        },
        RequestError::Api(error) => SendFailure::Confirmed {
            error_kind: CommentErrorKind::from_telegram_api_error(error),
            retry_after_seconds: None,
        },
        RequestError::MigrateToChatId(_) => SendFailure::Confirmed {
            error_kind: CommentErrorKind::Transient,
            retry_after_seconds: None,
        },
        RequestError::Network(_) | RequestError::InvalidJson { .. } | RequestError::Io(_) => {
            SendFailure::DeliveryUnknown
        }
        RequestError::Validation(_) | RequestError::Serialization(_) => SendFailure::Confirmed {
            error_kind: CommentErrorKind::InvalidInput,
            retry_after_seconds: None,
        },
    }
}

#[derive(Debug, Clone)]
pub struct PostCommentJob {
    pub id: i64,
    pub discussion_chat_id: i64,
    pub discussion_message_id: i32,
    pub source_channel_id: i64,
    pub source_message_id: i32,
    pub cleaned_post_text: String,
    pub image_file_id: Option<String>,
    pub attempts: i32,
    pub operator_retry_only: bool,
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct PostCommentJobReconciliationView {
    pub id: i64,
    pub discussion_message_id: i32,
    pub source_message_id: i32,
    pub status: String,
    pub error_kind: Option<String>,
    pub attempts: i32,
    pub operator_retry_only: bool,
    pub bot_comment_message_id: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
pub struct OperatorAuditParams<'a> {
    pub actor: &'a str,
    pub reason: &'a str,
}

pub struct LlmGenerationInsert<'a> {
    pub job_id: i64,
    pub provider: &'a str,
    pub model: &'a str,
    pub prompt: &'a str,
    pub image_used: bool,
    pub response: &'a str,
    pub final_html: &'a str,
    pub attempts: &'a serde_json::Value,
    pub used_search_result_id: Option<i32>,
    pub used_chat_message_ids: &'a [i32],
}

pub struct FinalizePostCommentSent<'a> {
    pub bot_comment_message_id: i32,
    pub generation: LlmGenerationInsert<'a>,
    pub history_used_search_result: Option<&'a serde_json::Value>,
    pub source_channel_id: i64,
    pub source_message_id: i32,
    pub cleaned_post_text: &'a str,
    pub bot_comment: &'a str,
}

/// A confirmed, addressable message and committed archive fence bound to
/// this exact processing attempt. No raw bool or message ID can finalize the
/// native delivery repository without passing this constructor.
#[derive(Debug)]
pub struct ArchivedCommentReceipt<'a, R> {
    repo: &'a R,
    job_id: i64,
    attempts: i32,
    discussion_chat_id: i64,
    discussion_message_id: i32,
    source_channel_id: i64,
    source_message_id: i32,
    operator_retry_only: bool,
    bot_comment_message_id: i32,
}

impl<'a, R> ArchivedCommentReceipt<'a, R> {
    pub fn from_effect(
        repo: &'a R,
        job: &PostCommentJob,
        effect: &crate::telegram::delivery::DeliveryEffect<teloxide::types::Message>,
        archive_committed: bool,
    ) -> Option<Self> {
        match effect {
            crate::telegram::delivery::DeliveryEffect::Confirmed(message) => {
                Self::from_confirmed_message(repo, job, message, archive_committed)
            }
            _ => None,
        }
    }

    pub(super) fn from_confirmed_message(
        repo: &'a R,
        job: &PostCommentJob,
        message: &teloxide::types::Message,
        archive_committed: bool,
    ) -> Option<Self> {
        if !archive_committed || message.chat.id.0 != job.discussion_chat_id || message.id.0 <= 0 {
            return None;
        }
        Some(Self {
            repo,
            job_id: job.id,
            attempts: job.attempts,
            discussion_chat_id: job.discussion_chat_id,
            discussion_message_id: job.discussion_message_id,
            source_channel_id: job.source_channel_id,
            source_message_id: job.source_message_id,
            operator_retry_only: job.operator_retry_only,
            bot_comment_message_id: message.id.0,
        })
    }

    pub(super) fn matches(
        &self,
        repo: &R,
        job: &PostCommentJob,
        completed: &FinalizePostCommentSent<'_>,
    ) -> bool {
        std::ptr::eq(self.repo, repo)
            && self.job_id == job.id
            && self.attempts == job.attempts
            && self.discussion_chat_id == job.discussion_chat_id
            && self.discussion_message_id == job.discussion_message_id
            && self.source_channel_id == job.source_channel_id
            && self.source_message_id == job.source_message_id
            && self.operator_retry_only == job.operator_retry_only
            && self.bot_comment_message_id == completed.bot_comment_message_id
            && completed.generation.job_id == job.id
            && completed.source_channel_id == job.source_channel_id
            && completed.source_message_id == job.source_message_id
            && completed.cleaned_post_text == job.cleaned_post_text
    }
}

/// Successful-delivery storage capability, separate from the queue-only
/// repository. A native worker must not be enabled without this complete
/// transaction and the real external archive/authorization integration.
pub trait CommentDeliveryRepository: CommentQueueRepository + Sized {
    fn finalize_archived_post_comment_sent(
        &self,
        job: &PostCommentJob,
        receipt: &ArchivedCommentReceipt<'_, Self>,
        completed: FinalizePostCommentSent<'_>,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn load_recent_bot_comments(
        &self,
        discussion_chat_id: i64,
        source_channel_id: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<String>>> + Send;
}

impl CommentDeliveryRepository for PgPool {
    async fn finalize_archived_post_comment_sent(
        &self,
        job: &PostCommentJob,
        receipt: &ArchivedCommentReceipt<'_, Self>,
        completed: FinalizePostCommentSent<'_>,
    ) -> anyhow::Result<CasResult> {
        if !receipt.matches(self, job, &completed) {
            return Ok(CasResult::LeaseLost);
        }
        pg_finalize_post_comment_sent(self, job, completed, true).await
    }
    async fn load_recent_bot_comments(
        &self,
        discussion_chat_id: i64,
        source_channel_id: i64,
    ) -> anyhow::Result<Vec<String>> {
        pg_load_recent_bot_comments(self, discussion_chat_id, source_channel_id).await
    }
}

pub async fn finalize_archived_post_comment_sent<R: CommentDeliveryRepository>(
    repo: &R,
    job: &PostCommentJob,
    receipt: &ArchivedCommentReceipt<'_, R>,
    completed: FinalizePostCommentSent<'_>,
) -> anyhow::Result<CasResult> {
    repo.finalize_archived_post_comment_sent(job, receipt, completed)
        .await
}

pub async fn load_recent_bot_comments(
    repo: &impl CommentDeliveryRepository,
    discussion_chat_id: i64,
    source_channel_id: i64,
) -> anyhow::Result<Vec<String>> {
    repo.load_recent_bot_comments(discussion_chat_id, source_channel_id)
        .await
}

pub struct CreatePostCommentJobParams<'a> {
    pub discussion_chat_id: i64,
    pub discussion_message_id: i32,
    pub source_channel_id: i64,
    pub source_message_id: i32,
    pub cleaned_post_text: &'a str,
    pub image_file_id: Option<&'a str>,
    pub image_file_unique_id: Option<&'a str>,
}

/// Durable queue transitions only: no success finalization, provider, or Telegram operations.
#[cfg(feature = "turso-ops")]
pub mod embedded;
pub trait CommentQueueRepository: Sync {
    fn create_post_comment_job(
        &self,
        params: CreatePostCommentJobParams<'_>,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<i64>>> + Send;
    fn claim_next_post_comment_job(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<PostCommentJob>>> + Send;
    fn list_delivery_unknown_post_comment_jobs(
        &self,
        limit: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<PostCommentJobReconciliationView>>> + Send;
    fn inspect_post_comment_job(
        &self,
        job_id: i64,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<PostCommentJobReconciliationView>>> + Send;
    fn mark_delivery_unknown_post_comment_delivered(
        &self,
        job_id: i64,
        bot_comment_message_id: i32,
        audit: OperatorAuditParams<'_>,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn mark_delivery_unknown_post_comment_failed(
        &self,
        job_id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn claim_delivery_unknown_post_comment_for_operator_retry(
        &self,
        job_id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<PostCommentJob>>> + Send;
    fn mark_operator_retry_post_comment_terminal_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn begin_post_comment_delivery(
        &self,
        job: &PostCommentJob,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn mark_post_comment_pre_send_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn mark_post_comment_send_rejected(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
        retry_after_seconds: Option<i64>,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
    fn mark_post_comment_delivery_unknown(
        &self,
        job: &PostCommentJob,
    ) -> impl std::future::Future<Output = anyhow::Result<CasResult>> + Send;
}

impl CommentQueueRepository for PgPool {
    async fn create_post_comment_job(
        &self,
        params: CreatePostCommentJobParams<'_>,
    ) -> anyhow::Result<Option<i64>> {
        pg_create_post_comment_job(self, params).await
    }
    async fn claim_next_post_comment_job(&self) -> anyhow::Result<Option<PostCommentJob>> {
        pg_claim_next_post_comment_job(self).await
    }
    async fn list_delivery_unknown_post_comment_jobs(
        &self,
        limit: i64,
    ) -> anyhow::Result<Vec<PostCommentJobReconciliationView>> {
        pg_list_delivery_unknown_post_comment_jobs(self, limit).await
    }
    async fn inspect_post_comment_job(
        &self,
        job_id: i64,
    ) -> anyhow::Result<Option<PostCommentJobReconciliationView>> {
        pg_inspect_post_comment_job(self, job_id).await
    }
    async fn mark_delivery_unknown_post_comment_delivered(
        &self,
        job_id: i64,
        bot_comment_message_id: i32,
        audit: OperatorAuditParams<'_>,
    ) -> anyhow::Result<CasResult> {
        pg_mark_delivery_unknown_post_comment_delivered(self, job_id, bot_comment_message_id, audit)
            .await
    }
    async fn mark_delivery_unknown_post_comment_failed(
        &self,
        job_id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> anyhow::Result<CasResult> {
        pg_mark_delivery_unknown_post_comment_failed(self, job_id, audit).await
    }
    async fn claim_delivery_unknown_post_comment_for_operator_retry(
        &self,
        job_id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> anyhow::Result<Option<PostCommentJob>> {
        pg_claim_delivery_unknown_post_comment_for_operator_retry(self, job_id, audit).await
    }
    async fn mark_operator_retry_post_comment_terminal_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> anyhow::Result<CasResult> {
        pg_mark_operator_retry_post_comment_terminal_failed(self, job, error_kind).await
    }
    async fn begin_post_comment_delivery(&self, job: &PostCommentJob) -> anyhow::Result<CasResult> {
        pg_begin_post_comment_delivery(self, job).await
    }
    async fn mark_post_comment_pre_send_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> anyhow::Result<CasResult> {
        pg_mark_post_comment_pre_send_failed(self, job, error_kind).await
    }
    async fn mark_post_comment_send_rejected(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
        retry_after_seconds: Option<i64>,
    ) -> anyhow::Result<CasResult> {
        pg_mark_post_comment_send_rejected(self, job, error_kind, retry_after_seconds).await
    }
    async fn mark_post_comment_delivery_unknown(
        &self,
        job: &PostCommentJob,
    ) -> anyhow::Result<CasResult> {
        pg_mark_post_comment_delivery_unknown(self, job).await
    }
}

pub async fn create_post_comment_job(
    repo: &impl CommentQueueRepository,
    params: CreatePostCommentJobParams<'_>,
) -> anyhow::Result<Option<i64>> {
    repo.create_post_comment_job(params).await
}
pub async fn claim_next_post_comment_job(
    repo: &impl CommentQueueRepository,
) -> anyhow::Result<Option<PostCommentJob>> {
    repo.claim_next_post_comment_job().await
}
pub async fn list_delivery_unknown_post_comment_jobs(
    repo: &impl CommentQueueRepository,
    limit: i64,
) -> anyhow::Result<Vec<PostCommentJobReconciliationView>> {
    repo.list_delivery_unknown_post_comment_jobs(limit).await
}
pub async fn inspect_post_comment_job(
    repo: &impl CommentQueueRepository,
    job_id: i64,
) -> anyhow::Result<Option<PostCommentJobReconciliationView>> {
    repo.inspect_post_comment_job(job_id).await
}
pub async fn mark_delivery_unknown_post_comment_delivered(
    repo: &impl CommentQueueRepository,
    job_id: i64,
    bot_comment_message_id: i32,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<CasResult> {
    repo.mark_delivery_unknown_post_comment_delivered(job_id, bot_comment_message_id, audit)
        .await
}
pub async fn mark_delivery_unknown_post_comment_failed(
    repo: &impl CommentQueueRepository,
    job_id: i64,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<CasResult> {
    repo.mark_delivery_unknown_post_comment_failed(job_id, audit)
        .await
}
pub async fn claim_delivery_unknown_post_comment_for_operator_retry(
    repo: &impl CommentQueueRepository,
    job_id: i64,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<Option<PostCommentJob>> {
    repo.claim_delivery_unknown_post_comment_for_operator_retry(job_id, audit)
        .await
}
pub async fn mark_operator_retry_post_comment_terminal_failed(
    repo: &impl CommentQueueRepository,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
) -> anyhow::Result<CasResult> {
    repo.mark_operator_retry_post_comment_terminal_failed(job, error_kind)
        .await
}
pub async fn begin_post_comment_delivery(
    repo: &impl CommentQueueRepository,
    job: &PostCommentJob,
) -> anyhow::Result<CasResult> {
    repo.begin_post_comment_delivery(job).await
}
pub async fn mark_post_comment_pre_send_failed(
    repo: &impl CommentQueueRepository,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
) -> anyhow::Result<CasResult> {
    repo.mark_post_comment_pre_send_failed(job, error_kind)
        .await
}
pub async fn mark_post_comment_send_rejected(
    repo: &impl CommentQueueRepository,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
    retry_after_seconds: Option<i64>,
) -> anyhow::Result<CasResult> {
    repo.mark_post_comment_send_rejected(job, error_kind, retry_after_seconds)
        .await
}
pub async fn mark_post_comment_delivery_unknown(
    repo: &impl CommentQueueRepository,
    job: &PostCommentJob,
) -> anyhow::Result<CasResult> {
    repo.mark_post_comment_delivery_unknown(job).await
}

async fn pg_create_post_comment_job(
    pool: &PgPool,
    params: CreatePostCommentJobParams<'_>,
) -> anyhow::Result<Option<i64>> {
    let row: Option<(i64,)> = sqlx::query_as(
        r#"
        insert into post_comment_jobs
            (discussion_chat_id, discussion_message_id, source_channel_id, source_message_id,
             cleaned_post_text, image_file_id, image_file_unique_id)
        values ($1, $2, $3, $4, $5, $6, $7)
        on conflict do nothing
        returning id
        "#,
    )
    .bind(params.discussion_chat_id)
    .bind(params.discussion_message_id)
    .bind(params.source_channel_id)
    .bind(params.source_message_id)
    .bind(params.cleaned_post_text)
    .bind(params.image_file_id)
    .bind(params.image_file_unique_id)
    .fetch_optional(pool)
    .await?;

    Ok(row.map(|(id,)| id))
}

async fn pg_claim_next_post_comment_job(pool: &PgPool) -> anyhow::Result<Option<PostCommentJob>> {
    let row = sqlx::query_as::<_, (i64, i64, i32, i64, i32, String, Option<String>, i32, bool)>(
        r#"
        with expired_sends as (
            update post_comment_jobs
            set status = 'delivery_unknown',
                error_kind = 'delivery_unknown',
                lease_expires_at = null,
                updated_at = now()
            where status = 'sending' and lease_expires_at <= now()
            returning id, operator_retry_only
        ), expired_operator_retry_audits as (
            insert into post_comment_job_operator_audit
                (post_comment_job_id, action, actor, reason, previous_status, resulting_status)
            select id,
                   'retry',
                   'operator-retry',
                   'operator retry outcome: delivery_unknown (expired sending lease)',
                   'sending',
                   'delivery_unknown'
            from expired_sends
            where operator_retry_only
        ), candidate as (
            select id
            from post_comment_jobs
            where (
                not operator_retry_only
                and (
                    (status in ('pending', 'retry_wait') and next_attempt_at <= now())
                    or (status = 'processing' and lease_expires_at <= now())
                )
            ) or (
                operator_retry_only
                and status = 'processing'
                and lease_expires_at <= now()
            )
            order by next_attempt_at, id
            for update skip locked
            limit 1
        )
        update post_comment_jobs job
        set status = 'processing',
            attempts = job.attempts + 1,
            lease_reclaim_count = job.lease_reclaim_count
                + case when job.status = 'processing' then 1 else 0 end,
            processing_started_at = now(),
            sending_started_at = null,
            lease_expires_at = now() + ($1 * interval '1 second'),
            updated_at = now()
        from candidate
        where job.id = candidate.id
        returning job.id, job.discussion_chat_id, job.discussion_message_id,
                  job.source_channel_id, job.source_message_id, job.cleaned_post_text,
                  job.image_file_id, job.attempts, job.operator_retry_only
        "#,
    )
    .bind(POST_COMMENT_PROCESSING_LEASE_SECONDS)
    .fetch_optional(pool)
    .await?;

    Ok(row.map(
        |(
            id,
            discussion_chat_id,
            discussion_message_id,
            source_channel_id,
            source_message_id,
            cleaned_post_text,
            image_file_id,
            attempts,
            operator_retry_only,
        )| PostCommentJob {
            id,
            discussion_chat_id,
            discussion_message_id,
            source_channel_id,
            source_message_id,
            cleaned_post_text,
            image_file_id,
            attempts,
            operator_retry_only,
        },
    ))
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
async fn pg_list_delivery_unknown_post_comment_jobs(
    pool: &PgPool,
    limit: i64,
) -> anyhow::Result<Vec<PostCommentJobReconciliationView>> {
    let rows = sqlx::query_as::<
        _,
        (
            i64,
            i32,
            i32,
            String,
            Option<String>,
            i32,
            bool,
            Option<i32>,
            DateTime<Utc>,
            DateTime<Utc>,
        ),
    >(
        r#"
        select id, discussion_message_id, source_message_id, status, error_kind, attempts,
               operator_retry_only, bot_comment_message_id, created_at, updated_at
        from post_comment_jobs
        where status = 'delivery_unknown'
        order by updated_at, id
        limit $1
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| PostCommentJobReconciliationView {
            id: row.0,
            discussion_message_id: row.1,
            source_message_id: row.2,
            status: row.3,
            error_kind: row.4,
            attempts: row.5,
            operator_retry_only: row.6,
            bot_comment_message_id: row.7,
            created_at: row.8,
            updated_at: row.9,
        })
        .collect())
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
async fn pg_inspect_post_comment_job(
    pool: &PgPool,
    job_id: i64,
) -> anyhow::Result<Option<PostCommentJobReconciliationView>> {
    let row = sqlx::query_as::<
        _,
        (
            i64,
            i32,
            i32,
            String,
            Option<String>,
            i32,
            bool,
            Option<i32>,
            DateTime<Utc>,
            DateTime<Utc>,
        ),
    >(
        r#"
        select id, discussion_message_id, source_message_id, status, error_kind, attempts,
               operator_retry_only, bot_comment_message_id, created_at, updated_at
        from post_comment_jobs where id = $1
        "#,
    )
    .bind(job_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| PostCommentJobReconciliationView {
        id: row.0,
        discussion_message_id: row.1,
        source_message_id: row.2,
        status: row.3,
        error_kind: row.4,
        attempts: row.5,
        operator_retry_only: row.6,
        bot_comment_message_id: row.7,
        created_at: row.8,
        updated_at: row.9,
    }))
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
async fn pg_mark_delivery_unknown_post_comment_delivered(
    pool: &PgPool,
    job_id: i64,
    bot_comment_message_id: i32,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<CasResult> {
    operator_transition(
        pool,
        job_id,
        "mark_delivered",
        "sent",
        audit,
        Some(bot_comment_message_id),
    )
    .await
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
async fn pg_mark_delivery_unknown_post_comment_failed(
    pool: &PgPool,
    job_id: i64,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<CasResult> {
    operator_transition(pool, job_id, "mark_failed", "failed", audit, None).await
}

// Reached through the reconciliation-only public transitions above.
#[allow(dead_code)]
async fn operator_transition(
    pool: &PgPool,
    job_id: i64,
    action: &str,
    resulting_status: &str,
    audit: OperatorAuditParams<'_>,
    bot_comment_message_id: Option<i32>,
) -> anyhow::Result<CasResult> {
    validate_operator_audit(&audit)?;
    let mut transaction = pool.begin().await?;
    let result = sqlx::query(
        r#"
        update post_comment_jobs
        set status = $2,
            bot_comment_message_id = coalesce($3, bot_comment_message_id),
            sent_at = case when $2 = 'sent' then now() else sent_at end,
            error_kind = case when $2 = 'failed' then 'operator_marked_failed' else null end,
            processing_started_at = null,
            sending_started_at = null,
            lease_expires_at = null,
            operator_retry_only = false,
            updated_at = now()
        where id = $1 and status = 'delivery_unknown'
        "#,
    )
    .bind(job_id)
    .bind(resulting_status)
    .bind(bot_comment_message_id)
    .execute(&mut *transaction)
    .await?;
    if result.rows_affected() == 0 {
        transaction.rollback().await?;
        return Ok(CasResult::LeaseLost);
    }
    insert_operator_audit(
        &mut transaction,
        job_id,
        action,
        "delivery_unknown",
        resulting_status,
        &audit,
    )
    .await?;
    transaction.commit().await?;
    Ok(CasResult::Applied)
}

// Used by the dedicated reconciliation binary; main.rs compiles a separate module tree.
#[allow(dead_code)]
async fn pg_claim_delivery_unknown_post_comment_for_operator_retry(
    pool: &PgPool,
    job_id: i64,
    audit: OperatorAuditParams<'_>,
) -> anyhow::Result<Option<PostCommentJob>> {
    validate_operator_audit(&audit)?;
    let mut transaction = pool.begin().await?;
    let row = sqlx::query_as::<_, (i64, i64, i32, i64, i32, String, Option<String>, i32, bool)>(
        r#"
        update post_comment_jobs
        set status = 'processing', attempts = attempts + 1, processing_started_at = now(),
            sending_started_at = null,
            lease_expires_at = now() + ($2 * interval '1 second'),
            operator_retry_only = true, updated_at = now()
        where id = $1 and status = 'delivery_unknown'
        returning id, discussion_chat_id, discussion_message_id, source_channel_id, source_message_id,
                  cleaned_post_text, image_file_id, attempts, operator_retry_only
        "#,
    )
    .bind(job_id)
    .bind(POST_COMMENT_PROCESSING_LEASE_SECONDS)
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(row) = row else {
        transaction.rollback().await?;
        return Ok(None);
    };
    insert_operator_audit(
        &mut transaction,
        job_id,
        "retry",
        "delivery_unknown",
        "processing",
        &audit,
    )
    .await?;
    transaction.commit().await?;
    Ok(Some(PostCommentJob {
        id: row.0,
        discussion_chat_id: row.1,
        discussion_message_id: row.2,
        source_channel_id: row.3,
        source_message_id: row.4,
        cleaned_post_text: row.5,
        image_file_id: row.6,
        attempts: row.7,
        operator_retry_only: row.8,
    }))
}

async fn pg_mark_operator_retry_post_comment_terminal_failed(
    pool: &PgPool,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
) -> anyhow::Result<CasResult> {
    let mut transaction = pool.begin().await?;
    let previous_status = sqlx::query_scalar::<_, String>(
        r#"
        with claimed as materialized (
            select id, status
            from post_comment_jobs
            where id = $1 and status in ('processing', 'sending') and attempts = $2
              and operator_retry_only
            for update
        )
        update post_comment_jobs job
        set status = 'failed', error_kind = $3, processing_started_at = null,
            sending_started_at = null, lease_expires_at = null, operator_retry_only = false,
            updated_at = now()
        from claimed
        where job.id = claimed.id
        returning claimed.status
        "#,
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(error_kind.as_str())
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(previous_status) = previous_status else {
        transaction.rollback().await?;
        return Ok(CasResult::LeaseLost);
    };

    insert_operator_retry_outcome_audit(
        &mut transaction,
        job.id,
        &previous_status,
        "failed",
        Some(error_kind.as_str()),
    )
    .await?;
    transaction.commit().await?;
    Ok(CasResult::Applied)
}

// Reached through the reconciliation-only public transitions above.
#[allow(dead_code)]
async fn insert_operator_audit(
    transaction: &mut Transaction<'_, Postgres>,
    job_id: i64,
    action: &str,
    previous_status: &str,
    resulting_status: &str,
    audit: &OperatorAuditParams<'_>,
) -> anyhow::Result<()> {
    sqlx::query(
        "insert into post_comment_job_operator_audit (post_comment_job_id, action, actor, reason, previous_status, resulting_status) values ($1, $2, $3, $4, $5, $6)",
    )
    .bind(job_id).bind(action).bind(audit.actor).bind(audit.reason)
    .bind(previous_status).bind(resulting_status)
    .execute(&mut **transaction).await?;
    Ok(())
}

async fn insert_operator_retry_outcome_audit(
    transaction: &mut Transaction<'_, Postgres>,
    job_id: i64,
    previous_status: &str,
    resulting_status: &str,
    error_kind: Option<&str>,
) -> anyhow::Result<()> {
    let reason = match error_kind {
        Some(error_kind) => format!("operator retry outcome: {resulting_status} ({error_kind})"),
        None => format!("operator retry outcome: {resulting_status}"),
    };
    // The committed audit CHECK permits only `retry` for this operator-driven lifecycle.
    let audit = OperatorAuditParams {
        actor: "operator-retry",
        reason: &reason,
    };
    insert_operator_audit(
        transaction,
        job_id,
        "retry",
        previous_status,
        resulting_status,
        &audit,
    )
    .await
}

// Reached through the reconciliation-only public transitions above.
#[allow(dead_code)]
fn validate_operator_audit(audit: &OperatorAuditParams<'_>) -> anyhow::Result<()> {
    if audit.actor.is_empty() || audit.actor.chars().count() > 128 {
        anyhow::bail!("--actor must contain 1..=128 characters");
    }
    if audit.reason.is_empty() || audit.reason.chars().count() > 1000 {
        anyhow::bail!("--reason must contain 1..=1000 characters");
    }
    Ok(())
}

async fn pg_begin_post_comment_delivery(
    pool: &PgPool,
    job: &PostCommentJob,
) -> anyhow::Result<CasResult> {
    let result = sqlx::query(
        r#"
        update post_comment_jobs
        set status = 'sending',
            sending_started_at = now(),
            lease_expires_at = now() + ($3 * interval '1 second'),
            updated_at = now()
        where id = $1 and status = 'processing' and attempts = $2
          and lease_expires_at > now()
        "#,
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(POST_COMMENT_DELIVERY_LEASE_SECONDS)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(result.rows_affected())
}

async fn pg_mark_post_comment_pre_send_failed(
    pool: &PgPool,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
) -> anyhow::Result<CasResult> {
    mark_post_comment_failed(pool, job, "processing", error_kind, None).await
}

async fn pg_mark_post_comment_send_rejected(
    pool: &PgPool,
    job: &PostCommentJob,
    error_kind: CommentErrorKind,
    retry_after_seconds: Option<i64>,
) -> anyhow::Result<CasResult> {
    mark_post_comment_failed(pool, job, "sending", error_kind, retry_after_seconds).await
}

async fn mark_post_comment_failed(
    pool: &PgPool,
    job: &PostCommentJob,
    expected_status: &str,
    error_kind: CommentErrorKind,
    retry_after_seconds: Option<i64>,
) -> anyhow::Result<CasResult> {
    let retry_delay_seconds = error_kind
        .is_retryable()
        .then(|| retry_delay_seconds(job.attempts, retry_after_seconds))
        .flatten();
    let (status, delay_seconds) = match retry_delay_seconds {
        Some(delay_seconds) => ("retry_wait", delay_seconds),
        None => ("failed", 0),
    };
    let result = sqlx::query(
        r#"
        update post_comment_jobs
        set status = $4,
            error_kind = $5,
            next_attempt_at = now() + ($6 * interval '1 second'),
            lease_expires_at = null,
            updated_at = now()
        where id = $1 and attempts = $2 and status = $3
          and ($3 <> 'processing' or lease_expires_at > now())
        "#,
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(expected_status)
    .bind(status)
    .bind(error_kind.as_str())
    .bind(delay_seconds)
    .execute(pool)
    .await?;
    CasResult::from_rows_affected(result.rows_affected())
}

async fn pg_mark_post_comment_delivery_unknown(
    pool: &PgPool,
    job: &PostCommentJob,
) -> anyhow::Result<CasResult> {
    let mut transaction = pool.begin().await?;
    let result = sqlx::query(
        r#"
        update post_comment_jobs
        set status = 'delivery_unknown',
            error_kind = 'delivery_unknown',
            lease_expires_at = null,
            updated_at = now()
        where id = $1 and status = 'sending' and attempts = $2
        "#,
    )
    .bind(job.id)
    .bind(job.attempts)
    .execute(&mut *transaction)
    .await?;
    if result.rows_affected() == 0 {
        transaction.rollback().await?;
        return Ok(CasResult::LeaseLost);
    }
    if job.operator_retry_only {
        insert_operator_retry_outcome_audit(
            &mut transaction,
            job.id,
            "sending",
            "delivery_unknown",
            None,
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(CasResult::Applied)
}

/// Historical PostgreSQL-only API retained for compatibility with callers and
/// source regression tests. New pipeline and native path use the verified
/// archived receipt capability above.
pub async fn finalize_post_comment_sent(
    pool: &PgPool,
    job: &PostCommentJob,
    completed: FinalizePostCommentSent<'_>,
) -> anyhow::Result<CasResult> {
    pg_finalize_post_comment_sent(pool, job, completed, false).await
}

async fn pg_finalize_post_comment_sent(
    pool: &PgPool,
    job: &PostCommentJob,
    completed: FinalizePostCommentSent<'_>,
    verify_identity: bool,
) -> anyhow::Result<CasResult> {
    // History persistence must share this transaction with the delivery CAS.
    let mut transaction = pool.begin().await?;
    if verify_identity {
        // The verified path rejects a fabricated matching caller receipt
        // for a different persisted job, without changing the historical
        // raw PG API or its exact source CAS statement.
        let owned=sqlx::query_scalar::<_,i64>("SELECT id FROM post_comment_jobs WHERE id=$1 AND attempts=$2 AND discussion_chat_id=$3 AND discussion_message_id=$4 AND source_channel_id=$5 AND source_message_id=$6 AND operator_retry_only=$7 AND cleaned_post_text=$8 AND status='sending' FOR UPDATE")
            .bind(job.id).bind(job.attempts).bind(job.discussion_chat_id).bind(job.discussion_message_id)
            .bind(job.source_channel_id).bind(job.source_message_id).bind(job.operator_retry_only).bind(&job.cleaned_post_text)
            .fetch_optional(&mut *transaction).await?;
        if owned.is_none() {
            transaction.rollback().await?;
            return Ok(CasResult::LeaseLost);
        }
    }
    let result =
        finalize_post_comment_sent_in_transaction(&mut transaction, job, &completed).await?;
    if result == CasResult::LeaseLost {
        transaction.rollback().await?;
        return Ok(result);
    }

    insert_llm_generation_in_transaction(&mut transaction, &completed.generation).await?;
    enqueue_post_history_in_transaction(&mut transaction, &completed).await?;
    if job.operator_retry_only {
        insert_operator_retry_outcome_audit(&mut transaction, job.id, "sending", "sent", None)
            .await?;
    }
    transaction.commit().await?;
    Ok(CasResult::Applied)
}

async fn finalize_post_comment_sent_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    job: &PostCommentJob,
    completed: &FinalizePostCommentSent<'_>,
) -> anyhow::Result<CasResult> {
    let result = sqlx::query(
        r#"
        update post_comment_jobs
        set status = 'sent', bot_comment_message_id = $2, sent_at = now(),
            error_kind = null, lease_expires_at = null, operator_retry_only = false,
            updated_at = now()
        where id = $1 and status = 'sending' and attempts = $3
        "#,
    )
    .bind(job.id)
    .bind(completed.bot_comment_message_id)
    .bind(job.attempts)
    .execute(&mut **transaction)
    .await?;
    CasResult::from_rows_affected(result.rows_affected())
}

async fn insert_llm_generation_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    generation: &LlmGenerationInsert<'_>,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into llm_generations
            (post_comment_job_id, provider, model, prompt, image_used, response, final_html, attempts, used_search_result_id, used_chat_message_ids)
        values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        on conflict (post_comment_job_id) where post_comment_job_id is not null do nothing
        "#,
    )
    .bind(generation.job_id)
    .bind(generation.provider)
    .bind(generation.model)
    .bind(generation.prompt)
    .bind(generation.image_used)
    .bind(generation.response)
    .bind(generation.final_html)
    .bind(generation.attempts)
    .bind(generation.used_search_result_id)
    .bind(generation.used_chat_message_ids)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

async fn enqueue_post_history_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    completed: &FinalizePostCommentSent<'_>,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into post_history_entries
            (post_comment_job_id, source_channel_id, source_message_id, post_text,
             bot_comment, used_search_result)
        values ($1, $2, $3, $4, $5, $6)
        on conflict (source_channel_id, source_message_id) do nothing
        "#,
    )
    .bind(completed.generation.job_id)
    .bind(completed.source_channel_id)
    .bind(completed.source_message_id)
    .bind(completed.cleaned_post_text)
    .bind(completed.bot_comment)
    .bind(completed.history_used_search_result)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

fn retry_delay_seconds(attempts: i32, minimum_delay_seconds: Option<i64>) -> Option<i64> {
    if attempts >= MAX_COMMENT_JOB_ATTEMPTS {
        return None;
    }
    let delay = match attempts {
        1 => 15,
        2 => 60,
        _ => return None,
    };
    Some(delay.max(minimum_delay_seconds.unwrap_or_default()))
}

async fn pg_load_recent_bot_comments(
    pool: &PgPool,
    discussion_chat_id: i64,
    source_channel_id: i64,
) -> anyhow::Result<Vec<String>> {
    let rows = sqlx::query_as::<_, (String,)>(
        r#"
        select coalesce(generation.response, generation.final_html)
        from llm_generations generation
        join post_comment_jobs job on job.id = generation.post_comment_job_id
        where job.discussion_chat_id = $1
          and job.source_channel_id = $2
          and coalesce(generation.response, generation.final_html) is not null
        order by generation.created_at desc
        limit 12
        "#,
    )
    .bind(discussion_chat_id)
    .bind(source_channel_id)
    .fetch_all(pool)
    .await?;

    Ok(rows
        .into_iter()
        .map(|(text,)| normalize_comment_text(&text))
        .filter(|text| !text.trim().is_empty())
        .collect())
}

// Only the two closed backend parameter forms vary. Keep identical
// projection, PostgreSQL's trim(space) semantics, left join and visibility
// predicates. Input IDs are always bound, and row order is unspecified.
const CHAT_LINK_TARGETS_SQL: &str = r#"
        select m.message_id,
               coalesce(nullif(trim(p.first_name), ''), nullif(trim(p.username), ''), 'Участник') as author_name,
               nullif(trim(p.username), '') as author_username
        from telegram_messages m
        left join telegram_user_profiles p on p.telegram_user_id = m.user_id
        where m.chat_id = {chat} and m.message_id {ids}
          and m.deleted_by_bot_at is null and m.spam_marked_at is null
        "#;

enum ChatLinkTargetDialect {
    Postgres,
    #[cfg(feature = "turso-ops")]
    Turso,
}

fn chat_link_targets_sql(dialect: ChatLinkTargetDialect) -> String {
    let (chat, ids) = match dialect {
        ChatLinkTargetDialect::Postgres => ("$1", "= any($2)"),
        #[cfg(feature = "turso-ops")]
        ChatLinkTargetDialect::Turso => ("?1", "in (select value from json_each(?2))"),
    };
    CHAT_LINK_TARGETS_SQL
        .replace("{chat}", chat)
        .replace("{ids}", ids)
}

fn chat_link_target(
    chat_id: i64,
    message_id: i32,
    author_name: String,
    author_username: Option<String>,
) -> Option<ChatLinkTarget> {
    crate::features::chat_search::message_url(chat_id, message_id).map(|message_url| {
        ChatLinkTarget {
            message_id,
            author_name,
            author_username,
            message_url,
        }
    })
}

pub async fn load_chat_link_targets(
    pool: &PgPool,
    chat_id: i64,
    message_ids: &[i32],
) -> anyhow::Result<Vec<ChatLinkTarget>> {
    let sql = chat_link_targets_sql(ChatLinkTargetDialect::Postgres);
    let rows = sqlx::query_as::<_, (i32, String, Option<String>)>(sqlx::AssertSqlSafe(sql))
        .bind(chat_id)
        .bind(message_ids)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(message_id, name, username)| {
            chat_link_target(chat_id, message_id, name, username)
        })
        .collect())
}

/// Private data read on the caller's already scope- and schema-qualified
/// snapshot transaction. It cannot open storage, choose a backend, qualify
/// a scope or activate the staged no-context comment pipeline.
#[cfg(feature = "turso-ops")]
#[allow(dead_code)] // Not wired until the Native79 context owner is qualified.
async fn load_native_chat_link_targets_on(
    tx: &turso::transaction::Transaction<'_>,
    chat_id: i64,
    message_ids: &[i32],
) -> anyhow::Result<Vec<ChatLinkTarget>> {
    let sql = chat_link_targets_sql(ChatLinkTargetDialect::Turso);
    let ids = serde_json::to_string(message_ids)?;
    let mut rows = tx.query(&sql, (chat_id, ids.as_str())).await?;
    let mut targets = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?)?;
        if let Some(target) = chat_link_target(chat_id, id, row.get(1)?, row.get(2)?) {
            targets.push(target);
        }
    }
    Ok(targets)
}

fn normalize_comment_text(text: &str) -> String {
    normalize_ai_markers(&strip_links_safe(text))
}

#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
mod chat_link_tests;

#[cfg(test)]
mod tests {
    use super::{CommentErrorKind, SendFailure, classify_send_error, retry_delay_seconds};

    #[test]
    fn comment_job_retries_are_bounded() {
        assert_eq!(retry_delay_seconds(1, None), Some(15));
        assert_eq!(retry_delay_seconds(2, None), Some(60));
        assert_eq!(retry_delay_seconds(3, None), None);
    }

    #[test]
    fn retry_after_is_a_lower_bound_for_comment_retry_delay() {
        assert_eq!(retry_delay_seconds(1, Some(30)), Some(30));
        assert_eq!(retry_delay_seconds(2, Some(30)), Some(60));
    }

    #[test]
    fn permanent_comment_job_errors_do_not_retry() {
        assert!(!CommentErrorKind::Configuration.is_retryable());
        assert!(!CommentErrorKind::InvalidInput.is_retryable());
        assert!(CommentErrorKind::Transient.is_retryable());
    }

    #[test]
    fn telegram_retry_after_and_api_errors_are_confirmed() {
        let retry_after =
            teloxide::RequestError::RetryAfter(teloxide::types::Seconds::from_seconds(75));
        let api_error = teloxide::RequestError::Api(teloxide::ApiError::InvalidToken);

        assert_eq!(
            classify_send_error(&retry_after),
            SendFailure::Confirmed {
                error_kind: CommentErrorKind::RateLimited,
                retry_after_seconds: Some(75),
            }
        );
        assert_eq!(
            classify_send_error(&api_error),
            SendFailure::Confirmed {
                error_kind: CommentErrorKind::Configuration,
                retry_after_seconds: None,
            }
        );
    }

    #[test]
    fn telegram_io_error_leaves_delivery_unknown() {
        let error =
            teloxide::RequestError::Io(std::io::Error::other("test transport failure").into());

        assert_eq!(classify_send_error(&error), SendFailure::DeliveryUnknown);
    }

    #[test]
    fn llm_http_statuses_keep_their_job_error_kind() {
        let rate_limited =
            anyhow::Error::new(crate::llm::types::LlmTransportError::http_status(429));
        let unauthorized =
            anyhow::Error::new(crate::llm::types::LlmTransportError::http_status(401));

        assert_eq!(
            CommentErrorKind::from_llm_error(&rate_limited),
            CommentErrorKind::RateLimited
        );
        assert_eq!(
            CommentErrorKind::from_llm_error(&unauthorized),
            CommentErrorKind::Configuration
        );
    }
}
