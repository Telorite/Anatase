use teloxide::{prelude::*, types::MessageId};

use crate::config::Config;
use crate::features::first_comment::candidate::comment_candidate;
use crate::features::first_comment::clean::{
    blocked_post_term, clean_post_for_llm_with_markers, should_generate_comment_with_markers,
};
use crate::features::first_comment::draft::{
    FirstCommentDraft, first_comment_output_schema, parse_first_comment_draft,
    validate_first_comment_draft_with_search_policy_and_chat,
};
use crate::features::first_comment::prompt::{
    ChatEvidence, CommentDirectives, FirstCommentPromptInput,
    build_llm_prompt_parts_with_chat_evidence,
};
use crate::features::first_comment::repo::{
    ArchivedCommentReceipt, CommentDeliveryRepository, CommentErrorKind,
    CreatePostCommentJobParams, FinalizePostCommentSent, LlmGenerationInsert, PostCommentJob,
    SendFailure, begin_post_comment_delivery, claim_next_post_comment_job, create_post_comment_job,
    finalize_archived_post_comment_sent, load_recent_bot_comments,
    mark_operator_retry_post_comment_terminal_failed, mark_post_comment_delivery_unknown,
    mark_post_comment_pre_send_failed, mark_post_comment_send_rejected,
};
use crate::features::jobs::claim::CasResult;
use crate::features::memory::service::load_relevant_memory_notes;
use crate::features::search::repo::{
    insert_search_run, save_chat_evidence_outcome, save_chat_retrieval_candidates,
    save_expanded_chat_contexts,
};
use crate::features::search::service::run_search;
use crate::features::search::types::SearchContext;
use crate::llm::service::{GenerateTextOptions, generate_text_checked};
use crate::state::AppState;
use crate::telegram::{
    delivery::{BotTelegramSendPort, DeliveryEffect, DeliveryErrorKind, TelegramSendPort},
    media::download_photo_base64,
    render::send_html,
};

pub async fn maybe_comment_post(msg: &Message, state: &AppState) -> anyhow::Result<()> {
    if !state.config.community.first_comment.enabled {
        return Ok(());
    }
    maybe_comment_post_with_repo(msg, state, state.require_postgres_pool()?)
        .await
        .map(|_| ())
}

async fn maybe_comment_post_with_repo(
    msg: &Message,
    state: &AppState,
    repo: &impl CommentDeliveryRepository,
) -> anyhow::Result<Option<i64>> {
    let config = &state.config;
    if !config.community.first_comment.enabled {
        return Ok(None);
    }

    // The bot should never react to random chat messages. A valid target is only
    // Telegram's automatic channel post copy in the linked discussion chat.
    let Some(candidate) = comment_candidate(msg, config) else {
        return Ok(None);
    };

    // Editorial posts carry the channel footer. Ads usually do not, so the
    // marker list doubles as a cheap allowlist and keeps promotional posts
    // out of the chat CTA. Retired footers stay configured as aliases.
    if !should_generate_comment_with_markers(
        &candidate.post_text,
        &candidate.post_signature_markers,
    ) {
        tracing::info!(
            discussion_message_id = msg.id.0,
            "skip post without signature marker"
        );
        return Ok(None);
    }

    let clean_post =
        clean_post_for_llm_with_markers(&candidate.post_text, &candidate.post_signature_markers);
    if let Some(term) = blocked_post_term(&candidate.post_text, &candidate.blocked_post_terms) {
        tracing::info!(
            discussion_message_id = msg.id.0,
            blocked_term = term.as_str(),
            "skip post matching blocked terms"
        );
        return Ok(None);
    }
    let image = msg
        .photo()
        .and_then(|photos| photos.iter().max_by_key(|photo| photo.width * photo.height));
    let job_id = create_post_comment_job(
        repo,
        CreatePostCommentJobParams {
            discussion_chat_id: msg.chat.id.0,
            discussion_message_id: msg.id.0,
            source_channel_id: candidate.source_channel_id,
            source_message_id: candidate.source_message_id.0,
            cleaned_post_text: &clean_post,
            image_file_id: image.map(|photo| photo.file.id.0.as_str()),
            image_file_unique_id: image.map(|photo| photo.file.unique_id.0.as_str()),
        },
    )
    .await?;

    if let Some(job_id) = job_id {
        tracing::info!(
            job_id,
            discussion_message_id = msg.id.0,
            "comment job enqueued"
        );
    } else {
        tracing::info!(
            discussion_message_id = msg.id.0,
            "comment job already exists, skip"
        );
    }

    Ok(job_id)
}

enum JobOutcome {
    Prepared(Box<CompletedComment>),
    Completed,
    Failed(CommentFailure),
    LeaseLost,
}

struct CompletedComment {
    generation: crate::llm::types::GeneratedText,
    draft: FirstCommentDraft,
    prompt_for_log: String,
    final_html: String,
    search_context: SearchContext,
    used_search_result_id: Option<i32>,
}

pub async fn process_next_post_comment_job(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
) -> anyhow::Result<bool> {
    process_next_comment_with_repo(
        bot,
        state,
        state.require_postgres_pool()?,
        PreparationMode::Postgres,
    )
    .await
}

#[derive(Clone, Copy)]
enum PreparationMode {
    Postgres,
    // This lane deliberately disables still-unported contextual reads and
    // writes. Only internal offline tests can select it until the complete
    // native archive/search/authorization runtime has its own gate.
    #[cfg(all(test, feature = "turso-ops"))]
    StagedNoContext,
}

// Private pipeline seam: only explicitly selected synthetic native research
// storage may receive these staged side effects; no public queue API change.
trait PipelineCommentRepository: CommentDeliveryRepository {
    #[cfg(all(test, feature = "turso-ops"))]
    fn record_staged_search(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
    #[cfg(all(test, feature = "turso-ops"))]
    fn record_staged_evidence_disabled(
        &self,
        job: &PostCommentJob,
        ids: &[i32],
        reason: Option<&str>,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}
impl PipelineCommentRepository for sqlx::PgPool {
    #[cfg(all(test, feature = "turso-ops"))]
    async fn record_staged_search(
        &self,
        _: &PostCommentJob,
        _: &SearchContext,
    ) -> anyhow::Result<()> {
        anyhow::bail!("native staged research cannot select PostgreSQL")
    }
    #[cfg(all(test, feature = "turso-ops"))]
    async fn record_staged_evidence_disabled(
        &self,
        _: &PostCommentJob,
        _: &[i32],
        _: Option<&str>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("native staged evidence cannot select PostgreSQL")
    }
}
#[cfg(all(test, feature = "turso-ops"))]
impl PipelineCommentRepository
    for crate::features::first_comment::repo::embedded::TursoCommentQueue
{
    async fn record_staged_search(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
    ) -> anyhow::Result<()> {
        self.record_staged_search(job, context).await
    }
    async fn record_staged_evidence_disabled(
        &self,
        job: &PostCommentJob,
        ids: &[i32],
        reason: Option<&str>,
    ) -> anyhow::Result<()> {
        self.record_staged_evidence_disabled(job, ids, reason).await
    }
}

async fn process_next_comment_with_repo<R: PipelineCommentRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    mode: PreparationMode,
) -> anyhow::Result<bool> {
    let Some(job) = claim_next_post_comment_job(repo).await? else {
        return Ok(false);
    };
    process_claimed_comment_with_repo(bot, state, repo, &job, mode).await?;
    // Processed means a durable claim was handled, NOT necessarily sent.
    Ok(true)
}

struct CommentFailure {
    error_kind: CommentErrorKind,
    stage: &'static str,
    detail: String,
}

impl CommentFailure {
    fn new(
        error_kind: CommentErrorKind,
        stage: &'static str,
        detail: impl std::fmt::Display,
    ) -> Self {
        Self {
            error_kind,
            stage,
            detail: truncate_failure_detail(&detail.to_string()),
        }
    }
}

fn truncate_failure_detail(detail: &str) -> String {
    const MAX_CHARS: usize = 500;
    if detail.chars().count() <= MAX_CHARS {
        detail.to_string()
    } else {
        detail.chars().take(MAX_CHARS).collect()
    }
}

pub async fn process_claimed_post_comment_job(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    job: &PostCommentJob,
) -> anyhow::Result<()> {
    process_claimed_comment_with_repo(
        bot,
        state,
        state.require_postgres_pool()?,
        job,
        PreparationMode::Postgres,
    )
    .await
}

async fn process_claimed_comment_with_repo<R: PipelineCommentRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
    mode: PreparationMode,
) -> anyhow::Result<()> {
    let outcome = match process_post_comment_job(bot, state, repo, job, mode).await {
        Ok(outcome) => outcome,
        Err(failure) => JobOutcome::Failed(failure),
    };
    match outcome {
        JobOutcome::Prepared(completed) => {
            match crate::telegram::archive::scope(
                state,
                deliver_prepared_post_comment(bot, state, repo, job, completed),
            )
            .await?
            {
                JobOutcome::LeaseLost => tracing::info!(
                    job_id = job.id,
                    "post comment worker lost its current delivery attempt"
                ),
                JobOutcome::Failed(failure) => tracing::warn!(
                    job_id = job.id,
                    discussion_message_id = job.discussion_message_id,
                    source_message_id = job.source_message_id,
                    attempts = job.attempts,
                    ?failure.error_kind,
                    stage = failure.stage,
                    detail = failure.detail.as_str(),
                    "post comment delivery was rejected"
                ),
                JobOutcome::Completed => {}
                JobOutcome::Prepared(_) => unreachable!("delivery cannot prepare another comment"),
            }
        }
        JobOutcome::Completed => {}
        JobOutcome::Failed(failure) => {
            let result = if job.operator_retry_only {
                mark_operator_retry_post_comment_terminal_failed(repo, job, failure.error_kind)
                    .await?
            } else {
                mark_post_comment_pre_send_failed(repo, job, failure.error_kind).await?
            };
            if result == CasResult::Applied {
                tracing::warn!(
                    job_id = job.id,
                    discussion_message_id = job.discussion_message_id,
                    source_message_id = job.source_message_id,
                    attempts = job.attempts,
                    ?failure.error_kind,
                    stage = failure.stage,
                    detail = failure.detail.as_str(),
                    "post comment job failed before Telegram delivery"
                );
            } else {
                tracing::info!(job_id = job.id, "post comment worker lost processing lease");
            }
        }
        JobOutcome::LeaseLost => {
            tracing::info!(job_id = job.id, "post comment worker lost processing lease");
        }
    }

    Ok(())
}

struct CommentPreparation {
    image_base64: Option<String>,
    chat_member_count: Option<u32>,
    memory_notes: Vec<crate::features::memory::service::MemoryNote>,
    recent_comments: Vec<String>,
    search_context: SearchContext,
    chat_candidates: Vec<crate::features::chat_retrieval::RetrievalCandidate>,
    expanded_chat_contexts: Vec<crate::features::chat_retrieval::ExpandedChatContext>,
    chat_targets: Vec<crate::features::first_comment::render::ChatLinkTarget>,
}

async fn process_post_comment_job<R: PipelineCommentRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
    mode: PreparationMode,
) -> Result<JobOutcome, CommentFailure> {
    let render_config = state
        .config
        .first_comment_render_config(job.discussion_chat_id, job.source_channel_id);
    let input = match mode {
        PreparationMode::Postgres => {
            collect_postgres_comment_context(bot, state, repo, job).await?
        }
        #[cfg(all(test, feature = "turso-ops"))]
        PreparationMode::StagedNoContext => {
            collect_staged_comment_context(bot, state, repo, job).await?
        }
    };
    prepare_comment_from_context(bot, state, repo, job, input, mode, render_config).await
}

async fn download_comment_image(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    job: &PostCommentJob,
    config: &Config,
) -> Result<Option<String>, CommentFailure> {
    match tokio::time::timeout(
        std::time::Duration::from_secs(60),
        download_photo_base64(bot, job.image_file_id.as_deref(), config),
    )
    .await
    {
        Err(_) => Err(CommentFailure::new(
            CommentErrorKind::ImageUnavailable,
            "image_download_timeout",
            "image download timed out".to_string(),
        )),
        Ok(result) => result.map_err(|err| {
            CommentFailure::new(
                CommentErrorKind::ImageUnavailable,
                "image_download",
                format!("{err:#}"),
            )
        }),
    }
}

async fn collect_postgres_comment_context<R: CommentDeliveryRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
) -> Result<CommentPreparation, CommentFailure> {
    let pool = state.require_postgres_pool().map_err(|error| {
        CommentFailure::new(
            CommentErrorKind::Configuration,
            "comment_context_backend",
            error,
        )
    })?;
    let config = &state.config;
    let image_base64 = download_comment_image(bot, job, config).await?;
    let chat_member_count = get_chat_member_count(bot, job.discussion_chat_id).await;
    let memory_notes = load_relevant_memory_notes(
        pool,
        config,
        job.discussion_chat_id,
        job.source_channel_id,
        &job.cleaned_post_text,
    )
    .await
    .map_err(|err| {
        CommentFailure::new(
            CommentErrorKind::Transient,
            "memory_notes",
            format!("{err:#}"),
        )
    })?;
    let recent_comments =
        load_recent_bot_comments(repo, job.discussion_chat_id, job.source_channel_id)
            .await
            .map_err(|err| {
                CommentFailure::new(
                    CommentErrorKind::Transient,
                    "recent_comments",
                    format!("{err:#}"),
                )
            })?;
    let search_context = run_search(config, &job.cleaned_post_text, &memory_notes).await;
    if let Err(err) = insert_search_run(pool, job.id, &search_context).await {
        tracing::warn!(%err, "failed to save search run");
    }
    let mut chat_candidates = Vec::new();
    let mut expanded_chat_contexts = Vec::new();
    if let Some(plan) = search_context.plan.as_ref() {
        match crate::features::chat_retrieval::run_shadow_retrieval(
            pool,
            config,
            job.discussion_chat_id,
            plan,
        )
        .await
        {
            Ok(candidates) => {
                chat_candidates = candidates.clone();
                if let Err(err) = save_chat_retrieval_candidates(pool, job.id, &candidates).await {
                    tracing::warn!(%err, "failed to save chat retrieval shadow run");
                }
                match crate::features::chat_retrieval::expand_shadow_contexts(
                    pool,
                    job.discussion_chat_id,
                    &candidates,
                )
                .await
                {
                    Ok(contexts) => {
                        if let Err(err) = save_expanded_chat_contexts(pool, job.id, &contexts).await
                        {
                            tracing::warn!(%err, "failed to save expanded chat contexts");
                        }
                        expanded_chat_contexts = contexts;
                    }
                    Err(err) => tracing::warn!(%err, "failed to expand chat retrieval contexts"),
                }
            }
            Err(err) => tracing::warn!(%err, "chat retrieval shadow run failed"),
        }
    }
    let evidence_candidates = chat_candidates
        .iter()
        .filter(|candidate| {
            config.chat_retrieval_evidence_enabled
                && candidate.total_score >= config.chat_retrieval_evidence_min_score
        })
        .collect::<Vec<_>>();
    let chat_candidate_ids = evidence_candidates
        .iter()
        .map(|candidate| candidate.message_id)
        .collect::<Vec<_>>();
    let chat_targets = crate::features::first_comment::repo::load_chat_link_targets(
        pool,
        job.discussion_chat_id,
        &chat_candidate_ids,
    )
    .await
    .map_err(|err| {
        CommentFailure::new(
            CommentErrorKind::Transient,
            "chat_link_targets",
            format!("{err:#}"),
        )
    })?;
    Ok(CommentPreparation {
        image_base64,
        chat_member_count,
        memory_notes,
        recent_comments,
        search_context,
        chat_candidates,
        expanded_chat_contexts,
        chat_targets,
    })
}

#[cfg(all(test, feature = "turso-ops"))]
async fn collect_staged_comment_context<R: PipelineCommentRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
) -> Result<CommentPreparation, CommentFailure> {
    let config = &state.config;
    // Do not silently fake any context or write search evidence to the PG
    // shadow while selecting the staged native queue. Model and Telegram
    // endpoints are supplied by the offline test harness only.
    if config.search_enabled
        || config.rag_enabled
        || config.chat_retrieval_evidence_enabled
        || config.chat_retrieval_shadow_enabled
        || config.chat_retrieval_embeddings_enabled
        || owner_preview_chat(config).is_some()
        || !config.chat_allows(job.discussion_chat_id, |chat| chat.ingest)
        || config
            .first_comment_route(job.discussion_chat_id, job.source_channel_id)
            .is_none()
    {
        return Err(CommentFailure::new(
            CommentErrorKind::Configuration,
            "staged_context",
            "unsupported staged first-comment context or route",
        ));
    }
    let image_base64 = download_comment_image(bot, job, config).await?;
    let chat_member_count = get_chat_member_count(bot, job.discussion_chat_id).await;
    let recent_comments =
        load_recent_bot_comments(repo, job.discussion_chat_id, job.source_channel_id)
            .await
            .map_err(|err| {
                CommentFailure::new(
                    CommentErrorKind::Transient,
                    "recent_comments",
                    format!("{err:#}"),
                )
            })?;
    let search_context = run_search(config, &job.cleaned_post_text, &[]).await;
    if let Err(err) = repo.record_staged_search(job, &search_context).await {
        tracing::warn!(%err, "failed to save search run");
    }
    Ok(CommentPreparation {
        image_base64,
        chat_member_count,
        memory_notes: Vec::new(),
        recent_comments,
        search_context,
        chat_candidates: Vec::new(),
        expanded_chat_contexts: Vec::new(),
        chat_targets: Vec::new(),
    })
}

async fn prepare_comment_from_context<R: PipelineCommentRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    _repo: &R,
    job: &PostCommentJob,
    input: CommentPreparation,
    mode: PreparationMode,
    render_config: Config,
) -> Result<JobOutcome, CommentFailure> {
    let config = &state.config;
    let CommentPreparation {
        image_base64,
        chat_member_count,
        memory_notes,
        recent_comments,
        search_context,
        chat_candidates,
        expanded_chat_contexts,
        chat_targets,
    } = input;
    let topic_comments = Vec::new();
    let directives = CommentDirectives::for_post(job.source_message_id, Some(&search_context));
    let evidence_candidates = chat_candidates
        .iter()
        .filter(|candidate| {
            config.chat_retrieval_evidence_enabled
                && candidate.total_score >= config.chat_retrieval_evidence_min_score
        })
        .collect::<Vec<_>>();
    let chat_candidate_ids = evidence_candidates
        .iter()
        .map(|candidate| candidate.message_id)
        .collect::<Vec<_>>();
    let chat_evidence = if config.chat_retrieval_evidence_enabled {
        evidence_candidates
            .iter()
            .filter_map(|candidate| {
                chat_targets
                    .iter()
                    .find(|target| target.message_id == candidate.message_id)
                    .map(|target| {
                        let context = expanded_chat_contexts
                            .iter()
                            .find(|context| context.anchor_message_id == candidate.message_id);
                        ChatEvidence {
                            candidate,
                            author_name: &target.author_name,
                            context,
                        }
                    })
            })
            .collect::<Vec<_>>()
    } else {
        Default::default()
    };
    let prompt = build_llm_prompt_parts_with_chat_evidence(FirstCommentPromptInput {
        post_text: &job.cleaned_post_text,
        chat_member_count,
        memory_notes: &memory_notes,
        recent_comments: &recent_comments,
        topic_comments: &topic_comments,
        search_context: config.search_enabled.then_some(&search_context),
        directives,
        chat_evidence: &chat_evidence,
    });
    let validation_results = search_context.results.clone();
    let source_link_available = directives.source_link_available();
    let source_policy = render_config.clone();
    let allowed_chat_message_ids = if config.chat_retrieval_evidence_enabled {
        chat_candidate_ids.clone()
    } else {
        Vec::new()
    };
    let validator = move |value: &str| {
        validate_first_comment_draft_with_search_policy_and_chat(
            value,
            &validation_results,
            source_link_available,
            &source_policy,
            &allowed_chat_message_ids,
        )
    };
    let generation = generate_text_checked(
        config,
        GenerateTextOptions {
            route: "first_comment",
            system_prompt: Some(&prompt.system),
            prompt: &prompt.user,
            image_base64: image_base64.as_deref(),
            temperature: config.llm_temperature,
            num_predict: config.llm_max_tokens,
            output_validator: Some(&validator),
            structured_output: Some(crate::llm::types::StructuredOutput {
                name: "first_comment_draft",
                schema: first_comment_output_schema(),
            }),
        },
    )
    .await
    .map_err(|error| {
        let error_kind = CommentErrorKind::from_llm_error(&error);
        // Безопасно: транспорт уже смаппен в LlmTransportError без тел
        // ответов и секретов, validator отдаёт только причину проверки.
        CommentFailure::new(error_kind, "llm_generation", format!("{error:#}"))
    })?;
    let draft = parse_first_comment_draft(&generation.content).map_err(|err| {
        CommentFailure::new(
            CommentErrorKind::InvalidInput,
            "draft_parse",
            format!("{err:#}"),
        )
    })?;
    if draft
        .used_chat_message_ids
        .iter()
        .any(|id| !chat_candidate_ids.contains(id))
    {
        return Err(CommentFailure::new(
            CommentErrorKind::InvalidInput,
            "chat_evidence_ids",
            "used_chat_message_ids do not match confirmed retrieval context",
        ));
    }
    let chat_targets = chat_targets
        .into_iter()
        .filter(|target| {
            config.chat_retrieval_evidence_enabled
                && draft.used_chat_message_ids.contains(&target.message_id)
        })
        .collect::<Vec<_>>();
    let evidence_rejection_reason = if !config.chat_retrieval_evidence_enabled {
        Some("evidence_disabled")
    } else if evidence_candidates.is_empty() {
        Some("no_high_confidence_candidate")
    } else if draft.used_chat_message_ids.is_empty() {
        Some("model_declined_evidence")
    } else {
        None
    };
    match mode {
        PreparationMode::Postgres => {
            let pool = state.require_postgres_pool().map_err(|error| {
                CommentFailure::new(
                    CommentErrorKind::Configuration,
                    "comment_evidence_backend",
                    error,
                )
            })?;
            if let Err(err) = save_chat_evidence_outcome(
                pool,
                job.id,
                &draft.used_chat_message_ids,
                evidence_rejection_reason,
            )
            .await
            {
                tracing::warn!(%err,"failed to save chat evidence outcome");
            }
        }
        #[cfg(all(test, feature = "turso-ops"))]
        PreparationMode::StagedNoContext => {
            if let Err(err) = _repo
                .record_staged_evidence_disabled(
                    job,
                    &draft.used_chat_message_ids,
                    evidence_rejection_reason,
                )
                .await
            {
                tracing::warn!(%err, "failed to save chat evidence outcome");
            }
        }
    }
    let used_search_result_id = draft.used_search_result_id.map(|id| id as i32);
    let prompt_for_log = prompt.compact_for_log();
    let emoji_fallback = resolve_comment_emoji_fallback(bot, &draft.comment, config).await;
    let final_html =
        crate::features::first_comment::render::build_comment_html_with_context_and_emoji_fallback(
            &draft.comment,
            &render_config,
            &search_context.results,
            &chat_targets,
            emoji_fallback.as_deref(),
        );
    ensure_comment_html(&final_html, &draft.comment).map_err(|err| {
        CommentFailure::new(CommentErrorKind::InvalidInput, "render", format!("{err:#}"))
    })?;

    Ok(JobOutcome::Prepared(Box::new(CompletedComment {
        generation,
        draft,
        prompt_for_log,
        final_html,
        search_context,
        used_search_result_id,
    })))
}

async fn resolve_comment_emoji_fallback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    comment: &str,
    config: &Config,
) -> Option<String> {
    let requested = crate::features::first_comment::render::pick_comment_emoji(comment, config)?;
    let requested_id = teloxide::types::CustomEmojiId(requested.to_owned());
    let report = crate::telegram::custom_emoji::resolve_custom_emoji_fallbacks(
        bot,
        std::slice::from_ref(&requested_id),
    )
    .await;
    match report.outcomes.get(&requested_id) {
        Some(crate::telegram::custom_emoji::CustomEmojiLookupOutcome::Resolved(fallback)) => {
            Some(fallback.clone())
        }
        Some(crate::telegram::custom_emoji::CustomEmojiLookupOutcome::TransientFailure)
        | Some(crate::telegram::custom_emoji::CustomEmojiLookupOutcome::Busy) => {
            tracing::debug!("custom emoji metadata lookup was deferred or transiently unavailable");
            None
        }
        Some(crate::telegram::custom_emoji::CustomEmojiLookupOutcome::ConfirmedMissing) | None => {
            None
        }
    }
}

async fn deliver_prepared_post_comment<R: CommentDeliveryRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
    completed: Box<CompletedComment>,
) -> anyhow::Result<JobOutcome> {
    if begin_post_comment_delivery(repo, job).await? == CasResult::LeaseLost {
        return Ok(JobOutcome::LeaseLost);
    }

    let port = BotTelegramSendPort::new(bot);
    let sent = match port
        .send_html_reply(
            ChatId(job.discussion_chat_id),
            MessageId(job.discussion_message_id),
            completed.final_html.clone(),
        )
        .await
    {
        DeliveryEffect::Confirmed(sent) => sent,
        effect => return handle_post_comment_delivery_effect(repo, job, effect).await,
    };

    let archived = crate::telegram::archive::committed().await;
    let Some(receipt) = ArchivedCommentReceipt::from_confirmed_message(repo, job, &sent, archived)
    else {
        tracing::error!(
            job_id = job.id,
            message_id = sent.id.0,
            "confirmed comment needs archive or addressability reconciliation, suppressing redelivery"
        );
        let Ok(Ok(applied)) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            mark_post_comment_delivery_unknown(repo, job),
        )
        .await
        else {
            tracing::error!(
                job_id = job.id,
                "could not mark uncertain delivery, leaving sending lease for reconciliation"
            );
            return Ok(JobOutcome::LeaseLost);
        };
        return Ok(if applied == CasResult::Applied {
            JobOutcome::Completed
        } else {
            JobOutcome::LeaseLost
        });
    };
    finalize_completed_post_comment_job(bot, state, repo, job, completed, &receipt, sent.id.0).await
}

async fn handle_post_comment_delivery_effect(
    repo: &impl CommentDeliveryRepository,
    job: &PostCommentJob,
    effect: DeliveryEffect<teloxide::types::Message>,
) -> anyhow::Result<JobOutcome> {
    let failure =
        comment_send_failure(effect).expect("confirmed Telegram sends are finalized separately");
    match failure {
        SendFailure::Confirmed {
            error_kind,
            retry_after_seconds,
        } => {
            let result = if job.operator_retry_only {
                mark_operator_retry_post_comment_terminal_failed(repo, job, error_kind).await?
            } else {
                mark_post_comment_send_rejected(repo, job, error_kind, retry_after_seconds).await?
            };
            if result == CasResult::Applied {
                Ok(JobOutcome::Failed(CommentFailure::new(
                    error_kind,
                    "telegram_delivery",
                    format!("{error_kind:?} retry_after_seconds={retry_after_seconds:?}"),
                )))
            } else {
                Ok(JobOutcome::LeaseLost)
            }
        }
        SendFailure::DeliveryUnknown => {
            let Ok(Ok(result)) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                mark_post_comment_delivery_unknown(repo, job),
            )
            .await
            else {
                tracing::error!(
                    job_id = job.id,
                    "could not mark uncertain delivery, leaving sending lease for reconciliation"
                );
                return Ok(JobOutcome::LeaseLost);
            };
            if result == CasResult::Applied {
                tracing::warn!(job_id = job.id, "post comment delivery outcome is unknown");
                Ok(JobOutcome::Completed)
            } else {
                Ok(JobOutcome::LeaseLost)
            }
        }
    }
}

fn comment_send_failure<T>(effect: DeliveryEffect<T>) -> Option<SendFailure> {
    Some(match effect {
        DeliveryEffect::Unknown(_) => SendFailure::DeliveryUnknown,
        DeliveryEffect::NotAttempted(failure) | DeliveryEffect::Rejected(failure) => {
            let error_kind = match failure.kind {
                DeliveryErrorKind::InvalidInput | DeliveryErrorKind::PayloadRejected => {
                    CommentErrorKind::InvalidInput
                }
                DeliveryErrorKind::Configuration => CommentErrorKind::Configuration,
                DeliveryErrorKind::RateLimited => CommentErrorKind::RateLimited,
                DeliveryErrorKind::TelegramRejected | DeliveryErrorKind::Transport => {
                    CommentErrorKind::Transient
                }
            };
            SendFailure::Confirmed {
                error_kind,
                retry_after_seconds: failure.retry_after_seconds,
            }
        }
        DeliveryEffect::Confirmed(_) => return None,
    })
}

async fn finalize_completed_post_comment_job<R: CommentDeliveryRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    job: &PostCommentJob,
    completed: Box<CompletedComment>,
    receipt: &ArchivedCommentReceipt<'_, R>,
    bot_comment_message_id: i32,
) -> anyhow::Result<JobOutcome> {
    let attempts = serde_json::to_value(&completed.generation.attempts)?;
    let history_used_search_result = completed
        .draft
        .used_search_result_id
        .and_then(|id| completed.search_context.results.get(id.saturating_sub(1)))
        .map(serde_json::to_value)
        .transpose()?;
    let result = finalize_archived_post_comment_sent(
        repo,
        job,
        receipt,
        FinalizePostCommentSent {
            bot_comment_message_id,
            generation: LlmGenerationInsert {
                job_id: job.id,
                provider: &completed.generation.provider,
                model: &completed.generation.model,
                prompt: &completed.prompt_for_log,
                image_used: completed.generation.image_used,
                response: &completed.draft.comment,
                final_html: &completed.final_html,
                attempts: &attempts,
                used_search_result_id: completed.used_search_result_id,
                used_chat_message_ids: &completed.draft.used_chat_message_ids,
            },
            history_used_search_result: history_used_search_result.as_ref(),
            source_channel_id: job.source_channel_id,
            source_message_id: job.source_message_id,
            cleaned_post_text: &job.cleaned_post_text,
            bot_comment: &completed.draft.comment,
        },
    )
    .await?;
    if result == CasResult::LeaseLost {
        return Ok(JobOutcome::LeaseLost);
    }

    if let Some(owner_id) = owner_preview_chat(&state.config) {
        send_owner_preview(
            bot,
            owner_id,
            &completed.final_html,
            MessageId(job.source_message_id),
            &completed.search_context,
            completed.used_search_result_id,
        )
        .await;
    }

    Ok(JobOutcome::Completed)
}

fn ensure_comment_html(final_html: &str, _raw_response: &str) -> anyhow::Result<()> {
    if final_html.trim().is_empty() {
        anyhow::bail!("empty rendered comment from LLM response");
    }

    Ok(())
}

fn owner_preview_chat(config: &Config) -> Option<i64> {
    config
        .send_owner_preview
        .then_some(config.owner_telegram_id)?
}

fn render_search_summary(search_context: &SearchContext) -> String {
    match search_context.skipped_reason.as_deref() {
        Some(reason) => format!("search=skipped({reason}), {}ms", search_context.latency_ms),
        None => format!(
            "search={} queries, {} results, {}ms",
            search_context.queries.len(),
            search_context.results.len(),
            search_context.latency_ms
        ),
    }
}

async fn send_owner_preview(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    owner_id: i64,
    final_html: &str,
    source_message_id: MessageId,
    search_context: &SearchContext,
    used_search_result_id: Option<i32>,
) {
    let preview = format!(
        "Комментарий отправлен:\n\n{}\n\n<code>source_message_id={}</code>\n<code>used_search_result_id={}</code>\n<code>{}</code>",
        final_html,
        source_message_id.0,
        used_search_result_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "null".to_string()),
        render_search_summary(search_context)
    );

    if let Err(err) = send_html(bot, ChatId(owner_id), preview).await {
        tracing::warn!(%err, "failed to send owner preview");
    }
}

async fn get_chat_member_count(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: i64,
) -> Option<u32> {
    match bot.get_chat_member_count(ChatId(chat_id)).await {
        Ok(count) => Some(count),
        Err(err) => {
            tracing::warn!(%err, "failed to get chat member count");
            None
        }
    }
}

use crate::features::jobs::policy::WorkerPollPolicy;
use crate::features::jobs::worker::{
    PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker,
};

pub fn spawn_worker(
    supervisor: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
) -> anyhow::Result<()> {
    // Native no-context test delivery is not the full configured comment
    // worker. Do not silently register a PG fallback for it.
    state.require_postgres_pool()?;
    supervisor.spawn(WorkerId::FirstComment, move |shutdown| async move {
        run_poll_worker(
            WorkerSpec::new(WorkerId::FirstComment, WorkerPollPolicy::new(2, 2)),
            shutdown,
            || async {
                match process_next_post_comment_job(&bot, &state).await {
                    Ok(true) => PollOutcome::Processed,
                    Ok(false) => PollOutcome::Idle,
                    Err(_) => PollOutcome::Failed("claim_or_process_failed"),
                }
            },
        )
        .await;
    });
    Ok(())
}

#[cfg(test)]
mod delivery_tests {
    use super::*;
    use crate::telegram::delivery::{DeliveryEffect, DeliveryErrorKind, DeliveryFailure};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        thread,
    };
    use teloxide::types::ParseMode;

    #[test]
    fn comment_delivery_effects_preserve_safe_retry_certainty() {
        assert_eq!(
            comment_send_failure(DeliveryEffect::<()>::Unknown(DeliveryFailure {
                kind: DeliveryErrorKind::Transport,
                retry_after_seconds: None,
            })),
            Some(SendFailure::DeliveryUnknown)
        );
        assert_eq!(
            comment_send_failure(DeliveryEffect::<()>::Rejected(DeliveryFailure {
                kind: DeliveryErrorKind::RateLimited,
                retry_after_seconds: Some(35),
            })),
            Some(SendFailure::Confirmed {
                error_kind: CommentErrorKind::RateLimited,
                retry_after_seconds: Some(35),
            })
        );
        assert_eq!(
            comment_send_failure(DeliveryEffect::<()>::NotAttempted(DeliveryFailure {
                kind: DeliveryErrorKind::InvalidInput,
                retry_after_seconds: None,
            })),
            Some(SendFailure::Confirmed {
                error_kind: CommentErrorKind::InvalidInput,
                retry_after_seconds: None,
            })
        );
        assert_eq!(
            comment_send_failure(DeliveryEffect::<()>::Confirmed(())),
            None
        );
    }

    #[tokio::test]
    async fn owner_preview_uses_only_the_configured_private_destination() {
        const OWNER_ID: i64 = 47_321;
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake Telegram API");
        let address = listener.local_addr().expect("fake address must exist");
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept preview send");
            let mut reader = BufReader::new(stream.try_clone().expect("clone request stream"));
            let mut content_length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).expect("read Telegram header");
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse::<usize>().expect("valid body length");
                }
            }
            let mut body = vec![0; content_length];
            reader.read_exact(&mut body).expect("read preview request");
            let payload: serde_json::Value =
                serde_json::from_slice(&body).expect("Telegram request must be JSON");
            assert_eq!(payload["chat_id"], OWNER_ID);
            assert!(
                payload["text"]
                    .as_str()
                    .unwrap()
                    .contains("Комментарий отправлен")
            );
            assert!(
                payload["text"]
                    .as_str()
                    .unwrap()
                    .contains("source_message_id=99")
            );

            let result = serde_json::json!({
                "ok": true,
                "result": {
                    "message_id": 1,
                    "date": 1,
                    "chat": {"id": OWNER_ID, "type": "private"},
                    "text": payload["text"]
                }
            })
            .to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{result}", result.len())
                .expect("fake Telegram response must be writable");
            stream.flush().expect("fake Telegram response must flush");
        });
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{address}/").parse().expect("fake URL"))
            .parse_mode(ParseMode::Html);

        send_owner_preview(
            &bot,
            OWNER_ID,
            "<b>synthetic comment</b>",
            MessageId(99),
            &crate::features::search::types::SearchContext::skipped("disabled", 0),
            None,
        )
        .await;
        server.join().expect("fake Telegram server must finish");
    }
}

#[cfg(all(test, feature = "turso-ops"))]
#[path = "pipeline/runtime_tests.rs"]
mod runtime_tests;
