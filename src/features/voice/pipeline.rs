use teloxide::prelude::*;
use teloxide::types::{InputRichMessage, MessageId};

use crate::features::ingest::managed_chat_allows;
use crate::features::voice::asr::AsrExecution;
use crate::features::voice::cleanup::cleanup_transcript;
use crate::features::voice::download::{download_media_file, validate_media};
use crate::features::voice::queue::{ClaimedVoiceJob, VoiceQueue};
use crate::features::voice::render::{RenderedTranscript, render_transcript};
use crate::features::voice::repo::{
    VoiceJob, VoiceJobPhase, VoiceJobRepository, VoicePreviewFailure, VoiceTransition,
    mark_voice_job_delivery_unknown, mark_voice_job_failed, mark_voice_job_phase,
    mark_voice_job_retry_or_failed, mark_voice_job_skipped, save_asr_result, save_progress_message,
    save_voice_result,
};
use crate::features::voice::types::{AsrTranscript, VoiceEnqueueOutcome, VoiceMedia};
use crate::state::AppState;
use crate::telegram::delivery::{
    BotTelegramSendPort, DeliveryEffect, DeliveryErrorKind, TelegramSendPort,
    classify_request_result,
};
use crate::telegram::render::{normalize_rich_text, send_html_reply};

const NO_SPEECH_MESSAGE: &str = "В записи не нашёл распознаваемой речи — не буду додумывать текст.";

const NO_SPEECH_ARTIFACTS: &[&str] = &[
    "музыка",
    "тишина",
    "звуки музыки",
    "аплодисменты",
    "смех",
    "music",
    "silence",
    "background music",
    "субтитры сделал",
    "субтитры создавал",
    "редактор субтитров",
    "корректор субтитров",
    "продолжение следует",
    "спасибо за просмотр",
    "подписывайтесь на канал",
    "ставьте лайки",
];

pub async fn maybe_transcribe_voice(
    msg: &Message,
    state: &AppState,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    if state.archive_ingress.is_native() {
        #[cfg(feature = "turso-ops")]
        if let Some(repo) = state.staged_voice_repo()? {
            if !staged_voice_ingress_candidate(msg, state)? {
                return Ok(VoiceEnqueueOutcome::NotTriggered);
            }
            return maybe_transcribe_voice_with_repo(msg, state, repo).await;
        }
        anyhow::ensure!(
            !(voice_update_eligible(msg, state) && VoiceMedia::from_message(msg).is_some()),
            "native voice queue not bound"
        );
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    }
    maybe_transcribe_voice_with_repo(msg, state, state.require_postgres_pool()?).await
}
async fn maybe_transcribe_voice_with_repo(
    msg: &Message,
    state: &AppState,
    repo: &impl VoiceJobRepository,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    if !voice_update_eligible(msg, state) {
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    }

    enqueue_media_message(msg, repo).await
}

fn voice_update_eligible(msg: &Message, state: &AppState) -> bool {
    state.config.voice.enabled
        && state.config.voice.auto_transcribe
        && voice_chat_is_supported(msg, state)
        && !msg.from.as_ref().is_some_and(|user| user.is_bot)
        && !msg
            .text()
            .is_some_and(|text| text.trim_start().starts_with('/'))
        && !msg.is_automatic_forward()
}

#[cfg(feature = "turso-ops")]
pub(crate) fn staged_voice_ingress_candidate(
    msg: &Message,
    state: &AppState,
) -> anyhow::Result<bool> {
    if !state.archive_ingress.is_native()
        || !state.config.voice.enabled
        || !voice_chat_is_supported(msg, state)
        || msg.is_automatic_forward()
        || msg
            .text()
            .is_some_and(|text| text.trim_start().starts_with('/'))
        || VoiceMedia::from_message(msg).is_none()
        || msg.chat.is_private()
        || msg.id.0 <= 0
        || msg.edit_date().is_some()
        || msg.ephemeral_message_id.is_some()
        || !msg
            .from
            .as_ref()
            .is_some_and(|user| !user.is_bot && user.id.0 > 0 && i64::try_from(user.id.0).is_ok())
    {
        return Ok(false);
    }
    anyhow::ensure!(
        state.staged_voice_repo()?.is_some(),
        "native voice queue not bound"
    );
    Ok(true)
}

pub async fn transcribe_reply(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    command_message: &Message,
    state: &AppState,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    #[cfg(feature = "turso-ops")]
    if state.archive_ingress.is_native() {
        return transcribe_staged_reply(command_message, state).await;
    }
    anyhow::ensure!(
        !state.archive_ingress.is_native(),
        "manual native voice not compiled"
    );
    if !state.config.voice.enabled {
        send_voice_command_message(bot, command_message, "Расшифровка отключена.").await?;
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    }
    if !voice_chat_is_supported(command_message, state) {
        send_voice_command_message(bot, command_message, "В этом чате расшифровка недоступна.")
            .await?;
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    }

    let Some(reply) = command_message
        .reply_to_message()
        .filter(|reply| VoiceMedia::from_message(reply).is_some())
    else {
        send_voice_command_message(
            bot,
            command_message,
            "Ответь командой /transcribe на голосовое, аудиофайл или кружок.",
        )
        .await?;
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    };

    transcribe_media_message(reply, state).await
}

#[cfg(feature = "turso-ops")]
pub(crate) fn staged_manual_voice_command_actor(
    command: &Message,
    state: &AppState,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !state.config.voice.auto_transcribe
            && state.config.voice.enabled
            && !command.chat.is_private()
            && command.id.0 > 0
            && command.edit_date().is_none()
            && command.ephemeral_message_id.is_none()
            && command
                .from
                .as_ref()
                .is_some_and(|u| !u.is_bot && i64::try_from(u.id.0).is_ok_and(|id| id > 0))
            && voice_chat_is_supported(command, state),
        "unqualified native manual voice command"
    );
    anyhow::ensure!(
        state.staged_voice_repo()?.is_some(),
        "native voice queue not bound"
    );
    Ok(())
}
/// Explicit manual-only staged route: the original media must already
/// have a durable authoritative archive row; nested untrusted or stale
/// reply snapshots cannot create a new audio job.
#[cfg(feature = "turso-ops")]
async fn transcribe_staged_reply(
    command: &Message,
    state: &AppState,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    staged_manual_voice_command_actor(command, state)?;
    let repo = state
        .staged_voice_repo()?
        .ok_or_else(|| anyhow::anyhow!("native voice queue not bound"))?;
    let reply = command
        .reply_to_message()
        .ok_or_else(|| anyhow::anyhow!("native manual voice requires media reply"))?;
    anyhow::ensure!(
        reply.chat.id == command.chat.id && staged_voice_ingress_candidate(reply, state)?,
        "unqualified native manual voice reply"
    );
    let requested = VoiceMedia::from_message(reply)
        .ok_or_else(|| anyhow::anyhow!("native reply missing voice media"))?;
    anyhow::ensure!(
        crate::features::voice::asr::staged_media_supported(&state.config, &requested),
        "native Gemini manual reply requires qualified audio or video-note fallback"
    );
    let db = state
        .native_archive_database()
        .ok_or_else(|| anyhow::anyhow!("native archive not bound"))?;
    let conn = db.connect()?;
    let stored = read_staged_voice_source(&conn, &requested).await?;
    drop(conn);
    drop(db);
    enqueue_media_message(&stored, repo).await
}

/// Same authoritative archived reply check for ordinary manual enqueue and
/// the private transaction-linked selected receipt. No provider or wire call.
#[cfg(feature = "turso-ops")]
pub(crate) async fn read_staged_voice_source(
    conn: &turso::Connection,
    requested: &VoiceMedia,
) -> anyhow::Result<Message> {
    let mut rows=conn.query("SELECT raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL",turso::params![requested.chat_id,i64::from(requested.message_id)]).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("native reply source not archived"))?;
    let stored = crate::telegram::entities::deserialize_stored_message(serde_json::from_str(
        &row.get::<String>(0)?,
    )?)?;
    anyhow::ensure!(
        rows.next().await?.is_none()
            && VoiceMedia::from_message(&stored).as_ref() == Some(requested),
        "native reply source revision mismatch"
    );
    drop(rows);
    Ok(stored)
}
fn voice_chat_is_supported(msg: &Message, state: &AppState) -> bool {
    (msg.chat.is_private() && state.config.community.voice.private_enabled)
        || managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.voice)
}

async fn send_voice_command_message(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    message: &Message,
    text: &str,
) -> anyhow::Result<()> {
    send_html_reply(
        bot,
        message.chat.id,
        message.id,
        crate::telegram::render::escape_html(text),
    )
    .await?;
    Ok(())
}

async fn transcribe_media_message(
    msg: &Message,
    state: &AppState,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    enqueue_media_message(msg, state.require_postgres_pool()?).await
}

async fn enqueue_media_message(
    msg: &Message,
    repo: &impl VoiceJobRepository,
) -> anyhow::Result<VoiceEnqueueOutcome> {
    let Some(media) = VoiceMedia::from_message(msg) else {
        return Ok(VoiceEnqueueOutcome::NotTriggered);
    };

    VoiceQueue::new(repo).enqueue(&media).await
}

pub async fn process_next_voice_job(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
) -> anyhow::Result<bool> {
    process_next_selected_voice_job_with_execution(bot, state, &AsrExecution::Production).await
}
async fn process_next_selected_voice_job_with_execution(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    execution: &AsrExecution,
) -> anyhow::Result<bool> {
    if state.archive_ingress.is_native() {
        #[cfg(feature = "turso-ops")]
        if let Some(repo) = state.staged_voice_repo()? {
            return process_next_voice_job_with_execution(bot, state, repo, execution).await;
        }
        anyhow::bail!("native voice worker not bound");
    }
    process_next_voice_job_with_execution(bot, state, state.require_postgres_pool()?, execution)
        .await
}
async fn process_next_voice_job_with_execution<R: VoiceJobRepository>(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &R,
    execution: &AsrExecution,
) -> anyhow::Result<bool> {
    let Some(claim) = VoiceQueue::new(repo).poll().await?.claim else {
        return Ok(false);
    };
    crate::telegram::archive::scope(
        state,
        process_claimed_voice_job(bot, state, claim, execution),
    )
    .await?;
    Ok(true)
}

async fn process_claimed_voice_job(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    claim: ClaimedVoiceJob<'_, impl VoiceJobRepository>,
    execution: &AsrExecution,
) -> anyhow::Result<()> {
    let ClaimedVoiceJob { repo, job, media } = claim;
    if state.archive_ingress.is_native()
        && (!job.user_id.is_some_and(|id| id > 0)
            || job.message_id <= 0
            || job.progress_message_id.is_some_and(|id| id <= 0))
    {
        mark_voice_job_failed(
            repo,
            &job,
            "unsupported_native_voice_source",
            "native stage requires addressable public media and a positive author",
        )
        .await?;
        return Ok(());
    }
    #[cfg(feature = "turso-ops")]
    if state.archive_ingress.is_native()
        && !crate::features::voice::asr::staged_media_supported(&state.config, &media)
    {
        mark_voice_job_failed(
            repo,
            &job,
            "unsupported_native_voice_source",
            "native Gemini source or MIME fallback not qualified",
        )
        .await?;
        return Ok(());
    }
    if let Err(skip) = validate_media(&media, &state.config) {
        let Some(progress_message_id) = ensure_progress_message(bot, repo, &job).await? else {
            return Ok(());
        };
        // Send first, fence, then mark terminal: an unarchived edit must
        // not leave a terminal job hiding the archive gap. On fence
        // failure the job stays claimed and is retried after lease expiry
        // (the progress edit is idempotent).
        edit_transcription_message(
            bot,
            ChatId(media.chat_id),
            progress_message_id,
            &skip.user_message(),
        )
        .await?;
        if !crate::telegram::archive::committed().await {
            tracing::error!(
                job_id = job.id,
                "voice validation edit confirmed without archive commit; leaving for lease reclaim"
            );
            return Ok(());
        }
        let Ok(transition) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            mark_voice_job_failed(repo, &job, "validation_failed", &skip.user_message()),
        )
        .await
        else {
            tracing::error!(
                job_id = job.id,
                "could not record voice validation failure within budget; leaving for lease reclaim"
            );
            return Ok(());
        };
        if transition? == VoiceTransition::LeaseLost {
            tracing::warn!(job_id = job.id, "voice validation result lost its lease");
        }
        return Ok(());
    }

    let Some(progress_message_id) = ensure_progress_message(bot, repo, &job).await? else {
        return Ok(());
    };
    if let Err(failure) = process_voice_job(
        bot,
        state,
        repo,
        &job,
        &media,
        progress_message_id,
        execution,
    )
    .await
    {
        if matches!(failure, VoiceProcessingFailure::LeaseLost) {
            tracing::warn!(job_id = job.id, "voice transcription lease was lost");
            return Ok(());
        }
        if matches!(failure, VoiceProcessingFailure::Storage) {
            // Infrastructure failure while recording progress: do not
            // burn retry budget or mislabel the stage. The claimed job
            // is reclaimed after lease expiry and reprocessed.
            tracing::warn!(
                job_id = job.id,
                "voice job storage failure; leaving claimed for lease reclaim"
            );
            return Ok(());
        }
        if matches!(failure, VoiceProcessingFailure::DeliveryUnknown) {
            let Ok(result) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                mark_voice_job_delivery_unknown(
                    repo,
                    &job,
                    "Telegram delivery or DB finalization outcome is unknown",
                ),
            )
            .await
            else {
                tracing::error!(
                    job_id = job.id,
                    "uncertain voice delivery left for lease recovery"
                );
                return Ok(());
            };
            match result? {
                VoiceTransition::DeliveryUnknown => {
                    tracing::error!(
                        job_id = job.id,
                        "voice delivery outcome is unknown; automatic retry suppressed"
                    );
                }
                VoiceTransition::LeaseLost => {
                    tracing::warn!(
                        job_id = job.id,
                        "voice delivery-unknown transition lost its lease"
                    );
                }
                transition => {
                    tracing::error!(
                        job_id = job.id,
                        ?transition,
                        "unexpected voice delivery-unknown transition"
                    );
                }
            }
            return Ok(());
        }
        tracing::warn!(
            job_id = job.id,
            error_kind = failure.error_kind(),
            "voice transcription failed"
        );
        // Edit -> archive fence -> transition, same discipline as the
        // validation/no-speech paths: a terminal transition must never
        // precede the confirmed edit it describes. On fence failure the
        // job stays claimed and is retried after lease expiry (the edit
        // is idempotent, retry budget is not burned).
        if let Some(message) = failure.user_message() {
            edit_transcription_message(bot, ChatId(media.chat_id), progress_message_id, message)
                .await?;
            if !crate::telegram::archive::committed().await {
                tracing::error!(
                    job_id = job.id,
                    "voice failure edit confirmed without archive commit; leaving claimed for lease reclaim"
                );
                return Ok(());
            }
        }
        let Ok(transition) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let message = failure
                .user_message()
                .unwrap_or("voice transcription failed");
            if matches!(failure, VoiceProcessingFailure::UnsupportedProjection) {
                mark_voice_job_failed(repo, &job, failure.error_kind(), message).await
            } else {
                mark_voice_job_retry_or_failed(repo, &job, failure.error_kind(), message).await
            }
        })
        .await
        else {
            tracing::error!(
                job_id = job.id,
                "could not record voice failure within budget; leaving claimed for lease reclaim"
            );
            return Ok(());
        };
        if transition? == VoiceTransition::LeaseLost {
            tracing::warn!(job_id = job.id, "voice failure result lost its lease");
            return Ok(());
        }
    }
    Ok(())
}

async fn ensure_progress_message(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    repo: &impl VoiceJobRepository,
    job: &VoiceJob,
) -> anyhow::Result<Option<MessageId>> {
    if let Some(message_id) = job.progress_message_id {
        anyhow::ensure!(message_id > 0, "stored voice preview is not addressable");
        return Ok(Some(MessageId(message_id)));
    }
    // Durable boundary before the initial irreversible preview send.
    // Cancellation or a failed confirmation write leaves preview_sending;
    // recovery converts it to uncertainty instead of a replacement send.
    if !repo.begin_voice_preview(job).await? {
        return Ok(None);
    }
    let effect = classify_request_result(
        crate::telegram::service_messages::send_preview(
            bot,
            ChatId(job.chat_id),
            MessageId(job.message_id),
            "Расшифровка…",
        )
        .await,
    );
    let failure = match effect {
        DeliveryEffect::Confirmed(progress)
            if progress.id.0 > 0 && progress.chat.id.0 == job.chat_id =>
        {
            if !save_progress_message(repo, job, progress.id.0).await? {
                tracing::warn!(
                    job_id = job.id,
                    "voice preview acknowledgment lost its ownership"
                );
                return Ok(None);
            }
            return Ok(Some(progress.id));
        }
        DeliveryEffect::NotAttempted(failure) | DeliveryEffect::Rejected(failure) => {
            VoicePreviewFailure::KnownRejected {
                retry_after_seconds: failure.retry_after_seconds,
            }
        }
        DeliveryEffect::Confirmed(_) | DeliveryEffect::Unknown(_) => VoicePreviewFailure::Unknown,
    };
    let transition = repo.resolve_voice_preview_failure(job, failure).await?;
    tracing::warn!(
        job_id = job.id,
        ?failure,
        ?transition,
        "voice preview delivery not confirmed"
    );
    Ok(None)
}

#[derive(Clone, Copy)]
enum VoiceProcessingFailure {
    Download,
    Asr,
    Cleanup,
    UnsupportedProjection,
    DeliveryRejected,
    DeliveryUnknown,
    LeaseLost,
    // A DB error while recording progress/result is neither a stage
    // failure nor a delivery outcome: leave the job claimed for lease
    // reclaim instead of burning retry budget under a wrong error_kind.
    Storage,
}

impl VoiceProcessingFailure {
    fn error_kind(self) -> &'static str {
        match self {
            Self::Download => "download_failed",
            Self::Asr => "asr_failed",
            Self::Cleanup => "cleanup_failed",
            Self::UnsupportedProjection => "unsupported_native_voice_projection",
            Self::DeliveryRejected => "delivery_rejected",
            Self::DeliveryUnknown => "delivery_unknown",
            Self::LeaseLost => "lease_lost",
            Self::Storage => "storage_failed",
        }
    }

    fn user_message(self) -> Option<&'static str> {
        match self {
            Self::Download => Some("Не смог скачать запись из Telegram. Попробуйте ещё раз позже."),
            Self::Asr => Some(
                "Не смог расшифровать запись: сервис распознавания временно недоступен. Попробуйте позже.",
            ),
            Self::Cleanup => Some("Не смог подготовить расшифровку. Попробуйте позже."),
            Self::UnsupportedProjection => Some("Этот формат расшифровки пока недоступен."),
            Self::DeliveryRejected | Self::DeliveryUnknown => None,
            Self::LeaseLost | Self::Storage => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum VoiceDeliveryFailure {
    PayloadRejected,
    Rejected,
    Unknown,
}

fn classify_voice_delivery_effect<T>(effect: &DeliveryEffect<T>) -> VoiceDeliveryFailure {
    match effect {
        DeliveryEffect::NotAttempted(failure)
            if failure.kind == DeliveryErrorKind::InvalidInput =>
        {
            VoiceDeliveryFailure::PayloadRejected
        }
        DeliveryEffect::Rejected(failure) if failure.kind == DeliveryErrorKind::PayloadRejected => {
            VoiceDeliveryFailure::PayloadRejected
        }
        DeliveryEffect::NotAttempted(_) | DeliveryEffect::Rejected(_) => {
            VoiceDeliveryFailure::Rejected
        }
        DeliveryEffect::Unknown(_) => VoiceDeliveryFailure::Unknown,
        DeliveryEffect::Confirmed(_) => unreachable!("confirmed delivery has no failure"),
    }
}

impl From<VoiceDeliveryFailure> for VoiceProcessingFailure {
    fn from(failure: VoiceDeliveryFailure) -> Self {
        match failure {
            VoiceDeliveryFailure::PayloadRejected | VoiceDeliveryFailure::Rejected => {
                Self::DeliveryRejected
            }
            VoiceDeliveryFailure::Unknown => Self::DeliveryUnknown,
        }
    }
}

async fn process_voice_job(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
    repo: &impl VoiceJobRepository,
    job: &VoiceJob,
    media: &VoiceMedia,
    progress_message_id: MessageId,
    execution: &AsrExecution,
) -> Result<(), VoiceProcessingFailure> {
    mark_voice_job_phase(repo, job, VoiceJobPhase::Downloading)
        .await
        .map_err(|_| VoiceProcessingFailure::Storage)?
        .then_some(())
        .ok_or(VoiceProcessingFailure::LeaseLost)?;
    let (transcript, alternatives) = {
        let max_download_bytes = u64::from(state.config.voice.max_file_mb) * 1024 * 1024;
        // A stalled CDN trickle must not hold the single voice worker
        // forever; the job then retries through the normal failure path.
        let downloaded = tokio::time::timeout(
            std::time::Duration::from_secs(180),
            download_media_file(bot, media, max_download_bytes),
        )
        .await
        .map_err(|_| VoiceProcessingFailure::Download)?
        .map_err(|_| VoiceProcessingFailure::Download)?;
        tracing::info!(
            job_id = job.id,
            size = downloaded.size,
            media_kind = media.kind.as_str(),
            "downloaded media file for transcription"
        );

        mark_voice_job_phase(repo, job, VoiceJobPhase::Transcribing)
            .await
            .map_err(|_| VoiceProcessingFailure::Storage)?
            .then_some(())
            .ok_or(VoiceProcessingFailure::LeaseLost)?;
        execution
            .transcribe(
                &state.config,
                &downloaded.path,
                &downloaded.filename,
                downloaded.mime_type.as_deref(),
            )
            .await
            .map_err(|_| VoiceProcessingFailure::Asr)?
    };
    save_asr_result(repo, job, &transcript, &alternatives)
        .await
        .map_err(|_| VoiceProcessingFailure::Storage)?
        .then_some(())
        .ok_or(VoiceProcessingFailure::LeaseLost)?;
    if !transcript_has_speech(&transcript) {
        // Same fence discipline as the main delivery path: edit first,
        // verify the archive commit, only then go terminal.
        edit_transcription_message(
            bot,
            ChatId(media.chat_id),
            progress_message_id,
            NO_SPEECH_MESSAGE,
        )
        .await
        .map_err(|_| VoiceProcessingFailure::Cleanup)?;
        if !crate::telegram::archive::committed().await {
            tracing::error!("voice no-speech edit confirmed without archive commit");
            return Err(VoiceProcessingFailure::Storage);
        }
        mark_voice_job_skipped(repo, job, NO_SPEECH_MESSAGE)
            .await
            .map_err(|_| VoiceProcessingFailure::Storage)?
            .then_some(())
            .ok_or(VoiceProcessingFailure::LeaseLost)?;
        return Ok(());
    }

    mark_voice_job_phase(repo, job, VoiceJobPhase::Cleaning)
        .await
        .map_err(|_| VoiceProcessingFailure::Storage)?
        .then_some(())
        .ok_or(VoiceProcessingFailure::LeaseLost)?;
    let cleanup = cleanup_transcript(&state.config, &transcript, &alternatives)
        .await
        .map_err(|_| VoiceProcessingFailure::Cleanup)?;
    let rendered = render_transcript(&cleanup.transcript, &state.config);
    if state.archive_ingress.is_native()
        && !state.config.voice.send_full_file
        && !matches!(&rendered, RenderedTranscript::Message { .. })
    {
        return Err(VoiceProcessingFailure::UnsupportedProjection);
    }
    mark_voice_job_phase(repo, job, VoiceJobPhase::Delivering)
        .await
        .map_err(|_| VoiceProcessingFailure::Storage)?
        .then_some(())
        .ok_or(VoiceProcessingFailure::LeaseLost)?;
    let journal = TrackedDocumentDelivery { repo, job };
    let sent = send_rendered_transcript_tracked(
        bot,
        &BotTelegramSendPort::new(bot),
        ChatId(media.chat_id),
        MessageId(media.message_id),
        progress_message_id,
        &rendered,
        Some(&journal),
    )
    .await
    .map_err(VoiceProcessingFailure::from)?;
    if !sent.archive_checked && !crate::telegram::archive::committed().await {
        tracing::error!("voice delivery confirmed without archive commit");
        return Err(VoiceProcessingFailure::DeliveryUnknown);
    }
    let saved = save_voice_result(repo, job, &cleanup, &sent.html, sent.file_id.as_deref()).await;
    #[cfg(test)]
    crate::telegram::archive::probe::record(crate::telegram::archive::probe::Event::FinalSave(
        (&saved).into(),
    ));
    match saved {
        Ok(true) => {}
        Ok(false) | Err(_) => return Err(VoiceProcessingFailure::DeliveryUnknown),
    }

    Ok(())
}

fn transcript_has_speech(transcript: &AsrTranscript) -> bool {
    meaningful_asr_text(&transcript.text)
        || transcript
            .segments
            .iter()
            .any(|segment| meaningful_asr_text(&segment.text))
}

fn meaningful_asr_text(text: &str) -> bool {
    let normalized = normalize_asr_text(text);
    if normalized.chars().filter(|ch| ch.is_alphanumeric()).count() < 2 {
        return false;
    }

    !NO_SPEECH_ARTIFACTS
        .iter()
        .any(|artifact| no_speech_artifact_matches(&normalized, artifact))
}

fn no_speech_artifact_matches(normalized_text: &str, artifact: &str) -> bool {
    let artifact = normalize_asr_text(artifact);
    if artifact.split_whitespace().count() <= 1 {
        return normalized_text == artifact;
    }

    normalized_text == artifact || normalized_text.contains(&artifact)
}

fn normalize_asr_text(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .map(|ch| if ch.is_alphanumeric() { ch } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

struct SentRenderedTranscript {
    html: String,
    file_id: Option<String>,
    // Native archive::committed consumes the current batch acknowledgment.
    // A verified document receipt has already crossed its own fence.
    archive_checked: bool,
}
#[async_trait::async_trait]
trait DocumentDeliveryJournal: Sync {
    async fn begin(&self) -> anyhow::Result<bool>;
    async fn resolve(&self, outcome: super::repo::VoiceFileOutcome<'_>) -> anyhow::Result<bool>;
}
struct TrackedDocumentDelivery<'a, R: VoiceJobRepository> {
    repo: &'a R,
    job: &'a VoiceJob,
}
#[async_trait::async_trait]
impl<R: VoiceJobRepository> DocumentDeliveryJournal for TrackedDocumentDelivery<'_, R> {
    async fn begin(&self) -> anyhow::Result<bool> {
        self.repo.begin_voice_file(self.job).await
    }
    async fn resolve(&self, outcome: super::repo::VoiceFileOutcome<'_>) -> anyhow::Result<bool> {
        self.repo.resolve_voice_file(self.job, outcome).await
    }
}

async fn edit_transcription_message(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    chat_id: ChatId,
    message_id: MessageId,
    text: &str,
) -> ResponseResult<()> {
    crate::telegram::archive::public(chat_id, async {
        bot.edit_message_text(chat_id, message_id, text).await
    })
    .await?;
    Ok(())
}

#[cfg(test)]
async fn send_rendered_transcript(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    send_port: &impl TelegramSendPort,
    chat_id: ChatId,
    source_message_id: MessageId,
    progress_message_id: MessageId,
    rendered: &RenderedTranscript,
) -> Result<SentRenderedTranscript, VoiceDeliveryFailure> {
    send_rendered_transcript_tracked(
        bot,
        send_port,
        chat_id,
        source_message_id,
        progress_message_id,
        rendered,
        None,
    )
    .await
}
async fn send_rendered_transcript_tracked(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    send_port: &impl TelegramSendPort,
    chat_id: ChatId,
    source_message_id: MessageId,
    progress_message_id: MessageId,
    rendered: &RenderedTranscript,
    journal: Option<&dyn DocumentDeliveryJournal>,
) -> Result<SentRenderedTranscript, VoiceDeliveryFailure> {
    match rendered {
        RenderedTranscript::Message { html } => {
            edit_transcription_message(bot, chat_id, progress_message_id, html)
                .await
                .map_err(|error| {
                    classify_voice_delivery_effect(&classify_request_result::<()>(Err(error)))
                })?;
            Ok(SentRenderedTranscript {
                html: html.clone(),
                file_id: None,
                archive_checked: false,
            })
        }
        RenderedTranscript::RichMessage { html, fallback } => {
            edit_transcription_message(
                bot,
                chat_id,
                progress_message_id,
                "Расшифровка готова. Полный текст — следующим сообщением.",
            )
            .await
            .map_err(|error| {
                classify_voice_delivery_effect(&classify_request_result::<()>(Err(error)))
            })?;
            send_rich_transcript_with_fallback_tracked(
                bot,
                send_port,
                chat_id,
                source_message_id,
                progress_message_id,
                RichTranscriptFallback { html, fallback },
                journal,
            )
            .await
        }
        RenderedTranscript::MessageAndFile { .. } => {
            edit_transcription_message(
                bot,
                chat_id,
                progress_message_id,
                "Расшифровка готова. Полный текст — следующим сообщением.",
            )
            .await
            .map_err(|error| {
                classify_voice_delivery_effect(&classify_request_result::<()>(Err(error)))
            })?;
            send_regular_transcript(
                bot,
                send_port,
                chat_id,
                source_message_id,
                progress_message_id,
                rendered,
                journal,
            )
            .await
        }
    }
}

#[cfg(test)]
async fn send_rich_transcript_with_fallback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    send_port: &impl TelegramSendPort,
    chat_id: ChatId,
    source_message_id: MessageId,
    progress_message_id: MessageId,
    html: &str,
    fallback: &RenderedTranscript,
) -> Result<SentRenderedTranscript, VoiceDeliveryFailure> {
    send_rich_transcript_with_fallback_tracked(
        bot,
        send_port,
        chat_id,
        source_message_id,
        progress_message_id,
        RichTranscriptFallback { html, fallback },
        None,
    )
    .await
}
struct RichTranscriptFallback<'a> {
    html: &'a str,
    fallback: &'a RenderedTranscript,
}

async fn send_rich_transcript_with_fallback_tracked(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    send_port: &impl TelegramSendPort,
    chat_id: ChatId,
    source_message_id: MessageId,
    progress_message_id: MessageId,
    rich: RichTranscriptFallback<'_>,
    journal: Option<&dyn DocumentDeliveryJournal>,
) -> Result<SentRenderedTranscript, VoiceDeliveryFailure> {
    let RichTranscriptFallback { html, fallback } = rich;
    let effect = match normalize_rich_text(html.to_owned()) {
        Ok(bounded_html) => {
            let rich = InputRichMessage::html(bounded_html).skip_entity_detection(true);
            send_port
                .send_rich_message_reply(chat_id, source_message_id, rich)
                .await
        }
        Err(error) => classify_request_result::<Message>(Err(error)),
    };
    match effect {
        DeliveryEffect::Confirmed(_) => Ok(SentRenderedTranscript {
            html: html.to_owned(),
            file_id: None,
            archive_checked: false,
        }),
        effect => match classify_voice_delivery_effect(&effect) {
            VoiceDeliveryFailure::PayloadRejected => {
                send_regular_transcript(
                    bot,
                    send_port,
                    chat_id,
                    source_message_id,
                    progress_message_id,
                    fallback,
                    journal,
                )
                .await
            }
            VoiceDeliveryFailure::Rejected => Err(VoiceDeliveryFailure::Rejected),
            VoiceDeliveryFailure::Unknown => Err(VoiceDeliveryFailure::Unknown),
        },
    }
}

async fn send_regular_transcript(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    send_port: &impl TelegramSendPort,
    chat_id: ChatId,
    source_message_id: MessageId,
    progress_message_id: MessageId,
    rendered: &RenderedTranscript,
    journal: Option<&dyn DocumentDeliveryJournal>,
) -> Result<SentRenderedTranscript, VoiceDeliveryFailure> {
    match rendered {
        RenderedTranscript::Message { html } => {
            match send_port
                .send_html_reply(chat_id, source_message_id, html.clone())
                .await
            {
                DeliveryEffect::Confirmed(_) => {}
                effect => return Err(classify_voice_delivery_effect(&effect)),
            }
            Ok(SentRenderedTranscript {
                html: html.clone(),
                file_id: None,
                archive_checked: false,
            })
        }
        RenderedTranscript::MessageAndFile {
            html,
            filename,
            body,
        } => {
            match send_port
                .send_html_reply(chat_id, source_message_id, html.clone())
                .await
            {
                DeliveryEffect::Confirmed(ack) => {
                    if journal.is_some()
                        && (ack.id.0 <= 0
                            || ack.chat.id != chat_id
                            || !ack
                                .reply_to_message()
                                .is_some_and(|r| r.id == source_message_id && r.chat.id == chat_id))
                    {
                        return Err(VoiceDeliveryFailure::Unknown);
                    }
                }
                effect => return Err(classify_voice_delivery_effect(&effect)),
            }
            // Fallback text already reached Telegram. Even definite file
            // rejection must not restart this multi-effect delivery; begin
            // the document fence only after the prior archive receipt.
            if let Some(journal) = journal
                && (!crate::telegram::archive::committed().await
                    || !journal.begin().await.unwrap_or(false))
            {
                return Err(VoiceDeliveryFailure::Unknown);
            }
            let sent = send_port
                .send_document_reply(chat_id, source_message_id, filename.clone(), body.clone())
                .await;
            #[cfg(test)]
            crate::telegram::archive::probe::record(
                crate::telegram::archive::probe::Event::DocumentEffect(sent.certainty()),
            );
            let sent = match sent {
                DeliveryEffect::Confirmed(sent) => sent,
                effect => {
                    if let Some(journal) = journal {
                        let outcome = match effect {
                            DeliveryEffect::Rejected(_) | DeliveryEffect::NotAttempted(_) => {
                                super::repo::VoiceFileOutcome::Rejected
                            }
                            _ => super::repo::VoiceFileOutcome::Unknown,
                        };
                        let resolved = journal.resolve(outcome).await;
                        #[cfg(test)]
                        crate::telegram::archive::probe::record(
                            crate::telegram::archive::probe::Event::DocumentResolve {
                                certainty: if matches!(
                                    &effect,
                                    DeliveryEffect::Rejected(_) | DeliveryEffect::NotAttempted(_)
                                ) {
                                    crate::telegram::delivery::DeliveryCertainty::Rejected
                                } else {
                                    crate::telegram::delivery::DeliveryCertainty::Unknown
                                },
                                transition: (&resolved).into(),
                            },
                        );
                        if !resolved.unwrap_or(false) {
                            return Err(VoiceDeliveryFailure::Unknown);
                        }
                    }
                    tracing::warn!(
                        certainty = ?effect.certainty(),
                        chat_id = chat_id.0,
                        "full voice transcript file delivery failed after preview was delivered"
                    );
                    if edit_transcription_message(
                        bot,
                        chat_id,
                        progress_message_id,
                        "Не удалось отправить файл расшифровки. Предварительный текст уже отправлен; автоматическая повторная отправка остановлена, чтобы не дублировать сообщение.",
                    )
                    .await
                    .is_err()
                    {
                        tracing::warn!("failed to update voice transcription delivery status");
                    }
                    return Err(VoiceDeliveryFailure::Unknown);
                }
            };
            let file_id = sent.document().map(|document| document.file.id.to_string());
            if let Some(journal) = journal {
                let valid = sent.id.0 > 0
                    && sent.chat.id == chat_id
                    && sent
                        .reply_to_message()
                        .is_some_and(|r| r.id == source_message_id && r.chat.id == chat_id)
                    && sent
                        .document()
                        .is_some_and(|doc| doc.file_name.as_deref() == Some(filename.as_str()))
                    && file_id.as_ref().is_some_and(|id| !id.is_empty());
                let archived = valid && crate::telegram::archive::committed().await;
                #[cfg(test)]
                crate::telegram::archive::probe::record(
                    crate::telegram::archive::probe::Event::DocumentAck { valid, archived },
                );
                if !archived {
                    let resolved = journal
                        .resolve(super::repo::VoiceFileOutcome::Unknown)
                        .await;
                    #[cfg(test)]
                    crate::telegram::archive::probe::record(
                        crate::telegram::archive::probe::Event::DocumentResolve {
                            certainty: crate::telegram::delivery::DeliveryCertainty::Unknown,
                            transition: (&resolved).into(),
                        },
                    );
                    let _ = resolved;
                    return Err(VoiceDeliveryFailure::Unknown);
                }
                let resolved = journal
                    .resolve(super::repo::VoiceFileOutcome::Confirmed {
                        message_id: sent.id.0,
                        file_id: file_id.as_deref().unwrap(),
                    })
                    .await;
                #[cfg(test)]
                crate::telegram::archive::probe::record(
                    crate::telegram::archive::probe::Event::DocumentResolve {
                        certainty: crate::telegram::delivery::DeliveryCertainty::Confirmed,
                        transition: (&resolved).into(),
                    },
                );
                if !resolved.unwrap_or(false) {
                    return Err(VoiceDeliveryFailure::Unknown);
                }
            }
            Ok(SentRenderedTranscript {
                html: html.clone(),
                file_id,
                archive_checked: journal.is_some(),
            })
        }
        RenderedTranscript::RichMessage { .. } => Err(VoiceDeliveryFailure::Rejected),
    }
}

use crate::features::jobs::policy::VOICE_TRANSCRIPTION_POLL;
use crate::features::jobs::worker::{
    PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker,
};

pub fn spawn_transcription_worker(
    supervisor: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
) -> anyhow::Result<()> {
    spawn_transcription_worker_with_execution(supervisor, bot, state, AsrExecution::Production)
}

fn spawn_transcription_worker_with_execution(
    supervisor: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    execution: AsrExecution,
) -> anyhow::Result<()> {
    if !state.config.voice.enabled {
        return Ok(());
    }
    // Fail before registering a task against an incomplete selected backend.
    // The existing per-poll path still repeats the same binding checks.
    if state.archive_ingress.is_native() {
        #[cfg(feature = "turso-ops")]
        anyhow::ensure!(
            state.staged_voice_repo()?.is_some(),
            "native voice worker not bound"
        );
        #[cfg(not(feature = "turso-ops"))]
        anyhow::bail!("native voice worker not bound");
    } else {
        state.require_postgres_pool()?;
    }
    supervisor.spawn(WorkerId::VoiceTranscription, move |shutdown| async move {
        run_poll_worker(
            WorkerSpec::new(WorkerId::VoiceTranscription, VOICE_TRANSCRIPTION_POLL),
            shutdown,
            || async {
                match process_next_selected_voice_job_with_execution(&bot, &state, &execution).await
                {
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
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use super::*;
    use crate::features::voice::types::AsrSegment;
    use axum::{Router, body::Bytes, extract::State, routing::post};
    use sqlx::postgres::PgPoolOptions;
    use teloxide::{prelude::RequesterExt, types::ParseMode};

    type CapturedTelegramRequest = Arc<Mutex<Option<String>>>;

    struct FaultInjectingSendPort {
        outcomes: Mutex<VecDeque<DeliveryEffect<Message>>>,
        calls: Mutex<Vec<&'static str>>,
    }

    impl FaultInjectingSendPort {
        fn new(outcomes: impl IntoIterator<Item = DeliveryEffect<Message>>) -> Self {
            Self {
                outcomes: Mutex::new(outcomes.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn next(&self, name: &'static str) -> DeliveryEffect<Message> {
            self.calls.lock().unwrap().push(name);
            self.outcomes.lock().unwrap().pop_front().unwrap()
        }
    }

    #[async_trait::async_trait]
    impl TelegramSendPort for FaultInjectingSendPort {
        async fn send_html_reply(
            &self,
            _: ChatId,
            _: MessageId,
            _: String,
        ) -> DeliveryEffect<Message> {
            self.next("html")
        }

        async fn send_rich_message_reply(
            &self,
            _: ChatId,
            _: MessageId,
            _: InputRichMessage,
        ) -> DeliveryEffect<Message> {
            self.next("rich")
        }

        async fn send_document_reply(
            &self,
            _: ChatId,
            _: MessageId,
            _: String,
            _: String,
        ) -> DeliveryEffect<Message> {
            self.next("document")
        }
    }

    fn delivery_failure(kind: DeliveryErrorKind) -> crate::telegram::delivery::DeliveryFailure {
        crate::telegram::delivery::DeliveryFailure {
            kind,
            retry_after_seconds: None,
        }
    }

    fn sent_message() -> Message {
        serde_json::from_value(serde_json::json!({
            "message_id": 77,
            "date": 1_700_000_000,
            "chat": {"id": 10, "type": "private"},
            "text": "sent"
        }))
        .unwrap()
    }

    fn transcript(text: &str, segments: Vec<&str>) -> AsrTranscript {
        AsrTranscript {
            provider: "groq".to_string(),
            model: "whisper-large-v3-turbo".to_string(),
            request_id: None,
            text: text.to_string(),
            segments: segments
                .into_iter()
                .map(|text| AsrSegment {
                    start_sec: 0.0,
                    end_sec: 1.0,
                    text: text.to_string(),
                })
                .collect(),
            raw_json: serde_json::json!({}),
        }
    }

    #[test]
    fn empty_transcript_is_not_speech() {
        assert!(!transcript_has_speech(&transcript("   ", Vec::new())));
    }

    #[test]
    fn voice_delivery_classification_retries_only_confirmed_rejections() {
        assert_eq!(
            classify_voice_delivery_effect(&DeliveryEffect::<()>::Rejected(
                crate::telegram::delivery::DeliveryFailure {
                    kind: DeliveryErrorKind::RateLimited,
                    retry_after_seconds: Some(1),
                }
            )),
            VoiceDeliveryFailure::Rejected
        );
        assert_eq!(
            classify_voice_delivery_effect(&DeliveryEffect::<()>::Rejected(
                crate::telegram::delivery::DeliveryFailure {
                    kind: DeliveryErrorKind::PayloadRejected,
                    retry_after_seconds: None,
                }
            )),
            VoiceDeliveryFailure::PayloadRejected
        );
        assert_eq!(
            classify_voice_delivery_effect(&DeliveryEffect::<()>::Rejected(
                crate::telegram::delivery::DeliveryFailure {
                    kind: DeliveryErrorKind::TelegramRejected,
                    retry_after_seconds: None,
                }
            )),
            VoiceDeliveryFailure::Rejected
        );

        assert_eq!(
            classify_voice_delivery_effect(&DeliveryEffect::<()>::Unknown(
                crate::telegram::delivery::DeliveryFailure {
                    kind: DeliveryErrorKind::Transport,
                    retry_after_seconds: None,
                }
            )),
            VoiceDeliveryFailure::Unknown
        );
    }

    #[tokio::test]
    async fn unknown_rich_send_never_starts_a_second_message_fallback() {
        let port = FaultInjectingSendPort::new([DeliveryEffect::Unknown(delivery_failure(
            DeliveryErrorKind::Transport,
        ))]);
        let bot = Bot::new("123456:TEST_TOKEN").parse_mode(ParseMode::Html);
        let fallback = RenderedTranscript::Message {
            html: "safe fallback".to_owned(),
        };

        let result = send_rich_transcript_with_fallback(
            &bot,
            &port,
            ChatId(-100),
            MessageId(70),
            MessageId(71),
            "<p>full</p>",
            &fallback,
        )
        .await;

        assert!(matches!(result, Err(VoiceDeliveryFailure::Unknown)));
        assert_eq!(*port.calls.lock().unwrap(), ["rich"]);
    }

    #[tokio::test]
    async fn document_failure_after_confirmed_preview_is_unknown_without_redelivery() {
        let captured = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/{*path}", post(fake_telegram_edit))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake Telegram listener must bind");
        let address = listener.local_addr().expect("fake listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{address}/").parse().expect("mock URL"))
            .parse_mode(ParseMode::Html);
        let port = FaultInjectingSendPort::new([
            DeliveryEffect::Confirmed(sent_message()),
            DeliveryEffect::Unknown(delivery_failure(DeliveryErrorKind::Transport)),
        ]);

        let result = send_rendered_transcript(
            &bot,
            &port,
            ChatId(-1001),
            MessageId(11),
            MessageId(27),
            &RenderedTranscript::MessageAndFile {
                html: "preview already delivered".to_owned(),
                filename: "transcript.txt".to_owned(),
                body: "complete transcript".to_owned(),
            },
        )
        .await;
        server.abort();

        assert!(matches!(result, Err(VoiceDeliveryFailure::Unknown)));
        assert_eq!(*port.calls.lock().unwrap(), ["html", "document"]);
        assert!(
            captured.lock().unwrap().is_some(),
            "progress message was updated"
        );
    }

    #[tokio::test]
    #[ignore = "run against the disposable local test database"]
    async fn voice_partial_delivery_is_persisted_and_never_replayed_after_restart() {
        use crate::features::voice::repo::{
            VoiceJobPhase, VoiceTransition, claim_voice_job, enqueue_voice_job,
            mark_voice_job_delivery_unknown, mark_voice_job_phase,
        };
        use crate::features::voice::types::{VoiceMedia, VoiceMediaKind};

        let database_url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must point to the disposable test database");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await
            .expect("test PostgreSQL must be reachable");
        let suffix = chrono::Utc::now().timestamp_micros();
        let media = VoiceMedia {
            chat_id: -1001932061163,
            message_id: (suffix.rem_euclid(1_000_000_000) as i32).saturating_add(1_000_000_000),
            user_id: Some(suffix),
            kind: VoiceMediaKind::Voice,
            file_id: format!("partial-delivery-{suffix}"),
            file_unique_id: Some(format!("partial-delivery-unique-{suffix}")),
            duration_sec: Some(60),
            file_size: Some(1024),
            mime_type: Some("audio/ogg".to_owned()),
        };
        let job_id = enqueue_voice_job(&pool, &media)
            .await
            .expect("voice job must enqueue")
            .expect("new voice job must be returned");
        let job = claim_voice_job(&pool, job_id)
            .await
            .expect("voice claim must succeed")
            .expect("job must be claimed");
        assert!(
            mark_voice_job_phase(&pool, &job, VoiceJobPhase::Delivering)
                .await
                .expect("delivery phase must persist")
        );

        let captured = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/{*path}", post(fake_telegram_edit))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake Telegram listener must bind");
        let address = listener.local_addr().expect("mock listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{address}/").parse().expect("mock URL"))
            .parse_mode(ParseMode::Html);
        let port = FaultInjectingSendPort::new([
            DeliveryEffect::Confirmed(sent_message()),
            DeliveryEffect::Unknown(delivery_failure(DeliveryErrorKind::Transport)),
        ]);

        let delivery = send_rendered_transcript(
            &bot,
            &port,
            ChatId(media.chat_id),
            MessageId(media.message_id),
            MessageId(27),
            &RenderedTranscript::MessageAndFile {
                html: "confirmed preview".to_owned(),
                filename: "transcript.txt".to_owned(),
                body: "complete transcript".to_owned(),
            },
        )
        .await;
        server.abort();
        assert!(matches!(delivery, Err(VoiceDeliveryFailure::Unknown)));
        assert_eq!(*port.calls.lock().unwrap(), ["html", "document"]);
        assert!(captured.lock().unwrap().is_some());
        assert_eq!(
            mark_voice_job_delivery_unknown(&pool, &job, "ambiguous full transcript send")
                .await
                .expect("partial delivery state must persist"),
            VoiceTransition::DeliveryUnknown
        );
        pool.close().await;

        // A fresh pool models process restart and must not reclaim or duplicate
        // either the confirmed preview or the ambiguous full transcript send.
        let restarted_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await
            .expect("restarted test pool must connect");
        assert!(
            claim_voice_job(&restarted_pool, job_id)
                .await
                .expect("delivery_unknown job must remain queryable")
                .is_none()
        );
        assert_eq!(*port.calls.lock().unwrap(), ["html", "document"]);
        restarted_pool.close().await;
    }

    #[tokio::test]
    async fn confirmed_rich_payload_rejection_uses_one_html_fallback() {
        let port = FaultInjectingSendPort::new([
            DeliveryEffect::Rejected(delivery_failure(DeliveryErrorKind::PayloadRejected)),
            DeliveryEffect::Confirmed(sent_message()),
        ]);
        let bot = Bot::new("123456:TEST_TOKEN").parse_mode(ParseMode::Html);
        let fallback = RenderedTranscript::Message {
            html: "bounded fallback".to_owned(),
        };

        let result = send_rich_transcript_with_fallback(
            &bot,
            &port,
            ChatId(-100),
            MessageId(70),
            MessageId(71),
            "<p>full</p>",
            &fallback,
        )
        .await
        .unwrap();

        assert_eq!(result.html, "bounded fallback");
        assert_eq!(*port.calls.lock().unwrap(), ["rich", "html"]);
    }

    #[tokio::test]
    async fn oversized_rich_transcript_is_rejected_locally_before_port_send() {
        let port = FaultInjectingSendPort::new([DeliveryEffect::Confirmed(sent_message())]);
        let bot = Bot::new("123456:TEST_TOKEN").parse_mode(ParseMode::Html);
        let fallback = RenderedTranscript::Message {
            html: "bounded fallback".to_owned(),
        };

        let result = send_rich_transcript_with_fallback(
            &bot,
            &port,
            ChatId(-100),
            MessageId(70),
            MessageId(71),
            &"x".repeat(crate::telegram::render::TELEGRAM_RICH_TEXT_LIMIT + 1),
            &fallback,
        )
        .await
        .unwrap();

        assert_eq!(result.html, "bounded fallback");
        assert_eq!(*port.calls.lock().unwrap(), ["html"]);
    }

    #[test]
    fn common_no_speech_artifacts_are_not_speech() {
        assert!(!transcript_has_speech(&transcript("[музыка]", Vec::new())));
        assert!(!transcript_has_speech(&transcript(
            "Продолжение следует...",
            Vec::new()
        )));
        assert!(!transcript_has_speech(&transcript(
            "Субтитры сделал DimaTorzok",
            Vec::new()
        )));
    }

    #[test]
    fn real_short_words_are_speech() {
        assert!(transcript_has_speech(&transcript("да", Vec::new())));
        assert!(transcript_has_speech(&transcript("", vec!["нет"])))
    }

    #[test]
    fn one_word_artifacts_do_not_hide_real_speech() {
        assert!(transcript_has_speech(&transcript(
            "Музыка сегодня громкая",
            Vec::new()
        )));
    }

    async fn fake_telegram_edit(
        State(captured): State<CapturedTelegramRequest>,
        body: Bytes,
    ) -> axum::Json<serde_json::Value> {
        *captured.lock().expect("captured request lock") =
            Some(String::from_utf8_lossy(&body).into_owned());
        axum::Json(serde_json::json!({
            "ok": true,
            "result": {
                "message_id": 27,
                "date": 1,
                "chat": {"id": -1001, "type": "supergroup", "title": "Test"},
                "text": "<b>recognized words</b>"
            }
        }))
    }

    #[tokio::test]
    async fn transcript_delivery_uses_the_fake_telegram_api() {
        let captured = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/{*path}", post(fake_telegram_edit))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake Telegram listener must bind");
        let address = listener.local_addr().expect("fake listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{address}/").parse().expect("mock URL"))
            .parse_mode(teloxide::types::ParseMode::Html);

        let delivered = send_rendered_transcript(
            &bot,
            &FaultInjectingSendPort::new(std::iter::empty::<DeliveryEffect<Message>>()),
            ChatId(-1001),
            MessageId(11),
            MessageId(27),
            &RenderedTranscript::Message {
                html: "<b>recognized words</b>".to_owned(),
            },
        )
        .await
        .expect("fake Telegram API should accept the transcript edit");
        server.abort();

        assert_eq!(delivered.html, "<b>recognized words</b>");
        let payload = captured
            .lock()
            .expect("captured request lock")
            .take()
            .expect("transcript delivery should call Telegram");
        assert!(payload.contains("chat_id"), "Telegram request: {payload}");
        assert!(payload.contains("-1001"), "Telegram request: {payload}");
        assert!(
            payload.contains("message_id"),
            "Telegram request: {payload}"
        );
        assert!(payload.contains("27"), "Telegram request: {payload}");
        assert!(
            payload.contains("<b>recognized words</b>"),
            "Telegram request: {payload}"
        );
    }
}

#[cfg(test)]
#[path = "pipeline/runtime_tests.rs"]
mod runtime_tests;
#[cfg(all(test, feature = "turso-ops", feature = "search-turso", feature = "ask"))]
pub(crate) use runtime_tests::{
    CursedVoiceFixture, exercise_composed_voice, exercise_composed_voice_for_reverse,
    exercise_cursed_local_voice,
};
