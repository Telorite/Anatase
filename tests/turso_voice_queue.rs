#![cfg(all(feature = "voice", feature = "turso-ops"))]
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use tg_ai_bot_teloxide::features::voice::{
    cleanup::CleanupResult,
    queue::VoiceQueue,
    repo::embedded::{NATIVE_VOICE_INDEXES, NATIVE_VOICE_JOBS_DDL, TursoVoiceRepository},
    repo::*,
    types::{
        AsrSegment, AsrTranscript, CleanTranscript, TranscriptChapter, TranscriptRenderMode,
        VoiceEnqueueOutcome, VoiceMedia, VoiceMediaKind,
    },
};
const CHAT: i64 = -10;
const DENIED: i64 = -20;
const FLOOR: i64 = 100;
fn media(mid: i32) -> VoiceMedia {
    VoiceMedia {
        chat_id: CHAT,
        message_id: mid,
        user_id: Some(12),
        kind: VoiceMediaKind::Voice,
        file_id: format!("synthetic-file-{mid}"),
        file_unique_id: Some(format!("synthetic-unique-{mid}")),
        duration_sec: Some(23),
        file_size: Some(45),
        mime_type: Some("audio/ogg".into()),
    }
}
fn transcript() -> AsrTranscript {
    AsrTranscript {
        provider: "fixture".into(),
        model: "synthetic".into(),
        request_id: Some("request".into()),
        text: "Synthetic speech".into(),
        segments: vec![AsrSegment {
            start_sec: 0.0,
            end_sec: 1.0,
            text: "Synthetic".into(),
        }],
        raw_json: json!({"synthetic":true}),
    }
}
fn cleaned() -> CleanupResult {
    CleanupResult {
        provider: "fixture-clean".into(),
        model: "synthetic".into(),
        transcript: CleanTranscript {
            text: "Synthetic text".into(),
            mode: TranscriptRenderMode::Chapters,
            short_summary: None,
            chapters: vec![TranscriptChapter {
                title: "Chapter".into(),
                start_sec: 0.0,
                end_sec: Some(1.0),
                text: "Synthetic".into(),
            }],
        },
    }
}
#[derive(Debug)]
struct State {
    status: String,
    attempts: i32,
    failures: i32,
    next_delay: i64,
    lease: bool,
    file_id: String,
    progress: Option<i32>,
    error_kind: Option<String>,
    raw: Option<String>,
    raw_json: Option<Value>,
    segments: Option<Value>,
    alternatives: Option<Value>,
    cleaned: Option<String>,
    chapters: Option<Value>,
    final_html: Option<String>,
    full_id: Option<String>,
}
trait Harness {
    type Repo: VoiceJobRepository;
    fn repo(&self) -> &Self::Repo;
    async fn advance(&mut self, seconds: i64);
    async fn state(&mut self, id: i64) -> State;
    async fn overflow_claim(&mut self, id: i64);
    async fn remove_all_reopen(&mut self);
}
async fn exercise(h: &mut impl Harness) -> i64 {
    let VoiceEnqueueOutcome::Enqueued { job_id: first } =
        VoiceQueue::new(h.repo()).enqueue(&media(1)).await.unwrap()
    else {
        panic!("first voice event must enqueue")
    };
    assert!(first > FLOOR);
    let mut duplicate = media(1);
    duplicate.file_id = "replacement-not-allowed".into();
    assert_eq!(
        VoiceQueue::new(h.repo()).enqueue(&duplicate).await.unwrap(),
        VoiceEnqueueOutcome::AlreadyPresent
    );
    assert_eq!(h.state(first).await.file_id, "synthetic-file-1");
    let second = enqueue_voice_job(h.repo(), &media(2))
        .await
        .unwrap()
        .unwrap();
    assert!(second > first);

    let poll = VoiceQueue::new(h.repo()).poll().await.unwrap();
    assert_eq!(poll.recovered_deliveries, 0);
    let claim = poll.claim.unwrap();
    assert_eq!(claim.media().file_id, "synthetic-file-1");
    let job = claim.job().clone();
    assert_eq!((job.id, job.attempts, job.failure_count), (first, 1, 0));
    assert!(claim_voice_job(h.repo(), first).await.unwrap().is_none());
    assert!(h.repo().begin_voice_preview(&job).await.unwrap());
    assert!(save_progress_message(h.repo(), &job, 100).await.unwrap());
    assert!(
        mark_voice_job_phase(h.repo(), &job, VoiceJobPhase::Downloading)
            .await
            .unwrap()
    );
    assert!(!save_progress_message(h.repo(), &job, 101).await.unwrap());
    assert!(
        mark_voice_job_phase(h.repo(), &job, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    let asr = transcript();
    let alternatives = [asr.clone()];
    assert!(
        save_asr_result(h.repo(), &job, &asr, &alternatives)
            .await
            .unwrap()
    );
    let state = h.state(first).await;
    assert_eq!(state.progress, Some(100));
    assert_eq!(state.raw.as_deref(), Some(asr.text.as_str()));
    assert_eq!(state.raw_json, Some(asr.raw_json.clone()));
    assert_eq!(
        state.segments,
        Some(serde_json::to_value(&asr.segments).unwrap())
    );
    assert_eq!(
        state.alternatives,
        Some(serde_json::to_value(&alternatives).unwrap())
    );
    assert!(
        mark_voice_job_phase(h.repo(), &job, VoiceJobPhase::Cleaning)
            .await
            .unwrap()
    );
    assert!(
        !save_voice_result(h.repo(), &job, &cleaned(), "not yet", None)
            .await
            .unwrap()
    );

    // A crash consumes a claim sequence, not a retry ordinal.
    h.advance(601).await;
    let mut current = claim_voice_job(h.repo(), first).await.unwrap().unwrap();
    assert_eq!((current.attempts, current.failure_count), (2, 0));
    assert!(!save_progress_message(h.repo(), &job, 999).await.unwrap());
    assert!(
        !mark_voice_job_phase(h.repo(), &job, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert!(
        !save_asr_result(h.repo(), &job, &asr, &alternatives)
            .await
            .unwrap()
    );
    assert!(
        !save_voice_result(h.repo(), &job, &cleaned(), "stale", None)
            .await
            .unwrap()
    );
    assert_eq!(
        mark_voice_job_failed(h.repo(), &job, "old", "stale")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &job, "old", "stale")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(
        mark_voice_job_delivery_unknown(h.repo(), &job, "stale")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert!(
        !mark_voice_job_skipped(h.repo(), &job, "stale")
            .await
            .unwrap()
    );
    for (ordinal, delay) in [15, 30, 60, 300, 86400].into_iter().enumerate() {
        assert_eq!(current.failure_count, ordinal as i32);
        assert_eq!(
            mark_voice_job_retry_or_failed(h.repo(), &current, "provider", "synthetic error")
                .await
                .unwrap(),
            VoiceTransition::RetryScheduled
        );
        assert_eq!(
            mark_voice_job_retry_or_failed(h.repo(), &current, "duplicate", "same generation")
                .await
                .unwrap(),
            VoiceTransition::LeaseLost
        );
        let state = h.state(first).await;
        assert_eq!(
            (
                state.status.as_str(),
                state.failures,
                state.next_delay,
                state.lease
            ),
            ("retry_wait", ordinal as i32 + 1, delay, false)
        );
        assert!(claim_voice_job(h.repo(), first).await.unwrap().is_none());
        h.advance(delay + 1).await;
        current = claim_voice_job(h.repo(), first).await.unwrap().unwrap();
    }
    assert_eq!((current.attempts, current.failure_count), (7, 5));
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &current, "provider", "terminal")
            .await
            .unwrap(),
        VoiceTransition::TerminalFailed
    );
    assert_eq!(h.state(first).await.status, "failed");
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &current, "late", "terminal retry")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert!(
        !mark_voice_job_skipped(h.repo(), &current, "late")
            .await
            .unwrap()
    );

    assert!(claim_voice_job(h.repo(), first).await.unwrap().is_none());

    // Once Telegram send begins, expiry means unknown, not another claim.
    let uncertain = claim_next_voice_job(h.repo()).await.unwrap().unwrap();
    assert_eq!(uncertain.id, second);
    assert!(
        mark_voice_job_phase(h.repo(), &uncertain, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    h.advance(601).await;
    assert!(claim_voice_job(h.repo(), second).await.unwrap().is_none());
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 1);
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 0);
    let state = h.state(second).await;
    assert_eq!(
        (
            state.status.as_str(),
            state.error_kind.as_deref(),
            state.lease
        ),
        ("delivery_unknown", Some("delivery_unknown"), false)
    );
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &uncertain, "network", "ambiguous")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(
        mark_voice_job_failed(h.repo(), &uncertain, "network", "ambiguous")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert!(
        !save_voice_result(h.repo(), &uncertain, &cleaned(), "late", None)
            .await
            .unwrap()
    );
    assert!(claim_voice_job(h.repo(), second).await.unwrap().is_none());

    let third = enqueue_voice_job(h.repo(), &media(3))
        .await
        .unwrap()
        .unwrap();
    let (a, b) = tokio::join!(
        claim_voice_job(h.repo(), third),
        claim_voice_job(h.repo(), third)
    );
    let jobs = [a.unwrap(), b.unwrap()];
    assert_eq!(jobs.iter().filter(|j| j.is_some()).count(), 1);
    let done = jobs.into_iter().flatten().next().unwrap();
    assert!(h.repo().begin_voice_preview(&done).await.unwrap());
    assert!(save_progress_message(h.repo(), &done, 101).await.unwrap());
    assert!(
        mark_voice_job_phase(h.repo(), &done, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    assert!(
        save_asr_result(h.repo(), &done, &asr, &alternatives)
            .await
            .unwrap()
    );
    assert!(
        mark_voice_job_phase(h.repo(), &done, VoiceJobPhase::Cleaning)
            .await
            .unwrap()
    );
    assert!(
        mark_voice_job_phase(h.repo(), &done, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    let cleanup = cleaned();
    assert!(
        save_voice_result(
            h.repo(),
            &done,
            &cleanup,
            "<b>Synthetic</b>",
            Some("final-file")
        )
        .await
        .unwrap()
    );
    assert!(
        !save_voice_result(h.repo(), &done, &cleanup, "duplicate", None)
            .await
            .unwrap()
    );
    let state = h.state(third).await;
    assert_eq!(
        (
            state.status.as_str(),
            state.lease,
            state.cleaned.as_deref(),
            state.final_html.as_deref(),
            state.full_id.as_deref()
        ),
        (
            "sent",
            false,
            Some(cleanup.transcript.text.as_str()),
            Some("<b>Synthetic</b>"),
            Some("final-file")
        )
    );
    assert_eq!(
        state.chapters,
        Some(serde_json::to_value(&cleanup.transcript.chapters).unwrap())
    );
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &done, "old", "late")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert!(
        !mark_voice_job_skipped(h.repo(), &done, "late")
            .await
            .unwrap()
    );
    assert_eq!(h.state(third).await.status, "sent");
    let fourth = enqueue_voice_job(h.repo(), &media(4))
        .await
        .unwrap()
        .unwrap();
    let skipped = claim_voice_job(h.repo(), fourth).await.unwrap().unwrap();
    assert!(
        mark_voice_job_phase(h.repo(), &skipped, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    assert!(
        mark_voice_job_skipped(h.repo(), &skipped, "no speech")
            .await
            .unwrap()
    );
    let state = h.state(fourth).await;
    assert_eq!(
        (
            state.status.as_str(),
            state.error_kind.as_deref(),
            state.lease
        ),
        ("skipped", Some("no_speech"), false)
    );

    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &skipped, "late", "duplicate")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(h.state(fourth).await.status, "skipped");
    let fifth = enqueue_voice_job(h.repo(), &media(5))
        .await
        .unwrap()
        .unwrap();
    let explicit_unknown = claim_voice_job(h.repo(), fifth).await.unwrap().unwrap();
    assert!(
        mark_voice_job_phase(h.repo(), &explicit_unknown, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert!(
        !mark_voice_job_phase(h.repo(), &explicit_unknown, VoiceJobPhase::Downloading)
            .await
            .unwrap()
    );
    assert_eq!(h.state(fifth).await.status, "delivering");
    assert_eq!(
        mark_voice_job_delivery_unknown(h.repo(), &explicit_unknown, "ambiguous")
            .await
            .unwrap(),
        VoiceTransition::DeliveryUnknown
    );
    assert!(claim_next_voice_job(h.repo()).await.unwrap().is_none());

    // Terminal uncertainty is one-way even for same-generation late
    // callbacks. This is the regression for the source path characterized
    // by the preceding migration-only fixture revision.
    assert!(
        !mark_voice_job_skipped(h.repo(), &explicit_unknown, "late direct call")
            .await
            .unwrap()
    );
    assert_eq!(h.state(fifth).await.status, "delivery_unknown");
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &explicit_unknown, "late", "direct retry")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(
        mark_voice_job_failed(h.repo(), &explicit_unknown, "late", "direct failure")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    h.advance(16).await;
    assert!(claim_voice_job(h.repo(), fifth).await.unwrap().is_none());

    // A confirmed not-delivered response may still enter the normal
    // retry path from delivering. The guard blocks ambiguity relabels,
    // not the pipeline's intentional known-failure recovery.
    let safe_id = enqueue_voice_job(h.repo(), &media(9))
        .await
        .unwrap()
        .unwrap();
    let safe = claim_voice_job(h.repo(), safe_id).await.unwrap().unwrap();
    assert!(
        mark_voice_job_phase(h.repo(), &safe, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &safe, "known_failure", "confirmed not delivered")
            .await
            .unwrap(),
        VoiceTransition::RetryScheduled
    );
    h.advance(16).await;
    let retry = claim_voice_job(h.repo(), safe_id).await.unwrap().unwrap();
    assert_eq!((retry.attempts, retry.failure_count), (2, 1));
    assert_eq!(
        mark_voice_job_failed(h.repo(), &retry, "terminal", "finish fixture")
            .await
            .unwrap(),
        VoiceTransition::TerminalFailed
    );
    assert_eq!(
        mark_voice_job_failed(h.repo(), &retry, "duplicate", "same generation")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(h.state(safe_id).await.failures, 2);

    // Existing no-speech preview path is an edit to a known message, not
    // a new delivery. Archive failure must leave the active job retryable
    // without burning failure budget or pretending the terminal edit was
    // archived. Characterize the old impossible DeliveryUnknown transition
    // from Transcribing, and the expected exact lease recovery behavior.
    let no_speech_id = enqueue_voice_job(h.repo(), &media(10))
        .await
        .unwrap()
        .unwrap();
    let no_speech = VoiceQueue::new(h.repo())
        .poll()
        .await
        .unwrap()
        .claim
        .unwrap()
        .job()
        .clone();
    assert_eq!(no_speech.id, no_speech_id);
    assert!(h.repo().begin_voice_preview(&no_speech).await.unwrap());
    assert!(
        save_progress_message(h.repo(), &no_speech, 2010)
            .await
            .unwrap()
    );
    assert!(
        mark_voice_job_phase(h.repo(), &no_speech, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    let mut empty = transcript();
    empty.text.clear();
    empty.segments.clear();
    assert!(
        save_asr_result(h.repo(), &no_speech, &empty, &[])
            .await
            .unwrap()
    );
    // Old pipeline classification tries to record unknown delivery here. It
    // cannot succeed because no new send was initiated (not Delivering).
    assert_eq!(
        mark_voice_job_delivery_unknown(h.repo(), &no_speech, "archive missing")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    let unchanged = h.state(no_speech_id).await;
    assert_eq!(
        (
            unchanged.status.as_str(),
            unchanged.failures,
            unchanged.lease,
            unchanged.progress
        ),
        ("transcribing", 0, true, Some(2010))
    );
    assert!(
        VoiceQueue::new(h.repo())
            .poll()
            .await
            .unwrap()
            .claim
            .is_none()
    );
    h.advance(601).await;
    let recovered = VoiceQueue::new(h.repo()).poll().await.unwrap();
    assert_eq!(recovered.recovered_deliveries, 0);
    let retry = recovered.claim.unwrap().job().clone();
    assert_eq!(
        (
            retry.id,
            retry.attempts,
            retry.failure_count,
            retry.progress_message_id
        ),
        (no_speech_id, 2, 0, Some(2010))
    );
    assert!(
        !mark_voice_job_skipped(h.repo(), &no_speech, "stale no-speech completion")
            .await
            .unwrap()
    );
    // A subsequently archived idempotent edit may go terminal, never before.
    assert!(
        mark_voice_job_phase(h.repo(), &retry, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    assert!(
        mark_voice_job_skipped(h.repo(), &retry, "no speech")
            .await
            .unwrap()
    );
    assert_eq!(h.state(no_speech_id).await.status, "skipped");
    assert!(
        VoiceQueue::new(h.repo())
            .poll()
            .await
            .unwrap()
            .claim
            .is_none()
    );

    // Distinct durable preview phase: no send before begin, and no
    // generic terminal/phase operation can bypass its certainty fence.
    let id = enqueue_voice_job(h.repo(), &media(50))
        .await
        .unwrap()
        .unwrap();
    let preview = claim_voice_job(h.repo(), id).await.unwrap().unwrap();
    assert!(
        !save_progress_message(h.repo(), &preview, 900)
            .await
            .unwrap()
    );
    assert!(h.repo().begin_voice_preview(&preview).await.unwrap());
    assert!(!h.repo().begin_voice_preview(&preview).await.unwrap());
    assert_eq!(h.state(id).await.status, "preview_sending");
    assert!(!save_progress_message(h.repo(), &preview, 0).await.unwrap());
    assert!(!save_progress_message(h.repo(), &preview, -1).await.unwrap());
    assert!(
        !mark_voice_job_phase(h.repo(), &preview, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert_eq!(
        mark_voice_job_retry_or_failed(h.repo(), &preview, "wrong", "wrong")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    assert_eq!(
        mark_voice_job_delivery_unknown(h.repo(), &preview, "wrong")
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    let mut wrong_message = preview.clone();
    wrong_message.message_id += 1;
    assert!(
        !save_progress_message(h.repo(), &wrong_message, 900)
            .await
            .unwrap()
    );
    assert_eq!(
        h.repo()
            .resolve_voice_preview_failure(&wrong_message, VoicePreviewFailure::Unknown)
            .await
            .unwrap(),
        VoiceTransition::LeaseLost
    );
    h.advance(601).await;
    assert!(claim_voice_job(h.repo(), id).await.unwrap().is_none());
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 1);
    let unknown = h.state(id).await;
    assert_eq!(
        (
            unknown.status.as_str(),
            unknown.error_kind.as_deref(),
            unknown.failures,
            unknown.progress,
            unknown.lease
        ),
        (
            "delivery_unknown",
            Some("preview_delivery_unknown"),
            0,
            None,
            false
        )
    );
    assert!(
        !save_progress_message(h.repo(), &preview, 900)
            .await
            .unwrap()
    );
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 0);
    assert!(claim_voice_job(h.repo(), id).await.unwrap().is_none());

    let id = enqueue_voice_job(h.repo(), &media(51))
        .await
        .unwrap()
        .unwrap();
    let rejected = claim_voice_job(h.repo(), id).await.unwrap().unwrap();
    assert!(h.repo().begin_voice_preview(&rejected).await.unwrap());
    assert_eq!(
        h.repo()
            .resolve_voice_preview_failure(
                &rejected,
                VoicePreviewFailure::KnownRejected {
                    retry_after_seconds: Some(900)
                }
            )
            .await
            .unwrap(),
        VoiceTransition::RetryScheduled
    );
    let retry = h.state(id).await;
    assert_eq!(
        (
            retry.status.as_str(),
            retry.error_kind.as_deref(),
            retry.failures,
            retry.next_delay,
            retry.lease
        ),
        ("retry_wait", Some("preview_rejected"), 1, 900, false)
    );
    assert!(claim_voice_job(h.repo(), id).await.unwrap().is_none());
    h.advance(901).await;
    let current = claim_voice_job(h.repo(), id).await.unwrap().unwrap();
    assert_eq!(current.attempts, rejected.attempts + 1);
    assert!(!h.repo().begin_voice_preview(&rejected).await.unwrap());
    assert!(h.repo().begin_voice_preview(&current).await.unwrap());
    // If the confirmed response wins the race before recovery, preserve
    // its actual ID and renew ownership; recovery cannot overwrite it.
    h.advance(601).await;
    assert!(
        save_progress_message(h.repo(), &current, 901)
            .await
            .unwrap()
    );
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 0);
    assert_eq!(h.state(id).await.progress, Some(901));
    assert!(
        !save_progress_message(h.repo(), &current, 902)
            .await
            .unwrap()
    );
    assert_eq!(
        mark_voice_job_failed(h.repo(), &current, "fixture", "fixture")
            .await
            .unwrap(),
        VoiceTransition::TerminalFailed
    );

    let id = enqueue_voice_job(h.repo(), &media(52))
        .await
        .unwrap()
        .unwrap();
    let unknown = claim_voice_job(h.repo(), id).await.unwrap().unwrap();
    assert!(h.repo().begin_voice_preview(&unknown).await.unwrap());
    assert_eq!(
        h.repo()
            .resolve_voice_preview_failure(&unknown, VoicePreviewFailure::Unknown)
            .await
            .unwrap(),
        VoiceTransition::DeliveryUnknown
    );
    assert!(claim_voice_job(h.repo(), id).await.unwrap().is_none());
    assert_eq!(
        h.state(id).await.error_kind.as_deref(),
        Some("preview_delivery_unknown")
    );

    let sixth = enqueue_voice_job(h.repo(), &media(6))
        .await
        .unwrap()
        .unwrap();
    h.overflow_claim(sixth).await;
    assert!(claim_voice_job(h.repo(), sixth).await.is_err());
    let rolled = h.state(sixth).await;
    assert_eq!(
        (rolled.status.as_str(), rolled.attempts, rolled.lease),
        ("pending", i32::MAX, false)
    );
    h.remove_all_reopen().await;
    let next = enqueue_voice_job(h.repo(), &media(7))
        .await
        .unwrap()
        .unwrap();
    assert!(
        next > sixth,
        "published IDs must not be reused after deletion/restart"
    );
    next
}
struct Pg {
    pool: sqlx::PgPool,
    url: String,
}
impl Harness for Pg {
    type Repo = sqlx::PgPool;
    fn repo(&self) -> &Self::Repo {
        &self.pool
    }
    async fn advance(&mut self, seconds: i64) {
        sqlx::query("UPDATE voice_transcription_jobs SET next_attempt_at=next_attempt_at-($1*interval '1 second'),
            lease_expires_at=lease_expires_at-($1*interval '1 second')").bind(seconds).execute(&self.pool).await.unwrap();
    }
    async fn state(&mut self, id: i64) -> State {
        use sqlx::Row;
        let r=sqlx::query("SELECT status,attempts,failure_count,EXTRACT(EPOCH FROM next_attempt_at-updated_at)::bigint AS delay,
            lease_expires_at IS NOT NULL AS lease,file_id,progress_message_id,error_kind,raw_transcript,raw_asr_json,
            segments_json,asr_alternatives_json,cleaned_text,chapters_json,final_html,full_text_file_id
            FROM voice_transcription_jobs WHERE id=$1").bind(id).fetch_one(&self.pool).await.unwrap();
        State {
            status: r.get(0),
            attempts: r.get(1),
            failures: r.get(2),
            next_delay: r.get(3),
            lease: r.get(4),
            file_id: r.get(5),
            progress: r.get(6),
            error_kind: r.get(7),
            raw: r.get(8),
            raw_json: r.get(9),
            segments: r.get(10),
            alternatives: r.get(11),
            cleaned: r.get(12),
            chapters: r.get(13),
            final_html: r.get(14),
            full_id: r.get(15),
        }
    }
    async fn overflow_claim(&mut self, id: i64) {
        sqlx::query("UPDATE voice_transcription_jobs SET attempts=$2 WHERE id=$1")
            .bind(id)
            .bind(i32::MAX)
            .execute(&self.pool)
            .await
            .unwrap();
    }
    async fn remove_all_reopen(&mut self) {
        sqlx::query("DELETE FROM voice_transcription_jobs")
            .execute(&self.pool)
            .await
            .unwrap();
        self.pool.close().await;
        self.pool = sqlx::PgPool::connect(&self.url).await.unwrap();
    }
}
#[tokio::test]
#[ignore = "run only against fresh disposable PostgreSQL poll_contract"]
async fn postgres_actual_voice_queue_lifecycle() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "poll_contract"
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.voice_transcription_jobs') IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    for migration in [
        include_str!("../migrations/20260701150000_voice_transcription_jobs.sql"),
        include_str!("../migrations/20260802100000_durable_voice_transcription_jobs.sql"),
        include_str!("../migrations/20260802130000_voice_delivery_certainty.sql"),
        include_str!("../migrations/20260906100000_voice_shadow_asr.sql"),
        include_str!("../migrations/20261213170000_voice_failure_count.sql"),
    ] {
        sqlx::raw_sql(migration).execute(&pool).await.unwrap();
    }
    // Insert old-schema states before migration. Never-claimed pending
    // and addressable in-flight jobs remain recoverable; all other
    // uncertain legacy previews are quarantined, not relabeled sent.
    sqlx::raw_sql("INSERT INTO voice_transcription_jobs(chat_id,message_id,file_id,media_kind,status,attempts,progress_message_id,processing_started_at,lease_expires_at)
      VALUES(-10,501,'old-pending','voice','pending',0,NULL,NULL,NULL),
        (-10,502,'old-processing','voice','processing',1,NULL,now(),now()+interval '1 minute'),
        (-10,503,'old-retry','voice','retry_wait',2,NULL,NULL,NULL),
        (-10,504,'old-addressable','voice','transcribing',1,5040,now(),now()+interval '1 minute'),
        (-10,505,'old-zero','voice','retry_wait',1,0,NULL,NULL),
        (-10,506,'old-terminal','voice','sent',1,NULL,NULL,NULL),
        (-10,507,'old-claimed-pending','voice','pending',1,NULL,NULL,NULL);").execute(&pool).await.unwrap();
    let mut migration = pool.begin().await.unwrap();
    sqlx::raw_sql(include_str!(
        "../migrations/20261222170000_voice_preview_delivery_fence.sql"
    ))
    .execute(&mut *migration)
    .await
    .unwrap();
    let states=sqlx::query_as::<_,(i32,String,Option<i32>,Option<String>,bool)>("SELECT message_id,status,progress_message_id,error_kind,lease_expires_at IS NOT NULL FROM voice_transcription_jobs ORDER BY message_id").fetch_all(&mut *migration).await.unwrap();
    assert_eq!(
        states,
        vec![
            (501, "pending".to_owned(), None, None, false),
            (
                502,
                "delivery_unknown".to_owned(),
                None,
                Some("legacy_preview_delivery_unknown".to_owned()),
                false
            ),
            (
                503,
                "delivery_unknown".to_owned(),
                None,
                Some("legacy_preview_delivery_unknown".to_owned()),
                false
            ),
            (504, "transcribing".to_owned(), Some(5040), None, true),
            (
                505,
                "delivery_unknown".to_owned(),
                Some(0),
                Some("legacy_preview_delivery_unknown".to_owned()),
                false
            ),
            (506, "sent".to_owned(), None, None, false),
            (
                507,
                "delivery_unknown".to_owned(),
                None,
                Some("legacy_preview_delivery_unknown".to_owned()),
                false
            ),
        ]
    );
    // Transaction rollback restores both old layout and rows, not partial
    // quarantine. Apply again after the rollback proof.
    migration.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT status FROM voice_transcription_jobs WHERE message_id=502"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "processing"
    );
    assert!(
        sqlx::query(
            "UPDATE voice_transcription_jobs SET status='preview_sending' WHERE message_id=502"
        )
        .execute(&pool)
        .await
        .is_err()
    );
    sqlx::raw_sql(include_str!(
        "../migrations/20261222170000_voice_preview_delivery_fence.sql"
    ))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("DELETE FROM voice_transcription_jobs")
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query_scalar::<_, i64>("SELECT setval('voice_transcription_jobs_id_seq',$1,true)")
        .bind(FLOOR)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut h = Pg { pool, url };
    exercise(&mut h).await;
}

struct Embedded {
    path: std::path::PathBuf,
    clock: Arc<AtomicI64>,
    repo: Option<TursoVoiceRepository>,
}
async fn open_db(path: &std::path::Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}
impl Embedded {
    async fn reopen(&mut self) {
        let clock = self.clock.clone();
        self.repo = Some(
            TursoVoiceRepository::open_with_clock(&self.path, &[CHAT], FLOOR, move || {
                DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap(),
        );
    }
    fn close(&mut self) {
        drop(self.repo.take());
    }
}
fn opt_json(row: &turso::Row, i: usize) -> Option<Value> {
    row.get::<Option<String>>(i)
        .unwrap()
        .map(|s| serde_json::from_str(&s).unwrap())
}
fn utc(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(&text.replacen(' ', "T", 1))
        .unwrap()
        .with_timezone(&Utc)
}
impl Harness for Embedded {
    type Repo = TursoVoiceRepository;
    fn repo(&self) -> &Self::Repo {
        self.repo.as_ref().unwrap()
    }
    async fn advance(&mut self, seconds: i64) {
        self.clock.fetch_add(seconds, Ordering::SeqCst);
    }
    async fn state(&mut self, id: i64) -> State {
        self.close();
        let db = open_db(&self.path).await;
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT status,attempts,failure_count,next_attempt_at,updated_at,lease_expires_at IS NOT NULL,
            file_id,progress_message_id,error_kind,raw_transcript,raw_asr_json,segments_json,asr_alternatives_json,
            cleaned_text,chapters_json,final_html,full_text_file_id FROM voice_transcription_jobs WHERE id=?1",turso::params![id]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let delay = utc(&row.get::<String>(3).unwrap())
            .signed_duration_since(utc(&row.get::<String>(4).unwrap()))
            .num_seconds();
        let state = State {
            status: row.get(0).unwrap(),
            attempts: i32::try_from(row.get::<i64>(1).unwrap()).unwrap(),
            failures: i32::try_from(row.get::<i64>(2).unwrap()).unwrap(),
            next_delay: delay,
            lease: row.get::<i64>(5).unwrap() != 0,
            file_id: row.get(6).unwrap(),
            progress: row
                .get::<Option<i64>>(7)
                .unwrap()
                .map(|i| i32::try_from(i).unwrap()),
            error_kind: row.get(8).unwrap(),
            raw: row.get(9).unwrap(),
            raw_json: opt_json(&row, 10),
            segments: opt_json(&row, 11),
            alternatives: opt_json(&row, 12),
            cleaned: row.get(13).unwrap(),
            chapters: opt_json(&row, 14),
            final_html: row.get(15).unwrap(),
            full_id: row.get(16).unwrap(),
        };
        drop(rows);
        drop(c);
        drop(db);
        self.reopen().await;
        state
    }
    async fn overflow_claim(&mut self, id: i64) {
        self.close();
        let db = open_db(&self.path).await;
        let c = db.connect().unwrap();
        c.execute(
            "UPDATE voice_transcription_jobs SET attempts=?2 WHERE id=?1",
            turso::params![id, i64::from(i32::MAX)],
        )
        .await
        .unwrap();
        drop(c);
        drop(db);
        self.reopen().await;
    }
    async fn remove_all_reopen(&mut self) {
        self.close();
        let db = open_db(&self.path).await;
        let c = db.connect().unwrap();
        c.execute("DELETE FROM voice_transcription_jobs", ())
            .await
            .unwrap();
        drop(c);
        drop(db);
        self.reopen().await;
    }
}
#[tokio::test]
async fn embedded_native_voice_queue_lifecycle_scope_floor_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("voice.db");
    {
        let db = open_db(&path).await;
        let c = db.connect().unwrap();
        c.execute(NATIVE_VOICE_JOBS_DDL, ()).await.unwrap();
        for index in NATIVE_VOICE_INDEXES {
            c.execute(index, ()).await.unwrap();
        }
        // Scope-excluded earlier pending and expired delivering jobs.
        c.execute("INSERT INTO voice_transcription_jobs(id,chat_id,message_id,file_id,media_kind,status,
            created_at,updated_at,next_attempt_at,lease_expires_at) VALUES
            (50,-20,1,'outside','voice','pending','2023-01-01 00:00:00+00:00','2023-01-01 00:00:00+00:00','2023-01-01 00:00:00+00:00',NULL),
            (51,-20,2,'outside','voice','delivering','2023-01-01 00:00:00+00:00','2023-01-01 00:00:00+00:00','2023-01-01 00:00:00+00:00','2023-01-01 00:00:00+00:00')",()).await.unwrap();
    }
    assert!(
        TursoVoiceRepository::open(&path, &[CHAT], FLOOR)
            .await
            .is_err(),
        "floor is not guessed from max row ID"
    );
    {
        let db = open_db(&path).await;
        let c = db.connect().unwrap();
        c.execute(
            "UPDATE sqlite_sequence SET seq=?1 WHERE name='voice_transcription_jobs'",
            turso::params![FLOOR],
        )
        .await
        .unwrap();
    }
    let mut h = Embedded {
        path,
        clock: Arc::new(AtomicI64::new(1700000100)),
        repo: None,
    };
    h.reopen().await;
    let mut denied = media(88);
    denied.chat_id = DENIED;
    assert!(enqueue_voice_job(h.repo(), &denied).await.is_err());
    assert!(claim_voice_job(h.repo(), 50).await.unwrap().is_none());
    assert_eq!(recover_expired_voice_deliveries(h.repo()).await.unwrap(), 0);
    assert_eq!(h.state(51).await.status, "delivering");
    let own_id = enqueue_voice_job(h.repo(), &media(99))
        .await
        .unwrap()
        .unwrap();
    let first_owner = claim_voice_job(h.repo(), own_id).await.unwrap().unwrap();
    // Exact deterministic lease boundary in the embedded engine: 599s
    // remains owned, equality at 600s permits one generation change.
    h.advance(599).await;
    assert!(claim_voice_job(h.repo(), own_id).await.unwrap().is_none());
    h.advance(1).await;
    let own = claim_voice_job(h.repo(), own_id).await.unwrap().unwrap();
    assert_eq!(own.attempts, first_owner.attempts + 1);
    assert!(
        !save_progress_message(h.repo(), &first_owner, 999)
            .await
            .unwrap()
    );

    let mut forged = own.clone();
    forged.id = 50;
    assert!(
        !mark_voice_job_phase(h.repo(), &forged, VoiceJobPhase::Transcribing)
            .await
            .unwrap()
    );
    assert_eq!(h.state(50).await.status, "pending");
    assert_eq!(
        mark_voice_job_failed(h.repo(), &own, "fixture", "stop")
            .await
            .unwrap(),
        VoiceTransition::TerminalFailed
    );
    exercise(&mut h).await;
}

#[tokio::test]
async fn embedded_rejects_generic_schema_and_unprepared_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let generic = dir.path().join("generic.db");
    {
        let db = open_db(&generic).await;
        let c = db.connect().unwrap();
        c.execute(
            &NATIVE_VOICE_JOBS_DDL.replace("PRIMARY KEY AUTOINCREMENT", "PRIMARY KEY"),
            (),
        )
        .await
        .unwrap();
    }
    assert!(
        TursoVoiceRepository::open(&generic, &[CHAT], 0)
            .await
            .is_err()
    );
    let missing = dir.path().join("unindexed.db");
    {
        let db = open_db(&missing).await;
        let c = db.connect().unwrap();
        c.execute(NATIVE_VOICE_JOBS_DDL, ()).await.unwrap();
    }
    assert!(
        TursoVoiceRepository::open(&missing, &[CHAT], 0)
            .await
            .is_err()
    );
}

/// Opt-in cross-stage gate: consume the migration agent's closed synthetic
/// PostgreSQL-export -> native Turso target, not a second hand-built database.
/// Copy its database and WAL before opening; the original is never writable
/// by this test. The snapshot JSONL independently supplies expected values.
#[tokio::test]
#[ignore = "requires immutable old native voice fixture copy"]
async fn old_migrated_voice_schema_is_not_accepted_by_v2_worker() {
    let source = std::path::PathBuf::from(
        std::env::var("ANATASE_MIGRATED_VOICE_FIXTURE").expect("synthetic v1 fixture directory"),
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("final-target.db");
    for name in ["final-target.db", "final-target.db-wal"] {
        std::fs::copy(source.join(name), temp.path().join(name)).unwrap();
    }
    assert!(
        TursoVoiceRepository::open(&path, &[-1004242], 10)
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires actual synthetic migration artifact; set ANATASE_MIGRATED_VOICE_FIXTURE"]
async fn actual_migrated_voice_job_lifecycle() {
    let source = std::path::PathBuf::from(
        std::env::var("ANATASE_MIGRATED_VOICE_V2_FIXTURE")
            .expect("synthetic voice v2 fixture directory"),
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("final-target.db");
    for name in ["final-target.db", "final-target.db-wal"] {
        std::fs::copy(source.join(name), temp.path().join(name)).unwrap();
    }
    let snapshot = std::fs::read_to_string(source.join("final.jsonl")).unwrap();
    let entries: Vec<Value> = snapshot
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(entries[0]["format"], "anatase-turso-snapshot-v2");
    assert_eq!(entries.len(), 8);
    let mut expected = std::collections::BTreeMap::new();
    for entry in &entries[1..] {
        assert_eq!(entry["table"], "voice_transcription_jobs");
        let fields = entry["values"].as_object().unwrap();
        let mut row = serde_json::Map::new();
        for (name, field) in fields {
            let val = match field["k"].as_str().unwrap() {
                "null" => Value::Null,
                "int" | "text" => field["v"].clone(),
                other => panic!("unexpected synthetic fixture field kind {other}"),
            };
            row.insert(name.clone(), val);
        }
        let id = row["id"].as_i64().unwrap();
        assert_eq!(row["chat_id"], -1004242);
        assert!(expected.insert(id, Value::Object(row)).is_none());
    }
    assert_eq!(
        expected.keys().copied().collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    assert_eq!(expected[&3]["status"], "delivery_unknown");
    assert_eq!(expected[&4]["status"], "sent");
    assert_eq!(expected[&5]["status"], "delivering");
    assert_eq!(expected[&6]["status"], "delivering");
    assert_eq!(expected[&7]["status"], "delivery_unknown");
    assert_eq!(
        expected[&7]["error_kind"],
        "legacy_preview_delivery_unknown"
    );
    async fn rows(path: &std::path::Path) -> std::collections::BTreeMap<i64, Value> {
        // Fixed SQL projection of the native schema; no SQL identifiers taken
        // from the fixture. JSON fields are compared as exact persisted text.
        let db = open_db(path).await;
        let conn = db.connect().unwrap();
        let mut rs = conn.query("SELECT id,json_object(
            'id',id,'chat_id',chat_id,'message_id',message_id,'user_id',user_id,
            'file_id',file_id,'file_unique_id',file_unique_id,'media_kind',media_kind,
            'duration_sec',duration_sec,'file_size',file_size,'mime_type',mime_type,
            'status',status,'error',error,'asr_provider',asr_provider,'asr_model',asr_model,
            'asr_request_id',asr_request_id,'cleanup_provider',cleanup_provider,'cleanup_model',cleanup_model,
            'raw_transcript',raw_transcript,'cleaned_text',cleaned_text,'render_mode',render_mode,
            'chapters_json',chapters_json,'segments_json',segments_json,'raw_asr_json',raw_asr_json,
            'final_html',final_html,'full_text_file_id',full_text_file_id,'created_at',created_at,
            'updated_at',updated_at,'attempts',attempts,'next_attempt_at',next_attempt_at,
            'processing_started_at',processing_started_at,'lease_expires_at',lease_expires_at,
            'error_kind',error_kind,'progress_message_id',progress_message_id,'asr_alternatives_json',asr_alternatives_json,
            'failure_count',failure_count) FROM voice_transcription_jobs ORDER BY id", ()).await.unwrap();
        let mut result = std::collections::BTreeMap::new();
        while let Some(row) = rs.next().await.unwrap() {
            assert!(
                result
                    .insert(
                        row.get(0).unwrap(),
                        serde_json::from_str(&row.get::<String>(1).unwrap()).unwrap()
                    )
                    .is_none()
            );
        }
        result
    }
    assert_eq!(
        rows(&path).await,
        expected,
        "all imported values must match independent snapshot"
    );
    let now = utc("2026-01-01 00:05:00+00:00");
    let open = || TursoVoiceRepository::open_with_clock(&path, &[-1004242], 10, move || now);
    let repo = open().await.unwrap();
    for id in [3, 4, 5, 6, 7] {
        assert!(
            claim_voice_job(&repo, id).await.unwrap().is_none(),
            "must not claim {id}"
        );
    }
    let first_poll = VoiceQueue::new(&repo).poll().await.unwrap();
    assert_eq!(first_poll.recovered_deliveries, 1);
    let first_claim = first_poll.claim.unwrap();
    assert_eq!(first_claim.media().file_id, "synthetic-pending");
    assert_eq!(first_claim.media().kind, VoiceMediaKind::Voice);
    let first = first_claim.job();
    assert_eq!(
        (
            first.id,
            first.message_id,
            first.attempts,
            first.failure_count,
            first.status
        ),
        (1, 101, 1, 0, VoiceJobStatus::Processing)
    );
    assert_eq!(first.file_id, "synthetic-pending");
    let second_poll = VoiceQueue::new(&repo).poll().await.unwrap();
    assert_eq!(second_poll.recovered_deliveries, 0);
    let second_claim = second_poll.claim.unwrap();
    assert_eq!(second_claim.media().kind, VoiceMediaKind::Audio);
    let second = second_claim.job();
    assert_eq!(
        (
            second.id,
            second.message_id,
            second.attempts,
            second.failure_count,
            second.status
        ),
        (2, 102, 3, 1, VoiceJobStatus::Processing)
    );
    assert_eq!(second.created_at, utc("2026-01-01 00:00:00.123456+00:00"));
    assert_eq!(second.progress_message_id, Some(1020));
    assert_eq!(second.file_id, "synthetic-processing");
    let idle = VoiceQueue::new(&repo).poll().await.unwrap();
    assert_eq!(idle.recovered_deliveries, 0);
    assert!(idle.claim.is_none());
    let mut new_media = media(111);
    new_media.chat_id = -1004242;
    let VoiceEnqueueOutcome::Enqueued { job_id: new_id } =
        VoiceQueue::new(&repo).enqueue(&new_media).await.unwrap()
    else {
        panic!("new media must enqueue")
    };
    assert!(
        new_id > 10,
        "new identity must follow captured PostgreSQL sequence, not MAX(id)"
    );
    assert_eq!(
        VoiceQueue::new(&repo).enqueue(&new_media).await.unwrap(),
        VoiceEnqueueOutcome::AlreadyPresent
    );
    drop(repo);
    let repo = open().await.unwrap();
    let poll = VoiceQueue::new(&repo).poll().await.unwrap();
    assert_eq!(poll.recovered_deliveries, 0);
    assert_eq!(poll.claim.unwrap().job().id, new_id);
    let idle = VoiceQueue::new(&repo).poll().await.unwrap();
    assert_eq!(idle.recovered_deliveries, 0);
    assert!(idle.claim.is_none());
    drop(repo);
    for id in [1, 2] {
        let changes = expected.get_mut(&id).unwrap().as_object_mut().unwrap();
        changes.insert("attempts".into(), json!(if id == 1 { 1 } else { 3 }));
        changes.insert("status".into(), json!("processing"));
        changes.insert(
            "processing_started_at".into(),
            json!("2026-01-01 00:05:00+00:00"),
        );
        changes.insert("updated_at".into(), json!("2026-01-01 00:05:00+00:00"));
        changes.insert(
            "lease_expires_at".into(),
            json!("2026-01-01 00:15:00+00:00"),
        );
    }
    let recovered = expected.get_mut(&5).unwrap().as_object_mut().unwrap();
    recovered.insert("status".into(), json!("delivery_unknown"));
    recovered.insert("error_kind".into(), json!("delivery_unknown"));
    recovered.insert(
        "error".into(),
        json!("delivery lease expired after Telegram send started"),
    );
    recovered.insert("processing_started_at".into(), Value::Null);
    recovered.insert("lease_expires_at".into(), Value::Null);
    recovered.insert("updated_at".into(), json!("2026-01-01 00:05:00+00:00"));
    let mut actual = rows(&path).await;
    let new = actual.remove(&new_id).unwrap();
    assert_eq!(new["status"], "processing");
    assert_eq!(new["attempts"], 1);
    assert_eq!(new["file_id"], new_media.file_id);
    assert_eq!(
        actual, expected,
        "every original row and value preserved except exact claimed/recovered transitions"
    );
}
