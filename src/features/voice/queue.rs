//! Repository-bound voice queue ingress and claim boundary.
//!
//! Acquiring work does not mean transcription or delivery succeeded. A claim
//! remains durable until a subsequent fenced transition or lease recovery.
//! In particular, this seam does not download media, invoke providers, send
//! Telegram requests, or grant authorization to enqueue for unfamiliar chats.
use super::repo::{VoiceJob, VoiceJobRepository};
use super::types::{VoiceEnqueueOutcome, VoiceMedia};

/// Queue operations sharing one explicitly chosen repository. Admission
/// policy remains with the caller; native repositories enforce their own
/// additional scope.
pub struct VoiceQueue<'a, R> {
    repo: &'a R,
}

/// Claimed work is bound to the repository which issued its lease. The
/// processing pipeline cannot accidentally advance the lease in a different
/// database. Dropping this value is NOT a successful job acknowledgement.
pub struct ClaimedVoiceJob<'a, R> {
    pub(crate) repo: &'a R,
    pub(crate) job: VoiceJob,
    pub(crate) media: VoiceMedia,
}

impl<R> ClaimedVoiceJob<'_, R> {
    pub fn job(&self) -> &VoiceJob {
        &self.job
    }
    pub fn media(&self) -> &VoiceMedia {
        &self.media
    }
}

/// A poll can recover uncertain deliveries and still have no claimable job.
pub struct VoicePoll<'a, R> {
    pub recovered_deliveries: u64,
    pub claim: Option<ClaimedVoiceJob<'a, R>>,
}

impl<'a, R: VoiceJobRepository> VoiceQueue<'a, R> {
    pub fn new(repo: &'a R) -> Self {
        Self { repo }
    }

    pub async fn enqueue(&self, media: &VoiceMedia) -> anyhow::Result<VoiceEnqueueOutcome> {
        match self.repo.enqueue_voice_job(media).await? {
            Some(job_id) => Ok(VoiceEnqueueOutcome::Enqueued { job_id }),
            None => {
                tracing::debug!(
                    chat_id = media.chat_id,
                    message_id = media.message_id,
                    "voice transcription job already exists; duplicate update was not enqueued"
                );
                Ok(VoiceEnqueueOutcome::AlreadyPresent)
            }
        }
    }

    pub async fn poll(&self) -> anyhow::Result<VoicePoll<'a, R>> {
        let recovered_deliveries = self.repo.recover_expired_voice_deliveries().await?;
        if recovered_deliveries > 0 {
            tracing::warn!(
                count = recovered_deliveries,
                "recovered expired voice delivery leases"
            );
        }
        let claim = match self.repo.claim_next_voice_job().await? {
            Some(job) => {
                let queue_latency_seconds = chrono::Utc::now()
                    .signed_duration_since(job.created_at)
                    .num_seconds()
                    .max(0);
                tracing::info!(
                    job_id = job.id,
                    queue_latency_seconds,
                    "claimed voice transcription job"
                );
                let media = job.media()?;
                Some(ClaimedVoiceJob {
                    repo: self.repo,
                    job,
                    media,
                })
            }
            None => None,
        };
        Ok(VoicePoll {
            recovered_deliveries,
            claim,
        })
    }
}
