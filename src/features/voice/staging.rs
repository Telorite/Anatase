//! Explicit staged voice selection. Production starts with the PG worker
//! and archive; no environment/default switch is introduced here.
use super::repo::embedded::TursoVoiceRepository;
use crate::{
    config::Config,
    db::{
        inbox::{InboxStore, TursoInbox},
        telegram::NativeArchiveFloors,
    },
    state::AppState,
};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use std::{path::Path, sync::Arc};

#[derive(Clone)]
pub(crate) struct NativeVoiceBinding {
    repo: Arc<TursoVoiceRepository>,
    inbox: Arc<TursoInbox>,
    chat_id: i64,
    #[cfg(all(test, feature = "search-turso"))]
    composed_manual_only: bool,
}

pub(crate) fn validate_voice_config(config: &Config, chat_id: i64) -> anyhow::Result<()> {
    ensure!(
        config.voice.enabled
            && (config.voice.auto_transcribe || cfg!(feature = "ask"))
            && config.community.voice.enabled
            && !config.community.voice.private_enabled
            && config.managed_chat_ids().count() == 1
            && config.chat_allows(chat_id, |chat| chat.ingest && chat.voice),
        "native voice stage requires one managed ingest+voice chat and public transcription"
    );
    let provider = config.voice.asr_provider.trim();
    ensure!(
        (provider.eq_ignore_ascii_case("groq")
            || (!config.voice.auto_transcribe
                && provider.eq_ignore_ascii_case("gemini")
                && !config.voice.asr_shadow_model.trim().is_empty()))
            && !config.voice.asr_model.trim().is_empty()
            && !config.voice.asr_shadow_enabled,
        "native voice stage requires Groq or manual Gemini with a video fallback model, without shadow comparison"
    );
    Ok(())
}

/// The combined public voice profile is intentionally manual-only. Auto
/// Groq is independently qualified on the old standalone selector; do not
/// broaden this owner until its automatic dispatch is separately exercised.
#[cfg(all(test, feature = "search-turso"))]
pub(crate) fn validate_composed_voice_config(config: &Config, chat_id: i64) -> anyhow::Result<()> {
    validate_voice_config(config, chat_id)?;
    ensure!(
        !config.voice.auto_transcribe,
        "combined voice stage is manual-only"
    );
    Ok(())
}

async fn validate_active_voice_owner(
    db: &turso::Database,
    config: &Config,
    chat_id: i64,
) -> anyhow::Result<()> {
    // First-seen confirmed edits require the URL pair. Validate once
    // before any voice side effect; archive receipt repeats exact checks.
    {
        let conn = db.connect()?;
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(&conn).await?,
            "native voice requires paired URL revision tables for first-seen edits"
        );
        let mut rows=conn.query("SELECT 1 FROM voice_transcription_jobs WHERE chat_id=?1 AND status IN ('pending','retry_wait','processing','preview_sending','downloading','transcribing','cleaning','delivering') AND (user_id IS NULL OR user_id<=0 OR message_id<=0 OR progress_message_id<=0) LIMIT 1",turso::params![chat_id]).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unsupported active native voice job admission"
        );
        drop(rows);
        if config
            .voice
            .asr_provider
            .trim()
            .eq_ignore_ascii_case("gemini")
        {
            // Reuse the same typed admission predicate for imported
            // active jobs as actual command and worker paths. Avoid
            // a second SQL-only MIME policy with divergent edge cases.
            let mut rows=conn.query("SELECT media_kind,mime_type FROM voice_transcription_jobs WHERE chat_id=?1 AND status IN ('pending','retry_wait','processing','preview_sending','downloading','transcribing','cleaning','delivering')",turso::params![chat_id]).await?;
            while let Some(row) = rows.next().await? {
                let kind = super::types::VoiceMediaKind::parse(&row.get::<String>(0)?)
                    .context("unknown native active voice kind")?;
                let mime = row.get::<Option<String>>(1)?;
                ensure!(
                    super::asr::staged_media_format_supported(config, kind, mime.as_deref()),
                    "active native Gemini job requires qualified audio or video note projection"
                );
            }
        }
    }
    Ok(())
}

/// Prepare only voice queue data on the supplied, already selected database.
/// The staged AppState path and the ordinary background group share the
/// same config, active-row, identity and document receipt checks. The
/// repository is not an archive/inbox binding or permission to serve.
pub(crate) async fn prepare_voice_repository(
    db: turso::Database,
    config: &Config,
    chat_id: i64,
    voice_floor: i64,
    clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
) -> anyhow::Result<Arc<TursoVoiceRepository>> {
    validate_voice_config(config, chat_id)?;
    validate_active_voice_owner(&db, config, chat_id).await?;
    let repo =
        TursoVoiceRepository::from_database_with_clock(db, &[chat_id], voice_floor, clock).await?;
    ensure!(
        !config.voice.send_full_file || repo.supports_file_delivery(),
        "native voice full-file config requires audited v3 document receipt schema"
    );
    Ok(Arc::new(repo))
}

impl AppState {
    /// Explicit, bounded native voice + archive stage. Must be called on a
    /// new state with verified bot identity, offline prepared v2 queue and
    /// native archive, and a single scoped managed public chat.
    /// No default/startup configuration routes here.
    pub async fn with_staged_voice_archive(
        self,
        path: &Path,
        chat_id: i64,
        floors: NativeArchiveFloors,
        voice_floor: i64,
    ) -> anyhow::Result<Self> {
        self.with_staged_voice_archive_with_clock(path, chat_id, floors, voice_floor, Utc::now)
            .await
    }

    pub(crate) async fn with_staged_voice_archive_with_clock(
        self,
        path: &Path,
        chat_id: i64,
        floors: NativeArchiveFloors,
        voice_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        self.with_staged_voice_archive_mode_with_clock(
            path,
            chat_id,
            floors,
            voice_floor,
            None,
            clock,
        )
        .await
    }

    pub(crate) async fn with_staged_voice_archive_mode_with_clock(
        mut self,
        path: &Path,
        chat_id: i64,
        floors: NativeArchiveFloors,
        voice_floor: i64,
        projection: Option<crate::db::native_stage::NativeProjectionPlan>,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        ensure!(
            !self.archive_ingress.is_native() && self.native_voice.is_none(),
            "native voice must bind a new archive state"
        );
        validate_voice_config(&self.config, chat_id)?;
        let original = Arc::clone(&self.config);
        // Reuse the complete existing archive allowlist rather than
        // maintaining a second policy. Only the voice bits are masked for
        // its archive-only initialization, never other disabled features.
        let archive_only = Arc::make_mut(&mut self.config);
        archive_only.voice.enabled = false;
        archive_only.voice.auto_transcribe = false;
        archive_only.community.voice.enabled = false;
        let key = archive_only
            .chat_by_id(chat_id)
            .context("missing voice stage chat")?
            .key;
        archive_only
            .community
            .chats
            .get_mut(&key)
            .context("missing voice config")?
            .voice = false;
        let mut state = if let Some(plan) = projection {
            ensure!(
                plan.voice_queue_floor == Some(voice_floor),
                "native projection voice floor mismatch"
            );
            self.with_staged_archive_mode(path, chat_id, floors, plan.qr_revision_floor, Some(plan))
                .await?
        } else {
            self.with_staged_archive(path, chat_id, floors).await?
        };
        let db = state
            .native_archive_database()
            .context("missing selected archive DB")?;
        let InboxStore::Turso(inbox) = &state.inbox else {
            anyhow::bail!("native inbox not bound")
        };
        let repo = prepare_voice_repository(db, &original, chat_id, voice_floor, clock).await?;
        state.native_voice = Some(NativeVoiceBinding {
            repo,
            inbox: Arc::clone(inbox),
            chat_id,
            #[cfg(all(test, feature = "search-turso"))]
            composed_manual_only: false,
        });
        state.config = original;
        Ok(state)
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn bind_staged_composed_voice(
        &mut self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<()> {
        ensure!(self.native_voice.is_none(), "native voice already bound");
        validate_composed_voice_config(&self.config, chat_id)?;
        self.archive_ingress
            .check_composed_reader(reader, chat_id)
            .await?;
        self.archive_ingress
            .check_binding(&self.inbox, self.archive_bot_id)?;
        let InboxStore::Turso(inbox) = &self.inbox else {
            anyhow::bail!("native inbox not bound")
        };
        let writer = reader.writer_binding(chat_id)?;
        let gate = writer.current_gate().await?;
        let activation = gate
            .personal_activation()
            .context("missing combined owner")?;
        let plan = activation.base_plan()?;
        let voice_floor = plan
            .voice_queue_floor
            .context("native voice floor missing")?;
        validate_active_voice_owner(&gate.database(), &self.config, chat_id).await?;
        let repo =
            TursoVoiceRepository::from_revision_writer_with_clock(&writer, voice_floor, clock)
                .await?;
        ensure!(
            repo.supports_file_delivery(),
            "combined owner requires voice v3 document receipt schema"
        );
        self.native_voice = Some(NativeVoiceBinding {
            repo: Arc::new(repo),
            inbox: Arc::clone(inbox),
            chat_id,
            composed_manual_only: true,
        });
        Ok(())
    }

    /// The original inbox identity ties the queue handle to the exact
    /// archive binding and bot identity, even after AppState cloning.
    pub(crate) fn staged_voice_repo(&self) -> anyhow::Result<Option<&TursoVoiceRepository>> {
        let Some(binding) = &self.native_voice else {
            return Ok(None);
        };
        ensure!(
            !self.config.voice.send_full_file || binding.repo.supports_file_delivery(),
            "native v3 file delivery binding required"
        );
        ensure!(
            self.archive_ingress.is_native(),
            "staged voice requires native archive owner"
        );
        self.archive_ingress
            .check_binding(&self.inbox, self.archive_bot_id)?;
        self.archive_ingress.check_staged_profile(&self.config)?;
        ensure!(
            matches!(&self.inbox,InboxStore::Turso(inbox) if Arc::ptr_eq(inbox,&binding.inbox)),
            "staged voice/archive binding mismatch"
        );
        #[cfg(all(test, feature = "search-turso"))]
        if binding.composed_manual_only {
            validate_composed_voice_config(&self.config, binding.chat_id)?;
        } else {
            validate_voice_config(&self.config, binding.chat_id)?;
        }
        #[cfg(not(all(test, feature = "search-turso")))]
        validate_voice_config(&self.config, binding.chat_id)?;
        Ok(Some(binding.repo.as_ref()))
    }
}
