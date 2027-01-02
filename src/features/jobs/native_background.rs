//! Same-database background component composition for one managed chat.
//! This deliberately does not choose an app backend or confer serving authority.
//! All data components must bind before any worker is started.
use super::worker::{WorkerId, WorkerSupervisor};
#[cfg(feature = "voice")]
use crate::features::voice::{
    repo::embedded::TursoVoiceRepository, staging::prepare_voice_repository,
};
use crate::{
    config::Config,
    db::telegram::{OrdinaryGemma2QueueData, profile_refresh_native::OrdinaryProfileWorkerStore},
    features::{
        ask::conversation_memory::embedded::{
            NativeMemoryRetention, spawn_native_memory_expiry_worker,
        },
        chat_retrieval::{native_stage::NativeEmbeddingProfile, spawn_native_document_data_worker},
        health::HealthRegistry,
        memory::service::{native_history::TursoHistoryRepository, spawn_native_history_worker},
        user_profiles::enrichment::{
            ProfileRefreshQueue, register_ordinary_native_profile_workers,
        },
    },
};
use anyhow::ensure;
use std::{sync::Arc, time::Duration};
use teloxide::Bot;

#[allow(dead_code)]
pub(crate) struct NativeBackgroundFloors {
    pub(crate) messages: i64,
    pub(crate) profile_observations: i64,
    pub(crate) gemma_generation: i64,
    pub(crate) history_jobs: i64,
    pub(crate) history_entries: i64,
    pub(crate) voice: Option<i64>,
}

/// Ordinary background data components and read-only health. Voice storage
/// is optional; starting voice delivery, routing, public reads and health
/// archive still requires a qualified enclosing owner.
#[allow(dead_code)]
pub(crate) struct PreparedNativeBackground {
    db: turso::Database,
    config: Arc<Config>,
    profile: Arc<OrdinaryProfileWorkerStore>,
    document: Arc<OrdinaryGemma2QueueData>,
    history: Arc<TursoHistoryRepository>,
    expiry: Arc<NativeMemoryRetention>,
    #[cfg(feature = "voice")]
    voice: Option<Arc<TursoVoiceRepository>>,
}

/// A running ordinary group retains the data-only voice repository, if
/// present. No voice worker is authorized or started by this group.
#[allow(dead_code)]
pub(crate) struct StartedNativeBackground {
    pub(crate) workers: WorkerSupervisor,
    pub(crate) profile_queue: ProfileRefreshQueue,
    #[cfg(feature = "voice")]
    pub(crate) voice_data: Option<Arc<TursoVoiceRepository>>,
}

#[allow(dead_code)]
impl PreparedNativeBackground {
    pub(crate) async fn bind(
        db: turso::Database,
        config: Arc<Config>,
        floors: NativeBackgroundFloors,
    ) -> anyhow::Result<Self> {
        let chat = config.discussion_chat_id;
        ensure!(
            config.voice.enabled == floors.voice.is_some(),
            "native background voice config/floor mismatch"
        );
        #[cfg(not(feature = "voice"))]
        ensure!(!config.voice.enabled, "native voice feature not compiled");
        #[cfg(feature = "voice")]
        let voice = match floors.voice {
            Some(floor) => Some(
                prepare_voice_repository(db.clone(), &config, chat, floor, chrono::Utc::now)
                    .await?,
            ),
            None => None,
        };
        let profile = Arc::new(
            OrdinaryProfileWorkerStore::bind(
                db.clone(),
                &config,
                chat,
                floors.messages,
                floors.profile_observations,
            )
            .await?,
        );
        let document = Arc::new(
            OrdinaryGemma2QueueData::bind(
                db.clone(),
                &config,
                floors.messages,
                floors.gemma_generation,
            )
            .await?,
        );
        // Validate the actual transport configuration before any task starts.
        NativeEmbeddingProfile::new_ordinary(&config, chat)?;
        let history = Arc::new(
            TursoHistoryRepository::from_database_with_clock(
                db.clone(),
                chat,
                floors.history_jobs,
                floors.history_entries,
                chrono::Utc::now,
            )
            .await?,
        );
        history.require_worker_config(&config)?;
        let expiry =
            Arc::new(NativeMemoryRetention::from_database(db.clone(), chrono::Utc::now).await?);
        Ok(Self {
            db,
            config,
            profile,
            document,
            history,
            expiry,
            #[cfg(feature = "voice")]
            voice,
        })
    }

    /// Consume the prepared group, own its supervisor, and drain on any
    /// registration failure. It cannot be used to duplicate a group.
    pub(crate) async fn start(
        self,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
    ) -> anyhow::Result<StartedNativeBackground> {
        ensure!(
            !recovery_period.is_zero(),
            "invalid native background recovery period"
        );
        // Collect the ordinary diagnostic snapshot on the same bound handle.
        // This is not an owner check and cannot confer serving admission.
        health
            .refresh_native_once(self.db, self.config.clone())
            .await;
        let mut supervisor = WorkerSupervisor::new();
        let registered = (|| {
            let queue = register_ordinary_native_profile_workers(
                &mut supervisor,
                bot,
                self.profile,
                self.config.clone(),
                recovery_period,
            )?;
            spawn_native_document_data_worker(&mut supervisor, self.document, self.config.clone())?;
            spawn_native_history_worker(&mut supervisor, self.history, self.config.clone())?;
            spawn_native_memory_expiry_worker(&mut supervisor, self.expiry);
            for (id, count) in [
                (
                    WorkerId::ProfileRefresh,
                    self.config.profile_refresh_concurrency,
                ),
                (WorkerId::ProfileRefreshReconciler, 1),
                (WorkerId::ChatRetrievalEmbedding, 1),
                (WorkerId::PostHistory, 1),
                (WorkerId::AskMemoryExpiry, 1),
            ] {
                ensure!(
                    supervisor.registered_count(id) == count,
                    "incomplete native background worker group"
                );
            }
            Ok::<_, anyhow::Error>(queue)
        })();
        match registered {
            Ok(queue) => Ok(StartedNativeBackground {
                workers: supervisor,
                profile_queue: queue,
                #[cfg(feature = "voice")]
                voice_data: self.voice,
            }),
            Err(err) => {
                supervisor.shutdown_and_drain().await;
                Err(err)
            }
        }
    }
}
