//! Same-database background component composition for one managed chat.
//! This deliberately does not choose an app backend or confer serving authority.
//! All data components must bind before any worker is started.
use super::worker::{WorkerId, WorkerSupervisor};
#[cfg(feature = "ask")]
use crate::features::ask::conversation_memory::embedded::{
    NativeMemoryRetention, spawn_native_memory_expiry_worker,
};
#[cfg(feature = "voice")]
use crate::features::voice::{
    repo::embedded::TursoVoiceRepository, staging::prepare_voice_repository,
};
use crate::{
    app::worker_plan::{OrdinaryLane, ordinary_worker_plan},
    config::Config,
    db::{
        polls::maintenance_store::embedded::OrdinaryPollMaintenance,
        telegram::{OrdinaryGemma2QueueData, profile_refresh_native::OrdinaryProfileWorkerStore},
    },
    features::{
        chat_retrieval::{native_stage::NativeEmbeddingProfile, spawn_native_document_data_worker},
        health::{HealthRegistry, NativeHealthReader},
        memory::service::{native_history::TursoHistoryRepository, spawn_native_history_worker},
        user_profiles::enrichment::{
            ProfileRefreshQueue, register_ordinary_native_profile_workers,
        },
    },
};
#[cfg(feature = "moderation")]
use crate::{
    db::telegram::linked_refresh_native::LinkedRefreshRepository,
    features::{
        url_feeds::{self, FeedSnapshot},
        url_relations::{
            configured_refresh_sources, refresh_native_configured,
            spawn_selected_linked_chat_refresh_worker,
        },
    },
};
use anyhow::ensure;
use std::{sync::Arc, time::Duration};
use teloxide::Bot;
#[cfg(feature = "moderation")]
type FeedHolder = Arc<tokio::sync::RwLock<Option<Arc<FeedSnapshot>>>>;

#[allow(dead_code)]
pub(crate) struct NativeBackgroundFloors {
    pub(crate) messages: i64,
    pub(crate) profile_observations: i64,
    pub(crate) gemma_generation: Option<i64>,
    pub(crate) history_jobs: Option<i64>,
    pub(crate) history_entries: Option<i64>,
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
    document: Option<Arc<OrdinaryGemma2QueueData>>,
    history: Option<Arc<TursoHistoryRepository>>,
    #[cfg(feature = "ask")]
    expiry: Arc<NativeMemoryRetention>,
    polls: Arc<OrdinaryPollMaintenance>,
    #[cfg(feature = "moderation")]
    linked_refresh: Option<LinkedRefreshRepository>,
    #[cfg(feature = "voice")]
    voice: Option<Arc<TursoVoiceRepository>>,
}

/// A running ordinary group retains the data-only voice repository, if
/// present. No voice worker is authorized or started by this group.
#[allow(dead_code)]
pub(crate) struct StartedNativeBackground {
    pub(crate) workers: WorkerSupervisor,
    pub(crate) profile_queue: ProfileRefreshQueue,
    pub(crate) health_reader: NativeHealthReader,
    /// Planned ordinary lanes not registered by this partial group.
    pub(crate) unbound_lanes: Vec<OrdinaryLane>,
    /// Same memory-only snapshot holder used by the registered refresher.
    #[cfg(feature = "moderation")]
    pub(crate) url_feed_snapshot: FeedHolder,
    #[cfg(feature = "voice")]
    pub(crate) voice_data: Option<Arc<TursoVoiceRepository>>,
}

/// The same ordinary group registered onto a supervisor supplied by its
/// caller; no serving or archive authority is conveyed by this result.
#[allow(dead_code)]
pub(crate) struct RegisteredNativeBackground {
    pub(crate) profile_queue: ProfileRefreshQueue,
    pub(crate) health_reader: NativeHealthReader,
    pub(crate) unbound_lanes: Vec<OrdinaryLane>,
    #[cfg(feature = "moderation")]
    pub(crate) url_feed_snapshot: FeedHolder,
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
        if config.community.moderation.url_feed_enabled {
            ensure!(
                cfg!(feature = "moderation"),
                "native URL feed feature not compiled"
            );
            ensure!(
                config.community.moderation.enabled
                    && config.chat_allows(chat, |c| c.ingest && c.moderation)
                    && (3600..=86400)
                        .contains(&config.community.moderation.url_feed_refresh_seconds)
                    && (3600..=30 * 24 * 60 * 60)
                        .contains(&config.community.moderation.url_feed_max_age_seconds),
                "native URL feed configuration mismatch"
            );
        }
        let plan = ordinary_worker_plan(
            &config,
            #[cfg(feature = "spam-sync")]
            config.community.spam_reputation.enabled,
        );
        let document_enabled = plan.contains(&OrdinaryLane::ChatRetrievalEmbedding);
        let history_enabled = plan.contains(&OrdinaryLane::PostHistory);
        ensure!(
            document_enabled == floors.gemma_generation.is_some(),
            "native background Gemma floor/config mismatch"
        );
        ensure!(
            history_enabled == floors.history_jobs.is_some()
                && history_enabled == floors.history_entries.is_some(),
            "native background history floor/config mismatch"
        );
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
        let document = match floors.gemma_generation {
            Some(generation) => {
                // Validate transport before any task starts.
                NativeEmbeddingProfile::new_ordinary(&config, chat)?;
                Some(Arc::new(
                    OrdinaryGemma2QueueData::bind(db.clone(), &config, floors.messages, generation)
                        .await?,
                ))
            }
            None => None,
        };
        let history = match (floors.history_jobs, floors.history_entries) {
            (Some(jobs), Some(entries)) => {
                let history = Arc::new(
                    TursoHistoryRepository::from_database_with_clock(
                        db.clone(),
                        chat,
                        jobs,
                        entries,
                        chrono::Utc::now,
                    )
                    .await?,
                );
                history.require_worker_config(&config)?;
                Some(history)
            }
            (None, None) => None,
            _ => anyhow::bail!("native background history floor/config mismatch"),
        };
        #[cfg(feature = "ask")]
        let expiry =
            Arc::new(NativeMemoryRetention::from_database(db.clone(), chrono::Utc::now).await?);
        let polls =
            Arc::new(OrdinaryPollMaintenance::bind(db.clone(), &config, floors.messages).await?);
        #[cfg(feature = "moderation")]
        let linked_refresh = if config.community.moderation.enabled {
            Some(
                LinkedRefreshRepository::from_database(
                    db.clone(),
                    configured_refresh_sources(&config),
                )
                .await?,
            )
        } else {
            None
        };
        Ok(Self {
            db,
            config,
            profile,
            document,
            history,
            #[cfg(feature = "ask")]
            expiry,
            polls,
            #[cfg(feature = "moderation")]
            linked_refresh,
            #[cfg(feature = "voice")]
            voice,
        })
    }

    /// Own a fresh supervisor, or use register_on for a larger application
    /// composition. Both paths use the same registration implementation.
    pub(crate) async fn start(
        self,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
    ) -> anyhow::Result<StartedNativeBackground> {
        let mut supervisor = WorkerSupervisor::new();
        let registered = self
            .register_on(&mut supervisor, bot, recovery_period, health)
            .await?;
        Ok(Self::into_started(supervisor, registered))
    }

    fn into_started(
        supervisor: WorkerSupervisor,
        group: RegisteredNativeBackground,
    ) -> StartedNativeBackground {
        StartedNativeBackground {
            workers: supervisor,
            profile_queue: group.profile_queue,
            health_reader: group.health_reader,
            unbound_lanes: group.unbound_lanes,
            #[cfg(feature = "moderation")]
            url_feed_snapshot: group.url_feed_snapshot,
            #[cfg(feature = "voice")]
            voice_data: group.voice_data,
        }
    }

    /// All ordinary registrations share the enclosing supervisor. Any
    /// failed phase drains it like PG startup; unrelated registrations
    /// are preserved on success, never reclassified as native admission.
    pub(crate) async fn register_on(
        self,
        supervisor: &mut WorkerSupervisor,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
    ) -> anyhow::Result<RegisteredNativeBackground> {
        self.register_on_inner(
            supervisor,
            bot,
            recovery_period,
            health,
            #[cfg(feature = "moderation")]
            url_feeds::spawn_worker,
        )
        .await
    }

    #[cfg(all(test, feature = "moderation"))]
    pub(crate) async fn start_with_test_feed<F, Fut>(
        self,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
        download: F,
    ) -> anyhow::Result<StartedNativeBackground>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<FeedSnapshot>> + Send + 'static,
    {
        let mut supervisor = WorkerSupervisor::new();
        let registered = self
            .register_on_inner(
                &mut supervisor,
                bot,
                recovery_period,
                health,
                move |supervisor, snapshot, config| {
                    url_feeds::spawn_worker_with_downloader(supervisor, snapshot, config, download)
                },
            )
            .await?;
        Ok(Self::into_started(supervisor, registered))
    }

    async fn register_on_inner(
        self,
        supervisor: &mut WorkerSupervisor,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
        #[cfg(feature = "moderation")] register_feed: impl FnOnce(
            &mut WorkerSupervisor,
            FeedHolder,
            Arc<Config>,
        ),
    ) -> anyhow::Result<RegisteredNativeBackground> {
        let result = self
            .register_group(
                supervisor,
                bot,
                recovery_period,
                health,
                #[cfg(feature = "moderation")]
                register_feed,
            )
            .await;
        if result.is_err() {
            supervisor.shutdown_and_drain().await;
        }
        result
    }

    async fn register_group(
        self,
        supervisor: &mut WorkerSupervisor,
        bot: Bot,
        recovery_period: Duration,
        health: &Arc<HealthRegistry>,
        #[cfg(feature = "moderation")] register_feed: impl FnOnce(
            &mut WorkerSupervisor,
            FeedHolder,
            Arc<Config>,
        ),
    ) -> anyhow::Result<RegisteredNativeBackground> {
        ensure!(
            !supervisor.is_stopping(),
            "native background supervisor already stopping"
        );
        ensure!(
            !recovery_period.is_zero(),
            "invalid native background recovery period"
        );
        let plan = ordinary_worker_plan(
            &self.config,
            #[cfg(feature = "spam-sync")]
            self.config.community.spam_reputation.enabled,
        );
        let poll_count = usize::from(plan.contains(&OrdinaryLane::PollMaintenance));
        #[cfg(feature = "moderation")]
        let url_feed_count = usize::from(plan.contains(&OrdinaryLane::UrlFeed));
        #[cfg(feature = "moderation")]
        let url_feed_snapshot: FeedHolder = Arc::new(tokio::sync::RwLock::new(None));
        #[cfg(feature = "moderation")]
        let linked_count = usize::from(self.config.community.moderation.enabled);
        #[cfg(feature = "moderation")]
        ensure!(
            linked_count == usize::from(self.linked_refresh.is_some()),
            "native linked refresh bound plan mismatch"
        );
        let document_count = usize::from(plan.contains(&OrdinaryLane::ChatRetrievalEmbedding));
        let history_count = usize::from(plan.contains(&OrdinaryLane::PostHistory));
        ensure!(
            document_count == usize::from(self.document.is_some())
                && history_count == usize::from(self.history.is_some()),
            "native background bound plan mismatch"
        );
        // A disabled lane is still part of this group's census: do not
        // accept a conflicting task with its ID merely because its count
        // should be zero. Other IDs, e.g. health archive, are not owned here.
        let expected_workers = [
            #[cfg(feature = "moderation")]
            (WorkerId::LinkedChatRefresh, linked_count),
            (WorkerId::PollInbox, poll_count),
            #[cfg(feature = "moderation")]
            (WorkerId::UrlFeedRefresh, url_feed_count),
            (
                WorkerId::ProfileRefresh,
                self.config.profile_refresh_concurrency,
            ),
            (WorkerId::ProfileRefreshReconciler, 1),
            (WorkerId::ChatRetrievalEmbedding, document_count),
            (WorkerId::PostHistory, history_count),
            (
                WorkerId::AskMemoryExpiry,
                usize::from(cfg!(feature = "ask")),
            ),
        ];
        for (id, _) in expected_workers {
            ensure!(
                supervisor.registered_count(id) == 0,
                "native background worker {} already registered",
                id.as_str()
            );
        }
        // This list covers only ordinary_worker_plan. Ingress and the health
        // archive are separate requirements; even an empty list is not GO.
        let unbound_lanes = plan
            .into_iter()
            .filter(|lane| match lane {
                OrdinaryLane::PollMaintenance
                | OrdinaryLane::ProfileRefresh
                | OrdinaryLane::ChatRetrievalEmbedding
                | OrdinaryLane::PostHistory => false,
                #[cfg(feature = "ask")]
                OrdinaryLane::AskMemoryExpiry => false,
                #[cfg(feature = "moderation")]
                OrdinaryLane::UrlFeed => false,
                _ => true,
            })
            .collect();
        // Collect the ordinary diagnostic snapshot on the same bound handle.
        // This is not an owner check and cannot confer serving admission.
        let health_reader = NativeHealthReader::new(self.db, self.config.clone(), health.clone());
        health_reader.refresh_once().await;
        // As in the PG startup, refresh once before the delayed periodic
        // worker; failure is best-effort and does not change the scoped binding.
        #[cfg(feature = "moderation")]
        if let Some(repo) = &self.linked_refresh
            && refresh_native_configured(&bot, repo, chrono::Utc::now())
                .await
                .is_err()
        {
            tracing::warn!(
                "initial native linked-chat refresh failed; background worker will retry"
            );
        }
        #[cfg(feature = "moderation")]
        if let Some(repo) = self.linked_refresh {
            spawn_selected_linked_chat_refresh_worker(
                supervisor,
                bot.clone(),
                repo,
                (*self.config).clone(),
            )?;
        }
        if poll_count == 1 {
            self.polls.register(supervisor, self.config.clone())?;
        }
        #[cfg(feature = "moderation")]
        if url_feed_count == 1 {
            register_feed(supervisor, url_feed_snapshot.clone(), self.config.clone());
        }
        let queue = register_ordinary_native_profile_workers(
            supervisor,
            bot,
            self.profile,
            self.config.clone(),
            recovery_period,
        )?;
        if let Some(document) = self.document {
            spawn_native_document_data_worker(supervisor, document, self.config.clone())?;
        }
        if let Some(history) = self.history {
            spawn_native_history_worker(supervisor, history, self.config.clone())?;
        }
        #[cfg(feature = "ask")]
        spawn_native_memory_expiry_worker(supervisor, self.expiry);
        for (id, count) in expected_workers {
            ensure!(
                supervisor.registered_count(id) == count,
                "incomplete native background worker group: {}",
                id.as_str()
            );
        }
        Ok(RegisteredNativeBackground {
            profile_queue: queue,
            health_reader,
            unbound_lanes,
            #[cfg(feature = "moderation")]
            url_feed_snapshot,
            #[cfg(feature = "voice")]
            voice_data: self.voice,
        })
    }
}
