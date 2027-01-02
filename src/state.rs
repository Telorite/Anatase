use sqlx::PgPool;
use std::sync::Arc;
use teloxide::drafter::InProcessRateLimiter;
use teloxide::utils::{rich_text::LlmMarkdownFormatter, time::TimeContext};
#[cfg(feature = "moderation")]
use tokio::sync::RwLock;
use tokio::sync::Semaphore;

use crate::config::Config;
#[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
pub use crate::features::ask::native_stage::{NativeAskFloors, NativeAskSearchSpec};
use crate::features::ask_metrics::AskDeliveryMetrics;
use crate::features::health::HealthRegistry;
#[cfg(feature = "spam-sync")]
use crate::features::spam_reputation::SpamReputationStore;

#[derive(Clone)]
pub struct AppState {
    pub health: Arc<HealthRegistry>,
    // Historical staged fixtures deliberately started with a closed PG pool.
    // Keep that independent witness only in unit tests; production state owns
    // its database through the actual selected archive and inbox repositories.
    #[cfg(test)]
    fixture_postgres_origin: Option<PgPool>,
    pub(crate) inbox: crate::db::inbox::InboxStore,
    pub(crate) archive_ingress: crate::db::telegram::ingress_store::ArchiveIngressStore,
    #[cfg(all(feature = "voice", feature = "turso-ops"))]
    pub(crate) native_voice: Option<crate::features::voice::staging::NativeVoiceBinding>,
    #[cfg(feature = "turso-ops")]
    pub(crate) native_topword:
        Option<Arc<crate::features::stats::native_topword::NativeTopWordStage>>,
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    pub(crate) native_ask: Option<Arc<crate::features::ask::native_stage::NativeAskStage>>,
    pub config: Arc<Config>,
    pub render_time: Arc<TimeContext>,
    pub llm_formatter: Arc<LlmMarkdownFormatter>,
    pub ask_slots: Arc<Semaphore>,
    pub drafter_limiter: InProcessRateLimiter,
    pub ask_delivery_metrics: Arc<AskDeliveryMetrics>,
    #[cfg(feature = "ask")]
    pub(crate) staged_ask_delivery_fence: bool,
    pub telegram_bot_identity: Option<TelegramBotIdentity>,
    pub(crate) command_usernames: Arc<[String]>,
    pub(crate) archive_bot_id: Option<i64>,
    pub(crate) health_archive: Option<crate::telegram::archive::HealthArchive>,
    #[cfg(feature = "moderation")]
    pub url_feed_snapshot: Arc<RwLock<Option<Arc<crate::features::url_feeds::FeedSnapshot>>>>,
    #[cfg(feature = "spam-sync")]
    pub spam_reputation: Option<Arc<SpamReputationStore>>,
}

impl AppState {
    pub fn new(pool: PgPool, config: Config) -> Self {
        let state = Self::from_bound_repositories(
            Arc::new(config),
            crate::db::telegram::ingress_store::ArchiveIngressStore::Postgres(pool.clone()),
        );
        #[cfg(test)]
        let state = Self {
            fixture_postgres_origin: Some(pool),
            ..state
        };
        state
    }

    // Common state initialization, not an actual native admission boundary.
    // A future native owner factory must supply independently qualified same-
    // owner archive/inbox handles and bind all configured domain services
    // before startup. This private core creates no database or authority.
    fn from_bound_repositories(
        config: Arc<Config>,
        archive_ingress: crate::db::telegram::ingress_store::ArchiveIngressStore,
    ) -> Self {
        let ask_concurrency = config.ask_max_concurrency;
        let time_context = TimeContext::from_name(&config.render_timezone)
            .expect("render_timezone must pass Config::validate_runtime_secrets");
        let time_context = Arc::new(time_context);
        Self {
            health: Arc::new(HealthRegistry::new()),
            #[cfg(test)]
            fixture_postgres_origin: None,
            inbox: archive_ingress.bound_inbox(),
            archive_ingress,
            #[cfg(all(feature = "voice", feature = "turso-ops"))]
            native_voice: None,
            #[cfg(feature = "turso-ops")]
            native_topword: None,
            #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
            native_ask: None,
            config,
            render_time: Arc::clone(&time_context),
            llm_formatter: Arc::new(LlmMarkdownFormatter::new()),
            ask_slots: Arc::new(Semaphore::new(ask_concurrency)),
            drafter_limiter: InProcessRateLimiter::default(),
            ask_delivery_metrics: Arc::new(AskDeliveryMetrics::default()),
            #[cfg(feature = "ask")]
            staged_ask_delivery_fence: false,
            telegram_bot_identity: None,
            command_usernames: Arc::default(),
            archive_bot_id: None,
            health_archive: None,
            #[cfg(feature = "moderation")]
            url_feed_snapshot: Arc::new(RwLock::new(None)),
            #[cfg(feature = "spam-sync")]
            spam_reputation: None,
        }
    }

    /// Pool-free actual authored synthetic owner only. The retained owner
    /// independently verifies current Ready storage and exact effect
    /// configuration; this state has no ordinary worker/dispatcher or
    /// serving authorization and cannot be changed into a selected fixture.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn from_actual_synthetic_owner(
        config: Config,
        owner: Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> anyhow::Result<Self> {
        use crate::db::{
            inbox::ActualReceiptInboxBinding, telegram::ingress_store::ArchiveIngressStore,
        };
        anyhow::ensure!(
            TimeContext::from_name(&config.render_timezone).is_ok()
                && config.ask_max_concurrency <= Semaphore::MAX_PERMITS,
            "actual synthetic state common configuration invalid"
        );
        let config = Arc::new(config);
        let binding = ActualReceiptInboxBinding::new(owner, config.clone())?;
        let bot = binding.bot();
        let mut state = Self::from_bound_repositories(config, ArchiveIngressStore::Actual(binding));
        state.archive_bot_id = Some(bot);
        state.actual_receipt_owner()?;
        Ok(state)
    }

    /// Exact same owner binding only; no generic database clone or
    /// independently constructed inbox. The owner itself still decides
    /// current phase, actual observation, commit and checkpoint.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn actual_receipt_owner(
        &self,
    ) -> anyhow::Result<&Arc<crate::db::ActualSyntheticRuntimeOwner>> {
        self.archive_ingress
            .actual_receipt_owner(&self.inbox, self.archive_bot_id, &self.config)
    }

    /// Exercised only on the real separately admitted synthetic v4 owner.
    /// No dummy database, fake state or unqualified generic inbox writes.
    #[cfg(all(test, feature = "turso-origin-audit", unix))]
    pub(crate) async fn test_assert_actual_receipt_binding(
        &self,
        expected: &Arc<crate::db::ActualSyntheticRuntimeOwner>,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<()> {
        use crate::db::inbox::{ActualReceiptInboxBinding, InboxStore};
        anyhow::ensure!(
            self.archive_ingress.is_actual()
                && self.archive_ingress.is_native()
                && self.fixture_postgres_origin().is_none()
                && self.require_postgres_pool().is_err()
                && self.native_archive_database().is_none()
                && Arc::ptr_eq(self.actual_receipt_owner()?, expected)
                && Arc::ptr_eq(self.clone().actual_receipt_owner()?, expected),
            "actual state same-owner pool-free binding differs"
        );
        let bot = self
            .archive_bot_id
            .ok_or_else(|| anyhow::anyhow!("missing actual bot pin"))?;
        let derived = self.archive_ingress.bound_inbox();
        self.archive_ingress.check_binding(&derived, Some(bot))?;
        let separately_bound = InboxStore::ActualReceipt(ActualReceiptInboxBinding::new(
            expected.clone(),
            Arc::new((*self.config).clone()),
        )?);
        assert!(
            self.archive_ingress
                .check_binding(&separately_bound, Some(bot))
                .is_err()
        );
        let mut mismatch = self.clone();
        mismatch.archive_bot_id = bot.checked_add(1);
        assert!(mismatch.actual_receipt_owner().is_err());
        let mut mismatch = self.clone();
        mismatch.config = Arc::new((*self.config).clone());
        assert!(mismatch.actual_receipt_owner().is_err());
        let mut mismatch = self.clone();
        assert!(
            mismatch
                .replace_bound_repositories(self.archive_ingress.clone())
                .is_err()
        );
        assert!(
            self.archive_ingress
                .delivery_guard(&self.inbox, Some(bot))
                .await
                .is_err()
        );
        assert!(self.archive_ingress.rejects_update(update));
        let id = i64::from(update.id.0);
        assert!(
            self.inbox
                .record_update(bot, id, "message", serde_json::Value::Null)
                .await
                .is_err()
        );
        assert!(self.inbox.mark_done(bot, id).await.is_err());
        assert!(
            self.inbox
                .record_failure(bot, id, "synthetic_refusal")
                .await
                .is_err()
        );
        assert!(self.inbox.pending_updates(bot, 1).await.is_err());
        assert!(self.inbox.prune_done(7).await.is_err());
        // A generic operator identity binder may not even issue getMe
        // on this actual owner. Use a disposable loopback listener without
        // a server: explicit rejection must precede any socket connection.
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let bot = teloxide::Bot::with_client("123456:offline", client)
            .set_api_url(format!("http://{}/", listener.local_addr()?).parse()?);
        let refused = match self.clone().bind_archive_identity(&bot).await {
            Err(error) => error,
            Ok(_) => anyhow::bail!("actual generic identity binding accepted"),
        };
        assert_eq!(
            refused.to_string(),
            "actual receipt owner refuses generic archive identity binding"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
        // This is the actual production graph boundary. It must refuse
        // before any downstream command, provider, Bot, or worker dependency
        // is used. The distinct observed adapter never uses this graph.
        let result = crate::app::production_update_router()
            .dispatch(teloxide::dptree::deps![self.clone(), update.clone()])
            .await;
        assert!(matches!(result, std::ops::ControlFlow::Break(Err(_))));
        Ok(())
    }

    /// Replace the selected storage pair as one owner-bound operation.
    /// No independently chosen inbox can enter the state through this API.
    /// Existing stage constructors still perform their own scope/profile
    /// checks before calling this method.
    #[cfg(feature = "turso-ops")]
    pub(crate) fn replace_bound_repositories(
        &mut self,
        archive: crate::db::telegram::ingress_store::ArchiveIngressStore,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.archive_ingress.is_actual() && !archive.is_actual(),
            "actual receipt owner cannot be replaced by a staged binding"
        );
        self.inbox = archive.bound_inbox();
        self.archive_ingress = archive;
        Ok(())
    }

    /// PG-only callers must select the real PG repository. Native state has
    /// no PostgreSQL fallback.
    pub(crate) fn require_postgres_pool(&self) -> anyhow::Result<&PgPool> {
        self.archive_ingress.postgres_pool().ok_or_else(|| {
            anyhow::anyhow!("PostgreSQL operation requires selected PostgreSQL backend")
        })
    }

    #[cfg(test)]
    pub(crate) fn fixture_postgres_origin(&self) -> Option<&PgPool> {
        self.fixture_postgres_origin.as_ref()
    }

    /// Local revision selector; never loaded from process configuration.
    /// Existing PG/default/native-v1 tests retain their old route until the
    /// explicit delivery-ledger revision and real mock gate are qualified.
    #[cfg(feature = "ask")]
    #[allow(dead_code)]
    pub(crate) fn with_staged_ask_delivery_fence(mut self) -> Self {
        self.staged_ask_delivery_fence = true;
        self
    }

    /// Explicit archive-only staging selector. No production config switch;
    /// call only after verified identity, offline native import and stage
    /// admission checks. General pool/other domains remain PostgreSQL and
    /// the staged router refuses all unsupported branches.
    #[cfg(feature = "turso-ops")]
    pub async fn with_staged_archive(
        self,
        path: &std::path::Path,
        chat_id: i64,
        floors: crate::db::telegram::NativeArchiveFloors,
    ) -> anyhow::Result<Self> {
        self.with_staged_archive_mode(path, chat_id, floors, None, None)
            .await
    }

    /// Explicit offline-imported QR/Gemma2 revision stage. All worker and
    /// feature admission remains archive-only; this does not enable QR
    /// scans, providers, search generation or a production backend switch.
    #[cfg(feature = "turso-ops")]
    pub async fn with_staged_archive_derived(
        self,
        path: &std::path::Path,
        chat_id: i64,
        floors: crate::db::telegram::NativeArchiveFloors,
        qr_floor: i64,
    ) -> anyhow::Result<Self> {
        self.with_staged_archive_mode(path, chat_id, floors, Some(qr_floor), None)
            .await
    }

    /// Explicit synthetic projection only: the exact full unified import
    /// is refused, not activated by dropping or ignoring unsupported tables.
    #[cfg(feature = "turso-ops")]
    pub async fn with_staged_native_projection(
        self,
        path: &std::path::Path,
        chat_id: i64,
        plan: crate::db::native_stage::NativeProjectionPlan,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !plan.topword_reply_intents,
            "topword intent layout requires explicit scoped topword binding"
        );
        self.with_staged_native_projection_with_clock(path, chat_id, plan, chrono::Utc::now)
            .await
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) async fn with_staged_native_projection_with_clock(
        self,
        path: &std::path::Path,
        chat_id: i64,
        plan: crate::db::native_stage::NativeProjectionPlan,
        _clock: impl Fn() -> chrono::DateTime<chrono::Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !self.archive_ingress.is_native(),
            "native projection requires a fresh state"
        );
        if let Some(voice_floor) = plan.voice_queue_floor {
            #[cfg(feature = "voice")]
            return self
                .with_staged_voice_archive_mode_with_clock(
                    path,
                    chat_id,
                    plan.archive,
                    voice_floor,
                    Some(plan),
                    _clock,
                )
                .await;
            #[cfg(not(feature = "voice"))]
            {
                let _ = voice_floor;
                anyhow::bail!("native projection voice feature not compiled")
            }
        }
        self.with_staged_archive_mode(
            path,
            chat_id,
            plan.archive,
            plan.qr_revision_floor,
            Some(plan),
        )
        .await
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) async fn with_staged_archive_mode(
        self,
        path: &std::path::Path,
        chat_id: i64,
        floors: crate::db::telegram::NativeArchiveFloors,
        qr_floor: Option<i64>,
        projection: Option<crate::db::native_stage::NativeProjectionPlan>,
    ) -> anyhow::Result<Self> {
        self.with_staged_archive_mode_inner(path, chat_id, floors, qr_floor, projection, None)
            .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn with_staged_personal_archive_mode(
        self,
        path: &std::path::Path,
        chat_id: i64,
        activation: crate::db::personal_words::Activation,
    ) -> anyhow::Result<Self> {
        let plan = activation.base_plan()?;
        self.with_staged_archive_mode_inner(
            path,
            chat_id,
            plan.archive,
            plan.qr_revision_floor,
            Some(plan),
            Some(activation),
        )
        .await
    }

    #[cfg(feature = "turso-ops")]
    async fn with_staged_archive_mode_inner(
        mut self,
        path: &std::path::Path,
        chat_id: i64,
        floors: crate::db::telegram::NativeArchiveFloors,
        qr_floor: Option<i64>,
        projection: Option<crate::db::native_stage::NativeProjectionPlan>,
        personal: Option<crate::db::personal_words::Activation>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !self.archive_ingress.is_actual(),
            "actual receipt owner cannot open a selected archive"
        );
        #[cfg(feature = "voice")]
        anyhow::ensure!(
            self.native_voice.is_none(),
            "cannot replace an archive with a bound native voice queue"
        );
        anyhow::ensure!(
            self.native_topword.is_none(),
            "cannot replace archive of bound native topword stage"
        );
        let bot_id = self.archive_bot_id.ok_or_else(|| {
            anyhow::anyhow!("verified bot identity required for native archive staging")
        })?;
        anyhow::ensure!(
            self.health_archive.is_none(),
            "native archive stage must be selected before any PG worker/archive binding"
        );
        #[cfg(all(feature = "ask", feature = "search-turso"))]
        anyhow::ensure!(
            self.native_ask.is_none(),
            "cannot replace archive handle of a bound native Ask stage"
        );
        #[cfg(feature = "spam-sync")]
        anyhow::ensure!(
            self.spam_reputation.is_none(),
            "native archive stage does not accept a live spam reputation store"
        );
        use crate::db::telegram::ingress_store::ArchiveIngressStore;
        let (archive, _) = if let Some(activation) = personal {
            ArchiveIngressStore::open_native_personal_projection(
                path,
                chat_id,
                bot_id,
                &self.config,
                activation,
            )
            .await?
        } else if let Some(plan) = projection {
            ArchiveIngressStore::open_native_projection(path, chat_id, bot_id, &self.config, plan)
                .await?
        } else {
            match qr_floor {
                Some(qr_floor) => {
                    ArchiveIngressStore::open_native_derived(
                        path,
                        chat_id,
                        bot_id,
                        floors,
                        &self.config,
                        qr_floor,
                    )
                    .await?
                }
                None => {
                    ArchiveIngressStore::open_native(path, chat_id, bot_id, floors, &self.config)
                        .await?
                }
            }
        };
        self.replace_bound_repositories(archive)?;
        Ok(self)
    }

    /// Explicit same-handle Ask/Archive stage, not a process config switch.
    /// No state is returned unless both archive and the qualified native Ask
    /// projection bind to the same instance and managed chat.
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    pub async fn with_staged_native_ask(
        mut self,
        path: &std::path::Path,
        chat_id: i64,
        archive_floors: crate::db::telegram::NativeArchiveFloors,
        ask_floors: NativeAskFloors,
        search_spec: NativeAskSearchSpec,
        catalog_manifest: &std::path::Path,
    ) -> anyhow::Result<Self> {
        let bot_id = self.archive_bot_id.ok_or_else(|| {
            anyhow::anyhow!("verified bot identity required for native Ask staging")
        })?;
        anyhow::ensure!(
            self.health_archive.is_none() && !self.archive_ingress.is_native(),
            "native Ask must bind before any archive worker"
        );
        #[cfg(feature = "spam-sync")]
        anyhow::ensure!(
            self.spam_reputation.is_none(),
            "native Ask cannot accept live spam reputation store"
        );
        let (archive, _) =
            crate::db::telegram::ingress_store::ArchiveIngressStore::open_native_ask(
                path,
                chat_id,
                bot_id,
                archive_floors,
                &self.config,
            )
            .await?;
        let db = archive
            .native_database()
            .ok_or_else(|| anyhow::anyhow!("native Ask requires shared archive handle"))?;
        let stage = crate::features::ask::native_stage::NativeAskStage::open(
            db,
            &self.config,
            chat_id,
            search_spec,
            catalog_manifest,
            ask_floors,
        )
        .await?;
        self.replace_bound_repositories(archive)?;
        self.native_ask = Some(Arc::new(stage));
        Ok(self)
    }

    /// Share the same embedded file handle for explicitly selected staged
    /// workers; never open a second independent WAL engine on this file.
    #[cfg(feature = "turso-ops")]
    pub(crate) fn native_archive_database(&self) -> Option<turso::Database> {
        self.archive_ingress.native_database()
    }

    /// Operator jobs bypass the dispatcher's preflight.
    pub async fn bind_archive_identity(mut self, bot: &teloxide::Bot) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !self.archive_ingress.is_actual(),
            "actual receipt owner refuses generic archive identity binding"
        );
        use teloxide::prelude::Requester;
        let me = tokio::time::timeout(std::time::Duration::from_secs(8), bot.get_me()).await??;
        self.archive_bot_id = Some(Self::verified_bot_id(me.id.0)?);
        Ok(self)
    }

    pub fn verified_bot_id(raw: u64) -> anyhow::Result<i64> {
        let id = i64::try_from(raw)?;
        if let Some(expected) = std::env::var_os("ANATASE_EXPECTED_BOT_ID") {
            let parsed = expected.to_str().and_then(|v| v.parse::<i64>().ok());
            if parsed != Some(id) {
                // Bot IDs are not secrets; log both sides so an operator
                // can tell a typo'd pin from a wrong-token deploy. The
                // token itself is never logged.
                tracing::error!(
                    expected = %expected.to_string_lossy(),
                    actual = id,
                    "unexpected bot identity vs ANATASE_EXPECTED_BOT_ID"
                );
                anyhow::bail!("unexpected operator bot identity");
            }
        }
        Ok(id)
    }

    pub fn with_health(mut self, health: Arc<HealthRegistry>) -> Self {
        self.health = health;
        self
    }

    pub fn with_telegram_bot_identity(mut self, identity: TelegramBotIdentity) -> Self {
        self.telegram_bot_identity = Some(identity);
        self
    }

    #[cfg(feature = "spam-sync")]
    pub fn with_spam_reputation(mut self, store: SpamReputationStore) -> Self {
        self.spam_reputation = Some(Arc::new(store));
        self
    }
}

#[derive(Debug, Clone)]
pub struct TelegramBotIdentity {
    pub user_id: i64,
    pub username: Option<String>,
}
