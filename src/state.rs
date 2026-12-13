use sqlx::PgPool;
use std::sync::Arc;
use teloxide::drafter::InProcessRateLimiter;
use teloxide::utils::{rich_text::LlmMarkdownFormatter, time::TimeContext};
#[cfg(feature = "moderation")]
use tokio::sync::RwLock;
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::features::ask_metrics::AskDeliveryMetrics;
use crate::features::health::HealthRegistry;
#[cfg(feature = "spam-sync")]
use crate::features::spam_reputation::SpamReputationStore;

#[derive(Clone)]
pub struct AppState {
    pub health: Arc<HealthRegistry>,
    pub pool: PgPool,
    pub config: Arc<Config>,
    pub render_time: Arc<TimeContext>,
    pub llm_formatter: Arc<LlmMarkdownFormatter>,
    pub ask_slots: Arc<Semaphore>,
    pub drafter_limiter: InProcessRateLimiter,
    pub ask_delivery_metrics: Arc<AskDeliveryMetrics>,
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
        let ask_concurrency = config.ask_max_concurrency;
        let time_context = TimeContext::from_name(&config.render_timezone)
            .expect("render_timezone must pass Config::validate_runtime_secrets");
        let time_context = Arc::new(time_context);
        Self {
            health: Arc::new(HealthRegistry::new()),
            pool,
            config: Arc::new(config),
            render_time: Arc::clone(&time_context),
            llm_formatter: Arc::new(LlmMarkdownFormatter::new()),
            ask_slots: Arc::new(Semaphore::new(ask_concurrency)),
            drafter_limiter: InProcessRateLimiter::default(),
            ask_delivery_metrics: Arc::new(AskDeliveryMetrics::default()),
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

    /// Operator jobs bypass the dispatcher's preflight.
    pub async fn bind_archive_identity(mut self, bot: &teloxide::Bot) -> anyhow::Result<Self> {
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
