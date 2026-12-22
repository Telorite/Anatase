//! Composition root: builds and runs the whole application.
//!
//! Extracted from the binary `src/main.rs` without behavior changes:
//! startup order, worker registration order/gates, dispatcher wiring and
//! the single `WorkerSupervisor` lifecycle (ctrlc via teloxide handler,
//! bounded drain) are preserved exactly. The binary crate now contains
//! only `#[tokio::main]` forwarding here.

use std::sync::Arc;

use teloxide::{
    dispatching::{Dispatcher, UpdateFilterExt},
    dptree,
    prelude::*,
    types::ParseMode,
};

use crate::{
    config::Config,
    db::telegram::refresh_known_member_snapshots,
    db::{
        StartupMigrationMode, build_pool, check_expected_database, migrate, startup_migration_mode,
        verify_migration_journals,
    },
    features::{self, jobs::worker::WorkerSupervisor},
    llm::genai_transport::GenAiTransport,
    state::AppState,
    telegram::{self, command_handler::handle_command},
};

#[cfg(feature = "spam-sync")]
use crate::features::spam_reputation::SpamReputationStore;
#[cfg(feature = "moderation")]
use crate::features::spam_review::review_delivery_enabled;
#[cfg(feature = "moderation")]
use crate::features::user_profiles::enrichment::spawn_profile_refresh_intent_reconciler;
use crate::features::user_profiles::enrichment::spawn_profile_refresh_workers;
#[cfg(feature = "ask")]
use crate::state;

/// Load the dotenv file honouring an explicit `ENV_FILE`. Operator
/// binaries must use this too: plain `dotenvy::dotenv()` silently
/// ignores `ENV_FILE` and can pick up a different `.env` (wrong
/// database!) than the main process was started with.
pub fn load_env_file() -> anyhow::Result<()> {
    if let Some(path) = std::env::var_os("ENV_FILE") {
        let path = std::path::Path::new(&path);
        dotenvy::from_path(path)
            .map_err(|_| anyhow::anyhow!("failed to load dotenv file {}", path.display()))?;
    } else {
        dotenvy::dotenv().ok();
    }
    Ok(())
}

fn load_environment() -> anyhow::Result<()> {
    load_env_file()?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,teloxide=info".into()),
        )
        .init();

    Ok(())
}

async fn register_workers(
    workers: &mut WorkerSupervisor,
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    #[cfg(feature = "ask")] bot_identity: Option<crate::state::TelegramBotIdentity>,
    #[cfg(feature = "spam-sync")] spam_reputation_store: Option<SpamReputationStore>,
) -> anyhow::Result<(
    AppState,
    crate::features::user_profiles::enrichment::ProfileRefreshQueue,
)> {
    #[cfg(feature = "moderation")]
    if state.config.community.moderation.url_feed_enabled {
        features::url_feeds::spawn_worker(
            workers,
            state.url_feed_snapshot.clone(),
            Arc::clone(&state.config),
        );
    }
    #[cfg(feature = "ask")]
    let state = match bot_identity {
        Some(identity) => state.with_telegram_bot_identity(identity),
        None => state,
    };
    #[cfg(feature = "ask")]
    features::ask::conversation_memory::spawn_memory_expiry_worker(workers, state.pool.clone());
    #[cfg(feature = "spam-sync")]
    let state = match spam_reputation_store {
        Some(store) => state.with_spam_reputation(store),
        None => state,
    };
    #[cfg(feature = "spam-sync")]
    features::spam_reputation::spawn_sync_worker(
        workers,
        state.spam_reputation.clone(),
        state.pool.clone(),
        Arc::clone(&state.config),
    );
    #[cfg(feature = "moderation")]
    if state.config.community.moderation.qr_evidence_enabled {
        features::qr_url::spawn_worker(workers, bot.inner().clone(), state.clone());
    }
    #[cfg(feature = "moderation")]
    features::decision_audit::service::spawn_worker(
        workers,
        bot.inner().clone(),
        state.pool.clone(),
        Arc::clone(&state.config),
    )?;
    let profile_refresh_queue = spawn_profile_refresh_workers(
        workers,
        bot.inner().clone(),
        state.pool.clone(),
        Arc::clone(&state.config),
        #[cfg(feature = "moderation")]
        state.url_feed_snapshot.clone(),
    );
    #[cfg(feature = "moderation")]
    if state.config.new_user_audit_enabled {
        spawn_profile_refresh_intent_reconciler(
            workers,
            state.pool.clone(),
            Arc::clone(&state.config),
            state.url_feed_snapshot.clone(),
        );
    }
    features::spammer_avatar_embeddings::spawn_worker(
        workers,
        bot.inner().clone(),
        state.pool.clone(),
        Arc::clone(&state.config),
    );
    features::sticker_embeddings::spawn_worker(
        workers,
        bot.inner().clone(),
        state.pool.clone(),
        Arc::clone(&state.config),
    );
    #[cfg(feature = "moderation")]
    if state.config.new_user_audit_enabled {
        features::new_user_audit::service::spawn_worker(
            workers,
            bot.inner().clone(),
            state.pool.clone(),
            Arc::clone(&state.config),
        );
    }
    #[cfg(feature = "moderation")]
    if state.config.community.moderation.captcha_enabled
        && !state.config.community.moderation.captcha_dry_run
    {
        features::risk_captcha::spawn_worker(
            workers,
            bot.inner().clone(),
            state.pool.clone(),
            Arc::clone(&state.config),
        );
    }
    #[cfg(feature = "moderation")]
    if state.config.new_user_audit_enabled
        || review_delivery_enabled(&state.config.community.moderation)
    {
        features::spam_review::spawn_delivery_worker(workers, bot.inner().clone(), state.clone());
    }
    #[cfg(feature = "moderation")]
    if state
        .config
        .community
        .chats
        .values()
        .any(|chat| chat.reports)
    {
        features::reports::spawn_delivery_worker(workers, bot.inner().clone(), state.pool.clone());
    }
    #[cfg(feature = "auto-comment")]
    if state.config.community.first_comment.enabled {
        features::first_comment::pipeline::spawn_worker(workers, bot.clone(), state.clone());
    }
    features::memory::service::spawn_post_history_worker(
        workers,
        state.pool.clone(),
        Arc::clone(&state.config),
    );
    features::chat_retrieval::spawn_embedding_worker(
        workers,
        state.pool.clone(),
        Arc::clone(&state.config),
    );
    #[cfg(feature = "voice")]
    features::voice::pipeline::spawn_transcription_worker(workers, bot.clone(), state.clone());
    Ok((state, profile_refresh_queue))
}

pub async fn run() -> anyhow::Result<()> {
    load_environment()?;

    let config = Config::from_env()?;
    // No full Turso runtime exists. Refuse an explicit backend switch
    // rather than silently accepting it while writing to PostgreSQL.
    if let Some(backend) = std::env::var_os("ANATASE_OPS_BACKEND")
        && backend != "postgres"
    {
        anyhow::bail!(
            "ANATASE_OPS_BACKEND supports only postgres for the bot; use the optional Turso shadow manifest for a scoped read-only check"
        );
    }
    if let Some(manifest) = std::env::var_os("ANATASE_TURSO_SHADOW_MANIFEST") {
        #[cfg(not(feature = "search-turso"))]
        {
            let _ = manifest;
            anyhow::bail!("ANATASE_TURSO_SHADOW_MANIFEST requires the search-turso feature");
        }
        #[cfg(feature = "search-turso")]
        {
            let capture_seq = features::search_turso::readiness::probe_manifest(
                std::path::Path::new(&manifest),
                &config.community.instance.id,
                config.discussion_chat_id,
            )
            .await?;
            tracing::info!(
                capture_seq,
                "optional Turso shadow lexical check passed; PostgreSQL remains authoritative"
            );
        }
    }
    config.validate_runtime_secrets()?;
    // Parse the migration startup mode next to the other startup-critical
    // validation, before any Telegram preflight side effects.
    let migration_mode = startup_migration_mode()?;
    #[cfg(feature = "ask")]
    if config.ask_python_sandbox_enabled {
        features::ask::python_sandbox::AskPythonSandbox::validate_runtime(&config).await?;
    }
    tracing::info!(
        instance_id = %config.community.instance.id,
        instance_name = %config.community.instance.display_name,
        risk_profile = ?config.community.moderation.risk_profile,
        "starting configured community instance"
    );
    for chat_id in config.managed_chat_ids() {
        if let Some(chat) = config.chat_by_id(chat_id) {
            tracing::info!(chat_key = %chat.key, chat_id, "managed Telegram chat");
        }
    }
    GenAiTransport::cached(config.llm_proxy_url.as_deref())?;
    let bot = Bot::from_env().parse_mode(ParseMode::Html);
    let me = telegram::preflight::preflight_bot_capabilities(
        &bot,
        &config,
        telegram::preflight::PrivacyPolicy::from_env()?,
    )
    .await?;
    #[cfg(feature = "ask")]
    let bot_identity = if config.community.ask.gateway.mention_enabled
        || config.community.ask.gateway.reply_to_bot_enabled
    {
        let username = me.username_opt().filter(|name| !name.is_empty());
        let has_alias = me
            .active_usernames
            .iter()
            .flatten()
            .any(|name| !name.is_empty());
        if config.community.ask.gateway.mention_enabled && username.is_none() && !has_alias {
            anyhow::bail!(
                "ask.gateway.mention_enabled requires a Telegram bot username from getMe"
            );
        }
        Some(state::TelegramBotIdentity {
            user_id: me.id.0 as i64,
            username: username.map(str::to_owned),
        })
    } else {
        None
    };
    let verified_id = AppState::verified_bot_id(me.id.0)?;
    let pool = build_pool().await?;
    check_expected_database(&pool).await?;
    match migration_mode {
        StartupMigrationMode::Migrate => migrate(&pool).await?,
        StartupMigrationMode::Verify => {
            // Release mode: schema is verified read-only; applying
            // migrations or GRANTs is a separate operator procedure
            // (`migrate` binary) run before startup.
            verify_migration_journals(&pool).await?;
            tracing::info!("startup schema verification passed (verify mode)");
        }
    }
    let health = Arc::new(features::health::HealthRegistry::new());
    features::health::HealthRegistry::install_global(Arc::clone(&health));
    let mut workers = WorkerSupervisor::new();
    #[cfg(feature = "moderation")]
    if config.community.moderation.enabled {
        if let Err(err) =
            features::url_relations::refresh_configured_linked_chats(bot.inner(), &pool, &config)
                .await
        {
            tracing::warn!(%err, "failed to refresh configured Telegram linked chats at startup");
        }
        features::url_relations::spawn_linked_chat_refresh_worker(
            &mut workers,
            bot.inner().clone(),
            pool.clone(),
            config.clone(),
        );
    }
    if let Err(err) = refresh_known_member_snapshots(&bot, &pool, &config).await {
        tracing::warn!(%err, "failed to refresh member snapshots");
    }
    #[cfg(feature = "spam-sync")]
    let spam_reputation_store = if config.community.spam_reputation.enabled {
        let path = config
            .community
            .spam_reputation
            .sqlite_path
            .as_deref()
            .expect("enabled spam reputation config was validated");
        let store = SpamReputationStore::connect_with_permissions(
            path,
            config.community.spam_reputation.sqlite_file_permissions,
        )
        .await?;
        let chat_ids = features::spam_reputation::reputation_chat_ids(&config);
        match store
            .synchronize_instance(&pool, &config.community.instance.id, &chat_ids)
            .await
        {
            Ok(summary) => tracing::info!(
                spammer_count = summary.spammer_count,
                source_decision_count = summary.source_decision_count,
                "synchronized shared spam reputation at startup"
            ),
            Err(err) => {
                tracing::warn!(%err, "initial shared spam reputation sync failed; background worker will retry")
            }
        }
        Some(store)
    } else {
        None
    };

    let mut state = AppState::new(pool, config).with_health(health);
    state.command_usernames = me
        .username_opt()
        .into_iter()
        .chain(me.active_usernames.iter().flatten().map(String::as_str))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
    state.archive_bot_id = Some(verified_id);
    crate::db::polls::spawn(&mut workers, state.pool.clone(), state.config.clone());
    let (mut state, profile_refresh_queue) = register_workers(
        &mut workers,
        &bot,
        state,
        #[cfg(feature = "ask")]
        bot_identity,
        #[cfg(feature = "spam-sync")]
        spam_reputation_store,
    )
    .await?;

    state.health_archive = Some(telegram::archive::HealthArchive::spawn(
        &mut workers,
        state.pool.clone(),
        Arc::clone(&state.config),
    ));

    // Durable ingress: replay updates recorded before a crash or DB
    // outage whose handlers never finished, before polling resumes.
    let replayed = telegram::updates::replay_pending_inbox(
        bot.clone(),
        state.clone(),
        profile_refresh_queue.clone(),
        #[cfg(feature = "ask")]
        me.clone(),
    )
    .await?;
    if replayed > 0 {
        tracing::info!(replayed, "replayed pending inbox updates at startup");
    }

    // Periodic inbox retention for long-running processes (startup
    // replay prunes once; this keeps done/dead rows bounded after).
    {
        use crate::features::jobs::policy::WorkerPollPolicy;
        use crate::features::jobs::worker::{PollOutcome, WorkerId, WorkerSpec, run_poll_worker};
        let prune_pool = state.pool.clone();
        workers.spawn(WorkerId::UpdateInboxPrune, move |shutdown| async move {
            run_poll_worker(
                WorkerSpec::new(WorkerId::UpdateInboxPrune, WorkerPollPolicy::new(3600, 60)),
                shutdown,
                || {
                    let prune_pool = prune_pool.clone();
                    async move {
                        match crate::db::inbox::prune_done(&prune_pool, 7).await {
                            Ok(0) => PollOutcome::Idle,
                            Ok(_) => PollOutcome::Processed,
                            Err(_) => PollOutcome::Failed("inbox_prune_failed"),
                        }
                    }
                },
            )
            .await;
        });
    }

    let handler = telegram::router::build(telegram::router::Routes {
        command: dptree::filter_map(telegram::router::parse_bot_command).endpoint(handle_command),
        message: dptree::endpoint(telegram::updates::handle_message),
        poll: Update::filter_poll().endpoint(telegram::updates::handle_poll_update),
        poll_answer: Update::filter_poll_answer().endpoint(telegram::updates::handle_poll_update),
        reaction: Update::filter_message_reaction_updated()
            .endpoint(telegram::updates::handle_message_reaction),
        reaction_count: Update::filter_message_reaction_count_updated()
            .endpoint(telegram::updates::handle_message_reaction_count),
        edited_message: Update::filter_edited_message()
            .endpoint(telegram::updates::handle_edited_message),
        #[cfg(feature = "moderation")]
        callback: Update::filter_callback_query()
            .endpoint(telegram::callbacks::handle_callback_query),
        chat_member: Update::filter_chat_member().endpoint(telegram::updates::handle_chat_member),
        my_chat_member: Update::filter_my_chat_member()
            .endpoint(telegram::updates::handle_bot_membership_change),
    });

    let mut dispatcher = Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![state, profile_refresh_queue])
        .enable_ctrlc_handler()
        .build();

    // teloxide's ctrlc handler covers SIGINT only; systemd stops
    // services with SIGTERM, which would otherwise kill the process
    // without draining workers or finishing in-flight updates.
    // Route SIGTERM into the same dispatcher shutdown path.
    #[cfg(unix)]
    {
        let shutdown_token = dispatcher.shutdown_token();
        tokio::spawn(async move {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut terminate) => {
                    // Loop like teloxide's own ctrlc handler: a signal
                    // arriving before dispatch starts (Idle) is logged
                    // and listening continues, so a later SIGTERM once
                    // dispatching still shuts down cleanly.
                    while terminate.recv().await.is_some() {
                        tracing::info!("SIGTERM received, shutting down the dispatcher...");
                        match shutdown_token.shutdown() {
                            Ok(done) => {
                                done.await;
                                break;
                            }
                            Err(_) => {
                                tracing::warn!(
                                    "SIGTERM received before dispatching started; will keep listening"
                                );
                            }
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "could not install SIGTERM handler");
                }
            }
        });
    }

    workers.supervise_until(dispatcher.dispatch()).await?;

    Ok(())
}
