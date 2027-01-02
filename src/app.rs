//! Composition root: builds and runs the whole application.
//!
//! Extracted from the binary `src/main.rs`: startup order, worker
//! registration, dispatcher wiring and bounded `WorkerSupervisor` drain.
//! Process stop signals are observed alongside dispatch so setup can be
//! cancelled before polling, while a running dispatcher drains normally.

mod shutdown;
pub(crate) mod worker_plan;

use std::sync::Arc;

use teloxide::{
    dispatching::{DefaultKey, Dispatcher, DispatcherBuilder, UpdateFilterExt},
    dptree,
    prelude::*,
    types::{BotFullInfo, ParseMode},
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
    telegram::{self, command_handler::handle_command_update},
};

#[cfg(feature = "spam-sync")]
use crate::features::spam_reputation::SpamReputationStore;
#[cfg(feature = "moderation")]
use crate::features::user_profiles::enrichment::spawn_profile_refresh_intent_reconciler;
use crate::features::user_profiles::enrichment::spawn_profile_refresh_workers;
#[cfg(feature = "ask")]
use crate::state;

/// The exact runtime dispatcher graph; also used by the local mock
/// differential harness so production endpoint selection cannot drift.
pub(crate) fn production_update_router() -> telegram::router::Handler {
    let handler = ordinary_update_router();
    #[cfg(all(feature = "turso-origin-audit", unix))]
    let handler = refuse_actual_generic_router(handler);
    handler
}

/// Existing ordinary/selected graph. Its observed and filtered update
/// interests must not change when the private actual-owner guard is enabled.
fn ordinary_update_router() -> telegram::router::Handler {
    telegram::router::build(telegram::router::Routes {
        command: dptree::filter_map(telegram::router::parse_bot_command)
            .endpoint(handle_command_update),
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
    })
}

/// Guard the private actual owner without composing a catch-all endpoint.
/// Preserve both observed and filtered interest sets, exact signature and
/// original continuation; a false guard cannot broaden AllowedUpdates.
#[cfg(all(feature = "turso-origin-audit", unix))]
fn refuse_actual_generic_router(handler: telegram::router::Handler) -> telegram::router::Handler {
    use std::ops::ControlFlow;
    let description = handler.description().clone();
    let signature = handler.sig().clone();
    dptree::from_fn_with_description(
        description,
        move |input, cont| {
            let handler = handler.clone();
            async move {
                if input
                    .try_get::<AppState>()
                    .is_some_and(|state| state.archive_ingress.is_actual())
                {
                    return ControlFlow::Break(Err(teloxide::RequestError::Io(
                        std::io::Error::other(
                            "actual receipt owner requires explicit observed adapter",
                        )
                        .into(),
                    )));
                }
                handler.execute(input, cont).await
            }
        },
        signature,
    )
}

#[cfg(all(test, feature = "turso-origin-audit", unix))]
#[test]
fn actual_generic_guard_preserves_ordinary_router_interest_and_signature() {
    let ordinary = ordinary_update_router();
    let guarded = production_update_router();
    // Locked Telorite's DpHandlerDescription equality checks both observed
    // and filtered InterestSet halves (not just listener allowed updates).
    assert_eq!(ordinary.description(), guarded.description());
    assert_eq!(ordinary.sig(), guarded.sig());
}

#[cfg(all(test, feature = "turso-origin-audit", unix))]
#[tokio::test]
async fn actual_generic_guard_preserves_outer_continuation() {
    // False guard must delegate to the original handler with the original
    // dependency map and its one-shot caller continuation, not dispatch in
    // a separate scope or swallow a continuation result.
    let entry: telegram::router::Handler = dptree::entry();
    let result = refuse_actual_generic_router(entry)
        .execute(dptree::deps![42_u32], |input| async move {
            assert_eq!(*input.get::<u32>(), 42);
            std::ops::ControlFlow::Break(Ok(()))
        })
        .await;
    assert!(matches!(result, std::ops::ControlFlow::Break(Ok(()))));
}

/// The same dispatcher graph, with the selected owner consuming every
/// update at its boundary. No selected failure may fall through to generic
/// inbox endpoints. This is test-only and does not change listener admission.
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice",
    feature = "ask"
))]
pub(crate) fn selected_v12_update_router() -> telegram::router::Handler {
    selected_v12_router_boundary(production_update_router())
}

#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice",
    feature = "ask"
))]
fn selected_v12_router_boundary(handler: telegram::router::Handler) -> telegram::router::Handler {
    dptree::entry()
        .branch(dptree::endpoint(
            telegram::router::selected_plan::SelectedV12Intake::endpoint,
        ))
        .branch(handler)
}

/// Native staged startup counterpart to the existing PG snapshot call.
/// Only the exact selected local owner can register this step; ordinary app::run
/// remains PG until the rest of the startup graph is qualified.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn refresh_selected_staged_startup_members(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &AppState,
) -> anyhow::Result<()> {
    state
        .archive_ingress
        .refresh_selected_startup_members(&state.inbox, state.archive_bot_id, bot, &state.config)
        .await
}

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

/// Validate all currently selected local V8 domain bindings before any
/// supervisor task registration. No unsupported active flag can be hidden
/// by an early-disabled return. This is not a full startup registry.
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice"
))]
pub(crate) fn prevalidate_selected_local_workers(state: &AppState) -> anyhow::Result<()> {
    state
        .archive_ingress
        .check_binding(&state.inbox, state.archive_bot_id)?;
    state.archive_ingress.check_staged_profile(&state.config)?;
    // Existing exact V8 binder, not a second local mode.
    state
        .archive_ingress
        .staged_rag_worker(&state.inbox, state.archive_bot_id, &state.config)?;
    state.archive_ingress.staged_embedding_worker(
        &state.inbox,
        state.archive_bot_id,
        &state.config,
    )?;
    anyhow::ensure!(
        state.staged_voice_repo()?.is_some() && state.health_archive.is_none(),
        "native selected worker prevalidation requires voice and unregistered health archive"
    );
    Ok(())
}

/// Complete selected-local registration only for the existing Cursed V11
/// fixture. Never selected by app::run; no new backend or listener choice.
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice"
))]
pub(crate) async fn register_selected_local_workers<F>(
    workers: &mut WorkerSupervisor,
    profile_bot: Bot,
    member_bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: &mut AppState,
    register_voice: F,
) -> anyhow::Result<crate::features::user_profiles::enrichment::ProfileRefreshQueue>
where
    F: FnOnce(&mut WorkerSupervisor, &AppState) -> anyhow::Result<()>,
{
    use crate::{features::user_profiles::enrichment, telegram::archive::HealthArchive};
    prevalidate_selected_local_workers(state)?;
    anyhow::ensure!(
        workers.selected_registration_fresh()
            && state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed()),
        "selected registration needs fresh supervisor and closed PG"
    );
    state
        .archive_ingress
        .staged_health_owner(&state.inbox, state.archive_bot_id, &state.config)?;
    state.archive_ingress.require_selected_poll_maintenance(
        &state.inbox,
        state.archive_bot_id,
        &state.config,
    )?;
    let member_url = member_bot.inner().api_url();
    anyhow::ensure!(
        member_url.scheme() == "http"
            && member_url.host_str() == Some("127.0.0.1")
            && member_url.username().is_empty()
            && member_url.password().is_none(),
        "selected startup requires local member transport"
    );
    // Claim before any startup I/O; a second fresh supervisor must not
    // refresh membership or register a second queue for this same owner.
    let profile = enrichment::SelectedProfileRegistration::claim(profile_bot, state)?;
    // Match the source startup order: observe known member snapshots before
    // the worker graph and before replay. Existing per-user API failures are
    // skipped; storage/identity failure poisons this selected composition.
    let registered = async {
        refresh_selected_staged_startup_members(member_bot, state).await?;
        state.health_archive = Some(HealthArchive::spawn_selected_staged(workers, state)?);
        register_selected_staged_poll_maintenance(workers, state)?;
        let queue = profile.spawn(workers, state)?;
        enrichment::spawn_selected_staged_profile_recovery(
            workers,
            state,
            &queue,
            std::time::Duration::from_secs(
                features::jobs::policy::PROFILE_REFRESH_INTENT_POLL.idle_seconds(),
            ),
            64,
            chrono::Utc::now,
        )?;
        features::memory::service::spawn_selected_staged_history_worker(workers, state)?;
        features::chat_retrieval::spawn_selected_embedding_worker(workers, state.clone())?;
        register_voice(workers, state)?;
        validate_selected_prepared_workers(workers, state, &queue)?;
        Ok::<_, anyhow::Error>(queue)
    }
    .await;
    match registered {
        Ok(queue) => Ok(queue),
        Err(err) => {
            state.health_archive = None;
            workers.shutdown_and_drain().await;
            Err(err)
        }
    }
}

/// The selected fixture startup must prove actual lane census and live,
/// exact same-owner queue bindings before replay. No production PG changes.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn validate_selected_prepared_workers(
    workers: &WorkerSupervisor,
    state: &AppState,
    queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        state.archive_ingress.is_native()
            && state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed()),
        "selected startup requires native owner and closed PG"
    );
    state
        .health_archive
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("selected startup requires health archive"))?
        .require_selected_staged(state)?;
    anyhow::ensure!(
        crate::features::user_profiles::enrichment::require_selected_profile_queue(state, queue)?
            && queue.selected_startup_live(),
        "selected startup requires live owner profile queue"
    );
    workers.require_cursed_native_worker_census(
        state.config.voice.enabled,
        state.config.profile_refresh_concurrency,
    )
}

/// The ordinary startup registry still constructs PostgreSQL-only worker
/// dependencies. An already-selected native projection must never reach
/// it, even if a future staged caller reuses the process bootstrap code.
/// The separately staged native composition/read receipts are not full
/// profile authorization, and no native process is activated here.
pub(crate) fn require_postgres_worker_registration(state: &AppState) -> anyhow::Result<()> {
    anyhow::ensure!(
        !state.archive_ingress.is_native(),
        "PostgreSQL worker registration refuses staged native archive; a qualified full native profile registry is required"
    );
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
    // The ordinary registry is still PG-only until the full native owner
    // and every enabled lane are qualified. The plan conveys requirements,
    // never admission or permission to serve a native database.
    require_postgres_worker_registration(&state)?;
    let pg_pool = state.require_postgres_pool()?.clone();
    // These are pure state updates, not worker registrations or external I/O.
    #[cfg(feature = "ask")]
    let state = match bot_identity {
        Some(identity) => state.with_telegram_bot_identity(identity),
        None => state,
    };
    #[cfg(feature = "spam-sync")]
    let state = match spam_reputation_store {
        Some(store) => state.with_spam_reputation(store),
        None => state,
    };
    use worker_plan::OrdinaryLane;
    let plan = worker_plan::ordinary_worker_plan(
        &state.config,
        #[cfg(feature = "spam-sync")]
        state.spam_reputation.is_some(),
    );
    let mut profile_refresh_queue = None;
    for lane in plan {
        match lane {
            #[cfg(feature = "moderation")]
            OrdinaryLane::UrlFeed => features::url_feeds::spawn_worker(
                workers,
                state.url_feed_snapshot.clone(),
                Arc::clone(&state.config),
            ),
            #[cfg(feature = "ask")]
            OrdinaryLane::AskMemoryExpiry => {
                features::ask::conversation_memory::spawn_memory_expiry_worker(
                    workers,
                    pg_pool.clone(),
                )
            }
            #[cfg(feature = "spam-sync")]
            OrdinaryLane::SpamReputationSync => features::spam_reputation::spawn_sync_worker(
                workers,
                state.spam_reputation.clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            #[cfg(feature = "moderation")]
            OrdinaryLane::QrEvidenceAndShadow => {
                features::qr_url::spawn_worker(workers, bot.inner().clone(), state.clone())?
            }
            #[cfg(feature = "moderation")]
            OrdinaryLane::DecisionAudit => features::decision_audit::service::spawn_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            )?,
            OrdinaryLane::ProfileRefresh => {
                profile_refresh_queue = Some(spawn_profile_refresh_workers(
                    workers,
                    bot.inner().clone(),
                    pg_pool.clone(),
                    Arc::clone(&state.config),
                    #[cfg(feature = "moderation")]
                    state.url_feed_snapshot.clone(),
                ));
            }
            #[cfg(feature = "moderation")]
            OrdinaryLane::ProfileRefreshReconciler => spawn_profile_refresh_intent_reconciler(
                workers,
                pg_pool.clone(),
                Arc::clone(&state.config),
                state.url_feed_snapshot.clone(),
            ),
            OrdinaryLane::AvatarEmbedding => features::spammer_avatar_embeddings::spawn_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            OrdinaryLane::StickerEmbedding => features::sticker_embeddings::spawn_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            #[cfg(feature = "moderation")]
            OrdinaryLane::NewUserAudit => features::new_user_audit::service::spawn_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            #[cfg(feature = "moderation")]
            OrdinaryLane::RiskCaptchaLifecycle => features::risk_captcha::spawn_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            #[cfg(feature = "moderation")]
            OrdinaryLane::SpamReviewDelivery => features::spam_review::spawn_delivery_worker(
                workers,
                bot.inner().clone(),
                state.clone(),
            )?,
            #[cfg(feature = "moderation")]
            OrdinaryLane::ReportDelivery => features::reports::spawn_delivery_worker(
                workers,
                bot.inner().clone(),
                pg_pool.clone(),
            ),
            #[cfg(feature = "auto-comment")]
            OrdinaryLane::FirstComment => features::first_comment::pipeline::spawn_worker(
                workers,
                bot.clone(),
                state.clone(),
            )?,
            OrdinaryLane::PostHistory => features::memory::service::spawn_post_history_worker(
                workers,
                pg_pool.clone(),
                Arc::clone(&state.config),
            ),
            OrdinaryLane::ChatRetrievalEmbedding => {
                features::chat_retrieval::spawn_selected_embedding_worker(workers, state.clone())?
            }
            #[cfg(feature = "voice")]
            OrdinaryLane::VoiceTranscription => {
                features::voice::pipeline::spawn_transcription_worker(
                    workers,
                    bot.clone(),
                    state.clone(),
                )
            }
        }
    }
    Ok((
        state,
        profile_refresh_queue.ok_or_else(|| {
            anyhow::anyhow!("ordinary worker plan omitted profile refresh registration")
        })?,
    ))
}

/// Shared periodic inbox retention. The database is the per-instance
/// retention boundary, like the existing PostgreSQL operation; pending
/// replay remains independently scoped to the verified bot.
fn spawn_inbox_retention(
    workers: &mut WorkerSupervisor,
    prune_inbox: crate::db::inbox::InboxStore,
) {
    use crate::features::jobs::policy::WorkerPollPolicy;
    use crate::features::jobs::worker::{PollOutcome, WorkerId, WorkerSpec, run_poll_worker};
    workers.spawn(WorkerId::UpdateInboxPrune, move |shutdown| async move {
        run_poll_worker(
            WorkerSpec::new(WorkerId::UpdateInboxPrune, WorkerPollPolicy::new(3600, 60)),
            shutdown,
            || {
                let prune_inbox = prune_inbox.clone();
                async move {
                    match prune_inbox.prune_done(7).await {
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

/// Register the selected original poll lane before startup replay. Terminal
/// update retention is deliberately registered only after replay by the
/// common startup tail. No new mode or backend admission.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn register_selected_staged_poll_maintenance(
    workers: &mut WorkerSupervisor,
    state: &AppState,
) -> anyhow::Result<()> {
    use crate::features::jobs::worker::WorkerId;
    state.archive_ingress.require_selected_poll_maintenance(
        &state.inbox,
        state.archive_bot_id,
        &state.config,
    )?;
    anyhow::ensure!(
        workers.registered_count(WorkerId::PollInbox) == 0
            && workers.registered_count(WorkerId::UpdateInboxPrune) == 0,
        "selected maintenance lanes already registered"
    );
    let selected = state.clone();
    crate::db::polls::spawn_maintenance(workers, move || {
        let selected = selected.clone();
        async move {
            selected
                .archive_ingress
                .maintain_selected_startup_polls(
                    &selected.inbox,
                    selected.archive_bot_id,
                    &selected.config,
                )
                .await?;
            Ok(())
        }
    });
    Ok(())
}

/// Direct selected maintenance component tests still use both lanes. The
/// common prepared startup instead starts retention only after replay.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn register_selected_staged_maintenance(
    workers: &mut WorkerSupervisor,
    state: &AppState,
) -> anyhow::Result<()> {
    register_selected_staged_poll_maintenance(workers, state)?;
    spawn_inbox_retention(workers, state.inbox.clone());
    Ok(())
}

type PreparedDispatcherBuilder = DispatcherBuilder<
    teloxide::adaptors::DefaultParseMode<Bot>,
    teloxide::RequestError,
    DefaultKey,
>;

/// Replay and dispatch are selected together. The only generic inbox mode
/// in a non-test build is PostgreSQL; old local fixture replay is explicitly
/// distinct from the receipt-backed selected V12 mode. A future actual
/// owner must provide its own validated receipt-backed mode, not reuse the
/// synthetic variants or select generic replay on missing intake.
enum PreparedInboxMode {
    Postgres,
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    SelectedLocalLegacy,
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    SelectedV12(telegram::router::selected_plan::SelectedV12Intake),
}

/// Shared tail of startup, after the backend-specific owner and domain
/// workers have been admitted and the health lane is installed. Preserve
/// replay-before-intake and retention-after-replay, and construct the
/// same dispatcher/dependencies. Process signal registration and actual
/// listener selection stay with the caller. This does not open a database,
/// select an unqualified backend, or admit any network listener.
async fn prepare_dispatcher(
    workers: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    mut state: AppState,
    profile_refresh_queue: crate::features::user_profiles::enrichment::ProfileRefreshQueue,
    me: &BotFullInfo,
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    selected_v12: Option<telegram::router::selected_plan::SelectedV12Intake>,
) -> anyhow::Result<(PreparedDispatcherBuilder, usize)> {
    let validated = (|| {
        anyhow::ensure!(
            !state.archive_ingress.is_actual(),
            "actual receipt owner is not admitted to ordinary dispatcher"
        );
        #[cfg(all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "voice",
            feature = "ask"
        ))]
        if selected_v12.is_some() {
            anyhow::ensure!(
                state.archive_ingress.is_native(),
                "V12 requires selected native owner"
            );
        }
        let verified_id = AppState::verified_bot_id(me.id.0)?;
        anyhow::ensure!(
            state.archive_bot_id == Some(verified_id),
            "prepared dispatcher bot identity mismatch"
        );
        state
            .archive_ingress
            .check_binding(&state.inbox, state.archive_bot_id)?;
        state.archive_ingress.check_staged_profile(&state.config)?;
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        if state.archive_ingress.is_native() {
            validate_selected_prepared_workers(workers, &state, &profile_refresh_queue)?;
            #[cfg(all(feature = "voice", feature = "ask"))]
            if let Some(intake) = selected_v12 {
                return Ok((verified_id, PreparedInboxMode::SelectedV12(intake)));
            }
            return Ok((verified_id, PreparedInboxMode::SelectedLocalLegacy));
        }
        require_postgres_worker_registration(&state)?;
        Ok::<_, anyhow::Error>((verified_id, PreparedInboxMode::Postgres))
    })();
    let (verified_id, inbox_mode) = match validated {
        Ok(prepared) => prepared,
        Err(err) => {
            workers.shutdown_and_drain().await;
            return Err(err);
        }
    };
    state.command_usernames = me
        .username_opt()
        .into_iter()
        .chain(me.active_usernames.iter().flatten().map(String::as_str))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
    let replay_result = match &inbox_mode {
        PreparedInboxMode::Postgres => {
            telegram::updates::replay_pending_inbox(
                bot.clone(),
                state.clone(),
                profile_refresh_queue.clone(),
                #[cfg(feature = "ask")]
                me.clone(),
            )
            .await
        }
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        PreparedInboxMode::SelectedLocalLegacy => {
            workers
                .supervise_selected_phase(telegram::updates::replay_pending_inbox(
                    bot.clone(),
                    state.clone(),
                    profile_refresh_queue.clone(),
                    #[cfg(feature = "ask")]
                    me.clone(),
                ))
                .await?
        }
        #[cfg(all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "voice",
            feature = "ask"
        ))]
        PreparedInboxMode::SelectedV12(intake) => {
            workers
                .supervise_selected_phase(intake.replay_startup(
                    &bot,
                    &state,
                    &profile_refresh_queue,
                    me,
                ))
                .await?
        }
    };
    let replayed = match replay_result {
        Ok(count) => count,
        Err(err) => {
            workers.shutdown_and_drain().await;
            return Err(err);
        }
    };
    if replayed > 0 {
        tracing::info!(replayed, "replayed pending inbox updates at startup");
    }
    // The chosen mode owns both replay and its resulting graph/retention.
    // There is no implicit fall-through from receipt-backed replay to the
    // generic inbox graph or prune worker.
    let builder = match finish_prepared_dispatcher(
        workers,
        bot,
        state,
        profile_refresh_queue,
        verified_id,
        inbox_mode,
    )
    .await
    {
        Ok(builder) => builder,
        Err(err) => {
            workers.shutdown_and_drain().await;
            return Err(err);
        }
    };
    Ok((builder, replayed))
}

/// Shared graph/dependency construction after successful, owner-appropriate
/// replay. This only prepares the builder; it opens no listener.
async fn finish_prepared_dispatcher(
    workers: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    profile_refresh_queue: crate::features::user_profiles::enrichment::ProfileRefreshQueue,
    verified_id: i64,
    inbox_mode: PreparedInboxMode,
) -> anyhow::Result<PreparedDispatcherBuilder> {
    let _ = verified_id;
    Ok(match inbox_mode {
        PreparedInboxMode::Postgres => {
            spawn_inbox_retention(workers, state.inbox.clone());
            let handler = production_update_router();
            // Programmable rules retain their existing PostgreSQL owner.
            // Selected native fixtures are deliberately not admitted here.
            #[cfg(feature = "rules")]
            let handler = features::rules::ingress::attach(
                handler,
                workers,
                &state,
                state.require_postgres_pool()?,
                verified_id,
            )
            .await;
            Dispatcher::builder(bot, handler)
                .dependencies(dptree::deps![state, profile_refresh_queue])
        }
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        PreparedInboxMode::SelectedLocalLegacy => {
            spawn_inbox_retention(workers, state.inbox.clone());
            // Legacy selected fixture only. Retain the identity fence before
            // its old generic routes. The actual owner cannot use this mode.
            let handler = dptree::entry()
                .branch(
                    dptree::filter(move |current: BotFullInfo| {
                        AppState::verified_bot_id(current.id.0).ok() != Some(verified_id)
                    })
                    .endpoint(|| async {
                        Err(teloxide::RequestError::Io(
                            std::io::Error::other("prepared dispatcher identity changed").into(),
                        ))
                    }),
                )
                .branch(production_update_router());
            Dispatcher::builder(bot, handler)
                .dependencies(dptree::deps![state, profile_refresh_queue])
        }
        #[cfg(all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "voice",
            feature = "ask"
        ))]
        PreparedInboxMode::SelectedV12(intake) => {
            let handler = selected_v12_router_boundary(production_update_router());
            Dispatcher::builder(bot, handler).dependencies(dptree::deps![
                state,
                profile_refresh_queue,
                intake
            ])
        }
    })
}

/// Local use of the shared startup tail. The caller supplies its strictly
/// loopback-only listener, never default polling or a public listener.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn prepare_selected_dispatcher(
    workers: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    profile_refresh_queue: crate::features::user_profiles::enrichment::ProfileRefreshQueue,
    me: &BotFullInfo,
) -> anyhow::Result<(PreparedDispatcherBuilder, usize)> {
    let validated = (|| {
        anyhow::ensure!(
            state.archive_ingress.is_native(),
            "selected local dispatcher requires native owner"
        );
        let url = bot.inner().api_url();
        anyhow::ensure!(
            url.scheme() == "http"
                && url.host_str() == Some("127.0.0.1")
                && url.username().is_empty()
                && url.password().is_none(),
            "selected dispatcher requires local Telegram transport"
        );
        Ok::<(), anyhow::Error>(())
    })();
    if let Err(err) = validated {
        workers.shutdown_and_drain().await;
        return Err(err);
    }
    prepare_dispatcher(
        workers,
        bot,
        state,
        profile_refresh_queue,
        me,
        #[cfg(all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "voice",
            feature = "ask"
        ))]
        None,
    )
    .await
}

/// Only used by the private selected fixture; it cannot start an external
/// listener. Replay is still supervised by the shared startup tail.
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice",
    feature = "ask"
))]
pub(crate) async fn prepare_selected_v12_dispatcher(
    workers: &mut WorkerSupervisor,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    profile_refresh_queue: crate::features::user_profiles::enrichment::ProfileRefreshQueue,
    me: &BotFullInfo,
    intake: telegram::router::selected_plan::SelectedV12Intake,
) -> anyhow::Result<(PreparedDispatcherBuilder, usize)> {
    intake
        .protect_startup(async {
            let url = bot.inner().api_url();
            if intake.is_failed()
                || !(state.archive_ingress.is_native()
                    && url.scheme() == "http"
                    && url.host_str() == Some("127.0.0.1")
                    && url.username().is_empty()
                    && url.password().is_none())
            {
                workers.shutdown_and_drain().await;
                anyhow::bail!("selected dispatcher requires live local native transport");
            }
            prepare_dispatcher(
                workers,
                bot,
                state,
                profile_refresh_queue,
                me,
                Some(intake.clone()),
            )
            .await
        })
        .await
}

/// Private finite local foreground: observe the sticky fault before polling
/// and drop the owned future before draining the existing worker supervisor.
#[cfg(all(
    test,
    feature = "turso-ops",
    feature = "search-turso",
    feature = "voice",
    feature = "ask"
))]
pub(crate) async fn supervise_selected_v12_foreground<F>(
    workers: &mut WorkerSupervisor,
    intake: &telegram::router::selected_plan::SelectedV12Intake,
    foreground: F,
) -> anyhow::Result<()>
where
    F: std::future::Future<Output = ()>,
{
    let result = workers
        .supervise_selected_phase(async {
            tokio::select! {
                biased;
                _ = intake.wait_failed() => anyhow::bail!("selected intake fault"),
                _ = foreground => {
                    anyhow::ensure!(!intake.is_failed(), "selected intake fault");
                    Ok(())
                }
            }
        })
        .await;
    let result = result?;
    workers.shutdown_and_drain().await;
    result
}

/// Check the same backend restriction in the pre-restart validator and
/// the bot process. This does not select or initialize a backend.
pub fn validate_ops_backend() -> anyhow::Result<()> {
    // No full Turso runtime exists. Refuse an explicit backend switch
    // rather than silently accepting it while writing to PostgreSQL.
    if let Some(backend) = std::env::var_os("ANATASE_OPS_BACKEND")
        && backend != "postgres"
    {
        anyhow::bail!(
            "ANATASE_OPS_BACKEND supports only postgres for the bot; use the optional Turso shadow manifest for a scoped read-only check"
        );
    }
    Ok(())
}

/// Prepare the ordinary PostgreSQL workers and startup services. The same
/// supervisor owns all registrations, including the early linked-chat lane.
/// A later setup failure must drain earlier workers before returning, not
/// leave them to JoinSet's abort-on-drop. No backend selection occurs here.
async fn prepare_postgres_workers(
    workers: &mut WorkerSupervisor,
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    #[cfg(feature = "ask")] bot_identity: Option<state::TelegramBotIdentity>,
) -> anyhow::Result<(
    AppState,
    crate::features::user_profiles::enrichment::ProfileRefreshQueue,
)> {
    let prepared = async {
        require_postgres_worker_registration(&state)?;
        let pool = state.require_postgres_pool()?.clone();
        let config = Arc::clone(&state.config);
        #[cfg(feature = "moderation")]
        if config.community.moderation.enabled {
            if let Err(err) =
                features::url_relations::refresh_configured_linked_chats(bot.inner(), &pool, &config)
                    .await
            {
                tracing::warn!(%err, "failed to refresh configured Telegram linked chats at startup");
            }
            features::url_relations::spawn_linked_chat_refresh_worker(
                workers,
                bot.inner().clone(),
                pool.clone(),
                (*config).clone(),
            );
        }
        if let Err(err) = refresh_known_member_snapshots(bot, &pool, &config).await {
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

        crate::db::polls::spawn(
            workers,
            state.require_postgres_pool()?.clone(),
            state.config.clone(),
        );
        let (mut state, profile_refresh_queue) = register_workers(
            workers,
            bot,
            state,
            #[cfg(feature = "ask")]
            bot_identity,
            #[cfg(feature = "spam-sync")]
            spam_reputation_store,
        )
        .await?;

        state.health_archive = Some(telegram::archive::HealthArchive::spawn(
            workers,
            state.require_postgres_pool()?.clone(),
            Arc::clone(&state.config),
        ));

        Ok::<_, anyhow::Error>((state, profile_refresh_queue))
    }
    .await;
    if prepared.is_err() {
        workers.shutdown_and_drain().await;
    }
    prepared
}

pub async fn run() -> anyhow::Result<()> {
    load_environment()?;

    let config = Config::from_env()?;
    validate_ops_backend()?;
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
    let mut state = AppState::new(pool, config).with_health(health);
    state.command_usernames = me
        .username_opt()
        .into_iter()
        .chain(me.active_usernames.iter().flatten().map(String::as_str))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
    state.archive_bot_id = Some(verified_id);
    let (state, profile_refresh_queue) = prepare_postgres_workers(
        &mut workers,
        &bot,
        state,
        #[cfg(feature = "ask")]
        bot_identity,
    )
    .await?;

    let (builder, _replayed) = prepare_dispatcher(
        &mut workers,
        bot,
        state,
        profile_refresh_queue,
        &me,
        #[cfg(all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "voice",
            feature = "ask"
        ))]
        None,
    )
    .await?;
    let mut dispatcher = builder.build();
    let shutdown_token = dispatcher.shutdown_token();
    workers
        .supervise_until(shutdown::dispatch_until_stop(
            dispatcher.dispatch(),
            shutdown_token,
            shutdown::process_stop(),
        ))
        .await?;

    Ok(())
}
