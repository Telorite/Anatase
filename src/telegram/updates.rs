use teloxide::{
    prelude::*,
    types::{ChatMemberUpdated, MessageReactionCountUpdated, MessageReactionUpdated},
};

use crate::{
    features::{
        ingest::{IngressOutcome, is_managed_chat, managed_chat_allows},
        member_greetings::handle_chat_member_update,
        service_message_cleanup::maybe_delete_join_leave_message,
        user_profiles::enrichment::{ProfileRefreshEnqueueResult, ProfileRefreshQueue},
    },
    state::AppState,
    telegram::command_handler::handle_reply_user_stats_command,
};

#[cfg(feature = "auto-comment")]
use crate::features::first_comment::pipeline::maybe_comment_post;
#[cfg(feature = "voice")]
use crate::features::voice::pipeline::maybe_transcribe_voice;
#[cfg(feature = "ask")]
use teloxide::types::BotFullInfo;

/// Durable-ingress gate: record the update under (bot_id, update_id)
/// BEFORE processing. `Tracked(bot_id)` means this row must be
/// finished via `inbox_finish`; `Skip` means an identical update was
/// already processed successfully (redelivery is a no-op);
/// `NoRecord` means no verified bot identity is bound (operator/test
/// contexts), so processing continues without an inbox row.
pub(crate) enum InboxGate {
    Tracked(i64),
    Skip,
    NoRecord,
}

pub(crate) async fn archive_delivery_guard(
    state: &AppState,
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, teloxide::RequestError> {
    async {
        state.archive_ingress.check_staged_profile(&state.config)?;
        state
            .archive_ingress
            .delivery_guard(&state.inbox, state.archive_bot_id)
            .await
    }
    .await
    .map_err(|err| {
        crate::engine::diagnose("archive_delivery_guard", &err);
        teloxide::RequestError::Io(
            std::io::Error::other("archive repository identity unavailable").into(),
        )
    })
}

pub(crate) async fn inbox_gate(
    state: &AppState,
    update: &Update,
    kind: &str,
) -> Result<InboxGate, teloxide::RequestError> {
    let Some(bot_id) = state.archive_bot_id else {
        return Ok(InboxGate::NoRecord);
    };
    let payload = serde_json::to_value(update).map_err(|_| {
        teloxide::RequestError::Io(std::io::Error::other("update serialization failed").into())
    })?;
    match state
        .inbox
        .record_update(bot_id, update.id.0 as i64, kind, payload)
        .await
    {
        Ok(crate::db::inbox::InboxDecision::AlreadyDone) => Ok(InboxGate::Skip),
        Ok(_) => Ok(InboxGate::Tracked(bot_id)),
        Err(err) => {
            crate::engine::diagnose("inbox_record", &err);
            tracing::error!(%err, kind, update_id = update.id.0, "failed to record update in inbox");
            Err(teloxide::RequestError::Io(
                std::io::Error::other("update inbox unavailable").into(),
            ))
        }
    }
}

pub(crate) async fn inbox_finish(
    state: &AppState,
    gate: &InboxGate,
    update_id: u32,
    result: &ResponseResult<()>,
) {
    let InboxGate::Tracked(bot_id) = gate else {
        return;
    };
    match result {
        Ok(()) => {
            if let Err(err) = state.inbox.mark_done(*bot_id, update_id as i64).await {
                // Row stays pending and will be replayed idempotently.
                tracing::warn!(%err, update_id, "failed to mark inbox update done; will replay");
            }
        }
        Err(err) => {
            let class = match err {
                teloxide::RequestError::RetryAfter(_) => "retry_after",
                teloxide::RequestError::Api(_) => "api",
                _ => "io",
            };
            if let Err(mark_err) = state
                .inbox
                .record_failure(*bot_id, update_id as i64, class)
                .await
            {
                tracing::warn!(%mark_err, update_id, "failed to record inbox failure");
            }
        }
    }
}

pub async fn handle_message_reaction(
    update: Update,
    reaction: MessageReactionUpdated,
    state: AppState,
) -> ResponseResult<()> {
    let _archive_delivery = archive_delivery_guard(&state).await?;
    // Record only managed-ingest traffic (same check the inner
    // handler runs first); unmanaged updates leave no inbox trace.
    if !managed_chat_allows(&state.config, reaction.chat.id.0, |chat| chat.ingest) {
        return handle_message_reaction_inner(reaction, state, update.id.0).await;
    }
    let gate = inbox_gate(&state, &update, "message_reaction").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result = handle_message_reaction_inner(reaction, state.clone(), update.id.0).await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

async fn handle_message_reaction_inner(
    reaction: MessageReactionUpdated,
    state: AppState,
    update_id: u32,
) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, reaction.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // A failed durable write must not be masked as success: retry
    // transient failures, then surface the error like message ingest.
    let mut attempt = 0u32;
    loop {
        match state
            .archive_ingress
            .reaction(
                &reaction,
                &state.config,
                state
                    .archive_bot_id
                    .map(|id| crate::db::telegram::ReactionUpdateIdentity::new(id, update_id)),
            )
            .await
        {
            Ok(()) => return Ok(()),
            Err(err) => {
                attempt += 1;
                crate::engine::diagnose("save_message_reaction", &err);
                if attempt >= 3 {
                    tracing::error!(%err, chat_id = reaction.chat.id.0, "failed to save message reaction after retries");
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("message reaction storage unavailable").into(),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1))).await;
            }
        }
    }
}

pub async fn handle_message_reaction_count(
    update: Update,
    reaction_count: MessageReactionCountUpdated,
    state: AppState,
) -> ResponseResult<()> {
    let _archive_delivery = archive_delivery_guard(&state).await?;
    if !managed_chat_allows(&state.config, reaction_count.chat.id.0, |chat| chat.ingest) {
        return handle_message_reaction_count_inner(reaction_count, state, update.id.0).await;
    }
    let gate = inbox_gate(&state, &update, "message_reaction_count").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result =
        handle_message_reaction_count_inner(reaction_count, state.clone(), update.id.0).await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

async fn handle_message_reaction_count_inner(
    reaction_count: MessageReactionCountUpdated,
    state: AppState,
    update_id: u32,
) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, reaction_count.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // Same contract as save_message_reaction: never mask a failed
    // durable write as success.
    let mut attempt = 0u32;
    loop {
        match state
            .archive_ingress
            .reaction_count(
                &reaction_count,
                &state.config,
                state
                    .archive_bot_id
                    .map(|id| crate::db::telegram::ReactionUpdateIdentity::new(id, update_id)),
            )
            .await
        {
            Ok(()) => return Ok(()),
            Err(err) => {
                attempt += 1;
                crate::engine::diagnose("save_message_reaction_count", &err);
                if attempt >= 3 {
                    tracing::error!(%err, chat_id = reaction_count.chat.id.0, "failed to save message reaction count after retries");
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("message reaction count storage unavailable").into(),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1))).await;
            }
        }
    }
}

pub async fn handle_chat_member(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    member: ChatMemberUpdated,
    state: AppState,
    update: Update,
) -> ResponseResult<()> {
    let _archive_delivery = archive_delivery_guard(&state).await?;
    if !is_managed_chat(&state.config, member.chat.id.0) {
        return crate::telegram::archive::scope(
            &state.clone(),
            handle_chat_member_scoped(bot, member, state),
        )
        .await;
    }
    let gate = inbox_gate(&state, &update, "chat_member").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result = crate::telegram::archive::scope(
        &state.clone(),
        handle_chat_member_scoped(bot, member, state.clone()),
    )
    .await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

async fn handle_chat_member_scoped(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    member: ChatMemberUpdated,
    state: AppState,
) -> ResponseResult<()> {
    if !is_managed_chat(&state.config, member.chat.id.0) {
        return Ok(());
    }
    if managed_chat_allows(&state.config, member.chat.id.0, |chat| chat.ingest) {
        // The greeting/farewell effect below must not run without the
        // durable membership record; surface the failure instead of
        // masking it as success.
        let mut attempt = 0u32;
        loop {
            match state.archive_ingress.member(&member, &state.config).await {
                Ok(()) => break,
                Err(err) => {
                    attempt += 1;
                    crate::engine::diagnose("save_chat_member_event", &err);
                    if attempt >= 3 {
                        tracing::error!(%err, chat_id = member.chat.id.0, "failed to save chat member event after retries");
                        return Err(teloxide::RequestError::Io(
                            std::io::Error::other("chat member storage unavailable").into(),
                        ));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1)))
                        .await;
                }
            }
        }
    }
    // Native staging admission disables unported welcome/farewell effects.
    if state.archive_ingress.is_native() {
        return Ok(());
    }
    if let Err(err) = handle_chat_member_update(&bot, &member, &state.config).await {
        tracing::warn!(%err, chat_id = member.chat.id.0, "failed to send configured welcome or farewell message");
    }

    Ok(())
}

pub async fn handle_poll_update(update: Update, state: AppState) -> ResponseResult<()> {
    let _archive_delivery = archive_delivery_guard(&state).await?;
    let Some(bot) = state.archive_bot_id else {
        return Ok(());
    };
    for attempt in 0..3 {
        match state
            .archive_ingress
            .poll(&update, bot, &state.config)
            .await
        {
            Ok(changed) => {
                tracing::debug!(update_id = update.id.0, changed, "poll event processed");
                return Ok(());
            }
            Err(err) => {
                crate::engine::diagnose("poll_update", &err);
                if attempt == 2 {
                    tracing::error!(
                        update_id = update.id.0,
                        "poll update could not be committed"
                    );
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("poll storage unavailable").into(),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100 << attempt)).await;
            }
        }
    }
    Ok(())
}

/// Actual synthetic polling admission: genuine ordered observation and
/// its one retained request enter through the AppState's exact bound owner.
/// The archive/receipt/cursor transaction and external checkpoint complete
/// BEFORE the update may be yielded to the message handler.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn admit_actual_observed_message(
    state: &AppState,
    request: crate::db::RetainedSyntheticRequest,
    observation: &teloxide::update_listeners::DurablePollObservation,
    received_at: i64,
) -> anyhow::Result<crate::db::ActualCommittedDispatch> {
    let owner = state.actual_receipt_owner()?.clone();
    let teloxide::types::UpdateKind::Message(msg) = &observation.update().kind else {
        anyhow::bail!("actual synthetic observed route requires ordinary message")
    };
    anyhow::ensure!(
        !msg.chat.is_private()
            && managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest),
        "actual synthetic observed message scope differs"
    );
    crate::db::commit_actual_synthetic_observation(
        owner,
        request,
        &state.config,
        observation,
        received_at,
    )
    .await
}

/// Private synthetic visitor only: the genuine yielded update and opaque
/// actual commit receipt visit the SAME scoped message handler. Ordinary
/// public message routing cannot create or supply this receipt.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn dispatch_actual_committed_message(
    update: Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
    receipt: crate::db::ActualCommittedDispatch,
) -> ResponseResult<()> {
    let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("actual committed visitor requires message").into(),
        ));
    };
    let msg = msg.clone();
    crate::telegram::archive::scope(
        &state.clone(),
        handle_message_scoped(
            update,
            bot,
            msg,
            state,
            profile_refresh_queue,
            #[cfg(feature = "ask")]
            me,
            Some(receipt),
        ),
    )
    .await
}

pub async fn handle_message(
    update: Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
) -> ResponseResult<()> {
    crate::telegram::archive::scope(
        &state.clone(),
        handle_message_scoped(
            update,
            bot,
            msg,
            state,
            profile_refresh_queue,
            #[cfg(feature = "ask")]
            me,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            None,
        ),
    )
    .await
}

async fn handle_message_scoped(
    update: Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
    #[cfg(all(feature = "turso-origin-audit", unix))] actual_receipt: Option<
        crate::db::ActualCommittedDispatch,
    >,
) -> ResponseResult<()> {
    #[cfg(all(feature = "turso-origin-audit", unix))]
    {
        if state.archive_ingress.is_actual() {
            // The archive-only actual effect is already terminal, including
            // inbox and cursor. Do not run generic mark_done, archive again,
            // profile/voice/Ask or any unqualified downstream handler.
            let check = async {
                let owner = state.actual_receipt_owner()?;
                let receipt = actual_receipt.ok_or_else(|| anyhow::anyhow!("actual message has no committed observation receipt"))?;
                anyhow::ensure!(
                    matches!(&update.kind, teloxide::types::UpdateKind::Message(value) if value == &msg)
                        && !msg.chat.is_private()
                        && managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest),
                    "actual committed message visitor scope differs"
                );
                receipt.confirm_message(owner, &update).await
            }.await;
            return check.map_err(|_| {
                teloxide::RequestError::Io(
                    std::io::Error::other("actual committed archive visitor refused").into(),
                )
            });
        }
        // Never reinterpret an actual receipt as generic PG/native work.
        if actual_receipt.is_some() {
            return Err(teloxide::RequestError::Io(
                std::io::Error::other("actual receipt requires bound actual archive").into(),
            ));
        }
    }
    let _archive_delivery = archive_delivery_guard(&state).await?;
    if state.archive_ingress.rejects_update(&update) {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported staged archive route").into(),
        ));
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    crate::features::user_profiles::enrichment::require_selected_profile_queue(
        &state,
        &profile_refresh_queue,
    )
    .map_err(|err| {
        crate::engine::diagnose("native_profile_queue_admission", &err);
        teloxide::RequestError::Io(std::io::Error::other("native profile queue unavailable").into())
    })?;
    let private_gateway_allowed = msg.chat.is_private()
        && state.config.community.ask.gateway.private_messages_enabled
        && msg.from.as_ref().is_some_and(|user| {
            state
                .config
                .ask_private_user_ids
                .contains(&(user.id.0 as i64))
        });
    if !is_managed_chat(&state.config, msg.chat.id.0) && !private_gateway_allowed {
        tracing::debug!(chat_id = msg.chat.id.0, "ignored message from unknown chat");
        return Ok(());
    }
    // Record durably only after the managed/private-gateway scope
    // checks: unmanaged traffic must not pile up in the inbox.
    let gate = inbox_gate(&state, &update, "message").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result = handle_message_processing(
        i64::from(update.id.0),
        bot,
        msg,
        state.clone(),
        profile_refresh_queue,
        #[cfg(feature = "ask")]
        me,
        private_gateway_allowed,
    )
    .await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn handle_message_processing(
    update_id: i64,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
    private_gateway_allowed: bool,
) -> ResponseResult<()> {
    #[cfg(not(feature = "ask"))]
    let _ = private_gateway_allowed;
    #[cfg(all(feature = "voice", feature = "turso-ops"))]
    let native_voice_ingress = crate::features::voice::pipeline::staged_voice_ingress_candidate(
        &msg, &state,
    )
    .map_err(|err| {
        crate::engine::diagnose("native_voice_admission", &err);
        teloxide::RequestError::Io(
            std::io::Error::other("native voice admission unavailable").into(),
        )
    })?;
    let mut message_ingested = false;
    if !msg.chat.is_private() {
        if !state.archive_ingress.is_native() {
            maybe_delete_join_leave_message(&bot, &msg, &state.config).await;
        }
        // Transient DB failures retry before giving up: swallowing the
        // first error here silently drops the update for every downstream
        // pipeline (ask/voice/stats) because the handler returns Ok.
        let mut attempt = 0u32;
        loop {
            let archive_result = {
                #[cfg(all(feature = "voice", feature = "turso-ops"))]
                {
                    if native_voice_ingress {
                        state
                            .archive_ingress
                            .ingest_message_for_native_voice(&msg, &state.config, Some(update_id))
                            .await
                    } else {
                        state
                            .archive_ingress
                            .ingest_message(&msg, &state.config, Some(update_id))
                            .await
                    }
                }
                #[cfg(not(all(feature = "voice", feature = "turso-ops")))]
                state
                    .archive_ingress
                    .ingest_message(&msg, &state.config, Some(update_id))
                    .await
            };
            match archive_result {
                Ok(IngressOutcome::Persisted(_)) => {
                    message_ingested = true;
                    break;
                }
                // Ask activation is independently gated by ask_enabled and
                // chats.<key>.ask, so ingest=false must not suppress an explicit
                // mention or direct reply trigger.
                Ok(IngressOutcome::Ignored { .. }) => break,
                Err(err) => {
                    attempt += 1;
                    crate::engine::diagnose("ingest_message", &err);
                    if attempt >= 3 {
                        tracing::error!(%err, chat_id = msg.chat.id.0, "failed to ingest message after retries");
                        return Err(teloxide::RequestError::Io(
                            std::io::Error::other("message ingest unavailable").into(),
                        ));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1)))
                        .await;
                }
            }
        }
        // A selected native stage has no PG fallthrough. The optional
        // voice queue is durably enqueued after archive commit and before
        // inbox acknowledgement. Failure leaves the inbox pending; replay
        // sees idempotent archive and unique (chat,message) queue admission.
        if state.archive_ingress.is_native() {
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            if message_ingested
                && crate::features::user_profiles::enrichment::require_selected_profile_queue(
                    &state,
                    &profile_refresh_queue,
                )
                .map_err(|err| {
                    crate::engine::diagnose("native_profile_queue_admission", &err);
                    teloxide::RequestError::Io(
                        std::io::Error::other("native profile queue unavailable").into(),
                    )
                })?
            {
                enqueue_message_author_profile_refresh(&msg, &state, &profile_refresh_queue);
            }

            #[cfg(all(feature = "voice", feature = "turso-ops"))]
            if native_voice_ingress && state.config.voice.auto_transcribe {
                if !message_ingested {
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("native voice source was not archived").into(),
                    ));
                }
                match maybe_transcribe_voice(&msg, &state).await {
                    Ok(outcome) if outcome.consumes_update() => {}
                    Ok(_) => {
                        return Err(teloxide::RequestError::Io(
                            std::io::Error::other("native voice admission was lost").into(),
                        ));
                    }
                    Err(err) => {
                        crate::engine::diagnose("native_voice_enqueue", &err);
                        return Err(teloxide::RequestError::Io(
                            std::io::Error::other("native voice queue unavailable").into(),
                        ));
                    }
                }
            }
            #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
            if state.native_ask.is_none() {
                return Ok(());
            }
            #[cfg(not(all(feature = "ask", feature = "turso-ops", feature = "search-turso")))]
            return Ok(());
        } else if message_ingested {
            enqueue_message_author_profile_refresh(&msg, &state, &profile_refresh_queue);
        }
    }

    #[cfg(feature = "ask")]
    if !msg.chat.is_private() || private_gateway_allowed {
        let gateway = &state.config.community.ask.gateway;
        let chat_gateway_allowed = state.config.ask_enabled
            && managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ask);
        if (chat_gateway_allowed || private_gateway_allowed)
            && let Some(question) = crate::features::ask::gateway::invocation_question_with_aliases(
                &msg,
                state
                    .telegram_bot_identity
                    .as_ref()
                    .filter(|identity| identity.user_id == me.id.0 as i64),
                me.active_usernames.as_deref().unwrap_or_default(),
                gateway.mention_enabled,
                gateway.reply_to_bot_enabled,
                private_gateway_allowed && gateway.private_messages_enabled,
            )
        {
            if !msg.chat.is_private()
                && state.config.mcp_read_scope_for_chat(msg.chat.id.0).is_err()
            {
                return Ok(());
            }
            crate::telegram::command_handler::handle_gateway_ask(&bot, &msg, &state, &question)
                .await?;
            return Ok(());
        }
    }

    // Explicit native Ask never falls through to the historical PG-only
    // post-ingress workers, even when a normal message is not an Ask trigger.
    if state.archive_ingress.is_native() {
        return Ok(());
    }

    if !message_ingested {
        return Ok(());
    }

    if handle_reply_user_stats_command(bot.clone(), msg.clone(), state.clone()).await? {
        return Ok(());
    }

    #[cfg(feature = "voice")]
    match maybe_transcribe_voice(&msg, &state).await {
        Ok(outcome) => {
            if outcome.consumes_update() {
                return Ok(());
            }
        }
        Err(err) => tracing::error!(%err, "failed to process voice transcription"),
    }

    #[cfg(feature = "auto-comment")]
    if let Err(err) = maybe_comment_post(&msg, &state).await {
        tracing::error!(%err, "failed to process message");
    }

    Ok(())
}

pub(crate) fn enqueue_message_author_profile_refresh(
    msg: &Message,
    state: &AppState,
    profile_refresh_queue: &ProfileRefreshQueue,
) {
    if !managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest)
        || msg.is_automatic_forward()
    {
        return;
    }

    let Some(user) = msg.from.as_ref() else {
        return;
    };
    if user.is_bot {
        return;
    }

    let user_id = user.id.0 as i64;
    match profile_refresh_queue.try_enqueue(msg.chat.id.0, user_id) {
        ProfileRefreshEnqueueResult::Queued => {}
        ProfileRefreshEnqueueResult::Coalesced => {
            tracing::debug!(user_id, "coalesced duplicate profile refresh event");
        }
        ProfileRefreshEnqueueResult::Full => {
            // The durable refresh intent was already recorded at ingest;
            // the reconciler materializes the audit from it later. The
            // snapshot may be stale (profile never refreshed) until a
            // later message bumps the revision and a refresh lands.
            tracing::warn!(
                user_id,
                chat_id = msg.chat.id.0,
                queue_full = profile_refresh_queue.full_events(),
                "bounded profile refresh queue is full; durable intent left pending for reconciler"
            );
        }
        ProfileRefreshEnqueueResult::Closed => {
            tracing::warn!(user_id, "skipped profile refresh because queue is closed");
        }
    }
}

pub async fn handle_edited_message(
    update: Update,
    msg: Message,
    state: AppState,
) -> ResponseResult<()> {
    let _archive_delivery = archive_delivery_guard(&state).await?;
    if state.archive_ingress.rejects_update(&update) {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported staged archive route").into(),
        ));
    }
    if !managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest) {
        return handle_edited_message_inner(msg, state).await;
    }
    let gate = inbox_gate(&state, &update, "edited_message").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result = handle_edited_message_inner(msg, state.clone()).await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

async fn handle_edited_message_inner(msg: Message, state: AppState) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // Revision saves are fenced/idempotent, so a transient DB failure is
    // safely retried here instead of silently losing the edit.
    let mut attempt = 0u32;
    let saved = loop {
        match state
            .archive_ingress
            .edited_message(&msg, &state.config, None)
            .await
        {
            Ok(result) => break result,
            Err(err) => {
                attempt += 1;
                crate::engine::diagnose("ingest_edited_message", &err);
                if attempt >= 3 {
                    tracing::error!(%err, chat_id = msg.chat.id.0, "failed to save edited message after retries");
                    return Err(teloxide::RequestError::Io(
                        std::io::Error::other("edited message ingest unavailable").into(),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1))).await;
            }
        }
    };
    if state.archive_ingress.is_native() {
        return Ok(());
    }
    match saved {
        result if !result.applied => return Ok(()),
        _ => {
            #[cfg(any(feature = "flood", feature = "moderation"))]
            let pool = state.require_postgres_pool().map_err(|_| {
                teloxide::RequestError::Io(
                    std::io::Error::other("edited message PostgreSQL backend unavailable").into(),
                )
            })?;
            #[cfg(feature = "flood")]
            if state.config.flood_shadow_enabled
                && let Err(error) = crate::features::conversation_window::WINDOWS
                    .observe(pool, &msg)
                    .await
            {
                tracing::warn!(
                    chat_id = msg.chat.id.0,
                    message_id = msg.id.0,
                    %error,
                    "flood shadow observation after edit failed"
                );
            }
            #[cfg(feature = "moderation")]
            if state
                .config
                .chat_allows(msg.chat.id.0, |chat| chat.moderation)
                && let Some(user) = msg.from.as_ref().filter(|user| !user.is_bot)
            {
                let url_feed = state.url_feed_snapshot.read().await.clone();
                if let Err(error) =
                    crate::features::new_user_analysis::refresh_url_shadow_observation_from_links(
                        pool,
                        &state.config,
                        msg.chat.id.0,
                        user.id.0 as i64,
                        url_feed.as_deref(),
                    )
                    .await
                {
                    tracing::warn!(%error, chat_id = msg.chat.id.0, user_id = user.id.0, "failed to refresh URL shadow after message edit");
                }
            }
        }
    }

    Ok(())
}

/// Replay durable-ingress rows left pending by a crash or outage,
/// in (bot_id, update_id) order, through the same public handlers
/// the live path uses (their inbox gate turns redelivery into a
/// replay-then-done transition). Rows that fail again stay pending
/// for the next restart; the bot still starts. Returns replays done.
pub async fn replay_pending_inbox(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
) -> anyhow::Result<usize> {
    state
        .archive_ingress
        .check_binding(&state.inbox, state.archive_bot_id)?;
    // Validate the immutable selected V8 profile before even retention
    // or pending enumeration; do not let an invalid clone mutate the inbox
    // before each eventual handler rejects it. PG/older modes are unchanged.
    state.archive_ingress.check_staged_profile(&state.config)?;
    let Some(bot_id) = state.archive_bot_id else {
        return Ok(0);
    };
    match state.inbox.prune_done(7).await {
        Ok(pruned) if pruned > 0 => {
            tracing::info!(pruned, "pruned done inbox rows past retention");
        }
        Ok(_) => {}
        Err(err) => tracing::warn!(%err, "inbox prune failed; continuing"),
    }
    // Bounded per startup: rows beyond the cap stay pending for the
    // next restart instead of delaying polling indefinitely here.
    let pending = state.inbox.pending_updates(bot_id, 1000).await?;
    if pending.is_empty() {
        return Ok(0);
    }
    tracing::info!(pending = pending.len(), "replaying pending inbox updates");
    let mut done = 0usize;
    for row in pending {
        let update: Update = match serde_json::from_value(row.payload.clone()) {
            Ok(update) => update,
            Err(_) => {
                state
                    .inbox
                    .record_failure(bot_id, row.update_id, "deserialize")
                    .await
                    .ok();
                tracing::warn!(update_id = row.update_id, kind = %row.kind, "inbox payload does not deserialize; skipping");
                continue;
            }
        };
        let result = match (row.kind.as_str(), update.kind.clone()) {
            ("message", teloxide::types::UpdateKind::Message(msg)) => {
                // Sequential replay is a natural async ownership boundary:
                // do not embed the entire command/message dispatcher state
                // in the startup task. Await the same handler directly, one
                // allocation per pending message, no changes to ordering,
                // cancellation, or durable acknowledgment.
                Box::pin(replay_message_update(
                    update,
                    bot.clone(),
                    msg,
                    state.clone(),
                    profile_refresh_queue.clone(),
                    #[cfg(feature = "ask")]
                    me.clone(),
                ))
                .await
            }
            ("edited_message", teloxide::types::UpdateKind::EditedMessage(msg)) => {
                handle_edited_message(update, msg, state.clone()).await
            }
            ("message_reaction", teloxide::types::UpdateKind::MessageReaction(reaction)) => {
                handle_message_reaction(update, reaction, state.clone()).await
            }
            (
                "message_reaction_count",
                teloxide::types::UpdateKind::MessageReactionCount(reaction_count),
            ) => handle_message_reaction_count(update, reaction_count, state.clone()).await,
            ("chat_member", teloxide::types::UpdateKind::ChatMember(member)) => {
                handle_chat_member(bot.clone(), member, state.clone(), update).await
            }
            _ => {
                state
                    .inbox
                    .record_failure(bot_id, row.update_id, "kind_mismatch")
                    .await
                    .ok();
                tracing::warn!(update_id = row.update_id, kind = %row.kind, "inbox kind does not match payload; skipping");
                continue;
            }
        };
        match result {
            Ok(()) => done += 1,
            Err(err) => {
                tracing::warn!(%err, update_id = row.update_id, kind = %row.kind, "inbox replay failed; row stays pending");
            }
        }
    }
    Ok(done)
}

async fn replay_message_update(
    update: Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
) -> ResponseResult<()> {
    #[cfg(all(feature = "ask", feature = "voice", feature = "turso-ops"))]
    if state.archive_ingress.is_native()
        && state.native_voice.is_some()
        && let Some(cmd @ crate::telegram::commands::Command::Transcribe) =
            crate::telegram::router::parse_bot_command(msg.clone(), me.clone())
    {
        return crate::telegram::command_handler::handle_command_update(
            update, bot, msg, cmd, state,
        )
        .await;
    }
    #[cfg(feature = "turso-ops")]
    if state.archive_ingress.is_native()
        && state.native_topword.is_some()
        && let Some(cmd) = crate::telegram::router::parse_bot_command_with_usernames(
            &msg,
            state.command_usernames.iter().map(String::as_str),
        )
    {
        return crate::telegram::command_handler::handle_command_update(
            update, bot, msg, cmd, state,
        )
        .await;
    }
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    if state.archive_ingress.is_native()
        && state.native_ask.is_some()
        && let Some(cmd) = crate::telegram::router::parse_bot_command(msg.clone(), me.clone())
    {
        // Same actual command parser/identity/action endpoint on startup
        // replay; preserve reviewed source inbox kind.
        return crate::telegram::command_handler::handle_command_update(
            update, bot, msg, cmd, state,
        )
        .await;
    }
    handle_message(
        update,
        bot,
        msg,
        state,
        profile_refresh_queue,
        #[cfg(feature = "ask")]
        me,
    )
    .await
}

pub async fn handle_bot_membership_change(
    member: ChatMemberUpdated,
    state: AppState,
) -> ResponseResult<()> {
    if state.archive_ingress.is_native() {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported staged archive route").into(),
        ));
    }
    let chat_id = member.chat.id.0;
    if !is_managed_chat(&state.config, chat_id) {
        return Ok(());
    }
    let old = &member.old_chat_member.kind;
    let new = &member.new_chat_member.kind;
    tracing::info!(
        chat_id,
        previous_status = ?old.status(),
        status = ?new.status(),
        is_present = new.is_present(),
        is_admin = new.is_privileged(),
        can_delete_messages = new.can_delete_messages(),
        can_restrict_members = new.can_restrict_members(),
        "Telegram bot membership changed"
    );
    if bot_membership_lost_capabilities(&member) {
        tracing::warn!(
            chat_id,
            "Telegram bot lost capabilities; ingestion or moderation may be unavailable"
        );
    }
    Ok(())
}

fn bot_membership_lost_capabilities(member: &ChatMemberUpdated) -> bool {
    let old = &member.old_chat_member.kind;
    let new = &member.new_chat_member.kind;
    (old.is_present() && !new.is_present())
        || (old.is_privileged() && !new.is_privileged())
        || (old.can_delete_messages() && !new.can_delete_messages())
        || (old.can_restrict_members() && !new.can_restrict_members())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    mod native_ask;
    #[cfg(feature = "turso-ops")]
    mod turso_mock_archive;
    use teloxide::types::UpdateKind;

    fn bot_membership_update(old: serde_json::Value, new: serde_json::Value) -> ChatMemberUpdated {
        let update: Update = serde_json::from_value(serde_json::json!({
            "update_id": 9001,
            "my_chat_member": {
                "chat": {"id": -1001000000001_i64, "type": "supergroup"},
                "from": {"id": 900000001, "is_bot": false, "first_name": "Fixture"},
                "date": 1700000000,
                "old_chat_member": old,
                "new_chat_member": new
            }
        }))
        .unwrap();
        let UpdateKind::MyChatMember(member) = update.kind else {
            panic!("expected MyChatMember update fixture")
        };
        member
    }

    fn member_status(status: &str) -> serde_json::Value {
        serde_json::json!({
            "status": status,
            "user": {"id": 900000002, "is_bot": true, "first_name": "Bot"}
        })
    }

    fn administrator(can_delete_messages: bool, can_restrict_members: bool) -> serde_json::Value {
        serde_json::json!({
            "status": "administrator",
            "user": {"id": 900000002, "is_bot": true, "first_name": "Bot"},
            "can_be_edited": false,
            "is_anonymous": false,
            "can_manage_chat": true,
            "can_delete_messages": can_delete_messages,
            "can_manage_video_chats": false,
            "can_restrict_members": can_restrict_members,
            "can_promote_members": false,
            "can_change_info": false,
            "can_invite_users": false,
            "can_post_stories": false,
            "can_edit_stories": false,
            "can_delete_stories": false,
            "can_post_messages": false,
            "can_edit_messages": false,
            "can_pin_messages": false,
            "can_manage_topics": false
        })
    }

    #[test]
    fn my_chat_member_warning_tracks_each_lost_bot_capability() {
        let transitions = [
            (member_status("member"), member_status("left"), true),
            (administrator(true, true), member_status("member"), true),
            (administrator(true, true), administrator(false, true), true),
            (administrator(true, true), administrator(true, false), true),
            (member_status("member"), administrator(true, true), false),
            (administrator(true, true), administrator(true, true), false),
        ];

        for (old, new, expected) in transitions {
            let update = bot_membership_update(old, new);
            assert_eq!(bot_membership_lost_capabilities(&update), expected);
        }
    }

    fn dead_pool_state() -> AppState {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://user:pass@127.0.0.1:1/test")
            .expect("lazy pool must not connect");
        let mut state = AppState::new(pool, crate::config::test_config());
        // Bind a bot identity so the inbox gate is exercised (record
        // attempts hit the dead pool), matching production wiring.
        state.archive_bot_id = Some(889_900_777);
        state
    }

    #[tokio::test]
    async fn archive_and_inbox_share_the_constructed_postgres_pool() {
        let state = dead_pool_state();
        #[cfg(not(feature = "turso-ops"))]
        let crate::db::telegram::ingress_store::ArchiveIngressStore::Postgres(archive_pool) =
            &state.archive_ingress;
        #[cfg(feature = "turso-ops")]
        let crate::db::telegram::ingress_store::ArchiveIngressStore::Postgres(archive_pool) =
            &state.archive_ingress
        else {
            panic!("expected PostgreSQL archive");
        };
        #[cfg(not(feature = "turso-ops"))]
        let crate::db::inbox::InboxStore::Postgres(inbox_pool) = &state.inbox;
        #[cfg(feature = "turso-ops")]
        let crate::db::inbox::InboxStore::Postgres(inbox_pool) = &state.inbox else {
            panic!("expected PostgreSQL inbox");
        };
        let derived = state.archive_ingress.bound_inbox();
        #[cfg(not(feature = "turso-ops"))]
        let crate::db::inbox::InboxStore::Postgres(derived_pool) = derived;
        #[cfg(feature = "turso-ops")]
        let crate::db::inbox::InboxStore::Postgres(derived_pool) = derived else {
            panic!("expected derived PostgreSQL inbox");
        };
        assert!(!derived_pool.is_closed());
        assert!(
            !state
                .fixture_postgres_origin()
                .expect("constructed fixture pool")
                .is_closed()
        );
        assert!(!archive_pool.is_closed());
        assert!(!inbox_pool.is_closed());
        // Closing any clone closes the same pool without contacting a server.
        archive_pool.close().await;
        assert!(
            state
                .fixture_postgres_origin()
                .expect("constructed fixture pool")
                .is_closed()
        );
        assert!(inbox_pool.is_closed());
        assert!(derived_pool.is_closed());
        assert!(state.require_postgres_pool().unwrap().is_closed());
    }

    fn reaction_update(chat_id: i64) -> Update {
        serde_json::from_value(serde_json::json!({
            "update_id": 9002,
            "message_reaction": {
                "chat": {"id": chat_id, "type": "supergroup"},
                "message_id": 55,
                "user": {"id": 7001, "is_bot": false, "first_name": "Fixture"},
                "date": 1700000000,
                "old_reaction": [],
                "new_reaction": [{"type": "emoji", "emoji": "👍"}]
            }
        }))
        .unwrap()
    }

    #[cfg(feature = "turso-ops")]
    #[tokio::test]
    async fn staged_embedded_ingress_gate_uses_real_update_and_finish() {
        let path = std::env::temp_dir().join(format!(
            "anatase-gate-{}-{}.db",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let mut state = dead_pool_state();
        state.inbox = crate::db::inbox::InboxStore::Turso(
            crate::db::inbox::TursoInbox::open(&path).await.unwrap(),
        );
        let update = reaction_update(-1001234567890);
        let gate = inbox_gate(&state, &update, "message_reaction")
            .await
            .unwrap();
        assert!(matches!(gate, InboxGate::Tracked(889_900_777)));
        assert_eq!(
            state
                .inbox
                .pending_updates(889_900_777, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        inbox_finish(&state, &gate, update.id.0, &Ok(())).await;
        assert!(matches!(
            inbox_gate(&state, &update, "message_reaction")
                .await
                .unwrap(),
            InboxGate::Skip
        ));
        assert!(
            state
                .inbox
                .pending_updates(889_900_777, 10)
                .await
                .unwrap()
                .is_empty()
        );
        drop(state);
        let _ = std::fs::remove_file(path);
    }

    fn reaction_from(update: &Update) -> MessageReactionUpdated {
        match update.kind.clone() {
            UpdateKind::MessageReaction(reaction) => reaction,
            _ => panic!("expected MessageReaction update fixture"),
        }
    }

    fn reaction_count_update(chat_id: i64) -> Update {
        serde_json::from_value(serde_json::json!({
            "update_id": 9003,
            "message_reaction_count": {
                "chat": {"id": chat_id, "type": "supergroup"},
                "message_id": 55,
                "date": 1700000000,
                "reactions": [{"type": {"type": "emoji", "emoji": "👍"}, "total_count": 3}]
            }
        }))
        .unwrap()
    }

    fn reaction_count_from(update: &Update) -> MessageReactionCountUpdated {
        match update.kind.clone() {
            UpdateKind::MessageReactionCount(reaction_count) => reaction_count,
            _ => panic!("expected MessageReactionCount update fixture"),
        }
    }

    // test_config registers chat -1002 with ingest enabled; -1003 is unknown.
    #[tokio::test]
    async fn reaction_storage_failure_is_not_masked_as_success() {
        let state = dead_pool_state();
        let update = reaction_update(-1002);
        let reaction = reaction_from(&update);
        let result = handle_message_reaction(update, reaction, state).await;
        assert!(result.is_err(), "dead DB must surface as Err, not Ok");
    }

    #[tokio::test]
    async fn reaction_count_storage_failure_is_not_masked_as_success() {
        let state = dead_pool_state();
        let update = reaction_count_update(-1002);
        let reaction_count = reaction_count_from(&update);
        let result = handle_message_reaction_count(update, reaction_count, state).await;
        assert!(result.is_err(), "dead DB must surface as Err, not Ok");
    }

    #[tokio::test]
    async fn unmanaged_chat_reaction_still_short_circuits_before_db() {
        let state = dead_pool_state();
        let update = reaction_update(-1003);
        let reaction = reaction_from(&update);
        let result = handle_message_reaction(update, reaction, state).await;
        assert!(result.is_ok(), "unmanaged chat must be ignored pre-DB");
    }

    #[tokio::test]
    async fn chat_member_storage_failure_is_not_masked_as_success() {
        use teloxide::types::ParseMode;
        let state = dead_pool_state();
        let bot = Bot::new("123456:fixture-token").parse_mode(ParseMode::Html);
        let member = {
            let update: Update = serde_json::from_value(serde_json::json!({
                "update_id": 9004,
                "chat_member": {
                    "chat": {"id": -1002, "type": "supergroup"},
                    "from": {"id": 7001, "is_bot": false, "first_name": "Fixture"},
                    "date": 1700000000,
                    "old_chat_member": {"status": "left", "user": {"id": 7002, "is_bot": false, "first_name": "Member"}},
                    "new_chat_member": {"status": "member", "user": {"id": 7002, "is_bot": false, "first_name": "Member"}}
                }
            }))
            .unwrap();
            let UpdateKind::ChatMember(member) = update.kind else {
                panic!("expected ChatMember update fixture")
            };
            member
        };
        let result = handle_chat_member_scoped(bot, member, state).await;
        assert!(result.is_err(), "dead DB must surface as Err, not Ok");
    }

    #[test]
    fn update_payloads_round_trip_through_json() {
        // The inbox stores serde_json::to_value(&Update) in jsonb and
        // replay deserializes it back; every covered kind must
        // survive that round-trip unchanged.
        let message: Update = serde_json::from_value(serde_json::json!({
            "update_id": 9101,
            "message": {
                "message_id": 42,
                "date": 1700000000,
                "chat": {"id": -1002, "type": "supergroup"},
                "from": {"id": 7001, "is_bot": false, "first_name": "Fixture"},
                "text": "round trip"
            }
        }))
        .unwrap();
        let chat_member: Update = serde_json::from_value(serde_json::json!({
            "update_id": 9102,
            "chat_member": {
                "chat": {"id": -1002, "type": "supergroup"},
                "from": {"id": 7001, "is_bot": false, "first_name": "Fixture"},
                "date": 1700000000,
                "old_chat_member": {"status": "left", "user": {"id": 7002, "is_bot": false, "first_name": "Member"}},
                "new_chat_member": {"status": "member", "user": {"id": 7002, "is_bot": false, "first_name": "Member"}}
            }
        }))
        .unwrap();
        let edited_message: Update = serde_json::from_value(serde_json::json!({
            "update_id": 9103,
            "edited_message": {
                "message_id": 43,
                "date": 1700000000,
                "edit_date": 1700000100,
                "chat": {"id": -1002, "type": "supergroup"},
                "from": {"id": 7001, "is_bot": false, "first_name": "Fixture"},
                "text": "edited round trip"
            }
        }))
        .unwrap();
        for update in [
            reaction_update(-1002),
            reaction_count_update(-1002),
            message,
            edited_message,
            chat_member,
        ] {
            let stored = serde_json::to_value(&update).unwrap();
            let restored: Update = serde_json::from_value(stored).unwrap();
            assert_eq!(restored.id, update.id);
            assert_eq!(format!("{:?}", restored.kind), format!("{:?}", update.kind));
        }
    }

    #[tokio::test]
    #[ignore = "run against the disposable local test database"]
    async fn replay_pending_inbox_processes_seeded_message_exactly_once() {
        use teloxide::types::ParseMode;
        let url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must be set by scripts/test.sh");
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let bot_id = 889_900_777;
        // teloxide UpdateId is a bounded integer; keep the fixture
        // update_id inside i32 range (real Telegram ids are too).
        let update_id = chrono::Utc::now().timestamp_micros() % 2_000_000_000;
        let message_id = update_id % 1_000_000_000;
        let mut state = AppState::new(pool.clone(), crate::config::test_config());
        state.archive_bot_id = Some(bot_id);
        // Seed a pending row as a crash after record-before-process
        // would leave it (handler never ran).
        let payload = serde_json::json!({
            "update_id": update_id,
            "message": {
                "message_id": message_id,
                "date": chrono::Utc::now().timestamp(),
                "chat": {"id": -1002, "type": "supergroup"},
                "from": {"id": 889_900_001, "is_bot": false, "first_name": "Replay"},
                "text": "seeded pending replay"
            }
        });
        sqlx::query(
            "insert into public.telegram_update_inbox (bot_id, update_id, kind, payload) \
             values ($1, $2, 'message', $3)",
        )
        .bind(bot_id)
        .bind(update_id)
        .bind(payload)
        .execute(&pool)
        .await
        .unwrap();

        let bot = Bot::new("123456:fixture-token").parse_mode(ParseMode::Html);
        let (queue, _receiver) =
            crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
        #[cfg(feature = "ask")]
        let me: BotFullInfo = serde_json::from_value(serde_json::json!({
            "id": 123456, "is_bot": true, "first_name": "Mock", "username": "mock_bot",
            "can_join_groups": true, "can_read_all_group_messages": true,
            "supports_inline_queries": false, "needs_inline_query_location": false,
            "can_connect_to_business": false, "supports_guest_queries": false,
            "supports_join_request_queries": false, "has_topics_enabled": false,
            "allows_users_to_create_topics": false, "has_topic_sidebar": false,
            "can_manage_bots": false, "has_main_web_app": false
        }))
        .unwrap();
        let done = replay_pending_inbox(
            bot.clone(),
            state.clone(),
            queue,
            #[cfg(feature = "ask")]
            me,
        )
        .await
        .unwrap();
        assert_eq!(done, 1);
        let stored: i64 = sqlx::query_scalar(
            "select count(*) from telegram_messages where chat_id = -1002 and message_id = $1",
        )
        .bind(message_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, 1);
        let status: String = sqlx::query_scalar(
            "select status from public.telegram_update_inbox where bot_id = $1 and update_id = $2",
        )
        .bind(bot_id)
        .bind(update_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(status, "done");

        // Second replay is a no-op: exactly-once DB effects.
        #[cfg(feature = "ask")]
        let me2: BotFullInfo = serde_json::from_value(serde_json::json!({
            "id": 123456, "is_bot": true, "first_name": "Mock", "username": "mock_bot",
            "can_join_groups": true, "can_read_all_group_messages": true,
            "supports_inline_queries": false, "needs_inline_query_location": false,
            "can_connect_to_business": false, "supports_guest_queries": false,
            "supports_join_request_queries": false, "has_topics_enabled": false,
            "allows_users_to_create_topics": false, "has_topic_sidebar": false,
            "can_manage_bots": false, "has_main_web_app": false
        }))
        .unwrap();
        let (queue2, _receiver2) =
            crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
        let done2 = replay_pending_inbox(
            bot,
            state.clone(),
            queue2,
            #[cfg(feature = "ask")]
            me2,
        )
        .await
        .unwrap();
        assert_eq!(done2, 0);
        let stored2: i64 = sqlx::query_scalar(
            "select count(*) from telegram_messages where chat_id = -1002 and message_id = $1",
        )
        .bind(message_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored2, 1);

        sqlx::query("delete from public.telegram_update_inbox where bot_id = $1")
            .bind(bot_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("delete from telegram_messages where chat_id = -1002 and message_id = $1")
            .bind(message_id)
            .execute(&pool)
            .await
            .unwrap();
    }
}
