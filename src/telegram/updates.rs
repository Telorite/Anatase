use teloxide::{
    prelude::*,
    types::{ChatMemberUpdated, MessageReactionCountUpdated, MessageReactionUpdated},
};

use crate::{
    db::telegram::{
        save_chat_member_event, save_edited_telegram_message, save_message_reaction,
        save_message_reaction_count,
    },
    features::{
        ingest::{
            IngressOutcome, is_managed_chat, managed_chat_allows, service::ingest_update_message,
        },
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

pub async fn handle_message_reaction(
    reaction: MessageReactionUpdated,
    state: AppState,
) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, reaction.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // A failed durable write must not be masked as success: retry
    // transient failures, then surface the error like message ingest.
    let mut attempt = 0u32;
    loop {
        match save_message_reaction(&state.pool, &reaction).await {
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
    reaction_count: MessageReactionCountUpdated,
    state: AppState,
) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, reaction_count.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // Same contract as save_message_reaction: never mask a failed
    // durable write as success.
    let mut attempt = 0u32;
    loop {
        match save_message_reaction_count(&state.pool, &reaction_count).await {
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
) -> ResponseResult<()> {
    crate::telegram::archive::scope(
        &state.clone(),
        handle_chat_member_scoped(bot, member, state),
    )
    .await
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
            match save_chat_member_event(&state.pool, &member).await {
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
    if let Err(err) = handle_chat_member_update(&bot, &member, &state.config).await {
        tracing::warn!(%err, chat_id = member.chat.id.0, "failed to send configured welcome or farewell message");
    }

    Ok(())
}

pub async fn handle_poll_update(update: Update, state: AppState) -> ResponseResult<()> {
    let Some(bot) = state.archive_bot_id else {
        return Ok(());
    };
    for attempt in 0..3 {
        match crate::db::polls::apply_update(&state.pool, &update, bot, |chat| {
            managed_chat_allows(&state.config, chat, |c| c.ingest)
        })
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
            i64::from(update.id.0),
            bot,
            msg,
            state,
            profile_refresh_queue,
            #[cfg(feature = "ask")]
            me,
        ),
    )
    .await
}

async fn handle_message_scoped(
    update_id: i64,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
    profile_refresh_queue: ProfileRefreshQueue,
    #[cfg(feature = "ask")] me: BotFullInfo,
) -> ResponseResult<()> {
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
    let mut message_ingested = false;
    if !msg.chat.is_private() {
        maybe_delete_join_leave_message(&bot, &msg, &state.config).await;
        // Transient DB failures retry before giving up: swallowing the
        // first error here silently drops the update for every downstream
        // pipeline (ask/voice/stats) because the handler returns Ok.
        let mut attempt = 0u32;
        loop {
            match ingest_update_message(&state.pool, &msg, &state.config, Some(update_id)).await {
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
        if message_ingested {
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

fn enqueue_message_author_profile_refresh(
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

pub async fn handle_edited_message(msg: Message, state: AppState) -> ResponseResult<()> {
    if !managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ingest) {
        return Ok(());
    }
    // Revision saves are fenced/idempotent, so a transient DB failure is
    // safely retried here instead of silently losing the edit.
    let mut attempt = 0u32;
    let saved = loop {
        match save_edited_telegram_message(&state.pool, &msg, &state.config).await {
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
    match saved {
        result if !result.applied => return Ok(()),
        _ => {
            #[cfg(feature = "flood")]
            if state.config.flood_shadow_enabled
                && let Err(error) = crate::features::flood_shadow::observe_chat(
                    &state.pool,
                    msg.chat.id.0,
                    msg.thread_id.as_ref().map(|thread| thread.0.0),
                )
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
                        &state.pool,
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

pub async fn handle_bot_membership_change(
    member: ChatMemberUpdated,
    state: AppState,
) -> ResponseResult<()> {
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
        AppState::new(pool, crate::config::test_config())
    }

    fn reaction_update(chat_id: i64) -> MessageReactionUpdated {
        let update: Update = serde_json::from_value(serde_json::json!({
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
        .unwrap();
        let UpdateKind::MessageReaction(reaction) = update.kind else {
            panic!("expected MessageReaction update fixture")
        };
        reaction
    }

    fn reaction_count_update(chat_id: i64) -> MessageReactionCountUpdated {
        let update: Update = serde_json::from_value(serde_json::json!({
            "update_id": 9003,
            "message_reaction_count": {
                "chat": {"id": chat_id, "type": "supergroup"},
                "message_id": 55,
                "date": 1700000000,
                "reactions": [{"type": {"type": "emoji", "emoji": "👍"}, "total_count": 3}]
            }
        }))
        .unwrap();
        let UpdateKind::MessageReactionCount(reaction_count) = update.kind else {
            panic!("expected MessageReactionCount update fixture")
        };
        reaction_count
    }

    // test_config registers chat -1002 with ingest enabled; -1003 is unknown.
    #[tokio::test]
    async fn reaction_storage_failure_is_not_masked_as_success() {
        let state = dead_pool_state();
        let result = handle_message_reaction(reaction_update(-1002), state).await;
        assert!(result.is_err(), "dead DB must surface as Err, not Ok");
    }

    #[tokio::test]
    async fn reaction_count_storage_failure_is_not_masked_as_success() {
        let state = dead_pool_state();
        let result = handle_message_reaction_count(reaction_count_update(-1002), state).await;
        assert!(result.is_err(), "dead DB must surface as Err, not Ok");
    }

    #[tokio::test]
    async fn unmanaged_chat_reaction_still_short_circuits_before_db() {
        let state = dead_pool_state();
        let result = handle_message_reaction(reaction_update(-1003), state).await;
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
}
