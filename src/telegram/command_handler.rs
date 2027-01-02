use std::{future::Future, pin::Pin};
#[cfg(feature = "ask")]
use teloxide::drafter::{DeliveryCertainty, DraftConfig, DraftFinishError, Drafter};
#[cfg(feature = "ask")]
use teloxide::types::{
    InputFile, InputRichBlock, InputRichBlockSectionHeading, InputRichBlockThinking,
    InputRichMessage, ReplyParameters, RichText,
};
use teloxide::{prelude::*, utils::command::BotCommands};
#[cfg(feature = "ask")]
use tokio::sync::mpsc;

#[cfg(feature = "ask")]
use crate::features::ask::chat_search::message_url;
#[cfg(feature = "ask")]
use crate::features::ask::gateway::GatewayStore;
#[cfg(feature = "ask")]
use crate::features::ask::notes::{add_chat_note, add_user_note};
#[cfg(feature = "ask")]
use crate::features::ask::service::AskService;
#[cfg(feature = "ask")]
use crate::features::ask::storage::AskStore;
#[cfg(feature = "ask")]
use crate::features::ask::types::{
    AskCommandInput, AskFailureKind, AskProgress, AskRunStatus, AskSandboxFile,
    PendingConversationMemory,
};
#[cfg(feature = "auto-comment")]
use crate::features::first_comment::clean::{clean_post_for_llm, should_generate_comment};
#[cfg(feature = "auto-comment")]
use crate::features::first_comment::render::build_comment_html;
use crate::features::ingest::{ingest_message, is_managed_chat, managed_chat_allows};
#[cfg(test)]
use crate::features::stats::types::StatsRender;
#[cfg(feature = "moderation")]
use crate::features::{
    labels,
    reports::{self, ReportCreation},
    spam_review::is_chat_admin,
};
use crate::state::AppState;
#[cfg(feature = "ask")]
use crate::telegram::ask_drafter::AskDrafterBackend;
use crate::telegram::commands::Command;
use crate::telegram::custom_emoji::send_custom_emoji_ids;
#[cfg(feature = "ask")]
use crate::telegram::html::TELEGRAM_TEXT_LIMIT;
#[cfg(feature = "ask")]
use crate::telegram::media::{download_ask_sandbox_document, download_largest_photo_base64};
#[cfg(feature = "ask")]
use crate::telegram::render::escape_html;
use crate::telegram::service_messages::{self, MessageAudience};
#[cfg(test)]
use crate::{
    features::stats::types::StatsPeriod,
    telegram::commands::{parse_top_word_args, parse_user_stats_args, status_period_from_args},
};
#[cfg(test)]
use anatase_commands::render_from_args;

mod actions;
mod read_only;

pub async fn handle_command(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    cmd: Command,
    state: AppState,
) -> ResponseResult<()> {
    if state.archive_ingress.is_native() {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported staged archive route").into(),
        ));
    }
    // The command action graph is an owned async operation inside the
    // archive task-local scope. Keep its long-lived state off the caller's
    // poll stack; this does not add an allocation to ordinary messages.
    crate::telegram::archive::scope(
        &state.clone(),
        Box::pin(handle_command_scoped(bot, msg, cmd, state)),
    )
    .await
}

/// Production dispatcher endpoint retains Update identity for an explicitly
/// selected native Ask stage. Historical PG command behavior is unchanged.
pub(crate) fn handle_command_update(
    update: teloxide::types::Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    cmd: Command,
    state: AppState,
) -> Pin<Box<dyn Future<Output = ResponseResult<()>> + Send>> {
    // Select the owned future before entering the async poll graph. An async
    // selector still reserves both branches' large debug temporaries on its
    // caller's stack. dptree receives the selected future directly; no change
    // to handler scope, authorization, replay identity or cancellation.
    #[cfg(all(feature = "voice", feature = "turso-ops"))]
    if state.archive_ingress.is_native() && matches!(&cmd, Command::Transcribe) {
        return Box::pin(handle_native_voice_command_update(update, bot, msg, state));
    }
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    if selects_bound_native_ask(
        state.archive_ingress.is_native(),
        state.native_ask.is_some(),
        &cmd,
    ) {
        return Box::pin(handle_native_ask_command_update(
            update, bot, msg, cmd, state,
        ));
    }
    #[cfg(feature = "turso-ops")]
    if state.archive_ingress.is_native() && state.native_topword.is_some() {
        return Box::pin(handle_native_topword_command_update(
            update, bot, msg, cmd, state,
        ));
    }
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    if state.archive_ingress.is_native() {
        return Box::pin(handle_native_ask_command_update(
            update, bot, msg, cmd, state,
        ));
    }
    let _ = update;
    Box::pin(handle_command(bot, msg, cmd, state))
}

// Dispatch only to an already bound Ask stage. This does not admit a
// stage, change actor validation, or enable any native startup mode.
#[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
fn selects_bound_native_ask(native: bool, ask_bound: bool, cmd: &Command) -> bool {
    native && ask_bound && matches!(cmd, Command::Ask(_) | Command::Forget(_))
}

#[cfg(all(feature = "voice", feature = "turso-ops"))]
async fn handle_native_voice_command_update(
    update: teloxide::types::Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
) -> ResponseResult<()> {
    use crate::telegram::updates::{InboxGate, archive_delivery_guard, inbox_finish, inbox_gate};
    fn error() -> teloxide::RequestError {
        teloxide::RequestError::Io(
            std::io::Error::other("native manual voice command unavailable").into(),
        )
    }
    if !matches!(&update.kind,teloxide::types::UpdateKind::Message(raw) if raw.chat.id==msg.chat.id && raw.id==msg.id && raw.text()==msg.text())
        || crate::features::voice::pipeline::staged_manual_voice_command_actor(&msg, &state)
            .is_err()
    {
        return Err(error());
    }
    let _guard = archive_delivery_guard(&state).await?;
    let gate = inbox_gate(&state, &update, "message").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    let result = crate::telegram::archive::scope(
        &state,
        Box::pin(async {
            state
                .archive_ingress
                .ingest_message(&msg, &state.config, Some(i64::from(update.id.0)))
                .await
                .map_err(|_| error())?;
            let outcome = crate::features::voice::pipeline::transcribe_reply(&bot, &msg, &state)
                .await
                .map_err(|_| error())?;
            if !outcome.consumes_update() {
                return Err(error());
            }
            Ok(())
        }),
    )
    .await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}

#[cfg(feature = "turso-ops")]
async fn handle_native_topword_command_update(
    update: teloxide::types::Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    cmd: Command,
    state: AppState,
) -> ResponseResult<()> {
    #[cfg(all(test, feature = "ask", feature = "search-turso"))]
    use crate::features::stats::native_topword::Admission;
    use crate::telegram::updates::{InboxGate, archive_delivery_guard, inbox_gate};
    let unavailable =
        |msg: &'static str| teloxide::RequestError::Io(std::io::Error::other(msg).into());
    let stage = state
        .native_topword
        .as_ref()
        .ok_or_else(|| unavailable("native topword stage not selected"))?;
    if !matches!(&update.kind,teloxide::types::UpdateKind::Message(raw) if raw.chat.id==msg.chat.id&&raw.id==msg.id&&raw.text()==msg.text()&&raw.thread_id==msg.thread_id&&raw.from.as_ref().map(|u|u.id)==msg.from.as_ref().map(|u|u.id))
    {
        return Err(unavailable("native topword update identity mismatch"));
    }
    let key = stage
        .key(&state, &msg, &cmd, i64::from(update.id.0))
        .map_err(|_| unavailable("unsupported native topword route or actor"))?;
    let _guard = archive_delivery_guard(&state).await?;
    if matches!(
        inbox_gate(&state, &update, "message").await?,
        InboxGate::Skip
    ) {
        return Ok(());
    }
    stage
        .verify_pending(&key)
        .await
        .map_err(|_| unavailable("native topword stored command mismatch"))?;
    #[cfg(all(test, feature = "ask", feature = "search-turso"))]
    if let Command::Ping(args) = &cmd {
        // The existing inbox-linked intent owns terminal first-address
        // status. Ping retains its separate best-effort health archive,
        // never the synchronously archived statistics reply semantics.
        return match stage
            .prepare(&key)
            .await
            .map_err(|_| unavailable("native ping preparation unavailable"))?
        {
            Admission::Ready => {
                crate::telegram::ping::handle_selected_durable_ping(
                    &bot, &msg, &state, args, stage, &key,
                )
                .await
            }
            Admission::Deferred => Err(unavailable("native ping retry deadline pending")),
            Admission::Terminal => Ok(()),
        };
    }
    crate::telegram::archive::scope(
        &state,
        Box::pin(async {
            state
                .archive_ingress
                .ingest_message(&msg, &state.config, Some(i64::from(update.id.0)))
                .await
                .map_err(|_| unavailable("native topword command archive unavailable"))?;
            drive_native_stats_prepared(&bot, &msg, &state, cmd, stage, &key).await
            // Typed intent owns inbox terminal status atomically. No generic
            // inbox_finish can falsely acknowledge or overwrite send uncertainty.
        }),
    )
    .await
}

/// Drive the existing prepared native stats intent. Caller owns the scoped
/// archive context and delivery lock; this never admits or finishes a generic inbox row.
#[cfg(feature = "turso-ops")]
pub(crate) async fn drive_native_stats_prepared(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    cmd: Command,
    stage: &crate::features::stats::native_topword::NativeTopWordStage,
    key: &crate::features::stats::native_topword::Key,
) -> ResponseResult<()> {
    use crate::features::stats::native_topword::Admission;
    let unavailable =
        |msg: &'static str| teloxide::RequestError::Io(std::io::Error::other(msg).into());
    match stage
        .prepare(key)
        .await
        .map_err(|_| unavailable("native topword preparation unavailable"))?
    {
        Admission::Ready => read_only::dispatch_native_topword(bot, msg, state, cmd, key).await,
        Admission::Deferred => Err(unavailable("native topword retry deadline pending")),
        Admission::Terminal => Ok(()),
    }
}

/// Keep the native command transaction and the legacy PostgreSQL command
/// graph in distinct poll functions. In debug builds the previous combined
/// poll reserved >1 MiB of stack before doing any work, even though its
/// suspended future was substantially smaller.
#[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
async fn handle_native_ask_command_update(
    update: teloxide::types::Update,
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    cmd: Command,
    state: AppState,
) -> ResponseResult<()> {
    use crate::telegram::updates::{InboxGate, archive_delivery_guard, inbox_finish, inbox_gate};
    let stage = state.native_ask.as_ref().ok_or_else(|| {
        teloxide::RequestError::Io(std::io::Error::other("native Ask stage not selected").into())
    })?;
    if !matches!(&cmd, Command::Ask(_) | Command::Forget(_)) {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported native command route").into(),
        ));
    }
    if !matches!(&update.kind,teloxide::types::UpdateKind::Message(raw) if raw.chat.id==msg.chat.id && raw.id==msg.id)
    {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("native command update identity mismatch").into(),
        ));
    }
    stage.actor(&state.config, &msg).map_err(|_| {
        teloxide::RequestError::Io(
            std::io::Error::other("native Ask command actor outside scope").into(),
        )
    })?;
    let _delivery_guard = archive_delivery_guard(&state).await?;
    // Native replay re-runs the actual parser for the same source inbox kind.
    let gate = inbox_gate(&state, &update, "message").await?;
    if matches!(gate, InboxGate::Skip) {
        return Ok(());
    }
    // Same task-local archive scope and durable acknowledgment as before;
    // work is heap-owned across this explicit command-only boundary.
    let result = crate::telegram::archive::scope(
        &state,
        Box::pin(native_command_work(
            &bot,
            &msg,
            &state,
            cmd,
            i64::from(update.id.0),
        )),
    )
    .await;
    inbox_finish(&state, &gate, update.id.0, &result).await;
    result
}
#[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
async fn native_command_work(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    cmd: Command,
    update_id: i64,
) -> ResponseResult<()> {
    state
        .archive_ingress
        .ingest_message(msg, &state.config, Some(update_id))
        .await
        .map_err(|_| {
            teloxide::RequestError::Io(
                std::io::Error::other("native command ingest unavailable").into(),
            )
        })?;
    // Same Ask/Forget action adapter and owning handlers as PostgreSQL;
    // unrelated command branches do not participate in this narrow stage.
    if actions::dispatch_ask(bot, msg, state, cmd).await?.is_some() {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("native Ask command not handled").into(),
        ));
    }
    Ok(())
}

fn command_postgres_pool(state: &AppState) -> Result<&sqlx::PgPool, teloxide::RequestError> {
    state.require_postgres_pool().map_err(|_| {
        teloxide::RequestError::Io(
            std::io::Error::other("PostgreSQL command backend unavailable").into(),
        )
    })
}

async fn handle_command_scoped(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    cmd: Command,
    state: AppState,
) -> ResponseResult<()> {
    let config = &state.config;
    if !msg.chat.is_private() && !is_managed_chat(config, msg.chat.id.0) {
        tracing::debug!(chat_id = msg.chat.id.0, "ignored command from unknown chat");
        return Ok(());
    }
    // Health must still reply when PostgreSQL is unavailable: ordinary
    // command ingestion precedes routing and would otherwise swallow /ping.
    if let Command::Ping(args) = &cmd {
        return crate::telegram::ping::handle(&bot, &msg, &state, args).await;
    }
    let pool = command_postgres_pool(&state)?;
    #[cfg(feature = "manual-moderation")]
    if is_manual_moderation_command(&cmd)
        && !config.manual_moderation_enabled_for_chat(msg.chat.id.0)
    {
        return Ok(());
    }
    if is_managed_chat(config, msg.chat.id.0) {
        // Same contract as message ingest: retry transient failures,
        // then surface the error instead of masking it as a handled
        // command that never ran.
        let mut attempt = 0u32;
        loop {
            match ingest_message(pool, &msg, config).await {
                Ok(_) => break,
                Err(err) => {
                    attempt += 1;
                    crate::engine::diagnose("ingest_command_message", &err);
                    if attempt >= 3 {
                        tracing::error!(%err, chat_id = msg.chat.id.0, "failed to ingest command message after retries");
                        return Err(teloxide::RequestError::Io(
                            std::io::Error::other("command ingest unavailable").into(),
                        ));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100 << (attempt - 1)))
                        .await;
                }
            }
        }
    }
    let is_stats_command = matches!(
        &cmd,
        Command::StatsDay(_)
            | Command::StatsWeek(_)
            | Command::StatsMonth(_)
            | Command::Status(_)
            | Command::TopMsg(_)
            | Command::TopWord(_)
            | Command::TopReact(_)
            | Command::BottomMsg(_)
            | Command::UserStats(_)
            | Command::UserStatus(_)
            | Command::Me(_)
    );
    if is_stats_command && !stats_available(config, msg.chat.id.0, msg.chat.is_private()) {
        return Ok(());
    }
    #[cfg(feature = "moderation")]
    if matches!(&cmd, Command::Report(_))
        && !managed_chat_allows(config, msg.chat.id.0, |chat| chat.reports)
    {
        return Ok(());
    }

    let Some(cmd) = read_only::dispatch(&bot, &msg, &state, cmd).await? else {
        return Ok(());
    };
    #[cfg(feature = "ask")]
    let cmd = match cmd {
        command @ (Command::Ask(_) | Command::Forget(_)) => {
            let Some(unhandled) = actions::dispatch_ask(&bot, &msg, &state, command).await? else {
                return Ok(());
            };
            unhandled
        }
        other => other,
    };
    let Some(cmd) = actions::dispatch(&bot, &msg, &state, cmd).await? else {
        return Ok(());
    };

    match cmd {
        Command::EmojiIds => {
            send_custom_emoji_ids(&bot, &msg, command_audience(&msg, &state)).await?;
        }
        #[cfg(feature = "emoji")]
        Command::Emoji => {
            crate::telegram::custom_emoji::send_custom_emojis(
                &bot,
                &msg,
                command_audience(&msg, &state),
            )
            .await?;
        }
        #[cfg(feature = "moderation")]
        Command::Qr => {
            // Decoded QR payloads are untrusted private content (documents,
            // contacts, arbitrary text): always ephemeral in groups,
            // never public/archived, regardless of chat config.
            crate::features::qr_url::handle_qr_command(
                &bot,
                &msg,
                &state,
                command_audience_with_ephemeral_override(&msg, &state, true),
            )
            .await?;
        }
        #[cfg(feature = "auto-comment")]
        Command::FormatTest(post_text) => {
            if !should_generate_comment(&post_text, config) {
                send_command_html(
                    &bot,
                    &msg,
                    &state,
                    "Пропускаю: в посте нет сигнатуры обычного поста, похоже на рекламу или служебный пост.",
                )
                .await?;
                return Ok(());
            }

            let clean_post = clean_post_for_llm(&post_text, config);
            let text = build_comment_html(&clean_post, config);
            send_command_html(&bot, &msg, &state, text).await?;
        }
        _ => unreachable!("all command routes were handled by the read-only or action adapters"),
    }

    Ok(())
}

fn command_audience(msg: &Message, state: &AppState) -> Option<MessageAudience> {
    command_audience_with_ephemeral_override(msg, state, false)
}

fn command_audience_with_ephemeral_override(
    msg: &Message,
    state: &AppState,
    request_ephemeral: bool,
) -> Option<MessageAudience> {
    let ephemeral_enabled = request_ephemeral
        || state
            .config
            .chat_allows(msg.chat.id.0, |chat| chat.ephemeral_command_replies);
    let audience = service_messages::command_audience(msg, ephemeral_enabled);
    if audience.is_none() {
        tracing::warn!(
            chat_id = msg.chat.id.0,
            message_id = msg.id.0,
            "suppressed ephemeral command reply because the message has no eligible user sender"
        );
    }
    audience
}

async fn send_command_html(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    text: impl Into<String>,
) -> ResponseResult<Option<Message>> {
    let Some(audience) = command_audience(msg, state) else {
        return Ok(None);
    };
    service_messages::send_html(bot, msg.chat.id, text, audience)
        .await
        .map(Some)
}

#[cfg(feature = "moderation")]
async fn send_command_reply_html(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    text: impl Into<String>,
) -> ResponseResult<Option<Message>> {
    let Some(audience) = command_audience(msg, state) else {
        return Ok(None);
    };
    service_messages::send_html_reply(bot, msg.chat.id, msg.id, text, audience)
        .await
        .map(Some)
}

fn stats_available(config: &crate::config::Config, chat_id: i64, is_private: bool) -> bool {
    let source_chat =
        read_only::stats_scope_chat_id(config.discussion_chat_id, chat_id, is_private);
    managed_chat_allows(config, source_chat, |chat| chat.stats)
}

fn command_descriptions(config: &crate::config::Config, chat_id: i64, is_private: bool) -> String {
    let descriptions = Command::descriptions().to_string();
    let hidden = hidden_help_commands(config, chat_id, is_private);
    if hidden.is_empty() {
        return descriptions;
    }
    descriptions
        .lines()
        .filter(|line| {
            let command = line.split_whitespace().next().unwrap_or_default();
            let command = command.split('@').next().unwrap_or(command);
            !hidden.contains(&command)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Commands whose dispatch gate rejects this chat/instance, so `/help` must
/// not advertise them. Mirrors the gates in the command handlers; visibility
/// here never grants authorization.
fn hidden_help_commands(
    config: &crate::config::Config,
    chat_id: i64,
    is_private: bool,
) -> Vec<&'static str> {
    let mut hidden = Vec::new();

    // Keep diagnostics and the redundant alias callable without listing them in /help.
    hidden.extend(["/db", "/emoji_ids", "/userstatus"]);
    if !stats_available(config, chat_id, is_private) {
        hidden.extend([
            "/stats_day",
            "/stats_week",
            "/stats_month",
            "/status",
            "/topmsg",
            "/topword",
            "/topreact",
            "/bottommsg",
            "/userstats",
            "/userstatus",
            "/me",
        ]);
    }
    #[cfg(feature = "ask")]
    {
        if !(config.ask_enabled && (is_private || config.chat_allows(chat_id, |chat| chat.ask))) {
            hidden.extend(["/ask", "/forget"]);
        }
        if !config.chat_allows(chat_id, |chat| chat.ask) {
            hidden.extend(["/chat_note", "/user_note"]);
        }
    }
    #[cfg(feature = "voice")]
    if !(config.voice.enabled
        && ((is_private && config.community.voice.private_enabled)
            || config.chat_allows(chat_id, |chat| chat.voice)))
    {
        hidden.push("/transcribe");
    }
    #[cfg(feature = "auto-comment")]
    if !config.community.first_comment.enabled {
        hidden.push("/format_test");
    }
    #[cfg(feature = "moderation")]
    {
        if !config.chat_allows(chat_id, |chat| chat.reports) {
            hidden.push("/report");
        }
        if !(config.community.moderation.enabled
            && config.chat_allows(chat_id, |chat| chat.moderation))
        {
            hidden.push("/notspam");
        }
        if !config.community.moderation.qr_evidence_enabled {
            hidden.push("/qr");
        }
    }
    #[cfg(feature = "manual-moderation")]
    if !config.manual_moderation_enabled_for_chat(chat_id) {
        hidden.extend([
            "/mute",
            "/ban",
            "/warn",
            "/unmute",
            "/unban",
            "/unwarn",
            "/warns",
            "/modlog",
            "/undo",
            "/channelops",
        ]);
    }
    hidden
}

#[cfg(feature = "manual-moderation")]
fn is_manual_moderation_command(command: &Command) -> bool {
    matches!(
        command,
        Command::Mute(_)
            | Command::Ban(_)
            | Command::Warn(_)
            | Command::Unmute(_)
            | Command::Unban(_)
            | Command::Unwarn(_)
            | Command::Warns(_)
            | Command::Modlog(_)
            | Command::Undo
            | Command::ChannelOps(_)
    )
}

#[cfg(feature = "moderation")]
async fn handle_report_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    reason: &str,
) -> ResponseResult<()> {
    if let Err(err) = reports::report_target_context(msg, &state.config) {
        tracing::debug!(%err, "rejected /report command");
        send_command_reply_html(
            bot,
            msg,
            state,
            "Репорт можно отправить только ответом на сообщение участника в этом чате.",
        )
        .await?;
        return Ok(());
    }

    let Some(target) = reports::target_from_reply(msg, reason) else {
        send_command_reply_html(
            bot,
            msg,
            state,
            "Не удалось определить автора сообщения для репорта.",
        )
        .await?;
        return Ok(());
    };

    let admin_ids =
        match reports::resolve_admin_ids(bot.inner(), command_postgres_pool(state)?, &state.config)
            .await
        {
            Ok(admin_ids) => admin_ids,
            Err(err) => {
                tracing::error!(%err, "failed to resolve report admins");
                send_command_reply_html(
                    bot,
                    msg,
                    state,
                    "Не удалось подготовить доставку репорта администраторам. Попробуй позже.",
                )
                .await?;
                return Ok(());
            }
        };

    let creation =
        match reports::create_report(command_postgres_pool(state)?, &target, &admin_ids).await {
            Ok(ReportCreation::RateLimited) => {
                send_command_reply_html(
                    bot,
                    msg,
                    state,
                    "Ты уже отправлял репорт в последние 10 минут. Повтори позже.",
                )
                .await?;
                return Ok(());
            }
            Ok(creation) => creation,
            Err(err) => {
                tracing::error!(%err, "failed to save report");
                send_command_reply_html(
                    bot,
                    msg,
                    state,
                    "Не удалось сохранить репорт. Попробуй позже.",
                )
                .await?;
                return Ok(());
            }
        };

    let text = match creation {
        ReportCreation::Created(_) if admin_ids.is_empty() => {
            "Репорт сохранён, но администратор для доставки не найден."
        }
        ReportCreation::Created(_) => "Репорт принят и поставлен в очередь для администраторов.",
        ReportCreation::AlreadyExists(_) => "Это сообщение уже отправляли на рассмотрение.",
        ReportCreation::RateLimited => unreachable!("rate limit handled above"),
    };
    send_command_reply_html(bot, msg, state, text).await?;
    Ok(())
}

#[cfg(feature = "moderation")]
async fn handle_notspam_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    reason: &str,
    actor: actions::ActorIdentity,
) -> ResponseResult<()> {
    let subject = match actor {
        actions::ActorIdentity::Human { user_id } => {
            crate::features::permissions::AuthenticatedSubject::TelegramUser {
                user_id,
                is_bot: false,
            }
        }
        actions::ActorIdentity::Bot { user_id } => {
            crate::features::permissions::AuthenticatedSubject::BotSelf { user_id }
        }
        actions::ActorIdentity::AnonymousChat { chat_id } => {
            crate::features::permissions::AuthenticatedSubject::TelegramAnonymousChat { chat_id }
        }
        actions::ActorIdentity::Missing => {
            crate::features::permissions::AuthenticatedSubject::Missing
        }
    };
    let Some(author_id) = subject.telegram_user_id() else {
        return Ok(());
    };
    let facts = |live_admin| crate::features::permissions::PolicyFacts {
        owner_id: state.config.owner_telegram_id,
        reviewer_ids: state.config.reviewer_user_ids(),
        live_admin,
    };
    use crate::features::permissions::LiveAdminStatus;
    let resource = crate::features::permissions::Resource::NotSpamTarget {
        chat_id: msg.chat.id.0,
        user_id: author_id,
    };
    let scope = crate::features::permissions::Scope::Chat {
        chat_id: msg.chat.id.0,
    };
    let mut decision = crate::features::permissions::decide(
        subject,
        crate::features::permissions::Action::RecordNotSpam,
        &resource,
        &scope,
        &facts(LiveAdminStatus::NotFetched),
    );
    if !decision.is_allow() && decision.evidence_unavailable() {
        let live = match is_chat_admin(bot.inner(), msg.chat.id.0, author_id).await {
            Ok(true) => LiveAdminStatus::Admin,
            Ok(false) => LiveAdminStatus::NotAdmin,
            Err(err) => {
                tracing::error!(%err, "failed to verify /notspam actor");
                LiveAdminStatus::Unavailable
            }
        };
        decision = crate::features::permissions::decide(
            subject,
            crate::features::permissions::Action::RecordNotSpam,
            &resource,
            &scope,
            &facts(live),
        );
        if decision.evidence_unavailable() {
            send_command_reply_html(bot, msg, state, "Не удалось проверить права.").await?;
            return Ok(());
        }
    }
    if !decision.is_allow() {
        send_command_reply_html(bot, msg, state, "Недостаточно прав.").await?;
        return Ok(());
    }
    if reports::report_target_context(msg, &state.config).is_err() {
        send_command_reply_html(
            bot,
            msg,
            state,
            "Пометить можно только ответом на сообщение участника в этом чате.",
        )
        .await?;
        return Ok(());
    }
    let Some(target) = reports::target_from_reply(msg, reason) else {
        send_command_reply_html(bot, msg, state, "Не удалось определить автора сообщения.").await?;
        return Ok(());
    };
    let note = if reason.trim().is_empty() {
        "Reviewer rejected spam suspicion".to_string()
    } else {
        format!("Reviewer rejected spam suspicion: {}", reason.trim())
    };
    if let Err(err) = labels::record_not_spam(
        command_postgres_pool(state)?,
        target.chat_id,
        target.reported_user_id,
        &note,
        &serde_json::json!({"command": "notspam", "reporter_user_id": author_id}),
        Some(author_id),
    )
    .await
    {
        tracing::error!(%err, "failed to record /notspam label");
        send_command_reply_html(bot, msg, state, "Не удалось сохранить пометку.").await?;
        return Ok(());
    }
    send_command_reply_html(bot, msg, state, "Помечено как не спам.").await?;
    Ok(())
}

#[cfg(feature = "ask")]
async fn handle_note_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    note: &str,
    target_user_id: Option<i64>,
) -> ResponseResult<()> {
    let Some(author) = msg.from.as_ref() else {
        return Ok(());
    };
    if !managed_chat_allows(&state.config, msg.chat.id.0, |chat| chat.ask) {
        return Ok(());
    }
    let allowed = state.config.owner_telegram_id == Some(author.id.0 as i64)
        || (state.config.ask_allow_chat_admins
            && bot
                .get_chat_member(msg.chat.id, author.id)
                .await
                .map(|member| member.kind.is_privileged())
                .unwrap_or(false));
    if !allowed {
        return Ok(());
    }
    let result = match target_user_id {
        Some(target_user_id) => {
            add_user_note(
                command_postgres_pool(state)?,
                msg.chat.id.0,
                target_user_id,
                author.id.0 as i64,
                note,
            )
            .await
        }
        None => {
            add_chat_note(
                command_postgres_pool(state)?,
                msg.chat.id.0,
                author.id.0 as i64,
                note,
            )
            .await
        }
    };
    match result {
        Ok(()) => send_command_html(bot, msg, state, "Заметка сохранена.")
            .await
            .map(|_| ()),
        Err(_) => send_command_html(
            bot,
            msg,
            state,
            "Не удалось сохранить заметку: проверь текст и reply для /user_note.",
        )
        .await
        .map(|_| ()),
    }
}

#[cfg(feature = "ask")]
async fn handle_ask_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    question: &str,
) -> ResponseResult<()> {
    let gateway = GatewayStore::for_state(state, msg.chat.id.0).map_err(|_| {
        teloxide::RequestError::Io(std::io::Error::other("ask gateway unavailable").into())
    })?;
    let claim_token = gateway.claim(msg.id.0).await.map_err(|error| {
        tracing::error!(%error, "failed to reserve ask update idempotently");
        teloxide::RequestError::Io(std::io::Error::other("ask update reservation failed").into())
    })?;
    let Some(claim_token) = claim_token else {
        tracing::debug!(
            chat_id = msg.chat.id.0,
            message_id = msg.id.0,
            "ignored duplicate ask update"
        );
        return Ok(());
    };
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    let native_request = if let Some(stage) = state.native_ask.as_ref() {
        match stage.bind_request(&state.config, msg).await {
            Ok(request) => Some(request),
            Err(error) => {
                tracing::warn!(%error,"native Ask request unqualified; durable retry required before provider I/O");
                if gateway.release(msg.id.0, claim_token).await.is_err() {
                    tracing::warn!("native Ask preflight claim release failed");
                }
                return Err(teloxide::RequestError::Io(
                    std::io::Error::other("native Ask search generation refresh required").into(),
                ));
            }
        }
    } else {
        None
    };
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    let store = match native_request.as_ref() {
        Some(request) => Ok(AskStore::Native(request)),
        None => state.require_postgres_pool().map(AskStore::Postgres),
    };
    #[cfg(not(all(feature = "turso-ops", feature = "search-turso")))]
    let store = state.require_postgres_pool().map(AskStore::Postgres);
    let store = match store {
        Ok(store) => store,
        Err(_) => {
            // Preserve the existing durable retry contract even if the
            // gateway and data backend are unexpectedly inconsistent.
            if gateway.release(msg.id.0, claim_token).await.is_err() {
                tracing::warn!("Ask backend mismatch claim release failed");
            }
            return Err(teloxide::RequestError::Io(
                std::io::Error::other("Ask storage backend unavailable").into(),
            ));
        }
    };
    // Explicit staged epoch only. Bind to the exact admitted actor and same
    // archive/gateway DB before a preview can be enqueued. No PG fallback.
    let delivery = if state.staged_ask_delivery_fence {
        use crate::features::ask::gateway::delivery::{Key, Session};
        let actor = msg
            .from
            .as_ref()
            .and_then(|u| i64::try_from(u.id.0).ok())
            .filter(|id| *id > 0)
            .ok_or_else(|| {
                teloxide::RequestError::Io(
                    std::io::Error::other("Ask actor required for delivery fence").into(),
                )
            })?;
        let key = Key {
            instance: state.config.community.instance.id.clone(),
            chat: msg.chat.id.0,
            command: msg.id.0,
            token: claim_token,
            actor,
        };
        let selected = async {
            #[cfg(feature = "turso-ops")]
            if state.archive_ingress.is_native() {
                return Session::native(
                    state
                        .native_archive_database()
                        .ok_or_else(|| anyhow::anyhow!("same native delivery handle required"))?,
                    key,
                )
                .await;
            }
            anyhow::ensure!(
                !state.archive_ingress.is_native(),
                "native delivery cannot fall back to PG"
            );
            Session::postgres(state.require_postgres_pool()?, key).await
        }
        .await;
        match selected {
            Ok(session) => Some(session),
            Err(error) => {
                tracing::warn!(%error,"delivery revision unqualified");
                let _ = gateway.release(msg.id.0, claim_token).await;
                return Err(delivery_fence_error());
            }
        }
    } else {
        None
    };
    let (stop_heartbeat, mut heartbeat_stop) = tokio::sync::oneshot::channel();
    let (lease_lost_tx, lease_lost_rx) = tokio::sync::oneshot::channel();
    // Once the pre-delivery fence passes, a late heartbeat failure must
    // not cancel the in-flight send: Telegram may already have accepted
    // the answer, and cancelling here risks a duplicate on redelivery.
    let delivery_started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let heartbeat_delivery_started = delivery_started.clone();
    let heartbeat_gateway = gateway.clone();
    let heartbeat_delivery = delivery.clone();
    let heartbeat_message_id = msg.id.0;
    let heartbeat = tokio::spawn(async move {
        let mut lease_lost_tx = Some(lease_lost_tx);
        // One transient renew failure must not cancel a healthy
        // generation: the lease outlives several 60s ticks, so only
        // sustained failure (or an explicit not-renewed) loses it.
        let mut consecutive_errors: u32 = 0;
        loop {
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(60)) => {
                    let renewed=match heartbeat_gateway.renew(heartbeat_message_id,claim_token).await {
                        Ok(false) if heartbeat_delivery.is_some()=>heartbeat_delivery.as_ref().unwrap().renew_preview().await,
                        result=>result,
                    };
                    match renewed {
                        Ok(true) => consecutive_errors = 0,
                        Ok(false) => {
                            if heartbeat_delivery_started
                                .load(std::sync::atomic::Ordering::SeqCst)
                            {
                                tracing::warn!("ask lease lost after delivery started; not cancelling the send");
                                if let Some(sender) = lease_lost_tx.take() { let _ = sender.send(crate::features::ask::gateway::HeartbeatStop::TerminalDelivery); }
                                break;
                            }
                            if let Some(sender) = lease_lost_tx.take() {
                                let _ = sender.send(crate::features::ask::gateway::HeartbeatStop::LeaseLost);
                            }
                            break;
                        }
                        Err(error) => {
                            consecutive_errors += 1;
                            if consecutive_errors >= 5 {
                                if heartbeat_delivery_started
                                    .load(std::sync::atomic::Ordering::SeqCst)
                                {
                                    tracing::warn!("ask lease renewals failing after delivery started; not cancelling the send");
                                    if let Some(sender) = lease_lost_tx.take() { let _ = sender.send(crate::features::ask::gateway::HeartbeatStop::TerminalDelivery); }
                                    break;
                                }
                                tracing::error!(%error, consecutive_errors, "ask update idempotency lease renewals keep failing; cancelling generation");
                                if let Some(sender) = lease_lost_tx.take() {
                                    let _ = sender.send(crate::features::ask::gateway::HeartbeatStop::LeaseLost);
                                }
                                break;
                            }
                            tracing::warn!(%error, consecutive_errors, "transient ask lease renew failure; retrying next tick");
                        }
                    }
                }
                _ = &mut heartbeat_stop => break,
            }
        }
    });
    // Lease selection owns the long-lived Ask generation. Passing the
    // concrete boxed future avoids replicating its state in the select and
    // heartbeat wrapper, while preserving drop/cancellation semantics.
    let result = crate::features::ask::gateway::run_while_claimed(
        Box::pin(run_ask_command(
            bot,
            msg,
            state,
            question,
            AskRunContext {
                store,
                gateway: &gateway,
                claim_token,
                delivery_started,
                delivery: delivery.as_ref(),
            },
        )),
        lease_lost_rx,
    )
    .await;
    let _ = stop_heartbeat.send(());
    let _ = heartbeat.await;
    let Some(result) = result else {
        tracing::error!(
            chat_id = msg.chat.id.0,
            message_id = msg.id.0,
            "cancelled ask generation after losing its idempotency lease"
        );
        if let Err(error) = gateway.release(msg.id.0, claim_token).await {
            tracing::warn!(%error, "could not release lost ask lease after cancelling generation");
        }
        return Ok(());
    };
    let reservation_result = if result.is_ok() {
        gateway.complete(msg.id.0, claim_token).await
    } else {
        gateway.release(msg.id.0, claim_token).await
    };
    if let Err(error) = reservation_result {
        tracing::error!(%error, "failed to finalize ask update idempotency reservation");
    }
    result
}

#[cfg(feature = "ask")]
pub async fn handle_gateway_ask(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    question: &str,
) -> ResponseResult<()> {
    handle_ask_command(bot, msg, state, question).await
}

#[cfg(feature = "ask")]
async fn release_ask_update(gateway: &GatewayStore, msg: &Message, claim_token: uuid::Uuid) {
    if let Err(error) = gateway.release(msg.id.0, claim_token).await {
        tracing::error!(%error, "failed to release unstarted ask update reservation");
    }
}

#[cfg(feature = "ask")]
struct AskRunContext<'a> {
    store: AskStore<'a>,
    gateway: &'a GatewayStore,
    claim_token: uuid::Uuid,
    delivery_started: std::sync::Arc<std::sync::atomic::AtomicBool>,
    delivery: Option<&'a crate::features::ask::gateway::delivery::Session>,
}

#[cfg(feature = "ask")]
async fn run_ask_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    question: &str,
    context: AskRunContext<'_>,
) -> ResponseResult<()> {
    let AskRunContext {
        store,
        gateway,
        claim_token,
        delivery_started,
        delivery,
    } = context;
    let config = &state.config;
    let Some(user) = msg.from.as_ref() else {
        release_ask_update(gateway, msg, claim_token).await;
        return Ok(());
    };
    let private_scope_chat_id = config
        .community
        .ask
        .default_chat
        .as_deref()
        .and_then(|key| config.chat_by_key(key))
        .map(|chat| chat.config.id);
    let is_private_allowed = msg.chat.is_private()
        && private_scope_chat_id.is_some()
        && config.ask_private_user_ids.contains(&(user.id.0 as i64));
    let is_ask_chat = managed_chat_allows(config, msg.chat.id.0, |chat| chat.ask);
    if !config.ask_enabled || (!is_ask_chat && !is_private_allowed) {
        release_ask_update(gateway, msg, claim_token).await;
        return Ok(());
    }
    if question.trim().is_empty() {
        if delivery.is_some() {
            release_ask_update(gateway, msg, claim_token).await;
            return Err(delivery_fence_error());
        }
        send_command_html(bot, msg, state, "Напиши вопрос: /ask &lt;вопрос&gt;.").await?;
        release_ask_update(gateway, msg, claim_token).await;
        return Ok(());
    }
    let retrieval_scope_chat_id =
        ask_retrieval_scope_chat_id(msg.chat.id.0, msg.chat.is_private(), private_scope_chat_id);
    if config
        .mcp_read_scope_for_chat(retrieval_scope_chat_id)
        .is_err()
    {
        if delivery.is_some() {
            release_ask_update(gateway, msg, claim_token).await;
            return Err(delivery_fence_error());
        }
        tracing::warn!(
            retrieval_scope_chat_id,
            "rejected /ask outside the configured primary MCP scope"
        );
        send_command_html(
            bot,
            msg,
            state,
            "Помощник пока доступен только в основном чате.",
        )
        .await?;
        release_ask_update(gateway, msg, claim_token).await;
        return Ok(());
    }

    let use_native_draft = msg.chat.is_private();
    let Ok(permit) = state.ask_slots.clone().try_acquire_owned() else {
        if delivery.is_some() {
            release_ask_update(gateway, msg, claim_token).await;
            return Err(delivery_fence_error());
        }
        send_command_html(
            bot,
            msg,
            state,
            "Сейчас отвечаю на другой вопрос. Попробуй /ask чуть позже.",
        )
        .await?;
        release_ask_update(gateway, msg, claim_token).await;
        return Ok(());
    };
    let backend = AskDrafterBackend::new(
        bot.clone(),
        msg.chat.id,
        user.id,
        use_native_draft,
        ReplyParameters::new(msg.id).allow_sending_without_reply(),
    );
    let tracker = crate::telegram::ask_drafter::PreviewTracker::default();
    let backend = if let Some(delivery) = delivery {
        use crate::features::ask::gateway::delivery::PreviewMode;
        use teloxide::drafter::{DrafterBackend, DrafterMode};
        let mode = match backend.capabilities().mode {
            DrafterMode::NativeDraft => PreviewMode::PrivateDraft,
            DrafterMode::EditInPlace => PreviewMode::PublicEdit,
            _ => return Err(delivery_fence_error()),
        };
        if !delivery
            .begin_preview(mode)
            .await
            .map_err(|_| delivery_fence_error())?
        {
            return Err(delivery_fence_error());
        }
        backend.observe_preview(tracker.clone())
    } else {
        backend
    };
    let (drafter, draft_sink) = Drafter::snapshots(
        backend,
        state.drafter_limiter.clone(),
        DraftConfig::default(),
    )
    .map_err(|err| {
        tracing::error!(%err, "failed to initialize /ask drafter");
        teloxide::RequestError::Io(std::io::Error::other("failed to initialize ask drafter").into())
    })?;
    let pushed = draft_sink.update(ask_progress_preview(
        AskProgress::Preparing,
        use_native_draft,
        &ask_progress_title(&state.config),
    ));
    if let Err(err) = &pushed {
        tracing::debug!(%err,"failed to queue initial /ask progress preview");
    }
    let flushed = drafter.flush().await;
    if let Err(err) = &flushed {
        tracing::debug!(%err,"failed to deliver initial /ask progress preview");
    }
    if let Some(delivery) = delivery {
        use crate::features::ask::gateway::delivery::PreviewReceipt;
        use teloxide::drafter::DraftFlushError;
        let receipt = match (&pushed, &flushed, tracker.receipt()) {
            (_, Err(DraftFlushError::AcceptedWithoutId { .. }), _) => {
                PreviewReceipt::AcceptedWithoutId
            }
            (_, _, Some(receipt)) => receipt,
            (Err(_), _, None) => PreviewReceipt::NotAttempted,
            (_, Err(DraftFlushError::RateLimiter(_)), None) => PreviewReceipt::NotAttempted,
            _ => PreviewReceipt::Unknown,
        };
        if !delivery
            .preview_receipt(receipt)
            .await
            .map_err(|_| delivery_fence_error())?
        {
            return Err(delivery_fence_error());
        }
        // Missing/uncertain first public send may already exist externally.
        // The gateway is terminal and operator reconciliation is explicit.
        // This revision qualifies generation only after a typed acknowledged
        // private draft or addressable public preview. Even known local or
        // remote rejection is terminal here; no progress retry can create a
        // second preview behind an already-recorded receipt. A separate
        // known-rejection continuation policy can be qualified later.
        if !matches!(
            receipt,
            PreviewReceipt::PrivateAcknowledged | PreviewReceipt::PublicAddressable(_)
        ) {
            return Err(delivery_fence_error());
        }
    }
    let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
    let reply_image_base64 = match msg.reply_to_message() {
        Some(reply) => match download_largest_photo_base64(bot, reply, config).await {
            Ok(image) => image,
            Err(err) => {
                tracing::warn!(%err, "failed to download /ask reply image");
                None
            }
        },
        None => None,
    };
    let sandbox_files = if config.ask_python_sandbox_enabled {
        match msg.reply_to_message() {
            Some(reply) => match download_ask_sandbox_document(bot, reply).await {
                Ok(Some(file)) => vec![file],
                Ok(None) => Vec::new(),
                Err(_) => {
                    tracing::warn!("failed to load /ask reply document into Python sandbox");
                    Vec::new()
                }
            },
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let reply_context = build_ask_reply_context(msg, retrieval_scope_chat_id, &sandbox_files);
    let input = AskCommandInput {
        chat_id: msg.chat.id.0,
        scope_chat_id: retrieval_scope_chat_id,
        command_message_id: msg.id.0,
        requester_user_id: user.id.0 as i64,
        requester_identity: requester_identity(user),
        question: question.to_owned(),
        reply_to_message_id: msg.reply_to_message().map(|reply| reply.id.0),
        reply_context,
        reply_image_base64,
        sandbox_files,
        allow_mutations: true,
    };
    let ask_service = AskService::new_selected(
        store,
        config,
        retrieval_scope_chat_id,
        &state.llm_formatter,
        &state.render_time,
    );
    let answer = ask_service.execute(input, Some(&progress_tx));
    tokio::pin!(answer);
    let mut progress_open = true;
    let mut last_progress = AskProgress::Preparing;
    let answer = loop {
        tokio::select! {
            answer = &mut answer => break answer,
            update = progress_rx.recv(), if progress_open => match update {
                Some(update) if update != last_progress => {
                    last_progress = update;
                    if let Err(err) = draft_sink.update(ask_progress_preview(
                        update,
                        use_native_draft,
                        &ask_progress_title(&state.config),
                    )) {
                        tracing::debug!(%err, "failed to update ask progress preview");
                    }
                }
                Some(_) => {}
                None => progress_open = false,
            }
        }
    };
    drop(permit);
    store.verify_retrieval_ready().await.map_err(|_| {
        teloxide::RequestError::Io(
            std::io::Error::other(
                "native Ask search generation changed; retry before final delivery",
            )
            .into(),
        )
    })?;
    let (run, audit_status) = match &answer {
        Ok(answer) => (answer.ask_run_id, AskRunStatus::DeliveryPending),
        Err(error) => (error.ask_run_id, AskRunStatus::Failed),
    };
    store
        .audit()
        .require_delivery_ready(run, audit_status)
        .await
        .map_err(|_| {
            teloxide::RequestError::Io(
                std::io::Error::other("ask audit not ready for final delivery").into(),
            )
        })?;
    if let Some(delivery) = delivery {
        use crate::features::ask::gateway::delivery::AuditTarget;
        let audit = match &answer {
            Ok(answer) => AuditTarget::Answer(answer.ask_run_id.ok_or_else(delivery_fence_error)?),
            Err(error) => AuditTarget::Failure(error.ask_run_id),
        };
        // The heartbeat must not cancel an in-flight terminal-intent commit.
        // Actual outbound I/O still requires the atomic live claim/audit CAS.
        delivery_started.store(true, std::sync::atomic::Ordering::SeqCst);
        if !delivery
            .begin_rich(audit)
            .await
            .map_err(|_| delivery_fence_error())?
        {
            return Err(delivery_fence_error());
        }
    } else {
        match gateway.renew(msg.id.0, claim_token).await {
            Ok(true) => {
                delivery_started.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(false) => {
                tracing::warn!(
                    message_id = msg.id.0,
                    "ask update lost its lease before delivery"
                );
                return Ok(());
            }
            Err(error) => {
                tracing::error!(%error, "failed to fence ask answer delivery by lease ownership");
                return Err(teloxide::RequestError::Io(
                    std::io::Error::other("ask delivery lease check failed").into(),
                ));
            }
        }
    }
    match answer {
        Ok(answer) => {
            let ask_run_id = answer.ask_run_id;
            let pending_conversation_memory = answer.pending_conversation_memory;
            let rendered = answer.rendered;
            match crate::telegram::archive::reply(
                msg,
                None,
                crate::telegram::archive::public(
                    msg.chat.id,
                    drafter.finish(rendered.rich_message.skip_entity_detection(true)),
                ),
            )
            .await
            {
                Ok(ack) => {
                    if let Some(delivery) = delivery {
                        if !record_fenced_ack(
                            delivery,
                            crate::features::ask::gateway::delivery::Attempt::Rich,
                            &ack,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                    } else {
                        record_ask_delivery(
                            store,
                            ask_run_id,
                            AskRunStatus::Completed,
                            "rich_delivered",
                            None,
                        )
                        .await;
                    }
                    commit_delivered_conversation_memory(store, pending_conversation_memory).await;
                    Ok(())
                }
                Err(err) => {
                    fallback_after_finish_error(
                        bot,
                        msg,
                        state,
                        store,
                        delivery,
                        AskFallback {
                            ask_run_id,
                            status: AskRunStatus::Completed,
                            text: rendered.fallback_text.clone(),
                            pending_conversation_memory,
                        },
                        err,
                    )
                    .await
                }
            }
        }
        Err(err) => {
            tracing::warn!(%err, error_kind = err.kind.as_str(), "ask assistant failed");
            let ask_run_id = err.ask_run_id;
            let failure_message = ask_failure_message(err.kind);
            match crate::telegram::archive::reply(
                msg,
                Some(failure_message),
                crate::telegram::archive::public(
                    msg.chat.id,
                    drafter.finish(
                        InputRichMessage::markdown(failure_message).skip_entity_detection(true),
                    ),
                ),
            )
            .await
            {
                Ok(ack) => {
                    if let Some(delivery) = delivery {
                        record_fenced_ack(
                            delivery,
                            crate::features::ask::gateway::delivery::Attempt::Rich,
                            &ack,
                        )
                        .await?;
                    } else {
                        record_ask_delivery(
                            store,
                            ask_run_id,
                            AskRunStatus::Failed,
                            "failure_message_delivered",
                            None,
                        )
                        .await;
                    }
                    Ok(())
                }
                Err(finish_err) => {
                    fallback_after_finish_error(
                        bot,
                        msg,
                        state,
                        store,
                        delivery,
                        AskFallback {
                            ask_run_id,
                            status: AskRunStatus::Failed,
                            text: failure_message.to_owned(),
                            pending_conversation_memory: None,
                        },
                        finish_err,
                    )
                    .await
                }
            }
        }
    }
}

#[cfg(feature = "ask")]
async fn handle_forget_command(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
) -> ResponseResult<()> {
    use anatase_engine_api::Failure;
    let engine = crate::engine::Invocation::bind(state, msg);
    let response = match anatase_commands::forget(&engine).await {
        Err(Failure::Denied) => return Ok(()),
        Err(Failure::Unavailable | Failure::InvalidQuery | Failure::TimedOut) => {
            "Не удалось подтвердить удаление памяти. Повторите /forget позже."
        }
        Ok(response) => response,
    };
    send_command_html(bot, msg, state, response)
        .await
        .map(|_| ())
}

#[cfg(feature = "ask")]
fn may_send_fallback(certainty: DeliveryCertainty) -> bool {
    matches!(
        certainty,
        DeliveryCertainty::NotAttempted | DeliveryCertainty::Rejected
    )
}

#[cfg(feature = "ask")]
fn finish_error_certainty<E>(error: &DraftFinishError<E>) -> DeliveryCertainty {
    match error {
        DraftFinishError::WorkerStoppedBeforeCommand | DraftFinishError::RateLimiter(_) => {
            DeliveryCertainty::NotAttempted
        }
        DraftFinishError::WorkerStoppedAfterCommand { delivery }
        | DraftFinishError::RequestTimeout { delivery }
        | DraftFinishError::DeadlineExceeded { delivery }
        | DraftFinishError::Backend { delivery, .. } => *delivery,
        _ => DeliveryCertainty::Unknown,
    }
}

#[cfg(feature = "ask")]
struct AskFallback {
    ask_run_id: Option<i64>,
    status: AskRunStatus,
    text: String,
    pending_conversation_memory: Option<PendingConversationMemory>,
}

#[cfg(feature = "ask")]
fn delivery_fence_error() -> teloxide::RequestError {
    teloxide::RequestError::Io(
        std::io::Error::other("Ask delivery fence requires explicit reconciliation").into(),
    )
}
#[cfg(feature = "ask")]
async fn record_fenced_ack(
    delivery: &crate::features::ask::gateway::delivery::Session,
    attempt: crate::features::ask::gateway::delivery::Attempt,
    message: &Message,
) -> ResponseResult<bool> {
    use crate::features::ask::gateway::delivery::Receipt;
    let receipt = if message.id.0 > 0 {
        Receipt::Confirmed(message.id.0)
    } else {
        Receipt::AcceptedWithoutId
    };
    if !delivery
        .receipt(
            attempt,
            receipt,
            crate::telegram::archive::committed().await,
        )
        .await
        .map_err(|_| delivery_fence_error())?
    {
        return Err(delivery_fence_error());
    }
    Ok(matches!(receipt, Receipt::Confirmed(_)))
}

#[cfg(feature = "ask")]
async fn fallback_after_finish_error(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    command: &Message,
    state: &AppState,
    store: AskStore<'_>,
    delivery: Option<&crate::features::ask::gateway::delivery::Session>,
    fallback: AskFallback,
    error: DraftFinishError<teloxide::drafter::DrafterRequestError>,
) -> ResponseResult<()> {
    let ask_run_id = fallback.ask_run_id;
    let certainty = finish_error_certainty(&error);
    if let Some(delivery) = delivery {
        use crate::features::ask::gateway::delivery::{Attempt, Receipt};
        let receipt = if matches!(&error, DraftFinishError::AcceptedWithoutId) {
            Receipt::AcceptedWithoutId
        } else {
            match certainty {
                DeliveryCertainty::Unknown => Receipt::Unknown,
                DeliveryCertainty::Rejected => Receipt::Rejected,
                DeliveryCertainty::NotAttempted => Receipt::NotAttempted,
            }
        };
        if !delivery
            .receipt(Attempt::Rich, receipt, false)
            .await
            .map_err(|_| delivery_fence_error())?
        {
            return Err(delivery_fence_error());
        }
        if !matches!(receipt, Receipt::Rejected | Receipt::NotAttempted) {
            state.ask_delivery_metrics.record_unknown_delivery_failure();
            return Ok(());
        }
        if !delivery
            .begin_fallback()
            .await
            .map_err(|_| delivery_fence_error())?
        {
            return Err(delivery_fence_error());
        }
        match send_ask_fallback_message(bot, command, &fallback.text).await {
            Ok(message) => {
                if record_fenced_ack(delivery, Attempt::Fallback, &message).await? {
                    commit_delivered_conversation_memory(
                        store,
                        fallback.pending_conversation_memory,
                    )
                    .await;
                }
                return Ok(());
            }
            Err(error) => {
                let receipt = match &error {
                    teloxide::RequestError::Validation(_)
                    | teloxide::RequestError::Serialization(_) => Receipt::NotAttempted,
                    teloxide::RequestError::RetryAfter(_)
                    | teloxide::RequestError::MigrateToChatId(_) => Receipt::Rejected,
                    teloxide::RequestError::Api(teloxide::ApiError::ServerFailure(_)) => {
                        Receipt::Unknown
                    }
                    teloxide::RequestError::Api(_) => Receipt::Rejected,
                    _ => Receipt::Unknown,
                };
                if !delivery
                    .receipt(Attempt::Fallback, receipt, false)
                    .await
                    .map_err(|_| delivery_fence_error())?
                {
                    return Err(delivery_fence_error());
                }
                return Err(error);
            }
        }
    }

    if may_send_fallback(certainty) {
        tracing::warn!(?certainty, %error, "rich /ask delivery rejected; sending fallback");
    } else {
        tracing::error!(
            ?certainty,
            %error,
            ask_run_id,
            "rich /ask delivery is unknown; suppressing fallback"
        );
    }
    apply_finish_error_policy(
        certainty,
        fallback.status,
        || async {
            let sent = send_ask_fallback(bot, command, &fallback.text).await;
            if sent.is_ok() {
                commit_delivered_conversation_memory(store, fallback.pending_conversation_memory)
                    .await;
            }
            sent
        },
        || state.ask_delivery_metrics.record_unknown_delivery_failure(),
        |status, outcome, certainty| {
            record_ask_delivery(store, ask_run_id, status, outcome, certainty)
        },
    )
    .await
}

#[cfg(feature = "ask")]
async fn commit_delivered_conversation_memory(
    store: AskStore<'_>,
    pending: Option<PendingConversationMemory>,
) {
    let Some(pending) = pending else {
        return;
    };
    if let Err(error) = store
        .append_turn(
            &pending.scope,
            &pending.turn,
            pending.retention_days,
            pending.max_turns,
        )
        .await
    {
        tracing::error!(%error, "failed to persist delivered ask conversation turn");
    }
}

#[cfg(feature = "ask")]
async fn apply_finish_error_policy<SendFallback, SendFuture, RecordDelivery, RecordFuture>(
    certainty: DeliveryCertainty,
    fallback_status: AskRunStatus,
    send_fallback: SendFallback,
    record_unknown: impl FnOnce(),
    record_delivery: RecordDelivery,
) -> ResponseResult<()>
where
    SendFallback: FnOnce() -> SendFuture,
    SendFuture: Future<Output = ResponseResult<()>>,
    RecordDelivery: FnOnce(AskRunStatus, &'static str, Option<DeliveryCertainty>) -> RecordFuture,
    RecordFuture: Future<Output = ()>,
{
    if !may_send_fallback(certainty) {
        record_unknown();
        record_delivery(
            AskRunStatus::Failed,
            "rich_delivery_unknown",
            Some(certainty),
        )
        .await;
        return Ok(());
    }

    let result = send_fallback().await;
    let (status, outcome) = if result.is_ok() {
        (fallback_status, "fallback_delivered")
    } else {
        (AskRunStatus::Failed, "fallback_failed")
    };
    record_delivery(status, outcome, Some(certainty)).await;
    result
}

#[cfg(feature = "ask")]
async fn record_ask_delivery(
    store: AskStore<'_>,
    ask_run_id: Option<i64>,
    status: AskRunStatus,
    outcome: &str,
    certainty: Option<DeliveryCertainty>,
) {
    let Some(ask_run_id) = ask_run_id else {
        return;
    };
    let outcome = if outcome.ends_with("_delivered") && !crate::telegram::archive::committed().await
    {
        tracing::error!(ask_run_id, "delivered answer needs archive reconciliation");
        "delivered_archive_failed"
    } else {
        outcome
    };
    if let Err(error) = store
        .audit()
        .finish_delivery(ask_run_id, status, outcome, certainty)
        .await
    {
        tracing::warn!(%error, ask_run_id, outcome, "failed to record ask delivery outcome");
    }
}

#[cfg(feature = "ask")]
async fn send_ask_fallback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    command: &Message,
    markdown: &str,
) -> ResponseResult<()> {
    send_ask_fallback_message(bot, command, markdown)
        .await
        .map(|_| ())
}
#[cfg(feature = "ask")]
async fn send_ask_fallback_message(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    command: &Message,
    markdown: &str,
) -> ResponseResult<Message> {
    crate::telegram::archive::reply(command, Some(markdown), async {
        if let Some(html) = ask_fallback_html(markdown) {
            crate::telegram::render::send_html_reply(bot, command.chat.id, command.id, html).await
        } else {
            crate::telegram::archive::public(command.chat.id, async {
                bot.send_document(
                    InputFile::memory(markdown.as_bytes().to_vec()).file_name("ask-answer.md"),
                )
                .chat_id(command.chat.id)
                .reply_parameters(ReplyParameters::new(command.id).allow_sending_without_reply())
                .await
            })
            .await
        }
    })
    .await
}

#[cfg(feature = "ask")]
fn ask_fallback_html(markdown: &str) -> Option<String> {
    let html = escape_html(markdown);
    (html.chars().count() <= TELEGRAM_TEXT_LIMIT).then_some(html)
}

#[cfg(feature = "ask")]
fn build_ask_reply_context(
    msg: &Message,
    discussion_chat_id: i64,
    sandbox_files: &[AskSandboxFile],
) -> Option<String> {
    msg.reply_to_message().map(|reply| {
        let author = reply
            .from
            .as_ref()
            .map(|user| {
                let name = format!(
                    "{}{}",
                    user.first_name,
                    user.last_name
                        .as_deref()
                        .map(|last_name| format!(" {last_name}"))
                        .unwrap_or_default()
                );
                format!(
                    "{name} (telegram_user_id={}, username={})",
                    user.id.0,
                    user.username.as_deref().unwrap_or("нет")
                )
            })
            .unwrap_or_else(|| "неизвестный автор".to_string());
        let media = [
            reply.photo().is_some().then_some("photo"),
            reply.video().is_some().then_some("video"),
            reply.document().is_some().then_some("document"),
            reply.voice().is_some().then_some("voice"),
            reply.audio().is_some().then_some("audio"),
            reply.sticker().is_some().then_some("sticker"),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        let sandbox_files = if sandbox_files.is_empty() {
            "нет".to_string()
        } else {
            sandbox_files
                .iter()
                .map(|file| file.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "message_id={}\nauthor={}\nmessage_url={}\nmedia={}\npython_sandbox_files={}\ntext={}",
            reply.id.0,
            author,
            (reply.chat.id.0 == discussion_chat_id)
                .then(|| message_url(discussion_chat_id, reply.id.0))
                .flatten()
                .as_deref()
                .unwrap_or("нет"),
            if media.is_empty() { "нет" } else { &media },
            sandbox_files,
            crate::telegram::entities::message_text(reply)
                .as_deref()
                .unwrap_or("[нет текста]")
        )
    })
}

#[cfg(feature = "ask")]
fn ask_retrieval_scope_chat_id(
    chat_id: i64,
    is_private: bool,
    default_chat_id: Option<i64>,
) -> i64 {
    if is_private {
        default_chat_id.unwrap_or(chat_id)
    } else {
        chat_id
    }
}

#[cfg(feature = "ask")]
fn ask_progress_message(progress: AskProgress) -> &'static str {
    match progress {
        AskProgress::Preparing => "⏳ Подготавливаю ответ…",
        AskProgress::ResolvingPerson => "🔎 Нахожу участника и проверяю профиль…",
        AskProgress::SearchingChat => "🔎 Ищу и сверяю сообщения в истории чата…",
        AskProgress::CheckingExternalSources => "🌐 Проверяю внешние источники…",
        AskProgress::CheckingNotes => "📝 Проверяю сохранённые заметки…",
        AskProgress::Computing => "🧮 Считаю…",
        AskProgress::FormingAnswer => "✍️ Формирую ответ…",
    }
}

#[cfg(feature = "ask")]
fn ask_progress_title(config: &crate::config::Config) -> String {
    match config.agent_profile.as_ref() {
        Some(profile) if !profile.identity.trim().is_empty() => {
            format!("{} /ask", profile.identity.trim())
        }
        _ => "/ask".to_owned(),
    }
}

#[cfg(feature = "ask")]
fn ask_progress_preview(
    progress: AskProgress,
    use_native_draft: bool,
    title: &str,
) -> InputRichMessage {
    let message = ask_progress_message(progress);
    if !use_native_draft {
        return InputRichMessage::markdown(message);
    }

    InputRichMessage::blocks([
        InputRichBlock::Heading(InputRichBlockSectionHeading {
            text: RichText::from(title.to_owned()),
            size: 2,
        }),
        InputRichBlock::Thinking(InputRichBlockThinking {
            text: message.into(),
        }),
    ])
}

#[cfg(feature = "ask")]
fn requester_identity(user: &teloxide::types::User) -> String {
    let mut identity = user.first_name.clone();
    if let Some(last_name) = user.last_name.as_deref().filter(|value| !value.is_empty()) {
        identity.push(' ');
        identity.push_str(last_name);
    }
    if let Some(username) = user.username.as_deref().filter(|value| !value.is_empty()) {
        identity.push_str(" (@");
        identity.push_str(username);
        identity.push(')');
    }
    identity.chars().take(120).collect()
}

#[cfg(feature = "ask")]
fn ask_failure_message(kind: AskFailureKind) -> &'static str {
    match kind {
        AskFailureKind::Timeout => "Не успел ответить. Попробуй сузить вопрос.",
        AskFailureKind::ToolError => "Поиск по истории пока недоступен. Попробуй позже.",
        AskFailureKind::InvalidAction => "Не получилось ответить. Попробуй ещё раз.",
        AskFailureKind::InvalidOutput | AskFailureKind::GenerationError => {
            "Не получилось ответить. Попробуй чуть позже."
        }
    }
}

pub async fn handle_reply_user_stats_command(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    msg: Message,
    state: AppState,
) -> ResponseResult<bool> {
    // This fallback runs after the update pipeline has persisted the message.
    let Some(command) = msg
        .text()
        .or_else(|| msg.caption())
        .and_then(|text| bare_userstats(text, &state.command_usernames))
    else {
        return Ok(false);
    };
    if stats_available(&state.config, msg.chat.id.0, msg.chat.is_private()) {
        read_only::dispatch(&bot, &msg, &state, command).await?;
    }
    Ok(true)
}

fn sender_user_id(msg: &Message) -> Option<i64> {
    msg.from.as_ref().map(|user| user.id.0 as i64)
}

fn bare_userstats(text: &str, names: &[String]) -> Option<Command> {
    let mut parts = text.split_whitespace();
    let token = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let username = match token.split_once('@') {
        Some((_, name)) if !name.is_empty() => names
            .iter()
            .find(|valid| valid.eq_ignore_ascii_case(name))?
            .as_str(),
        Some(_) => return None,
        None => "",
    };
    match Command::parse(token, username).ok()? {
        cmd @ (Command::UserStats(_) | Command::UserStatus(_)) => Some(cmd),
        _ => None,
    }
}

#[test]
fn fallback_accepts_only_our_bare_stats_commands() {
    let names = ["BotName".to_owned(), "Alias".to_owned()];
    for text in ["/userstats", " /userstatus@botname  ", "/userstats@ALIAS"] {
        assert!(bare_userstats(text, &names).is_some());
    }
    for text in [
        "/userstats@foreign",
        "/userstatus@",
        "/me",
        "/userstats 123",
        "/userstats@Alias -e",
    ] {
        assert!(bare_userstats(text, &names).is_none());
    }
}

/// Layout probe for the exact inner futures reached by the production
/// command/replay path. Tests only construct/drop these futures, never poll.
#[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn report_ask_inner_future_layout(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
) -> anyhow::Result<()> {
    let gateway = GatewayStore::for_state(state, msg.chat.id.0)?;
    let store = AskStore::Postgres(state.require_postgres_pool()?);
    let service = AskService::new_selected(
        store,
        &state.config,
        msg.chat.id.0,
        &state.llm_formatter,
        &state.render_time,
    );
    let actor = msg.from.as_ref().map(|u| u.id.0 as i64).unwrap_or_default();
    let input = AskCommandInput {
        chat_id: msg.chat.id.0,
        scope_chat_id: msg.chat.id.0,
        command_message_id: msg.id.0,
        requester_user_id: actor,
        requester_identity: "synthetic".into(),
        question: "synthetic layout only".into(),
        reply_to_message_id: None,
        reply_context: None,
        reply_image_base64: None,
        sandbox_files: Vec::new(),
        allow_mutations: false,
    };
    macro_rules! layout {
        ($label:literal,$future:expr) => {{
            let future = $future;
            println!("{}={}", $label, std::mem::size_of_val(&future));
            drop(future);
        }};
    }
    layout!("ask_service_execute", service.execute(input, None));
    layout!(
        "actions_dispatch_ask",
        actions::dispatch_ask(
            bot,
            msg,
            state,
            Command::Ask("synthetic layout only".into())
        )
    );

    layout!(
        "actions_dispatch",
        actions::dispatch(
            bot,
            msg,
            state,
            Command::Ask("synthetic layout only".into())
        )
    );
    layout!(
        "legacy_command_scoped",
        handle_command_scoped(
            bot.clone(),
            msg.clone(),
            Command::Ask("synthetic layout only".into()),
            state.clone()
        )
    );
    layout!(
        "legacy_command",
        handle_command(
            bot.clone(),
            msg.clone(),
            Command::Ask("synthetic layout only".into()),
            state.clone()
        )
    );
    layout!(
        "native_command_work",
        native_command_work(
            bot,
            msg,
            state,
            Command::Ask("synthetic layout only".into()),
            0
        )
    );
    layout!(
        "run_ask_command",
        run_ask_command(
            bot,
            msg,
            state,
            "synthetic layout only",
            AskRunContext {
                store,
                gateway: &gateway,
                claim_token: uuid::Uuid::nil(),
                delivery_started: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
                delivery: None,
            }
        )
    );
    layout!(
        "handle_ask_command",
        handle_ask_command(bot, msg, state, "synthetic layout only")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    #[test]
    fn bound_ask_route_precedes_native_stats_without_admitting_a_stage() {
        for (text, expected) in [
            ("/ask test", true),
            ("/forget", true),
            ("/topword -re кот", false),
            ("/me", false),
            ("/ping", false),
            ("/help", false),
        ] {
            let command = Command::parse(text, "bot").unwrap();
            for native in [false, true] {
                for ask_bound in [false, true] {
                    assert_eq!(
                        super::selects_bound_native_ask(native, ask_bound, &command),
                        native && ask_bound && expected,
                        "{text}"
                    );
                }
            }
        }
    }

    #[cfg(feature = "ask")]
    use super::ask_fallback_html;
    #[cfg(feature = "ask")]
    #[test]
    fn group_ask_uses_its_own_chat_and_rich_reply_is_visible() {
        assert_eq!(
            ask_retrieval_scope_chat_id(-100222, false, Some(-100111)),
            -100222
        );
        assert_eq!(
            ask_retrieval_scope_chat_id(42, true, Some(-100111)),
            -100111
        );
        let msg: Message = serde_json::from_value(serde_json::json!({
            "message_id":10,"date":1,"chat":{"id":-100111,"type":"supergroup","title":"Тест"},"text":"/ask и что?",
            "reply_to_message":{"message_id":9,"date":1,"chat":{"id":-100111,"type":"supergroup","title":"Тест"},
                "rich_message":{"blocks":[{"type":"paragraph","text":"Предыдущий ответ"}]}}
        })).unwrap();
        let sandbox_files = [AskSandboxFile {
            name: "upload_report.csv".to_string(),
            bytes: b"private table contents".to_vec(),
        }];
        let context = build_ask_reply_context(&msg, -100111, &sandbox_files).unwrap();
        assert!(context.contains("Предыдущий ответ"));
        assert!(context.contains("python_sandbox_files=upload_report.csv"));
        assert!(!context.contains("private table contents"));
        assert!(!context.contains("[нет текста]"));
    }
    use super::*;

    #[test]
    fn parses_rich_and_forced_plain_flags() {
        assert!(matches!(render_from_args("-r"), StatsRender::Rich));
        assert!(matches!(render_from_args("week --rich"), StatsRender::Rich));
        assert!(matches!(render_from_args("week"), StatsRender::Rich));
        assert!(matches!(render_from_args("week -p"), StatsRender::Html));
        assert!(matches!(
            render_from_args("--rich --poor"),
            StatsRender::Html
        ));
    }

    #[test]
    fn parses_topword_argument_and_render_flags() {
        let parsed = parse_top_word_args("амудятел -p").expect("valid word");
        assert_eq!(parsed.query.phrase(), Some("амудятел"));
        assert_eq!(parsed.render, StatsRender::Html);

        let parsed = parse_top_word_args("SpaceBunny --rich").expect("valid word");
        assert_eq!(parsed.query.phrase(), Some("SpaceBunny"));
        assert_eq!(parsed.render, StatsRender::Rich);
    }

    #[test]
    fn parses_topword_phrases_and_rejects_bad_tokens() {
        assert!(parse_top_word_args("").is_none());
        assert_eq!(
            parse_top_word_args(" ДВА  слова -r")
                .unwrap()
                .query
                .phrase()
                .unwrap(),
            "ДВА слова"
        );
        assert_eq!(
            parse_top_word_args("ΟΣ İSTANBUL")
                .unwrap()
                .query
                .phrase()
                .unwrap(),
            "ΟΣ İSTANBUL"
        );
        assert_eq!(
            parse_top_word_args("слово!").unwrap().query.phrase(),
            Some("слово")
        );
        assert!(parse_top_word_args("?!").is_none());
        assert!(parse_top_word_args(&"а".repeat(65)).is_none());
    }

    #[cfg(feature = "ask")]
    #[test]
    fn ask_fallback_uses_a_document_when_html_escaping_expands_the_text_past_limit() {
        assert!(ask_fallback_html(&"<&>".repeat(500)).is_none());
        assert_eq!(
            ask_fallback_html("short answer").as_deref(),
            Some("short answer")
        );
    }

    #[test]
    fn reads_typed_command_args_from_full_message_text() {
        assert!(
            matches!(Command::parse("/stats_day -r","bot"),Ok(Command::StatsDay(a)) if a.render==StatsRender::Rich)
        );
        assert!(
            matches!(Command::parse("/userstats 445144708 -r","bot"),Ok(Command::UserStats(a)) if a.target.as_deref()==Some("445144708") && a.render==StatsRender::Rich)
        );
        assert!(
            matches!(Command::parse("/topmsg","bot"),Ok(Command::TopMsg(a)) if !a.output.ephemeral && a.lookback.is_none())
        );
    }

    #[test]
    fn topmsg_accepts_one_positional_lookback_and_retains_output_flags() {
        use crate::features::stats::types::RankingLookback;
        for (text, lookback, invalid) in [
            ("/topmsg", None, false),
            ("/topmsg 1d", Some(1), false),
            ("/topmsg@bot 7d", Some(7), false),
            ("/topmsg 1m", Some(30), false),
            ("/topmsg 30d", Some(30), false),
            ("/topmsg 7d 1m", None, true),
            ("/topmsg unknown", None, true),
            ("/topmsg 2D", Some(2), false),
            ("/topmsg 3w", Some(21), false),
            ("/topmsg 2m", Some(60), false),
            ("/topmsg 65535d", Some(65535), false),
            ("/topmsg 65536d", None, true),
            ("/topmsg 65535m", None, true),
            ("/topmsg 0d", None, true),
            ("/topmsg -1d", None, true),
            ("/topmsg +2w", None, true),
            ("/topmsg 1.5d", None, true),
            ("/topmsg 3h", None, true),
        ] {
            assert!(matches!(Command::parse(text, "bot"), Ok(Command::TopMsg(a))
                if a.lookback.map(RankingLookback::days) == lookback && a.invalid == invalid));
        }
        assert!(
            matches!(Command::parse("/topmsg 7d -p -e", "bot"), Ok(Command::TopMsg(a))
            if a.lookback.map(RankingLookback::days) == Some(7) && a.output.render == StatsRender::Html && a.output.ephemeral)
        );
    }

    #[test]
    fn topword_accepts_quoted_or_bare_phrases_from_full_command_without_switches() {
        for text in [
            "/topword@bot ЖИВАЯ  вода",
            r#"/topword "ЖИВАЯ  вода""#,
            "/topword «ЖИВАЯ  вода»",
            "/topword “ЖИВАЯ  вода”",
        ] {
            assert!(
                matches!(Command::parse(text, "bot"), Ok(Command::TopWord(a))
                if a.query.as_ref().and_then(anatase_commands::WordQuery::phrase) == Some("ЖИВАЯ вода") && a.output.render == StatsRender::Rich)
            );
        }
        assert!(
            matches!(Command::parse(r#"/topword "живая вода"#, "bot"), Ok(Command::TopWord(a))
            if a.query.is_none())
        );
    }

    #[test]
    fn parses_user_stats_target_and_render_flags_in_any_position() {
        let cases = [
            ("@vasya -r", Some("@vasya"), StatsRender::Rich),
            ("--rich @vasya", Some("@vasya"), StatsRender::Rich),
            ("123 --plain", Some("123"), StatsRender::Html),
            ("--rich --plain 123", Some("123"), StatsRender::Html),
            ("-r", None, StatsRender::Rich),
            ("", None, StatsRender::Rich),
        ];

        for (input, expected_target, expected_render) in cases {
            let args = parse_user_stats_args(input);
            assert_eq!(args.target.as_deref(), expected_target, "input: {input}");
            assert_eq!(args.render, expected_render, "input: {input}");
        }
    }

    fn help_command_tokens(
        config: &crate::config::Config,
        chat_id: i64,
        is_private: bool,
    ) -> Vec<String> {
        command_descriptions(config, chat_id, is_private)
            .lines()
            .filter_map(|line| {
                line.split_whitespace()
                    .next()
                    .map(|token| token.split('@').next().unwrap_or(token).to_string())
            })
            .collect()
    }

    fn stats_only_config() -> crate::config::Config {
        let mut config = crate::config::test_config();
        let chat = config
            .community
            .chats
            .get_mut("main")
            .expect("test community must define main chat");
        chat.ask = false;
        chat.voice = false;
        chat.reports = false;
        chat.moderation = false;
        chat.manual_moderation = false;
        config.ask_enabled = false;
        config.voice.enabled = false;
        config.community.first_comment.enabled = false;
        config.community.manual_moderation.enabled = false;
        config.community.moderation.qr_evidence_enabled = false;
        config
    }

    #[test]
    fn help_for_stats_only_chat_lists_only_available_commands() {
        let config = stats_only_config();
        let tokens = help_command_tokens(&config, -1002, false);
        for expected in ["/help", "/me", "/userstats", "/stats_day", "/topmsg"] {
            assert!(tokens.iter().any(|token| token == expected), "{expected}");
        }
        for unexpected in [
            "/ask",
            "/forget",
            "/chat_note",
            "/user_note",
            "/transcribe",
            "/format_test",
            "/report",
            "/notspam",
            "/qr",
            "/mute",
            "/ban",
            "/warn",
            "/db",
            "/emoji_ids",
        ] {
            assert!(
                !tokens.iter().any(|token| token == unexpected),
                "{unexpected} must be hidden from a stats-only chat help"
            );
        }
    }

    #[test]
    fn help_omits_duplicate_alias_but_keeps_primary_command() {
        let config = stats_only_config();
        let tokens = help_command_tokens(&config, -1002, false);
        assert!(tokens.iter().any(|token| token == "/userstats"));
        assert!(!tokens.iter().any(|token| token == "/userstatus"));
        assert!(Command::parse("/userstatus 42", "bot").is_ok());
    }

    #[test]
    fn help_hides_stats_commands_when_chat_stats_disabled() {
        let mut config = stats_only_config();
        config
            .community
            .chats
            .get_mut("main")
            .expect("test community must define main chat")
            .stats = false;
        let tokens = help_command_tokens(&config, -1002, false);
        assert!(tokens.iter().any(|token| token == "/help"));
        for unexpected in ["/me", "/userstats", "/stats_day"] {
            assert!(
                !tokens.iter().any(|token| token == unexpected),
                "{unexpected}"
            );
        }
    }

    #[test]
    fn help_lists_stats_commands_in_private_chat() {
        let config = stats_only_config();
        // Private chats read the enabled discussion scope, regardless of sender.
        assert!(stats_available(&config, 12345, true));
        assert!(!stats_available(&config, -1003, false));
        let tokens = help_command_tokens(&config, 12345, true);
        for expected in ["/me", "/userstats", "/stats_day", "/topmsg"] {
            assert!(tokens.iter().any(|token| token == expected), "{expected}");
        }
        for unexpected in [
            "/ask",
            "/transcribe",
            "/format_test",
            "/ban",
            "/db",
            "/emoji_ids",
        ] {
            assert!(
                !tokens.iter().any(|token| token == unexpected),
                "{unexpected} must stay hidden in a stats-only private help"
            );
        }
    }

    #[test]
    fn help_hides_private_stats_when_discussion_stats_are_disabled() {
        let mut config = stats_only_config();
        config.community.chats.get_mut("main").unwrap().stats = false;
        assert!(!stats_available(&config, 12345, true));
        let tokens = help_command_tokens(&config, 12345, true);
        assert!(tokens.iter().any(|token| token == "/help"));
        for command in ["/me", "/userstats", "/stats_day", "/topmsg"] {
            assert!(!tokens.iter().any(|token| token == command), "{command}");
        }
    }

    #[cfg(feature = "ask")]
    #[test]
    fn help_lists_ask_commands_when_ask_enabled_for_chat() {
        let mut config = stats_only_config();
        config.ask_enabled = true;
        config
            .community
            .chats
            .get_mut("main")
            .expect("test community must define main chat")
            .ask = true;
        let tokens = help_command_tokens(&config, -1002, false);
        assert!(tokens.iter().any(|token| token == "/ask"));
        assert!(tokens.iter().any(|token| token == "/chat_note"));
    }

    #[cfg(feature = "voice")]
    #[test]
    fn help_lists_transcribe_when_voice_enabled_for_chat() {
        let mut config = stats_only_config();
        config.voice.enabled = true;
        config
            .community
            .chats
            .get_mut("main")
            .expect("test community must define main chat")
            .voice = true;
        let tokens = help_command_tokens(&config, -1002, false);
        assert!(tokens.iter().any(|token| token == "/transcribe"));
    }

    #[test]
    fn parses_status_period() {
        assert!(matches!(
            status_period_from_args("week -r"),
            Some(StatsPeriod::Week)
        ));
        assert!(matches!(
            status_period_from_args("месяц"),
            Some(StatsPeriod::Month)
        ));
    }

    #[cfg(feature = "ask")]
    #[test]
    fn ask_progress_uses_thinking_only_for_native_drafts() {
        let native =
            serde_json::to_value(ask_progress_preview(AskProgress::Preparing, true, "/ask"))
                .expect("native progress should serialize");
        let native_blocks = native["blocks"].as_array().expect("native blocks");
        assert!(
            native_blocks
                .iter()
                .any(|block| { block["type"].as_str() == Some("thinking") })
        );

        let edit =
            serde_json::to_value(ask_progress_preview(AskProgress::Preparing, false, "/ask"))
                .expect("edit progress should serialize");
        assert!(edit["markdown"].is_string());
        assert!(edit["blocks"].is_null());
    }

    #[cfg(feature = "ask")]
    #[test]
    fn ask_progress_title_uses_agent_identity_without_brand_fallback() {
        let mut config = crate::config::test_config();
        assert_eq!(ask_progress_title(&config), "/ask");
        config.agent_profile = Some(crate::features::ask::profile::AgentProfile {
            key: "test".to_string(),
            identity: "Custom".to_string(),
            display_name: "Custom".to_string(),
            community_context: "Test".to_string(),
            system_prompt: "prompt".to_string(),
            response_style: String::new(),
            capability_document: None,
            model_route: "ask".to_string(),
            tool_allowlist: Vec::new(),
            budgets: crate::llm::profiles::AgentBudgets {
                max_steps: 1,
                max_tool_calls: 1,
                action_timeout_sec: 1,
                total_timeout_sec: 1,
                max_output_tokens: 1,
            },
            memory: crate::llm::profiles::AgentMemoryConfig {
                enabled: false,
                ..crate::llm::profiles::AgentMemoryConfig::default()
            },
        });
        assert_eq!(ask_progress_title(&config), "Custom /ask");
    }

    #[cfg(feature = "ask")]
    #[test]
    fn fallback_policy_allows_only_confirmed_non_delivery() {
        assert!(may_send_fallback(DeliveryCertainty::NotAttempted));
        assert!(may_send_fallback(DeliveryCertainty::Rejected));
        assert!(!may_send_fallback(DeliveryCertainty::Unknown));
    }

    #[cfg(feature = "ask")]
    #[test]
    fn finish_error_certainty_is_preserved_for_fallback_policy() {
        let before =
            DraftFinishError::<teloxide::drafter::DrafterRequestError>::WorkerStoppedBeforeCommand;
        assert_eq!(
            finish_error_certainty(&before),
            DeliveryCertainty::NotAttempted
        );

        let after =
            DraftFinishError::<teloxide::drafter::DrafterRequestError>::WorkerStoppedAfterCommand {
                delivery: DeliveryCertainty::Unknown,
            };
        assert_eq!(finish_error_certainty(&after), DeliveryCertainty::Unknown);

        let rejected = DraftFinishError::Backend {
            source: teloxide::drafter::DrafterRequestError::Inner(
                teloxide::RequestError::MigrateToChatId(ChatId(42)),
            ),
            class: teloxide::drafter::DrafterErrorClass::Permanent,
            delivery: DeliveryCertainty::Rejected,
        };
        assert_eq!(
            finish_error_certainty(&rejected),
            DeliveryCertainty::Rejected
        );
    }

    #[cfg(feature = "ask")]
    #[tokio::test]
    async fn unknown_backend_delivery_suppresses_fallback_in_real_finish_path() {
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        };

        use teloxide::drafter::{
            DrafterAcquireError, DrafterBackend, DrafterCapabilities, DrafterErrorClass,
            DrafterErrorDisposition, DrafterMode, DrafterOperation, DrafterPermit, DrafterPriority,
            DrafterRateLimitKey, DrafterRateLimitScope, DrafterRateLimiter, DrafterRequestClass,
            PreviewAck,
        };

        #[derive(Debug)]
        struct UnknownDeliveryError;

        impl std::fmt::Display for UnknownDeliveryError {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("connection lost after send")
            }
        }

        impl std::error::Error for UnknownDeliveryError {}

        #[derive(Clone, Copy)]
        struct TestLimiter;

        impl DrafterRateLimiter for TestLimiter {
            async fn acquire(
                &self,
                _key: DrafterRateLimitKey,
                _priority: DrafterPriority,
                _request_class: DrafterRequestClass,
            ) -> Result<DrafterPermit, DrafterAcquireError> {
                Ok(DrafterPermit::new())
            }

            fn penalize(&self, _scope: DrafterRateLimitScope, _retry_after: std::time::Duration) {}
        }

        struct UnknownDeliveryBackend {
            side_effect_started: Arc<AtomicBool>,
        }

        impl DrafterBackend for UnknownDeliveryBackend {
            type Preview = String;
            type Final = String;
            type SegmentOutput = String;
            type Output = String;
            type Error = UnknownDeliveryError;

            fn capabilities(&self) -> DrafterCapabilities {
                DrafterCapabilities {
                    mode: DrafterMode::EditInPlace,
                    expires_without_refresh: false,
                    supports_draft_thinking: false,
                    supports_rich_preview: false,
                }
            }

            async fn update(&mut self, _preview: String) -> Result<PreviewAck, Self::Error> {
                Ok(PreviewAck)
            }

            async fn commit_segment(
                &mut self,
                final_payload: &String,
            ) -> Result<String, Self::Error> {
                Ok(final_payload.clone())
            }

            async fn finish(&mut self, _final_payload: &String) -> Result<String, Self::Error> {
                self.side_effect_started.store(true, Ordering::Relaxed);
                Err(UnknownDeliveryError)
            }

            async fn abort(&mut self) -> Result<(), Self::Error> {
                Ok(())
            }

            fn classify_error(
                &self,
                _operation: DrafterOperation,
                _error: &Self::Error,
            ) -> DrafterErrorDisposition {
                DrafterErrorDisposition {
                    class: DrafterErrorClass::Ambiguous,
                    delivery: DeliveryCertainty::Unknown,
                }
            }
        }

        let side_effect_started = Arc::new(AtomicBool::new(false));
        let (drafter, _sink) = Drafter::snapshots(
            UnknownDeliveryBackend {
                side_effect_started: Arc::clone(&side_effect_started),
            },
            TestLimiter,
            DraftConfig::default(),
        )
        .expect("fake drafter should start");
        let finish_error = drafter
            .finish("final".to_owned())
            .await
            .expect_err("fake backend must lose delivery confirmation");

        let metrics = Arc::new(crate::features::ask::metrics::AskDeliveryMetrics::default());
        let fallback_calls = Arc::new(AtomicU64::new(0));
        let audit = Arc::new(Mutex::new(None));
        let fallback_calls_ref = Arc::clone(&fallback_calls);
        let metrics_ref = Arc::clone(&metrics);
        let audit_ref = Arc::clone(&audit);

        apply_finish_error_policy(
            finish_error_certainty(&finish_error),
            AskRunStatus::Completed,
            move || {
                fallback_calls_ref.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            },
            move || metrics_ref.record_unknown_delivery_failure(),
            move |status, outcome, certainty| async move {
                *audit_ref.lock().unwrap() = Some((status, outcome, certainty));
            },
        )
        .await
        .expect("unknown delivery is handled without a second response");

        assert!(side_effect_started.load(Ordering::Relaxed));
        assert_eq!(fallback_calls.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.snapshot().unknown_delivery_failures, 1);
        let (status, outcome, certainty) = audit
            .lock()
            .unwrap()
            .take()
            .expect("unknown delivery audit");
        assert_eq!(status.as_str(), "failed");
        assert_eq!(outcome, "rich_delivery_unknown");
        assert_eq!(certainty, Some(DeliveryCertainty::Unknown));
    }
}
