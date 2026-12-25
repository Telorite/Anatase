//! Real Telegram reply first; bounded concurrent refresh then edits to the same message.
//! This deliberately uses RichEditInPlaceBackend even in private chats.
use std::time::{Duration, Instant};

use teloxide::{
    drafter::{DraftConfig, Drafter, EditAbortPolicy, RichEditInPlaceBackend},
    prelude::*,
    types::{InputRichMessage, ReplyParameters},
};

use crate::{
    features::health::{HealthSnapshot, HealthStatus},
    state::AppState,
    telegram::render::escape_html,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Public,
    Full,
    Probe,
}

fn parse_mode(args: &str, owner_dm: bool) -> Option<Mode> {
    match args.trim() {
        "" => Some(Mode::Public),
        "full" if owner_dm => Some(Mode::Full),
        "probe" if owner_dm => Some(Mode::Probe),
        _ => None,
    }
}

pub async fn handle(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    args: &str,
) -> ResponseResult<()> {
    // Ordinary production route cannot fall through to PG probes with a
    // selected native owner. The separate local fixture proves components
    // before native command admission and durable send/edit replay.
    if state.archive_ingress.is_native() {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("native ping not qualified for ordinary route").into(),
        ));
    }
    handle_inner(bot, msg, state, args).await
}

#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn handle_selected_staged(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    args: &str,
) -> ResponseResult<()> {
    require_selected_ping(state, msg).map_err(|_| native_unavailable())?;
    handle_inner(bot, msg, state, args).await
}

#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
fn native_unavailable() -> teloxide::RequestError {
    teloxide::RequestError::Io(std::io::Error::other("unqualified local native ping").into())
}
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
fn require_selected_ping(state: &AppState, msg: &Message) -> anyhow::Result<()> {
    state
        .health_archive
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("native health archive missing"))?
        .require_selected_staged(state)?;
    anyhow::ensure!(
        !msg.chat.is_private()
            && msg.sender_chat.is_none()
            && msg.id.0 > 0
            && msg.ephemeral_message_id.is_none()
            && msg
                .from
                .as_ref()
                .is_some_and(|u| !u.is_bot && i64::try_from(u.id.0).is_ok_and(|id| id > 0))
            && state.config.chat_allows(msg.chat.id.0, |c| c.ingest),
        "native health actor outside managed public scope"
    );
    Ok(())
}

#[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn require_durable_selected_ping(
    state: &AppState,
    msg: &Message,
    args: &str,
) -> anyhow::Result<()> {
    require_selected_ping(state, msg)?;
    anyhow::ensure!(
        args.trim().is_empty()
            && !msg.is_automatic_forward()
            && state
                .archive_ingress
                .staged_profile_worker(&state.inbox, state.archive_bot_id, &state.config)?
                .is_some(),
        "native durable ping requires the registered V9 local public owner"
    );
    Ok(())
}

#[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
struct PingFence<'a> {
    stage: &'a crate::features::stats::native_topword::NativeTopWordStage,
    key: &'a crate::features::stats::native_topword::Key,
    tracker: crate::telegram::ask_drafter::PreviewTracker,
}

#[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn handle_selected_durable_ping(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    args: &str,
    stage: &crate::features::stats::native_topword::NativeTopWordStage,
    key: &crate::features::stats::native_topword::Key,
) -> ResponseResult<()> {
    require_durable_selected_ping(state, msg, args).map_err(|_| native_unavailable())?;
    let tracker = crate::telegram::ask_drafter::PreviewTracker::default();
    let backend = crate::telegram::ask_drafter::AskDrafterBackend::selected_ping(
        bot.inner().clone(),
        msg.chat.id,
        ReplyParameters::new(msg.id).allow_sending_without_reply(),
        msg.thread_id,
        tracker.clone(),
    );
    drive_ping(
        backend,
        msg,
        state,
        Mode::Public,
        Some(PingFence {
            stage,
            key,
            tracker,
        }),
    )
    .await
}

async fn handle_inner(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    state: &AppState,
    args: &str,
) -> ResponseResult<()> {
    let owner_dm = msg.chat.is_private()
        && msg.sender_chat.is_none()
        && msg.from.as_ref().is_some_and(|user| {
            !user.is_bot && state.config.owner_telegram_id == Some(user.id.0 as i64)
        });
    let Some(mode) = parse_mode(args, owner_dm) else {
        let text = if args.trim() == "full" || args.trim() == "probe" {
            "Расширенная диагностика доступна владельцу в личном чате."
        } else {
            "Использование: /ping, /ping full или /ping probe."
        };
        let send = async {
            bot.send_message(text)
                .chat_id(msg.chat.id)
                .reply_parameters(ReplyParameters::new(msg.id).allow_sending_without_reply())
                .await
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            crate::telegram::archive::public_health(state, msg.chat.id, send),
        )
        .await;
        return Ok(());
    };

    let mut backend = RichEditInPlaceBackend::new(bot.inner().clone(), msg.chat.id)
        .reply_parameters(ReplyParameters::new(msg.id).allow_sending_without_reply())
        .abort_policy(EditAbortPolicy::KeepPreview);
    if let Some(thread_id) = msg.thread_id {
        backend = backend.message_thread_id(thread_id);
    }
    drive_ping(
        backend,
        msg,
        state,
        mode,
        #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
        None,
    )
    .await
}

async fn drive_ping<B>(
    backend: B,
    msg: &Message,
    state: &AppState,
    mode: Mode,
    #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    fence: Option<PingFence<'_>>,
) -> ResponseResult<()>
where
    B: teloxide::drafter::DrafterBackend<
            Preview = InputRichMessage,
            Final = InputRichMessage,
            Output = Message,
        >,
{
    let health = &state.health;
    let initial_snapshot = health.snapshot();
    let first = render(&initial_snapshot, state, mode, false, None);
    let schedule = DraftConfig {
        coalesce_window: Duration::from_millis(1),
        min_update_interval: Duration::from_millis(650),
        request_timeout: Duration::from_secs(2),
        terminal_timeout: Duration::from_secs(2),
        retry_initial: Duration::from_millis(200),
        retry_max: Duration::from_millis(400),
        terminal_retry_budget: 0,
        ..Default::default()
    };

    let (drafter, sink) = match Drafter::snapshots(backend, state.drafter_limiter.clone(), schedule)
    {
        Ok(value) => value,
        Err(_) => {
            tracing::warn!("failed to initialize /ping edit-in-place delivery");
            #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
            if fence.is_some() {
                return Err(native_unavailable());
            }
            return Ok(());
        }
    };
    #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    let attempt = match &fence {
        Some(f) => Some(
            f.stage
                .begin_sending(f.key)
                .await
                .map_err(|_| native_unavailable())?,
        ),
        None => None,
    };
    if sink.update(rich(first.clone())).is_err() {
        #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
        if let (Some(f), Some(attempt)) = (&fence, attempt) {
            f.stage
                .finish(
                    f.key,
                    attempt,
                    crate::features::stats::native_topword::Receipt::Rejected,
                )
                .await
                .map_err(|_| native_unavailable())?;
        }
        tracing::warn!("failed to enqueue /ping initial real message");
        return Ok(());
    }
    let started_send = Instant::now();
    // flush must acknowledge the real send before any further work. No
    // message_id = no safe edit, and no speculative resend on unknown delivery.
    let flushed = matches!(
        tokio::time::timeout(Duration::from_secs(2), drafter.flush()).await,
        Ok(Ok(_))
    );
    let send_ms = crate::features::health::milliseconds(started_send.elapsed());
    // A selected ping's durable meaning is first real public address,
    // not final render/archive. Commit its terminal inbox status before
    // any health refresh or same-address edit. Crash in Sending is
    // recovered as Unknown by the existing intent, never a new send.
    #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    let selected_address = if let (Some(f), Some(attempt)) = (&fence, attempt) {
        use crate::features::ask::gateway::delivery::PreviewReceipt as Preview;
        use crate::features::stats::native_topword::Receipt;
        let receipt = match f.tracker.receipt() {
            Some(Preview::PublicAddressable(id)) => Receipt::Confirmed(id),
            Some(Preview::AcceptedWithoutId) => Receipt::AcceptedUnaddressable,
            Some(Preview::Rejected | Preview::NotAttempted) => Receipt::Rejected,
            _ => Receipt::Unknown,
        };
        f.stage
            .finish(f.key, attempt, receipt)
            .await
            .map_err(|_| native_unavailable())?;
        match receipt {
            Receipt::Confirmed(id) => Some(id),
            _ => return Ok(()),
        }
    } else {
        None
    };
    if !flushed {
        tracing::warn!("initial /ping delivery not confirmed; no duplicate send");
        return Ok(());
    }
    // Persist the command only after acknowledging the real Telegram reply;
    // a broken database must never prevent /ping itself from answering.
    if crate::features::ingest::is_managed_chat(&state.config, msg.chat.id.0) {
        if state.archive_ingress.is_native() {
            #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
            if state
                .health_archive
                .as_ref()
                .is_none_or(|archive| archive.enqueue_selected_command(state, msg).is_err())
            {
                tracing::warn!("best-effort native /ping ingestion unavailable");
            }
        } else if let Some(pool) = state.archive_ingress.postgres_pool() {
            let recorded_message = (*msg).clone();
            let pool = pool.clone();
            let config = state.config.clone();
            tokio::spawn(async move {
                let result = tokio::time::timeout(
                    Duration::from_secs(2),
                    crate::features::ingest::ingest_message(&pool, &recorded_message, &config),
                )
                .await;
                if let Ok(Err(_)) | Err(_) = result {
                    tracing::warn!("best-effort /ping ingestion failed or timed out");
                }
            });
        }
    }
    // The initial message was delivered before a single probe started.
    let mut changes = health.subscribe();
    if state.archive_ingress.is_native() {
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        if health.refresh_selected_staged(state).is_err() {
            tracing::warn!("native /ping selected health probe unavailable");
        }
    } else if let Some(pool) = state.archive_ingress.postgres_pool() {
        health.refresh(pool.clone(), state.config.clone());
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut last_rendered = first;
    loop {
        let snapshot = health.snapshot();
        let next = render(&snapshot, state, mode, false, Some(send_ms));
        if next != last_rendered {
            if sink.update(rich(next.clone())).is_err() {
                tracing::warn!("failed to enqueue /ping edit");
            }
            last_rendered = next;
        }
        if !snapshot.busy {
            break;
        }
        tokio::select! {
            result = changes.changed() => {
                if result.is_err() {
                    break;
                }
            }
            _ = tokio::time::sleep_until(deadline) => break,
        }
    }

    let final_snapshot = health.snapshot();
    let final_text = render(&final_snapshot, state, mode, true, Some(send_ms));
    #[cfg(all(test, feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    if let Some(id) = selected_address {
        match tokio::time::timeout(Duration::from_secs(2), drafter.finish(rich(final_text))).await {
            Ok(Ok(sent)) if sent.id.0 == id && sent.chat.id == msg.chat.id => {
                let _ = crate::telegram::archive::public_health(state, msg.chat.id, async {
                    Ok::<_, std::convert::Infallible>(sent)
                })
                .await;
            }
            _ => tracing::warn!("final selected /ping edit unconfirmed; first address retained"),
        }
        // Terminal first-address receipt already committed; no second
        // reply even if the final edit or its best-effort archive failed.
        return Ok(());
    }
    match tokio::time::timeout(
        Duration::from_secs(2),
        crate::telegram::archive::public_health(
            state,
            msg.chat.id,
            drafter.finish(rich(final_text)),
        ),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(_)) | Err(_) => {
            // Existing real message remains visible (KeepPreview). Sending
            // another one after an ambiguous edit could duplicate the reply.
            tracing::warn!("final /ping edit not confirmed; original message preserved");
        }
    }
    Ok(())
}

fn rich(html: String) -> InputRichMessage {
    InputRichMessage::html(html).skip_entity_detection(true)
}

fn sample_line(
    name: &str,
    id: &'static str,
    snapshot: &HealthSnapshot,
    full: bool,
    final_frame: bool,
) -> String {
    let Some(sample) = snapshot.checks.get(id) else {
        return format!(
            "{name}: {}",
            if final_frame { "UNKNOWN" } else { "CHECKING" }
        );
    };
    let mut status = sample.status;
    if final_frame && status == HealthStatus::Checking {
        status = HealthStatus::TimedOut;
    }
    if status == HealthStatus::Healthy && sample.observed_at.elapsed() > Duration::from_secs(120) {
        status = HealthStatus::Unknown;
    }
    let latency = sample
        .elapsed_ms
        .map_or_else(String::new, |ms| format!(" · {ms} мс"));
    let detail = if full && !sample.detail.is_empty() {
        // Existing error details are fixed, sanitized strings. Escape anyway.
        let safe: String = sample.detail.chars().take(240).collect();
        format!(" ({})", escape_html(&safe))
    } else {
        String::new()
    };
    format!("{name}: {}{latency}{detail}", status.text())
}

fn ping_title(state: &AppState) -> String {
    let username = state
        .telegram_bot_identity
        .as_ref()
        .and_then(|identity| identity.username.as_deref())
        .filter(|username| !username.is_empty());
    match username {
        Some(username) => format!("<b>@{} · /ping</b>", escape_html(username)),
        None => "<b>/ping</b>".to_owned(),
    }
}

fn render(
    snapshot: &HealthSnapshot,
    state: &AppState,
    mode: Mode,
    final_frame: bool,
    send_ms: Option<u64>,
) -> String {
    let full = mode != Mode::Public;
    let mut lines = Vec::with_capacity(48);
    lines.push(ping_title(state));
    let secs = snapshot.uptime.as_secs();
    lines.push(format!(
        "Uptime: {}ч {:02}м {:02}с",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    ));
    if let Some(ms) = send_ms {
        lines.push(format!("Первый ответ: {ms} мс"));
    }

    let (database_name, database_id) = if state.archive_ingress.is_native() {
        ("Turso", "turso")
    } else {
        ("PostgreSQL", "postgres")
    };
    let core = [database_id, "queues"];
    lines.push(sample_line(
        database_name,
        database_id,
        snapshot,
        full,
        final_frame,
    ));
    lines.push(sample_line(
        "Очереди",
        "queues",
        snapshot,
        full,
        final_frame,
    ));

    let total = snapshot.workers.len();
    let stopped = snapshot.workers.values().filter(|v| v.stopped).count();
    let failing = snapshot
        .workers
        .values()
        .filter(|v| v.consecutive_failures >= 3)
        .count();
    lines.push(format!(
        "Workers: {} active / {} registered · errors={failing}",
        total.saturating_sub(stopped),
        total
    ));
    if state.config.ask_enabled {
        let busy_slots = state
            .config
            .ask_max_concurrency
            .saturating_sub(state.ask_slots.available_permits());
        lines.push(format!(
            "Agent /ask: {busy_slots}/{} active",
            state.config.ask_max_concurrency
        ));
    }

    if full {
        for (name, id) in [
            ("Ask audit", "ask"),
            ("Voice", "voice"),
            ("Moderation", "moderation"),
            ("QR/URL", "qr"),
        ] {
            lines.push(sample_line(name, id, snapshot, true, final_frame));
        }
        for (name, sample) in &snapshot.workers {
            let state = if sample.stopped {
                "STOPPED"
            } else if sample.consecutive_failures >= 3 {
                "DEGRADED"
            } else if sample.last_poll_at.is_none() {
                "RUNNING"
            } else {
                "OK"
            };
            let ms = sample
                .last_poll_ms
                .map_or_else(|| "—".to_owned(), |x| format!("{x} мс"));
            lines.push(format!(
                "{}: {} · poll={} · failures={}",
                escape_html(name),
                state,
                ms,
                sample.failures
            ));
        }
    }
    if full {
        lines.push(sample_line("LLM", "llm", snapshot, true, final_frame));
    }

    let has_error = snapshot
        .workers
        .values()
        .any(|w| w.stopped || w.consecutive_failures >= 3)
        || snapshot.checks.iter().any(|(id, s)| {
            (*id == database_id || matches!(*id, "queues" | "moderation"))
                && matches!(s.status, HealthStatus::Unavailable | HealthStatus::TimedOut)
        });
    let has_warning = snapshot.checks.values().any(|s| {
        matches!(
            s.status,
            HealthStatus::Degraded | HealthStatus::Unavailable | HealthStatus::TimedOut
        )
    });
    let missing_core = core.iter().any(|id| !snapshot.checks.contains_key(id));
    let stale_core = core.iter().any(|id| {
        snapshot.checks.get(id).is_some_and(|sample| {
            sample.status == HealthStatus::Unknown
                || (sample.status == HealthStatus::Healthy
                    && sample.observed_at.elapsed() > Duration::from_secs(120))
        })
    });
    let timed_out_core = final_frame
        && core.iter().any(|id| {
            snapshot
                .checks
                .get(id)
                .is_some_and(|sample| sample.status == HealthStatus::Checking)
        });
    let overall = if !final_frame && (snapshot.busy || missing_core) {
        "CHECKING"
    } else if has_error || timed_out_core {
        "UNAVAILABLE"
    } else if snapshot.shutdown {
        "SHUTTING DOWN"
    } else if has_warning || (final_frame && snapshot.busy) {
        "DEGRADED"
    } else if missing_core || stale_core {
        "UNKNOWN"
    } else {
        "OK / наблюдаемые компоненты"
    };
    lines.push(format!("<b>Итог: {overall}</b>"));
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::health::HealthRegistry;

    #[test]
    fn privileged_modes_are_restricted_to_owner_dm() {
        assert_eq!(parse_mode("full", false), None);
        assert_eq!(parse_mode("probe", false), None);
        assert_eq!(parse_mode("probe", true), Some(Mode::Probe));
        assert_eq!(parse_mode("", false), Some(Mode::Public));
    }

    #[test]
    fn unknown_is_never_reported_as_healthy() {
        let health = HealthRegistry::new();
        let snapshot = health.snapshot();
        assert!(sample_line("DB", "postgres", &snapshot, true, true).contains("UNKNOWN"));
    }

    fn ping_state(ask_enabled: bool, username: Option<&str>) -> AppState {
        let mut config = crate::config::test_config();
        config.ask_enabled = ask_enabled;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@localhost:5432/test")
            .expect("lazy pool must not connect");
        let state = AppState::new(pool, config);
        match username {
            Some(username) => state.with_telegram_bot_identity(crate::state::TelegramBotIdentity {
                user_id: 1,
                username: Some(username.to_string()),
            }),
            None => state,
        }
    }

    #[tokio::test]
    async fn public_ping_title_uses_bot_username_without_brand() {
        let state = ping_state(false, Some("Linus_ai"));
        assert_eq!(ping_title(&state), "<b>@Linus_ai · /ping</b>");
    }

    #[tokio::test]
    async fn public_ping_title_without_identity_is_plain() {
        let state = ping_state(false, None);
        assert_eq!(ping_title(&state), "<b>/ping</b>");
    }

    #[tokio::test]
    async fn public_ping_hides_agent_and_mcp_lines_when_ask_disabled() {
        let state = ping_state(false, Some("Linus_ai"));
        let snapshot = HealthRegistry::new().snapshot();
        let text = render(&snapshot, &state, Mode::Public, true, Some(5));
        assert!(text.starts_with("<b>@Linus_ai · /ping</b>"));
        assert!(!text.contains("MCP"), "{text}");
        assert!(!text.contains("Agent"), "{text}");
        assert!(!text.contains("NedoBot"), "{text}");
        assert!(!text.contains("Проверка завершена"), "{text}");
        assert!(text.contains("Итог:"));
    }

    #[tokio::test]
    async fn ping_shows_ask_line_only_when_ask_enabled_and_never_mcp() {
        let state = ping_state(true, None);
        let snapshot = HealthRegistry::new().snapshot();
        for mode in [Mode::Public, Mode::Full] {
            let text = render(&snapshot, &state, mode, true, Some(5));
            assert!(text.contains("Agent /ask:"), "{text}");
            assert!(!text.contains("MCP"), "{text}");
        }
    }

    #[tokio::test]
    async fn shutting_down_beats_degraded_but_not_unavailable() {
        let state = ping_state(false, None);
        let health = HealthRegistry::new();
        health.mark_shutdown();
        let snapshot = health.snapshot();
        assert!(snapshot.shutdown);
        let text = render(&snapshot, &state, Mode::Public, true, Some(5));
        assert!(text.contains("Итог: SHUTTING DOWN"), "{text}");

        // A failing core component still wins over the shutdown marker.
        let mut snapshot = health.snapshot();
        snapshot.checks.insert(
            "postgres",
            crate::features::health::CheckSample {
                status: HealthStatus::Unavailable,
                detail: String::new(),
                elapsed_ms: Some(1),
                observed_at: Instant::now(),
            },
        );
        let text = render(&snapshot, &state, Mode::Public, true, Some(5));
        assert!(text.contains("Итог: UNAVAILABLE"), "{text}");
    }

    #[test]
    fn public_ping_never_includes_diagnostic_detail() {
        let mut snapshot = HealthRegistry::new().snapshot();
        snapshot.checks.insert(
            "postgres",
            crate::features::health::CheckSample {
                status: HealthStatus::Healthy,
                detail: "dsn=postgres://secret".to_owned(),
                elapsed_ms: Some(1),
                observed_at: Instant::now(),
            },
        );

        let public = sample_line("PostgreSQL", "postgres", &snapshot, false, true);
        let owner = sample_line("PostgreSQL", "postgres", &snapshot, true, true);

        assert!(!public.contains("dsn="));
        assert!(owner.contains("dsn=postgres://secret"));
    }
}
