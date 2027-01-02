pub mod document;
pub mod render_html;
pub mod render_rich;
pub mod repo;
pub mod report;
mod returns;
pub mod service;
mod stop_words;
pub mod strings;
pub mod types;
pub mod word_pattern;

#[cfg(feature = "turso-ops")]
pub mod turso;

#[cfg(feature = "turso-ops")]
pub(crate) mod turso_word;

#[cfg(feature = "turso-ops")]
pub(crate) mod native_topword;

#[cfg(feature = "turso-ops")]
pub(crate) mod receipt_validation;

#[cfg(feature = "turso-ops")]
pub(crate) mod turso_chat;

/// Private pool-free actual synthetic report data, not a command delivery
/// path. It cannot issue a reply, activate a public route, or bypass the
/// retained owner's exclusive typed current snapshot.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_synthetic_top_word_report(
    state: &crate::state::AppState,
    chat: i64,
    word: &str,
) -> anyhow::Result<types::TopWordReportData> {
    let owner = state.actual_receipt_owner()?;
    let rows = owner
        .actual_top_word_rows(&state.config, chat, word)
        .await?;
    Ok(service::top_word_report(rows, word))
}

/// Private actual synthetic topmsg data using the existing report model.
/// No member refresh, wire delivery, command receipt, or serving route.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_synthetic_top_messages_report(
    state: &crate::state::AppState,
    chat: i64,
    lookback: Option<types::RankingLookback>,
) -> anyhow::Result<types::TopMessagesReportData> {
    let owner = state.actual_receipt_owner()?;
    let rows = owner
        .actual_top_message_rows(&state.config, chat, lookback)
        .await?;
    Ok(service::ranked_message_report(rows, lookback))
}

/// Private actual synthetic /me data for a direct, scoped actor. No target
/// alias, profile provider, public route or outbound command delivery.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_synthetic_me_report(
    state: &crate::state::AppState,
    chat: i64,
    actor: i64,
) -> anyhow::Result<Option<types::UserStatsReportData>> {
    let owner = state.actual_receipt_owner()?;
    owner.actual_me_report(&state.config, chat, actor).await
}
