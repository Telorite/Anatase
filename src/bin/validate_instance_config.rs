//! Проверяет production-профиль и наличие секретов без внешних запросов и записи в БД.

use tg_ai_bot_teloxide::{config::Config, llm::genai_transport::GenAiTransport};

fn main() -> anyhow::Result<()> {
    tg_ai_bot_teloxide::app::load_env_file()?;
    // Mirror the startup-critical environment so this pre-restart gate
    // cannot print "valid" for an environment the app would refuse.
    for variable in ["TELOXIDE_TOKEN", "DATABASE_URL"] {
        anyhow::ensure!(
            std::env::var(variable).is_ok_and(|value| !value.trim().is_empty()),
            "{variable} must be set (non-empty)"
        );
    }
    tg_ai_bot_teloxide::app::validate_ops_backend()?;
    // Mirror the main process's startup-mode parse so a typo'd
    // ANATASE_STARTUP_MIGRATION_MODE fails this pre-restart gate
    // instead of passing validation and failing at startup.
    tg_ai_bot_teloxide::db::startup_migration_mode()?;
    tg_ai_bot_teloxide::db::expected_database_name()?;
    let config = Config::from_env()?;
    config.validate_runtime_secrets()?;
    GenAiTransport::cached(config.llm_proxy_url.as_deref())?;
    println!("instance configuration is valid");
    Ok(())
}
