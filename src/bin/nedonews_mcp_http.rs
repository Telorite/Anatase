//! Public RMCP HTTP entry point for the shared NedoNews chat read-model.
//! SQL, catalog policy, and tool execution live in `features::chat_read_api`.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [] => tg_ai_bot_teloxide::mcp::rmcp_http::run_public_http().await,
        [mode, instance] if mode == "--staging-sidecar" && !instance.is_empty() => {
            tg_ai_bot_teloxide::mcp::rmcp_http::run_staging_sidecar(instance).await
        }
        _ => anyhow::bail!("usage: nedonews_mcp_http [--staging-sidecar <instance>]"),
    }
}
