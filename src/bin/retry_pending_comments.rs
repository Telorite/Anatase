use anyhow::Context;
use teloxide::{prelude::*, types::ParseMode};
use tg_ai_bot_teloxide::{
    config::Config,
    db::{build_pool, migrate},
    features::first_comment::pipeline::process_next_post_comment_job,
    state::AppState,
};

#[derive(Debug)]
struct Args {
    limit: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tg_ai_bot_teloxide::app::load_env_file()?;

    let args = parse_args()?;
    let config = Config::from_env()?;
    config.validate_runtime_secrets()?;
    let pool = build_pool().await?;
    migrate(&pool).await?;
    let state = AppState::new(pool, config);
    let bot = Bot::from_env().parse_mode(ParseMode::Html);

    // A failed read-only preflight must not claim any jobs or expose a URL.
    let mut retries = 2;
    let state = loop {
        match state.clone().bind_archive_identity(bot.inner()).await {
            Ok(bound) => break bound,
            Err(error)
                if retries > 0
                    && (error.is::<tokio::time::error::Elapsed>()
                        || matches!(
                            error.downcast_ref::<teloxide::RequestError>(),
                            Some(teloxide::RequestError::Network(_))
                        )) =>
            {
                retries -= 1;
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(_) => {
                anyhow::bail!("comment retry identity preflight failed before claiming any jobs")
            }
        }
    };
    let mut processed = 0;
    while processed < args.limit && process_next_post_comment_job(&bot, &state).await? {
        processed += 1;
    }
    println!("processed comment jobs: {processed}");

    Ok(())
}

fn parse_args() -> anyhow::Result<Args> {
    let mut limit = 10usize;
    let mut args = std::env::args().skip(1);

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--limit" => {
                limit = args
                    .next()
                    .context("--limit requires value")?
                    .parse()
                    .context("invalid --limit")?;
            }
            "-h" | "--help" => {
                println!("Usage: retry_pending_comments [--limit 10]");
                return Ok(Args { limit: 0 });
            }
            _ => anyhow::bail!("unknown option: {arg}"),
        }
    }

    Ok(Args { limit })
}
