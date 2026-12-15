use anyhow::Context;
use teloxide::{
    Bot,
    payloads::SendMessageSetters,
    prelude::{Request, Requester},
    types::ChatId,
};
use tg_ai_bot_teloxide::config::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Require an explicit target before loading credentials. The example
    // profile defaults to a real discussion chat.
    let mut args = std::env::args().skip(1);
    let chat_id = match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(value), None) if flag == "--chat-id" => {
            value.parse::<i64>().ok().filter(|&id| id != 0)
        }
        _ => None,
    }
    .context("usage: dev_bot_smoke_send --chat-id <non-zero target chat id>")?;
    dotenvy::from_filename(".env.dev")
        .context("failed to load local .env.dev for Telegram dev-bot smoke send")?;
    let config = Config::from_env()?;
    if chat_id == config.discussion_chat_id {
        eprintln!(
            "warning: --chat-id {chat_id} is the configured discussion chat from the loaded profile; \
             sending the dev smoke message there"
        );
    }
    let bot = Bot::from_env();
    let message = bot
        .send_message("✅ dev bot smoke test: Telegram API send succeeded.")
        .chat_id(ChatId(chat_id))
        .send()
        .await
        .context("Telegram dev-bot smoke send failed")?;
    println!(
        "Telegram dev-bot smoke message sent to chat_id={} (message_id={})",
        chat_id, message.id
    );
    Ok(())
}
