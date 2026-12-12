//! Only explicitly public, confirmed sends are eligible. No sender, transport
//! or retry handle is available here. A persistence failure must not resend.
use crate::{state::AppState, telegram::service_messages::MessageAudience};
use teloxide::types::Message;

fn eligible(
    sent: &Message,
    expected_chat: i64,
    bot: Option<i64>,
    audience: MessageAudience,
) -> bool {
    matches!(audience, MessageAudience::Public)
        && !sent.chat.is_private()
        && sent.chat.id.0 == expected_chat
        && sent.id.0 > 0
        && sent.from.as_ref().is_some_and(|user| {
            user.is_bot && bot.is_some_and(|id| i64::try_from(user.id.0) == Ok(id))
        })
}

pub(crate) async fn confirmed(
    state: &AppState,
    sent: &Message,
    expected_chat: i64,
    audience: MessageAudience,
) -> bool {
    let bot = state.archive_bot_id;
    if !eligible(sent, expected_chat, bot, audience) {
        return false;
    }
    match crate::features::ingest::ingest_message(&state.pool, sent, &state.config).await {
        Ok(outcome) => outcome.was_persisted(),
        Err(_) => {
            tracing::warn!(
                chat_id = expected_chat,
                message_id = sent.id.0,
                "confirmed send missing from archive; reconcile storage only"
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use teloxide::types::UserId;

    #[test]
    fn only_expected_public_group_bot_response_is_archivable() {
        let mut sent:Message=serde_json::from_value(serde_json::json!({
            "chat":{"id":-10042,"type":"supergroup","title":"fixture"},"message_id":19,"date":1700000000,
            "from":{"id":77,"is_bot":true,"first_name":"fixture"},"text":"😀",
            "entities":[{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"123"}]
        })).unwrap();
        let public = MessageAudience::Public;
        assert!(eligible(&sent, -10042, Some(77), public));
        assert!(!eligible(&sent, -10042, None, public));
        assert!(!eligible(&sent, -10042, Some(66), public));
        assert!(!eligible(&sent, -10041, Some(77), public));
        assert!(!eligible(
            &sent,
            -10042,
            Some(77),
            MessageAudience::Ephemeral {
                receiver_user_id: UserId(123),
                message_thread_id: None
            }
        ));
        sent.chat = serde_json::from_value(
            serde_json::json!({"id":22,"type":"private","first_name":"fixture"}),
        )
        .unwrap();
        assert!(!eligible(&sent, 22, Some(77), public));
    }
}
