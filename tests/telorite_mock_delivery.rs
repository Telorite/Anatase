use telorite_tests::{MockBot, MockMessageText, MockSupergroupChat};
use teloxide::{
    Bot, RequestError,
    dispatching::UpdateFilterExt,
    prelude::RequesterExt,
    types::{Message, MessageEntity, MessageId, ParseMode, ThreadId, Update},
};
use tg_ai_bot_teloxide::telegram::service_messages::{MessageAudience, send_entities};

#[tokio::test]
async fn public_service_reply_preserves_forum_thread_reply_and_entities() {
    const TEXT: &str = "<hello & goodbye>";
    let handler = Update::filter_message().endpoint(|bot: Bot, message: Message| async move {
        send_entities(
            &bot.parse_mode(ParseMode::Html),
            &message,
            TEXT,
            vec![MessageEntity::bold(1, 5)],
            MessageAudience::Public,
        )
        .await?;
        Ok::<(), RequestError>(())
    });
    let cases = [(107, Some(ThreadId(MessageId(17)))), (108, None)];
    let chat = MockSupergroupChat::new().build();
    let inputs = cases
        .into_iter()
        .map(|(id, topic)| {
            let mut input = MockMessageText::new()
                .chat(chat.clone())
                .id(id)
                .text("/fixture");
            input.thread_id = topic;
            input.is_topic_message = topic.is_some();
            input
        })
        .collect::<Vec<_>>();
    let mut mocked = MockBot::new(inputs, handler);
    tokio::time::timeout(std::time::Duration::from_secs(30), mocked.dispatch())
        .await
        .expect("loopback mock dispatch must finish");
    let responses = mocked.get_responses();
    assert_eq!(responses.sent_messages.len(), cases.len());
    assert_eq!(responses.sent_messages_text.len(), cases.len());
    for (id, topic) in cases {
        let captured = responses
            .sent_messages_text
            .iter()
            .find(|sent| {
                sent.bot_request
                    .reply_parameters
                    .as_ref()
                    .and_then(|reply| reply.message_id)
                    == Some(MessageId(id))
            })
            .expect("exactly one reply must target this command");
        let body = &captured.bot_request;
        assert_eq!(
            body.message_thread_id,
            topic.map(|ThreadId(MessageId(id))| i64::from(id))
        );
        assert_eq!(
            body.parse_mode, None,
            "service helper must bypass default HTML"
        );
        assert_eq!(
            body.entities.as_deref(),
            Some([MessageEntity::bold(1, 5)].as_slice())
        );
        assert!(
            body.link_preview_options
                .as_ref()
                .is_some_and(|options| options.is_disabled)
        );
        assert_eq!(captured.message.chat.id, chat.id);
        assert_eq!(captured.message.thread_id, topic);
        assert_eq!(captured.message.text(), Some(TEXT));
        assert_eq!(
            captured.message.entities(),
            Some([MessageEntity::bold(1, 5)].as_slice())
        );
        assert_eq!(
            captured.message.reply_to_message().map(|reply| reply.id),
            Some(MessageId(id))
        );
    }
}
