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
        && sent.ephemeral_message_id.is_none()
        && !sent.chat.is_private()
        && sent.chat.id.0 == expected_chat
        && sent.id.0 > 0
        && sent.from.as_ref().is_some_and(|user| {
            user.is_bot && bot.is_some_and(|id| i64::try_from(user.id.0) == Ok(id))
        })
}

use std::future::Future;
use teloxide::types::ChatId;

type Reply = (Box<Message>, Option<String>);
struct Pending {
    sent: Box<Message>,
    reply: Option<Reply>,
    saved: bool,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if !self.saved {
            tracing::error!(
                chat_id = self.sent.chat.id.0,
                message_id = self.sent.id.0,
                "confirmed delivery was not archived or was cancelled, reconcile storage only"
            );
        }
    }
}

tokio::task_local! {
    static OUTBOX: (Option<i64>,tokio::sync::mpsc::Sender<Pending>);
    static REPLY: Reply;
}

// Each update/job owns its writer. No detached tasks. On a send error the
// consumer still drains every prior confirmation before returning the error.
pub(crate) async fn scope<T>(state: &AppState, work: impl Future<Output = T> + Send) -> T {
    let work: std::pin::Pin<Box<dyn Future<Output = T> + Send + '_>> = Box::pin(work);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Pending>(32);
    let send = async move { OUTBOX.scope((state.archive_bot_id, tx), work).await };
    let store = async {
        while let Some(mut pending) = rx.recv().await {
            for attempt in 1..=2 {
                match persist(state, &pending).await {
                    Ok(()) => {
                        pending.saved = true;
                        break;
                    }
                    Err(error) => {
                        crate::engine::diagnose("outgoing_archive", &error);
                        tracing::warn!(
                            attempt,
                            message_id = pending.sent.id.0,
                            "outgoing archive write failed"
                        );
                    }
                }
            }
        }
    };
    tokio::join!(send, store).0
}

async fn persist(state: &AppState, pending: &Pending) -> anyhow::Result<()> {
    let sent = &pending.sent;
    if state.config.chat_allows(sent.chat.id.0, |c| c.ingest) {
        crate::db::telegram::save_confirmed(
            &state.pool,
            sent,
            &state.config,
            pending
                .reply
                .as_ref()
                .map(|(command, text)| (command.as_ref(), text.as_deref())),
        )
        .await?;
    }
    Ok(())
}

#[cfg(feature = "ask")]
pub(crate) async fn reply<T>(
    command: &Message,
    text: Option<&str>,
    work: impl Future<Output = T>,
) -> T {
    REPLY
        .scope((Box::new(command.clone()), text.map(str::to_owned)), work)
        .await
}

pub(crate) async fn deliver<E>(
    chat: ChatId,
    audience: MessageAudience,
    request: impl Future<Output = Result<Message, E>>,
) -> Result<Message, E> {
    let sent = request.await?;
    if matches!(audience, MessageAudience::Public)
        && !sent.chat.is_private()
        && sent.ephemeral_message_id.is_none()
    {
        match OUTBOX.try_with(Clone::clone) {
            Ok((bot, tx)) if eligible(&sent, chat.0, bot, audience) => {
                let pending = Pending {
                    sent: Box::new(sent.clone()),
                    reply: REPLY.try_with(Clone::clone).ok(),
                    saved: false,
                };
                // Dropping a failed enqueue also runs Pending's diagnostic.
                let _ = tx.send(pending).await;
            }
            Ok(_) => tracing::warn!(
                chat_id = chat.0,
                message_id = sent.id.0,
                "unverified outgoing identity"
            ),
            Err(_) => tracing::error!(
                chat_id = chat.0,
                message_id = sent.id.0,
                "missing outgoing archive scope"
            ),
        }
    }
    Ok(sent)
}

pub(crate) async fn public<E>(
    chat: ChatId,
    request: impl Future<Output = Result<Message, E>>,
) -> Result<Message, E> {
    deliver(chat, MessageAudience::Public, request).await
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
        sent.ephemeral_message_id = Some(5);
        assert!(!eligible(&sent, -10042, Some(77), public));
        sent.ephemeral_message_id = None;
        sent.chat = serde_json::from_value(
            serde_json::json!({"id":22,"type":"private","first_name":"fixture"}),
        )
        .unwrap();
        assert!(!eligible(&sent, 22, Some(77), public));
    }
    fn fixture(id: i32, text: &str, edit: Option<i64>) -> Message {
        let mut wire = serde_json::json!({
            "chat":{"id":-1002,"type":"supergroup","title":"fixture"},"message_id":id,"date":1700000000,
            "from":{"id":777001,"is_bot":true,"first_name":"fixture"},"text":text,
            "entities":[{"type":"date_time","offset":3,"length":5,"unix_time":1700000000,"date_time_format":"t"}]
        });
        if let Some(t) = edit {
            wire["edit_date"] = t.into();
        }
        serde_json::from_value(wire).unwrap()
    }

    #[tokio::test]
    async fn storage_failure_does_not_repeat_a_send_or_mask_transport_errors() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/unused")
            .unwrap();
        pool.close().await;
        let mut state = AppState::new(pool, crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let mut sends = 0;
        let result = scope(&state, async {
            for id in 1..=3 {
                public(ChatId(-1002), async {
                    sends += 1;
                    if id == 3 {
                        Err("rejected")
                    } else {
                        Ok(fixture(id, "😀 22:13", None))
                    }
                })
                .await?;
            }
            Ok(())
        })
        .await;
        assert_eq!(sends, 3);
        assert_eq!(result, Err("rejected"));
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn confirmed_pages_and_edits_survive_later_failure() -> anyhow::Result<()> {
        use teloxide::types::MessageEntityKind;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL")?)
            .await?;
        let mut state = AppState::new(pool.clone(), crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let chat = ChatId(-1002);
        let id = 1700000111;
        let original = fixture(id, "😀 22:13", None);
        assert!(matches!(
            original.entities().unwrap()[0].kind,
            MessageEntityKind::DateTime {
                unix_time: Some(1700000000),
                ..
            }
        ));
        let conn = pool.acquire().await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            scope(&state, async {
                for msg in [
                    original.clone(),
                    original.clone(),
                    fixture(id, "📅 22:13", Some(1700000100)),
                    original,
                    fixture(id + 1, "😀 22:13", None),
                ] {
                    public(chat, async { Ok::<_, &str>(msg) }).await?;
                    tokio::task::yield_now().await;
                }
                deliver(
                    chat,
                    MessageAudience::Ephemeral {
                        receiver_user_id: UserId(79),
                        message_thread_id: None,
                    },
                    async { Ok::<_, &str>(fixture(id + 2, "😀 22:13", None)) },
                )
                .await?;
                // No connection is available until after all pages are confirmed.
                drop(conn);
                public(chat, async { Err("next page rejected") })
                    .await
                    .map(|_| ())
            }),
        )
        .await?;
        assert_eq!(result, Err("next page rejected"));
        let rows:Vec<(i32,String,serde_json::Value)>=sqlx::query_as("select message_id,text,raw_json from telegram_messages where chat_id=-1002 and message_id between $1 and $2 order by message_id")
            .bind(id).bind(id+2).fetch_all(&pool).await?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, "📅 22:13");
        assert_eq!(rows[1].0, id + 1);
        assert_eq!(rows[0].2["entities"][0]["unix_time"], 1700000000);
        sqlx::query(
            "delete from telegram_messages where chat_id=-1002 and message_id between $1 and $2",
        )
        .bind(id)
        .bind(id + 1)
        .execute(&pool)
        .await?;
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn stats_aliases_cross_the_wire_and_archive_only_confirmed_public_results()
    -> anyhow::Result<()> {
        use crate::telegram::commands::Command;
        use axum::{Json, Router, http::Uri, routing::post};
        use std::sync::{
            Arc,
            atomic::{AtomicI32, Ordering},
        };
        use teloxide::{prelude::RequesterExt, types::ParseMode, utils::command::BotCommands};
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL")?)
            .await?;
        let mut state = AppState::new(pool.clone(), crate::config::test_config());
        state.archive_bot_id = Some(777001);
        let id = 1700000200;
        let calls = Arc::new(AtomicI32::new(0));
        let sent = calls.clone();
        let server=Router::new().fallback(post(move |uri:Uri,body:axum::body::Bytes|{
            let sent=sent.clone();
            async move {
                let method=uri.path().to_ascii_lowercase();
                let reject=||Json(serde_json::json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}));
                if !method.ends_with("sendmessage") && !method.ends_with("sendrichmessage"){return reject();}
                let idx=sent.fetch_add(1,Ordering::SeqCst);
                let body=std::str::from_utf8(&body).unwrap();
                // Rich requests can use multipart even without attachments.
                if let Ok(payload)=serde_json::from_str::<serde_json::Value>(body){
                    assert_eq!(payload["chat_id"],-1002);
                    assert_eq!(payload.get("ephemeral_message_parameters").is_some(),idx==4);
                } else {
                    assert!(method.ends_with("sendrichmessage"));
                    assert!(body.contains("name=\"chat_id\"\r\n\r\n-1002\r\n"));
                    assert!(!body.contains("ephemeral_message_parameters"));
                }
                assert_eq!(method.ends_with("sendrichmessage"),matches!(idx,0|2));
                if idx==2 {return reject();}
                Json(serde_json::json!({"ok":true,"result":fixture(id+idx,"😀 22:13",None)}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        let bot = teloxide::Bot::new("777001:fixture")
            .set_api_url(format!("http://{address}/").parse()?)
            .parse_mode(ParseMode::Html);
        for (i, text) in ["/userstats", "/userstatus -p", "/me", "/me -p -e"]
            .iter()
            .enumerate()
        {
            let msg: Message = serde_json::from_value(serde_json::json!({
                "chat":{"id":-1002,"type":"supergroup","title":"fixture"},"message_id":id+10+i as i32,"date":1700000000,
                "from":{"id":777002,"is_bot":false,"first_name":"reader"},"text":text
            }))?;
            crate::telegram::command_handler::handle_command(
                bot.clone(),
                msg,
                Command::parse(text, "fixture")?,
                state.clone(),
            )
            .await?;
        }
        server.abort();
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        let ids:Vec<i32>=sqlx::query_scalar("select message_id from telegram_messages where chat_id=-1002 and message_id between $1 and $2 and raw_json->'entities'->0->>'type'='date_time' order by message_id")
            .bind(id).bind(id+4).fetch_all(&pool).await?;
        assert_eq!(ids, [id, id + 1, id + 3]);
        sqlx::query(
            "delete from telegram_messages where chat_id=-1002 and message_id between $1 and $2",
        )
        .bind(id)
        .bind(id + 13)
        .execute(&pool)
        .await?;
        Ok(())
    }
}
