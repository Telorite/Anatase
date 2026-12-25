#[cfg(feature = "moderation")]
use teloxide::types::CallbackQuery;

#[cfg(feature = "moderation")]
use crate::{
    features::{
        self,
        reports::{self, ReportActionResult},
        spam_review::{apply_callback, callback_message_chat_id, is_chat_admin, parse_callback},
    },
    state::AppState,
};
#[cfg(feature = "moderation")]
use teloxide::prelude::*;

#[cfg(feature = "moderation")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpamReviewDecision {
    Spam,
    NotSpam,
}

#[cfg(feature = "moderation")]
impl SpamReviewDecision {
    fn as_str(self) -> &'static str {
        match self {
            Self::Spam => "spam",
            Self::NotSpam => "normal",
        }
    }
}

#[cfg(feature = "moderation")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallbackKind {
    RiskCaptcha,
    Report(i64, reports::ReportAction),
    SpamReview(i64, SpamReviewDecision),
    Unsupported,
}

#[cfg(feature = "moderation")]
fn classify_callback(data: Option<&str>) -> CallbackKind {
    let Some(data) = data else {
        return CallbackKind::Unsupported;
    };
    if features::risk_captcha::is_callback_data(data) {
        return CallbackKind::RiskCaptcha;
    }
    if let Some((report_id, action)) = reports::parse_callback(data) {
        return CallbackKind::Report(report_id, action);
    }
    if let Some((request_id, decision)) = parse_callback(data) {
        // Unknown decision tokens are unsupported callbacks, not spam
        // review attempts: do not run the authorization/apply path with
        // an empty decision that only yields a misleading answer.
        let decision = match decision {
            "spam" => SpamReviewDecision::Spam,
            "normal" => SpamReviewDecision::NotSpam,
            _ => return CallbackKind::Unsupported,
        };
        return CallbackKind::SpamReview(request_id, decision);
    }
    CallbackKind::Unsupported
}

#[cfg(feature = "moderation")]
pub async fn handle_callback_query(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    query: CallbackQuery,
    state: AppState,
) -> ResponseResult<()> {
    if state.archive_ingress.is_native() {
        return Err(teloxide::RequestError::Io(
            std::io::Error::other("unsupported staged archive route").into(),
        ));
    }
    crate::telegram::archive::scope(
        &state.clone(),
        handle_callback_query_scoped(bot, query, state),
    )
    .await
}

async fn handle_callback_query_scoped(
    bot: teloxide::adaptors::DefaultParseMode<Bot>,
    query: CallbackQuery,
    state: AppState,
) -> ResponseResult<()> {
    match classify_callback(query.data.as_deref()) {
        CallbackKind::RiskCaptcha => handle_risk_captcha_callback(&bot, &query, &state).await,
        CallbackKind::Report(report_id, action) => {
            handle_report_callback(&bot, &query, &state, report_id, action).await
        }
        CallbackKind::SpamReview(request_id, decision) => {
            handle_spam_review_callback(&bot, &query, &state, request_id, decision.as_str()).await
        }
        CallbackKind::Unsupported => answer_unsupported_callback(&bot, &query).await,
    }
}

#[cfg(feature = "moderation")]
async fn answer_unsupported_callback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    query: &CallbackQuery,
) -> ResponseResult<()> {
    bot.answer_callback_query(query.id.clone()).await?;
    Ok(())
}

// These callbacks mutate existing report/review/CAPTCHA state. Selected
// native admission has no corresponding qualified receipt owner yet.
#[cfg(feature = "moderation")]
fn callback_postgres_pool(state: &AppState) -> Result<&sqlx::PgPool, teloxide::RequestError> {
    state.require_postgres_pool().map_err(|_| {
        teloxide::RequestError::Io(std::io::Error::other("unsupported staged archive route").into())
    })
}

#[cfg(feature = "moderation")]
async fn handle_spam_review_callback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    query: &CallbackQuery,
    state: &AppState,
    request_id: i64,
    decision: &str,
) -> ResponseResult<()> {
    let pool = callback_postgres_pool(state)?;
    let reviewer_id = query.from.id.0 as i64;
    let subject = crate::features::permissions::AuthenticatedSubject::TelegramUser {
        user_id: reviewer_id,
        is_bot: query.from.is_bot,
    };
    let resource = crate::features::permissions::Resource::SpamReviewRequest { id: request_id };
    let scope = match callback_message_chat_id(query) {
        Some(chat_id) => crate::features::permissions::Scope::Chat { chat_id },
        None => crate::features::permissions::Scope::Unknown,
    };
    let facts = |live_admin| crate::features::permissions::PolicyFacts {
        owner_id: state.config.owner_telegram_id,
        reviewer_ids: state.config.reviewer_user_ids(),
        live_admin,
    };
    use crate::features::permissions::LiveAdminStatus;
    let mut auth_decision = crate::features::permissions::decide(
        subject,
        crate::features::permissions::Action::DecideSpamReview,
        &resource,
        &scope,
        &facts(LiveAdminStatus::NotFetched),
    );
    if !auth_decision.is_allow()
        && auth_decision.evidence_unavailable()
        && let crate::features::permissions::Scope::Chat {
            chat_id: review_chat_id,
        } = scope
    {
        let live = match is_chat_admin(bot.inner(), review_chat_id, reviewer_id).await {
            Ok(true) => LiveAdminStatus::Admin,
            Ok(false) => LiveAdminStatus::NotAdmin,
            Err(error) => {
                tracing::warn!(%error, review_chat_id, reviewer_id, "failed to verify spam review callback actor");
                LiveAdminStatus::Unavailable
            }
        };
        auth_decision = crate::features::permissions::decide(
            subject,
            crate::features::permissions::Action::DecideSpamReview,
            &resource,
            &scope,
            &facts(live),
        );
        if auth_decision.evidence_unavailable() {
            bot.answer_callback_query(query.id.clone())
                .text("Не удалось проверить права администратора.")
                .await?;
            return Ok(());
        }
    }
    if !auth_decision.is_allow() {
        bot.answer_callback_query(query.id.clone())
            .text("Недостаточно прав.")
            .await?;
        return Ok(());
    }
    match apply_callback(
        pool,
        request_id,
        decision,
        reviewer_id,
        state.config.avatar_embeddings_enabled,
    )
    .await
    {
        Ok(result) => {
            let answer = bot
                .answer_callback_query(query.id.clone())
                .text(result.unwrap_or("Решение уже принято или кнопка устарела."))
                .await;
            if let Some(message) = query.regular_message() {
                let retry = result.is_none()
                    && matches!(decision, "spam" | "normal")
                    && crate::features::spam_review::decided_card(
                        pool,
                        &state.config,
                        request_id,
                        message.chat.id.0,
                        message.id.0,
                    )
                    .await
                    .unwrap_or_else(|err| {
                        crate::engine::diagnose("spam_review_card", &err);
                        false
                    });
                if result.is_some() || retry {
                    // A previous attempt may have deleted the card but
                    // failed to persist the tombstone; on retry Telegram
                    // reports it already gone. Treat that as deleted so
                    // the tombstone can still be written. Any other
                    // deletion failure keeps the current error path.
                    match bot.delete_message(message.chat.id, message.id).await {
                        Ok(_) => {}
                        Err(teloxide::RequestError::Api(
                            teloxide::ApiError::MessageToDeleteNotFound,
                        )) => {
                            tracing::debug!(
                                chat_id = message.chat.id.0,
                                message_id = message.id.0,
                                "review card already deleted by a previous attempt"
                            );
                        }
                        Err(error) => return Err(error),
                    }
                    if let Err(error) = crate::db::telegram::mark_message_deleted_by_bot(
                        pool,
                        message.chat.id.0,
                        message.id.0,
                        Some(reviewer_id),
                        Some("spam_review"),
                    )
                    .await
                    {
                        crate::engine::diagnose("review_tombstone", &error);
                    }
                }
            }
            // The callback was already answered before deletion; a failed
            // answer acknowledgement must not reclassify a completed
            // decision + tombstone as a handler failure.
            if let Err(error) = answer {
                crate::engine::diagnose("spam_review_answer", &anyhow::anyhow!("{error}"));
            }
        }
        Err(err) => {
            tracing::error!(%err, request_id, "failed to apply spam review callback");
            bot.answer_callback_query(query.id.clone())
                .text("Не удалось сохранить решение.")
                .await?;
        }
    }
    Ok(())
}

#[cfg(feature = "moderation")]
async fn handle_risk_captcha_callback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    query: &CallbackQuery,
    state: &AppState,
) -> ResponseResult<()> {
    let pool = callback_postgres_pool(state)?;
    let callback_chat_id = query.regular_message().map(|message| message.chat.id.0);
    let outcome = match features::risk_captcha::handle_callback(
        bot.inner(),
        pool,
        callback_chat_id,
        query.from.id.0 as i64,
        query.data.as_deref().unwrap_or_default(),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => {
            tracing::warn!(
                %error,
                user_id = query.from.id.0,
                "risk captcha callback failed"
            );
            bot.answer_callback_query(query.id.clone()).await?;
            return Ok(());
        }
    };

    let message = query.regular_message();
    let success_text = outcome.success_message();
    let answer = bot.answer_callback_query(query.id.clone());
    if let Some(success_text) = success_text
        && message.is_some_and(|message| message.ephemeral_message_id.is_none())
    {
        // Legacy public captcha cards are removed after deploy; show their
        // success result only to the participant who pressed the button.
        answer.text(success_text).show_alert(true).await?;
    } else {
        answer.await?;
    }

    if outcome.is_terminal()
        && let Some(message) = message
    {
        features::risk_captcha::finish_captcha_card(
            bot.inner(),
            message.chat.id,
            query.from.id,
            message.id,
            message.ephemeral_message_id,
            success_text,
        )
        .await;
    }
    Ok(())
}

#[cfg(feature = "moderation")]
async fn handle_report_callback(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    query: &CallbackQuery,
    state: &AppState,
    report_id: i64,
    action: reports::ReportAction,
) -> ResponseResult<()> {
    let pool = callback_postgres_pool(state)?;
    let actor_id = query.from.id.0 as i64;
    let subject = crate::features::permissions::AuthenticatedSubject::TelegramUser {
        user_id: actor_id,
        is_bot: query.from.is_bot,
    };
    let facts = |live_admin| crate::features::permissions::PolicyFacts {
        owner_id: state.config.owner_telegram_id,
        reviewer_ids: &[],
        live_admin,
    };
    use crate::features::permissions::LiveAdminStatus;
    let mut decision = crate::features::permissions::decide(
        subject,
        crate::features::permissions::Action::DecideReport,
        &crate::features::permissions::Resource::Report { id: report_id },
        &crate::features::permissions::Scope::DiscussionChat {
            chat_id: state.config.discussion_chat_id,
        },
        &facts(LiveAdminStatus::NotFetched),
    );
    if !decision.is_allow() && decision.evidence_unavailable() {
        let live = reports::live_admin_status(bot.inner(), &state.config, actor_id).await;
        decision = crate::features::permissions::decide(
            subject,
            crate::features::permissions::Action::DecideReport,
            &crate::features::permissions::Resource::Report { id: report_id },
            &crate::features::permissions::Scope::DiscussionChat {
                chat_id: state.config.discussion_chat_id,
            },
            &facts(live),
        );
    }
    if !decision.is_allow() {
        bot.answer_callback_query(query.id.clone())
            .text("Недостаточно прав.")
            .await?;
        return Ok(());
    }

    match reports::apply_action(
        pool,
        report_id,
        action,
        actor_id,
        state.config.avatar_embeddings_enabled,
    )
    .await
    {
        Ok(ReportActionResult::Applied(resolution)) => {
            let text = match resolution {
                reports::ReportResolution::Accepted => "Репорт принят.",
                reports::ReportResolution::Rejected => "Репорт отклонён.",
                reports::ReportResolution::Pending => "Решение сохранено.",
            };
            bot.answer_callback_query(query.id.clone())
                .text(text)
                .await?;
            if let Some(message) = query.regular_message() {
                match reports::load_report(pool, report_id).await {
                    Ok(card) => {
                        if let Err(err) = crate::telegram::archive::public(message.chat.id, async {
                            bot.inner()
                                .edit_message_rich_text(
                                    message.chat.id,
                                    message.id,
                                    reports::render_report(&card),
                                )
                                .await
                        })
                        .await
                        {
                            tracing::warn!(%err, report_id, "failed to update report card after decision");
                        }
                        if let Err(err) = crate::telegram::archive::public(message.chat.id, async {
                            bot.inner()
                                .edit_message_reply_markup(message.chat.id, message.id)
                                .reply_markup(reports::render_report_keyboard(&card))
                                .await
                        })
                        .await
                        {
                            tracing::warn!(%err, report_id, "failed to update report card buttons after decision");
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, report_id, "failed to reload report card after decision");
                    }
                }
            }
        }
        Ok(ReportActionResult::AlreadyResolved) => {
            bot.answer_callback_query(query.id.clone())
                .text("Решение уже принято.")
                .await?;
        }
        Ok(ReportActionResult::Missing) => {
            bot.answer_callback_query(query.id.clone())
                .text("Репорт не найден.")
                .await?;
        }
        Err(err) => {
            tracing::error!(%err, report_id, "failed to apply report callback");
            bot.answer_callback_query(query.id.clone())
                .text("Не удалось сохранить решение.")
                .await?;
        }
    }
    Ok(())
}

#[cfg(all(test, feature = "moderation"))]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::{CallbackKind, answer_unsupported_callback, classify_callback};
    use crate::features::reports::ReportAction;
    use axum::{Router, body::Bytes, extract::State, routing::post};
    use teloxide::{
        prelude::{Bot, RequesterExt},
        types::ParseMode,
    };

    type CapturedRequest = Arc<Mutex<Option<(String, String)>>>;

    async fn fake_telegram(
        State(captured): State<CapturedRequest>,
        uri: axum::http::Uri,
        body: Bytes,
    ) -> axum::Json<serde_json::Value> {
        *captured.lock().expect("request capture lock") = Some((
            uri.path().to_owned(),
            String::from_utf8_lossy(&body).into_owned(),
        ));
        axum::Json(serde_json::json!({"ok": true, "result": true}))
    }

    #[test]
    fn callback_classifier_preserves_captcha_report_spam_review_precedence() {
        assert_eq!(
            classify_callback(Some("rc:not-a-uuid:1")),
            CallbackKind::RiskCaptcha
        );
        assert_eq!(
            classify_callback(Some("report:42:accept")),
            CallbackKind::Report(42, ReportAction::Accept)
        );
        assert_eq!(
            classify_callback(Some("spam_review:77:spam")),
            CallbackKind::SpamReview(77, super::SpamReviewDecision::Spam)
        );
    }

    #[test]
    fn malformed_or_unsupported_callback_data_is_a_noop_classification() {
        assert_eq!(classify_callback(None), CallbackKind::Unsupported);
        assert_eq!(
            classify_callback(Some("report:0:accept")),
            CallbackKind::Unsupported
        );
        assert_eq!(
            classify_callback(Some("report:42:accept:extra")),
            CallbackKind::Unsupported
        );
        assert_eq!(
            classify_callback(Some("unrecognized:payload")),
            CallbackKind::Unsupported
        );
    }

    #[tokio::test]
    async fn unsupported_callback_is_acknowledged_without_side_effects() {
        let captured = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/{*path}", post(fake_telegram))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock Telegram listener should bind");
        let address = listener.local_addr().expect("listener address is known");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{address}/").parse().expect("mock URL"))
            .parse_mode(ParseMode::Html);
        let query = serde_json::from_value(serde_json::json!({
            "id": "query-1",
            "from": {"id": 42, "is_bot": false, "first_name": "Test"},
            "chat_instance": "instance",
            "data": "unrecognized:payload"
        }))
        .expect("synthetic callback query should deserialize");

        answer_unsupported_callback(&bot, &query)
            .await
            .expect("unsupported callback should be answered");
        server.abort();

        let (path, body) = captured
            .lock()
            .expect("request capture lock")
            .take()
            .expect("Telegram callback acknowledgement should be sent");
        assert!(
            path.ends_with("/AnswerCallbackQuery"),
            "unexpected Telegram method path: {path}"
        );
        let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(payload["callback_query_id"], "query-1");
        assert!(payload.get("text").is_none());
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn decided_card_retries_delete_and_tombstones_only_after_confirmation()
    -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
        let mut cfg = crate::config::test_config();
        cfg.owner_telegram_id = Some(42);
        cfg.community.moderation.review_chat = None;
        let state = crate::state::AppState::new(pool.clone(), cfg);
        let id = 1700000891;
        let rid:i64=sqlx::query_scalar("insert into spam_review_requests(chat_id,telegram_user_id,risk_score,status,notification_message_id)
            values(-1002,1700000892,85,'confirmed_not_spam',$1) returning id")
            .bind(id).fetch_one(&pool).await?;
        sqlx::query("insert into telegram_messages(chat_id,message_id,raw_json,created_at) values(-1002,$1,'{}',now())")
            .bind(id).execute(&pool).await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let capture = calls.clone();
        let server=Router::new().fallback(post(move |uri:axum::http::Uri|{
            let count=capture.clone();
            async move{
                if uri.path().to_ascii_lowercase().ends_with("deletemessage") && count.fetch_add(1,Ordering::SeqCst)==0 {
                    return axum::Json(serde_json::json!({"ok":false,"error_code":400,"description":"Bad Request: cannot delete"}))
                }
                axum::Json(serde_json::json!({"ok":true,"result":true}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let bot = Bot::new("123456:TEST_TOKEN")
            .set_api_url(format!("http://{}/", listener.local_addr()?).parse()?)
            .parse_mode(ParseMode::Html);
        let server = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        for attempt in 0..2 {
            let query = serde_json::from_value(serde_json::json!({
                "id":format!("q-{attempt}"),"chat_instance":"test","from":{"id":42,"first_name":"test","is_bot":false},
                "message":{"message_id":id,"chat":{"id":-1002,"type":"supergroup"},"date":1700000000,"text":"card"},
                "data":format!("spam_review:{rid}:spam")
            }))?;
            let result =
                super::handle_spam_review_callback(&bot, &query, &state, rid, "spam").await;
            assert_eq!(result.is_ok(), attempt == 1);
            let row:(bool,String)=sqlx::query_as("select deleted_by_bot_at is not null,(select status from spam_review_requests where id=$2)
                from telegram_messages where chat_id=-1002 and message_id=$1").bind(id).bind(rid).fetch_one(&pool).await?;
            assert_eq!(row, (attempt == 1, "confirmed_not_spam".into()));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        server.abort();
        sqlx::query("delete from spam_review_requests where id=$1")
            .bind(rid)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_messages where chat_id=-1002 and message_id=$1")
            .bind(id)
            .execute(&pool)
            .await?;
        Ok(())
    }
}
