use teloxide::{
    adaptors::DefaultParseMode,
    drafter::{
        CleanupFailure, DraftId, DrafterBackend, DrafterCapabilities, DrafterErrorDisposition,
        DrafterOperation, DrafterRateLimitKey, DrafterRequestClass, DrafterRequestContext,
        DrafterRequestError, DrafterTerminalOutcome, EditAbortPolicy, NativeRichBackend,
        PreviewAck, PreviewOutcome, RichEditInPlaceBackend,
    },
    prelude::{Bot, ChatId, UserId},
    types::{InputRichMessage, MessageId, ReplyParameters},
};

/// Rich `/ask` delivery with a Telegram-native draft in private chats.
///
/// Telegram does not support native drafts in group chats, so groups use one
/// rich message that is sent once, edited in place, and turned into the final
/// answer. Keeping both modes behind one backend keeps the scheduler and the
/// `/ask` lifecycle identical.
pub struct AskDrafterBackend {
    inner: Backend,
    preview: Option<PreviewTracker>,
}
enum Backend {
    Native(Box<NativeRichBackend<DefaultParseMode<Bot>>>),
    Edit(Box<RichEditInPlaceBackend>),
}

/// First preview observation is shared with the owning Ask route. It carries
/// no secret payload and never marks a private draft as a final message.
#[derive(Clone, Default)]
pub(crate) struct PreviewTracker(
    std::sync::Arc<
        std::sync::Mutex<Option<crate::features::ask::gateway::delivery::PreviewReceipt>>,
    >,
);
impl PreviewTracker {
    pub(crate) fn receipt(
        &self,
    ) -> Option<crate::features::ask::gateway::delivery::PreviewReceipt> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn observe(&self, value: crate::features::ask::gateway::delivery::PreviewReceipt) {
        use crate::features::ask::gateway::delivery::PreviewReceipt::*;
        let mut current = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(
            *current,
            Some(PrivateAcknowledged | PublicAddressable(_) | AcceptedWithoutId | Unknown)
        ) {
            *current = Some(value);
        }
    }
}

impl AskDrafterBackend {
    #[must_use]
    pub fn new(
        bot: DefaultParseMode<Bot>,
        chat_id: ChatId,
        user_id: UserId,
        use_native_draft: bool,
        reply_parameters: ReplyParameters,
    ) -> Self {
        let inner =
            if use_native_draft && let Ok(backend) = NativeRichBackend::new(bot.clone(), user_id) {
                Backend::Native(Box::new(backend.reply_parameters(reply_parameters)))
            } else {
                Backend::Edit(Box::new(
                    RichEditInPlaceBackend::new(bot.inner().clone(), chat_id)
                        .reply_parameters(reply_parameters)
                        .abort_policy(EditAbortPolicy::DeletePreviewBestEffort),
                ))
            };
        Self {
            inner,
            preview: None,
        }
    }
    /// Reuse the exact tracked public edit backend for the selected ping
    /// fence. Keep the acknowledged preview, as the ordinary ping does.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn selected_ping(
        bot: Bot,
        chat: ChatId,
        reply: ReplyParameters,
        thread: Option<teloxide::types::ThreadId>,
        tracker: PreviewTracker,
    ) -> Self {
        let mut backend = RichEditInPlaceBackend::new(bot, chat)
            .reply_parameters(reply)
            .abort_policy(EditAbortPolicy::KeepPreview);
        if let Some(thread) = thread {
            backend = backend.message_thread_id(thread);
        }
        Self {
            inner: Backend::Edit(Box::new(backend)),
            preview: Some(tracker),
        }
    }
    pub(crate) fn observe_preview(mut self, tracker: PreviewTracker) -> Self {
        self.preview = Some(tracker);
        self
    }
}

impl DrafterBackend for AskDrafterBackend {
    type Preview = InputRichMessage;
    type Final = InputRichMessage;
    type SegmentOutput = teloxide::types::Message;
    type Output = teloxide::types::Message;
    type Error = DrafterRequestError;

    fn capabilities(&self) -> DrafterCapabilities {
        match &self.inner {
            Backend::Native(backend) => backend.capabilities(),
            Backend::Edit(backend) => backend.capabilities(),
        }
    }

    fn rate_limit_key(&self) -> DrafterRateLimitKey {
        match &self.inner {
            Backend::Native(backend) => backend.rate_limit_key(),
            Backend::Edit(backend) => backend.rate_limit_key(),
        }
    }

    fn draft_id(&self) -> Option<DraftId> {
        match &self.inner {
            Backend::Native(backend) => backend.draft_id(),
            Backend::Edit(backend) => backend.draft_id(),
        }
    }

    fn preview_message_id(&self) -> Option<MessageId> {
        match &self.inner {
            Backend::Native(backend) => backend.preview_message_id(),
            Backend::Edit(backend) => backend.preview_message_id(),
        }
    }

    async fn update(&mut self, preview: Self::Preview) -> Result<PreviewAck, Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.update(preview).await,
            Backend::Edit(backend) => backend.update(preview).await,
        }
    }

    async fn update_outcome(
        &mut self,
        preview: Self::Preview,
    ) -> Result<PreviewOutcome, Self::Error> {
        use crate::features::ask::gateway::delivery::PreviewReceipt;
        use teloxide::drafter::{DeliveryCertainty, DrafterMode};
        let result = match &mut self.inner {
            Backend::Native(backend) => backend.update_outcome(preview).await,
            Backend::Edit(backend) => backend.update_outcome(preview).await,
        };
        if let Some(tracker) = &self.preview {
            let receipt = match &result {
                Ok(PreviewOutcome::AcceptedWithoutId) => PreviewReceipt::AcceptedWithoutId,
                Ok(PreviewOutcome::Acknowledged)
                    if self.capabilities().mode == DrafterMode::NativeDraft =>
                {
                    PreviewReceipt::PrivateAcknowledged
                }
                Ok(PreviewOutcome::Acknowledged) => match self.preview_message_id() {
                    Some(id) if id.0 > 0 => PreviewReceipt::PublicAddressable(id.0),
                    _ => PreviewReceipt::Unknown,
                },
                Ok(_) => PreviewReceipt::Unknown,
                Err(error) => match self
                    .classify_error(DrafterOperation::Preview, error)
                    .delivery
                {
                    DeliveryCertainty::NotAttempted => PreviewReceipt::NotAttempted,
                    DeliveryCertainty::Rejected => PreviewReceipt::Rejected,
                    DeliveryCertainty::Unknown => PreviewReceipt::Unknown,
                },
            };
            tracker.observe(receipt);
        }
        result
    }

    async fn commit_segment(
        &mut self,
        final_payload: &Self::Final,
    ) -> Result<Self::SegmentOutput, Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.commit_segment(final_payload).await,
            Backend::Edit(backend) => backend.commit_segment(final_payload).await,
        }
    }

    async fn finish(&mut self, final_payload: &Self::Final) -> Result<Self::Output, Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.finish(final_payload).await,
            Backend::Edit(backend) => backend.finish(final_payload).await,
        }
    }

    async fn commit_segment_outcome(
        &mut self,
        final_payload: &Self::Final,
    ) -> Result<DrafterTerminalOutcome<Self::SegmentOutput>, Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.commit_segment_outcome(final_payload).await,
            Backend::Edit(backend) => backend.commit_segment_outcome(final_payload).await,
        }
    }
    async fn finish_outcome(
        &mut self,
        final_payload: &Self::Final,
    ) -> Result<DrafterTerminalOutcome<Self::Output>, Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.finish_outcome(final_payload).await,
            Backend::Edit(backend) => backend.finish_outcome(final_payload).await,
        }
    }
    async fn cleanup_after_delivery(&mut self) -> Result<(), Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.cleanup_after_delivery().await,
            Backend::Edit(backend) => backend.cleanup_after_delivery().await,
        }
    }
    fn cleanup_after_delivery_possible(&self) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.cleanup_after_delivery_possible(),
            Backend::Edit(backend) => backend.cleanup_after_delivery_possible(),
        }
    }
    fn prepare_cleanup_after_delivery(&mut self) -> bool {
        match &mut self.inner {
            Backend::Native(backend) => backend.prepare_cleanup_after_delivery(),
            Backend::Edit(backend) => backend.prepare_cleanup_after_delivery(),
        }
    }
    fn first_request_class(&self, operation: DrafterOperation) -> DrafterRequestClass {
        match &self.inner {
            Backend::Native(backend) => backend.first_request_class(operation),
            Backend::Edit(backend) => backend.first_request_class(operation),
        }
    }
    fn is_request_timeout(&self, error: &Self::Error) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.is_request_timeout(error),
            Backend::Edit(backend) => backend.is_request_timeout(error),
        }
    }
    fn may_skip_preview(&self) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.may_skip_preview(),
            Backend::Edit(backend) => backend.may_skip_preview(),
        }
    }
    fn preview_is_noop(&self, preview: &Self::Preview) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.preview_is_noop(preview),
            Backend::Edit(backend) => backend.preview_is_noop(preview),
        }
    }
    fn supports_request_scheduler(&self) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.supports_request_scheduler(),
            Backend::Edit(backend) => backend.supports_request_scheduler(),
        }
    }
    fn set_request_context(&mut self, context: Option<DrafterRequestContext>) {
        match &mut self.inner {
            Backend::Native(backend) => backend.set_request_context(context),
            Backend::Edit(backend) => backend.set_request_context(context),
        }
    }
    fn abort_request_possible(&self) -> bool {
        match &self.inner {
            Backend::Native(backend) => backend.abort_request_possible(),
            Backend::Edit(backend) => backend.abort_request_possible(),
        }
    }

    async fn abort(&mut self) -> Result<(), Self::Error> {
        match &mut self.inner {
            Backend::Native(backend) => backend.abort().await,
            Backend::Edit(backend) => backend.abort().await,
        }
    }

    fn classify_error(
        &self,
        operation: DrafterOperation,
        error: &Self::Error,
    ) -> DrafterErrorDisposition {
        match &self.inner {
            Backend::Native(backend) => backend.classify_error(operation, error),
            Backend::Edit(backend) => backend.classify_error(operation, error),
        }
    }

    fn take_cleanup_failure(&mut self) -> Option<CleanupFailure<Self::Error>> {
        match &mut self.inner {
            Backend::Native(backend) => backend.take_cleanup_failure(),
            Backend::Edit(backend) => backend.take_cleanup_failure(),
        }
    }
}

#[cfg(all(test, feature = "turso-ops"))]
mod tests {
    use super::*;
    use anyhow::Result;
    use axum::{Json, Router, routing::post};
    use serde_json::json;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use teloxide::{
        drafter::{DeliveryCertainty, DrafterMode, DrafterTerminalOutcome, PreviewOutcome},
        prelude::*,
        types::ParseMode,
    };
    const BOT_TOKEN: &str = "123456:fixture";
    struct Fixture {
        bot: DefaultParseMode<Bot>,
        calls: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn fixture(public_id: i32) -> Result<Fixture> {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app=Router::new().route("/{bot}/{method}",post(move |axum::extract::Path((bot,method)):axum::extract::Path<(String,String)>,headers:axum::http::HeaderMap,bytes:axum::body::Bytes|{let calls=seen.clone();async move{
            let bad=||(axum::http::StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"invalid fixture"})));
            if bot!="bot123456:fixture"{return bad()}
            let Some(payload)=crate::features::ask::repo::embedded::fixture_rich_request(&headers,&bytes)else{return bad()};let method=method.to_ascii_lowercase();let Some(chat)=payload["chat_id"].as_i64()else{return bad()};if chat!=-1002 && chat!=700001{return bad()}
            let result=match method.as_str(){
                "sendrichmessagedraft" if chat==700001=>json!(true),
                "sendrichmessage"|
                "editmessagetext"=>{let id=if chat==-1002{public_id}else{700006};json!({"message_id":id,"date":1,"chat":if chat==-1002{json!({"id":chat,"type":"supergroup","title":"Synthetic"})}else{json!({"id":chat,"type":"private","first_name":"Fixture"})},"from":{"id":123456,"is_bot":true,"first_name":"Fixture"},"text":"fixture"})},
                "deletemessage" if public_id>0=>json!(true),
                _=>return bad()
            };calls.fetch_add(1,Ordering::SeqCst);(axum::http::StatusCode::OK,Json(json!({"ok":true,"result":result})))
        }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(8))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let bot = Bot::with_client(BOT_TOKEN, client)
            .set_api_url(url::Url::parse(&format!("http://{addr}"))?)
            .parse_mode(ParseMode::Html);
        Ok(Fixture { bot, calls, task })
    }
    fn adapter(f: &Fixture, private: bool) -> AskDrafterBackend {
        AskDrafterBackend::new(
            f.bot.clone(),
            ChatId(if private { 700001 } else { -1002 }),
            UserId(700001),
            private,
            ReplyParameters::new(MessageId(700002)),
        )
    }
    #[tokio::test]
    async fn accepted_without_id_forwarding_and_legacy_compatibility() -> Result<()> {
        let f = fixture(0).await?;
        let mut backend = adapter(&f, false);
        let preview = InputRichMessage::markdown("fixture preview");
        let final_payload = InputRichMessage::markdown("fixture changed final");
        assert_eq!(backend.capabilities().mode, DrafterMode::EditInPlace);
        assert!(backend.supports_request_scheduler());
        assert_eq!(
            backend.update_outcome(preview.clone()).await?,
            PreviewOutcome::AcceptedWithoutId
        );
        assert!(backend.preview_message_id().is_none());
        assert_eq!(
            backend.update_outcome(preview.clone()).await?,
            PreviewOutcome::AcceptedWithoutId
        );
        assert!(matches!(
            backend.commit_segment_outcome(&final_payload).await?,
            DrafterTerminalOutcome::AcceptedWithoutId
        ));
        assert!(matches!(
            backend.finish_outcome(&final_payload).await?,
            DrafterTerminalOutcome::AcceptedWithoutId
        ));
        assert!(!backend.abort_request_possible());
        backend.abort().await?;
        assert_eq!(f.calls.load(Ordering::SeqCst), 1);
        let mut legacy = adapter(&f, false);
        assert!(legacy.update(preview.clone()).await.is_ok());
        assert!(legacy.update(preview).await.is_err());
        assert!(legacy.finish(&final_payload).await.is_err());
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
        Ok(())
    }
    #[tokio::test]
    async fn real_scheduler_drafter_never_replaces_accepted_zero_preview() -> Result<()> {
        use teloxide::drafter::{
            DraftConfig, DraftFinishError, DraftFlushError, Drafter, InProcessRateLimiter,
        };
        let f = fixture(0).await?;
        let backend = adapter(&f, false);
        let (drafter, sink) = Drafter::snapshots(
            backend,
            InProcessRateLimiter::default(),
            DraftConfig::default(),
        )?;
        sink.update(InputRichMessage::markdown("fixture preview"))?;
        assert!(matches!(
            drafter.flush().await,
            Err(DraftFlushError::AcceptedWithoutId { .. })
        ));
        let finished = drafter
            .finish(InputRichMessage::markdown("changed final must not be sent"))
            .await;
        assert!(matches!(finished, Err(DraftFinishError::AcceptedWithoutId)));
        assert_eq!(f.calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn addressable_and_private_draft_capabilities_and_unknown_forwarding() -> Result<()> {
        let f = fixture(700003).await?;
        let mut public = adapter(&f, false);
        let preview = InputRichMessage::markdown("fixture preview");
        let final_payload = InputRichMessage::markdown("fixture final");
        assert!(public.supports_request_scheduler());
        assert!(public.may_skip_preview());
        assert_eq!(
            public.update_outcome(preview.clone()).await?,
            PreviewOutcome::Acknowledged
        );
        assert_eq!(public.preview_message_id(), Some(MessageId(700003)));
        assert!(public.preview_is_noop(&preview));
        assert!(public.abort_request_possible());
        match public.finish_outcome(&final_payload).await? {
            DrafterTerminalOutcome::Acknowledged(message) => {
                assert_eq!(message.id, MessageId(700003))
            }
            _ => anyhow::bail!("expected actual addressable edit"),
        }
        let timeout = DrafterRequestError::Timeout;
        assert!(public.is_request_timeout(&timeout));
        assert_eq!(
            public
                .classify_error(DrafterOperation::Final, &timeout)
                .delivery,
            DeliveryCertainty::Unknown
        );
        let mut private = adapter(&f, true);
        assert_eq!(private.capabilities().mode, DrafterMode::NativeDraft);
        assert!(private.capabilities().expires_without_refresh);
        assert!(private.supports_request_scheduler());
        assert!(private.draft_id().is_some());
        assert_eq!(
            private.update_outcome(preview).await?,
            PreviewOutcome::Acknowledged
        );
        assert!(private.preview_message_id().is_none());
        assert!(!private.abort_request_possible());
        match private.finish_outcome(&final_payload).await? {
            DrafterTerminalOutcome::Acknowledged(message) => {
                assert_eq!(message.id, MessageId(700006))
            }
            _ => anyhow::bail!("expected actual distinct final message"),
        };
        assert_eq!(
            private
                .classify_error(DrafterOperation::Final, &timeout)
                .delivery,
            DeliveryCertainty::Unknown
        );
        assert_eq!(f.calls.load(Ordering::SeqCst), 4);
        Ok(())
    }
}
