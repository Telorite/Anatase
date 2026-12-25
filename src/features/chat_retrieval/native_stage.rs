//! Explicit test-only Cursed Gemma2 document worker profile. No real model
//! connection or native process bootstrap is selected by this admission.
use crate::{
    config::Config,
    features::memory::embedding::{
        EMBEDDINGGEMMA2_MODEL_ID, EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX,
        EMBEDDINGGEMMA2_RAG_QUERY_PREFIX,
    },
};
use anyhow::ensure;

#[derive(Clone, PartialEq, Eq)]
struct Pin {
    url: String,
    timeout: u64,
    batch: usize,
    poll: u64,
}

/// The exact provider wire is reused, but the staged client cannot follow
/// redirects or environment proxy settings. No credentials in this profile.
pub(crate) struct NativeEmbeddingProfile {
    chat_id: i64,
    cursed_rag: bool,
    pin: Pin,
    client: reqwest::Client,
}
impl NativeEmbeddingProfile {
    fn pin(config: &Config, chat_id: i64, cursed_rag: bool) -> anyhow::Result<Pin> {
        ensure!(
            config.chat_retrieval_embeddings_enabled
                && config.managed_chat_ids().count() == 1
                && config.chat_allows(chat_id, |c| c.ingest),
            "native Gemma2 worker needs exactly one configured ingest scope"
        );
        ensure!(
            config.chat_retrieval_shadow_enabled == cursed_rag
                && config.chat_retrieval_evidence_enabled == cursed_rag
                && config.rag_enabled == cursed_rag
                && !config.avatar_embeddings_enabled
                && (!cursed_rag
                    || (!config.community.first_comment.enabled
                        && !config.ask_enabled
                        && !config.community.ask.enabled)),
            "native Gemma2 document stage does not qualify shadow/evidence/RAG/avatar models"
        );
        ensure!(
            config.chat_retrieval_embedding_model == EMBEDDINGGEMMA2_MODEL_ID
                && config.chat_retrieval_embedding_document_prefix
                    == EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX
                && config.chat_retrieval_embedding_query_prefix == EMBEDDINGGEMMA2_RAG_QUERY_PREFIX,
            "native Gemma2 requires the exact pinned encoder and document/query representation"
        );
        ensure!(
            config.chat_retrieval_embedding_timeout_sec > 0
                && config.chat_retrieval_embedding_poll_sec > 0
                && config.chat_retrieval_embedding_batch_size > 0,
            "invalid native Gemma2 scheduling config"
        );
        let url = url::Url::parse(&config.chat_retrieval_embedding_url)?;
        ensure!(
            url.scheme() == "http"
                && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
                && url.port().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "native staged embedding endpoint must be credential-free explicit loopback"
        );
        Ok(Pin {
            url: config.chat_retrieval_embedding_url.clone(),
            timeout: config.chat_retrieval_embedding_timeout_sec,
            batch: config.chat_retrieval_embedding_batch_size,
            poll: config.chat_retrieval_embedding_poll_sec,
        })
    }
    pub(crate) fn new(config: &Config, chat_id: i64) -> anyhow::Result<Self> {
        Self::new_selected(config, chat_id, false)
    }
    pub(crate) fn new_selected(
        config: &Config,
        chat_id: i64,
        cursed_rag: bool,
    ) -> anyhow::Result<Self> {
        let pin = Self::pin(config, chat_id, cursed_rag)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(pin.timeout))
            .build()?;
        Ok(Self {
            chat_id,
            cursed_rag,
            pin,
            client,
        })
    }
    pub(crate) fn client(&self, config: &Config, chat_id: i64) -> anyhow::Result<&reqwest::Client> {
        ensure!(
            chat_id == self.chat_id && Self::pin(config, chat_id, self.cursed_rag)? == self.pin,
            "native Gemma2 owner/profile changed"
        );
        Ok(&self.client)
    }
}
