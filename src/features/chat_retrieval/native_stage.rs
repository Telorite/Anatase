//! Strict loopback document-worker transport configuration. The selected
//! native stage retains its separate qualification; this module does not
//! authorize application startup, an archive owner, or a provider endpoint.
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

#[derive(Clone, Copy)]
enum Mode {
    Ordinary,
    #[cfg(all(test, feature = "search-turso"))]
    Selected {
        cursed_rag: bool,
    },
}

/// Shared exact wire, no redirect, environment proxy or credentials.
pub(crate) struct NativeEmbeddingProfile {
    chat_id: i64,
    mode: Mode,
    pin: Pin,
    client: reqwest::Client,
}
impl NativeEmbeddingProfile {
    fn pin(config: &Config, chat_id: i64, mode: Mode) -> anyhow::Result<Pin> {
        ensure!(
            config.chat_retrieval_embeddings_enabled
                && config.managed_chat_ids().count() == 1
                && config.chat_allows(chat_id, |c| c.ingest),
            "native Gemma2 worker needs exactly one configured ingest scope"
        );
        match mode {
            Mode::Ordinary => {
                // Other configured feature lanes are not admitted by this
                // local component. The archive is bound separately below.
                ensure!(
                    config.discussion_chat_id == chat_id,
                    "native document worker discussion scope mismatch"
                );
            }
            #[cfg(all(test, feature = "search-turso"))]
            Mode::Selected { cursed_rag } => {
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
            }
        }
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
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn new(config: &Config, chat_id: i64) -> anyhow::Result<Self> {
        Self::new_selected(config, chat_id, false)
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn new_selected(
        config: &Config,
        chat_id: i64,
        cursed_rag: bool,
    ) -> anyhow::Result<Self> {
        Self::new_mode(config, chat_id, Mode::Selected { cursed_rag })
    }

    pub(super) fn new_ordinary(config: &Config, chat_id: i64) -> anyhow::Result<Self> {
        Self::new_mode(config, chat_id, Mode::Ordinary)
    }

    fn new_mode(config: &Config, chat_id: i64, mode: Mode) -> anyhow::Result<Self> {
        let pin = Self::pin(config, chat_id, mode)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(pin.timeout))
            .build()?;
        Ok(Self {
            chat_id,
            mode,
            pin,
            client,
        })
    }
    pub(crate) fn client(&self, config: &Config, chat_id: i64) -> anyhow::Result<&reqwest::Client> {
        ensure!(
            chat_id == self.chat_id && Self::pin(config, chat_id, self.mode)? == self.pin,
            "native Gemma2 owner/profile changed"
        );
        Ok(&self.client)
    }
}
