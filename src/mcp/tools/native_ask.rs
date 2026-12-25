//! Strict in-process native subset of the canonical Ask tools. Not a new
//! public MCP endpoint. Calls use the same typed arguments, scope/catalog,
//! page validation and agent capability checks as the PG worker.
use super::{ToolResult, chat, deserialize, internal_error, invalid_params, semantic, serialize};
use crate::features::{
    ask::{native_stage::NativeAskRequest, notes::embedded::TursoNotes},
    chat_read_api::types::{ChatReadScope, MessageMatch, MessageSearchPage, MessageSearchRequest},
    search_turso::TursoSearchReadModel,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

pub(crate) const NATIVE_ASK_TOOLS: &[&str] = &[
    "chat.search_messages",
    "chat.count_messages",
    "notes.list_chat",
    "notes.list_user",
];

pub(crate) struct NativeAskTools {
    db: turso::Database,
    scope: ChatReadScope,
    search: Arc<Mutex<TursoSearchReadModel>>,
    notes: Arc<TursoNotes>,
}

impl NativeAskTools {
    /// Only available from the actual admitted request; no constructor accepts
    /// an arbitrary chat ID supplied by the model.
    pub(crate) fn for_request(native: &NativeAskRequest) -> Self {
        Self {
            db: native.stage.db.clone(),
            scope: native.stage.scope.clone(),
            search: Arc::clone(&native.stage.search),
            notes: Arc::clone(&native.notes),
        }
    }
    pub(crate) fn scope(&self) -> &ChatReadScope {
        &self.scope
    }

    async fn search(&self, request: &MessageSearchRequest) -> ToolResult<MessageSearchPage> {
        // Existing canonical request parser defaults to Hybrid. An explicit
        // supported native mode is mandatory; do not silently substitute
        // a different ranking or a PG fallback. Only source-oracled lexical
        // public pages are admitted at this stage.
        if !matches!(
            request.match_mode,
            MessageMatch::Literal
                | MessageMatch::WholeWord
                | MessageMatch::FullText
                | MessageMatch::AnyTerms
        ) {
            return Err(invalid_params(
                "native Ask requires an explicit lexical match_mode; hybrid is unsupported",
            ));
        }
        if request.query.trim().is_empty() {
            return Err(invalid_params(
                "native Ask count requires an explicit text query",
            ));
        }
        let reader = self.search.lock().await;
        reader.search_native_messages(&self.db,request).await.map_err(|_|internal_error("native Ask search generation is stale, unqualified or query unsupported; retry after refresh"))
    }

    pub(crate) async fn call(&self, name: &str, arguments: &Value) -> ToolResult<Value> {
        match name {
            "chat.search_messages" => serialize(
                self.search(&chat::search_request(deserialize(arguments)?)?)
                    .await?,
            ),
            "chat.count_messages" => {
                let page = self
                    .search(&chat::count_request(deserialize(arguments)?)?)
                    .await?;
                if page.scan_limit_reached {
                    return Err(internal_error("native Ask cannot certify an exact count"));
                }
                Ok(json!({"count":page.total_count,"unit":"messages"}))
            }
            "notes.list_chat" => {
                let input: semantic::NotesListInput = deserialize(arguments)?;
                let (limit, offset) =
                    semantic::note_page_request(input.limit, input.cursor.as_deref())?;
                serialize(
                    self.notes
                        .chat_notes(limit, offset)
                        .await
                        .map_err(|_| internal_error("chat notes lookup failed"))?,
                )
            }
            "notes.list_user" => {
                let input: semantic::UserNotesInput = deserialize(arguments)?;
                let (limit, offset) =
                    semantic::note_page_request(input.limit, input.cursor.as_deref())?;
                serialize(
                    self.notes
                        .user_notes(input.telegram_user_id, limit, offset)
                        .await
                        .map_err(|_| internal_error("user notes lookup failed"))?,
                )
            }
            _ => Err(invalid_params("unavailable native Ask tool")),
        }
    }
}
