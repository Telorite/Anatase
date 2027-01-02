//! Shared worker persistence selection. Native branch has no PgPool, so
//! unported operations cannot accidentally fall back to PostgreSQL.
use super::{
    conversation_memory::{self, ConversationScope, ConversationTurn},
    mcp_client::McpClient,
    notes::{self, AgentNoteScope},
    profile::AgentProfile,
    repo::AuditStore,
};
use crate::config::Config;
use anyhow::Result;
use sqlx::PgPool;
use std::collections::HashSet;

#[derive(Clone, Copy)]
pub(crate) enum AskStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
    Native(&'a super::native_stage::NativeAskRequest),
}

impl<'a> AskStore<'a> {
    pub(crate) fn is_native(self) -> bool {
        match self {
            Self::Postgres(_) => false,
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(_) => true,
        }
    }
    pub(crate) async fn verify_retrieval_ready(self) -> Result<()> {
        match self {
            Self::Postgres(_) => Ok(()),
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => native.stage.verify_freshness().await,
        }
    }
    pub(crate) fn audit(self) -> AuditStore<'a> {
        match self {
            Self::Postgres(pool) => AuditStore::Postgres(pool),
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => AuditStore::Turso(&native.audit),
        }
    }
    pub(crate) async fn client(self, config: &Config, chat: i64) -> Result<McpClient> {
        match self {
            Self::Postgres(_) => McpClient::start_for_scope(config, chat).await,
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => McpClient::start_native(config, chat, native).await,
        }
    }
    pub(crate) async fn capture_epoch(self, scope: &ConversationScope) -> Result<i64> {
        match self {
            Self::Postgres(pool) => conversation_memory::capture_epoch(pool, scope).await,
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => {
                native
                    .stage
                    .memory_for(scope, native.actor)
                    .await?
                    .capture_epoch(scope)
                    .await
            }
        }
    }
    pub(crate) async fn load_recent(
        self,
        scope: &ConversationScope,
        exclude: i32,
        profile: &AgentProfile,
        allowed: Option<&HashSet<i32>>,
    ) -> Result<Vec<ConversationTurn>> {
        match self {
            Self::Postgres(pool) => {
                conversation_memory::load_recent(pool, scope, exclude, profile, allowed).await
            }
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => {
                native
                    .stage
                    .memory_for(scope, native.actor)
                    .await?
                    .load_recent(scope, exclude, profile, allowed)
                    .await
            }
        }
    }
    pub(crate) async fn append_turn(
        self,
        scope: &ConversationScope,
        turn: &ConversationTurn,
        retention: u32,
        max_turns: usize,
    ) -> Result<bool> {
        match self {
            Self::Postgres(pool) => {
                conversation_memory::append_turn(pool, scope, turn, retention, max_turns).await
            }
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => {
                native
                    .stage
                    .memory_for(scope, native.actor)
                    .await?
                    .append_turn(scope, turn, retention, max_turns)
                    .await
            }
        }
    }
    pub(crate) async fn note_from_search(
        self,
        scope: &AgentNoteScope,
        user: i64,
        author: i64,
        note: &str,
        evidence: &[i32],
    ) -> Result<()> {
        match self {
            Self::Postgres(pool) => {
                notes::add_user_note_from_search(pool, scope, user, author, note, evidence).await
            }
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => {
                anyhow::ensure!(
                    scope.shared_chat_id()? == native.stage.scope.discussion_chat_id()
                        && author == native.actor
                        && user == native.actor,
                    "native automatic note outside admitted actor scope"
                );
                native
                    .notes
                    .add_user_note_from_search(user, note, evidence)
                    .await
            }
        }
    }
    pub(crate) async fn note_from_explicit_request(
        self,
        scope: &AgentNoteScope,
        user: i64,
        author: i64,
        note: &str,
        question: &str,
        command: i32,
    ) -> Result<()> {
        match self {
            Self::Postgres(pool) => {
                notes::add_user_note_from_explicit_request(
                    pool, scope, user, author, note, question, command,
                )
                .await
            }
            #[cfg(all(feature = "turso-ops", feature = "search-turso"))]
            Self::Native(native) => {
                anyhow::ensure!(
                    scope.shared_chat_id()? == native.stage.scope.discussion_chat_id()
                        && author == native.actor
                        && user == native.actor,
                    "native explicit note outside admitted actor scope"
                );
                native
                    .notes
                    .add_user_note_from_explicit_request(user, note, question, command)
                    .await
            }
        }
    }
}
