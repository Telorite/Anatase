//! Explicit native Ask stage. Never selected by process configuration;
//! one runtime DB handle is shared by archive/inbox/audit/notes/memory/gateway.
//! Readiness of the separately sealed public search generation is required.
use super::{
    conversation_memory::{ConversationScope, embedded::TursoConversationMemory},
    gateway::embedded::TursoAskGateway,
    notes::{
        AgentNoteScope,
        embedded::{NoteIdentityFloors, TursoNotes},
    },
    repo::embedded::{AuditIdentityFloors, TursoAskAudit},
};
use crate::{
    config::Config,
    features::{
        chat_read_api::{catalog::PublicCatalog, types::ChatReadScope},
        search_turso::{TursoSearchReadModel, readiness},
    },
};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use teloxide::types::Message;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy)]
pub struct NativeAskFloors {
    pub audit: AuditIdentityFloors,
    pub notes: NoteIdentityFloors,
}

/// Audited source identity plus an explicitly dedicated per-instance output
/// directory/manifest. No implicit reuse of a public or another bot's index.
pub struct NativeAskSearchSpec {
    pub pin: readiness::ShadowPin,
    pub output_parent: PathBuf,
    pub manifest_path: PathBuf,
}

pub(crate) struct NativeAskStage {
    pub(crate) db: turso::Database,
    pub(crate) scope: ChatReadScope,
    pub(crate) profile_key: String,
    floors: NativeAskFloors,
    pub(crate) gateway: Arc<TursoAskGateway>,
    pub(crate) search: Arc<Mutex<TursoSearchReadModel>>,
    publisher: readiness::NativeSearchPublisher,
    // Loaded through the same reviewed catalog parser as canonical RMCP.
    pub(crate) catalog: PublicCatalog,
}

impl NativeAskStage {
    pub(crate) async fn open(
        db: turso::Database,
        config: &Config,
        chat_id: i64,
        search_spec: NativeAskSearchSpec,
        catalog_manifest: &Path,
        floors: NativeAskFloors,
    ) -> Result<Self> {
        ensure!(
            floors.audit.ask_runs == floors.notes.ask_runs,
            "inconsistent Ask run source floor"
        );
        ensure!(
            config.ask_enabled
                && config.community.ask.enabled
                && config.chat_allows(chat_id, |chat| chat.ask),
            "native Ask requires explicit managed Ask configuration"
        );
        ensure!(
            !config.community.ask.gateway.private_messages_enabled
                && !config.community.ask.gateway.reply_to_bot_enabled,
            "native Ask stage does not support private/ancestral replies"
        );
        ensure!(
            config.ask_db_mcp_command.is_none()
                && !config.youtube_subtitles_enabled
                && !config.ask_python_sandbox_enabled
                && !config.search_enabled
                && !config.chat_retrieval_embeddings_enabled,
            "native Ask stage cannot use PG/stdio MCP, external tools or unverified hybrid search"
        );
        let scope = config.mcp_read_scope_for_chat(chat_id)?;
        let profile = config
            .agent_profile
            .as_ref()
            .context("native Ask requires validated profile")?;
        ensure!(
            profile.budgets.total_timeout_sec < 7 * 24 * 60 * 60,
            "native Ask request deadline must precede epoch tombstone expiry"
        );
        // The native capability set is a strict subset of the existing
        // Ask profile/MCP surface. Fail closed rather than partially enabling
        // a profile that relies on unsupported ancestry/media/global tools.
        const LOCAL_ALLOWED: &[&str] = &["notes.add_user"];
        ensure!(
            profile
                .tool_allowlist
                .iter()
                .all(|tool| crate::mcp::tools::native_ask::NATIVE_ASK_TOOLS
                    .contains(&tool.as_str())
                    || LOCAL_ALLOWED.contains(&tool.as_str())),
            "native Ask profile requests unsupported tools"
        );
        let catalog = PublicCatalog::load(
            catalog_manifest
                .to_str()
                .context("native Ask catalog path")?,
            &scope,
        )?;
        for table in [
            "telegram_messages",
            "telegram_chat_notes",
            "telegram_user_notes",
        ] {
            ensure!(
                catalog.describe_table(table).is_some(),
                "native Ask requires reviewed source projection {table}"
            );
        }
        ensure!(
            search_spec.pin.instance_id == scope.instance_id()
                && search_spec.pin.scope_chat_id == chat_id
                && search_spec.pin.gemma2_model.is_none(),
            "native Ask lexical publisher source scope mismatch"
        );
        let publisher = readiness::NativeSearchPublisher::new(
            db.clone(),
            search_spec.pin,
            &search_spec.output_parent,
            &search_spec.manifest_path,
        )?;
        let search = match publisher.open_current().await {
            Ok(reader) => reader,
            Err(_) => {
                publisher.refresh().await?;
                publisher.open_current().await?
            }
        };
        let gateway = Arc::new(
            TursoAskGateway::from_database(db.clone(), scope.instance_id(), chat_id, Utc::now)
                .await?,
        );
        Ok(Self {
            db,
            scope,
            profile_key: profile.key.clone(),
            floors,
            gateway,
            search: Arc::new(Mutex::new(search)),
            publisher,
            catalog,
        })
    }

    /// Now verify the archive's actual committed facts against the sealed
    /// index. If a new update/edit changes source data, return an error
    /// before claiming/sending anything; the durable inbox retains retry.
    pub(crate) async fn verify_freshness(&self) -> Result<()> {
        self.search
            .lock()
            .await
            .verify_native_source(&self.db)
            .await
    }

    /// Full native correctness baseline: after the inbound archive commit,
    /// rebuild a unique unpublished generation if current facts differ,
    /// atomically publish and reopen it. Any failure leaves the old immutable
    /// file intact and the update durable/pending without provider I/O.
    /// Do not refresh during an admitted request: every tool and final
    /// delivery must validate that the selected generation remains current.
    async fn refresh_before_request(&self) -> Result<()> {
        let mut reader = self.search.lock().await;
        if reader.verify_native_source(&self.db).await.is_err() {
            self.publisher.refresh().await?;
            *reader = self.publisher.open_current().await?;
        }
        reader.verify_native_source(&self.db).await
    }

    /// Bind one request to the genuine admitted Telegram human. No model
    /// argument may manufacture actor, instance, profile or chat scope.
    pub(crate) async fn bind_request(
        self: &Arc<Self>,
        config: &Config,
        msg: &Message,
    ) -> Result<NativeAskRequest> {
        let actor = self.actor(config, msg)?;
        ensure!(
            msg.reply_to_message().is_none() && msg.text().is_some(),
            "native Ask supports text-only no-reply conversations"
        );
        self.refresh_before_request().await?;
        let audit = TursoAskAudit::from_database(
            self.db.clone(),
            self.scope.discussion_chat_id(),
            actor,
            self.floors.audit,
            Utc::now,
        )
        .await?;
        let notes = Arc::new(self.notes_for_verified_actor(actor).await?);
        Ok(NativeAskRequest {
            stage: Arc::clone(self),
            actor,
            audit,
            notes,
        })
    }

    pub(crate) fn actor(&self, config: &Config, msg: &Message) -> Result<i64> {
        ensure!(
            !msg.chat.is_private()
                && msg.chat.id.0 == self.scope.discussion_chat_id()
                && msg.sender_chat.is_none(),
            "native Ask message outside bound human chat"
        );
        ensure!(
            config.ask_enabled
                && config.chat_allows(msg.chat.id.0, |chat| chat.ask)
                && config.mcp_read_scope_for_chat(msg.chat.id.0)? == self.scope,
            "native Ask admission scope mismatch"
        );
        ensure!(
            config
                .agent_profile
                .as_ref()
                .is_some_and(|p| p.key == self.profile_key),
            "native Ask profile changed"
        );
        let actor = msg
            .from
            .as_ref()
            .filter(|u| !u.is_bot)
            .context("native Ask human actor required")?;
        let actor = i64::try_from(actor.id.0)?;
        ensure!(actor > 0, "invalid native Ask actor");
        Ok(actor)
    }

    pub(crate) async fn memory_for(
        &self,
        scope: &ConversationScope,
        actor: i64,
    ) -> Result<TursoConversationMemory> {
        ensure!(
            scope.instance_id == self.scope.instance_id()
                && scope.profile_key == self.profile_key
                && scope.chat_id == self.scope.discussion_chat_id()
                && scope.participant_user_id == actor
                && scope.thread_root_message_id == 0,
            "native Ask memory outside bound no-reply conversation"
        );
        TursoConversationMemory::from_database(self.db.clone(), scope.clone(), Utc::now).await
    }

    /// Caller is actual command authorization or actual worker's explicit
    /// self-note predicate, never a public MCP write capability.
    pub(crate) async fn notes_for_verified_actor(&self, actor: i64) -> Result<TursoNotes> {
        let chat = self.scope.discussion_chat_id();
        TursoNotes::from_database(
            self.db.clone(),
            chat,
            Some((
                AgentNoteScope {
                    conversation_chat_id: chat,
                    retrieval_scope_chat_id: chat,
                },
                actor,
            )),
            self.floors.notes,
            Utc::now,
        )
        .await
    }
}

pub(crate) struct NativeAskRequest {
    pub(crate) stage: Arc<NativeAskStage>,
    pub(crate) actor: i64,
    pub(crate) audit: TursoAskAudit,
    pub(crate) notes: Arc<TursoNotes>,
}
