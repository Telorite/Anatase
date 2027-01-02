//! Explicit repository selector for the actual Telegram archive handlers.
//! PostgreSQL remains the production default. The native selector is an
//! archive-only staging contract, not a complete bot runtime.
use super::*;
use crate::{
    db::inbox::InboxStore,
    features::ingest::{IngressOutcome, managed_chat_allows, service::ingest_update_message},
};
#[cfg(feature = "turso-ops")]
use std::sync::Arc;
use teloxide::types::Update;
use tokio::sync::OwnedMutexGuard;

#[derive(Clone)]
pub(crate) enum ArchiveIngressStore {
    // Bind the existing pool once at AppState construction. Native repositories
    // must not receive an unrelated PostgreSQL handle to persist an update.
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Native(Arc<NativeArchiveIngress>),
    #[cfg(all(feature = "turso-origin-audit", unix))]
    Actual(crate::db::inbox::ActualReceiptInboxBinding),
}

#[cfg(feature = "turso-ops")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeArchiveFloors {
    pub message: i64,
    pub edit: i64,
    pub reaction: i64,
    pub member: i64,
}

#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
struct CursedRagBinding {
    config: Arc<Config>,
    repo: Arc<crate::features::memory::service::native_history::TursoHistoryRepository>,
    profile: Option<Arc<super::profile_refresh_native::AuditedProfileProbe>>,
}

// Only existing test-only composed readers can supply these same three
// inputs. Bundling them does not create an alternate owner or selector.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
struct NativeReaderFixture<'a> {
    reader: Option<&'a crate::features::search_turso::readiness::RevisionBoundNativeReader>,
    embedding_profile:
        Option<crate::features::chat_retrieval::native_stage::NativeEmbeddingProfile>,
    cursed_rag: Option<CursedRagBinding>,
}

#[cfg(feature = "turso-ops")]
pub(crate) struct NativeArchiveIngress {
    db: turso::Database,
    chat_id: i64,
    bot_id: i64,
    inbox: Arc<crate::db::inbox::TursoInbox>,
    archive: TursoArchiveRepository,
    reaction: TursoReactionRepository,
    member: TursoMembershipRepository,
    #[cfg(all(test, feature = "search-turso"))]
    search_revision: Option<Arc<crate::features::search_turso::native_revision::RevisionGate>>,
    #[cfg(all(test, feature = "search-turso"))]
    embedding_profile:
        Option<crate::features::chat_retrieval::native_stage::NativeEmbeddingProfile>,
    #[cfg(all(test, feature = "search-turso"))]
    cursed_rag: Option<CursedRagBinding>,
    // Stage serializes complete handler delivery (record -> persist ->
    // finish), not just each local SQL transaction. No claim about
    // concurrent other-process writers or complete dispatcher scheduling.
    gate: Arc<tokio::sync::Mutex<()>>,
}

#[cfg(feature = "turso-ops")]
struct NativeModeOptions {
    qr_floor: Option<i64>,
    ask_stage: bool,
    projection: Option<crate::db::native_stage::NativeProjectionPlan>,
    personal: Option<crate::db::personal_words::Activation>,
}

impl ArchiveIngressStore {
    /// One owner determines its matching inbox binding. A separate caller
    /// cannot choose a different database, or select generic inbox methods
    /// for a future actual receipt-aware owner through this constructor.
    pub(crate) fn bound_inbox(&self) -> InboxStore {
        match self {
            Self::Postgres(pool) => InboxStore::Postgres(pool.clone()),
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => InboxStore::Turso(Arc::clone(&store.inbox)),
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(binding) => InboxStore::ActualReceipt(binding.clone()),
        }
    }

    pub(crate) fn postgres_pool(&self) -> Option<&PgPool> {
        match self {
            Self::Postgres(pool) => Some(pool),
            #[cfg(feature = "turso-ops")]
            Self::Native(_) => None,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => None,
        }
    }

    pub(crate) fn is_native(&self) -> bool {
        match self {
            Self::Postgres(_) => false,
            #[cfg(feature = "turso-ops")]
            Self::Native(_) => true,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => true,
        }
    }

    pub(crate) fn is_actual(&self) -> bool {
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let Self::Actual(_) = self {
            return true;
        }
        false
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn actual_receipt_owner(
        &self,
        inbox: &InboxStore,
        bot: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<&Arc<crate::db::ActualSyntheticRuntimeOwner>> {
        self.check_binding(inbox, bot)?;
        let Self::Actual(binding) = self else {
            anyhow::bail!("actual receipt owner not bound");
        };
        binding.require_config(config)?;
        Ok(binding.owner())
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn same_selected_owner(&self, other: &Self) -> bool {
        matches!((self,other),(Self::Native(a),Self::Native(b)) if Arc::ptr_eq(a,b))
    }
    /// Exact selected V8 owner for local health probes. Reuse its current
    /// database and verified revision, never open a separate writer/reader.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn staged_health_owner(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<(
        turso::Database,
        Arc<crate::features::search_turso::native_revision::RevisionGate>,
        i64,
        i64,
    )> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native health owner missing")
        };
        anyhow::ensure!(
            store.cursed_rag.is_some()
                && config.managed_chat_ids().eq(std::iter::once(store.chat_id))
                && config.chat_allows(store.chat_id, |c| c.ingest),
            "native health owner scope not qualified"
        );
        let revision = store
            .search_revision
            .as_ref()
            .context("native health revision owner missing")?;
        Ok((
            store.db.clone(),
            revision.clone(),
            store.chat_id,
            store.bot_id,
        ))
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) fn native_database(&self) -> Option<turso::Database> {
        match self {
            Self::Postgres(_) => None,
            Self::Native(store) => Some(store.db.clone()),
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => None,
        }
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn check_composed_reader(
        &self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native archive owner missing")
        };
        let gate = reader.qualified_writer_gate(chat_id).await?;
        anyhow::ensure!(
            store.chat_id == chat_id
                && store
                    .search_revision
                    .as_ref()
                    .is_some_and(|bound| Arc::ptr_eq(bound, &gate)),
            "native archive/revision owner mismatch"
        );
        Ok(())
    }

    /// One immutable original staged config for every V8 dispatcher/worker
    /// entry. Older selectors are deliberately unaffected.
    pub(crate) fn check_staged_profile(&self, _config: &Config) -> anyhow::Result<()> {
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let Self::Actual(binding) = self {
            return binding.require_config(_config);
        }
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        if let Self::Native(store) = self
            && let Some(binding) = &store.cursed_rag
        {
            anyhow::ensure!(
                std::ptr::eq(_config, binding.config.as_ref()),
                "Cursed local owner configuration changed"
            );
        }
        Ok(())
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn staged_rag_worker(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<(
        Arc<crate::features::memory::service::native_history::TursoHistoryRepository>,
        Arc<Config>,
    )> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("Cursed local owner required");
        };
        let binding = store
            .cursed_rag
            .as_ref()
            .context("Cursed local RAG owner missing")?;
        Ok((binding.repo.clone(), binding.config.clone()))
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn staged_profile_worker(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<Option<Arc<super::profile_refresh_native::AuditedProfileProbe>>> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            return Ok(None);
        };
        Ok(store.cursed_rag.as_ref().and_then(|b| b.profile.clone()))
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn staged_embedding_worker(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<(&TursoArchiveRepository, &reqwest::Client)> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native embedding worker requires archive owner")
        };
        anyhow::ensure!(
            store.search_revision.is_some(),
            "native embedding worker requires revision owner"
        );
        let profile = store
            .embedding_profile
            .as_ref()
            .context("native embedding worker profile not selected")?;
        Ok((&store.archive, profile.client(config, store.chat_id)?))
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) async fn confirm_text(
        &self,
        inbox: &InboxStore,
        bot: Option<i64>,
        sent: &Message,
        config: &Config,
        reply: Option<(&Message, Option<&str>)>,
    ) -> anyhow::Result<()> {
        self.check_binding(inbox, bot)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native confirmation store not selected")
        };
        store
            .archive
            .persist_confirmed_text(sent, config, store.bot_id, reply)
            .await?;
        Ok(())
    }

    pub(crate) fn check_binding(
        &self,
        _inbox: &InboxStore,
        _bot_id: Option<i64>,
    ) -> anyhow::Result<()> {
        #[cfg(all(feature = "turso-origin-audit", unix))]
        {
            if let Self::Actual(binding) = self {
                anyhow::ensure!(
                    matches!(_inbox, InboxStore::ActualReceipt(other) if binding.matches(other, _bot_id)),
                    "actual archive/inbox repository or bot identity mismatch"
                );
                return Ok(());
            }
            anyhow::ensure!(
                !matches!(_inbox, InboxStore::ActualReceipt(_)),
                "actual receipt inbox cannot bind an ordinary or selected archive"
            );
        }
        #[cfg(feature = "turso-ops")]
        if let Self::Native(store) = self {
            anyhow::ensure!(
                _bot_id == Some(store.bot_id)
                    && matches!(_inbox, InboxStore::Turso(engine) if Arc::ptr_eq(engine,&store.inbox)),
                "native archive/inbox repository or bot identity mismatch"
            );
        }
        Ok(())
    }

    pub(crate) async fn delivery_guard(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
    ) -> anyhow::Result<Option<OwnedMutexGuard<()>>> {
        self.check_binding(inbox, bot_id)?;
        match self {
            Self::Postgres(_) => Ok(None),
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => Ok(Some(store.gate.clone().lock_owned().await)),
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner refuses generic archive delivery")
            }
        }
    }

    /// Archive-only storage preadmission through the exact existing owner.
    /// This does not select full Cursed intake or bypass any startup guard.
    #[cfg(feature = "turso-ops")]
    #[allow(dead_code)] // Full durable claim/epoch contract is not yet implemented.
    pub(crate) async fn preadmit_archive_text(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native archive owner required");
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        // Only the already-qualified archive-only profile, not Ask, voice,
        // stats commands, callbacks, public MCP or moderation policy.
        validate_stage_config(config, store.chat_id, false)?;
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("unsupported archive preadmission kind");
        };
        anyhow::ensure!(
            msg.text().is_some() && !self.rejects_update(update),
            "unsupported archive text preadmission route"
        );
        store.admit_message(msg, config)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .inbox
            .preadmit_text_message(store.bot_id, update)
            .await
    }

    /// Storage-only preadmission for existing archive event routes. Exact
    /// archive-only owner/config and the same typed save validators; not a
    /// claim, effect, ACK or complete profile admission.
    #[cfg(feature = "turso-ops")]
    #[allow(dead_code)] // Not wired into ordinary polling or claims.
    pub(crate) async fn preadmit_archive_event(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native archive owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .inbox
            .preadmit_archive_event(store.bot_id, update)
            .await
    }

    #[cfg(feature = "turso-ops")]
    fn validate_archive_event_preadmission(
        &self,
        store: &NativeArchiveIngress,
        config: &Config,
        update: &Update,
    ) -> anyhow::Result<()> {
        use teloxide::types::UpdateKind;
        match &update.kind {
            UpdateKind::EditedMessage(msg) => {
                anyhow::ensure!(
                    msg.text().is_some() && !self.rejects_update(update),
                    "unsupported archive edited text preadmission route"
                );
                store.admit_edited_message(msg, config)?;
            }
            UpdateKind::MessageReaction(event) => {
                anyhow::ensure!(
                    !event.chat.is_private(),
                    "private reaction preadmission refused"
                );
                store
                    .reaction
                    .validate_reaction_event_input(event, config)?;
            }
            UpdateKind::MessageReactionCount(event) => {
                anyhow::ensure!(
                    !event.chat.is_private(),
                    "private reaction count preadmission refused"
                );
                store
                    .reaction
                    .validate_reaction_count_input(event, config)?;
            }
            UpdateKind::ChatMember(event) => {
                anyhow::ensure!(
                    !event.chat.is_private(),
                    "private member preadmission refused"
                );
                store.member.validate_member_event_input(event, config)?;
            }
            _ => anyhow::bail!("unsupported archive event preadmission route"),
        }
        Ok(())
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_text_claim_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_text_claim_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_text_v1() && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "claim stage owner mismatch"
        );
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("unsupported claim kind")
        };
        anyhow::ensure!(
            msg.text().is_some() && !self.rejects_update(update),
            "unsupported claim route"
        );
        store.admit_message(msg, config)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage.preadmit(update).await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_archive_claim_v2_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open_archive_v2(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_archive_claim_v2_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_archive_v2() && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "archive-v2 claim stage owner/version mismatch"
        );
        if let teloxide::types::UpdateKind::Message(msg) = &update.kind {
            anyhow::ensure!(
                msg.text().is_some() && !self.rejects_update(update),
                "unsupported archive-v2 text route"
            );
            store.admit_message(msg, config)?;
        } else {
            self.validate_archive_event_preadmission(store, config, update)?;
        }
        let _delivery = store.gate.clone().lock_owned().await;
        if rollback_probe {
            stage.rollback_preadmission_probe(update).await
        } else {
            stage.preadmit(update).await
        }
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_count_effect_v3_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open_count_effect_v3(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_count_effect_v3_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_count_effect_v3()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "count effect v3 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReactionCount(_)
            ),
            "not count effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage.preadmit(update).await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn complete_count_effect_v3_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_count_effect_v3()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "count effect v3 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReactionCount(_)
            ),
            "not count effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_count_effect_v3(claim, update, &store.reaction, config, rollback_probe)
            .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_reaction_effect_v4_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open_reaction_effect_v4(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_reaction_effect_v4_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_reaction_effect_v4()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "reaction effect v4 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
            ),
            "not reaction effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage.preadmit(update).await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn complete_reaction_effect_v4_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_reaction_effect_v4()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "reaction effect v4 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
            ),
            "not reaction effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_reaction_effect_v4(claim, update, &store.reaction, config, rollback_probe)
            .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_archive_effects_v5_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open_archive_effects_v5(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_archive_effects_v5_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_archive_effects_v5()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "archive effect v5 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
                    | teloxide::types::UpdateKind::ChatMember(_)
            ),
            "not archive effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage.preadmit(update).await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn complete_archive_effects_v5_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        anyhow::ensure!(
            stage.is_archive_effects_v5()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "archive effect v5 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
                    | teloxide::types::UpdateKind::ChatMember(_)
            ),
            "not archive effect"
        );
        self.validate_archive_event_preadmission(store, config, update)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_archive_effects_v5(
                claim,
                update,
                &store.reaction,
                &store.member,
                config,
                rollback_probe,
            )
            .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn open_archive_effects_v6_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        store.archive.require_base_first_text_owner_fixture()?;
        let _delivery = store.gate.clone().lock_owned().await;
        crate::db::inbox::TextClaimStage::open_archive_effects_v6(
            store.inbox.clone(),
            store.bot_id,
            store.chat_id,
            epoch,
            previous,
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn preadmit_archive_effects_v6_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        store.archive.require_base_first_text_owner_fixture()?;
        anyhow::ensure!(
            stage.is_archive_effects_v6()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "archive effect v6 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
                    | teloxide::types::UpdateKind::ChatMember(_)
                    | teloxide::types::UpdateKind::Message(_)
            ),
            "not archive effect"
        );
        if let teloxide::types::UpdateKind::Message(msg) = &update.kind {
            anyhow::ensure!(
                !self.rejects_update(update),
                "unsupported first text effect route"
            );
            store.admit_message(msg, config)?;
            store
                .archive
                .require_plain_first_text_fixture(msg, config)?;
        } else {
            self.validate_archive_event_preadmission(store, config, update)?;
        }
        let _delivery = store.gate.clone().lock_owned().await;
        if matches!(&update.kind, teloxide::types::UpdateKind::Message(_)) {
            stage
                .preadmit_first_text_v6(update, &store.archive, config)
                .await
        } else {
            stage.preadmit(update).await
        }
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn complete_archive_effects_v6_fixture(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        validate_stage_config(config, store.chat_id, false)?;
        store.archive.require_base_first_text_owner_fixture()?;
        anyhow::ensure!(
            stage.is_archive_effects_v6()
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "archive effect v6 owner/version mismatch"
        );
        anyhow::ensure!(
            matches!(
                &update.kind,
                teloxide::types::UpdateKind::MessageReaction(_)
                    | teloxide::types::UpdateKind::MessageReactionCount(_)
                    | teloxide::types::UpdateKind::ChatMember(_)
                    | teloxide::types::UpdateKind::Message(_)
            ),
            "not archive effect"
        );
        if let teloxide::types::UpdateKind::Message(msg) = &update.kind {
            anyhow::ensure!(
                !self.rejects_update(update),
                "unsupported first text effect route"
            );
            store.admit_message(msg, config)?;
            store
                .archive
                .require_plain_first_text_fixture(msg, config)?;
        } else {
            self.validate_archive_event_preadmission(store, config, update)?;
        }
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_archive_effects_v6(
                claim,
                update,
                (&store.reaction, &store.member, &store.archive),
                config,
                rollback_probe,
            )
            .await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn open_selected_text_v7_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        expected_legacy: crate::db::inbox::LegacyInbox,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        self.open_selected_text_fixture(state, queue, epoch, expected_legacy, false, None)
            .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn open_selected_text_v8_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        legacy: crate::db::inbox::LegacyInbox,
        previous: Option<&crate::db::inbox::ReceiptCheckpoint>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        self.open_selected_text_fixture(state, queue, epoch, legacy, true, previous)
            .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    async fn open_selected_text_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        expected_legacy: crate::db::inbox::LegacyInbox,
        durable: bool,
        previous: Option<&crate::db::inbox::ReceiptCheckpoint>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        anyhow::ensure!(
            std::ptr::eq(self, &state.archive_ingress)
                && crate::features::user_profiles::enrichment::require_selected_profile_queue(
                    state, queue
                )?
                && queue.selected_startup_live(),
            "selected receipt requires same live profile recovery queue"
        );
        self.check_binding(&state.inbox, state.archive_bot_id)?;
        let config = state.config.as_ref();
        self.check_staged_profile(config)?;
        store
            .archive
            .require_selected_receipt_version_fixture(config, durable)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .archive
            .validate_selected_text_layout_fixture()
            .await?;
        use crate::db::inbox::TextClaimStage;
        match (durable, previous) {
            (false, None) => {
                TextClaimStage::open_selected_text_v7(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    expected_legacy,
                )
                .await
            }
            (true, None) => {
                TextClaimStage::open_selected_text_v8(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    expected_legacy,
                )
                .await
            }
            (true, Some(expected)) => {
                TextClaimStage::reopen_selected_text_v8(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    expected_legacy,
                    expected,
                )
                .await
            }
            _ => anyhow::bail!("v7 refuses reopen"),
        }
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn preadmit_selected_text_v7_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        self.preadmit_selected_text_fixture(state, queue, stage, update, false)
            .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn preadmit_selected_text_v8_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        self.preadmit_selected_text_fixture(state, queue, stage, update, true)
            .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    async fn preadmit_selected_text_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
        durable: bool,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        anyhow::ensure!(
            std::ptr::eq(self, &state.archive_ingress)
                && crate::features::user_profiles::enrichment::require_selected_profile_queue(
                    state, queue
                )?
                && queue.selected_startup_live(),
            "selected receipt requires same live profile recovery queue"
        );
        self.check_binding(&state.inbox, state.archive_bot_id)?;
        let config = state.config.as_ref();
        self.check_staged_profile(config)?;
        anyhow::ensure!(
            (if durable {
                stage.is_selected_text_v8()
            } else {
                stage.is_selected_text_v7()
            }) && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "selected text receipt binding mismatch"
        );
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected text")
        };
        anyhow::ensure!(
            !self.rejects_update(update),
            "unsupported selected text route"
        );
        store.admit_message(msg, config)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .preadmit_selected_text(update, &store.archive, config)
            .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn complete_selected_text_v7_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        self.complete_selected_text_fixture(
            state,
            queue,
            stage,
            (claim, update),
            (rollback_probe, false, None),
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn complete_selected_text_v8_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        self.complete_selected_text_fixture(
            state,
            queue,
            stage,
            (claim, update),
            (rollback_probe, true, None),
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn complete_selected_text_v8_held_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        marker: &std::path::Path,
    ) -> anyhow::Result<()> {
        self.complete_selected_text_fixture(
            state,
            queue,
            stage,
            (claim, update),
            (false, true, Some(marker)),
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    async fn complete_selected_text_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        (rollback_probe, durable, hold): (bool, bool, Option<&std::path::Path>),
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native claim owner required")
        };
        anyhow::ensure!(
            std::ptr::eq(self, &state.archive_ingress)
                && crate::features::user_profiles::enrichment::require_selected_profile_queue(
                    state, queue
                )?
                && queue.selected_startup_live(),
            "selected receipt requires same live profile recovery queue"
        );
        self.check_binding(&state.inbox, state.archive_bot_id)?;
        let config = state.config.as_ref();
        self.check_staged_profile(config)?;
        anyhow::ensure!(
            (if durable {
                stage.is_selected_text_v8()
            } else {
                stage.is_selected_text_v7()
            }) && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "selected text receipt binding mismatch"
        );
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected text")
        };
        anyhow::ensure!(
            !self.rejects_update(update),
            "unsupported selected text route"
        );
        store.admit_message(msg, config)?;
        let _delivery = store.gate.clone().lock_owned().await;
        if let Some(marker) = hold {
            anyhow::ensure!(
                durable && !rollback_probe,
                "unqualified synthetic held completion"
            );
            stage
                .complete_selected_text_v8_held(claim, update, &store.archive, config, marker)
                .await
        } else {
            stage
                .complete_selected_text(claim, update, &store.archive, config, rollback_probe)
                .await
        }
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    fn require_mixed_owner_fixture<'a>(
        &'a self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        version: u8,
    ) -> anyhow::Result<&'a NativeArchiveIngress> {
        let Self::Native(store) = self else {
            anyhow::bail!("native mixed owner required")
        };
        anyhow::ensure!(
            std::ptr::eq(self, &state.archive_ingress)
                && crate::features::user_profiles::enrichment::require_selected_profile_queue(
                    state, queue
                )?
                && queue.selected_startup_live(),
            "mixed receipt requires same live profile recovery queue"
        );
        self.check_binding(&state.inbox, state.archive_bot_id)?;
        self.check_staged_profile(&state.config)?;
        match version {
            9 => store
                .archive
                .require_selected_mixed_v9_fixture(&state.config)?,
            10 => store
                .archive
                .require_selected_mixed_v10_fixture(&state.config)?,
            #[cfg(feature = "voice")]
            11 => {
                store
                    .archive
                    .require_selected_mixed_v11_fixture(&state.config)?;
                anyhow::ensure!(
                    state.staged_voice_repo()?.is_some(),
                    "missing selected voice owner"
                );
            }
            #[cfg(feature = "voice")]
            12 => {
                store
                    .archive
                    .require_selected_mixed_v12_fixture(&state.config)?;
                anyhow::ensure!(
                    state.staged_voice_repo()?.is_some() && state.native_topword.is_some(),
                    "missing selected stats/voice owner"
                );
            }
            _ => anyhow::bail!("unknown mixed receipt version"),
        }
        Ok(store)
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn open_mixed_v9_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        legacy: crate::db::inbox::LegacyInbox,
        previous: Option<&crate::db::inbox::ReceiptCheckpoint>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let store = self.require_mixed_owner_fixture(state, queue, 9)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .archive
            .validate_selected_text_layout_fixture()
            .await?;
        use crate::db::inbox::TextClaimStage;
        match previous {
            None => {
                TextClaimStage::open_selected_mixed_v9(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                )
                .await
            }
            Some(expected) => {
                TextClaimStage::reopen_mixed_v9(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                    expected,
                )
                .await
            }
        }
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    fn validate_mixed_update_fixture(
        &self,
        store: &NativeArchiveIngress,
        config: &Config,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
        version: u8,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            (match version {
                9 => stage.is_selected_mixed_v9(),
                10 => stage.is_selected_mixed_v10(),
                11 => stage.is_selected_mixed_v11(),
                12 => stage.is_selected_mixed_v12(),
                _ => false,
            }) && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "mixed receipt owner/version mismatch"
        );
        match &update.kind {
            teloxide::types::UpdateKind::Message(msg) => {
                anyhow::ensure!(
                    !self.rejects_update(update),
                    "unsupported selected mixed text route"
                );
                store.admit_message(msg, config)?;
            }
            teloxide::types::UpdateKind::EditedMessage(msg) if version >= 10 => {
                self.validate_archive_event_preadmission(store, config, update)?;
                store.archive.require_selected_edit_fixture(msg, config)?;
            }
            teloxide::types::UpdateKind::MessageReaction(_)
            | teloxide::types::UpdateKind::MessageReactionCount(_)
            | teloxide::types::UpdateKind::ChatMember(_) => {
                self.validate_archive_event_preadmission(store, config, update)?
            }
            _ => anyhow::bail!("unsupported mixed v9 route"),
        }
        Ok(())
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn preadmit_mixed_v9_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let store = self.require_mixed_owner_fixture(state, queue, 9)?;
        self.validate_mixed_update_fixture(store, &state.config, stage, update, 9)?;
        let _delivery = store.gate.clone().lock_owned().await;
        if matches!(&update.kind, teloxide::types::UpdateKind::Message(_)) {
            stage
                .preadmit_selected_text(update, &store.archive, &state.config)
                .await
        } else {
            stage.preadmit(update).await
        }
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn complete_mixed_v9_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let store = self.require_mixed_owner_fixture(state, queue, 9)?;
        self.validate_mixed_update_fixture(store, &state.config, stage, update, 9)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_mixed_v9(
                claim,
                update,
                (&store.reaction, &store.member, &store.archive),
                &state.config,
                rollback_probe,
            )
            .await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn open_mixed_v10_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        legacy: crate::db::inbox::LegacyInbox,
        previous: Option<&crate::db::inbox::ReceiptCheckpoint>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let store = self.require_mixed_owner_fixture(state, queue, 10)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .archive
            .validate_selected_text_layout_fixture()
            .await?;
        use crate::db::inbox::TextClaimStage;
        match previous {
            None => {
                TextClaimStage::open_selected_mixed_v10(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                )
                .await
            }
            Some(expected) => {
                TextClaimStage::reopen_mixed_v10(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                    expected,
                )
                .await
            }
        }
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn preadmit_mixed_v10_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let store = self.require_mixed_owner_fixture(state, queue, 10)?;
        self.validate_mixed_update_fixture(store, &state.config, stage, update, 10)?;
        let _delivery = store.gate.clone().lock_owned().await;
        match &update.kind {
            teloxide::types::UpdateKind::Message(_) => {
                stage
                    .preadmit_selected_text(update, &store.archive, &state.config)
                    .await
            }
            teloxide::types::UpdateKind::EditedMessage(_) => {
                stage
                    .preadmit_selected_edit_v10(update, &store.archive, &state.config)
                    .await
            }
            _ => stage.preadmit(update).await,
        }
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn complete_mixed_v10_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        let store = self.require_mixed_owner_fixture(state, queue, 10)?;
        self.validate_mixed_update_fixture(store, &state.config, stage, update, 10)?;
        let _delivery = store.gate.clone().lock_owned().await;
        stage
            .complete_mixed_v10(
                claim,
                update,
                (&store.reaction, &store.member, &store.archive),
                &state.config,
                rollback_probe,
            )
            .await
    }

    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    pub(crate) async fn open_mixed_v11_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        legacy: crate::db::inbox::LegacyInbox,
        previous: Option<&crate::db::inbox::ReceiptCheckpoint>,
    ) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
        let store = self.require_mixed_owner_fixture(state, queue, 11)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .archive
            .validate_selected_text_layout_fixture()
            .await?;
        use crate::db::inbox::TextClaimStage;
        match previous {
            None => {
                TextClaimStage::open_selected_mixed_v11(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                )
                .await
            }
            Some(expected) => {
                TextClaimStage::reopen_mixed_v11(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                    expected,
                )
                .await
            }
        }
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    fn validate_mixed_v11_update_fixture(
        &self,
        store: &NativeArchiveIngress,
        state: &crate::state::AppState,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            (stage.is_selected_mixed_v11() || stage.is_selected_mixed_v12())
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "mixed voice owner mismatch"
        );
        if let teloxide::types::UpdateKind::Message(msg) = &update.kind
            && TursoArchiveRepository::selected_voice_or_manual_shape_fixture(msg)?
        {
            store
                .archive
                .require_selected_voice_fixture(msg, &state.config)?;
            if msg.text().is_some() {
                crate::features::voice::pipeline::staged_manual_voice_command_actor(msg, state)?;
                anyhow::ensure!(
                    matches!(
                        crate::telegram::router::parse_bot_command_with_usernames(
                            msg,
                            state.command_usernames.iter().map(String::as_str)
                        ),
                        Some(crate::telegram::commands::Command::Transcribe)
                    ),
                    "selected manual voice route parser mismatch"
                );
                let reply = msg
                    .reply_to_message()
                    .context("missing selected voice reply")?;
                anyhow::ensure!(
                    crate::features::voice::pipeline::staged_voice_ingress_candidate(reply, state)?,
                    "selected manual voice reply not admitted"
                );
                store.admit_message(msg, &state.config)?;
            } else {
                anyhow::ensure!(
                    crate::features::voice::pipeline::staged_voice_ingress_candidate(msg, state)?,
                    "selected voice source not admitted"
                );
                store.admit_message_shape(msg, &state.config, true)?;
            }
            return Ok(true);
        }
        self.validate_mixed_update_fixture(
            store,
            &state.config,
            stage,
            update,
            if stage.is_selected_mixed_v12() {
                12
            } else {
                11
            },
        )?;
        Ok(false)
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    pub(crate) fn require_selected_route_plan_owner(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<()> {
        let version = if stage.is_selected_mixed_v12() {
            12
        } else {
            11
        };
        let store = self.require_mixed_owner_fixture(state, queue, version)?;
        anyhow::ensure!(
            (stage.is_selected_mixed_v11() || stage.is_selected_mixed_v12())
                && stage.same_binding(&store.inbox, store.bot_id, store.chat_id),
            "route-plan owner/version mismatch"
        );
        stage.selected_route_plan_update_id(update)
    }

    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    pub(crate) fn selected_archive_plan_kind(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<&'static str> {
        let version = if stage.is_selected_mixed_v12() {
            12
        } else {
            11
        };
        let store = self.require_mixed_owner_fixture(state, queue, version)?;
        self.validate_mixed_v11_update_fixture(store, state, stage, update)?;
        stage.selected_route_plan_kind(update)
    }

    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    pub(crate) async fn preadmit_mixed_v11_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        anyhow::ensure!(
            stage.is_selected_mixed_v11(),
            "v11 archive preadmit requires v11"
        );
        self.preadmit_mixed_voice_fixture(state, queue, stage, update, 11)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    async fn preadmit_mixed_voice_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
        version: u8,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let store = self.require_mixed_owner_fixture(state, queue, version)?;
        let _delivery = store.gate.clone().lock_owned().await;
        self.preadmit_mixed_voice_held(store, state, stage, update)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    async fn preadmit_mixed_voice_held(
        &self,
        store: &NativeArchiveIngress,
        state: &crate::state::AppState,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        let voice = self.validate_mixed_v11_update_fixture(store, state, stage, update)?;
        if voice {
            return stage
                .preadmit_selected_voice_v11(update, &store.archive, &state.config)
                .await;
        }
        match &update.kind {
            teloxide::types::UpdateKind::Message(_) => {
                stage
                    .preadmit_selected_text(update, &store.archive, &state.config)
                    .await
            }
            teloxide::types::UpdateKind::EditedMessage(_) => {
                stage
                    .preadmit_selected_edit_v10(update, &store.archive, &state.config)
                    .await
            }
            _ => stage.preadmit(update).await,
        }
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    pub(crate) async fn complete_mixed_v11_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            stage.is_selected_mixed_v11(),
            "v11 archive completion requires v11"
        );
        self.complete_mixed_voice_fixture(state, queue, stage, (claim, update), rollback_probe, 11)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    async fn complete_mixed_voice_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        (claim, update): (&crate::db::inbox::Claim, &Update),
        rollback_probe: bool,
        version: u8,
    ) -> anyhow::Result<()> {
        let store = self.require_mixed_owner_fixture(state, queue, version)?;
        let _delivery = store.gate.clone().lock_owned().await;
        self.complete_mixed_voice_held(store, state, stage, claim, update, rollback_probe)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice"
    ))]
    async fn complete_mixed_voice_held(
        &self,
        store: &NativeArchiveIngress,
        state: &crate::state::AppState,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        self.validate_mixed_v11_update_fixture(store, state, stage, update)?;
        let voice = state
            .staged_voice_repo()?
            .context("missing selected voice owner")?;
        stage
            .complete_mixed_v11(
                claim,
                update,
                (&store.reaction, &store.member, &store.archive),
                voice,
                &state.config,
                rollback_probe,
            )
            .await
    }

    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    pub(crate) async fn open_mixed_v12_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        epoch: [u8; 32],
        legacy: crate::db::inbox::LegacyInbox,
        previous: Option<&crate::db::inbox::StatsReceiptCheckpoint>,
    ) -> anyhow::Result<std::sync::Arc<crate::db::inbox::TextClaimStage>> {
        let store = self.require_mixed_owner_fixture(state, queue, 12)?;
        let _delivery = store.gate.clone().lock_owned().await;
        store
            .archive
            .validate_selected_text_layout_fixture()
            .await?;
        use crate::db::inbox::TextClaimStage;
        let stage = match previous {
            None => {
                TextClaimStage::open_selected_mixed_v12(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                )
                .await?
            }
            Some(pin) => {
                TextClaimStage::reopen_mixed_v12(
                    store.inbox.clone(),
                    store.bot_id,
                    store.chat_id,
                    epoch,
                    legacy,
                    pin,
                    state
                        .native_topword
                        .as_ref()
                        .context("missing selected stats")?,
                )
                .await?
            }
        };
        Ok(std::sync::Arc::new(stage))
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    pub(crate) async fn preadmit_archive_v12_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<crate::db::inbox::Preadmission> {
        anyhow::ensure!(stage.is_selected_mixed_v12(), "v12 archive owner required");
        self.preadmit_mixed_voice_fixture(state, queue, stage, update, 12)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    pub(crate) async fn complete_archive_v12_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &crate::db::inbox::TextClaimStage,
        claim: &crate::db::inbox::Claim,
        update: &Update,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(stage.is_selected_mixed_v12(), "v12 archive owner required");
        self.complete_mixed_voice_fixture(state, queue, stage, (claim, update), false, 12)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    pub(crate) async fn admit_stats_v12_fixture(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        stage: &std::sync::Arc<crate::db::inbox::TextClaimStage>,
        update: &Update,
        rollback: u8,
    ) -> anyhow::Result<(
        crate::db::inbox::Preadmission,
        crate::features::stats::native_topword::Key,
    )> {
        let store = self.require_mixed_owner_fixture(state, queue, 12)?;
        let _delivery = store.gate.clone().lock_owned().await;
        self.admit_stats_v12_held(store, state, stage, update, rollback)
            .await
    }
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    async fn admit_stats_v12_held(
        &self,
        store: &NativeArchiveIngress,
        state: &crate::state::AppState,
        stage: &std::sync::Arc<crate::db::inbox::TextClaimStage>,
        update: &Update,
        rollback: u8,
    ) -> anyhow::Result<(
        crate::db::inbox::Preadmission,
        crate::features::stats::native_topword::Key,
    )> {
        let stats = state
            .native_topword
            .as_ref()
            .context("missing selected stats")?;
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not stats message")
        };
        let cmd = crate::telegram::router::parse_bot_command_with_usernames(
            msg,
            state.command_usernames.iter().map(String::as_str),
        )
        .context("not selected stats command")?;
        anyhow::ensure!(
            !matches!(&cmd, crate::telegram::commands::Command::Ping(_)),
            "health has separate owner contract"
        );
        store.admit_message(msg, &state.config)?;
        let key = stats.bind_v12_stats_key(
            stats.key(state, msg, &cmd, i64::from(update.id.0))?,
            stage,
            update,
        )?;
        let result = stage
            .admit_stats_v12(update, &store.archive, &state.config, stats, &key, rollback)
            .await?;
        Ok((result, key))
    }

    /// One same-owner *local fixture* execution through the V12 receipt.
    /// The delivery lock spans actual admission, claim, effect and terminal
    /// inspection. No ordinary inbox route or ACK is called. A dropped or
    /// failed operation poisons this local intake before releasing the lock.
    #[cfg(all(
        test,
        feature = "turso-ops",
        feature = "search-turso",
        feature = "voice",
        feature = "ask"
    ))]
    pub(crate) async fn execute_selected_v12(
        &self,
        state: &crate::state::AppState,
        queue: &crate::features::user_profiles::enrichment::ProfileRefreshQueue,
        intake: &crate::telegram::router::selected_plan::SelectedV12Intake,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        me: &teloxide::types::Me,
        update: &Update,
    ) -> anyhow::Result<()> {
        use crate::db::inbox::Preadmission;
        use crate::telegram::router::selected_plan::{self, Plan, SelectedV12Intake};
        let stage = intake.stage();
        // A fault can be set while checking binding, but is never cleared.
        let store = self
            .require_mixed_owner_fixture(state, queue, 12)
            .inspect_err(|_| intake.fail())?;
        let _delivery = store.gate.clone().lock_owned().await;
        anyhow::ensure!(!intake.is_failed(), "selected intake already failed");
        struct PoisonOnDrop<'a>(&'a SelectedV12Intake, bool);
        impl Drop for PoisonOnDrop<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.fail();
                }
            }
        }
        let mut poison = PoisonOnDrop(intake, true);
        let url = bot.inner().api_url();
        anyhow::ensure!(
            url.scheme() == "http"
                && url.host_str() == Some("127.0.0.1")
                && url.username().is_empty()
                && url.password().is_none(),
            "selected intake requires local transport"
        );
        let stats = state
            .native_topword
            .as_ref()
            .context("missing selected stats")?;
        match selected_plan::classify(state, queue, stage, me, update) {
            Plan::ArchiveV12(_) => {
                let admitted = self
                    .preadmit_mixed_voice_held(store, state, stage, update)
                    .await?;
                if admitted != Preadmission::ExistingTerminal {
                    let claim = stage
                        .claim(update)
                        .await?
                        .context("selected archive claim not available")?;
                    self.complete_mixed_voice_held(store, state, stage, &claim, update, false)
                        .await?;
                    if let teloxide::types::UpdateKind::Message(msg) = &update.kind
                        && crate::telegram::router::parse_bot_command_with_usernames(
                            msg,
                            state.command_usernames.iter().map(String::as_str),
                        )
                        .is_none()
                    {
                        crate::telegram::updates::enqueue_message_author_profile_refresh(
                            msg, state, queue,
                        );
                    }
                }
            }
            Plan::StatsV12 => {
                let (admitted, key) = self
                    .admit_stats_v12_held(store, state, stage, update, 0)
                    .await?;
                if admitted != Preadmission::ExistingTerminal {
                    let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
                        anyhow::bail!("selected stats origin mismatch");
                    };
                    let cmd = crate::telegram::router::parse_bot_command_with_usernames(
                        msg,
                        state.command_usernames.iter().map(String::as_str),
                    )
                    .context("selected stats parser mismatch")?;
                    let transport = crate::telegram::archive::scope(
                        state,
                        Box::pin(
                            crate::telegram::command_handler::drive_native_stats_prepared(
                                bot, msg, state, cmd, stats, &key,
                            ),
                        ),
                    )
                    .await;
                    // A wire outcome alone never proves a terminal receipt.
                    // Even known RetryAfter remains pending and halts this
                    // bounded local intake until a new explicit recovery.
                    let status = stage.selected_v12_receipt_status(stats, update).await?;
                    anyhow::ensure!(
                        matches!(status, "applied" | "dead"),
                        "selected stats remains pending"
                    );
                    // Exact closed-world verification distinguished confirmed
                    // vs dead; both are non-replayable. Propagate transport
                    // failure nonetheless, preserving the existing receipt.
                    transport?;
                }
            }
            _ => anyhow::bail!("unsupported selected update; intake refused"),
        }
        let status = stage.selected_v12_receipt_status(stats, update).await?;
        anyhow::ensure!(
            matches!(status, "applied" | "dead"),
            "selected receipt remains pending"
        );
        poison.1 = false;
        Ok(())
    }

    pub(crate) async fn ingest_message(
        &self,
        msg: &Message,
        config: &Config,
        update: Option<i64>,
    ) -> anyhow::Result<IngressOutcome> {
        match self {
            Self::Postgres(pool) => ingest_update_message(pool, msg, config, update).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => {
                store.admit_message(msg, config)?;
                let saved = store.archive.persist_incoming(msg, config, update).await?;
                Ok(IngressOutcome::Persisted(saved))
            }
        }
    }

    /// Native voice-route archive entry. The dispatcher must call this only
    /// after verifying its explicit same-file voice queue binding and actual
    /// voice eligibility. Default archive admission still rejects voice
    /// media, and the caller must durably enqueue before finishing inbox.
    #[cfg(all(feature = "turso-ops", feature = "voice"))]
    pub(crate) async fn ingest_message_for_native_voice(
        &self,
        msg: &Message,
        config: &Config,
        update: Option<i64>,
    ) -> anyhow::Result<IngressOutcome> {
        let Self::Native(store) = self else {
            anyhow::bail!("native voice archive route requires native repository")
        };
        anyhow::ensure!(
            msg.edit_date().is_none()
                && !msg.is_automatic_forward()
                && msg.id.0 > 0
                && msg.ephemeral_message_id.is_none()
                && msg.from.as_ref().is_some_and(
                    |user| !user.is_bot && i64::try_from(user.id.0).is_ok_and(|id| id > 0)
                )
                && config.chat_allows(msg.chat.id.0, |chat| chat.voice),
            "unqualified native voice media identity or route"
        );
        store.admit_message_shape(msg, config, true)?;
        let saved = store.archive.persist_incoming(msg, config, update).await?;
        Ok(IngressOutcome::Persisted(saved))
    }

    pub(crate) async fn edited_message(
        &self,
        msg: &Message,
        config: &Config,
        _update: Option<i64>,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        match self {
            Self::Postgres(pool) => save_edited_telegram_message(pool, msg, config).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => {
                store.admit_edited_message(msg, config)?;
                // Actual PG edited-message handler has no update sequence
                // argument, preserve its behavior until a separately
                // reviewed contract change.
                store.archive.persist_incoming(msg, config, None).await
            }
        }
    }
    pub(crate) async fn reaction(
        &self,
        event: &MessageReactionUpdated,
        _config: &Config,
        identity: Option<ReactionUpdateIdentity>,
    ) -> anyhow::Result<()> {
        match self {
            Self::Postgres(pool) => match identity {
                Some(identity) => save_message_reaction_ordered(pool, event, identity).await,
                None => save_message_reaction(pool, event).await,
            },
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.reaction.save_message_reaction(event, _config).await,
        }
    }
    pub(crate) async fn reaction_count(
        &self,
        event: &MessageReactionCountUpdated,
        _config: &Config,
        identity: Option<ReactionUpdateIdentity>,
    ) -> anyhow::Result<()> {
        match self {
            Self::Postgres(pool) => match identity {
                Some(identity) => save_message_reaction_count_ordered(pool, event, identity).await,
                None => save_message_reaction_count(pool, event).await,
            },
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => {
                store
                    .reaction
                    .save_message_reaction_count(event, _config)
                    .await
            }
        }
    }
    pub(crate) async fn member(
        &self,
        event: &ChatMemberUpdated,
        _config: &Config,
    ) -> anyhow::Result<()> {
        match self {
            Self::Postgres(pool) => save_chat_member_event(pool, event).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => store.member.save_chat_member_event(event, _config).await,
        }
    }
    /// Validate the exact immutable selected owner before any maintenance
    /// worker is registered; validation performs no mutation.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) fn require_selected_poll_maintenance(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native poll startup requires selected archive owner");
        };
        anyhow::ensure!(
            store.cursed_rag.is_some()
                && config.managed_chat_ids().eq(std::iter::once(store.chat_id))
                && config.chat_allows(store.chat_id, |c| c.ingest),
            "native startup poll scope not qualified"
        );
        Ok(())
    }

    /// One explicit staged startup maintenance pass through the selected
    /// owner, reusing the existing repository's bounded poll transaction.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn maintain_selected_startup_polls(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        config: &Config,
    ) -> anyhow::Result<crate::db::polls::maintenance_store::MaintenanceReport> {
        self.require_selected_poll_maintenance(inbox, bot_id, config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native poll startup requires selected archive owner");
        };
        // Preserve the same lock order as the actual dispatcher: complete
        // delivery gate before repository mutation gate.
        let _guard = self.delivery_guard(inbox, bot_id).await?;
        store.archive.maintain_polls(config).await
    }

    /// Select only the already admitted immutable V8 owner. Startup is
    /// sequential like PG and returns DB errors to its caller; API errors
    /// skip that author. No independent handle, no moderation side effects.
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn refresh_selected_startup_members(
        &self,
        inbox: &InboxStore,
        bot_id: Option<i64>,
        bot: &teloxide::adaptors::DefaultParseMode<Bot>,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.check_binding(inbox, bot_id)?;
        self.check_staged_profile(config)?;
        let Self::Native(store) = self else {
            anyhow::bail!("native startup requires selected archive owner");
        };
        anyhow::ensure!(
            store.cursed_rag.is_some()
                && config.managed_chat_ids().eq(std::iter::once(store.chat_id)),
            "native startup snapshot scope not qualified"
        );
        let users = store.member.startup_author_ids(config).await?;
        crate::db::telegram::refresh_startup_member_observations(
            bot,
            store.chat_id,
            users,
            |user, member| async move {
                // Native retains its stricter scoped returned-user validation.
                store
                    .member
                    .observe_ranked_member(user, &member, Utc::now(), config)
                    .await
            },
        )
        .await
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) async fn refresh_ranked_members(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<Bot>,
        chat: i64,
        users: anyhow::Result<Vec<i64>>,
        config: &Config,
    ) {
        if self.is_actual() {
            tracing::warn!("actual receipt owner does not admit generic ranked member refresh");
            return;
        }
        let Self::Native(store) = self else { return };
        let users = match users {
            Ok(users)
                if store.chat_id == chat
                    && config.chat_allows(chat, |c| c.ingest && c.stats)
                    && users.iter().all(|id| *id > 0) =>
            {
                users
            }
            Ok(_) => {
                tracing::warn!("native ranked refresh scope mismatch");
                return;
            }
            Err(err) => {
                tracing::warn!(%err, "failed to load ranked users for refresh");
                return;
            }
        };
        // Bounded network-only concurrency. Persist responses sequentially
        // in requested order, with actual response observation timestamps;
        // never share concurrent SQL writes or launch another batch on 429.
        const WIDTH: usize = 4;
        for chunk in users.chunks(WIDTH) {
            let fetch = |user: Option<&i64>| {
                let user = user.copied();
                async move {
                    let user = user?;
                    let result = crate::db::telegram::fetch_chat_member_snapshot(bot, chat, user)
                        .await
                        .map(|member| (member, Utc::now()));
                    Some((user, result))
                }
            };
            let (a, b, c, d) = tokio::join!(
                fetch(chunk.first()),
                fetch(chunk.get(1)),
                fetch(chunk.get(2)),
                fetch(chunk.get(3))
            );
            let mut rate_limited = false;
            for (user, result) in [a, b, c, d].into_iter().flatten() {
                let result = match result {
                    Ok((member, observed_at)) => {
                        store
                            .member
                            .observe_ranked_member(user, &member, observed_at, config)
                            .await
                    }
                    Err(err) => {
                        rate_limited |= matches!(
                            err.downcast_ref::<teloxide::RequestError>(),
                            Some(teloxide::RequestError::RetryAfter(_))
                        );
                        Err(err)
                    }
                };
                if let Err(err) = result {
                    tracing::debug!(%err,user_id=user,"failed to refresh ranked user from Telegram");
                }
            }
            if rate_limited {
                break;
            }
        }
    }
    /// One scoped report refresh. Bound network wait before entering the
    /// existing membership/profile observation transaction (no DB timeout
    /// while partially applying a response).
    #[cfg(feature = "turso-ops")]
    pub(crate) async fn refresh_personal_member(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<Bot>,
        chat: i64,
        user: i64,
        config: &Config,
        timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        let Self::Native(store) = self else {
            anyhow::bail!("native personal member refresh requires selected archive")
        };
        anyhow::ensure!(
            store.chat_id == chat && user > 0 && config.chat_allows(chat, |c| c.ingest && c.stats),
            "native personal refresh scope mismatch"
        );
        let member = tokio::time::timeout(
            timeout,
            crate::db::telegram::fetch_chat_member_snapshot(bot, chat, user),
        )
        .await
        .context("native personal member refresh deadline")??;
        store
            .member
            .observe_ranked_member(user, &member, Utc::now(), config)
            .await
    }
    pub(crate) async fn poll(
        &self,
        update: &Update,
        bot: i64,
        config: &Config,
    ) -> anyhow::Result<usize> {
        match self {
            Self::Postgres(pool) => {
                crate::db::polls::apply_update(pool, update, bot, |chat| {
                    managed_chat_allows(config, chat, |c| c.ingest)
                })
                .await
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => {
                anyhow::bail!("actual receipt owner requires observed held transaction")
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(store) => {
                anyhow::ensure!(bot == store.bot_id, "native poll bot scope mismatch");
                store.archive.apply_poll_update(update, bot, config).await
            }
        }
    }

    /// Reject unported branches *before* actual dispatcher routing can
    /// execute PG-only commands, callbacks, private gateways or sends.
    pub(crate) fn rejects_update(&self, _update: &Update) -> bool {
        match self {
            Self::Postgres(_) => false,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::Actual(_) => true,
            #[cfg(feature = "turso-ops")]
            Self::Native(_) => match &_update.kind {
                teloxide::types::UpdateKind::Message(msg) => {
                    msg.chat.is_private()
                        || msg
                            .text()
                            .or_else(|| msg.caption())
                            .is_some_and(|text| text.trim_start().starts_with('/'))
                }
                teloxide::types::UpdateKind::EditedMessage(msg) => msg.chat.is_private(),
                teloxide::types::UpdateKind::MessageReaction(_)
                | teloxide::types::UpdateKind::MessageReactionCount(_)
                | teloxide::types::UpdateKind::ChatMember(_)
                | teloxide::types::UpdateKind::Poll(_)
                | teloxide::types::UpdateKind::PollAnswer(_) => false,
                _ => true,
            },
        }
    }

    #[cfg(feature = "turso-ops")]
    pub(crate) async fn open_native(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        floors: NativeArchiveFloors,
        config: &Config,
    ) -> anyhow::Result<(Self, InboxStore)> {
        Self::open_native_mode(
            path,
            chat_id,
            bot_id,
            floors,
            config,
            NativeModeOptions {
                qr_floor: None,
                ask_stage: false,
                projection: None,
                personal: None,
            },
        )
        .await
    }

    /// Same archive handle for the explicit Ask-only fixture; retain other
    /// worker admission gates and do not enable QR side effects here.
    #[cfg(all(feature = "ask", feature = "turso-ops", feature = "search-turso"))]
    pub(crate) async fn open_native_ask(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        floors: NativeArchiveFloors,
        config: &Config,
    ) -> anyhow::Result<(Self, InboxStore)> {
        Self::open_native_mode(
            path,
            chat_id,
            bot_id,
            floors,
            config,
            NativeModeOptions {
                qr_floor: None,
                ask_stage: true,
                projection: None,
                personal: None,
            },
        )
        .await
    }

    /// Separate revision-effects stage, never selected by app startup. It
    /// requires the independently installed QR allocator floor, both exact
    /// derived tables and the existing archive-only worker/config admission.
    #[cfg(feature = "turso-ops")]
    pub(crate) async fn open_native_derived(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        floors: NativeArchiveFloors,
        config: &Config,
        qr_floor: i64,
    ) -> anyhow::Result<(Self, InboxStore)> {
        Self::open_native_mode(
            path,
            chat_id,
            bot_id,
            floors,
            config,
            NativeModeOptions {
                qr_floor: Some(qr_floor),
                ask_stage: false,
                projection: None,
                personal: None,
            },
        )
        .await
    }

    /// Common explicit projection composition, using one opened DB and
    /// the identical archive/derived/inbox repositories.
    #[cfg(feature = "turso-ops")]
    pub(crate) async fn open_native_projection(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        config: &Config,
        plan: crate::db::native_stage::NativeProjectionPlan,
    ) -> anyhow::Result<(Self, InboxStore)> {
        Self::open_native_mode(
            path,
            chat_id,
            bot_id,
            plan.archive,
            config,
            NativeModeOptions {
                qr_floor: plan.qr_revision_floor,
                ask_stage: false,
                projection: Some(plan),
                personal: None,
            },
        )
        .await
    }

    /// Separate qualified personal-report owner; never regular app startup.
    #[cfg(feature = "turso-ops")]
    pub(crate) async fn open_native_personal_projection(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        config: &Config,
        activation: crate::db::personal_words::Activation,
    ) -> anyhow::Result<(Self, InboxStore)> {
        anyhow::ensure!(
            activation.supports_user_reports() && activation.chat() == chat_id,
            "native personal report activation mismatch"
        );
        let plan = activation.base_plan()?;
        Self::open_native_mode(
            path,
            chat_id,
            bot_id,
            plan.archive,
            config,
            NativeModeOptions {
                qr_floor: plan.qr_revision_floor,
                ask_stage: false,
                projection: Some(plan),
                personal: Some(activation),
            },
        )
        .await
    }

    #[cfg(feature = "turso-ops")]
    async fn open_native_mode(
        path: &std::path::Path,
        chat_id: i64,
        bot_id: i64,
        floors: NativeArchiveFloors,
        config: &Config,
        options: NativeModeOptions,
    ) -> anyhow::Result<(Self, InboxStore)> {
        let NativeModeOptions {
            qr_floor,
            ask_stage,
            projection,
            personal,
        } = options;
        validate_stage_config(config, chat_id, ask_stage)?;
        anyhow::ensure!(
            projection.is_none_or(|plan| plan.rag.is_none()),
            "ordinary native stage cannot select RAG relation closure"
        );
        anyhow::ensure!(
            !ask_stage || projection.is_none(),
            "native Ask keeps its separately qualified selector"
        );
        anyhow::ensure!(bot_id > 0, "native archive requires verified bot identity");
        anyhow::ensure!(
            path.is_file(),
            "native archive staging file must be prepared and verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 native archive path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::open_native_database(
            db,
            (chat_id, bot_id),
            floors,
            qr_floor,
            projection,
            personal,
            #[cfg(all(test, feature = "search-turso"))]
            NativeReaderFixture {
                reader: None,
                embedding_profile: None,
                cursed_rag: None,
            },
        )
        .await
    }

    #[cfg(all(
        test,
        feature = "search-turso",
        feature = "turso-ops",
        feature = "voice"
    ))]
    pub(crate) async fn open_native_composed_reader(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        config: &Arc<Config>,
        chat_id: i64,
        bot_id: i64,
        embeddings: bool,
        mode: crate::db::personal_words::ComposedPersonalMode,
        clock: Arc<dyn Fn() -> chrono::DateTime<chrono::Utc> + Send + Sync>,
    ) -> anyhow::Result<(Self, InboxStore)> {
        let cursed = mode.cursed();
        validate_stage_config_for(config, chat_id, false, true, true, embeddings, cursed)?;
        if cursed {
            anyhow::ensure!(
                embeddings
                    && config.voice.send_full_file
                    && config.voice.asr_provider.eq_ignore_ascii_case("gemini")
                    && !config
                        .community
                        .moderation
                        .decision
                        .sticker_embeddings_enabled,
                "Cursed local owner requires exact manual Gemini/full-file and no sticker worker"
            );
        }
        let embedding_profile = if embeddings {
            Some(if cursed {
                crate::features::chat_retrieval::native_stage::NativeEmbeddingProfile::new_selected(
                    config, chat_id, true,
                )?
            } else {
                crate::features::chat_retrieval::native_stage::NativeEmbeddingProfile::new(
                    config, chat_id,
                )?
            })
        } else {
            None
        };
        crate::features::voice::staging::validate_composed_voice_config(config, chat_id)?;
        anyhow::ensure!(bot_id > 0, "native archive requires verified bot identity");
        let writer = reader.writer_binding(chat_id)?;
        let gate = writer.current_gate().await?;
        let activation = gate
            .personal_activation()
            .context("missing combined owner")?;
        anyhow::ensure!(
            activation.is_composed() && activation.supports_user_reports(),
            "combined owner lacks personal reporting"
        );
        let plan = activation.base_plan()?;
        anyhow::ensure!(
            plan.voice_epoch == crate::db::native_stage::NativeVoiceProjectionEpoch::DocumentV3
                && mode.valid_source(plan)
                && (cursed == plan.rag.is_some())
                && activation.supports_activity_days() == mode.activity_days()
                && activation.supports_reaction_totals() == mode.reaction_totals()
                && activation.supports_shared_lexical() == mode.shared_lexical()
                && activation.supports_unified_stats() == mode.unified_stats()
                && activation.supports_actor_index() == mode.actor_index()
                && plan.voice_queue_floor.is_some()
                && (!embeddings || plan.gemma_generation_floor.is_some()),
            "combined owner requires audited voice v3 and explicit Gemma2 generation for embeddings"
        );
        let cursed_rag = if cursed {
            let floors = plan.rag.context("missing Cursed local history floors")?;
            let repo = Arc::new(crate::features::memory::service::native_history::TursoHistoryRepository::from_revision_writer_with_clock(&writer, floors.parent, floors.history, move || clock()).await?);
            repo.require_selected_config(config)?;
            let profile = if mode.profile() {
                Some(Arc::new(
                    super::profile_refresh_native::AuditedProfileProbe::from_revision_writer(
                        &writer,
                    )
                    .await?,
                ))
            } else {
                None
            };
            Some(CursedRagBinding {
                config: config.clone(),
                repo,
                profile,
            })
        } else {
            None
        };
        Self::open_native_database(
            gate.database(),
            (chat_id, bot_id),
            plan.archive,
            plan.qr_revision_floor,
            Some(plan),
            Some(activation),
            NativeReaderFixture {
                reader: Some(reader),
                embedding_profile,
                cursed_rag,
            },
        )
        .await
    }

    #[cfg(feature = "turso-ops")]
    async fn open_native_database(
        db: turso::Database,
        (chat_id, bot_id): (i64, i64),
        floors: NativeArchiveFloors,
        qr_floor: Option<i64>,
        projection: Option<crate::db::native_stage::NativeProjectionPlan>,
        personal: Option<crate::db::personal_words::Activation>,
        #[cfg(all(test, feature = "search-turso"))] fixture: NativeReaderFixture<'_>,
    ) -> anyhow::Result<(Self, InboxStore)> {
        #[cfg(all(test, feature = "search-turso"))]
        let NativeReaderFixture {
            reader,
            embedding_profile,
            cursed_rag,
        } = fixture;
        if projection.is_some_and(|plan| plan.profile_observation_floor.is_some()) {
            #[cfg(all(test, feature = "search-turso"))]
            anyhow::ensure!(
                reader.is_some() && cursed_rag.as_ref().is_some_and(|b| b.profile.is_some()),
                "profile observation plan requires exact V9 selected queue owner"
            );
            #[cfg(not(all(test, feature = "search-turso")))]
            anyhow::bail!("profile observation plan has no qualified runtime selector");
        }
        let gemma_generation_floor = projection.and_then(|plan| plan.gemma_generation_floor);
        // URL evidence is an optional paired exact writable stage. Never
        // leave imported QR job/vector projections stale: these remain
        // disallowed until integrated revision/worker contracts are ready.
        {
            let conn = db.connect()?;
            if let Some(activation) = personal.as_ref() {
                anyhow::ensure!(
                    projection == Some(activation.base_plan()?) && activation.chat() == chat_id,
                    "native personal projection plan mismatch"
                );
                activation.validate(&conn).await?;
            } else if let Some(plan) = projection {
                plan.validate_relations(&conn).await?;
            }
            #[cfg(all(test, feature = "search-turso"))]
            let full_cursed = projection.is_some_and(|p| p.full_cursed_fixture());
            #[cfg(not(all(test, feature = "search-turso")))]
            let full_cursed = false;
            if full_cursed {
                #[cfg(all(test, feature = "search-turso"))]
                {
                    let gate = reader
                        .context("full synthetic owner requires current reader")?
                        .qualified_writer_gate(chat_id)
                        .await?;
                    let plan = gate.audited_shadow_plan_for_test()?;
                    anyhow::ensure!(
                        projection == Some(plan)
                            && personal
                                .as_ref()
                                .is_some_and(|a| a.base_plan().is_ok_and(|base| base == plan)),
                        "full synthetic owner plan mismatch"
                    );
                    plan.require_shadow_retention_profile(
                        &cursed_rag
                            .as_ref()
                            .context("missing full synthetic RAG binding")?
                            .config,
                        chat_id,
                    )?;
                    gate.require_writer_tables(
                        &conn,
                        &crate::db::native_stage::PASSIVE_HISTORICAL_TABLES,
                    )
                    .await?;
                    plan.validate_passive_historical_preservation(&conn).await?;
                    plan.validate_shadow_retention(&conn, false).await?;
                }
            } else if qr_floor.is_some() {
                crate::db::url_evidence::embedded::validate_archive_worker_mode(
                    &conn,
                    true,
                    false,
                    gemma_generation_floor.is_some(),
                )
                .await?;
            } else {
                crate::db::url_evidence::embedded::reject_unported_archive_dependencies(&conn)
                    .await?;
            }
            // Stage requires a complete prepared native fixture; do not
            // synthesize absent inbox/poll relations on a partial import.
            for (kind, name) in [
                ("table", "telegram_update_inbox"),
                ("index", "telegram_update_inbox_pending_idx"),
                ("table", "telegram_poll_answers"),
                ("table", "telegram_poll_inbox"),
                ("index", "telegram_poll_inbox_expiry"),
                ("table", "telegram_poll_option_events"),
            ] {
                let mut present = conn
                    .query(
                        "SELECT 1 FROM sqlite_schema WHERE type=? AND name=?",
                        (kind, name),
                    )
                    .await?;
                anyhow::ensure!(
                    present.next().await?.is_some(),
                    "missing required staged native relation: {name}"
                );
            }
            let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='telegram_update_inbox' LIMIT 1",()).await?;
            anyhow::ensure!(
                triggers.next().await?.is_none(),
                "unexpected staged inbox trigger"
            );
        }
        let (archive, reaction, member) = {
            #[cfg(all(test, feature = "search-turso"))]
            let composed = if let Some(reader) = reader {
                let writer = reader.writer_binding(chat_id)?;
                let reaction =
                    TursoReactionRepository::from_revision_writer(&writer, floors.reaction).await?;
                let member =
                    TursoMembershipRepository::from_revision_writer(&writer, floors.member).await?;
                let archive = if projection.is_some_and(|p| p.full_cursed_fixture()) {
                    TursoArchiveRepository::from_revision_writer_with_shadow_retention_for_test(
                        &writer,
                        &cursed_rag
                            .as_ref()
                            .context("missing full synthetic RAG binding")?
                            .config,
                    )
                    .await?
                } else {
                    TursoArchiveRepository::from_revision_writer_with_gemma2_worker(
                        &writer,
                        floors.message,
                        floors.edit,
                        qr_floor.context("combined owner requires QR floor")?,
                        gemma_generation_floor
                            .context("combined owner requires generation floor")?,
                    )
                    .await?
                };
                Some((archive, reaction, member))
            } else {
                None
            };
            #[cfg(not(all(test, feature = "search-turso")))]
            let composed: Option<(
                TursoArchiveRepository,
                TursoReactionRepository,
                TursoMembershipRepository,
            )> = None;
            if let Some(repos) = composed {
                repos
            } else {
                let reaction =
                    TursoReactionRepository::from_database(db.clone(), chat_id, floors.reaction)
                        .await?;
                let member =
                    TursoMembershipRepository::from_database(db.clone(), chat_id, floors.member)
                        .await?;
                let archive = if let Some(activation) = personal {
                    TursoArchiveRepository::from_database_with_personal_words(
                        db.clone(),
                        chat_id,
                        floors.message,
                        floors.edit,
                        qr_floor.context("personal reports require QR floor")?,
                        gemma_generation_floor
                            .context("personal reports require generation floor")?,
                        activation,
                    )
                    .await?
                } else if let Some(generation_floor) = gemma_generation_floor {
                    let qr_floor = qr_floor.context("Gemma2 v2 revision requires QR floor")?;
                    // Same verified generation-aware repository; this selector only
                    // exposes archive revision/voice, not a provider worker.
                    TursoArchiveRepository::from_database_with_gemma2_worker(
                        db.clone(),
                        chat_id,
                        floors.message,
                        floors.edit,
                        qr_floor,
                        generation_floor,
                    )
                    .await?
                } else if let Some(qr_floor) = qr_floor {
                    TursoArchiveRepository::from_database_with_derived(
                        db.clone(),
                        chat_id,
                        floors.message,
                        floors.edit,
                        qr_floor,
                    )
                    .await?
                } else {
                    TursoArchiveRepository::from_database(
                        db.clone(),
                        chat_id,
                        floors.message,
                        floors.edit,
                    )
                    .await?
                };
                (archive, reaction, member)
            }
        };
        let inbox = crate::db::inbox::TursoInbox::from_database(db.clone()).await?;
        let store = NativeArchiveIngress {
            db,
            chat_id,
            bot_id,
            inbox,
            archive,
            reaction,
            member,
            #[cfg(all(test, feature = "search-turso"))]
            search_revision: if let Some(reader) = reader {
                Some(reader.qualified_writer_gate(chat_id).await?)
            } else {
                None
            },
            #[cfg(all(test, feature = "search-turso"))]
            embedding_profile,
            #[cfg(all(test, feature = "search-turso"))]
            cursed_rag,
            gate: Arc::new(tokio::sync::Mutex::new(())),
        };
        let archive = Self::Native(Arc::new(store));
        let inbox = archive.bound_inbox();
        Ok((archive, inbox))
    }
}
#[cfg(feature = "turso-ops")]
use anyhow::Context;

#[cfg(feature = "turso-ops")]
impl NativeArchiveIngress {
    fn admit_edited_message(&self, msg: &Message, config: &Config) -> anyhow::Result<()> {
        self.admit_message(msg, config)?;
        // Missing edit_date cannot order derived QR/vector revisions.
        anyhow::ensure!(
            !self.archive.supports_derived_revisions() || msg.edit_date().is_some(),
            "unversioned edited message outside native derived revision contract"
        );
        Ok(())
    }

    fn admit_message(&self, msg: &Message, config: &Config) -> anyhow::Result<()> {
        self.admit_message_shape(msg, config, false)
    }

    fn admit_message_shape(
        &self,
        msg: &Message,
        config: &Config,
        voice_route: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            msg.chat.id.0 == self.chat_id
                && !msg.chat.is_private()
                && config.chat_allows(self.chat_id, |c| c.ingest),
            "native archive message outside ingest scope"
        );
        // Only explicitly qualified shapes are admitted. The voice binding
        // is separate from the archive and derived-photo selectors.
        let supported = if voice_route {
            msg.voice().is_some() || msg.audio().is_some() || msg.video_note().is_some()
        } else {
            msg.text().is_some()
                || msg.poll().is_some()
                || (self.archive.supports_derived_revisions() && msg.photo().is_some())
                || matches!(
                    msg.kind,
                    teloxide::types::MessageKind::PollOptionAdded(_)
                        | teloxide::types::MessageKind::PollOptionDeleted(_)
                )
        };
        anyhow::ensure!(
            supported
                && (self.archive.supports_url_evidence()
                    || crate::telegram::url_targets::extract_message_evidence(msg).is_empty()),
            "unsupported native staged message projection/URL evidence"
        );
        Ok(())
    }
}

#[cfg(feature = "turso-ops")]
fn validate_stage_config(config: &Config, chat_id: i64, ask_stage: bool) -> anyhow::Result<()> {
    validate_stage_config_for(config, chat_id, ask_stage, false, false, false, false)
}

#[cfg(feature = "turso-ops")]
fn validate_stage_config_for(
    config: &Config,
    chat_id: i64,
    ask_stage: bool,
    stats: bool,
    voice: bool,
    embeddings: bool,
    cursed: bool,
) -> anyhow::Result<()> {
    let chat = config
        .chat_by_id(chat_id)
        .context("native archive staging chat not configured")?;
    let chat = chat.config;
    anyhow::ensure!(
        config.managed_chat_ids().count() == 1 && chat.ingest,
        "native archive stage requires exactly one ingest-enabled managed chat"
    );
    anyhow::ensure!(
        !chat.moderation
            && !chat.manual_moderation
            && chat.stats == stats
            && chat.voice == voice
            && chat.ask == ask_stage
            && !chat.reports
            && !chat.review_destination
            && !chat.delete_join_leave_messages
            && !chat.ephemeral_command_replies
            && chat.welcome_message.is_none()
            && chat.farewell_message.is_none(),
        "native archive staging does not support configured chat side effects/commands"
    );
    let community = &config.community;
    anyhow::ensure!(
        !config.new_user_audit_enabled
            && !config.avatar_embeddings_enabled
            && config.chat_retrieval_embeddings_enabled == embeddings
            && config.chat_retrieval_shadow_enabled == cursed
            && config.chat_retrieval_evidence_enabled == cursed
            && !config.flood_shadow_enabled
            && config.ask_enabled == ask_stage
            && config.rag_enabled == cursed
            && !config.search_enabled
            && !config.youtube_subtitles_enabled
            && !config.send_owner_preview
            && config.voice.enabled == voice
            && (voice || !config.voice.auto_transcribe)
            && !config.voice.asr_shadow_enabled
            && community.voice.enabled == voice
            && !community.voice.private_enabled
            && !community.first_comment.enabled
            && community.ask.enabled == ask_stage
            && !community.ask.gateway.private_messages_enabled
            && (ask_stage || !community.ask.gateway.mention_enabled)
            && !community.ask.gateway.reply_to_bot_enabled
            && !community.manual_moderation.enabled
            && !community.moderation.enabled
            && !community.moderation.decision.enabled
            && matches!(
                community.moderation.local_cascade.mode,
                crate::config_file::LocalCascadeMode::Disabled
            )
            && !community.moderation.cas_enabled
            && !community.moderation.enforce_enabled
            && !community.moderation.captcha_enabled
            && !community.moderation.linear_spam_enabled
            && !community.moderation.embedding_spam_enabled
            && !community.moderation.reputation_enabled
            && !community.moderation.qr_evidence_enabled
            && !community.moderation.url_feed_enabled
            && !community.spam_reputation.enabled
            && !community.public_mcp.enabled,
        "native archive staging does not support configured runtime side effects"
    );
    Ok(())
}
