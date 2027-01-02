//! Explicit single-route staged native statistics: current same-handle
//! lexical query and independent typed outbound intent. No app startup or
//! production migration installs this table or enables this stage.
use super::{
    receipt_validation::{
        ERROR_ADDRESS_MISSING, ERROR_REJECTED, ERROR_RETRY_EXHAUSTED, ERROR_UNKNOWN, StatsKeyFacts,
        check_intent_key, command_digest, text_digest, validate_intent_state, verify_payload_facts,
    },
    repo::{TopMessage, TopWordUserRow},
    turso::{
        ranked_message_users_current, ranked_period_window_at, top_word_users_current,
        top_word_users_template_current,
    },
    types::RankingLookback,
};
use crate::{
    db::{
        inbox::{InboxStore, MAX_INBOX_ATTEMPTS, TursoInbox},
        native_stage::NativeProjectionPlan,
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::lexical_profile::{PgLexicalObservation, PgLexicalProfile},
    state::AppState,
    telegram::commands::Command,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use std::{path::Path, sync::Arc};
use teloxide::types::Message;
use turso::{Connection, transaction::TransactionBehavior};

#[path = "native_topword_pages.rs"]
mod pages;
pub(crate) use pages::{BATCH_DDL, PAGE_DDL, PageClaim, PageFinish};

pub(crate) const INTENT_DDL: &str = include_str!("native_topword_schema.sql");

pub(crate) struct NativeTopWordStage {
    db: turso::Database,
    archive: crate::db::telegram::ingress_store::ArchiveIngressStore,
    inbox: Arc<TursoInbox>,
    plan: NativeProjectionPlan,
    chat: i64,
    bot: i64,
    profile: PgLexicalProfile,
    personal: Option<crate::db::personal_words::Activation>,
    #[cfg(all(test, feature = "search-turso"))]
    search_revision: Option<Arc<crate::features::search_turso::native_revision::RevisionGate>>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}
#[derive(Clone, Debug)]
pub(crate) struct Key {
    bot: i64,
    update: i64,
    chat: i64,
    message: i32,
    actor: i64,
    digest: String,
    personal: bool,
    ping: bool,
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    owner: Option<OwnedStatsStage>,
}
impl Key {
    pub(crate) fn receipt_facts(&self) -> StatsKeyFacts<'_> {
        StatsKeyFacts {
            bot: self.bot,
            update: self.update,
            chat: self.chat,
            message: self.message,
            actor: self.actor,
            digest: &self.digest,
            personal: self.personal,
            ping: self.ping,
        }
    }
}
#[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
#[derive(Clone)]
struct OwnedStatsStage(
    Arc<crate::db::inbox::TextClaimStage>,
    bool,
    serde_json::Value,
);
#[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
impl std::fmt::Debug for OwnedStatsStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SelectedStatsOwner")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Admission {
    Ready,
    Deferred,
    Terminal,
}
/// Same conservative receipt vocabulary as the Ask gateway and reported
/// delivery fences; this key is the update-inbox identity, not an Ask run,
/// preview/fallback ledger or report recipient. Known flood rejection can
/// retry after its deadline; uncertain and addressless receipts never do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Receipt {
    Confirmed(i32),
    AcceptedUnaddressable,
    Unknown,
    Rejected,
    RetryAfter(i64),
}

impl AppState {
    /// Existing selected archive projection with one additional exact
    /// local typed-intent relation. The caller must expressly prepare the
    /// file and provide actual source-compatible lexical evidence. Only
    /// stats bit is masked during archive binding; no other flag is erased.
    #[allow(dead_code)] // Explicit staged fixture entry, never app startup.
    pub(crate) async fn with_staged_native_topword(
        self,
        path: &Path,
        chat: i64,
        plan: NativeProjectionPlan,
        observation: PgLexicalObservation<'_>,
    ) -> Result<Self> {
        self.with_staged_native_topword_at(path, chat, plan, observation, Utc::now)
            .await
    }
    pub(crate) async fn with_staged_native_topword_at(
        mut self,
        path: &Path,
        chat: i64,
        plan: NativeProjectionPlan,
        observation: PgLexicalObservation<'_>,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            plan.topword_reply_intents
                && !self.archive_ingress.is_native()
                && self.native_topword.is_none(),
            "native topword requires new exact staged intent layout"
        );
        ensure!(
            self.config.managed_chat_ids().count() == 1
                && self.config.chat_allows(chat, |c| c.ingest
                    && c.stats
                    && !c.ephemeral_command_replies),
            "native topword requires one public ingest+stats scope without ephemeral replies"
        );
        let profile = PgLexicalProfile::verify(observation).map_err(anyhow::Error::msg)?;
        let original = Arc::clone(&self.config);
        let masked = Arc::make_mut(&mut self.config);
        let key = masked.chat_by_id(chat).context("missing topword chat")?.key;
        masked
            .community
            .chats
            .get_mut(&key)
            .context("missing topword config")?
            .stats = false;
        let clock = Arc::new(clock);
        let voice_clock = clock.clone();
        let mut state = self
            .with_staged_native_projection_with_clock(path, chat, plan, move || voice_clock())
            .await?;
        let db = state
            .native_archive_database()
            .context("missing selected topword handle")?;
        let InboxStore::Turso(inbox) = &state.inbox else {
            anyhow::bail!("native topword inbox not bound")
        };
        let inbox = inbox.clone();
        let bot = state
            .archive_bot_id
            .context("verified topword bot identity missing")?;
        let stage = NativeTopWordStage {
            db,
            archive: state.archive_ingress.clone(),
            inbox,
            plan,
            chat,
            bot,
            profile,
            personal: None,
            #[cfg(all(test, feature = "search-turso"))]
            search_revision: None,
            clock,
        };
        let conn = stage.connect().await?;
        stage.validate_projection(&conn).await?;
        stage.validate_intents(&conn).await?;
        if plan.stats_reply_pages {
            stage.validate_page_batches(&conn).await?;
        }
        drop(conn);
        state.config = original;
        state.native_topword = Some(Arc::new(stage));
        Ok(state)
    }
    /// Explicit isolated user-statistics selector. Only this selector gets
    /// the stable-order aggregate and the existing single-report receipt
    /// ledger. Other configured domains are refused by archive admission;
    /// no production flags are silently erased here.
    #[cfg(test)]
    pub(crate) async fn with_staged_native_personal_reports_at(
        mut self,
        path: &Path,
        chat: i64,
        activation: crate::db::personal_words::Activation,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            activation.supports_user_reports()
                && activation.chat() == chat
                && !self.archive_ingress.is_native()
                && self.native_topword.is_none(),
            "native personal reports require fresh explicit activation"
        );
        ensure!(
            self.config.managed_chat_ids().count() == 1
                && self.config.chat_allows(chat, |c| c.ingest
                    && c.stats
                    && !c.ephemeral_command_replies),
            "native personal reports require one public ingest/stats chat"
        );
        let original = Arc::clone(&self.config);
        let masked = Arc::make_mut(&mut self.config);
        let key = masked
            .chat_by_id(chat)
            .context("missing personal stats chat")?
            .key;
        masked
            .community
            .chats
            .get_mut(&key)
            .context("missing personal stats config")?
            .stats = false;
        let mut state = self
            .with_staged_personal_archive_mode(path, chat, activation.clone())
            .await?;
        state.config = original;
        state
            .bind_selected_personal_reports(
                chat,
                activation,
                clock,
                #[cfg(all(test, feature = "search-turso"))]
                None,
            )
            .await
    }

    /// One actual staged dispatcher owner, with original config admitted (no
    /// stats/voice bit masking), explicitly scoped manual voice v3 and statistics.
    /// A separately refreshed local MCP reader may share this owner. The
    /// normal public listener and embeddings/RAG/moderation stay refused.
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_composed_reports_voice_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            false,
            clock,
            crate::db::personal_words::ComposedPersonalMode::WordsV1,
        )
        .await
    }

    /// Separate exact manual voice+stats+Gemma2 local worker profile. The
    /// old combined selector still refuses configured embedding side effects.
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_composed_reports_voice_embeddings_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::WordsV1,
        )
        .await
    }

    /// The activity-days owner is a separate explicit selection; an older
    /// words-only witness cannot silently obtain the new report program.
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_composed_activity_reports_voice_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            false,
            clock,
            crate::db::personal_words::ComposedPersonalMode::ActivityV2,
        )
        .await
    }

    /// Distinct opt-in V5; previous V3/V4 selectors may not bind this program.
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    #[allow(dead_code)] // actual witness/writer qualification precedes dispatcher gate
    pub(crate) async fn with_staged_native_composed_reaction_reports_voice_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            false,
            clock,
            crate::db::personal_words::ComposedPersonalMode::ReactionV3,
        )
        .await
    }

    /// One explicitly qualified local owner: reaction/activity stats, manual
    /// voice, Gemma and RAG. The ordinary startup/public listener stays refused.
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_local_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedLocalV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_profile_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedProfileV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_lexical_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedLexicalV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_durable_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressDurableV1,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_mixed_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressMixedV1,
        )
        .await
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_edit_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressEditV1,
        )
        .await
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_voice_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressVoiceV1,
        )
        .await
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn with_staged_native_cursed_unified_ingress_stats_at(
        self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_staged_native_composed_reports_voice_selection(
            reader,
            chat,
            true,
            clock,
            crate::db::personal_words::ComposedPersonalMode::CursedUnifiedIngressStatsV1,
        )
        .await
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    async fn with_staged_native_composed_reports_voice_selection(
        mut self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat: i64,
        embeddings: bool,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
        mode: crate::db::personal_words::ComposedPersonalMode,
    ) -> Result<Self> {
        ensure!(
            !self.archive_ingress.is_native()
                && self.native_topword.is_none()
                && self.native_voice.is_none()
                && self.health_archive.is_none(),
            "combined owner requires fresh state"
        );
        #[cfg(feature = "ask")]
        ensure!(
            self.native_ask.is_none(),
            "combined owner excludes Ask stage"
        );
        #[cfg(feature = "spam-sync")]
        ensure!(
            self.spam_reputation.is_none(),
            "combined owner excludes live reputation store"
        );
        let bot = self
            .archive_bot_id
            .context("verified combined bot identity missing")?;
        let gate = reader.qualified_writer_gate(chat).await?;
        let activation = gate
            .personal_activation()
            .context("missing combined owner")?;
        ensure!(
            activation.is_composed()
                && activation.supports_user_reports()
                && activation.supports_activity_days() == mode.activity_days()
                && activation.supports_reaction_totals() == mode.reaction_totals()
                && activation.supports_shared_lexical() == mode.shared_lexical()
                && activation.supports_unified_stats() == mode.unified_stats()
                && activation.supports_actor_index() == mode.actor_index()
                && mode.valid_source(activation.base_plan()?)
                && (activation.base_plan()?.rag.is_none() || mode.cursed()),
            "combined personal report owner/program required"
        );
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = Arc::new(clock);
        let (archive, _) =
            crate::db::telegram::ingress_store::ArchiveIngressStore::open_native_composed_reader(
                reader,
                &self.config,
                chat,
                bot,
                embeddings,
                mode,
                clock.clone(),
            )
            .await?;
        self.replace_bound_repositories(archive)?;
        let voice_clock = clock.clone();
        self.bind_staged_composed_voice(reader, chat, move || voice_clock())
            .await?;
        self.bind_selected_personal_reports(chat, activation, move || clock(), Some(gate))
            .await
    }

    #[cfg(test)]
    async fn bind_selected_personal_reports(
        mut self,
        chat: i64,
        activation: crate::db::personal_words::Activation,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
        #[cfg(all(test, feature = "search-turso"))] search_revision: Option<
            Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> Result<Self> {
        let plan = activation.base_plan()?;
        let profile = activation.lexical_profile();
        let db = self
            .native_archive_database()
            .context("missing selected personal archive handle")?;
        let InboxStore::Turso(inbox) = &self.inbox else {
            anyhow::bail!("native personal inbox not bound")
        };
        let stage = NativeTopWordStage {
            db,
            archive: self.archive_ingress.clone(),
            inbox: inbox.clone(),
            plan,
            chat,
            bot: self
                .archive_bot_id
                .context("verified personal bot identity missing")?,
            profile,
            personal: Some(activation),
            #[cfg(all(test, feature = "search-turso"))]
            search_revision,
            clock: Arc::new(clock),
        };
        let conn = stage.connect().await?;
        stage.validate_projection(&conn).await?;
        stage.validate_intents(&conn).await?;
        if stage.supports_stats_pages() {
            stage.validate_page_batches(&conn).await?;
        }
        drop(conn);
        self.native_topword = Some(Arc::new(stage));
        Ok(self)
    }
}
impl NativeTopWordStage {
    pub(crate) fn supports_personal_reports(&self) -> bool {
        self.personal.is_some()
    }
    fn supports_unified_stats(&self) -> bool {
        self.personal
            .as_ref()
            .is_some_and(|a| a.supports_unified_stats())
    }
    fn supports_stats_pages(&self) -> bool {
        self.plan.stats_reply_pages || self.supports_unified_stats()
    }
    async fn validate_projection(&self, conn: &Connection) -> Result<()> {
        if let Some(activation) = &self.personal {
            activation.validate(conn).await?;
        } else {
            self.plan.validate_relations(conn).await?;
        }
        #[cfg(all(test, feature = "search-turso"))]
        if let Some(gate) = &self.search_revision {
            gate.require_live_owner_snapshot(conn).await?;
        }
        Ok(())
    }
    async fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("native FK mode absent")?
                .get::<i64>(0)?
                == 1,
            "native topword requires FK enforcement"
        );
        drop(rows);
        Ok(conn)
    }
    async fn validate_intents(&self, conn: &Connection) -> Result<()> {
        let mut fk = conn
            .query("PRAGMA foreign_key_check(native_topword_reply_intents)", ())
            .await?;
        ensure!(
            fk.next().await?.is_none(),
            "native topword intent has missing source inbox"
        );
        drop(fk);
        let mut rows=conn.query("SELECT i.bot_id,i.update_id,i.chat_id,i.message_id,i.requester_user_id,i.request_sha256,i.state,i.attempts,i.next_attempt_at,i.started_at,i.completed_at,u.status,u.payload FROM native_topword_reply_intents i JOIN telegram_update_inbox u USING(bot_id,update_id)",()).await?;
        while let Some(r) = rows.next().await? {
            let mut key = Key {
                bot: r.get(0)?,
                update: r.get(1)?,
                chat: r.get(2)?,
                message: i32::try_from(r.get::<i64>(3)?)?,
                actor: r.get(4)?,
                digest: r.get(5)?,
                personal: self.supports_personal_reports(),
                ping: false,
                #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
                owner: None,
            };
            ensure!(
                key.chat == self.chat && key.bot == self.bot,
                "imported native topword intent outside selected scope"
            );
            let state = r.get::<String>(6)?;
            let attempts = r.get::<i64>(7)?;
            let inbox = r.get::<String>(11)?;
            validate_intent_state(
                &state,
                attempts,
                &inbox,
                &r.get::<String>(8)?,
                r.get::<Option<String>>(9)?.as_deref(),
                r.get::<Option<String>>(10)?.as_deref(),
            )?;
            let payload = r.get::<String>(12)?;
            if let Err(err) = verify_payload(&payload, &key) {
                // Older owners do not accept a newly admitted ping digest.
                // V9 retains the same receipt state/DDL, with an explicit
                // domain-separated command identity including its topic.
                if self.plan.profile_observation_floor.is_none() {
                    return Err(err);
                }
                key.ping = true;
                verify_payload(&payload, &key)?;
            }
        }
        Ok(())
    }
    pub(crate) async fn verify_pending(&self, key: &Key) -> Result<()> {
        let c = self.connect().await?;
        self.require_stats_ownership(&c, key).await?;
        pending_inbox(&c, key).await
    }
    pub(crate) fn key(
        &self,
        state: &AppState,
        msg: &Message,
        cmd: &Command,
        update: i64,
    ) -> Result<Key> {
        state
            .archive_ingress
            .check_binding(&state.inbox, state.archive_bot_id)?;
        state.archive_ingress.check_staged_profile(&state.config)?;
        ensure!(
            matches!(&state.inbox,InboxStore::Turso(i) if Arc::ptr_eq(i,&self.inbox))
                && state.archive_bot_id == Some(self.bot),
            "native topword same-handle identity mismatch"
        );
        ensure!(
            msg.chat.id.0 == self.chat
                && !msg.chat.is_private()
                && msg.id.0 > 0
                && update >= 0
                && msg.ephemeral_message_id.is_none()
                && !msg.is_automatic_forward()
                && state.config.managed_chat_ids().count() == 1
                && state.config.chat_allows(self.chat, |c| c.ingest
                    && c.stats
                    && !c.ephemeral_command_replies),
            "native topword actor scope denied"
        );
        #[cfg(all(test, feature = "ask", feature = "search-turso"))]
        let ping_allowed = if let Command::Ping(args) = cmd {
            crate::telegram::ping::require_durable_selected_ping(state, msg, args)?;
            true
        } else {
            false
        };
        #[cfg(not(all(test, feature = "ask", feature = "search-turso")))]
        let ping_allowed = false;
        let group_route = matches!(cmd,Command::TopWord(a) if !a.output.ephemeral)
            || matches!(cmd,Command::TopMsg(a) if !a.invalid && !a.output.ephemeral)
            || matches!(cmd,Command::BottomMsg(a) if !a.ephemeral)
            || matches!(cmd,Command::TopReact(a) if !a.ephemeral && (a.render==anatase_commands::StatsRender::Rich || self.supports_stats_pages()))
            || matches!(cmd,Command::StatsDay(a)|Command::StatsWeek(a)|Command::StatsMonth(a) if !a.ephemeral)
            || matches!(cmd,Command::Status(a) if !a.output.ephemeral);
        let route_allowed = if self.supports_personal_reports() {
            matches!(cmd,Command::Me(a)|Command::UserStats(a)|Command::UserStatus(a) if !a.ephemeral)
                // Only the distinct shared lexical V10 test owner qualifies
                // TopWord alongside personal reports. All existing scope,
                // human actor, public audience and receipt fences remain.
                || (self.personal.as_ref().is_some_and(|a|a.supports_shared_lexical())
                    && matches!(cmd,Command::TopWord(a) if !a.output.ephemeral))
                || (self
                    .personal
                    .as_ref()
                    .is_some_and(|activation| activation.supports_reaction_totals())
                    && (matches!(cmd,Command::TopMsg(a) if !a.invalid && !a.output.ephemeral && a.lookback.is_none())
                        || matches!(cmd,Command::BottomMsg(a) if !a.ephemeral)))
                || (self.supports_unified_stats() && group_route)
        } else {
            group_route
        };
        ensure!(
            route_allowed || ping_allowed,
            "unqualified public statistics or selected health route"
        );
        ensure!(
            !self.supports_personal_reports() || msg.sender_chat.is_none(),
            "native personal reports require actual human sender"
        );
        let actor = msg
            .from
            .as_ref()
            .filter(|u| !u.is_bot)
            .and_then(|u| i64::try_from(u.id.0).ok())
            .filter(|id| *id > 0)
            .context("native topword human actor required")?;
        let personal = self.supports_personal_reports();
        let digest = command_digest(msg, personal, ping_allowed)?;
        Ok(Key {
            bot: self.bot,
            update,
            chat: self.chat,
            message: msg.id.0,
            actor,
            digest,
            personal,
            ping: ping_allowed,
            #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
            owner: None,
        })
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) fn bind_v12_stats_key(
        &self,
        mut key: Key,
        stage: &Arc<crate::db::inbox::TextClaimStage>,
        update: &teloxide::types::Update,
    ) -> Result<Key> {
        ensure!(
            self.plan.ingress_receipt_v12
                && !key.ping
                && key.owner.is_none()
                && stage.is_selected_mixed_v12()
                && stage.same_binding(&self.inbox, self.bot, self.chat)
                && key.bot == self.bot
                && key.chat == self.chat,
            "selected stats owner mismatch"
        );
        verify_payload(&serde_json::to_string(update)?, &key)?;
        key.owner = Some(OwnedStatsStage(
            stage.clone(),
            false,
            serde_json::to_value(update)?,
        ));
        Ok(key)
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) fn v12_terminal_rollback_key(mut key: Key) -> Result<Key> {
        let owner = key
            .owner
            .as_mut()
            .context("missing v12 owner for rollback probe")?;
        owner.1 = true;
        Ok(key)
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) fn require_v12_stats_key(
        &self,
        key: &Key,
        stage: &crate::db::inbox::TextClaimStage,
        update: &teloxide::types::Update,
    ) -> Result<()> {
        ensure!(
            self.plan.ingress_receipt_v12
                && stage.same_binding(&self.inbox, self.bot, self.chat)
                && key
                    .owner
                    .as_ref()
                    .is_some_and(|owner| std::ptr::eq(owner.0.as_ref(), stage))
                && !key.ping
                && key.bot == self.bot
                && key.chat == self.chat,
            "unbound stats key"
        );
        ensure!(
            key.owner
                .as_ref()
                .is_some_and(|o| serde_json::to_value(update).is_ok_and(|v| v == o.2)),
            "bound canonical update mismatch"
        );
        verify_payload(&serde_json::to_string(update)?, key)
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn validate_v12_stats_fixture(
        &self,
        conn: &Connection,
        stage: &crate::db::inbox::TextClaimStage,
    ) -> Result<()> {
        ensure!(
            self.plan.ingress_receipt_v12
                && stage.is_selected_mixed_v12()
                && stage.same_binding(&self.inbox, self.bot, self.chat),
            "stats checkpoint owner mismatch"
        );
        self.validate_projection(conn).await?;
        self.validate_intents(conn).await?;
        self.validate_page_batches(conn).await?;
        Ok(())
    }
    // Old callers remain unchanged unless they explicitly chose private V12.
    async fn require_stats_ownership(&self, tx: &Connection, key: &Key) -> Result<()> {
        #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
        if self.plan.ingress_receipt_v12 {
            let owner = key
                .owner
                .as_ref()
                .context("V12 stats key requires exclusive owner")?;
            ensure!(
                owner.0.same_binding(&self.inbox, self.bot, self.chat) && !key.ping,
                "V12 stats owner/key mismatch"
            );
            return owner
                .0
                .require_delegated_stats(tx, key.bot, key.update, key.chat)
                .await;
        } else {
            ensure!(key.owner.is_none(), "old stats stage refuses V12 owner key");
        }
        #[cfg(all(
            test,
            not(all(feature = "search-turso", feature = "voice", feature = "ask"))
        ))]
        ensure!(
            !self.plan.ingress_receipt_v12,
            "V12 owner not compiled for selected features"
        );
        let _ = (tx, key);
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn prepare_v12_initial_in_tx(&self, tx: &Connection, key: &Key) -> Result<()> {
        self.require_stats_ownership(tx, key).await?;
        self.validate_projection(tx).await?;
        pending_inbox(tx, key).await?;
        ensure!(
            self.insert_prepared(tx, key, &canonical_timestamp((self.clock)()))
                .await?
                == 1,
            "stats intent already existed"
        );
        let (state, attempt, _) = self.check_key(tx, key).await?;
        ensure!(
            state == "prepared" && attempt == 0,
            "unexpected initial stats intent"
        );
        Ok(())
    }
    /// Same owner, one read transaction after bounded report-specific
    /// Telegram observation. Never open the immutable shadow/meta API here.
    pub(crate) async fn user_report(
        &self,
        chat: i64,
        target: Option<&str>,
        fallback: Option<i64>,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        config: &crate::config::Config,
        metrics: super::service::UserMetrics,
    ) -> Result<Option<super::types::UserStatsReportData>> {
        use super::{
            service::{
                USER_TOP_WORDS_LIMIT, UserReportFacts, assemble_user_report,
                needs_post_comment_fallback,
            },
            stop_words::USER_TOP_WORD_STOP_WORDS,
            turso::{
                resolve_user_id_current, user_activity_current, user_activity_from_day_totals,
                user_detail_facts_current, user_has_scope, user_post_comments_current,
            },
            types::PersonalWordOrder,
        };
        use teloxide::payloads::GetUserProfilePhotosSetters;
        use teloxide::prelude::Requester;
        use teloxide::types::{ChatId, UserId};
        let activation = self
            .personal
            .as_ref()
            .context("native personal report activation absent")?;
        ensure!(
            chat == self.chat
                && config.chat_allows(chat, |c| c.ingest
                    && c.stats
                    && !c.ephemeral_command_replies),
            "native personal report scope denied"
        );
        // Corrective v3 does not qualify the manual-moderation read domain;
        // the archive selector already rejects configured moderation effects.
        ensure!(
            !metrics.moderation && !metrics.comments,
            "native personal live moderation/comment domain unavailable"
        );
        let as_of = (self.clock)();
        let refresh = crate::engine::user_stats_refresh_target(target, fallback);
        let (user, scoped) = {
            let mut conn = self.connect().await?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .await?;
            self.validate_projection(&tx).await?;
            let Some(user) = resolve_user_id_current(&tx, chat, target, fallback, as_of).await?
            else {
                tx.commit().await?;
                return Ok(None);
            };
            ensure!(
                user > 0,
                "native personal report requires positive user identity"
            );
            let scoped = user_has_scope(&tx, chat, user).await?;
            tx.commit().await?;
            (user, scoped)
        };
        // As PG, explicit aliases never refresh an unrelated sender or
        // reply. A direct unobserved global user may not leak a live profile
        // into the scoped report. Only facts this renderer needs are fetched
        // here; no unqualified full-profile/alias/personal-channel stamp.
        let (chat_detail, photos) = if scoped && refresh == Some(user) {
            const WAIT: std::time::Duration = std::time::Duration::from_secs(3);
            let user_id = UserId(u64::try_from(user)?);
            let (member, chat, photos) = tokio::join!(
                self.archive
                    .refresh_personal_member(bot, chat, user, config, WAIT),
                tokio::time::timeout(WAIT, async { bot.inner().get_chat(ChatId(user)).await }),
                tokio::time::timeout(WAIT, async {
                    bot.inner().get_user_profile_photos(user_id).limit(1).await
                }),
            );
            if let Err(err) = member {
                tracing::debug!(%err,"native personal member observation failed");
            }
            let chat = chat
                .ok()
                .and_then(|value| value.ok())
                .filter(|info| info.id.0 == user && info.is_private());
            let photos = photos.ok().and_then(|value| value.ok());
            (chat, photos)
        } else {
            (None, None)
        };
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.validate_projection(&tx).await?;
        ensure!(
            resolve_user_id_current(&tx, chat, target, fallback, as_of).await? == Some(user),
            "native personal target changed during observation"
        );
        // Recheck the scoped relationship after I/O. Use the same scoped
        // report detail, historical activity, token aggregate and comment
        // snapshot in this one read transaction.
        let mut details = user_detail_facts_current(&tx, chat, user, as_of, false, false).await?;
        if let Some(profile) = details.profile.as_mut() {
            if let Some(info) = chat_detail {
                profile.username = info.username().map(str::to_owned);
                if let Some(first) = info.first_name() {
                    profile.first_name = Some(first.to_owned());
                }
                profile.last_name = info.last_name().map(str::to_owned);
                profile.bio = info.bio().map(str::to_owned);
            }
            if let Some(photos) = photos {
                let largest = photos.photos.first().and_then(|sizes| {
                    sizes
                        .iter()
                        .max_by_key(|photo| u64::from(photo.width) * u64::from(photo.height))
                });
                profile.profile_photo_file_id = largest.map(|photo| photo.file.id.to_string());
                profile.profile_photo_file_unique_id =
                    largest.map(|photo| photo.file.unique_id.to_string());
            }
        }
        let summary = match activation.activity_totals(&tx, user).await? {
            Some((mut activity, active_days)) if activation.supports_reaction_totals() => {
                if let Some((received, given)) = activation.reaction_totals(&tx, user).await? {
                    activity.reactions_received = received;
                    super::repo::UserActivitySummary {
                        activity,
                        extras: super::repo::UserActivityExtras {
                            active_days,
                            reactions_given: given,
                            replies_to_bot: 0,
                            post_comments: 0,
                        },
                    }
                } else {
                    user_activity_current(&tx, chat, user, metrics.comments).await?
                }
            }
            Some((activity, active_days)) => {
                user_activity_from_day_totals(&tx, chat, user, activity, active_days).await?
            }
            None => user_activity_current(&tx, chat, user, metrics.comments).await?,
        };
        let top_words = activation
            .ranked_top_words(
                &tx,
                user,
                USER_TOP_WORD_STOP_WORDS,
                usize::try_from(USER_TOP_WORDS_LIMIT)?,
                PersonalWordOrder::StableUtf8V1,
            )
            .await?;
        let fallback =
            if needs_post_comment_fallback(&summary.activity, details.cached_stats.as_ref()) {
                Some(user_post_comments_current(&tx, chat, user).await?)
            } else {
                None
            };
        let data = assemble_user_report(UserReportFacts {
            user_id: user,
            profile: details.profile,
            member: details.member,
            moderation: details.moderation,
            cached: details.cached_stats,
            membership_context: details.membership,
            summary,
            top_words,
            comments: metrics.comments,
            post_comments_fallback: fallback,
        });
        tx.commit().await?;
        Ok(Some(data))
    }
    pub(crate) async fn rows(
        &self,
        chat: i64,
        word: &str,
        limit: i64,
    ) -> Result<Vec<TopWordUserRow>> {
        ensure!(chat == self.chat, "native topword read scope mismatch");
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        // Current committed archive rows, not a second file handle, stale
        // immutable index, or copied capture metadata. Exact layout checked
        // in the same read transaction, while dispatcher owns delivery gate.
        self.validate_projection(&conn).await?;
        #[cfg(all(test, feature = "search-turso"))]
        if let Some(activation) = self.personal.as_ref()
            && activation.supports_shared_lexical()
        {
            let result =
                super::turso::top_word_users_shared_current(&conn, activation, chat, word, limit)
                    .await?;
            conn.execute("COMMIT", ()).await?;
            return Ok(result);
        }
        let result = top_word_users_current(&conn, chat, word, limit, self.profile).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }
    /// Template counterpart of `rows`: same transaction and projection
    /// validation, but the shared dual-counter path is never consulted.
    pub(crate) async fn rows_template(
        &self,
        chat: i64,
        query: &anatase_engine_api::WordQuery<'_>,
        limit: i64,
        deadline: std::time::Instant,
    ) -> Result<Vec<TopWordUserRow>> {
        ensure!(chat == self.chat, "native topword read scope mismatch");
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        let result =
            top_word_users_template_current(&conn, chat, query, limit, self.profile, deadline)
                .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }
    async fn ranked_refresh_ids(&self, chat: i64, limit: i64, reacted: bool) -> Result<Vec<i64>> {
        ensure!(chat == self.chat, "native rank refresh scope mismatch");
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        if !reacted
            && let Some(activation) = self.personal.as_ref()
            && let Some(users) =
                super::turso::ranked_refresh_projected(&conn, chat, limit, activation).await?
        {
            conn.execute("COMMIT", ()).await?;
            return Ok(users);
        }
        let users = super::turso::ranked_refresh_source_ids(&conn, chat, limit, reacted).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(users)
    }
    pub(crate) async fn ranked_all_rows(
        &self,
        chat: i64,
        limit: i64,
        ascending: bool,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        config: &crate::config::Config,
    ) -> Result<Vec<TopMessage>> {
        ensure!(chat == self.chat, "native all-time ranking scope mismatch");
        // Both Top and Bottom refresh exactly the top-by-count author list,
        // not the final numeric rank (which additionally uses reaction ties).
        self.archive
            .refresh_ranked_members(
                bot,
                chat,
                self.ranked_refresh_ids(chat, super::service::STATS_TOP_LIMIT, false)
                    .await,
                config,
            )
            .await;
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        let projected = if let Some(activation) = self.personal.as_ref() {
            super::turso::ranked_alltime_projected(&conn, chat, limit, ascending, activation)
                .await?
        } else {
            None
        };
        let rows = if let Some(rows) = projected {
            rows
        } else {
            ranked_message_users_current(&conn, chat, limit, ascending, None).await?
        };
        conn.execute("COMMIT", ()).await?;
        Ok(rows)
    }
    pub(crate) async fn reacted_rows(
        &self,
        chat: i64,
        limit: i64,
        bot: &teloxide::adaptors::DefaultParseMode<teloxide::Bot>,
        config: &crate::config::Config,
    ) -> Result<Vec<super::repo::TopReactedMessage>> {
        ensure!(chat == self.chat, "native top reaction scope mismatch");
        // Refresh authors by their maximum positive latest count (not by
        // summing reactions or final top-message ordering), as PG does.
        self.archive
            .refresh_ranked_members(
                bot,
                chat,
                self.ranked_refresh_ids(chat, super::service::STATS_TOP_LIMIT, true)
                    .await,
                config,
            )
            .await;
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        let rows = super::turso::top_reacted_current(&conn, chat, limit).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(rows)
    }
    pub(crate) async fn ranked_period_rows(
        &self,
        chat: i64,
        period: RankingLookback,
        limit: i64,
    ) -> Result<Vec<TopMessage>> {
        ensure!(chat == self.chat, "native ranking read scope mismatch");
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        let end = (self.clock)();
        let window = ranked_period_window_at(end, period)?;
        let rows = ranked_message_users_current(&conn, chat, limit, false, Some(window)).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(rows)
    }
    pub(crate) async fn chat_stats(
        &self,
        chat: i64,
        period: super::types::StatsPeriod,
    ) -> Result<super::types::ChatStatsReportData> {
        ensure!(chat == self.chat, "native chat statistics scope mismatch");
        let conn = self.connect().await?;
        conn.execute("BEGIN", ()).await?;
        self.validate_projection(&conn).await?;
        let window = super::turso_chat::editorial_window((self.clock)(), period)?;
        let report = super::turso_chat::report(&conn, chat, period, window).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(report)
    }
    async fn check_key(&self, tx: &Connection, key: &Key) -> Result<(String, i64, String)> {
        ensure!(
            key.chat == self.chat && key.bot == self.bot,
            "native topword intent scope mismatch"
        );
        check_intent_key(tx, &key.receipt_facts()).await
    }
    async fn insert_prepared(&self, tx: &Connection, key: &Key, now: &str) -> Result<u64> {
        tx.execute("INSERT INTO native_topword_reply_intents(bot_id,update_id,chat_id,message_id,requester_user_id,request_sha256,state,attempts,next_attempt_at) VALUES(?1,?2,?3,?4,?5,?6,'prepared',0,?7) ON CONFLICT(bot_id,update_id) DO NOTHING",turso::params![key.bot,key.update,key.chat,i64::from(key.message),key.actor,key.digest.clone(),now]).await.map_err(Into::into)
    }
    pub(crate) async fn prepare(&self, key: &Key) -> Result<Admission> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        let now = canonical_timestamp((self.clock)());
        #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
        let delegated = self.plan.ingress_receipt_v12;
        #[cfg(not(all(test, feature = "search-turso", feature = "voice", feature = "ask")))]
        let delegated = false;
        if !delegated {
            self.insert_prepared(&tx, key, &now).await?;
        }

        let (state, attempt, next) = self.check_key(&tx, key).await?;
        let admission = match state.as_str() {
            "sending" => {
                // Recovery cannot know Telegram acceptance. No repeat.
                terminal(
                    &tx,
                    key,
                    attempt,
                    "unknown",
                    None,
                    Some(ERROR_UNKNOWN),
                    &now,
                )
                .await?;
                Admission::Terminal
            }
            "prepared" => {
                ensure!(
                    attempt < i64::from(MAX_INBOX_ATTEMPTS),
                    "exhausted prepared topword intent"
                );
                if next <= now {
                    Admission::Ready
                } else {
                    Admission::Deferred
                }
            }
            _ => anyhow::bail!(
                "terminal intent with pending inbox; reconcile storage, not external resend"
            ),
        };
        tx.commit().await?;
        Ok(admission)
    }
    pub(crate) async fn begin_sending(&self, key: &Key) -> Result<i64> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        if self.supports_stats_pages() {
            ensure!(
                !self.batch_exists(&tx, key).await?,
                "page batch cannot use single receipt"
            );
        }
        let (state, prior, next) = self.check_key(&tx, key).await?;
        let now = canonical_timestamp((self.clock)());
        ensure!(
            state == "prepared" && next <= now && prior < i64::from(MAX_INBOX_ATTEMPTS),
            "topword send intent not claimable"
        );
        let attempt = prior.checked_add(1).context("topword attempt overflow")?;
        ensure!(tx.execute("UPDATE native_topword_reply_intents SET state='sending',attempts=?3,started_at=?4,error_kind=NULL WHERE bot_id=?1 AND update_id=?2 AND state='prepared' AND attempts=?5",turso::params![key.bot,key.update,attempt,now,prior]).await?==1,"topword send lost preparation fence");
        tx.commit().await?;
        Ok(attempt)
    }
    pub(crate) async fn finish(&self, key: &Key, attempt: i64, receipt: Receipt) -> Result<()> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        let (state, current, _) = self.check_key(&tx, key).await?;
        ensure!(
            state == "sending" && current == attempt,
            "topword send receipt lost generation fence"
        );
        let time = (self.clock)();
        let now = canonical_timestamp(time);
        if self.supports_stats_pages() {
            ensure!(
                !self.batch_exists(&tx, key).await?,
                "page batch cannot use single receipt"
            );
        }
        match receipt_transition(receipt, attempt, time)? {
            ReceiptTransition::Terminal { state, id, error } => {
                terminal(&tx, key, attempt, state, id, error, &now).await?
            }
            ReceiptTransition::Retry(next) => {
                ensure!(tx.execute("UPDATE native_topword_reply_intents SET state='prepared',next_attempt_at=?4,started_at=NULL,error_kind='telegram_retry_after' WHERE bot_id=?1 AND update_id=?2 AND attempts=?3 AND state='sending'",turso::params![key.bot,key.update,attempt,next]).await?==1,"topword retry lost sending fence");
            }
        }
        tx.commit().await?;
        Ok(())
    }
}
/// Shared pure receipt state transition for one address (single report or
/// each ordered child page). The same bounded attempts and error vocabulary
/// applies to both storage adapters.
enum ReceiptTransition {
    Terminal {
        state: &'static str,
        id: Option<i64>,
        error: Option<&'static str>,
    },
    Retry(String),
}
fn receipt_transition(
    receipt: Receipt,
    attempt: i64,
    time: DateTime<Utc>,
) -> Result<ReceiptTransition> {
    let (state, id, error) = match receipt {
        Receipt::Confirmed(id) => {
            ensure!(id > 0, "confirmed stats reply requires positive address");
            ("confirmed", Some(i64::from(id)), None)
        }
        Receipt::AcceptedUnaddressable => {
            ("accepted_unaddressable", None, Some(ERROR_ADDRESS_MISSING))
        }
        Receipt::Unknown => ("unknown", None, Some(ERROR_UNKNOWN)),
        Receipt::Rejected => ("rejected", None, Some(ERROR_REJECTED)),
        Receipt::RetryAfter(seconds) if attempt < i64::from(MAX_INBOX_ATTEMPTS) => {
            ensure!(seconds >= 0, "invalid Telegram retry deadline");
            let next = canonical_timestamp(
                time.checked_add_signed(
                    chrono::TimeDelta::try_seconds(seconds)
                        .context("stats retry delay overflow")?,
                )
                .context("stats retry deadline overflow")?,
            );
            return Ok(ReceiptTransition::Retry(next));
        }
        Receipt::RetryAfter(_) => ("rejected", None, Some(ERROR_RETRY_EXHAUSTED)),
    };
    Ok(ReceiptTransition::Terminal { state, id, error })
}
fn verify_payload(payload: &str, key: &Key) -> Result<()> {
    verify_payload_facts(payload, &key.receipt_facts())
}
async fn pending_inbox(tx: &Connection, key: &Key) -> Result<()> {
    let mut rs=tx.query("SELECT payload FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2 AND kind='message' AND status='pending'",(key.bot,key.update)).await?;
    let payload = rs
        .next()
        .await?
        .context("native topword requires same pending command inbox")?
        .get::<String>(0)?;
    ensure!(
        rs.next().await?.is_none(),
        "duplicate native topword source inbox"
    );
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    if let Some(owner) = &key.owner {
        ensure!(
            serde_json::from_str::<serde_json::Value>(&payload)? == owner.2,
            "conflicting full canonical stats payload"
        );
    }
    verify_payload(&payload, key)
}
async fn terminal(
    tx: &Connection,
    key: &Key,
    attempt: i64,
    state: &str,
    id: Option<i64>,
    error: Option<&str>,
    now: &str,
) -> Result<()> {
    ensure!(tx.execute("UPDATE native_topword_reply_intents SET state=?4,telegram_message_id=?5,error_kind=?6,completed_at=?7 WHERE bot_id=?1 AND update_id=?2 AND attempts=?3 AND state='sending'",turso::params![key.bot,key.update,attempt,state,id,error,now]).await?==1,"topword receipt terminal CAS lost");
    let status = if state == "confirmed" { "done" } else { "dead" };
    ensure!(tx.execute("UPDATE telegram_update_inbox SET status=?3,processed_at=?4,last_error=?5 WHERE bot_id=?1 AND update_id=?2 AND status='pending'",turso::params![key.bot,key.update,status,now,error]).await?==1,"topword inbox terminal CAS lost");
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    if let Some(owner) = &key.owner {
        ensure!(!owner.1, "synthetic stats terminal-before-marker rollback");
        owner
            .0
            .finish_delegated_stats(tx, key.bot, key.update, key.chat, status, now)
            .await?;
    }
    Ok(())
}
