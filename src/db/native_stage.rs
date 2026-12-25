//! Explicit composition of the already qualified native archive capabilities.
//! This is an offline/synthetic projection selector, not a production
//! backend selector. A full storage import is deliberately not admissible.
use crate::db::telegram::NativeArchiveFloors;
use anyhow::ensure;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationCapability {
    Archive,
    ArchiveReadDependency,
    UrlRevision,
    QrGemma2Revision,
    VoiceWorker,
    FirstCommentRepositoryOnly,
    AskSeparateStage,
    DecisionRepositoryOnly,
    ModerationStorageOnly,
    ReportRepositoryOnly,
    GemmaGenerationClock,
    ResearchStorageOnly,
    IdentityStorageOnly,
    LegacyVectorOrSticker,
    UrlShadowStorageOnly,
    AdminStorageOnly,
}

// Existing independent document-v3 synthetic source identity, shared by
// the original fixture loader and the private combined queue proof. Keeping
// these constants here also preserves test-only search builds without voice.
#[cfg(all(test, any(feature = "voice", feature = "search-turso")))]
const CORRECTIVE_V3_RECEIPT_SHA: &str =
    "0f4374df58f8ee14ed28639341bc8d47c639e22f95a37a4d02abe8b35c7b161b";
#[cfg(all(test, any(feature = "voice", feature = "search-turso")))]
const CORRECTIVE_V3_SNAPSHOT: &str =
    "48e8286b6808af24561ef3074a716f4d94d4ea7c001671481581b93cffa25c1b";
#[cfg(all(test, any(feature = "voice", feature = "search-turso")))]
const CORRECTIVE_SYNTHETIC_CHAT: i64 = -1004242;

/// Exhaustive source-revision-specific unified64 relation map. A storage
/// or repository proof does not grant a runtime route. In particular a
/// retained dependent projection may become stale on archive writes even
/// when its worker is disabled; do not admit it implicitly.
pub const UNIFIED_RELATION_CAPABILITIES: &[(&str, RelationCapability)] = &[
    ("admin_events", RelationCapability::AdminStorageOnly),
    (
        "ask_conversation_memory",
        RelationCapability::AskSeparateStage,
    ),
    (
        "ask_conversation_memory_epochs",
        RelationCapability::AskSeparateStage,
    ),
    (
        "ask_gateway_invocations",
        RelationCapability::AskSeparateStage,
    ),
    ("ask_runs", RelationCapability::AskSeparateStage),
    ("ask_tool_calls", RelationCapability::AskSeparateStage),
    (
        "avatar_analysis_jobs",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "avatar_image_analyses",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "avatar_profile_assessments",
        RelationCapability::DecisionRepositoryOnly,
    ),
    ("bot_settings", RelationCapability::AdminStorageOnly),
    (
        "chat_research_runs",
        RelationCapability::ResearchStorageOnly,
    ),
    (
        "first_message_spam_analysis_jobs",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "llm_generations",
        RelationCapability::FirstCommentRepositoryOnly,
    ),
    (
        "manual_moderation_actions",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "manual_moderation_batches",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "manual_moderation_events",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "manual_moderation_operations",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "manual_sender_chat_operations",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "moderation_decision_budget",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "moderation_decision_jobs",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "moderation_text_observations",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "new_user_audit_jobs",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "post_comment_job_operator_audit",
        RelationCapability::FirstCommentRepositoryOnly,
    ),
    (
        "post_comment_jobs",
        RelationCapability::ArchiveReadDependency,
    ),
    (
        "post_history_entries",
        RelationCapability::FirstCommentRepositoryOnly,
    ),
    ("search_runs", RelationCapability::ResearchStorageOnly),
    (
        "shared_spam_reputation",
        RelationCapability::ModerationStorageOnly,
    ),
    (
        "spam_label_events",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "spam_review_requests",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "spammer_avatar_embeddings",
        RelationCapability::DecisionRepositoryOnly,
    ),
    (
        "sticker_message_embeddings",
        RelationCapability::LegacyVectorOrSticker,
    ),
    ("telegram_chat_member_events", RelationCapability::Archive),
    (
        "telegram_chat_member_snapshots",
        RelationCapability::Archive,
    ),
    ("telegram_chat_notes", RelationCapability::AskSeparateStage),
    ("telegram_chat_users", RelationCapability::Archive),
    ("telegram_chats", RelationCapability::IdentityStorageOnly),
    (
        "telegram_linked_chat_cache",
        RelationCapability::IdentityStorageOnly,
    ),
    ("telegram_message_edits", RelationCapability::Archive),
    (
        "telegram_message_embeddings",
        RelationCapability::LegacyVectorOrSticker,
    ),
    (
        "telegram_message_embeddings_gemma",
        RelationCapability::LegacyVectorOrSticker,
    ),
    (
        "telegram_message_embeddings_gemma2",
        RelationCapability::QrGemma2Revision,
    ),
    (
        "telegram_message_reaction_counts",
        RelationCapability::Archive,
    ),
    ("telegram_message_reactions", RelationCapability::Archive),
    (
        "telegram_message_url_evidence",
        RelationCapability::UrlRevision,
    ),
    (
        "telegram_message_url_evidence_runs",
        RelationCapability::UrlRevision,
    ),
    ("telegram_messages", RelationCapability::Archive),
    (
        "telegram_new_user_profile_audits",
        RelationCapability::DecisionRepositoryOnly,
    ),
    ("telegram_poll_answers", RelationCapability::Archive),
    ("telegram_poll_inbox", RelationCapability::Archive),
    ("telegram_poll_option_events", RelationCapability::Archive),
    (
        "telegram_profile_identity_observations",
        RelationCapability::IdentityStorageOnly,
    ),
    (
        "telegram_profile_refresh_intents",
        RelationCapability::Archive,
    ),
    (
        "telegram_qr_scan_jobs",
        RelationCapability::QrGemma2Revision,
    ),
    (
        "telegram_report_deliveries",
        RelationCapability::ReportRepositoryOnly,
    ),
    ("telegram_reports", RelationCapability::ReportRepositoryOnly),
    (
        "telegram_risk_captcha_challenges",
        RelationCapability::ModerationStorageOnly,
    ),
    ("telegram_update_inbox", RelationCapability::Archive),
    (
        "telegram_url_shadow_observations",
        RelationCapability::UrlShadowStorageOnly,
    ),
    (
        "telegram_url_shadow_refresh_jobs",
        RelationCapability::UrlShadowStorageOnly,
    ),
    ("telegram_user_notes", RelationCapability::AskSeparateStage),
    ("telegram_user_profiles", RelationCapability::Archive),
    ("telegram_username_aliases", RelationCapability::Archive),
    ("telegram_users", RelationCapability::IdentityStorageOnly),
    ("voice_transcription_jobs", RelationCapability::VoiceWorker),
];

/// The two new source application tables in the corrective unified66 epoch.
/// Ask and reports have separately tested narrow routes; they are not
/// automatically admitted by this archive/voice composition. The Gemma clock
/// is needed to preserve the new queue epoch on revision writes.
pub const CORRECTIVE_ADDITIONAL_RELATIONS: &[(&str, RelationCapability)] = &[
    ("ask_gateway_delivery", RelationCapability::AskSeparateStage),
    (
        "telegram_gemma2_claim_clock",
        RelationCapability::GemmaGenerationClock,
    ),
];
pub fn corrective_relations() -> impl Iterator<Item = (&'static str, RelationCapability)> {
    UNIFIED_RELATION_CAPABILITIES
        .iter()
        .chain(CORRECTIVE_ADDITIONAL_RELATIONS)
        .copied()
}

/// Versioned voice layout selection for an independently audited projection.
/// Omission means the historical no-document projection, never inference
/// from observed schema or config. Keep serialized v2 witnesses byte-stable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeVoiceProjectionEpoch {
    #[default]
    PreviewV2,
    DocumentV3,
}
impl NativeVoiceProjectionEpoch {
    fn is_preview_v2(&self) -> bool {
        *self == Self::PreviewV2
    }
}

/// Separately audited parent and history allocator lower bounds. No source
/// row is implicitly selected by voice, Gemma or activity mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeRagFloors {
    pub parent: i64,
    pub history: i64,
}

/// Independent source provenance, not inferred from equal allocator floors.
/// Historical nonempty V6 and all pre-RAG plans omit the default field.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeRagSource {
    #[default]
    CorrectiveV3,
    CursedEmptyFixtureV1,
    /// Separate authored synthetic source, never the old empty source.
    /// Reviewed storage-only source; only the private in-memory V12 fixture may use it.
    #[cfg(test)]
    CursedTerminalLegacyFixtureV1,
}
#[cfg(all(test, feature = "search-turso"))]
pub(crate) mod terminal_legacy_fixture;
impl NativeRagSource {
    pub(crate) fn is_empty_cursed(self) -> bool {
        #[cfg(test)]
        if self == Self::CursedTerminalLegacyFixtureV1 {
            return true;
        }
        self == Self::CursedEmptyFixtureV1
    }

    fn is_corrective_v3(&self) -> bool {
        *self == Self::CorrectiveV3
    }
}

/// Composition is explicit: archive+URL revision is mandatory. Optional
/// QR/Gemma2 revision effects and scoped voice worker are separate from
/// QR/vector workers, search publication, moderation and other domains.
/// No dormant full-import relations or stale source manifests are allowed
/// in this synthetic runtime projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeProjectionPlan {
    pub archive: NativeArchiveFloors,
    pub qr_revision_floor: Option<i64>,
    /// None selects the historical v1 revision-only schema. Some binds
    /// exact Gemma v2 generation layout and source singleton clock; no
    /// provider/embedding worker or public Ask route is started here.
    pub gemma_generation_floor: Option<i64>,
    pub voice_queue_floor: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "NativeVoiceProjectionEpoch::is_preview_v2"
    )]
    pub voice_epoch: NativeVoiceProjectionEpoch,
    /// Explicit local runtime-only typed intent, not imported source metadata.
    pub topword_reply_intents: bool,
    /// Explicit additive v2 page receipt layout, no automatic migration.
    /// False is omitted to preserve the byte-stable v2/v3 witness encoding.
    #[serde(default, skip_serializing_if = "is_false")]
    pub stats_reply_pages: bool,
    /// Opt-in RAG relation closure. Omitted on all existing witnesses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rag: Option<NativeRagFloors>,
    #[serde(default, skip_serializing_if = "NativeRagSource::is_corrective_v3")]
    pub rag_source: NativeRagSource,
    /// Separate audited non-PK observation allocator provenance. Old plans
    /// omit this field and retain their original witness encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_observation_floor: Option<i64>,
    /// Independent synthetic document-v3 queue selection only. This field is
    /// absent from production and all old witness encodings. A selected
    /// queue-only synthetic witness uses distinct version 13.
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shadow_queue_floor: Option<i64>,
    /// Independently retained historical rows only, exact synthetic V3
    /// selected25. No durable witness, worker, legacy reader or production.
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) passive_historical: bool,
    /// Exact synthetic selected32 in-memory closure only. No durable version
    /// or public scope; preserve historical Decision/audit referents.
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) shadow_observation_retention: bool,
    /// Runtime-authored receipt tables, full66 synthetic only; absent in historical witnesses.
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v7: bool,
    /// Distinct durable synthetic receipt layout; never upgrade v7.
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v8: bool,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v9: bool,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v10: bool,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v11: bool,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) ingress_receipt_v12: bool,
}
#[cfg(test)]
pub(crate) const PASSIVE_HISTORICAL_TABLES: [&str; 3] = [
    "telegram_message_embeddings",
    "telegram_message_embeddings_gemma",
    "sticker_message_embeddings",
];

#[cfg(test)]
pub(crate) const SHADOW_RETENTION_TABLES: [(&str, i64); 7] = [
    ("telegram_url_shadow_observations", 1),
    ("telegram_linked_chat_cache", 2),
    ("spam_label_events", 7),
    ("moderation_decision_jobs", 7),
    ("telegram_new_user_profile_audits", 3),
    ("telegram_risk_captcha_challenges", 3),
    ("new_user_audit_jobs", 4),
];

fn is_false(value: &bool) -> bool {
    !*value
}
impl NativeProjectionPlan {
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn durable_witness_version(self) -> u32 {
        if self.passive_historical {
            return 0; // Invalid sentinel; sealing and reopen explicitly refuse.
        }
        if self.shadow_queue_floor.is_some() {
            return 13;
        }
        match self.voice_epoch {
            NativeVoiceProjectionEpoch::PreviewV2 => 1,
            NativeVoiceProjectionEpoch::DocumentV3 => 2,
        }
    }

    /// The reviewed composition receipt must identify the corresponding
    /// frozen source manifest as well as a separately pinned receipt hash.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn corrective_manifest(self) -> &'static [u8] {
        if self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
            return include_bytes!(
                "../../tools/turso-migration/real-schema/cursed-terminal-legacy-fixture-expected.json"
            );
        }
        if self.rag_source == NativeRagSource::CursedEmptyFixtureV1 {
            return include_bytes!(
                "../../tools/turso-migration/real-schema/cursed-empty-rag-fixture-expected.json"
            );
        }
        match self.voice_epoch {
            NativeVoiceProjectionEpoch::PreviewV2 => include_bytes!(
                "../../tools/turso-migration/real-schema/composite-v2-fixture-expected.json"
            ),
            NativeVoiceProjectionEpoch::DocumentV3 => include_bytes!(
                "../../tools/turso-migration/real-schema/composite-voice-v3-fixture-expected.json"
            ),
        }
    }
    /// Exact separately pinned 251-row Cursed-shaped composition; never
    /// reinterpret the nonempty 292-row V3 receipt or any durable witness.
    #[cfg(test)]
    pub(crate) fn full_cursed_fixture(self) -> bool {
        self.shadow_observation_retention
            && self.passive_historical
            && (self.rag_source == NativeRagSource::CursedEmptyFixtureV1
                || (self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1
                    && self.ingress_receipt_v12
                    && !self.ingress_receipt_v7
                    && !self.ingress_receipt_v8
                    && !self.ingress_receipt_v9
                    && !self.ingress_receipt_v10
                    && !self.ingress_receipt_v11))
    }

    #[cfg(test)]
    pub(crate) fn full_cursed_historical_tables(self) -> BTreeSet<&'static str> {
        assert!(self.full_cursed_fixture());
        corrective_relations()
            .filter_map(|(name, role)| {
                (!matches!(
                    role,
                    RelationCapability::Archive
                        | RelationCapability::ArchiveReadDependency
                        | RelationCapability::UrlRevision
                        | RelationCapability::QrGemma2Revision
                        | RelationCapability::VoiceWorker
                        | RelationCapability::GemmaGenerationClock
                ) && !matches!(
                    name,
                    "post_history_entries" | "telegram_profile_identity_observations"
                ))
                .then_some(name)
            })
            .collect()
    }

    #[cfg(test)]
    async fn validate_full_cursed_fixture(
        self,
        conn: &turso::Connection,
        initial: bool,
    ) -> anyhow::Result<()> {
        use anyhow::Context;
        if !self.full_cursed_fixture() {
            return Ok(());
        }
        let expected: serde_json::Value = serde_json::from_slice(
            if self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
                include_bytes!("../../tools/turso-migration/real-schema/cursed-terminal-legacy-fixture-expected.json").as_slice()
            } else {
                include_bytes!(
                    "../../tools/turso-migration/real-schema/cursed-empty-rag-fixture-expected.json"
                )
                .as_slice()
            },
        )?;
        let historical = self.full_cursed_historical_tables();
        ensure!(
            historical.len() == 43,
            "full synthetic historical closure mismatch"
        );
        let mut fk_count = 0usize;
        let mut allocator_count = 1usize; // named profile observation allocator
        for (name, _) in corrective_relations() {
            let mut rows = conn
                .query(&format!("PRAGMA foreign_key_list({name})"), ())
                .await?;
            let mut ids = BTreeSet::new();
            while let Some(row) = rows.next().await? {
                ids.insert(row.get::<i64>(0)?);
            }
            fk_count += ids.len();
            if initial || historical.contains(name) {
                let mut rows = conn
                    .query(&format!("SELECT count(*) FROM {name}"), ())
                    .await?;
                let count = rows
                    .next()
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing full synthetic census"))?
                    .get::<i64>(0)?;
                ensure!(
                    rows.next().await?.is_none() && expected["table_counts"][name] == count,
                    "full synthetic source census mismatch: {name}"
                );
            }
        }
        for (name, _) in corrective_relations() {
            if let Some(floor) = expected["source_sequence_floors"]
                .as_array()
                .context("missing independent floors")?
                .iter()
                .find(|f| f["table"] == name && f["column"] == "id")
            {
                allocator_count += 1;
                let floor = floor["last_value"]
                    .as_i64()
                    .context("invalid independent floor")?;
                let mut rows = conn
                    .query("SELECT seq FROM sqlite_sequence WHERE name=?", (name,))
                    .await?;
                let value = rows
                    .next()
                    .await?
                    .context("missing full synthetic allocator")?
                    .get::<i64>(0)?;
                ensure!(
                    rows.next().await?.is_none()
                        && if initial || historical.contains(name) {
                            value == floor
                        } else {
                            value >= floor && value < i64::MAX
                        },
                    "full synthetic allocator mismatch: {name}"
                );
            }
        }
        ensure!(
            fk_count == 32 && expected["fk_count"] == fk_count && allocator_count == 33,
            "full synthetic FK/allocator catalogue mismatch"
        );
        let mut violations = conn.query("PRAGMA foreign_key_check", ()).await?;
        ensure!(
            violations.next().await?.is_none(),
            "full synthetic source FK violation"
        );
        Ok(())
    }

    pub fn tables(self) -> BTreeSet<&'static str> {
        let mut tables: BTreeSet<_> = corrective_relations()
            .filter_map(|(name, role)| {
                let enabled = match role {
                    RelationCapability::Archive
                    | RelationCapability::ArchiveReadDependency
                    | RelationCapability::UrlRevision => true,
                    RelationCapability::QrGemma2Revision => self.qr_revision_floor.is_some(),
                    RelationCapability::VoiceWorker => self.voice_queue_floor.is_some(),
                    RelationCapability::GemmaGenerationClock => {
                        self.gemma_generation_floor.is_some()
                    }
                    _ => false,
                };
                enabled.then_some(name)
            })
            .collect();
        #[cfg(test)]
        if self.shadow_queue_floor.is_some() {
            tables.insert("telegram_url_shadow_refresh_jobs");
        }
        #[cfg(test)]
        if self.passive_historical {
            tables.extend(PASSIVE_HISTORICAL_TABLES);
        }
        #[cfg(test)]
        if self.shadow_observation_retention {
            tables.extend(SHADOW_RETENTION_TABLES.into_iter().map(|(name, _)| name));
        }
        #[cfg(test)]
        if self.full_cursed_fixture() {
            tables.extend(corrective_relations().map(|(name, _)| name));
        }
        if self.profile_observation_floor.is_some() {
            tables.insert("telegram_profile_identity_observations");
        }
        if self.rag.is_some() {
            tables.insert("post_history_entries");
        }
        if self.topword_reply_intents {
            tables.insert("native_topword_reply_intents");
        }
        if self.stats_reply_pages {
            tables.insert("native_stats_reply_batches");
            tables.insert("native_stats_reply_pages");
        }
        tables
    }
    /// Reuse the exact authored unified64/Gemma2 v2 DDL (not a generated shadow or
    /// duplicated runtime schema). Only fixed CREATE TABLE/INDEX statements
    /// from this committed source artifact are admitted. Repository gates
    /// still verify their own specific epochs/identities/runtime invariants.
    pub(crate) fn objects(
        self,
    ) -> anyhow::Result<std::collections::BTreeMap<(String, String), (String, String)>> {
        use crate::db::turso_native::norm_ddl;
        #[cfg(test)]
        self.validate_shadow_queue_plan()?;
        ensure!(
            !self.stats_reply_pages || self.topword_reply_intents,
            "page receipt layout requires parent intent"
        );
        ensure!(
            self.gemma_generation_floor
                .is_none_or(|floor| floor >= 0 && self.qr_revision_floor.is_some()),
            "Gemma2 v2 projection requires nonnegative generation floor and QR revision layout"
        );
        ensure!(
            self.voice_epoch == NativeVoiceProjectionEpoch::PreviewV2
                || (self
                    .voice_queue_floor
                    .is_some_and(|floor| (0..i64::MAX).contains(&floor))
                    && self.gemma_generation_floor.is_some()
                    && self.qr_revision_floor.is_some()
                    && !self.topword_reply_intents),
            "document v3 requires explicit qualified corrective21 projection"
        );
        ensure!(
            self.rag.is_none_or(|floors| self.voice_epoch
                == NativeVoiceProjectionEpoch::DocumentV3
                && (0..i64::MAX).contains(&floors.parent)
                && (0..i64::MAX).contains(&floors.history)),
            "RAG requires explicit corrective v3 and audited allocator bounds"
        );
        ensure!(
            !self.rag_source.is_empty_cursed()
                || self.rag
                    == Some(NativeRagFloors {
                        parent: 1,
                        history: 1
                    }),
            "empty source provenance requires independently audited RAG floors1"
        );
        ensure!(
            self.profile_observation_floor.is_none()
                || (self.profile_observation_floor == Some(51)
                    && self.rag_source.is_empty_cursed()
                    && self.rag.is_some()),
            "profile observation requires exact independent source floor and Cursed plan"
        );
        let source = if self.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3 {
            include_str!("../../tools/turso-migration/real-schema/composite_voice_v3_native.sql")
        } else if self.gemma_generation_floor.is_some() {
            include_str!("../../tools/turso-migration/real-schema/gemma2_v2_unified_native.sql")
        } else {
            include_str!("../../tools/turso-migration/real-schema/unified_snapshot_native.sql")
        };
        let sql = source
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let selected = self.tables();
        let mut objects = std::collections::BTreeMap::new();
        for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            let tokens = norm_ddl(statement);
            ensure!(
                tokens.first().is_some_and(|t| t == "create"),
                "unexpected source manifest DDL"
            );
            let (kind, idx) = match tokens.get(1).map(String::as_str) {
                Some("table") => ("table", 2),
                Some("index") => ("index", 2),
                Some("unique") if tokens.get(2).is_some_and(|t| t == "index") => ("index", 3),
                _ => anyhow::bail!("unexpected source manifest object"),
            };
            let idx = if tokens.get(idx).is_some_and(|t| t == "if") {
                idx + 3
            } else {
                idx
            };
            let name = tokens
                .get(idx)
                .ok_or_else(|| anyhow::anyhow!("source manifest identity absent"))?;
            let table = if kind == "table" {
                name
            } else {
                ensure!(
                    tokens.get(idx + 1).is_some_and(|t| t == "on"),
                    "unexpected source index target"
                );
                tokens
                    .get(idx + 2)
                    .ok_or_else(|| anyhow::anyhow!("source manifest parent absent"))?
            };
            if selected.contains(table.as_str()) {
                ensure!(
                    objects
                        .insert(
                            (kind.to_owned(), name.clone()),
                            (table.clone(), statement.to_owned())
                        )
                        .is_none(),
                    "duplicate source projection object"
                );
            }
        }
        if self.topword_reply_intents {
            let name = "native_topword_reply_intents".to_owned();
            objects.insert(
                ("table".to_owned(), name.clone()),
                (
                    name,
                    crate::features::stats::native_topword::INTENT_DDL
                        .trim_end_matches(';')
                        .to_owned(),
                ),
            );
        }
        if self.stats_reply_pages {
            for (name, ddl) in [
                (
                    "native_stats_reply_batches",
                    crate::features::stats::native_topword::BATCH_DDL,
                ),
                (
                    "native_stats_reply_pages",
                    crate::features::stats::native_topword::PAGE_DDL,
                ),
            ] {
                objects.insert(
                    ("table".to_owned(), name.to_owned()),
                    (name.to_owned(), ddl.trim().trim_end_matches(';').to_owned()),
                );
            }
        }
        let tables: BTreeSet<_> = objects
            .iter()
            .filter(|((kind, _), _)| kind == "table")
            .map(|((_, name), _)| name.as_str())
            .collect();
        ensure!(
            tables == selected,
            "source projection DDL relation mismatch"
        );
        Ok(objects)
    }

    /// Only the already independently imported synthetic document-v3 full66
    /// source can select the queue-only extension. All floors come from the
    /// committed independent expected manifest, not from offered runtime rows.
    #[cfg(test)]
    fn validate_shadow_queue_plan(self) -> anyhow::Result<()> {
        if self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
            ensure!(
                self.full_cursed_fixture() && self.shadow_queue_floor.is_some(),
                "terminal legacy source requires private full66 V12"
            );
        }
        let Some(shadow) = self.shadow_queue_floor else {
            ensure!(
                !self.passive_historical && !self.shadow_observation_retention,
                "passive historical fixture requires exact selected22 base"
            );
            return Ok(());
        };
        let full = self.full_cursed_fixture();
        let expected: serde_json::Value = serde_json::from_slice(if full {
            if self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
                include_bytes!("../../tools/turso-migration/real-schema/cursed-terminal-legacy-fixture-expected.json").as_slice()
            } else {
                include_bytes!(
                    "../../tools/turso-migration/real-schema/cursed-empty-rag-fixture-expected.json"
                )
                .as_slice()
            }
        } else {
            include_bytes!(
                "../../tools/turso-migration/real-schema/composite-voice-v3-fixture-expected.json"
            )
            .as_slice()
        })?;
        let floors = expected["source_sequence_floors"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing independent fixture floors"))?;
        for (table, floor) in [
            ("telegram_messages", self.archive.message),
            ("telegram_message_edits", self.archive.edit),
            ("telegram_message_reactions", self.archive.reaction),
            ("telegram_chat_member_events", self.archive.member),
            (
                "telegram_qr_scan_jobs",
                self.qr_revision_floor
                    .ok_or_else(|| anyhow::anyhow!("missing synthetic QR floor"))?,
            ),
            (
                "voice_transcription_jobs",
                self.voice_queue_floor
                    .ok_or_else(|| anyhow::anyhow!("missing synthetic voice floor"))?,
            ),
            ("telegram_url_shadow_refresh_jobs", shadow),
        ] {
            let matching = floors
                .iter()
                .filter(|v| v["table"] == table && v["column"] == "id")
                .collect::<Vec<_>>();
            ensure!(
                matching.len() == 1 && matching[0]["last_value"].as_i64() == Some(floor),
                "combined synthetic queue floor differs from independent source manifest"
            );
        }
        ensure!(
            self.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3
                && (if full {
                    self.rag
                        == Some(NativeRagFloors {
                            parent: 1,
                            history: 1,
                        })
                        && self.profile_observation_floor == Some(51)
                        && expected["total_rows"] == 251
                } else {
                    self.rag_source == NativeRagSource::CorrectiveV3
                        && self.rag.is_none()
                        && self.profile_observation_floor.is_none()
                })
                && !self.topword_reply_intents
                && !self.stats_reply_pages
                && expected["clock_floor"].as_i64() == self.gemma_generation_floor
                && expected["table_counts"]["telegram_url_shadow_refresh_jobs"] == 3,
            "combined queue requires exact plain audited synthetic document-v3 projection"
        );
        if self.passive_historical {
            ensure!(
                self.tables().len()
                    == if full {
                        66
                    } else if self.shadow_observation_retention {
                        32
                    } else {
                        25
                    }
                    && expected["table_counts"][PASSIVE_HISTORICAL_TABLES[0]] == 2
                    && expected["table_counts"][PASSIVE_HISTORICAL_TABLES[1]] == 1
                    && expected["table_counts"][PASSIVE_HISTORICAL_TABLES[2]] == 2,
                "passive selected25 differs from independent synthetic source"
            );
        }
        if self.shadow_observation_retention {
            ensure!(
                self.passive_historical && self.tables().len() == if full { 66 } else { 32 },
                "exact selected32 requires passive selected25 base"
            );
            for (name, count) in SHADOW_RETENTION_TABLES {
                ensure!(
                    expected["table_counts"][name] == count,
                    "selected32 independent historical census mismatch"
                );
            }
            for (name, floor) in [
                ("spam_label_events", 9),
                ("moderation_decision_jobs", 10),
                ("new_user_audit_jobs", 6),
            ] {
                ensure!(
                    floors
                        .iter()
                        .filter(|v| v["table"] == name
                            && v["column"] == "id"
                            && v["last_value"] == floor)
                        .count()
                        == 1,
                    "selected32 independent historical floor mismatch"
                );
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn require_passive_historical_profile(
        self,
        cfg: &crate::config::Config,
        chat: i64,
    ) -> anyhow::Result<()> {
        self.validate_shadow_queue_plan()?;
        let c = &cfg.community;
        ensure!(
            self.passive_historical
                && chat == CORRECTIVE_SYNTHETIC_CHAT
                && cfg.discussion_chat_id == chat
                && cfg.source_channel_id == 0
                && !c.first_comment.enabled
                && c.first_comment.routes.is_empty()
                && c.instance.id == "fixture-a"
                && c.chats.len() == 1
                && c.chats
                    .values()
                    .all(|v| v.id == chat && v.ingest && !v.moderation && !v.manual_moderation)
                && cfg.chat_registry.managed_chat_ids().collect::<Vec<_>>() == [chat]
                && !c.moderation.enabled
                && !c.moderation.decision.enabled
                && !c.moderation.decision.sticker_embeddings_enabled
                && !c.manual_moderation.enabled,
            "passive selected25 requires exact synthetic single-chat disabled producer profile"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn require_shadow_retention_profile(
        self,
        cfg: &crate::config::Config,
        chat: i64,
    ) -> anyhow::Result<()> {
        self.require_passive_historical_profile(cfg, chat)?;
        let m = &cfg.community.moderation;
        ensure!(
            self.shadow_observation_retention
                && !m.qr_evidence_enabled
                && !m.decision.avatar_enabled
                && !m.captcha_enabled
                && !m.enforce_enabled
                && !m.url_feed_enabled
                && !cfg.new_user_audit_enabled
                && !cfg.flood_shadow_enabled
                && cfg.chat_retrieval_embeddings_enabled,
            "selected32 requires explicit synthetic passive QR and active Gemma profile"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn validate_shadow_retention(
        self,
        conn: &turso::Connection,
        _initial: bool,
    ) -> anyhow::Result<()> {
        if !self.shadow_observation_retention {
            return Ok(());
        }
        self.validate_shadow_queue_plan()?;
        // Every historical source remains present. No QR/profile observation
        // worker is enabled in this fixture, so the observation census is
        // fixed too. Exact typed fixture bag checks verify retention.
        for (name, count) in SHADOW_RETENTION_TABLES {
            let mut rows = conn
                .query(&format!("SELECT count(*) FROM {name}"), ())
                .await?;
            let actual = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing selected32 historical census"))?
                .get::<i64>(0)?;
            ensure!(
                actual == count && rows.next().await?.is_none(),
                "selected32 historical census changed"
            );
        }
        for (name, floor) in [
            ("spam_label_events", 9),
            ("moderation_decision_jobs", 10),
            ("new_user_audit_jobs", 6),
        ] {
            let mut rows = conn
                .query("SELECT seq FROM sqlite_sequence WHERE name=?", (name,))
                .await?;
            let value = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing selected32 historical allocator"))?
                .get::<i64>(0)?;
            ensure!(
                value == floor && rows.next().await?.is_none(),
                "selected32 passive historical allocator changed"
            );
        }
        let mut rows = conn
            .query(
                "SELECT 1 FROM telegram_url_shadow_observations WHERE chat_id<>? LIMIT 1",
                (CORRECTIVE_SYNTHETIC_CHAT,),
            )
            .await?;
        ensure!(
            rows.next().await?.is_none(),
            "foreign selected32 observation scope"
        );
        drop(rows);
        let mut rows=conn.query("SELECT count(*) FROM telegram_risk_captcha_challenges c JOIN new_user_audit_jobs a ON a.id=c.audit_job_id AND a.chat_id=c.chat_id AND a.telegram_user_id=c.telegram_user_id WHERE c.audit_job_id IS NOT NULL AND c.chat_id=?",(CORRECTIVE_SYNTHETIC_CHAT,)).await?;
        ensure!(
            rows.next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing logical audit references"))?
                .get::<i64>(0)?
                == 2
                && rows.next().await?.is_none(),
            "selected32 logical audit referents changed"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn validate_passive_historical_preservation(
        self,
        conn: &turso::Connection,
    ) -> anyhow::Result<()> {
        if !self.passive_historical {
            return Ok(());
        }
        self.validate_shadow_queue_plan()?;
        // Exact selected25 catalogue/program is independently verified by the
        // same gate. Fixed historical names only; no row values are exposed.
        for (name, count) in PASSIVE_HISTORICAL_TABLES.into_iter().zip([2, 1, 2]) {
            let mut rows = conn.query(&format!("SELECT count(*),coalesce(sum(CASE WHEN chat_id<>? THEN 1 ELSE 0 END),0) FROM {name}"), (CORRECTIVE_SYNTHETIC_CHAT,)).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing passive census"))?;
            ensure!(
                row.get::<i64>(0)? == count
                    && row.get::<i64>(1)? == 0
                    && rows.next().await?.is_none(),
                "passive synthetic historical scope/count changed"
            );
            drop(rows);
            let mut violations = conn
                .query(&format!("PRAGMA foreign_key_check({name})"), ())
                .await?;
            ensure!(
                violations.next().await?.is_none(),
                "passive historical FK violation"
            );
        }
        Ok(())
    }

    /// Version-13 and in-memory queue proofs carry the very same independent
    /// full synthetic source identity. The selected witness never relabels
    /// that receipt or accepts a caller's arbitrary source bounds.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn validate_shadow_queue_receipt(
        self,
        receipt: &str,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<()> {
        if self.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
            self.validate_shadow_queue_plan()?;
            ensure!(
                self.full_cursed_fixture()
                    && capture == 0
                    && receipt == terminal_legacy_fixture::RECEIPT_SHA
                    && snapshot == terminal_legacy_fixture::SNAPSHOT,
                "terminal legacy source receipt/snapshot mismatch"
            );
            return Ok(());
        }
        ensure!(
            receipt != terminal_legacy_fixture::RECEIPT_SHA,
            "terminal legacy receipt cannot qualify another source"
        );
        if self.shadow_queue_floor.is_none() {
            return Ok(());
        }
        self.validate_shadow_queue_plan()?;
        ensure!(
            capture == 0
                && if self.full_cursed_fixture() {
                    receipt == "fb4654d057e0064d06d0afba5c966e53659759e2ed3e0e7db2a6c94850e038b8"
                        && snapshot
                            == "9cc1a5a22dbe4d8a2eb069ebdb5ea46a24178db9fc8153df78efc9c4d442b595"
                } else {
                    receipt == CORRECTIVE_V3_RECEIPT_SHA && snapshot == CORRECTIVE_V3_SNAPSHOT
                },
            "combined synthetic shadow receipt/source mismatch"
        );
        Ok(())
    }

    /// The pinned Turso engine creates one reserved backing relation per
    /// authored AUTOINCREMENT table and SQLite's compatibility ledger. Only
    /// exact names derived from the already pinned table DDL are permitted;
    /// arbitrary prefixed tables or extra indexes/triggers are not admitted.
    fn engine_allocator_objects(
        self,
    ) -> anyhow::Result<(
        BTreeSet<String>,
        std::collections::BTreeMap<(String, String), (String, String)>,
    )> {
        use crate::db::turso_native::norm_ddl;
        let allocators: BTreeSet<_> = self
            .objects()?
            .into_iter()
            .filter_map(|((kind, name), (_, sql))| {
                (kind == "table" && norm_ddl(&sql).iter().any(|token| token == "autoincrement"))
                    .then_some(name)
            })
            .collect();
        let mut objects = std::collections::BTreeMap::new();
        for table in &allocators {
            let name = format!("__turso_internal_seq___turso_internal_autoincrement_{table}");
            // Exact pinned engine `core/translate/sequence.rs::sequence_backing_table_sql`.
            let ddl = format!(
                "CREATE TABLE \"{name}\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)"
            );
            objects.insert(("table".to_owned(), name.clone()), (name, ddl));
        }
        if self.profile_observation_floor.is_some() {
            let name = "__turso_internal_seq_anatase_profile_observation_ids".to_owned();
            let ddl = format!(
                "CREATE TABLE \"{name}\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)"
            );
            objects.insert(("table".into(), name.clone()), (name, ddl));
        }
        if !allocators.is_empty() {
            objects.insert(
                ("table".into(), "sqlite_sequence".into()),
                (
                    "sqlite_sequence".into(),
                    "CREATE TABLE sqlite_sequence(name,seq)".into(),
                ),
            );
        }
        Ok((allocators, objects))
    }

    pub(crate) async fn validate_profile_observation_floor(
        self,
        conn: &turso::Connection,
        initial: bool,
    ) -> anyhow::Result<()> {
        let Some(floor) = self.profile_observation_floor else {
            return Ok(());
        };
        ensure!(
            floor == 51 && self.rag_source.is_empty_cursed(),
            "unsupported imported observation floor"
        );
        let mut rows = conn.query("SELECT value,is_called,start,inc,min,max,cycle FROM __turso_internal_seq_anatase_profile_observation_ids", ()).await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing named observation allocator"))?;
        let value = row.get::<i64>(0)?;
        let called = row.get::<i64>(1)?;
        ensure!(
            rows.next().await?.is_none()
                && row.get::<i64>(2)? == floor
                && row.get::<i64>(3)? == 1
                && row.get::<i64>(4)? == 1
                && row.get::<i64>(5)? == i64::MAX
                && row.get::<i64>(6)? == 0
                && (floor..i64::MAX).contains(&value)
                && matches!(called, 0 | 1)
                && (called != 0 || value == floor)
                && (!initial || (value == floor && called == 0)),
            "observation allocator metadata/watermark mismatch"
        );
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT max(observation_id), count(*) FROM telegram_profile_identity_observations",
                (),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing retained observation maximum"))?;
        let highest = row.get::<i64>(0)?;
        let count = row.get::<i64>(1)?;
        ensure!(
            rows.next().await?.is_none()
                && highest >= floor - 1
                && (if called == 0 {
                    highest < value
                } else {
                    highest <= value
                })
                && (!initial || (highest == floor - 1 && count == 3)),
            "observation allocator below retained IDs or initial row mismatch"
        );
        Ok(())
    }

    /// Validate on the same connection used to open the existing archive
    /// repositories. Their source-linked DDL/identity/FK checks remain
    /// authoritative. Unknown tables/triggers/views are fail-closed.
    pub(crate) async fn validate_relations(self, conn: &turso::Connection) -> anyhow::Result<()> {
        self.validate_exact_objects(conn, Default::default()).await
    }

    /// The caller of this internal validation must derive every extra object
    /// from a known checked program, never from observed names or a prefix.
    /// The original selector always supplies an empty set. Restart uses
    /// the fully canonical independently reconstructed revision program.
    pub(crate) async fn validate_exact_objects(
        self,
        conn: &turso::Connection,
        extra: std::collections::BTreeMap<(String, String), (String, String)>,
    ) -> anyhow::Result<()> {
        #[cfg(test)]
        let mut extra = extra;
        #[cfg(test)]
        if self.ingress_receipt_v7
            || self.ingress_receipt_v8
            || self.ingress_receipt_v9
            || self.ingress_receipt_v10
            || self.ingress_receipt_v11
            || self.ingress_receipt_v12
        {
            ensure!(
                self.full_cursed_fixture()
                    && (u8::from(self.ingress_receipt_v7)
                        + u8::from(self.ingress_receipt_v8)
                        + u8::from(self.ingress_receipt_v9)
                        + u8::from(self.ingress_receipt_v10)
                        + u8::from(self.ingress_receipt_v11)
                        + u8::from(self.ingress_receipt_v12)
                        == 1),
                "selected receipts require distinct exact full66 source"
            );
            for (name, ddl) in if self.ingress_receipt_v12 {
                crate::db::inbox::selected_v12_objects()
            } else if self.ingress_receipt_v11 {
                crate::db::inbox::selected_v11_objects()
            } else if self.ingress_receipt_v10 {
                crate::db::inbox::selected_v10_objects()
            } else if self.ingress_receipt_v9 {
                crate::db::inbox::selected_v9_objects()
            } else {
                crate::db::inbox::selected_ingress_objects(self.ingress_receipt_v8)
            } {
                ensure!(
                    extra
                        .insert(("table".into(), name.into()), (name.into(), ddl.into()))
                        .is_none(),
                    "runtime receipt object collision"
                );
            }
        }
        let expected = self.tables();
        let (allocators, engine_objects) = self.engine_allocator_objects()?;
        let mut rows=conn.query("SELECT name,type FROM sqlite_schema WHERE type IN ('table','view','trigger') ORDER BY name",()).await?;
        let mut actual = BTreeSet::new();
        let mut unsupported = Vec::new();
        while let Some(row) = rows.next().await? {
            let name = row.get::<String>(0)?;
            let kind = row.get::<String>(1)?;
            if engine_objects.contains_key(&(kind.clone(), name.clone()))
                || extra.contains_key(&(kind.clone(), name.clone()))
            {
                continue;
            }
            if kind != "table" || !expected.contains(name.as_str()) {
                unsupported.push(format!("{kind}:{name}"));
            } else {
                actual.insert(name);
            }
        }
        let missing: Vec<_> = expected
            .iter()
            .filter(|name| !actual.contains(**name))
            .collect();
        ensure!(
            unsupported.is_empty() && missing.is_empty(),
            "native runtime projection refusal: unsupported={unsupported:?}, missing={missing:?}"
        );
        drop(rows);
        let extra_tables = extra
            .keys()
            .filter(|(kind, _)| kind == "table")
            .map(|(_, name)| name.clone())
            .collect::<BTreeSet<_>>();
        let mut objects = self.objects()?;
        objects.extend(engine_objects);
        for (key, value) in extra {
            ensure!(
                objects.insert(key, value).is_none(),
                "activation object collides with projection"
            );
        }
        let mut rows=conn.query("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE type IN ('table','index','trigger') ORDER BY name",()).await?;
        while let Some(row) = rows.next().await? {
            let kind = row.get::<String>(0)?;
            let name = row.get::<String>(1)?;
            let table = row.get::<String>(2)?;
            let sql = row.get::<Option<String>>(3)?;
            if kind == "index"
                && sql.is_none()
                && name.starts_with("sqlite_autoindex_")
                && (expected.contains(table.as_str()) || extra_tables.contains(&table))
            {
                continue;
            }
            let (expected_table, expected_sql) = objects
                .remove(&(kind, name))
                .ok_or_else(|| anyhow::anyhow!("unexpected native projection DDL object"))?;
            ensure!(
                table == expected_table
                    && sql
                        .as_deref()
                        .is_some_and(|sql| crate::db::turso_native::norm_ddl(sql)
                            == crate::db::turso_native::norm_ddl(&expected_sql)),
                "incompatible exact native projection DDL"
            );
        }
        ensure!(
            objects.is_empty(),
            "missing exact native projection DDL objects"
        );
        drop(rows);
        if !allocators.is_empty() {
            let mut rows = conn
                .query("SELECT name,seq FROM sqlite_sequence", ())
                .await?;
            let mut seen = BTreeSet::new();
            while let Some(row) = rows.next().await? {
                let name = row.get::<String>(0)?;
                let seq = row.get::<i64>(1)?;
                ensure!(
                    allocators.contains(&name) && seen.insert(name) && (0..i64::MAX).contains(&seq),
                    "unexpected or invalid projected allocator ledger entry"
                );
            }
        }
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(conn).await?,
            "native runtime projection requires exact URL revision pair"
        );
        Ok(())
    }
}

/// In-memory, test-only proof from the existing independently audited
/// corrective projection fixture. It is not a full import receipt, and
/// does not create _turso_migration_meta on the selected runtime file.
/// Only the child composition test that compares all typed selected rows,
/// DDL, allocator floors and FK closure may construct it. Not persisted,
/// not a production admission or process-restart certificate.
#[cfg(all(test, feature = "search-turso"))]
#[derive(Clone)]
pub(crate) struct AuditedProjectionProof {
    native: turso::Database,
    plan: NativeProjectionPlan,
    origin_snapshot: String,
    capture_seq: i64,
    scope: i64,
    receipt_sha256: String,
}

#[cfg(all(test, feature = "search-turso"))]
impl AuditedProjectionProof {
    /// Used only by the durable witness loader after it has verified a
    /// separately pinned activation manifest and source migration receipt.
    pub(crate) fn from_durable_witness(
        native: turso::Database,
        plan: NativeProjectionPlan,
        origin_snapshot: String,
        capture_seq: i64,
        scope: i64,
        receipt_sha256: String,
    ) -> Self {
        Self {
            native,
            plan,
            origin_snapshot,
            capture_seq,
            scope,
            receipt_sha256,
        }
    }
    pub(crate) fn plan(&self) -> NativeProjectionPlan {
        self.plan
    }
    pub(crate) fn database(&self) -> turso::Database {
        self.native.clone()
    }
    pub(crate) fn scope(&self) -> i64 {
        self.scope
    }
    pub(crate) fn receipt_sha256(&self) -> &str {
        &self.receipt_sha256
    }
    pub(crate) fn matches(&self, snapshot: &str, capture: i64) -> bool {
        self.origin_snapshot == snapshot && self.capture_seq == capture
    }
    pub(crate) async fn validate_initial(&self) -> anyhow::Result<()> {
        ensure!(
            self.plan.gemma_generation_floor.is_some() && self.plan.voice_queue_floor.is_some(),
            "revision proof requires complete corrective21 search source"
        );
        let conn = self.native.connect()?;
        self.validate_initial_on(&conn).await
    }
    pub(crate) async fn validate_initial_on(&self, conn: &turso::Connection) -> anyhow::Result<()> {
        ensure!(
            self.plan.gemma_generation_floor.is_some() && self.plan.voice_queue_floor.is_some(),
            "revision proof requires complete corrective21 search source"
        );
        self.plan.validate_relations(conn).await?;
        self.validate_document_receipts(conn).await?;
        self.validate_rag_floors(conn, true).await?;
        self.validate_shadow_queue_origin(conn, true).await?;
        self.plan
            .validate_passive_historical_preservation(conn)
            .await?;
        self.plan.validate_shadow_retention(conn, true).await?;
        self.plan.validate_full_cursed_fixture(conn, true).await?;
        self.plan
            .validate_profile_observation_floor(conn, true)
            .await?;
        self.verify_no_import_marker(conn).await
    }
    pub(crate) async fn validate_restart(
        &self,
        conn: &turso::Connection,
        program: std::collections::BTreeMap<(String, String), (String, String)>,
    ) -> anyhow::Result<()> {
        ensure!(
            self.plan.gemma_generation_floor.is_some()
                && self.plan.voice_queue_floor.is_some()
                && self.plan.qr_revision_floor.is_some()
                && !self.plan.topword_reply_intents,
            "durable witness is limited to qualified corrective21"
        );
        self.plan.validate_exact_objects(conn, program).await?;
        self.validate_document_receipts(conn).await?;
        self.validate_rag_floors(conn, false).await?;
        self.validate_shadow_queue_origin(conn, false).await?;
        self.plan
            .validate_passive_historical_preservation(conn)
            .await?;
        self.plan.validate_shadow_retention(conn, false).await?;
        self.plan.validate_full_cursed_fixture(conn, false).await?;
        self.plan
            .validate_profile_observation_floor(conn, false)
            .await?;
        self.verify_no_import_marker(conn).await?;
        // Exact audited lower bounds: unlike the initial typed row audit,
        // accepted runtime mutations may legitimately advance these floors.
        for (table, floor) in [
            ("telegram_messages", self.plan.archive.message),
            ("telegram_message_edits", self.plan.archive.edit),
            ("telegram_message_reactions", self.plan.archive.reaction),
            ("telegram_chat_member_events", self.plan.archive.member),
            (
                "telegram_qr_scan_jobs",
                self.plan.qr_revision_floor.unwrap(),
            ),
            (
                "voice_transcription_jobs",
                self.plan.voice_queue_floor.unwrap(),
            ),
        ] {
            let mut rows = conn
                .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
                .await?;
            let actual = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing audited runtime sequence floor"))?
                .get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none() && actual >= floor && actual < i64::MAX,
                "regressed runtime sequence floor for {table}"
            );
            drop(rows);
            // These fixed table names all have the exact checked id DDL.
            let mut rows = conn
                .query(&format!("SELECT COALESCE(max(id),0) FROM {table}"), ())
                .await?;
            let highest = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing runtime allocator maximum"))?
                .get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none() && actual >= highest,
                "runtime sequence below present IDs for {table}"
            );
        }
        let mut rows = conn
            .query(
                "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
                (),
            )
            .await?;
        let actual = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing durable Gemma clock"))?
            .get::<i64>(0)?;
        ensure!(
            rows.next().await?.is_none()
                && actual >= self.plan.gemma_generation_floor.unwrap()
                && actual < i64::MAX,
            "regressed or exhausted Gemma generation"
        );
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT COALESCE(max(claim_generation),0) FROM telegram_message_embeddings_gemma2",
                (),
            )
            .await?;
        let highest = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing runtime generation maximum"))?
            .get::<i64>(0)?;
        ensure!(
            rows.next().await?.is_none() && actual >= highest,
            "Gemma clock below present claims"
        );
        drop(rows);
        let mut violations = conn.query("PRAGMA foreign_key_check", ()).await?;
        ensure!(
            violations.next().await?.is_none(),
            "projection restart FK violation"
        );
        Ok(())
    }
    async fn validate_shadow_queue_origin(
        &self,
        conn: &turso::Connection,
        initial: bool,
    ) -> anyhow::Result<()> {
        let Some(floor) = self.plan.shadow_queue_floor else {
            return Ok(());
        };
        self.plan.validate_shadow_queue_receipt(
            &self.receipt_sha256,
            &self.origin_snapshot,
            self.capture_seq,
        )?;
        if initial && self.plan.rag_source == NativeRagSource::CursedTerminalLegacyFixtureV1 {
            let mut rows = conn.query("SELECT count(*),sum(CASE WHEN status='done' THEN 1 ELSE 0 END),sum(CASE WHEN status='dead' THEN 1 ELSE 0 END) FROM telegram_update_inbox", ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing terminal synthetic legacy census"))?;
            ensure!(
                row.get::<i64>(0)? == 4
                    && row.get::<i64>(1)? == 1
                    && row.get::<i64>(2)? == 3
                    && rows.next().await?.is_none(),
                "wrong terminal synthetic legacy census"
            );
        }
        // Exact independently pinned full synthetic source, selected through
        // typed bag comparison. Not an old selected witness or actual import.
        ensure!(
            self.scope == CORRECTIVE_SYNTHETIC_CHAT,
            "combined synthetic shadow origin mismatch"
        );
        let mut rows = conn
            .query(
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_url_shadow_refresh_jobs'",
                (),
            )
            .await?;
        let value = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing shadow queue allocator"))?
            .get::<i64>(0)?;
        ensure!(
            rows.next().await?.is_none()
                && value >= floor
                && value < i64::MAX
                && (!initial || value == floor),
            "combined shadow queue allocator mismatch"
        );
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT COALESCE(max(id),0),count(*) FROM telegram_url_shadow_refresh_jobs",
                (),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing shadow queue census"))?;
        ensure!(
            row.get::<i64>(0)? <= value
                && (!initial || row.get::<i64>(1)? == 3)
                && rows.next().await?.is_none(),
            "combined shadow queue source count/allocator mismatch"
        );
        drop(rows);
        let mut rows=conn.query("SELECT 1 FROM telegram_url_shadow_refresh_jobs WHERE chat_id<>? OR instance_id NOT IN ('fixture-a','fixture-b') LIMIT 1",(self.scope,)).await?;
        ensure!(
            rows.next().await?.is_none(),
            "foreign combined synthetic shadow queue scope"
        );
        Ok(())
    }
    async fn validate_rag_floors(
        &self,
        conn: &turso::Connection,
        initial: bool,
    ) -> anyhow::Result<()> {
        let Some(floors) = self.plan.rag else {
            return Ok(());
        };
        if initial && self.plan.rag_source.is_empty_cursed() {
            for table in ["post_comment_jobs", "post_history_entries"] {
                let mut nonempty = conn
                    .query(&format!("SELECT 1 FROM {table} LIMIT 1"), ())
                    .await?;
                ensure!(
                    nonempty.next().await?.is_none(),
                    "audited fresh RAG source is nonempty"
                );
            }
            // Synthetic empty history has no discussion row to establish a
            // scope; bind only to a selected archive discussion that exists.
            let mut rows = conn
                .query(
                    "SELECT 1 FROM telegram_messages WHERE chat_id=? LIMIT 1",
                    (self.scope,),
                )
                .await?;
            ensure!(
                rows.next().await?.is_some(),
                "empty RAG source has no selected archive discussion"
            );
        }
        let mut bad = conn.query("SELECT 1 FROM post_history_entries h LEFT JOIN post_comment_jobs j ON j.id=h.post_comment_job_id WHERE j.id IS NULL OR j.discussion_chat_id<>?1 OR j.source_channel_id<>h.source_channel_id OR j.source_message_id<>h.source_message_id LIMIT 1", (self.scope,)).await?;
        ensure!(
            bad.next().await?.is_none(),
            "RAG proof contains foreign or inconsistent history"
        );
        drop(bad);
        for (table, floor) in [
            ("post_comment_jobs", floors.parent),
            ("post_history_entries", floors.history),
        ] {
            let mut rows = conn
                .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
                .await?;
            let actual = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing audited RAG allocator"))?
                .get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none()
                    && actual >= floor
                    && actual < i64::MAX
                    && (!initial || actual == floor),
                "RAG allocator lower bound/initial proof mismatch"
            );
            drop(rows);
            let mut rows = conn
                .query(&format!("SELECT COALESCE(max(id),0) FROM {table}"), ())
                .await?;
            let highest = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing RAG maximum"))?
                .get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none() && actual >= highest,
                "RAG allocator below present IDs"
            );
        }
        Ok(())
    }
    async fn validate_document_receipts(&self, _conn: &turso::Connection) -> anyhow::Result<()> {
        if self.plan.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3 {
            #[cfg(feature = "voice")]
            crate::features::voice::repo::embedded::validate_document_receipts(_conn).await?;
            #[cfg(not(feature = "voice"))]
            anyhow::bail!("document v3 requires compiled voice qualification");
        }
        Ok(())
    }
    pub(crate) async fn verify_no_import_marker(
        &self,
        conn: &turso::Connection,
    ) -> anyhow::Result<()> {
        let mut rows = conn
            .query(
                "SELECT name FROM sqlite_schema WHERE name='_turso_migration_meta'",
                (),
            )
            .await?;
        ensure!(
            rows.next().await?.is_none(),
            "partial projection must not masquerade as full import"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_covers_exact_verified_unified_source_relations() {
        let source: serde_json::Value = serde_json::from_str(include_str!(
            "../../tools/turso-migration/real-schema/unified-fixture-expected.json"
        ))
        .unwrap();
        let expected: BTreeSet<_> = source["table_counts"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let actual: BTreeSet<_> = UNIFIED_RELATION_CAPABILITIES
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), UNIFIED_RELATION_CAPABILITIES.len());
        let plan = NativeProjectionPlan {
            archive: NativeArchiveFloors {
                message: 16,
                edit: 3,
                reaction: 8,
                member: 6,
            },
            qr_revision_floor: Some(5),
            gemma_generation_floor: None,
            voice_queue_floor: Some(10),
            voice_epoch: NativeVoiceProjectionEpoch::PreviewV2,
            topword_reply_intents: false,
            stats_reply_pages: false,
            rag: None,
            rag_source: NativeRagSource::CorrectiveV3,
            profile_observation_floor: None,
            shadow_queue_floor: None,
            passive_historical: false,
            shadow_observation_retention: false,
            ingress_receipt_v7: false,
            ingress_receipt_v8: false,
            ingress_receipt_v9: false,
            ingress_receipt_v10: false,
            ingress_receipt_v11: false,
            ingress_receipt_v12: false,
        };
        #[cfg(feature = "search-turso")]
        {
            let terminal = NativeProjectionPlan {
                rag_source: NativeRagSource::CursedTerminalLegacyFixtureV1,
                ..plan
            };
            assert!(!terminal.full_cursed_fixture());
            assert_ne!(terminal.corrective_manifest(), plan.corrective_manifest());
            assert!(
                terminal
                    .validate_shadow_queue_receipt(
                        "fb4654d057e0064d06d0afba5c966e53659759e2ed3e0e7db2a6c94850e038b8",
                        "9cc1a5a22dbe4d8a2eb069ebdb5ea46a24178db9fc8153df78efc9c4d442b595",
                        0,
                    )
                    .is_err()
            );
            assert!(
                terminal
                    .validate_shadow_queue_receipt(&"1".repeat(64), &"2".repeat(64), 0)
                    .is_err()
            );
        }
        let selected = plan.tables();
        assert_eq!(selected.len(), 20);
        let (allocators, engine) = plan.engine_allocator_objects().unwrap();
        assert_eq!(allocators.len(), 7);
        assert_eq!(engine.len(), 8);
        assert!(engine.contains_key(&(
            "table".into(),
            "__turso_internal_seq___turso_internal_autoincrement_telegram_messages".into()
        )));
        assert!(!engine.contains_key(&(
            "table".into(),
            "__turso_internal_seq___turso_internal_autoincrement_telegram_reports".into()
        )));
        let objects = plan.objects().unwrap();
        assert_eq!(
            objects.keys().filter(|(kind, _)| kind == "table").count(),
            20
        );
        for omitted in [
            "telegram_message_embeddings",
            "sticker_message_embeddings",
            "telegram_url_shadow_refresh_jobs",
            "moderation_decision_jobs",
            "telegram_reports",
            "ask_runs",
            "chat_research_runs",
            "post_history_entries",
        ] {
            assert!(!selected.contains(omitted));
        }
        let v2 = NativeProjectionPlan {
            gemma_generation_floor: Some(11),
            ..plan
        };
        let roles = corrective_relations().collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(roles.len(), 66);
        assert_eq!(
            roles["ask_gateway_delivery"],
            RelationCapability::AskSeparateStage
        );
        assert_eq!(
            roles["telegram_reports"],
            RelationCapability::ReportRepositoryOnly
        );
        assert_eq!(v2.tables().len(), 21);
        assert!(v2.tables().contains("telegram_gemma2_claim_clock"));
        assert!(!v2.tables().contains("ask_gateway_delivery"));
        assert_eq!(
            v2.objects()
                .unwrap()
                .keys()
                .filter(|(k, _)| k == "table")
                .count(),
            21
        );
        let queue = (
            "table".to_owned(),
            "telegram_message_embeddings_gemma2".to_owned(),
        );
        assert!(!objects[&queue].1.contains("claim_generation"));
        assert!(v2.objects().unwrap()[&queue].1.contains("claim_generation"));
        assert!(
            NativeProjectionPlan {
                qr_revision_floor: None,
                ..v2
            }
            .objects()
            .is_err()
        );
        let v3 = NativeProjectionPlan {
            voice_epoch: NativeVoiceProjectionEpoch::DocumentV3,
            voice_queue_floor: Some(15),
            ..v2
        };
        let v2_objects = v2.objects().unwrap();
        let v3_objects = v3.objects().unwrap();
        assert_eq!(v2.tables(), v3.tables());
        let changed: Vec<_> = v2_objects
            .iter()
            .filter(|(k, v)| v3_objects.get(*k) != Some(*v))
            .map(|(k, _)| (*k).clone())
            .collect();
        assert_eq!(v2_objects.len(), v3_objects.len());
        assert_eq!(
            changed,
            vec![("table".into(), "voice_transcription_jobs".into())]
        );
        assert!(
            v3_objects[&("table".into(), "voice_transcription_jobs".into())]
                .1
                .contains("full_text_delivery_state")
        );
        assert!(
            NativeProjectionPlan {
                voice_queue_floor: None,
                ..v3
            }
            .objects()
            .is_err()
        );
        assert!(
            NativeProjectionPlan {
                topword_reply_intents: true,
                ..v3
            }
            .objects()
            .is_err()
        );
        assert!(
            NativeProjectionPlan {
                gemma_generation_floor: None,
                ..v3
            }
            .objects()
            .is_err()
        );

        // Preserve the exact old v2 plan wire shape; do not infer v3 from
        // a higher queue floor. An old witness cannot silently upgrade.
        let old_json = serde_json::json!({
            "archive": v2.archive,
            "qr_revision_floor": v2.qr_revision_floor,
            "gemma_generation_floor": v2.gemma_generation_floor,
            "voice_queue_floor": v2.voice_queue_floor,
            "topword_reply_intents": false,
        });
        assert_eq!(serde_json::to_value(v2).unwrap(), old_json);
        assert_eq!(
            serde_json::from_value::<NativeProjectionPlan>(old_json.clone()).unwrap(),
            v2
        );
        let mut v3_json = serde_json::to_value(v3).unwrap();
        assert!(v3_json.get("stats_reply_pages").is_none());
        let pages = NativeProjectionPlan {
            topword_reply_intents: true,
            stats_reply_pages: true,
            ..v2
        };
        let pages_json = serde_json::to_value(pages).unwrap();
        assert_eq!(pages_json["stats_reply_pages"], true);
        assert_eq!(
            serde_json::from_value::<NativeProjectionPlan>(pages_json).unwrap(),
            pages
        );
        assert!(
            NativeProjectionPlan {
                stats_reply_pages: true,
                ..v2
            }
            .objects()
            .is_err()
        );
        assert_eq!(v3_json["voice_epoch"], "document_v3");
        assert_eq!(
            serde_json::from_value::<NativeProjectionPlan>(v3_json.clone()).unwrap(),
            v3
        );
        v3_json["voice_epoch"] = "unknown_epoch".into();
        assert!(serde_json::from_value::<NativeProjectionPlan>(v3_json).is_err());
        #[cfg(feature = "search-turso")]
        {
            assert_eq!(v2.durable_witness_version(), 1);
            assert_eq!(v3.durable_witness_version(), 2);
            assert_ne!(v2.corrective_manifest(), v3.corrective_manifest());
        }
        let topology: serde_json::Value = serde_json::from_str(include_str!(
            "../../tools/turso-migration/real-schema/unified-source-topology.json"
        ))
        .unwrap();
        for edge in topology["physical_fk_edges"].as_array().unwrap() {
            let child = edge[0].as_str().unwrap();
            let parent = edge[1].as_str().unwrap();
            assert!(
                !selected.contains(child) || selected.contains(parent),
                "missing FK parent {child}->{parent}"
            );
        }
    }
}

#[cfg(all(test, feature = "voice"))]
mod composition_tests;
