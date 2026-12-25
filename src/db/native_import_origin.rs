//! Private read-only origin planner. Compiled only by the explicit
//! turso-origin-audit feature; never registered by app::run or any route.
//! An approved metadata digest is external evidence, not a storage receipt.
//! No path, DB handle, DTO, provider or writable capability escapes here.
#![allow(dead_code)] // Private caller is deliberately not yet a runtime entry.

use crate::features::{
    lexical_profile::PgWholeWordProfile,
    memory::embedding::{
        EMBEDDINGGEMMA2_MODEL_ID, EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX,
        EMBEDDINGGEMMA2_RAG_QUERY_PREFIX,
    },
    search_turso::readiness::PgSearchLexicalPin,
};
use anatase_turso_migration::turso::post_floor::{
    PostFloorAuditInputs, VerifiedCursedReadOnlyOrigin, verify_cursed_read_only_origin_with_legacy,
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

mod actual_cursor;
mod actual_initial_fragments;
mod actual_legacy_guard;
mod actual_receipt_schema;
mod full_catalogue;

#[cfg(unix)]
mod staging_reservation;
#[cfg(unix)]
pub(crate) use actual_cursor::apply_v4_plain_text as commit_actual_synthetic_observation;
#[cfg(unix)]
pub(crate) use staging_reservation::{
    ActualCommittedDispatch, ActualHealthArchiveRequest, ActualMembershipOperation,
    ActualProfileOperation, ActualSyntheticRuntimeOwner, MockRuntimeAdmission,
    RetainedSyntheticRequest,
};

const METADATA_FORMAT: &str = "anatase-cursed-readonly-profile-metadata-v1";

// Exact required effective flags for this one Cursed shape. No inferred
// defaults, no omitted/unknown flag and no disabling the public contract to
// fit an older synthetic config gate. A separately reviewed extractor must
// map the actual nonsecret config observation to this complete inventory.
const FLAGS: &[(&str, bool)] = &[
    ("chat.ingest", true),
    ("chat.stats", true),
    ("chat.voice", true),
    ("chat.ask", false),
    ("chat.moderation", false),
    ("chat.manual_moderation", false),
    ("chat.reports", false),
    ("chat.review_destination", false),
    ("chat.delete_join_leave_messages", false),
    ("chat.ephemeral_command_replies", false),
    ("chat.welcome_configured", false),
    ("chat.farewell_configured", false),
    ("new_user_audit", false),
    ("avatar_embeddings", false),
    ("flood_shadow", false),
    ("send_owner_preview", false),
    ("chat_retrieval_embeddings", true),
    ("chat_retrieval_shadow", true),
    ("chat_retrieval_evidence", true),
    ("rag", true),
    ("search", false),
    ("youtube_subtitles", false),
    ("voice.enabled", true),
    ("voice.auto_transcribe", false),
    ("voice.send_full_file", true),
    ("voice.asr_shadow", false),
    ("community.voice.enabled", true),
    ("community.voice.private", false),
    ("ask.enabled", false),
    ("community.ask.enabled", false),
    ("ask.gateway.private_messages", false),
    ("ask.gateway.mention", false),
    ("ask.gateway.reply_to_bot", false),
    ("first_comment", false),
    ("manual_moderation", false),
    ("moderation", false),
    ("moderation.decision", false),
    ("moderation.decision.sticker_embeddings", false),
    ("moderation.local_cascade", false),
    ("moderation.cas", false),
    ("moderation.enforce", false),
    ("moderation.captcha", false),
    ("moderation.linear_spam", false),
    ("moderation.embedding_spam", false),
    ("moderation.reputation", false),
    ("moderation.qr_evidence", false),
    ("moderation.url_feed", false),
    ("spam_reputation", false),
    ("public_mcp", true),
    ("ask_memory_expiry_required", true),
];

#[derive(Deserialize)]
#[cfg_attr(test, derive(serde::Serialize, Clone))]
#[serde(deny_unknown_fields)]
struct Metadata {
    format: String,
    snapshot_id: String,
    capture_seq: i64,
    approved_post_floor_pins_sha256: String,
    native_manifest_file_sha256: String,
    source_database: String,
    source_database_oid: i64,
    instance_id: String,
    bot_id: i64,
    scope_chat_id: i64,
    managed_chat_ids: Vec<i64>,
    scoped_messages: usize,
    scoped_ready_gemma2: usize,
    scoped_projected_ready_vectors: usize,
    // These are independently approved evidence references, not tokens
    // asserted by the importer or a replacement for the source audit.
    scope_audit_sha256: String,
    lexical_audit_sha256: String,
    vector_audit_sha256: String,
    lexical: PgSearchLexicalPin,
    #[serde(deserialize_with = "unique_flags")]
    effective_flags: BTreeMap<String, bool>,
    chat_embedding_model: String,
    rag_embedding_model: String,
    chat_query_prefix: String,
    chat_document_prefix: String,
    rag_query_prefix: String,
    rag_document_prefix: String,
    chat_endpoint_class: String,
    rag_endpoint_class: String,
    chat_embedding_batch_size: usize,
    chat_embedding_poll_sec: u64,
    chat_embedding_timeout_sec: u64,
    rag_embedding_timeout_sec: u64,
    voice_asr_provider: String,
    voice_asr_model: String,
    profile_refresh_concurrency: usize,
}

fn unique_flags<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, bool>, D::Error> {
    use serde::de::{Error, MapAccess, Visitor};
    struct FlagsVisitor;
    impl<'de> Visitor<'de> for FlagsVisitor {
        type Value = BTreeMap<String, bool>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("exact uniquely named effective flags")
        }
        fn visit_map<A: MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut flags = BTreeMap::new();
            while let Some((name, value)) = map.next_entry::<String, bool>()? {
                if flags.insert(name, value).is_some() {
                    return Err(A::Error::custom("duplicate effective flag"));
                }
            }
            Ok(flags)
        }
    }
    deserializer.deserialize_map(FlagsVisitor)
}

/// Caller owns the independently selected destination identity. The
/// metadata cannot select scope or bot on the caller's behalf.
struct SelectedScope<'a> {
    instance_id: &'a str,
    bot_id: i64,
    chat_id: i64,
}

/// Existing aggregate-only evidence bytes supplied separately by the
/// operator. Their identities must match the independently approved metadata;
/// no raw archive or provider/config secret may be passed here.
struct EvidenceArtifacts<'a> {
    scope_audit: &'a [u8],
    lexical_audit: &'a [u8],
    vector_audit: &'a [u8],
}

struct ApprovedMetadata {
    value: Metadata,
    lexical: PgWholeWordProfile,
    approved_sha256: String,
}

fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn valid_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn verify_metadata(
    raw: &[u8],
    approved_sha: &str,
    scope: &SelectedScope<'_>,
    evidence: &EvidenceArtifacts<'_>,
) -> Result<ApprovedMetadata> {
    ensure!(
        raw.len() <= 16_384 && valid_sha(approved_sha) && sha(raw) == approved_sha,
        "independent profile metadata pin mismatch"
    );
    let value: Metadata = serde_json::from_slice(raw)
        .map_err(|_| anyhow::anyhow!("invalid private profile metadata"))?;
    ensure!(
        value.format == METADATA_FORMAT
            && valid_sha(&value.snapshot_id)
            && value.capture_seq >= 0
            && valid_sha(&value.approved_post_floor_pins_sha256)
            && valid_sha(&value.native_manifest_file_sha256)
            && valid_sha(&value.scope_audit_sha256)
            && valid_sha(&value.lexical_audit_sha256)
            && valid_sha(&value.vector_audit_sha256)
            && !value.source_database.is_empty()
            && value.source_database_oid > 0,
        "unqualified private profile provenance"
    );
    for (bytes, expected) in [
        (evidence.scope_audit, &value.scope_audit_sha256),
        (evidence.lexical_audit, &value.lexical_audit_sha256),
        (evidence.vector_audit, &value.vector_audit_sha256),
    ] {
        ensure!(
            !bytes.is_empty() && bytes.len() <= 1_048_576 && sha(bytes) == *expected,
            "private profile supporting evidence pin mismatch"
        );
    }
    ensure!(
        !scope.instance_id.trim().is_empty()
            && scope.bot_id > 0
            && scope.chat_id < 0
            && value.instance_id == scope.instance_id
            && value.bot_id == scope.bot_id
            && value.scope_chat_id == scope.chat_id
            && value.managed_chat_ids == [scope.chat_id]
            && value.scoped_messages > 0
            && value.scoped_ready_gemma2 <= value.scoped_messages
            && value.scoped_projected_ready_vectors <= value.scoped_ready_gemma2,
        "private profile scope mismatch"
    );
    let flags: BTreeMap<_, _> = FLAGS
        .iter()
        .map(|(key, value)| ((*key).to_owned(), *value))
        .collect();
    ensure!(
        value.effective_flags == flags,
        "private Cursed effective flags mismatch"
    );
    ensure!(
        value.chat_embedding_model == EMBEDDINGGEMMA2_MODEL_ID
            && value.rag_embedding_model == EMBEDDINGGEMMA2_MODEL_ID
            && value.chat_query_prefix == EMBEDDINGGEMMA2_RAG_QUERY_PREFIX
            && value.rag_query_prefix == EMBEDDINGGEMMA2_RAG_QUERY_PREFIX
            && value.chat_document_prefix == EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX
            && value.rag_document_prefix == EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX
            && value.chat_endpoint_class == "credential-free-http-loopback"
            && value.rag_endpoint_class == "credential-free-http-loopback"
            && value.chat_embedding_batch_size == 16
            && value.chat_embedding_poll_sec == 5
            && value.chat_embedding_timeout_sec == 60
            && value.rag_embedding_timeout_sec > 0
            && value.voice_asr_provider == "gemini"
            && !value.voice_asr_model.trim().is_empty()
            && value.profile_refresh_concurrency > 0,
        "private Cursed model or scheduling metadata mismatch"
    );
    let lexical = value.lexical.verify()?;
    Ok(ApprovedMetadata {
        value,
        lexical,
        approved_sha256: approved_sha.into(),
    })
}

#[derive(Debug, PartialEq, Eq)]
struct RequiredNativeFloors {
    message: i64,
    edit: i64,
    reaction: i64,
    member: i64,
    voice: i64,
    retained_qr: i64,
    retained_shadow: i64,
    rag_parent: i64,
    rag_history: i64,
    observation_first_candidate: i64,
    gemma2_generation: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SourceBlocker {
    ReadyModelMismatch,
    ReadyPayloadMissing,
    NonReadyPayloadRetained,
    IncompleteProcessingClaim,
    RetainedNonProcessingLease,
    NegativeAttempts,
    GemmaClockInvalid,
    RagNotEmpty,
    RagAllocatorNotFresh,
    ProjectedCoverageIncomplete,
    LegacyPendingReconciliation,
}

// Evidence only, not a revision plan, writable owner, serialized receipt or
// permission to serve. Existing actual source can have explicit blockers.
struct ReadOnlyCursedStartupEvidence {
    origin: VerifiedCursedReadOnlyOrigin,
    metadata: ApprovedMetadata,
    floors: RequiredNativeFloors,
    catalogue: full_catalogue::Full66CatalogueContract,
    blockers: BTreeSet<SourceBlocker>,
}
impl ReadOnlyCursedStartupEvidence {
    fn source_compatible(&self) -> bool {
        self.blockers.is_empty()
    }
}

/// Distinct full66 source identity for the same held, verified, read-only
/// owner-initialized transaction. Only the exact private controller can
/// construct it from retained source/personal context and verified discovery.
/// No Database, lock, mutable owner or admission capability is carried here.
#[cfg(unix)]
#[derive(Clone)]
pub(crate) struct ActualFull66RevisionSource {
    snapshot: String,
    capture: i64,
    bot: i64,
    chat: i64,
    revision_epoch: String,
    program_sha256: String,
    source_binding_sha256: String,
    personal_binding: String,
    lexical_profile: crate::features::lexical_profile::PgLexicalProfile,
    owner_receipt_sha256: String,
    canonical: std::sync::Arc<crate::db::personal_words::Objects>,
    native_manifest: anatase_turso_migration::native_schema::NativeSchemaManifest,
    owner: actual_cursor::GenesisOwnerFacts,
}
#[cfg(unix)]
impl ActualFull66RevisionSource {
    pub(crate) fn matches_origin(&self, snapshot: &str, capture: i64) -> bool {
        self.snapshot == snapshot && self.capture == capture
    }
    pub(crate) fn snapshot(&self) -> &str {
        &self.snapshot
    }
    pub(crate) fn capture(&self) -> i64 {
        self.capture
    }
    /// Cold actual schema verification uses the exact independently sealed
    /// full source manifest and authored runtime overlay, not observed DDL.
    pub(crate) async fn verify_cold_schema_on(&self, conn: &turso::Connection) -> Result<()> {
        let overlay = anatase_turso_migration::turso::post_floor::ActualInitialOverlay::from_authored_objects(&self.canonical)?;
        anatase_turso_migration::turso::post_floor::verify_actual_runtime_schema_on(
            conn,
            &self.native_manifest,
            &overlay,
        )
        .await
    }
    /// Mock-only gate: source/applied personal epochs must agree. Polling is
    /// still not qualified, so the exact discovery owner/cursor stays fixed.
    pub(crate) async fn verify_mock_owner_on(&self, conn: &turso::Connection) -> Result<()> {
        actual_cursor::verify_discovery_owner_on(conn, &self.owner).await?;
        crate::db::personal_words::require_actual_shared_personal_epoch(
            conn,
            self.chat,
            &self.personal_binding,
        )
        .await?;
        Ok(())
    }
    pub(crate) fn personal_context(
        &self,
    ) -> (
        i64,
        crate::features::lexical_profile::PgLexicalProfile,
        &str,
    ) {
        (self.chat, self.lexical_profile, &self.personal_binding)
    }
    pub(crate) fn scope_chat(&self) -> i64 {
        self.chat
    }
    pub(crate) fn revision_epoch(&self) -> &str {
        &self.revision_epoch
    }
    pub(crate) fn program_sha256(&self) -> &str {
        &self.program_sha256
    }
    pub(crate) fn canonical_objects(&self) -> &crate::db::personal_words::Objects {
        &self.canonical
    }
    /// Cold actual verification compares the already verified discovery row
    /// again plus the exact source/applied personal epoch. This read-only
    /// source variant does not pretend to support live cursor advancement.
    pub(crate) async fn verify_initialized_owner_on(&self, conn: &turso::Connection) -> Result<()> {
        actual_cursor::verify_discovery_owner_on(conn, &self.owner).await?;
        ensure!(
            crate::db::personal_words::require_actual_shared_personal_epoch(
                conn,
                self.chat,
                &self.personal_binding
            )
            .await?
                == 0,
            "actual initialized personal epoch changed"
        );
        Ok(())
    }
    pub(crate) fn verification_digest(
        &self,
        token: &crate::features::search_turso::native_revision::RevisionToken,
    ) -> Result<String> {
        // Separate actual receipt provenance without relabeling it as a
        // partial-projection receipt or changing old RevisionToken bytes.
        Ok(sha(&serde_json::to_vec(&(
            "anatase-actual-full66-revision-verified-v1",
            self.bot,
            self.chat,
            &self.source_binding_sha256,
            &self.owner_receipt_sha256,
            token,
        ))?))
    }
}

fn require_origin_binding(
    origin: &VerifiedCursedReadOnlyOrigin,
    metadata: &ApprovedMetadata,
) -> Result<()> {
    let m = &metadata.value;
    let h = origin.header();
    let s = &origin.sequences().evidence;
    let a = origin.storage();
    ensure!(
        h.snapshot_id == m.snapshot_id
            && h.watermark_change_seq == m.capture_seq
            && a.approved_pins_sha256 == m.approved_post_floor_pins_sha256
            && origin.native_manifest_file_sha256() == m.native_manifest_file_sha256
            && s.source_database == m.source_database
            && s.source_database_oid == m.source_database_oid
            && origin.scope_chat_id() == m.scope_chat_id
            && origin
                .legacy_inbox_disposition()
                .is_some_and(|r| r.matches_scope(m.bot_id, m.scope_chat_id))
            && origin.scoped_messages() == m.scoped_messages
            && origin.scoped_ready_gemma2() == m.scoped_ready_gemma2
            && a.table_counts.len() == 66
            && a.foreign_keys == 32
            && a.serial_floors == 32
            && a.observation_allocator_verified
            && !a.writable_target_supported,
        "immutable origin and approved profile evidence differ"
    );
    Ok(())
}

fn derive_floors(origin: &VerifiedCursedReadOnlyOrigin) -> Result<RequiredNativeFloors> {
    let report = origin.floors();
    let floor = |table: &str| -> Result<i64> {
        let f = report
            .serial_floors
            .iter()
            .find(|f| f.table == table)
            .context("missing verified allocator floor")?;
        ensure!(
            (1..i64::MAX).contains(&f.installed_floor),
            "invalid verified allocator floor"
        );
        Ok(f.installed_floor)
    };
    Ok(RequiredNativeFloors {
        message: floor("telegram_messages")?,
        edit: floor("telegram_message_edits")?,
        reaction: floor("telegram_message_reactions")?,
        member: floor("telegram_chat_member_events")?,
        voice: floor("voice_transcription_jobs")?,
        retained_qr: floor("telegram_qr_scan_jobs")?,
        retained_shadow: floor("telegram_url_shadow_refresh_jobs")?,
        rag_parent: floor("post_comment_jobs")?,
        rag_history: floor("post_history_entries")?,
        observation_first_candidate: report.observation_first_candidate,
        gemma2_generation: origin.rag().gemma2_clock,
    })
}

fn source_blockers(
    origin: &VerifiedCursedReadOnlyOrigin,
    metadata: &ApprovedMetadata,
) -> BTreeSet<SourceBlocker> {
    let rag = origin.rag();
    let floors = origin.floors();
    let sequences = &origin.sequences().evidence.sequences;
    let m = &metadata.value;
    let mut blockers = BTreeSet::new();
    for (condition, blocker) in [
        (
            rag.ready_wrong_model != 0,
            SourceBlocker::ReadyModelMismatch,
        ),
        (
            rag.ready_missing_payload != 0,
            SourceBlocker::ReadyPayloadMissing,
        ),
        (
            rag.nonready_payload_retained != 0,
            SourceBlocker::NonReadyPayloadRetained,
        ),
        (
            rag.processing_incomplete_claim != 0,
            SourceBlocker::IncompleteProcessingClaim,
        ),
        (
            rag.nonprocessing_retained_lease != 0,
            SourceBlocker::RetainedNonProcessingLease,
        ),
        (rag.negative_attempts != 0, SourceBlocker::NegativeAttempts),
        (
            rag.gemma2_clock < rag.gemma2_max_retained_generation
                || !(0..i64::MAX).contains(&rag.gemma2_clock),
            SourceBlocker::GemmaClockInvalid,
        ),
        (
            !["post_comment_jobs", "post_history_entries"]
                .iter()
                .all(|table| rag.historical_job_counts.get(*table) == Some(&0)),
            SourceBlocker::RagNotEmpty,
        ),
        (
            !["post_comment_jobs", "post_history_entries"]
                .iter()
                .all(|table| {
                    sequences.iter().any(|seq| {
                        seq.table_name == *table
                            && seq.column_name == "id"
                            && seq.last_value == 1
                            && !seq.is_called
                    }) && floors
                        .serial_floors
                        .iter()
                        .any(|floor| floor.table == *table && floor.installed_floor == 1)
                }),
            SourceBlocker::RagAllocatorNotFresh,
        ),
        (
            m.scoped_projected_ready_vectors != origin.scoped_ready_gemma2(),
            SourceBlocker::ProjectedCoverageIncomplete,
        ),
    ] {
        if condition {
            blockers.insert(blocker);
        }
    }
    // A verified terminal status retains source semantics. All pending
    // source rows remain uncertain; foreign/malformed rows are not dropped.
    if origin
        .legacy_inbox_disposition()
        .is_none_or(|r| r.requires_reconciliation())
    {
        blockers.insert(SourceBlocker::LegacyPendingReconciliation);
    }
    // Historical ready rows with generation zero are not a blocker by
    // themselves: preserve the already qualified legacy representation.
    blockers
}

fn bind_origin(
    origin: VerifiedCursedReadOnlyOrigin,
    metadata: ApprovedMetadata,
) -> Result<ReadOnlyCursedStartupEvidence> {
    require_origin_binding(&origin, &metadata)?;
    let floors = derive_floors(&origin)?;
    let catalogue = full_catalogue::Full66CatalogueContract::derive(&origin, &metadata)?;
    let blockers = source_blockers(&origin, &metadata);
    Ok(ReadOnlyCursedStartupEvidence {
        origin,
        metadata,
        floors,
        catalogue,
        blockers,
    })
}

/// One exact reconciliation only, after independently approved profile
/// metadata precheck. No actual config loader or runtime entry is wired.
async fn qualify_read_only_startup(
    inputs: &PostFloorAuditInputs<'_>,
    raw_metadata: &[u8],
    approved_metadata_sha: &str,
    selected: &SelectedScope<'_>,
    evidence: &EvidenceArtifacts<'_>,
) -> Result<ReadOnlyCursedStartupEvidence> {
    let metadata = verify_metadata(raw_metadata, approved_metadata_sha, selected, evidence)?;
    ensure!(
        inputs.approved_pins_sha256 == metadata.value.approved_post_floor_pins_sha256,
        "selected origin pin differs from approved metadata"
    );
    let origin =
        verify_cursed_read_only_origin_with_legacy(inputs, selected.bot_id, selected.chat_id)
            .await?;
    bind_origin(origin, metadata)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::features::lexical_profile::PgLexicalProfile;
    use std::{fs, path::Path};

    const CHAT: i64 = -1004242;
    const BOT: i64 = 123456;
    const INSTANCE: &str = "synthetic-cursed-origin";

    fn selected() -> SelectedScope<'static> {
        SelectedScope {
            instance_id: INSTANCE,
            bot_id: BOT,
            chat_id: CHAT,
        }
    }

    fn synthetic_metadata(evidence: &EvidenceArtifacts<'_>) -> Metadata {
        Metadata {
            format: METADATA_FORMAT.into(),
            snapshot_id: "1".repeat(64),
            capture_seq: 0,
            approved_post_floor_pins_sha256: "2".repeat(64),
            native_manifest_file_sha256: "3".repeat(64),
            source_database: "synthetic_origin_fixture".into(),
            source_database_oid: 42,
            instance_id: INSTANCE.into(),
            bot_id: BOT,
            scope_chat_id: CHAT,
            managed_chat_ids: vec![CHAT],
            scoped_messages: 2,
            scoped_ready_gemma2: 1,
            scoped_projected_ready_vectors: 0,
            scope_audit_sha256: sha(evidence.scope_audit),
            lexical_audit_sha256: sha(evidence.lexical_audit),
            vector_audit_sha256: sha(evidence.vector_audit),
            // Pure synthetic metadata validation, not a claim that this
            // fixture performed a new scalar or actual production probe.
            lexical: PgSearchLexicalPin {
                server_version_num: 160014,
                server_encoding: "UTF8".into(),
                provider: "c".into(),
                collate: "en_US.utf8".into(),
                ctype: "en_US.utf8".into(),
                collation_version: Some("2.36".into()),
                actual_collation_version: Some("2.36".into()),
                libc: "glibc 2.36-9+deb12u13".into(),
                lexical_fingerprint: PgLexicalProfile::fingerprint().into(),
                uppercase_fingerprint: PgWholeWordProfile::uppercase_fingerprint().into(),
            },
            effective_flags: FLAGS
                .iter()
                .map(|(key, value)| ((*key).into(), *value))
                .collect(),
            chat_embedding_model: EMBEDDINGGEMMA2_MODEL_ID.into(),
            rag_embedding_model: EMBEDDINGGEMMA2_MODEL_ID.into(),
            chat_query_prefix: EMBEDDINGGEMMA2_RAG_QUERY_PREFIX.into(),
            chat_document_prefix: EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX.into(),
            rag_query_prefix: EMBEDDINGGEMMA2_RAG_QUERY_PREFIX.into(),
            rag_document_prefix: EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX.into(),
            chat_endpoint_class: "credential-free-http-loopback".into(),
            rag_endpoint_class: "credential-free-http-loopback".into(),
            chat_embedding_batch_size: 16,
            chat_embedding_poll_sec: 5,
            chat_embedding_timeout_sec: 60,
            rag_embedding_timeout_sec: 60,
            voice_asr_provider: "gemini".into(),
            voice_asr_model: "synthetic-manual-voice".into(),
            profile_refresh_concurrency: 2,
        }
    }

    // Only tests self-pin their explicit synthetic metadata. Actual caller
    // must possess independent out-of-band approved evidence.
    fn synthetic_approved(
        m: &Metadata,
        selected: &SelectedScope<'_>,
        evidence: &EvidenceArtifacts<'_>,
    ) -> Result<ApprovedMetadata> {
        let bytes = serde_json::to_vec(m)?;
        verify_metadata(&bytes, &sha(&bytes), selected, evidence)
    }

    #[tokio::test]
    async fn private_readonly_metadata_refuses_before_source_access() -> Result<()> {
        let evidence = EvidenceArtifacts {
            scope_audit: b"synthetic scope metadata test",
            lexical_audit: b"synthetic lexical metadata test",
            vector_audit: b"synthetic blocked vector metadata test",
        };
        let m = synthetic_metadata(&evidence);
        let selected = selected();
        let approved = synthetic_approved(&m, &selected, &evidence)?;
        assert_eq!(approved.value.instance_id, INSTANCE);
        let bytes = serde_json::to_vec(&m)?;
        assert_eq!(approved.approved_sha256, sha(&bytes));
        assert!(verify_metadata(&bytes, &"0".repeat(64), &selected, &evidence).is_err());
        let tampered_evidence = EvidenceArtifacts {
            scope_audit: b"tampered",
            ..evidence
        };
        assert!(synthetic_approved(&m, &selected, &tampered_evidence).is_err());
        let foreign = SelectedScope {
            chat_id: CHAT - 1,
            ..selected
        };
        assert!(synthetic_approved(&m, &foreign, &evidence).is_err());
        let mut bad = m.clone();
        bad.effective_flags.insert("public_mcp".into(), false);
        assert!(synthetic_approved(&bad, &selected, &evidence).is_err());
        let duplicate = String::from_utf8(bytes.clone())?.replace(
            "\"public_mcp\":true",
            "\"public_mcp\":false,\"public_mcp\":true",
        );
        assert_ne!(duplicate.as_bytes(), bytes);
        assert!(
            verify_metadata(
                duplicate.as_bytes(),
                &sha(duplicate.as_bytes()),
                &selected,
                &evidence
            )
            .is_err()
        );
        let mut bad = m.clone();
        bad.effective_flags
            .remove("moderation.decision.sticker_embeddings");
        assert!(synthetic_approved(&bad, &selected, &evidence).is_err());
        let mut bad = m.clone();
        bad.chat_embedding_model = "synthetic-old-model".into();
        assert!(synthetic_approved(&bad, &selected, &evidence).is_err());
        let mut bad = m.clone();
        bad.lexical.uppercase_fingerprint = "0".repeat(64);
        assert!(synthetic_approved(&bad, &selected, &evidence).is_err());
        let mut old = m.clone();
        old.format = "anatase-native-projection-witness-v13".into();
        assert!(synthetic_approved(&old, &selected, &evidence).is_err());
        // A wrong source pin must refuse before trying to open even this
        // deliberately nonexistent path. No fabricated origin allowed.
        let missing = Path::new("/nonexistent-synthetic-origin");
        let inputs = PostFloorAuditInputs {
            snapshot: missing,
            native_manifest: missing,
            sequences: missing,
            floor_report: missing,
            target: missing,
            pins: missing,
            approved_pins_sha256: &"0".repeat(64),
            target_quiesced: true,
        };
        let error = qualify_read_only_startup(&inputs, &bytes, &sha(&bytes), &selected, &evidence)
            .await
            .err()
            .context("wrong source pin must refuse")?;
        assert_eq!(
            error.to_string(),
            "selected origin pin differs from approved metadata"
        );
        #[cfg(unix)]
        {
            let matching = PostFloorAuditInputs {
                approved_pins_sha256: &m.approved_post_floor_pins_sha256,
                ..inputs
            };
            let refused = staging_reservation::reserve_read_only_startup(
                &matching,
                missing,
                &bytes,
                &sha(&bytes),
                &selected,
                &evidence,
                staging_reservation::LineageEvidence {
                    raw: b"invalid lineage",
                    approved_sha: &"0".repeat(64),
                },
            )
            .await
            .err()
            .context("unapproved lineage must refuse before source access")?;
            assert_eq!(
                refused.to_string(),
                "independent staging lineage pin mismatch"
            );
        }
        Ok(())
    }

    // Exact already executed independent fresh synthetic 251-row fixture
    // from migration candidate 10e1fadb. No re-pin, no actual source, no DB
    // copy or row output; use existing sealed post-floor main/WAL directly.
    #[tokio::test]
    #[ignore = "requires exact independently retained synthetic 251-row post-floor pin set"]
    async fn synthetic_verified_origin_bridge_preserves_source_blockers() -> Result<()> {
        synthetic_verified_origin_bridge(false).await
    }

    #[tokio::test]
    #[ignore = "requires reviewed distinct terminal synthetic storage receipt"]
    async fn synthetic_terminal_legacy_origin_retains_historical_blockers() -> Result<()> {
        synthetic_verified_origin_bridge(true).await
    }

    pub(crate) async fn synthetic_verified_origin_bridge(terminal: bool) -> Result<()> {
        use crate::db::native_stage::terminal_legacy_fixture as reviewed;
        let terminal_receipt = if terminal {
            Some(reviewed::verify()?)
        } else {
            None
        };
        let pins_sha = if terminal {
            reviewed::PINS_SHA
        } else {
            "683c7c2db7e40c483e30f8f3fecdcb1cbb32c158433363d9c12740e72c2d253d"
        };
        let dir = if let Some((path, _, _)) = &terminal_receipt {
            path.parent()
                .context("missing terminal receipt directory")?
                .join("result")
        } else {
            std::path::PathBuf::from(std::env::var("ANATASE_TEST_ORIGIN_SYNTHETIC_DIR")?)
        };
        ensure!(
            dir.is_absolute() && dir.canonicalize()? == dir,
            "wrong synthetic fixture path"
        );
        let read = |name: &str, digest: &str| -> Result<Vec<u8>> {
            let path = dir.join(name);
            let meta = fs::symlink_metadata(&path)?;
            ensure!(
                path.canonicalize()? == path
                    && meta.file_type().is_file()
                    && meta.len() <= 1_048_576,
                "unqualified synthetic evidence"
            );
            let data = fs::read(path)?;
            ensure!(
                sha(&data) == digest,
                "wrong independent synthetic evidence pin"
            );
            Ok(data)
        };
        let pins_bytes = read("post-floor-pins.json", pins_sha)?;
        let scope_bytes = read(
            "source-private-scope-metadata.json",
            "9db9fbf9a9effe449401ae12611e50761a1e258f846ba240fdb56015270561ce",
        )?;
        // This is synthetic metadata, not an actual lexical/vector audit.
        // The new pinned execution log contains the measured storage/vector
        // refusal and source locale evidence; preserve the old independent
        // evidence bytes for the old fixture unchanged.
        let (lexical_bytes, vector_bytes) = if terminal {
            let log = fs::read(
                dir.parent()
                    .context("missing evidence root")?
                    .join("generation.log"),
            )?;
            ensure!(
                sha(&log) == "7f6acc062ccee1c9a420eb27a79bf84994510627c75c21ebd729c462da2d2cbc",
                "wrong terminal execution evidence"
            );
            (log.clone(), log)
        } else {
            (
                read(
                    "pg-meta.log",
                    "d82ce4e0c6087814a40b3bc7331c4f97c768dff1b7239266747c153631bb3356",
                )?,
                read(
                    "test.log",
                    "56c14948d2ca4e0cbfb46169d6c3403509cbeeadd9a3a0b203d4cb0db6ba21a3",
                )?,
            )
        };
        let evidence = EvidenceArtifacts {
            scope_audit: &scope_bytes,
            lexical_audit: &lexical_bytes,
            vector_audit: &vector_bytes,
        };
        let snapshot = dir.join("final.jsonl");
        let native_manifest = dir.join("native-manifest.json");
        let sequences = dir.join("sequences.json");
        let floor_report = dir.join("post-floor-seed.stdout");
        let target = dir.join("floor-only-copy.db");
        let pins = dir.join("post-floor-pins.json");
        let inputs = PostFloorAuditInputs {
            snapshot: &snapshot,
            native_manifest: &native_manifest,
            sequences: &sequences,
            floor_report: &floor_report,
            target: &target,
            pins: &pins,
            approved_pins_sha256: pins_sha,
            target_quiesced: true,
        };
        // One exact baseline scan, retaining the non-serializable origin.
        let origin = verify_cursed_read_only_origin_with_legacy(&inputs, BOT, CHAT).await?;
        let legacy = origin
            .legacy_inbox_disposition()
            .context("missing synthetic legacy aggregate")?;
        assert!(legacy.matches_scope(BOT, CHAT));
        assert_eq!(legacy.requires_reconciliation(), !terminal);
        assert_eq!(
            (legacy.total, legacy.done, legacy.dead, legacy.pending),
            if terminal { (4, 1, 3, 0) } else { (4, 1, 1, 2) }
        );
        assert_eq!(
            (
                legacy.pending_selected_envelope_uncertain,
                legacy.pending_foreign_scope_uncertain,
                legacy.pending_malformed_envelope_uncertain
            ),
            if terminal { (0, 0, 0) } else { (1, 1, 0) }
        );
        assert!(valid_sha(&legacy.typed_sha256));
        // Byte-check kernel only, not a distinct staging lineage or owner.
        origin.require_same_quiescent_target_bytes(&target)?;
        assert!(
            origin
                .require_same_quiescent_target_bytes(&snapshot)
                .is_err()
        );
        assert_eq!(
            (
                origin.storage().rows,
                origin.storage().table_counts.len(),
                origin.storage().foreign_keys,
                origin.storage().serial_floors
            ),
            (251, 66, 32, 32)
        );
        assert!(origin.storage().observation_allocator_verified);
        let mut m = synthetic_metadata(&evidence);
        m.snapshot_id = origin.header().snapshot_id.clone();
        m.capture_seq = origin.header().watermark_change_seq;
        m.approved_post_floor_pins_sha256 = pins_sha.into();
        m.native_manifest_file_sha256 = origin.native_manifest_file_sha256().into();
        m.source_database = origin.sequences().evidence.source_database.clone();
        m.source_database_oid = origin.sequences().evidence.source_database_oid;
        m.scoped_messages = origin.scoped_messages();
        m.scoped_ready_gemma2 = origin.scoped_ready_gemma2();
        // Existing synthetic vector audit explicitly rejected its retained
        // legacy fixture model. Never relabel that source as canonical.
        m.scoped_projected_ready_vectors = 0;
        let selected = selected();
        let approved = synthetic_approved(&m, &selected, &evidence)?;
        require_origin_binding(&origin, &approved)?;
        let mut mismatched = m.clone();
        mismatched.capture_seq += 1;
        assert!(
            require_origin_binding(
                &origin,
                &synthetic_approved(&mismatched, &selected, &evidence)?
            )
            .is_err()
        );
        let mut mismatched = m.clone();
        mismatched.scoped_messages += 1;
        assert!(
            require_origin_binding(
                &origin,
                &synthetic_approved(&mismatched, &selected, &evidence)?
            )
            .is_err()
        );
        let mut mismatched = m.clone();
        mismatched.source_database_oid += 1;
        assert!(
            require_origin_binding(
                &origin,
                &synthetic_approved(&mismatched, &selected, &evidence)?
            )
            .is_err()
        );
        let mut mismatched = m.clone();
        mismatched.approved_post_floor_pins_sha256 = "4".repeat(64);
        assert!(
            require_origin_binding(
                &origin,
                &synthetic_approved(&mismatched, &selected, &evidence)?
            )
            .is_err()
        );
        full_catalogue::assert_verified_catalogue_refusals(&origin)?;
        let startup = bind_origin(origin, approved)?;
        startup
            .catalogue
            .assert_matches_verified_origin(&startup.origin, &startup.metadata)?;
        assert!(!startup.source_compatible());
        assert_eq!(
            startup
                .blockers
                .contains(&SourceBlocker::LegacyPendingReconciliation),
            !terminal
        );
        assert!(
            startup
                .blockers
                .contains(&SourceBlocker::ReadyModelMismatch)
        );
        assert!(
            startup
                .blockers
                .contains(&SourceBlocker::IncompleteProcessingClaim)
        );
        assert!(!startup.blockers.contains(&SourceBlocker::RagNotEmpty));
        assert!(
            !startup
                .blockers
                .contains(&SourceBlocker::RagAllocatorNotFresh)
        );
        assert_eq!(
            (
                startup.floors.rag_parent,
                startup.floors.rag_history,
                startup.floors.observation_first_candidate,
                startup.floors.gemma2_generation
            ),
            (1, 1, 51, 11)
        );
        assert_eq!(startup.origin.storage().rows, 251);
        assert!(startup.metadata.value.effective_flags["public_mcp"]);
        assert_eq!(read("post-floor-pins.json", pins_sha)?, pins_bytes);
        if terminal {
            assert_eq!(startup.origin.header().snapshot_id, reviewed::SNAPSHOT);
            assert_eq!(startup.origin.header().rows_sha256, reviewed::ROWS_SHA);
            reviewed::verify()?;
        }
        #[cfg(unix)]
        staging_reservation::exercise_initial_synthetic_transaction(
            startup,
            &target,
            terminal.then_some(snapshot.as_path()),
        )
        .await?;
        Ok(())
    }
}

/// Explicit feature-gated local preparation command; no listener or owner
/// is created and ordinary startup remains PostgreSQL-only.
#[cfg(unix)]
pub async fn prepare_consumed_initial_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::prepare_consumed_initial_from_file(request, approved_sha).await
}

/// Explicit read-only inspection; aggregates only, no approval or owner.
#[cfg(unix)]
pub async fn inspect_initial_context_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::inspect_initial_context_from_file(request, approved_sha).await
}

/// Explicit offline prepared-index generation; no owner or runtime manifest.
#[cfg(unix)]
pub async fn build_prepared_index_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::build_prepared_index_from_file(request, approved_sha).await
}

/// Explicit local initialized-not-serving genesis; no runtime owner or ACK.
#[cfg(unix)]
pub async fn admit_prepared_genesis_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::admit_prepared_genesis_from_file(request, approved_sha).await
}

/// Explicit read-only initialized owner verification, not runtime admission.
#[cfg(unix)]
pub async fn verify_initialized_owner_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::verify_initialized_owner_from_file(request, approved_sha).await
}

/// Static diagnostic categories only for the already authored mock plain
/// command. Never retain or expose underlying errors, request data, or SQL.
#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MockPlainStage {
    Preflight,
    LocalSetup,
    RequestObservation,
    WireShape,
    Observation,
    Activation,
    Revision,
    HeldReceipt,
    HeldArchive,
    HeldClosure,
    Commit,
    Readback,
    FinalNoAck,
    Publication,
}
#[cfg(unix)]
impl std::fmt::Display for MockPlainStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Preflight => "preflight_or_control",
            Self::LocalSetup => "local_setup",
            Self::RequestObservation => "request_observation",
            Self::WireShape => "wire_shape",
            Self::Observation => "response_observation",
            Self::Activation => "same_owner_activation",
            Self::Revision => "same_owner_revision",
            Self::HeldReceipt => "held_receipt",
            Self::HeldArchive => "held_archive",
            Self::HeldClosure => "held_terminal_cursor",
            Self::Commit => "commit",
            Self::Readback => "receipt_readback",
            Self::FinalNoAck => "final_no_ack",
            Self::Publication => "effect_receipt_publication",
        })
    }
}
#[cfg(unix)]
impl std::error::Error for MockPlainStage {}
#[cfg(unix)]
impl MockPlainStage {
    fn from_error(error: &anyhow::Error, default: Self) -> Self {
        error.downcast_ref::<Self>().copied().unwrap_or(default)
    }
}

#[cfg(all(test, unix))]
mod mock_plain_diagnostic_tests {
    use super::*;
    #[test]
    fn synthetic_stage_diagnostics_never_preserve_underlying_payload() {
        let raw = anyhow::anyhow!("synthetic private diagnostic marker")
            .context(MockPlainStage::HeldArchive)
            .context("nested wrapper");
        let sanitized =
            anyhow::Error::new(MockPlainStage::from_error(&raw, MockPlainStage::Preflight));
        assert_eq!(sanitized.to_string(), "held_archive");
        assert_eq!(sanitized.chain().count(), 1);
        assert_eq!(
            MockPlainStage::from_error(
                &anyhow::anyhow!("unclassified marker"),
                MockPlainStage::Preflight
            ),
            MockPlainStage::Preflight
        );
    }
}

/// Test-only authored synthetic mock runtime admission; no production startup.
#[cfg(unix)]
pub async fn mock_runtime_admit_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::mock_runtime_admit_from_file(request, approved_sha).await
}

#[cfg(unix)]
pub async fn mock_runtime_plain_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::mock_runtime_plain_from_file(request, approved_sha)
        .await
        .map_err(|error| {
            anyhow::Error::new(MockPlainStage::from_error(
                &error,
                MockPlainStage::Preflight,
            ))
        })
}

/// Explicit authored synthetic loopback final-only diagnostic. No production
/// startup, serving capability or Telegram ACK is returned.
#[cfg(unix)]
pub async fn mock_runtime_plain_final_from_file(
    request: &std::path::Path,
    approved_sha: &str,
) -> Result<String> {
    staging_reservation::mock_runtime_plain_final_from_file(request, approved_sha)
        .await
        .map_err(|error| {
            anyhow::Error::new(MockPlainStage::from_error(
                &error,
                MockPlainStage::Preflight,
            ))
        })
}
