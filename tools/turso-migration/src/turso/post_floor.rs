//! Explicit immutable post-floor direct-final storage audit. No writer
//! admission, no repair, no source connection, no synthetic fixture proof.
use super::{meta_get, native_schema, require_target_fk, streaming, META_TABLES_SQL};
use crate::{id_floor::CoreIdentityFloor, model::hex_encode, native_schema::NativeSchemaManifest};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};
use turso::Connection;

mod actual_initial_overlay;
pub use actual_initial_overlay::ActualInitialOverlay;
#[cfg(test)]
mod initial_catalogue_fixture;
mod legacy_inbox_disposition;
mod scope_artifact;
pub use scope_artifact::{
    verify_rules79_historical_scope, write_captured_source_scope, VerifiedHistoricalRules79Scope,
};
#[cfg(test)]
mod offline_disposition_diagnostic;
pub use legacy_inbox_disposition::LegacyInboxDisposition;

pub const OFFLINE_INDEX_DDL: &str = "CREATE INDEX native_offline_stats_actor_created ON telegram_messages(chat_id,user_id,created_at)";
const OFFLINE_INDEX_NAME: &str = "native_offline_stats_actor_created";
const OFFLINE_PROJECTION_OBJECTS: [(&str, &str, &str, &str); 5] = [
    (
        "table",
        "native_personal_activity_days",
        "native_personal_activity_days",
        "CREATE TABLE native_personal_activity_days(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,editorial_day INTEGER NOT NULL CHECK(typeof(editorial_day)='integer'),messages INTEGER NOT NULL CHECK(typeof(messages)='integer' AND messages>0),replies INTEGER NOT NULL CHECK(typeof(replies)='integer' AND replies>=0 AND replies<=messages),links INTEGER NOT NULL CHECK(typeof(links)='integer' AND links>=0 AND links<=messages),media INTEGER NOT NULL CHECK(typeof(media)='integer' AND media>=0 AND media<=messages),voices INTEGER NOT NULL CHECK(typeof(voices)='integer' AND voices>=0 AND voices<=messages),PRIMARY KEY(chat_id,user_id,editorial_day))",
    ),
    (
        "table",
        "native_personal_reaction_totals",
        "native_personal_reaction_totals",
        "CREATE TABLE native_personal_reaction_totals(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,received TEXT NOT NULL,given TEXT NOT NULL,bad_received INTEGER NOT NULL CHECK(typeof(bad_received)='integer' AND bad_received>=0),bad_given INTEGER NOT NULL CHECK(typeof(bad_given)='integer' AND bad_given>=0),PRIMARY KEY(chat_id,user_id))",
    ),
    (
        "table",
        "native_personal_word_counts",
        "native_personal_word_counts",
        "CREATE TABLE native_personal_word_counts(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,word TEXT NOT NULL,occurrences INTEGER NOT NULL CHECK(typeof(occurrences)='integer' AND occurrences>0),messages INTEGER NOT NULL CHECK(typeof(messages)='integer' AND messages>0 AND messages<=occurrences),personal_eligible INTEGER NOT NULL CHECK(typeof(personal_eligible)='integer' AND personal_eligible IN(0,1)),PRIMARY KEY(chat_id,user_id,word))",
    ),
    (
        "index",
        "native_personal_word_counts",
        "native_personal_word_rank",
        "CREATE INDEX native_personal_word_rank ON native_personal_word_counts(chat_id,user_id,personal_eligible,occurrences DESC,word)",
    ),
    (
        "index",
        "native_personal_word_counts",
        "native_personal_word_token",
        "CREATE INDEX native_personal_word_token ON native_personal_word_counts(chat_id,word,user_id)",
    ),
];
#[derive(Copy, Clone)]
enum OfflineOverlay {
    None,
    Index,
    Projection,
}

#[derive(Copy, Clone)]
enum LegacyAuditSelection {
    None,
    Scoped(i64),
    #[cfg(test)]
    Unscoped,
}

impl From<Option<i64>> for LegacyAuditSelection {
    fn from(bot: Option<i64>) -> Self {
        match bot {
            Some(bot) => Self::Scoped(bot),
            None => Self::None,
        }
    }
}
pub const POST_FLOOR_PINS_FORMAT: &str = "anatase-composite-voice-v3-post-floor-pins-v1";
pub const ORDERED_REACTIONS_POST_FLOOR_PINS_FORMAT: &str =
    "anatase-composite-voice-v3-ordered-reactions-v1-post-floor-pins-v1";
pub const ORDERED_RULES_POST_FLOOR_PINS_FORMAT: &str =
    "anatase-composite-voice-v3-ordered-reactions-rules-v1-post-floor-pins-v1";
pub const ORDERED_RULES_AVATAR_CLAIM_V2_POST_FLOOR_PINS_FORMAT: &str =
    "anatase-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2-post-floor-pins-v1";

/// Explicit immutable storage-audit contract; never infer the epoch from
/// files or database contents.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PostFloorEpoch {
    Legacy66,
    Ordered67,
    Rules79,
    Rules79AvatarClaimV2,
}

impl PostFloorEpoch {
    fn pins_format(self) -> &'static str {
        match self {
            Self::Legacy66 => POST_FLOOR_PINS_FORMAT,
            Self::Ordered67 => ORDERED_REACTIONS_POST_FLOOR_PINS_FORMAT,
            Self::Rules79 => ORDERED_RULES_POST_FLOOR_PINS_FORMAT,
            Self::Rules79AvatarClaimV2 => ORDERED_RULES_AVATAR_CLAIM_V2_POST_FLOOR_PINS_FORMAT,
        }
    }

    fn import_policy(self) -> crate::native_schema::NativeImportPolicy {
        use crate::native_schema::NativeImportPolicy;
        match self {
            Self::Legacy66 => NativeImportPolicy::UnifiedCompositeVoiceV3,
            Self::Ordered67 => NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1,
            Self::Rules79 => NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
            Self::Rules79AvatarClaimV2 => {
                NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            }
        }
    }

    fn import_domain(self) -> streaming::NativeImportDomain {
        use streaming::NativeImportDomain;
        match self {
            Self::Legacy66 => NativeImportDomain::UnifiedCompositeVoiceV3,
            Self::Ordered67 => NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1,
            Self::Rules79 => NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
            Self::Rules79AvatarClaimV2 => {
                NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            }
        }
    }

    fn storage_format(self) -> &'static str {
        match self {
            Self::Legacy66 => "anatase-composite-voice-v3-post-floor-storage-audit-v1",
            Self::Ordered67 => {
                "anatase-composite-voice-v3-ordered-reactions-v1-post-floor-storage-audit-v1"
            }
            Self::Rules79 => {
                "anatase-composite-voice-v3-ordered-reactions-rules-v1-post-floor-storage-audit-v1"
            }
            Self::Rules79AvatarClaimV2 => {
                "anatase-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2-post-floor-storage-audit-v1"
            }
        }
    }

    pub(super) fn reverse_diagnostic_format(self) -> Result<&'static str> {
        match self {
            Self::Rules79 => Ok("rules79-streamed-reverse-diagnostic-v2"),
            Self::Rules79AvatarClaimV2 => {
                Ok("rules79-avatar-claim-v2-streamed-reverse-diagnostic-v1")
            }
            _ => bail!("not an ordered Rules79 readback epoch"),
        }
    }

    pub(super) fn fallback_diagnostic_format(self) -> Result<&'static str> {
        match self {
            Self::Rules79 => Ok("rules79-fallback-historical-match-v1"),
            Self::Rules79AvatarClaimV2 => {
                Ok("rules79-avatar-claim-v2-fallback-historical-match-v1")
            }
            _ => bail!("not an ordered Rules79 readback epoch"),
        }
    }

    fn relation_count(self) -> usize {
        match self {
            Self::Legacy66 => 66,
            Self::Ordered67 => 67,
            Self::Rules79 | Self::Rules79AvatarClaimV2 => 79,
        }
    }

    fn serial_count(self) -> usize {
        match self {
            Self::Legacy66 | Self::Ordered67 => 32,
            Self::Rules79 | Self::Rules79AvatarClaimV2 => 35,
        }
    }

    fn floor_prefix(self) -> &'static str {
        match self {
            Self::Legacy66 => "unified_composite_voice_v3_id_floors=",
            Self::Ordered67 => "ordered_reaction_v1_id_floors=",
            Self::Rules79 => "ordered_rules_v1_id_floors=",
            Self::Rules79AvatarClaimV2 => "ordered_rules_avatar_claim_v2_id_floors=",
        }
    }
}
const OBSERVATION: &str = "__turso_internal_seq_anatase_profile_observation_ids";
const OBSERVATION_DDL: &str = "CREATE TABLE \"__turso_internal_seq_anatase_profile_observation_ids\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilePin {
    pub sha256: String,
    pub bytes: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostFloorPins {
    pub format: String,
    pub snapshot: FilePin,
    pub native_manifest: FilePin,
    pub sequences: FilePin,
    pub floor_report: FilePin,
    pub main: FilePin,
    pub wal: Option<FilePin>,
}
/// Exact independently approved digest pins, explicit artifact paths. The
/// pins file never supplies paths; the caller explicitly locates its own
/// private local disposable copy. Quiescence is an external prerequisite.
pub struct PostFloorAuditInputs<'a> {
    pub snapshot: &'a Path,
    pub native_manifest: &'a Path,
    pub sequences: &'a Path,
    pub floor_report: &'a Path,
    pub target: &'a Path,
    pub pins: &'a Path,
    pub approved_pins_sha256: &'a str,
    pub target_quiesced: bool,
}
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct PostFloorAudit {
    pub format: &'static str,
    pub writable_target_supported: bool,
    pub approved_pins_sha256: String,
    pub rows: usize,
    pub batches: usize,
    pub table_counts: BTreeMap<String, usize>,
    pub foreign_keys: usize,
    pub serial_floors: usize,
    pub observation_allocator_verified: bool,
}
// The exact typed source evidence already consumed by the post-floor
// verifier. Keep it together until the immutable origin boundary closes;
// do not reconstruct allocator provenance from aggregate counts or MAX.
// Derived overlays may have this reconciliation detail, but never an origin.
struct ReconciledImport {
    header: crate::SnapshotHeader,
    manifest: NativeSchemaManifest,
    sequences: crate::sequences::SequenceManifest,
    floors: CoreIdentityFloor,
    storage: PostFloorAudit,
    scope: Option<VerifiedScopeCounts>,
    legacy_disposition: Option<LegacyInboxDisposition>,
    initial_ledger: Option<streaming::VerifiedInitialLedger>,
}

struct VerifiedScopeCounts {
    chat_id: i64,
    messages: usize,
    ready_gemma2: usize,
}

/// A private in-process immutable origin, minted only by the exact baseline
/// audit after its read-only transaction closes and artifact postcheck
/// succeeds. No paths, connection, writer capability or serialization.
/// A future startup consumer must separately bind scope/config/owner epoch,
/// recheck byte identity and acquire exclusive ownership before mutation.
struct VerifiedPostFloorOrigin {
    reconciled: ReconciledImport,
    pins: PostFloorPins,
}
/// Opaque owned source spool for a single future initial preparation.
/// It is bound to the existing independently approved source artifact and
/// exact header, never an owner, writable connection or runtime receipt.
pub struct InitialPayloadProof {
    source: streaming::PreparedSource,
    snapshot_pin: FilePin,
}
impl VerifiedPostFloorOrigin {
    /// Preserve the existing aggregate-only report and field ordering.
    /// The consistency check operates solely on already verified in-memory
    /// evidence, not a second file/row scan.
    fn validate_evidence(&self) -> Result<()> {
        validate_reconciled_evidence(&self.reconciled, &self.pins, PostFloorEpoch::Legacy66)
    }

    fn into_storage_audit(self) -> Result<PostFloorAudit> {
        self.validate_evidence()?;
        Ok(self.reconciled.storage)
    }
}

fn validate_reconciled_evidence(
    reconciled: &ReconciledImport,
    pins: &PostFloorPins,
    epoch: PostFloorEpoch,
) -> Result<()> {
    let ReconciledImport {
        header,
        manifest,
        sequences,
        floors,
        storage,
        ..
    } = reconciled;
    if pins.format != epoch.pins_format()
        || manifest.evidence.import_policy != Some(epoch.import_policy())
        || storage.format != epoch.storage_format()
        || header.tables.len() != epoch.relation_count()
        || !valid_sha(&header.snapshot_id)
        || !valid_sha(&header.rows_sha256)
        || header.source_schema != "public"
        || header.tables.len() != storage.table_counts.len()
        || manifest.evidence.source_tables != header.tables
        || manifest.evidence.source_schema != header.source_schema
        || sequences.evidence.snapshot_id != header.snapshot_id
        || sequences.evidence.snapshot_rows_sha256 != header.rows_sha256
        || sequences.evidence.watermark_change_seq != header.watermark_change_seq
        || sequences.evidence.source_schema != header.source_schema
        || sequences.evidence.sequences.len() != storage.serial_floors + 1
        || floors.serial_floors.len() != storage.serial_floors
        || !(1..i64::MAX).contains(&floors.observation_first_candidate)
        || !storage.observation_allocator_verified
        || storage.writable_target_supported
    {
        bail!("verified post-floor origin evidence mismatch");
    }
    Ok(())
}

/// Non-serializable in-process bridge for the unpublished application's
/// private read-only startup evidence. Only the exact immutable baseline
/// verifier can construct it; aggregate reports and derived overlays cannot.
/// No paths, connection, query access or activation/writer authority escapes.
pub struct VerifiedCursedReadOnlyOrigin {
    origin: VerifiedPostFloorOrigin,
    rag: RagStorageDetail,
    scope: VerifiedScopeCounts,
    legacy_disposition: Option<LegacyInboxDisposition>,
}

impl VerifiedCursedReadOnlyOrigin {
    pub fn header(&self) -> &crate::SnapshotHeader {
        &self.origin.reconciled.header
    }
    pub fn sequences(&self) -> &crate::sequences::SequenceManifest {
        &self.origin.reconciled.sequences
    }
    pub fn floors(&self) -> &CoreIdentityFloor {
        &self.origin.reconciled.floors
    }
    pub fn storage(&self) -> &PostFloorAudit {
        &self.origin.reconciled.storage
    }
    pub fn native_manifest_file_sha256(&self) -> &str {
        &self.origin.pins.native_manifest.sha256
    }
    /// Exact sequence artifact digest already checked by the sealed audit.
    pub fn sequence_manifest_file_sha256(&self) -> &str {
        &self.origin.pins.sequences.sha256
    }
    /// Borrow the already verified schema-only manifest; no target handle,
    /// row data, writable capability, or new receipt escapes.
    pub fn native_manifest(&self) -> &NativeSchemaManifest {
        &self.origin.reconciled.manifest
    }
    pub fn rag(&self) -> &RagStorageDetail {
        &self.rag
    }
    pub fn scope_chat_id(&self) -> i64 {
        self.scope.chat_id
    }
    pub fn scoped_messages(&self) -> usize {
        self.scope.messages
    }
    pub fn scoped_ready_gemma2(&self) -> usize {
        self.scope.ready_gemma2
    }
    /// Optional aggregate produced inside the same verified read transaction.
    /// No row identities, payload or writer capability.
    pub fn legacy_inbox_disposition(&self) -> Option<&LegacyInboxDisposition> {
        self.legacy_disposition.as_ref()
    }

    /// Reopen only the independently pinned source artifact in the existing
    /// private anonymous spool. Preparation and its later typed comparison
    /// use that same owned spool; no actual owner authority is produced.
    pub async fn prepare_initial_payload(&self, snapshot: &Path) -> Result<InitialPayloadProof> {
        let checked = async {
            self.origin.validate_evidence()?;
            let pin = &self.origin.pins.snapshot;
            ensure!(
                &file_pin(snapshot)? == pin,
                "initial payload source pin mismatch"
            );
            let r = &self.origin.reconciled;
            let source = streaming::PreparedSource::prepare_domain(
                utf8(snapshot)?,
                &r.manifest,
                Some(streaming::NativeImportDomain::UnifiedCompositeVoiceV3),
            )
            .await?;
            ensure!(
                source.header == r.header
                    && source.row_counts() == r.storage.table_counts
                    && &file_pin(snapshot)? == pin,
                "initial payload source changed"
            );
            Ok(InitialPayloadProof {
                source,
                snapshot_pin: pin.clone(),
            })
        }
        .await;
        checked
            .map_err(|_: anyhow::Error| anyhow::anyhow!("sealed initial source payload rejected"))
    }

    /// Compare the full independently authored runtime overlay plus all
    /// original imported source rows, metadata/ledger, FK and allocator
    /// floors in the same held initial transaction. No write, owner row
    /// authorization, actual epoch, activation seal or runtime admission.
    /// A private caller must first bind and exclusively reserve the staging
    /// identity and independently qualify its actual owner preintent.
    pub async fn verify_actual_initial_overlay_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        overlay: &ActualInitialOverlay,
        payload: &InitialPayloadProof,
        bot: i64,
        chat: i64,
    ) -> Result<()> {
        let checked = async {
            self.origin.validate_evidence()?;
            let r = &self.origin.reconciled;
            ensure!(
                payload.snapshot_pin == self.origin.pins.snapshot
                    && payload.source.header == r.header
                    && chat == self.scope.chat_id,
                "actual initial payload or scope mismatch"
            );
            require_target_fk(tx).await?;
            verify_post_floor_schema_with_actual(
                tx,
                &r.manifest,
                OfflineOverlay::None,
                Some(overlay),
            )
            .await?;
            r.initial_ledger
                .as_ref()
                .context("missing sealed initial ledger")?
                .verify_on(tx, &r.header)
                .await?;
            ensure!(
                streaming::verify_direct_final_payload(tx, &payload.source).await?
                    == r.storage.batches,
                "actual initial source batch mismatch"
            );
            crate::id_floor::verify_composite_voice_v3_post_floor(
                tx,
                &r.header,
                &r.sequences,
                &r.floors,
            )
            .await?;
            self.legacy_disposition
                .as_ref()
                .context("missing sealed terminal legacy evidence")?
                .verify_terminal_unmarked_in_transaction(tx, bot, chat)
                .await?;
            // Initial receipt/stats ledgers are not adopted from history.
            // The future owner singleton and aggregate/seal content need a
            // separate composed owner check, not inferred from this proof.
            for table in [
                "telegram_ingress_receipt",
                "native_topword_reply_intents",
                "native_stats_reply_batches",
                "native_stats_reply_pages",
            ] {
                let mut rows = tx
                    .query(&format!("SELECT count(*) FROM {table}"), ())
                    .await?;
                ensure!(
                    rows.next()
                        .await?
                        .context("missing actual initial receipt count")?
                        .get::<i64>(0)?
                        == 0
                        && rows.next().await?.is_none(),
                    "actual initial receipt ledger not empty"
                );
            }
            anyhow::Ok(())
        }
        .await;
        checked.map_err(|_| anyhow::anyhow!("sealed actual initial overlay rejected"))
    }

    /// Revalidate the exact initial schema, import marker/batch ledger and
    /// allocator census on a caller-held transaction. This is intentionally
    /// not a row proof on an arbitrary connection: the private caller must
    /// first bind the transaction to its exclusively reserved staging file
    /// and independently check its original main/WAL bytes. No writer,
    /// epoch, checkpoint, or runtime admission is granted by this method.
    pub async fn verify_initial_catalogue_on(
        &self,
        conn: &turso::transaction::Transaction<'_>,
    ) -> Result<()> {
        let checked = async {
            self.origin.validate_evidence()?;
            let r = &self.origin.reconciled;
            require_target_fk(conn).await?;
            verify_post_floor_schema(conn, &r.manifest, OfflineOverlay::None).await?;
            r.initial_ledger
                .as_ref()
                .context("missing sealed initial ledger")?
                .verify_on(conn, &r.header)
                .await?;
            crate::id_floor::verify_composite_voice_v3_post_floor(
                conn,
                &r.header,
                &r.sequences,
                &r.floors,
            )
            .await?;
            anyhow::Ok(())
        }
        .await;
        checked.map_err(|_| anyhow::anyhow!("sealed initial catalogue transaction rejected"))
    }

    /// Check only a separately identified quiescent original's main/WAL
    /// bytes against this already verified origin. No database open, row
    /// scan, new receipt, writer, or derived overlay. Caller supplies and
    /// retains an independently bound filesystem lineage/reservation.
    pub fn require_same_quiescent_target_bytes(&self, original: &Path) -> Result<()> {
        let check = || -> Result<()> {
            let wal = sidecar(original, "-wal");
            let sidecars_match = || -> Result<bool> {
                Ok(!exists(&sidecar(original, "-shm"))?
                    && !exists(&sidecar(original, "-journal"))?
                    && exists(&wal)? == self.origin.pins.wal.is_some())
            };
            if !sidecars_match()? || file_pin(original)? != self.origin.pins.main {
                bail!("original copy main or sidecar mismatch");
            }
            if let Some(expected) = &self.origin.pins.wal {
                if &file_pin(&wal)? != expected {
                    bail!("original copy WAL mismatch");
                }
            }
            if !sidecars_match()? {
                bail!("original copy sidecars changed");
            }
            Ok(())
        };
        check().map_err(|_| anyhow::anyhow!("independent original copy pin mismatch"))
    }
}

/// The same single typed post-floor reconciliation, with an existing
/// aggregate RAG/Gemma clock observation in its read-only transaction.
/// Caller must supply the independently approved, quiescent artifact pins;
/// no serialized trust token or DB handle is accepted or returned.
pub async fn verify_cursed_read_only_origin(
    inputs: &PostFloorAuditInputs<'_>,
    scope_chat_id: i64,
) -> Result<VerifiedCursedReadOnlyOrigin> {
    verify_cursed_read_only_origin_inner(inputs, scope_chat_id, None).await
}

/// Explicit separate read-only diagnostic; existing storage report and
/// ordinary origin API remain byte/behavior compatible.
pub async fn verify_cursed_read_only_origin_with_legacy(
    inputs: &PostFloorAuditInputs<'_>,
    scope_bot_id: i64,
    scope_chat_id: i64,
) -> Result<VerifiedCursedReadOnlyOrigin> {
    ensure!(scope_bot_id > 0, "invalid selected bot scope");
    verify_cursed_read_only_origin_inner(inputs, scope_chat_id, Some(scope_bot_id)).await
}

async fn verify_cursed_read_only_origin_inner(
    inputs: &PostFloorAuditInputs<'_>,
    scope_chat_id: i64,
    scope_bot_id: Option<i64>,
) -> Result<VerifiedCursedReadOnlyOrigin> {
    if scope_chat_id >= 0 {
        bail!("invalid selected group scope");
    }
    let (mut origin, rag, _) = audit_exact_post_floor(
        inputs,
        true,
        false,
        Some(scope_chat_id),
        scope_bot_id.into(),
    )
    .await?;
    origin.validate_evidence()?;
    let scope = origin
        .reconciled
        .scope
        .take()
        .context("missing verified scope aggregate")?;
    if scope.messages == 0 || scope.chat_id != scope_chat_id {
        bail!("empty or mismatched selected group scope");
    }
    let legacy_disposition = origin.reconciled.legacy_disposition.take();
    ensure!(
        match scope_bot_id {
            Some(bot) => legacy_disposition
                .as_ref()
                .is_some_and(|r| r.matches_scope(bot, scope_chat_id)),
            None => legacy_disposition.is_none(),
        },
        "missing or mismatched legacy disposition scope"
    );
    Ok(VerifiedCursedReadOnlyOrigin {
        origin,
        rag: rag.context("missing offline RAG aggregate")?,
        scope,
        legacy_disposition,
    })
}
fn sha(bytes: &[u8]) -> String {
    hex_encode(&Sha256::digest(bytes))
}
fn valid_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}
fn private_regular(path: &Path) -> Result<fs::Metadata> {
    if !path.is_absolute() || path.canonicalize()? != path {
        bail!("noncanonical or symbolic artifact path");
    }
    let f = fs::symlink_metadata(path)?;
    if !f.file_type().is_file() {
        bail!("artifact not regular");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let parent = fs::symlink_metadata(path.parent().context("missing artifact parent")?)?;
        if !parent.file_type().is_dir()
            || f.uid() != parent.uid()
            || f.mode() & 0o077 != 0
            || parent.mode() & 0o077 != 0
        {
            bail!("artifact and parent must be owner-private");
        }
    }
    #[cfg(not(unix))]
    bail!("post-floor audit requires Unix private file identity");
    Ok(f)
}
fn file_pin(path: &Path) -> Result<FilePin> {
    let before = private_regular(path)?;
    let mut f = File::open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = f.metadata()?;
        if (opened.dev(), opened.ino()) != (before.dev(), before.ino()) {
            bail!("artifact replaced while opening");
        }
    }
    pin_opened_file(&mut f, before.len())
}
/// Compute exact bytes on an already-open file at offset zero. The caller
/// must establish file identity (or own the just-created private spool).
pub(crate) fn pin_opened_file(f: &mut File, expected_len: u64) -> Result<FilePin> {
    let mut hasher = Sha256::new();
    let mut bytes = 0u64;
    let mut buf = [0u8; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        bytes = bytes
            .checked_add(n as u64)
            .context("artifact length overflow")?;
    }
    if bytes != expected_len {
        bail!("artifact changed while hashing")
    };
    Ok(FilePin {
        sha256: hex_encode(&hasher.finalize()),
        bytes,
    })
}
fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut p = path.as_os_str().to_os_string();
    p.push(suffix);
    PathBuf::from(p)
}
fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
fn validate_components(i: &PostFloorAuditInputs, p: &PostFloorPins) -> Result<()> {
    validate_components_for_epoch(i, p, PostFloorEpoch::Legacy66)
}
fn validate_components_for_epoch(
    i: &PostFloorAuditInputs,
    p: &PostFloorPins,
    epoch: PostFloorEpoch,
) -> Result<()> {
    if p.format != epoch.pins_format() || !i.target_quiesced || !valid_sha(i.approved_pins_sha256) {
        bail!("invalid post-floor pins or target not quiesced");
    }
    let wal = sidecar(i.target, "-wal");
    if exists(&sidecar(i.target, "-shm"))?
        || exists(&sidecar(i.target, "-journal"))?
        || exists(&wal)? != p.wal.is_some()
    {
        bail!("unexpected quiescent target sidecar set");
    }
    let fields = [
        (i.snapshot, &p.snapshot),
        (i.native_manifest, &p.native_manifest),
        (i.sequences, &p.sequences),
        (i.floor_report, &p.floor_report),
        (i.target, &p.main),
    ];
    #[cfg(unix)]
    {
        let mut seen = BTreeSet::new();
        use std::os::unix::fs::MetadataExt;
        for path in fields
            .iter()
            .map(|(f, _)| *f)
            .chain(std::iter::once(i.pins))
            .chain(p.wal.as_ref().map(|_| wal.as_path()))
        {
            let m = private_regular(path)?;
            if !seen.insert((m.dev(), m.ino())) {
                bail!("aliased audit artifacts")
            };
        }
    }
    for (path, pin) in fields
        .into_iter()
        .chain(p.wal.as_ref().map(|p| (wal.as_path(), p)))
    {
        if !valid_sha(&pin.sha256) || &file_pin(path)? != pin {
            bail!("artifact digest mismatch")
        };
    }
    if file_pin(i.pins)?.sha256 != i.approved_pins_sha256 {
        bail!("approved pin digest mismatch");
    }
    Ok(())
}

// Stored CREATE TABLE text may omit IF NOT EXISTS; exactly that optional
// syntax has no effect on existing schema. Otherwise strict token equality.
fn meta_tokens(sql: &str) -> Result<Vec<String>> {
    let mut t = native_schema::strict_ddl_tokens(sql)?;
    if t.get(2..5).is_some_and(|x| x == ["if", "not", "exists"]) {
        t.drain(2..5);
    }
    Ok(t)
}
async fn verify_post_floor_schema(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
    overlay: OfflineOverlay,
) -> Result<()> {
    verify_post_floor_schema_with_actual(conn, manifest, overlay, None).await
}
/// Cold schema-only comparison for the independently approved full66
/// actual owner. Uses the exact existing imported manifest, authored overlay,
/// ledger schema and implicit-index checks. This confers no owner or write
/// authority and deliberately does not require the frozen original row counts
/// after legitimate runtime transactions. Caller must retain the actual
/// owner lock and separately verify current source/receipt/cursor closure.
pub async fn verify_actual_runtime_schema_on(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
    overlay: &ActualInitialOverlay,
) -> Result<()> {
    require_target_fk(conn).await?;
    verify_post_floor_schema_with_actual(conn, manifest, OfflineOverlay::None, Some(overlay)).await
}

async fn verify_post_floor_schema_with_actual(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
    overlay: OfflineOverlay,
    actual: Option<&ActualInitialOverlay>,
) -> Result<()> {
    verify_post_floor_schema_for_epoch(conn, manifest, overlay, actual, PostFloorEpoch::Legacy66)
        .await
}

/// Schema-only comparison for the private read-only after-image reader.
/// No origin/write/current-owner claim is created by this helper.
pub(super) async fn verify_rules79_after_image_schema_on(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
    epoch: PostFloorEpoch,
) -> Result<()> {
    require_target_fk(conn).await?;
    ensure!(
        matches!(
            epoch,
            PostFloorEpoch::Rules79 | PostFloorEpoch::Rules79AvatarClaimV2
        ),
        "invalid ordered Rules79 after-image epoch"
    );
    verify_post_floor_schema_for_epoch(conn, manifest, OfflineOverlay::None, None, epoch).await
}

async fn verify_post_floor_schema_for_epoch(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
    overlay: OfflineOverlay,
    actual: Option<&ActualInitialOverlay>,
    epoch: PostFloorEpoch,
) -> Result<()> {
    ensure!(
        actual.is_none() || matches!(overlay, OfflineOverlay::None),
        "mixed actual/offline overlay forbidden"
    );
    ensure!(
        epoch == PostFloorEpoch::Legacy66
            || (actual.is_none() && matches!(overlay, OfflineOverlay::None)),
        "ordered-reaction post-floor audit permits no runtime or offline overlay"
    );
    manifest.validate()?;
    native_schema::require_wal(conn).await?;
    if manifest.evidence.import_policy != Some(epoch.import_policy())
        || manifest.evidence.source_tables.len() != epoch.relation_count()
    {
        bail!("post-floor schema requires exact selected import policy")
    };
    let (mut objects, meta_count) = native_schema::read_objects(conn).await?;
    if meta_count != 4 {
        bail!("post-floor migration ledger inventory mismatch")
    };
    let sequence = objects
        .iter()
        .position(|o| o.kind == "table" && o.name == OBSERVATION)
        .context("missing named observation backing schema")?;
    let sequence = objects.remove(sequence);
    // The existing audit always passes false. Only the distinct, disposable
    // benchmark-copy builder can request this exact additional index.
    if matches!(overlay, OfflineOverlay::Index | OfflineOverlay::Projection) {
        let position = objects
            .iter()
            .position(|o| o.name == OFFLINE_INDEX_NAME)
            .context("missing offline benchmark index")?;
        let index = objects.remove(position);
        if index.kind != "index"
            || index.table_name != "telegram_messages"
            || native_schema::strict_ddl_tokens(
                index
                    .sql
                    .as_deref()
                    .context("missing benchmark index DDL")?,
            )? != native_schema::strict_ddl_tokens(OFFLINE_INDEX_DDL)?
        {
            bail!("offline benchmark index overlay mismatch");
        }
    }
    if matches!(overlay, OfflineOverlay::Projection) {
        for (kind, table, name, ddl) in OFFLINE_PROJECTION_OBJECTS {
            let position = objects
                .iter()
                .position(|o| o.name == name)
                .context("missing authored projection object")?;
            let object = objects.remove(position);
            if object.kind != kind
                || object.table_name != table
                || native_schema::strict_ddl_tokens(
                    object.sql.as_deref().context("missing projection DDL")?,
                )? != native_schema::strict_ddl_tokens(ddl)?
            {
                bail!("offline exact projection overlay mismatch")
            }
        }
        // Composite PKs create exactly one autoindex each. No broad name
        // pattern exemption: table identity, null SQL and ordered keys.
        for (table, keys) in [
            (
                "native_personal_activity_days",
                vec!["chat_id", "user_id", "editorial_day"],
            ),
            (
                "native_personal_reaction_totals",
                vec!["chat_id", "user_id"],
            ),
            (
                "native_personal_word_counts",
                vec!["chat_id", "user_id", "word"],
            ),
        ] {
            let name = format!("sqlite_autoindex_{table}_1");
            let position = objects
                .iter()
                .position(|o| o.name == name)
                .context("missing exact projection primary index")?;
            let o = objects.remove(position);
            if o.kind != "index" || o.table_name != table || o.sql.is_some() {
                bail!("projection primary index mismatch");
            }
            let mut rows = conn
                .query(&format!("PRAGMA index_info({name})"), ())
                .await?;
            for k in keys {
                let r = rows.next().await?.context("missing projection index key")?;
                if r.get::<String>(2)? != k {
                    bail!("projection primary index key mismatch");
                }
            }
            if rows.next().await?.is_some() {
                bail!("extra projection primary key");
            }
        }
    }
    if let Some(actual) = actual {
        actual.remove_and_verify(conn, &mut objects).await?;
    }
    if sequence.table_name != OBSERVATION
        || native_schema::strict_ddl_tokens(
            sequence.sql.as_deref().context("observation DDL missing")?,
        )? != native_schema::strict_ddl_tokens(OBSERVATION_DDL)?
        || objects != manifest.evidence.objects
    {
        bail!("post-floor exact schema overlay mismatch");
    }
    native_schema::validate_objects(
        conn,
        &manifest.evidence.source_tables,
        &objects,
        manifest.evidence.import_policy,
    )
    .await?;
    // Existing read_objects deliberately excludes migration-owned tables and
    // their autoindexes. Verify their exact authored DDL here, separately.
    let mut expected = BTreeMap::new();
    for stmt in META_TABLES_SQL.split(';').filter(|s| !s.trim().is_empty()) {
        let mut toks = meta_tokens(stmt)?;
        let name = toks
            .get(2)
            .context("migration metadata authored DDL invalid")?
            .clone();
        // Pinned Turso stores this single reserved metadata column quoted
        // even though our authored CREATE statement uses bare `key`.
        // Canonicalize only the expected, exact position; observed DDL
        // must still match the resulting literal tokens byte-for-byte.
        if name == "_turso_migration_meta" {
            if toks.get(3).map(String::as_str) != Some("(")
                || toks.get(4).map(String::as_str) != Some("key")
            {
                bail!("migration metadata authored key layout drift");
            }
            toks[4] = "\"key\"".to_owned();
        }
        expected.insert(name, toks);
    }
    let indexes = BTreeMap::from([
        (
            "sqlite_autoindex__turso_migration_meta_1",
            "_turso_migration_meta",
        ),
        (
            "sqlite_autoindex__turso_migration_batches_1",
            "_turso_migration_batches",
        ),
        (
            "sqlite_autoindex__turso_migration_tombstones_1",
            "_turso_migration_tombstones",
        ),
    ]);
    let mut seen_indexes = BTreeSet::new();
    let mut rows=conn.query("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE tbl_name IN ('_turso_migration_meta','_turso_migration_batches','_turso_migration_applied_changes','_turso_migration_tombstones')",()).await?;
    while let Some(row) = rows.next().await? {
        let kind = row.get::<String>(0)?;
        let name = row.get::<String>(1)?;
        let table = row.get::<String>(2)?;
        let sql = row.get::<Option<String>>(3)?;
        match kind.as_str() {
            "table" if name == table => {
                let expected = expected.remove(&name).context("unexpected ledger table")?;
                if meta_tokens(sql.as_deref().context("missing ledger DDL")?)? != expected {
                    bail!("ledger table DDL drift");
                }
            }
            "index"
                if sql.is_none()
                    && indexes.get(name.as_str()) == Some(&table.as_str())
                    && seen_indexes.insert(name) => {}
            _ => bail!("unexpected ledger schema object"),
        }
    }
    if !expected.is_empty() || seen_indexes.len() != indexes.len() {
        bail!("missing ledger schema object")
    };
    let keys = BTreeSet::from([
        native_schema::NATIVE_META_KEY,
        "snapshot_id",
        "snapshot_rows_sha256",
        "snapshot_schema_json",
        "snapshot_watermark",
        "last_change_seq",
        "native_batch_size",
        "snapshot_import_complete",
    ]);
    let mut seen = BTreeSet::new();
    let mut rows = conn
        .query("SELECT key FROM _turso_migration_meta", ())
        .await?;
    while let Some(row) = rows.next().await? {
        let key = row.get::<String>(0)?;
        if !keys.contains(key.as_str()) || !seen.insert(key) {
            bail!("unexpected ledger metadata key")
        };
    }
    if seen.len() != keys.len() {
        bail!("missing ledger metadata key")
    };
    drop(rows);
    let schema = meta_get(conn, "snapshot_schema_json")
        .await?
        .context("missing ledger source schema")?;
    if serde_json::from_str::<Vec<crate::model::TableSchema>>(&schema)?
        != manifest.evidence.source_tables
    {
        bail!("ledger source schema mismatch")
    };
    let recorded = meta_get(conn, native_schema::NATIVE_META_KEY)
        .await?
        .context("missing claimed native manifest")?;
    if serde_json::from_str::<NativeSchemaManifest>(&recorded)? != *manifest {
        bail!("recorded native manifest mismatch")
    };
    Ok(())
}
fn utf8(p: &Path) -> Result<&str> {
    p.to_str().context("non-UTF8 artifact path")
}

/// Aggregate-only result, not a cutover/activation receipt. The independently
/// approved pin must be supplied out of band. Do not call on the sole baseline
/// or a running database. All file bytes/sidecars are checked again after the
/// read-only owner closes, on both successful and rejected storage proofs.
pub async fn audit_post_floor_composite_voice_v3(
    i: &PostFloorAuditInputs<'_>,
) -> Result<PostFloorAudit> {
    audit_exact_post_floor(i, false, false, None, LegacyAuditSelection::None)
        .await?
        .0
        .into_storage_audit()
}

/// Immutable read-only post-floor qualification for the explicit ordered-
/// reaction 67-table source. Returns aggregate evidence only; never mints
/// the legacy in-process origin or a runtime/overlay/serving capability.
pub async fn audit_post_floor_composite_voice_v3_ordered_reactions_v1(
    i: &PostFloorAuditInputs<'_>,
) -> Result<PostFloorAudit> {
    let epoch = PostFloorEpoch::Ordered67;
    let (reconciled, pins, _, _) =
        reconcile_exact_post_floor(i, false, false, None, LegacyAuditSelection::None, epoch)
            .await?;
    validate_reconciled_evidence(&reconciled, &pins, epoch)?;
    Ok(reconciled.storage)
}

/// In-process exact Rules79 *storage* verification result. It can only be
/// constructed after the explicit Rules79 immutable post-floor verification
/// closes its read-only transaction and rechecks every artifact pin. It is
/// intentionally not Clone, Serialize, Deserialize, or convertible from an
/// aggregate report, Legacy66 origin, or Ordered67 verification.
///
/// This retains already independently approved artifact identities and their
/// typed catalogue/allocator reconciliation, not a path or a DB handle. It
/// does not qualify scope, rule policy, an owner, an epoch of runtime
/// admission, a writable target, replay, or ACK. Those require a separate
/// independently verified controller and cannot be inferred from this result.
pub struct VerifiedRules79ReadOnlyOrigin {
    reconciled: ReconciledImport,
    pins: PostFloorPins,
}

impl VerifiedRules79ReadOnlyOrigin {
    pub fn header(&self) -> &crate::SnapshotHeader {
        &self.reconciled.header
    }

    pub fn native_manifest(&self) -> &NativeSchemaManifest {
        &self.reconciled.manifest
    }

    pub fn sequences(&self) -> &crate::sequences::SequenceManifest {
        &self.reconciled.sequences
    }

    pub fn floors(&self) -> &CoreIdentityFloor {
        &self.reconciled.floors
    }

    pub fn storage(&self) -> &PostFloorAudit {
        &self.reconciled.storage
    }

    /// Verified file digests and sizes only; these serializable metadata
    /// cannot reconstruct this result, authorize a writer, or establish scope.
    pub fn artifact_pins(&self) -> &PostFloorPins {
        &self.pins
    }

    fn into_storage_audit(self) -> PostFloorAudit {
        self.reconciled.storage
    }
}

/// The exact same immutable Rules79 audit, retaining its already reconciled
/// in-process data rather than losing it to an aggregate-only report. No scope
/// or legacy-disposition selection; keep the existing Rules79 restriction.
pub async fn verify_ordered_rules_read_only_origin(
    i: &PostFloorAuditInputs<'_>,
) -> Result<VerifiedRules79ReadOnlyOrigin> {
    let epoch = PostFloorEpoch::Rules79;
    let (reconciled, pins, rag, vectors) =
        reconcile_exact_post_floor(i, false, false, None, LegacyAuditSelection::None, epoch)
            .await?;
    validate_reconciled_evidence(&reconciled, &pins, epoch)?;
    ensure!(
        rag.is_none()
            && vectors.is_none()
            && reconciled.scope.is_none()
            && reconciled.legacy_disposition.is_none()
            && reconciled.initial_ledger.is_none(),
        "Rules79 read-only verification unexpectedly selected scoped evidence"
    );
    Ok(VerifiedRules79ReadOnlyOrigin { reconciled, pins })
}

/// Distinct aggregate-only 79-table CLI proof. No origin or serving capability
/// is returned across this entry point; the same typed verification backs it.
pub async fn audit_post_floor_ordered_rules_v1(
    i: &PostFloorAuditInputs<'_>,
) -> Result<PostFloorAudit> {
    Ok(verify_ordered_rules_read_only_origin(i)
        .await?
        .into_storage_audit())
}

/// Internal read-only facts used by the two explicitly selected diagnostics.
/// Neither this trait nor the V2 origin is exposed to the application or
/// a writer. The existing public V1 origin remains a distinct concrete type.
pub(super) trait OrderedRulesStorageReadback {
    fn epoch(&self) -> PostFloorEpoch;
    fn header(&self) -> &crate::SnapshotHeader;
    fn native_manifest(&self) -> &NativeSchemaManifest;
    fn sequences(&self) -> &crate::sequences::SequenceManifest;
    fn floors(&self) -> &CoreIdentityFloor;
    fn storage(&self) -> &PostFloorAudit;
    fn artifact_pins(&self) -> &PostFloorPins;
}

impl OrderedRulesStorageReadback for VerifiedRules79ReadOnlyOrigin {
    fn epoch(&self) -> PostFloorEpoch {
        PostFloorEpoch::Rules79
    }
    fn header(&self) -> &crate::SnapshotHeader {
        self.header()
    }
    fn native_manifest(&self) -> &NativeSchemaManifest {
        self.native_manifest()
    }
    fn sequences(&self) -> &crate::sequences::SequenceManifest {
        self.sequences()
    }
    fn floors(&self) -> &CoreIdentityFloor {
        self.floors()
    }
    fn storage(&self) -> &PostFloorAudit {
        self.storage()
    }
    fn artifact_pins(&self) -> &PostFloorPins {
        self.artifact_pins()
    }
}

struct VerifiedRules79AvatarV2ReadOnlyOrigin {
    reconciled: ReconciledImport,
    pins: PostFloorPins,
}
impl OrderedRulesStorageReadback for VerifiedRules79AvatarV2ReadOnlyOrigin {
    fn epoch(&self) -> PostFloorEpoch {
        PostFloorEpoch::Rules79AvatarClaimV2
    }
    fn header(&self) -> &crate::SnapshotHeader {
        &self.reconciled.header
    }
    fn native_manifest(&self) -> &NativeSchemaManifest {
        &self.reconciled.manifest
    }
    fn sequences(&self) -> &crate::sequences::SequenceManifest {
        &self.reconciled.sequences
    }
    fn floors(&self) -> &CoreIdentityFloor {
        &self.reconciled.floors
    }
    fn storage(&self) -> &PostFloorAudit {
        &self.reconciled.storage
    }
    fn artifact_pins(&self) -> &PostFloorPins {
        &self.pins
    }
}

async fn verify_ordered_rules_avatar_v2_read_only_origin(
    i: &PostFloorAuditInputs<'_>,
) -> Result<VerifiedRules79AvatarV2ReadOnlyOrigin> {
    let epoch = PostFloorEpoch::Rules79AvatarClaimV2;
    let (reconciled, pins, rag, vectors) =
        reconcile_exact_post_floor(i, false, false, None, LegacyAuditSelection::None, epoch)
            .await?;
    validate_reconciled_evidence(&reconciled, &pins, epoch)?;
    ensure!(
        rag.is_none()
            && vectors.is_none()
            && reconciled.scope.is_none()
            && reconciled.legacy_disposition.is_none()
            && reconciled.initial_ledger.is_none(),
        "Avatar V2 read-only verification unexpectedly selected scoped evidence"
    );
    Ok(VerifiedRules79AvatarV2ReadOnlyOrigin { reconciled, pins })
}

/// Explicit aggregate-only audit for an Avatar Claim V2 fresh import. No
/// conversion to the historical Rules79 origin type used by the V1 writer.
pub async fn audit_post_floor_ordered_rules_avatar_claim_v2(
    i: &PostFloorAuditInputs<'_>,
) -> Result<PostFloorAudit> {
    Ok(verify_ordered_rules_avatar_v2_read_only_origin(i)
        .await?
        .reconciled
        .storage)
}

/// Separate aggregate-only diagnostic. Current model and status counts are
/// evidence, never runtime admission: the exact original import carries no
/// native revision activation or provider/worker proof.
pub async fn audit_offline_cursed_rag(
    i: &PostFloorAuditInputs<'_>,
) -> Result<OfflineCursedRagAudit> {
    let (origin, detail, _) =
        audit_exact_post_floor(i, true, false, None, LegacyAuditSelection::None).await?;
    let storage = origin.into_storage_audit()?;
    Ok(OfflineCursedRagAudit {
        format: "anatase-offline-cursed-rag-audit-v1",
        runtime_admission: false,
        writable_target_supported: false,
        storage,
        detail: detail.context("missing offline RAG aggregate")?,
    })
}

/// Independent vector-projection diagnostic extends the unchanged v1 RAG
/// diagnostic with exact application vector representation checks for ALL
/// retained ready rows, not just scope/searchability-filtered rows.
pub async fn audit_offline_cursed_rag_vectors(
    i: &PostFloorAuditInputs<'_>,
) -> Result<OfflineCursedVectorAudit> {
    let (origin, detail, vectors) =
        audit_exact_post_floor(i, true, true, None, LegacyAuditSelection::None).await?;
    let storage = origin.into_storage_audit()?;
    Ok(OfflineCursedVectorAudit {
        format: "anatase-offline-cursed-rag-vector-audit-v1",
        runtime_admission: false,
        writable_target_supported: false,
        rag: OfflineCursedRagAudit {
            format: "anatase-offline-cursed-rag-audit-v1",
            runtime_admission: false,
            writable_target_supported: false,
            storage,
            detail: detail.context("missing offline RAG aggregate")?,
        },
        vectors: vectors.context("missing offline vector aggregate")?,
    })
}

async fn audit_exact_post_floor(
    i: &PostFloorAuditInputs<'_>,
    rag: bool,
    vectors: bool,
    scope_chat_id: Option<i64>,
    legacy_selection: LegacyAuditSelection,
) -> Result<(
    VerifiedPostFloorOrigin,
    Option<RagStorageDetail>,
    Option<VectorProjectionDetail>,
)> {
    let (reconciled, pins, detail, vectors) = reconcile_exact_post_floor(
        i,
        rag,
        vectors,
        scope_chat_id,
        legacy_selection,
        PostFloorEpoch::Legacy66,
    )
    .await?;
    // Only the exact original path and full immutable pre/post pin envelope
    // can mint this value. Overlay and ordered67 audits never reach here.
    Ok((
        VerifiedPostFloorOrigin { reconciled, pins },
        detail,
        vectors,
    ))
}

async fn reconcile_exact_post_floor(
    i: &PostFloorAuditInputs<'_>,
    rag: bool,
    vectors: bool,
    scope_chat_id: Option<i64>,
    legacy_selection: LegacyAuditSelection,
    epoch: PostFloorEpoch,
) -> Result<(
    ReconciledImport,
    PostFloorPins,
    Option<RagStorageDetail>,
    Option<VectorProjectionDetail>,
)> {
    ensure!(
        epoch == PostFloorEpoch::Legacy66
            || (!rag
                && !vectors
                && scope_chat_id.is_none()
                && matches!(legacy_selection, LegacyAuditSelection::None)),
        "ordered-reaction post-floor evidence is storage-only"
    );
    // Strip every internal error chain from the public diagnostic boundary.
    let pin_meta =
        private_regular(i.pins).map_err(|_| anyhow::anyhow!("post-floor pins unavailable"))?;
    if pin_meta.len() > 16384 {
        bail!("post-floor pins invalid")
    };
    let pins_bytes =
        fs::read(i.pins).map_err(|_| anyhow::anyhow!("post-floor pins unavailable"))?;
    if sha(&pins_bytes) != i.approved_pins_sha256 {
        bail!("post-floor approved pin digest mismatch")
    };
    let pins: PostFloorPins = serde_json::from_slice(&pins_bytes)
        .map_err(|_| anyhow::anyhow!("post-floor pins invalid"))?;
    validate_components_for_epoch(i, &pins, epoch)
        .map_err(|_| anyhow::anyhow!("post-floor artifact precheck rejected"))?;
    let result = verify_target_detail_for_epoch(
        i,
        &pins,
        i.target,
        OfflineOverlay::None,
        AuditDetailSelection {
            rag,
            vectors,
            scope_chat_id,
            legacy_selection,
        },
        epoch,
    )
    .await;
    validate_components_for_epoch(i, &pins, epoch)
        .map_err(|_| anyhow::anyhow!("post-floor artifacts changed during audit"))?;
    let (reconciled, detail, vectors) = result?;
    Ok((reconciled, pins, detail, vectors))
}

// Private exact reconciliation. A derived benchmark overlay never returns a
// baseline receipt through the public audit entry point.
async fn verify_target(
    i: &PostFloorAuditInputs<'_>,
    pins: &PostFloorPins,
    target: &Path,
    overlay: OfflineOverlay,
) -> Result<PostFloorAudit> {
    Ok(verify_target_detail(
        i,
        pins,
        target,
        overlay,
        AuditDetailSelection {
            rag: false,
            vectors: false,
            scope_chat_id: None,
            legacy_selection: LegacyAuditSelection::None,
        },
    )
    .await?
    .0
    .storage)
}

struct AuditDetailSelection {
    rag: bool,
    vectors: bool,
    scope_chat_id: Option<i64>,
    legacy_selection: LegacyAuditSelection,
}

async fn verify_target_detail(
    i: &PostFloorAuditInputs<'_>,
    pins: &PostFloorPins,
    target: &Path,
    overlay: OfflineOverlay,
    selection: AuditDetailSelection,
) -> Result<(
    ReconciledImport,
    Option<RagStorageDetail>,
    Option<VectorProjectionDetail>,
)> {
    verify_target_detail_for_epoch(
        i,
        pins,
        target,
        overlay,
        selection,
        PostFloorEpoch::Legacy66,
    )
    .await
}

async fn verify_target_detail_for_epoch(
    i: &PostFloorAuditInputs<'_>,
    pins: &PostFloorPins,
    target: &Path,
    overlay: OfflineOverlay,
    selection: AuditDetailSelection,
    epoch: PostFloorEpoch,
) -> Result<(
    ReconciledImport,
    Option<RagStorageDetail>,
    Option<VectorProjectionDetail>,
)> {
    let AuditDetailSelection {
        rag,
        vectors,
        scope_chat_id,
        legacy_selection,
    } = selection;
    let manifest = native_schema::read_native_schema_manifest(utf8(i.native_manifest)?)
        .map_err(|_| anyhow::anyhow!("post-floor native manifest rejected"))?;
    let sequences = crate::sequences::read_sequence_manifest(utf8(i.sequences)?)
        .map_err(|_| anyhow::anyhow!("post-floor sequence manifest rejected"))?;
    if pins.floor_report.bytes > 1048576 {
        bail!("post-floor seed report rejected")
    };
    let report_text = fs::read_to_string(i.floor_report)
        .map_err(|_| anyhow::anyhow!("post-floor seed report unavailable"))?;
    // Exact original seed command stdout; never parse arbitrary log lines.
    let report = report_text
        .trim_end_matches('\n')
        .strip_prefix(epoch.floor_prefix())
        .and_then(|s| s.strip_suffix(" writable_target_supported=false"))
        .context("post-floor seed report format rejected")?;
    let report: CoreIdentityFloor = serde_json::from_str(report)
        .map_err(|_| anyhow::anyhow!("post-floor seed report rejected"))?;
    let source = streaming::PreparedSource::prepare_domain(
        utf8(i.snapshot)?,
        &manifest,
        Some(epoch.import_domain()),
    )
    .await
    .map_err(|_| anyhow::anyhow!("post-floor source validation rejected"))?;
    let db = turso::Builder::new_local(utf8(target)?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await
        .map_err(|_| anyhow::anyhow!("post-floor read-only open failed"))?;
    let conn = db
        .connect()
        .map_err(|_| anyhow::anyhow!("post-floor read-only connection failed"))?;
    conn.execute_batch("PRAGMA foreign_keys=ON; BEGIN;")
        .await
        .map_err(|_| anyhow::anyhow!("post-floor read transaction failed"))?;
    require_target_fk(&conn)
        .await
        .map_err(|_| anyhow::anyhow!("post-floor FK mode rejected"))?;
    verify_post_floor_schema_for_epoch(&conn, &manifest, overlay, None, epoch)
        .await
        .map_err(|_| anyhow::anyhow!("post-floor schema rejected"))?;
    let batches = streaming::verify_direct_final_payload(&conn, &source)
        .await
        .map_err(|_| anyhow::anyhow!("post-floor row or ledger reconciliation rejected"))?;
    let allocator_result = if matches!(
        epoch,
        PostFloorEpoch::Rules79 | PostFloorEpoch::Rules79AvatarClaimV2
    ) {
        crate::id_floor::verify_ordered_rules79_post_floor(
            &conn,
            &source.header,
            &sequences,
            &report,
        )
        .await
    } else {
        crate::id_floor::verify_composite_voice_v3_post_floor(
            &conn,
            &source.header,
            &sequences,
            &report,
        )
        .await
    };
    allocator_result.map_err(|_| anyhow::anyhow!("post-floor allocator proof rejected"))?;
    // Capture only the small independently verified import batch ledger
    // for the scoped in-process origin. Old CLI/global reports and full
    // payload verification remain unchanged; no second source payload scan.
    let initial_ledger = if scope_chat_id.is_some() {
        Some(
            streaming::VerifiedInitialLedger::capture_after_full_proof(
                &conn,
                &source.header,
                batches,
            )
            .await
            .map_err(|_| anyhow::anyhow!("sealed initial ledger capture rejected"))?,
        )
    } else {
        None
    };
    let detail = if rag {
        Some(
            read_rag_storage_detail(&conn, &source.row_counts())
                .await
                .map_err(|_| anyhow::anyhow!("offline RAG aggregate rejected"))?,
        )
    } else {
        None
    };
    let vectors = if vectors {
        Some(
            read_ready_vector_projections(
                &conn,
                detail
                    .as_ref()
                    .context("missing RAG prerequisite")?
                    .gemma2_status_counts["ready"],
            )
            .await
            .map_err(|_| anyhow::anyhow!("offline vector aggregate rejected"))?,
        )
    } else {
        None
    };
    // Aggregate-only selected scope binding in the same already reconciled
    // read transaction; no row values, new read handle or second typed scan.
    let scope = if let Some(chat_id) = scope_chat_id {
        Some(
            read_verified_scope_counts(&conn, chat_id)
                .await
                .map_err(|_| anyhow::anyhow!("offline selected scope aggregate rejected"))?,
        )
    } else {
        None
    };
    let expected_legacy_rows = || {
        source
            .row_counts()
            .get("telegram_update_inbox")
            .copied()
            .context("missing verified legacy inbox table")
    };
    let legacy_disposition = match legacy_selection {
        LegacyAuditSelection::None => None,
        LegacyAuditSelection::Scoped(bot_id) => {
            let chat_id = scope_chat_id.context("missing selected group scope")?;
            Some(
                legacy_inbox_disposition::read_disposition(
                    &conn,
                    bot_id,
                    chat_id,
                    expected_legacy_rows()?,
                )
                .await
                .map_err(|_| anyhow::anyhow!("offline legacy disposition aggregate rejected"))?,
            )
        }
        #[cfg(test)]
        LegacyAuditSelection::Unscoped => {
            ensure!(
                scope_chat_id.is_none(),
                "unscoped diagnostic cannot select a chat"
            );
            Some(
                legacy_inbox_disposition::read_unscoped_disposition(&conn, expected_legacy_rows()?)
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!("offline unscoped legacy disposition aggregate rejected")
                    })?,
            )
        }
    };
    conn.execute("COMMIT", ())
        .await
        .map_err(|_| anyhow::anyhow!("post-floor read transaction close failed"))?;
    drop(conn);
    drop(db);
    let table_counts = source.row_counts();
    let rows = table_counts.values().try_fold(0usize, |acc, n| {
        acc.checked_add(*n).context("post-floor row count overflow")
    })?;
    let storage = PostFloorAudit {
        format: epoch.storage_format(),
        writable_target_supported: false,
        approved_pins_sha256: i.approved_pins_sha256.into(),
        rows,
        batches,
        table_counts,
        foreign_keys: source
            .header
            .tables
            .iter()
            .map(|t| t.foreign_keys.len())
            .sum(),
        serial_floors: epoch.serial_count(),
        observation_allocator_verified: true,
    };
    Ok((
        ReconciledImport {
            header: source.header,
            manifest,
            sequences,
            floors: report,
            storage,
            scope,
            legacy_disposition,
            initial_ledger,
        },
        detail,
        vectors,
    ))
}

async fn read_verified_scope_counts(
    conn: &Connection,
    chat_id: i64,
) -> Result<VerifiedScopeCounts> {
    if chat_id >= 0 {
        bail!("invalid selected group scope");
    }
    let mut rows = conn.query(
        "SELECT (SELECT count(*) FROM telegram_messages WHERE chat_id=?1), (SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND status='ready')",
        (chat_id,),
    ).await?;
    let row = rows
        .next()
        .await?
        .context("missing selected scope counts")?;
    let messages = usize::try_from(row.get::<i64>(0)?)?;
    let ready_gemma2 = usize::try_from(row.get::<i64>(1)?)?;
    if rows.next().await?.is_some() {
        bail!("unexpected selected scope count multiplicity");
    }
    Ok(VerifiedScopeCounts {
        chat_id,
        messages,
        ready_gemma2,
    })
}

/// Keep the profile diagnostic bound to the exact full storage proof. The
/// source streaming validator already checks all vector dimensions and finite
/// coordinates, timestamps, Gemma claim clock, original rows and floors.
#[derive(Debug, Serialize)]
pub struct OfflineCursedRagAudit {
    pub format: &'static str,
    pub runtime_admission: bool,
    pub writable_target_supported: bool,
    pub storage: PostFloorAudit,
    pub detail: RagStorageDetail,
}
#[derive(Debug, Serialize)]
pub struct RagStorageDetail {
    pub source_vector_dimensions_and_finiteness_verified: bool,
    pub gemma2_status_counts: BTreeMap<String, i64>,
    pub ready_wrong_model: i64,
    pub ready_missing_payload: i64,
    pub nonready_payload_retained: i64,
    pub processing_incomplete_claim: i64,
    pub nonprocessing_retained_lease: i64,
    pub negative_attempts: i64,
    pub zero_generation_rows: i64,
    pub gemma2_clock: i64,
    pub gemma2_max_retained_generation: i64,
    pub historical_job_counts: BTreeMap<String, usize>,
    pub historical_jobs_empty: bool,
    pub native_revision_epoch_qualified: bool,
}

// Must match the application profile in src/features/memory/embedding.rs.
// A source-only test below binds it to the exact checked-in declaration.
const CURSED_GEMMA2_MODEL: &str =
    "onnx-community/embeddinggemma-2-ONNX@daa72c51243991dfcaf9f9137d2c573d8f7790c0:q4";
const POST_HISTORY_DOMAIN: [&str; 6] = [
    "post_comment_jobs",
    "post_history_entries",
    "post_comment_job_operator_audit",
    "chat_research_runs",
    "llm_generations",
    "search_runs",
];

async fn read_rag_storage_detail(
    conn: &Connection,
    counts: &BTreeMap<String, usize>,
) -> Result<RagStorageDetail> {
    let mut statuses = [
        "pending",
        "processing",
        "retry_wait",
        "ready",
        "failed",
        "ignored",
    ]
    .into_iter()
    .map(|status| (status.to_owned(), 0_i64))
    .collect::<BTreeMap<_, _>>();
    let mut rows = conn
        .query(
            "SELECT status,count(*) FROM telegram_message_embeddings_gemma2 GROUP BY status",
            (),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let status = row.get::<String>(0)?;
        let count = row.get::<i64>(1)?;
        *statuses
            .get_mut(&status)
            .context("unexpected Gemma status")? = count;
    }
    drop(rows);
    let expected = *counts
        .get("telegram_message_embeddings_gemma2")
        .context("missing Gemma source table count")?;
    let actual = statuses
        .values()
        .try_fold(0usize, |sum, &value| {
            sum.checked_add(usize::try_from(value).ok()?)
        })
        .context("invalid Gemma total")?;
    if actual != expected {
        bail!("Gemma source count mismatch");
    }
    // These are diagnostics, not a claim that legacy zero generations,
    // stale models, or interrupted leases may be safely rewritten.
    let mut rows = conn.query("SELECT
      COALESCE(sum(CASE WHEN status='ready' AND (embedding_model IS NULL OR embedding_model<>?1) THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN status='ready' AND (embedding IS NULL OR embedding_model IS NULL) THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN status<>'ready' AND (embedding IS NOT NULL OR embedding_model IS NOT NULL) THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN status='processing' AND (claim_generation<=0 OR attempts<=0 OR processing_started_at IS NULL OR lease_expires_at IS NULL OR lease_expires_at<=processing_started_at) THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN status<>'processing' AND (processing_started_at IS NOT NULL OR lease_expires_at IS NOT NULL) THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN attempts<0 THEN 1 ELSE 0 END),0),
      COALESCE(sum(CASE WHEN claim_generation=0 THEN 1 ELSE 0 END),0),
      (SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1),
      COALESCE(max(claim_generation),0) FROM telegram_message_embeddings_gemma2", (CURSED_GEMMA2_MODEL,)).await?;
    let row = rows.next().await?.context("missing Gemma aggregate")?;
    let historical_job_counts = POST_HISTORY_DOMAIN
        .into_iter()
        .map(|table| {
            Ok((
                table.to_owned(),
                *counts
                    .get(table)
                    .context("missing historical job source count")?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let detail = RagStorageDetail {
        source_vector_dimensions_and_finiteness_verified: true,
        gemma2_status_counts: statuses,
        ready_wrong_model: row.get(0)?,
        ready_missing_payload: row.get(1)?,
        nonready_payload_retained: row.get(2)?,
        processing_incomplete_claim: row.get(3)?,
        nonprocessing_retained_lease: row.get(4)?,
        negative_attempts: row.get(5)?,
        zero_generation_rows: row.get(6)?,
        gemma2_clock: row.get(7)?,
        gemma2_max_retained_generation: row.get(8)?,
        historical_jobs_empty: historical_job_counts.values().all(|&count| count == 0),
        historical_job_counts,
        // Exact full baseline has no selected runtime revision activation.
        native_revision_epoch_qualified: false,
    };
    if rows.next().await?.is_some() {
        bail!("unexpected Gemma aggregate multiplicity");
    }
    Ok(detail)
}

#[cfg(test)]
#[path = "full_import_refusal_fixture.rs"]
mod full_import_refusal_fixture;

#[cfg(test)]
#[test]
fn offline_rag_model_matches_application_profile() {
    let source = include_str!("../../../../src/features/memory/embedding.rs");
    assert!(source.contains(&format!(
        "pub const EMBEDDINGGEMMA2_MODEL_ID: &str =\n    \"{CURSED_GEMMA2_MODEL}\";"
    )));
}

// Use the very same dependency-free application representation function,
// including nonzero-norm and text-length bounds. No separate parser or
// reinterpretation of vector bytes, no registration of runtime code.
#[path = "../../../../src/features/search_turso/gemma_vector.rs"]
mod application_gemma_vector;

#[derive(Debug, Serialize)]
pub struct OfflineCursedVectorAudit {
    pub format: &'static str,
    pub runtime_admission: bool,
    pub writable_target_supported: bool,
    pub rag: OfflineCursedRagAudit,
    pub vectors: VectorProjectionDetail,
}
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct VectorProjectionDetail {
    pub all_ready_rows_checked: i64,
    pub ready_exact_app_projectable: i64,
    // Keys are ONLY static application error strings (or missing payload).
    pub ready_projection_rejections: BTreeMap<&'static str, i64>,
    // No claim about selected-scope searchability or runtime epoch.
    pub selected_scope_read_qualified: bool,
}
impl VectorProjectionDetail {
    fn observe(&mut self, text: Option<&str>, model: Option<&str>) -> Result<()> {
        let result = match (text, model) {
            (Some(text), Some(model)) => {
                application_gemma_vector::project_gemma2(text, model, CURSED_GEMMA2_MODEL)
                    .map(|_| ())
            }
            _ => Err("missing ready payload"),
        };
        self.all_ready_rows_checked = self
            .all_ready_rows_checked
            .checked_add(1)
            .context("vector count overflow")?;
        match result {
            Ok(()) => {
                self.ready_exact_app_projectable = self
                    .ready_exact_app_projectable
                    .checked_add(1)
                    .context("vector count overflow")?
            }
            Err(class) => {
                let counter = self.ready_projection_rejections.entry(class).or_default();
                *counter = counter.checked_add(1).context("vector count overflow")?;
            }
        }
        Ok(())
    }
}
async fn read_ready_vector_projections(
    conn: &Connection,
    expected: i64,
) -> Result<VectorProjectionDetail> {
    let mut result = VectorProjectionDetail::default();
    let mut rows=conn.query("SELECT embedding,embedding_model FROM telegram_message_embeddings_gemma2 WHERE status='ready'",()).await?;
    while let Some(row) = rows.next().await? {
        let text = row.get::<Option<String>>(0)?;
        let model = row.get::<Option<String>>(1)?;
        result.observe(text.as_deref(), model.as_deref())?;
    }
    if result.all_ready_rows_checked != expected {
        bail!("ready vector aggregate count mismatch");
    }
    Ok(result)
}

#[cfg(test)]
#[test]
fn offline_ready_vector_projection_aggregate_exact_errors() {
    let valid = serde_json::to_string(&vec![0.125_f32; 512]).unwrap();
    let zero = serde_json::to_string(&vec![-0.0_f32; 512]).unwrap();
    // JSON whitespace remains valid source representation, but the exact app
    // rejects oversized representation; do not normalize it in the audit.
    let oversized = format!("[{}{}", " ".repeat(512 * 32 + 2), &valid[1..]);
    let mut detail = VectorProjectionDetail::default();
    for (text, model) in [
        (Some(valid.as_str()), Some(CURSED_GEMMA2_MODEL)),
        (Some(zero.as_str()), Some(CURSED_GEMMA2_MODEL)),
        (Some(oversized.as_str()), Some(CURSED_GEMMA2_MODEL)),
        (Some(valid.as_str()), Some("wrong")),
        (None, Some(CURSED_GEMMA2_MODEL)),
    ] {
        detail.observe(text, model).unwrap();
    }
    assert_eq!(detail.all_ready_rows_checked, 5);
    assert_eq!(detail.ready_exact_app_projectable, 1);
    assert_eq!(
        detail.ready_projection_rejections,
        BTreeMap::from([
            (
                "Gemma2 vector must have exactly 512 components and nonzero norm",
                1
            ),
            ("oversized Gemma2 vector text", 1),
            (
                "Gemma2 embedding model differs from configured exact model",
                1
            ),
            ("missing ready payload", 1),
        ])
    );
    assert!(!detail.selected_scope_read_qualified);
}

/// Separate performance evidence, never accepted as baseline import pins or
/// a writable runtime proof. Only derived copies may carry this index.
#[derive(Debug, Serialize)]
pub struct OfflineStatsIndexCopy {
    pub format: &'static str,
    pub runtime_admission: bool,
    pub writable_target_supported: bool,
    pub approved_pins_sha256: String,
    pub baseline_rows: usize,
    pub baseline_batches: usize,
    pub table_counts: BTreeMap<String, usize>,
    pub foreign_keys: usize,
    pub serial_floors: usize,
    pub observation_allocator_verified: bool,
    pub index_ddl: &'static str,
    pub index_build_ms: u128,
    pub main: FilePin,
    pub wal: Option<FilePin>,
}

fn copy_private_new(src: &Path, dest: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let parent = dest.parent().context("missing derived copy parent")?;
        let meta = fs::symlink_metadata(parent)?;
        if !dest.is_absolute()
            || parent.canonicalize()? != parent
            || !meta.is_dir()
            || meta.mode() & 0o077 != 0
            || meta.uid() != private_regular(src)?.uid()
            || exists(dest)?
        {
            bail!("derived copy must be a new owner-private file");
        }
        let mut output = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dest)?;
        std::io::copy(&mut File::open(src)?, &mut output)?;
        output.sync_all()?;
        private_regular(dest)?;
    }
    #[cfg(not(unix))]
    bail!("offline copy requires Unix private file identity");
    Ok(())
}

fn derived_pins(target: &Path) -> Result<(FilePin, Option<FilePin>)> {
    if exists(&sidecar(target, "-shm"))? || exists(&sidecar(target, "-journal"))? {
        bail!("unexpected derived sidecars");
    }
    let wal = sidecar(target, "-wal");
    Ok((
        file_pin(target)?,
        exists(&wal)?.then(|| file_pin(&wal)).transpose()?,
    ))
}

pub use super::fallback_preflight::Rules79FallbackDiagnostic;

/// Externally asserted distinct local fallback database identity and
/// quiescence, in addition to the preexisting exact historical origin and
/// independently pinned scope association. These facts do not prove restore
/// ancestry or grant reverse execution/current owner authority.
pub struct Rules79FallbackDiagnosticInputs<'a> {
    pub baseline: &'a PostFloorAuditInputs<'a>,
    pub scope_artifact: &'a Path,
    pub scope_pin: &'a FilePin,
    pub expected_instance: &'a str,
    pub expected_discussion_chat: i64,
    pub expected_source_channel: Option<i64>,
    pub fallback_pg_url: &'a str,
    pub expected_fallback_system_identifier: &'a str,
    pub expected_fallback_database: &'a str,
    pub expected_fallback_database_oid: i64,
    pub fallback_quiesced: bool,
}

/// Aggregate-only historical data diagnostic. Input files remain read-only,
/// and the separately addressed fallback is inspected in one read-only
/// transaction. No credential, row data, physical identifier or scope value
/// is returned, and no operator write capability is constructed.
pub async fn diagnose_rules79_fallback_read_only(
    input: &Rules79FallbackDiagnosticInputs<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    diagnose_rules79_fallback_inner(input).await
        .map_err(|_|anyhow::anyhow!("Rules79 fallback historical match rejected (identity, scope, schema, rows, allocator or quiescence)"))
}

async fn diagnose_rules79_fallback_inner(
    input: &Rules79FallbackDiagnosticInputs<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    ensure!(
        input.fallback_quiesced,
        "externally quiesced fallback required"
    );
    let i = input.baseline;
    let origin = verify_ordered_rules_read_only_origin(i).await?;
    diagnose_ordered_rules_fallback_with_origin(input, &origin).await
}

pub async fn diagnose_rules79_avatar_claim_v2_fallback_read_only(
    input: &Rules79FallbackDiagnosticInputs<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    let result = async {
        ensure!(
            input.fallback_quiesced,
            "externally quiesced fallback required"
        );
        let origin = verify_ordered_rules_avatar_v2_read_only_origin(input.baseline).await?;
        diagnose_ordered_rules_fallback_with_origin(input, &origin).await
    }
    .await;
    result.map_err(|_| anyhow::anyhow!("Avatar Claim V2 fallback historical match rejected (identity, scope, schema, rows, allocator or quiescence)"))
}

async fn diagnose_ordered_rules_fallback_with_origin(
    input: &Rules79FallbackDiagnosticInputs<'_>,
    origin: &impl OrderedRulesStorageReadback,
) -> Result<Rules79FallbackDiagnostic> {
    let i = input.baseline;
    let pins = origin.artifact_pins();
    let check = || -> Result<()> {
        validate_components_for_epoch(i, pins, origin.epoch())?;
        scope_artifact::verify_storage_historical_scope(
            origin,
            input.scope_artifact,
            input.scope_pin,
            input.expected_instance,
            input.expected_discussion_chat,
            input.expected_source_channel,
        )?;
        Ok(())
    };
    check()?;
    let result = async {
        let prepared = streaming::PreparedSource::prepare_domain(
            utf8(i.snapshot)?,
            origin.native_manifest(),
            Some(origin.epoch().import_domain()),
        )
        .await?;
        super::fallback_preflight::verify_fallback_pg(
            origin,
            &prepared,
            &super::fallback_preflight::ExpectedFallback {
                url: input.fallback_pg_url,
                system_identifier: input.expected_fallback_system_identifier,
                database: input.expected_fallback_database,
                database_oid: input.expected_fallback_database_oid,
                instance: input.expected_instance,
                discussion: input.expected_discussion_chat,
                channel: input.expected_source_channel,
            },
        )
        .await
    }
    .await;
    check()?;
    result
}

pub use super::reverse_data::reverse_after_image::{
    ReverseTableDeltaCounts, Rules79ReverseDiagnostic,
};

/// Independently supplied private after-image pin facts. These identify
/// only bytes, not a trusted post-cutover checkpoint or current scope.
pub struct Rules79ReverseDiagnosticInputs<'a> {
    pub baseline: &'a PostFloorAuditInputs<'a>,
    pub scope_artifact: &'a Path,
    pub scope_pin: &'a FilePin,
    pub expected_instance: &'a str,
    pub expected_discussion_chat: i64,
    pub expected_source_channel: Option<i64>,
    pub after_target: &'a Path,
    pub after_main: &'a FilePin,
    pub after_wal: Option<&'a FilePin>,
    pub after_quiesced: bool,
}

/// Diagnostic only. Existing immutable historical origin verification is
/// mandatory; current after-image authority and rollback execution are not
/// inferred from these bytes. Input artifacts are never opened for writing;
/// mixed-key comparisons use disposable owner-private scratch storage.
/// Output is bounded aggregate counts, no table rows, keys or values.
pub async fn diagnose_rules79_reverse_read_only(
    input: &Rules79ReverseDiagnosticInputs<'_>,
) -> Result<Rules79ReverseDiagnostic> {
    diagnose_rules79_reverse_inner(input).await
        .map_err(|_| anyhow::anyhow!("streaming Rules79 reverse diagnostic rejected (identity, schema, data, allocator or resource bound)"))
}

async fn diagnose_rules79_reverse_inner(
    input: &Rules79ReverseDiagnosticInputs<'_>,
) -> Result<Rules79ReverseDiagnostic> {
    ensure!(
        input.after_quiesced
            && valid_sha(&input.after_main.sha256)
            && input.after_wal.is_none_or(|p| valid_sha(&p.sha256)),
        "after-image quiescence and valid independent pins required"
    );
    let i = input.baseline;
    let origin = verify_ordered_rules_read_only_origin(i).await?;
    diagnose_ordered_rules_reverse_with_origin(input, &origin).await
}

pub async fn diagnose_rules79_avatar_claim_v2_reverse_read_only(
    input: &Rules79ReverseDiagnosticInputs<'_>,
) -> Result<Rules79ReverseDiagnostic> {
    let result = async {
        ensure!(
            input.after_quiesced
                && valid_sha(&input.after_main.sha256)
                && input.after_wal.is_none_or(|p| valid_sha(&p.sha256)),
            "after-image quiescence and valid independent pins required"
        );
        let origin = verify_ordered_rules_avatar_v2_read_only_origin(input.baseline).await?;
        diagnose_ordered_rules_reverse_with_origin(input, &origin).await
    }
    .await;
    result.map_err(|_| anyhow::anyhow!("Avatar Claim V2 reverse diagnostic rejected (identity, schema, data, allocator or resource bound)"))
}

async fn diagnose_ordered_rules_reverse_with_origin(
    input: &Rules79ReverseDiagnosticInputs<'_>,
    origin: &impl OrderedRulesStorageReadback,
) -> Result<Rules79ReverseDiagnostic> {
    let i = input.baseline;
    let pins = origin.artifact_pins();
    let check = || -> Result<()> {
        validate_components_for_epoch(i, pins, origin.epoch())?;
        scope_artifact::verify_storage_historical_scope(
            origin,
            input.scope_artifact,
            input.scope_pin,
            input.expected_instance,
            input.expected_discussion_chat,
            input.expected_source_channel,
        )?;
        let before_wal = sidecar(i.target, "-wal");
        let after_wal = sidecar(input.after_target, "-wal");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let mut seen = BTreeSet::new();
            for path in [
                i.snapshot,
                i.native_manifest,
                i.sequences,
                i.floor_report,
                i.pins,
                i.target,
                input.scope_artifact,
                input.after_target,
            ]
            .into_iter()
            .chain(pins.wal.as_ref().map(|_| before_wal.as_path()))
            .chain(input.after_wal.map(|_| after_wal.as_path()))
            {
                let m = private_regular(path)?;
                ensure!(
                    seen.insert((m.dev(), m.ino())),
                    "aliased reverse diagnostic artifacts"
                );
            }
        }
        ensure!(
            derived_pins(input.after_target)?
                == (input.after_main.clone(), input.after_wal.cloned()),
            "after-image pin mismatch"
        );
        Ok(())
    };
    check()?;
    let result = super::reverse_data::reverse_after_image::summarize_scoped_reverse_data(
        i.target,
        input.after_target,
        origin,
    )
    .await;
    // Recheck even if readback/plan failed; do not emit any counts on error.
    check()?;
    result
}

/// First re-audit the independently pinned untouched baseline. Create only
/// a fresh file copy, verify its initial bytes against the original pins,
/// add precisely one index, then independently reconcile ALL original rows,
/// ledger, FKs and floors again using the original pinned snapshot/manifests.
/// No new baseline pins, runtime objects, source writes or activation.
/// On rejection leave partial derived files for operator quarantine.
pub async fn create_offline_stats_index_copy(
    i: &PostFloorAuditInputs<'_>,
    target: &Path,
) -> Result<OfflineStatsIndexCopy> {
    let baseline = audit_post_floor_composite_voice_v3(i).await?;
    let pins_bytes = fs::read(i.pins)?;
    if sha(&pins_bytes) != i.approved_pins_sha256 {
        bail!("baseline pins changed");
    }
    let pins: PostFloorPins = serde_json::from_slice(&pins_bytes)?;
    validate_components(i, &pins)?;
    let result = async {
        if ["", "-wal", "-shm", "-journal"]
            .iter()
            .any(|suffix| exists(&sidecar(target, suffix)).unwrap_or(true))
        {
            bail!("derived benchmark target already exists or is inaccessible");
        }
        copy_private_new(i.target, target)?;
        if pins.wal.is_some() {
            copy_private_new(&sidecar(i.target, "-wal"), &sidecar(target, "-wal"))?;
        }
        if derived_pins(target)? != (pins.main.clone(), pins.wal.clone()) {
            bail!("derived initial bytes differ from approved original");
        }
        let started = std::time::Instant::now();
        {
            let db = turso::Builder::new_local(utf8(target)?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute(OFFLINE_INDEX_DDL, ()).await?;
        }
        let index_build_ms = started.elapsed().as_millis();
        let before = derived_pins(target)?;
        let after_audit = verify_target(i, &pins, target, OfflineOverlay::Index).await;
        if derived_pins(target)? != before {
            bail!("derived artifact changed during read-only verification");
        }
        let verified = after_audit?;
        if verified != baseline {
            bail!("derived full source reconciliation differs from baseline");
        }
        Ok(OfflineStatsIndexCopy {
            format: "anatase-offline-stats-index-copy-v1",
            runtime_admission: false,
            writable_target_supported: false,
            approved_pins_sha256: i.approved_pins_sha256.into(),
            baseline_rows: verified.rows,
            baseline_batches: verified.batches,
            table_counts: verified.table_counts,
            foreign_keys: verified.foreign_keys,
            serial_floors: verified.serial_floors,
            observation_allocator_verified: verified.observation_allocator_verified,
            index_ddl: OFFLINE_INDEX_DDL,
            index_build_ms,
            main: before.0,
            wal: before.1,
        })
    }
    .await;
    validate_components(i, &pins)
        .map_err(|_| anyhow::anyhow!("original artifact changed during index benchmark copy"))?;
    result.map_err(|_| anyhow::anyhow!("offline stats index copy rejected"))
}

/// Independent source reconciliation for a sealed projection copy CREATED BY
/// the separate ignored test. No row or schema writes. Proof is storage only;
/// application must verify all projected facts independently before reading.
#[derive(Debug, Serialize)]
pub struct OfflineStatsProjectionAudit {
    pub format: &'static str,
    pub runtime_admission: bool,
    pub writable_target_supported: bool,
    pub approved_pins_sha256: String,
    pub baseline_rows: usize,
    pub baseline_batches: usize,
    pub table_counts: BTreeMap<String, usize>,
    pub foreign_keys: usize,
    pub serial_floors: usize,
    pub observation_allocator_verified: bool,
    pub authored_overlay_objects: usize,
    pub main: FilePin,
    pub wal: Option<FilePin>,
}
pub async fn audit_offline_stats_projection_copy(
    i: &PostFloorAuditInputs<'_>,
    target: &Path,
    main_sha: &str,
    wal_sha: &str,
) -> Result<OfflineStatsProjectionAudit> {
    let baseline = audit_post_floor_composite_voice_v3(i).await?;
    let pins: PostFloorPins = serde_json::from_slice(&fs::read(i.pins)?)?;
    validate_components(i, &pins)?;
    let result = async {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let mut inodes = BTreeSet::new();
            for path in [
                i.snapshot,
                i.native_manifest,
                i.sequences,
                i.floor_report,
                i.pins,
                i.target,
            ]
            .into_iter()
            .map(PathBuf::from)
            .chain(pins.wal.as_ref().map(|_| sidecar(i.target, "-wal")))
            .chain(std::iter::once(target.into()))
            .chain(exists(&sidecar(target, "-wal"))?.then(|| sidecar(target, "-wal")))
            {
                let m = private_regular(&path)?;
                if !inodes.insert((m.dev(), m.ino())) {
                    bail!("aliased projection artifact");
                }
            }
        }
        let before = derived_pins(target)?;
        if !valid_sha(main_sha)
            || before.0.sha256 != main_sha
            || before
                .1
                .as_ref()
                .map(|w| w.sha256.as_str())
                .unwrap_or("absent")
                != wal_sha
        {
            bail!("unapproved projection bytes");
        }
        let checked = verify_target(i, &pins, target, OfflineOverlay::Projection).await;
        if derived_pins(target)? != before {
            bail!("projection changed during read-only verification");
        }
        let verified = checked?;
        if verified != baseline {
            bail!("projection source reconciliation differs");
        }
        Ok(OfflineStatsProjectionAudit {
            format: "anatase-offline-stats-projection-storage-v1",
            runtime_admission: false,
            writable_target_supported: false,
            approved_pins_sha256: i.approved_pins_sha256.into(),
            baseline_rows: verified.rows,
            baseline_batches: verified.batches,
            table_counts: verified.table_counts,
            foreign_keys: verified.foreign_keys,
            serial_floors: verified.serial_floors,
            observation_allocator_verified: verified.observation_allocator_verified,
            authored_overlay_objects: OFFLINE_PROJECTION_OBJECTS.len() + 1,
            main: before.0,
            wal: before.1,
        })
    }
    .await;
    validate_components(i, &pins)
        .map_err(|_| anyhow::anyhow!("original artifact changed during projection audit"))?;
    result.map_err(|_| anyhow::anyhow!("offline projection storage audit rejected"))
}
