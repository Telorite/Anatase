//! Source-aware read-only catalogue evidence for the exact Cursed profile.
//! No fixture count, writable owner, runtime plan, schema verifier or SQL is
//! introduced. The migration verifier already checked the complete baseline
//! catalogue, ledger, source bags, foreign keys and allocator state.
use super::*;
use crate::db::native_stage::{RelationCapability, corrective_relations};
use anatase_turso_migration::{
    TableSchema, id_floor::IdFloor, native_schema::NativeImportPolicy, sequences::OwnedSequence,
};

/// These are obligations for a future source-aware owner review, not a
/// table write allowlist or capability grant. Even candidate lanes require
/// their actual source scope, receipt and transaction guards to qualify.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disposition {
    ArchiveCandidate,
    VoiceCandidate,
    GemmaCandidate,
    RagCandidate,
    ProfileCandidate,
    AskExpiryOnly,
    RevisionDependentRetention,
    HistoricalRetention,
}

fn disposition(name: &str, role: RelationCapability) -> Disposition {
    use Disposition::*;
    use RelationCapability::*;
    match (role, name) {
        // Profile recovery uses persisted archive/profile facts, not the
        // disabled moderation profile-intent producer for this profile.
        (Archive, "telegram_profile_refresh_intents") => RevisionDependentRetention,
        (Archive, _) => ArchiveCandidate,
        (VoiceWorker, _) => VoiceCandidate,
        (QrGemma2Revision, "telegram_message_embeddings_gemma2") | (GemmaGenerationClock, _) => {
            GemmaCandidate
        }
        (ArchiveReadDependency, "post_comment_jobs")
        | (FirstCommentRepositoryOnly, "post_history_entries") => RagCandidate,
        (IdentityStorageOnly, "telegram_profile_identity_observations") => ProfileCandidate,
        // Ordinary registration includes this expiry even with Ask disabled;
        // the wider Ask delivery/routes remain historical and not admitted.
        (AskSeparateStage, "ask_conversation_memory" | "ask_conversation_memory_epochs") => {
            AskExpiryOnly
        }
        (QrGemma2Revision, _)
        | (UrlRevision, _)
        | (UrlShadowStorageOnly, _)
        | (LegacyVectorOrSticker, _)
        | (IdentityStorageOnly, _)
        | (
            DecisionRepositoryOnly,
            "spam_label_events"
            | "moderation_decision_jobs"
            | "telegram_new_user_profile_audits"
            | "new_user_audit_jobs",
        )
        | (ModerationStorageOnly, "telegram_risk_captcha_challenges")
        | (ArchiveReadDependency, _) => RevisionDependentRetention,
        (FirstCommentRepositoryOnly, _)
        | (AskSeparateStage, _)
        | (DecisionRepositoryOnly, _)
        | (ModerationStorageOnly, _)
        | (ReportRepositoryOnly, _)
        | (ResearchStorageOnly, _)
        | (AdminStorageOnly, _) => HistoricalRetention,
    }
}

/// Bind the source relation names to the existing exhaustive role map.
/// Verifier supplies actual initial counts; this is only an in-memory join.
fn relation_roles(
    tables: &[TableSchema],
    counts: &BTreeMap<String, usize>,
    roles: impl IntoIterator<Item = (&'static str, RelationCapability)>,
) -> Result<BTreeMap<&'static str, RelationCapability>> {
    let mut supplied = BTreeMap::new();
    for (name, role) in roles {
        ensure!(
            supplied.insert(name, role).is_none(),
            "duplicate full66 relation role"
        );
    }
    let names = tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<BTreeSet<_>>();
    ensure!(
        tables.len() == 66
            && names.len() == 66
            && supplied.len() == 66
            && supplied.keys().copied().collect::<BTreeSet<_>>() == names
            && counts.keys().map(String::as_str).collect::<BTreeSet<_>>() == names,
        "full66 source relation, role or count inventory mismatch"
    );
    Ok(supplied)
}

#[derive(Debug, PartialEq, Eq)]
enum InitialAllocator {
    Serial {
        installed_floor: i64,
        source_sequence_oid: i64,
    },
    NamedObservation {
        first_candidate: i64,
        source_sequence_oid: i64,
    },
}

/// Pair the already verified 32 serial reports and one distinct named
/// allocator with their typed source sequence owners. No MAX reconstruction,
/// allocator reseed or comparison to fixture floors.
fn allocator_inventory(
    roles: &BTreeMap<&'static str, RelationCapability>,
    sequences: &[OwnedSequence],
    floors: &[IdFloor],
    observation_source_high_water: i64,
    observation_first_candidate: i64,
) -> Result<BTreeMap<String, InitialAllocator>> {
    ensure!(
        sequences.len() == 33 && floors.len() == 32,
        "full66 allocator inventory count mismatch"
    );
    let mut serial = BTreeMap::new();
    for floor in floors {
        ensure!(
            roles.contains_key(floor.table.as_str())
                && floor.table != "telegram_profile_identity_observations"
                && (1..i64::MAX).contains(&floor.installed_floor)
                && serial.insert(floor.table.as_str(), floor).is_none(),
            "unknown, invalid or duplicate full66 serial floor"
        );
    }
    let mut oids = BTreeSet::new();
    let mut names = BTreeSet::new();
    let mut result = BTreeMap::new();
    for seq in sequences {
        ensure!(
            roles.contains_key(seq.table_name.as_str())
                && seq.table_schema == "public"
                && seq.sequence_oid > 0
                && oids.insert(seq.sequence_oid)
                && names.insert((seq.sequence_schema.as_str(), seq.sequence_name.as_str())),
            "unknown or duplicate full66 source sequence identity"
        );
        let allocator = if seq.table_name == "telegram_profile_identity_observations" {
            ensure!(
                seq.column_name == "observation_id"
                    && seq.last_value == observation_source_high_water
                    && (1..i64::MAX).contains(&observation_first_candidate),
                "full66 named observation evidence mismatch"
            );
            InitialAllocator::NamedObservation {
                first_candidate: observation_first_candidate,
                source_sequence_oid: seq.sequence_oid,
            }
        } else {
            let floor = serial
                .remove(seq.table_name.as_str())
                .context("missing full66 source serial floor")?;
            ensure!(
                seq.column_name == "id" && seq.last_value == floor.source_high_water,
                "full66 serial source evidence mismatch"
            );
            InitialAllocator::Serial {
                installed_floor: floor.installed_floor,
                source_sequence_oid: seq.sequence_oid,
            }
        };
        ensure!(
            result.insert(seq.table_name.clone(), allocator).is_none(),
            "duplicate full66 source allocator owner"
        );
    }
    ensure!(
        serial.is_empty()
            && result.len() == 33
            && matches!(
                result.get("telegram_profile_identity_observations"),
                Some(InitialAllocator::NamedObservation { .. })
            ),
        "incomplete full66 allocator join"
    );
    Ok(result)
}

struct RelationEvidence {
    role: RelationCapability,
    disposition: Disposition,
    initial_rows: usize,
    allocator: Option<InitialAllocator>,
}

/// Private non-serializable source-aware contract, attached to the existing
/// immutable origin (and thus to the reservation when one is held). A
/// separate full-runtime owner contract must consume and verify its facts;
/// there is deliberately no DB handle, route, writer or checkpoint here.
pub(super) struct Full66CatalogueContract {
    snapshot_id: String,
    capture_seq: i64,
    native_schema_sha256: String,
    native_manifest_file_sha256: String,
    metadata_sha256: String,
    post_floor_pins_sha256: String,
    instance_id: String,
    bot_id: i64,
    scope_chat_id: i64,
    initial_rows: usize,
    foreign_keys: usize,
    relations: BTreeMap<&'static str, RelationEvidence>,
    gemma2_generation: i64,
}
impl Full66CatalogueContract {
    pub(super) fn derive(
        origin: &VerifiedCursedReadOnlyOrigin,
        metadata: &ApprovedMetadata,
    ) -> Result<Self> {
        let header = origin.header();
        let manifest = origin.native_manifest();
        let storage = origin.storage();
        let floors = origin.floors();
        // This is a binding check of already verified schema-only facts;
        // no duplicate catalogue/DDL or DB inspection is performed.
        ensure!(
            header.source_schema == "public"
                && manifest.evidence.source_schema == header.source_schema
                && manifest.evidence.import_policy
                    == Some(NativeImportPolicy::UnifiedCompositeVoiceV3)
                && manifest.evidence.source_tables == header.tables
                && storage.foreign_keys == 32
                && header
                    .tables
                    .iter()
                    .map(|table| table.foreign_keys.len())
                    .sum::<usize>()
                    == storage.foreign_keys
                && storage.serial_floors == 32
                && storage.observation_allocator_verified
                && !storage.writable_target_supported,
            "full66 verified origin catalogue/allocator policy mismatch"
        );
        let names = relation_roles(
            &header.tables,
            &storage.table_counts,
            corrective_relations(),
        )?;
        let total_rows = storage
            .table_counts
            .values()
            .try_fold(0usize, |total, count| {
                total
                    .checked_add(*count)
                    .context("full66 initial count overflow")
            })?;
        ensure!(total_rows == storage.rows, "full66 initial count mismatch");
        let mut allocators = allocator_inventory(
            &names,
            &origin.sequences().evidence.sequences,
            &floors.serial_floors,
            floors.observation_source_high_water,
            floors.observation_first_candidate,
        )?;
        let relations = names
            .into_iter()
            .map(|(name, role)| {
                (
                    name,
                    RelationEvidence {
                        role,
                        disposition: disposition(name, role),
                        initial_rows: storage.table_counts[name],
                        allocator: allocators.remove(name),
                    },
                )
            })
            .collect();
        ensure!(allocators.is_empty(), "unbound full66 source allocator");
        Ok(Self {
            snapshot_id: header.snapshot_id.clone(),
            capture_seq: header.watermark_change_seq,
            native_schema_sha256: manifest.sha256.clone(),
            native_manifest_file_sha256: origin.native_manifest_file_sha256().into(),
            metadata_sha256: metadata.approved_sha256.clone(),
            post_floor_pins_sha256: storage.approved_pins_sha256.clone(),
            instance_id: metadata.value.instance_id.clone(),
            bot_id: metadata.value.bot_id,
            scope_chat_id: origin.scope_chat_id(),
            initial_rows: total_rows,
            foreign_keys: storage.foreign_keys,
            relations,
            gemma2_generation: origin.rag().gemma2_clock,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full66_role_join_rejects_missing_unknown_duplicate_and_count_drift() -> Result<()> {
        // Generated schema *names* and arbitrary counts test only the pure
        // join, not a schema or receipt proof. No fixture counts are assumed.
        let roles = corrective_relations().collect::<Vec<_>>();
        let tables = roles
            .iter()
            .map(|(name, _)| TableSchema {
                schema: "public".into(),
                name: (*name).into(),
                columns: vec![],
                primary_key: vec![],
                uniques: vec![],
                foreign_keys: vec![],
            })
            .collect::<Vec<_>>();
        let counts = roles
            .iter()
            .enumerate()
            .map(|(index, (name, _))| ((*name).into(), index * 17))
            .collect::<BTreeMap<_, _>>();
        let joined = relation_roles(&tables, &counts, roles.iter().copied())?;
        assert_eq!(joined.len(), 66);
        assert!(relation_roles(&tables, &counts, roles.iter().copied().skip(1)).is_err());
        let mut duplicate = roles.clone();
        duplicate[0] = duplicate[1];
        assert!(relation_roles(&tables, &counts, duplicate).is_err());
        let mut unknown = roles.clone();
        unknown[0].0 = "synthetic_unknown_relation";
        assert!(relation_roles(&tables, &counts, unknown).is_err());
        let mut bad_counts = counts.clone();
        bad_counts.remove(roles[0].0);
        bad_counts.insert("synthetic_unknown_relation".into(), 1);
        assert!(relation_roles(&tables, &bad_counts, roles.iter().copied()).is_err());
        let mut bad_tables = tables.clone();
        bad_tables[0] = bad_tables[1].clone();
        assert!(relation_roles(&bad_tables, &counts, roles.iter().copied()).is_err());
        for (name, expected) in [
            ("ask_conversation_memory", Disposition::AskExpiryOnly),
            ("ask_conversation_memory_epochs", Disposition::AskExpiryOnly),
            ("ask_gateway_delivery", Disposition::HistoricalRetention),
            (
                "telegram_qr_scan_jobs",
                Disposition::RevisionDependentRetention,
            ),
            (
                "telegram_message_embeddings",
                Disposition::RevisionDependentRetention,
            ),
            (
                "telegram_message_embeddings_gemma",
                Disposition::RevisionDependentRetention,
            ),
            (
                "sticker_message_embeddings",
                Disposition::RevisionDependentRetention,
            ),
            (
                "telegram_url_shadow_refresh_jobs",
                Disposition::RevisionDependentRetention,
            ),
            (
                "telegram_url_shadow_observations",
                Disposition::RevisionDependentRetention,
            ),
            (
                "new_user_audit_jobs",
                Disposition::RevisionDependentRetention,
            ),
            (
                "telegram_message_embeddings_gemma2",
                Disposition::GemmaCandidate,
            ),
            ("post_comment_jobs", Disposition::RagCandidate),
            ("post_history_entries", Disposition::RagCandidate),
            (
                "telegram_profile_identity_observations",
                Disposition::ProfileCandidate,
            ),
            ("voice_transcription_jobs", Disposition::VoiceCandidate),
            ("telegram_messages", Disposition::ArchiveCandidate),
        ] {
            assert_eq!(disposition(name, joined[name]), expected);
        }
        Ok(())
    }
}

/// Test the in-memory joins against the existing independently pinned
/// synthetic origin, not fabricated receipts or a second database read.
#[cfg(test)]
pub(super) fn assert_verified_catalogue_refusals(
    origin: &VerifiedCursedReadOnlyOrigin,
) -> Result<()> {
    let roles = relation_roles(
        &origin.header().tables,
        &origin.storage().table_counts,
        corrective_relations(),
    )?;
    let seq = &origin.sequences().evidence.sequences;
    let floor = origin.floors();
    let join = |sequences: &[OwnedSequence], floors: &[IdFloor]| {
        allocator_inventory(
            &roles,
            sequences,
            floors,
            floor.observation_source_high_water,
            floor.observation_first_candidate,
        )
    };
    assert_eq!(join(seq, &floor.serial_floors)?.len(), 33);
    let mut missing = floor.serial_floors.clone();
    missing.pop();
    assert!(join(seq, &missing).is_err());
    let mut duplicate = floor.serial_floors.clone();
    duplicate[0] = duplicate[1].clone();
    assert!(join(seq, &duplicate).is_err());
    let mut unknown = floor.serial_floors.clone();
    unknown[0].table = "synthetic_unknown_floor".into();
    assert!(join(seq, &unknown).is_err());
    let mut invalid = floor.serial_floors.clone();
    invalid[0].installed_floor = 0;
    assert!(join(seq, &invalid).is_err());
    let mut wrong_highwater = floor.serial_floors.clone();
    wrong_highwater[0].source_high_water = -1;
    assert!(join(seq, &wrong_highwater).is_err());
    let mut duplicate_sequence = seq.clone();
    duplicate_sequence[0] = duplicate_sequence[1].clone();
    assert!(join(&duplicate_sequence, &floor.serial_floors).is_err());
    let mut foreign_sequence = seq.clone();
    foreign_sequence[0].table_name = "synthetic_unknown_owner".into();
    assert!(join(&foreign_sequence, &floor.serial_floors).is_err());
    assert!(
        allocator_inventory(
            &roles,
            seq,
            &floor.serial_floors,
            floor.observation_source_high_water,
            0
        )
        .is_err()
    );
    Ok(())
}

#[cfg(test)]
impl Full66CatalogueContract {
    pub(super) fn assert_matches_verified_origin(
        &self,
        origin: &VerifiedCursedReadOnlyOrigin,
        metadata: &ApprovedMetadata,
    ) -> Result<()> {
        assert_eq!(self.snapshot_id, origin.header().snapshot_id);
        assert_eq!(self.capture_seq, origin.header().watermark_change_seq);
        assert_eq!(self.native_schema_sha256, origin.native_manifest().sha256);
        assert_eq!(
            self.native_manifest_file_sha256,
            origin.native_manifest_file_sha256()
        );
        assert_eq!(self.metadata_sha256, metadata.approved_sha256);
        assert_eq!(
            self.post_floor_pins_sha256,
            origin.storage().approved_pins_sha256
        );
        assert_eq!(self.instance_id, metadata.value.instance_id);
        assert_eq!(self.bot_id, metadata.value.bot_id);
        assert_eq!(self.scope_chat_id, origin.scope_chat_id());
        assert_eq!(self.initial_rows, origin.storage().rows);
        assert_eq!(self.foreign_keys, origin.storage().foreign_keys);
        assert_eq!(self.gemma2_generation, origin.rag().gemma2_clock);
        assert_eq!(self.relations.len(), 66);
        for (name, role) in corrective_relations() {
            let entry = &self.relations[name];
            assert_eq!(entry.role, role);
            assert_eq!(entry.disposition, disposition(name, role));
            assert_eq!(entry.initial_rows, origin.storage().table_counts[name]);
            let sequence = origin
                .sequences()
                .evidence
                .sequences
                .iter()
                .find(|seq| seq.table_name == name);
            match (sequence, &entry.allocator) {
                (None, None) => {}
                (
                    Some(seq),
                    Some(InitialAllocator::Serial {
                        installed_floor,
                        source_sequence_oid,
                    }),
                ) => {
                    assert_eq!(*source_sequence_oid, seq.sequence_oid);
                    let floor = origin
                        .floors()
                        .serial_floors
                        .iter()
                        .find(|floor| floor.table == name)
                        .context("missing test floor")?;
                    assert_eq!(*installed_floor, floor.installed_floor);
                }
                (
                    Some(seq),
                    Some(InitialAllocator::NamedObservation {
                        first_candidate,
                        source_sequence_oid,
                    }),
                ) => {
                    assert_eq!(name, "telegram_profile_identity_observations");
                    assert_eq!(*source_sequence_oid, seq.sequence_oid);
                    assert_eq!(
                        *first_candidate,
                        origin.floors().observation_first_candidate
                    );
                }
                _ => anyhow::bail!("catalogue allocator did not retain verified source evidence"),
            }
        }
        assert_eq!(
            self.relations
                .values()
                .filter(|entry| entry.allocator.is_some())
                .count(),
            33
        );
        Ok(())
    }
}
