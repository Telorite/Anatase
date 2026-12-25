//! Read-only preparation of the independently authored runtime fragments.
//! Retained by the existing verified staging reservation, never a writer or
//! full activation. Owner/receipt definitions are authored independently,
//! but owner row, activation/preintent, epoch and actual writer closure remain
//! absent; this is not a complete runtime object plan.
use super::ReadOnlyCursedStartupEvidence;
use anatase_turso_migration::turso::post_floor::{ActualInitialOverlay, InitialPayloadProof};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use turso::transaction::Transaction;

use crate::{
    db::personal_words::Objects,
    features::search_turso::{
        native_revision::ExplicitInitialRevisionEpoch,
        witness_contract::{Binding as WitnessBinding, ProposedState},
    },
};

#[derive(PartialEq, Eq, serde::Serialize)]
struct SourceBinding {
    snapshot: String,
    capture: i64,
    rows_sha256: String,
    native_schema_sha256: String,
    manifest_file_sha256: String,
    metadata_sha256: String,
    post_floor_pins_sha256: String,
    bot: i64,
    chat: i64,
}
impl SourceBinding {
    fn from_evidence(evidence: &ReadOnlyCursedStartupEvidence) -> Self {
        let origin = &evidence.origin;
        let header = origin.header();
        Self {
            snapshot: header.snapshot_id.clone(),
            capture: header.watermark_change_seq,
            rows_sha256: header.rows_sha256.clone(),
            native_schema_sha256: origin.native_manifest().sha256.clone(),
            manifest_file_sha256: origin.native_manifest_file_sha256().into(),
            metadata_sha256: evidence.metadata.approved_sha256.clone(),
            post_floor_pins_sha256: origin.storage().approved_pins_sha256.clone(),
            bot: evidence.metadata.value.bot_id,
            chat: evidence.metadata.value.scope_chat_id,
        }
    }
    /// A deterministic private source-provenance digest, not a checkpoint,
    /// preintent or the independent owner profile/generation receipt.
    fn digest(&self) -> Result<[u8; 32]> {
        let mut hash = Sha256::new();
        hash.update(b"anatase-actual-initial-source-binding-v1");
        hash.update(serde_json::to_vec(self)?);
        Ok(hash.finalize().into())
    }
}

/// Exact local context that a future independently qualified external
/// preintent must bind in addition to its freeze, candidate, generation,
/// nonce and previous checkpoint. This is not itself a preintent or owner.
#[derive(PartialEq, Eq, serde::Serialize)]
#[cfg_attr(test, derive(Clone))]
struct PreparationContext {
    source_binding_digest: [u8; 32],
    approved_metadata_sha256: String,
    program_sha256: String,
    approved_lineage_sha256: String,
}
/// Separately supplied expected external facts, not an observed freeze,
/// persisted CAS receipt or proof. A future qualified control-plane caller
/// must source these independently, never copy them from an offered intent
/// or proposal. The local source digest is expected by that external record,
/// not a hash of the state file being considered. No time/owner authority.
#[derive(Clone, Copy)]
pub(super) struct IndependentExpectedWitnessFacts<'a> {
    pub(super) source_binding_sha256: &'a str,
    pub(super) candidate: &'a str,
    pub(super) image_sha256: &'a str,
    pub(super) freeze_id: &'a str,
    pub(super) revision_epoch: &'a str,
    pub(super) generation: u64,
    pub(super) nonce: &'a str,
    pub(super) intent_sha256: &'a str,
    pub(super) predecessor_sha256: &'a str,
}

/// Checked equality of local sealed facts and separately supplied expected
/// witness fields only. This cannot construct InitialPreparationBinding,
/// observe time/freeze, reserve/advance the trusted control state, claim an
/// owner, or authorize a transaction. The future external adapter must
/// independently qualify all of those prerequisites.
struct ComparedLocalWitnessFacts {
    context: PreparationContext,
    expected: WitnessBinding,
    generation: i64,
    nonce: String,
    intent_sha256: String,
    predecessor_sha256: String,
}
impl ComparedLocalWitnessFacts {
    /// A deterministic context comparison digest, NOT external approval or
    /// a personal binding/owner receipt. The independently expected
    /// predecessor must still be checked against the trusted current state.
    fn context_sha256(&self) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            "anatase-local-witness-context-comparison-v1",
            &self.context,
            &self.expected,
            self.generation,
            &self.nonce,
            &self.intent_sha256,
            &self.predecessor_sha256,
        ))?;
        Ok(Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }
}

/// Strict actual-context match. The shared local facts alone cannot
/// construct this wrapper or compare a reservation proposal.
pub(super) struct LocalWitnessContextMatch(ComparedLocalWitnessFacts);

impl LocalWitnessContextMatch {
    pub(super) fn context_sha256(&self) -> Result<String> {
        self.0.context_sha256()
    }

    /// Compare only the available pure proposal fields. This is deliberately
    /// not a checked current-state reservation: predecessor and time must
    /// also be verified by the pure checked intent API, and the trusted
    /// control plane must confirm exact persisted CAS and source freeze.
    pub(super) fn require_reserved_proposal_shape(&self, proposal: &ProposedState) -> Result<()> {
        ensure!(
            !proposal.is_sealed()
                && proposal.closure_sha256().is_none()
                && proposal.binding() == &self.0.expected
                && proposal.generation() == u64::try_from(self.0.generation)?
                && proposal.nonce() == self.0.nonce
                && proposal.intent_sha256() == self.0.intent_sha256,
            "local witness proposal context mismatch"
        );
        Ok(())
    }
}

fn lowercase_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Non-authorizing input to the initial bootstrap, constructed either from
/// the checked current consumed preparation or a rollback-only fixture.
/// Neither input admits an owner, issues an ACK, or seals a native closure.
#[cfg_attr(test, derive(Clone))]
pub(super) struct InitialPreparationBinding {
    context: PreparationContext,
    revision_epoch: String,
    personal_binding: String,
    actual: Option<(String, String)>,
}

/// Logical observations of the exact still-unclaimed prepared schema.
#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedLogicalFacts {
    source_binding_sha256: String,
    schema_program_sha256: String,
    schema_cookie: i64,
    revision_epoch: String,
    revision: i64,
    legacy_rows: usize,
    legacy_typed_sha256: String,
    allocator_evidence_sha256: String,
    materialized_sha256: String,
    pub(super) backfill_sha256: String,
}

pub(super) struct InitialAuthoredFragments {
    binding: SourceBinding,
    source_binding_digest: [u8; 32],
    approved_lineage_sha256: String,
    canonical: Objects,
    names: BTreeSet<String>,
    overlay: ActualInitialOverlay,
}

fn append_fragment(
    canonical: &mut Objects,
    names: &mut BTreeSet<String>,
    imported_names: &BTreeSet<&str>,
    fragment: Objects,
) -> Result<()> {
    for (key, value) in fragment {
        let (_, name) = &key;
        ensure!(
            !imported_names.contains(name.as_str())
                && names.insert(name.clone())
                && canonical.insert(key, value).is_none(),
            "authored actual initial object collision"
        );
    }
    Ok(())
}

// Closed order only for independently rendered table definitions and the
// rollback-only fixture. The real bootstrap will insert personal/revision
// state before their guards and install all authored DDL before both seals.
const TABLE_ORDER: &[&str] = &[
    "native_personal_word_counts",
    "native_personal_word_state",
    "native_personal_activity_days",
    "native_personal_reaction_totals",
    "native_topword_reply_intents",
    "native_stats_reply_batches",
    "native_stats_reply_pages",
    "telegram_ingress_owner",
    "telegram_ingress_receipt",
    "_anatase_native_search_revision_v1",
];

async fn canonicalize_actual_tables(canonical: &mut Objects) -> Result<ActualInitialOverlay> {
    let db = turso::Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    // Same exact authored owner/receipt and private scratch inbox shape as
    // the guard reference. Never use source or target SQL to render DDL.
    super::actual_receipt_schema::create_reference_schema(&conn).await?;
    for &name in TABLE_ORDER {
        if matches!(name, "telegram_ingress_owner" | "telegram_ingress_receipt") {
            continue;
        }
        let (_, ddl) = canonical
            .get(&("table".into(), name.into()))
            .context("missing actual initial authored table")?;
        conn.execute(ddl, ()).await?;
    }
    for &name in TABLE_ORDER {
        let (target, ddl) = canonical
            .get_mut(&("table".into(), name.into()))
            .context("missing actual initial canonical table")?;
        let mut rows = conn
            .query(
                "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?",
                (name,),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("canonical actual initial table missing")?;
        ensure!(
            row.get::<String>(0)? == "table"
                && row.get::<String>(1)? == *target
                && rows.next().await?.is_none(),
            "canonical actual initial table identity mismatch"
        );
        *ddl = row.get(2)?;
    }
    let overlay = ActualInitialOverlay::from_authored_objects(canonical)?;
    overlay.verify_reference_autoindexes(&conn).await?;
    Ok(overlay)
}

impl InitialAuthoredFragments {
    #[cfg(unix)]
    pub(super) async fn derive(
        evidence: &ReadOnlyCursedStartupEvidence,
        lineage: &super::staging_reservation::VerifiedLineage,
    ) -> Result<Self> {
        lineage.require_metadata(&evidence.metadata)?;
        let approved_lineage_sha256 = lineage.approved_sha256().to_owned();
        let imported_names = evidence
            .origin
            .native_manifest()
            .evidence
            .objects
            .iter()
            .map(|object| object.name.as_str())
            .collect::<BTreeSet<_>>();
        let mut canonical = Objects::new();
        let mut names = BTreeSet::new();
        // Reuse the exact existing independent canonical DDL constructors,
        // not an observed SQL catalog or selected synthetic Activation.
        for fragment in [
            crate::db::personal_words::canonical_actual_import_personal_objects().await?,
            crate::features::search_turso::native_revision::canonical_objects().await?,
            super::actual_receipt_schema::canonical_objects().await?,
            super::actual_legacy_guard::canonical_objects().await?,
        ] {
            append_fragment(&mut canonical, &mut names, &imported_names, fragment)?;
        }
        let overlay = canonicalize_actual_tables(&mut canonical).await?;
        let binding = SourceBinding::from_evidence(evidence);
        let source_binding_digest = binding.digest()?;
        Ok(Self {
            binding,
            source_binding_digest,
            approved_lineage_sha256,
            canonical,
            names,
            overlay,
        })
    }

    fn require_binding(&self, evidence: &ReadOnlyCursedStartupEvidence) -> Result<()> {
        ensure!(
            self.binding == SourceBinding::from_evidence(evidence)
                && self.source_binding_digest == self.binding.digest()?
                && self.names.len() == self.canonical.len(),
            "actual initial fragment binding mismatch"
        );
        Ok(())
    }

    /// The closed schema/source/legacy proof after authored preparation, not
    /// a receipt owner, state seal or writer capability. Future preparation
    /// must call this inside its existing exclusive initial transaction.
    pub(super) async fn verify_composed_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
    ) -> Result<()> {
        self.require_binding(evidence)?;
        evidence
            .origin
            .verify_actual_initial_overlay_on(
                tx,
                &self.overlay,
                payload,
                self.binding.bot,
                self.binding.chat,
            )
            .await?;
        // Shared canonical revision-program verification; paired with the
        // separately authored full actual overlay above.
        crate::features::search_turso::native_revision::verify_actual_initial_revision_program(
            tx,
            &self.canonical,
        )
        .await?;
        Ok(())
    }

    fn program_sha256(&self) -> Result<String> {
        // Independent compiled canonical map, not target schema readback.
        // This is a private bootstrap program identity, NOT a preintent,
        // externally witnessed owner epoch or published checkpoint.
        let bytes = serde_json::to_vec(&(
            "anatase-actual-initial-program-fragments-v1",
            &self.source_binding_digest,
            self.canonical.iter().collect::<Vec<_>>(),
        ))?;
        Ok(Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }

    fn preparation_context(&self) -> Result<PreparationContext> {
        Ok(PreparationContext {
            source_binding_digest: self.source_binding_digest,
            approved_metadata_sha256: self.binding.metadata_sha256.clone(),
            program_sha256: self.program_sha256()?,
            approved_lineage_sha256: self.approved_lineage_sha256.clone(),
        })
    }

    /// Non-authorizing inspection of the exact source-compatible sealed
    /// preparation program. Only aggregate digests leave this inspection.
    /// A separate controller must independently approve these facts.
    #[cfg(unix)]
    pub(super) fn inspection_digests(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
    ) -> Result<String> {
        ensure!(
            evidence.source_compatible(),
            "actual source preparation blocked"
        );
        self.require_binding(evidence)?;
        let context = self.preparation_context()?;
        let source_binding_sha256: String = context
            .source_binding_digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Ok(serde_json::to_string(&serde_json::json!({
            "format": "anatase-local-preparation-inspection-v1",
            "source_binding_sha256": source_binding_sha256,
            "schema_program_sha256": context.program_sha256,
            "profile_metadata_sha256": context.approved_metadata_sha256,
            "post_floor_pins_sha256": self.binding.post_floor_pins_sha256,
            "lineage_sha256": context.approved_lineage_sha256,
        }))?)
    }

    /// Bind the independently expected pure witness to this exact sealed
    /// source and compiled program. Distinct external build/freeze/epoch and
    /// expected intent fields are compared, not derived as authority from
    /// the offered witness or target. No actual preintent is constructed.
    pub(super) fn compare_expected_witness_context(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        expected: &WitnessBinding,
        external: IndependentExpectedWitnessFacts<'_>,
    ) -> Result<LocalWitnessContextMatch> {
        ensure!(
            expected.instance == "cursed"
                && expected.instance == evidence.metadata.value.instance_id,
            "actual local witness instance mismatch"
        );
        Ok(LocalWitnessContextMatch(self.compare_local_witness_facts(
            evidence, expected, external,
        )?))
    }

    /// The local comparison itself is independent of the actual instance
    /// gate. It returns raw compared facts, not a reservation match.
    fn compare_local_witness_facts(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        expected: &WitnessBinding,
        external: IndependentExpectedWitnessFacts<'_>,
    ) -> Result<ComparedLocalWitnessFacts> {
        self.require_binding(evidence)?;
        let context = self.preparation_context()?;
        let source_digest = self
            .source_binding_digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        ensure!(
            lowercase_hex(external.source_binding_sha256, 64)
                && source_digest == external.source_binding_sha256,
            "local witness source context mismatch"
        );
        ensure!(
            expected.instance == evidence.metadata.value.instance_id
                && expected.bot == self.binding.bot
                && expected.chat == self.binding.chat
                && expected.profile_metadata_sha256 == context.approved_metadata_sha256
                && expected.post_floor_pins_sha256 == self.binding.post_floor_pins_sha256
                && expected.lineage_sha256 == context.approved_lineage_sha256
                && expected.schema_program_sha256 == context.program_sha256,
            "local witness sealed scope/profile/program/lineage mismatch"
        );
        ensure!(
            lowercase_hex(external.candidate, 40)
                && lowercase_hex(external.image_sha256, 64)
                && lowercase_hex(external.freeze_id, 64)
                && expected.candidate == external.candidate
                && expected.image_sha256 == external.image_sha256
                && expected.freeze_id == external.freeze_id
                && expected.epoch == external.revision_epoch,
            "local witness external build/freeze/epoch mismatch"
        );
        ExplicitInitialRevisionEpoch::parse(external.revision_epoch)?;
        ensure!(
            lowercase_hex(external.nonce, 64)
                && lowercase_hex(external.intent_sha256, 64)
                && lowercase_hex(external.predecessor_sha256, 64),
            "invalid independently expected witness intent identity"
        );
        let generation = i64::try_from(external.generation)
            .context("expected witness generation exceeds native i64")?;
        ensure!(
            generation > 0,
            "expected witness generation must be positive"
        );
        Ok(ComparedLocalWitnessFacts {
            context,
            expected: expected.clone(),
            generation,
            nonce: external.nonce.into(),
            intent_sha256: external.intent_sha256.into(),
            predecessor_sha256: external.predecessor_sha256.into(),
        })
    }

    /// Bind the independently matched consumed record to the exact local
    /// preparation context, not to an owner token. Caller retains control
    /// and staging locks and must recheck the current evidence before
    /// committing the initial, still unclaimed transaction.
    #[cfg(unix)]
    pub(super) fn consumed_preparation_binding(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        local: &LocalWitnessContextMatch,
        consumed: &crate::features::search_turso::witness_control_read::ConsumedControlMatch,
    ) -> Result<InitialPreparationBinding> {
        ensure!(
            evidence.source_compatible(),
            "actual source preparation blocked"
        );
        self.require_binding(evidence)?;
        local.require_reserved_proposal_shape(consumed.proposal())?;
        let context = self.preparation_context()?;
        ensure!(
            local.0.context == context,
            "consumed local preparation context mismatch"
        );
        let context_sha = local.context_sha256()?;
        let consumed_sha = consumed.state_sha256().to_owned();
        let epoch = consumed.proposal().binding().epoch.clone();
        ExplicitInitialRevisionEpoch::parse(&epoch)?;
        let personal_binding =
            Self::actual_binding_digest(&context, &epoch, &context_sha, &consumed_sha)?;
        Ok(InitialPreparationBinding {
            context,
            revision_epoch: epoch,
            personal_binding,
            actual: Some((context_sha, consumed_sha)),
        })
    }

    fn actual_binding_digest(
        context: &PreparationContext,
        epoch: &str,
        context_sha: &str,
        consumed_sha: &str,
    ) -> Result<String> {
        ensure!(
            lowercase_hex(context_sha, 64) && lowercase_hex(consumed_sha, 64),
            "invalid consumed preparation binding"
        );
        let bytes = serde_json::to_vec(&(
            "anatase-consumed-personal-preparation-v1",
            context,
            epoch,
            context_sha,
            consumed_sha,
        ))?;
        Ok(Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }

    fn require_preparation_binding(
        &self,
        preparation: &InitialPreparationBinding,
    ) -> Result<ExplicitInitialRevisionEpoch> {
        ensure!(
            preparation.context == self.preparation_context()?,
            "initial preparation context mismatch"
        );
        let epoch = ExplicitInitialRevisionEpoch::parse(&preparation.revision_epoch)?;
        if let Some((context_sha, consumed_sha)) = &preparation.actual {
            ensure!(
                preparation.personal_binding
                    == Self::actual_binding_digest(
                        &preparation.context,
                        &preparation.revision_epoch,
                        context_sha,
                        consumed_sha,
                    )?,
                "consumed preparation binding mismatch"
            );
            return Ok(epoch);
        }
        #[cfg(test)]
        {
            ensure!(
                preparation.personal_binding
                    == Self::fixture_binding_digest(
                        &preparation.context,
                        &preparation.revision_epoch
                    )?,
                "rollback-only preparation binding mismatch"
            );
            Ok(epoch)
        }
        #[cfg(not(test))]
        {
            // No actual external preintent constructor or verifier yet.
            // A bare digest, even one matching local context, cannot qualify
            // the actual epoch or personal activation binding.
            let _ = epoch;
            anyhow::bail!("external initial preparation preintent not qualified")
        }
    }

    /// The non-authorizing composed bootstrap for a held initial transaction.
    /// A future actual caller must first qualify external freeze/epoch
    /// preintent, source compatibility and exclusive reserved file identity;
    /// the explicit prepared-only entry retains those checks and both locks.
    /// This kernel creates no ingress owner row and returns only the backfill digest.
    /// No selected fixture plan/SourceIdentity is used to grant authority.
    pub(super) async fn prepare_composed_inner(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        preparation: &InitialPreparationBinding,
        #[cfg(test)] fail_after_personal_seal: bool,
    ) -> Result<String> {
        use crate::{
            db::personal_words as personal, features::search_turso::native_revision as revision,
        };
        self.require_binding(evidence)?;
        let revision_epoch = self.require_preparation_binding(preparation)?;
        let personal_binding = preparation.personal_binding.as_str();
        ensure!(
            evidence
                .origin
                .legacy_inbox_disposition()
                .is_some_and(
                    |legacy| legacy.matches_scope(self.binding.bot, self.binding.chat)
                        && !legacy.requires_reconciliation()
                ),
            "missing scoped terminal legacy preparation proof"
        );
        evidence.origin.verify_initial_catalogue_on(tx).await?;
        self.require_pristine_on(evidence, tx).await?;
        super::actual_receipt_schema::prepare_tables_on(tx).await?;
        super::actual_legacy_guard::prepare(tx).await?;
        let digest = personal::prepare_actual_initial_personal(
            tx,
            self.binding.chat,
            evidence.metadata.lexical.lexical(),
            personal_binding,
        )
        .await?;
        revision::prepare_actual_initial_revision(
            tx,
            &self.binding.snapshot,
            self.binding.capture,
            &revision_epoch,
        )
        .await?;
        // All authored DDL has been prepared before either shared cookie CAS.
        personal::seal_personal_cookie(tx).await?;
        #[cfg(test)]
        ensure!(
            !fail_after_personal_seal,
            "synthetic failure between initial composition seals"
        );
        revision::seal_revision_cookie(tx).await?;
        self.verify_composed_materialized_on(evidence, tx, payload, preparation)
            .await?;
        Ok(digest)
    }

    /// The same initial typed source and materialized schema/epoch checks
    /// before the bootstrap returns and after a read-only reopen.
    async fn verify_materialized_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        preparation: &InitialPreparationBinding,
    ) -> Result<()> {
        use crate::{
            db::personal_words as personal, features::search_turso::native_revision as revision,
        };
        let revision_epoch = self.require_preparation_binding(preparation)?;
        let personal_binding = preparation.personal_binding.as_str();
        let program = self.program_sha256()?;
        self.verify_composed_on(evidence, tx, payload).await?;
        personal::validate_actual_initial_personal(tx, self.binding.chat, personal_binding).await?;
        revision::validate_actual_initial_revision(
            tx,
            &self.binding.snapshot,
            self.binding.capture,
            &revision_epoch,
            &program,
        )
        .await?;
        Ok(())
    }

    async fn verify_composed_materialized_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        preparation: &InitialPreparationBinding,
    ) -> Result<()> {
        self.verify_materialized_on(evidence, tx, payload, preparation)
            .await?;
        let mut rows = tx
            .query("SELECT count(*) FROM telegram_ingress_owner", ())
            .await?;
        ensure!(
            rows.next()
                .await?
                .context("missing unclaimed initial owner census")?
                .get::<i64>(0)?
                == 0
                && rows.next().await?.is_none(),
            "initial composition unexpectedly claimed an ingress owner"
        );
        Ok(())
    }

    /// Reopen verification uses the exact common source/materialized
    /// validator again on the held read-only transaction, then captures
    /// the identical deterministic logical observations.
    pub(super) async fn verify_closed_prepared_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        preparation: &InitialPreparationBinding,
        backfill_sha: &str,
    ) -> Result<PreparedLogicalFacts> {
        self.verify_composed_materialized_on(evidence, tx, payload, preparation)
            .await?;
        self.prepared_logical_facts_on(evidence, tx, preparation, backfill_sha)
            .await
    }

    /// Same exact immutable source/materialized validation after the private
    /// first owner row insertion. Its caller independently verifies the
    /// sole actual owner row and cursor; this function grants no authority.
    pub(super) async fn verify_initialized_logical_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        preparation: &InitialPreparationBinding,
        backfill_sha: &str,
    ) -> Result<PreparedLogicalFacts> {
        self.verify_materialized_on(evidence, tx, payload, preparation)
            .await?;
        self.prepared_logical_facts_on(evidence, tx, preparation, backfill_sha)
            .await
    }

    /// Controller-only continuation on the very same held read-only tx
    /// after verify_initialized_logical_on and independent runtime intent/
    /// physical index, current control and owner row checks. The returned
    /// digest and exact checked token are not a RevisionGate, mutable owner,
    /// or serving permission.
    #[cfg(unix)]
    pub(super) async fn verify_initialized_revision_gate_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        preparation: &InitialPreparationBinding,
        owner_receipt_sha256: &str,
        verified: &super::staging_reservation::actual_prepare_entry::owner_genesis::VerifiedDiscovery,
    ) -> Result<(
        String,
        crate::features::search_turso::native_revision::RevisionToken,
    )> {
        let source =
            self.actual_initialized_source(evidence, preparation, owner_receipt_sha256, verified)?;
        crate::features::search_turso::native_revision::verify_actual_full66_initialized_on(
            tx, source,
        )
        .await
    }

    /// Retain the exact source identity for a separately admitted mock-only
    /// runtime. This scalar/canonical context alone is not write authority.
    #[cfg(unix)]
    pub(super) fn actual_initialized_source(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        preparation: &InitialPreparationBinding,
        owner_receipt_sha256: &str,
        verified: &super::staging_reservation::actual_prepare_entry::owner_genesis::VerifiedDiscovery,
    ) -> Result<super::ActualFull66RevisionSource> {
        ensure!(
            evidence.source_compatible()
                && preparation.actual.is_some()
                && lowercase_hex(owner_receipt_sha256, 64),
            "actual initialized revision context mismatch"
        );
        self.require_binding(evidence)?;
        self.require_preparation_binding(preparation)?;
        let (identity, legacy_count, legacy_digest, _, _) = verified.row_facts();
        let legacy = evidence
            .origin
            .legacy_inbox_disposition()
            .context("missing exact actual terminal legacy proof")?;
        ensure!(
            identity.bot == self.binding.bot
                && identity.chat == self.binding.chat
                && identity.generation == 1
                && identity.epoch == preparation.revision_epoch
                && identity.source_binding_digest == self.source_binding_digest
                && legacy.matches_scope(identity.bot, identity.chat)
                && !legacy.requires_reconciliation()
                && i64::try_from(legacy.total)? == legacy_count
                && legacy.typed_sha256
                    == legacy_digest
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>(),
            "actual initialized revision source/owner mismatch"
        );
        // Do not infer this canonical full program from the observed target.
        // The earlier exact overlay proof is repeated here on the same
        // connection by the common actual revision verifier for all owned
        // revision trigger definitions, plus exact hot personal/owner row.
        Ok(super::ActualFull66RevisionSource {
            snapshot: self.binding.snapshot.clone(),
            capture: self.binding.capture,
            bot: self.binding.bot,
            chat: self.binding.chat,
            revision_epoch: preparation.revision_epoch.clone(),
            program_sha256: self.program_sha256()?,
            source_binding_sha256: self
                .source_binding_digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            personal_binding: preparation.personal_binding.clone(),
            lexical_profile: evidence.metadata.lexical.lexical(),
            owner_receipt_sha256: owner_receipt_sha256.into(),
            canonical: std::sync::Arc::new(self.canonical.clone()),
            native_manifest: evidence.origin.native_manifest().clone(),
            owner: super::actual_cursor::verified_genesis_facts(verified),
        })
    }

    /// Compare all materialized cells in deterministic PK order plus exact
    /// source/allocator/legacy/cookie observations. Only call immediately
    /// after the common bootstrap/validator succeeded on this same held
    /// transaction. The bootstrap already verified the full typed source
    /// and backfill; avoid a redundant second full row scan before commit.
    pub(super) async fn prepared_logical_facts_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        preparation: &InitialPreparationBinding,
        backfill_sha: &str,
    ) -> Result<PreparedLogicalFacts> {
        ensure!(
            evidence.source_compatible()
                && preparation.actual.is_some()
                && lowercase_hex(backfill_sha, 64),
            "prepared logical context mismatch"
        );
        self.require_binding(evidence)?;
        self.require_preparation_binding(preparation)?;
        let legacy = evidence
            .origin
            .legacy_inbox_disposition()
            .context("missing prepared legacy evidence")?;
        ensure!(
            legacy.matches_scope(self.binding.bot, self.binding.chat)
                && !legacy.requires_reconciliation(),
            "prepared legacy reconciliation required"
        );
        let allocator = serde_json::to_vec(&(
            "anatase-prepared-allocator-facts-v1",
            evidence.origin.sequence_manifest_file_sha256(),
            evidence.origin.floors(),
            evidence.origin.rag().gemma2_clock,
        ))?;
        let allocator_evidence_sha256 = Sha256::digest(allocator)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let mut rows = tx
            .query(
                "SELECT schema_cookie,source_epoch,applied_epoch FROM native_personal_word_state",
                (),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("missing prepared personal state")?;
        let cookie = row.get::<i64>(0)?;
        ensure!(
            cookie >= 0
                && row.get::<i64>(1)? == 0
                && row.get::<i64>(2)? == 0
                && rows.next().await?.is_none(),
            "prepared personal state mismatch"
        );
        drop(rows);
        let mut rows = tx
            .query(
                "SELECT schema_cookie,revision,epoch FROM _anatase_native_search_revision_v1",
                (),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("missing prepared revision state")?;
        ensure!(
            row.get::<i64>(0)? == cookie
                && row.get::<i64>(1)? == 0
                && row.get::<String>(2)? == preparation.revision_epoch
                && rows.next().await?.is_none(),
            "prepared revision state mismatch"
        );
        drop(rows);
        let mut hash = Sha256::new();
        hash.update(b"anatase-prepared-materialized-rows-v1");
        // Canonical schema has already been checked. These are all the
        // derived materialized tables and their state singletons; imported
        // source/ledger/FKs/allocators were compared by verify_composed_on.
        for (table, sql) in [
            (
                "words",
                "SELECT * FROM native_personal_word_counts ORDER BY chat_id,user_id,word COLLATE BINARY",
            ),
            (
                "activity",
                "SELECT * FROM native_personal_activity_days ORDER BY chat_id,user_id,editorial_day",
            ),
            (
                "reactions",
                "SELECT * FROM native_personal_reaction_totals ORDER BY chat_id,user_id",
            ),
            (
                "personal_state",
                "SELECT * FROM native_personal_word_state ORDER BY chat_id",
            ),
            (
                "revision_state",
                "SELECT * FROM _anatase_native_search_revision_v1 ORDER BY singleton",
            ),
        ] {
            hash.update((table.len() as u64).to_be_bytes());
            hash.update(table.as_bytes());
            let mut rows = tx.query(sql, ()).await?;
            let mut count = 0u64;
            while let Some(row) = rows.next().await? {
                count = count
                    .checked_add(1)
                    .context("prepared materialized count overflow")?;
                hash.update([0xff]);
                hash.update((row.column_count() as u64).to_be_bytes());
                for i in 0..row.column_count() {
                    match row.get_value(i)? {
                        turso::Value::Integer(v) => {
                            hash.update([1]);
                            hash.update(v.to_be_bytes());
                        }
                        turso::Value::Text(v) => {
                            hash.update([3]);
                            hash.update((v.len() as u64).to_be_bytes());
                            hash.update(v.as_bytes());
                        }
                        _ => anyhow::bail!("unexpected prepared materialized cell type"),
                    }
                }
            }
            hash.update([0]);
            hash.update(count.to_be_bytes());
        }
        let materialized_sha256 = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Ok(PreparedLogicalFacts {
            source_binding_sha256: self
                .source_binding_digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            schema_program_sha256: self.program_sha256()?,
            schema_cookie: cookie,
            revision_epoch: preparation.revision_epoch.clone(),
            revision: 0,
            legacy_rows: legacy.total,
            legacy_typed_sha256: legacy.typed_sha256.clone(),
            allocator_evidence_sha256,
            materialized_sha256,
            backfill_sha256: backfill_sha.into(),
        })
    }

    /// Rollback tests use a domain-separated *preparation* binding and an
    /// explicit test revision epoch. Neither is an actual owner or fake
    /// externally approved preintent. The consumed preparation constructor
    /// is distinct and never accepts this fixture binding.
    #[cfg(test)]
    pub(super) fn fixture_preparation_binding(
        &self,
        epoch: &str,
    ) -> Result<InitialPreparationBinding> {
        ExplicitInitialRevisionEpoch::parse(epoch)?;
        let context = self.preparation_context()?;
        let personal_binding = Self::fixture_binding_digest(&context, epoch)?;
        Ok(InitialPreparationBinding {
            context,
            revision_epoch: epoch.to_owned(),
            personal_binding,
            actual: None,
        })
    }
    #[cfg(test)]
    fn fixture_binding_digest(context: &PreparationContext, epoch: &str) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            "anatase-rollback-only-personal-preparation-v1",
            context,
            epoch,
        ))?;
        Ok(Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect())
    }

    /// Synthetic-only local comparison exercise on the already reviewed
    /// rollback fixture. The external expectations below are deliberately
    /// dummy test facts, NOT a freeze/old sealed state/genesis/proposal. No
    /// authority, actual preintent or preparation binding is constructed.
    #[cfg(test)]
    pub(super) fn exercise_fixture_witness_context_refusals(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
    ) -> Result<()> {
        let candidate = "1".repeat(40);
        let image = "2".repeat(64);
        let freeze = "3".repeat(64);
        let epoch = "4".repeat(32);
        let nonce = "5".repeat(64);
        let intent = "6".repeat(64);
        let predecessor = "7".repeat(64);
        let source = self
            .source_binding_digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let external = IndependentExpectedWitnessFacts {
            source_binding_sha256: &source,
            candidate: &candidate,
            image_sha256: &image,
            freeze_id: &freeze,
            revision_epoch: &epoch,
            generation: 1,
            nonce: &nonce,
            intent_sha256: &intent,
            predecessor_sha256: &predecessor,
        };
        let expected = WitnessBinding {
            instance: evidence.metadata.value.instance_id.clone(),
            bot: self.binding.bot,
            chat: self.binding.chat,
            candidate: candidate.clone(),
            image_sha256: image.clone(),
            schema_program_sha256: self.program_sha256()?,
            freeze_id: freeze.clone(),
            profile_metadata_sha256: self.binding.metadata_sha256.clone(),
            post_floor_pins_sha256: self.binding.post_floor_pins_sha256.clone(),
            lineage_sha256: self.approved_lineage_sha256.clone(),
            epoch: epoch.clone(),
        };
        let matched = self.compare_local_witness_facts(evidence, &expected, external)?;
        ensure!(
            self.compare_expected_witness_context(evidence, &expected, external)
                .is_err(),
            "actual witness gate accepted synthetic instance"
        );
        let mut forged = expected.clone();
        forged.instance = "cursed".into();
        ensure!(
            self.compare_expected_witness_context(evidence, &forged, external)
                .is_err(),
            "actual witness gate accepted forged Cursed instance"
        );
        let digest = matched.context_sha256()?;
        ensure!(
            lowercase_hex(&digest, 64),
            "invalid local witness comparison digest"
        );
        // Changing any local/expected Binding identity must refuse against
        // the independent expectations; no expected value copied from a
        // proposed state. Source content is also checked explicitly below.
        for field in 0..10 {
            let mut wrong = expected.clone();
            match field {
                0 => wrong.instance = "other".into(),
                1 => wrong.bot += 1,
                2 => wrong.chat -= 1,
                3 => wrong.profile_metadata_sha256 = "0".repeat(64),
                4 => wrong.schema_program_sha256 = "0".repeat(64),
                5 => wrong.post_floor_pins_sha256 = "0".repeat(64),
                6 => wrong.lineage_sha256 = "0".repeat(64),
                7 => wrong.epoch = "0".repeat(32),
                8 => wrong.image_sha256 = "0".repeat(64),
                _ => wrong.freeze_id = "0".repeat(64),
            }
            ensure!(
                self.compare_local_witness_facts(evidence, &wrong, external)
                    .is_err(),
                "wrong local witness binding accepted"
            );
        }
        let wrong_sha = "0".repeat(64);
        let wrong_candidate = "0".repeat(40);
        let wrong_epoch = "0".repeat(32);
        for wrong in [
            IndependentExpectedWitnessFacts {
                source_binding_sha256: &wrong_sha,
                ..external
            },
            IndependentExpectedWitnessFacts {
                candidate: &wrong_candidate,
                ..external
            },
            IndependentExpectedWitnessFacts {
                image_sha256: &wrong_sha,
                ..external
            },
            IndependentExpectedWitnessFacts {
                freeze_id: &wrong_sha,
                ..external
            },
            IndependentExpectedWitnessFacts {
                revision_epoch: &wrong_epoch,
                ..external
            },
            IndependentExpectedWitnessFacts {
                revision_epoch: "invalid",
                ..external
            },
            IndependentExpectedWitnessFacts {
                generation: 0,
                ..external
            },
            IndependentExpectedWitnessFacts {
                generation: u64::MAX,
                ..external
            },
            IndependentExpectedWitnessFacts {
                nonce: "invalid",
                ..external
            },
            IndependentExpectedWitnessFacts {
                intent_sha256: "invalid",
                ..external
            },
            IndependentExpectedWitnessFacts {
                predecessor_sha256: "invalid",
                ..external
            },
        ] {
            ensure!(
                self.compare_local_witness_facts(evidence, &expected, wrong)
                    .is_err(),
                "wrong independent witness expectation accepted"
            );
        }
        Ok(())
    }

    /// Deliberately wrong typed local contexts must fail the same inner
    /// bootstrap before any DDL. This never tests a fake actual witness.
    #[cfg(test)]
    pub(super) async fn exercise_fixture_preparation_refusals(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
        payload: &InitialPayloadProof,
        valid: &InitialPreparationBinding,
    ) -> Result<()> {
        for field in 0..7 {
            let mut wrong = valid.clone();
            match field {
                0 => wrong.context.source_binding_digest[0] ^= 1,
                1 => wrong.context.approved_metadata_sha256 = "0".repeat(64),
                2 => wrong.context.program_sha256 = "0".repeat(64),
                3 => wrong.context.approved_lineage_sha256 = "0".repeat(64),
                4 => wrong.revision_epoch = "invalid".into(),
                5 => wrong.revision_epoch = "f".repeat(32),
                _ => wrong.personal_binding = "0".repeat(64),
            }
            ensure!(
                self.prepare_composed_inner(evidence, tx, payload, &wrong, false)
                    .await
                    .is_err(),
                "wrong rollback preparation input accepted"
            );
            self.require_pristine_on(evidence, tx).await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn verify_fixture_autoindexes(&self, tx: &Transaction<'_>) -> Result<()> {
        self.overlay.verify_reference_autoindexes(tx).await
    }

    /// Test-only schema creation on the existing disposable pinned copy.
    /// No state rows, owner, activation, epoch or receipt are ever minted.
    #[cfg(test)]
    pub(super) async fn create_rollback_fixture(&self, tx: &Transaction<'_>) -> Result<()> {
        for &name in TABLE_ORDER {
            let (_, ddl) = self
                .canonical
                .get(&("table".into(), name.into()))
                .context("missing rollback fixture table")?;
            tx.execute(ddl, ()).await?;
        }
        for object_kind in ["index", "trigger"] {
            for ((kind, _), (_, ddl)) in &self.canonical {
                if kind == object_kind {
                    tx.execute(ddl, ()).await?;
                }
            }
        }
        Ok(())
    }

    /// Called only on the exact held initial read-only staging transaction
    /// after the existing full66 schema, migration ledger and floor validator.
    /// A pristine namespace is necessary, not sufficient, for a later
    /// transaction to prepare these objects; no writes or seal are performed.
    pub(super) async fn require_pristine_on(
        &self,
        evidence: &ReadOnlyCursedStartupEvidence,
        tx: &Transaction<'_>,
    ) -> Result<()> {
        self.require_binding(evidence)?;
        let mut rows = tx
            .query("SELECT name FROM sqlite_schema ORDER BY name", ())
            .await?;
        while let Some(row) = rows.next().await? {
            let name = row.get::<String>(0)?;
            ensure!(
                !self.names.contains(&name),
                "actual initial runtime namespace already occupied"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fragment(kind: &str, name: &str) -> Objects {
        [(
            (kind.to_owned(), name.to_owned()),
            (name.to_owned(), "synthetic canonical object".into()),
        )]
        .into_iter()
        .collect()
    }

    #[test]
    fn actual_initial_fragment_names_reject_import_collisions_and_duplicate_owner() -> Result<()> {
        let imported = ["imported_table"].into_iter().collect::<BTreeSet<_>>();
        let mut canonical = Objects::new();
        let mut names = BTreeSet::new();
        assert!(
            append_fragment(
                &mut canonical,
                &mut names,
                &imported,
                fragment("table", "imported_table")
            )
            .is_err()
        );
        let reserved = ["telegram_ingress_owner", "telegram_ingress_receipt"]
            .into_iter()
            .collect::<BTreeSet<_>>();
        for name in &reserved {
            assert!(
                append_fragment(
                    &mut canonical,
                    &mut names,
                    &reserved,
                    fragment("table", name)
                )
                .is_err()
            );
        }
        append_fragment(
            &mut canonical,
            &mut names,
            &imported,
            fragment("table", "fresh"),
        )?;
        assert!(
            append_fragment(
                &mut canonical,
                &mut names,
                &imported,
                fragment("index", "fresh")
            )
            .is_err()
        );
        assert_eq!(canonical.len(), 1);
        assert_eq!(names.len(), 1);
        Ok(())
    }
}
