//! Offline per-instance shadow coordination and read-only boot gate.
//! Live writes and query responses remain PostgreSQL-authoritative.

use super::native_revision::{RevisionGate, RevisionToken};
use crate::features::lexical_profile::{PgLexicalObservation, PgWholeWordProfile};
use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};
use turso::{Builder, Connection};

pub const SHADOW_MANIFEST_ENV: &str = "ANATASE_TURSO_SHADOW_MANIFEST";

/// Reviewed source locale observation, recorded with the externally audited A
/// snapshot. No source fingerprint is inferred from host locale or a default.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PgSearchLexicalPin {
    pub server_version_num: u32,
    pub server_encoding: String,
    pub provider: String,
    pub collate: String,
    pub ctype: String,
    pub collation_version: Option<String>,
    pub actual_collation_version: Option<String>,
    pub libc: String,
    pub lexical_fingerprint: String,
    pub uppercase_fingerprint: String,
}
impl PgSearchLexicalPin {
    pub(crate) fn verify(&self) -> anyhow::Result<PgWholeWordProfile> {
        PgWholeWordProfile::verify(
            PgLexicalObservation {
                server_version_num: self.server_version_num,
                server_encoding: &self.server_encoding,
                provider: &self.provider,
                collate: &self.collate,
                ctype: &self.ctype,
                collation_version: self.collation_version.as_deref(),
                actual_collation_version: self.actual_collation_version.as_deref(),
                libc: &self.libc,
                fingerprint: &self.lexical_fingerprint,
            },
            &self.uppercase_fingerprint,
        )
        .map_err(anyhow::Error::msg)
    }
}

#[cfg(test)]
impl PgSearchLexicalPin {
    pub(crate) fn from_synthetic_observation(
        observed: &crate::features::lexical_profile::SyntheticPgObservation,
    ) -> anyhow::Result<Self> {
        let pin = Self {
            server_version_num: observed.server_version_num,
            server_encoding: observed.server_encoding.clone(),
            provider: observed.provider.clone(),
            collate: observed.collate.clone(),
            ctype: observed.ctype.clone(),
            collation_version: observed.collation_version.clone(),
            actual_collation_version: observed.actual_collation_version.clone(),
            libc: observed.libc.clone(),
            lexical_fingerprint: observed.fingerprint.clone(),
            uppercase_fingerprint: observed
                .uppercase_fingerprint
                .clone()
                .context("missing synthetic regex uppercase fingerprint")?,
        };
        pin.verify()?;
        Ok(pin)
    }
    pub(super) fn fixture() -> Self {
        let observation = crate::features::lexical_profile::fixture_observation();
        Self {
            server_version_num: observation.server_version_num,
            server_encoding: observation.server_encoding.into(),
            provider: observation.provider.into(),
            collate: observation.collate.into(),
            ctype: observation.ctype.into(),
            collation_version: observation.collation_version.map(str::to_owned),
            actual_collation_version: observation.actual_collation_version.map(str::to_owned),
            libc: observation.libc.into(),
            lexical_fingerprint: observation.fingerprint.into(),
            uppercase_fingerprint: PgWholeWordProfile::uppercase_fingerprint().into(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShadowPin {
    pub instance_id: String,
    pub scope_chat_id: i64,
    pub snapshot_id: String,
    pub capture_seq: i64,
    #[serde(default)]
    pub public_metadata: bool,
    #[serde(default)]
    pub gemma2_model: Option<String>,
    /// None is the old unverified-locale staging diagnostic, never a native
    /// cutover certificate. Some must be verified and pinned in generation.
    #[serde(default)]
    pub pg_lexical_profile: Option<PgSearchLexicalPin>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub pin: ShadowPin,
    pub audited_file: PathBuf,
    pub output_parent: PathBuf,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadyEntry {
    pub pin: ShadowPin,
    pub index_file: PathBuf,
}

#[cfg(unix)]
fn path_identity(path: &Path) -> anyhow::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let stat = fs::metadata(path)?;
    Ok((stat.dev(), stat.ino()))
}

#[cfg(not(unix))]
fn path_identity(_path: &Path) -> anyhow::Result<(u64, u64)> {
    anyhow::bail!("shadow readiness currently requires Unix file identity")
}

fn validate_pin(pin: &ShadowPin, ids: &mut BTreeSet<String>) -> anyhow::Result<()> {
    ensure!(
        !pin.instance_id.is_empty()
            && pin.instance_id.len() <= 64
            && pin
                .instance_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
        "invalid instance identifier"
    );
    ensure!(
        ids.insert(pin.instance_id.clone()),
        "duplicate instance identifier"
    );
    ensure!(
        pin.scope_chat_id != 0 && pin.capture_seq >= 0,
        "invalid scope or capture sequence"
    );
    ensure!(
        pin.gemma2_model
            .as_ref()
            .is_none_or(|model| !model.trim().is_empty() && model.len() <= 256),
        "invalid Gemma2 model pin"
    );
    ensure!(
        pin.snapshot_id.len() == 64 && pin.snapshot_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid snapshot identifier"
    );
    if let Some(profile) = &pin.pg_lexical_profile {
        profile.verify()?;
    }
    Ok(())
}

fn file(path: &Path) -> anyhow::Result<PathBuf> {
    ensure!(path.is_absolute(), "shadow paths must be absolute");
    let canonical = path.canonicalize().context("resolve shadow path")?;
    ensure!(canonical.is_file(), "shadow is not a regular file");
    Ok(canonical)
}

fn parent(path: &Path) -> anyhow::Result<PathBuf> {
    ensure!(path.is_absolute(), "shadow paths must be absolute");
    let canonical = path.canonicalize().context("resolve generation parent")?;
    ensure!(canonical.is_dir(), "generation parent is not a directory");
    Ok(canonical)
}

pub(super) async fn meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query("SELECT value FROM meta WHERE key = ?1", (key,))
        .await
        .context("read generation metadata")?;
    Ok(rows
        .next()
        .await?
        .with_context(|| format!("missing generation metadata {key}"))?
        .get(0)?)
}

const LEXICAL_PROFILE_META: &str = "offline_pg_lexical_profile";

pub(super) async fn stored_lexical_pin(
    conn: &Connection,
) -> anyhow::Result<Option<PgSearchLexicalPin>> {
    let mut rows = conn
        .query(
            "SELECT value FROM meta WHERE key=?1",
            (LEXICAL_PROFILE_META,),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let pin: PgSearchLexicalPin = serde_json::from_str(&row.get::<String>(0)?)
            .context("invalid persisted lexical profile pin")?;
        pin.verify()?;
        Ok(Some(pin))
    } else {
        Ok(None)
    }
}

async fn bind_generation(entry: &ReadyEntry) -> anyhow::Result<()> {
    let db = Builder::new_local(
        entry
            .index_file
            .to_str()
            .context("non-UTF8 generation path")?,
    )
    .experimental_index_method(true)
    .build()
    .await?;
    let conn = db.connect()?;
    conn.execute(
        "INSERT INTO meta(key, value) VALUES ('offline_instance_id', ?1), ('offline_scope_id', ?2)",
        (
            entry.pin.instance_id.as_str(),
            entry.pin.scope_chat_id.to_string(),
        ),
    )
    .await?;
    if let Some(profile) = &entry.pin.pg_lexical_profile {
        profile.verify()?;
        conn.execute(
            "INSERT INTO meta(key,value) VALUES (?1,?2)",
            (LEXICAL_PROFILE_META, serde_json::to_string(profile)?),
        )
        .await?;
    }
    Ok(())
}

/// Build isolated unpublished generations from already audited, quiescent A
/// shadows. Does not connect to PG/TG. A failed lane does not publish a ready
/// manifest or overwrite old indexes. Returned paths are all validated.
pub async fn prepare(sources: Vec<Source>) -> anyhow::Result<Vec<ReadyEntry>> {
    ensure!(!sources.is_empty(), "empty source manifest");
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut mapped = Vec::new();
    for source in sources {
        validate_pin(&source.pin, &mut ids)?;
        let audited_file = file(&source.audited_file)?;
        let output_parent = parent(&source.output_parent)?;
        for p in [&audited_file, &output_parent] {
            ensure!(paths.insert(path_identity(p)?), "duplicate shadow path");
        }
        mapped.push((source.pin, audited_file, output_parent));
    }
    let mut ready = Vec::new();
    for (pin, audited_file, output_parent) in mapped {
        let source_path = audited_file.to_str().context("non-UTF8 source path")?;
        let generation = match (pin.public_metadata, pin.gemma2_model.as_deref()) {
            (true, Some(model)) => {
                super::projection::build_public_gemma2_shadow_generation(
                    source_path,
                    &output_parent,
                    pin.scope_chat_id,
                    &pin.snapshot_id,
                    pin.capture_seq,
                    model,
                )
                .await
            }
            (false, Some(model)) => {
                super::projection::build_gemma2_shadow_generation(
                    source_path,
                    &output_parent,
                    pin.scope_chat_id,
                    &pin.snapshot_id,
                    pin.capture_seq,
                    model,
                )
                .await
            }
            (true, None) => {
                super::projection::build_public_shadow_generation(
                    source_path,
                    &output_parent,
                    pin.scope_chat_id,
                    &pin.snapshot_id,
                    pin.capture_seq,
                )
                .await
            }
            (false, None) => {
                super::projection::build_shadow_generation(
                    source_path,
                    &output_parent,
                    pin.scope_chat_id,
                    &pin.snapshot_id,
                    pin.capture_seq,
                )
                .await
            }
        }
        .with_context(|| format!("build generation for {}", pin.instance_id))?;
        let entry = ReadyEntry {
            pin,
            index_file: generation.index_path,
        };
        bind_generation(&entry).await?;
        probe(&entry).await?;
        ready.push(entry);
    }
    Ok(ready)
}

fn manifest_bytes(path: &Path) -> anyhow::Result<Vec<u8>> {
    use std::io::Read;
    const MAX_MANIFEST_BYTES: u64 = 256 * 1024;
    let mut bytes = Vec::new();
    fs::File::open(file(path)?)?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "ready manifest exceeds size limit"
    );
    Ok(bytes)
}

fn load_for(path: &Path, instance: &str, chat_id: i64) -> anyhow::Result<ReadyEntry> {
    let manifest: Vec<ReadyEntry> =
        serde_json::from_slice(&manifest_bytes(path)?).context("decode ready manifest")?;
    select_entry(manifest, instance, chat_id)
}

fn select_entry(
    manifest: Vec<ReadyEntry>,
    instance: &str,
    chat_id: i64,
) -> anyhow::Result<ReadyEntry> {
    let mut selected = None;
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut declared_paths = BTreeSet::new();
    for mut entry in manifest {
        ensure!(
            declared_paths.insert(entry.index_file.clone()),
            "duplicate declared generation path"
        );
        validate_pin(&entry.pin, &mut ids)?;
        // Validate every path's identity, but only require non-selected
        // files while they exist. A failed sibling cannot stop this bot
        // from starting its own valid generation.
        match file(&entry.index_file) {
            Ok(valid) => {
                ensure!(
                    paths.insert(path_identity(&valid)?),
                    "duplicate generation path"
                );
                entry.index_file = valid;
            }
            Err(err) if entry.pin.instance_id == instance || entry.index_file.exists() => {
                return Err(err);
            }
            Err(_) => ensure!(
                entry.index_file.is_absolute(),
                "generation paths must be absolute"
            ),
        }
        if entry.pin.instance_id == instance {
            ensure!(
                entry.pin.scope_chat_id == chat_id,
                "ready generation scope mismatch"
            );
            selected = Some(entry);
        }
    }
    selected.context("current instance absent from ready manifest")
}

/// Exercise the same pinned Turso FTS functionality on a read-only
/// connection, without exposing message contents or attaching a writer.
pub async fn probe(entry: &ReadyEntry) -> anyhow::Result<()> {
    open_verified(entry).await.map(|_| ())
}

async fn open_verified(entry: &ReadyEntry) -> anyhow::Result<Connection> {
    let path = file(&entry.index_file)?;
    let db = Builder::new_local(path.to_str().context("non-UTF8 generation path")?)
        .experimental_index_method(true)
        .read_only(true)
        .build()
        .await
        .context("open pinned generation read-only")?;
    let conn = db.connect()?;
    ensure!(
        meta(&conn, "offline_snapshot_id").await? == entry.pin.snapshot_id
            && meta(&conn, "offline_capture_seq").await?.parse::<i64>()? == entry.pin.capture_seq
            && meta(&conn, "offline_instance_id").await? == entry.pin.instance_id
            && meta(&conn, "offline_scope_id").await?.parse::<i64>()? == entry.pin.scope_chat_id,
        "generation metadata does not match instance/scope/snapshot/capture pin"
    );
    super::metadata::verify(&conn, entry.pin.scope_chat_id, entry.pin.public_metadata).await?;
    ensure!(
        super::metadata::gemma2_model(&conn).await? == entry.pin.gemma2_model,
        "Gemma2 model pin mismatch"
    );
    ensure!(
        stored_lexical_pin(&conn).await? == entry.pin.pg_lexical_profile,
        "PostgreSQL lexical profile pin mismatch"
    );
    // EXPLAIN isn't enough: read an actual native query plan against the
    // persisted index even if no document happens to match the sentinel.
    let mut rows = conn
        .query(
            "SELECT logical_key FROM docs WHERE fts_match(folded_text, ?1)
           AND chat_id = ?2 AND deleted = 0 LIMIT 1",
            ("anataseshadowreadiness", entry.pin.scope_chat_id),
        )
        .await
        .context("open native shadow lexical query")?;
    let _ = rows
        .next()
        .await
        .context("probe native shadow lexical query")?;
    drop(rows);
    Ok(conn)
}

/// Opens the selected generation on the exact read-only connection whose pins
/// were verified. Never creates or repairs the index at serving time.
pub(crate) async fn open_manifest(
    path: &Path,
    instance: &str,
    chat_id: i64,
) -> anyhow::Result<super::TursoSearchReadModel> {
    let entry = load_for(path, instance, chat_id)?;
    open_entry(entry).await
}

async fn open_entry(entry: ReadyEntry) -> anyhow::Result<super::TursoSearchReadModel> {
    let conn = open_verified(&entry).await?;
    Ok(super::TursoSearchReadModel {
        conn,
        scope_chat_id: entry.pin.scope_chat_id,
        lexical_mode: super::LexicalMode::NativeRuStem,
        public_metadata: entry.pin.public_metadata,
        gemma2_model: entry.pin.gemma2_model,
        word_profile: entry
            .pin
            .pg_lexical_profile
            .as_ref()
            .map(PgSearchLexicalPin::verify)
            .transpose()?,
    })
}

/// Native staged lexical reader. Bind the exact runtime Database handle to
/// the immutable audited generation on open; repeat verify_native_source
/// before every independent tool read so a subsequent archive commit cannot
/// masquerade as a current projection.
#[cfg(test)]
pub(crate) async fn open_native_manifest(
    path: &Path,
    instance: &str,
    chat_id: i64,
    native: &turso::Database,
) -> anyhow::Result<super::TursoSearchReadModel> {
    let (entry, digest, revision, _) = load_native_for(path, instance, chat_id)?;
    ensure!(
        revision.is_none(),
        "revision native manifest requires explicit revision-aware reader"
    );
    open_native_entry(entry, digest, native).await
}

async fn open_native_entry(
    entry: ReadyEntry,
    digest: Option<String>,
    native: &turso::Database,
) -> anyhow::Result<super::TursoSearchReadModel> {
    let model = open_entry(entry).await?;
    // Legacy imported A/C manifests may have no native digest. A versioned
    // generated native entry must match exactly; no downgrade to a legacy
    // array for an index that has a native digest.
    ensure!(
        super::projection::stored_native_digest(&model.conn).await? == digest,
        "native manifest/index digest mismatch"
    );
    ensure!(
        super::projection::stored_native_revision(&model.conn)
            .await?
            .is_none(),
        "native revision token cannot be downgraded to full-comparison legacy manifest"
    );
    model.verify_native_source(native).await?;
    Ok(model)
}

/// Explicit post-import activation. The existing immutable public generation
/// must match the selected source before any schema change. After installing
/// the checked transaction program on the quiescent same handle, re-prove
/// identical projected facts at one verified epoch/revision. Runtime startup
/// never calls this automatically.
#[cfg(test)]
pub(crate) async fn activate_native_revision(
    native: turso::Database,
    pin: &ShadowPin,
    manifest: &Path,
) -> anyhow::Result<Arc<RevisionGate>> {
    validate_pin(pin, &mut BTreeSet::new())?;
    ensure!(
        pin.public_metadata && pin.pg_lexical_profile.is_some(),
        "revision activation requires public/locale proof"
    );
    let (entry, digest, revision, _) =
        load_native_for(manifest, &pin.instance_id, pin.scope_chat_id)?;
    ensure!(
        revision.is_none(),
        "native revision already active; reopen existing epoch"
    );
    require_same_pin(&entry.pin, pin)?;
    let model = open_native_entry(entry, digest, &native).await?;
    let gate = Arc::new(RevisionGate::activate(native, &pin.snapshot_id, pin.capture_seq).await?);
    let token = gate.current().await?;
    model.verify_revision_source(&gate, &token).await?;
    Ok(gate)
}

#[cfg(all(test, feature = "turso-ops"))]
use crate::db::personal_words::ComposedPersonalMode;
#[cfg(all(test, feature = "turso-ops"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionMode {
    Plain,
    Composed(ComposedPersonalMode),
}
#[cfg(all(test, feature = "turso-ops"))]
impl ProjectionMode {
    fn composed(self) -> Option<ComposedPersonalMode> {
        match self {
            Self::Plain => None,
            Self::Composed(mode) => Some(mode),
        }
    }
    fn witness_version(self, plan: crate::db::native_stage::NativeProjectionPlan) -> u32 {
        self.composed()
            .map(ComposedPersonalMode::witness_version)
            .unwrap_or_else(|| plan.durable_witness_version())
    }
    fn valid_witness(
        self,
        version: u32,
        plan: crate::db::native_stage::NativeProjectionPlan,
    ) -> bool {
        if plan.passive_historical {
            return false; // No durable encoding has been qualified for selected25.
        }
        if plan.shadow_queue_floor.is_some() {
            // No old plain or composed witness can be reinterpreted as the
            // exact new selected queue plan, and version 13 is plain only.
            return self == Self::Plain && version == 13;
        }
        version == self.witness_version(plan)
            && self
                .composed()
                .map_or_else(|| plan.rag.is_none(), |mode| mode.valid_source(plan))
            && (self.composed().is_none()
                || plan.voice_epoch
                    == crate::db::native_stage::NativeVoiceProjectionEpoch::DocumentV3)
    }
}

/// Test-only projection bootstrap. The independently audited selected file
/// has no full-import metadata. Build/verify an unpublished baseline using
/// its typed proof, install the exact revision program, recompare at the
/// token, and return a v2 publisher. A v1 full-import manifest is never made.
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn activate_verified_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<(NativeSearchPublisher, Arc<RevisionGate>)> {
    activate_verified_projection_mode(proof, pin, output_parent, manifest, ProjectionMode::Plain)
        .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn activate_verified_composed_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<(NativeSearchPublisher, Arc<RevisionGate>)> {
    activate_verified_projection_mode(
        proof,
        pin,
        output_parent,
        manifest,
        ProjectionMode::Composed(ComposedPersonalMode::WordsV1),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn activate_verified_composed_activity_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<(NativeSearchPublisher, Arc<RevisionGate>)> {
    activate_verified_projection_mode(
        proof,
        pin,
        output_parent,
        manifest,
        ProjectionMode::Composed(ComposedPersonalMode::ActivityV2),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn activate_verified_projection_mode(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
    mode: ProjectionMode,
) -> anyhow::Result<(NativeSearchPublisher, Arc<RevisionGate>)> {
    ensure!(
        !proof.plan().passive_historical || pin.instance_id == "fixture-a",
        "passive selected25 instance pin mismatch"
    );
    ensure!(
        proof.plan().shadow_queue_floor.is_none()
            || mode.composed().is_none()
            || (proof.plan().full_cursed_fixture()
                && matches!(
                    mode,
                    ProjectionMode::Composed(
                        ComposedPersonalMode::CursedUnifiedV1
                            | ComposedPersonalMode::CursedUnifiedIngressV1
                            | ComposedPersonalMode::CursedUnifiedIngressDurableV1
                            | ComposedPersonalMode::CursedUnifiedIngressMixedV1
                            | ComposedPersonalMode::CursedUnifiedIngressEditV1
                            | ComposedPersonalMode::CursedUnifiedIngressVoiceV1
                            | ComposedPersonalMode::CursedUnifiedIngressStatsV1
                    )
                )),
        "combined synthetic shadow plan requires plain in-memory proof"
    );
    ensure!(
        mode.composed().map_or_else(
            || proof.plan().rag.is_none()
                && !proof.plan().ingress_receipt_v7
                && !proof.plan().ingress_receipt_v8
                && !proof.plan().ingress_receipt_v9
                && !proof.plan().ingress_receipt_v10
                && !proof.plan().ingress_receipt_v11
                && !proof.plan().ingress_receipt_v12,
            |composed| composed.valid_source(proof.plan())
        ),
        "RAG projection requires exact mode"
    );
    validate_pin(&pin, &mut BTreeSet::new())?;
    ensure!(
        pin.public_metadata
            && pin.pg_lexical_profile.is_some()
            && proof.scope() == pin.scope_chat_id,
        "projection activation requires verified public/locale/scope proof"
    );
    let output_parent = parent(output_parent)?;
    ensure!(
        !manifest.exists(),
        "projected baseline cannot overwrite existing manifest"
    );
    let generation =
        super::projection::build_projected_baseline(&proof, &output_parent, &pin).await?;
    let _unpublished = UnpublishedGeneration(Some(
        generation
            .index_path
            .parent()
            .context("projected baseline dir")?
            .to_owned(),
    ));
    let entry = ReadyEntry {
        pin: pin.clone(),
        index_file: generation.index_path,
    };
    bind_generation(&entry).await?;
    let model = open_entry(entry).await?;
    ensure!(
        super::projection::stored_native_digest(&model.conn).await?
            == generation.native_content_digest,
        "projected baseline digest mismatch"
    );
    model.verify_projected_source(&proof).await?;
    let gate = Arc::new(if let Some(composed) = mode.composed() {
        let profile = pin
            .pg_lexical_profile
            .as_ref()
            .context("missing combined profile")?
            .verify()?
            .lexical();
        RevisionGate::activate_composed_projection(
            proof,
            &pin.snapshot_id,
            pin.capture_seq,
            profile,
            composed,
        )
        .await?
    } else {
        RevisionGate::activate_projection(proof, &pin.snapshot_id, pin.capture_seq).await?
    });
    let token = gate.current().await?;
    model.verify_revision_source(&gate, &token).await?;
    let publisher =
        NativeSearchPublisher::new_revision(gate.clone(), pin, &output_parent, manifest)?;
    Ok((publisher, gate))
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn reopen_verified_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<NativeSearchPublisher> {
    ensure!(
        !proof.plan().passive_historical || pin.instance_id == "fixture-a",
        "passive selected25 instance pin mismatch"
    );
    let gate =
        Arc::new(RevisionGate::reopen_projection(proof, &pin.snapshot_id, pin.capture_seq).await?);
    let publisher = NativeSearchPublisher::new_revision(gate, pin, output_parent, manifest)?;
    publisher.open_revision_current().await?;
    Ok(publisher)
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn reopen_verified_composed_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<NativeSearchPublisher> {
    reopen_verified_composed_projection_mode(
        proof,
        pin,
        output_parent,
        manifest,
        ComposedPersonalMode::WordsV1,
    )
    .await
}
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn reopen_verified_composed_activity_projection(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
) -> anyhow::Result<NativeSearchPublisher> {
    reopen_verified_composed_projection_mode(
        proof,
        pin,
        output_parent,
        manifest,
        ComposedPersonalMode::ActivityV2,
    )
    .await
}
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn reopen_verified_composed_projection_mode(
    proof: crate::db::native_stage::AuditedProjectionProof,
    pin: ShadowPin,
    output_parent: &Path,
    manifest: &Path,
    mode: ComposedPersonalMode,
) -> anyhow::Result<NativeSearchPublisher> {
    let profile = pin
        .pg_lexical_profile
        .as_ref()
        .context("missing combined profile")?
        .verify()?
        .lexical();
    let gate = Arc::new(
        RevisionGate::reopen_composed_projection(
            proof,
            &pin.snapshot_id,
            pin.capture_seq,
            profile,
            mode,
        )
        .await?,
    );
    let publisher = NativeSearchPublisher::new_revision(gate, pin, output_parent, manifest)?;
    publisher.open_revision_current().await?;
    Ok(publisher)
}

/// Independent activation witness, *not* full-import metadata and not
/// the mutable search-ready manifest. The existing transactionally guarded
/// search revision singleton provides the persisted epoch. The witness
/// records its exact identity and a minimum revision, alongside the full
/// selected plan, reviewed pin and migration receipt hash. An operator must
/// pin the witness digest out of band after reviewing the prepared artifact.
#[cfg(all(test, feature = "turso-ops"))]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DurableProjectionWitness {
    version: u32,
    pin: ShadowPin,
    plan: crate::db::native_stage::NativeProjectionPlan,
    receipt_sha256: String,
    activation: RevisionToken,
}

#[cfg(all(test, feature = "turso-ops"))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompositionReceipt {
    activated: PathBuf,
    activated_main_sha256: String,
    activated_wal_sha256: String,
    expected_manifest: PathBuf,
    expected_manifest_sha256: String,
    source: PathBuf,
    source_main_sha256: String,
    source_wal_sha256: String,
}

/// Independently audited fresh empty fixture (not a legacy receipt relabel).
#[cfg(all(test, feature = "turso-ops"))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CursedEmptyRagStorageReceipt {
    format: String,
    source_sha: String,
    source_recipe_sha256: String,
    expected_manifest_sha256: String,
    capture_seq: i64,
    snapshot_id: String,
    rows: u64,
    tables: u64,
    foreign_keys: u64,
    allocator_columns: u64,
    uncalled_source_tables: Vec<String>,
    native_floor: i64,
    runtime_supported: bool,
    files: std::collections::BTreeMap<String, String>,
    test_binary_sha256: String,
    log_sha256: String,
}

#[cfg(all(test, feature = "turso-ops"))]
fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) fn verify_composition_receipt(
    bytes: &[u8],
    pinned: &str,
    plan: crate::db::native_stage::NativeProjectionPlan,
    snapshot: &str,
    capture: i64,
) -> anyhow::Result<()> {
    ensure!(
        sha256(bytes) == pinned,
        "independent migration receipt digest mismatch"
    );
    ensure!(
        !plan.passive_historical,
        "passive selected25 has no durable witness"
    );
    plan.validate_shadow_queue_receipt(pinned, snapshot, capture)?;
    if plan.rag_source == crate::db::native_stage::NativeRagSource::CursedEmptyFixtureV1 {
        let r: CursedEmptyRagStorageReceipt = serde_json::from_slice(bytes)?;
        let valid_hash = |h: &str| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit());
        ensure!(
            r.format == "anatase-cursed-empty-rag-independent-storage-receipt-v1"
                && r.source_sha == "bb3971fb458fa107e41ad393a8d4556a0b7ac765"
                && r.source_recipe_sha256
                    == "1e2883ee2c85a09a0b9d8c4f4a76d335a33af0a285abaa46b6a9d1d777ae7072"
                && r.expected_manifest_sha256 == sha256(plan.corrective_manifest())
                && r.snapshot_id == snapshot
                && valid_hash(snapshot)
                && r.capture_seq == capture
                && capture == 0
                && (r.tables, r.rows, r.foreign_keys, r.allocator_columns) == (66, 251, 32, 33)
                && r.uncalled_source_tables
                    == [
                        "chat_research_runs",
                        "llm_generations",
                        "post_comment_job_operator_audit",
                        "post_comment_jobs",
                        "post_history_entries",
                        "search_runs"
                    ]
                && r.native_floor == 1
                && !r.runtime_supported
                && plan.rag
                    == Some(crate::db::native_stage::NativeRagFloors {
                        parent: 1,
                        history: 1
                    }),
            "empty RAG receipt source/provenance mismatch"
        );
        let names = [
            "cursed-empty-rag-source-fixture.sql",
            "cursed-empty-rag-fixture-expected.json",
            "cursed-empty-rag-source-recipe.json",
            "native-runtime.sql",
            "composite-voice-v3-source-contract.json",
            "source-engine.json",
            "source-libc-package.txt",
            "source-image-digest.txt",
            "source-catalog.json",
            "source-public-trigger-inventory.json",
            "source-private-scope-metadata.json",
            "source-journal-evidence.json",
            "final.jsonl",
            "native-manifest.json",
            "sequences.json",
            "final-target.db",
            "final-target.db-wal",
            "floor-only-copy.db",
            "floor-only-copy.db-wal",
        ];
        ensure!(
            r.files.len() == names.len()
                && names
                    .iter()
                    .all(|name| r.files.get(*name).is_some_and(|h| valid_hash(h)))
                && valid_hash(&r.test_binary_sha256)
                && valid_hash(&r.log_sha256)
                && r.files["cursed-empty-rag-source-fixture.sql"] == r.source_recipe_sha256
                && r.files["cursed-empty-rag-fixture-expected.json"] == r.expected_manifest_sha256
                && r.files["final-target.db"] == r.files["floor-only-copy.db"]
                && r.files["final-target.db-wal"] != r.files["floor-only-copy.db-wal"],
            "empty RAG artifact receipt is incomplete or inconsistent"
        );
        if let Some(floor) = plan.profile_observation_floor {
            let expected: serde_json::Value = serde_json::from_slice(plan.corrective_manifest())?;
            ensure!(
                floor == 51
                    && expected["table_counts"]["telegram_profile_identity_observations"] == 3
                    && expected["source_sequence_floors"]
                        .as_array()
                        .context("missing source floors")?
                        .iter()
                        .any(|r| r["table"] == "telegram_profile_identity_observations"
                            && r["column"] == "observation_id"
                            && r["last_value"] == 5)
                    && r.files["sequences.json"]
                        == "8cbcda9c50d3dd336b2a188c0443c3b2b01c54a59838729798505ab2a631221d",
                "profile observation provenance differs from exact audited empty source"
            );
        }
        return Ok(());
    }
    ensure!(
        plan.profile_observation_floor.is_none(),
        "profile observations require exact empty source"
    );
    let r: CompositionReceipt = serde_json::from_slice(bytes)?;
    if let Some(rag) = plan.rag {
        let expected: serde_json::Value = serde_json::from_slice(plan.corrective_manifest())?;
        let floors = expected["source_sequence_floors"]
            .as_array()
            .context("missing audited source floors")?;
        for (table, floor) in [
            ("post_comment_jobs", rag.parent),
            ("post_history_entries", rag.history),
        ] {
            let matching = floors
                .iter()
                .filter(|row| row["table"] == table && row["column"] == "id")
                .collect::<Vec<_>>();
            ensure!(
                matching.len() == 1 && matching[0]["last_value"].as_i64() == Some(floor),
                "RAG floor differs from independently authored receipt"
            );
        }
    }
    ensure!(
        r.expected_manifest_sha256 == sha256(plan.corrective_manifest()),
        "migration receipt belongs to a different corrective schema epoch"
    );
    for hash in [
        &r.activated_main_sha256,
        &r.activated_wal_sha256,
        &r.expected_manifest_sha256,
        &r.source_main_sha256,
        &r.source_wal_sha256,
    ] {
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "malformed receipt hash"
        );
    }
    ensure!(
        r.source_main_sha256 == r.activated_main_sha256
            && r.source != r.activated
            && r.expected_manifest != r.source
            && r.expected_manifest != r.activated,
        "receipt is not an independent allocator-only activation"
    );
    // The independently approved exact receipt binds the originating
    // immutable files audited at preparation. Do not follow its file paths
    // or compare mutable runtime rows to baseline on restart.
    Ok(())
}

/// Seal only on an already qualified same-handle zero-revision activation,
/// before admitting writers. The witness is installed no-clobber and made
/// durable before its digest is handed to the independent reviewer. A crash
/// after DB activation but before witness publication requires explicit
/// offline re-audit; startup never attempts automatic resealing.
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn seal_projection_witness(
    pin: &ShadowPin,
    publisher: &NativeSearchPublisher,
    receipt_bytes: &[u8],
    path: &Path,
) -> anyhow::Result<String> {
    seal_projection_witness_mode(pin, publisher, receipt_bytes, path, ProjectionMode::Plain).await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn seal_composed_projection_witness(
    pin: &ShadowPin,
    publisher: &NativeSearchPublisher,
    receipt_bytes: &[u8],
    path: &Path,
) -> anyhow::Result<String> {
    seal_projection_witness_mode(
        pin,
        publisher,
        receipt_bytes,
        path,
        ProjectionMode::Composed(ComposedPersonalMode::WordsV1),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn seal_composed_activity_projection_witness(
    pin: &ShadowPin,
    publisher: &NativeSearchPublisher,
    receipt_bytes: &[u8],
    path: &Path,
) -> anyhow::Result<String> {
    seal_projection_witness_mode(
        pin,
        publisher,
        receipt_bytes,
        path,
        ProjectionMode::Composed(ComposedPersonalMode::ActivityV2),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(crate) async fn seal_projection_witness_mode(
    pin: &ShadowPin,
    publisher: &NativeSearchPublisher,
    receipt_bytes: &[u8],
    path: &Path,
    mode: ProjectionMode,
) -> anyhow::Result<String> {
    use std::io::Write;
    require_same_pin(&publisher.pin, pin)?;
    let gate = publisher
        .revision_gate
        .as_deref()
        .context("missing activated gate")?;
    use super::native_revision::SourceIdentity;
    let proof = match (mode, gate.source()) {
        (ProjectionMode::Plain, SourceIdentity::AuditedProjection(proof)) => proof,
        (
            ProjectionMode::Composed(composed),
            SourceIdentity::AuditedPersonal { proof, activation },
        ) if activation.supports_activity_days() == composed.activity_days()
            && activation.supports_reaction_totals() == composed.reaction_totals()
            && composed.valid_source(proof.plan()) =>
        {
            proof
        }
        _ => anyhow::bail!("activation witness requires exact audited projection gate/mode"),
    };
    ensure!(
        proof.plan().shadow_queue_floor.is_none() || mode.valid_witness(13, proof.plan()),
        "combined synthetic shadow plan requires plain version 13 witness"
    );
    verify_composition_receipt(
        receipt_bytes,
        proof.receipt_sha256(),
        proof.plan(),
        &pin.snapshot_id,
        pin.capture_seq,
    )?;
    ensure!(
        proof.scope() == pin.scope_chat_id && proof.matches(&pin.snapshot_id, pin.capture_seq),
        "projection witness pin mismatch"
    );
    publisher.open_revision_current().await?;
    let token = gate.current().await?;
    ensure!(
        token.revision() == 0,
        "activation witness must precede all writers"
    );
    let witness = DurableProjectionWitness {
        version: mode.witness_version(proof.plan()),
        pin: pin.clone(),
        plan: proof.plan(),
        receipt_sha256: proof.receipt_sha256().into(),
        activation: token,
    };
    let bytes = serde_json::to_vec(&witness)?;
    let parent = path.parent().context("activation witness parent")?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary.write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    temporary
        .persist_noclobber(path)
        .context("activation witness already exists or could not be installed")?;
    fs::File::open(parent)?.sync_all()?;
    Ok(sha256(&bytes))
}

/// Witness-based re-admission on the single owner handle, without access to
/// the old proof object. The caller must pass the independently reviewed
/// witness hash (never a hash computed from the disk file being admitted).
/// No source/marker repair or generation refresh is attempted on failure.
#[cfg(all(test, feature = "turso-ops"))]
#[allow(clippy::too_many_arguments)] // The trusted inputs must remain explicit at this staged boundary.
pub(crate) async fn reopen_durable_projection(
    native: turso::Database,
    pin: ShadowPin,
    output_parent: &Path,
    generation_manifest: &Path,
    witness_path: &Path,
    approved_witness_sha256: &str,
    approved_receipt_sha256: &str,
    receipt_bytes: &[u8],
) -> anyhow::Result<NativeSearchPublisher> {
    reopen_durable_projection_mode(
        native,
        pin,
        output_parent,
        generation_manifest,
        witness_path,
        approved_witness_sha256,
        approved_receipt_sha256,
        receipt_bytes,
        ProjectionMode::Plain,
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reopen_durable_composed_projection(
    native: turso::Database,
    pin: ShadowPin,
    output_parent: &Path,
    generation_manifest: &Path,
    witness_path: &Path,
    approved_witness_sha256: &str,
    approved_receipt_sha256: &str,
    receipt_bytes: &[u8],
) -> anyhow::Result<NativeSearchPublisher> {
    reopen_durable_projection_mode(
        native,
        pin,
        output_parent,
        generation_manifest,
        witness_path,
        approved_witness_sha256,
        approved_receipt_sha256,
        receipt_bytes,
        ProjectionMode::Composed(ComposedPersonalMode::WordsV1),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reopen_durable_composed_activity_projection(
    native: turso::Database,
    pin: ShadowPin,
    output_parent: &Path,
    generation_manifest: &Path,
    witness_path: &Path,
    approved_witness_sha256: &str,
    approved_receipt_sha256: &str,
    receipt_bytes: &[u8],
) -> anyhow::Result<NativeSearchPublisher> {
    reopen_durable_projection_mode(
        native,
        pin,
        output_parent,
        generation_manifest,
        witness_path,
        approved_witness_sha256,
        approved_receipt_sha256,
        receipt_bytes,
        ProjectionMode::Composed(ComposedPersonalMode::ActivityV2),
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reopen_durable_projection_mode(
    native: turso::Database,
    pin: ShadowPin,
    output_parent: &Path,
    generation_manifest: &Path,
    witness_path: &Path,
    approved_witness_sha256: &str,
    approved_receipt_sha256: &str,
    receipt_bytes: &[u8],
    mode: ProjectionMode,
) -> anyhow::Result<NativeSearchPublisher> {
    let bytes = fs::read(witness_path)?;
    ensure!(
        sha256(&bytes) == approved_witness_sha256,
        "activation witness digest differs from approved digest"
    );
    let witness: DurableProjectionWitness = serde_json::from_slice(&bytes)?;
    ensure!(
        mode.valid_witness(witness.version, witness.plan),
        "unsupported or mismatched activation witness version"
    );
    require_same_pin(&witness.pin, &pin)?;
    ensure!(
        witness.receipt_sha256 == approved_receipt_sha256,
        "migration receipt differs from approved origin"
    );
    verify_composition_receipt(
        receipt_bytes,
        approved_receipt_sha256,
        witness.plan,
        &pin.snapshot_id,
        pin.capture_seq,
    )?;
    let proof = crate::db::native_stage::AuditedProjectionProof::from_durable_witness(
        native,
        witness.plan,
        pin.snapshot_id.clone(),
        pin.capture_seq,
        pin.scope_chat_id,
        witness.receipt_sha256,
    );
    let gate = Arc::new(if let Some(composed) = mode.composed() {
        let profile = pin
            .pg_lexical_profile
            .as_ref()
            .context("missing combined profile")?
            .verify()?
            .lexical();
        RevisionGate::reopen_composed_projection(
            proof,
            &pin.snapshot_id,
            pin.capture_seq,
            profile,
            composed,
        )
        .await?
    } else {
        RevisionGate::reopen_projection(proof, &pin.snapshot_id, pin.capture_seq).await?
    });
    ensure!(
        gate.current()
            .await?
            .same_epoch_at_or_after(&witness.activation),
        "durable activation epoch or revision mismatch"
    );
    let publisher =
        NativeSearchPublisher::new_revision(gate, pin, output_parent, generation_manifest)?;
    // Refuse stale/absent generation (no automatic fallback to PostgreSQL,
    // a legacy v1 manifest, or a stale public index).
    publisher.open_revision_current().await?;
    Ok(publisher)
}

/// Owns the sole verified gate/Database and immutable generation; callers
/// cannot accidentally pass a separately opened source or bypass the token
/// check by retrieving the raw index model. The real tool authorization and
/// scope are still required outside this storage adapter.
#[cfg(test)]
pub(crate) struct RevisionBoundNativeReader {
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    instance_id: String,
    model: super::TursoSearchReadModel,
    gate: Arc<RevisionGate>,
    token: RevisionToken,
}
/// The exact scope and token already bound by a verified revision reader.
/// Each repository constructor rechecks freshness before obtaining the sole
/// gate; retaining this handle does not confer authority across revisions.
#[cfg(test)]
pub(crate) struct RevisionWriterBinding {
    gate: Arc<RevisionGate>,
    token: RevisionToken,
    scope_chat_id: i64,
}
#[cfg(test)]
impl RevisionWriterBinding {
    pub(crate) fn scope_chat_id(&self) -> i64 {
        self.scope_chat_id
    }

    pub(crate) async fn current_gate(&self) -> anyhow::Result<Arc<RevisionGate>> {
        ensure!(
            self.gate.current().await? == self.token,
            "stale revision writer admission"
        );
        Ok(self.gate.clone())
    }
}

#[cfg(test)]
impl RevisionBoundNativeReader {
    /// Staged public surface is exactly the manifest's discussion instance;
    /// there is no grant for a source channel or caller-supplied scope.
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn qualify_public_scope(
        &self,
        scope: &crate::features::chat_read_api::types::ChatReadScope,
    ) -> anyhow::Result<()> {
        if let super::native_revision::SourceIdentity::AuditedProjection(proof) = self.gate.source()
        {
            ensure!(
                !proof.plan().passive_historical,
                "passive selected25 has no public scope qualification"
            );
        }
        ensure!(
            scope.instance_id() == self.instance_id
                && scope.discussion_chat_id() == self.model.scope_chat_id
                && scope.source_channel_id().is_none(),
            "native public scope differs from bound reader"
        );
        ensure!(
            self.gate.current().await? == self.token,
            "stale native public generation"
        );
        Ok(())
    }

    /// Explicit staged writer admission starts only from the same immutable
    /// manifest/index proof and exact current source token. Derive its sole
    /// Database and scope from the verified reader; no separate path/handle.
    pub(crate) fn writer_binding(&self, chat_id: i64) -> anyhow::Result<RevisionWriterBinding> {
        ensure!(
            self.model.scope_chat_id == chat_id,
            "revision writer scope mismatch"
        );
        Ok(RevisionWriterBinding {
            gate: self.gate.clone(),
            token: self.token.clone(),
            scope_chat_id: chat_id,
        })
    }

    pub(crate) async fn qualified_writer_gate(
        &self,
        chat_id: i64,
    ) -> anyhow::Result<Arc<RevisionGate>> {
        self.writer_binding(chat_id)?.current_gate().await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn exact_public_count(
        &self,
        request: &super::MessageSearchRequest,
        word_occurrences: bool,
    ) -> anyhow::Result<(i64, i64)> {
        ensure!(
            self.gate.current().await? == self.token,
            "stale native public generation"
        );
        let result = self
            .model
            .exact_public_count(request, word_occurrences)
            .await?;
        ensure!(
            self.gate.current().await? == self.token,
            "native generation changed during count"
        );
        Ok(result)
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    async fn archive_snapshot(&self) -> anyhow::Result<turso::Connection> {
        use super::native_revision::SourceIdentity;
        ensure!(
            matches!(
                self.gate.source(),
                SourceIdentity::AuditedProjection(_) | SourceIdentity::AuditedPersonal { .. }
            ),
            "public archive requires audited owner projection"
        );
        let conn = self.gate.connect()?;
        conn.execute("BEGIN", ()).await?;
        if self.gate.in_snapshot(&conn).await? != self.token {
            conn.execute("ROLLBACK", ()).await?;
            anyhow::bail!("stale native public archive generation");
        }
        Ok(conn)
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    async fn finish_archive_snapshot<T>(
        &self,
        conn: turso::Connection,
        result: anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if result.is_err() {
            conn.execute("ROLLBACK", ()).await?;
            return result;
        }
        ensure!(
            self.gate.in_snapshot(&conn).await? == self.token,
            "native archive snapshot changed"
        );
        conn.execute("COMMIT", ()).await?;
        ensure!(
            self.gate.current().await? == self.token,
            "native archive generation changed"
        );
        result
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_recent_messages(
        &self,
        req: &crate::features::chat_read_api::types::RecentMessagesRequest,
    ) -> anyhow::Result<Vec<crate::features::chat_read_api::types::ChatMessage>> {
        let conn = self.archive_snapshot().await?;
        let result = super::public_archive::recent(&conn, self.model.scope_chat_id, req).await;
        self.finish_archive_snapshot(conn, result).await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_message_context(
        &self,
        mid: i32,
        before: i64,
        after: i64,
        page: Option<(usize, usize)>,
    ) -> anyhow::Result<Vec<crate::features::chat_read_api::types::ChatMessage>> {
        let conn = self.archive_snapshot().await?;
        let result = super::public_archive::context(
            &conn,
            self.model.scope_chat_id,
            mid,
            before,
            after,
            page,
        )
        .await;
        self.finish_archive_snapshot(conn, result).await
    }

    /// Test-only vector publication probe, not permission to serve public
    /// hybrid search. Verify exact vector bytes and cosine against the bound
    /// current generation; stale source or malformed model refuses.
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn verify_published_gemma_vector(
        &self,
        message_id: i64,
        model: &str,
        values: &[f32],
    ) -> anyhow::Result<()> {
        ensure!(
            self.gate.current().await? == self.token,
            "native vector generation stale"
        );
        ensure!(
            self.model.gemma2_model.as_deref() == Some(model),
            "native vector generation model mismatch"
        );
        let expected = super::embedding_blob(values);
        let mut rows=self.model.conn.query("SELECT embedding,vector_distance_cos(embedding,?1) FROM docs WHERE chat_id=?2 AND message_id=?3", turso::params![turso::Value::Blob(expected.clone()),self.model.scope_chat_id,message_id]).await?;
        let row = rows
            .next()
            .await?
            .context("native vector generation missing selected message")?;
        ensure!(
            matches!(row.get_value(0)?,turso::Value::Blob(actual) if actual==expected),
            "native vector publication differs from provider output"
        );
        let distance = row.get::<f64>(1)?;
        ensure!(
            distance.is_finite() && distance.abs() < 1e-5 && rows.next().await?.is_none(),
            "native vector cosine mismatch"
        );
        drop(rows);
        ensure!(
            self.gate.current().await? == self.token,
            "native vector source changed during probe"
        );
        Ok(())
    }

    /// Internal staging capability: validates the same immutable owner
    /// generation before inference, without exposing a database, path, or
    /// source token to the transport. Not advertised as an MCP method.
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn qualify_public_semantic(
        &self,
        scope: &crate::features::chat_read_api::types::ChatReadScope,
        model: &str,
    ) -> anyhow::Result<()> {
        self.qualify_public_scope(scope).await?;
        ensure!(
            self.model.semantic_capable() && self.model.gemma2_model.as_deref() == Some(model),
            "native semantic generation/model unavailable"
        );
        Ok(())
    }

    /// The immutable index was proven to match the same-owner source on
    /// opening. Bracket exact candidate extraction with revision checks,
    /// including the no-vector fallback case. No approximate hybrid page.
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_semantic_candidates(
        &self,
        scope: &crate::features::chat_read_api::types::ChatReadScope,
        model: &str,
        request: &super::MessageSearchRequest,
        query: Option<&crate::features::chat_read_api::service::PreparedSemantic>,
    ) -> anyhow::Result<Option<Vec<crate::features::chat_read_api::service::SemanticCandidate>>>
    {
        ensure!(
            request.match_mode == super::MessageMatch::Hybrid,
            "semantic candidates require hybrid request"
        );
        self.qualify_public_semantic(scope, model).await?;
        let candidates = if let Some(query) = query {
            ensure!(
                query.model == model,
                "native semantic prepared model mismatch"
            );
            Some(self.model.semantic_candidates(request, query).await?)
        } else {
            None
        };
        self.qualify_public_semantic(scope, model).await?;
        Ok(candidates)
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_reply_thread(
        &self,
        mid: i32,
    ) -> anyhow::Result<(
        Vec<crate::features::chat_read_api::types::ChatMessage>,
        bool,
    )> {
        let conn = self.archive_snapshot().await?;
        let result =
            super::public_archive::reply_thread(&conn, self.model.scope_chat_id, mid).await;
        self.finish_archive_snapshot(conn, result).await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_user_interactions(
        &self,
        first: i64,
        second: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<crate::features::chat_read_api::types::ChatInteraction>> {
        let conn = self.archive_snapshot().await?;
        let result = super::public_archive::user_interactions(
            &conn,
            self.model.scope_chat_id,
            first,
            second,
            limit,
        )
        .await;
        self.finish_archive_snapshot(conn, result).await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) async fn public_current_spammers(
        &self,
        catalog: &crate::features::chat_read_api::catalog::PublicCatalog,
        request: &crate::features::chat_read_api::query::SelectRequest,
    ) -> anyhow::Result<crate::features::chat_read_api::query::Page> {
        // Membership is a current-data read outside the index revision's
        // source tables; source identity/scope still bind through the sole
        // owner gate. Begin a single source snapshot for the entire page.
        let conn = self.archive_snapshot().await?;
        let result =
            super::public_history::spammers(&conn, self.model.scope_chat_id, catalog, request)
                .await;
        self.finish_archive_snapshot(conn, result).await
    }

    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) fn qualify_membership_catalog(
        catalog: &crate::features::chat_read_api::catalog::PublicCatalog,
    ) -> anyhow::Result<()> {
        super::public_history::qualify_membership_catalog(catalog)
    }

    pub(crate) async fn search_messages(
        &self,
        request: &super::MessageSearchRequest,
    ) -> anyhow::Result<super::MessageSearchPage> {
        ensure!(
            request.match_mode != super::MessageMatch::Hybrid,
            "native hybrid ranking is not verified"
        );
        ensure!(
            self.gate.current().await? == self.token,
            "native search revision is stale; refresh required"
        );
        self.model.search_messages(request, None).await
    }
}

#[cfg(test)]
async fn open_revision_entry(
    entry: ReadyEntry,
    digest: Option<String>,
    token: RevisionToken,
    gate: Arc<RevisionGate>,
) -> anyhow::Result<RevisionBoundNativeReader> {
    ensure!(
        gate.matches_source(&entry.pin.snapshot_id, entry.pin.capture_seq)
            && gate.source().matches_scope(entry.pin.scope_chat_id),
        "revision reader source pin mismatch"
    );
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    let instance_id = entry.pin.instance_id.clone();
    let model = open_entry(entry).await?;
    ensure!(
        digest.is_some() && super::projection::stored_native_digest(&model.conn).await? == digest,
        "revision manifest/index digest mismatch"
    );
    ensure!(
        super::projection::stored_native_revision(&model.conn)
            .await?
            .as_ref()
            == Some(&token),
        "revision manifest/index token mismatch"
    );
    // Full compare at initial open/restart, before the cheap immutable-reader
    // path is allowed. A stale token never silently falls back.
    model.verify_revision_source(&gate, &token).await?;
    Ok(RevisionBoundNativeReader {
        #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
        instance_id,
        model,
        gate,
        token,
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeManifest {
    version: u8,
    entry: ReadyEntry,
    content_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revision_token: Option<RevisionToken>,
}

fn load_native_for(
    path: &Path,
    instance: &str,
    chat_id: i64,
) -> anyhow::Result<(ReadyEntry, Option<String>, Option<RevisionToken>, bool)> {
    let bytes = manifest_bytes(path)?;
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'[') {
        let entries: Vec<ReadyEntry> =
            serde_json::from_slice(&bytes).context("decode imported native bootstrap manifest")?;
        let dedicated = entries.len() == 1;
        return Ok((
            select_entry(entries, instance, chat_id)?,
            None,
            None,
            dedicated,
        ));
    }
    let manifest: NativeManifest =
        serde_json::from_slice(&bytes).context("decode native manifest")?;
    ensure!(
        ((manifest.version == 1 && manifest.revision_token.is_none())
            || (manifest.version == 2 && manifest.revision_token.is_some()))
            && manifest.content_digest.len() == 64
            && manifest
                .content_digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit()),
        "invalid native manifest version/digest"
    );
    let entry = select_entry(vec![manifest.entry], instance, chat_id)?;
    Ok((
        entry,
        Some(manifest.content_digest),
        manifest.revision_token,
        true,
    ))
}

/// Scope, imported snapshot, model and lexical profile must match the
/// explicitly selected publisher pin, not merely a matching instance name.
fn require_same_pin(actual: &ShadowPin, expected: &ShadowPin) -> anyhow::Result<()> {
    ensure!(
        actual.instance_id == expected.instance_id
            && actual.scope_chat_id == expected.scope_chat_id
            && actual.snapshot_id == expected.snapshot_id
            && actual.capture_seq == expected.capture_seq
            && actual.public_metadata == expected.public_metadata
            && actual.gemma2_model == expected.gemma2_model
            && actual.pg_lexical_profile == expected.pg_lexical_profile,
        "native generation differs from selected source pin"
    );
    Ok(())
}

/// A complete generation rebuild publishes a new immutable file and a
/// dedicated per-instance manifest. One publisher per runtime/path; no
/// external/multiple-process writers to the manifest. Native archive writers
/// may run concurrently, but a stale projection is never served: every
/// staged open/tool read checks the exact source transaction snapshot.
pub(crate) struct NativeSearchPublisher {
    native: turso::Database,
    pin: ShadowPin,
    output_parent: PathBuf,
    manifest_path: PathBuf,
    refresh_lock: tokio::sync::Mutex<()>,
    revision_gate: Option<Arc<RevisionGate>>,
}

#[derive(Debug)]
pub(crate) struct NativeGenerationReceipt {
    #[cfg(test)]
    pub index_file: PathBuf,
    #[cfg(test)]
    pub content_digest: String,
    #[cfg(test)]
    pub snapshot_id: String,
    #[cfg(test)]
    pub capture_seq: i64,
    #[cfg(test)]
    pub message_count: usize,
    #[cfg(test)]
    pub revision_token: Option<RevisionToken>,
}

impl NativeSearchPublisher {
    pub(crate) fn new(
        native: turso::Database,
        pin: ShadowPin,
        output_parent: &Path,
        manifest_path: &Path,
    ) -> anyhow::Result<Self> {
        validate_pin(&pin, &mut BTreeSet::new())?;
        ensure!(
            pin.public_metadata && pin.pg_lexical_profile.is_some(),
            "native publisher requires public/locale verified pin"
        );
        let output_parent = parent(output_parent)?;
        ensure!(
            manifest_path.is_absolute(),
            "native manifest path must be absolute"
        );
        let manifest_parent = parent(manifest_path.parent().context("missing manifest parent")?)?;
        let manifest_path =
            manifest_parent.join(manifest_path.file_name().context("missing manifest name")?);
        Ok(Self {
            native,
            pin,
            output_parent,
            manifest_path,
            refresh_lock: tokio::sync::Mutex::new(()),
            revision_gate: None,
        })
    }

    /// Explicit revision publisher derives the only native handle from the
    /// already activated/reopened gate, not a separately supplied Database.
    #[cfg(test)]
    pub(crate) fn new_revision(
        gate: Arc<RevisionGate>,
        pin: ShadowPin,
        output_parent: &Path,
        manifest_path: &Path,
    ) -> anyhow::Result<Self> {
        ensure!(
            gate.matches_source(&pin.snapshot_id, pin.capture_seq)
                && gate.source().matches_scope(pin.scope_chat_id),
            "revision publisher source pin mismatch"
        );
        let mut publisher = Self::new(gate.database(), pin, output_parent, manifest_path)?;
        publisher.revision_gate = Some(gate);
        Ok(publisher)
    }

    pub(crate) async fn open_current(&self) -> anyhow::Result<super::TursoSearchReadModel> {
        ensure!(
            self.revision_gate.is_none(),
            "revision publisher requires bound reader"
        );
        let (entry, digest, revision, _) = load_native_for(
            &self.manifest_path,
            &self.pin.instance_id,
            self.pin.scope_chat_id,
        )?;
        require_same_pin(&entry.pin, &self.pin)?;
        ensure!(
            revision.is_none(),
            "revision manifest cannot silently downgrade"
        );
        open_native_entry(entry, digest, &self.native).await
    }

    #[cfg(test)]
    pub(crate) async fn open_revision_current(&self) -> anyhow::Result<RevisionBoundNativeReader> {
        let gate = self
            .revision_gate
            .as_ref()
            .context("revision publisher not selected")?
            .clone();
        let (entry, digest, revision, _) = load_native_for(
            &self.manifest_path,
            &self.pin.instance_id,
            self.pin.scope_chat_id,
        )?;
        require_same_pin(&entry.pin, &self.pin)?;
        open_revision_entry(
            entry,
            digest,
            revision.context("native revision generation missing")?,
            gate,
        )
        .await
    }

    pub(crate) async fn refresh(&self) -> anyhow::Result<NativeGenerationReceipt> {
        use std::io::Write;
        let _publication = self.refresh_lock.lock().await;
        // Never overwrite a multi-instance manifest or redirect through a
        // symlink. Existing dedicated old source pins may legitimately be
        // replaced after the correctly audited migration epoch changes.
        match fs::symlink_metadata(&self.manifest_path) {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file() && !metadata.file_type().is_symlink(),
                    "native manifest is not a regular dedicated file"
                );
                let (_, _, revision, dedicated) = load_native_for(
                    &self.manifest_path,
                    &self.pin.instance_id,
                    self.pin.scope_chat_id,
                )?;
                ensure!(
                    dedicated,
                    "native publication requires a dedicated per-instance manifest"
                );
                ensure!(
                    revision.is_none() || self.revision_gate.is_some(),
                    "native revision generation cannot silently downgrade to full-comparison publisher"
                );
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        let generation = super::projection::build_native_generation(
            &self.native,
            &self.output_parent,
            &self.pin,
            self.revision_gate.as_deref(),
        )
        .await?;
        // This is the unique unpublished TempDir created by the projection;
        // never delete any previous generation or path from a manifest.
        let mut unpublished = UnpublishedGeneration(Some(
            generation
                .index_path
                .parent()
                .context("generation directory")?
                .to_owned(),
        ));
        let digest = generation
            .native_content_digest
            .context("missing native generation digest")?;
        let entry = ReadyEntry {
            pin: self.pin.clone(),
            index_file: generation.index_path,
        };
        bind_generation(&entry).await?;
        let read = open_entry(entry.clone()).await?;
        ensure!(
            super::projection::stored_native_digest(&read.conn)
                .await?
                .as_deref()
                == Some(digest.as_str()),
            "rebuilt native generation digest mismatch"
        );
        // Source may have committed since build began. Verify the complete
        // reviewed facts again and refuse publication if changed. A later
        // commit invalidates the logical generation for subsequent reads.
        ensure!(
            super::projection::stored_native_revision(&read.conn).await?
                == generation.revision_token,
            "rebuilt native revision token mismatch"
        );
        match (&self.revision_gate, &generation.revision_token) {
            (Some(gate), Some(token)) => read.verify_revision_source(gate, token).await?,
            (None, None) => read.verify_native_source(&self.native).await?,
            _ => anyhow::bail!("native generation revision selection mismatch"),
        }
        drop(read);
        // Durable generator files/parent precede manifest replacement. Only
        // the private freshly created generation directory is enumerated.
        let generated_dir = entry
            .index_file
            .parent()
            .context("missing generated directory")?;
        for file in fs::read_dir(generated_dir)? {
            let file = file?;
            ensure!(
                file.file_type()?.is_file(),
                "unexpected native generation path"
            );
            fs::File::open(file.path())?.sync_all()?;
        }
        fs::File::open(generated_dir)?.sync_all()?;
        fs::File::open(&self.output_parent)?.sync_all()?;
        let receipt = NativeGenerationReceipt {
            #[cfg(test)]
            index_file: entry.index_file.clone(),
            #[cfg(test)]
            content_digest: digest.clone(),
            #[cfg(test)]
            snapshot_id: generation.snapshot_id,
            #[cfg(test)]
            capture_seq: generation.capture_seq,
            #[cfg(test)]
            message_count: generation.message_count,
            #[cfg(test)]
            revision_token: generation.revision_token.clone(),
        };
        let native_manifest = NativeManifest {
            version: if generation.revision_token.is_some() {
                2
            } else {
                1
            },
            entry,
            content_digest: digest,
            revision_token: generation.revision_token,
        };
        let manifest_parent = self.manifest_path.parent().context("manifest directory")?;
        let mut temporary = tempfile::NamedTempFile::new_in(manifest_parent)?;
        let bytes = serde_json::to_vec(&native_manifest)?;
        temporary.write_all(&bytes)?;
        temporary.as_file().sync_all()?;
        // POSIX same-parent atomic rename. Old readers keep their immutable
        // generation, never a partially built file. Disarm cleanup immediately
        // after successful rename even if subsequent directory fsync fails.
        temporary
            .persist(&self.manifest_path)
            .map_err(|error| error.error)?;
        unpublished.0 = None;
        fs::File::open(manifest_parent)?.sync_all()?;
        Ok(receipt)
    }
}

/// Build and independently compare a closed offline candidate generation.
/// No Ready manifest, revision gate, or runtime publication is created.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn build_checked_prepared_index(
    native: &turso::Database,
    output_parent: &Path,
    pin: &ShadowPin,
) -> anyhow::Result<super::projection::ShadowGeneration> {
    validate_pin(pin, &mut BTreeSet::new())?;
    let generation =
        super::projection::build_native_generation(native, output_parent, pin, None).await?;
    let mut unpublished = UnpublishedGeneration(Some(
        generation
            .index_path
            .parent()
            .context("missing generation parent")?
            .to_owned(),
    ));
    // A generation receives its metadata exactly once, while unpublished.
    bind_generation(&ReadyEntry {
        pin: pin.clone(),
        index_file: generation.index_path.clone(),
    })
    .await?;
    verify_checked_prepared_index(
        native,
        &generation.index_path,
        pin,
        generation
            .native_content_digest
            .as_deref()
            .context("missing offline native digest")?,
    )
    .await?;
    // Ownership transfers to the local caller; absence of its separate
    // durable receipt means this is an unpublished/incomplete artifact.
    unpublished.0 = None;
    Ok(generation)
}

/// Reopen an independently pinned offline candidate and compare its full
/// source; no new generation, runtime Ready manifest or revision gate.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn verify_checked_prepared_index(
    native: &turso::Database,
    index_path: &Path,
    pin: &ShadowPin,
    expected_digest: &str,
) -> anyhow::Result<()> {
    validate_pin(pin, &mut BTreeSet::new())?;
    let entry = ReadyEntry {
        pin: pin.clone(),
        index_file: index_path.to_owned(),
    };
    let read = open_entry(entry).await?;
    ensure!(
        super::projection::stored_native_digest(&read.conn)
            .await?
            .as_deref()
            == Some(expected_digest)
            && super::projection::stored_native_revision(&read.conn)
                .await?
                .is_none(),
        "offline index content/revision differs"
    );
    read.verify_native_source(native).await?;
    Ok(())
}

/// Fully built and independently compared unpublished actual generation.
/// Opaque facts only: an exclusive owner still has to conclusively close
/// its native read, verify original/source/control/output physical pins,
/// fsync and atomically publish an independently qualified checkpoint.
/// Nothing here installs a Ready manifest or returns a search model.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualIndexGeneration {
    index_path: PathBuf,
    native_content_digest: String,
    message_count: usize,
    revision: RevisionToken,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualIndexGeneration {
    pub(crate) fn index_path(&self) -> &Path {
        &self.index_path
    }
    pub(crate) fn content_digest(&self) -> &str {
        &self.native_content_digest
    }
    pub(crate) fn message_count(&self) -> usize {
        self.message_count
    }
    pub(crate) fn revision(&self) -> &RevisionToken {
        &self.revision
    }
}

/// Actual source-bound held read. The controller supplies an independently
/// pinned distinct empty private output directory and exact current token
/// from its still-held exclusive owner snapshot; no independent source DB
/// open, generic Ready publisher, or path-derived native authority.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn build_checked_actual_index_on(
    source_tx: &turso::transaction::Transaction<'_>,
    output_parent: &Path,
    pin: &ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
) -> anyhow::Result<ActualIndexGeneration> {
    validate_pin(pin, &mut BTreeSet::new())?;
    ensure!(
        parent(output_parent)?.as_path() == output_parent
            && fs::symlink_metadata(output_parent)?.is_dir()
            && fs::read_dir(output_parent)?.next().is_none(),
        "actual new index output parent not canonical or empty"
    );
    let generation =
        super::projection::build_actual_index_on(source_tx, output_parent, pin, source, revision)
            .await?;
    let directory = generation
        .index_path
        .parent()
        .context("missing actual generation parent")?;
    let mut unpublished = UnpublishedGeneration(Some(directory.to_owned()));
    ensure!(
        directory.parent() == Some(output_parent)
            && generation.snapshot_id == pin.snapshot_id
            && generation.capture_seq == pin.capture_seq
            && generation.revision_token.as_ref() == Some(revision),
        "actual generated index origin differs"
    );
    let digest = generation
        .native_content_digest
        .context("missing actual index digest")?;
    // Exactly once, only while this unique generation is unpublished.
    bind_generation(&ReadyEntry {
        pin: pin.clone(),
        index_file: generation.index_path.clone(),
    })
    .await?;
    verify_checked_actual_index_on(
        source_tx,
        &generation.index_path,
        pin,
        source,
        revision,
        &digest,
        generation.message_count,
    )
    .await?;
    // Transfer only a fully built compared artifact. A later owner/read
    // closure or durable publication failure does not adopt this artifact.
    unpublished.0 = None;
    Ok(ActualIndexGeneration {
        index_path: generation.index_path,
        native_content_digest: digest,
        message_count: generation.message_count,
        revision: revision.clone(),
    })
}

/// Read-only re-open and complete ordered compare with the current source
/// snapshot. No standalone index path or claimed digest qualifies a
/// generation without the controller's independently current owner.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn verify_checked_actual_index_on(
    source_tx: &turso::transaction::Transaction<'_>,
    index_path: &Path,
    pin: &ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
    expected_digest: &str,
    expected_count: usize,
) -> anyhow::Result<()> {
    open_checked_actual_index_on(
        source_tx,
        index_path,
        pin,
        source,
        revision,
        expected_digest,
        expected_count,
    )
    .await?;
    Ok(())
}

#[cfg(all(feature = "turso-origin-audit", unix))]
async fn open_checked_actual_index_on(
    source_tx: &turso::transaction::Transaction<'_>,
    index_path: &Path,
    pin: &ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
    expected_digest: &str,
    expected_count: usize,
) -> anyhow::Result<super::TursoSearchReadModel> {
    validate_pin(pin, &mut BTreeSet::new())?;
    ensure!(
        file(index_path)?.as_path() == index_path
            && !fs::symlink_metadata(index_path)?.file_type().is_symlink()
            && expected_digest.len() == 64
            && expected_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')),
        "actual index path or digest invalid"
    );
    let read = open_entry(ReadyEntry {
        pin: pin.clone(),
        index_file: index_path.to_owned(),
    })
    .await?;
    ensure!(
        read.verify_actual_index_on(source_tx, pin, source, revision, expected_digest)
            .await?
            == expected_count,
        "actual complete source/index count differs"
    );
    Ok(read)
}

/// Authored synthetic lexical proof only, not a search transport or generic
/// query surface. Complete pinned source comparison occurs on the SAME
/// opened read model; no hybrid, provider, stale fallback or model escape.
#[cfg(all(test, feature = "turso-origin-audit", unix))]
pub(crate) async fn search_checked_actual_index_on(
    source_tx: &turso::transaction::Transaction<'_>,
    index_path: &Path,
    pin: &ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
    expected_digest: &str,
    expected_count: usize,
    query: &str,
) -> anyhow::Result<Vec<i32>> {
    ensure!(
        matches!(query, "синтетический" | "синтетический архив" | "архив"),
        "actual lexical probe requires authored synthetic query"
    );
    let read = open_checked_actual_index_on(
        source_tx,
        index_path,
        pin,
        source,
        revision,
        expected_digest,
        expected_count,
    )
    .await?;
    let request = super::MessageSearchRequest {
        query: query.to_owned(),
        user_id: Some(7105),
        date_from: None,
        date_to: None,
        reply_to_message_id: None,
        is_automatic_forward: None,
        is_forwarded: None,
        has_reply: None,
        has_links: None,
        has_media: None,
        has_photo: None,
        has_video: None,
        has_document: None,
        has_audio: None,
        has_voice: None,
        has_sticker: None,
        has_animation: None,
        has_video_note: None,
        has_live_photo: None,
        match_mode: super::MessageMatch::WholeWord,
        sort: super::MessageSort::Oldest,
        limit: 20,
        offset: 0,
        include_forwards: false,
    };
    let page = read.search_messages(&request, None).await?;
    ensure!(
        !page.has_more
            && page.next_offset.is_none()
            && !page.scan_limit_reached
            && usize::try_from(page.total_count)? == page.messages.len()
            && page.messages.iter().all(|m| m.user_id == Some(7105)),
        "authored lexical probe requires one exact complete scoped page"
    );
    ensure!(
        read.verify_actual_index_on(source_tx, pin, source, revision, expected_digest)
            .await?
            == expected_count,
        "actual source/index changed during authored lexical probe"
    );
    Ok(page.messages.into_iter().map(|m| m.message_id).collect())
}

struct UnpublishedGeneration(Option<PathBuf>);
impl Drop for UnpublishedGeneration {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

pub async fn probe_manifest(path: &Path, instance: &str, chat_id: i64) -> anyhow::Result<i64> {
    let entry = load_for(path, instance, chat_id)?;
    probe(&entry).await?;
    Ok(entry.pin.capture_seq)
}
