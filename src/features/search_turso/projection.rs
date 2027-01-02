//! Offline, bounded bridge from an audited A shadow to a fresh C generation.
//! No application routing or automatic promotion. The caller must stop A's
//! writes and complete A's parity audit before invoking this local probe.

#[path = "gemma_vector.rs"]
mod gemma_vector;

#[cfg(test)]
#[path = "offline_projection_audit.rs"]
mod offline_projection_audit;
#[cfg(test)]
pub(crate) use offline_projection_audit::audit_selected_scope_projection;

#[cfg(test)]
#[path = "offline_index_capacity_audit.rs"]
mod offline_index_capacity_audit;
#[cfg(test)]
pub(crate) use offline_index_capacity_audit::{
    CapacityFtsMode, audit_private_index_capacity, audit_private_index_score_recheck,
};
#[cfg(test)]
#[path = "deferred_fts_synthetic.rs"]
mod deferred_fts_synthetic;

#[cfg(test)]
#[path = "semantic_numeric_audit.rs"]
mod semantic_numeric_audit;

#[cfg(test)]
#[path = "offline_semantic_norm_audit.rs"]
mod offline_semantic_norm_audit;
#[cfg(test)]
pub(crate) use offline_semantic_norm_audit::audit_selected_scope_norms;

#[cfg(test)]
#[path = "semantic_sorter_spill_audit.rs"]
mod semantic_sorter_spill_audit;

#[cfg(test)]
#[path = "offline_semantic_score_recheck.rs"]
mod offline_semantic_score_recheck;

#[cfg(test)]
#[path = "offline_semantic_exact_oracle.rs"]
mod offline_semantic_exact_oracle;

use super::{
    FtsBuildMode, IndexDoc, TursoSearchReadModel,
    metadata::{self, PublicFacts},
    native_revision::{RevisionGate, RevisionToken, SourceIdentity},
};
use anyhow::{Context, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use turso::{Builder, Connection, Row};

const BATCH_SIZE: usize = 256;

#[derive(Debug)]
pub struct ShadowGeneration {
    pub index_path: PathBuf,
    pub message_count: usize,
    pub snapshot_id: String,
    pub capture_seq: i64,
    pub native_content_digest: Option<String>,
    pub(super) revision_token: Option<RevisionToken>,
}

async fn meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query(
            "SELECT value FROM _turso_migration_meta WHERE key = ?1",
            (key,),
        )
        .await
        .context("read A shadow metadata")?;
    rows.next()
        .await?
        .with_context(|| format!("missing A metadata {key}"))?
        .get::<String>(0)
        .context("invalid A metadata")
}

fn id(value: i64) -> anyhow::Result<i32> {
    let value = i32::try_from(value).context("message ID outside i32")?;
    ensure!(value > 0, "nonpositive message ID");
    Ok(value)
}

fn timestamp(value: &str) -> anyhow::Result<String> {
    let stamp = DateTime::parse_from_rfc3339(&value.replacen(' ', "T", 1))
        .context("invalid imported timestamptz")?;
    // Canonical fixed-width fractions preserve chronological string ordering.
    Ok(stamp
        .with_timezone(&Utc)
        .to_rfc3339_opts(SecondsFormat::Nanos, true))
}

fn bool_fact(row: &Row, column: usize) -> anyhow::Result<bool> {
    match row.get::<i64>(column)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => bail!("invalid imported Boolean fact at field {column}"),
    }
}

fn author(row: &Row) -> anyhow::Result<String> {
    let first = row.get::<Option<String>>(11)?;
    let last = row.get::<Option<String>>(12)?;
    let name = [first.as_deref(), last.as_deref()]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    if !name.trim().is_empty() {
        Ok(name)
    } else {
        row.get::<Option<String>>(13)?
            .filter(|s| !s.trim().is_empty())
            .context("user profile has no supported display identity")
    }
}

fn convert(row: &Row, seq: i64) -> anyhow::Result<IndexDoc> {
    let chat_id = row.get::<i64>(0)?;
    ensure!(chat_id != 0, "zero Telegram chat ID");
    let user_id = row
        .get::<Option<i64>>(2)?
        .context("missing user author fact")?;
    ensure!(user_id > 0, "nonpositive Telegram user ID");
    ensure!(
        row.get::<Option<i64>>(9)?.is_none(),
        "sender_chat is not supported"
    );
    ensure!(
        row.get::<Option<i64>>(10)? == Some(user_id),
        "missing user profile"
    );
    let text = row
        .get::<Option<String>>(3)?
        .context("no text; caption/transcript projection is unsupported")?;
    ensure!(!text.trim().is_empty(), "blank message text is unsupported");
    let dated = |col| -> anyhow::Result<bool> {
        row.get::<Option<String>>(col)?
            .as_deref()
            .map(timestamp)
            .transpose()
            .map(|v| v.is_some())
    };
    Ok(IndexDoc {
        chat_id,
        message_id: id(row.get::<i64>(1)?)?,
        user_id: Some(user_id),
        author_name: author(row)?,
        text,
        created_at: timestamp(&row.get::<String>(4)?)?,
        reply_to_message_id: row.get::<Option<i64>>(5)?.map(id).transpose()?,
        source_seq: seq,
        embedding: Vec::new(),
        deleted: dated(6)?,
        spam_marked: dated(7)?,
        forwarded: bool_fact(row, 8)? | bool_fact(row, 14)?,
    })
}

/// Reviewed projection for the current text search contract. Its source must
/// contain the complete captured public-message columns and sent voice table;
/// missing fields are errors, never defaulted to false or absent.
fn convert_public(row: &Row, seq: i64) -> anyhow::Result<(IndexDoc, PublicFacts)> {
    let chat_id = row.get::<i64>(0)?;
    ensure!(chat_id != 0, "zero Telegram chat ID");
    let message_id = id(row.get::<i64>(1)?)?;
    let user_id = row.get::<Option<i64>>(2)?;
    let sender_chat = row.get::<Option<i64>>(9)?;
    ensure!(
        user_id.is_none_or(|id| id > 0) && sender_chat.is_none_or(|id| id != 0),
        "invalid Telegram author identity"
    );
    let created_at = timestamp(&row.get::<String>(4)?)?;
    let reply = row.get::<Option<i64>>(5)?.map(id).transpose()?;
    let dated = |col| -> anyhow::Result<bool> {
        row.get::<Option<String>>(col)?
            .as_deref()
            .map(timestamp)
            .transpose()
            .map(|value| value.is_some())
    };
    let deleted = dated(6)?;
    let spam = dated(7)?;
    let forwarded = bool_fact(row, 8)?;
    let automatic_forward = bool_fact(row, 14)?;
    let ordinary_author = user_id.is_some() || sender_chat.is_some();
    let visible = !deleted && !spam && (ordinary_author || forwarded || automatic_forward);
    // Do not copy deleted/spam/private source text or identifiers; retain only a
    // tombstone for reconciliation. Even visible rows with no text/transcript
    // are not search candidates (mirrors PG candidate existence predicate).
    let mut facts = PublicFacts::default();
    let mut author_name = "Неизвестный пользователь".to_owned();
    if visible {
        let username = row.get::<Option<String>>(13)?.filter(|s| !s.is_empty());
        let name = [
            row.get::<Option<String>>(11)?,
            row.get::<Option<String>>(12)?,
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
        if !name.is_empty() {
            author_name = name;
        } else if let Some(name) = &username {
            author_name = name.clone();
        }
        let original_text = row.get::<Option<String>>(3)?;
        let transcript = if ordinary_author {
            row.get::<Option<String>>(25)?
        } else {
            None
        };
        let raw = row.get::<Option<String>>(24)?;
        let (extra, forwarded_from) = metadata::derived_raw_facts(raw.as_deref())?;
        facts = PublicFacts {
            searchable: original_text.is_some() || transcript.is_some(),
            ordinary_author,
            forwarded,
            automatic_forward,
            has_links: bool_fact(row, 16)?,
            media: [
                bool_fact(row, 17)?,
                bool_fact(row, 18)?,
                bool_fact(row, 19)?,
                bool_fact(row, 20)?,
                bool_fact(row, 21)?,
                bool_fact(row, 22)?,
                bool_fact(row, 23)?,
                extra[0],
                extra[1],
            ],
            original_text,
            transcript,
            username,
            via_bot_id: row.get::<Option<i64>>(15)?,
            forwarded_from,
        };
    }
    let doc = IndexDoc {
        chat_id,
        message_id,
        user_id: if visible { user_id } else { None },
        author_name,
        text: facts.body(),
        created_at,
        reply_to_message_id: if visible { reply } else { None },
        source_seq: seq,
        embedding: Vec::new(),
        // Legacy readers must never expose forwarded or nonsearchable rows.
        deleted: deleted || !facts.searchable,
        spam_marked: spam,
        forwarded: forwarded || automatic_forward,
    };
    Ok((doc, facts))
}

/// The receipt is returned only after all facts validated and the isolated
/// generation closed. An error drops the unpublished private temp directory.
/// This gate intentionally does not activate or overwrite any previous index.
pub async fn build_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
) -> anyhow::Result<ShadowGeneration> {
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        None,
        false,
    )
    .await
}

/// Opt-in reviewed public metadata and sent-only transcript projection.
pub async fn build_public_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
) -> anyhow::Result<ShadowGeneration> {
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        None,
        true,
    )
    .await
}

/// Combined reviewed public metadata and ready Gemma2 vectors.
pub async fn build_public_gemma2_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
    expected_model: &str,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(
        !expected_model.trim().is_empty(),
        "expected Gemma2 model is required"
    );
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        Some(expected_model),
        true,
    )
    .await
}

/// Opt-in projection of ready 512D embeddings for one exact model.
/// Not-ready or missing embeddings remain lexical-only.
pub async fn build_gemma2_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
    expected_model: &str,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(
        !expected_model.trim().is_empty(),
        "expected Gemma2 model is required"
    );
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        Some(expected_model),
        false,
    )
    .await
}

/// One exact source projection SELECT for generation creation and bound
/// source verification. Never substitute a separately maintained query.
fn source_select(public_metadata: bool, expected_model: Option<&str>) -> (String, usize) {
    let mut columns = String::new();
    let mut join = String::new();
    if public_metadata {
        columns.push_str(", m.via_bot_id,m.has_links,m.has_photo,m.has_video,m.has_document,m.has_audio,m.has_voice,m.has_sticker,m.has_animation,m.raw_json,t.cleaned_text");
        join.push_str(" LEFT JOIN voice_transcription_jobs t ON t.chat_id=m.chat_id AND t.message_id=m.message_id AND t.status='sent'");
    }
    let vector_col = if public_metadata { 26 } else { 15 };
    if expected_model.is_some() {
        columns.push_str(", e.status, e.embedding, e.embedding_model");
        join.push_str(" LEFT JOIN telegram_message_embeddings_gemma2 e ON e.chat_id=m.chat_id AND e.message_id=m.message_id AND e.status='ready'");
    }
    let sql = format!(
        "SELECT m.chat_id, m.message_id, m.user_id, m.text, m.created_at,
           m.reply_to_message_id, m.deleted_by_bot_at, m.spam_marked_at, m.is_forwarded,
           m.sender_chat_id, p.telegram_user_id, p.first_name, p.last_name, p.username,
           m.is_automatic_forward {columns}
         FROM telegram_messages m LEFT JOIN telegram_user_profiles p
           ON p.telegram_user_id = m.user_id
         {join} WHERE m.chat_id=?1
         ORDER BY m.chat_id, m.message_id"
    );
    (sql, vector_col)
}

fn project_row(
    row: &Row,
    capture_seq: i64,
    public_metadata: bool,
    expected_model: Option<&str>,
    vector_col: usize,
) -> anyhow::Result<(IndexDoc, Option<PublicFacts>)> {
    let (mut doc, facts) = if public_metadata {
        let (doc, facts) =
            convert_public(row, capture_seq).context("invalid public Telegram message facts")?;
        (doc, Some(facts))
    } else {
        (
            convert(row, capture_seq).context("invalid or unsupported Telegram message facts")?,
            None,
        )
    };
    let vector_eligible = !public_metadata
        || facts
            .as_ref()
            .is_some_and(|facts| facts.searchable && facts.original_text.is_some());
    if vector_eligible
        && let Some(model) = expected_model
        && row.get::<Option<String>>(vector_col)?.is_some()
    {
        let text = row
            .get::<Option<String>>(vector_col + 1)?
            .context("ready Gemma2 without vector")?;
        let row_model = row
            .get::<Option<String>>(vector_col + 2)?
            .context("ready Gemma2 without model")?;
        doc.embedding =
            gemma_vector::project_gemma2(&text, &row_model, model).map_err(anyhow::Error::msg)?;
    }
    Ok((doc, facts))
}

async fn build_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
    expected_model: Option<&str>,
    public_metadata: bool,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(scope_chat_id != 0, "zero scope");
    ensure!(audited_capture_seq >= 0, "negative capture sequence");
    ensure!(!audited_snapshot_id.is_empty(), "empty snapshot identity");
    let source = Builder::new_local(shadow)
        .read_only(true)
        .build()
        .await
        .context("open existing A shadow read-only")?;
    let conn = source.connect()?;
    build_from_connection(
        &conn,
        ProjectionBuild {
            output_parent,
            scope_chat_id,
            expected_model,
            public_metadata,
            native_digest: false,
        },
        ProjectionOrigin {
            snapshot_id: audited_snapshot_id,
            capture_seq: audited_capture_seq,
            revision_gate: None,
            origin: &SourceIdentity::Imported,
        },
    )
    .await
}

/// A native refresh never reopens an archive path. The exact runtime
/// Database object supplies one coherent read transaction. No writes or
/// watermark changes are made to that archive.
pub(super) async fn build_native_generation(
    native: &turso::Database,
    output_parent: &Path,
    pin: &super::readiness::ShadowPin,
    revision_gate: Option<&RevisionGate>,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(
        pin.public_metadata && pin.pg_lexical_profile.is_some(),
        "native generation requires verified public/locale pin"
    );
    let conn = if let Some(gate) = revision_gate {
        ensure!(
            gate.matches_source(&pin.snapshot_id, pin.capture_seq)
                && gate.source().matches_scope(pin.scope_chat_id),
            "revision publisher source pin mismatch"
        );
        gate.connect()?
    } else {
        native.connect()?
    };
    build_from_connection(
        &conn,
        ProjectionBuild {
            output_parent,
            scope_chat_id: pin.scope_chat_id,
            expected_model: pin.gemma2_model.as_deref(),
            public_metadata: true,
            native_digest: true,
        },
        ProjectionOrigin {
            snapshot_id: &pin.snapshot_id,
            capture_seq: pin.capture_seq,
            revision_gate,
            origin: revision_gate
                .map(RevisionGate::source)
                .unwrap_or(&SourceIdentity::Imported),
        },
    )
    .await
}

#[cfg(all(test, feature = "turso-ops"))]
pub(super) async fn build_projected_baseline(
    proof: &crate::db::native_stage::AuditedProjectionProof,
    output_parent: &Path,
    pin: &super::readiness::ShadowPin,
) -> anyhow::Result<ShadowGeneration> {
    proof.validate_initial().await?;
    ensure!(
        proof.scope() == pin.scope_chat_id && proof.matches(&pin.snapshot_id, pin.capture_seq),
        "audited projection pin mismatch"
    );
    let native = proof.database();
    let conn = native.connect()?;
    build_from_connection(
        &conn,
        ProjectionBuild {
            output_parent,
            scope_chat_id: pin.scope_chat_id,
            expected_model: pin.gemma2_model.as_deref(),
            public_metadata: true,
            native_digest: true,
        },
        ProjectionOrigin {
            snapshot_id: &pin.snapshot_id,
            capture_seq: pin.capture_seq,
            revision_gate: None,
            origin: &SourceIdentity::AuditedProjection(proof.clone()),
        },
    )
    .await
}

#[derive(Clone, Copy)]
struct ProjectionBuild<'a> {
    output_parent: &'a Path,
    scope_chat_id: i64,
    expected_model: Option<&'a str>,
    public_metadata: bool,
    native_digest: bool,
}

#[derive(Clone, Copy)]
struct ProjectionOrigin<'a> {
    snapshot_id: &'a str,
    capture_seq: i64,
    revision_gate: Option<&'a RevisionGate>,
    origin: &'a SourceIdentity,
}

async fn build_from_connection(
    conn: &Connection,
    build: ProjectionBuild<'_>,
    source: ProjectionOrigin<'_>,
) -> anyhow::Result<ShadowGeneration> {
    // All source rows and metadata share the same source snapshot. Source
    // may advance while a native generation builds; each read and publish
    // revalidates the resulting generation before use.
    conn.execute("BEGIN", ()).await?;
    let result = build_snapshot(conn, build, source).await;
    let finish = conn
        .execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
        .await;
    let generation = result?;
    if let Err(error) = finish {
        // Only our unpublished generation path, created by tempfile below.
        if let Some(dir) = generation.index_path.parent() {
            let _ = std::fs::remove_dir_all(dir);
        }
        return Err(error.into());
    }
    Ok(generation)
}

async fn build_snapshot(
    conn: &Connection,
    build: ProjectionBuild<'_>,
    source: ProjectionOrigin<'_>,
) -> anyhow::Result<ShadowGeneration> {
    build_snapshot_with_fts(conn, build, source, FtsBuildMode::DeferredFresh).await
}

async fn build_snapshot_with_fts(
    conn: &Connection,
    build: ProjectionBuild<'_>,
    source: ProjectionOrigin<'_>,
    fts_mode: FtsBuildMode,
) -> anyhow::Result<ShadowGeneration> {
    let ProjectionOrigin {
        snapshot_id: audited_snapshot_id,
        capture_seq: audited_capture_seq,
        revision_gate,
        origin,
    } = source;
    let scope_chat_id = build.scope_chat_id;
    let (snapshot_id, capture_seq) = if origin.receipt_sha256().is_some() {
        ensure!(
            origin.matches_scope(scope_chat_id),
            "audited projection scope mismatch"
        );
        origin
            .verify(conn, audited_snapshot_id, audited_capture_seq)
            .await?;
        (audited_snapshot_id.to_owned(), audited_capture_seq)
    } else {
        // Original full-import proof remains unchanged.
        let snapshot_id = meta(conn, "snapshot_id").await?;
        let capture_seq: i64 = meta(conn, "last_change_seq").await?.parse()?;
        ensure!(
            snapshot_id == audited_snapshot_id && capture_seq == audited_capture_seq,
            "A shadow differs from the audited snapshot id or capture sequence"
        );
        (snapshot_id, capture_seq)
    };
    // Bound revision observed from the exact same source transaction as
    // every row of the native public projection.
    let revision_token = if let Some(gate) = revision_gate {
        Some(gate.in_snapshot(conn).await?)
    } else {
        None
    };
    build_verified_snapshot(
        conn,
        build,
        snapshot_id,
        capture_seq,
        revision_token,
        fts_mode,
    )
    .await
}

/// The actual controller must already own the exclusive current read and
/// independently check its exact owner/cursor/personal/terminal snapshot
/// before and after this held transaction. This helper returns no gate,
/// native handle, or Ready state.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(super) async fn verify_actual_index_source_on(
    conn: &Connection,
    pin: &super::readiness::ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
) -> anyhow::Result<()> {
    let (scope, lexical, binding) = source.personal_context();
    let pin_lexical = pin
        .pg_lexical_profile
        .as_ref()
        .context("actual index requires retained lexical profile")?
        .verify()?
        .lexical();
    ensure!(
        pin.public_metadata
            && pin.scope_chat_id == scope
            && source.matches_origin(&pin.snapshot_id, pin.capture_seq)
            && pin.gemma2_model.as_deref()
                == Some(crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID)
            && pin_lexical.recorded_collation_version() == lexical.recorded_collation_version()
            && revision.matches_actual_full66_origin(
                source.revision_epoch(),
                source.snapshot(),
                source.capture(),
                source.program_sha256()
            ),
        "actual index retained source/profile/revision differs"
    );
    ensure!(
        meta(conn, "snapshot_id").await? == pin.snapshot_id
            && meta(conn, "last_change_seq").await?.parse::<i64>()? == pin.capture_seq,
        "actual index source snapshot/capture differs"
    );
    source.verify_cold_schema_on(conn).await?;
    crate::db::personal_words::require_actual_shared_personal_epoch(conn, scope, binding).await?;
    super::native_revision::verify_actual_mock_committed_revision_on(conn, revision).await
}

/// Only the checked actual source-bound read may use this new held entry.
/// Persist the exact independently expected revision in the same generation
/// build as its complete ordered content digest; never post-label a prior
/// offline index or manufacture a mutable RevisionGate.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(super) async fn build_actual_index_on(
    conn: &Connection,
    output_parent: &Path,
    pin: &super::readiness::ShadowPin,
    source: &crate::db::ActualFull66RevisionSource,
    revision: &RevisionToken,
) -> anyhow::Result<ShadowGeneration> {
    verify_actual_index_source_on(conn, pin, source, revision).await?;
    build_verified_snapshot(
        conn,
        ProjectionBuild {
            output_parent,
            scope_chat_id: pin.scope_chat_id,
            expected_model: pin.gemma2_model.as_deref(),
            public_metadata: true,
            native_digest: true,
        },
        pin.snapshot_id.clone(),
        pin.capture_seq,
        Some(revision.clone()),
        FtsBuildMode::DeferredFresh,
    )
    .await
}

/// Existing complete snapshot projection kernel. The caller has verified
/// origin and, when selected, obtained the revision from this same held
/// snapshot. No changes to the existing document/digest/FTS program.
async fn build_verified_snapshot(
    conn: &Connection,
    build: ProjectionBuild<'_>,
    snapshot_id: String,
    capture_seq: i64,
    revision_token: Option<RevisionToken>,
    fts_mode: FtsBuildMode,
) -> anyhow::Result<ShadowGeneration> {
    let ProjectionBuild {
        output_parent,
        scope_chat_id,
        expected_model,
        public_metadata,
        native_digest,
    } = build;
    let mut digest = native_digest
        .then(|| ContentDigest::new(&snapshot_id, capture_seq, scope_chat_id, expected_model))
        .transpose()?;
    let (sql, vector_col) = source_select(public_metadata, expected_model);
    let mut rows = conn
        .query(&sql, (scope_chat_id,))
        .await
        .context("missing expected Telegram message/profile/vector columns")?;
    let staged = tempfile::Builder::new()
        .prefix("shadow-search-")
        .tempdir_in(output_parent)?;
    let path = staged.path().join("search.db");
    let model = TursoSearchReadModel::open_with_fts(
        path.to_str().context("non-UTF8 generation path")?,
        scope_chat_id,
        fts_mode,
    )
    .await?;
    let mut docs = Vec::with_capacity(BATCH_SIZE);
    let mut public = Vec::with_capacity(BATCH_SIZE);
    let mut message_count = 0usize;
    let mut previous_key = None;
    while let Some(row) = rows.next().await? {
        let (doc, facts) = project_row(
            &row,
            capture_seq,
            public_metadata,
            expected_model,
            vector_col,
        )?;
        if let Some(facts) = facts {
            if let Some(digest) = digest.as_mut() {
                digest.row(&doc, &facts)?;
            }
            public.push(facts);
        }
        let key = (doc.chat_id, doc.message_id);
        ensure!(
            previous_key.is_none_or(|previous| previous < key),
            "non-increasing Telegram message key"
        );
        previous_key = Some(key);
        ensure!(doc.chat_id == scope_chat_id, "out-of-scope projection row");
        docs.push(doc);
        if docs.len() == BATCH_SIZE {
            insert_batch(&model, &docs, &public, public_metadata).await?;
            message_count = message_count
                .checked_add(docs.len())
                .context("projection count overflow")?;
            docs.clear();
            public.clear();
        }
    }
    if !docs.is_empty() {
        insert_batch(&model, &docs, &public, public_metadata).await?;
        message_count = message_count
            .checked_add(docs.len())
            .context("projection count overflow")?;
    }
    drop(rows);
    if !matches!(fts_mode, FtsBuildMode::Eager) {
        // Exact same DDL, once, only on the newly-created unpublished
        // directory. All typed docs/facts and watermark batches committed.
        // On any refusal, the TempDir still owns every generated artifact.
        let mut existing = model
            .conn
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='docs_ru_fts'",
                (),
            )
            .await?;
        ensure!(
            existing
                .next()
                .await?
                .context("missing FTS absence count")?
                .get::<i64>(0)?
                == 0,
            "FTS was unexpectedly present during deferred load"
        );
        drop(existing);
        #[cfg(test)]
        if matches!(fts_mode, FtsBuildMode::DeferredFreshAbortAfterDocs) {
            bail!("synthetic abort after docs before FTS");
        }
        model
            .conn
            .execute(super::FTS_SCHEMA, ())
            .await
            .context("deferred native ru_stem index failed")?;
    }
    // Generation identity is separate from index_batch's document high-water
    // (e.g. empty generations still have an A capture sequence).
    for (key, value) in [
        ("offline_snapshot_id", snapshot_id.clone()),
        ("offline_capture_seq", capture_seq.to_string()),
    ] {
        model
            .conn
            .execute("INSERT INTO meta(key, value) VALUES(?1, ?2)", (key, value))
            .await?;
    }
    if public_metadata {
        model
            .conn
            .execute(
                "INSERT INTO meta(key,value) VALUES (?1,'1')",
                (metadata::CAPABILITY,),
            )
            .await?;
        metadata::verify(&model.conn, scope_chat_id, true).await?;
    }
    if let Some(embedding_model) = expected_model {
        model
            .conn
            .execute(
                "INSERT INTO meta(key,value) VALUES ('offline_gemma2_model',?1)",
                (embedding_model,),
            )
            .await?;
    }
    let native_content_digest = digest.map(ContentDigest::finish);
    if let Some(content_digest) = &native_content_digest {
        model
            .conn
            .execute(
                "INSERT INTO meta(key,value) VALUES (?1,?2)",
                (NATIVE_CONTENT_DIGEST, content_digest.as_str()),
            )
            .await?;
    }
    if let Some(token) = &revision_token {
        model
            .conn
            .execute(
                "INSERT INTO meta(key,value) VALUES (?1,?2)",
                (NATIVE_REVISION_TOKEN, serde_json::to_string(token)?),
            )
            .await?;
    }
    drop(model);
    let index_path = staged.keep().join("search.db");
    Ok(ShadowGeneration {
        index_path,
        message_count,
        snapshot_id,
        capture_seq,
        native_content_digest,
        revision_token,
    })
}

/// The staged file is unpublished until every batch and metadata commit.
/// Each transaction limits engine write/cache pressure; on any failed batch
/// the generation is discarded by its private temp directory owner.
async fn insert_batch(
    model: &TursoSearchReadModel,
    docs: &[IndexDoc],
    public: &[PublicFacts],
    public_metadata: bool,
) -> anyhow::Result<()> {
    ensure!(
        !public_metadata || docs.len() == public.len(),
        "incomplete typed public facts batch"
    );
    model.conn.execute("BEGIN IMMEDIATE", ()).await?;
    let progress = model.index_batch(docs, BATCH_SIZE).await?;
    ensure!(
        progress.remaining == 0 && progress.applied == docs.len(),
        "projection incomplete"
    );
    if public_metadata {
        for (doc, facts) in docs.iter().zip(public) {
            facts
                .insert(&model.conn, &doc.logical_key(), doc.source_seq)
                .await?;
        }
    }
    model.conn.execute("COMMIT", ()).await?;
    Ok(())
}

pub(super) const NATIVE_CONTENT_DIGEST: &str = "offline_native_content_digest_v1";

struct ContentDigest(Sha256);
impl ContentDigest {
    fn new(snapshot: &str, capture: i64, scope: i64, model: Option<&str>) -> anyhow::Result<Self> {
        let mut digest = Self(Sha256::new());
        digest.part(b"anatase-native-public-search-generation-v1")?;
        digest.part(&serde_json::to_vec(&(snapshot, capture, scope, model))?)?;
        Ok(digest)
    }
    fn part(&mut self, data: &[u8]) -> anyhow::Result<()> {
        self.0.update(u64::try_from(data.len())?.to_le_bytes());
        self.0.update(data);
        Ok(())
    }
    fn row(&mut self, doc: &IndexDoc, facts: &PublicFacts) -> anyhow::Result<()> {
        self.part(&serde_json::to_vec(&(
            doc.chat_id,
            doc.message_id,
            doc.user_id,
            &doc.author_name,
            &doc.text,
            super::fold_text(&doc.text),
            &doc.created_at,
            doc.reply_to_message_id,
            doc.source_seq,
            doc.deleted || doc.spam_marked || doc.forwarded,
            facts,
        ))?)?;
        self.part(&super::embedding_blob(&doc.embedding))
    }
    fn finish(self) -> String {
        self.0
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
}

pub(super) async fn stored_native_digest(conn: &Connection) -> anyhow::Result<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT value FROM meta WHERE key=?1",
            (NATIVE_CONTENT_DIGEST,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let digest: String = row.get(0)?;
    ensure!(
        digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid native content digest"
    );
    Ok(Some(digest))
}

pub(super) const NATIVE_REVISION_TOKEN: &str = "offline_native_revision_token_v1";
pub(super) async fn stored_native_revision(
    conn: &Connection,
) -> anyhow::Result<Option<RevisionToken>> {
    let mut rows = conn
        .query(
            "SELECT value FROM meta WHERE key=?1",
            (NATIVE_REVISION_TOKEN,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let token: RevisionToken = serde_json::from_str(&row.get::<String>(0)?)
        .context("invalid indexed native revision token")?;
    ensure!(
        rows.next().await?.is_none(),
        "duplicate indexed native revision token"
    );
    Ok(Some(token))
}

impl TursoSearchReadModel {
    /// Staged freshness gate for a selected runtime's same native Database
    /// handle before each lexical tool read. The index must be immutable and
    /// opened via a verified public/locale manifest. Import capture metadata
    /// alone is insufficient: native writers may change facts without
    /// advancing the original PG capture watermark.
    ///
    /// The successful check is linearized at the source read transaction's
    /// snapshot. A concurrent later archive commit may make the generation
    /// obsolete for the next operation; the next read must verify again.
    /// No fallback, external I/O, raw content logging or writes.
    pub(crate) async fn verify_native_source(
        &self,
        native: &turso::Database,
    ) -> anyhow::Result<()> {
        let source = native.connect()?;
        self.verify_source_connection(&source, None, &SourceIdentity::Imported)
            .await
    }

    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn verify_projected_source(
        &self,
        proof: &crate::db::native_stage::AuditedProjectionProof,
    ) -> anyhow::Result<()> {
        let native = proof.database();
        let source = native.connect()?;
        self.verify_source_connection(
            &source,
            None,
            &SourceIdentity::AuditedProjection(proof.clone()),
        )
        .await
    }

    /// Initial/publish/restart exact content proof at a bound revision. Only
    /// after this succeeds may the revision-aware reader use a cheap
    /// constant-size token gate for subsequent immutable index reads.
    pub(super) async fn verify_revision_source(
        &self,
        gate: &RevisionGate,
        expected: &RevisionToken,
    ) -> anyhow::Result<()> {
        let source = gate.connect()?;
        self.verify_source_connection(&source, Some((gate, expected)), gate.source())
            .await
    }

    async fn verify_source_connection(
        &self,
        source: &Connection,
        revision: Option<(&RevisionGate, &RevisionToken)>,
        origin: &SourceIdentity,
    ) -> anyhow::Result<()> {
        let (snapshot_id, capture_seq, expected_digest) = self.source_comparison_pin().await?;

        source.execute("BEGIN", ()).await?;
        let result = async {
            if let Some((gate, expected)) = revision {
                ensure!(
                    &gate.in_snapshot(source).await? == expected,
                    "native search revision changed before exact content verification"
                );
            }
            if origin.receipt_sha256().is_some() {
                ensure!(
                    origin.matches_scope(self.scope_chat_id),
                    "audited projection scope mismatch"
                );
                origin.verify(source, &snapshot_id, capture_seq).await?;
            } else {
                ensure!(
                    meta(source, "snapshot_id").await? == snapshot_id
                        && meta(source, "last_change_seq").await?.parse::<i64>()? == capture_seq,
                    "native search source snapshot/capture mismatch"
                );
            }
            self.verify_projected_rows_on(source, &snapshot_id, capture_seq, &expected_digest)
                .await?;
            if let Some((gate, expected)) = revision {
                ensure!(
                    &gate.in_snapshot(source).await? == expected,
                    "native search revision changed during exact content verification"
                );
            }
            anyhow::Ok(())
        }
        .await;
        let finish = source
            .execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
            .await;
        result?;
        finish?;
        Ok(())
    }

    async fn source_comparison_pin(&self) -> anyhow::Result<(String, i64, Option<String>)> {
        ensure!(
            self.public_metadata && self.exact_locale_verified(),
            "native search requires public and verified lexical generation"
        );
        let snapshot_id = super::readiness::meta(&self.conn, "offline_snapshot_id").await?;
        let capture_seq: i64 = super::readiness::meta(&self.conn, "offline_capture_seq")
            .await?
            .parse()?;
        ensure!(
            super::readiness::meta(&self.conn, "offline_scope_id")
                .await?
                .parse::<i64>()?
                == self.scope_chat_id,
            "native search generation scope mismatch"
        );
        metadata::verify(&self.conn, self.scope_chat_id, true).await?;
        let expected_digest = stored_native_digest(&self.conn).await?;

        Ok((snapshot_id, capture_seq, expected_digest))
    }

    /// The one original ordered, unfiltered index comparison: a foreign or
    /// missing row, same-count replacement, malformed materialization or
    /// digest mismatch fails. Caller owns the complete read transaction.
    async fn verify_projected_rows_on(
        &self,
        source: &Connection,
        snapshot_id: &str,
        capture_seq: i64,
        expected_digest: &Option<String>,
    ) -> anyhow::Result<usize> {
        let mut digest = expected_digest
            .as_ref()
            .map(|_| {
                ContentDigest::new(
                    snapshot_id,
                    capture_seq,
                    self.scope_chat_id,
                    self.gemma2_model.as_deref(),
                )
            })
            .transpose()?;
        let (sql, vector_col) = source_select(true, self.gemma2_model.as_deref());
        let mut source_rows = source.query(&sql, (self.scope_chat_id,)).await?;
        // No scope-filtered index query here: a foreign row is an error,
        // never ignored. Exact ordered comparison also detects additions and
        // physical removals, including same-count replacements.
        let mut index_rows = self.conn.query(
            "SELECT logical_key,chat_id,message_id,user_id,author_name,text,folded_text,created_at,reply_to,source_seq,embedding,deleted,public_source_seq,public_searchable,public_ordinary_author,public_is_forwarded,public_is_automatic_forward,public_facts FROM docs ORDER BY chat_id,message_id",
            ()
        ).await?;
        let mut previous_key = None;
        let mut count = 0usize;
        loop {
            let (row, index_row) = match (source_rows.next().await?, index_rows.next().await?) {
                (Some(row), Some(index_row)) => (row, index_row),
                (None, None) => break,
                _ => bail!("native search source/index row count mismatch"),
            };
            let (doc, facts) = project_row(
                &row,
                capture_seq,
                true,
                self.gemma2_model.as_deref(),
                vector_col,
            )?;
            let facts = facts.context("missing reviewed source facts")?;
            let key = (doc.chat_id, doc.message_id);
            ensure!(
                doc.chat_id == self.scope_chat_id
                    && previous_key.is_none_or(|previous| previous < key),
                "native search source projection key mismatch"
            );
            previous_key = Some(key);
            compare_index_row(&index_row, &doc, &facts)?;
            count = count
                .checked_add(1)
                .context("index comparison count overflow")?;
            if let Some(digest) = digest.as_mut() {
                digest.row(&doc, &facts)?;
            }
        }
        ensure!(
            digest.map(ContentDigest::finish).as_deref() == expected_digest.as_deref(),
            "native content digest mismatch"
        );
        drop(source_rows);
        drop(index_rows);

        Ok(count)
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(super) async fn verify_actual_index_on(
        &self,
        conn: &Connection,
        pin: &super::readiness::ShadowPin,
        source: &crate::db::ActualFull66RevisionSource,
        revision: &RevisionToken,
        expected_digest: &str,
    ) -> anyhow::Result<usize> {
        let (snapshot, capture, digest) = self.source_comparison_pin().await?;
        ensure!(
            snapshot == pin.snapshot_id
                && capture == pin.capture_seq
                && self.scope_chat_id == pin.scope_chat_id
                && digest.as_deref() == Some(expected_digest)
                && stored_native_revision(&self.conn).await?.as_ref() == Some(revision),
            "actual index receipt/source/revision differs"
        );
        verify_actual_index_source_on(conn, pin, source, revision).await?;
        let count = self
            .verify_projected_rows_on(conn, &snapshot, capture, &digest)
            .await?;
        verify_actual_index_source_on(conn, pin, source, revision).await?;
        Ok(count)
    }

    /// Safe staged handler entry: callers cannot accidentally skip freshness
    /// verification when selecting the native lexical generation. Scope is
    /// already bound by open_native_manifest; authorization remains outside
    /// this storage boundary. Hybrid remains unavailable, never substituted.
    pub(crate) async fn search_native_messages(
        &self,
        native: &turso::Database,
        request: &super::MessageSearchRequest,
    ) -> anyhow::Result<super::MessageSearchPage> {
        ensure!(
            request.match_mode != super::MessageMatch::Hybrid,
            "native hybrid ranking is not verified"
        );
        self.verify_native_source(native).await?;
        self.search_messages(request, None).await
    }
}

fn compare_index_row(row: &Row, doc: &IndexDoc, facts: &PublicFacts) -> anyhow::Result<()> {
    let deleted = i64::from(doc.deleted || doc.spam_marked || doc.forwarded);
    let embedding = super::embedding_blob(&doc.embedding);
    let projected_facts: PublicFacts =
        serde_json::from_str(&row.get::<String>(17)?).context("invalid reviewed indexed facts")?;
    ensure!(
        row.get::<String>(0)? == doc.logical_key()
            && row.get::<i64>(1)? == doc.chat_id
            && row.get::<i64>(2)? == i64::from(doc.message_id)
            && row.get::<Option<i64>>(3)? == doc.user_id
            && row.get::<String>(4)? == doc.author_name
            && row.get::<String>(5)? == doc.text
            && row.get::<String>(6)? == super::fold_text(&doc.text)
            && row.get::<String>(7)? == doc.created_at
            && row.get::<Option<i64>>(8)? == doc.reply_to_message_id.map(i64::from)
            && row.get::<i64>(9)? == doc.source_seq
            && matches!(row.get_value(10)?, turso::Value::Blob(actual) if actual == embedding)
            && row.get::<i64>(11)? == deleted
            && row.get::<i64>(12)? == doc.source_seq
            && bool_fact(row, 13)? == facts.searchable
            && bool_fact(row, 14)? == facts.ordinary_author
            && bool_fact(row, 15)? == facts.forwarded
            && bool_fact(row, 16)? == facts.automatic_forward
            && projected_facts == *facts,
        "native search generation is stale or does not match reviewed source facts"
    );
    Ok(())
}
