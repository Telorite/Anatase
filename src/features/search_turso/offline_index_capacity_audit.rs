//! Test-only measurement: materialize the existing imported source index in
//! a disposable owner-private directory adjacent to the pinned source file.
//! Never create a ReadyEntry/manifest, bind a generation, publish or serve it.
use super::{
    FtsBuildMode, SourceIdentity, build_snapshot_with_fts,
    offline_projection_audit::audit_selected_scope_projection,
    offline_semantic_exact_oracle::exact_oracle,
    offline_semantic_score_recheck::{ScoreRecheckSummary, recheck_overlap},
};
use crate::features::{
    chat_read_api::{
        service::{PreparedSemantic, search_messages_prepared},
        types::{MessageMatch, MessageSearchRequest, MessageSort},
    },
    memory::embedding::EMBEDDINGGEMMA2_MODEL_ID,
    search_turso::{
        LexicalMode, TursoSearchReadModel, compare, embedding_from_blob, metadata, readiness,
    },
};
use anyhow::{Context, ensure};
use sqlx::PgPool;
use std::{collections::BTreeSet, fs, path::Path, time::Instant};
use turso::{Builder, Connection, Value};

#[derive(Debug, Default, PartialEq, Eq)]
struct DirectoryBytes {
    files: usize,
    logical_bytes: u64,
    stat_allocated_bytes: u64,
}

fn directory_bytes(path: &Path) -> anyhow::Result<DirectoryBytes> {
    use std::os::unix::fs::MetadataExt;
    let mut total = DirectoryBytes::default();
    for child in fs::read_dir(path)? {
        let child = child?;
        let info = fs::symlink_metadata(child.path())?;
        let other = if info.file_type().is_dir() {
            directory_bytes(&child.path())?
        } else {
            ensure!(info.file_type().is_file(), "unexpected index artifact type");
            DirectoryBytes {
                files: 1,
                logical_bytes: info.len(),
                stat_allocated_bytes: info
                    .blocks()
                    .checked_mul(512)
                    .context("index block count overflow")?,
            }
        };
        total.files = total
            .files
            .checked_add(other.files)
            .context("index file count overflow")?;
        total.logical_bytes = total
            .logical_bytes
            .checked_add(other.logical_bytes)
            .context("index byte count overflow")?;
        total.stat_allocated_bytes = total
            .stat_allocated_bytes
            .checked_add(other.stat_allocated_bytes)
            .context("index allocated byte count overflow")?;
    }
    Ok(total)
}

fn private_output(source: &Path, output: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let parent = source.parent().context("missing pinned source parent")?;
    ensure!(
        source.is_absolute()
            && source.canonicalize()? == source
            && output.is_absolute()
            && output.canonicalize()? == output
            && output.parent() == Some(parent),
        "index output must be a canonical sibling of pinned source"
    );
    let source_info = fs::symlink_metadata(source)?;
    let parent_info = fs::symlink_metadata(parent)?;
    let output_info = fs::symlink_metadata(output)?;
    ensure!(
        source_info.file_type().is_file()
            && parent_info.file_type().is_dir()
            && output_info.file_type().is_dir()
            && source_info.uid() == parent_info.uid()
            && output_info.uid() == parent_info.uid()
            && source_info.dev() == parent_info.dev()
            && output_info.dev() == parent_info.dev()
            && source_info.mode() & 0o077 == 0
            && parent_info.mode() & 0o077 == 0
            && output_info.mode() & 0o077 == 0
            && fs::read_dir(output)?.next().is_none(),
        "index output must be empty, owner-private, same pinned filesystem"
    );
    Ok(())
}

#[derive(Debug, Default)]
pub(super) struct SemanticProxyAggregate {
    probes: usize,
    pg_candidates: usize,
    native_candidates: usize,
    overlapping_candidates: usize,
    exact_order_probes: usize,
    minimum_recall_against_pg: Option<f64>,
    maximum_score_delta: Option<f64>,
    pg_query_ms: u128,
    native_compare_ms: u128,
}

/// Only the two qualified fresh-generation sequences are selectable.
/// The synthetic failure injection variant is not exposed here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CapacityFtsMode {
    Eager,
    Deferred,
}

impl CapacityFtsMode {
    pub(crate) fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "eager" => Ok(Self::Eager),
            "deferred" => Ok(Self::Deferred),
            _ => anyhow::bail!("explicit eager or deferred capacity mode required"),
        }
    }

    fn builder_mode(self) -> FtsBuildMode {
        match self {
            Self::Eager => FtsBuildMode::Eager,
            Self::Deferred => FtsBuildMode::DeferredFresh,
        }
    }
}

#[derive(Debug)]
pub(crate) struct CapacityAggregate {
    pub(super) fts_mode: CapacityFtsMode,
    pub(super) documents: usize,
    pub(super) vectors_512: usize,
    source_projection_ms: u128,
    build_ms: u128,
    read_only_verification_ms: u128,
    bytes_after_build: DirectoryBytes,
    bytes_after_reads: DirectoryBytes,
    pub(super) semantic_document_vector_proxy: Option<SemanticProxyAggregate>,
    pub(super) semantic_proxy_attempted: bool,
    pub(super) semantic_proxy_failed: bool,
    semantic_score_recheck: Option<ScoreRecheckSummary>,
}

impl CapacityAggregate {
    /// Explicit aggregate logging, no path or row fields by construction.
    pub(crate) fn report(&self) {
        println!(
            "offline_search_index_capacity_summary fts_mode={:?} documents={} vectors_512={} source_projection_ms={} build_ms={} read_only_verification_ms={} bytes_after_build={:?} bytes_after_reads={:?} semantic_document_vector_proxy={:?} semantic_proxy_attempted={} semantic_proxy_failed={} runtime_admission=false writable_source=false published=false selected_scope_read_qualified=false",
            self.fts_mode,
            self.documents,
            self.vectors_512,
            self.source_projection_ms,
            self.build_ms,
            self.read_only_verification_ms,
            self.bytes_after_build,
            self.bytes_after_reads,
            self.semantic_document_vector_proxy,
            self.semantic_proxy_attempted,
            self.semantic_proxy_failed,
        );
        if let Some(recheck) = &self.semantic_score_recheck {
            println!(
                "offline_search_semantic_score_recheck_summary {recheck:?} runtime_admission=false writable_source=false published=false selected_scope_read_qualified=false"
            );
        }
    }

    pub(super) fn final_logical_bytes(&self) -> u64 {
        self.bytes_after_reads.logical_bytes
    }
}

fn proxy_request(include_forwards: bool) -> MessageSearchRequest {
    // No actual user text is queried or emitted. The held vector is a document
    // embedding, not a query-prefix/provider result, and this is not a
    // representation of Hybrid ranking quality or human relevance.
    MessageSearchRequest {
        query: "anataseofflinecapacityvectorprobe".into(),
        user_id: None,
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
        match_mode: MessageMatch::Hybrid,
        sort: MessageSort::Relevance,
        limit: 20,
        offset: 0,
        include_forwards,
    }
}

async fn semantic_proxy(
    pool: &PgPool,
    model: &TursoSearchReadModel,
    source: &Connection,
    recheck: bool,
) -> anyhow::Result<(SemanticProxyAggregate, Option<ScoreRecheckSummary>)> {
    let scope = model.scope_chat_id;
    // Deterministic positions in eligible ordinary non-forward documents.
    // These are only provider-free regression probes, not a corpus sample
    // offered as a quality evaluation. No document text, ID or vector leaves
    // this local test.
    let mut count=model.conn.query("SELECT count(*) FROM docs WHERE chat_id=?1 AND length(embedding)=2048 AND public_searchable=1 AND public_ordinary_author=1 AND public_is_forwarded=0 AND public_is_automatic_forward=0",(scope,)).await?;
    let n = count
        .next()
        .await?
        .context("missing eligible proxy count")?
        .get::<i64>(0)?;
    drop(count);
    let count = n;
    ensure!(count > 0, "no eligible document vector proxy");
    let offsets = BTreeSet::from([0, count / 2, count - 1]);
    let mut result = SemanticProxyAggregate::default();
    let mut score_recheck = recheck.then(ScoreRecheckSummary::default);
    // Extra explicit acknowledgment for a private read-only exact PG oracle;
    // ordinary capacity and score-only diagnostics do not run it.
    let exact = if recheck {
        match std::env::var("ANATASE_OFFLINE_SEARCH_EXACT_PG_ACK") {
            Ok(value) => {
                ensure!(
                    value == "same-isolated-clone-sequential-read-only",
                    "invalid exact PG acknowledgment"
                );
                true
            }
            Err(std::env::VarError::NotPresent) => false,
            Err(_) => anyhow::bail!("invalid exact PG acknowledgment"),
        }
    } else {
        false
    };
    let mut exact_reports = Vec::new();
    let mut exact_failures = 0usize;
    for offset in offsets {
        let mut rows=model.conn.query("SELECT embedding FROM docs WHERE chat_id=?1 AND length(embedding)=2048 AND public_searchable=1 AND public_ordinary_author=1 AND public_is_forwarded=0 AND public_is_automatic_forward=0 ORDER BY message_id LIMIT 1 OFFSET ?2",(scope,offset)).await?;
        let row = rows
            .next()
            .await?
            .context("missing eligible proxy vector")?;
        let Value::Blob(blob) = row.get_value(0)? else {
            anyhow::bail!("invalid eligible proxy vector type");
        };
        drop(rows);
        let prepared = PreparedSemantic::new(
            EMBEDDINGGEMMA2_MODEL_ID.to_owned(),
            embedding_from_blob(&blob),
        )?;
        let request = proxy_request(offset == count / 2);
        let start = Instant::now();
        let primary = search_messages_prepared(pool, scope, &request, Some(prepared), true).await?;
        result.pg_query_ms += start.elapsed().as_millis();
        let trace = primary
            .semantic
            .context("missing captured PG semantic trace")?;
        let start = Instant::now();
        let comparison = compare::compare_hybrid(model, &request, &primary.page, &trace).await?;
        result.native_compare_ms += start.elapsed().as_millis();
        result.probes += 1;
        result.pg_candidates += comparison.pg_vector_candidates;
        result.native_candidates += comparison.turso_vector_candidates;
        result.overlapping_candidates += comparison.overlapping_candidates;
        result.exact_order_probes += usize::from(comparison.same_candidate_order);
        if let Some(recall) = comparison.recall_against_pg {
            result.minimum_recall_against_pg = Some(
                result
                    .minimum_recall_against_pg
                    .map_or(recall, |old| old.min(recall)),
            );
        }
        if let Some(delta) = comparison.max_score_delta {
            result.maximum_score_delta = Some(
                result
                    .maximum_score_delta
                    .map_or(delta, |old| old.max(delta)),
            );
        }
        if exact {
            match exact_oracle(pool, model, &request, &trace).await {
                Ok(report) => exact_reports.push(report),
                Err(_) => exact_failures += 1,
            }
        }
        if let Some(summary) = &mut score_recheck {
            summary.attempted_probes += 1;
            match recheck_overlap(pool, source, model, &request, &trace, &comparison).await {
                Ok(probe) => summary.probes.push(probe),
                Err(_) => summary.failed_probes += 1,
            }
        }
    }
    if exact {
        println!(
            "offline_search_semantic_exact_pg_summary attempted={} failed={} reports={exact_reports:?} runtime_admission=false writable_source=false published=false selected_scope_read_qualified=false",
            result.probes, exact_failures
        );
    }
    Ok((result, score_recheck))
}

/// Only the enclosing offline oracle owns the approved source pin, scope,
/// catalogue, pinned isolated PG and immutable read-only transaction. Output
/// is an empty directory on the same encrypted parent as that pinned source;
/// the caller monitors external peak disk/memory and owns that directory.
pub(crate) async fn audit_private_index_capacity(
    source: &Connection,
    source_path: &Path,
    output_parent: &Path,
    snapshot_id: &str,
    capture_seq: i64,
    scope: i64,
    source_rows: usize,
    pg: Option<&PgPool>,
    fts_mode: CapacityFtsMode,
) -> anyhow::Result<CapacityAggregate> {
    audit_private_index_inner(
        source,
        source_path,
        output_parent,
        snapshot_id,
        capture_seq,
        scope,
        source_rows,
        pg,
        fts_mode,
        false,
    )
    .await
}

/// Explicit separate opt-in mode; ordinary capacity/proxy behavior remains.
pub(crate) async fn audit_private_index_score_recheck(
    source: &Connection,
    source_path: &Path,
    output_parent: &Path,
    snapshot_id: &str,
    capture_seq: i64,
    scope: i64,
    source_rows: usize,
    pg: &PgPool,
    fts_mode: CapacityFtsMode,
) -> anyhow::Result<CapacityAggregate> {
    audit_private_index_inner(
        source,
        source_path,
        output_parent,
        snapshot_id,
        capture_seq,
        scope,
        source_rows,
        Some(pg),
        fts_mode,
        true,
    )
    .await
}

async fn audit_private_index_inner(
    source: &Connection,
    source_path: &Path,
    output_parent: &Path,
    snapshot_id: &str,
    capture_seq: i64,
    scope: i64,
    source_rows: usize,
    pg: Option<&PgPool>,
    fts_mode: CapacityFtsMode,
    recheck: bool,
) -> anyhow::Result<CapacityAggregate> {
    private_output(source_path, output_parent)?;
    let staged = tempfile::Builder::new()
        .prefix("disposable-index-capacity-")
        .tempdir_in(output_parent)?;
    let result=async {
        let started=Instant::now();
        let expected=audit_selected_scope_projection(source,scope,capture_seq,source_rows).await?;
        let source_projection_ms=started.elapsed().as_millis();
        let started=Instant::now();
        // Exact existing importer builder. This source conn already owns BEGIN
        // read-only snapshot, so do not call build_from_connection (BEGIN again).
        // Imported identity still verifies its actual source metadata.
        let generation=build_snapshot_with_fts(source,staged.path(),scope,snapshot_id,capture_seq,Some(EMBEDDINGGEMMA2_MODEL_ID),true,false,None,&SourceIdentity::Imported,fts_mode.builder_mode()).await?;
        let build_ms=started.elapsed().as_millis();
        ensure!(generation.message_count==source_rows && generation.snapshot_id==snapshot_id && generation.capture_seq==capture_seq && generation.native_content_digest.is_none() && generation.revision_token.is_none(),"unqualified disposable generation identity");
        ensure!(generation.index_path.starts_with(staged.path()) && generation.index_path.canonicalize()?==generation.index_path,"unexpected disposable index location");
        let bytes_after_build=directory_bytes(staged.path())?;
        let verification_started=Instant::now();
        let db=Builder::new_local(generation.index_path.to_str().context("disposable index path")?).experimental_index_method(true).read_only(true).build().await?;
        let conn=db.connect()?;
        metadata::verify(&conn,scope,true).await?;
        let gemma2_model=metadata::gemma2_model(&conn).await?;
        ensure!(gemma2_model.as_deref()==Some(EMBEDDINGGEMMA2_MODEL_ID),"disposable index model mismatch");
        // No serving/readiness markers may be added by this helper.
        let mut rows=conn.query("SELECT count(*) FROM meta WHERE key IN ('offline_instance_id','offline_scope_id','offline_native_content_digest_v1','offline_native_revision_token_v1')",()).await?;
        ensure!(rows.next().await?.context("missing readiness marker count")?.get::<i64>(0)?==0,"unexpected readiness markers");
        drop(rows);
        ensure!(readiness::stored_lexical_pin(&conn).await?.is_none(),"unexpected lexical readiness pin");
        let mut rows=conn.query("SELECT value FROM meta WHERE key='offline_snapshot_id'",()).await?;
        ensure!(rows.next().await?.context("missing generation snapshot")?.get::<String>(0)?==snapshot_id,"disposable snapshot differs from source");
        drop(rows);
        let mut rows=conn.query("SELECT value FROM meta WHERE key='offline_capture_seq'",()).await?;
        ensure!(rows.next().await?.context("missing generation capture")?.get::<String>(0)?.parse::<i64>()?==capture_seq,"disposable capture differs from source");
        drop(rows);
        let mut rows=conn.query("SELECT count(*),count(CASE WHEN length(embedding)=2048 THEN 1 END),count(CASE WHEN chat_id<>?1 OR source_seq<>?2 OR embedding IS NULL OR length(embedding) NOT IN (0,2048) THEN 1 END) FROM docs",(scope,capture_seq)).await?;
        let counts=rows.next().await?.context("missing disposable index cardinality")?;
        let documents=usize::try_from(counts.get::<i64>(0)?)?;
        let vectors_512=usize::try_from(counts.get::<i64>(1)?)?;
        ensure!(documents==source_rows && vectors_512==expected.projected_vectors && counts.get::<i64>(2)?==0,"disposable generation count/dimension/scope mismatch");
        drop(rows);
        let read_only_verification_ms=verification_started.elapsed().as_millis();
        // This is a throwaway test-only handle to the already individually
        // validated read-only generation, not a ReadyEntry or activation.
        // Leave word_profile=None; no verified-locale/readiness claim and no
        // production/public routing. Use only its existing local comparator.
        let model=TursoSearchReadModel {
            conn,scope_chat_id:scope,lexical_mode:LexicalMode::NativeRuStem,
            public_metadata:true,gemma2_model,word_profile:None,
        };
        // A public-metadata Hybrid query must remain unavailable; the test
        // does not change the existing production-serving refusal.
        ensure!(model.search_messages(&proxy_request(false),None).await.is_err(),"disposable model unexpectedly admitted Hybrid");
        let (semantic_document_vector_proxy,semantic_proxy_failed,semantic_score_recheck)=if let Some(pg)=pg {
            match semantic_proxy(pg,&model,source,recheck).await {
                Ok((proxy,score_recheck))=>(Some(proxy),false,score_recheck),
                Err(_)=>(None,true,None), // fixed aggregate flag; never driver or row output
            }
        } else { (None,false,None) };
        drop(model);drop(db);
        let bytes_after_reads=directory_bytes(staged.path())?;
        Ok(CapacityAggregate {fts_mode,documents,vectors_512,source_projection_ms,build_ms,read_only_verification_ms,bytes_after_build,bytes_after_reads,semantic_document_vector_proxy,semantic_proxy_attempted:pg.is_some(),semantic_proxy_failed,semantic_score_recheck})
    }.await;
    // The generation's keep() is nested inside this owned disposable dir.
    // Cleanup is required on success and refusal, no READY/index file is left.
    staged.close()?;
    ensure!(
        fs::read_dir(output_parent)?.next().is_none(),
        "private index output not cleaned"
    );
    result
}
