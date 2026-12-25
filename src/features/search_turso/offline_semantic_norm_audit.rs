//! Test-only aggregate norm/direct-distance diagnostic over the same pinned
//! source scope as offline_projection_audit. No index generation, serving
//! model, provider, writable transaction or actual row data output.
use super::{
    IndexDoc, PublicFacts, offline_projection_audit::audit_selected_scope_projection, project_row,
    source_select,
};
use crate::features::chat_read_api::service::MIN_SEMANTIC_RELEVANCE;
use crate::features::memory::embedding::{
    EMBEDDINGGEMMA2_DIMENSIONS as DIMS, EMBEDDINGGEMMA2_MODEL_ID, pgvector_literal_for_dimensions,
};
use crate::features::search_turso::embedding_blob;
use anyhow::{Context, ensure};
use std::collections::BTreeSet;
use turso::{Connection, Row};

const STRATIFIED_TARGETS: usize = 64;
const EPS: f64 = 2e-5;

#[derive(Debug, Default)]
pub(super) struct NormAggregate {
    pub(super) vectors: usize,
    pub(super) f64_norm_min: Option<f64>,
    pub(super) f64_norm_max: Option<f64>,
    f64_norm_zero: usize,
    f64_norm_subnormal: usize,
    f64_norm_nonfinite: usize,
    pub(super) f32_squared_norm_zero: usize,
    pub(super) f32_squared_norm_subnormal: usize,
    pub(super) f32_squared_norm_nonfinite: usize,
    f32_squared_norm_min_positive: Option<f32>,
    f32_squared_norm_max_finite: Option<f32>,
    pub(super) vectors_with_nonzero_square_rounded_zero: usize,
}

// Private ordinals are intentionally NOT included in the report/debug output.
#[derive(Default)]
struct NormScan {
    report: NormAggregate,
    norm_min_ordinal: Option<usize>,
    norm_max_ordinal: Option<usize>,
    first_f32_zero: Option<usize>,
    first_f32_subnormal: Option<usize>,
    first_f32_nonfinite: Option<usize>,
    first_square_underflow: Option<usize>,
}

fn min_f64(old: &mut Option<f64>, value: f64) {
    *old = Some(old.map_or(value, |old| old.min(value)));
}
fn max_f64(old: &mut Option<f64>, value: f64) {
    *old = Some(old.map_or(value, |old| old.max(value)));
}
fn f32_sq_norm(v: &[f32]) -> f32 {
    // Exact scalar accumulation used by the pinned non-SIMD Turso build.
    let mut norm = 0.0_f32;
    for x in v {
        norm += x * x;
    }
    norm
}
fn f64_norm(v: &[f32]) -> f64 {
    v.iter()
        .map(|&x| f64::from(x) * f64::from(x))
        .sum::<f64>()
        .sqrt()
}
fn oracle_distance(a: &[f32], b: &[f32]) -> f64 {
    // Independent high-precision reference for validated finite nonzero f32s.
    let dot = a
        .iter()
        .zip(b)
        .map(|(&a, &b)| f64::from(a) * f64::from(b))
        .sum::<f64>();
    1.0 - (dot / (f64_norm(a) * f64_norm(b))).clamp(-1.0, 1.0)
}

impl NormScan {
    fn record(&mut self, ordinal: usize, v: &[f32]) {
        self.report.vectors += 1;
        let n = f64_norm(v);
        self.report.f64_norm_zero += usize::from(n == 0.0);
        self.report.f64_norm_subnormal += usize::from(n.is_subnormal());
        self.report.f64_norm_nonfinite += usize::from(!n.is_finite());
        if n.is_finite() {
            if self.report.f64_norm_min.is_none_or(|old| n < old) {
                self.norm_min_ordinal = Some(ordinal);
            }
            if self.report.f64_norm_max.is_none_or(|old| n > old) {
                self.norm_max_ordinal = Some(ordinal);
            }
            min_f64(&mut self.report.f64_norm_min, n);
            max_f64(&mut self.report.f64_norm_max, n);
        }
        let sq = f32_sq_norm(v);
        if sq == 0.0 {
            self.report.f32_squared_norm_zero += 1;
            self.first_f32_zero.get_or_insert(ordinal);
        } else if sq.is_subnormal() {
            self.report.f32_squared_norm_subnormal += 1;
            self.first_f32_subnormal.get_or_insert(ordinal);
        } else if !sq.is_finite() {
            self.report.f32_squared_norm_nonfinite += 1;
            self.first_f32_nonfinite.get_or_insert(ordinal);
        }
        if sq.is_finite() {
            self.report.f32_squared_norm_max_finite = Some(
                self.report
                    .f32_squared_norm_max_finite
                    .map_or(sq, |old| old.max(sq)),
            );
            if sq > 0.0 {
                self.report.f32_squared_norm_min_positive = Some(
                    self.report
                        .f32_squared_norm_min_positive
                        .map_or(sq, |old| old.min(sq)),
                );
            }
        }
        if v.iter().any(|&x| x != 0.0 && x * x == 0.0) {
            self.report.vectors_with_nonzero_square_rounded_zero += 1;
            self.first_square_underflow.get_or_insert(ordinal);
        }
    }

    fn target_ordinals(&self) -> BTreeSet<usize> {
        let n = self.report.vectors;
        let mut positions = if n <= STRATIFIED_TARGETS {
            (0..n).collect::<BTreeSet<_>>()
        } else {
            (0..STRATIFIED_TARGETS)
                .map(|i| {
                    ((i as u128 * (n - 1) as u128) / (STRATIFIED_TARGETS - 1) as u128) as usize
                })
                .collect::<BTreeSet<_>>()
        };
        // Include norm extrema and first detectable arithmetic-risk rows
        // without collecting the archive or printing any ID/ordinal.
        positions.extend(
            [
                self.norm_min_ordinal,
                self.norm_max_ordinal,
                self.first_f32_zero,
                self.first_f32_subnormal,
                self.first_f32_nonfinite,
                self.first_square_underflow,
            ]
            .into_iter()
            .flatten(),
        );
        positions
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ScanCount {
    rows: usize,
    vectors: usize,
    ordinary_nonforward: usize,
}

async fn scan_projected(
    conn: &Connection,
    scope: i64,
    capture_seq: i64,
    expected_rows: usize,
    mut visit: impl FnMut(
        usize,
        Option<usize>,
        &IndexDoc,
        &PublicFacts,
        &Row,
        usize,
    ) -> anyhow::Result<()>,
) -> anyhow::Result<ScanCount> {
    let model = Some(EMBEDDINGGEMMA2_MODEL_ID);
    let (sql, vector_col) = source_select(true, model);
    let mut rows = conn.query(&sql, (scope,)).await?;
    let mut counts = ScanCount {
        rows: 0,
        vectors: 0,
        ordinary_nonforward: 0,
    };
    let mut previous_key = None;
    while let Some(row) = rows.next().await? {
        let (doc, facts) = project_row(&row, capture_seq, true, model, vector_col)?;
        let facts = facts.context("missing projection facts during norm audit")?;
        let key = (doc.chat_id, doc.message_id);
        ensure!(
            doc.chat_id == scope
                && doc.source_seq == capture_seq
                && previous_key.is_none_or(|old| old < key),
            "norm audit scope/order/capture mismatch"
        );
        previous_key = Some(key);
        counts.rows += 1;
        ensure!(
            counts.rows <= expected_rows,
            "norm audit row count exceeded"
        );
        if doc.embedding.is_empty() {
            continue;
        }
        ensure!(
            doc.embedding.len() == DIMS
                && facts.searchable
                && facts.original_text.is_some()
                && doc.embedding.iter().all(|v| v.is_finite())
                && doc.embedding.iter().any(|v| *v != 0.0),
            "norm audit projected vector invalid"
        );
        let ordinary = facts.ordinary_author && !facts.forwarded && !facts.automatic_forward;
        visit(
            counts.vectors,
            ordinary.then_some(counts.ordinary_nonforward),
            &doc,
            &facts,
            &row,
            vector_col,
        )?;
        counts.vectors += 1;
        counts.ordinary_nonforward += usize::from(ordinary);
    }
    ensure!(
        counts.rows == expected_rows,
        "norm audit row count mismatch"
    );
    Ok(counts)
}

// Bounded, private memory only, never Debug or serialized.
struct Sample {
    vector: Vec<f32>,
    text: String,
    target: bool,
    proxy: bool,
}

#[derive(Debug, Default)]
pub(super) struct DistanceAggregate {
    attempts: usize,
    pub(super) query_or_decode_error: usize,
    pub(super) nonfinite: usize,
    pub(super) raw_outside_0_2: usize,
    pub(super) material_range_violation: usize,
    pub(super) delta_gt_epsilon: usize,
    max_abs_delta: Option<f64>,
    raw_distance_min: Option<f64>,
    raw_distance_max: Option<f64>,
    retained_finite_score_min: Option<f64>,
    retained_finite_score_max: Option<f64>,
    retained_score_above_1_materially: usize,
    nonfinite_score: usize,
}

impl DistanceAggregate {
    fn record(&mut self, value: Option<f64>, expected: f64) {
        self.attempts += 1;
        let Some(value) = value else {
            self.query_or_decode_error += 1;
            return;
        };
        if !value.is_finite() {
            self.nonfinite += 1;
            return;
        }
        self.raw_outside_0_2 += usize::from(!(0.0..=2.0).contains(&value));
        self.material_range_violation += usize::from(!(-EPS..=2.0 + EPS).contains(&value));
        let delta = (value - expected).abs();
        self.delta_gt_epsilon += usize::from(delta > EPS);
        max_f64(&mut self.max_abs_delta, delta);
        min_f64(&mut self.raw_distance_min, value);
        max_f64(&mut self.raw_distance_max, value);
        // Observe the exact current candidate score arithmetic, not a clamp
        // or a substitute used to answer any request.
        let score = (1.0 - value).max(0.0) as f32;
        if !score.is_finite() {
            self.nonfinite_score += 1;
        } else if score >= MIN_SEMANTIC_RELEVANCE {
            let score = f64::from(score);
            min_f64(&mut self.retained_finite_score_min, score);
            max_f64(&mut self.retained_finite_score_max, score);
            self.retained_score_above_1_materially += usize::from(score > 1.0 + EPS);
        }
    }
}

async fn blob_distance(conn: &Connection, a: &[f32], b: &[f32]) -> Option<f64> {
    // A data-bearing driver error is represented only by None/count.
    async {
        let mut rows = conn
            .query(
                "SELECT vector_distance_cos(?1,?2)",
                (embedding_blob(a), embedding_blob(b)),
            )
            .await?;
        let value = rows
            .next()
            .await?
            .context("missing BLOB distance")?
            .get::<f64>(0)?;
        ensure!(rows.next().await?.is_none(), "multiple BLOB distances");
        Ok::<_, anyhow::Error>(value)
    }
    .await
    .ok()
}

async fn text_distance(conn: &Connection, a: &str, b: &str) -> Option<f64> {
    async {
        let mut rows = conn
            .query("SELECT vector_distance_cos(?1,?2)", (a, b))
            .await?;
        let value = rows
            .next()
            .await?
            .context("missing TEXT distance")?
            .get::<f64>(0)?;
        ensure!(rows.next().await?.is_none(), "multiple TEXT distances");
        Ok::<_, anyhow::Error>(value)
    }
    .await
    .ok()
}

/// Numeric aggregates only. This is diagnostic, not parity/admission.
/// All norm counts cover the complete selected projected vector set; direct
/// engine comparisons cover a separately stated bounded deterministic sample.
#[derive(Debug, Default)]
pub(crate) struct SemanticNormAggregate {
    pub(super) source_rows: usize,
    pub(super) ordinary_nonforward_vectors: usize,
    pub(super) norms: NormAggregate,
    pub(super) document_proxies: usize,
    pub(super) sampled_targets: usize,
    pub(super) sampled_pairs: usize,
    pub(super) sampled_f32_norm_product_zero: usize,
    sampled_f32_norm_product_subnormal: usize,
    sampled_f32_norm_product_nonfinite: usize,
    pub(super) blob: DistanceAggregate,
    pub(super) text: DistanceAggregate,
    pub(super) blob_text_finite_delta_gt_epsilon: usize,
    max_blob_text_finite_delta: Option<f64>,
}

pub(crate) async fn audit_selected_scope_norms(
    conn: &Connection,
    scope: i64,
    capture_seq: i64,
    expected_rows: usize,
) -> anyhow::Result<SemanticNormAggregate> {
    // Full preexisting projection audits scope, ordered cardinality, exact
    // eligibility and visibility independently. All passes share the
    // enclosing pinned read-only transaction; never materialize an index.
    let independent =
        audit_selected_scope_projection(conn, scope, capture_seq, expected_rows).await?;
    let mut scan = NormScan::default();
    let first = scan_projected(
        conn,
        scope,
        capture_seq,
        expected_rows,
        |ordinal, _, doc, _, _, _| {
            scan.record(ordinal, &doc.embedding);
            Ok(())
        },
    )
    .await?;
    ensure!(
        first.vectors == independent.projected_vectors && first.vectors == scan.report.vectors,
        "norm audit projected count differs from independent source proof"
    );
    let targets = scan.target_ordinals();
    let proxies = if first.ordinary_nonforward == 0 {
        BTreeSet::new()
    } else {
        BTreeSet::from([
            0,
            first.ordinary_nonforward / 2,
            first.ordinary_nonforward - 1,
        ])
    };
    let mut samples = Vec::new();
    let second = scan_projected(
        conn,
        scope,
        capture_seq,
        expected_rows,
        |ordinal, ordinary_ordinal, doc, _, row, vector_col| {
            let target = targets.contains(&ordinal);
            let proxy = ordinary_ordinal.is_some_and(|ordinal| proxies.contains(&ordinal));
            if target || proxy {
                let text = row
                    .get::<Option<String>>(vector_col + 1)?
                    .context("missing selected source vector text")?;
                samples.push(Sample {
                    vector: doc.embedding.clone(),
                    text,
                    target,
                    proxy,
                });
            }
            Ok(())
        },
    )
    .await?;
    ensure!(first == second, "norm audit pass count mismatch");
    let mut result = SemanticNormAggregate {
        source_rows: first.rows,
        ordinary_nonforward_vectors: first.ordinary_nonforward,
        norms: scan.report,
        sampled_targets: samples.iter().filter(|s| s.target).count(),
        document_proxies: samples.iter().filter(|s| s.proxy).count(),
        ..Default::default()
    };
    ensure!(
        result.sampled_targets == targets.len()
            && result.document_proxies == proxies.len()
            && result.sampled_targets <= STRATIFIED_TARGETS + 6
            && result.document_proxies <= 3,
        "norm audit sample bound/cardinality mismatch"
    );
    // No source-row cursor is open. Separate direct SQL parameters isolate
    // the scalar function, not the native indexed query's ORDER BY/identity.
    for q in samples.iter().filter(|s| s.proxy) {
        let query_text = pgvector_literal_for_dimensions(&q.vector, DIMS)?;
        for d in samples.iter().filter(|s| s.target) {
            result.sampled_pairs += 1;
            let product = f32_sq_norm(&q.vector) * f32_sq_norm(&d.vector);
            result.sampled_f32_norm_product_zero += usize::from(product == 0.0);
            result.sampled_f32_norm_product_subnormal += usize::from(product.is_subnormal());
            result.sampled_f32_norm_product_nonfinite += usize::from(!product.is_finite());
            let expected = oracle_distance(&d.vector, &q.vector);
            ensure!(expected.is_finite(), "f64 reference distance invalid");
            let blob = blob_distance(conn, &d.vector, &q.vector).await;
            let text = text_distance(conn, &d.text, &query_text).await;
            result.blob.record(blob, expected);
            result.text.record(text, expected);
            if let (Some(a), Some(b)) = (blob, text) {
                if a.is_finite() && b.is_finite() {
                    let delta = (a - b).abs();
                    result.blob_text_finite_delta_gt_epsilon += usize::from(delta > EPS);
                    max_f64(&mut result.max_blob_text_finite_delta, delta);
                }
            }
        }
    }
    ensure!(
        result.sampled_pairs == result.sampled_targets * result.document_proxies
            && result.blob.attempts == result.sampled_pairs
            && result.text.attempts == result.sampled_pairs,
        "norm audit sample pair count mismatch"
    );
    Ok(result)
}
