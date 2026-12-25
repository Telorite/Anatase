//! Test-only private same-ID diagnosis of the existing semantic proxy.
//! No route, serving/admission, provider, writable source or retained row
//! data. Only independently overlapping candidate IDs are read, in bounded
//! PG batches and source/index point lookups. Output is numeric aggregates.
use super::gemma_vector;
use crate::features::chat_read_api::service::{
    MAX_SEMANTIC_CANDIDATES, MIN_SEMANTIC_RELEVANCE, SemanticCandidate, SemanticTrace,
};
use crate::features::memory::embedding::{
    EMBEDDINGGEMMA2_DIMENSIONS as DIMS, EMBEDDINGGEMMA2_MODEL_ID as MODEL,
    pgvector_literal_for_dimensions,
};
use crate::features::search_turso::{
    TursoSearchReadModel, compare::HybridComparison, embedding_blob, embedding_from_blob,
};
use anyhow::{Context, ensure};
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};
use turso::{Connection, Statement, Value};

const EPS: f64 = 2e-5;
const PG_BATCH: usize = 32;
// No ORDER BY or HNSW candidate selection: same bare score expression as the
// captured semantic CTE, but only the already overlapping scoped IDs.
const PG_POINTS: &str = "SELECT message_id,embedding::text,greatest(1.0-(embedding <=> $3::vector),0.0)::real FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 AND message_id=ANY($2) AND status='ready' AND embedding_model=$4";
const SOURCE_POINT: &str = "SELECT embedding,embedding_model FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND message_id=?2 AND status='ready' AND embedding_model=?3";
const NATIVE_POINT: &str = "SELECT embedding,vector_distance_cos(embedding,?1) FROM docs WHERE logical_key=?2 AND chat_id=?3 AND message_id=?4 AND length(embedding)=2048 AND public_searchable=1";

#[derive(Debug, Default)]
struct Range {
    count: usize,
    nonfinite: usize,
    min: Option<f64>,
    max: Option<f64>,
}

impl Range {
    fn record(&mut self, v: f64) {
        self.count += 1;
        if !v.is_finite() {
            self.nonfinite += 1;
            return;
        }
        self.min = Some(self.min.map_or(v, |old| old.min(v)));
        self.max = Some(self.max.map_or(v, |old| old.max(v)));
    }
}

#[derive(Debug, Default)]
struct ScoreRange {
    values: Range,
    above_one_materially: usize,
    negative_materially: usize,
    below_candidate_threshold: usize,
}
impl ScoreRange {
    fn record(&mut self, v: f64) {
        self.values.record(v);
        if v.is_finite() {
            self.above_one_materially += usize::from(v > 1.0 + EPS);
            self.negative_materially += usize::from(v < -EPS);
            self.below_candidate_threshold +=
                usize::from(v < f64::from(MIN_SEMANTIC_RELEVANCE) - EPS);
        }
    }
}

#[derive(Debug, Default)]
struct Delta {
    finite_pairs: usize,
    nonfinite_pairs: usize,
    material_mismatch: usize,
    max_abs: Option<f64>,
}
impl Delta {
    fn record(&mut self, a: f64, b: f64) {
        if !a.is_finite() || !b.is_finite() {
            self.nonfinite_pairs += 1;
            return;
        }
        self.finite_pairs += 1;
        let delta = (a - b).abs();
        self.material_mismatch += usize::from(delta > EPS);
        self.max_abs = Some(self.max_abs.map_or(delta, |old| old.max(delta)));
    }
}

#[derive(Clone, Copy)]
struct Captured {
    pg: f64,
    native: f64,
}
impl Captured {
    fn delta(self) -> f64 {
        (self.pg - self.native).abs()
    }
}

// Private, never serialized/debugged: overlap IDs and their captured scores.
struct Replay {
    overlap: BTreeMap<i32, Captured>,
    maximum_finite_delta: Option<f64>,
}

#[derive(Debug, Default)]
pub(super) struct SameIdAggregate {
    rows: usize,
    pg_capture: ScoreRange,
    native_capture: ScoreRange,
    pg_direct: ScoreRange,
    native_direct: ScoreRange,
    native_raw_distance: Range,
    native_raw_distance_outside_range_materially: usize,
    scalar_pg: ScoreRange,
    scalar_source: ScoreRange,
    scalar_native: ScoreRange,
    pg_source_exact_f32_bits: usize,
    source_native_exact_f32_bits: usize,
    pg_native_exact_f32_bits: usize,
    pg_capture_vs_pg_direct: Delta,
    native_capture_vs_native_direct: Delta,
    pg_direct_vs_scalar_pg: Delta,
    native_direct_vs_scalar_native: Delta,
    pg_direct_vs_native_direct: Delta,
    scalar_pg_vs_scalar_source: Delta,
    scalar_source_vs_scalar_native: Delta,
}

fn scalar_score(doc: &[f32], query: &[f32]) -> f64 {
    let (dot, a, b) = doc
        .iter()
        .zip(query)
        .fold((0.0, 0.0, 0.0), |(dot, a, b), (&x, &q)| {
            let (x, q) = (f64::from(x), f64::from(q));
            (dot + x * q, a + x * x, b + q * q)
        });
    // Clamp only independent mathematical reference, never engine output.
    (dot / (a.sqrt() * b.sqrt())).clamp(-1.0, 1.0).max(0.0)
}

fn same_bits(a: &[f32], b: &[f32]) -> bool {
    a.len() == b.len()
        && a.iter()
            .map(|x| x.to_bits())
            .eq(b.iter().map(|x| x.to_bits()))
}

struct PgPoint {
    id: i32,
    text: String,
    score: f32,
}
struct PointEvidence {
    pg: Vec<f32>,
    source: Vec<f32>,
    native: Vec<f32>,
    pg_score: f64,
    native_distance: f64,
}
impl SameIdAggregate {
    fn record(&mut self, captured: Captured, e: &PointEvidence, query: &[f32]) {
        self.rows += 1;
        let pg_ref = scalar_score(&e.pg, query);
        let src_ref = scalar_score(&e.source, query);
        let native_ref = scalar_score(&e.native, query);
        // Observe exact existing score transformation. A nonfinite direct
        // distance is invalid and counted, never fed to a serving route.
        let native_score = if e.native_distance.is_finite() {
            f64::from((1.0 - e.native_distance).max(0.0) as f32)
        } else {
            f64::NAN
        };
        self.pg_capture.record(captured.pg);
        self.native_capture.record(captured.native);
        self.pg_direct.record(e.pg_score);
        self.native_direct.record(native_score);
        self.native_raw_distance.record(e.native_distance);
        self.native_raw_distance_outside_range_materially += usize::from(
            e.native_distance.is_finite() && !(-EPS..=2.0 + EPS).contains(&e.native_distance),
        );
        self.scalar_pg.record(pg_ref);
        self.scalar_source.record(src_ref);
        self.scalar_native.record(native_ref);
        self.pg_source_exact_f32_bits += usize::from(same_bits(&e.pg, &e.source));
        self.source_native_exact_f32_bits += usize::from(same_bits(&e.source, &e.native));
        self.pg_native_exact_f32_bits += usize::from(same_bits(&e.pg, &e.native));
        self.pg_capture_vs_pg_direct.record(captured.pg, e.pg_score);
        self.native_capture_vs_native_direct
            .record(captured.native, native_score);
        self.pg_direct_vs_scalar_pg.record(e.pg_score, pg_ref);
        self.native_direct_vs_scalar_native
            .record(native_score, native_ref);
        self.pg_direct_vs_native_direct
            .record(e.pg_score, native_score);
        self.scalar_pg_vs_scalar_source.record(pg_ref, src_ref);
        self.scalar_source_vs_scalar_native
            .record(src_ref, native_ref);
    }
}

#[derive(Debug, Default)]
pub(super) struct ScoreRecheckProbe {
    pg_candidates: ScoreRange,
    native_candidates: ScoreRange,
    overlap_expected: usize,
    comparator_replay_matches: bool,
    max_capture_delta: Option<f64>,
    worst_delta_tied_rows_expected: usize,
    pg_missing_points: usize,
    point_lookup_or_representation_errors: usize,
    worst_missing_or_error: usize,
    all_overlap: SameIdAggregate,
    worst_overlap: SameIdAggregate,
}

impl ScoreRecheckProbe {
    fn capture(
        pg: &[SemanticCandidate],
        native: &[SemanticCandidate],
        comparison: Option<&HybridComparison>,
    ) -> anyhow::Result<(Self, Replay)> {
        let cap = MAX_SEMANTIC_CANDIDATES as usize;
        ensure!(
            pg.len() <= cap && native.len() <= cap,
            "semantic overlap audit candidate cap exceeded"
        );
        let p = pg
            .iter()
            .map(|c| (c.message_id, c.score))
            .collect::<BTreeMap<_, _>>();
        let n = native
            .iter()
            .map(|c| (c.message_id, c.score))
            .collect::<BTreeMap<_, _>>();
        ensure!(
            p.len() == pg.len() && n.len() == native.len(),
            "duplicate semantic audit candidate ID"
        );
        let mut result = Self::default();
        for c in pg {
            result.pg_candidates.record(c.score);
        }
        for c in native {
            result.native_candidates.record(c.score);
        }
        let overlap = p
            .into_iter()
            .filter_map(|(id, pg)| n.get(&id).map(|&native| (id, Captured { pg, native })))
            .collect::<BTreeMap<_, _>>();
        let max = overlap
            .values()
            .map(|c| c.delta())
            .filter(|v| v.is_finite())
            .reduce(f64::max);
        result.overlap_expected = overlap.len();
        result.max_capture_delta = max;
        result.worst_delta_tied_rows_expected =
            overlap.values().filter(|c| Some(c.delta()) == max).count();
        let same_order = pg
            .iter()
            .map(|c| c.message_id)
            .eq(native.iter().map(|c| c.message_id));
        // Existing compare_hybrid did its own native candidate call. A
        // repeat divergence is evidence, not silently equated to that run.
        result.comparator_replay_matches = comparison.is_some_and(|c| {
            c.pg_vector_candidates == pg.len()
                && c.turso_vector_candidates == native.len()
                && c.overlapping_candidates == overlap.len()
                && c.max_score_delta == max
                && c.same_candidate_order == same_order
        });
        Ok((
            result,
            Replay {
                overlap,
                maximum_finite_delta: max,
            },
        ))
    }

    fn missing(&mut self, worst: bool) {
        self.pg_missing_points += 1;
        self.worst_missing_or_error += usize::from(worst);
    }
    fn error(&mut self, worst: bool) {
        self.point_lookup_or_representation_errors += 1;
        self.worst_missing_or_error += usize::from(worst);
    }

    async fn record_point(
        &mut self,
        replay: &Replay,
        lookup: &mut PointLookup,
        scope: i64,
        query: &[f32],
        point: PgPoint,
    ) {
        let Some(&captured) = replay.overlap.get(&point.id) else {
            // Callers independently check batch membership.
            return;
        };
        let worst = Some(captured.delta()) == replay.maximum_finite_delta;
        match lookup.read(scope, query, point).await {
            Ok(e) => {
                self.all_overlap.record(captured, &e, query);
                if worst {
                    self.worst_overlap.record(captured, &e, query);
                }
            }
            Err(_) => self.error(worst), // no row or driver error in output
        }
    }

    fn reconcile(&self) -> anyhow::Result<()> {
        ensure!(
            self.all_overlap.rows
                + self.pg_missing_points
                + self.point_lookup_or_representation_errors
                == self.overlap_expected
                && self.worst_overlap.rows + self.worst_missing_or_error
                    == self.worst_delta_tied_rows_expected,
            "semantic point audit aggregate cardinality mismatch"
        );
        Ok(())
    }
}

struct PointLookup {
    source: Statement,
    native: Statement,
}
impl PointLookup {
    async fn new(source: &Connection, native: &Connection) -> anyhow::Result<Self> {
        Ok(Self {
            source: source.prepare(SOURCE_POINT).await?,
            native: native.prepare(NATIVE_POINT).await?,
        })
    }
    async fn read(
        &mut self,
        scope: i64,
        query: &[f32],
        point: PgPoint,
    ) -> anyhow::Result<PointEvidence> {
        let id = i64::from(point.id);
        let pg =
            gemma_vector::project_gemma2(&point.text, MODEL, MODEL).map_err(anyhow::Error::msg)?;
        let mut rows = self.source.query((scope, id, MODEL)).await?;
        let row = rows.next().await?.context("missing pinned source point")?;
        let text = row.get::<String>(0)?;
        let model = row.get::<String>(1)?;
        ensure!(
            rows.next().await?.is_none(),
            "duplicate pinned source point"
        );
        drop(rows);
        let source =
            gemma_vector::project_gemma2(&text, &model, MODEL).map_err(anyhow::Error::msg)?;
        // Exact IndexDoc::logical_key format, guarded by scope and message_id.
        let key = format!("{scope}:{id}");
        let mut rows = self
            .native
            .query((embedding_blob(query), key, scope, id))
            .await?;
        let row = rows.next().await?.context("missing private native point")?;
        let Value::Blob(blob) = row.get_value(0)? else {
            anyhow::bail!("private native point vector type")
        };
        let native_distance = row.get::<f64>(1)?;
        ensure!(
            rows.next().await?.is_none(),
            "duplicate private native point"
        );
        drop(rows);
        ensure!(blob.len() == DIMS * 4, "private native point dimensions");
        let native = embedding_from_blob(&blob);
        ensure!(
            native.iter().all(|v| v.is_finite()) && native.iter().any(|v| *v != 0.0),
            "private native point invalid"
        );
        Ok(PointEvidence {
            pg,
            source,
            native,
            pg_score: f64::from(point.score),
            native_distance,
        })
    }
}

pub(super) async fn recheck_overlap(
    pool: &PgPool,
    source: &Connection,
    model: &TursoSearchReadModel,
    request: &crate::features::chat_read_api::types::MessageSearchRequest,
    trace: &SemanticTrace,
    comparison: &HybridComparison,
) -> anyhow::Result<ScoreRecheckProbe> {
    let scope = model.scope_chat_id;
    ensure!(
        scope < 0 && trace.query.model == MODEL && trace.query.vector.len() == DIMS,
        "semantic point audit scope/model mismatch"
    );
    let native = model.semantic_candidates(request, &trace.query).await?;
    let (mut probe, replay) =
        ScoreRecheckProbe::capture(&trace.candidates, &native, Some(comparison))?;
    let mut lookup = PointLookup::new(source, &model.conn).await?;
    let query_text = pgvector_literal_for_dimensions(&trace.query.vector, DIMS)?;
    let overlapping_ids = replay.overlap.keys().copied().collect::<Vec<_>>();
    // Bound actual row data lifetime/memory to the batch. All queries retain
    // existing selected scope and exact model; enclosing wrapper owns
    // isolated read-only PG identity/watermark and original artifact pins.
    for batch in overlapping_ids.chunks(PG_BATCH) {
        let points = sqlx::query_as::<_, (i32, String, f32)>(PG_POINTS)
            .bind(scope)
            .bind(batch)
            .bind(&query_text)
            .bind(MODEL)
            .fetch_all(pool)
            .await?;
        let mut seen = BTreeSet::new();
        for (id, text, score) in points {
            ensure!(
                batch.binary_search(&id).is_ok() && seen.insert(id),
                "unexpected direct PG audit point"
            );
            probe
                .record_point(
                    &replay,
                    &mut lookup,
                    scope,
                    &trace.query.vector,
                    PgPoint { id, text, score },
                )
                .await;
        }
        for id in batch {
            if !seen.contains(id) {
                probe.missing(Some(replay.overlap[id].delta()) == replay.maximum_finite_delta);
            }
        }
    }
    probe.reconcile()?;
    Ok(probe)
}

#[derive(Debug, Default)]
pub(super) struct ScoreRecheckSummary {
    pub(super) attempted_probes: usize,
    pub(super) failed_probes: usize,
    pub(super) probes: Vec<ScoreRecheckProbe>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::Builder;

    fn vector(x: f32, y: f32) -> Vec<f32> {
        let mut v = vec![0.0; DIMS];
        v[0] = x;
        v[1] = y;
        v
    }

    #[tokio::test]
    async fn planted_capture_and_representation_mismatch_identified_by_same_id_points()
    -> anyhow::Result<()> {
        let source_db = Builder::new_local(":memory:").build().await?;
        let target_db = Builder::new_local(":memory:").build().await?;
        let source = source_db.connect()?;
        let target = target_db.connect()?;
        source.execute("CREATE TABLE telegram_message_embeddings_gemma2(chat_id INTEGER,message_id INTEGER,status TEXT,embedding TEXT,embedding_model TEXT,PRIMARY KEY(chat_id,message_id))",()).await?;
        target.execute("CREATE TABLE docs(logical_key TEXT PRIMARY KEY,chat_id INTEGER,message_id INTEGER,embedding BLOB,public_searchable INTEGER)",()).await?;
        let scope = -1001;
        let q = vector(1.0, 0.0);
        let source_vectors = [vector(1.0, 0.0), vector(0.8, 0.6), vector(0.6, 0.8)];
        let target_vectors = [
            source_vectors[0].clone(),
            source_vectors[1].clone(),
            vector(0.8, 0.6),
        ];
        let mut points = Vec::new();
        for (i, (s, t)) in source_vectors.iter().zip(&target_vectors).enumerate() {
            let id = (i + 1) as i32;
            let text = pgvector_literal_for_dimensions(s, DIMS)?;
            source
                .execute(
                    "INSERT INTO telegram_message_embeddings_gemma2 VALUES(?1,?2,'ready',?3,?4)",
                    (scope, i64::from(id), text.as_str(), MODEL),
                )
                .await?;
            target
                .execute(
                    "INSERT INTO docs VALUES(?1,?2,?3,?4,1)",
                    (
                        format!("{scope}:{id}"),
                        scope,
                        i64::from(id),
                        embedding_blob(t),
                    ),
                )
                .await?;
            // Synthetic point representing direct PG response; no real PG
            // server. Native and imported-source point reads use exact SQL.
            points.push(PgPoint {
                id,
                text,
                score: scalar_score(s, &q) as f32,
            });
        }
        // Foreign same-ID sentinel cannot be selected by either point query.
        source.execute("INSERT INTO telegram_message_embeddings_gemma2 VALUES(-1002,1,'ready','bad','other')",()).await?;
        target
            .execute("INSERT INTO docs VALUES('-1002:1',-1002,1,x'01',1)", ())
            .await?;
        source.execute("BEGIN", ()).await?;
        target.execute("BEGIN", ()).await?;
        let pg = [
            SemanticCandidate {
                message_id: 1,
                score: 1.0,
            },
            SemanticCandidate {
                message_id: 2,
                score: 1.5,
            },
            SemanticCandidate {
                message_id: 3,
                score: 0.6,
            },
        ];
        let native = [
            SemanticCandidate {
                message_id: 1,
                score: 2.25,
            },
            SemanticCandidate {
                message_id: 2,
                score: 0.8,
            },
            SemanticCandidate {
                message_id: 3,
                score: 0.8,
            },
        ];
        let comparison = HybridComparison {
            pg_vector_candidates: 3,
            turso_vector_candidates: 3,
            overlapping_candidates: 3,
            recall_against_pg: Some(1.0),
            max_score_delta: Some(1.25),
            same_candidate_order: true,
            pg_hybrid_page_len: 0,
            native_lexical_page_len: 0,
            pg_hybrid_vs_native_lexical_overlap: 0,
        };
        let (mut probe, replay) = ScoreRecheckProbe::capture(&pg, &native, Some(&comparison))?;
        let mut lookup = PointLookup::new(&source, &target).await?;
        for point in points {
            probe
                .record_point(&replay, &mut lookup, scope, &q, point)
                .await;
        }
        probe.reconcile()?;
        assert!(probe.comparator_replay_matches);
        assert_eq!(probe.overlap_expected, 3);
        assert_eq!(probe.pg_candidates.above_one_materially, 1);
        assert_eq!(probe.native_candidates.above_one_materially, 1);
        assert_eq!(probe.point_lookup_or_representation_errors, 0);
        assert_eq!(probe.pg_missing_points, 0);
        assert_eq!(probe.all_overlap.rows, 3);
        assert_eq!(probe.all_overlap.pg_source_exact_f32_bits, 3);
        assert_eq!(probe.all_overlap.source_native_exact_f32_bits, 2);
        assert_eq!(probe.all_overlap.pg_native_exact_f32_bits, 2);
        assert_eq!(
            probe.all_overlap.pg_capture_vs_pg_direct.material_mismatch,
            1
        );
        assert_eq!(
            probe
                .all_overlap
                .native_capture_vs_native_direct
                .material_mismatch,
            1
        );
        assert_eq!(
            probe.all_overlap.pg_direct_vs_scalar_pg.material_mismatch,
            0
        );
        assert_eq!(
            probe
                .all_overlap
                .native_direct_vs_scalar_native
                .material_mismatch,
            0
        );
        assert_eq!(
            probe
                .all_overlap
                .pg_direct_vs_native_direct
                .material_mismatch,
            1
        );
        assert_eq!(probe.worst_delta_tied_rows_expected, 1);
        assert_eq!(probe.worst_overlap.rows, 1);
        assert_eq!(probe.worst_overlap.source_native_exact_f32_bits, 1);
        assert_eq!(
            probe
                .worst_overlap
                .native_capture_vs_native_direct
                .material_mismatch,
            1
        );
        assert_eq!(
            probe
                .worst_overlap
                .pg_capture_vs_pg_direct
                .material_mismatch,
            0
        );
        assert_eq!(
            probe.worst_overlap.native_capture_vs_native_direct.max_abs,
            Some(1.25)
        );
        drop(lookup);
        source.execute("ROLLBACK", ()).await?;
        target.execute("ROLLBACK", ()).await?;
        Ok(())
    }
}
