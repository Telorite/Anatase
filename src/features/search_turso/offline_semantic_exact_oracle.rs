//! Explicit, private offline diagnostic. The same captured PG query is run
//! with its ordinary planner and a sequential-only transaction-local plan.
//! No result identities or plan details are retained or printed.
use crate::features::chat_read_api::{
    service::{
        MAX_SEMANTIC_CANDIDATES, SemanticCandidate, SemanticPlanAggregate, SemanticTrace,
        search_messages_prepared_with_plan,
    },
    types::MessageSearchRequest,
};
use crate::features::search_turso::TursoSearchReadModel;
use anyhow::{Context, ensure};
use sqlx::PgPool;
use std::collections::BTreeMap;

// A diagnostic bucket, not a policy or mathematical equality. Based on the
// previous actual observed maximum overlap error ~1.2551e-6; keep separate
// from exact f32 equality and do not chain through adjacent scores.
const NEAR: f64 = 1.5e-6;

#[derive(Debug, Default, PartialEq)]
struct PairAggregate {
    reference_count: usize,
    candidate_count: usize,
    overlap: usize,
    recall: Option<f64>,
    exact_order: bool,
    common_order: bool,
    reference_real_cutoff: Option<f64>,
    missing_real_cutoff: usize,
    missing_near_cutoff: usize,
    missing_above_cutoff: usize,
    extra_real_cutoff: usize,
    extra_near_cutoff: usize,
    extra_outside_cutoff: usize,
    common_pair_inversions: usize,
    reference_real_tie_inversions: usize,
    near_score_inversions: usize,
    strict_score_inversions: usize,
    native_order_differs_from_own_real_id_order: bool,
}

fn map(candidates: &[SemanticCandidate]) -> anyhow::Result<BTreeMap<i32, (usize, f64)>> {
    ensure!(
        candidates.len() <= MAX_SEMANTIC_CANDIDATES as usize,
        "semantic cap exceeded"
    );
    let mut result = BTreeMap::new();
    for (position, c) in candidates.iter().enumerate() {
        ensure!(
            c.score.is_finite() && (0.0..=1.00001).contains(&c.score),
            "invalid semantic score"
        );
        ensure!(
            result.insert(c.message_id, (position, c.score)).is_none(),
            "duplicate semantic candidate"
        );
    }
    Ok(result)
}

fn classify(
    reference: &[SemanticCandidate],
    candidate: &[SemanticCandidate],
) -> anyhow::Result<PairAggregate> {
    let r = map(reference)?;
    let c = map(candidate)?;
    let common = reference
        .iter()
        .filter(|x| c.contains_key(&x.message_id))
        .collect::<Vec<_>>();
    let cutoff = (reference.len() == MAX_SEMANTIC_CANDIDATES as usize)
        .then(|| reference.iter().map(|x| x.score).reduce(f64::min))
        .flatten();
    let mut out = PairAggregate {
        reference_count: reference.len(),
        candidate_count: candidate.len(),
        overlap: common.len(),
        recall: if reference.is_empty() {
            None
        } else {
            Some(common.len() as f64 / reference.len() as f64)
        },
        exact_order: reference
            .iter()
            .map(|x| x.message_id)
            .eq(candidate.iter().map(|x| x.message_id)),
        common_order: common.iter().map(|x| x.message_id).eq(candidate
            .iter()
            .filter(|x| r.contains_key(&x.message_id))
            .map(|x| x.message_id)),
        reference_real_cutoff: cutoff,
        ..Default::default()
    };
    for x in reference.iter().filter(|x| !c.contains_key(&x.message_id)) {
        if cutoff == Some(x.score) {
            out.missing_real_cutoff += 1;
        } else if cutoff.is_some_and(|s| (s - x.score).abs() <= NEAR) {
            out.missing_near_cutoff += 1;
        } else {
            out.missing_above_cutoff += 1;
        }
    }
    for x in candidate.iter().filter(|x| !r.contains_key(&x.message_id)) {
        if cutoff == Some(x.score) {
            out.extra_real_cutoff += 1;
        } else if cutoff.is_some_and(|s| (s - x.score).abs() <= NEAR) {
            out.extra_near_cutoff += 1;
        } else {
            out.extra_outside_cutoff += 1;
        }
    }
    for (i, a) in common.iter().enumerate() {
        for b in &common[i + 1..] {
            let (pa, sa) = c[&a.message_id];
            let (pb, sb) = c[&b.message_id];
            if pa < pb {
                continue;
            }
            out.common_pair_inversions += 1;
            if a.score == b.score {
                out.reference_real_tie_inversions += 1;
            } else if (a.score - b.score).abs() <= NEAR || (sa - sb).abs() <= NEAR {
                out.near_score_inversions += 1;
            } else {
                out.strict_score_inversions += 1;
            }
        }
    }
    out.native_order_differs_from_own_real_id_order = candidate.windows(2).any(|w| {
        w[0].score < w[1].score || (w[0].score == w[1].score && w[0].message_id < w[1].message_id)
    });
    Ok(out)
}

#[derive(Debug)]
#[allow(dead_code)] // numeric fields are intentionally emitted only via the private aggregate Debug report
pub(super) struct ExactOracleProbe {
    ordinary_plan: SemanticPlanAggregate,
    sequential_plan: SemanticPlanAggregate,
    ordinary_replay_unchanged: bool,
    sequential_vs_ordinary: PairAggregate,
    sequential_vs_native: PairAggregate,
    ordinary_vs_native: PairAggregate,
    ordinary_ms: u128,
    sequential_ms: u128,
}

pub(super) async fn exact_oracle(
    pool: &PgPool,
    model: &TursoSearchReadModel,
    request: &MessageSearchRequest,
    trace: &SemanticTrace,
) -> anyhow::Result<ExactOracleProbe> {
    // Only the enclosing offline wrapper validates socket, clone identity,
    // frozen watermark, original read-only artifact and disposable index.
    let start = std::time::Instant::now();
    let (ordinary, ordinary_plan) = search_messages_prepared_with_plan(
        pool,
        model.scope_chat_id,
        request,
        trace.query.clone(),
        false,
    )
    .await?;
    let ordinary_ms = start.elapsed().as_millis();
    let start = std::time::Instant::now();
    let (sequential, sequential_plan) = search_messages_prepared_with_plan(
        pool,
        model.scope_chat_id,
        request,
        trace.query.clone(),
        true,
    )
    .await?;
    let sequential_ms = start.elapsed().as_millis();
    let ordinary = ordinary
        .semantic
        .context("missing ordinary captured candidates")?;
    let sequential = sequential
        .semantic
        .context("missing sequential captured candidates")?;
    let native = model.semantic_candidates(request, &trace.query).await?;
    let ordinary_replay_unchanged = ordinary
        .candidates
        .iter()
        .map(|c| (c.message_id, c.score.to_bits()))
        .eq(trace
            .candidates
            .iter()
            .map(|c| (c.message_id, c.score.to_bits())));
    Ok(ExactOracleProbe {
        ordinary_plan,
        sequential_plan,
        ordinary_replay_unchanged,
        sequential_vs_ordinary: classify(&sequential.candidates, &ordinary.candidates)?,
        sequential_vs_native: classify(&sequential.candidates, &native)?,
        ordinary_vs_native: classify(&ordinary.candidates, &native)?,
        ordinary_ms,
        sequential_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::chat_read_api::service::semantic_plan_aggregate;
    fn c(id: i32, score: f64) -> SemanticCandidate {
        SemanticCandidate {
            message_id: id,
            score,
        }
    }
    #[test]
    fn planted_cutoff_and_order_classes_do_not_hide_strict_disagreement() -> anyhow::Result<()> {
        let cap = MAX_SEMANTIC_CANDIDATES as i32;
        let mut reference = (1..=cap)
            .rev()
            .map(|id| c(id, if id >= 5 { 0.8 } else { 0.7 }))
            .collect::<Vec<_>>();
        reference[0].score = 0.95;
        reference[1].score = 0.90;
        reference[2].score = 0.90;
        reference[3].score = 0.899999;
        let mut candidate = reference.clone();
        candidate.swap(0, 1); // strict
        candidate.swap(0, 2); // exact tie
        candidate.swap(2, 3); // near
        candidate.retain(|x| x.message_id != 1 && x.message_id != 5);
        candidate.push(c(cap + 1, 0.7));
        candidate.push(c(cap + 2, 0.65));
        let report = classify(&reference, &candidate)?;
        assert_eq!(report.overlap, (cap - 2) as usize);
        assert_eq!(
            (report.missing_real_cutoff, report.missing_above_cutoff),
            (1, 1)
        );
        assert_eq!(
            (report.extra_real_cutoff, report.extra_outside_cutoff),
            (1, 1)
        );
        assert!(
            report.reference_real_tie_inversions > 0
                && report.near_score_inversions > 0
                && report.strict_score_inversions > 0
        );
        assert_eq!(
            report.common_pair_inversions,
            report.reference_real_tie_inversions
                + report.near_score_inversions
                + report.strict_score_inversions
        );
        assert!(!report.common_order && !report.exact_order);
        Ok(())
    }
    #[test]
    fn plan_counts_semantic_subtree_only() {
        let report = semantic_plan_aggregate(
            &serde_json::json!([{"Plan":{"Node Type":"Nested Loop","Plans":[{"Subplan Name":"CTE semantic_candidates","Node Type":"Limit","Plans":[{"Node Type":"Sort","Plans":[{"Node Type":"Seq Scan"}]}]},{"Node Type":"Index Scan","Index Name":"telegram_message_embeddings_gemma2_ready_hnsw_idx"}]}}]),
        );
        assert_eq!(
            report,
            SemanticPlanAggregate {
                semantic_ctes: 1,
                seq_scans: 1,
                sorts: 1,
                index_scans: 0,
                hnsw_scans: 0
            }
        );
        let report = semantic_plan_aggregate(
            &serde_json::json!([{"Plan":{"Node Type":"Nested Loop","Plans":[{"Subplan Name":"CTE semantic_candidates","Node Type":"Limit","Plans":[{"Node Type":"Index Scan","Index Name":"telegram_message_embeddings_gemma2_ready_hnsw_idx"}]}]}}]),
        );
        assert_eq!(
            report,
            SemanticPlanAggregate {
                semantic_ctes: 1,
                seq_scans: 0,
                sorts: 0,
                index_scans: 1,
                hnsw_scans: 1
            }
        );
    }
}
