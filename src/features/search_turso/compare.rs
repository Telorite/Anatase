//! Staging-only comparison: live PostgreSQL retains the response contract.
//! No result, identifier, query, or raw diagnostic from the shadow reaches the caller.
use super::TursoSearchReadModel;
use crate::features::chat_read_api::types::{
    MessageMatch, MessageSearchPage, MessageSearchRequest,
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Comparison {
    pub primary_count: i64,
    pub shadow_count: i64,
    pub primary_page: usize,
    pub shadow_page: usize,
    pub matching_ids: usize,
    pub same_order: bool,
    pub same_pagination: bool,
    pub exact_locale_verified: Option<bool>,
}

pub(crate) async fn compare(
    model: &TursoSearchReadModel,
    request: &MessageSearchRequest,
    primary: &MessageSearchPage,
) -> anyhow::Result<Option<Comparison>> {
    // Do not guess parity on lexical/semantic modes or page sizes not yet
    // covered by this model. Unsupported filters are rejected by the model.
    if !matches!(
        request.match_mode,
        MessageMatch::FullText
            | MessageMatch::AnyTerms
            | MessageMatch::Literal
            | MessageMatch::WholeWord
    ) || request.limit > 100
    {
        return Ok(None);
    }
    let shadow = model.search_messages(request, None).await?;
    let ids = |page: &MessageSearchPage| {
        page.messages
            .iter()
            .map(|message| message.message_id)
            .collect::<Vec<_>>()
    };
    let primary_ids = ids(primary);
    let shadow_ids = ids(&shadow);
    let matching_ids = primary_ids
        .iter()
        .filter(|id| shadow_ids.contains(id))
        .count();
    Ok(Some(Comparison {
        primary_count: primary.total_count,
        shadow_count: shadow.total_count,
        primary_page: primary_ids.len(),
        shadow_page: shadow_ids.len(),
        matching_ids,
        exact_locale_verified: matches!(
            request.match_mode,
            MessageMatch::Literal | MessageMatch::WholeWord
        )
        .then(|| model.exact_locale_verified()),
        same_order: primary_ids == shadow_ids,
        same_pagination: primary.has_more == shadow.has_more
            && primary.next_offset == shadow.next_offset
            && primary.scan_limit_reached == shadow.scan_limit_reached,
    }))
}

/// Semantic candidate diagnostics; this is not a claim that BM25, trigram
/// matching and PG weighted hybrid ranking are interchangeable. No IDs or
/// vectors are logged, and PostgreSQL remains the response authority.
#[derive(Debug)]
pub(crate) struct HybridComparison {
    pub pg_vector_candidates: usize,
    pub turso_vector_candidates: usize,
    pub overlapping_candidates: usize,
    pub recall_against_pg: Option<f64>,
    pub max_score_delta: Option<f64>,
    pub same_candidate_order: bool,
    pub pg_hybrid_page_len: usize,
    pub native_lexical_page_len: usize,
    pub pg_hybrid_vs_native_lexical_overlap: usize,
}

pub(crate) async fn compare_hybrid(
    model: &TursoSearchReadModel,
    request: &MessageSearchRequest,
    primary: &MessageSearchPage,
    trace: &crate::features::chat_read_api::service::SemanticTrace,
) -> anyhow::Result<HybridComparison> {
    anyhow::ensure!(
        request.match_mode == MessageMatch::Hybrid,
        "hybrid request required"
    );
    let candidates = model.semantic_candidates(request, &trace.query).await?;
    let pg = trace
        .candidates
        .iter()
        .map(|candidate| (candidate.message_id, candidate.score))
        .collect::<std::collections::BTreeMap<_, _>>();
    anyhow::ensure!(
        pg.len() == trace.candidates.len(),
        "duplicate PG semantic candidate"
    );
    let mut overlap = 0usize;
    let mut max_delta: Option<f64> = None;
    for native in &candidates {
        if let Some(score) = pg.get(&native.message_id) {
            overlap += 1;
            let delta = (score - native.score).abs();
            max_delta = Some(max_delta.map_or(delta, |old| old.max(delta)));
        }
    }
    let mut lexical_request = request.clone();
    lexical_request.match_mode = MessageMatch::FullText;
    let lexical = model.search_messages(&lexical_request, None).await?;
    let native_ids = lexical
        .messages
        .iter()
        .map(|m| m.message_id)
        .collect::<std::collections::BTreeSet<_>>();
    let pg_vector_order = trace
        .candidates
        .iter()
        .map(|c| c.message_id)
        .collect::<Vec<_>>();
    let native_vector_order = candidates.iter().map(|c| c.message_id).collect::<Vec<_>>();
    Ok(HybridComparison {
        pg_vector_candidates: trace.candidates.len(),
        turso_vector_candidates: candidates.len(),
        overlapping_candidates: overlap,
        recall_against_pg: if pg.is_empty() {
            None
        } else {
            Some(overlap as f64 / pg.len() as f64)
        },
        max_score_delta: max_delta,
        same_candidate_order: pg_vector_order == native_vector_order,
        pg_hybrid_page_len: primary.messages.len(),
        native_lexical_page_len: lexical.messages.len(),
        pg_hybrid_vs_native_lexical_overlap: primary
            .messages
            .iter()
            .filter(|message| native_ids.contains(&message.message_id))
            .count(),
    })
}
