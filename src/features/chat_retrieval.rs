use std::collections::BTreeMap;

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::config::Config;
use crate::features::jobs::{
    claim::CasResult,
    policy::{CHAT_EMBEDDING_LEASE, CHAT_EMBEDDING_RETRY},
};
use crate::features::memory::embedding::{
    CHAT_EMBEDDING_DIMENSIONS, embed_chat_documents_batch_using, embed_chat_queries_batch,
    pgvector_literal_for_dimensions,
};
use crate::features::search::types::ResearchPlan;

pub(crate) const SHADOW_CANDIDATE_LIMIT: i64 = 12;
const MAX_CANDIDATES_PER_SIGNAL: usize = 4;
const PRECISE_LITERAL_SCORE: f64 = 1.0;
const BROAD_LITERAL_SCORE: f64 = 0.2;

#[derive(Clone, Debug, Serialize)]
pub struct RetrievalCandidate {
    pub message_id: i32,
    pub text: String,
    pub semantic_score: f64,
    pub lexical_score: f64,
    pub exact_score: f64,
    pub freshness_score: f64,
    pub total_score: f64,
}

#[derive(Debug, Serialize)]
pub struct ExpandedChatContext {
    pub anchor_message_id: i32,
    pub kind: &'static str,
    pub messages: Vec<crate::features::chat_search::ChatMessage>,
}

pub(crate) const SHADOW_CONTEXT_LIMIT: usize = 4;

/// Determine which bounded context reader to use. This is the ordinary
/// internal shadow-retrieval policy, not a public authorization decision.
/// Preserve the original raw archive relationship predicate, order, and
/// duplicate anchors; the context reader still applies its visibility rules.
pub(crate) async fn pg_shadow_context_kinds(
    pool: &PgPool,
    chat_id: i64,
    anchors: &[i32],
) -> anyhow::Result<Vec<bool>> {
    anyhow::ensure!(
        anchors.len() <= SHADOW_CONTEXT_LIMIT,
        "too many shadow anchors"
    );
    let kinds = sqlx::query_scalar::<_, bool>(
        "select exists (select 1 from telegram_messages m where m.chat_id = $1 and m.message_id = anchor.message_id and (m.reply_to_message_id is not null or exists (select 1 from telegram_messages child where child.chat_id = m.chat_id and child.reply_to_message_id = m.message_id))) from unnest($2::int[]) with ordinality as anchor(message_id, position) order by anchor.position",
    )
    .bind(chat_id)
    .bind(anchors)
    .fetch_all(pool)
    .await?;
    anyhow::ensure!(
        kinds.len() == anchors.len(),
        "shadow context cardinality mismatch"
    );
    Ok(kinds)
}

pub async fn expand_shadow_contexts(
    pool: &PgPool,
    chat_id: i64,
    candidates: &[RetrievalCandidate],
) -> anyhow::Result<Vec<ExpandedChatContext>> {
    let mut contexts = Vec::new();
    let anchors = candidates
        .iter()
        .take(SHADOW_CONTEXT_LIMIT)
        .map(|c| c.message_id)
        .collect::<Vec<_>>();
    let kinds = pg_shadow_context_kinds(pool, chat_id, &anchors).await?;
    for (message_id, belongs_to_thread) in anchors.into_iter().zip(kinds) {
        let (kind, messages) = if belongs_to_thread {
            let (messages, _truncated) =
                crate::features::chat_search::reply_thread(pool, chat_id, message_id).await?;
            ("reply_thread", messages)
        } else {
            (
                "neighbor_context",
                crate::features::chat_search::message_context(pool, chat_id, message_id, 3, 3)
                    .await?,
            )
        };
        contexts.push(ExpandedChatContext {
            anchor_message_id: message_id,
            kind,
            messages,
        });
    }
    Ok(contexts)
}

pub async fn run_shadow_retrieval(
    pool: &PgPool,
    config: &Config,
    chat_id: i64,
    plan: &ResearchPlan,
) -> anyhow::Result<Vec<RetrievalCandidate>> {
    if !config.chat_retrieval_shadow_enabled {
        return Ok(Vec::new());
    }
    let mut candidates = BTreeMap::new();
    let semantic_queries = plan
        .chat_semantic_queries
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    // Embedding failure must not abort the lexical/exact paths, which
    // need only SQL. Degrade to lexical-only for this run.
    match embed_chat_queries_batch(config, &semantic_queries).await {
        Ok(embeddings) => {
            for embedding in embeddings {
                match pgvector_literal_for_dimensions(&embedding, CHAT_EMBEDDING_DIMENSIONS) {
                    Ok(literal) => merge_candidates(
                        &mut candidates,
                        load_semantic_candidates(pool, chat_id, &literal, config).await?,
                    ),
                    Err(err) => {
                        crate::engine::diagnose("chat_retrieval_embedding_literal", &err);
                        continue;
                    }
                }
            }
        }
        Err(err) => {
            crate::engine::diagnose("chat_retrieval_embedding", &err);
            tracing::warn!(
                chat_id,
                "chat retrieval embedding failed; continuing with lexical candidates"
            );
        }
    }
    for query in &plan.chat_semantic_queries {
        merge_candidates(
            &mut candidates,
            load_lexical_candidates(pool, chat_id, query, config, false).await?,
        );
    }
    for term in &plan.chat_lexical_terms {
        for variant in literal_variants(term) {
            merge_candidates(
                &mut candidates,
                load_lexical_candidates(pool, chat_id, &variant, config, true).await?,
            );
        }
    }
    let mut candidates = candidates.into_values().collect::<Vec<_>>();
    for candidate in &mut candidates {
        candidate.freshness_score = geometric_freshness(
            candidate.freshness_score,
            config.chat_retrieval_half_life_days,
        );
        candidate.total_score = candidate.semantic_score
            + candidate.lexical_score
            + candidate.exact_score
            + candidate.freshness_score;
    }
    candidates.sort_by(|left, right| right.total_score.total_cmp(&left.total_score));
    Ok(select_diverse_candidates(
        candidates,
        SHADOW_CANDIDATE_LIMIT as usize,
    ))
}

fn select_diverse_candidates(
    candidates: Vec<RetrievalCandidate>,
    limit: usize,
) -> Vec<RetrievalCandidate> {
    let mut selected = Vec::new();
    let mut semantic_count = 0;
    let mut lexical_count = 0;
    let mut exact_count = 0;

    for candidate in &candidates {
        let semantic_available =
            candidate.semantic_score > 0.0 && semantic_count < MAX_CANDIDATES_PER_SIGNAL;
        let lexical_available =
            candidate.lexical_score > 0.0 && lexical_count < MAX_CANDIDATES_PER_SIGNAL;
        let exact_available =
            candidate.exact_score > 0.0 && exact_count < MAX_CANDIDATES_PER_SIGNAL;
        if !(semantic_available || lexical_available || exact_available) {
            continue;
        }
        if candidate.semantic_score > 0.0 {
            semantic_count += 1;
        }
        if candidate.lexical_score > 0.0 {
            lexical_count += 1;
        }
        if candidate.exact_score > 0.0 {
            exact_count += 1;
        }
        selected.push(candidate.clone());
    }

    selected.truncate(limit);
    selected
}

fn merge_candidates(
    candidates: &mut BTreeMap<i32, RetrievalCandidate>,
    found: Vec<RetrievalCandidate>,
) {
    for candidate in found {
        candidates
            .entry(candidate.message_id)
            .and_modify(|current| {
                current.semantic_score = current.semantic_score.max(candidate.semantic_score);
                current.lexical_score = current.lexical_score.max(candidate.lexical_score);
                current.exact_score = current.exact_score.max(candidate.exact_score);
            })
            .or_insert(candidate);
    }
}

async fn load_semantic_candidates(
    pool: &PgPool,
    chat_id: i64,
    embedding: &str,
    config: &Config,
) -> anyhow::Result<Vec<RetrievalCandidate>> {
    load_candidates(pool, chat_id, embedding, config, "semantic", 0.0).await
}

async fn load_lexical_candidates(
    pool: &PgPool,
    chat_id: i64,
    query: &str,
    config: &Config,
    exact: bool,
) -> anyhow::Result<Vec<RetrievalCandidate>> {
    let exact_score = if exact {
        literal_match_score(query)
    } else {
        Default::default()
    };
    load_candidates(
        pool,
        chat_id,
        query,
        config,
        if exact { "exact" } else { "lexical" },
        exact_score,
    )
    .await
}

async fn load_candidates(
    pool: &PgPool,
    chat_id: i64,
    query: &str,
    config: &Config,
    kind: &str,
    exact_score: f64,
) -> anyhow::Result<Vec<RetrievalCandidate>> {
    let rows = sqlx::query(r#"
        select m.message_id, m.text,
               (extract(epoch from (now() - m.created_at)) / 86400.0)::double precision as age_days,
               (case when $5 = 'semantic' then 1.0 - (e.embedding <=> $2::vector) else 0.0 end)::double precision as semantic_score,
               (case when $5 = 'lexical' then greatest(ts_rank_cd(to_tsvector('russian', m.text), websearch_to_tsquery('russian', $2)), ts_rank_cd(to_tsvector('simple', m.text), websearch_to_tsquery('simple', $2))) else 0.0 end)::double precision as lexical_score,
               (case when $5 = 'exact' then $6 else 0.0 end)::double precision as exact_score
        from telegram_messages m
        left join telegram_message_embeddings_gemma2 e on e.chat_id = m.chat_id and e.message_id = m.message_id and e.status = 'ready'
        left join telegram_user_profiles p on p.telegram_user_id = m.user_id
        where m.chat_id = $1 and m.created_at >= now() - ($3 * interval '1 day')
          and m.deleted_by_bot_at is null and m.spam_marked_at is null and m.is_automatic_forward = false
          and m.user_id is not null and coalesce(p.is_bot, false) = false
          and (($5 = 'semantic' and e.embedding is not null) or ($5 = 'lexical' and (to_tsvector('russian', m.text) @@ websearch_to_tsquery('russian', $2) or to_tsvector('simple', m.text) @@ websearch_to_tsquery('simple', $2))) or ($5 = 'exact' and m.text ~* $2))
        order by case when $5 = 'semantic' then e.embedding <=> $2::vector end, lexical_score desc, m.created_at desc, case when $5 in ('exact', 'semantic') then m.message_id end desc
        limit $4
    "#).bind(chat_id).bind(query).bind(config.chat_retrieval_window_days.clamp(1, 90)).bind(SHADOW_CANDIDATE_LIMIT).bind(kind).bind(exact_score).fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|row| RetrievalCandidate {
            message_id: row.get("message_id"),
            text: row.get("text"),
            semantic_score: row.get("semantic_score"),
            lexical_score: row.get("lexical_score"),
            exact_score: row.get("exact_score"),
            freshness_score: row.get("age_days"),
            total_score: 0.0,
        })
        .collect())
}

/// Prepared exact-literal lane shared with the native scoped archive. This
/// is only one of the three shadow retrieval signals, not an implicit
/// fallback that would silently omit semantic or lexical candidates.
#[cfg(all(feature = "turso-ops", feature = "search-turso"))]
pub(crate) struct NativeExactLiteral {
    pub(crate) matcher: crate::features::lexical_profile::PgRegexSubstringMatcher,
    pub(crate) score: f64,
}

#[cfg(all(feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn prepare_native_exact_literals(
    profile: crate::features::lexical_profile::PgWholeWordProfile,
    terms: &[String],
) -> anyhow::Result<Vec<NativeExactLiteral>> {
    anyhow::ensure!(terms.len() <= 8 && terms.iter().all(|term| term.chars().count() <= crate::features::search::types::MAX_QUERY_CHARS), "shadow literal plan exceeds bounds");
    let mut result = Vec::new();
    for term in terms {
        for raw in raw_literal_variants(term) {
            result.push(NativeExactLiteral {
                matcher: crate::features::lexical_profile::PgRegexSubstringMatcher::new(
                    profile, &raw,
                ),
                // Score the escaped pattern, as the existing PG lane does.
                score: literal_match_score(&regex_escape(&raw)),
            });
        }
    }
    Ok(result)
}

fn literal_match_score(term: &str) -> f64 {
    let words = term.split_whitespace().count();
    let has_digit = term.chars().any(|character| character.is_ascii_digit());
    let has_identifier_punctuation = term.contains(['+', '_', '-']);
    if words >= 2 || has_digit || has_identifier_punctuation {
        PRECISE_LITERAL_SCORE
    } else {
        BROAD_LITERAL_SCORE
    }
}

/// Reproduce PG16's decimal `extract(epoch from interval) / 86400.0`
/// conversion for an integral microsecond interval. A direct f64 division
/// can differ by one ULP after PostgreSQL rounds the NUMERIC quotient.
#[cfg(all(feature = "turso-ops", feature = "search-turso"))]
pub(crate) fn pg_shadow_age_days(micros: i64) -> f64 {
    let abs = u128::from(micros.unsigned_abs());
    if abs == 0 {
        return 0.0;
    }
    // Epoch seconds have six decimal places; PostgreSQL NUMERIC groups
    // digits in base 10000. 86400.0 has leading group 8 at weight 1.
    let (mut leading, mut weight) = (abs, 0_i32);
    let mut unit = 1_000_000_u128;
    while leading < unit {
        leading *= 10_000;
        weight -= 1;
    }
    while leading >= unit * 10_000 {
        unit *= 10_000;
        weight += 1;
    }
    let first = leading / unit;
    let quotient_weight = weight - 1 - i32::from(first <= 8);
    let scale = (16 - 4 * quotient_weight).max(6) as u32;
    let divisor = 86_400_000_000_u128;
    // The chosen scale tracks the magnitude, so the scaled numerator fits
    // u128 for every i64 microsecond interval. PG NUMERIC rounds ties away.
    let scaled = abs * 10_u128.pow(scale);
    let rounded = (scaled + divisor / 2) / divisor;
    let sign = if micros < 0 { "-" } else { "" };
    format!("{sign}{rounded}e-{scale}")
        .parse::<f64>()
        .expect("finite decimal age")
}

#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
#[test]
fn pg_shadow_age_matches_decimal_rounding() {
    // Independently observed PostgreSQL 16 numeric division results.
    let rows = [
        (-2624394956235_i64, -30.37494162309028_f64),
        (-199505967405, -2.309096844965278),
        (164741003919, 1.9067245823958332),
        (-137086062186, -1.586644238263889),
        (1, 1.1574074074074074e-11),
        (0, 0.0),
        (86400000000, 1.0),
    ];
    for (micros, pg) in rows {
        assert_eq!(pg_shadow_age_days(micros).to_bits(), pg.to_bits());
    }
}

pub fn geometric_freshness(age_days: f64, half_life_days: f64) -> f64 {
    2_f64.powf(-age_days.max(0.0) / half_life_days.max(0.1))
}

pub fn literal_variants(term: &str) -> Vec<String> {
    raw_literal_variants(term)
        .iter()
        .map(|value| regex_escape(value))
        .collect()
}

fn raw_literal_variants(term: &str) -> Vec<String> {
    let normalized = crate::text::normalize_cyrillic_homoglyphs(term);
    let mut variants = vec![
        term.to_string(),
        transliterate_latin(term),
        normalized.clone(),
    ];
    variants.push(transliterate_latin(&normalized));
    // Cyrillic terms often make several variants identical; dedup before
    // they multiply into identical SQL queries per term.
    let mut deduped: Vec<String> = Vec::new();
    for value in variants.into_iter().filter(|value| !value.is_empty()) {
        if !deduped.contains(&value) {
            deduped.push(value);
        }
    }
    deduped
}

fn regex_escape(value: &str) -> String {
    value
        .chars()
        .flat_map(|ch| {
            if "\\.^$|()[]{}*+?".contains(ch) {
                vec!['\\', ch]
            } else {
                vec![ch]
            }
        })
        .collect()
}

fn transliterate_latin(value: &str) -> String {
    value
        .chars()
        .map(|ch| match ch.to_ascii_lowercase() {
            'a' => "а".to_string(),
            'b' => "б".to_string(),
            'c' => "к".to_string(),
            'd' => "д".to_string(),
            'e' => "е".to_string(),
            'f' => "ф".to_string(),
            'g' => "г".to_string(),
            'h' => "х".to_string(),
            'i' => "и".to_string(),
            'j' => "дж".to_string(),
            'k' => "к".to_string(),
            'l' => "л".to_string(),
            'm' => "м".to_string(),
            'n' => "н".to_string(),
            'o' => "о".to_string(),
            'p' => "п".to_string(),
            'q' => "к".to_string(),
            'r' => "р".to_string(),
            's' => "с".to_string(),
            't' => "т".to_string(),
            'u' => "у".to_string(),
            'v' => "в".to_string(),
            'w' => "в".to_string(),
            'x' => "кс".to_string(),
            'y' => "й".to_string(),
            'z' => "з".to_string(),
            _ => ch.to_string(),
        })
        .collect()
}

#[derive(Debug)]
pub struct EmbeddingJob {
    pub chat_id: i64,
    pub message_id: i32,
    pub text: String,
    pub attempts: i32,
    /// A durable non-reused claim token, independent from retry attempts.
    pub claim_generation: i64,
    /// Exact stored source revision. Not logged or sent to the provider.
    pub revision_raw: String,
    pub revision_edited_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub async fn enqueue_message_embedding_if_enabled(
    pool: &PgPool,
    embeddings_enabled: bool,
    chat_id: i64,
    message_id: i32,
) -> anyhow::Result<()> {
    if !embeddings_enabled {
        return Ok(());
    }

    enqueue_message_embedding(pool, chat_id, message_id).await
}

pub async fn enqueue_message_embedding(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        insert into telegram_message_embeddings_gemma2 (chat_id, message_id, status)
        select m.chat_id, m.message_id, 'pending'
        from telegram_messages m
        left join telegram_user_profiles p on p.telegram_user_id = m.user_id
        where m.chat_id = $1
          and m.message_id = $2
          and nullif(trim(m.text), '') is not null
          and m.user_id is not null
          and coalesce(p.is_bot, false) = false
          and m.is_automatic_forward = false
          and m.deleted_by_bot_at is null
          and m.spam_marked_at is null
        on conflict (chat_id, message_id) do update set
            embedding = null,
            embedding_model = null,
            status = 'pending',
            attempts = 0,
            next_attempt_at = now(),
            processing_started_at = null,
            lease_expires_at = null,
            error_kind = null,
            updated_at = now()
        where telegram_message_embeddings_gemma2.status <> 'processing'
        "#,
    )
    .bind(chat_id)
    .bind(message_id)
    .execute(pool)
    .await?;
    Ok(())
}

#[allow(dead_code)] // Used by the standalone resumable backfill binary.
pub async fn enqueue_backfill_batch(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
) -> anyhow::Result<usize> {
    let result = sqlx::query(
        r#"
        insert into telegram_message_embeddings_gemma2 (chat_id, message_id, status)
        select m.chat_id, m.message_id, 'pending'
        from telegram_messages m
        left join telegram_user_profiles p on p.telegram_user_id = m.user_id
        left join telegram_message_embeddings_gemma2 e
          on e.chat_id = m.chat_id and e.message_id = m.message_id
        where m.chat_id = $1
          and e.chat_id is null
          and nullif(trim(m.text), '') is not null
          and m.user_id is not null
          and coalesce(p.is_bot, false) = false
          and m.is_automatic_forward = false
          and m.deleted_by_bot_at is null
          and m.spam_marked_at is null
        order by m.created_at asc, m.message_id asc
        limit $2
        on conflict do nothing
        "#,
    )
    .bind(chat_id)
    .bind(limit.clamp(1, 1_000))
    .execute(pool)
    .await?;
    Ok(result.rows_affected() as usize)
}

/// Actual same-owner authored synthetic Gemma worker. Real lease transitions
/// and durable checkpoint publication, but deterministic local embedding only.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn process_actual_synthetic_embedding(
    state: &crate::state::AppState,
) -> anyhow::Result<()> {
    state
        .actual_receipt_owner()?
        .process_actual_synthetic_gemma(&state.config)
        .await
}

pub async fn process_next_embedding_batch(pool: &PgPool, config: &Config) -> anyhow::Result<bool> {
    process_embedding_batch(EmbeddingStore::Postgres(pool), config, None).await
}

#[derive(Clone, Copy)]
enum EmbeddingStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(feature = "turso-ops")]
    Native(&'a crate::db::telegram::TursoArchiveRepository),
    #[cfg(feature = "turso-ops")]
    #[allow(dead_code)]
    NativeData(&'a crate::db::telegram::OrdinaryGemma2QueueData),
}
impl EmbeddingStore<'_> {
    async fn claim(self, batch: usize) -> anyhow::Result<Vec<EmbeddingJob>> {
        match self {
            Self::Postgres(pool) => claim_embedding_jobs(pool, batch).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.claim_gemma2_jobs(batch).await,
            #[cfg(feature = "turso-ops")]
            Self::NativeData(repo) => repo.claim_gemma2_jobs(batch).await,
        }
    }
    async fn ready(
        self,
        job: &EmbeddingJob,
        embedding: &[f32],
        model: &str,
    ) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_embedding_ready(pool, job, embedding, model).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.mark_gemma2_ready(job, embedding, model).await,
            #[cfg(feature = "turso-ops")]
            Self::NativeData(repo) => repo.mark_gemma2_ready(job, embedding, model).await,
        }
    }
    async fn failed(self, job: &EmbeddingJob, error_kind: &str) -> anyhow::Result<CasResult> {
        match self {
            Self::Postgres(pool) => mark_embedding_failed(pool, job, error_kind).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.mark_gemma2_failed(job, error_kind).await,
            #[cfg(feature = "turso-ops")]
            Self::NativeData(repo) => repo.mark_gemma2_failed(job, error_kind).await,
        }
    }
}

async fn process_embedding_batch(
    store: EmbeddingStore<'_>,
    config: &Config,
    client: Option<&reqwest::Client>,
) -> anyhow::Result<bool> {
    let jobs = store
        .claim(config.chat_retrieval_embedding_batch_size)
        .await?;
    if jobs.is_empty() {
        return Ok(false);
    }

    let texts = jobs.iter().map(|job| job.text.as_str()).collect::<Vec<_>>();
    match embed_chat_documents_batch_using(config, &texts, client).await {
        Ok(embeddings) if embedding_batch_matches_claimed_jobs(&jobs, &embeddings) => {
            for (job, embedding) in jobs.iter().zip(embeddings) {
                if store
                    .ready(job, &embedding, &config.chat_retrieval_embedding_model)
                    .await?
                    != CasResult::Applied
                {
                    tracing::debug!(
                        chat_id = job.chat_id,
                        message_id = job.message_id,
                        "chat retrieval embedding ready finalization discarded stale claim/source"
                    );
                }
            }
        }
        Ok(embeddings) => {
            tracing::warn!(
                claimed_jobs = jobs.len(),
                returned_embeddings = embeddings.len(),
                "chat retrieval embedding batch cardinality mismatch"
            );
            finalize_embedding_failures(store, &jobs, "embedding_batch_cardinality").await?;
        }
        Err(err) => {
            tracing::warn!(
                %err,
                jobs = jobs.len(),
                "chat retrieval embedding batch failed; retrying jobs individually"
            );
            retry_embedding_jobs_individually(store, config, &jobs, client).await?;
        }
    }
    Ok(true)
}

async fn retry_embedding_jobs_individually(
    store: EmbeddingStore<'_>,
    config: &Config,
    jobs: &[EmbeddingJob],
    client: Option<&reqwest::Client>,
) -> anyhow::Result<()> {
    for job in jobs {
        let result = embed_chat_documents_batch_using(config, &[job.text.as_str()], client).await;
        match result {
            Ok(mut embeddings) if embeddings.len() == 1 => {
                if store
                    .ready(
                        job,
                        &embeddings.remove(0),
                        &config.chat_retrieval_embedding_model,
                    )
                    .await?
                    != CasResult::Applied
                {
                    tracing::debug!(
                        chat_id = job.chat_id,
                        message_id = job.message_id,
                        "chat retrieval embedding ready finalization discarded stale claim/source"
                    );
                }
            }
            Ok(embeddings) => {
                store.failed(job, "embedding_batch_cardinality").await?;
                tracing::warn!(
                    chat_id = job.chat_id,
                    message_id = job.message_id,
                    returned_embeddings = embeddings.len(),
                    "single chat retrieval embedding returned unexpected cardinality"
                );
            }
            Err(err) => {
                let error_kind = if crate::http::status_code(&err) == Some(429) {
                    "http_429"
                } else {
                    "embedding_failed"
                };
                store.failed(job, error_kind).await?;
                tracing::debug!(
                    %err,
                    chat_id = job.chat_id,
                    message_id = job.message_id,
                    "single chat retrieval embedding failed"
                );
            }
        }
    }
    Ok(())
}

pub async fn claim_embedding_jobs(
    pool: &PgPool,
    batch_size: usize,
) -> anyhow::Result<Vec<EmbeddingJob>> {
    let jobs = claim_pending_embedding_jobs(pool, batch_size).await?;
    if !jobs.is_empty() {
        return Ok(jobs);
    }
    claim_expired_embedding_jobs(pool, batch_size).await
}

async fn claim_pending_embedding_jobs(
    pool: &PgPool,
    batch_size: usize,
) -> anyhow::Result<Vec<EmbeddingJob>> {
    claim_embedding_jobs_matching(
        pool,
        batch_size,
        r#"
            e.status in ('pending', 'retry_wait') and e.next_attempt_at <= now()
        "#,
        "e.next_attempt_at, e.created_at",
    )
    .await
}

async fn claim_expired_embedding_jobs(
    pool: &PgPool,
    batch_size: usize,
) -> anyhow::Result<Vec<EmbeddingJob>> {
    claim_embedding_jobs_matching(
        pool,
        batch_size,
        r#"
            e.status = 'processing' and e.lease_expires_at <= now()
        "#,
        "e.lease_expires_at, e.created_at",
    )
    .await
}

async fn claim_embedding_jobs_matching(
    pool: &PgPool,
    batch_size: usize,
    predicate: &'static str,
    order_by: &'static str,
) -> anyhow::Result<Vec<EmbeddingJob>> {
    // Lock only the actual selected jobs. An idle poll never writes the
    // shared clock; range allocation is the exact selected batch size, in
    // the same transaction, before any lease can escape to a worker.
    let batch_size = batch_size.clamp(1, 64) as i64;
    let mut tx = pool.begin().await?;
    // Both fragments are private static constants, never user-controlled SQL.
    let selection = format!(
        "SELECT e.chat_id,e.message_id FROM telegram_message_embeddings_gemma2 e WHERE ({predicate}) ORDER BY {order_by} FOR UPDATE OF e SKIP LOCKED LIMIT $1"
    );
    let selected: Vec<(i64, i32)> = sqlx::query_as(sqlx::AssertSqlSafe(selection))
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
    if selected.is_empty() {
        tx.commit().await?;
        return Ok(Vec::new());
    }
    let count = i64::try_from(selected.len())?;
    let end:i64=sqlx::query_scalar("UPDATE public.telegram_gemma2_claim_clock SET generation=generation+$1 WHERE singleton=1 AND generation<=9223372036854775807-$1 RETURNING generation").bind(count).fetch_one(&mut *tx).await?;
    let base = end
        .checked_sub(count)
        .filter(|base| *base >= 0)
        .ok_or_else(|| anyhow::anyhow!("Gemma2 claim clock underflow"))?;
    let (chats, ids): (Vec<i64>, Vec<i32>) = selected.into_iter().unzip();
    let sql = r#"
        with candidate as (
            select chat_id,message_id,ordinal from unnest($1::bigint[],$2::integer[]) with ordinality as c(chat_id,message_id,ordinal)
        )
        update telegram_message_embeddings_gemma2 e
        set claim_generation=$3+candidate.ordinal,
            status = case when nullif(trim(m.text), '') is not null
                              and m.user_id is not null
                              and coalesce(p.is_bot, false) = false
                              and m.is_automatic_forward = false
                              and m.deleted_by_bot_at is null
                              and m.spam_marked_at is null
                          then 'processing' else 'ignored' end,
            attempts = case when nullif(trim(m.text), '') is not null
                                and m.user_id is not null
                                and coalesce(p.is_bot, false) = false
                                and m.is_automatic_forward = false
                                and m.deleted_by_bot_at is null
                                and m.spam_marked_at is null
                            then e.attempts + 1 else e.attempts end,
            lease_reclaim_count = e.lease_reclaim_count
                + case when e.status = 'processing' then 1 else 0 end,
            processing_started_at = case when nullif(trim(m.text), '') is not null
                                         and m.user_id is not null
                                         and coalesce(p.is_bot, false) = false
                                         and m.is_automatic_forward = false
                                         and m.deleted_by_bot_at is null
                                         and m.spam_marked_at is null
                                     then now() else null end,
            lease_expires_at = case when nullif(trim(m.text), '') is not null
                                      and m.user_id is not null
                                      and coalesce(p.is_bot, false) = false
                                      and m.is_automatic_forward = false
                                      and m.deleted_by_bot_at is null
                                      and m.spam_marked_at is null
                                  then now() + ($4 * interval '1 second') else null end,
            updated_at = now()
        from candidate
        left join telegram_messages m on m.chat_id = candidate.chat_id and m.message_id = candidate.message_id
        left join telegram_user_profiles p on p.telegram_user_id = m.user_id
        where e.chat_id = candidate.chat_id and e.message_id = candidate.message_id
        returning e.status,e.chat_id,e.message_id,m.text,e.attempts,e.claim_generation,m.raw_json::text as revision_raw,m.edited_at as revision_edited_at
        "#;
    let rows = sqlx::query(sql)
        .bind(chats)
        .bind(ids)
        .bind(base)
        .bind(CHAT_EMBEDDING_LEASE.seconds())
        .fetch_all(&mut *tx)
        .await?;
    let mut jobs = Vec::new();
    for row in rows {
        if row.try_get::<String, _>("status")? == "processing" {
            jobs.push(EmbeddingJob {
                chat_id: row.try_get("chat_id")?,
                message_id: row.try_get("message_id")?,
                text: row.try_get("text")?,
                attempts: row.try_get("attempts")?,
                claim_generation: row.try_get("claim_generation")?,
                revision_raw: row.try_get("revision_raw")?,
                revision_edited_at: row.try_get("revision_edited_at")?,
            });
        }
    }
    tx.commit().await?;
    Ok(jobs)
}

fn embedding_batch_matches_claimed_jobs(jobs: &[EmbeddingJob], embeddings: &[Vec<f32>]) -> bool {
    jobs.len() == embeddings.len()
}

async fn finalize_embedding_failures(
    store: EmbeddingStore<'_>,
    jobs: &[EmbeddingJob],
    error_kind: &str,
) -> anyhow::Result<()> {
    for job in jobs {
        if store.failed(job, error_kind).await? != CasResult::Applied {
            tracing::debug!(
                chat_id = job.chat_id,
                message_id = job.message_id,
                "chat retrieval embedding failure finalization discarded stale claim/source"
            );
        }
    }
    Ok(())
}

/// Finalization owns a generation and current source revision. If another
/// claim replaced it, absolutely no row changes. If this lease still owns
/// an edited/hidden source, discard its result and requeue or ignore it.
async fn finalize_embedding_claim(
    pool: &PgPool,
    job: &EmbeddingJob,
    embedding: Option<String>,
    model: Option<&str>,
    failure: Option<&str>,
) -> anyhow::Result<CasResult> {
    if job.claim_generation <= 0 {
        return Ok(CasResult::LeaseLost);
    }
    let (retry_status, delay) = CHAT_EMBEDDING_RETRY
        .delay_seconds(job.attempts, None)
        .map(|d| ("retry_wait", d))
        .unwrap_or(("failed", 0));
    let row:Option<(String,bool)>=sqlx::query_as(r#"
        with source as (
            select m.chat_id,m.message_id,
                (nullif(trim(m.text),'') is not null and m.user_id is not null and coalesce(p.is_bot,false)=false and m.is_automatic_forward=false and m.deleted_by_bot_at is null and m.spam_marked_at is null) as eligible,
                coalesce(m.text=$3 and m.raw_json::text=$6 and m.edited_at is not distinct from $7,false) as same_revision
            from telegram_messages m left join telegram_user_profiles p on p.telegram_user_id=m.user_id
            where m.chat_id=$1 and m.message_id=$2 for update of m
        )
        update telegram_message_embeddings_gemma2 e set
            embedding=case when source.eligible and source.same_revision and $8::text is not null then $8::text::vector else null end,
            embedding_model=case when source.eligible and source.same_revision and $8::text is not null then $9 else null end,
            status=case when not source.eligible then 'ignored' when not source.same_revision then 'pending' when $8::text is not null then 'ready' else $11 end,
            error_kind=case when source.eligible and source.same_revision and $8::text is null then $10 else null end,
            next_attempt_at=case when not source.eligible or not source.same_revision then now() when $8::text is not null then e.next_attempt_at else now()+($12*interval '1 second') end,
            processing_started_at=null,lease_expires_at=null,updated_at=now()
        from source where e.chat_id=$1 and e.message_id=$2 and e.attempts=$4 and e.claim_generation=$5 and e.status='processing' and source.chat_id=e.chat_id and source.message_id=e.message_id
        returning e.status,(source.eligible and source.same_revision)
    "#).bind(job.chat_id).bind(job.message_id).bind(&job.text).bind(job.attempts).bind(job.claim_generation).bind(&job.revision_raw).bind(job.revision_edited_at).bind(embedding).bind(model).bind(failure).bind(retry_status).bind(delay).fetch_optional(pool).await?;
    Ok(match row {
        None => CasResult::LeaseLost,
        Some((_status, true)) => CasResult::Applied,
        Some((_status, false)) => CasResult::Stale,
    })
}

pub async fn mark_embedding_ready(
    pool: &PgPool,
    job: &EmbeddingJob,
    embedding: &[f32],
    model: &str,
) -> anyhow::Result<CasResult> {
    let embedding = pgvector_literal_for_dimensions(embedding, CHAT_EMBEDDING_DIMENSIONS)?;
    finalize_embedding_claim(pool, job, Some(embedding), Some(model), None).await
}

pub async fn mark_embedding_failed(
    pool: &PgPool,
    job: &EmbeddingJob,
    error_kind: &str,
) -> anyhow::Result<CasResult> {
    finalize_embedding_claim(pool, job, None, None, Some(error_kind)).await
}

use crate::features::jobs::policy::WorkerPollPolicy;
use crate::features::jobs::worker::{
    PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker,
};

/// Select the same owner used by archive ingress. The ordinary runtime is
/// still PG; native execution is available only through the explicitly
/// bound staged profile (never a second open of the source file).
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn process_next_selected_embedding_batch(
    state: &crate::state::AppState,
) -> anyhow::Result<bool> {
    anyhow::ensure!(
        state.config.chat_retrieval_embeddings_enabled,
        "embedding worker disabled"
    );
    if state.archive_ingress.is_native() {
        #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
        {
            let (repo, client) = state.archive_ingress.staged_embedding_worker(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
            )?;
            return process_embedding_batch(
                EmbeddingStore::Native(repo),
                &state.config,
                Some(client),
            )
            .await;
        }
        #[cfg(not(all(test, feature = "turso-ops", feature = "search-turso")))]
        anyhow::bail!("native embedding worker not qualified");
    }
    process_next_embedding_batch(state.require_postgres_pool()?, &state.config).await
}

/// The one common scheduling/drain loop for the PG document worker and
/// qualified native document components. Repository selection stays outside.
fn spawn_document_poll<F, Fut>(supervisor: &mut WorkerSupervisor, poll: u64, mut next: F)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = anyhow::Result<bool>> + Send + 'static,
{
    supervisor.spawn(
        WorkerId::ChatRetrievalEmbedding,
        move |shutdown| async move {
            run_poll_worker(
                WorkerSpec::new(
                    WorkerId::ChatRetrievalEmbedding,
                    WorkerPollPolicy::new(poll, poll),
                ),
                shutdown,
                move || {
                    let work = next();
                    async move {
                        match work.await {
                            Ok(true) => PollOutcome::Processed,
                            Ok(false) => PollOutcome::Idle,
                            Err(_) => PollOutcome::Failed("claim_or_process_failed"),
                        }
                    }
                },
            )
            .await;
        },
    );
}

pub fn spawn_embedding_worker(
    supervisor: &mut WorkerSupervisor,
    pool: sqlx::PgPool,
    config: std::sync::Arc<Config>,
) {
    if !config.chat_retrieval_embeddings_enabled {
        return;
    }
    let poll = config.chat_retrieval_embedding_poll_sec;
    spawn_document_poll(supervisor, poll, move || {
        let pool = pool.clone();
        let config = config.clone();
        async move { process_next_embedding_batch(&pool, &config).await }
    });
}

/// Bind only an already selected independent archive component to its local
/// document encoder. Does not select a runtime backend or a current owner.
/// The provider URL remains explicit credential-free loopback, and every
/// claim uses the existing exact schema and source-generation checks.
#[cfg(feature = "turso-ops")]
#[allow(dead_code)] // Not registered by app until native owner qualification.
pub(crate) fn spawn_native_document_worker(
    supervisor: &mut WorkerSupervisor,
    repo: std::sync::Arc<crate::db::telegram::TursoArchiveRepository>,
    config: std::sync::Arc<Config>,
) -> anyhow::Result<()> {
    let chat_id = config.discussion_chat_id;
    repo.require_ordinary_gemma2_scope(chat_id)?;
    let profile = std::sync::Arc::new(native_stage::NativeEmbeddingProfile::new_ordinary(
        &config, chat_id,
    )?);
    let poll = config.chat_retrieval_embedding_poll_sec;
    spawn_document_poll(supervisor, poll, move || {
        let repo = repo.clone();
        let profile = profile.clone();
        let config = config.clone();
        async move {
            repo.require_ordinary_gemma2_scope(chat_id)?;
            let client = profile.client(&config, chat_id)?;
            process_embedding_batch(EmbeddingStore::Native(&repo), &config, Some(client)).await
        }
    });
    Ok(())
}

/// Register the common document worker on a scoped native queue component.
#[cfg(feature = "turso-ops")]
#[allow(dead_code)]
pub(crate) fn spawn_native_document_data_worker(
    supervisor: &mut WorkerSupervisor,
    repo: std::sync::Arc<crate::db::telegram::OrdinaryGemma2QueueData>,
    config: std::sync::Arc<Config>,
) -> anyhow::Result<()> {
    repo.require_config(&config)?;
    anyhow::ensure!(
        supervisor.registered_count(WorkerId::ChatRetrievalEmbedding) == 0,
        "duplicate document worker registration"
    );
    let chat_id = config.discussion_chat_id;
    let profile = std::sync::Arc::new(native_stage::NativeEmbeddingProfile::new_ordinary(
        &config, chat_id,
    )?);
    repo.claim_registration(&config)?;
    spawn_document_poll(
        supervisor,
        config.chat_retrieval_embedding_poll_sec,
        move || {
            let (repo, profile, config) = (repo.clone(), profile.clone(), config.clone());
            async move {
                repo.require_config(&config)?;
                let client = profile.client(&config, chat_id)?;
                process_embedding_batch(EmbeddingStore::NativeData(&repo), &config, Some(client))
                    .await
            }
        },
    );
    Ok(())
}

pub(crate) fn spawn_selected_embedding_worker(
    supervisor: &mut WorkerSupervisor,
    state: crate::state::AppState,
) -> anyhow::Result<()> {
    if !state.archive_ingress.is_native() {
        spawn_embedding_worker(
            supervisor,
            state.require_postgres_pool()?.clone(),
            std::sync::Arc::clone(&state.config),
        );
        return Ok(());
    }
    // A selected owner must bind before an altered disabled flag can
    // silently omit this worker. PostgreSQL path above is unchanged.
    state
        .archive_ingress
        .check_binding(&state.inbox, state.archive_bot_id)?;
    state.archive_ingress.check_staged_profile(&state.config)?;
    if !state.config.chat_retrieval_embeddings_enabled {
        return Ok(());
    }
    #[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
    {
        state.archive_ingress.staged_embedding_worker(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
        )?;
        let poll = state.config.chat_retrieval_embedding_poll_sec;
        spawn_document_poll(supervisor, poll, move || {
            let state = state.clone();
            async move { process_next_selected_embedding_batch(&state).await }
        });
        Ok(())
    }
    #[cfg(not(all(test, feature = "turso-ops", feature = "search-turso")))]
    anyhow::bail!("native embedding worker not qualified")
}

#[cfg(feature = "turso-ops")]
#[path = "chat_retrieval/native_stage.rs"]
pub(crate) mod native_stage;

#[cfg(test)]
mod tests {
    use super::{
        BROAD_LITERAL_SCORE, EmbeddingJob, PRECISE_LITERAL_SCORE,
        embedding_batch_matches_claimed_jobs, geometric_freshness, literal_match_score,
        literal_variants, select_diverse_candidates,
    };
    use crate::features::chat_retrieval::RetrievalCandidate;

    // Actual old witness is retained at 694bd532. The corrected repository
    // must independently fence stale successes and failures with the same
    // retry attempt, even after A→B→A, and keep source revision ownership.
    #[tokio::test]
    #[ignore = "requires fresh dedicated local PG fixture"]
    async fn pg_embedding_claim_generation_prevents_archive_aba() {
        use super::{claim_embedding_jobs, mark_embedding_failed, mark_embedding_ready};
        use crate::{
            db::telegram::{save_edited_telegram_message, save_telegram_message},
            features::jobs::claim::CasResult,
        };
        use serde_json::json;
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert!(matches!(
            url.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(url.path(), "/archive_mock_fixture");
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "fresh test DB only");
        let mut cfg = crate::config::test_config();
        cfg.chat_retrieval_embeddings_enabled = true;
        cfg.new_user_audit_enabled = false;
        let message = |id: i32, text: &str, edit: Option<i64>| -> teloxide::types::Message {
            let mut wire = json!({"message_id":id,"date":1700000000,"chat":{"id":-1002,"type":"supergroup","title":"fixture"},"from":{"id":7002,"first_name":"fixture user","is_bot":false},"text":text});
            if let Some(date) = edit {
                wire["edit_date"] = json!(date);
            }
            serde_json::from_value(wire).unwrap()
        };
        for (id, stale_success) in [(901, true), (902, false)] {
            save_telegram_message(&pool, &message(id, "same wording", None), &cfg)
                .await
                .unwrap();
            let old = claim_embedding_jobs(&pool, 1).await.unwrap().pop().unwrap();
            assert_eq!((old.message_id, old.attempts), (id, 1));
            save_edited_telegram_message(
                &pool,
                &message(id, "intermediate revision", Some(1700000010)),
                &cfg,
            )
            .await
            .unwrap();
            if stale_success {
                save_edited_telegram_message(
                    &pool,
                    &message(id, "same wording", Some(1700000020)),
                    &cfg,
                )
                .await
                .unwrap();
            }
            let current = claim_embedding_jobs(&pool, 1).await.unwrap().pop().unwrap();
            assert_eq!(
                (current.message_id, current.attempts),
                (old.message_id, old.attempts)
            );
            assert!(current.claim_generation > old.claim_generation && old.claim_generation > 0);
            assert_eq!(
                mark_embedding_ready(&pool, &old, &vec![0.125; 512], "fixture-stale")
                    .await
                    .unwrap(),
                CasResult::LeaseLost
            );
            assert_eq!(
                mark_embedding_failed(&pool, &old, "fixture-stale")
                    .await
                    .unwrap(),
                CasResult::LeaseLost
            );
            let row:(String,Option<String>,Option<String>,i64)=sqlx::query_as("SELECT status,embedding_model,error_kind,claim_generation FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 AND message_id=$2").bind(-1002i64).bind(id).fetch_one(&pool).await.unwrap();
            assert_eq!(
                row,
                ("processing".into(), None, None, current.claim_generation)
            );
            if stale_success {
                assert_eq!(
                    mark_embedding_ready(&pool, &current, &vec![0.25; 512], "fixture-current")
                        .await
                        .unwrap(),
                    CasResult::Applied
                );
            } else {
                assert_eq!(
                    mark_embedding_failed(&pool, &current, "fixture-current")
                        .await
                        .unwrap(),
                    CasResult::Applied
                );
            }
        }
        // A source revision can change without deleting the vector row (an
        // ordinary redelivery with changed text). Even the still-owned lease
        // cannot commit a result for the old source revision.
        save_telegram_message(&pool, &message(903, "old source", None), &cfg)
            .await
            .unwrap();
        let owned = claim_embedding_jobs(&pool, 1).await.unwrap().pop().unwrap();
        assert_eq!(owned.message_id, 903);
        save_telegram_message(&pool, &message(903, "changed source", None), &cfg)
            .await
            .unwrap();
        assert_eq!(
            mark_embedding_ready(&pool, &owned, &vec![0.125; 512], "fixture-stale")
                .await
                .unwrap(),
            CasResult::Stale
        );
        let pending:(String,Option<String>)=sqlx::query_as("SELECT status,embedding_model FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1002 AND message_id=903").fetch_one(&pool).await.unwrap();
        assert_eq!(pending, ("pending".into(), None));
        let current = claim_embedding_jobs(&pool, 1).await.unwrap().pop().unwrap();
        assert_eq!(current.message_id, 903);
        crate::db::telegram::mark_message_deleted_by_bot(
            &pool,
            -1002,
            903,
            Some(7002),
            Some("fixture"),
        )
        .await
        .unwrap();
        assert_eq!(
            mark_embedding_failed(&pool, &current, "fixture-stale")
                .await
                .unwrap(),
            CasResult::Stale
        );
        let ignored:String=sqlx::query_scalar("SELECT status FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1002 AND message_id=903").fetch_one(&pool).await.unwrap();
        assert_eq!(ignored, "ignored");
        // Fixture control: prior retry backoff is not the subject of this
        // idle-clock assertion; keep it deterministically not due.
        sqlx::query("UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=now()+interval '1 day' WHERE chat_id=-1002 AND status='retry_wait'").execute(&pool).await.unwrap();
        // Idle claim checks must not allocate a generation or write the clock.
        let floor: i64 = sqlx::query_scalar(
            "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(claim_embedding_jobs(&pool, 1).await.unwrap().is_empty());
        let same: i64 = sqlx::query_scalar(
            "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(floor, same);
        // Checked range allocation and lease changes roll back together.
        for id in [904, 905] {
            save_telegram_message(&pool, &message(id, "fixture overflow", None), &cfg)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE telegram_gemma2_claim_clock SET generation=$1 WHERE singleton=1")
            .bind(i64::MAX - 1)
            .execute(&pool)
            .await
            .unwrap();
        assert!(claim_embedding_jobs(&pool, 2).await.is_err());
        let untouched:Vec<(String,i32,i64)>=sqlx::query_as("SELECT status,attempts,claim_generation FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1002 AND message_id IN(904,905) ORDER BY message_id").fetch_all(&pool).await.unwrap();
        assert_eq!(
            untouched,
            vec![("pending".into(), 0, 0), ("pending".into(), 0, 0)]
        );
        let overflow_floor: i64 = sqlx::query_scalar(
            "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(overflow_floor, i64::MAX - 1);
    }

    #[test]
    fn embedding_batch_cardinality_must_match_claimed_jobs() {
        let jobs = vec![
            EmbeddingJob {
                chat_id: 1,
                message_id: 1,
                text: "one".to_string(),
                attempts: 1,
                claim_generation: 1,
                revision_raw: "{}".into(),
                revision_edited_at: None,
            },
            EmbeddingJob {
                chat_id: 1,
                message_id: 2,
                text: "two".to_string(),
                attempts: 1,
                claim_generation: 1,
                revision_raw: "{}".into(),
                revision_edited_at: None,
            },
        ];

        assert!(embedding_batch_matches_claimed_jobs(
            &jobs,
            &[vec![0.0], vec![0.0]]
        ));
        assert!(!embedding_batch_matches_claimed_jobs(&jobs, &[vec![0.0]]));
        assert!(!embedding_batch_matches_claimed_jobs(
            &jobs,
            &[vec![0.0], vec![0.0], vec![0.0]]
        ));
    }

    #[test]
    fn exact_terms_are_escaped_before_regex_search() {
        assert!(literal_variants("C++").iter().any(|term| term == "C\\+\\+"));
    }

    #[test]
    fn transliteration_covers_common_latin_product_names() {
        let variants = literal_variants("Windows Radeon");
        assert!(variants.iter().any(|term| term == "виндовс радеон"));
    }

    #[test]
    fn literal_score_requires_a_full_product_identifier_for_a_strong_boost() {
        assert_eq!(literal_match_score("RTX"), BROAD_LITERAL_SCORE);
        assert_eq!(literal_match_score("GIGABYTE"), BROAD_LITERAL_SCORE);
        assert_eq!(literal_match_score("RTX 5060"), PRECISE_LITERAL_SCORE);
        assert_eq!(literal_match_score("DDR5"), PRECISE_LITERAL_SCORE);
        assert_eq!(literal_match_score("C++"), PRECISE_LITERAL_SCORE);
    }

    #[test]
    fn diverse_selection_keeps_semantic_candidates_when_literal_matches_are_noisy() {
        let mut candidates = (1..=5)
            .map(|message_id| RetrievalCandidate {
                message_id,
                text: "generic literal match".to_string(),
                semantic_score: 0.0,
                lexical_score: 0.0,
                exact_score: BROAD_LITERAL_SCORE,
                freshness_score: 1.0,
                total_score: 1.2,
            })
            .collect::<Vec<_>>();
        candidates.push(RetrievalCandidate {
            message_id: 6,
            text: "semantic context".to_string(),
            semantic_score: 0.7,
            lexical_score: 0.0,
            exact_score: 0.0,
            freshness_score: 0.5,
            total_score: 1.2,
        });

        let selected = select_diverse_candidates(candidates, 12);
        assert!(selected.iter().any(|candidate| candidate.message_id == 6));
        assert_eq!(selected.len(), 5);
    }

    #[test]
    fn freshness_uses_configured_geometric_half_life() {
        assert_eq!(geometric_freshness(0.0, 7.0), 1.0);
        assert!((geometric_freshness(7.0, 7.0) - 0.5).abs() < 0.000_001);
        assert!((geometric_freshness(14.0, 7.0) - 0.25).abs() < 0.000_001);
    }
}
