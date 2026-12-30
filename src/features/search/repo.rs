use sqlx::PgPool;

use crate::features::search::types::SearchContext;

// Storage projection shared by the existing PostgreSQL path and a future
// qualified native transaction. This is data only: it carries no job owner,
// connection, receipt or authority. Keep JSON null distinct from SQL NULL.
struct SearchRunRecord<'a> {
    status: &'static str,
    skipped_reason: Option<&'a str>,
    latency_ms: i64,
    queries: serde_json::Value,
    results: serde_json::Value,
    plan: serde_json::Value,
}

impl<'a> SearchRunRecord<'a> {
    fn from_context(context: &'a SearchContext) -> anyhow::Result<Self> {
        Ok(Self {
            status: if context.is_skipped() {
                "skipped"
            } else {
                "completed"
            },
            skipped_reason: context.skipped_reason.as_deref(),
            latency_ms: i64::try_from(context.latency_ms).unwrap_or(i64::MAX),
            queries: serde_json::to_value(&context.queries)?,
            results: serde_json::to_value(&context.results)?,
            // A missing plan is the JSON literal null in the original PG
            // binding, not a nullable SQL parameter.
            plan: serde_json::to_value(&context.plan)?,
        })
    }
}

pub async fn insert_search_run(
    pool: &PgPool,
    post_comment_job_id: i64,
    context: &SearchContext,
) -> anyhow::Result<()> {
    let record = SearchRunRecord::from_context(context)?;

    sqlx::query(
        r#"
        insert into search_runs
            (post_comment_job_id, status, skipped_reason, latency_ms, queries, results)
        values ($1, $2, $3, $4, $5, $6)
        "#,
    )
    .bind(post_comment_job_id)
    .bind(record.status)
    .bind(record.skipped_reason)
    .bind(record.latency_ms)
    .bind(record.queries)
    .bind(record.results)
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        insert into chat_research_runs (post_comment_job_id, plan)
        values ($1, $2)
        on conflict (post_comment_job_id) do update set plan = excluded.plan, updated_at = now()
        "#,
    )
    .bind(post_comment_job_id)
    .bind(record.plan)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn save_chat_retrieval_candidates(
    pool: &PgPool,
    post_comment_job_id: i64,
    candidates: &impl serde::Serialize,
) -> anyhow::Result<()> {
    sqlx::query(
        "update chat_research_runs set retrieval_candidates = $2, updated_at = now() where post_comment_job_id = $1",
    )
    .bind(post_comment_job_id)
    .bind(serde_json::to_value(candidates)?)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn save_expanded_chat_contexts(
    pool: &PgPool,
    post_comment_job_id: i64,
    contexts: &impl serde::Serialize,
) -> anyhow::Result<()> {
    sqlx::query(
        "update chat_research_runs set expanded_contexts = $2, updated_at = now() where post_comment_job_id = $1",
    )
    .bind(post_comment_job_id)
    .bind(serde_json::to_value(contexts)?)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn save_chat_evidence_outcome(
    pool: &PgPool,
    post_comment_job_id: i64,
    used_chat_message_ids: &[i32],
    evidence_rejection_reason: Option<&str>,
) -> anyhow::Result<()> {
    sqlx::query(
        "update chat_research_runs set used_chat_message_ids = $2, evidence_rejection_reason = $3, updated_at = now() where post_comment_job_id = $1",
    )
    .bind(post_comment_job_id)
    .bind(used_chat_message_ids)
    .bind(evidence_rejection_reason)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::search::types::{ResearchPlan, SearchQuery, SearchResult, SearchSource};
    use serde_json::{Value, json};

    #[test]
    fn search_run_storage_projection_preserves_json_shape_and_order() {
        let context = SearchContext {
            plan: Some(ResearchPlan {
                primary_subject: "synthetic".into(),
                chat_semantic_queries: vec!["точная фраза".into()],
                ..Default::default()
            }),
            queries: vec![
                SearchQuery {
                    source: SearchSource::Reddit,
                    text: "second".into(),
                },
                SearchQuery {
                    source: SearchSource::Web,
                    text: "first".into(),
                },
                SearchQuery {
                    source: SearchSource::Reddit,
                    text: "second".into(),
                },
            ],
            results: vec![
                SearchResult {
                    source: SearchSource::Github,
                    title: "one".into(),
                    url: "https://example.invalid/one".into(),
                    snippet: "literal".into(),
                },
                SearchResult {
                    source: SearchSource::Web,
                    title: "two".into(),
                    url: "https://example.invalid/two".into(),
                    snippet: "".into(),
                },
            ],
            skipped_reason: None,
            latency_ms: 42,
        };
        let observed = SearchRunRecord::from_context(&context).unwrap();
        assert_eq!(
            (
                observed.status,
                observed.skipped_reason,
                observed.latency_ms
            ),
            ("completed", None, 42)
        );
        assert_eq!(
            observed.queries,
            json!([
                {"source":"reddit","text":"second"},
                {"source":"web","text":"first"},
                {"source":"reddit","text":"second"}
            ])
        );
        assert_eq!(
            observed.results,
            json!([
                {"source":"github","title":"one","url":"https://example.invalid/one","snippet":"literal"},
                {"source":"web","title":"two","url":"https://example.invalid/two","snippet":""}
            ])
        );
        assert_eq!(
            observed.plan,
            json!({
                "primary_subject":"synthetic",
                "primary_audience":[],
                "secondary_context":[],
                "chat_semantic_queries":["точная фраза"],
                "chat_lexical_terms":[],
                "web_queries":[],
                "reddit_queries":[],
                "github_queries":[]
            })
        );
    }

    #[test]
    fn search_run_storage_projection_preserves_null_and_latency_boundaries() {
        let max = u128::try_from(i64::MAX).unwrap();
        for (latency, expected) in [
            (0, 0),
            (max - 1, i64::MAX - 1),
            (max, i64::MAX),
            (max + 1, i64::MAX),
            (u128::MAX, i64::MAX),
        ] {
            let context = SearchContext::skipped("disabled", latency);
            let observed = SearchRunRecord::from_context(&context).unwrap();
            assert_eq!(
                (
                    observed.status,
                    observed.skipped_reason,
                    observed.latency_ms
                ),
                ("skipped", Some("disabled"), expected)
            );
            assert_eq!(observed.queries, json!([]));
            assert_eq!(observed.results, json!([]));
            assert_eq!(observed.plan, Value::Null);
            assert_eq!(serde_json::to_string(&observed.plan).unwrap(), "null");
        }
        // Status is determined by presence of a skip reason, not by whether
        // the plan or arrays are empty, and a present empty reason is retained.
        let mut context = SearchContext::skipped("", 0);
        let observed = SearchRunRecord::from_context(&context).unwrap();
        assert_eq!(
            (observed.status, observed.skipped_reason),
            ("skipped", Some(""))
        );
        context.skipped_reason = None;
        let observed = SearchRunRecord::from_context(&context).unwrap();
        assert_eq!(
            (observed.status, observed.skipped_reason),
            ("completed", None)
        );
        assert_eq!(observed.plan, Value::Null);
    }
}
