use sqlx::PgPool;

use crate::features::search::types::SearchContext;

// Storage projection shared by the existing PostgreSQL path and a future
// qualified native transaction. This is data only: it carries no job owner,
// connection, receipt or authority. Keep JSON null distinct from SQL NULL.
pub(crate) struct SearchRunRecord<'a> {
    pub(crate) status: &'static str,
    pub(crate) skipped_reason: Option<&'a str>,
    pub(crate) latency_ms: i64,
    pub(crate) queries: serde_json::Value,
    pub(crate) results: serde_json::Value,
    pub(crate) plan: serde_json::Value,
}

impl<'a> SearchRunRecord<'a> {
    pub(crate) fn from_context(context: &'a SearchContext) -> anyhow::Result<Self> {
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

    async fn synthetic_search_run_pool() -> PgPool {
        let dsn = std::env::var("ANATASE_SYNTHETIC_SEARCH_RUN_PG_URL")
            .expect("fresh dedicated search-run fixture");
        let parsed = url::Url::parse(&dsn).unwrap();
        assert_eq!(parsed.scheme(), "postgres");
        assert_eq!(parsed.host_str(), Some("127.0.0.1"));
        assert_eq!(parsed.path(), "/synthetic_search_run");
        assert_eq!(parsed.username(), "postgres");
        assert!(
            parsed.password().is_none()
                && parsed.port().is_some()
                && parsed.query().is_none()
                && parsed.fragment().is_none()
        );
        let pool = PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT current_database()::text")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "synthetic_search_run"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT marker FROM search_run_fixture.provenance")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "synthetic-search-run-v1"
        );
        assert!(sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.post_comment_jobs') IS NULL AND to_regclass('public.search_runs') IS NULL AND to_regclass('public.chat_research_runs') IS NULL")
            .fetch_one(&pool).await.unwrap());
        crate::db::migrate(&pool).await.unwrap();
        assert_eq!(sqlx::query("INSERT INTO public.post_comment_jobs(id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text) SELECT id,-1004242,id,-1005254,id,'synthetic' FROM generate_series(1,3) AS id")
            .execute(&pool).await.unwrap().rows_affected(), 3);
        pool
    }

    async fn search_row_bag(pool: &PgPool, job: i64) -> Vec<Value> {
        // Explicit nullable bit: JSON conversion alone loses the distinction
        // between a NULL SQL skip reason and a JSON null value.
        sqlx::query_scalar("SELECT jsonb_build_array(post_comment_job_id,status,skipped_reason,skipped_reason IS NULL,latency_ms,queries,results) FROM public.search_runs WHERE post_comment_job_id=$1 ORDER BY id")
            .bind(job).fetch_all(pool).await.unwrap()
    }

    async fn research_row(pool: &PgPool, job: i64) -> Option<(i64, Value)> {
        sqlx::query_as("SELECT id,jsonb_build_array(post_comment_job_id,plan,plan IS NULL,retrieval_candidates,expanded_contexts,used_chat_message_ids,evidence_rejection_reason) FROM public.chat_research_runs WHERE post_comment_job_id=$1")
            .bind(job).fetch_optional(pool).await.unwrap()
    }

    #[tokio::test]
    #[ignore = "requires fresh dedicated disposable synthetic_search_run PostgreSQL fixture"]
    async fn search_run_actual_pg_persistence_contract() {
        let pool = synthetic_search_run_pool().await;
        let context = SearchContext {
            plan: Some(ResearchPlan {
                primary_subject: "synthetic subject".into(),
                chat_semantic_queries: vec!["точная фраза".into()],
                ..Default::default()
            }),
            queries: vec![
                SearchQuery {
                    source: SearchSource::Reddit,
                    text: "same".into(),
                },
                SearchQuery {
                    source: SearchSource::Web,
                    text: "other".into(),
                },
                SearchQuery {
                    source: SearchSource::Reddit,
                    text: "same".into(),
                },
            ],
            results: vec![SearchResult {
                source: SearchSource::Github,
                title: "fixture title".into(),
                url: "https://example.invalid/fixture".into(),
                snippet: "fixture text".into(),
            }],
            skipped_reason: None,
            latency_ms: 42,
        };
        insert_search_run(&pool, 1, &context).await.unwrap();
        let expected_search = json!([1,"completed",null,true,42,
            [{"source":"reddit","text":"same"},{"source":"web","text":"other"},{"source":"reddit","text":"same"}],
            [{"source":"github","title":"fixture title","url":"https://example.invalid/fixture","snippet":"fixture text"}]]);
        assert_eq!(
            search_row_bag(&pool, 1).await.as_slice(),
            std::slice::from_ref(&expected_search)
        );
        let (research_id, first) = research_row(&pool, 1).await.unwrap();
        assert_eq!(
            first,
            json!([1,{
            "primary_subject":"synthetic subject","primary_audience":[],"secondary_context":[],
            "chat_semantic_queries":["точная фраза"],"chat_lexical_terms":[],"web_queries":[],
            "reddit_queries":[],"github_queries":[]
        },false,[],[],[],null])
        );
        save_chat_retrieval_candidates(&pool, 1, &json!([{"id":91}]))
            .await
            .unwrap();
        save_expanded_chat_contexts(&pool, 1, &json!([{"context":"retained"}]))
            .await
            .unwrap();
        save_chat_evidence_outcome(&pool, 1, &[81, 82], Some("fixture reason"))
            .await
            .unwrap();
        // Repeat the job: append one search-run row, replace only the plan
        // and preserve existing chat research identity and evidence fields.
        insert_search_run(&pool, 1, &SearchContext::skipped("", u128::MAX))
            .await
            .unwrap();
        assert_eq!(
            search_row_bag(&pool, 1).await,
            [
                expected_search,
                json!([1, "skipped", "", false, 9223372036854775807_i64, [], []])
            ]
        );
        assert_eq!(
            research_row(&pool, 1).await,
            Some((
                research_id,
                json!([1,null,false,[{"id":91}],[{"context":"retained"}],[81,82],"fixture reason"])
            ))
        );

        let mut missing_plan = SearchContext::skipped("unused", 0);
        missing_plan.skipped_reason = None;
        insert_search_run(&pool, 2, &missing_plan).await.unwrap();
        assert_eq!(
            search_row_bag(&pool, 2).await,
            [json!([2, "completed", null, true, 0, [], []])]
        );
        let (_, second) = research_row(&pool, 2).await.unwrap();
        assert_eq!(second, json!([2, null, false, [], [], [], null]));

        // Characterize the pre-existing two-statement boundary. A fixture-only
        // check rejects the second insert for job3, while the first insert is
        // valid and commits. This test does not alter the product transaction
        // contract or simulate an owner, admission or delivery decision.
        sqlx::query("ALTER TABLE public.chat_research_runs ADD CONSTRAINT search_run_fixture_reject_job3 CHECK (post_comment_job_id <> 3)")
            .execute(&pool).await.unwrap();
        let error = insert_search_run(
            &pool,
            3,
            &SearchContext::skipped("fixture second failure", 7),
        )
        .await
        .unwrap_err();
        let database_error = error
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .unwrap();
        assert_eq!(database_error.code().as_deref(), Some("23514"));
        assert_eq!(
            database_error.constraint(),
            Some("search_run_fixture_reject_job3")
        );
        assert_eq!(
            search_row_bag(&pool, 3).await,
            [json!([
                3,
                "skipped",
                "fixture second failure",
                false,
                7,
                [],
                []
            ])]
        );
        assert!(research_row(&pool, 3).await.is_none());
        // A failure in the first insert does not create a research row.
        let error = insert_search_run(&pool, 99, &missing_plan)
            .await
            .unwrap_err();
        let database_error = error
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .unwrap();
        assert_eq!(database_error.code().as_deref(), Some("23503"));
        assert!(search_row_bag(&pool, 99).await.is_empty());
        assert!(research_row(&pool, 99).await.is_none());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.search_runs")
                .fetch_one(&pool)
                .await
                .unwrap(),
            4
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.chat_research_runs")
                .fetch_one(&pool)
                .await
                .unwrap(),
            2
        );
        pool.close().await;
    }
}
