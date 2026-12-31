//! Optional exact research storage in the existing private staged comment
//! repository. No search/retrieval provider or runtime selector is admitted.
use super::*;
use crate::features::search::{repo::SearchRunRecord, types::SearchContext};

#[derive(Debug, Clone, Copy)]
pub(crate) struct ResearchIdentityFloors {
    pub(crate) searches: i64,
    pub(crate) research: i64,
}

/// Canonical source-linked six-table direct-final storage schema. The final
/// two tables and three indexes are also identical in current Rules79.
pub(crate) fn research_schema() -> &'static str {
    include_str!(
        "../../../../../tools/turso-migration/real-schema/research_storage_snapshot_native.sql"
    )
    .split_once("-- Source research/search history storage only, no retrieval or providers.\n")
    .expect("canonical research storage fragment")
    .1
}

pub(super) async fn validate_layout(c: &Connection, floors: ResearchIdentityFloors) -> Result<()> {
    let mut indexes = BTreeSet::new();
    for statement in research_schema()
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let mut words = statement.split_whitespace();
        let kind = words.nth(1).context("missing research DDL kind")?;
        let name = words.next().context("missing research DDL name")?;
        match (kind, name) {
            ("TABLE", "search_runs") => {
                require_native_identity(c, name, statement, floors.searches).await?
            }
            ("TABLE", "chat_research_runs") => {
                require_native_identity(c, name, statement, floors.research).await?
            }
            (
                "INDEX",
                "search_runs_created_at_idx"
                | "search_runs_post_comment_job_id_idx"
                | "search_runs_status_idx",
            ) => {
                indexes.insert(name);
                let mut rows = c
                    .query(
                        "SELECT sql FROM sqlite_schema WHERE name=?1 AND type='index'",
                        (name,),
                    )
                    .await?;
                let row = rows.next().await?.context("missing research index")?;
                ensure!(
                    norm_ddl(&row.get::<String>(0)?) == norm_ddl(statement)
                        && rows.next().await?.is_none(),
                    "incompatible research index"
                );
            }
            _ => anyhow::bail!("unexpected research schema statement"),
        }
    }
    let mut rows=c.query("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL AND tbl_name IN ('search_runs','chat_research_runs')",()).await?;
    while let Some(row) = rows.next().await? {
        ensure!(
            indexes.contains(row.get::<String>(0)?.as_str()),
            "unexpected research index"
        );
    }
    Ok(())
}

async fn validate_rows(c: &Connection) -> Result<()> {
    let mut rows=c.query("SELECT post_comment_job_id,status,skipped_reason,latency_ms,queries,results,created_at FROM search_runs",()).await?;
    while let Some(row) = rows.next().await? {
        let _: i64 = row.get(0)?;
        text(&row.get::<String>(1)?)?;
        if let Some(reason) = row.get::<Option<String>>(2)? {
            text(&reason)?;
        }
        let _: i64 = row.get(3)?;
        for i in [4, 5] {
            let _: serde_json::Value = serde_json::from_str(&row.get::<String>(i)?)?;
        }
        ensure!(
            parse_canonical_timestamp(&row.get::<String>(6)?).is_some(),
            "invalid imported search timestamp"
        );
    }
    drop(rows);
    let mut rows=c.query("SELECT post_comment_job_id,plan,retrieval_candidates,expanded_contexts,used_chat_message_ids,evidence_rejection_reason,created_at,updated_at FROM chat_research_runs",()).await?;
    while let Some(row) = rows.next().await? {
        let _: Option<i64> = row.get(0)?;
        if let Some(plan) = row.get::<Option<String>>(1)? {
            let _: serde_json::Value = serde_json::from_str(&plan)?;
        }
        for i in [2, 3] {
            let _: serde_json::Value = serde_json::from_str(&row.get::<String>(i)?)?;
        }
        let _: Vec<i32> = serde_json::from_str(&row.get::<String>(4)?)?;
        if let Some(reason) = row.get::<Option<String>>(5)? {
            text(&reason)?;
        }
        for i in [6, 7] {
            ensure!(
                parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                "invalid imported research timestamp"
            );
        }
    }
    drop(rows);
    let mut rows = c.query("PRAGMA foreign_key_check", ()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "native research foreign key violation"
    );
    Ok(())
}

impl TursoCommentQueue {
    /// Existing queue identity and exact two additional imported allocator
    /// floors; no DDL creation or new connection/authority.
    pub(crate) async fn with_research(mut self, floors: ResearchIdentityFloors) -> Result<Self> {
        ensure!(self.research.is_none(), "research already selected");
        self.research = Some(floors);
        let c = self.connect().await?;
        self.require_layout(&c).await?;
        validate_rows(&c).await?;
        Ok(self)
    }

    pub(crate) async fn record_staged_search(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
    ) -> Result<()> {
        self.record_staged_search_after_append(job, context, || async { Ok(()) })
            .await
    }

    // Test-only seam to prove the actual two-commit failure boundary without
    // loosening the schema checks or inserting fake research rows.
    pub(crate) async fn record_staged_search_after_append<F, Fut>(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
        after_append: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        // Four-table mode deliberately has no research storage side effect.
        if self.research.is_none() {
            return Ok(());
        }
        ensure!(
            context.skipped_reason.as_deref() == Some("disabled")
                && context.plan.is_none()
                && context.queries.is_empty()
                && context.results.is_empty(),
            "only disabled search preparation is staged"
        );
        let record = SearchRunRecord::from_context(context)?;
        // Preserve the existing PG two-commit boundary: a second-statement
        // failure leaves the first search record visible and is returned.
        self.append_search(job, &record).await?;
        after_append().await?;
        self.upsert_plan(job, &record).await
    }

    async fn append_search(
        &self,
        job: &PostCommentJob,
        record: &SearchRunRecord<'_>,
    ) -> Result<()> {
        let queries = serde_json::to_string(&record.queries)?;
        let results = serde_json::to_string(&record.results)?;
        write_tx!(self, |tx, _instant, now| {
            ensure!(
                owned(&tx, job, &self.scope).await?,
                "research job outside scoped attempt"
            );
            ensure!(tx.execute("INSERT INTO search_runs(post_comment_job_id,status,skipped_reason,latency_ms,queries,results,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",turso::params![job.id,record.status,record.skipped_reason,record.latency_ms,queries,results,now.as_str()]).await?==1,"search append affected unexpected rows");
            Ok(())
        })
    }

    async fn upsert_plan(&self, job: &PostCommentJob, record: &SearchRunRecord<'_>) -> Result<()> {
        // JSON literal null is a string binding, not SQL NULL.
        let plan = serde_json::to_string(&record.plan)?;
        write_tx!(self, |tx, _instant, now| {
            ensure!(
                owned(&tx, job, &self.scope).await?,
                "research job outside scoped attempt"
            );
            ensure!(tx.execute("INSERT INTO chat_research_runs(post_comment_job_id,plan,created_at,updated_at) VALUES(?1,?2,?3,?3) ON CONFLICT(post_comment_job_id) DO UPDATE SET plan=excluded.plan,updated_at=excluded.updated_at",turso::params![job.id,plan,now.as_str()]).await?==1,"research plan upsert affected unexpected rows");
            Ok(())
        })
    }

    pub(crate) async fn record_staged_evidence_disabled(
        &self,
        job: &PostCommentJob,
        ids: &[i32],
        reason: Option<&str>,
    ) -> Result<()> {
        if self.research.is_none() {
            return Ok(());
        }
        ensure!(
            ids.is_empty() && reason == Some("evidence_disabled"),
            "only disabled evidence is staged"
        );
        let ids = serde_json::to_string(ids)?;
        write_tx!(self, |tx, _instant, now| {
            ensure!(
                owned(&tx, job, &self.scope).await?,
                "research job outside scoped attempt"
            );
            // PG UPDATE intentionally succeeds with zero rows if plan insert
            // failed; do not synthesize missing research rows here.
            ensure!(tx.execute("UPDATE chat_research_runs SET used_chat_message_ids=?2,evidence_rejection_reason=?3,updated_at=?4 WHERE post_comment_job_id=?1",turso::params![job.id,ids,reason,now.as_str()]).await?<=1,"research outcome affected unexpected rows");
            Ok(())
        })
    }
}
