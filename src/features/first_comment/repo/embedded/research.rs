//! Optional exact research storage for an already bound comment repository.
//! Accepts prepared data only, no search/retrieval provider, delivery or runtime
//! selector. The existing disabled-only staged boundary remains separate.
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
    #[allow(dead_code)] // Not registered by app until native owner qualification.
    pub(crate) async fn with_research(mut self, floors: ResearchIdentityFloors) -> Result<Self> {
        ensure!(self.research.is_none(), "research already selected");
        self.research = Some(floors);
        let c = self.connect().await?;
        self.require_layout(&c).await?;
        validate_rows(&c).await?;
        Ok(self)
    }

    /// Store the exact prepared context of an active scoped attempt, with
    /// the PG two-commit boundary. No provider or delivery is initiated.
    #[allow(dead_code)] // Not registered by app until native owner qualification.
    pub(crate) async fn record_prepared_search(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
    ) -> Result<()> {
        ensure!(self.research.is_some(), "research storage not selected");
        self.record_search_with_hook(job, context, true, || async { Ok(()) })
            .await
    }

    #[cfg(test)]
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
    #[cfg(test)]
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
        self.record_search_with_hook(job, context, false, after_append)
            .await
    }

    async fn record_search_with_hook<F, Fut>(
        &self,
        job: &PostCommentJob,
        context: &SearchContext,
        active: bool,
        after_append: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let record = SearchRunRecord::from_context(context)?;
        self.append_search(job, &record, active).await?;
        after_append().await?;
        self.upsert_plan(job, &record, active).await
    }

    /// All ordinary research mutations retain the route and full job-attempt
    /// guard and require a live processing lease in this same transaction.
    /// Nothing here authorizes a worker, archive owner, or delivery.
    async fn require_research_attempt(
        &self,
        tx: &Connection,
        job: &PostCommentJob,
        now: &str,
        active: bool,
    ) -> Result<()> {
        ensure!(
            owned(tx, job, &self.scope).await?,
            "research job outside scoped attempt"
        );
        if active {
            let mut rows = tx.query("SELECT 1 FROM post_comment_jobs WHERE id=?1 AND status='processing' AND lease_expires_at>?2", (job.id,now)).await?;
            ensure!(
                rows.next().await?.is_some(),
                "research attempt is no longer processing"
            );
        }
        Ok(())
    }

    async fn append_search(
        &self,
        job: &PostCommentJob,
        record: &SearchRunRecord<'_>,
        active: bool,
    ) -> Result<()> {
        let queries = serde_json::to_string(&record.queries)?;
        let results = serde_json::to_string(&record.results)?;
        write_tx!(self, |tx, _instant, now| {
            self.require_research_attempt(&tx, job, &now, active)
                .await?;
            ensure!(tx.execute("INSERT INTO search_runs(post_comment_job_id,status,skipped_reason,latency_ms,queries,results,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",turso::params![job.id,record.status,record.skipped_reason,record.latency_ms,queries,results,now.as_str()]).await?==1,"search append affected unexpected rows");
            Ok(())
        })
    }

    async fn upsert_plan(
        &self,
        job: &PostCommentJob,
        record: &SearchRunRecord<'_>,
        active: bool,
    ) -> Result<()> {
        // JSON literal null is a string binding, not SQL NULL.
        let plan = serde_json::to_string(&record.plan)?;
        write_tx!(self, |tx, _instant, now| {
            self.require_research_attempt(&tx, job, &now, active)
                .await?;
            ensure!(tx.execute("INSERT INTO chat_research_runs(post_comment_job_id,plan,created_at,updated_at) VALUES(?1,?2,?3,?3) ON CONFLICT(post_comment_job_id) DO UPDATE SET plan=excluded.plan,updated_at=excluded.updated_at",turso::params![job.id,plan,now.as_str()]).await?==1,"research plan upsert affected unexpected rows");
            Ok(())
        })
    }

    #[allow(dead_code)] // Data-only component, not a live retrieval binding.
    pub(crate) async fn record_prepared_retrieval(
        &self,
        job: &PostCommentJob,
        candidates: &[crate::features::chat_retrieval::RetrievalCandidate],
    ) -> Result<()> {
        ensure!(self.research.is_some(), "research storage not selected");
        let values = serde_json::to_string(candidates)?;
        write_tx!(self, |tx, _instant, now| {
            self.require_research_attempt(&tx, job, &now, true).await?;
            ensure!(tx.execute("UPDATE chat_research_runs SET retrieval_candidates=?2,updated_at=?3 WHERE post_comment_job_id=?1",(job.id,values,now.as_str())).await?<=1,"research candidates affected unexpected rows");
            Ok(())
        })
    }

    #[allow(dead_code)]
    pub(crate) async fn record_prepared_contexts(
        &self,
        job: &PostCommentJob,
        contexts: &[crate::features::chat_retrieval::ExpandedChatContext],
    ) -> Result<()> {
        ensure!(self.research.is_some(), "research storage not selected");
        let values = serde_json::to_string(contexts)?;
        write_tx!(self, |tx, _instant, now| {
            self.require_research_attempt(&tx, job, &now, true).await?;
            ensure!(tx.execute("UPDATE chat_research_runs SET expanded_contexts=?2,updated_at=?3 WHERE post_comment_job_id=?1",(job.id,values,now.as_str())).await?<=1,"research contexts affected unexpected rows");
            Ok(())
        })
    }

    #[allow(dead_code)] // Persist already prepared data, not a delivery plan.
    pub(crate) async fn record_prepared_evidence(
        &self,
        job: &PostCommentJob,
        ids: &[i32],
        reason: Option<&str>,
    ) -> Result<()> {
        ensure!(self.research.is_some(), "research storage not selected");
        self.write_evidence(job, ids, reason, true).await
    }

    #[cfg(test)]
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
        self.write_evidence(job, ids, reason, false).await
    }

    async fn write_evidence(
        &self,
        job: &PostCommentJob,
        ids: &[i32],
        reason: Option<&str>,
        active: bool,
    ) -> Result<()> {
        let ids = serde_json::to_string(ids)?;
        write_tx!(self, |tx, _instant, now| {
            self.require_research_attempt(&tx, job, &now, active)
                .await?;
            // PG UPDATE intentionally succeeds with zero rows if plan insert
            // failed; do not synthesize missing research rows here.
            ensure!(tx.execute("UPDATE chat_research_runs SET used_chat_message_ids=?2,evidence_rejection_reason=?3,updated_at=?4 WHERE post_comment_job_id=?1",turso::params![job.id,ids,reason,now.as_str()]).await?<=1,"research outcome affected unexpected rows");
            Ok(())
        })
    }
}
