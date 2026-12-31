//! Native staged queue only. No provider, Telegram or successful-send finalizer.
use super::*;
use crate::db::turso_native::{norm_ddl, require_native_identity};
use crate::db::turso_time::{canonical_timestamp, parse_canonical_timestamp};
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, Duration};
use std::{collections::BTreeSet, path::Path, sync::Arc};
use tokio::sync::Mutex;
use turso::{Connection, transaction::TransactionBehavior};

/// Pinned actual migration reference d628e77b, including dependency closure.
/// History embeddings are still storage-only, not a native vector contract.
pub const NATIVE_SCHEMA: &str = include_str!("native_schema.sql");

#[derive(Debug, Clone, Copy)]
pub struct CommentIdentityFloors {
    pub jobs: i64,
    pub audit: i64,
    pub generations: i64,
    pub history: i64,
}

pub struct TursoCommentQueue {
    db: turso::Database,
    gate: Mutex<()>,
    routes: BTreeSet<(i64, i64)>,
    scope: String,
    floors: CommentIdentityFloors,
    #[cfg(test)]
    research: Option<ResearchIdentityFloors>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl TursoCommentQueue {
    pub async fn open_with_clock(
        path: &Path,
        routes: &[(i64, i64)],
        floors: CommentIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            path.is_file(),
            "native first-comment file must be prepared offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 comment path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database_with_clock(db, routes, floors, clock).await
    }

    /// The staged archive/queue driver must share a single native database
    /// handle, never open a distinct writable authority for its receipts.
    pub(crate) async fn from_database_with_clock(
        db: turso::Database,
        routes: &[(i64, i64)],
        floors: CommentIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        let routes: BTreeSet<_> = routes.iter().copied().collect();
        ensure!(
            !routes.is_empty(),
            "first-comment queue requires explicit route pairs"
        );
        let scope = serde_json::to_string(&routes)?;
        let repo = Self {
            db,
            gate: Mutex::new(()),
            routes,
            scope,
            floors,
            #[cfg(test)]
            research: None,
            clock: Arc::new(clock),
        };
        let conn = repo.connect().await?;
        repo.require_layout(&conn).await?;
        validate_rows(&conn).await?;
        Ok(repo)
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = c.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("missing foreign key mode")?
                .get::<i64>(0)?
                == 1,
            "foreign keys not enabled"
        );
        drop(rows);
        Ok(c)
    }
    async fn require_layout(&self, c: &Connection) -> Result<()> {
        // Statements are from the committed, fixed schema only, never from user input.
        let sql: String = NATIVE_SCHEMA
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut expected_indexes = BTreeSet::new();
        for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            let words = statement.split_whitespace().collect::<Vec<_>>();
            if words[1] == "TABLE" {
                let name = words[2];
                let floor = match name {
                    "post_comment_jobs" => self.floors.jobs,
                    "post_comment_job_operator_audit" => self.floors.audit,
                    "llm_generations" => self.floors.generations,
                    "post_history_entries" => self.floors.history,
                    _ => anyhow::bail!("unexpected native schema table"),
                };
                require_native_identity(c, name, statement, floor)
                    .await
                    .with_context(|| format!("first-comment native table {name}"))?;
            } else {
                let name = if words[1] == "UNIQUE" {
                    words[3]
                } else {
                    words[2]
                };
                expected_indexes.insert(name);
                let mut rows = c
                    .query(
                        "SELECT sql FROM sqlite_schema WHERE name=?1 AND type='index'",
                        (name,),
                    )
                    .await?;
                let actual = rows
                    .next()
                    .await?
                    .context("missing first-comment native index")?
                    .get::<String>(0)?;
                ensure!(
                    norm_ddl(&actual) == norm_ddl(statement) && rows.next().await?.is_none(),
                    "incompatible first-comment index"
                );
            }
        }
        // An extra UNIQUE index could make INSERT ON CONFLICT DO NOTHING
        // discard otherwise valid jobs. Only prepared explicit indexes are
        // accepted; SQLite-created constraint indexes have sql=NULL.
        let mut rows = c.query("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL AND tbl_name IN ('post_comment_jobs','post_comment_job_operator_audit','llm_generations','post_history_entries')", ()).await?;
        while let Some(row) = rows.next().await? {
            let name = row.get::<String>(0)?;
            ensure!(
                expected_indexes.contains(name.as_str()),
                "unexpected native comment index"
            );
        }
        drop(rows);
        #[cfg(test)]
        if let Some(floors) = self.research {
            research::validate_layout(c, floors).await?;
        }
        Ok(())
    }
    fn now(&self) -> Result<DateTime<Utc>> {
        let value = DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("invalid comment clock")?;
        ensure!(
            (0..=9999).contains(&value.year()),
            "comment clock outside canonical range"
        );
        Ok(value)
    }
    fn route_allowed(&self, chat: i64, channel: i64) -> bool {
        self.routes.contains(&(chat, channel))
    }
}

async fn validate_rows(c: &Connection) -> Result<()> {
    for (sql, required, optional) in [
        (
            "SELECT created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,sending_started_at,sent_at FROM post_comment_jobs",
            3,
            4,
        ),
        (
            "SELECT created_at FROM post_comment_job_operator_audit",
            1,
            0,
        ),
        ("SELECT created_at FROM llm_generations", 1, 0),
        (
            "SELECT created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at FROM post_history_entries",
            3,
            2,
        ),
    ] {
        let mut rows = c.query(sql, ()).await?;
        while let Some(row) = rows.next().await? {
            for i in 0..required {
                ensure!(
                    parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                    "invalid imported first-comment timestamp"
                );
            }
            for i in required..required + optional {
                ensure!(
                    row.get::<Option<String>>(i)?
                        .as_deref()
                        .is_none_or(|s| parse_canonical_timestamp(s).is_some()),
                    "invalid imported first-comment timestamp"
                );
            }
        }
    }
    // Importer already audited source rows. Recheck local shape where
    // SQLite's non-STRICT affinity or loose JSON array CHECK is weaker than PG.
    for sql in [
        "SELECT discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,attempts,lease_reclaim_count,operator_retry_only FROM post_comment_jobs",
        "SELECT post_comment_job_id FROM post_comment_job_operator_audit",
    ] {
        let mut rows = c.query(sql, ()).await?;
        // SQL projections are fixed; non-integral fields are rejected by
        // typed getters below rather than coerced in mutation SQL.
        let count = if sql.contains("discussion_chat_id") {
            7
        } else {
            1
        };
        while let Some(row) = rows.next().await? {
            for i in 0..count {
                let _: i64 = row.get(i)?;
            }
        }
    }
    for (sql, is_int) in [
        ("SELECT used_chat_message_ids FROM llm_generations", true),
        ("SELECT entities FROM post_history_entries", false),
    ] {
        let mut rows = c.query(sql, ()).await?;
        while let Some(row) = rows.next().await? {
            let value: serde_json::Value = serde_json::from_str(&row.get::<String>(0)?)?;
            let items = value.as_array().context("invalid imported comment array")?;
            for item in items {
                if item.is_null() {
                    continue;
                }
                if is_int {
                    ensure!(
                        item.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
                        "invalid imported integer array element"
                    );
                } else {
                    text(
                        item.as_str()
                            .context("invalid imported text array element")?,
                    )?;
                }
            }
        }
    }
    // PRAGMA checks committed FK state; explicit anti-joins additionally
    // establish the exact three known immediate relationships.
    let mut orphan=c.query("SELECT 1 FROM post_comment_job_operator_audit a LEFT JOIN post_comment_jobs j ON j.id=a.post_comment_job_id WHERE j.id IS NULL UNION ALL SELECT 1 FROM llm_generations g LEFT JOIN post_comment_jobs j ON j.id=g.post_comment_job_id WHERE g.post_comment_job_id IS NOT NULL AND j.id IS NULL UNION ALL SELECT 1 FROM post_history_entries h LEFT JOIN post_comment_jobs j ON j.id=h.post_comment_job_id WHERE j.id IS NULL LIMIT 1",()).await?;
    ensure!(
        orphan.next().await?.is_none(),
        "orphan first-comment dependency"
    );
    drop(orphan);
    let mut violations = c.query("PRAGMA foreign_key_check", ()).await?;
    ensure!(
        violations.next().await?.is_none(),
        "native first-comment foreign key violation"
    );
    Ok(())
}

fn after(now: DateTime<Utc>, seconds: i64) -> Result<String> {
    let duration = Duration::try_seconds(seconds).context("comment delay overflow")?;
    let value = now
        .checked_add_signed(duration)
        .context("comment deadline overflow")?;
    ensure!(
        (0..=9999).contains(&value.year()),
        "comment deadline outside canonical range"
    );
    Ok(canonical_timestamp(value))
}
fn text(value: &str) -> Result<()> {
    ensure!(!value.contains('\0'), "comment text contains NUL");
    Ok(())
}
fn audit_valid(audit: &OperatorAuditParams<'_>) -> Result<()> {
    validate_operator_audit(audit)?;
    text(audit.actor)?;
    text(audit.reason)
}

/// The scope predicate binds JSON [[chat,channel],...] and compares the
/// two IDs from the same pair; no independent set / Cartesian product.
fn scoped(param: usize) -> String {
    format!(
        "EXISTS (SELECT 1 FROM json_each(?{param}) route WHERE json_extract(route.value,'$[0]')=post_comment_jobs.discussion_chat_id AND json_extract(route.value,'$[1]')=post_comment_jobs.source_channel_id)"
    )
}
const JOB_COLUMNS: &str = "id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,image_file_id,attempts,operator_retry_only";
const RECONCILE_COLUMNS: &str = "id,discussion_message_id,source_message_id,status,error_kind,attempts,operator_retry_only,bot_comment_message_id,created_at,updated_at";
fn job_from_row(r: &turso::Row) -> Result<PostCommentJob> {
    Ok(PostCommentJob {
        id: r.get(0)?,
        discussion_chat_id: r.get(1)?,
        discussion_message_id: i32::try_from(r.get::<i64>(2)?)?,
        source_channel_id: r.get(3)?,
        source_message_id: i32::try_from(r.get::<i64>(4)?)?,
        cleaned_post_text: r.get(5)?,
        image_file_id: r.get(6)?,
        attempts: i32::try_from(r.get::<i64>(7)?)?,
        operator_retry_only: r.get::<i64>(8)? != 0,
    })
}
fn reconcile_from_row(r: &turso::Row) -> Result<PostCommentJobReconciliationView> {
    Ok(PostCommentJobReconciliationView {
        id: r.get(0)?,
        discussion_message_id: i32::try_from(r.get::<i64>(1)?)?,
        source_message_id: i32::try_from(r.get::<i64>(2)?)?,
        status: r.get(3)?,
        error_kind: r.get(4)?,
        attempts: i32::try_from(r.get::<i64>(5)?)?,
        operator_retry_only: r.get::<i64>(6)? != 0,
        bot_comment_message_id: r.get::<Option<i64>>(7)?.map(i32::try_from).transpose()?,
        created_at: parse_canonical_timestamp(&r.get::<String>(8)?)
            .context("invalid comment created_at")?,
        updated_at: parse_canonical_timestamp(&r.get::<String>(9)?)
            .context("invalid comment updated_at")?,
    })
}

macro_rules! write_tx {
    ($repo:expr, |$tx:ident,$instant:ident,$now:ident| $body:block) => {{
        let _guard = $repo.gate.lock().await;
        let mut conn = $repo.connect().await?;
        let $tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).await?;
        $repo.require_layout(&$tx).await?;
        let $instant = $repo.now()?;
        let $now = canonical_timestamp($instant);
        let result: Result<_> = (async $body).await;
        match result {
            Ok(value) => { $tx.commit().await?; Ok(value) }
            Err(error) => {
                if let Err(rollback) = $tx.rollback().await {
                    return Err(error.context(format!("comment rollback failed: {rollback}")));
                }
                Err(error)
            }
        }
    }};
}

async fn insert_audit(
    c: &Connection,
    id: i64,
    action: &str,
    previous: &str,
    result: &str,
    audit: &OperatorAuditParams<'_>,
    now: &str,
) -> Result<()> {
    audit_valid(audit)?;
    ensure!(c.execute("INSERT INTO post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",
        turso::params![id,action,audit.actor,audit.reason,previous,result,now]).await? == 1,"audit row missing");
    Ok(())
}
async fn insert_outcome(
    c: &Connection,
    id: i64,
    previous: &str,
    result: &str,
    error: Option<&str>,
    now: &str,
) -> Result<()> {
    let reason = match error {
        Some(error) => format!("operator retry outcome: {result} ({error})"),
        None => format!("operator retry outcome: {result}"),
    };
    insert_audit(
        c,
        id,
        "retry",
        previous,
        result,
        &OperatorAuditParams {
            actor: "operator-retry",
            reason: &reason,
        },
        now,
    )
    .await
}
/// Verify the persisted route and generation, including operator flag. This
/// strengthens invalid direct calls without changing valid PG call paths.
/// Read occurs in the same IMMEDIATE transaction as the subsequent CAS.
async fn owned(c: &Connection, job: &PostCommentJob, scope: &str) -> Result<bool> {
    let sql = format!(
        "SELECT 1 FROM post_comment_jobs WHERE id=?1 AND attempts=?2 AND discussion_chat_id=?3 AND source_channel_id=?4 AND discussion_message_id=?5 AND source_message_id=?6 AND operator_retry_only=?7 AND {}",
        scoped(8)
    );
    let mut rows = c
        .query(
            &sql,
            turso::params![
                job.id,
                i64::from(job.attempts),
                job.discussion_chat_id,
                job.source_channel_id,
                i64::from(job.discussion_message_id),
                i64::from(job.source_message_id),
                i64::from(job.operator_retry_only),
                scope
            ],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

impl CommentQueueRepository for TursoCommentQueue {
    async fn create_post_comment_job(
        &self,
        p: CreatePostCommentJobParams<'_>,
    ) -> Result<Option<i64>> {
        ensure!(
            self.route_allowed(p.discussion_chat_id, p.source_channel_id),
            "outside first-comment route scope"
        );
        for value in [
            Some(p.cleaned_post_text),
            p.image_file_id,
            p.image_file_unique_id,
        ]
        .into_iter()
        .flatten()
        {
            text(value)?;
        }
        write_tx!(self, |tx, _instant, now| {
            let mut rows=tx.query("INSERT INTO post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,image_file_id,image_file_unique_id,created_at,updated_at,next_attempt_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?8,?8) ON CONFLICT DO NOTHING RETURNING id",
            turso::params![p.discussion_chat_id,i64::from(p.discussion_message_id),p.source_channel_id,i64::from(p.source_message_id),p.cleaned_post_text,p.image_file_id,p.image_file_unique_id,now]).await?;
            let result = rows.next().await?.map(|r| r.get(0)).transpose()?;
            ensure!(rows.next().await?.is_none(), "nonunique comment enqueue");
            Ok(result)
        })
    }
    async fn claim_next_post_comment_job(&self) -> Result<Option<PostCommentJob>> {
        write_tx!(self, |tx, instant, now| {
            // First recover every scoped expired send; its audit and the
            // candidate claim share the same commit just like the PG CTE.
            let sql = format!(
                "SELECT id,operator_retry_only FROM post_comment_jobs WHERE status='sending' AND lease_expires_at<=?1 AND {} ORDER BY id",
                scoped(2)
            );
            let mut rows = tx
                .query(&sql, turso::params![now.as_str(), self.scope.as_str()])
                .await?;
            let mut expired = Vec::new();
            while let Some(row) = rows.next().await? {
                expired.push((row.get::<i64>(0)?, row.get::<i64>(1)? != 0));
            }
            drop(rows);
            for (id, operator) in expired {
                ensure!(tx.execute("UPDATE post_comment_jobs SET status='delivery_unknown',error_kind='delivery_unknown',lease_expires_at=NULL,updated_at=?2 WHERE id=?1 AND status='sending'",turso::params![id,now.as_str()]).await?==1,"expired send changed during transaction");
                if operator {
                    insert_outcome(
                        &tx,
                        id,
                        "sending",
                        "delivery_unknown",
                        Some("expired sending lease"),
                        &now,
                    )
                    .await?;
                }
            }
            let sql = format!(
                "SELECT id FROM post_comment_jobs WHERE ((operator_retry_only=0 AND status IN ('pending','retry_wait') AND next_attempt_at<=?1) OR (status='processing' AND lease_expires_at<=?1)) AND {} ORDER BY next_attempt_at,id LIMIT 1",
                scoped(2)
            );
            let mut rows = tx
                .query(&sql, turso::params![now.as_str(), self.scope.as_str()])
                .await?;
            let candidate = rows.next().await?.map(|r| r.get::<i64>(0)).transpose()?;
            drop(rows);
            let Some(id) = candidate else { return Ok(None) };
            let sql = format!(
                "UPDATE post_comment_jobs SET status='processing',attempts=attempts+1,lease_reclaim_count=lease_reclaim_count+CASE WHEN status='processing' THEN 1 ELSE 0 END,processing_started_at=?2,sending_started_at=NULL,lease_expires_at=?3,updated_at=?2 WHERE id=?1 RETURNING {JOB_COLUMNS}"
            );
            let mut rows = tx
                .query(
                    &sql,
                    turso::params![
                        id,
                        now,
                        after(instant, POST_COMMENT_PROCESSING_LEASE_SECONDS)?
                    ],
                )
                .await?;
            let job = job_from_row(&rows.next().await?.context("claim candidate disappeared")?)?;
            ensure!(rows.next().await?.is_none(), "nonunique comment claim");
            Ok(Some(job))
        })
    }
    async fn list_delivery_unknown_post_comment_jobs(
        &self,
        limit: i64,
    ) -> Result<Vec<PostCommentJobReconciliationView>> {
        ensure!(limit >= 0, "negative comment list limit");
        let c = self.connect().await?;
        let sql = format!(
            "SELECT {RECONCILE_COLUMNS} FROM post_comment_jobs WHERE status='delivery_unknown' AND {} ORDER BY updated_at,id LIMIT ?2",
            scoped(1)
        );
        let mut rows = c
            .query(&sql, turso::params![self.scope.as_str(), limit])
            .await?;
        let mut result = Vec::new();
        while let Some(r) = rows.next().await? {
            result.push(reconcile_from_row(&r)?);
        }
        Ok(result)
    }
    async fn inspect_post_comment_job(
        &self,
        id: i64,
    ) -> Result<Option<PostCommentJobReconciliationView>> {
        let c = self.connect().await?;
        let sql = format!(
            "SELECT {RECONCILE_COLUMNS} FROM post_comment_jobs WHERE id=?1 AND {}",
            scoped(2)
        );
        let mut rows = c
            .query(&sql, turso::params![id, self.scope.as_str()])
            .await?;
        rows.next()
            .await?
            .map(|r| reconcile_from_row(&r))
            .transpose()
    }
    async fn mark_delivery_unknown_post_comment_delivered(
        &self,
        id: i64,
        message: i32,
        audit: OperatorAuditParams<'_>,
    ) -> Result<CasResult> {
        self.operator_resolve(id, Some(message), audit).await
    }
    async fn mark_delivery_unknown_post_comment_failed(
        &self,
        id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> Result<CasResult> {
        self.operator_resolve(id, None, audit).await
    }
    async fn claim_delivery_unknown_post_comment_for_operator_retry(
        &self,
        id: i64,
        audit: OperatorAuditParams<'_>,
    ) -> Result<Option<PostCommentJob>> {
        audit_valid(&audit)?;
        write_tx!(self, |tx, instant, now| {
            let sql = format!(
                "UPDATE post_comment_jobs SET status='processing',attempts=attempts+1,processing_started_at=?2,sending_started_at=NULL,lease_expires_at=?3,operator_retry_only=1,updated_at=?2 WHERE id=?1 AND status='delivery_unknown' AND {} RETURNING {JOB_COLUMNS}",
                scoped(4)
            );
            let mut rows = tx
                .query(
                    &sql,
                    turso::params![
                        id,
                        now.as_str(),
                        after(instant, POST_COMMENT_PROCESSING_LEASE_SECONDS)?,
                        self.scope.as_str()
                    ],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let job = job_from_row(&row)?;
            ensure!(
                rows.next().await?.is_none(),
                "nonunique operator retry claim"
            );
            drop(rows);
            insert_audit(
                &tx,
                id,
                "retry",
                "delivery_unknown",
                "processing",
                &audit,
                &now,
            )
            .await?;
            Ok(Some(job))
        })
    }
    async fn mark_operator_retry_post_comment_terminal_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> Result<CasResult> {
        write_tx!(self, |tx, _instant, now| {
            if !job.operator_retry_only || !owned(&tx, job, &self.scope).await? {
                return Ok(CasResult::LeaseLost);
            }
            let mut rows=tx.query("SELECT status FROM post_comment_jobs WHERE id=?1 AND status IN ('processing','sending')",turso::params![job.id]).await?;
            let Some(row) = rows.next().await? else {
                return Ok(CasResult::LeaseLost);
            };
            let previous = row.get::<String>(0)?;
            drop(rows);
            ensure!(tx.execute("UPDATE post_comment_jobs SET status='failed',error_kind=?2,processing_started_at=NULL,sending_started_at=NULL,lease_expires_at=NULL,operator_retry_only=0,updated_at=?3 WHERE id=?1",turso::params![job.id,error_kind.as_str(),now.as_str()]).await?==1,"operator failure target missing");
            insert_outcome(
                &tx,
                job.id,
                &previous,
                "failed",
                Some(error_kind.as_str()),
                &now,
            )
            .await?;
            Ok(CasResult::Applied)
        })
    }
    async fn begin_post_comment_delivery(&self, job: &PostCommentJob) -> Result<CasResult> {
        write_tx!(self, |tx, instant, now| {
            if !owned(&tx, job, &self.scope).await? {
                return Ok(CasResult::LeaseLost);
            }
            CasResult::from_rows_affected(tx.execute("UPDATE post_comment_jobs SET status='sending',sending_started_at=?2,lease_expires_at=?3,updated_at=?2 WHERE id=?1 AND status='processing' AND lease_expires_at>?2",
                turso::params![job.id,now,after(instant,POST_COMMENT_DELIVERY_LEASE_SECONDS)?]).await?)
        })
    }
    async fn mark_post_comment_pre_send_failed(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
    ) -> Result<CasResult> {
        self.ordinary_failure(job, "processing", error_kind, None)
            .await
    }
    async fn mark_post_comment_send_rejected(
        &self,
        job: &PostCommentJob,
        error_kind: CommentErrorKind,
        retry_after_seconds: Option<i64>,
    ) -> Result<CasResult> {
        self.ordinary_failure(job, "sending", error_kind, retry_after_seconds)
            .await
    }
    async fn mark_post_comment_delivery_unknown(&self, job: &PostCommentJob) -> Result<CasResult> {
        write_tx!(self, |tx, _instant, now| {
            if !owned(&tx, job, &self.scope).await? {
                return Ok(CasResult::LeaseLost);
            }
            let result=CasResult::from_rows_affected(tx.execute("UPDATE post_comment_jobs SET status='delivery_unknown',error_kind='delivery_unknown',lease_expires_at=NULL,updated_at=?2 WHERE id=?1 AND status='sending'",turso::params![job.id,now.as_str()]).await?)?;
            if result == CasResult::Applied && job.operator_retry_only {
                insert_outcome(&tx, job.id, "sending", "delivery_unknown", None, &now).await?;
            }
            Ok(result)
        })
    }
}

impl TursoCommentQueue {
    async fn operator_resolve(
        &self,
        id: i64,
        message: Option<i32>,
        audit: OperatorAuditParams<'_>,
    ) -> Result<CasResult> {
        audit_valid(&audit)?;
        write_tx!(self, |tx, _instant, now| {
            let (action, status) = if message.is_some() {
                ("mark_delivered", "sent")
            } else {
                ("mark_failed", "failed")
            };
            let sql = format!(
                "UPDATE post_comment_jobs SET status=?2,bot_comment_message_id=coalesce(?3,bot_comment_message_id),sent_at=CASE WHEN ?2='sent' THEN ?4 ELSE sent_at END,error_kind=CASE WHEN ?2='failed' THEN 'operator_marked_failed' ELSE NULL END,processing_started_at=NULL,sending_started_at=NULL,lease_expires_at=NULL,operator_retry_only=0,updated_at=?4 WHERE id=?1 AND status='delivery_unknown' AND {}",
                scoped(5)
            );
            let result = CasResult::from_rows_affected(
                tx.execute(
                    &sql,
                    turso::params![
                        id,
                        status,
                        message.map(i64::from),
                        now.as_str(),
                        self.scope.as_str()
                    ],
                )
                .await?,
            )?;
            if result == CasResult::Applied {
                insert_audit(&tx, id, action, "delivery_unknown", status, &audit, &now).await?;
            }
            Ok(result)
        })
    }
    async fn ordinary_failure(
        &self,
        job: &PostCommentJob,
        phase: &str,
        error: CommentErrorKind,
        minimum: Option<i64>,
    ) -> Result<CasResult> {
        write_tx!(self, |tx, instant, now| {
            // Valid pipeline calls always route an operator claim to the
            // audited terminal path, never ordinary retry.
            if job.operator_retry_only || !owned(&tx, job, &self.scope).await? {
                return Ok(CasResult::LeaseLost);
            }
            let delay = error
                .is_retryable()
                .then(|| retry_delay_seconds(job.attempts, minimum))
                .flatten();
            let (status, seconds) = match delay {
                Some(delay) => ("retry_wait", delay),
                None => ("failed", 0),
            };
            CasResult::from_rows_affected(tx.execute("UPDATE post_comment_jobs SET status=?3,error_kind=?4,next_attempt_at=?5,lease_expires_at=NULL,updated_at=?2 WHERE id=?1 AND status=?6 AND (?6<>'processing' OR lease_expires_at>?2)",turso::params![job.id,now,status,error.as_str(),after(instant,seconds)?,phase]).await?)
        })
    }
}

impl CommentDeliveryRepository for TursoCommentQueue {
    async fn finalize_archived_post_comment_sent(
        &self,
        job: &PostCommentJob,
        receipt: &ArchivedCommentReceipt<'_, Self>,
        completed: FinalizePostCommentSent<'_>,
    ) -> Result<CasResult> {
        if !receipt.matches(self, job, &completed) {
            return Ok(CasResult::LeaseLost);
        }
        let generation = &completed.generation;
        for value in [
            generation.provider,
            generation.model,
            generation.prompt,
            generation.response,
            generation.final_html,
            completed.cleaned_post_text,
            completed.bot_comment,
        ] {
            text(value)?;
        }
        let attempts = serde_json::to_string(generation.attempts)?;
        let used_ids = serde_json::to_string(generation.used_chat_message_ids)?;
        let search = completed
            .history_used_search_result
            .map(serde_json::to_string)
            .transpose()?;
        write_tx!(self, |tx, _instant, now| {
            // As in PG, the confirmed current sending attempt can win
            // against lease recovery if recovery has not already changed
            // its status. A recovered delivery_unknown row cannot be sent.
            if !owned(&tx, job, &self.scope).await? {
                return Ok(CasResult::LeaseLost);
            }
            let result=CasResult::from_rows_affected(tx.execute(
                "UPDATE post_comment_jobs SET status='sent',bot_comment_message_id=?2,sent_at=?3,error_kind=NULL,lease_expires_at=NULL,operator_retry_only=0,updated_at=?3 WHERE id=?1 AND status='sending' AND cleaned_post_text=?4",
                turso::params![job.id,i64::from(completed.bot_comment_message_id),now.as_str(),job.cleaned_post_text.as_str()]
            ).await?)?;
            if result != CasResult::Applied {
                return Ok(result);
            }
            // Exact semantics of PG's partial conflict target. A matching
            // pre-existing generation is preserved, not re-written; other
            // constraint failures must abort the complete transaction.
            let mut rows = tx
                .query(
                    "SELECT 1 FROM llm_generations WHERE post_comment_job_id=?1",
                    turso::params![job.id],
                )
                .await?;
            let exists = rows.next().await?.is_some();
            drop(rows);
            if !exists {
                ensure!(tx.execute("INSERT INTO llm_generations(post_comment_job_id,provider,model,prompt,image_used,response,final_html,attempts,used_search_result_id,used_chat_message_ids,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    turso::params![job.id,generation.provider,generation.model,generation.prompt,i64::from(generation.image_used),generation.response,generation.final_html,attempts,generation.used_search_result_id.map(i64::from),used_ids,now.as_str()]).await?==1,"generation insert affected unexpected rows");
            }
            // Only source identity conflict is idempotent. A different
            // UNIQUE(post_comment_job_id) conflict aborts sent + generation.
            let inserted=tx.execute("INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,next_attempt_at,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?7) ON CONFLICT(source_channel_id,source_message_id) DO NOTHING",
                turso::params![job.id,completed.source_channel_id,i64::from(completed.source_message_id),completed.cleaned_post_text,completed.bot_comment,search,now.as_str()]).await?;
            ensure!(inserted <= 1, "history insert affected unexpected rows");
            if job.operator_retry_only {
                insert_outcome(&tx, job.id, "sending", "sent", None, &now).await?;
            }
            Ok(CasResult::Applied)
        })
    }

    async fn load_recent_bot_comments(
        &self,
        discussion_chat_id: i64,
        source_channel_id: i64,
    ) -> Result<Vec<String>> {
        ensure!(
            self.route_allowed(discussion_chat_id, source_channel_id),
            "outside first-comment route scope"
        );
        let conn = self.connect().await?;
        let mut rows=conn.query("SELECT coalesce(g.response,g.final_html) FROM llm_generations g JOIN post_comment_jobs j ON j.id=g.post_comment_job_id WHERE j.discussion_chat_id=?1 AND j.source_channel_id=?2 AND coalesce(g.response,g.final_html) IS NOT NULL ORDER BY g.created_at DESC LIMIT 12",
            turso::params![discussion_chat_id,source_channel_id]).await?;
        let mut output = Vec::new();
        while let Some(row) = rows.next().await? {
            let trimmed = normalize_comment_text(&row.get::<String>(0)?);
            if !trimmed.trim().is_empty() {
                output.push(trimmed)
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod research;
#[cfg(test)]
pub(crate) use research::{ResearchIdentityFloors, research_schema};
