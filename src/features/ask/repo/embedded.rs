//! Staged scoped Ask audit. It records actual worker lifecycle state, not
//! authorization decisions or an alternative MCP service.
use super::{CreateAskRunParams, RenderAudit, delivery_certainty_as_str};
use crate::{
    db::{
        turso_native::{norm_ddl, require_native_identity},
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::ask::{
        notes::embedded::{ASK_RUNS_DDL, ASK_RUNS_INDEX},
        types::{AskRunStatus, ToolCallAudit},
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use std::{path::Path, sync::Arc, time::Duration};
use teloxide::drafter::DeliveryCertainty;
use turso::Connection;

// Same DDL as tools/turso-migration/real-schema/ask_storage_snapshot_native.sql,
// source migrations 20260717100000, 20260801130000, 20260802120000.
pub const ASK_TOOL_CALLS_DDL: &str = "CREATE TABLE ask_tool_calls (id INTEGER PRIMARY KEY AUTOINCREMENT, ask_run_id INTEGER NOT NULL REFERENCES ask_runs(id) ON DELETE CASCADE, step_number INTEGER NOT NULL CHECK(step_number BETWEEN -2147483648 AND 2147483647), tool_name TEXT NOT NULL, arguments TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(arguments)), status TEXT NOT NULL, result_count INTEGER CHECK(result_count BETWEEN -2147483648 AND 2147483647), latency_ms INTEGER,error_kind TEXT,created_at TEXT NOT NULL)";
pub const ASK_TOOL_CALLS_INDEX: &str =
    "CREATE INDEX ask_tool_calls_run_idx ON ask_tool_calls(ask_run_id,step_number)";

#[derive(Debug, Clone, Copy)]
pub struct AuditIdentityFloors {
    pub ask_runs: i64,
    pub tool_calls: i64,
}

pub struct TursoAskAudit {
    db: turso::Database,
    conversation_chat_id: i64,
    requester_user_id: i64,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    #[cfg(any(test, feature = "search-turso"))]
    worker_fault: std::sync::atomic::AtomicBool,
}

impl TursoAskAudit {
    /// Only call after worker admission has established actual chat and
    /// requester identity; this does not authorize an Ask request itself.
    pub async fn open_with_clock(
        path: &Path,
        chat_id: i64,
        requester: i64,
        floors: AuditIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(path.is_file(), "native ask audit must be prepared offline");
        let db = turso::Builder::new_local(path.to_str().context("native ask audit path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, chat_id, requester, floors, clock).await
    }
    pub async fn from_database(
        db: turso::Database,
        chat_id: i64,
        requester: i64,
        floors: AuditIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(chat_id != 0 && requester > 0, "invalid ask audit scope");
        let audit = Self {
            db,
            conversation_chat_id: chat_id,
            requester_user_id: requester,
            clock: Arc::new(clock),
            #[cfg(any(test, feature = "search-turso"))]
            worker_fault: std::sync::atomic::AtomicBool::new(false),
        };
        let c = audit.connect().await?;
        require_native_identity(&c, "ask_runs", ASK_RUNS_DDL, floors.ask_runs).await?;
        require_native_identity(&c, "ask_tool_calls", ASK_TOOL_CALLS_DDL, floors.tool_calls)
            .await?;
        for (name, ddl) in [
            ("ask_runs_chat_created_idx", ASK_RUNS_INDEX),
            ("ask_tool_calls_run_idx", ASK_TOOL_CALLS_INDEX),
        ] {
            let mut rows = c
                .query(
                    "SELECT sql FROM sqlite_schema WHERE name=? AND type='index'",
                    (name,),
                )
                .await?;
            let actual = rows
                .next()
                .await?
                .context("missing audit index")?
                .get::<String>(0)?;
            ensure!(
                rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
                "invalid audit index"
            );
        }
        let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE tbl_name IN ('ask_runs','ask_tool_calls') AND (type='trigger' OR (type='index' AND sql IS NOT NULL AND name NOT IN ('ask_runs_chat_created_idx','ask_tool_calls_run_idx'))) LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected audit schema object"
        );
        drop(rows);
        let mut rows = c.query("PRAGMA foreign_key_check", ()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "native ask audit FK violations"
        );
        drop(rows);
        // Validate timestamp domain without reading questions, answers or arguments.
        let mut rows=c.query("SELECT created_at,completed_at,render_captured_now FROM ask_runs UNION ALL SELECT created_at,NULL,NULL FROM ask_tool_calls",()).await?;
        while let Some(row) = rows.next().await? {
            for idx in [0, 1, 2] {
                if let Some(ts) = row.get::<Option<String>>(idx)? {
                    ensure!(
                        parse_canonical_timestamp(&ts).is_some(),
                        "invalid native audit timestamp"
                    );
                }
            }
        }
        Ok(audit)
    }

    /// Once the real worker reports an audit storage error, do not allow
    /// this request to cross its final delivery fence. Direct repository
    /// calls used in migration tests remain ordinary Result operations.
    #[cfg(any(test, feature = "search-turso"))]
    pub(crate) fn observe_worker<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.worker_fault
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        result
    }

    #[cfg(any(test, feature = "search-turso"))]
    pub(crate) async fn require_delivery_ready(&self, id: i64, status: AskRunStatus) -> Result<()> {
        ensure!(
            !self.worker_fault.load(std::sync::atomic::Ordering::SeqCst),
            "native Ask worker audit has a storage failure"
        );
        let c = self.connect().await?;
        let mut rows=c.query("SELECT 1 FROM ask_runs WHERE id=? AND chat_id=? AND requester_user_id=? AND status=?",(id,self.conversation_chat_id,self.requester_user_id,status.as_str())).await?;
        ensure!(
            rows.next().await?.is_some(),
            "native Ask final outcome has not been durably staged"
        );
        Ok(())
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = c.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("missing FK mode")?
                .get::<i64>(0)?
                == 1,
            "foreign keys disabled"
        );
        drop(rows);
        Ok(c)
    }
    fn stamp(value: DateTime<Utc>) -> Result<String> {
        let ts = DateTime::from_timestamp_micros(value.timestamp_micros())
            .context("audit timestamp out of range")?;
        let value = canonical_timestamp(ts);
        ensure!(
            parse_canonical_timestamp(&value).is_some(),
            "unsupported audit timestamp"
        );
        Ok(value)
    }
    fn now(&self) -> Result<String> {
        Self::stamp((self.clock)())
    }
    async fn require_run_owner(&self, c: &Connection, id: i64) -> Result<()> {
        let mut rows = c
            .query(
                "SELECT 1 FROM ask_runs WHERE id=? AND chat_id=? AND requester_user_id=?",
                (id, self.conversation_chat_id, self.requester_user_id),
            )
            .await?;
        ensure!(
            rows.next().await?.is_some(),
            "audit run not in bound request scope"
        );
        Ok(())
    }
    pub async fn create_run(&self, input: CreateAskRunParams<'_>) -> Result<i64> {
        ensure!(
            input.chat_id == self.conversation_chat_id
                && input.requester_user_id == self.requester_user_id,
            "audit input outside bound request scope"
        );
        let c = self.connect().await?;
        let mut rows=c.query("INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,reply_to_message_id,provider,model,status,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,'running',?8) RETURNING id",
          turso::params![input.chat_id,i64::from(input.command_message_id),input.requester_user_id,input.question,input.reply_to_message_id.map(i64::from),input.provider,input.model,self.now()?]).await?;
        let id = rows
            .next()
            .await?
            .context("missing native ask run ID")?
            .get::<i64>(0)?;
        ensure!(rows.next().await?.is_none(), "unexpected ask run result");
        Ok(id)
    }
    pub async fn record_tool_call(&self, audit: ToolCallAudit<'_>) -> Result<()> {
        // PG result_count is integer although the Rust audit struct uses i64.
        let count = audit
            .result_count
            .map(i32::try_from)
            .transpose()?
            .map(i64::from);
        let c = self.connect().await?;
        let inserted=c.execute("INSERT INTO ask_tool_calls(ask_run_id,step_number,tool_name,arguments,status,result_count,latency_ms,error_kind,created_at)
          SELECT id,?4,?5,?6,?7,?8,?9,?10,?11 FROM ask_runs WHERE id=?1 AND chat_id=?2 AND requester_user_id=?3",
          turso::params![audit.ask_run_id,self.conversation_chat_id,self.requester_user_id,i64::from(audit.step_number),audit.tool_name,
          serde_json::to_string(audit.arguments)?,audit.status.as_str(),count,audit.latency_ms,audit.error_kind,self.now()?]).await?;
        ensure!(inserted == 1, "audit run not in bound request scope");
        Ok(())
    }
    pub async fn record_model_turn(
        &self,
        id: i64,
        turn: usize,
        provider: &str,
        model: &str,
    ) -> Result<()> {
        let c = self.connect().await?;
        let n=c.execute("UPDATE ask_runs SET provider=?4,model=?5,step_count=max(step_count,?6) WHERE id=?1 AND chat_id=?2 AND requester_user_id=?3 AND status='running'",
          turso::params![id,self.conversation_chat_id,self.requester_user_id,provider,model,i64::from(i32::try_from(turn).unwrap_or(i32::MAX))]).await?;
        if n == 0 {
            self.require_run_owner(&c, id).await?;
        }
        Ok(())
    }
    pub async fn finish_run(
        &self,
        id: i64,
        status: AskRunStatus,
        answer_markdown: Option<&str>,
        render: RenderAudit,
        error_kind: Option<&str>,
    ) -> Result<()> {
        let c = self.connect().await?;
        let done = if matches!(status, AskRunStatus::Completed | AskRunStatus::Failed) {
            Some(self.now()?)
        } else {
            None
        };
        let updated=c.execute("UPDATE ask_runs SET status=?4,error_kind=?5,answer_markdown=?6,render_captured_now=?7,render_dialect=?8,render_timezone=?9,
          renderer_revision=?10,rendered_markdown=?11,render_version=?12,delivery_certainty=?13,delivery_outcome=?14,
          tool_call_count=(SELECT count(*) FROM ask_tool_calls WHERE ask_run_id=?1),
          step_count=max(step_count,coalesce((SELECT max(step_number) FROM ask_tool_calls WHERE ask_run_id=?1),0)),completed_at=?15
          WHERE id=?1 AND chat_id=?2 AND requester_user_id=?3 AND (SELECT count(*) FROM ask_tool_calls WHERE ask_run_id=?1)<=2147483647",
          turso::params![id,self.conversation_chat_id,self.requester_user_id,status.as_str(),error_kind,answer_markdown,render.captured_now.map(Self::stamp).transpose()?,render.dialect,render.timezone,render.renderer_revision,render.rendered_markdown,render.version,render.delivery_certainty.map(delivery_certainty_as_str),render.delivery_outcome,done]).await?;
        ensure!(
            updated == 1,
            "audit run not in bound request scope or source count overflow"
        );
        Ok(())
    }
    pub async fn finish_delivery(
        &self,
        id: i64,
        status: AskRunStatus,
        outcome: &str,
        certainty: Option<DeliveryCertainty>,
    ) -> Result<()> {
        let c = self.connect().await?;
        let updated=c.execute("UPDATE ask_runs SET status=?4,delivery_outcome=?5,delivery_certainty=?6,completed_at=?7 WHERE id=?1 AND chat_id=?2 AND requester_user_id=?3",
          turso::params![id,self.conversation_chat_id,self.requester_user_id,status.as_str(),outcome,certainty.map(delivery_certainty_as_str),self.now()?]).await?;
        ensure!(updated == 1, "audit run not in bound request scope");
        Ok(())
    }
}

#[cfg(test)]
/// Strict tiny fixture decoder for Telorite's text-only multipart form.
/// Uses the actual declared boundary and rejects duplicate/non-JSON
/// fields; does not provide generic multipart/server functionality.
pub(crate) fn fixture_rich_request(
    headers: &axum::http::HeaderMap,
    body: &[u8],
) -> Option<serde_json::Value> {
    if body.len() > 64 * 1024 {
        return None;
    }
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)?
        .to_str()
        .ok()?;
    if content_type.starts_with("application/json") {
        return serde_json::from_slice(body).ok();
    }
    let mut fields = content_type.split(';');
    if fields.next()?.trim() != "multipart/form-data" {
        return None;
    }
    let boundary = fields
        .find_map(|field| field.trim().strip_prefix("boundary="))?
        .trim_matches('"');
    if boundary.is_empty() || boundary.len() > 128 {
        return None;
    }
    let delimiter = format!("--{boundary}");
    let text = std::str::from_utf8(body).ok()?;
    let mut parts = text.split(&delimiter);
    if !parts.next()?.is_empty() {
        return None;
    }
    let mut result = serde_json::Map::new();
    let mut closed = false;
    for part in parts {
        if part == "--\r\n" || part == "--" {
            closed = true;
            break;
        }
        let part = part.strip_prefix("\r\n")?.strip_suffix("\r\n")?;
        let (header, value) = part.split_once("\r\n\r\n")?;
        let disposition = header.lines().find(|line| {
            line.to_ascii_lowercase()
                .starts_with("content-disposition:")
        })?;
        if disposition.contains("filename=") {
            return None;
        }
        let name = disposition
            .split(';')
            .find_map(|attr| attr.trim().strip_prefix("name="))?
            .trim_matches('"');
        if name.is_empty()
            || result
                .insert(name.to_owned(), serde_json::from_str(value).ok()?)
                .is_some()
        {
            return None;
        }
    }
    closed.then_some(serde_json::Value::Object(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::ask::types::ToolCallStatus;
    use serde_json::json;
    fn params<'a>(chat_id: i64, requester_user_id: i64) -> CreateAskRunParams<'a> {
        CreateAskRunParams {
            chat_id,
            command_message_id: 55,
            requester_user_id,
            question: "synthetic request",
            reply_to_message_id: Some(54),
            provider: "fixture",
            model: None,
        }
    }
    async fn prepared(path: &Path) -> Result<turso::Database> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        for ddl in [
            ASK_RUNS_DDL,
            ASK_RUNS_INDEX,
            ASK_TOOL_CALLS_DDL,
            ASK_TOOL_CALLS_INDEX,
        ] {
            c.execute(ddl, ()).await?;
        }
        Ok(db)
    }
    #[tokio::test]
    async fn audit_scope_count_render_and_unknown_delivery_reopen() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("ask-audit.db");
        let db = prepared(&path).await?;
        let floors = AuditIdentityFloors {
            ask_runs: 0,
            tool_calls: 0,
        };
        let repo = TursoAskAudit::from_database(db.clone(), -701, 7, floors, Utc::now).await?;
        let other = TursoAskAudit::from_database(db.clone(), -701, 8, floors, Utc::now).await?;
        let id = repo.create_run(params(-701, 7)).await?;
        assert!(other.create_run(params(-701, 7)).await.is_err());
        assert!(
            other
                .record_model_turn(id, 100, "bad", "bad")
                .await
                .is_err()
        );
        repo.record_model_turn(id, 3, "fixture", "model").await?;
        repo.record_model_turn(id, 1, "fixture", "model").await?;
        let arguments = json!({"nested":["quoted",{"n":7}]});
        let call = |step_number, status, result_count| ToolCallAudit {
            ask_run_id: id,
            step_number,
            tool_name: "chat.count_messages",
            arguments: &arguments,
            status,
            result_count,
            latency_ms: Some(14),
            error_kind: None,
        };
        assert!(
            other
                .record_tool_call(call(4, ToolCallStatus::Completed, Some(3)))
                .await
                .is_err()
        );
        repo.record_tool_call(call(4, ToolCallStatus::Completed, Some(3)))
            .await?;
        repo.record_tool_call(call(4, ToolCallStatus::SkippedDuplicate, None))
            .await?;
        assert!(
            repo.record_tool_call(call(5, ToolCallStatus::Completed, Some(i64::MAX)))
                .await
                .is_err()
        );
        let now = Utc::now();
        repo.finish_run(
            id,
            AskRunStatus::DeliveryPending,
            Some("answer"),
            RenderAudit {
                captured_now: Some(now),
                dialect: Some("fixture".into()),
                timezone: Some("UTC".into()),
                renderer_revision: Some("fixture-r".into()),
                rendered_markdown: Some("rendered".into()),
                version: Some("version".into()),
                ..Default::default()
            },
            None,
        )
        .await?;
        // Source record_model_turn is a no-op after running.
        repo.record_model_turn(id, 99, "wrong", "wrong").await?;
        let c = repo.connect().await?;
        let mut rows=c.query("SELECT status,step_count,tool_call_count,provider,model,completed_at,rendered_markdown FROM ask_runs WHERE id=?",(id,)).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<String>(0)?, "delivery_pending");
        assert_eq!(row.get::<i64>(1)?, 4);
        assert_eq!(row.get::<i64>(2)?, 2);
        assert_eq!(row.get::<String>(3)?, "fixture");
        assert_eq!(row.get::<String>(4)?, "model");
        assert!(row.get::<Option<String>>(5)?.is_none());
        assert_eq!(row.get::<String>(6)?, "rendered");
        drop(rows);
        assert!(
            other
                .finish_delivery(id, AskRunStatus::Completed, "bad", None)
                .await
                .is_err()
        );
        repo.finish_delivery(
            id,
            AskRunStatus::Failed,
            "rich_delivery_unknown",
            Some(DeliveryCertainty::Unknown),
        )
        .await?;
        drop(c);
        drop(repo);
        drop(other);
        drop(db);
        let reopened = TursoAskAudit::open_with_clock(&path, -701, 7, floors, Utc::now).await?;
        let c = reopened.connect().await?;
        let mut rows=c.query("SELECT status,delivery_outcome,delivery_certainty,completed_at FROM ask_runs WHERE id=?",(id,)).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<String>(0)?, "failed");
        assert_eq!(row.get::<String>(1)?, "rich_delivery_unknown");
        assert_eq!(row.get::<String>(2)?, "unknown");
        assert!(row.get::<Option<String>>(3)?.is_some());
        drop(rows);
        c.execute("DELETE FROM ask_runs WHERE id=?", (id,)).await?;
        let mut rows = c.query("SELECT count(*) FROM ask_tool_calls", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        drop(rows);
        assert!(reopened.create_run(params(-701, 7)).await? > id);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_audit_fixture"]
    async fn postgres_ask_audit_lifecycle_oracle() -> Result<()> {
        let dsn = std::env::var("TEST_ASK_AUDIT_DATABASE_URL")
            .context("isolated audit fixture DSN required")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_audit_fixture",
            "not a disposable audit fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_audit_fixture",
            "wrong fixture database"
        );
        let profile_creation = include_str!("../../../../migrations/20260630190000_chat_stats.sql")
            .split(';')
            .find(|s| {
                s.trim_start()
                    .starts_with("create table if not exists telegram_user_profiles (")
            })
            .context("missing source profile DDL")?;
        sqlx::raw_sql(profile_creation).execute(&pool).await?;
        for ddl in [
            include_str!("../../../../migrations/20260717100000_ask_notes_and_audit.sql"),
            include_str!("../../../../migrations/20260801130000_add_ask_time_render_audit.sql"),
            include_str!("../../../../migrations/20260802120000_expand_ask_time_render_audit.sql"),
        ] {
            sqlx::raw_sql(ddl).execute(&pool).await?;
        }
        let temp = tempfile::tempdir()?;
        let db = prepared(&temp.path().join("audit.db")).await?;
        let native = TursoAskAudit::from_database(
            db,
            -701,
            7,
            AuditIdentityFloors {
                ask_runs: 0,
                tool_calls: 0,
            },
            Utc::now,
        )
        .await?;
        let id = super::super::create_run(&pool, params(-701, 7)).await?;
        assert_eq!(id, native.create_run(params(-701, 7)).await?);
        for step in [3, 1] {
            super::super::record_model_turn(&pool, id, step, "fixture", "model").await?;
            native
                .record_model_turn(id, step, "fixture", "model")
                .await?;
        }
        let args = json!({"exact":9007199254740993_i64,"nested":[false,"fixture"]});
        let call = |status, count| ToolCallAudit {
            ask_run_id: id,
            step_number: 4,
            tool_name: "chat.count_messages",
            arguments: &args,
            status,
            result_count: count,
            latency_ms: Some(14),
            error_kind: None,
        };
        for (status, count) in [
            (ToolCallStatus::Completed, Some(3)),
            (ToolCallStatus::SkippedDuplicate, None),
        ] {
            super::super::record_tool_call(&pool, call(status, count)).await?;
            native.record_tool_call(call(status, count)).await?;
        }
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:01:00.123456Z")?.with_timezone(&Utc);
        let render = || RenderAudit {
            captured_now: Some(now),
            dialect: Some("fixture".into()),
            timezone: Some("UTC".into()),
            renderer_revision: Some("fixture-r".into()),
            rendered_markdown: Some("rendered".into()),
            version: Some("version".into()),
            ..Default::default()
        };
        super::super::finish_run(
            &pool,
            id,
            AskRunStatus::DeliveryPending,
            Some("answer"),
            render(),
            None,
        )
        .await?;
        native
            .finish_run(
                id,
                AskRunStatus::DeliveryPending,
                Some("answer"),
                render(),
                None,
            )
            .await?;
        let pg:serde_json::Value=sqlx::query_scalar("SELECT jsonb_build_array(status,step_count,tool_call_count,provider,model,answer_markdown,rendered_markdown,render_version,render_dialect,render_timezone,renderer_revision,CASE WHEN completed_at IS NULL THEN 1 ELSE 0 END) FROM ask_runs WHERE id=$1").bind(id).fetch_one(&pool).await?;
        let c = native.connect().await?;
        let mut rows=c.query("SELECT json_array(status,step_count,tool_call_count,provider,model,answer_markdown,rendered_markdown,render_version,render_dialect,render_timezone,renderer_revision,CASE WHEN completed_at IS NULL THEN 1 ELSE 0 END) FROM ask_runs WHERE id=?",(id,)).await?;
        let value: serde_json::Value =
            serde_json::from_str(&rows.next().await?.unwrap().get::<String>(0)?)?;
        assert_eq!(pg, value);
        drop(rows);
        let pg_args: serde_json::Value = sqlx::query_scalar(
            "SELECT arguments FROM ask_tool_calls WHERE ask_run_id=$1 ORDER BY id LIMIT 1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await?;
        let mut rows = c
            .query(
                "SELECT arguments FROM ask_tool_calls WHERE ask_run_id=? ORDER BY id LIMIT 1",
                (id,),
            )
            .await?;
        assert_eq!(
            pg_args,
            serde_json::from_str::<serde_json::Value>(
                &rows.next().await?.unwrap().get::<String>(0)?
            )?
        );
        drop(rows);
        super::super::finish_delivery(
            &pool,
            id,
            AskRunStatus::Failed,
            "rich_delivery_unknown",
            Some(DeliveryCertainty::Unknown),
        )
        .await?;
        native
            .finish_delivery(
                id,
                AskRunStatus::Failed,
                "rich_delivery_unknown",
                Some(DeliveryCertainty::Unknown),
            )
            .await?;
        let pg:(String,String,String,bool)=sqlx::query_as("SELECT status,delivery_outcome,delivery_certainty,completed_at IS NOT NULL FROM ask_runs WHERE id=$1").bind(id).fetch_one(&pool).await?;
        let mut rows=c.query("SELECT status,delivery_outcome,delivery_certainty,completed_at IS NOT NULL FROM ask_runs WHERE id=?",(id,)).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(
            pg,
            (
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get::<i64>(3)? == 1
            )
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires exact immutable synthetic ask-storage import artifact (main db and WAL)"]
    async fn actual_imported_memory_gateway_notes_and_audit_runtime_gate() -> Result<()> {
        use crate::{
            features::ask::{
                conversation_memory::{
                    ConversationScope, ConversationTurn, embedded::TursoConversationMemory,
                },
                gateway::embedded::TursoAskGateway,
                notes::{
                    AgentNoteScope,
                    embedded::{NoteIdentityFloors, TursoNotes},
                },
                profile::AgentProfile,
            },
            llm::profiles::{AgentBudgets, AgentMemoryConfig},
        };
        use sha2::{Digest, Sha256};
        let source = std::path::PathBuf::from(
            std::env::var_os("TEST_ASK_IMPORTED_SOURCE")
                .context("synthetic import source path required")?,
        );
        let mut wal = source.as_os_str().to_os_string();
        wal.push("-wal");
        let wal = std::path::PathBuf::from(wal);
        // Exact migration-agent synthetic fixture: no arbitrary or production
        // database can satisfy these digests. Never open the source in place.
        ensure!(
            std::fs::metadata(&source)?.len() == 4096 && std::fs::metadata(&wal)?.len() == 642752,
            "unexpected synthetic fixture size"
        );
        let main = std::fs::read(&source)?;
        let wal = std::fs::read(wal)?;
        let digest = |data: &[u8]| {
            Sha256::digest(data)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        ensure!(
            digest(&main) == "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134",
            "not the qualified synthetic Ask import"
        );
        ensure!(
            digest(&wal) == "16ee39cc4cc850401fad3cd378f8e117f5ae3f449e33df38bcf455a439e1b4b3",
            "not the matching synthetic Ask WAL"
        );
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("ask-import.db");
        std::fs::write(&path, main)?;
        std::fs::write(temp.path().join("ask-import.db-wal"), wal)?;
        let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let instant = DateTime::parse_from_rfc3339("2026-01-01T00:01:00Z")?.with_timezone(&Utc);
        let scope = ConversationScope {
            instance_id: "fixture-a".into(),
            profile_key: "profile-a".into(),
            chat_id: -1004242,
            thread_root_message_id: 0,
            participant_user_id: 7001,
            memory_epoch: 3,
        };
        let memory =
            TursoConversationMemory::from_database(db.clone(), scope.clone(), move || instant)
                .await?;
        let profile = AgentProfile {
            key: "profile-a".into(),
            identity: "fixture".into(),
            display_name: "fixture".into(),
            community_context: String::new(),
            system_prompt: String::new(),
            response_style: String::new(),
            capability_document: None,
            model_route: "fixture".into(),
            tool_allowlist: Vec::new(),
            budgets: AgentBudgets {
                max_steps: 1,
                max_tool_calls: 1,
                action_timeout_sec: 1,
                total_timeout_sec: 1,
                max_output_tokens: 1,
            },
            memory: AgentMemoryConfig {
                enabled: true,
                ..Default::default()
            },
        };
        assert_eq!(memory.capture_epoch(&scope).await?, 3);
        let turns = memory.load_recent(&scope, 0, &profile, None).await?;
        assert_eq!(
            turns
                .iter()
                .map(|t| t.request_message_id)
                .collect::<Vec<_>>(),
            [101, 102]
        );
        assert_eq!(turns[0].source_message_ids, [97, 98]);
        assert_eq!(memory.forget_conversation(&scope).await?, 2);
        assert!(
            !memory
                .append_turn(
                    &scope,
                    &ConversationTurn {
                        request_message_id: 500,
                        reply_to_message_id: None,
                        user_text: "fixture".into(),
                        assistant_text: "fixture".into(),
                        source_message_ids: Vec::new(),
                        source_urls: Vec::new()
                    },
                    30,
                    5
                )
                .await?
        );
        assert_eq!(memory.capture_epoch(&scope).await?, 4);
        let gateway =
            TursoAskGateway::from_database(db.clone(), "fixture-a", -1004242, move || instant)
                .await?;
        assert!(gateway.claim_update(101).await?.is_none());
        let token = gateway
            .claim_update(102)
            .await?
            .context("expired imported claim must be replaceable")?;
        assert!(
            !gateway
                .renew_update(
                    102,
                    uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000102")?
                )
                .await?
        );
        assert!(gateway.renew_update(102, token).await?);
        assert!(gateway.claim_update(103).await?.is_none());
        let notes = TursoNotes::from_database(
            db.clone(),
            -1004242,
            Some((
                AgentNoteScope {
                    conversation_chat_id: -1004242,
                    retrieval_scope_chat_id: -1004242,
                },
                7001,
            )),
            NoteIdentityFloors {
                ask_runs: 5,
                chat_notes: 4,
                user_notes: 5,
            },
            move || instant,
        )
        .await?;
        assert_eq!(
            notes.chat_notes(20, 0).await?.notes[0].note,
            "synthetic active chat note"
        );
        let user_notes = notes.user_notes(7001, 20, 0).await?;
        assert_eq!(user_notes.notes.len(), 1);
        assert_eq!(user_notes.notes[0].note, "synthetic active user note");
        assert!(notes.user_notes(7002, 20, 0).await?.notes.is_empty());
        notes.add_chat_note("new fixture chat note").await?;
        assert_eq!(notes.chat_notes(20, 0).await?.notes[0].id, 5);
        notes
            .add_user_note_from_search(7001, "new fixture user note", &[101])
            .await?;
        assert_eq!(notes.user_notes(7001, 20, 0).await?.notes[0].id, 6);
        let audit = TursoAskAudit::from_database(
            db.clone(),
            -1004242,
            7001,
            AuditIdentityFloors {
                ask_runs: 5,
                tool_calls: 5,
            },
            move || instant,
        )
        .await?;
        let c = audit.connect().await?;
        let mut rows=c.query("SELECT delivery_certainty,delivery_outcome,rendered_markdown FROM ask_runs WHERE id=2",()).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<String>(0)?, "unknown");
        assert_eq!(row.get::<String>(1)?, "delivery_unknown");
        assert_eq!(row.get::<String>(2)?, "synthetic rendered answer");
        drop(rows);
        let mut rows = c
            .query("SELECT arguments FROM ask_tool_calls WHERE id=1", ())
            .await?;
        let value: serde_json::Value =
            serde_json::from_str(&rows.next().await?.unwrap().get::<String>(0)?)?;
        assert_eq!(value["exact"].as_i64(), Some(9007199254740993));
        drop(rows);
        let run = audit.create_run(params(-1004242, 7001)).await?;
        assert_eq!(run, 6);
        let args = json!({"fixture":true});
        audit
            .record_tool_call(ToolCallAudit {
                ask_run_id: run,
                step_number: 1,
                tool_name: "fixture_read",
                arguments: &args,
                status: ToolCallStatus::Completed,
                result_count: Some(1),
                latency_ms: Some(1),
                error_kind: None,
            })
            .await?;
        let mut rows = c
            .query("SELECT id FROM ask_tool_calls WHERE ask_run_id=?", (run,))
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 6);
        drop(rows);
        audit
            .finish_run(
                run,
                AskRunStatus::DeliveryPending,
                Some("fixture answer"),
                RenderAudit::default(),
                None,
            )
            .await?;
        audit
            .finish_delivery(
                run,
                AskRunStatus::Failed,
                "rich_delivery_unknown",
                Some(DeliveryCertainty::Unknown),
            )
            .await?;
        // Explicit imported FK action: original notes survive source audit run
        // deletion while tool calls are cascaded and provenance becomes null.
        c.execute("DELETE FROM ask_runs WHERE id=2", ()).await?;
        for sql in [
            "SELECT count(*) FROM ask_tool_calls WHERE ask_run_id=2",
            "SELECT count(*) FROM telegram_chat_notes WHERE source_ask_run_id=2",
            "SELECT count(*) FROM telegram_user_notes WHERE source_ask_run_id=2",
        ] {
            let mut rows = c.query(sql, ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        }
        assert_eq!(notes.chat_notes(20, 0).await?.notes.len(), 2);
        Ok(())
    }

    /// Full generation worker + canonical RMCP + local Telegram send. The
    /// fixture must be provisioned by the existing MCP schema tool with the
    /// `test` instance, chat -1002, source channel -1001, restricted role
    /// and generated manifest. This is intentionally not full native
    /// dispatcher admission: retrieval remains the real PG/RMCP projection.
    #[tokio::test]
    #[ignore = "requires fresh migrated loopback ask_worker_fixture, genuine restricted MCP role and generated manifest; no external model or Telegram"]
    async fn staged_audit_real_ask_service_rmcp_and_local_delivery() -> Result<()> {
        use crate::{
            features::ask::{profile::AgentProfile, service::AskService, types::AskCommandInput},
            llm::profiles::{AgentBudgets, AgentMemoryConfig, LlmProfiles},
        };
        use axum::{Json, Router, routing::post};
        use serde_json::Value;
        use std::{
            sync::atomic::{AtomicUsize, Ordering},
            time::Duration,
        };
        use teloxide::{
            Bot,
            prelude::*,
            types::{ChatId, MessageId, ParseMode},
            utils::{rich_text::LlmMarkdownFormatter, time::TimeContext},
        };
        ensure!(
            [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy"
            ]
            .iter()
            .all(|key| std::env::var_os(key).is_none()),
            "run the isolated worker fixture without proxy environment"
        );
        let admin_dsn = std::env::var("TEST_ASK_WORKER_ADMIN_URL")
            .context("isolated worker fixture DSN required")?;
        let read_dsn = std::env::var("TEST_ASK_WORKER_MCP_URL")
            .context("restricted worker fixture MCP DSN required")?;
        let manifest = std::env::var("TEST_ASK_WORKER_MANIFEST")
            .context("generated isolated fixture manifest required")?;
        let admin_url = url::Url::parse(&admin_dsn)?;
        let read_url = url::Url::parse(&read_dsn)?;
        for u in [&admin_url, &read_url] {
            ensure!(
                u.host_str() == Some("127.0.0.1") && u.path() == "/ask_worker_fixture",
                "not a disposable worker fixture"
            );
        }
        ensure!(
            admin_url.port() == read_url.port() && read_url.username() == "nedobot_mcp_ro",
            "wrong restricted fixture identity"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&admin_dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_worker_fixture",
            "wrong fixture database"
        );
        let reader = crate::mcp::bootstrap::build_readonly_pool(&read_dsn).await?;
        ensure!(sqlx::query_scalar::<_,bool>("SELECT current_database()='ask_worker_fixture' AND current_user='nedobot_mcp_ro' AND session_user=current_user AND EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND NOT(rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)) AND NOT has_table_privilege(current_user,'public.telegram_messages','SELECT') AND NOT has_table_privilege(current_user,'mcp_private.instance_scope','UPDATE')").fetch_one(&reader).await?,"real restricted MCP fixture role required");
        reader.close().await;
        let config_scope = crate::config::test_config().mcp_read_scope_for_chat(-1002)?;
        // Validate the actual generated manifest and scoped read role before
        // starting a model. No handwritten fake catalog or fake tool handler.
        let _tools =
            crate::mcp::bootstrap::build_ask_chat_tools(&read_dsn, &manifest, config_scope, None)
                .await?;
        drop(_tools); // release its advisory scope lease before worker starts

        let marker = format!("ask-worker-fixture-{}", uuid::Uuid::new_v4());
        let hidden = format!("outside-scope-{}", uuid::Uuid::new_v4());
        let user = 700001_i64;
        let message = 700001_i32;
        let command = message + 1;
        sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id,first_name) VALUES($1,'Fixture') ON CONFLICT DO NOTHING").bind(user).execute(&pool).await?;
        for (chat, text) in [
            (-1002, marker.clone()),
            (-1003, format!("{marker} {hidden}")),
        ] {
            sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,text) VALUES($1,$2,$3,$4)").bind(chat).bind(message).bind(user).bind(text).execute(&pool).await?;
        }
        let requests = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let generated = Arc::new(AtomicUsize::new(0));
        let model_calls = generated.clone();
        let seen = requests.clone();
        let query = marker.clone();
        let delivered = Arc::new(AtomicUsize::new(0));
        let telegram_calls = delivered.clone();
        let app=Router::new().route("/v1/chat/completions",post(move |Json(body):Json<Value>|{
            let seen=seen.clone();let model_calls=model_calls.clone();let query=query.clone();
            async move {
                seen.lock().unwrap().push(body);
                let i=model_calls.fetch_add(1,Ordering::SeqCst);
                let response=if i==0 {
                    let args=json!({"query":query,"match_mode":"literal","limit":5}).to_string();
                    json!({"role":"assistant","content":null,"tool_calls":[
                        {"id":"call-one","type":"function","function":{"name":"chat__search_messages","arguments":args}},
                        {"id":"call-two","type":"function","function":{"name":"chat__search_messages","arguments":args}}
                    ]})
                }else{json!({"role":"assistant","content":"Fixture answer"})};
                Json(json!({"id":format!("fixture-{i}"),"object":"chat.completion","created":1,"model":"fixture-model","choices":[{"index":0,"message":response,"finish_reason":if i==0 {"tool_calls"}else{"stop"}}]}))
            }
        })).route("/{bot}/{method}",post(move |axum::extract::Path((bot,method)):axum::extract::Path<(String,String)>, headers:axum::http::HeaderMap, body:axum::body::Bytes|{let count=telegram_calls.clone();async move {
            // Telorite SendRichMessage is multipart even for a text-only rich
            // message. The fixture accepts only the small textual fields it
            // generated, not arbitrary uploaded files or a production parser.
            let body=fixture_rich_request(&headers,&body);
            let valid=bot=="bot123456:fixture" && method.eq_ignore_ascii_case("sendRichMessage") && body.is_some_and(|body|body["chat_id"].as_i64()==Some(-1002) && body["reply_parameters"]["message_id"].as_i64()==Some(i64::from(command)) && body["rich_message"].to_string().contains("Fixture answer"));
            if !valid {return (axum::http::StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"invalid synthetic request"})));}
            count.fetch_add(1,Ordering::SeqCst);
            (axum::http::StatusCode::OK,Json(json!({"ok":true,"result":{"message_id":700003,"date":1,"chat":{"id":-1002,"type":"supergroup","title":"Synthetic"},"from":{"id":123456,"is_bot":true,"first_name":"Fixture"},"text":"Fixture answer"}})))
        }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        struct Abort(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _server = Abort(server);
        // This ignored test is run alone. Never consume existing process
        // credentials: refuse if any of these names are already populated.
        let vars = [
            ("ASK_DATABASE_URL", read_dsn.as_str()),
            ("MCP_MANIFEST", manifest.as_str()),
            ("ANATASE_ASK_WORKER_FIXTURE_MODEL_KEY", "synthetic-only"),
        ];
        ensure!(
            vars.iter().all(|(key, _)| std::env::var_os(key).is_none()),
            "run worker fixture with isolated environment"
        );
        struct ClearEnv;
        impl Drop for ClearEnv {
            fn drop(&mut self) {
                for key in [
                    "ASK_DATABASE_URL",
                    "MCP_MANIFEST",
                    "ANATASE_ASK_WORKER_FIXTURE_MODEL_KEY",
                ] {
                    unsafe { std::env::remove_var(key) }
                }
            }
        }
        let _environment = ClearEnv;
        for (key, value) in vars {
            unsafe { std::env::set_var(key, value) }
        }
        let topology = format!(
            r#"
[providers.fixture]
driver = "openai_compatible"
base_url = "http://{address}/v1"
api_key_env = "ANATASE_ASK_WORKER_FIXTURE_MODEL_KEY"
[models.fixture]
provider = "fixture"
model = "fixture-model"
[models.fixture.capabilities]
supports_images = false
supports_tools = true
supports_system_prompt = true
structured_output = "prompt_only"
context_window_tokens = 32768
max_output_tokens = 1024
request_timeout_sec = 10
thinking = "none"
[routes.ask]
models = ["fixture"]
[runtime]
"#
        );
        let mut config = crate::config::test_config();
        config
            .community
            .chats
            .get_mut("main")
            .context("fixture chat")?
            .invite_url_env = None;
        config.llm_profiles = Some(LlmProfiles::from_toml(&topology)?);
        config.ask_db_mcp_command = None;
        config.youtube_subtitles_enabled = false;
        config.ask_python_sandbox_enabled = false;
        config.search_enabled = false;
        config.chat_retrieval_embeddings_enabled = false;
        config.agent_profile = Some(AgentProfile {
            key: "fixture".into(),
            identity: "fixture".into(),
            display_name: "fixture".into(),
            community_context: "synthetic".into(),
            system_prompt: "Use supplied tools, then answer.".into(),
            response_style: String::new(),
            capability_document: None,
            model_route: "ask".into(),
            tool_allowlist: vec!["chat.search_messages".into(), "chat.count_messages".into()],
            budgets: AgentBudgets {
                max_steps: 4,
                max_tool_calls: 4,
                action_timeout_sec: 12,
                total_timeout_sec: 30,
                max_output_tokens: 128,
            },
            memory: AgentMemoryConfig::default(),
        });
        let temp = tempfile::tempdir()?;
        let db = prepared(&temp.path().join("audit.db")).await?;
        use crate::features::ask::gateway::embedded::{
            GATEWAY_DDL, GATEWAY_INDEX, TursoAskGateway,
        };
        let setup = db.connect()?;
        setup.execute(GATEWAY_DDL, ()).await?;
        setup.execute(GATEWAY_INDEX, ()).await?;
        drop(setup);
        let gateway = TursoAskGateway::from_database(db.clone(), "test", -1002, Utc::now).await?;
        let lease = gateway
            .claim_update(command)
            .await?
            .context("initial synthetic update claim")?;
        assert!(gateway.claim_update(command).await?.is_none());
        let audit = TursoAskAudit::from_database(
            db,
            -1002,
            user,
            AuditIdentityFloors {
                ask_runs: 0,
                tool_calls: 0,
            },
            Utc::now,
        )
        .await?;
        let formatter = LlmMarkdownFormatter::new();
        let time = TimeContext::from_name("UTC")?;
        let service =
            AskService::new(&pool, &config, -1002, &formatter, &time).with_test_audit(&audit);
        let answer = service
            .execute(
                AskCommandInput {
                    chat_id: -1002,
                    scope_chat_id: -1002,
                    command_message_id: command,
                    requester_user_id: user,
                    requester_identity: "Fixture".into(),
                    question: "Find the synthetic fixture.".into(),
                    reply_to_message_id: None,
                    reply_context: None,
                    reply_image_base64: None,
                    sandbox_files: Vec::new(),
                    allow_mutations: false,
                },
                None,
            )
            .await
            .map_err(|e| anyhow::anyhow!("isolated Ask worker failed: {:?}", e.kind))?;
        ensure!(
            answer.pending_conversation_memory.is_none(),
            "diagnostic read-only path must not write memory"
        );
        let id = answer.ask_run_id.context("missing staged worker audit")?;
        {
            let requests = requests.lock().unwrap();
            ensure!(requests.len() == 2, "expected actual model tool round-trip");
            let observed = requests[1].to_string();
            ensure!(
                observed.contains(&marker) && !observed.contains(&hidden),
                "canonical RMCP search scope violated"
            );
        }
        let c = audit.connect().await?;
        let mut rows=c.query("SELECT status,step_count,tool_call_count,model,completed_at FROM ask_runs WHERE id=?",(id,)).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<String>(0)?, "delivery_pending");
        assert_eq!(row.get::<i64>(1)?, 2);
        assert_eq!(row.get::<i64>(2)?, 2);
        assert_eq!(row.get::<String>(3)?, "fixture-model");
        assert!(row.get::<Option<String>>(4)?.is_none());
        drop(rows);
        let mut rows = c
            .query(
                "SELECT status FROM ask_tool_calls WHERE ask_run_id=? ORDER BY id",
                (id,),
            )
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "completed");
        assert_eq!(
            rows.next().await?.unwrap().get::<String>(0)?,
            "skipped_duplicate"
        );
        drop(rows);
        // Actual native audit worker output rendered through Telorite API
        // against the same loopback mock and staged gateway claim. No actual
        // dispatcher heartbeat, archive completion or external Telegram is
        // inferred from this direct service harness.
        assert!(gateway.renew_update(command, lease).await?);
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(8))
            .build()?;
        let bot = Bot::with_client("123456:fixture", client)
            .set_api_url(url::Url::parse(&format!("http://{address}"))?)
            .parse_mode(ParseMode::Html);
        let sent = crate::telegram::render::send_rich_message_reply(
            &bot,
            ChatId(-1002),
            MessageId(command),
            answer.rendered.rich_message,
        )
        .await?;
        assert_eq!(sent.id.0, 700003);
        assert_eq!(delivered.load(Ordering::SeqCst), 1);
        audit
            .finish_delivery(id, AskRunStatus::Completed, "rich_delivered", None)
            .await?;
        gateway.complete_update(command, lease).await?;
        // Retrying the same admitted update cannot acquire a new claim and
        // thus cannot re-enter generation or delivery in this staged harness.
        assert!(gateway.claim_update(command).await?.is_none());
        assert!(!gateway.renew_update(command, lease).await?);
        assert_eq!(generated.load(Ordering::SeqCst), 2);
        assert_eq!(delivered.load(Ordering::SeqCst), 1);
        let mut rows = c
            .query(
                "SELECT status,delivery_outcome,completed_at FROM ask_runs WHERE id=?",
                (id,),
            )
            .await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<String>(0)?, "completed");
        assert_eq!(row.get::<String>(1)?, "rich_delivered");
        assert!(row.get::<Option<String>>(2)?.is_some());
        drop(rows);
        let mut rows = c
            .query(
                "SELECT count(*) FROM ask_runs WHERE chat_id=-1002 AND command_message_id=?",
                (i64::from(command),),
            )
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM ask_runs WHERE chat_id=-1002 AND command_message_id=$1"
            )
            .bind(command)
            .fetch_one(&pool)
            .await?,
            0
        );
        Ok(())
    }
}
