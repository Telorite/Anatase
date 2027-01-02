//! Explicit staged PostHistory worker repository. Exact source-authored
//! schema shared with the first-comment writer, never an observed-DDL
//! allowlist, and one selected source owner. No production selector yet.
use super::*;
use crate::db::{
    turso_native::{norm_ddl, require_native_identity},
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use std::{collections::BTreeSet, sync::Arc};
use tokio::sync::Mutex;
use turso::{Connection, Value as SqlValue, params_from_iter, transaction::TransactionBehavior};

const SCHEMA: &str = include_str!("../../first_comment/repo/native_schema.sql");
const TABLES: &[&str] = &["post_comment_jobs", "post_history_entries"];

struct Object {
    table: String,
    name: String,
    kind: &'static str,
    sql: String,
}
fn objects() -> anyhow::Result<Vec<Object>> {
    let source = SCHEMA
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut result = Vec::new();
    for statement in source.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let t = norm_ddl(statement);
        let (kind, idx) = match t.get(1).map(String::as_str) {
            Some("table") => ("table", 2),
            Some("index") => ("index", 2),
            Some("unique") if t.get(2).is_some_and(|s| s == "index") => ("index", 3),
            _ => anyhow::bail!("unexpected authored history DDL"),
        };
        let name = t.get(idx).context("missing authored object")?;
        let table = if kind == "table" {
            name
        } else {
            ensure!(
                t.get(idx + 1).is_some_and(|s| s == "on"),
                "invalid authored index parent"
            );
            t.get(idx + 2).context("missing index table")?
        };
        if TABLES.contains(&table.as_str()) {
            result.push(Object {
                table: table.clone(),
                name: name.clone(),
                kind,
                sql: statement.into(),
            });
        }
    }
    ensure!(
        result.iter().filter(|o| o.kind == "table").count() == 2,
        "authored history schema incomplete"
    );
    Ok(result)
}

// These are arithmetic choices only, never storage or serving authority.
// The ranking arithmetic remains confined to the staged test configuration.
#[cfg(test)]
#[derive(Clone, Copy)]
enum HistoryRankArithmetic {
    Scalar,
    // Qualified only for the specific synthetic PG image/extension and x86
    // FMA clone, with all independent probe bits checked before selection.
    PinnedPgvector082X86Fma,
}

#[cfg(test)]
struct HistoryRankRequest<'a> {
    source_channel_id: i64,
    model: &'a str,
    query: &'a [f32],
    half_life_days: f64,
    min_similarity: f64,
    top_k: usize,
    arithmetic: HistoryRankArithmetic,
}

pub(crate) struct TursoHistoryRepository {
    db: turso::Database,
    scope_chat: i64,
    jobs_floor: i64,
    history_floor: i64,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    gate: Mutex<()>,
    #[cfg(all(test, feature = "search-turso"))]
    search_revision: Option<Arc<crate::features::search_turso::native_revision::RevisionGate>>,
}
impl TursoHistoryRepository {
    pub(crate) async fn from_database_with_clock(
        db: turso::Database,
        scope_chat: i64,
        jobs_floor: i64,
        history_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            scope_chat,
            jobs_floor,
            history_floor,
            clock,
            #[cfg(all(test, feature = "search-turso"))]
            None,
        )
        .await
    }

    /// Ordinary source storage is already bound to one managed discussion
    /// chat. The revision-specific fixture's additional transport/admission
    /// checks remain separate and are not promoted into this path.
    pub(crate) fn require_worker_config(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            config.rag_enabled
                && config.discussion_chat_id == self.scope_chat
                && config
                    .managed_chat_ids()
                    .eq(std::iter::once(self.scope_chat))
                && config.chat_allows(self.scope_chat, |chat| chat.ingest)
                && config.rag_embedding_model
                    == crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
                && config.rag_embedding_timeout_sec > 0,
            "native history worker scope or embedding profile mismatch"
        );
        #[cfg(all(test, feature = "search-turso"))]
        ensure!(
            self.search_revision.is_none(),
            "revision fixture requires its separate selected worker gate"
        );
        Ok(())
    }

    /// Future exact combined history admission obtains its Database solely
    /// from a scoped current reader. This cannot initialize or add the
    /// missing history relation on the existing V3/V4 projections.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_reader_with_clock(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        jobs_floor: i64,
        history_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        Self::from_revision_writer_with_clock(
            &reader.writer_binding(chat_id)?,
            jobs_floor,
            history_floor,
            clock,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_writer_with_clock(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        jobs_floor: i64,
        history_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        let chat_id = writer.scope_chat_id();
        ensure!(
            gate.personal_activation().is_some_and(|activation| {
                activation.is_composed()
                    && activation.supports_activity_days()
                    && activation.base_plan().is_ok_and(|plan| {
                        plan.rag
                            == Some(crate::db::native_stage::NativeRagFloors {
                                parent: jobs_floor,
                                history: history_floor,
                            })
                    })
            }),
            "native history requires exact composed RAG owner/floors"
        );
        Self::from_database_inner(
            gate.database(),
            chat_id,
            jobs_floor,
            history_floor,
            clock,
            Some(gate),
        )
        .await
    }

    /// Staged local contract only; the ordinary app registration remains
    /// PostgreSQL-only. Preserve true shadow/evidence flags, refuse their
    /// consumers, and never permit a non-loopback provider in this fixture.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_config(&self, config: &Config) -> anyhow::Result<()> {
        use crate::llm::profiles::{Egress, GenAiAdapter, LlmDriver, RouteRequirements};
        let loopback = |value: &str| -> anyhow::Result<()> {
            let url = url::Url::parse(value)?;
            ensure!(
                url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
                    && url.port().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "staged RAG provider must be explicit credential-free loopback URL"
            );
            Ok(())
        };
        ensure!(
            self.search_revision.is_some()
                && config.rag_enabled
                && config.chat_retrieval_embeddings_enabled
                && config.chat_retrieval_shadow_enabled
                && config.chat_retrieval_evidence_enabled
                && !config.community.first_comment.enabled
                && !config.ask_enabled
                && !config.community.ask.enabled
                && !config.community.ask.gateway.private_messages_enabled
                && !config.community.ask.gateway.mention_enabled
                && !config.community.ask.gateway.reply_to_bot_enabled
                && config.managed_chat_ids().count() == 1
                && config.chat_allows(self.scope_chat, |chat| chat.ingest && !chat.ask)
                && config.rag_embedding_model
                    == crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
                && config.rag_embedding_timeout_sec > 0
                && config.llm_proxy_url.is_none(),
            "staged RAG scope, dormant consumers or provider profile mismatch"
        );
        loopback(&config.rag_embedding_url)?;
        let route = config
            .llm_profiles
            .as_ref()
            .context("missing staged memory route")?
            .resolve_route(
                "memory",
                &RouteRequirements {
                    requires_system_prompt: true,
                    num_predict: Some(config.memory_llm_max_tokens),
                    ..RouteRequirements::default()
                },
            )?;
        for selection in route.selections {
            ensure!(
                selection.provider.driver == LlmDriver::OpenaiCompatible
                    && selection.provider.genai_adapter() == GenAiAdapter::OpenAi
                    && selection.provider.egress == Egress::Direct,
                "unqualified staged memory transport"
            );
            loopback(&selection.provider.base_url)?;
        }
        Ok(())
    }
    async fn from_database_inner(
        db: turso::Database,
        scope_chat: i64,
        jobs_floor: i64,
        history_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
        #[cfg(all(test, feature = "search-turso"))] search_revision: Option<
            Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> anyhow::Result<Self> {
        ensure!(
            scope_chat != 0,
            "native history explicit discussion scope required"
        );
        let repo = Self {
            db,
            scope_chat,
            jobs_floor,
            history_floor,
            clock: Arc::new(clock),
            gate: Mutex::new(()),
            #[cfg(all(test, feature = "search-turso"))]
            search_revision,
        };
        let conn = repo.connect().await?;
        repo.require_layout(&conn).await?;
        repo.validate_rows(&conn).await?;
        Ok(repo)
    }
    async fn connect(&self) -> anyhow::Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = c.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("native history FK mode")?
                .get::<i64>(0)?
                == 1,
            "native history requires foreign keys"
        );
        drop(rows);
        Ok(c)
    }
    async fn require_layout(&self, c: &Connection) -> anyhow::Result<()> {
        #[cfg(all(test, feature = "search-turso"))]
        if let Some(gate) = &self.search_revision {
            // Same snapshot as claim/finalization, no second database and
            // never a trigger allowlist. History has no revision trigger
            // in the currently authored program; unexpected ones refuse.
            gate.require_writer_tables(c, TABLES).await?;
        }
        let mut indexes = BTreeSet::new();
        for object in objects()? {
            if object.kind == "table" {
                let floor = if object.name == "post_comment_jobs" {
                    self.jobs_floor
                } else {
                    self.history_floor
                };
                require_native_identity(c, &object.name, &object.sql, floor).await?;
            } else {
                let mut rows = c
                    .query(
                        "SELECT tbl_name,sql FROM sqlite_schema WHERE type='index' AND name=?",
                        (object.name.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .context("missing authored native history index")?;
                ensure!(
                    row.get::<String>(0)? == object.table
                        && norm_ddl(&row.get::<String>(1)?) == norm_ddl(&object.sql)
                        && rows.next().await?.is_none(),
                    "native history index drift"
                );
                indexes.insert(object.name);
            }
        }
        let mut rows=c.query("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL AND tbl_name IN ('post_comment_jobs','post_history_entries')",()).await?;
        while let Some(row) = rows.next().await? {
            ensure!(
                indexes.remove(&row.get::<String>(0)?),
                "unexpected native history index"
            );
        }
        ensure!(indexes.is_empty(), "missing native history index");
        drop(rows);
        // PG's per-instance worker is globally scoped. This one-chat owner
        // must not silently skip an imported live history from another chat
        // or a mismatched source-channel relationship.
        let mut rows=c.query("SELECT 1 FROM post_history_entries h LEFT JOIN post_comment_jobs j ON j.id=h.post_comment_job_id WHERE j.id IS NULL OR j.discussion_chat_id<>?1 OR j.source_channel_id<>h.source_channel_id OR j.source_message_id<>h.source_message_id LIMIT 1",(self.scope_chat,)).await?;
        ensure!(
            rows.next().await?.is_none(),
            "native history parent/scope mismatch"
        );
        Ok(())
    }
    async fn validate_rows(&self, c: &Connection) -> anyhow::Result<()> {
        let mut rows=c.query("SELECT id,source_message_id,attempts,lease_reclaim_count,next_attempt_at,created_at,updated_at,processing_started_at,lease_expires_at,used_search_result,entities,status FROM post_history_entries",()).await?;
        while let Some(row) = rows.next().await? {
            ensure!(
                row.get::<i64>(0)? > 0
                    && row.get::<i64>(1)? > 0
                    && row.get::<i64>(2)? >= 0
                    && row.get::<i64>(3)? >= 0,
                "invalid native history identity/attempts"
            );
            for i in [4, 5, 6] {
                parse_time(&row.get::<String>(i)?)?;
            }
            for i in [7, 8] {
                if let Some(value) = row.get::<Option<String>>(i)? {
                    parse_time(&value)?;
                }
            }
            let search = parse_search(row.get(9)?)?;
            let _: Vec<String> = serde_json::from_str(&row.get::<String>(10)?)?;
            if matches!(
                row.get::<String>(11)?.as_str(),
                "pending" | "retry" | "processing"
            ) {
                source_url(&search)?;
            }
        }
        Ok(())
    }
    fn now(&self) -> anyhow::Result<DateTime<Utc>> {
        let now = DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("native history clock")?;
        parse_time(&canonical_timestamp(now))?;
        Ok(now)
    }

    /// Scoped data-only history lookup. The caller supplies the existing route
    /// and an already prepared embedding; no provider call or new DB owner.
    /// The scalar float32 cosine follows pgvector's operation class. Native
    /// versus actual PG decision parity at near-threshold values remains a gate.
    #[cfg(test)]
    pub(super) async fn relevant_notes(
        &self,
        source_channel_id: i64,
        model: &str,
        query: &[f32],
        half_life_days: f64,
        min_similarity: f64,
        top_k: usize,
    ) -> anyhow::Result<Vec<MemoryNote>> {
        self.relevant_notes_with_arithmetic(HistoryRankRequest {
            source_channel_id,
            model,
            query,
            half_life_days,
            min_similarity,
            top_k,
            arithmetic: HistoryRankArithmetic::Scalar,
        })
        .await
    }

    #[cfg(test)]
    async fn relevant_notes_with_arithmetic(
        &self,
        request: HistoryRankRequest<'_>,
    ) -> anyhow::Result<Vec<MemoryNote>> {
        let HistoryRankRequest {
            source_channel_id,
            model,
            query,
            half_life_days,
            min_similarity,
            top_k,
            arithmetic,
        } = request;
        ensure!(
            !model.is_empty()
                && half_life_days.is_finite()
                && half_life_days > 0.0
                && min_similarity.is_finite(),
            "invalid native history rank inputs"
        );
        pgvector_literal(query)?;
        ensure!(
            query.iter().any(|&v| v != 0.0),
            "native history query has zero norm"
        );
        let _guard = self.gate.lock().await;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        if top_k == 0 {
            tx.commit().await?;
            return Ok(Vec::new());
        }
        let now = self.now()?;
        let mut notes: Vec<MemoryNote> = Vec::new();
        let mut rows=tx.query("SELECT h.source_message_id,h.summary,h.entities,h.used_angle,h.external_fact,h.embedding_gemma2,h.created_at FROM post_history_entries h JOIN post_comment_jobs j ON j.id=h.post_comment_job_id WHERE j.discussion_chat_id=?1 AND j.source_channel_id=?2 AND h.source_channel_id=?2 AND h.status='ready' AND h.embedding_gemma2 IS NOT NULL AND h.embedding_gemma2_model=?3",(self.scope_chat,source_channel_id,model)).await?;
        while let Some(row) = rows.next().await? {
            let embedding = history_rank_vector(&row.get::<String>(5)?)?;
            let similarity = history_rank_cosine_with_arithmetic(query, &embedding, arithmetic)?;
            if similarity < min_similarity {
                continue;
            }
            let created = parse_time(&row.get::<String>(6)?)?;
            let age_micros = (now - created)
                .num_microseconds()
                .context("native history age overflow")?;
            let age_days = age_micros.max(0) as f64 / 86_400_000_000.0;
            let temporal_coefficient = 0.70 + 0.30 * 0.5_f64.powf(age_days / half_life_days);
            let note = MemoryNote {
                source_message_id: i32::try_from(row.get::<i64>(0)?)?,
                summary: row.get(1)?,
                entities: serde_json::from_str(&row.get::<String>(2)?)?,
                used_angle: row.get(3)?,
                external_fact: row.get(4)?,
                similarity,
                temporal_coefficient,
                rank_score: similarity * temporal_coefficient,
            };
            // Keep at most top_k results without limiting the candidate scan.
            let position = notes.partition_point(|current| {
                current.rank_score > note.rank_score
                    || (current.rank_score == note.rank_score
                        && current.source_message_id > note.source_message_id)
            });
            if position < top_k {
                if notes.len() == top_k {
                    let _ = notes.pop();
                }
                notes.insert(position, note);
            }
        }
        drop(rows);
        tx.commit().await?;
        Ok(notes)
    }
    pub(super) async fn claim(&self) -> anyhow::Result<Option<HistoryEntryClaim>> {
        let _guard = self.gate.lock().await;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = self.now()?;
        let timestamp = canonical_timestamp(now);
        // PG order by next_attempt_at,created_at. For an otherwise
        // unspecified tie use stable ID order under one local writer.
        let mut rows=tx.query("SELECT id,source_message_id,post_text,bot_comment,used_search_result,attempts,summary,entities,used_angle,external_fact,provider,model,status,lease_reclaim_count FROM post_history_entries WHERE (status IN ('pending','retry') AND next_attempt_at<=?1) OR (status='processing' AND (lease_expires_at IS NULL OR lease_expires_at<=?1)) ORDER BY next_attempt_at,created_at,id LIMIT 1",(timestamp.as_str(),)).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.commit().await?;
            return Ok(None);
        };
        let attempts = i32::try_from(row.get::<i64>(5)?)?
            .checked_add(1)
            .context("native history attempts overflow")?;
        ensure!(attempts > 0, "invalid native history attempts");
        let state = row.get::<String>(12)?;
        let reclaims = i32::try_from(row.get::<i64>(13)?)?
            .checked_add(i32::from(state == "processing"))
            .context("native history reclaim overflow")?;
        ensure!(reclaims >= 0, "invalid native history reclaim count");
        let search = parse_search(row.get(4)?)?;
        source_url(&search)?;
        let entry = HistoryEntryClaim {
            id: row.get(0)?,
            source_message_id: i32::try_from(row.get::<i64>(1)?)?,
            post_text: row.get(2)?,
            bot_comment: row.get(3)?,
            used_search_result: search,
            attempts,
            stored_summary: row.get(6)?,
            stored_entities: serde_json::from_str(&row.get::<String>(7)?)?,
            stored_used_angle: row.get(8)?,
            stored_external_fact: row.get(9)?,
            stored_provider: row.get(10)?,
            stored_model: row.get(11)?,
        };
        drop(rows);
        ensure!(
            entry.id > 0 && entry.source_message_id > 0,
            "invalid history claim identity"
        );
        let lease = canonical_timestamp(
            now.checked_add_signed(chrono::Duration::seconds(POST_HISTORY_LEASE.seconds()))
                .context("history lease overflow")?,
        );
        ensure!(tx.execute("UPDATE post_history_entries SET status='processing',attempts=?1,lease_reclaim_count=?2,processing_started_at=?3,lease_expires_at=?4,updated_at=?3 WHERE id=?5",(i64::from(attempts),i64::from(reclaims),timestamp.as_str(),lease.as_str(),entry.id)).await?==1,"native history lost claim candidate");
        tx.commit().await?;
        Ok(Some(entry))
    }
    async fn owned_search(
        &self,
        c: &Connection,
        claim: &HistoryEntryClaim,
    ) -> anyhow::Result<Option<Option<Value>>> {
        let mut rows=c.query("SELECT used_search_result FROM post_history_entries WHERE id=? AND status='processing' AND attempts=?",(claim.id,i64::from(claim.attempts))).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let v = parse_search(row.get(0)?)?;
        ensure!(rows.next().await?.is_none(), "duplicate history claim");
        Ok(Some(v))
    }
    pub(super) async fn ready(
        &self,
        claim: &HistoryEntryClaim,
        completion: HistoryEntryCompletion,
    ) -> anyhow::Result<CasResult> {
        let embedding = completion
            .embedding
            .as_deref()
            .map(pgvector_literal)
            .transpose()?;
        let status = if completion.summary.is_some() {
            "ready"
        } else {
            "ignored"
        };
        let _guard = self.gate.lock().await;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let Some(search) = self.owned_search(&tx, claim).await? else {
            tx.commit().await?;
            return Ok(CasResult::LeaseLost);
        };
        let url = if completion.external_fact.is_some() {
            source_url(&search)?
        } else {
            None
        };
        let model = embedding
            .as_ref()
            .map(|_| completion.embedding_model.as_str());
        let result=tx.execute("UPDATE post_history_entries SET summary=?1,entities=?2,used_angle=?3,external_fact=?4,external_source_url=?5,skip_reason=?6,status=?7,provider=?8,model=?9,embedding_gemma2=?10,embedding_gemma2_model=?11,error_kind=NULL,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?12 WHERE id=?13 AND status='processing' AND attempts=?14",params_from_iter(vec![nullable(completion.summary.as_deref()),text(&serde_json::to_string(&completion.entities)?),nullable(completion.used_angle.as_deref()),nullable(completion.external_fact.as_deref()),nullable(url.as_deref()),nullable(completion.skip_reason.as_deref()),text(status),text(&completion.provider),text(&completion.model),nullable(embedding.as_deref()),nullable(model),text(&canonical_timestamp(self.now()?)),SqlValue::Integer(claim.id),SqlValue::Integer(i64::from(claim.attempts))])).await?;
        tx.commit().await?;
        CasResult::from_rows_affected(result)
    }
    pub(super) async fn preserve(
        &self,
        claim: &HistoryEntryClaim,
        summary: &MemorySummaryOutput,
        provider: &str,
        model: &str,
        error: &str,
    ) -> anyhow::Result<CasResult> {
        let (status, seconds) = match history_retry_action(claim.attempts) {
            HistoryRetryAction::Retry { delay_seconds } => ("retry", delay_seconds),
            HistoryRetryAction::Fail => ("failed", 0),
        };
        let _guard = self.gate.lock().await;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let Some(search) = self.owned_search(&tx, claim).await? else {
            tx.commit().await?;
            return Ok(CasResult::LeaseLost);
        };
        let url = if summary.external_fact.is_some() {
            source_url(&search)?
        } else {
            None
        };
        let now = self.now()?;
        let next = now
            .checked_add_signed(chrono::Duration::seconds(seconds))
            .context("history retry deadline overflow")?;
        let result=tx.execute("UPDATE post_history_entries SET summary=?1,entities=?2,used_angle=?3,external_fact=?4,external_source_url=?5,skip_reason=?6,provider=?7,model=?8,status=?9,next_attempt_at=?10,error_kind=?11,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?12 WHERE id=?13 AND status='processing' AND attempts=?14",params_from_iter(vec![nullable(summary.summary.as_deref()),text(&serde_json::to_string(&summary.entities)?),nullable(summary.used_angle.as_deref()),nullable(summary.external_fact.as_deref()),nullable(url.as_deref()),nullable(summary.skip_reason.as_deref()),text(provider),text(model),text(status),text(&canonical_timestamp(next)),text(error),text(&canonical_timestamp(now)),SqlValue::Integer(claim.id),SqlValue::Integer(i64::from(claim.attempts))])).await?;
        tx.commit().await?;
        CasResult::from_rows_affected(result)
    }
    pub(super) async fn failure(
        &self,
        claim: &HistoryEntryClaim,
        error: &str,
        retry: bool,
    ) -> anyhow::Result<CasResult> {
        let _guard = self.gate.lock().await;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = self.now()?;
        let delay = if retry {
            POST_HISTORY_RETRY.delay_seconds(claim.attempts, None)
        } else {
            None
        };
        let result = if let Some(seconds) = delay {
            let next = now
                .checked_add_signed(chrono::Duration::seconds(seconds))
                .context("history retry deadline overflow")?;
            tx.execute("UPDATE post_history_entries SET status='retry',next_attempt_at=?1,processing_started_at=NULL,lease_expires_at=NULL,error_kind=?2,updated_at=?3 WHERE id=?4 AND status='processing' AND attempts=?5",(canonical_timestamp(next),error,canonical_timestamp(now),claim.id,i64::from(claim.attempts))).await?
        } else {
            tx.execute("UPDATE post_history_entries SET status='failed',processing_started_at=NULL,lease_expires_at=NULL,error_kind=?1,updated_at=?2 WHERE id=?3 AND status='processing' AND attempts=?4",(error,canonical_timestamp(now),claim.id,i64::from(claim.attempts))).await?
        };
        tx.commit().await?;
        CasResult::from_rows_affected(result)
    }
}
fn text(v: &str) -> SqlValue {
    SqlValue::Text(v.into())
}
fn nullable(v: Option<&str>) -> SqlValue {
    v.map(text).unwrap_or(SqlValue::Null)
}

// Preserve the stored pgvector binary32 components; no JSON f64 intermediate.
#[cfg(test)]
fn history_rank_vector(text: &str) -> anyhow::Result<Vec<f32>> {
    use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
    ensure!(
        text.len() <= EMBEDDINGGEMMA2_DIMENSIONS * 32 + 2,
        "oversized native history vector"
    );
    let body = text
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .context("invalid native history vector text")?;
    let mut values = Vec::with_capacity(EMBEDDINGGEMMA2_DIMENSIONS);
    for token in body.split(',') {
        ensure!(
            values.len() < EMBEDDINGGEMMA2_DIMENSIONS,
            "native history vector dimensions"
        );
        values.push(token.trim().parse::<f32>()?);
    }
    pgvector_literal(&values)?;
    ensure!(
        values.iter().any(|&v| v != 0.0),
        "native history vector has zero norm"
    );
    Ok(values)
}

#[cfg(test)]
fn history_rank_cosine(a: &[f32], b: &[f32]) -> anyhow::Result<f64> {
    history_rank_cosine_with_arithmetic(a, b, HistoryRankArithmetic::Scalar)
}

// Mirroring the actual qualified vector.so's .fma clone, only for 512
// dimensions (no tail). Three eight-lane fused accumulations and the
// observed high-half-first 8 -> 4 -> 2 -> 1 horizontal reduction.
// Explicit mul_add defines the fused arithmetic regardless of the native
// CPU. This is NOT a generic pgvector or cross-platform profile claim.
#[cfg(test)]
fn history_rank_fma8(a: &[f32], b: &[f32]) -> anyhow::Result<(f32, f32, f32)> {
    use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
    ensure!(
        a.len() == EMBEDDINGGEMMA2_DIMENSIONS && b.len() == EMBEDDINGGEMMA2_DIMENSIONS,
        "pinned native history profile requires exact 512 components"
    );
    let (mut dot, mut aa, mut bb) = ([0.0_f32; 8], [0.0_f32; 8], [0.0_f32; 8]);
    for (i, (&x, &y)) in a.iter().zip(b).enumerate() {
        let lane = i % 8;
        dot[lane] = x.mul_add(y, dot[lane]);
        aa[lane] = x.mul_add(x, aa[lane]);
        bb[lane] = y.mul_add(y, bb[lane]);
    }
    fn reduce(lanes: [f32; 8]) -> f32 {
        let a = lanes[0] + lanes[4];
        let b = lanes[1] + lanes[5];
        let c = lanes[2] + lanes[6];
        let d = lanes[3] + lanes[7];
        (a + c) + (b + d)
    }
    Ok((reduce(dot), reduce(aa), reduce(bb)))
}

#[cfg(test)]
fn history_rank_cosine_with_arithmetic(
    a: &[f32],
    b: &[f32],
    arithmetic: HistoryRankArithmetic,
) -> anyhow::Result<f64> {
    ensure!(
        a.len() == b.len(),
        "native history vector dimension mismatch"
    );
    let (dot, aa, bb) = match arithmetic {
        HistoryRankArithmetic::Scalar => {
            let (mut dot, mut aa, mut bb) = (0.0_f32, 0.0_f32, 0.0_f32);
            for (&x, &y) in a.iter().zip(b) {
                dot += x * y;
                aa += x * x;
                bb += y * y;
            }
            (dot, aa, bb)
        }
        HistoryRankArithmetic::PinnedPgvector082X86Fma => history_rank_fma8(a, b)?,
    };
    ensure!(
        dot.is_finite() && aa.is_finite() && bb.is_finite() && aa > 0.0 && bb > 0.0,
        "native history cosine has invalid accumulation"
    );
    let cosine = (f64::from(dot) / (f64::from(aa) * f64::from(bb)).sqrt()).clamp(-1.0, 1.0);
    // The existing PG query reads 1 - cosine_distance(), not the raw
    // cosine. Preserve both IEEE-754 subtraction roundings. The scalar
    // reduction itself is still not an exact portable pgvector profile.
    let distance = 1.0 - cosine;
    Ok(1.0 - distance)
}

fn parse_time(v: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(v).context("noncanonical history timestamp")
}
fn parse_search(v: Option<String>) -> anyhow::Result<Option<Value>> {
    v.map(|s| serde_json::from_str(&s).map_err(Into::into))
        .transpose()
}
fn source_url(v: &Option<Value>) -> anyhow::Result<Option<String>> {
    // PG ->> 'url' maps JSON null/missing/non-object to SQL NULL and
    // strings verbatim. Structured/non-string URL values on live jobs are
    // outside this explicit native stage; refuse rather than approximate
    // PG JSONB formatting with SQLite json_extract or invented coercion.
    match v.as_ref().and_then(|v| v.get("url")) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        _ => anyhow::bail!("unsupported live history URL representation"),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::features::jobs::worker::{WorkerId, WorkerSupervisor};
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::post,
    };
    use std::{
        sync::{
            Arc, Mutex as StdMutex,
            atomic::{AtomicI64, Ordering},
        },
        time::Duration as StdDuration,
    };
    const CHAT: i64 = -1004242;
    const CHANNEL: i64 = -1005254;
    const TEST_KEY: &str = "ANATASE_RAG_HISTORY_LOCAL_FIXTURE_KEY";
    const SUMMARY: &str = "Synthetic validated memory summary for history worker";
    const FACT: &str = "Synthetic fact supplied by the search fixture";
    const URL: &str = "https://example.invalid/fixture";
    static KEY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    struct Key;
    impl Key {
        fn new() -> Self {
            assert!(std::env::var_os(TEST_KEY).is_none());
            unsafe {
                std::env::set_var(TEST_KEY, "fixture-only");
            }
            Self
        }
    }
    impl Drop for Key {
        fn drop(&mut self) {
            unsafe {
                std::env::remove_var(TEST_KEY);
            }
        }
    }
    #[derive(Default)]
    struct Wire {
        generation: usize,
        embedding: usize,
        fail_embedding: bool,
        imported_fixture: bool,
    }
    struct Local {
        wire: Arc<StdMutex<Wire>>,
        addr: std::net::SocketAddr,
        task: tokio::task::JoinHandle<()>,
        request_probe: crate::telegram::test_wire::MockRequestProbe,
    }
    impl Drop for Local {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    impl Local {
        async fn start() -> Self {
            let wire = Arc::new(StdMutex::new(Wire::default()));
            let app = Router::new()
                .route("/v1/chat/completions", post(model))
                .route("/embed", post(embed))
                .with_state(wire.clone());
            let (app, request_probe) =
                crate::telegram::test_wire::MockRequestProbe::instrument(app);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                wire,
                addr,
                task,
                request_probe,
            }
        }
        fn config(&self) -> Config {
            let mut c = crate::config::test_config();
            c.rag_enabled = true;
            c.rag_embedding_url = format!("http://{}", self.addr);
            c.rag_embedding_timeout_sec = 3;
            c.rag_embedding_model =
                crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID.into();
            c.llm_proxy_url = None;
            c.llm_profiles = Some(
                crate::llm::profiles::LlmProfiles::from_toml(&format!(
                    r#"
[providers.fixture]
driver="openai_compatible"
base_url="http://{}/v1"
api_key_env="{TEST_KEY}"
[models.fixture]
provider="fixture"
model="local-history"
[models.fixture.capabilities]
supports_images=false
supports_tools=false
supports_system_prompt=true
structured_output="prompt_only"
context_window_tokens=4096
max_output_tokens=1024
request_timeout_sec=3
thinking="none"
[routes.memory]
models=["fixture"]
[runtime]
"#,
                    self.addr
                ))
                .unwrap(),
            );
            c
        }
        #[cfg(feature = "search-turso")]
        fn composed_config(&self, scope: i64) -> Config {
            let mut cfg = self.config();
            cfg.discussion_chat_id = scope;
            cfg.community.chats.get_mut("main").unwrap().id = scope;
            cfg.community.chats.get_mut("main").unwrap().ingest = true;
            cfg.community.chats.get_mut("main").unwrap().ask = false;
            cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
            cfg.chat_retrieval_embeddings_enabled = true;
            cfg.chat_retrieval_shadow_enabled = true;
            cfg.chat_retrieval_evidence_enabled = true;
            cfg.community.first_comment.enabled = false;
            cfg.ask_enabled = false;
            cfg.community.ask.enabled = false;
            cfg.community.ask.gateway.private_messages_enabled = false;
            cfg.community.ask.gateway.mention_enabled = false;
            cfg.community.ask.gateway.reply_to_bot_enabled = false;
            cfg
        }
        fn counts(&self) -> (usize, usize) {
            let w = self.wire.lock().unwrap();
            (w.generation, w.embedding)
        }
    }
    async fn model(State(wire): State<Arc<StdMutex<Wire>>>, Json(req): Json<Value>) -> Json<Value> {
        let input = req.to_string();
        let imported = {
            let mut state = wire.lock().unwrap();
            assert!(
                input.contains("fixture history")
                    || (state.imported_fixture && input.contains("synthetic"))
            );
            state.generation += 1;
            state.imported_fixture
        };
        let output = if input.contains("skip fixture history") {
            json!({"summary":null,"entities":[],"used_angle":null,"external_fact":null,"skip_reason":"fixture ignored"})
        } else {
            json!({"summary":SUMMARY,"entities":["fixture","ordered"],"used_angle":"fixture angle","external_fact":if imported { None } else { Some(FACT) },"skip_reason":null})
        };
        Json(
            json!({"id":"local-history-response","object":"chat.completion","created":1,"model":"local-history","choices":[{"index":0,"message":{"role":"assistant","content":output.to_string()},"finish_reason":"stop"}]}),
        )
    }
    async fn embed(State(wire): State<Arc<StdMutex<Wire>>>, Json(req): Json<Value>) -> Response {
        assert_eq!(req["truncate"], true);
        let input = req["inputs"].as_str().unwrap();
        assert!(
            input.starts_with(
                crate::features::memory::embedding::EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX
            ) && input.contains(SUMMARY)
        );
        let mut w = wire.lock().unwrap();
        w.embedding += 1;
        if w.fail_embedding {
            w.fail_embedding = false;
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"error":"fixture rate"})),
            )
                .into_response()
        } else {
            Json(json!(vec![0.25f32; 512])).into_response()
        }
    }
    async fn fixture() -> (tempfile::TempDir, turso::Database, Arc<AtomicI64>) {
        let dir = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(dir.path().join("history.db").to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        for object in objects().unwrap() {
            c.execute(&object.sql, ()).await.unwrap();
        }
        drop(c);
        (dir, db, Arc::new(AtomicI64::new(1767225600)))
    }
    async fn seed(
        db: &turso::Database,
        clock: &AtomicI64,
        chat: i64,
        id: i64,
        body: &str,
        search: Option<&str>,
    ) {
        let c = db.connect().unwrap();
        c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let now = canonical_timestamp(
            DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap(),
        );
        c.execute("INSERT INTO post_comment_jobs(id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,created_at,updated_at,next_attempt_at,status,sent_at,bot_comment_message_id) VALUES(?1,?2,?1,?3,?1,?4,?5,?5,?5,'sent',?5,?1)",(id,chat,CHANNEL,body,now.as_str())).await.unwrap();
        c.execute("INSERT INTO post_history_entries(id,post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,created_at,updated_at,next_attempt_at) VALUES(?1,?1,?2,?1,?3,'fixture comment',?4,?5,?5,?5)",(id,CHANNEL,body,search,now.as_str())).await.unwrap();
    }
    async fn selected(db: &turso::Database, clock: Arc<AtomicI64>) -> Arc<TursoHistoryRepository> {
        Arc::new(
            TursoHistoryRepository::from_database_with_clock(db.clone(), CHAT, 0, 0, move || {
                DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap(),
        )
    }

    #[test]
    fn native_history_cosine_preserves_pg_distance_rounding() {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        let mut query = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
        query[0] = 1.0;
        // A single tiny nonzero dot term with unit norms has no reduction
        // order ambiguity. pgvector's returned distance rounds to 1.0.
        // The existing SQL subtraction consequently returns exact zero.
        for tiny in [-1e-20_f32, 1e-20_f32] {
            let mut candidate = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
            candidate[0] = tiny;
            candidate[1] = 1.0;
            assert_eq!(history_rank_cosine(&query, &candidate).unwrap(), 0.0);
        }
        let opposite: Vec<_> = query.iter().map(|value| -*value).collect();
        assert_eq!(history_rank_cosine(&query, &query).unwrap(), 1.0);
        assert_eq!(history_rank_cosine(&query, &opposite).unwrap(), -1.0);
    }

    // Pre-authored exact bits from independent dyadic f32 FMA simulation,
    // also observed in four actual disposable PG probes on the exact image.
    const HISTORY_FMA_PROBES: [(u32, u32, u64); 4] = [
        (1, 2, 0xbf9c00a03741af80),
        (3, 4, 0xbf946f53c076cb00),
        (7, 11, 0xbf98cd7398d85100),
        (17, 99, 0xbf9ac7f034c6d440),
    ];
    fn history_profile_vector(mut state: u32) -> Vec<f32> {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (i32::try_from(state >> 8).unwrap() - 8_388_608) as f32 / 8_388_608.0
            })
            .collect()
    }

    #[test]
    fn native_history_pinned_pgvector_fma_profile_exact_bits() {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        let arithmetic = HistoryRankArithmetic::PinnedPgvector082X86Fma;
        for (a, b, expected) in HISTORY_FMA_PROBES {
            let a = history_profile_vector(a);
            let b = history_profile_vector(b);
            assert_eq!(
                history_rank_cosine_with_arithmetic(&a, &b, arithmetic)
                    .unwrap()
                    .to_bits(),
                expected
            );
        }
        // Independent legacy boundary: the previous scalar score is negative
        // and excludes this row at zero; the observed pinned PG profile is 0.
        let alternating = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| if i % 2 == 0 { 1.0_f32 } else { -1.0 })
            .collect::<Vec<_>>();
        let cancellation = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| [10_000.0_f32, 10_000.0, 1.0, 1.000_1][i % 4])
            .collect::<Vec<_>>();
        assert_eq!(
            history_rank_cosine(&alternating, &cancellation)
                .unwrap()
                .to_bits(),
            0xbdbe600000000000
        );
        assert_eq!(
            history_rank_cosine_with_arithmetic(&alternating, &cancellation, arithmetic)
                .unwrap()
                .to_bits(),
            0
        );
        let mut basis = vec![0.0_f32; EMBEDDINGGEMMA2_DIMENSIONS];
        basis[0] = 1.0;
        assert_eq!(
            history_rank_cosine(&basis, &cancellation)
                .unwrap()
                .to_bits(),
            0x3fb00001172c5e08
        );
        assert_eq!(
            history_rank_cosine_with_arithmetic(&basis, &cancellation, arithmetic)
                .unwrap()
                .to_bits(),
            0x3fb000006b5fcea0
        );
        // Keep the existing unsupported accumulation behavior, not a
        // fabricated finite score, in the alternative arithmetic too.
        for value in [0.0_f32, 1e-30, 1e30, f32::NAN, f32::INFINITY] {
            let mut invalid = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
            invalid[0] = value;
            assert!(history_rank_cosine_with_arithmetic(&basis, &invalid, arithmetic).is_err());
        }
        assert!(history_rank_cosine_with_arithmetic(&[1.0], &[1.0], arithmetic).is_err());
    }

    #[test]
    fn native_history_ordered_f64_reference_boundaries() {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        // Test-only candidate stable numeric profile. The multiplication of
        // two binary32 components is exact in binary64, even at f32 extremes;
        // this fixes the accumulation order, not the historical PG result.
        fn reference(a: &[f32], b: &[f32]) -> (f64, f64) {
            assert_eq!(a.len(), b.len());
            let (mut dot, mut aa, mut bb) = (0.0_f64, 0.0_f64, 0.0_f64);
            for (&x, &y) in a.iter().zip(b) {
                let x = f64::from(x);
                let y = f64::from(y);
                dot += x * y;
                aa += x * x;
                bb += y * y;
            }
            assert!(aa > 0.0 && bb > 0.0 && dot.is_finite() && aa.is_finite() && bb.is_finite());
            let cosine = (dot / (aa * bb).sqrt()).clamp(-1.0, 1.0);
            (dot, 1.0 - (1.0 - cosine))
        }
        let mut unit = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
        unit[0] = 1.0;
        for value in [f32::MIN_POSITIVE, 1e-30, 1e30, f32::MAX] {
            let mut parallel = unit.clone();
            parallel[0] = value;
            assert_eq!(reference(&unit, &parallel).1, 1.0);
            parallel[0] = -value;
            assert_eq!(reference(&unit, &parallel).1, -1.0);
        }
        let mut orthogonal = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
        orthogonal[1] = 1.0;
        assert_eq!(reference(&unit, &orthogonal).1, 0.0);
        let alternating = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| if i % 2 == 0 { 1.0_f32 } else { -1.0 })
            .collect::<Vec<_>>();
        let cancellation = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| [10_000.0_f32, 10_000.0, 1.0, 1.000_1][i % 4])
            .collect::<Vec<_>>();
        let (dot, score) = reference(&alternating, &cancellation);
        // 128 exact groups of 1 - binary32(1.0001), independent literal.
        assert_eq!(dot, -0.012_802_124_023_437_5);
        assert!(
            score < 0.0,
            "stable reference excludes this row at threshold zero"
        );
        // The observed old PG fixture included it. Do not equate that
        // compiled reduction profile with this reference or relax old parity.
    }

    #[tokio::test]
    async fn native_history_relevant_notes_scope_rank_and_reopen() {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        const MODEL: &str = "synthetic history model";
        fn vector(x: f32, y: f32) -> Vec<f32> {
            let mut v = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
            v[0] = x;
            v[1] = y;
            v
        }
        let query = vector(1.0, 0.0);
        let (temp, db, clock) = fixture().await;
        let now = clock.load(Ordering::SeqCst);
        for id in 1..=8 {
            seed(&db, &clock, CHAT, id, SUMMARY, None).await;
        }
        {
            let c = db.connect().unwrap();
            let query_text = pgvector_literal(&query).unwrap();
            let skew = pgvector_literal(&vector(0.8, 0.6)).unwrap();
            let orthogonal = pgvector_literal(&vector(0.0, 1.0)).unwrap();
            for (id, age, embedding, model) in [
                (1_i64, 0_i64, query_text.as_str(), MODEL),
                (2, 86_400, query_text.as_str(), MODEL),
                (3, 0, skew.as_str(), MODEL),
                (4, 0, orthogonal.as_str(), MODEL),
                (5, -86_400, query_text.as_str(), MODEL),
                (6, 0, query_text.as_str(), "other model"),
                (8, 0, query_text.as_str(), MODEL),
            ] {
                let timestamp =
                    canonical_timestamp(DateTime::<Utc>::from_timestamp(now - age, 0).unwrap());
                c.execute("UPDATE post_history_entries SET status='ready',summary=?1,entities='[\"fixture\"]',used_angle='angle',external_fact='fact',embedding_gemma2=?2,embedding_gemma2_model=?3,created_at=?4 WHERE id=?5",(SUMMARY,embedding,model,timestamp.as_str(),id)).await.unwrap();
            }
            // Same admitted discussion, different source: never selected here.
            c.execute(
                "UPDATE post_comment_jobs SET source_channel_id=?1 WHERE id=8",
                (CHANNEL - 1,),
            )
            .await
            .unwrap();
            c.execute(
                "UPDATE post_history_entries SET source_channel_id=?1 WHERE id=8",
                (CHANNEL - 1,),
            )
            .await
            .unwrap();
        }
        let before = bag_native(&db).await;
        let repo = selected(&db, clock.clone()).await;
        let notes = load_relevant_history_with(
            true,
            || async { Ok(query.clone()) },
            |embedding| {
                let repo = &repo;
                async move {
                    repo.relevant_notes(CHANNEL, MODEL, &embedding, 1.0, 0.0, 10)
                        .await
                        .map(Some)
                }
            },
        )
        .await
        .unwrap();
        let strict_invalid = load_relevant_history_with(
            true,
            || async { Ok(vec![1.0]) },
            |embedding| {
                let repo = &repo;
                async move {
                    repo.relevant_notes(CHANNEL, MODEL, &embedding, 1.0, 0.0, 10)
                        .await
                        .map(Some)
                }
            },
        )
        .await;
        assert!(strict_invalid.is_err());
        assert_eq!(
            notes
                .iter()
                .map(|n| n.source_message_id)
                .collect::<Vec<_>>(),
            [5, 1, 2, 3, 4]
        );
        for (note, similarity, temporal, rank) in [
            (&notes[0], 1.0, 1.0, 1.0),
            (&notes[1], 1.0, 1.0, 1.0),
            (&notes[2], 1.0, 0.85, 0.85),
            (&notes[3], 0.8, 1.0, 0.8),
            (&notes[4], 0.0, 1.0, 0.0),
        ] {
            assert!((note.similarity - similarity).abs() < 1e-6);
            assert!((note.temporal_coefficient - temporal).abs() < 1e-12);
            assert!((note.rank_score - rank).abs() < 1e-6);
            assert_eq!(note.summary, SUMMARY);
            assert_eq!(note.entities, ["fixture"]);
            assert_eq!(note.used_angle.as_deref(), Some("angle"));
            assert_eq!(note.external_fact.as_deref(), Some("fact"));
        }
        let top = repo
            .relevant_notes(CHANNEL, MODEL, &query, 1.0, 0.0, 3)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&top).unwrap(),
            serde_json::to_value(&notes[..3]).unwrap()
        );
        let exact = repo
            .relevant_notes(CHANNEL, MODEL, &query, 1.0, 1.0, 10)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&exact).unwrap(),
            serde_json::to_value(&notes[..3]).unwrap()
        );
        assert!(
            repo.relevant_notes(CHANNEL, MODEL, &query, 1.0, 0.0, 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            repo.relevant_notes(CHANNEL, MODEL, &[1.0], 1.0, 0.0, 10)
                .await
                .is_err()
        );
        assert!(
            repo.relevant_notes(CHANNEL, MODEL, &vector(f32::NAN, 0.0), 1.0, 0.0, 10)
                .await
                .is_err()
        );
        assert!(
            repo.relevant_notes(CHANNEL, MODEL, &vector(0.0, 0.0), 1.0, 0.0, 10)
                .await
                .is_err()
        );
        assert_eq!(bag_native(&db).await, before);
        drop(repo);
        drop(db);
        let reopened = turso::Builder::new_local(temp.path().join("history.db").to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let repo = selected(&reopened, clock).await;
        assert_eq!(
            serde_json::to_value(
                repo.relevant_notes(CHANNEL, MODEL, &query, 1.0, 0.0, 10)
                    .await
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_value(notes).unwrap()
        );
        assert_eq!(bag_native(&reopened).await, before);
        // Same private fixture, independent malformed stored candidate:
        // the reader must return an error, not an empty or fabricated result.
        let c = reopened.connect().unwrap();
        for malformed in ["[1]", "[NaN]", "[inf]", "[]"] {
            c.execute(
                "UPDATE post_history_entries SET embedding_gemma2=?1 WHERE id=1",
                (malformed,),
            )
            .await
            .unwrap();
            let malformed_before = bag_native(&reopened).await;
            assert!(
                repo.relevant_notes(CHANNEL, MODEL, &query, 1.0, 0.0, 10)
                    .await
                    .is_err()
            );
            assert_eq!(bag_native(&reopened).await, malformed_before);
        }

        // Valid-dimensional non-finite/zero cases must not be rejected just
        // because a short test vector happened to have malformed shape.
        let full = |first: &str| {
            format!(
                "[{first},{}]",
                vec!["0"; EMBEDDINGGEMMA2_DIMENSIONS - 1].join(",")
            )
        };
        let overdimension = format!("[{}]", vec!["1"; EMBEDDINGGEMMA2_DIMENSIONS + 1].join(","));
        let tiny = pgvector_literal(&vector(1e-30, 0.0)).unwrap();
        let huge = pgvector_literal(&vector(1e30, 0.0)).unwrap();
        for (stored, expected) in [
            (full("NaN"), "embedding contains a non-finite value"),
            (full("inf"), "embedding contains a non-finite value"),
            (full("-inf"), "embedding contains a non-finite value"),
            (full("0"), "native history vector has zero norm"),
            (overdimension, "native history vector dimensions"),
            (tiny, "native history cosine has invalid accumulation"),
            (huge, "native history cosine has invalid accumulation"),
        ] {
            assert_eq!(
                c.execute(
                    "UPDATE post_history_entries SET embedding_gemma2=?1 WHERE id=1",
                    (stored.as_str(),)
                )
                .await
                .unwrap(),
                1
            );
            let malformed_before = bag_native(&reopened).await;
            let error = repo
                .relevant_notes(CHANNEL, MODEL, &query, 1.0, 0.0, 10)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{expected}: {error}");
            assert_eq!(bag_native(&reopened).await, malformed_before);
        }
    }

    async fn status(db: &turso::Database, id: i64) -> String {
        let c = db.connect().unwrap();
        let mut r = c
            .query("SELECT status FROM post_history_entries WHERE id=?", (id,))
            .await
            .unwrap();
        r.next().await.unwrap().unwrap().get(0).unwrap()
    }
    fn supervisor(repo: Arc<TursoHistoryRepository>, config: Arc<Config>) -> WorkerSupervisor {
        let mut supervisor = WorkerSupervisor::new();
        spawn_native_history_worker(&mut supervisor, repo, config).unwrap();
        supervisor
    }

    #[cfg(feature = "search-turso")]
    pub(crate) async fn exercise_composed_imported_history(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        db: &turso::Database,
        scope: i64,
        floors: crate::db::native_stage::NativeRagFloors,
    ) {
        let _lock = KEY_LOCK.lock().await;
        let _key = Key::new();
        let local = Local::start().await;
        local.wire.lock().unwrap().imported_fixture = true;
        local.wire.lock().unwrap().fail_embedding = true;
        let cfg = local.composed_config(scope);
        let clock = Arc::new(AtomicI64::new(1767225600));
        let selected = clock.clone();
        let repo = Arc::new(
            TursoHistoryRepository::from_revision_reader_with_clock(
                reader,
                scope,
                floors.parent,
                floors.history,
                move || {
                    DateTime::<Utc>::from_timestamp(selected.load(Ordering::SeqCst), 0).unwrap()
                },
            )
            .await
            .unwrap(),
        );
        assert!(
            TursoHistoryRepository::from_revision_reader_with_clock(
                reader,
                CHAT,
                floors.parent,
                floors.history,
                Utc::now
            )
            .await
            .is_err()
        );
        assert!(
            TursoHistoryRepository::from_revision_reader_with_clock(
                reader,
                scope,
                floors.parent - 1,
                floors.history,
                Utc::now
            )
            .await
            .is_err()
        );
        for mode in 0..6 {
            let mut bad = cfg.clone();
            match mode {
                0 => bad.community.first_comment.enabled = true,
                1 => bad.ask_enabled = true,
                2 => bad.chat_retrieval_shadow_enabled = false,
                3 => bad.chat_retrieval_evidence_enabled = false,
                4 => bad.rag_enabled = false,
                _ => bad.rag_embedding_url = "http://192.0.2.1:1234".into(),
            }
            let mut supervisor = WorkerSupervisor::new();
            assert!(
                spawn_staged_composed_history_worker(&mut supervisor, repo.clone(), Arc::new(bad))
                    .is_err()
            );
        }
        assert_eq!(local.counts(), (0, 0));
        let cfg = Arc::new(cfg);
        assert_eq!(status(db, 1).await, "pending");
        let mut supervisor = WorkerSupervisor::new();
        spawn_staged_composed_history_worker(&mut supervisor, repo.clone(), cfg.clone()).unwrap();
        supervisor
            .supervise_until(async {
                tokio::time::timeout(StdDuration::from_secs(8), async {
                    loop {
                        if status(db, 1).await == "retry" {
                            break;
                        }
                        tokio::time::sleep(StdDuration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        assert_eq!(local.counts(), (1, 1));
        let c = db.connect().unwrap();
        let mut rows = c.query("SELECT summary,error_kind,attempts,lease_expires_at FROM post_history_entries WHERE id=1",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), SUMMARY);
        assert_eq!(row.get::<String>(1).unwrap(), "http_429");
        assert_eq!(row.get::<i64>(2).unwrap(), 1);
        assert_eq!(row.get::<Option<String>>(3).unwrap(), None);
        drop(rows);
        drop(c);
        clock.fetch_add(16, Ordering::SeqCst);
        let mut supervisor = WorkerSupervisor::new();
        spawn_staged_composed_history_worker(&mut supervisor, repo.clone(), cfg).unwrap();
        supervisor
            .supervise_until(async {
                tokio::time::timeout(StdDuration::from_secs(8), async {
                    loop {
                        if status(db, 1).await == "ready" {
                            break;
                        }
                        tokio::time::sleep(StdDuration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        assert_eq!(local.counts(), (1, 2));
        let c = db.connect().unwrap();
        let mut rows = c.query("SELECT summary,embedding_gemma2_model,attempts FROM post_history_entries WHERE id=1",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), SUMMARY);
        assert_eq!(
            row.get::<String>(1).unwrap(),
            crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
        );
        assert_eq!(row.get::<i64>(2).unwrap(), 2);
    }

    /// One actual idle poll on the initially empty audited owner; then a
    /// deliberately synthetic parent/history fact via native allocator.
    /// No first-comment producer or actual LLM/provider is admitted.
    #[cfg(feature = "search-turso")]
    pub(crate) async fn exercise_composed_empty_history(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        db: &turso::Database,
        scope: i64,
        floors: crate::db::native_stage::NativeRagFloors,
    ) {
        let _lock = KEY_LOCK.lock().await;
        let _key = Key::new();
        let local = Local::start().await;
        let cfg = Arc::new(local.composed_config(scope));
        let clock = Arc::new(AtomicI64::new(1767225600));
        let selected = clock.clone();
        let repo = Arc::new(
            TursoHistoryRepository::from_revision_reader_with_clock(
                reader,
                scope,
                floors.parent,
                floors.history,
                move || {
                    DateTime::<Utc>::from_timestamp(selected.load(Ordering::SeqCst), 0).unwrap()
                },
            )
            .await
            .unwrap(),
        );
        exercise_empty_history_on(
            &local,
            db,
            scope,
            DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap(),
            |supervisor| {
                spawn_staged_composed_history_worker(supervisor, repo.clone(), cfg.clone())
            },
        )
        .await;
    }

    #[cfg(feature = "search-turso")]
    async fn seed_empty_history_on(
        db: &turso::Database,
        scope: i64,
        now: DateTime<Utc>,
    ) -> (i64, i64) {
        // Later synthetic input on the DISPOSABLE copied fixture; no
        // production parent creator or archive ingress side-effect claim.
        // Use the real allocated ID (native floor1 -> 2, no exact PG next-id claim).
        let mut c = db.connect().unwrap();
        c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let now = canonical_timestamp(now);
        let mut rows = tx.query("INSERT INTO post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,created_at,updated_at,next_attempt_at,status,sent_at,bot_comment_message_id) VALUES(?1,88003,?2,88003,'normal fixture history',?3,?3,?3,'sent',?3,88004) RETURNING id",(scope,CHANNEL,now.as_str())).await.unwrap();
        let parent = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        assert_eq!(parent, 2);
        let search = json!({"url":URL,"fixture":true}).to_string();
        let mut rows=tx.query("INSERT INTO post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,created_at,updated_at,next_attempt_at) VALUES(?1,?2,88003,'normal fixture history','fixture comment',?3,?4,?4,?4) RETURNING id",(parent,CHANNEL,search.as_str(),now.as_str())).await.unwrap();
        let job = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        assert_eq!(job, 2);
        tx.commit().await.unwrap();
        drop(c);
        (parent, job)
    }

    #[cfg(feature = "search-turso")]
    async fn exercise_empty_history_on(
        local: &Local,
        db: &turso::Database,
        scope: i64,
        now: DateTime<Utc>,
        spawn: impl Fn(&mut WorkerSupervisor) -> anyhow::Result<()>,
    ) {
        // Observe real worker registration AND an idle poll, not merely a
        // deadline with no request. This exact ignored test runs in one process.
        let health = Arc::new(crate::features::health::HealthRegistry::new());
        crate::features::health::HealthRegistry::install_global(health.clone());
        assert!(Arc::ptr_eq(
            crate::features::health::HealthRegistry::global().unwrap(),
            &health
        ));
        let mut supervisor = WorkerSupervisor::new();
        spawn(&mut supervisor).unwrap();
        supervisor
            .supervise_until(async {
                tokio::time::timeout(StdDuration::from_secs(8), async {
                    loop {
                        let snapshot = health.snapshot();
                        if snapshot
                            .workers
                            .get("post_history")
                            .is_some_and(|worker| worker.idle > 0)
                        {
                            assert_eq!(
                                snapshot.workers.keys().copied().collect::<Vec<_>>(),
                                ["post_history"]
                            );
                            assert_eq!(snapshot.workers["post_history"].processed, 0);
                            assert_eq!(snapshot.workers["post_history"].failures, 0);
                            break;
                        }
                        tokio::time::sleep(StdDuration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        assert_eq!(local.counts(), (0, 0));
        let (parent, job) = seed_empty_history_on(db, scope, now).await;
        let mut supervisor = WorkerSupervisor::new();
        spawn(&mut supervisor).unwrap();
        supervisor
            .supervise_until(async {
                tokio::time::timeout(StdDuration::from_secs(8), async {
                    loop {
                        if status(db, job).await == "ready" {
                            break;
                        }
                        tokio::time::sleep(StdDuration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        assert_eq!(local.counts(), (1, 1));
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT post_comment_job_id,summary,embedding_gemma2_model,attempts FROM post_history_entries WHERE id=?",(job,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), parent);
        assert_eq!(row.get::<String>(1).unwrap(), SUMMARY);
        assert_eq!(
            row.get::<String>(2).unwrap(),
            crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
        );
        assert_eq!(row.get::<i64>(3).unwrap(), 1);
    }

    #[cfg(feature = "search-turso")]
    pub(crate) struct CursedRagFixture {
        local: Local,
        _key: Key,
        _lock: tokio::sync::MutexGuard<'static, ()>,
    }
    #[cfg(feature = "search-turso")]
    impl CursedRagFixture {
        pub(crate) async fn start() -> Self {
            let lock = KEY_LOCK.lock().await;
            let key = Key::new();
            Self {
                local: Local::start().await,
                _key: key,
                _lock: lock,
            }
        }
        pub(crate) fn configure(&self, config: &mut Config) {
            let mut local = self.local.config();
            let mut profiles = local.llm_profiles.take().unwrap();
            // Names deliberately distinct from the existing voice fixture's
            // local `fixture` provider/model. No route is discarded.
            let provider = profiles.providers.remove("fixture").unwrap();
            let mut model = profiles.models.remove("fixture").unwrap();
            model.provider = "cursed_rag_fixture".into();
            profiles
                .providers
                .insert("cursed_rag_fixture".into(), provider);
            profiles.models.insert("cursed_rag_fixture".into(), model);
            profiles.routes.get_mut("memory").unwrap().models = vec!["cursed_rag_fixture".into()];
            config.llm_profiles = Some(profiles);
            config.rag_enabled = true;
            config.rag_embedding_url = local.rag_embedding_url;
            config.rag_embedding_model = local.rag_embedding_model;
            config.rag_embedding_timeout_sec = local.rag_embedding_timeout_sec;
            config.llm_proxy_url = None;
            config.chat_retrieval_shadow_enabled = true;
            config.chat_retrieval_evidence_enabled = true;
        }
        pub(crate) fn assert_idle_mock_clean(&self) {
            self.local.request_probe.assert_clean();
            assert_eq!(
                self.local.request_probe.requests(),
                0,
                "empty RAG wire was not idle"
            );
        }
        pub(crate) fn counts(&self) -> (usize, usize) {
            self.local.counts()
        }
        /// Seed only the same disposable synthetic parent/job already used
        /// by the isolated empty-source proof; the caller owns the worker.
        pub(crate) async fn seed_grouped(
            &self,
            state: &crate::state::AppState,
            scope: i64,
            now: DateTime<Utc>,
        ) -> i64 {
            let db = state.native_archive_database().unwrap();
            let (_, job) = seed_empty_history_on(&db, scope, now).await;
            job
        }
        pub(crate) async fn assert_grouped_ready(&self, state: &crate::state::AppState, job: i64) {
            let db = state.native_archive_database().unwrap();
            tokio::time::timeout(StdDuration::from_secs(30), async {
                loop {
                    if status(&db, job).await == "ready" {
                        break;
                    }
                    tokio::time::sleep(StdDuration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(self.local.counts(), (1, 1));
            let c = db.connect().unwrap();
            let mut rows=c.query("SELECT post_comment_job_id,summary,embedding_gemma2_model,attempts,lease_expires_at FROM post_history_entries WHERE id=?",(job,)).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(row.get::<i64>(0).unwrap(), 2);
            assert_eq!(row.get::<String>(1).unwrap(), SUMMARY);
            assert_eq!(
                row.get::<String>(2).unwrap(),
                crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
            );
            assert_eq!(row.get::<i64>(3).unwrap(), 1);
            assert_eq!(row.get::<Option<String>>(4).unwrap(), None);
        }
        pub(crate) async fn exercise(
            &self,
            state: &crate::state::AppState,
            scope: i64,
            now: DateTime<Utc>,
        ) {
            let db = state.native_archive_database().unwrap();
            exercise_empty_history_on(&self.local, &db, scope, now, |supervisor| {
                spawn_selected_staged_history_worker(supervisor, state)
            })
            .await;
        }
    }

    #[test]
    fn native_rag_history_worker_keeps_empty_profile_and_preserves_summary_retry() {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(run())
            })
            .unwrap()
            .join()
            .unwrap();
    }
    async fn run() {
        let _lock = KEY_LOCK.lock().await;
        let _key = Key::new();
        let local = Local::start().await;
        let mut cfg = local.config();
        cfg.discussion_chat_id = CHAT;
        cfg.community.chats.get_mut("main").unwrap().id = CHAT;
        cfg.community.chats.get_mut("main").unwrap().ingest = true;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        let cfg = Arc::new(cfg);
        let (_dir, db, clock) = fixture().await;
        let repo = selected(&db, clock.clone()).await;
        for mode in 0..4 {
            let mut bad = (*cfg).clone();
            match mode {
                0 => bad.rag_enabled = false,
                1 => bad.rag_embedding_model = "not-embeddinggemma".into(),
                2 => bad.discussion_chat_id = CHAT - 1,
                _ => {
                    bad.community.chats.get_mut("main").unwrap().id = CHAT - 1;
                    bad.chat_registry =
                        crate::community::ChatRegistry::new(&bad.community).unwrap();
                }
            }
            let mut supervisor = WorkerSupervisor::new();
            assert!(
                spawn_native_history_worker(&mut supervisor, repo.clone(), Arc::new(bad)).is_err()
            );
            assert_eq!(supervisor.registered_count(WorkerId::PostHistory), 0);
        }
        assert_eq!(local.counts(), (0, 0));
        assert!(cfg.rag_enabled);
        assert!(
            !process_history_entry(HistoryStore::Native(&repo), &cfg)
                .await
                .unwrap()
        );
        assert_eq!(local.counts(), (0, 0));
        let mut idle = supervisor(repo.clone(), cfg.clone());
        idle.supervise_until(async { tokio::time::sleep(StdDuration::from_millis(25)).await })
            .await
            .unwrap();
        assert_eq!(local.counts(), (0, 0));
        seed(
            &db,
            &clock,
            CHAT,
            1,
            "normal fixture history",
            Some(&json!({"url":URL,"fixture":true}).to_string()),
        )
        .await;
        local.wire.lock().unwrap().fail_embedding = true;
        let mut worker = supervisor(repo.clone(), cfg.clone());
        worker
            .supervise_until(async {
                tokio::time::timeout(StdDuration::from_secs(8), async {
                    loop {
                        if status(&db, 1).await == "retry" {
                            break;
                        }
                        tokio::time::sleep(StdDuration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap()
            })
            .await
            .unwrap();
        assert_eq!(local.counts(), (1, 1));
        let c = db.connect().unwrap();
        let mut r=c.query("SELECT status,summary,entities,external_fact,external_source_url,error_kind,provider,model,attempts,next_attempt_at,embedding_gemma2,lease_expires_at FROM post_history_entries WHERE id=1",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "retry");
        assert_eq!(row.get::<String>(1).unwrap(), SUMMARY);
        assert_eq!(
            serde_json::from_str::<Vec<String>>(&row.get::<String>(2).unwrap()).unwrap(),
            ["fixture", "ordered"]
        );
        assert_eq!(row.get::<String>(3).unwrap(), FACT);
        assert_eq!(row.get::<String>(4).unwrap(), URL);
        assert_eq!(row.get::<String>(5).unwrap(), "http_429");
        let provider = row.get::<String>(6).unwrap();
        let model = row.get::<String>(7).unwrap();
        assert!(!provider.is_empty() && !model.is_empty());
        assert_eq!(row.get::<i64>(8).unwrap(), 1);
        assert_eq!(
            parse_time(&row.get::<String>(9).unwrap())
                .unwrap()
                .timestamp(),
            clock.load(Ordering::SeqCst) + 15
        );
        assert_eq!(row.get::<Option<String>>(10).unwrap(), None);
        assert_eq!(row.get::<Option<String>>(11).unwrap(), None);
        drop(r);
        assert!(
            !process_history_entry(HistoryStore::Native(&repo), &cfg)
                .await
                .unwrap()
        );
        clock.fetch_add(15, Ordering::SeqCst);
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &cfg)
                .await
                .unwrap()
        );
        assert_eq!(
            local.counts(),
            (1, 2),
            "embedding-only retry must not pay for a second summary"
        );
        let mut r=c.query("SELECT status,summary,provider,model,embedding_gemma2,embedding_gemma2_model,error_kind,attempts FROM post_history_entries WHERE id=1",()).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "ready");
        assert_eq!(row.get::<String>(1).unwrap(), SUMMARY);
        assert_eq!(row.get::<String>(2).unwrap(), provider);
        assert_eq!(row.get::<String>(3).unwrap(), model);
        assert_eq!(
            row.get::<String>(4).unwrap(),
            pgvector_literal(&vec![0.25; 512]).unwrap()
        );
        assert_eq!(
            row.get::<String>(5).unwrap(),
            crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
        );
        assert_eq!(row.get::<Option<String>>(6).unwrap(), None);
        assert_eq!(row.get::<i64>(7).unwrap(), 2);
        drop(r);
        seed(&db, &clock, CHAT, 2, "skip fixture history", None).await;
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &cfg)
                .await
                .unwrap()
        );
        assert_eq!(status(&db, 2).await, "ignored");
        assert_eq!(local.counts(), (2, 2));
        seed(&db, &clock, CHAT, 3, "fixture history CAS", None).await;
        let old = repo.claim().await.unwrap().unwrap();
        assert_eq!(old.attempts, 1);
        clock.fetch_add(POST_HISTORY_LEASE.seconds() + 1, Ordering::SeqCst);
        let next = repo.claim().await.unwrap().unwrap();
        assert_eq!(next.id, old.id);
        assert_eq!(next.attempts, 2);
        assert_eq!(
            repo.failure(&old, "late", false).await.unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            repo.failure(&next, "fixture terminal", false)
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(status(&db, 3).await, "failed");
        seed(&db, &clock, CHAT - 1, 4, "foreign fixture history", None).await;
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &cfg)
                .await
                .is_err()
        );
        assert_eq!(local.counts(), (2, 2));
        assert_eq!(status(&db, 4).await, "pending");
    }

    #[test]
    #[ignore = "requires fresh dedicated disposable PG16 history_worker_fixture database"]
    fn native_rag_history_worker_actual_pg_lifecycle_parity() {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(pg_parity())
            })
            .unwrap()
            .join()
            .unwrap();
    }
    #[test]
    #[ignore = "requires fresh dedicated loopback PG16 history_worker_loopback_fixture"]
    fn native_rag_history_worker_loopback_pg_lifecycle_parity() {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let _lock = KEY_LOCK.lock().await;
                        let _key = Key::new();
                        let dsn = std::env::var("TEST_HISTORY_WORKER_DATABASE_URL")
                            .expect("fresh isolated loopback PG16 fixture");
                        let parsed = url::Url::parse(&dsn).unwrap();
                        assert_eq!(parsed.scheme(), "postgres");
                        assert_eq!(parsed.host_str(), Some("127.0.0.1"));
                        assert_eq!(parsed.path(), "/history_worker_loopback_fixture");
                        assert!(parsed.query().is_none());
                        assert!(parsed.fragment().is_none());
                        assert!(parsed.port().is_some());
                        let pool = PgPool::connect(&dsn).await.unwrap();
                        let version: i32 = sqlx::query_scalar(
                            "SELECT current_setting('server_version_num')::integer",
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                        assert_eq!(version / 10000, 16);
                        let empty: bool = sqlx::query_scalar(
                            "SELECT NOT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public')",
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                        assert!(empty, "fixture must be empty");
                        pg_parity_on(pool).await;
                    })
            })
            .unwrap()
            .join()
            .unwrap();
    }
    async fn pg_seed(pool: &PgPool, chat: i64, id: i64, body: &str, search: Option<Value>) {
        let now = Utc::now();
        sqlx::query("INSERT INTO post_comment_jobs(id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,created_at,updated_at,next_attempt_at,status,sent_at,bot_comment_message_id) VALUES($1,$2,$1,$3,$1,$4,$5,$5,$5,'sent',$5,$1)").bind(id).bind(chat).bind(CHANNEL).bind(body).bind(now).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO post_history_entries(id,post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,created_at,updated_at,next_attempt_at) VALUES($1,$1,$2,$1,$3,'fixture comment',$4,$5,$5,$5)").bind(id).bind(CHANNEL).bind(body).bind(search).bind(now).execute(pool).await.unwrap();
    }
    async fn bag_pg(pool: &PgPool) -> Vec<Value> {
        sqlx::query_scalar("SELECT jsonb_build_array(id,status,summary,entities,used_angle,external_fact,external_source_url,skip_reason,provider,model,embedding_gemma2::text,embedding_gemma2_model,error_kind,attempts,lease_reclaim_count,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL) FROM post_history_entries ORDER BY id").fetch_all(pool).await.unwrap()
    }
    async fn bag_native(db: &turso::Database) -> Vec<Value> {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT id,status,summary,entities,used_angle,external_fact,external_source_url,skip_reason,provider,model,embedding_gemma2,embedding_gemma2_model,error_kind,attempts,lease_reclaim_count,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL FROM post_history_entries ORDER BY id",()).await.unwrap();
        let mut bag = Vec::new();
        while let Some(r) = rows.next().await.unwrap() {
            bag.push(json!([
                r.get::<i64>(0).unwrap(),
                r.get::<String>(1).unwrap(),
                r.get::<Option<String>>(2).unwrap(),
                serde_json::from_str::<Value>(&r.get::<String>(3).unwrap()).unwrap(),
                r.get::<Option<String>>(4).unwrap(),
                r.get::<Option<String>>(5).unwrap(),
                r.get::<Option<String>>(6).unwrap(),
                r.get::<Option<String>>(7).unwrap(),
                r.get::<Option<String>>(8).unwrap(),
                r.get::<Option<String>>(9).unwrap(),
                r.get::<Option<String>>(10).unwrap(),
                r.get::<Option<String>>(11).unwrap(),
                r.get::<Option<String>>(12).unwrap(),
                r.get::<i64>(13).unwrap(),
                r.get::<i64>(14).unwrap(),
                r.get::<i64>(15).unwrap() != 0,
                r.get::<i64>(16).unwrap() != 0
            ]));
        }
        bag
    }

    // Real PG16 + pgvector, dedicated disposable fixture only. This is a
    // differential of the original query, not an independent serving gate.
    #[tokio::test]
    #[ignore = "requires fresh dedicated synthetic_history_rank PostgreSQL fixture"]
    async fn native_history_relevant_notes_actual_pg_differential() {
        use crate::features::memory::embedding::EMBEDDINGGEMMA2_DIMENSIONS;
        const MODEL: &str = "synthetic history rank differential";
        let dsn = std::env::var("ANATASE_SYNTHETIC_HISTORY_RANK_PG_URL")
            .expect("fresh dedicated PG16 fixture");
        let parsed = url::Url::parse(&dsn).unwrap();
        assert_eq!(parsed.scheme(), "postgres");
        assert_eq!(parsed.host_str(), Some("127.0.0.1"));
        assert_eq!(parsed.path(), "/synthetic_history_rank");
        assert_eq!(parsed.username(), "postgres");
        assert!(
            parsed.password().is_none()
                && parsed.port().is_some()
                && parsed.query().is_none()
                && parsed.fragment().is_none()
        );
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT current_database()::text")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "synthetic_history_rank"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT marker FROM history_rank_fixture.provenance")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "synthetic-history-rank-v1"
        );
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT to_regclass('public.post_history_entries') IS NULL"
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        );
        crate::db::migrate(&pool).await.unwrap();
        fn basis(x: f32, y: f32) -> Vec<f32> {
            let mut v = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
            v[0] = x;
            v[1] = y;
            v
        }
        let query = basis(1.0, 0.0);
        // The isolated CI step derives these from its actual disposable
        // container, not from the native computer's CPU. This metadata is
        // not an owner receipt. Verify live synthetic score fingerprints
        // too: neither a tag nor a declared architecture is sufficient.
        assert_eq!(
            std::env::var("ANATASE_SYNTHETIC_HISTORY_RANK_IMAGE_DIGEST").unwrap(),
            "sha256:00ba258a66dac104fd5171074a0084462a64a1369d8513f3d0a634e2f24d15bc"
        );
        assert_eq!(
            std::env::var("ANATASE_SYNTHETIC_HISTORY_RANK_VECTOR_SHA256").unwrap(),
            "45ca564ea2edd74995be69b775c3355b2b6c461d5fdba7af9b827faf6dd479a2"
        );
        assert_eq!(
            std::env::var("ANATASE_SYNTHETIC_HISTORY_RANK_PG_ARCH").unwrap(),
            "x86_64"
        );
        assert_eq!(
            std::env::var("ANATASE_SYNTHETIC_HISTORY_RANK_PG_FMA").unwrap(),
            "fma+avx"
        );
        // Exact finite inputs, distinct from malformed stored data. Observe
        // the original PG arithmetic before the strict membership checks;
        // do not guess what its compiled float32 range behavior is.
        let tiny = basis(1e-30, 0.0);
        let huge = basis(1e30, 0.0);
        for (name, a, b) in [
            ("unit_tiny", &query, &tiny),
            ("unit_huge", &query, &huge),
            ("tiny_tiny", &tiny, &tiny),
            ("huge_huge", &huge, &huge),
        ] {
            let a_text = pgvector_literal(a).unwrap();
            let b_text = pgvector_literal(b).unwrap();
            let actual: Result<f64, sqlx::Error> =
                sqlx::query_scalar("SELECT 1.0 - ($1::vector <=> $2::vector)")
                    .bind(&a_text)
                    .bind(&b_text)
                    .fetch_one(&pool)
                    .await;
            match actual {
                Ok(value) => println!(
                    "HISTORY_RANK_RANGE backend=pg case={name} score_bits={:016x} finite={}",
                    value.to_bits(),
                    value.is_finite()
                ),
                Err(error) => println!(
                    "HISTORY_RANK_RANGE backend=pg case={name} error_code={:?}",
                    error.as_database_error().and_then(|e| e.code())
                ),
            }
            // PG outcomes above are diagnostic, not proof of our error
            // contract. Each local arithmetic must reject this accumulation
            // with the exact existing error rather than a different failure.
            for (profile, mode) in [
                ("scalar", HistoryRankArithmetic::Scalar),
                ("pinned_fma", HistoryRankArithmetic::PinnedPgvector082X86Fma),
            ] {
                let error = history_rank_cosine_with_arithmetic(a, b, mode).unwrap_err();
                assert_eq!(
                    error.to_string(),
                    "native history cosine has invalid accumulation",
                    "{name}/{profile}"
                );
                println!(
                    "HISTORY_RANK_RANGE backend=native profile={profile} case={name} invalid_accumulation=true"
                );
            }
        }

        let alternating = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| if i % 2 == 0 { 1.0_f32 } else { -1.0 })
            .collect::<Vec<_>>();
        let cancellation = (0..EMBEDDINGGEMMA2_DIMENSIONS)
            .map(|i| match i % 4 {
                0 => 10_000.0_f32,
                1 => 10_000.0,
                2 => 1.0,
                _ => 1.000_1,
            })
            .collect::<Vec<_>>();
        let (temp, db, clock) = fixture().await;
        for id in 1..=12 {
            pg_seed(&pool, CHAT, id, SUMMARY, None).await;
            seed(&db, &clock, CHAT, id, SUMMARY, None).await;
        }
        let mut tx = pool.begin().await.unwrap();
        // Observe the actual selected PG implementation on the same
        // connection/transaction as every strict rank query below. The
        // range diagnostics deliberately stay outside this transaction.
        // The numeric fingerprint describes only this disposable PostgreSQL
        // image/extension and this Rust test binary, not a production profile.
        let (pg_version, vector_version): (String, String) =
            sqlx::query_as("SELECT version(),extversion FROM pg_extension WHERE extname='vector'")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        println!(
            "HISTORY_RANK_NUMERIC_PROFILE pg={pg_version:?} vector={vector_version:?} rust_arch={}",
            std::env::consts::ARCH
        );

        assert_eq!(vector_version, "0.8.2");
        assert!(
            pg_version.starts_with("PostgreSQL 16.14 (Debian 16.14-1.pgdg12+1)")
                && pg_version.contains("x86_64-pc-linux-gnu")
        );
        for (a_seed, b_seed, expected) in HISTORY_FMA_PROBES {
            let a = pgvector_literal(&history_profile_vector(a_seed)).unwrap();
            let b = pgvector_literal(&history_profile_vector(b_seed)).unwrap();
            let actual: f64 = sqlx::query_scalar("SELECT 1.0 - ($1::vector <=> $2::vector)")
                .bind(a)
                .bind(b)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            assert_eq!(
                actual.to_bits(),
                expected,
                "pinned synthetic PG probe {a_seed}/{b_seed}"
            );
            println!(
                "HISTORY_RANK_PINNED_PROFILE_PROBE seeds={a_seed},{b_seed} bits={:016x}",
                actual.to_bits()
            );
        }
        let arithmetic = HistoryRankArithmetic::PinnedPgvector082X86Fma;

        let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        // One exact transaction clock for both readers; no wall-time drift.
        {
            let c = db.connect().unwrap();
            for (id, age, vector, model) in [
                (1_i64, 0_i64, query.clone(), MODEL),
                (2, -86_400, query.clone(), MODEL),
                (3, 86_400, query.clone(), MODEL),
                (4, 0, basis(0.8, 0.6), MODEL),
                (5, 0, basis(0.799_999_95, 0.6), MODEL),
                (6, 0, basis(0.800_000_1, 0.6), MODEL),
                (7, 0, basis(0.0, 1.0), MODEL),
                (8, 0, basis(-1.0, 0.0), MODEL),
                (9, 0, cancellation, MODEL),
                (10, 0, query.clone(), "other model"),
                (12, 0, query.clone(), MODEL),
            ] {
                let created = now - chrono::Duration::seconds(age);
                let text = pgvector_literal(&vector).unwrap();
                assert_eq!(sqlx::query("UPDATE post_history_entries SET status='ready',summary=$1,entities=ARRAY['fixture']::text[],used_angle='angle',external_fact='fact',embedding_gemma2=$2::vector,embedding_gemma2_model=$3,created_at=$4 WHERE id=$5")
                    .bind(SUMMARY).bind(&text).bind(model).bind(created).bind(id)
                    .execute(&mut *tx).await.unwrap().rows_affected(), 1);
                let timestamp = canonical_timestamp(created);
                assert_eq!(c.execute("UPDATE post_history_entries SET status='ready',summary=?1,entities='[\"fixture\"]',used_angle='angle',external_fact='fact',embedding_gemma2=?2,embedding_gemma2_model=?3,created_at=?4 WHERE id=?5",(SUMMARY,text.as_str(),model,timestamp.as_str(),id)).await.unwrap(), 1);
            }
            // Same admitted discussion, unrelated source remains excluded.
            assert_eq!(
                sqlx::query("UPDATE post_comment_jobs SET source_channel_id=$1 WHERE id=12")
                    .bind(CHANNEL - 1)
                    .execute(&mut *tx)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            assert_eq!(
                sqlx::query("UPDATE post_history_entries SET source_channel_id=$1 WHERE id=12")
                    .bind(CHANNEL - 1)
                    .execute(&mut *tx)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            assert_eq!(
                c.execute(
                    "UPDATE post_comment_jobs SET source_channel_id=?1 WHERE id=12",
                    (CHANNEL - 1,),
                )
                .await
                .unwrap(),
                1
            );
            assert_eq!(
                c.execute(
                    "UPDATE post_history_entries SET source_channel_id=?1 WHERE id=12",
                    (CHANNEL - 1,),
                )
                .await
                .unwrap(),
                1
            );
        }
        let repo =
            TursoHistoryRepository::from_database_with_clock(db.clone(), CHAT, 0, 0, move || now)
                .await
                .unwrap();
        let native_before = bag_native(&db).await;
        let mut cases = 0;
        for (query_id, vector) in [("basis", query), ("cancellation", alternating)] {
            let text = pgvector_literal(&vector).unwrap();
            for minimum in [-1.0_f64, 0.0, 0.799_999_9, 0.8, 0.800_000_1, 1.0] {
                for limit in [1_usize, 3, 20] {
                    let actual: Vec<HistoryRankRow> = sqlx::query_as(RELEVANT_HISTORY_SQL)
                        .bind(&text)
                        .bind(MODEL)
                        .bind(CHAT)
                        .bind(CHANNEL)
                        .bind(1.0_f64)
                        .bind(minimum)
                        .bind(i64::try_from(limit).unwrap())
                        .fetch_all(&mut *tx)
                        .await
                        .unwrap();
                    let native = repo
                        .relevant_notes_with_arithmetic(HistoryRankRequest {
                            source_channel_id: CHANNEL,
                            model: MODEL,
                            query: &vector,
                            half_life_days: 1.0,
                            min_similarity: minimum,
                            top_k: limit,
                            arithmetic,
                        })
                        .await
                        .unwrap();
                    let context = format!("query={query_id} threshold={minimum} limit={limit}");
                    // Independent fixture facts: nine ready same-model rows on
                    // this source, for either valid query at the inclusive
                    // lower bound. On the basis query the three unit vectors
                    // rank before the others, with the future-clock tie by ID.
                    if minimum == -1.0 && limit == 20 {
                        // Use the already observed unfiltered full result.
                        // Bit fingerprints preserve tiny signed differences
                        // without changing the exact assertions below.
                        for row in &actual {
                            println!(
                                "HISTORY_RANK_SCORE backend=pg query={query_id} id={} similarity_bits={:016x} temporal_bits={:016x} rank_bits={:016x}",
                                row.0,
                                row.5.to_bits(),
                                row.6.to_bits(),
                                row.7.to_bits()
                            );
                        }
                        for row in &native {
                            println!(
                                "HISTORY_RANK_SCORE backend=native query={query_id} id={} similarity_bits={:016x} temporal_bits={:016x} rank_bits={:016x}",
                                row.source_message_id,
                                row.similarity.to_bits(),
                                row.temporal_coefficient.to_bits(),
                                row.rank_score.to_bits()
                            );
                        }

                        let mut members = actual.iter().map(|row| row.0).collect::<Vec<_>>();
                        members.sort_unstable();
                        assert_eq!(members, (1..=9).collect::<Vec<_>>(), "{context}");
                        if query_id == "basis" {
                            assert_eq!(
                                actual[..3].iter().map(|row| row.0).collect::<Vec<_>>(),
                                [2, 1, 3],
                                "{context}"
                            );
                        }
                    }
                    if query_id == "basis" && minimum == 1.0 && limit == 20 {
                        assert_eq!(
                            actual.iter().map(|row| row.0).collect::<Vec<_>>(),
                            [2, 1, 3],
                            "{context}"
                        );
                    }
                    if query_id == "cancellation" && minimum == 0.0 && limit == 20 {
                        // Independent observed boundary for the pinned PG
                        // profile: row 9 must be included with positive zero.
                        let row = actual
                            .iter()
                            .find(|row| row.0 == 9)
                            .expect("cancellation boundary row 9 missing from PG");
                        assert_eq!(row.5.to_bits(), 0, "{context}");
                    }
                    // Membership and ordering are exact, even near boundaries;
                    // a numeric tolerance may not pardon a different result set.
                    assert_eq!(
                        actual.iter().map(|row| row.0).collect::<Vec<_>>(),
                        native
                            .iter()
                            .map(|row| row.source_message_id)
                            .collect::<Vec<_>>(),
                        "{context}"
                    );
                    assert!(
                        native
                            .iter()
                            .all(|n| !matches!(n.source_message_id, 10..=12)),
                        "{context}"
                    );
                    for ((_, summary, entities, angle, fact, similarity, temporal, rank), note) in
                        actual.iter().zip(native)
                    {
                        assert_eq!(
                            (
                                &note.summary,
                                &note.entities,
                                &note.used_angle,
                                &note.external_fact
                            ),
                            (summary, entities, angle, fact),
                            "{context}"
                        );
                        // Display-only tolerance; IDs and inclusion above must agree.
                        assert!((similarity - note.similarity).abs() <= 2e-6, "{context}");
                        assert!(
                            (temporal - note.temporal_coefficient).abs() <= 1e-12,
                            "{context}"
                        );
                        assert!((rank - note.rank_score).abs() <= 2e-6, "{context}");
                    }
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 36);
        assert_eq!(bag_native(&db).await, native_before);
        tx.rollback().await.unwrap();
        drop(repo);
        drop(db);
        drop(temp);
        pool.close().await;
    }

    async fn pg_parity() {
        let _lock = KEY_LOCK.lock().await;
        let _key = Key::new();
        let dsn = std::env::var("TEST_DATABASE_URL").expect("fresh isolated PG16 fixture");
        let parsed = url::Url::parse(&dsn).unwrap();
        assert_eq!(parsed.host_str(), Some("localhost"));
        assert_eq!(parsed.path(), "/history_worker_fixture");
        assert!(
            parsed
                .query_pairs()
                .any(|(k, v)| k == "host" && v.starts_with("/srv/cache/tmp/"))
        );
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT to_regclass('public.post_history_entries') IS NULL"
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        );
        pg_parity_on(pool).await;
    }

    async fn pg_parity_on(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let (_dir, db, clock) = fixture().await;
        let repo = selected(&db, clock.clone()).await;
        let pg_local = Local::start().await;
        let native_local = Local::start().await;
        let pg_cfg = pg_local.config();
        let native_cfg = native_local.config();
        let search = json!({"url":URL,"fixture":true});
        pg_seed(
            &pool,
            CHAT,
            1,
            "normal fixture history",
            Some(search.clone()),
        )
        .await;
        seed(
            &db,
            &clock,
            CHAT,
            1,
            "normal fixture history",
            Some(&search.to_string()),
        )
        .await;
        pg_local.wire.lock().unwrap().fail_embedding = true;
        native_local.wire.lock().unwrap().fail_embedding = true;
        assert!(process_next_history_entry(&pool, &pg_cfg).await.unwrap());
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &native_cfg)
                .await
                .unwrap()
        );
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        assert_eq!((pg_local.counts(), native_local.counts()), ((1, 1), (1, 1)));
        sqlx::query("UPDATE post_history_entries SET next_attempt_at=now()-interval '1 second' WHERE id=1 AND status='retry'").execute(&pool).await.unwrap();
        clock.fetch_add(15, Ordering::SeqCst);
        assert!(process_next_history_entry(&pool, &pg_cfg).await.unwrap());
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &native_cfg)
                .await
                .unwrap()
        );
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        assert_eq!((pg_local.counts(), native_local.counts()), ((1, 2), (1, 2)));
        pg_seed(&pool, CHAT, 2, "skip fixture history", None).await;
        seed(&db, &clock, CHAT, 2, "skip fixture history", None).await;
        assert!(process_next_history_entry(&pool, &pg_cfg).await.unwrap());
        assert!(
            process_history_entry(HistoryStore::Native(&repo), &native_cfg)
                .await
                .unwrap()
        );
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        pg_seed(&pool, CHAT, 3, "fixture history CAS", None).await;
        seed(&db, &clock, CHAT, 3, "fixture history CAS", None).await;
        let old_pg = claim_next_history_entry(&pool).await.unwrap().unwrap();
        let old_native = repo.claim().await.unwrap().unwrap();
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        sqlx::query("UPDATE post_history_entries SET lease_expires_at=now()-interval '1 second' WHERE id=3 AND status='processing'").execute(&pool).await.unwrap();
        clock.fetch_add(POST_HISTORY_LEASE.seconds() + 1, Ordering::SeqCst);
        let next_pg = claim_next_history_entry(&pool).await.unwrap().unwrap();
        let next_native = repo.claim().await.unwrap().unwrap();
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        assert_eq!(
            finalize_history_failed(&pool, &old_pg, "late")
                .await
                .unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            repo.failure(&old_native, "late", false).await.unwrap(),
            CasResult::LeaseLost
        );
        assert_eq!(
            finalize_history_failed(&pool, &next_pg, "fixture terminal")
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(
            repo.failure(&next_native, "fixture terminal", false)
                .await
                .unwrap(),
            CasResult::Applied
        );
        assert_eq!(bag_pg(&pool).await, bag_native(&db).await);
        pool.close().await;
    }
}
