//! Native, staged voice-job repository. This adapter does not invoke ASR,
//! download media, authorize chats, or deliver Telegram messages.
use super::*;
use crate::db::turso_native::{norm_ddl, require_native_identity};
use crate::db::turso_time::{canonical_timestamp, parse_canonical_timestamp};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, Duration, Utc};
use std::{collections::BTreeSet, path::Path, sync::Arc};
use tokio::sync::Mutex;
use turso::{Connection, transaction::TransactionBehavior};

/// Native target schema for every field in the current PostgreSQL
/// voice_transcription_jobs relation. PG integer bounds and JSON validity
/// remain enforced after import. Timestamp values must be canonical UTC
/// text; writes supply them explicitly, never engine-local clock defaults.
pub const NATIVE_VOICE_JOBS_DDL:&str="CREATE TABLE voice_transcription_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER, file_id TEXT NOT NULL, file_unique_id TEXT, media_kind TEXT NOT NULL,
 duration_sec INTEGER CHECK(duration_sec IS NULL OR duration_sec BETWEEN -2147483648 AND 2147483647),
 file_size INTEGER, mime_type TEXT, status TEXT NOT NULL DEFAULT 'pending'
 CHECK(status IN ('pending','retry_wait','processing','preview_sending','downloading','transcribing','cleaning','delivering','delivery_unknown','sent','failed','skipped')),
 error TEXT, asr_provider TEXT, asr_model TEXT, asr_request_id TEXT,
 cleanup_provider TEXT, cleanup_model TEXT, raw_transcript TEXT, cleaned_text TEXT, render_mode TEXT,
 chapters_json TEXT CHECK(chapters_json IS NULL OR json_valid(chapters_json)),
 segments_json TEXT CHECK(segments_json IS NULL OR json_valid(segments_json)),
 raw_asr_json TEXT CHECK(raw_asr_json IS NULL OR json_valid(raw_asr_json)),
 final_html TEXT, full_text_file_id TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 progress_message_id INTEGER CHECK(progress_message_id IS NULL OR progress_message_id BETWEEN -2147483648 AND 2147483647),
 asr_alternatives_json TEXT CHECK(asr_alternatives_json IS NULL OR json_valid(asr_alternatives_json)),
 failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count BETWEEN 0 AND 2147483647),
 UNIQUE(chat_id,message_id)
)";
/// Additive document receipt revision: keep the exact historical v2 schema
/// available for earlier audited snapshots and stage without file delivery.
pub fn native_voice_jobs_v3_ddl() -> String {
    NATIVE_VOICE_JOBS_DDL.replace(" UNIQUE(chat_id,message_id)",
        " full_text_delivery_state TEXT, full_text_message_id INTEGER,
 UNIQUE(chat_id,message_id),
 CHECK((full_text_delivery_state IS NULL AND full_text_message_id IS NULL) OR (full_text_delivery_state IS NOT NULL AND full_text_delivery_state IN ('sending','rejected','unknown') AND full_text_message_id IS NULL AND full_text_file_id IS NULL) OR (full_text_delivery_state IS NOT NULL AND full_text_delivery_state='confirmed' AND full_text_message_id IS NOT NULL AND full_text_message_id BETWEEN 1 AND 2147483647 AND full_text_file_id IS NOT NULL AND length(full_text_file_id)>0)),
 CHECK(full_text_delivery_state IS NULL OR (full_text_delivery_state='sending' AND status='delivering') OR (full_text_delivery_state='confirmed' AND status IN ('delivering','sent','delivery_unknown')) OR (full_text_delivery_state IN ('rejected','unknown') AND status IN ('delivering','delivery_unknown')))")
}
/// Required native indexes, installed by the offline schema preparation
/// step (the repository never mutates schema or guesses a sequence floor).
pub const NATIVE_VOICE_INDEXES: &[&str] = &[
    "CREATE INDEX voice_transcription_jobs_status_idx ON voice_transcription_jobs(status)",
    "CREATE INDEX voice_transcription_jobs_created_at_idx ON voice_transcription_jobs(created_at DESC)",
    "CREATE INDEX voice_transcription_jobs_claim_idx ON voice_transcription_jobs(status,next_attempt_at,lease_expires_at,id)",
    "CREATE INDEX voice_transcription_jobs_delivery_lease_idx ON voice_transcription_jobs(lease_expires_at,id) WHERE status IN ('delivering','preview_sending')",
];

/// Shared strict typed row validation for the exact document v3 layout.
/// Callers must already have checked the authored schema. Reuse this in
/// offline restart admission before returning a gate, not just worker binding.
pub(crate) async fn validate_document_receipts(conn: &Connection) -> Result<()> {
    let mut rows=conn.query("SELECT 1 FROM voice_transcription_jobs WHERE NOT COALESCE(((full_text_delivery_state IS NULL AND full_text_message_id IS NULL) OR (typeof(full_text_delivery_state)='text' AND full_text_delivery_state IN ('sending','rejected','unknown') AND full_text_message_id IS NULL AND full_text_file_id IS NULL) OR (typeof(full_text_delivery_state)='text' AND full_text_delivery_state='confirmed' AND typeof(full_text_message_id)='integer' AND full_text_message_id BETWEEN 1 AND 2147483647 AND typeof(full_text_file_id)='text' AND length(full_text_file_id)>0)) AND (full_text_delivery_state IS NULL OR (full_text_delivery_state='sending' AND status='delivering') OR (full_text_delivery_state='confirmed' AND status IN ('delivering','sent','delivery_unknown')) OR (full_text_delivery_state IN ('rejected','unknown') AND status IN ('delivering','delivery_unknown'))),0) LIMIT 1",()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "invalid imported voice document receipt"
    );
    Ok(())
}

pub struct TursoVoiceRepository {
    db: turso::Database,
    gate: Mutex<()>,
    chats: BTreeSet<i64>,
    scope_json: String,
    identity_floor: i64,
    file_delivery_v3: bool,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    #[cfg(feature = "search-turso")]
    search_revision: Option<Arc<crate::features::search_turso::native_revision::RevisionGate>>,
}
impl TursoVoiceRepository {
    pub async fn open(path: &Path, chats: &[i64], identity_floor: i64) -> Result<Self> {
        Self::open_with_clock(path, chats, identity_floor, Utc::now).await
    }
    /// Explicit clock injection enables deterministic lease/retry fixtures.
    /// The caller supplies already-authorized chat IDs; private admission
    /// and production instance selection are intentionally outside this API.
    pub async fn open_with_clock(
        path: &Path,
        chats: &[i64],
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            path.is_file(),
            "native voice file must be prepared/verified offline"
        );
        let db =
            turso::Builder::new_local(path.to_str().context("non-UTF8 voice repository path")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
        Self::from_database_with_clock(db, chats, identity_floor, clock).await
    }

    /// The staged worker's queue and archive fence share a single native
    /// handle; do not construct independent WAL writers for the same file.
    pub(crate) async fn from_database_with_clock(
        db: turso::Database,
        chats: &[i64],
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::from_database_inner(
            db,
            chats,
            identity_floor,
            clock,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    /// The scope and Database are derived from the exact current revision
    /// reader. A broader multi-chat voice scope is not silently authorized.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_reader_with_clock(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::from_revision_writer_with_clock(
            &reader.writer_binding(chat_id)?,
            identity_floor,
            clock,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_writer_with_clock(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        let gate = writer.current_gate().await?;
        Self::from_database_inner(
            gate.database(),
            &[writer.scope_chat_id()],
            identity_floor,
            clock,
            Some(gate),
        )
        .await
    }

    async fn from_database_inner(
        db: turso::Database,
        chats: &[i64],
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
        #[cfg(feature = "search-turso")] search_revision: Option<
            Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> Result<Self> {
        let chats = chats.iter().copied().collect::<BTreeSet<_>>();
        ensure!(
            !chats.is_empty(),
            "voice repository requires explicit chat scope"
        );
        let scope_json = serde_json::to_string(&chats)?;
        let file_delivery_v3 = {
            let conn = db.connect()?;
            let mut rows=conn.query("SELECT sql FROM sqlite_schema WHERE type='table' AND name='voice_transcription_jobs'",()).await?;
            let ddl = rows
                .next()
                .await?
                .context("native voice schema missing")?
                .get::<String>(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "duplicate native voice schema"
            );
            norm_ddl(&ddl) == norm_ddl(&native_voice_jobs_v3_ddl())
        };
        let repo = Self {
            db,
            gate: Mutex::new(()),
            chats,
            scope_json,
            identity_floor,
            file_delivery_v3,
            clock: Arc::new(clock),
            #[cfg(feature = "search-turso")]
            search_revision,
        };
        let conn = repo.connect()?;
        repo.require_layout(&conn).await?;
        require_indexes(&conn).await?;
        validate_rows(&conn).await?;
        if repo.file_delivery_v3 {
            validate_document_receipts(&conn).await?;
        }
        Ok(repo)
    }
    pub(crate) fn supports_file_delivery(&self) -> bool {
        self.file_delivery_v3
    }
    fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }
    async fn require_layout(&self, conn: &Connection) -> Result<()> {
        let v3 = self.file_delivery_v3.then(native_voice_jobs_v3_ddl);
        let ddl = v3.as_deref().unwrap_or(NATIVE_VOICE_JOBS_DDL);
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            return crate::db::turso_native::require_native_voice_identity_revision(
                conn,
                ddl,
                self.identity_floor,
                gate,
            )
            .await;
        }
        require_native_identity(conn, "voice_transcription_jobs", ddl, self.identity_floor).await
    }
    fn ensure_chat(&self, chat: i64) -> Result<()> {
        ensure!(
            self.chats.contains(&chat),
            "voice job is outside explicit chat scope"
        );
        Ok(())
    }
    fn now(&self) -> Result<DateTime<Utc>> {
        let now = DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("invalid voice clock")?;
        ensure!(
            (0..=9999).contains(&now.year()),
            "voice clock outside supported canonical range"
        );
        Ok(now)
    }
}

async fn require_indexes(conn: &Connection) -> Result<()> {
    for (name, expected) in [
        "voice_transcription_jobs_status_idx",
        "voice_transcription_jobs_created_at_idx",
        "voice_transcription_jobs_claim_idx",
        "voice_transcription_jobs_delivery_lease_idx",
    ]
    .into_iter()
    .zip(NATIVE_VOICE_INDEXES)
    {
        let mut rows=conn.query("SELECT sql FROM sqlite_schema WHERE type='index' AND name=? AND tbl_name='voice_transcription_jobs'",(name,)).await?;
        let actual = rows
            .next()
            .await?
            .context("missing native voice index")?
            .get::<String>(0)?;
        ensure!(
            rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(expected),
            "incompatible native voice index"
        );
    }
    Ok(())
}
async fn validate_rows(conn: &Connection) -> Result<()> {
    let mut rows=conn.query("SELECT created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,status,media_kind
        FROM voice_transcription_jobs",()).await?;
    while let Some(r) = rows.next().await? {
        for i in 0..3 {
            ensure!(
                parse_canonical_timestamp(&r.get::<String>(i)?).is_some(),
                "invalid imported voice timestamp"
            );
        }
        for i in 3..5 {
            let value = r.get::<Option<String>>(i)?;
            ensure!(
                value
                    .as_deref()
                    .is_none_or(|s| parse_canonical_timestamp(s).is_some()),
                "invalid imported voice timestamp"
            );
        }
        VoiceJobStatus::try_from(r.get::<String>(5)?.as_str())?;
        ensure!(
            VoiceMediaKind::parse(&r.get::<String>(6)?).is_some(),
            "unknown imported voice media kind"
        );
    }
    Ok(())
}
fn after(now: DateTime<Utc>, seconds: i64) -> Result<String> {
    let t = now
        .checked_add_signed(Duration::seconds(seconds))
        .context("voice deadline overflow")?;
    ensure!(
        (0..=9999).contains(&t.year()),
        "voice deadline outside supported canonical range"
    );
    Ok(canonical_timestamp(t))
}
/// Match the existing PostgreSQL typed JSON bind pipeline for **new** voice
/// writes. Direct f32 serialization is not equivalent to serializing the
/// serde_json::Value produced by that pipeline (with the locked features).
/// Do not modify imported or already persisted rows.
fn pg_typed_json_text<T: serde::Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(serde_json::to_string(&serde_json::to_value(value)?)?)
}

fn opt_i32(row: &turso::Row, i: usize) -> Result<Option<i32>> {
    Ok(row.get::<Option<i64>>(i)?.map(i32::try_from).transpose()?)
}
fn embedded_job(row: &turso::Row) -> Result<VoiceJob> {
    row_to_job((
        row.get(0)?,
        row.get(1)?,
        i32::try_from(row.get::<i64>(2)?)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        opt_i32(row, 7)?,
        row.get(8)?,
        row.get(9)?,
        i32::try_from(row.get::<i64>(10)?)?,
        opt_i32(row, 11)?,
        row.get(12)?,
        parse_canonical_timestamp(&row.get::<String>(13)?)
            .context("invalid voice created_at timestamp")?,
        i32::try_from(row.get::<i64>(14)?)?,
    ))
}
fn transition(count: u64, applied: VoiceTransition) -> Result<VoiceTransition> {
    match count {
        0 => Ok(VoiceTransition::LeaseLost),
        1 => Ok(applied),
        _ => anyhow::bail!("voice transition affected multiple rows"),
    }
}

// One writer gate and typed transaction per repository mutation. Explicit
// rollback preserves the old row and original diagnostics on failure.
macro_rules! write_tx {
    ($repo:expr, |$tx:ident,$instant:ident,$now:ident| $body:block) => {{
        let _guard=$repo.gate.lock().await;
        let mut connection=$repo.connect()?;
        let $tx=connection.transaction_with_behavior(TransactionBehavior::Immediate).await?;
        $repo.require_layout(&$tx).await?;
        let $instant=$repo.now()?;
        let $now=canonical_timestamp($instant);
        let result:Result<_>=(async $body).await;
        match result{
            Ok(value)=>{$tx.commit().await?;Ok(value)}
            Err(error)=>{
                if let Err(rollback)=$tx.rollback().await{
                    return Err(error.context(format!("voice transaction rollback failed: {rollback}")));
                }
                Err(error)
            }
        }
    }};
}

const ELIGIBLE: &str = "((status IN ('pending','retry_wait') AND next_attempt_at<=?2)
 OR (status IN ('processing','downloading','transcribing','cleaning') AND lease_expires_at<=?2))";

async fn claim_in_tx(
    conn: &Connection,
    id: i64,
    now: &str,
    lease: &str,
    scope: &str,
) -> Result<Option<VoiceJob>> {
    let sql = format!(
        "UPDATE voice_transcription_jobs SET status='processing',attempts=attempts+1,
        processing_started_at=?2,lease_expires_at=?3,error=NULL,error_kind=NULL,updated_at=?2
        WHERE id=?1 AND {ELIGIBLE} AND chat_id IN (SELECT value FROM json_each(?4))
        RETURNING {JOB_COLUMNS}"
    );
    let mut rows = conn
        .query(&sql, turso::params![id, now, lease, scope])
        .await?;
    let result = rows
        .next()
        .await?
        .map(|row| embedded_job(&row))
        .transpose()?;
    ensure!(rows.next().await?.is_none(), "nonunique voice job claim");
    Ok(result)
}

async fn enqueue_voice_in_tx(
    tx: &Connection,
    media: &VoiceMedia,
    now: &str,
) -> Result<Option<i64>> {
    let mut rows=tx.query("INSERT INTO voice_transcription_jobs(chat_id,message_id,user_id,file_id,file_unique_id,
                media_kind,duration_sec,file_size,mime_type,created_at,updated_at,next_attempt_at)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?10)
                ON CONFLICT(chat_id,message_id) DO NOTHING RETURNING id",
                turso::params![media.chat_id,i64::from(media.message_id),media.user_id,media.file_id.as_str(),
                    media.file_unique_id.as_deref(),media.kind.as_str(),media.duration_sec.map(|v|i64::from(v as i32)),
                    media.file_size.map(|v|v as i64),media.mime_type.as_deref(),now]).await?;
    let result = rows.next().await?.map(|r| r.get::<i64>(0)).transpose()?;
    ensure!(
        rows.next().await?.is_none(),
        "nonunique voice enqueue identity"
    );
    Ok(result)
}
#[cfg(all(test, feature = "search-turso"))]
impl TursoVoiceRepository {
    pub(crate) async fn lock_selected_enqueue_fixture(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.lock().await
    }
    pub(crate) async fn enqueue_selected_in_tx_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        media: &VoiceMedia,
    ) -> Result<()> {
        self.ensure_chat(media.chat_id)?;
        self.require_layout(tx).await?;
        ensure!(
            self.file_delivery_v3 && self.search_revision.is_some(),
            "selected voice enqueue requires v3 revision owner"
        );
        let now = canonical_timestamp(self.now()?);
        let _inserted = enqueue_voice_in_tx(tx, media, &now).await?;
        // Existing exact job consumes the update regardless of pending/terminal
        // status. Never reset a confirmed or unknown delivery. Refuse a
        // conflicting pre-existing media identity instead of rewriting it.
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM voice_transcription_jobs WHERE chat_id=? AND message_id=?"
        );
        let mut rows = tx
            .query(&sql, (media.chat_id, i64::from(media.message_id)))
            .await?;
        let row = rows
            .next()
            .await?
            .context("selected voice enqueue missing job")?;
        ensure!(
            embedded_job(&row)?.media()? == *media && rows.next().await?.is_none(),
            "selected voice job media mismatch"
        );
        Ok(())
    }
}
impl VoiceJobRepository for TursoVoiceRepository {
    async fn enqueue_voice_job(&self, media: &VoiceMedia) -> Result<Option<i64>> {
        self.ensure_chat(media.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            enqueue_voice_in_tx(&tx, media, &now).await
        })
    }
    async fn claim_voice_job(&self, job_id: i64) -> Result<Option<VoiceJob>> {
        write_tx!(self, |tx, instant, now| {
            claim_in_tx(
                &tx,
                job_id,
                &now,
                &after(instant, VOICE_TRANSCRIPTION_LEASE.seconds())?,
                &self.scope_json,
            )
            .await
        })
    }
    async fn claim_next_voice_job(&self) -> Result<Option<VoiceJob>> {
        write_tx!(self, |tx, instant, now| {
            // Ordered selection and update share BEGIN IMMEDIATE; a second
            // writer cannot see/claim the selected job before commit.
            let mut rows=tx.query("SELECT id FROM voice_transcription_jobs
                WHERE ((status IN ('pending','retry_wait') AND next_attempt_at<=?1)
                 OR (status IN ('processing','downloading','transcribing','cleaning') AND lease_expires_at<=?1))
                AND chat_id IN (SELECT value FROM json_each(?2)) ORDER BY next_attempt_at,id LIMIT 1",
                turso::params![now.as_str(),self.scope_json.as_str()]).await?;
            let id = rows.next().await?.map(|r| r.get::<i64>(0)).transpose()?;
            drop(rows);
            match id {
                Some(id) => {
                    claim_in_tx(
                        &tx,
                        id,
                        &now,
                        &after(instant, VOICE_TRANSCRIPTION_LEASE.seconds())?,
                        &self.scope_json,
                    )
                    .await
                }
                None => Ok(None),
            }
        })
    }
    async fn recover_expired_voice_deliveries(&self) -> Result<u64> {
        write_tx!(self, |tx, _instant, now| {
            let sql = if self.file_delivery_v3 {
                "UPDATE voice_transcription_jobs SET status='delivery_unknown',full_text_delivery_state=CASE WHEN full_text_delivery_state='sending' THEN 'unknown' ELSE full_text_delivery_state END,error_kind=CASE WHEN status='preview_sending' THEN 'preview_delivery_unknown' ELSE 'delivery_unknown' END,
                error=CASE WHEN status='preview_sending' THEN 'preview lease expired after Telegram send started' ELSE 'delivery lease expired after Telegram send started' END,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?1
                WHERE status IN ('delivering','preview_sending') AND lease_expires_at<=?1 AND chat_id IN (SELECT value FROM json_each(?2))"
            } else {
                "UPDATE voice_transcription_jobs SET status='delivery_unknown',error_kind=CASE WHEN status='preview_sending' THEN 'preview_delivery_unknown' ELSE 'delivery_unknown' END,
                error=CASE WHEN status='preview_sending' THEN 'preview lease expired after Telegram send started' ELSE 'delivery lease expired after Telegram send started' END,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?1
                WHERE status IN ('delivering','preview_sending') AND lease_expires_at<=?1 AND chat_id IN (SELECT value FROM json_each(?2))"
            };
            Ok(tx
                .execute(sql, turso::params![now, self.scope_json.as_str()])
                .await?)
        })
    }
    async fn begin_voice_preview(&self, job: &VoiceJob) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET status='preview_sending',lease_expires_at=?5,updated_at=?6
                WHERE id=?1 AND chat_id=?2 AND message_id=?3 AND attempts=?4 AND status='processing' AND progress_message_id IS NULL AND lease_expires_at>?6",
                turso::params![job.id,job.chat_id,i64::from(job.message_id),i64::from(job.attempts),after(instant,VOICE_TRANSCRIPTION_LEASE.seconds())?,now]).await?==1)
        })
    }
    async fn resolve_voice_preview_failure(
        &self,
        job: &VoiceJob,
        failure: VoicePreviewFailure,
    ) -> Result<VoiceTransition> {
        self.ensure_chat(job.chat_id)?;
        let (outcome, status, kind, message, delay) = failure.transition(job.failure_count);
        write_tx!(self, |tx, instant, now| {
            let retry_at = delay.map(|v| after(instant, v)).transpose()?;
            transition(tx.execute("UPDATE voice_transcription_jobs SET status=?5,error_kind=?6,error=?7,
                failure_count=failure_count+?8,next_attempt_at=coalesce(?9,next_attempt_at),
                processing_started_at=NULL,lease_expires_at=NULL,updated_at=?10
                WHERE id=?1 AND chat_id=?2 AND message_id=?3 AND attempts=?4 AND status='preview_sending' AND progress_message_id IS NULL",
                turso::params![job.id,job.chat_id,i64::from(job.message_id),i64::from(job.attempts),status,kind,message,
                    i64::from(matches!(failure, VoicePreviewFailure::KnownRejected { .. })),retry_at,now]).await?,outcome)
        })
    }
    async fn save_progress_message(
        &self,
        job: &VoiceJob,
        progress_message_id: i32,
    ) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        if progress_message_id <= 0 {
            return Ok(false);
        }
        write_tx!(self, |tx, instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET progress_message_id=?2,status='processing',lease_expires_at=?7,updated_at=?4
                WHERE id=?1 AND attempts=?3 AND status='preview_sending' AND chat_id=?5 AND message_id=?6 AND progress_message_id IS NULL",
                turso::params![job.id,i64::from(progress_message_id),i64::from(job.attempts),now,job.chat_id,i64::from(job.message_id),after(instant,VOICE_TRANSCRIPTION_LEASE.seconds())?]).await?==1)
        })
    }
    async fn mark_voice_job_phase(&self, job: &VoiceJob, phase: VoiceJobPhase) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET status=?2,lease_expires_at=?3,updated_at=?5
                WHERE id=?1 AND attempts=?4 AND status IN ('processing','downloading','transcribing','cleaning','delivering')
                  AND (status<>'delivering' OR ?2='delivering') AND lease_expires_at>?5 AND chat_id=?6",
                turso::params![job.id,phase.as_status().as_str(),after(instant,VOICE_TRANSCRIPTION_LEASE.seconds())?,
                    i64::from(job.attempts),now,job.chat_id]).await?==1)
        })
    }
    async fn mark_voice_job_failed(
        &self,
        job: &VoiceJob,
        error_kind: &str,
        error: &str,
    ) -> Result<VoiceTransition> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            if self.file_delivery_v3 {
                let mut rows=tx.query("SELECT 1 FROM voice_transcription_jobs WHERE id=?1 AND chat_id=?2 AND attempts=?3 AND full_text_delivery_state IS NOT NULL",turso::params![job.id,job.chat_id,i64::from(job.attempts)]).await?;
                if rows.next().await?.is_some() {
                    return Ok(VoiceTransition::LeaseLost);
                }
            }
            transition(tx.execute("UPDATE voice_transcription_jobs SET status='failed',error_kind=?2,error=?3,
                failure_count=failure_count+1,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?5
                WHERE id=?1 AND attempts=?4 AND status IN ('processing','downloading','transcribing','cleaning','delivering') AND chat_id=?6",
                turso::params![job.id,error_kind,error,i64::from(job.attempts),now,job.chat_id]).await?,VoiceTransition::TerminalFailed)
        })
    }
    async fn mark_voice_job_retry_or_failed(
        &self,
        job: &VoiceJob,
        error_kind: &str,
        error: &str,
    ) -> Result<VoiceTransition> {
        self.ensure_chat(job.chat_id)?;
        let Some(delay) =
            VOICE_TRANSCRIPTION_RETRY.delay_seconds(job.failure_count.saturating_add(1), None)
        else {
            return self.mark_voice_job_failed(job, error_kind, error).await;
        };
        write_tx!(self, |tx, instant, now| {
            if self.file_delivery_v3 {
                let mut rows=tx.query("SELECT 1 FROM voice_transcription_jobs WHERE id=?1 AND chat_id=?2 AND attempts=?3 AND full_text_delivery_state IS NOT NULL",turso::params![job.id,job.chat_id,i64::from(job.attempts)]).await?;
                if rows.next().await?.is_some() {
                    return Ok(VoiceTransition::LeaseLost);
                }
            }
            transition(tx.execute("UPDATE voice_transcription_jobs SET status='retry_wait',error_kind=?2,error=?3,
                failure_count=failure_count+1,next_attempt_at=?4,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?6
                WHERE id=?1 AND attempts=?5 AND status IN ('processing','downloading','transcribing','cleaning','delivering') AND chat_id=?7",
                turso::params![job.id,error_kind,error,after(instant,delay)?,i64::from(job.attempts),now,job.chat_id]).await?,
                VoiceTransition::RetryScheduled)
        })
    }
    async fn mark_voice_job_delivery_unknown(
        &self,
        job: &VoiceJob,
        error: &str,
    ) -> Result<VoiceTransition> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            let sql = if self.file_delivery_v3 {
                "UPDATE voice_transcription_jobs SET status='delivery_unknown',full_text_delivery_state=CASE WHEN full_text_delivery_state='sending' THEN 'unknown' ELSE full_text_delivery_state END,error_kind='delivery_unknown',error=?2,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?4 WHERE id=?1 AND attempts=?3 AND status='delivering' AND chat_id=?5"
            } else {
                "UPDATE voice_transcription_jobs SET status='delivery_unknown',error_kind='delivery_unknown',error=?2,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?4 WHERE id=?1 AND attempts=?3 AND status='delivering' AND chat_id=?5"
            };
            transition(
                tx.execute(
                    sql,
                    turso::params![job.id, error, i64::from(job.attempts), now, job.chat_id],
                )
                .await?,
                VoiceTransition::DeliveryUnknown,
            )
        })
    }
    async fn mark_voice_job_skipped(&self, job: &VoiceJob, error: &str) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            Ok(tx
                .execute(
                    "UPDATE voice_transcription_jobs SET status='skipped',error_kind='no_speech',
                error=?2,processing_started_at=NULL,lease_expires_at=NULL,updated_at=?4
                WHERE id=?1 AND attempts=?3 AND status IN ('processing','downloading','transcribing','cleaning') AND chat_id=?5",
                    turso::params![job.id, error, i64::from(job.attempts), now, job.chat_id],
                )
                .await?
                == 1)
        })
    }
    async fn save_asr_result(
        &self,
        job: &VoiceJob,
        transcript: &AsrTranscript,
        alternatives: &[AsrTranscript],
    ) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET asr_provider=?2,asr_model=?3,asr_request_id=?4,
                raw_transcript=?5,segments_json=?6,raw_asr_json=?7,asr_alternatives_json=?8,updated_at=?10
                WHERE id=?1 AND attempts=?9 AND status IN ('transcribing','cleaning')
                AND lease_expires_at>?10 AND chat_id=?11",
                turso::params![job.id,transcript.provider.as_str(),transcript.model.as_str(),transcript.request_id.as_deref(),
                    transcript.text.as_str(),pg_typed_json_text(&transcript.segments)?,
                    serde_json::to_string(&transcript.raw_json)?,pg_typed_json_text(alternatives)?,
                    i64::from(job.attempts),now,job.chat_id]).await?==1)
        })
    }
    async fn begin_voice_file(&self, job: &VoiceJob) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        ensure!(
            self.file_delivery_v3,
            "native document receipt schema not qualified"
        );
        write_tx!(self, |tx, instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET full_text_delivery_state='sending',lease_expires_at=?5,updated_at=?6 WHERE id=?1 AND chat_id=?2 AND message_id=?3 AND attempts=?4 AND status='delivering' AND progress_message_id>0 AND lease_expires_at>?6 AND full_text_delivery_state IS NULL AND full_text_message_id IS NULL AND full_text_file_id IS NULL",turso::params![job.id,job.chat_id,i64::from(job.message_id),i64::from(job.attempts),after(instant,VOICE_TRANSCRIPTION_LEASE.seconds())?,now]).await?==1)
        })
    }
    async fn resolve_voice_file(
        &self,
        job: &VoiceJob,
        outcome: VoiceFileOutcome<'_>,
    ) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        ensure!(
            self.file_delivery_v3,
            "native document receipt schema not qualified"
        );
        let (state, id, file) = outcome.fields()?;
        write_tx!(self, |tx, _instant, now| {
            Ok(tx.execute("UPDATE voice_transcription_jobs SET full_text_delivery_state=?5,full_text_message_id=?6,full_text_file_id=?7,updated_at=?8 WHERE id=?1 AND chat_id=?2 AND message_id=?3 AND attempts=?4 AND status='delivering' AND lease_expires_at>?8 AND full_text_delivery_state='sending'",turso::params![job.id,job.chat_id,i64::from(job.message_id),i64::from(job.attempts),state,id.map(i64::from),file,now]).await?==1)
        })
    }
    async fn save_voice_result(
        &self,
        job: &VoiceJob,
        result: &CleanupResult,
        final_html: &str,
        full_text_file_id: Option<&str>,
    ) -> Result<bool> {
        self.ensure_chat(job.chat_id)?;
        write_tx!(self, |tx, _instant, now| {
            if self.file_delivery_v3 {
                let mut rows=tx.query("SELECT full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE id=?1 AND chat_id=?2 AND attempts=?3 AND status='delivering'",turso::params![job.id,job.chat_id,i64::from(job.attempts)]).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let state = row.get::<Option<String>>(0)?;
                let id = row.get::<Option<i64>>(1)?;
                let file = row.get::<Option<String>>(2)?;
                if !(match full_text_file_id {
                    None => state.is_none(),
                    Some(file_id) => {
                        state.as_deref() == Some("confirmed")
                            && id.is_some_and(|id| id > 0)
                            && file.as_deref() == Some(file_id)
                    }
                }) {
                    return Ok(false);
                };
            } else {
                ensure!(
                    full_text_file_id.is_none(),
                    "native v2 cannot finalize file delivery"
                );
            }
            Ok(tx.execute("UPDATE voice_transcription_jobs SET status='sent',cleanup_provider=?2,cleanup_model=?3,
                cleaned_text=?4,render_mode=?5,chapters_json=?6,final_html=?7,full_text_file_id=?8,
                processing_started_at=NULL,lease_expires_at=NULL,updated_at=?10
                WHERE id=?1 AND attempts=?9 AND status='delivering' AND lease_expires_at>?10 AND chat_id=?11",
                turso::params![job.id,result.provider.as_str(),result.model.as_str(),result.transcript.text.as_str(),
                    result.transcript.mode.as_str(),pg_typed_json_text(&result.transcript.chapters)?,
                    final_html,full_text_file_id,i64::from(job.attempts),now,job.chat_id]).await?==1)
        })
    }
}

#[cfg(test)]
mod precision_fixture;
