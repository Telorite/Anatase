//! Stream-B operational storage vertical: durable inbox ingest
//! with linked outbox + moderation trail, claim/lease/ack.
//!
//! Scope boundary: this module owns the *runtime* Turso adapter
//! only. Migration CLI (stream A) and search/MCP (stream C) are
//! separate; they consume the contract documented here:
//! - `OpsStore` trait: ingest (atomic inbox+outbox+trail),
//!   claim_next (lease with fencing generation), ack (CAS on
//!   owner+gen+unexpired lease), trail read, stats.
//! - Time is always caller-injected (`now_ms`); the store never
//!   reads the wall clock, so lease expiry is deterministic in
//!   tests and honest in production (caller supplies `now`).
//! - Delivery is at-least-once: a crash after handler effects
//!   but before ack reclaims the lease for another worker,
//!   which may repeat the effect. Exactly-once is NOT claimed.
//! - Engine identity: this build pins registry
//!   `turso =0.9.0-pre.10` (same pin as teloxide-storage at the
//!   Anatase teloxide rev). The separately tested fork
//!   `0.9.0-pre.8 @8e0e396` is a different identity and is NOT
//!   used or mixed here; see docs/TURSO_STREAM_B_HANDOFF.md.
//! - WAL mode only in this slice; MVCC open is an explicit
//!   `Unsupported`. PostgreSQL remains the default runtime
//!   backend (see `OpsBackend`); selecting it here returns
//!   `Unsupported` for the ops vertical — existing PG paths in
//!   `db::telegram` etc. are untouched.
//! - Single-process assumption: at most one live store per DB
//!   file (in-process gate + `experimental_multiprocess_wal(false)`).
//!   Concurrent processes on one file are unsupported and
//!   untested; sequential cross-process use
//!   (open -> operate -> exit -> reopen) is the supported
//!   restart pattern. `event_key` is the sole dedup identity:
//!   reuse with a different payload/chat is dropped as
//!   duplicate by design.

use std::{path::Path, sync::Arc, time::Duration};

use tokio::sync::Mutex;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ATTEMPTS: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpsCapabilities {
    pub atomic_multi_write: bool,
    pub leases: bool,
    pub cas: bool,
    pub mvcc: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpsError {
    Unsupported(&'static str),
    InvalidInput(String),
    NotFound(String),
    StaleLease,
    Backend(String),
}

impl std::fmt::Display for OpsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpsError::Unsupported(what) => write!(f, "unsupported: {what}"),
            OpsError::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            OpsError::NotFound(msg) => write!(f, "not found: {msg}"),
            OpsError::StaleLease => write!(f, "stale lease: ownership lost or expired"),
            OpsError::Backend(msg) => write!(f, "backend error: {msg}"),
        }
    }
}

impl std::error::Error for OpsError {}

type OpsResult<T> = Result<T, OpsError>;

fn backend_err<E: std::fmt::Display>(err: E) -> OpsError {
    // Engine error strings are opaque diagnostics: they must not
    // be logged together with payloads, and callers must not
    // string-match them for control flow (typed TxFail below).
    OpsError::Backend(err.to_string())
}

/// Typed in-transaction failure channel: domain outcomes
/// (stale lease, missing row) are values, never sentinel strings
/// smuggled through turso::Error Display.
enum TxFail {
    Turso(turso::Error),
    StaleLease,
    NotFound(String),
}

impl From<turso::Error> for TxFail {
    fn from(e: turso::Error) -> Self {
        TxFail::Turso(e)
    }
}

fn is_conflict(err: &turso::Error) -> bool {
    matches!(err, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
        || err.to_string().contains("Write-write conflict")
        || err.to_string().contains("database is locked")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxSpec {
    pub kind: String,
    pub payload: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxEvent {
    pub event_key: String,
    pub chat_id: i64,
    pub message_id: i64,
    pub payload: Option<String>,
    pub received_at_ms: i64,
    pub actor: String,
    pub outbox: Vec<OutboxSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestOutcome {
    pub event_key: String,
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub outbox_id: i64,
    pub event_key: String,
    pub kind: String,
    pub payload: Option<String>,
    pub owner: String,
    pub generation: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckOutcome {
    Applied,
    AlreadyDone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrailRow {
    pub id: i64,
    pub event_key: String,
    pub actor: String,
    pub action: String,
    pub detail: Option<String>,
    pub at_ms: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpsStats {
    pub inbox_total: i64,
    pub outbox_pending: i64,
    pub outbox_leased: i64,
    pub outbox_done: i64,
    pub trail_total: i64,
}

/// Runtime ops-store contract for streams A (migration) and C
/// (search/MCP) to program against. Implementations must keep
/// `ingest` atomic (all-or-nothing across inbox, outbox, trail)
/// and must reject stale acks instead of applying them.
/// `event_key` is the sole ingest identity: duplicate delivery
/// under the same key is dropped as a duplicate even if the
/// payload differs (first wins). AFIT trait: not object-safe;
/// consumers program generically over the concrete store.
pub trait OpsStore {
    fn capabilities(&self) -> OpsCapabilities;
    fn ingest(
        &self,
        event: InboxEvent,
    ) -> impl std::future::Future<Output = OpsResult<IngestOutcome>> + Send;
    fn claim_next(
        &self,
        worker: &str,
        ttl_ms: i64,
        now_ms: i64,
    ) -> impl std::future::Future<Output = OpsResult<Option<Lease>>> + Send;
    fn ack(
        &self,
        lease: &Lease,
        now_ms: i64,
    ) -> impl std::future::Future<Output = OpsResult<AckOutcome>> + Send;
    fn trail(
        &self,
        event_key: &str,
    ) -> impl std::future::Future<Output = OpsResult<Vec<TrailRow>>> + Send;
    fn stats(&self) -> impl std::future::Future<Output = OpsResult<OpsStats>> + Send;
}

/// Backend selection. PostgreSQL is and remains the default
/// runtime backend of the bot; Turso is opt-in for this slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpsBackend {
    PostgresDefault,
    Turso,
}

pub fn ops_backend_from_value(value: Option<&str>) -> OpsResult<OpsBackend> {
    match value {
        None | Some("postgres") => Ok(OpsBackend::PostgresDefault),
        Some("turso") => Ok(OpsBackend::Turso),
        Some(other) => Err(OpsError::InvalidInput(format!(
            "unknown ANATASE_OPS_BACKEND={other} (expected postgres|turso)"
        ))),
    }
}

pub fn ops_backend_from_env() -> OpsResult<OpsBackend> {
    ops_backend_from_value(std::env::var("ANATASE_OPS_BACKEND").ok().as_deref())
}

pub struct TursoOpsStore {
    db: turso::Database,
    gate: Mutex<()>,
}

impl TursoOpsStore {
    pub async fn open(path: &Path) -> OpsResult<Arc<Self>> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let _ = std::fs::create_dir_all(parent);
        }
        let db = turso::Builder::new_local(path.to_string_lossy().as_ref())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .map_err(backend_err)?;
        let store = Arc::new(Self {
            db,
            gate: Mutex::new(()),
        });
        store.init_schema().await?;
        Ok(store)
    }

    /// MVCC is deliberately not exposed in this slice.
    pub async fn open_mvcc(_path: &Path) -> OpsResult<Arc<Self>> {
        Err(OpsError::Unsupported(
            "turso MVCC mode is not part of the stream-B ops vertical (WAL only)",
        ))
    }

    fn connect(&self) -> OpsResult<turso::Connection> {
        let conn = self.db.connect().map_err(backend_err)?;
        conn.busy_timeout(BUSY_TIMEOUT).map_err(backend_err)?;
        Ok(conn)
    }

    async fn init_schema(&self) -> OpsResult<()> {
        let conn = self.connect()?;
        let mut rows = conn
            .query("PRAGMA journal_mode = WAL", ())
            .await
            .map_err(backend_err)?;
        let mode = rows
            .next()
            .await
            .map_err(backend_err)?
            .ok_or_else(|| backend_err("Turso did not report journal mode"))?
            .get::<String>(0)
            .map_err(backend_err)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(backend_err(
                "Turso operational prototype requires WAL journal mode",
            ));
        }
        drop(rows);
        for ddl in [
            "CREATE TABLE IF NOT EXISTS ops_inbox (
                 event_key TEXT PRIMARY KEY,
                 chat_id INTEGER NOT NULL,
                 message_id INTEGER NOT NULL,
                 payload TEXT,
                 received_at_ms INTEGER NOT NULL
             )",
            "CREATE TABLE IF NOT EXISTS ops_outbox (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 event_key TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 payload TEXT,
                 state TEXT NOT NULL,
                 lease_owner TEXT,
                 lease_gen INTEGER NOT NULL DEFAULT 0,
                 lease_expires_at_ms INTEGER,
                 attempts INTEGER NOT NULL DEFAULT 0,
                 created_at_ms INTEGER NOT NULL,
                 done_at_ms INTEGER,
                 UNIQUE (event_key, kind)
             )",
            "CREATE TABLE IF NOT EXISTS ops_trail (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 event_key TEXT NOT NULL,
                 actor TEXT NOT NULL,
                 action TEXT NOT NULL,
                 detail TEXT,
                 at_ms INTEGER NOT NULL
             )",
            "CREATE INDEX IF NOT EXISTS ops_outbox_claim_idx \
             ON ops_outbox (state, lease_expires_at_ms, id)",
            "CREATE INDEX IF NOT EXISTS ops_trail_event_idx ON ops_trail (event_key, id)",
        ] {
            conn.execute(ddl, ()).await.map_err(backend_err)?;
        }
        Ok(())
    }

    /// Runs `f` in one BEGIN IMMEDIATE transaction behind the
    /// in-process writer gate, retrying the whole tx on
    /// busy/conflict (the proven teloxide-storage pattern).
    /// A failed op inside the tx rolls everything back.
    async fn with_tx<F, Fut, T>(&self, f: F) -> OpsResult<T>
    where
        F: Fn(turso::Connection) -> Fut,
        Fut: std::future::Future<Output = Result<T, TxFail>>,
    {
        let _guard = self.gate.lock().await;
        let mut last_err = backend_err("conflict retries exhausted");
        for attempt in 0..MAX_ATTEMPTS {
            let conn = self.connect()?;
            if let Err(e) = conn.execute("BEGIN IMMEDIATE", ()).await {
                if is_conflict(&e) && attempt + 1 < MAX_ATTEMPTS {
                    last_err = backend_err(e);
                    tokio::time::sleep(Duration::from_millis(1 << attempt.min(4))).await;
                    continue;
                }
                return Err(backend_err(e));
            }
            match f(conn.clone()).await {
                Ok(value) => match conn.execute("COMMIT", ()).await {
                    Ok(_) => return Ok(value),
                    Err(e) if is_conflict(&e) && attempt + 1 < MAX_ATTEMPTS => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        last_err = backend_err(e);
                        tokio::time::sleep(Duration::from_millis(1 << attempt.min(4))).await;
                        continue;
                    }
                    Err(e) => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                        return Err(backend_err(e));
                    }
                },
                Err(TxFail::StaleLease) => {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    return Err(OpsError::StaleLease);
                }
                Err(TxFail::NotFound(msg)) => {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    return Err(OpsError::NotFound(msg));
                }
                Err(TxFail::Turso(e)) => {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    if is_conflict(&e) && attempt + 1 < MAX_ATTEMPTS {
                        last_err = backend_err(e);
                        tokio::time::sleep(Duration::from_millis(1 << attempt.min(4))).await;
                        continue;
                    }
                    return Err(backend_err(e));
                }
            }
        }
        Err(last_err)
    }

    async fn with_conn<F, Fut, T>(&self, f: F) -> OpsResult<T>
    where
        F: Fn(turso::Connection) -> Fut,
        Fut: std::future::Future<Output = Result<T, turso::Error>>,
    {
        let _guard = self.gate.lock().await;
        let conn = self.connect()?;
        f(conn).await.map_err(backend_err)
    }
}

impl OpsStore for TursoOpsStore {
    fn capabilities(&self) -> OpsCapabilities {
        OpsCapabilities {
            atomic_multi_write: true,
            leases: true,
            cas: true,
            mvcc: false,
        }
    }

    async fn ingest(&self, event: InboxEvent) -> OpsResult<IngestOutcome> {
        if event.event_key.is_empty() {
            return Err(OpsError::InvalidInput(
                "event_key must not be empty".to_string(),
            ));
        }
        if event.actor.is_empty() {
            return Err(OpsError::InvalidInput(
                "actor must not be empty".to_string(),
            ));
        }
        {
            let mut seen = std::collections::HashSet::new();
            for spec in &event.outbox {
                if spec.kind.is_empty() {
                    return Err(OpsError::InvalidInput(
                        "outbox kind must not be empty".to_string(),
                    ));
                }
                if !seen.insert(spec.kind.as_str()) {
                    return Err(OpsError::InvalidInput(format!(
                        "duplicate outbox kind in one ingest: {}",
                        spec.kind
                    )));
                }
            }
        }
        self.with_tx(|conn| {
            let event = event.clone();
            async move {
                let mut rows = conn
                    .query(
                        "INSERT INTO ops_inbox (event_key, chat_id, message_id, payload, \
                         received_at_ms) VALUES (?, ?, ?, ?, ?) \
                         ON CONFLICT (event_key) DO NOTHING RETURNING event_key",
                        (
                            event.event_key.as_str(),
                            event.chat_id,
                            event.message_id,
                            event.payload.as_deref(),
                            event.received_at_ms,
                        ),
                    )
                    .await?;
                let inserted = rows.next().await?;
                drop(rows);
                if inserted.is_none() {
                    // Duplicate delivery: effect already applied by the
                    // first ingest; write nothing new (idempotent).
                    return Ok(IngestOutcome {
                        event_key: event.event_key.clone(),
                        duplicate: true,
                    });
                }
                for spec in &event.outbox {
                    conn.execute(
                        "INSERT INTO ops_outbox (event_key, kind, payload, state, created_at_ms) \
                         VALUES (?, ?, ?, 'pending', ?)",
                        (
                            event.event_key.as_str(),
                            spec.kind.as_str(),
                            spec.payload.as_deref(),
                            event.received_at_ms,
                        ),
                    )
                    .await?;
                }
                conn.execute(
                    "INSERT INTO ops_trail (event_key, actor, action, detail, at_ms) \
                     VALUES (?, ?, 'ingested', ?, ?)",
                    (
                        event.event_key.as_str(),
                        event.actor.as_str(),
                        Some(format!("chat={}", event.chat_id)),
                        event.received_at_ms,
                    ),
                )
                .await?;
                Ok(IngestOutcome {
                    event_key: event.event_key.clone(),
                    duplicate: false,
                })
            }
        })
        .await
    }

    async fn claim_next(&self, worker: &str, ttl_ms: i64, now_ms: i64) -> OpsResult<Option<Lease>> {
        if worker.is_empty() {
            return Err(OpsError::InvalidInput(
                "worker must not be empty".to_string(),
            ));
        }
        if ttl_ms <= 0 {
            return Err(OpsError::InvalidInput(
                "ttl_ms must be positive".to_string(),
            ));
        }
        let worker = worker.to_string();
        let expires = now_ms + ttl_ms;
        self.with_tx(|conn| {
            let worker = worker.clone();
            async move {
                let mut rows = conn
                    .query(
                        "SELECT id, event_key, kind, payload, lease_gen FROM ops_outbox \
                         WHERE state = 'pending' \
                            OR (state = 'leased' AND lease_expires_at_ms <= ?) \
                         ORDER BY id LIMIT 1",
                        (now_ms,),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let id: i64 = row.get(0)?;
                let event_key: String = row.get(1)?;
                let kind: String = row.get(2)?;
                let payload: Option<String> = match row.get_value(3)? {
                    turso::Value::Text(s) => Some(s),
                    turso::Value::Null => None,
                    _ => {
                        return Err(TxFail::Turso(turso::Error::ConversionFailure(
                            "unexpected payload value type".to_string(),
                        )));
                    }
                };
                let lease_gen: i64 = row.get(4)?;
                drop(rows);
                let new_gen = lease_gen + 1;
                let changed = conn
                    .execute(
                        "UPDATE ops_outbox SET state = 'leased', lease_owner = ?, \
                         lease_gen = ?, lease_expires_at_ms = ?, \
                         attempts = attempts + 1 \
                         WHERE id = ? AND lease_gen = ? \
                           AND (state = 'pending' \
                                OR (state = 'leased' AND lease_expires_at_ms <= ?))",
                        (worker.as_str(), new_gen, expires, id, lease_gen, now_ms),
                    )
                    .await?;
                if changed != 1 {
                    // Lost the CAS race inside the tx (another writer
                    // reclaimed between SELECT and UPDATE): report no
                    // lease; caller may retry claim_next.
                    return Ok(None);
                }
                conn.execute(
                    "INSERT INTO ops_trail (event_key, actor, action, detail, at_ms) \
                     VALUES (?, ?, 'claimed', ?, ?)",
                    (
                        event_key.as_str(),
                        worker.as_str(),
                        Some(format!("outbox={id} gen={new_gen}")),
                        now_ms,
                    ),
                )
                .await?;
                Ok(Some(Lease {
                    outbox_id: id,
                    event_key,
                    kind,
                    payload,
                    owner: worker,
                    generation: new_gen,
                    expires_at_ms: expires,
                }))
            }
        })
        .await
    }

    async fn ack(&self, lease: &Lease, now_ms: i64) -> OpsResult<AckOutcome> {
        let lease = lease.clone();
        self.with_tx(|conn| {
            let lease = lease.clone();
            async move {
                let mut rows = conn
                    .query(
                        "SELECT event_key, state, lease_owner, lease_gen, lease_expires_at_ms \
                         FROM ops_outbox WHERE id = ?",
                        (lease.outbox_id,),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    // A nonexistent row is NOT an idempotent success:
                    // AlreadyDone is reserved for this lease's own
                    // completed ack (state='done' branch below).
                    return Err(TxFail::NotFound(format!(
                        "outbox id {} not found",
                        lease.outbox_id
                    )));
                };
                let db_event_key: String = row.get(0)?;
                let state: String = row.get(1)?;
                let owner: Option<String> = match row.get_value(2)? {
                    turso::Value::Text(s) => Some(s),
                    turso::Value::Null => None,
                    _ => {
                        return Err(TxFail::Turso(turso::Error::ConversionFailure(
                            "unexpected lease_owner value type".to_string(),
                        )));
                    }
                };
                let lease_gen: i64 = row.get(3)?;
                let expires: Option<i64> = match row.get_value(4)? {
                    turso::Value::Integer(v) => Some(v),
                    turso::Value::Null => None,
                    _ => {
                        return Err(TxFail::Turso(turso::Error::ConversionFailure(
                            "unexpected lease_expires_at_ms value type".to_string(),
                        )));
                    }
                };
                drop(rows);
                if state == "done" {
                    if owner.as_deref() == Some(lease.owner.as_str())
                        && lease_gen == lease.generation
                    {
                        return Ok(AckOutcome::AlreadyDone);
                    }
                    return Err(TxFail::StaleLease);
                }
                let live = expires.is_some_and(|e| now_ms < e);
                if state != "leased"
                    || owner.as_deref() != Some(lease.owner.as_str())
                    || lease_gen != lease.generation
                    || !live
                {
                    return Err(TxFail::StaleLease);
                }
                let changed = conn
                    .execute(
                        "UPDATE ops_outbox SET state = 'done', done_at_ms = ? \
                         WHERE id = ? AND state = 'leased' AND lease_owner = ? \
                           AND lease_gen = ? AND lease_expires_at_ms > ?",
                        (
                            now_ms,
                            lease.outbox_id,
                            lease.owner.as_str(),
                            lease.generation,
                            now_ms,
                        ),
                    )
                    .await?;
                if changed != 1 {
                    return Err(TxFail::StaleLease);
                }
                conn.execute(
                    "INSERT INTO ops_trail (event_key, actor, action, detail, at_ms) \
                     VALUES (?, ?, 'acked', ?, ?)",
                    (
                        db_event_key.as_str(),
                        lease.owner.as_str(),
                        Some(format!(
                            "outbox={} gen={}",
                            lease.outbox_id, lease.generation
                        )),
                        now_ms,
                    ),
                )
                .await?;
                Ok(AckOutcome::Applied)
            }
        })
        .await
    }

    async fn trail(&self, event_key: &str) -> OpsResult<Vec<TrailRow>> {
        let event_key = event_key.to_string();
        self.with_conn(|conn| {
            let event_key = event_key.clone();
            async move {
                let mut rows = conn
                    .query(
                        "SELECT id, event_key, actor, action, detail, at_ms FROM ops_trail \
                     WHERE event_key = ? ORDER BY id",
                        (event_key.as_str(),),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    let detail = match row.get_value(4)? {
                        turso::Value::Text(s) => Some(s),
                        turso::Value::Null => None,
                        _ => None,
                    };
                    out.push(TrailRow {
                        id: row.get(0)?,
                        event_key: row.get(1)?,
                        actor: row.get(2)?,
                        action: row.get(3)?,
                        detail,
                        at_ms: row.get(5)?,
                    });
                }
                Ok(out)
            }
        })
        .await
    }

    async fn stats(&self) -> OpsResult<OpsStats> {
        self.with_conn(|conn| async move {
            let count = |sql: &'static str| {
                let conn = conn.clone();
                async move {
                    let mut rows = conn.query(sql, ()).await?;
                    let row = rows.next().await?;
                    let value = row.map(|r| r.get::<i64>(0)).transpose()?.unwrap_or(0);
                    drop(rows);
                    Ok::<i64, turso::Error>(value)
                }
            };
            Ok(OpsStats {
                inbox_total: count("SELECT COUNT(*) FROM ops_inbox").await?,
                outbox_pending: count("SELECT COUNT(*) FROM ops_outbox WHERE state = 'pending'")
                    .await?,
                outbox_leased: count("SELECT COUNT(*) FROM ops_outbox WHERE state = 'leased'")
                    .await?,
                outbox_done: count("SELECT COUNT(*) FROM ops_outbox WHERE state = 'done'").await?,
                trail_total: count("SELECT COUNT(*) FROM ops_trail").await?,
            })
        })
        .await
    }
}
