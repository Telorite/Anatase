//! Staged private memory. A caller must bind the already verified
//! conversation scope; no public MCP access or production backend switch.
use super::{ConversationScope, ConversationTurn, bound_turns, prepare_turn};
use crate::{
    db::{
        turso_native::norm_ddl,
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::ask::profile::AgentProfile,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Days, Utc};
use std::{collections::HashSet, path::Path, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use turso::{Connection, transaction::TransactionBehavior};

// Exact writable target domain for 20261108120000_ask_conversation_memory.sql.
// Storage uses canonical UTC; the repository supplies explicit timestamps.
pub const MEMORY_DDL:&str="CREATE TABLE ask_conversation_memory (
 instance_id TEXT NOT NULL CHECK(length(trim(instance_id))>0),
 profile_key TEXT NOT NULL CHECK(length(trim(profile_key))>0),
 chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer' AND chat_id<>0),
 thread_root_message_id INTEGER NOT NULL CHECK(typeof(thread_root_message_id)='integer' AND thread_root_message_id BETWEEN 0 AND 2147483647),
 participant_user_id INTEGER NOT NULL CHECK(typeof(participant_user_id)='integer' AND participant_user_id>0),
 command_message_id INTEGER NOT NULL CHECK(typeof(command_message_id)='integer' AND command_message_id BETWEEN 1 AND 2147483647),
 reply_to_message_id INTEGER CHECK(reply_to_message_id IS NULL OR (typeof(reply_to_message_id)='integer' AND reply_to_message_id BETWEEN -2147483648 AND 2147483647)),
 user_text TEXT NOT NULL CHECK(length(user_text)>0),assistant_text TEXT NOT NULL CHECK(length(assistant_text)>0),
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids) AND json_type(source_message_ids)='array'),
 source_urls TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_urls) AND json_type(source_urls)='array'),
 created_at TEXT NOT NULL, expires_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id)
)";
pub const EPOCH_DDL:&str="CREATE TABLE ask_conversation_memory_epochs (
 instance_id TEXT NOT NULL, profile_key TEXT NOT NULL, chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer'),
 thread_root_message_id INTEGER NOT NULL CHECK(typeof(thread_root_message_id)='integer' AND thread_root_message_id BETWEEN -2147483648 AND 2147483647),
 participant_user_id INTEGER NOT NULL CHECK(typeof(participant_user_id)='integer'), epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(epoch)='integer' AND epoch>=0),
 updated_at TEXT NOT NULL, PRIMARY KEY(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id)
)";
pub const MEMORY_INDEXES: &[&str] = &[
    "CREATE INDEX ask_conversation_memory_recent_idx ON ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,created_at DESC,command_message_id DESC)",
    "CREATE INDEX ask_conversation_memory_expiry_idx ON ask_conversation_memory(expires_at)",
    "CREATE INDEX ask_conversation_memory_epochs_updated_idx ON ask_conversation_memory_epochs(updated_at)",
];

pub struct TursoConversationMemory {
    db: turso::Database,
    scope: ConversationScope,
    gate: Mutex<()>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

macro_rules! scope_params {
 ($s:expr $(,$arg:expr)*) => {turso::params![$s.instance_id.as_str(),$s.profile_key.as_str(),$s.chat_id,
 i64::from($s.thread_root_message_id),$s.participant_user_id $(,$arg)*]}
}
macro_rules! write_tx {
 ($repo:expr, |$tx:ident| $body:block) => {{
 let _guard=$repo.gate.lock().await;
 let mut conn=$repo.connect()?;
 let $tx=conn.transaction_with_behavior(TransactionBehavior::Immediate).await?;
 let result:Result<_>=(async $body).await;
 match result {Ok(value)=>{$tx.commit().await?;Ok(value)},Err(error)=>{
 if let Err(rollback)=$tx.rollback().await{return Err(error.context(format!("memory rollback failed: {rollback}")));}
 Err(error)}} }};
}

impl TursoConversationMemory {
    pub async fn open_with_clock(
        path: &Path,
        scope: ConversationScope,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(path.is_file(), "native memory must be prepared offline");
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 memory path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, scope, clock).await
    }
    pub async fn from_database(
        db: turso::Database,
        scope: ConversationScope,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            !scope.instance_id.trim_matches(' ').is_empty()
                && !scope.profile_key.trim_matches(' ').is_empty()
                && scope.chat_id != 0
                && scope.participant_user_id > 0
                && scope.thread_root_message_id >= 0
                && scope.memory_epoch >= 0,
            "invalid memory scope"
        );
        let repo = Self {
            db,
            scope,
            gate: Mutex::new(()),
            clock: Arc::new(clock),
        };
        let conn = repo.connect()?;
        require_layout(&conn).await?;
        require_timestamps(&conn).await?;
        Ok(repo)
    }
    fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(conn)
    }
    fn now(&self) -> Result<DateTime<Utc>> {
        memory_clock((self.clock)())
    }
    fn ensure_scope(&self, s: &ConversationScope) -> Result<()> {
        let b = &self.scope;
        ensure!(
            s.instance_id == b.instance_id
                && s.profile_key == b.profile_key
                && s.chat_id == b.chat_id
                && s.thread_root_message_id == b.thread_root_message_id
                && s.participant_user_id == b.participant_user_id
                && s.memory_epoch >= 0,
            "memory operation outside bound private scope"
        );
        Ok(())
    }
    pub async fn capture_epoch(&self, s: &ConversationScope) -> Result<i64> {
        self.ensure_scope(s)?;
        epoch(&self.connect()?, s).await
    }
    pub async fn load_recent(
        &self,
        s: &ConversationScope,
        exclude: i32,
        profile: &AgentProfile,
        allowed: Option<&HashSet<i32>>,
    ) -> Result<Vec<ConversationTurn>> {
        self.ensure_scope(s)?;
        ensure!(
            profile.key == s.profile_key,
            "private memory profile mismatch"
        );
        if !profile.memory.enabled {
            return Ok(Vec::new());
        }
        let allowed = allowed.map(serde_json::to_string).transpose()?;
        let conn = self.connect()?;
        let mut rows=conn.query("SELECT command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls
    FROM (SELECT command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at
    FROM ask_conversation_memory WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4
    AND participant_user_id=?5 AND command_message_id<>?6 AND (?7 IS NULL OR command_message_id IN (SELECT value FROM json_each(?7)))
    AND expires_at>?8 ORDER BY created_at DESC,command_message_id DESC LIMIT ?9) recent ORDER BY created_at ASC,command_message_id ASC",
    scope_params!(s,i64::from(exclude),allowed,canonical_timestamp(self.now()?),i64::try_from(profile.memory.max_turns).unwrap_or(i64::MAX))).await?;
        let mut turns = Vec::new();
        while let Some(row) = rows.next().await? {
            turns.push(ConversationTurn {
                request_message_id: i32::try_from(row.get::<i64>(0)?)?,
                reply_to_message_id: row.get::<Option<i64>>(1)?.map(i32::try_from).transpose()?,
                user_text: row.get(2)?,
                assistant_text: row.get(3)?,
                source_message_ids: serde_json::from_str(&row.get::<String>(4)?)?,
                source_urls: serde_json::from_str(&row.get::<String>(5)?)?,
            });
        }
        Ok(bound_turns(turns, profile.memory.max_context_chars))
    }
    pub async fn append_turn(
        &self,
        s: &ConversationScope,
        turn: &ConversationTurn,
        retention_days: u32,
        max_turns: usize,
    ) -> Result<bool> {
        self.ensure_scope(s)?;
        let b = prepare_turn(turn);
        write_tx!(self, |tx| {
            let instant = self.now()?;
            let now = canonical_timestamp(instant);
            let expires = canonical_timestamp(
                instant
                    .checked_add_days(Days::new(u64::from(retention_days)))
                    .context("memory retention outside clock range")?,
            );
            ensure!(
                parse_canonical_timestamp(&expires).is_some(),
                "unsupported expiry timestamp"
            );
            if epoch(&tx, s).await? != s.memory_epoch {
                return Ok(false);
            }
            let inserted=tx.execute("INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,
       command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at)
       VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)
       ON CONFLICT(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id)
       DO UPDATE SET reply_to_message_id=excluded.reply_to_message_id,user_text=excluded.user_text,assistant_text=excluded.assistant_text,
       source_message_ids=excluded.source_message_ids,source_urls=excluded.source_urls,created_at=excluded.created_at,expires_at=excluded.expires_at
       WHERE ask_conversation_memory.expires_at<=?12",
       scope_params!(s,i64::from(b.request_message_id),b.reply_to_message_id.map(i64::from),b.user_text,b.assistant_text,
        serde_json::to_string(&b.source_message_ids)?,serde_json::to_string(&b.source_urls)?,now,expires)).await?>0;
            tx.execute("DELETE FROM ask_conversation_memory WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4
        AND participant_user_id=?5 AND command_message_id IN (SELECT command_message_id FROM ask_conversation_memory WHERE instance_id=?1
        AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4 AND participant_user_id=?5
        ORDER BY created_at DESC,command_message_id DESC LIMIT -1 OFFSET ?6)",
        scope_params!(s,i64::try_from(max_turns).unwrap_or(i64::MAX))).await?;
            Ok(inserted)
        })
    }
    pub async fn forget_conversation(&self, s: &ConversationScope) -> Result<u64> {
        self.ensure_scope(s)?;
        write_tx!(self, |tx| {
            ensure!(tx.execute("INSERT INTO ask_conversation_memory_epochs(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at)
        VALUES(?1,?2,?3,?4,?5,1,?6) ON CONFLICT(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id)
        DO UPDATE SET epoch=ask_conversation_memory_epochs.epoch+1,updated_at=excluded.updated_at WHERE ask_conversation_memory_epochs.epoch<9223372036854775807",
        scope_params!(s,canonical_timestamp(self.now()?))).await?==1,"memory epoch exhausted");
            Ok(tx.execute("DELETE FROM ask_conversation_memory WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4 AND participant_user_id=?5",
        scope_params!(s)).await?)
        })
    }
    /// Scope-local housekeeping; a production global expiry scheduler must
    /// enumerate all private scopes rather than expose this store to other chats.
    pub async fn purge_expired(&self, s: &ConversationScope) -> Result<u64> {
        self.ensure_scope(s)?;
        write_tx!(self, |tx| {
            let instant = self.now()?;
            let cutoff = expiry_cutoff(instant)?;
            let turns=tx.execute("DELETE FROM ask_conversation_memory WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4 AND participant_user_id=?5 AND expires_at<=?6",scope_params!(s,canonical_timestamp(instant))).await?;
            let epochs=tx.execute("DELETE FROM ask_conversation_memory_epochs WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4 AND participant_user_id=?5 AND updated_at<?6",scope_params!(s,canonical_timestamp(cutoff))).await?;
            Ok(turns.saturating_add(epochs))
        })
    }
}

fn memory_clock(value: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let now = DateTime::from_timestamp_micros(value.timestamp_micros())
        .context("invalid memory clock")?;
    ensure!(
        parse_canonical_timestamp(&canonical_timestamp(now)).is_some(),
        "unsupported memory timestamp"
    );
    Ok(now)
}

fn expiry_cutoff(instant: DateTime<Utc>) -> Result<DateTime<Utc>> {
    instant
        .checked_sub_days(Days::new(7))
        .context("expiry clock underflow")
}

async fn require_timestamps(conn: &Connection) -> Result<()> {
    let mut rows=conn.query("SELECT created_at,expires_at FROM ask_conversation_memory UNION ALL SELECT updated_at,updated_at FROM ask_conversation_memory_epochs",()).await?;
    while let Some(row) = rows.next().await? {
        for i in [0, 1] {
            ensure!(
                parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                "invalid native memory timestamp"
            );
        }
    }
    Ok(())
}

// The caller supplies the already selected per-instance database and
// holds its immediate transaction. This is retention only; not a scoped
// conversation API or native runtime admission.
async fn purge_owner_expired_in_transaction(
    conn: &turso::transaction::Transaction<'_>,
    value: DateTime<Utc>,
) -> Result<u64> {
    require_layout(conn).await?;
    require_timestamps(conn).await?;
    let instant = memory_clock(value)?;
    let cutoff = expiry_cutoff(instant)?;
    let turns = conn
        .execute(
            "DELETE FROM ask_conversation_memory WHERE expires_at<=?1",
            (canonical_timestamp(instant),),
        )
        .await?;
    let epochs = conn
        .execute(
            "DELETE FROM ask_conversation_memory_epochs WHERE updated_at<?1",
            (canonical_timestamp(cutoff),),
        )
        .await?;
    Ok(turns.saturating_add(epochs))
}

/// Retention service for the already selected per-instance native database.
/// This is intentionally separate from conversation-scoped access. Creating
/// it validates schema and timestamps without reading conversation content
/// or deleting records; the startup owner must still qualify the database.
#[allow(dead_code)] // Not registered by ordinary startup yet.
pub(crate) struct NativeMemoryRetention {
    db: turso::Database,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

#[allow(dead_code)] // Explicit bound database only; never opens an arbitrary path.
impl NativeMemoryRetention {
    pub(crate) async fn from_database(
        db: turso::Database,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        let retention = Self {
            db,
            clock: Arc::new(clock),
        };
        let mut conn = retention.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        require_layout(&tx).await?;
        require_timestamps(&tx).await?;
        tx.rollback().await?;
        Ok(retention)
    }

    fn connect(&self) -> Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(conn)
    }

    pub(crate) async fn purge(&self) -> Result<u64> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        // Obtain the clock only after owning the write transaction.
        let deleted = purge_owner_expired_in_transaction(&tx, (self.clock)()).await?;
        tx.commit().await?;
        Ok(deleted)
    }
}

/// Same hourly schedule, health identity and graceful drain as PG. The
/// caller must bind the full native runtime independently before registration.
#[allow(dead_code)]
pub(crate) fn spawn_native_memory_expiry_worker(
    supervisor: &mut crate::features::jobs::worker::WorkerSupervisor,
    retention: Arc<NativeMemoryRetention>,
) {
    super::spawn_memory_expiry_worker_with(supervisor, move || {
        let retention = retention.clone();
        async move { retention.purge().await }
    });
}

async fn epoch(conn: &Connection, s: &ConversationScope) -> Result<i64> {
    let mut rows=conn.query("SELECT coalesce((SELECT epoch FROM ask_conversation_memory_epochs WHERE instance_id=?1 AND profile_key=?2 AND chat_id=?3 AND thread_root_message_id=?4 AND participant_user_id=?5),0)",scope_params!(s)).await?;
    let value = rows
        .next()
        .await?
        .context("missing memory epoch")?
        .get::<i64>(0)?;
    ensure!(
        value >= 0 && rows.next().await?.is_none(),
        "invalid native memory epoch"
    );
    Ok(value)
}

async fn require_layout(conn: &Connection) -> Result<()> {
    for (name, kind, ddl) in [
        ("ask_conversation_memory", "table", MEMORY_DDL),
        ("ask_conversation_memory_epochs", "table", EPOCH_DDL),
        (
            "ask_conversation_memory_recent_idx",
            "index",
            MEMORY_INDEXES[0],
        ),
        (
            "ask_conversation_memory_expiry_idx",
            "index",
            MEMORY_INDEXES[1],
        ),
        (
            "ask_conversation_memory_epochs_updated_idx",
            "index",
            MEMORY_INDEXES[2],
        ),
    ] {
        let mut rows = conn
            .query(
                "SELECT sql FROM sqlite_schema WHERE name=? AND type=?",
                (name, kind),
            )
            .await?;
        let actual = rows
            .next()
            .await?
            .context("missing native memory schema")?
            .get::<String>(0)?;
        ensure!(
            rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
            "incompatible native memory DDL"
        );
    }
    let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE tbl_name IN ('ask_conversation_memory','ask_conversation_memory_epochs') AND
 (type='trigger' OR (type='index' AND sql IS NOT NULL AND name NOT IN ('ask_conversation_memory_recent_idx','ask_conversation_memory_expiry_idx','ask_conversation_memory_epochs_updated_idx'))) LIMIT 1",()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected native memory schema object"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::profiles::{AgentBudgets, AgentMemoryConfig};
    fn scope() -> ConversationScope {
        ConversationScope {
            instance_id: "fixture".into(),
            profile_key: "fixture-profile".into(),
            chat_id: -700001,
            thread_root_message_id: 42,
            participant_user_id: 123,
            memory_epoch: 0,
        }
    }
    fn profile() -> AgentProfile {
        AgentProfile {
            key: "fixture-profile".into(),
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
                max_turns: 5,
                max_context_chars: 8000,
                ..Default::default()
            },
        }
    }
    fn turn(id: i32, text: &str) -> ConversationTurn {
        ConversationTurn {
            request_message_id: id,
            reply_to_message_id: Some(42),
            user_text: text.into(),
            assistant_text: "fixture answer".into(),
            source_message_ids: vec![11, 13],
            source_urls: vec!["https://example.invalid/fixture".into()],
        }
    }
    async fn db(path: &Path) -> Result<turso::Database> {
        let db = turso::Builder::new_local(path.to_str().context("test path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let conn = db.connect()?;
        for ddl in [MEMORY_DDL, EPOCH_DDL]
            .into_iter()
            .chain(MEMORY_INDEXES.iter().copied())
        {
            conn.execute(ddl, ()).await?;
        }
        Ok(db)
    }
    // Three deliberately distinct historical scopes in one synthetic
    // per-instance database, including old instance/profile tags.
    fn expiry_scopes() -> [ConversationScope; 3] {
        std::array::from_fn(|i| ConversationScope {
            instance_id: format!("fixture-instance-{i}"),
            profile_key: format!("fixture-profile-{i}"),
            chat_id: -700001 - i as i64,
            thread_root_message_id: 42 + i as i32,
            participant_user_id: 123 + i as i64,
            memory_epoch: 0,
        })
    }

    fn expiry_times(now: DateTime<Utc>, i: usize) -> Result<(DateTime<Utc>, DateTime<Utc>)> {
        let delta = chrono::TimeDelta::microseconds(i as i64 - 1);
        Ok((now + delta, expiry_cutoff(now)? + delta))
    }

    async fn seed_expiry(conn: &Connection, now: DateTime<Utc>) -> Result<()> {
        for (i, s) in expiry_scopes().iter().enumerate() {
            let (expires, updated) = expiry_times(now, i)?;
            conn.execute("INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at) VALUES(?1,?2,?3,?4,?5,?6,42,'fixture request','fixture answer','[11,13]','[]',?7,?8)",
                scope_params!(s,11_i64,canonical_timestamp(now-Days::new(1)),canonical_timestamp(expires))).await?;
            conn.execute("INSERT INTO ask_conversation_memory_epochs(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                scope_params!(s,7_i64,canonical_timestamp(updated))).await?;
        }
        Ok(())
    }

    // Synthetic complete-row equality including opaque JSON bytes and timestamps.
    async fn expiry_bags(conn: &Connection) -> Result<(Vec<String>, Vec<String>)> {
        let mut turns = Vec::new();
        let mut rows = conn.query("SELECT json_array(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at) FROM ask_conversation_memory ORDER BY instance_id", ()).await?;
        while let Some(row) = rows.next().await? {
            turns.push(row.get(0)?);
        }
        let mut epochs = Vec::new();
        let mut rows = conn.query("SELECT json_array(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at) FROM ask_conversation_memory_epochs ORDER BY instance_id", ()).await?;
        while let Some(row) = rows.next().await? {
            epochs.push(row.get(0)?);
        }
        Ok((turns, epochs))
    }

    // Existing isolated owner expiry kernel, through the same actual
    // supervisor registration as PostgreSQL. No selected app owner or
    // public route is enrolled.
    #[tokio::test]
    async fn isolated_owner_expiry_worker_uses_shared_registration() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let owner = db(&temp.path().join("expiry-worker.db")).await?;
        let now = DateTime::parse_from_rfc3339("2026-01-15T12:00:00.123456Z")?.with_timezone(&Utc);
        let conn = owner.connect()?;
        seed_expiry(&conn, now).await?;
        let before = expiry_bags(&conn).await?;
        let expected = (before.0[2..].to_vec(), before.1[1..].to_vec());
        let retention =
            Arc::new(NativeMemoryRetention::from_database(owner.clone(), move || now).await?);
        assert_eq!(expiry_bags(&conn).await?, before, "binding must not purge");
        let mut supervisor = crate::features::jobs::worker::WorkerSupervisor::new();
        spawn_native_memory_expiry_worker(&mut supervisor, retention.clone());
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if expiry_bags(&conn).await? == expected {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        supervisor.shutdown_and_drain().await;
        result??;
        assert_eq!(expiry_bags(&conn).await?, expected);
        assert_eq!(retention.purge().await?, 0, "repeat is idempotent");
        Ok(())
    }

    #[tokio::test]
    async fn isolated_owner_expiry_all_scopes_and_rollback_reopen() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("expiry.db");
        let now = DateTime::parse_from_rfc3339("2026-01-15T12:00:00.123456Z")?.with_timezone(&Utc);
        let owner = db(&path).await?;
        let foreign = db(&temp.path().join("foreign.db")).await?;
        let mut conn = owner.connect()?;
        let foreign_conn = foreign.connect()?;
        seed_expiry(&conn, now).await?;
        seed_expiry(&foreign_conn, now).await?;
        let before = expiry_bags(&conn).await?;
        assert_eq!((before.0.len(), before.1.len()), (3, 3));
        assert_eq!(expiry_bags(&foreign_conn).await?, before);
        let expected = (before.0[2..].to_vec(), before.1[1..].to_vec());
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert_eq!(purge_owner_expired_in_transaction(&tx, now).await?, 3);
        assert_eq!(expiry_bags(&tx).await?, expected);
        tx.rollback().await?;
        assert_eq!(expiry_bags(&conn).await?, before);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert_eq!(purge_owner_expired_in_transaction(&tx, now).await?, 3);
        tx.commit().await?;
        assert_eq!(expiry_bags(&conn).await?, expected);
        drop(conn);
        drop(owner);
        let reopened = turso::Builder::new_local(path.to_str().context("test path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let mut conn = reopened.connect()?;
        assert_eq!(expiry_bags(&conn).await?, expected);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert_eq!(purge_owner_expired_in_transaction(&tx, now).await?, 0);
        assert_eq!(
            purge_owner_expired_in_transaction(&tx, now + chrono::TimeDelta::microseconds(1))
                .await?,
            2
        );
        tx.commit().await?;
        assert_eq!(
            expiry_bags(&conn).await?,
            (Vec::new(), before.1[2..].to_vec())
        );
        assert_eq!(expiry_bags(&foreign_conn).await?, before);
        Ok(())
    }

    #[tokio::test]
    async fn isolated_owner_expiry_refuses_noncanonical_timestamp_before_dml() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let owner = db(&temp.path().join("expiry.db")).await?;
        let mut conn = owner.connect()?;
        let now = DateTime::parse_from_rfc3339("2026-01-15T12:00:00.123456Z")?.with_timezone(&Utc);
        seed_expiry(&conn, now).await?;
        conn.execute("UPDATE ask_conversation_memory_epochs SET updated_at='invalid' WHERE instance_id='fixture-instance-2'", ()).await?;
        let before = expiry_bags(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(purge_owner_expired_in_transaction(&tx, now).await.is_err());
        assert_eq!(expiry_bags(&tx).await?, before);
        tx.rollback().await?;
        assert_eq!(expiry_bags(&conn).await?, before);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_memory_fixture"]
    async fn postgres_turso_owner_expiry_exact_utc_boundary() -> Result<()> {
        use sqlx::Row;
        let dsn = std::env::var("TEST_ASK_MEMORY_DATABASE_URL")
            .context("missing isolated fixture DSN")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_memory_fixture",
            "not an isolated memory fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_memory_fixture",
            "wrong fixture database"
        );
        sqlx::raw_sql(include_str!(
            "../../../../migrations/20261108120000_ask_conversation_memory.sql"
        ))
        .execute(&pool)
        .await?;
        let mut pg = pool.begin().await?;
        sqlx::query("SET LOCAL TIME ZONE 'UTC'")
            .execute(&mut *pg)
            .await?;
        for count in [
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation_memory")
                .fetch_one(&mut *pg)
                .await?,
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation_memory_epochs")
                .fetch_one(&mut *pg)
                .await?,
        ] {
            ensure!(count == 0, "expiry oracle requires fresh empty fixture");
        }
        let now = sqlx::query_scalar::<_, DateTime<Utc>>("SELECT now()")
            .fetch_one(&mut *pg)
            .await?;
        let temp = tempfile::tempdir()?;
        let owner = db(&temp.path().join("expiry.db")).await?;
        let mut conn = owner.connect()?;
        seed_expiry(&conn, now).await?;
        let before = expiry_bags(&conn).await?;
        for (i, s) in expiry_scopes().iter().enumerate() {
            let (expires, updated) = expiry_times(now, i)?;
            sqlx::query("INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at) VALUES($1,$2,$3,$4,$5,11,42,'fixture request','fixture answer','[11,13]'::jsonb,'[]'::jsonb,$6,$7)")
                .bind(&s.instance_id).bind(&s.profile_key).bind(s.chat_id).bind(s.thread_root_message_id).bind(s.participant_user_id).bind(now-Days::new(1)).bind(expires).execute(&mut *pg).await?;
            sqlx::query("INSERT INTO ask_conversation_memory_epochs(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at) VALUES($1,$2,$3,$4,$5,7,$6)")
                .bind(&s.instance_id).bind(&s.profile_key).bind(s.chat_id).bind(s.thread_root_message_id).bind(s.participant_user_id).bind(updated).execute(&mut *pg).await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert_eq!(
            super::super::purge_expired_in_transaction(&mut pg).await?,
            3
        );
        assert_eq!(purge_owner_expired_in_transaction(&tx, now).await?, 3);
        let expected = (before.0[2..].to_vec(), before.1[1..].to_vec());
        assert_eq!(expiry_bags(&tx).await?, expected);
        let turns = sqlx::query("SELECT instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,expires_at FROM ask_conversation_memory ORDER BY instance_id").fetch_all(&mut *pg).await?;
        let epochs = sqlx::query("SELECT instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at FROM ask_conversation_memory_epochs ORDER BY instance_id").fetch_all(&mut *pg).await?;
        assert_eq!((turns.len(), epochs.len()), (1, 2));
        for (row, i, time, field, value) in [
            (&turns[0], 2, expiry_times(now, 2)?.0, "expires_at", 11_i64),
            (&epochs[0], 1, expiry_times(now, 1)?.1, "updated_at", 7_i64),
            (&epochs[1], 2, expiry_times(now, 2)?.1, "updated_at", 7_i64),
        ] {
            let s = &expiry_scopes()[i];
            assert_eq!(row.try_get::<String, _>(0)?, s.instance_id);
            assert_eq!(row.try_get::<String, _>(1)?, s.profile_key);
            assert_eq!(row.try_get::<i64, _>(2)?, s.chat_id);
            assert_eq!(row.try_get::<i32, _>(3)?, s.thread_root_message_id);
            assert_eq!(row.try_get::<i64, _>(4)?, s.participant_user_id);
            assert_eq!(
                if field == "expires_at" {
                    i64::from(row.try_get::<i32, _>(5)?)
                } else {
                    row.try_get::<i64, _>(5)?
                },
                value
            );
            assert_eq!(row.try_get::<DateTime<Utc>, _>(field)?, time);
        }
        pg.rollback().await?;
        tx.rollback().await?;
        assert_eq!(expiry_bags(&conn).await?, before);
        let retention = NativeMemoryRetention::from_database(owner, move || now).await?;
        assert_eq!(retention.purge().await?, 3);
        assert_eq!(expiry_bags(&conn).await?, expected);
        assert_eq!(retention.purge().await?, 0);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation_memory")
                .fetch_one(&pool)
                .await?,
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation_memory_epochs")
                .fetch_one(&pool)
                .await?,
            0
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_memory_fixture"]
    async fn postgres_turso_owner_expiry_dst_boundary() -> Result<()> {
        let dsn = std::env::var("TEST_ASK_MEMORY_DATABASE_URL")
            .context("missing isolated fixture DSN")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_memory_fixture",
            "not an isolated memory fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_memory_fixture",
            "wrong fixture database"
        );
        sqlx::raw_sql(include_str!(
            "../../../../migrations/20261108120000_ask_conversation_memory.sql"
        ))
        .execute(&pool)
        .await?;
        // Cross a real DST discontinuity using the same fixed-clock PG
        // deletion kernel as production. The old calendar-day predicate
        // must not be silently accepted by this oracle.
        let now = DateTime::parse_from_rfc3339("2026-03-30T12:00:00.123456Z")?.with_timezone(&Utc);
        let mut pg = pool.begin().await?;
        sqlx::query("SET LOCAL TIME ZONE 'Europe/Berlin'")
            .execute(&mut *pg)
            .await?;
        let old_cutoff =
            sqlx::query_scalar::<_, DateTime<Utc>>("SELECT $1::timestamptz - interval '7 days'")
                .bind(now)
                .fetch_one(&mut *pg)
                .await?;
        assert_eq!(
            old_cutoff - expiry_cutoff(now)?,
            chrono::TimeDelta::hours(1)
        );
        let temp = tempfile::tempdir()?;
        let owner = db(&temp.path().join("expiry-dst.db")).await?;
        let conn = owner.connect()?;
        seed_expiry(&conn, now).await?;
        let before = expiry_bags(&conn).await?;
        for (i, s) in expiry_scopes().iter().enumerate() {
            let (expires, updated) = expiry_times(now, i)?;
            sqlx::query("INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at) VALUES($1,$2,$3,$4,$5,11,42,'fixture request','fixture answer','[11,13]'::jsonb,'[]'::jsonb,$6,$7)")
                .bind(&s.instance_id).bind(&s.profile_key).bind(s.chat_id).bind(s.thread_root_message_id).bind(s.participant_user_id).bind(now-Days::new(1)).bind(expires).execute(&mut *pg).await?;
            sqlx::query("INSERT INTO ask_conversation_memory_epochs(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at) VALUES($1,$2,$3,$4,$5,7,$6)")
                .bind(&s.instance_id).bind(&s.profile_key).bind(s.chat_id).bind(s.thread_root_message_id).bind(s.participant_user_id).bind(updated).execute(&mut *pg).await?;
        }
        let retention = NativeMemoryRetention::from_database(owner, move || now).await?;
        assert_eq!(
            super::super::purge_expired_at_in_transaction(&mut pg, now).await?,
            3
        );
        assert_eq!(retention.purge().await?, 3);
        assert_eq!(
            expiry_bags(&conn).await?,
            (before.0[2..].to_vec(), before.1[1..].to_vec())
        );
        let turns = sqlx::query_scalar::<_, String>(
            "SELECT instance_id FROM ask_conversation_memory ORDER BY instance_id",
        )
        .fetch_all(&mut *pg)
        .await?;
        let epochs = sqlx::query_scalar::<_, String>(
            "SELECT instance_id FROM ask_conversation_memory_epochs ORDER BY instance_id",
        )
        .fetch_all(&mut *pg)
        .await?;
        assert_eq!(turns, ["fixture-instance-2"]);
        assert_eq!(epochs, ["fixture-instance-1", "fixture-instance-2"]);
        assert_eq!(
            super::super::purge_expired_at_in_transaction(&mut pg, now).await?,
            0
        );
        assert_eq!(retention.purge().await?, 0);
        pg.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    async fn embedded_private_memory_epoch_ancestry_and_expiry() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("memory.db");
        let now = Arc::new(std::sync::Mutex::new(Utc::now()));
        let clock = now.clone();
        let s = scope();
        let db = db(&path).await?;
        let repo = TursoConversationMemory::from_database(db.clone(), s.clone(), move || {
            *clock.lock().unwrap()
        })
        .await?;
        let other = ConversationScope {
            participant_user_id: 124,
            ..s.clone()
        };
        let other_repo =
            TursoConversationMemory::from_database(db, other.clone(), Utc::now).await?;
        assert!(
            other_repo
                .append_turn(&other, &turn(1, "private other"), 30, 3)
                .await?
        );
        assert!(
            repo.append_turn(&other, &turn(1, "denied"), 30, 3)
                .await
                .is_err()
        );
        for s2 in [
            ConversationScope {
                instance_id: "foreign".into(),
                ..s.clone()
            },
            ConversationScope {
                profile_key: "foreign".into(),
                ..s.clone()
            },
            ConversationScope {
                chat_id: -700002,
                ..s.clone()
            },
            ConversationScope {
                thread_root_message_id: 43,
                ..s.clone()
            },
        ] {
            assert!(repo.capture_epoch(&s2).await.is_err());
        }
        assert_eq!(repo.capture_epoch(&s).await?, 0);
        for id in 1..=4 {
            assert!(repo.append_turn(&s, &turn(id, "first"), 30, 3).await?);
        }
        assert!(!repo.append_turn(&s, &turn(4, "replacement"), 30, 3).await?);
        assert_eq!(
            repo.load_recent(&s, 9, &profile(), None).await?,
            [turn(2, "first"), turn(3, "first"), turn(4, "first")]
        );
        assert_eq!(
            repo.load_recent(&s, 3, &profile(), Some(&HashSet::from([1, 3, 4])))
                .await?,
            [turn(4, "first")]
        );
        assert!(
            repo.load_recent(&s, 9, &profile(), Some(&HashSet::new()))
                .await?
                .is_empty()
        );
        let mut disabled = profile();
        disabled.memory.enabled = false;
        assert!(repo.load_recent(&s, 9, &disabled, None).await?.is_empty());
        assert_eq!(repo.forget_conversation(&s).await?, 3);
        assert_eq!(repo.capture_epoch(&s).await?, 1);
        assert!(!repo.append_turn(&s, &turn(8, "stale"), 30, 3).await?);
        let current = ConversationScope {
            memory_epoch: 1,
            ..s.clone()
        };
        assert!(
            repo.append_turn(&current, &turn(9, "expired"), 0, 3)
                .await?
        );
        assert!(
            repo.load_recent(&current, 10, &profile(), None)
                .await?
                .is_empty()
        );
        assert!(
            repo.append_turn(&current, &turn(9, "replaced"), 1, 3)
                .await?
        );
        assert_eq!(
            repo.load_recent(&current, 10, &profile(), None).await?,
            [turn(9, "replaced")]
        );
        let future = now
            .lock()
            .unwrap()
            .checked_add_days(Days::new(8))
            .context("clock overflow")?;
        *now.lock().unwrap() = future;
        assert_eq!(repo.purge_expired(&current).await?, 2);
        assert_eq!(
            other_repo.load_recent(&other, 9, &profile(), None).await?,
            [turn(1, "private other")]
        );
        drop(repo);
        drop(other_repo);
        let clock = now.clone();
        let reopened = TursoConversationMemory::open_with_clock(&path, s.clone(), move || {
            *clock.lock().unwrap()
        })
        .await?;
        assert_eq!(reopened.capture_epoch(&s).await?, 0);
        assert!(
            reopened
                .load_recent(&s, 9, &profile(), None)
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_memory_fixture"]
    async fn postgres_turso_memory_differential() -> Result<()> {
        let dsn = std::env::var("TEST_ASK_MEMORY_DATABASE_URL")
            .context("missing isolated fixture DSN")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_memory_fixture",
            "not an isolated memory fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_memory_fixture",
            "wrong fixture database"
        );
        sqlx::raw_sql(include_str!(
            "../../../../migrations/20261108120000_ask_conversation_memory.sql"
        ))
        .execute(&pool)
        .await?;
        let mut s = scope();
        s.instance_id = format!("fixture-{}", uuid::Uuid::new_v4());
        let temp = tempfile::tempdir()?;
        let repo = TursoConversationMemory::from_database(
            db(&temp.path().join("native.db")).await?,
            s.clone(),
            Utc::now,
        )
        .await?;
        for (id, text) in [(1, "one"), (2, "two"), (3, "three"), (3, "duplicate")] {
            let t = turn(id, text);
            assert_eq!(
                super::super::append_turn(&pool, &s, &t, 30, 2).await?,
                repo.append_turn(&s, &t, 30, 2).await?
            );
        }
        let allowed = HashSet::from([1, 2, 3]);
        assert_eq!(
            super::super::load_recent(&pool, &s, 2, &profile(), Some(&allowed)).await?,
            repo.load_recent(&s, 2, &profile(), Some(&allowed)).await?
        );
        assert_eq!(
            super::super::forget_conversation(&pool, &s).await?,
            repo.forget_conversation(&s).await?
        );
        assert_eq!(
            super::super::capture_epoch(&pool, &s).await?,
            repo.capture_epoch(&s).await?
        );
        assert!(!super::super::append_turn(&pool, &s, &turn(4, "stale"), 30, 2).await?);
        assert!(!repo.append_turn(&s, &turn(4, "stale"), 30, 2).await?);
        s.memory_epoch = 1;
        assert_eq!(
            super::super::append_turn(&pool, &s, &turn(4, "fresh"), 30, 2).await?,
            repo.append_turn(&s, &turn(4, "fresh"), 30, 2).await?
        );
        assert_eq!(
            super::super::load_recent(&pool, &s, 99, &profile(), None).await?,
            repo.load_recent(&s, 99, &profile(), None).await?
        );
        super::super::forget_conversation(&pool, &s).await?;
        Ok(())
    }
}
