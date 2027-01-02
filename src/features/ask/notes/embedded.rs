//! Staged scoped notes: existing upstream authorization is mandatory. No
//! MCP capability changes, public endpoint or native backend switch.
use super::{AgentNoteScope, explicit_note_is_safe, normalize_note};
use crate::{
    db::{
        telegram::NATIVE_USER_PROFILES_DDL,
        turso_native::{norm_ddl, require_native_identity},
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::chat_read_api::semantic::{Note, NotePage, note_page, validate_note_page},
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Timelike, Utc};
use std::{path::Path, sync::Arc, time::Duration};
use turso::Connection;

// Required ask_runs dependency from 20260717100000, 20260801130000 and
// 20260802120000. This DDL and identity gate do not claim audit runtime parity.
pub const ASK_RUNS_DDL: &str = "CREATE TABLE ask_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 command_message_id INTEGER NOT NULL, requester_user_id INTEGER NOT NULL,
 question TEXT NOT NULL, reply_to_message_id INTEGER, provider TEXT, model TEXT,
 status TEXT NOT NULL, error_kind TEXT, step_count INTEGER NOT NULL DEFAULT 0,
 tool_call_count INTEGER NOT NULL DEFAULT 0, answer_markdown TEXT, created_at TEXT NOT NULL,
 completed_at TEXT, render_captured_now TEXT, render_dialect TEXT, render_version TEXT,
 render_timezone TEXT, renderer_revision TEXT, rendered_markdown TEXT, delivery_certainty TEXT,
 delivery_outcome TEXT)";
pub const ASK_RUNS_INDEX: &str =
    "CREATE INDEX ask_runs_chat_created_idx ON ask_runs(chat_id,created_at DESC)";
pub const CHAT_NOTES_DDL:&str="CREATE TABLE telegram_chat_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, note TEXT NOT NULL,
 created_by_user_id INTEGER NOT NULL, source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER)";
pub const USER_NOTES_DDL:&str="CREATE TABLE telegram_user_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 note TEXT NOT NULL, created_by_user_id INTEGER NOT NULL,
 source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER,
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids)))";
pub const NOTE_INDEXES: &[&str] = &[
    "CREATE INDEX telegram_chat_notes_active_idx ON telegram_chat_notes(chat_id,created_at DESC) WHERE status='active'",
    "CREATE INDEX telegram_user_notes_active_idx ON telegram_user_notes(chat_id,telegram_user_id,created_at DESC) WHERE status='active'",
];

#[derive(Debug, Clone, Copy)]
pub struct NoteIdentityFloors {
    pub ask_runs: i64,
    pub chat_notes: i64,
    pub user_notes: i64,
}

pub struct TursoNotes {
    db: turso::Database,
    // Bound authorized retrieval scope; ordinary private /ask may be
    // allowed to read through existing policy but never write there.
    chat_id: i64,
    verified_actor: Option<i64>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl TursoNotes {
    /// Scope and write actor must be supplied by an already authorized
    /// caller. This is not a new authorization decision or MCP interface.
    pub async fn open_with_clock(
        path: &Path,
        chat_id: i64,
        verified_writer: Option<(AgentNoteScope, i64)>,
        floors: NoteIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(path.is_file(), "native notes must be prepared offline");
        let db = turso::Builder::new_local(path.to_str().context("native notes path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, chat_id, verified_writer, floors, clock).await
    }
    pub async fn from_database(
        db: turso::Database,
        chat_id: i64,
        verified_writer: Option<(AgentNoteScope, i64)>,
        floors: NoteIdentityFloors,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(chat_id != 0, "invalid note scope");
        let verified_actor = if let Some((scope, actor)) = verified_writer {
            ensure!(
                scope.shared_chat_id()? == chat_id && actor > 0,
                "invalid shared note writer"
            );
            Some(actor)
        } else {
            None
        };
        let r = Self {
            db,
            chat_id,
            verified_actor,
            clock: Arc::new(clock),
        };
        let c = r.connect().await?;
        for (table, ddl, floor) in [
            ("ask_runs", ASK_RUNS_DDL, floors.ask_runs),
            ("telegram_chat_notes", CHAT_NOTES_DDL, floors.chat_notes),
            ("telegram_user_notes", USER_NOTES_DDL, floors.user_notes),
        ] {
            require_native_identity(&c, table, ddl, floor).await?;
        }
        for (name, kind, ddl) in [
            ("telegram_user_profiles", "table", NATIVE_USER_PROFILES_DDL),
            ("ask_runs_chat_created_idx", "index", ASK_RUNS_INDEX),
            ("telegram_chat_notes_active_idx", "index", NOTE_INDEXES[0]),
            ("telegram_user_notes_active_idx", "index", NOTE_INDEXES[1]),
        ] {
            let mut rows = c
                .query(
                    "SELECT sql FROM sqlite_schema WHERE name=? AND type=?",
                    (name, kind),
                )
                .await?;
            let sql = rows
                .next()
                .await?
                .context("missing native note dependency")?
                .get::<String>(0)?;
            ensure!(
                rows.next().await?.is_none() && norm_ddl(&sql) == norm_ddl(ddl),
                "invalid note dependency layout"
            );
        }
        let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE tbl_name IN ('telegram_user_notes','telegram_chat_notes') AND (type='trigger' OR (type='index' AND sql IS NOT NULL AND name NOT IN ('telegram_chat_notes_active_idx','telegram_user_notes_active_idx'))) LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected note schema object"
        );
        drop(rows);
        let mut rows = c.query("PRAGMA foreign_key_check", ()).await?;
        ensure!(rows.next().await?.is_none(), "native FK violations");
        drop(rows);
        let mut rows=c.query("SELECT created_at,retracted_at FROM telegram_chat_notes UNION ALL SELECT created_at,retracted_at FROM telegram_user_notes",()).await?;
        while let Some(row) = rows.next().await? {
            parse_note_timestamp(&row.get::<String>(0)?)?;
            if let Some(value) = row.get::<Option<String>>(1)? {
                parse_note_timestamp(&value)?;
            }
        }
        Ok(r)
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
    fn actor(&self) -> Result<i64> {
        self.verified_actor
            .context("verified shared note write required")
    }
    fn now(&self) -> Result<String> {
        let now = DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("note clock range")?;
        let stamp = canonical_timestamp(now);
        parse_note_timestamp(&stamp)?;
        Ok(stamp)
    }
    pub async fn chat_notes(&self, limit: i64, offset: i64) -> Result<NotePage> {
        self.notes(None, limit, offset).await
    }
    pub async fn user_notes(&self, user_id: i64, limit: i64, offset: i64) -> Result<NotePage> {
        self.notes(Some(user_id), limit, offset).await
    }
    async fn notes(&self, user: Option<i64>, limit: i64, offset: i64) -> Result<NotePage> {
        validate_note_page(limit, offset)?;
        let c = self.connect().await?;
        let mut rows = if let Some(user) = user {
            c.query("SELECT id,note,created_by_user_id,created_at FROM telegram_user_notes WHERE chat_id=? AND telegram_user_id=? AND status='active' ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?",
              (self.chat_id,user,limit+1,offset)).await?
        } else {
            c.query("SELECT id,note,created_by_user_id,created_at FROM telegram_chat_notes WHERE chat_id=? AND status='active' ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?",
              (self.chat_id,limit+1,offset)).await?
        };
        let mut notes = Vec::new();
        while let Some(row) = rows.next().await? {
            notes.push(Note {
                id: row.get(0)?,
                note: row.get(1)?,
                created_by_user_id: row.get(2)?,
                created_at: pg_utc_text(parse_note_timestamp(&row.get::<String>(3)?)?),
            });
        }
        note_page(notes, limit, offset)
    }
    pub async fn add_chat_note(&self, note: &str) -> Result<()> {
        let actor = self.actor()?;
        let note = normalize_note(note)?;
        self.connect().await?.execute("INSERT INTO telegram_chat_notes(chat_id,note,created_by_user_id,created_at) VALUES(?1,?2,?3,?4)",
            turso::params![self.chat_id,note,actor,self.now()?]).await?;
        Ok(())
    }
    pub async fn add_user_note(&self, user_id: i64, note: &str) -> Result<()> {
        let actor = self.actor()?;
        let note = normalize_note(note)?;
        self.connect().await?.execute("INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id,created_at) VALUES(?1,?2,?3,?4,?5)",
            turso::params![self.chat_id,user_id,note,actor,self.now()?]).await?;
        Ok(())
    }
    pub async fn add_user_note_from_search(
        &self,
        user_id: i64,
        note: &str,
        source_message_ids: &[i32],
    ) -> Result<()> {
        let actor = self.actor()?;
        let note = normalize_note(note)?;
        ensure!(
            !source_message_ids.is_empty(),
            "automatic user notes require message sources"
        );
        self.connect().await?.execute("INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id,source_message_ids,created_at)
          SELECT ?1,?2,?3,?4,?5,?6 WHERE NOT EXISTS (SELECT 1 FROM telegram_user_notes WHERE chat_id=?1 AND telegram_user_id=?2 AND note=?3 AND status='active')",
          turso::params![self.chat_id,user_id,note,actor,serde_json::to_string(source_message_ids)?,self.now()?]).await?;
        Ok(())
    }
    pub async fn add_user_note_from_explicit_request(
        &self,
        user_id: i64,
        note: &str,
        question: &str,
        command_message_id: i32,
    ) -> Result<()> {
        self.actor()?;
        ensure!(
            explicit_note_is_safe(question, note),
            "explicit note is not supported by a safe memory request"
        );
        self.add_user_note_from_search(user_id, note, &[command_message_id])
            .await
    }
}

fn parse_note_timestamp(value: &str) -> Result<DateTime<Utc>> {
    let ts = parse_canonical_timestamp(value).context("invalid native note timestamp")?;
    ensure!(
        ts.nanosecond() % 1000 == 0,
        "unsupported native note timestamp precision"
    );
    Ok(ts)
}

/// PostgreSQL `timestamptz::text` under UTC DateStyle ISO; native backing
/// storage always uses canonical full offset. The production session zone
/// must be pinned/qualified before switching this read path.
fn pg_utc_text(ts: DateTime<Utc>) -> String {
    let mut s = ts.format("%Y-%m-%d %H:%M:%S").to_string();
    let micros = ts.timestamp_subsec_micros();
    if micros > 0 {
        let fraction = format!("{micros:06}");
        s.push('.');
        s.push_str(fraction.trim_end_matches('0'));
    }
    s.push_str("+00");
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn scope_notes_limits_identity_and_foreign_key_actions() -> Result<()> {
        let d = tempfile::tempdir()?;
        let db = turso::Builder::new_local(d.path().join("notes.db").to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        for ddl in [
            NATIVE_USER_PROFILES_DDL,
            ASK_RUNS_DDL,
            ASK_RUNS_INDEX,
            CHAT_NOTES_DDL,
            USER_NOTES_DDL,
        ]
        .into_iter()
        .chain(NOTE_INDEXES.iter().copied())
        {
            c.execute(ddl, ()).await?;
        }
        let timestamp = "2026-01-01 00:00:00+00:00";
        c.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(7,0,?1,?1,0,0)",(timestamp,)).await?;
        c.execute("INSERT INTO ask_runs(id,chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(20,-1,50,7,'fixture','completed',?)",(timestamp,)).await?;
        c.execute("INSERT INTO telegram_chat_notes(id,chat_id,note,created_by_user_id,source_ask_run_id,created_at) VALUES(30,-1,'chat evidence',7,20,?)",(timestamp,)).await?;
        c.execute("INSERT INTO telegram_user_notes(id,chat_id,telegram_user_id,note,created_by_user_id,source_ask_run_id,created_at,status) VALUES(40,-1,7,'old',7,20,?,'retracted')",(timestamp,)).await?;
        // Simulate source high-water > retained IDs.
        c.execute("UPDATE sqlite_sequence SET seq=100 WHERE name IN ('telegram_chat_notes','telegram_user_notes')",()).await?;
        let floors = NoteIdentityFloors {
            ask_runs: 20,
            chat_notes: 100,
            user_notes: 100,
        };
        let shared = AgentNoteScope {
            conversation_chat_id: -1,
            retrieval_scope_chat_id: -1,
        };
        let writer =
            TursoNotes::from_database(db.clone(), -1, Some((shared, 7)), floors, Utc::now).await?;
        let readonly = TursoNotes::from_database(db.clone(), -1, None, floors, Utc::now).await?;
        assert!(
            TursoNotes::from_database(
                db.clone(),
                -1,
                Some((
                    AgentNoteScope {
                        conversation_chat_id: 7,
                        retrieval_scope_chat_id: -1
                    },
                    7
                )),
                floors,
                Utc::now
            )
            .await
            .is_err()
        );
        let other = TursoNotes::from_database(db.clone(), -2, None, floors, Utc::now).await?;
        assert!(readonly.add_chat_note("denied").await.is_err());
        assert!(other.chat_notes(10, 0).await?.notes.is_empty());
        assert!(writer.chat_notes(21, 0).await.is_err());
        assert!(writer.chat_notes(1, -1).await.is_err());
        writer.add_chat_note("  normalized\n chat  ").await?;
        let top = readonly.chat_notes(1, 0).await?;
        assert!(top.has_more && top.next_cursor.is_some());
        assert!(top.notes[0].id > 100);
        assert_eq!(top.notes[0].note, "normalized chat");
        assert_eq!(
            readonly.chat_notes(1, 1).await?.notes[0].note,
            "chat evidence"
        );
        assert!(writer.add_user_note(8, "missing profile").await.is_err());
        assert!(writer.user_notes(7, 20, 0).await?.notes.is_empty());
        assert!(
            writer
                .add_user_note_from_search(7, "candidate", &[])
                .await
                .is_err()
        );
        writer
            .add_user_note_from_search(7, "  verified  fact ", &[40])
            .await?;
        writer
            .add_user_note_from_search(7, "verified fact", &[41])
            .await?;
        assert_eq!(writer.user_notes(7, 20, 0).await?.notes.len(), 1);
        assert!(
            writer
                .add_user_note_from_explicit_request(7, "a fact", "not a memory request", 1)
                .await
                .is_err()
        );
        // Native FK actions must affect both note types, including old provenance.
        c.execute("DELETE FROM ask_runs WHERE id=20", ()).await?;
        for table in ["telegram_chat_notes", "telegram_user_notes"] {
            let mut rows = c
                .query(
                    &format!("SELECT count(*) FROM {table} WHERE source_ask_run_id IS NOT NULL"),
                    (),
                )
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        }
        c.execute(
            "DELETE FROM telegram_user_profiles WHERE telegram_user_id=7",
            (),
        )
        .await?;
        let mut rows = c
            .query("SELECT count(*) FROM telegram_user_notes", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        drop(rows);
        assert_eq!(writer.chat_notes(20, 0).await?.notes.len(), 2);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_notes_fixture"]
    async fn postgres_notes_write_and_page_oracle() -> Result<()> {
        use crate::features::chat_read_api::semantic;
        let dsn =
            std::env::var("TEST_ASK_NOTES_DATABASE_URL").context("missing isolated fixture DSN")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_notes_fixture",
            "not an isolated notes fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_notes_fixture",
            "wrong fixture database"
        );
        sqlx::query("SET TIME ZONE 'UTC'").execute(&pool).await?;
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
            include_str!("../../../../migrations/20260717103000_ask_chat_notes.sql"),
            include_str!("../../../../migrations/20260717104500_user_note_sources.sql"),
            include_str!("../../../../migrations/20260801130000_add_ask_time_render_audit.sql"),
            include_str!("../../../../migrations/20260802120000_expand_ask_time_render_audit.sql"),
        ] {
            sqlx::raw_sql(ddl).execute(&pool).await?;
        }
        // The real source view projections; substitute only the fixture chat
        // in this isolated DB (not in production authorization policy).
        sqlx::query("CREATE SCHEMA mcp_public")
            .execute(&pool)
            .await?;
        let view_source =
            include_str!("../../../../migrations/20260717180000_mcp_public_views.sql");
        for name in ["telegram_chat_notes", "telegram_user_notes"] {
            let prefix = format!("create or replace view mcp_public.{name} as");
            let ddl = view_source
                .split(';')
                .find(|s| s.trim_start().starts_with(&prefix))
                .context("missing source note view")?
                .replace("-1001932061163", "-700003");
            // Both the view text and the substituted fixture literal are
            // compile-time constants; no environment/request text enters SQL.
            sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
                .execute(&pool)
                .await?;
        }
        let chat = -700003;
        let user = 7;
        let author = 9;
        sqlx::query("INSERT INTO telegram_user_profiles(telegram_user_id) VALUES($1)")
            .bind(user)
            .execute(&pool)
            .await?;
        let d = tempfile::tempdir()?;
        let db = turso::Builder::new_local(d.path().join("notes.db").to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        for ddl in [
            NATIVE_USER_PROFILES_DDL,
            ASK_RUNS_DDL,
            ASK_RUNS_INDEX,
            CHAT_NOTES_DDL,
            USER_NOTES_DDL,
        ]
        .into_iter()
        .chain(NOTE_INDEXES.iter().copied())
        {
            c.execute(ddl, ()).await?;
        }
        c.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,0,0)",
          (user,"2026-01-01 00:00:00+00:00")).await?;
        let scope = AgentNoteScope {
            conversation_chat_id: chat,
            retrieval_scope_chat_id: chat,
        };
        let native = TursoNotes::from_database(
            db,
            chat,
            Some((scope, author)),
            NoteIdentityFloors {
                ask_runs: 0,
                chat_notes: 0,
                user_notes: 0,
            },
            Utc::now,
        )
        .await?;
        for text in ["  первый\nфакт  ", "второй факт"] {
            super::super::add_chat_note(&pool, chat, author, text).await?;
            native.add_chat_note(text).await?;
        }
        for (text, ids) in [
            ("доказанный факт", vec![1, 2]),
            ("  доказанный   факт", vec![3]),
            ("больше фактов", vec![4]),
        ] {
            super::super::add_user_note_from_search(&pool, &scope, user, author, text, &ids)
                .await?;
            native.add_user_note_from_search(user, text, &ids).await?;
        }
        assert!(
            super::super::add_user_note_from_search(
                &pool,
                &scope,
                user,
                author,
                "без доказательств",
                &[]
            )
            .await
            .is_err()
        );
        assert!(
            native
                .add_user_note_from_search(user, "без доказательств", &[])
                .await
                .is_err()
        );
        for (id, offset) in [(None, 0), (None, 1), (Some(user), 0), (Some(user), 1)] {
            let pg = if let Some(id) = id {
                semantic::user_notes(&pool, chat, id, 1, offset).await?
            } else {
                semantic::chat_notes(&pool, chat, 1, offset).await?
            };
            let n = if let Some(id) = id {
                native.user_notes(id, 1, offset).await?
            } else {
                native.chat_notes(1, offset).await?
            };
            let comparable = |page: NotePage| {
                (
                    page.notes
                        .into_iter()
                        .map(|n| (n.id, n.note, n.created_by_user_id))
                        .collect::<Vec<_>>(),
                    page.has_more,
                    page.next_cursor,
                )
            };
            assert_eq!(comparable(pg), comparable(n));
        }
        let pg_json = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT source_message_ids FROM telegram_user_notes WHERE note='доказанный факт'",
        )
        .fetch_one(&pool)
        .await?;
        let mut rows = c
            .query(
                "SELECT source_message_ids FROM telegram_user_notes WHERE note='доказанный факт'",
                (),
            )
            .await?;
        assert_eq!(
            pg_json,
            serde_json::from_str::<serde_json::Value>(
                &rows.next().await?.unwrap().get::<String>(0)?
            )?
        );
        Ok(())
    }
}
