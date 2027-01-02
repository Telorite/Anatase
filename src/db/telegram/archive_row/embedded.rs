//! Staged incoming, non-ephemeral archive row, identity, edit history and
//! poll projection. This is not a full runtime save_message port; no Telegram
//! send, moderation/QR, membership or embedding side effects occur here.
//! A paired, exact prepared URL evidence schema enables revision evidence.
use super::*;
use crate::db::polls::{
    inbox_store::embedded::Transaction as PollTransaction,
    maintenance_store::{MaintenanceReport, embedded as poll_maintenance},
    projection_store::{self, embedded as poll_projection},
};
use anyhow::{Context, ensure};
use std::path::Path;
use tokio::sync::Mutex;
use turso::{Connection, Value, params_from_iter, transaction::TransactionBehavior};

// The writable schema is intentionally exact, not the generic migration
// shadow's approximate PostgreSQL DDL. Native AUTOINCREMENT is mandatory.
// Its sqlite_sequence floor must be supplied by an independently verified
// source sequence manifest and installed by the migration tool.
pub const NATIVE_MESSAGES_DDL: &str = "CREATE TABLE telegram_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    user_id INTEGER, source_channel_id INTEGER, source_message_id INTEGER,
    is_automatic_forward INTEGER NOT NULL, text TEXT, raw_json TEXT NOT NULL,
    reply_to_message_id INTEGER, reply_to_user_id INTEGER, sender_chat_id INTEGER, via_bot_id INTEGER,
    has_photo INTEGER NOT NULL, has_video INTEGER NOT NULL, has_document INTEGER NOT NULL,
    has_audio INTEGER NOT NULL, has_voice INTEGER NOT NULL, has_sticker INTEGER NOT NULL,
    has_animation INTEGER NOT NULL, has_links INTEGER NOT NULL, is_forwarded INTEGER NOT NULL,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, edited_at TEXT,
    edit_count INTEGER NOT NULL, deleted_by_bot_at TEXT, deleted_by_bot_reason TEXT,
    deleted_by_bot_actor_id INTEGER, spam_marked_at TEXT, spam_reason TEXT, spam_source TEXT,
    spam_marked_by_user_id INTEGER, spam_type TEXT, poll_previous_text TEXT, poll_options TEXT,
    poll_snapshot_at TEXT, poll_update_id INTEGER, poll_origin TEXT, poll_delta_at TEXT,
    UNIQUE (chat_id, message_id)
)";
pub const NATIVE_EDITS_DDL: &str = "CREATE TABLE telegram_message_edits (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    user_id INTEGER, old_text TEXT, new_text TEXT, old_raw_json TEXT,
    new_raw_json TEXT NOT NULL, edited_at TEXT NOT NULL, observed_at TEXT NOT NULL
)";

#[cfg(feature = "moderation")]
mod audit_activity;
mod derived;
#[cfg(all(test, feature = "auto-comment"))]
pub(crate) const NATIVE_FIRST_COMMENT_DERIVED_FIXTURE_DDL: [&str; 2] =
    [derived::NATIVE_QR_JOBS_DDL, derived::NATIVE_GEMMA2_DDL];
mod derived_workers;
pub(crate) use derived_workers::OrdinaryGemma2QueueData;
mod identity;
mod membership;
mod ordinary_profile;
mod reaction;
pub use identity::{
    NATIVE_CHAT_USERS_DDL, NATIVE_PROFILE_REFRESH_INTENTS_DDL, NATIVE_USER_PROFILES_DDL,
    NATIVE_USERNAME_ALIASES_DDL,
};
pub use membership::{
    NATIVE_MEMBER_EVENTS_DDL, NATIVE_MEMBER_SNAPSHOTS_DDL, TursoMembershipRepository,
};
pub use reaction::{
    NATIVE_REACTION_COUNTS_DDL, NATIVE_REACTION_EVENT_INDEX_DDL, NATIVE_REACTIONS_DDL,
    TursoReactionRepository,
};

pub struct TursoArchiveRepository {
    db: turso::Database,
    gate: Mutex<()>,
    chat_id: i64,
    message_id_floor: i64,
    edit_id_floor: i64,
    url_evidence: bool,
    derived: Option<derived::DerivedRevisionEffects>,
    personal_words: Option<crate::db::personal_words::Activation>,
    #[cfg(feature = "search-turso")]
    search_revision:
        Option<std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>>,
}

use crate::db::turso_time::{canonical_timestamp as time_text, parse_canonical_timestamp};

fn parse_time(value: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(value).context("archive timestamp isn't canonical UTC")
}
fn nullable_int(value: Option<impl Into<i64>>) -> Value {
    value.map_or(Value::Null, |v| Value::Integer(v.into()))
}
fn nullable_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, |v| Value::Text(v.to_owned()))
}
fn text_value(value: &str) -> Value {
    Value::Text(value.to_owned())
}
fn norm_ddl(value: &str) -> Vec<String> {
    // Exact token equality allowing only whitespace, identifier/keyword
    // case and terminal semicolon differences. Preserve quoted values
    // verbatim (SQL CHECK literals are case-sensitive). Comments and
    // additional syntax remain distinct tokens and are rejected.
    let mut chars = value.chars().peekable();
    let mut tokens = Vec::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let mut token = String::from(c);
        if matches!(c, '\'' | '"') {
            while let Some(next) = chars.next() {
                token.push(next);
                if next == c {
                    if chars.peek() == Some(&c) {
                        token.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
        } else if c.is_ascii_alphanumeric() || c == '_' {
            while chars
                .peek()
                .is_some_and(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
            {
                token.push(chars.next().unwrap());
            }
            token.make_ascii_lowercase();
        }
        tokens.push(token);
    }
    if tokens.last().is_some_and(|token| token == ";") {
        tokens.pop();
    }
    tokens
}
async fn require_native(
    conn: &Connection,
    table: &str,
    ddl: &str,
    floor: i64,
) -> anyhow::Result<()> {
    ensure!(
        (0..i64::MAX).contains(&floor),
        "invalid source archive identity floor"
    );
    let mut rows = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
            (table,),
        )
        .await?;
    let actual = rows
        .next()
        .await?
        .context("missing native archive table")?
        .get::<String>(0)?;
    ensure!(
        rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
        "incompatible native archive DDL; generic shadows are read-only"
    );
    let mut rows = conn
        .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
        .await?;
    let installed = match rows.next().await? {
        None => 0,
        Some(row) => {
            let seq = row.get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "duplicate archive sequence floor"
            );
            seq
        }
    };
    ensure!(
        installed >= floor && installed < i64::MAX,
        "source archive ID floor not installed"
    );
    // Prevent corrupted sqlite_sequence authorizing reuse below existing IDs.
    let sql = match table {
        "telegram_messages" => "SELECT COALESCE(max(id),0) FROM telegram_messages",
        "telegram_message_edits" => "SELECT COALESCE(max(id),0) FROM telegram_message_edits",
        "telegram_message_reactions" => {
            "SELECT COALESCE(max(id),0) FROM telegram_message_reactions"
        }
        "telegram_chat_member_events" => {
            "SELECT COALESCE(max(id),0) FROM telegram_chat_member_events"
        }
        _ => anyhow::bail!("unknown archive table"),
    };
    let mut max = conn.query(sql, ()).await?;
    let max_id = max
        .next()
        .await?
        .context("missing maximum archive ID")?
        .get::<i64>(0)?;
    ensure!(
        max.next().await?.is_none() && installed >= max_id,
        "archive allocator is behind installed IDs"
    );
    Ok(())
}

#[derive(Debug)]
struct OldRow {
    user_id: Option<i64>,
    text: Option<String>,
    raw: serde_json::Value,
    edited: Option<DateTime<Utc>>,
    poll_update_id: Option<i64>,
    poll_options: Option<serde_json::Value>,
}
async fn old_row(conn: &Connection, chat: i64, id: i32) -> anyhow::Result<Option<OldRow>> {
    let mut rows = conn.query("SELECT user_id,text,raw_json,edited_at,poll_update_id,poll_options FROM telegram_messages WHERE chat_id=? AND message_id=?",
        (chat,i64::from(id))).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let user_id = match row.get_value(0)? {
        Value::Null => None,
        Value::Integer(v) => Some(v),
        _ => anyhow::bail!("invalid old archive user ID"),
    };
    let nullable_string = |index| match row.get_value(index)? {
        Value::Null => Ok(None),
        Value::Text(v) => Ok(Some(v)),
        _ => anyhow::bail!("invalid old archive text"),
    };
    let text = nullable_string(1)?;
    let raw: serde_json::Value = serde_json::from_str(&row.get::<String>(2)?)?;
    ensure!(raw.is_object(), "stored archive payload must be an object");
    let edited = nullable_string(3)?.map(|v| parse_time(&v)).transpose()?;
    let poll_update_id = match row.get_value(4)? {
        Value::Null => None,
        Value::Integer(seq) => Some(seq),
        _ => anyhow::bail!("invalid imported poll sequence"),
    };
    let poll_options = nullable_string(5)?
        .map(|v| serde_json::from_str(&v))
        .transpose()?;
    ensure!(rows.next().await?.is_none(), "nonunique archive identity");
    Ok(Some(OldRow {
        user_id,
        text,
        raw,
        edited,
        poll_update_id,
        poll_options,
    }))
}

pub(crate) async fn enable_archive_fk(conn: &Connection) -> anyhow::Result<()> {
    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
    let mut fk = conn.query("PRAGMA foreign_keys", ()).await?;
    ensure!(
        fk.next()
            .await?
            .context("missing foreign key mode")?
            .get::<i64>(0)?
            == 1,
        "archive requires foreign key enforcement"
    );
    Ok(())
}

enum ArchiveInput<'a> {
    Incoming {
        update: Option<i64>,
    },
    ConfirmedPoll {
        reply: Option<(&'a Message, Option<&'a str>)>,
    },
    ConfirmedText {
        reply: Option<(&'a Message, Option<&'a str>)>,
    },
}

struct PreparedArchiveWrite {
    outgoing: bool,
    confirmed_text: bool,
    update: Option<i64>,
    poll_message: bool,
    poll_path: bool,
    p: TelegramMessageProjection,
    edited: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
}

impl TursoArchiveRepository {
    pub async fn open(
        path: &Path,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
    ) -> anyhow::Result<Self> {
        ensure!(
            path.is_file(),
            "native staging file must be prepared and verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 archive path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, chat_id, message_id_floor, edit_id_floor).await
    }

    pub(crate) async fn from_database(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            message_id_floor,
            edit_id_floor,
            None,
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    /// Explicit local staged revision adapter. The ordinary selected archive
    /// runtime rejects these tables; it cannot switch to this mode without
    /// a separately verified schema/floor and worker/feature admission.
    pub(crate) async fn from_database_with_derived(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            message_id_floor,
            edit_id_floor,
            Some(derived::DerivedRevisionEffects::new(qr_floor)),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    /// Staged worker repository, requires the real shadow refresh queue and
    /// independently installed identity floors. Neither selected runtime nor
    /// app startup enables this mode until worker and provider gates pass.
    #[allow(dead_code)] // Explicit staged fixture/worker contract only.
    pub(crate) async fn from_database_with_qr_worker(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
        shadow_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            message_id_floor,
            edit_id_floor,
            Some(derived::DerivedRevisionEffects::with_shadow(
                qr_floor,
                shadow_floor,
            )),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    /// Staged generation-fenced embedding worker repository with the exact
    /// new source queue schema and independently verified clock floor.
    /// No provider, ANN generation or app startup selection.
    #[allow(dead_code)]
    pub(crate) async fn from_database_with_gemma2_worker(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
        generation_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            message_id_floor,
            edit_id_floor,
            Some(derived::DerivedRevisionEffects::with_gemma2_generation(
                qr_floor,
                generation_floor,
            )),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    /// Explicit staged writer admission for the exact Gemma v2 projection.
    /// The reader has already proved manifest/index/scope and current source
    /// token. Obtain the Database only from that gate, not a second handle.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_reader_with_gemma2_worker(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
        generation_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_revision_writer_with_gemma2_worker(
            &reader.writer_binding(chat_id)?,
            message_id_floor,
            edit_id_floor,
            qr_floor,
            generation_floor,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_writer_with_gemma2_worker(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
        generation_floor: i64,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        Self::from_database_inner(
            gate.database(),
            writer.scope_chat_id(),
            message_id_floor,
            edit_id_floor,
            Some(derived::DerivedRevisionEffects::with_gemma2_generation(
                qr_floor,
                generation_floor,
            )),
            gate.personal_activation(),
            Some(gate),
        )
        .await
    }

    /// Private synthetic dual-worker writer from the already current exact
    /// selected projection. Floors derive only from its independent source
    /// plan and all existing archive/queue/program guards remain mandatory.
    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn from_revision_reader_with_dual_workers_for_test(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
    ) -> anyhow::Result<Self> {
        let gate = reader.qualified_writer_gate(chat_id).await?;
        let plan = gate.audited_shadow_plan_for_test()?;
        ensure!(
            !plan.passive_historical,
            "ordinary selected22 writer cannot own passive selected25"
        );
        Self::from_database_inner(
            gate.database(),
            chat_id,
            plan.archive.message,
            plan.archive.edit,
            Some(derived::DerivedRevisionEffects::with_both_workers_for_test(
                plan.qr_revision_floor.context("missing audited QR floor")?,
                plan.shadow_queue_floor
                    .context("missing audited shadow floor")?,
                plan.gemma_generation_floor
                    .context("missing audited Gemma floor")?,
            )),
            None,
            Some(gate),
        )
        .await
    }

    /// Exact synthetic passive selected25 only. This is not a generic
    /// archive dependency exception: proof and disabled producer profile are
    /// required from the same existing gated owner. No historical API.
    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn from_revision_reader_with_passive_historical_for_test(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        config: &Config,
    ) -> anyhow::Result<Self> {
        let gate = reader.qualified_writer_gate(chat_id).await?;
        let plan = gate.audited_shadow_plan_for_test()?;
        ensure!(
            !plan.shadow_observation_retention,
            "selected25 constructor cannot own selected32"
        );
        plan.require_passive_historical_profile(config, chat_id)?;
        Self::from_database_inner(
            gate.database(),
            chat_id,
            plan.archive.message,
            plan.archive.edit,
            Some(
                derived::DerivedRevisionEffects::with_passive_historical_fixture(
                    plan.qr_revision_floor.context("missing audited QR floor")?,
                    plan.shadow_queue_floor
                        .context("missing audited shadow floor")?,
                    plan.gemma_generation_floor
                        .context("missing audited Gemma floor")?,
                ),
            ),
            None,
            Some(gate),
        )
        .await
    }

    /// Exact synthetic selected32 only. Derive all writer identity from
    /// the independently verified private current reader, never a path or
    /// caller's offered allocator floors. No active historical workers.
    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn from_revision_reader_with_shadow_retention_for_test(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        config: &Config,
    ) -> anyhow::Result<Self> {
        Self::from_revision_writer_with_shadow_retention_for_test(
            &reader.writer_binding(chat_id)?,
            config,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn from_revision_writer_with_shadow_retention_for_test(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        config: &Config,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        let chat_id = writer.scope_chat_id();
        let plan = gate.audited_shadow_plan_for_test()?;
        plan.require_shadow_retention_profile(config, chat_id)?;
        Self::from_database_inner(
            gate.database(),
            chat_id,
            plan.archive.message,
            plan.archive.edit,
            Some(
                derived::DerivedRevisionEffects::with_shadow_retention_fixture(
                    plan.qr_revision_floor.context("missing QR floor")?,
                    plan.shadow_queue_floor.context("missing shadow floor")?,
                    plan.gemma_generation_floor.context("missing Gemma floor")?,
                ),
            ),
            gate.personal_activation(),
            Some(gate),
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    fn shadow_retention_gate_for_test(
        &self,
    ) -> anyhow::Result<Option<&crate::features::search_turso::native_revision::RevisionGate>> {
        if !self
            .derived
            .as_ref()
            .is_some_and(|d| d.is_shadow_retention_fixture())
        {
            return Ok(None);
        }
        let gate = self
            .search_revision
            .as_deref()
            .context("missing exact selected32 revision gate")?;
        ensure!(
            gate.audited_shadow_plan_for_test()?
                .shadow_observation_retention,
            "selected32 gate mismatch"
        );
        Ok(Some(gate))
    }

    /// Separate qualified corrective-v3 local owner. No regular selector
    /// constructs this option, and search-revision integration stays separate.
    #[allow(dead_code)]
    pub(crate) async fn from_database_with_personal_words(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        qr_floor: i64,
        generation_floor: i64,
        activation: crate::db::personal_words::Activation,
    ) -> anyhow::Result<Self> {
        ensure!(
            activation.chat() == chat_id && !activation.is_composed(),
            "personal word archive scope or combined owner mismatch"
        );
        Self::from_database_inner(
            db,
            chat_id,
            message_id_floor,
            edit_id_floor,
            Some(derived::DerivedRevisionEffects::with_gemma2_generation(
                qr_floor,
                generation_floor,
            )),
            Some(activation),
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    async fn from_database_inner(
        db: turso::Database,
        chat_id: i64,
        message_id_floor: i64,
        edit_id_floor: i64,
        derived: Option<derived::DerivedRevisionEffects>,
        personal_words: Option<crate::db::personal_words::Activation>,
        #[cfg(feature = "search-turso")] search_revision: Option<
            std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> anyhow::Result<Self> {
        let mut repo = Self {
            db,
            gate: Mutex::new(()),
            chat_id,
            message_id_floor,
            edit_id_floor,
            url_evidence: false,
            derived,
            personal_words,
            #[cfg(feature = "search-turso")]
            search_revision,
        };
        let conn = repo.connect()?;
        enable_archive_fk(&conn).await?;
        repo.url_evidence = crate::db::url_evidence::embedded::validate_optional(&conn).await?;
        if repo.url_evidence {
            crate::db::url_evidence::embedded::validate_foreign_keys(&conn).await?;
        }
        repo.require_layout(&conn).await?;
        if let Some(derived) = &repo.derived {
            derived.validate_foreign_keys(&conn).await?;
        }
        repo.require_archive_triggers(&conn).await?;
        // Only after native parent/floor/identity validation. The verified
        // poll initializer owns all private child tables and checks their
        // imported shapes, FKs and existing rows.
        poll_projection::init(&conn).await?;
        // Reopening never silently creates a missing qualified trigger or
        // changes its sealed schema cookie.
        #[cfg(feature = "search-turso")]
        if repo.search_revision.is_some() {
            repo.require_archive_triggers(&conn).await?;
        }
        Ok(repo)
    }
    fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }
    async fn require_archive_triggers(&self, conn: &Connection) -> anyhow::Result<()> {
        if let Some(activation) = &self.personal_words {
            activation.validate(conn).await?;
        }
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            return gate
                .require_writer_tables(
                    conn,
                    &[
                        "telegram_messages",
                        "telegram_message_edits",
                        "telegram_user_profiles",
                        "telegram_username_aliases",
                        "telegram_chat_users",
                        "telegram_profile_refresh_intents",
                        "telegram_poll_answers",
                        "telegram_poll_inbox",
                        "telegram_poll_option_events",
                    ],
                )
                .await;
        }
        if self.personal_words.is_some() {
            return Ok(());
        }
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','telegram_message_edits','telegram_user_profiles','telegram_username_aliases','telegram_chat_users','telegram_profile_refresh_intents','telegram_poll_answers','telegram_poll_inbox','telegram_poll_option_events') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected archive trigger in native staging file"
        );
        drop(triggers);
        Ok(())
    }

    async fn require_layout(&self, conn: &Connection) -> anyhow::Result<()> {
        if self.personal_words.is_some() {
            self.require_archive_triggers(conn).await?;
        }
        #[cfg(feature = "search-turso")]
        if self.search_revision.is_some() {
            self.require_archive_triggers(conn).await?;
        }

        require_native(
            conn,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.message_id_floor,
        )
        .await?;
        require_native(
            conn,
            "telegram_message_edits",
            NATIVE_EDITS_DDL,
            self.edit_id_floor,
        )
        .await?;
        identity::require_layout(conn).await?;
        #[cfg(test)]
        let observation_fixture = self
            .derived
            .as_ref()
            .is_some_and(|d| d.is_shadow_observation_fixture());
        #[cfg(not(test))]
        let observation_fixture = false;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        let passive_historical_fixture = self
            .derived
            .as_ref()
            .is_some_and(|d| d.is_passive_historical_fixture());
        #[cfg(not(all(test, feature = "search-turso", feature = "turso-ops")))]
        let passive_historical_fixture = false;
        #[cfg(all(feature = "turso-origin-audit", unix))]
        let actual_full66_plain = self
            .personal_words
            .as_ref()
            .is_some_and(|p| p.is_actual_full66_plain());
        #[cfg(not(all(feature = "turso-origin-audit", unix)))]
        let actual_full66_plain = false;
        if actual_full66_plain {
            // require_archive_triggers above revalidates the full source-bound
            // canonical program and exact personal/owner state. No synthetic
            // selected-retention map or generic worker mode can represent it.
            #[cfg(feature = "search-turso")]
            ensure!(
                self.search_revision.is_some(),
                "actual mock archive requires retained revision gate"
            );
            #[cfg(not(feature = "search-turso"))]
            anyhow::bail!("actual mock archive requires search revision feature");
        } else if passive_historical_fixture {
            #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
            {
                let gate = self
                    .search_revision
                    .as_ref()
                    .context("missing exact passive synthetic gate")?;
                let plan = gate.audited_shadow_plan_for_test()?;
                ensure!(
                    plan.passive_historical
                        && plan.shadow_observation_retention == observation_fixture,
                    "passive historical gate mismatch"
                );
                // The verified selected25 catalogue and sealed schema cookie
                // include exactly these tables and all ordinary selected22
                // objects, no shadow observation or unowned full relation.
                gate.require_writer_tables(
                    conn,
                    &crate::db::native_stage::PASSIVE_HISTORICAL_TABLES,
                )
                .await?;
                plan.validate_passive_historical_preservation(conn).await?;
                if observation_fixture {
                    ensure!(
                        self.shadow_retention_gate_for_test()?.is_some(),
                        "missing selected32 owner gate"
                    );
                    gate.require_writer_tables(
                        conn,
                        &[
                            "telegram_url_shadow_observations",
                            "telegram_linked_chat_cache",
                            "spam_label_events",
                            "moderation_decision_jobs",
                            "telegram_new_user_profile_audits",
                            "telegram_risk_captcha_challenges",
                            "new_user_audit_jobs",
                        ],
                    )
                    .await?;
                    crate::db::native_decision_change::require_revision_closure_for_test(
                        conn,
                        self.chat_id,
                        gate,
                    )
                    .await?;
                    plan.validate_shadow_retention(conn, false).await?;
                }
            }
        } else if observation_fixture {
            #[cfg(test)]
            crate::db::url_evidence::embedded::validate_archive_shadow_observation_fixture_mode(
                conn,
            )
            .await?;
        } else {
            crate::db::url_evidence::embedded::validate_archive_worker_mode(
                conn,
                self.derived.is_some(),
                self.derived
                    .as_ref()
                    .is_some_and(|d| d.supports_qr_worker()),
                self.derived
                    .as_ref()
                    .is_some_and(|d| d.supports_gemma2_worker()),
            )
            .await?;
        }
        if let Some(derived) = &self.derived {
            ensure!(
                self.url_evidence,
                "native QR/Gemma2 revision store requires paired URL evidence"
            );
            derived
                .require_layout(
                    conn,
                    #[cfg(feature = "search-turso")]
                    self.search_revision.as_deref(),
                )
                .await?;
        }
        ensure!(
            crate::db::url_evidence::embedded::validate_optional(conn).await? == self.url_evidence,
            "native URL evidence schema changed while archive was open"
        );
        Ok(())
    }

    pub(crate) fn supports_url_evidence(&self) -> bool {
        self.url_evidence
    }

    pub(crate) fn supports_derived_revisions(&self) -> bool {
        self.derived.is_some()
    }

    /// Internal bounded context-kind query on this already scoped native
    /// archive. No content is returned, and no public read access or archive
    /// ownership is granted by this method.
    #[allow(dead_code)] // Native full shadow retrieval composition is not enabled yet.
    pub(crate) async fn shadow_context_kinds(
        &self,
        chat_id: i64,
        anchors: &[i32],
    ) -> anyhow::Result<Vec<bool>> {
        ensure!(chat_id == self.chat_id, "shadow context scope mismatch");
        ensure!(
            anchors.len() <= crate::features::chat_retrieval::SHADOW_CONTEXT_LIMIT,
            "too many shadow anchors"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "revision fixture requires its separate selected reader"
        );
        ensure!(
            self.personal_words.is_none(),
            "selected personal archive requires its separate reader"
        );
        if anchors.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        self.require_archive_triggers(&tx).await?;
        let mut kinds = Vec::with_capacity(anchors.len());
        // Bounded (at most four indexed probes) in one read snapshot. The
        // fixed predicate is identical to the existing PostgreSQL query.
        for anchor in anchors {
            let mut rows = tx.query(
                "SELECT EXISTS(SELECT 1 FROM telegram_messages m WHERE m.chat_id=?1 AND m.message_id=?2 AND (m.reply_to_message_id IS NOT NULL OR EXISTS(SELECT 1 FROM telegram_messages child WHERE child.chat_id=m.chat_id AND child.reply_to_message_id=m.message_id)))",
                (self.chat_id, i64::from(*anchor)),
            ).await?;
            let row = rows
                .next()
                .await?
                .context("missing shadow context result")?;
            let kind = match row.get::<i64>(0)? {
                0 => false,
                1 => true,
                _ => anyhow::bail!("invalid shadow context result"),
            };
            ensure!(
                rows.next().await?.is_none(),
                "duplicate shadow context result"
            );
            kinds.push(kind);
        }
        tx.commit().await?;
        Ok(kinds)
    }

    /// Read eligibility for an already archived author on this repository's
    /// exact scope. This does not start a refresh, claim work, or admit any
    /// profile writer; unknown/foreign authors are refused, not looked up.
    #[allow(dead_code)] // Ordinary native profile composition is not enabled yet.
    pub(crate) async fn profile_refresh_due_for_archived_author(
        &self,
        user_id: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        ensure!(user_id > 0, "invalid refresh user");
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        self.require_archive_triggers(&tx).await?;
        let mut rows = tx.query(
            "SELECT p.is_bot,p.profile_refreshed_at,p.personal_channel_refreshed_at,p.profile_refresh_error,p.profile_refresh_retry_at,p.profile_refresh_failure_count FROM telegram_user_profiles p WHERE p.telegram_user_id=?1 AND EXISTS(SELECT 1 FROM telegram_messages m WHERE m.user_id=p.telegram_user_id AND m.chat_id=?2)",
            (user_id,self.chat_id),
        ).await?;
        let row = rows.next().await?.context("no scoped archived profile")?;
        let (facts, _) = crate::db::telegram::profile_freshness::native_facts(&row, 0)?;
        ensure!(rows.next().await?.is_none(), "duplicate profile freshness");
        drop(rows);
        tx.commit().await?;
        Ok(facts.due(now))
    }

    #[cfg(feature = "search-turso")]
    fn require_ordinary_shadow_scope(&self, chat_id: i64, config: &Config) -> anyhow::Result<()> {
        ensure!(
            chat_id == self.chat_id
                && config.discussion_chat_id == chat_id
                && config.managed_chat_ids().eq(std::iter::once(chat_id))
                && config.chat_allows(chat_id, |chat| chat.ingest)
                && config.chat_retrieval_shadow_enabled,
            "native shadow scope or profile mismatch"
        );
        ensure!(
            self.search_revision.is_none() && self.personal_words.is_none(),
            "selected archive requires its separate reader"
        );
        Ok(())
    }

    /// Retrieve the semantic signal directly from the ordinary scoped archive's
    /// ready document embeddings. A caller supplies the pinned query vector;
    /// the storage reader neither contacts a provider nor enables serving.
    #[cfg(feature = "search-turso")]
    #[allow(dead_code)] // Full native retrieval composition remains separate.
    pub(crate) async fn semantic_shadow_candidates(
        &self,
        chat_id: i64,
        config: &Config,
        query: &[f32],
        now: DateTime<Utc>,
    ) -> anyhow::Result<Vec<crate::features::chat_retrieval::RetrievalCandidate>> {
        use crate::features::{
            chat_retrieval::{RetrievalCandidate, SHADOW_CANDIDATE_LIMIT},
            memory::embedding::{
                CHAT_EMBEDDING_DIMENSIONS, EMBEDDINGGEMMA2_MODEL_ID,
                EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX, EMBEDDINGGEMMA2_RAG_QUERY_PREFIX,
                pgvector_literal_for_dimensions,
            },
        };
        self.require_ordinary_shadow_scope(chat_id, config)?;
        self.require_ordinary_gemma2_scope(chat_id)?;
        ensure!(
            config.chat_retrieval_embeddings_enabled
                && config.chat_retrieval_embedding_model == EMBEDDINGGEMMA2_MODEL_ID
                && config.chat_retrieval_embedding_document_prefix
                    == EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX
                && config.chat_retrieval_embedding_query_prefix == EMBEDDINGGEMMA2_RAG_QUERY_PREFIX,
            "native semantic shadow requires the exact pinned document and query encoder"
        );
        let literal = pgvector_literal_for_dimensions(query, CHAT_EMBEDDING_DIMENSIONS)?;
        ensure!(query.iter().any(|v| *v != 0.0), "zero-norm semantic query");
        let now = DateTime::from_timestamp_micros(now.timestamp_micros())
            .context("invalid semantic shadow clock")?;
        let cutoff = now
            .checked_sub_signed(chrono::Duration::days(
                config.chat_retrieval_window_days.clamp(1, 90),
            ))
            .context("invalid semantic shadow cutoff")?;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        self.require_archive_triggers(&tx).await?;
        // Both the mismatch check and distance ranking share this read snapshot.
        // A model mismatch must never silently become a low-scoring candidate.
        const FROM_ELIGIBLE: &str = " FROM telegram_messages m JOIN telegram_message_embeddings_gemma2 e ON e.chat_id=m.chat_id AND e.message_id=m.message_id AND e.status='ready' LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=?1 AND m.created_at>=?2 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL AND m.is_automatic_forward=0 AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.text IS NOT NULL AND e.embedding IS NOT NULL";
        let mismatch_sql = format!(
            "SELECT 1{FROM_ELIGIBLE} AND (e.embedding_model IS NULL OR e.embedding_model<>?3) LIMIT 1"
        );
        let cutoff_text = time_text(cutoff);
        let mut mismatch = tx
            .query(
                &mismatch_sql,
                (self.chat_id, cutoff_text.as_str(), EMBEDDINGGEMMA2_MODEL_ID),
            )
            .await?;
        ensure!(
            mismatch.next().await?.is_none(),
            "native semantic shadow contains an incompatible ready embedding"
        );
        drop(mismatch);
        let sql = format!(
            "SELECT m.message_id,m.text,m.created_at,vector_distance_cos(e.embedding,?3) AS distance{FROM_ELIGIBLE} ORDER BY distance ASC,m.created_at DESC,m.message_id DESC LIMIT ?4"
        );
        let mut rows = tx
            .query(
                &sql,
                (
                    self.chat_id,
                    cutoff_text.as_str(),
                    literal.as_str(),
                    SHADOW_CANDIDATE_LIMIT,
                ),
            )
            .await?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            let distance: f64 = row.get(3)?;
            ensure!(
                distance.is_finite() && (0.0..=2.0).contains(&distance),
                "invalid native semantic shadow distance"
            );
            let created_at = parse_time(&row.get::<String>(2)?)?;
            let age_micros = (now - created_at)
                .num_microseconds()
                .context("semantic shadow age out of range")?;
            candidates.push(RetrievalCandidate {
                message_id: i32::try_from(row.get::<i64>(0)?)?,
                text: row.get(1)?,
                semantic_score: 1.0 - distance,
                lexical_score: 0.0,
                exact_score: 0.0,
                freshness_score: crate::features::chat_retrieval::pg_shadow_age_days(age_micros),
                total_score: 0.0,
            });
        }
        drop(rows);
        tx.commit().await?;
        Ok(candidates)
    }

    /// Actual native exact-literal shadow retrieval signal. Only this
    /// repository's independently bound ordinary archive is read; no public
    /// endpoint, owner, or live runtime admission is conferred here.
    #[cfg(feature = "search-turso")]
    #[allow(dead_code)] // Full native retrieval composition remains separate.
    pub(crate) async fn exact_shadow_candidates(
        &self,
        chat_id: i64,
        config: &Config,
        profile: crate::features::lexical_profile::PgWholeWordProfile,
        plan: &crate::features::search::types::ResearchPlan,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Vec<Vec<crate::features::chat_retrieval::RetrievalCandidate>>> {
        use crate::features::chat_retrieval::{
            RetrievalCandidate, SHADOW_CANDIDATE_LIMIT, prepare_native_exact_literals,
        };
        self.require_ordinary_shadow_scope(chat_id, config)?;
        let literals = prepare_native_exact_literals(profile, &plan.chat_lexical_terms)?;
        let mut groups = vec![Vec::new(); literals.len()];
        if literals.is_empty() {
            return Ok(groups);
        }
        let now = DateTime::from_timestamp_micros(now.timestamp_micros())
            .context("invalid exact shadow clock")?;
        let cutoff = now
            .checked_sub_signed(chrono::Duration::days(
                config.chat_retrieval_window_days.clamp(1, 90),
            ))
            .context("invalid exact shadow cutoff")?;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        self.require_archive_triggers(&tx).await?;
        let mut rows = tx.query(
            "SELECT m.message_id,m.text,m.created_at FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=?1 AND m.created_at>=?2 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL AND m.is_automatic_forward=0 AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.text IS NOT NULL ORDER BY m.created_at DESC,m.message_id DESC",
            (self.chat_id, time_text(cutoff)),
        ).await?;
        let limit = usize::try_from(SHADOW_CANDIDATE_LIMIT)?;
        let mut unfinished = literals.len();
        while let Some(row) = rows.next().await? {
            let text: String = row.get(1)?;
            let chars = text.chars().collect::<Vec<_>>();
            let mut matching = literals
                .iter()
                .zip(groups.iter_mut())
                .filter(|(literal, group)| group.len() < limit && literal.matcher.matches(&chars))
                .peekable();
            if matching.peek().is_none() {
                continue;
            }
            let message_id = i32::try_from(row.get::<i64>(0)?)?;
            let created_at = parse_time(&row.get::<String>(2)?)?;
            let age_micros = (now - created_at)
                .num_microseconds()
                .context("exact shadow age out of range")?;
            let age_days = crate::features::chat_retrieval::pg_shadow_age_days(age_micros);
            for (literal, group) in matching {
                group.push(RetrievalCandidate {
                    message_id,
                    text: text.clone(),
                    semantic_score: 0.0,
                    lexical_score: 0.0,
                    exact_score: literal.score,
                    freshness_score: age_days,
                    total_score: 0.0,
                });
                if group.len() == limit {
                    unfinished -= 1;
                }
            }
            if unfinished == 0 {
                break;
            }
        }
        drop(rows);
        tx.commit().await?;
        Ok(groups)
    }

    /// The archive row and history transition are one transaction. Other PG
    /// save_message effects remain unsupported; never select this repository
    /// as the production handler's persistence backend.
    pub async fn persist_incoming(
        &self,
        msg: &Message,
        config: &Config,
        update: Option<i64>,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        self.persist_message(msg, config, ArchiveInput::Incoming { update })
            .await
    }

    /// Staged equivalent of the confirmed-send archive boundary for polls.
    /// No Telegram request is available here: this requires a successful,
    /// public, addressable acknowledgment and an already verified bot ID.
    pub async fn persist_confirmed_poll(
        &self,
        msg: &Message,
        config: &Config,
        verified_bot_id: i64,
        audience: crate::telegram::service_messages::MessageAudience,
        reply: Option<(&Message, Option<&str>)>,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        ensure!(
            msg.poll().is_some()
                && verified_bot_id > 0
                && crate::telegram::archive::eligible(
                    msg,
                    self.chat_id,
                    Some(verified_bot_id),
                    audience
                ),
            "unsupported or unverified confirmed poll acknowledgment"
        );
        // Supplemental reply context adds a direct persisted user reference
        // which also needs checked integer conversion.
        if let Some((command, _)) = reply {
            identity::validate_message_user_ids(command)?;
        }
        self.persist_message(msg, config, ArchiveInput::ConfirmedPoll { reply })
            .await
    }

    /// Initial public textual content or exact replay. RichMessage uses the
    /// same actual PG text/raw/URL projector, not a fabricated plain text.
    /// Rich output and edits require the paired URL revision projection.
    /// A first-seen edit is a real Telegram receipt,
    /// not a synthetic earlier preview; only existing rows create history.
    /// Staged selector still excludes QR job/vector tables and workers.
    pub(crate) async fn persist_confirmed_text(
        &self,
        msg: &Message,
        config: &Config,
        verified_bot_id: i64,
        reply: Option<(&Message, Option<&str>)>,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        self.require_confirmed_text(msg, config, verified_bot_id, reply)?;
        self.persist_message(msg, config, ArchiveInput::ConfirmedText { reply })
            .await
    }

    // Exact validation shared by ordinary selected persistence and the
    // independently authorized caller-held actual health operation.
    fn require_confirmed_text(
        &self,
        msg: &Message,
        config: &Config,
        verified_bot_id: i64,
        reply: Option<(&Message, Option<&str>)>,
    ) -> anyhow::Result<()> {
        let rich = crate::telegram::rich_content::rich_message(msg).is_some();
        // Narrow generated transcript document receipt only. Never admit
        // arbitrary outgoing files, edits or unqualified QR/media effects.
        let transcript_document = config.voice.enabled
            && config.voice.send_full_file
            && msg.edit_date().is_none()
            && msg.caption().is_none()
            && msg.document().is_some_and(|doc| {
                doc.file_name.as_deref() == Some("voice-transcript.txt")
                    && !doc.file.id.to_string().is_empty()
                    && doc
                        .mime_type
                        .as_ref()
                        .is_none_or(|mime| mime.essence_str() == "text/plain")
            })
            && msg
                .reply_to_message()
                .is_some_and(|reply| reply.id.0 > 0 && reply.chat.id == msg.chat.id);
        ensure!(
            (msg.text().is_some() || rich || transcript_document)
                && (!rich || self.url_evidence)
                && (msg.edit_date().is_none() || self.url_evidence)
                && verified_bot_id > 0
                && config.chat_allows(self.chat_id, |c| c.ingest)
                && crate::telegram::archive::eligible(
                    msg,
                    self.chat_id,
                    Some(verified_bot_id),
                    crate::telegram::service_messages::MessageAudience::Public
                )
                && (self.url_evidence
                    || crate::telegram::url_targets::extract_message_evidence(msg).is_empty()),
            "unsupported or unverified confirmed textual acknowledgment"
        );
        if let Some((command, _)) = reply {
            identity::validate_message_user_ids(command)?;
        }
        Ok(())
    }

    /// Private qualification of PG `mark_message_deleted_by_bot` metadata
    /// semantics only. A successful Telegram delete/confirmation is a separate
    /// caller obligation; this does not send anything or delete the archive
    /// row. Keep historical derived rows and run the installed exact source
    /// triggers in the same archive transaction. Personal aggregate mutation
    /// has not been qualified for this operation.
    #[cfg(test)]
    pub(crate) async fn mark_message_deleted_by_bot_for_test(
        &self,
        chat_id: i64,
        message_id: i32,
        actor_user_id: Option<i64>,
        reason: Option<&str>,
    ) -> anyhow::Result<()> {
        ensure!(
            chat_id == self.chat_id,
            "out-of-scope archive deletion metadata"
        );
        ensure!(
            self.personal_words.is_none(),
            "personal deletion metadata not qualified"
        );
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid archive transaction timestamp")?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let stamp = time_text(now);
        // PG unconditionally replaces deletion metadata (even on repeats),
        // and a missing row is success. Do not clear/refresh any child rows.
        tx.execute("UPDATE telegram_messages SET deleted_by_bot_at=?1,deleted_by_bot_actor_id=?2,deleted_by_bot_reason=?3,updated_at=?1 WHERE chat_id=?4 AND message_id=?5",params_from_iter(vec![text_value(&stamp),nullable_int(actor_user_id),nullable_text(reason),Value::Integer(self.chat_id),Value::Integer(i64::from(message_id))])).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn persist_message(
        &self,
        msg: &Message,
        config: &Config,
        input: ArchiveInput<'_>,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        let prepared = self.prepare_archive_write(msg, config, input)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let outcome = self
            .persist_prepared_archive_write(&tx, msg, config, prepared)
            .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    fn prepare_archive_write(
        &self,
        msg: &Message,
        config: &Config,
        input: ArchiveInput<'_>,
    ) -> anyhow::Result<PreparedArchiveWrite> {
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if self
            .derived
            .as_ref()
            .is_some_and(|d| d.is_passive_historical_fixture())
        {
            let plan = self
                .search_revision
                .as_ref()
                .context("missing exact passive synthetic gate")?
                .audited_shadow_plan_for_test()?;
            if plan.shadow_observation_retention {
                plan.require_shadow_retention_profile(config, self.chat_id)?;
            } else {
                plan.require_passive_historical_profile(config, self.chat_id)?;
            }
        }
        let (outgoing, confirmed_text, update, reply) = match input {
            ArchiveInput::Incoming { update } => (false, false, update, None),
            ArchiveInput::ConfirmedPoll { reply } => (true, false, None, reply),
            ArchiveInput::ConfirmedText { reply } => (true, true, None, reply),
        };
        ensure!(
            msg.chat.id.0 == self.chat_id && !msg.chat.is_private(),
            "out-of-scope archive message"
        );
        ensure!(
            msg.id.0 > 0 && msg.ephemeral_message_id.is_none(),
            "unaddressable archive message"
        );
        let poll_message = msg.poll().is_some();
        let poll_option = matches!(
            msg.kind,
            teloxide::types::MessageKind::PollOptionAdded(_)
                | teloxide::types::MessageKind::PollOptionDeleted(_)
        );
        let poll_path = poll_message || poll_option;
        // The PG archive stores ordinary incoming bot-authored text and
        // edited text. Existing shared profile/activity and embedding
        // classifiers already exclude bots from their respective effects.
        // Narrow admission to incoming plain text in the ingest scope; do
        // not relax media or the independent verified outgoing receipt gate.
        let incoming_bot_text = !outgoing
            && msg.from.as_ref().is_some_and(|user| user.is_bot)
            && msg.text().is_some()
            && config.chat_allows(self.chat_id, |c| c.ingest);
        ensure!(
            (matches!(msg.kind, teloxide::types::MessageKind::Common(_)) || poll_option)
                && (poll_path
                    || confirmed_text
                    || incoming_bot_text
                    || !msg.from.as_ref().is_some_and(|u| u.is_bot)),
            "unsupported staged archive message kind"
        );
        ensure!(
            !poll_path || config.chat_allows(self.chat_id, |c| c.ingest),
            "poll archive requires ingest scope"
        );
        identity::validate_message_user_ids(msg)?;
        let p = project_archive_message(msg, reply)?;
        ensure!(
            p.raw_json.is_object() && (poll_message || p.raw_json.get("poll").is_none()),
            "unsupported staged archive payload"
        );
        let edited = msg
            .edit_date()
            .copied()
            .map(crate::telegram::entities::timestamp_to_chrono);
        // The PG transaction clock and staged poll clock both use microseconds.
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid archive transaction timestamp")?;
        Ok(PreparedArchiveWrite {
            outgoing,
            confirmed_text,
            update,
            poll_message,
            poll_path,
            p,
            edited,
            now,
        })
    }

    async fn persist_prepared_archive_write(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
        prepared: PreparedArchiveWrite,
    ) -> anyhow::Result<MessagePersistenceOutcome> {
        let PreparedArchiveWrite {
            outgoing,
            confirmed_text,
            update,
            poll_message,
            poll_path,
            mut p,
            edited,
            now,
        } = prepared;
        // Check the installed sequence floors under the same writer lock.
        self.require_layout(tx).await?;
        if confirmed_text && msg.document().is_some() {
            let reply = msg
                .reply_to_message()
                .context("confirmed transcript document missing reply")?;
            ensure!(
                old_row(tx, self.chat_id, reply.id.0).await?.is_some(),
                "transcript document source was not archived"
            );
        }
        identity::observe_profiles(tx, msg, &time_text(now)).await?;
        let existing = old_row(tx, self.chat_id, msg.id.0).await?;
        let inserted = existing.is_none();
        // A new initial confirmation may not silently overwrite an
        // existing message. Real edited acknowledgments require the paired
        // revision store and, if already archived, the same bot and ordered
        // revision. Actual PG save_confirmed inserts a first-seen edit when
        // the transient preview was intentionally never archived.
        if confirmed_text {
            match (&existing, edited) {
                (Some(old), None) => ensure!(
                    old.user_id == p.user_id
                        && old.raw == p.raw_json
                        && old.text == p.text
                        && old.edited.is_none(),
                    "staged confirmed text conflicts with existing archive row"
                ),
                (Some(old), Some(current)) => {
                    let old_message =
                        crate::telegram::entities::deserialize_stored_message(old.raw.clone())
                            .context(
                                "previous confirmed textual archive revision cannot be decoded",
                            )?;
                    ensure!(
                        self.url_evidence
                            && old.user_id == p.user_id
                            && (old_message.text().is_some()
                                || crate::telegram::rich_content::rich_message(&old_message)
                                    .is_some())
                            && old.edited.is_none_or(|previous| current >= previous),
                        "staged confirmed textual edit conflicts with existing revision"
                    );
                }
                (None, Some(_)) => ensure!(
                    self.url_evidence,
                    "first-seen confirmed edit requires paired URL revision store"
                ),
                (None, None) => {}
            }
        }
        if edited.is_some()
            && poll_message
            && let Some(old) = existing.as_ref()
        {
            // Exactly the PG edit guard: a complete standalone snapshot is
            // authoritative over the stale poll embedded in an edited message.
            if old.poll_update_id.is_some() && old.raw["poll"]["id"] == p.raw_json["poll"]["id"] {
                p.raw_json["poll"] = old.raw["poll"].clone();
            }
            p.text = Some(poll_projection::poll_text(
                &p.raw_json["poll"],
                old.poll_options.as_ref(),
            ));
        }
        let revision_is_new = outgoing
            || match existing.as_ref().and_then(|r| r.edited) {
                None => true,
                Some(previous) => edited.is_some_and(|new| new > previous),
            };
        // Original PG row WHERE is stricter for stored polls: ordinary
        // redelivery, different poll identity, or equal raw JSON cannot
        // overwrite a complete projection. Preserve current state on rejection.
        let poll_allows = existing.as_ref().is_none_or(|old| {
            old.raw.get("poll").is_none()
                || (edited.is_some()
                    && old
                        .edited
                        .is_none_or(|previous| edited.is_some_and(|current| current > previous))
                    && old
                        .raw
                        .get("poll")
                        .and_then(|p| p.get("id"))
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|id| {
                            p.raw_json
                                .get("poll")
                                .and_then(|p| p.get("id"))
                                .and_then(serde_json::Value::as_str)
                                == Some(id)
                        })
                    && old.raw != p.raw_json)
        });
        let confirmation_allows = !outgoing
            || existing.as_ref().is_none_or(|old| {
                old.user_id.is_some()
                    && old.user_id == p.user_id
                    && old
                        .edited
                        .is_none_or(|previous| edited.is_some_and(|current| current >= previous))
                    && old.raw != p.raw_json
            });
        let applied = revision_is_new && poll_allows && confirmation_allows;
        if applied {
            let raw = serde_json::to_string(&p.raw_json)?;
            let edited_text = edited.map(time_text);
            let created_at = if outgoing {
                crate::telegram::entities::timestamp_to_chrono(msg.date)
            } else {
                now
            };
            let personal_change = crate::db::personal_words::before(
                tx,
                self.personal_words.as_ref(),
                self.chat_id,
                msg.id.0,
            )
            .await?;
            if inserted {
                tx.execute("INSERT INTO telegram_messages (chat_id,message_id,user_id,source_channel_id,source_message_id,
                    is_automatic_forward,text,raw_json,reply_to_message_id,reply_to_user_id,sender_chat_id,via_bot_id,
                    has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,
                    created_at,updated_at,edited_at,edit_count) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,0)",
                    params_from_iter(vec![Value::Integer(self.chat_id),Value::Integer(i64::from(msg.id.0)),
                    nullable_int(p.user_id),nullable_int(p.source_channel_id),nullable_int(p.source_message_id),
                    Value::Integer(i64::from(p.is_automatic_forward)),nullable_text(p.text.as_deref()),text_value(&raw),
                    nullable_int(p.reply_to_message_id),nullable_int(p.reply_to_user_id),nullable_int(p.sender_chat_id),
                    nullable_int(p.via_bot_id),Value::Integer(i64::from(p.has_photo)),Value::Integer(i64::from(p.has_video)),
                    Value::Integer(i64::from(p.has_document)),Value::Integer(i64::from(p.has_audio)),Value::Integer(i64::from(p.has_voice)),
                    Value::Integer(i64::from(p.has_sticker)),Value::Integer(i64::from(p.has_animation)),Value::Integer(i64::from(p.has_links)),
                    Value::Integer(i64::from(p.is_forwarded)),text_value(&time_text(created_at)),text_value(&time_text(now)),nullable_text(edited_text.as_deref())])).await?;
            } else {
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                let decision_source = if let Some(gate) = self.shadow_retention_gate_for_test()? {
                    crate::db::native_decision_change::before_revision_message_change_for_test(
                        tx,
                        self.chat_id,
                        msg.id.0,
                        gate,
                    )
                    .await?
                } else {
                    crate::db::native_decision_change::before_message_change(
                        tx,
                        self.chat_id,
                        msg.id.0,
                    )
                    .await?
                };
                #[cfg(not(all(test, feature = "search-turso", feature = "turso-ops")))]
                let decision_source = crate::db::native_decision_change::before_message_change(
                    tx,
                    self.chat_id,
                    msg.id.0,
                )
                .await?;
                tx.execute("UPDATE telegram_messages SET text=?,raw_json=?,reply_to_message_id=COALESCE(?,reply_to_message_id),
                    reply_to_user_id=COALESCE(?,reply_to_user_id),sender_chat_id=?,via_bot_id=?,has_photo=?,has_video=?,
                    has_document=?,has_audio=?,has_voice=?,has_sticker=?,has_animation=?,has_links=?,is_forwarded=?,
                    edited_at=COALESCE(?,edited_at),updated_at=? WHERE chat_id=? AND message_id=?",
                    params_from_iter(vec![nullable_text(p.text.as_deref()),text_value(&raw),nullable_int(p.reply_to_message_id),
                    nullable_int(p.reply_to_user_id),nullable_int(p.sender_chat_id),nullable_int(p.via_bot_id),
                    Value::Integer(i64::from(p.has_photo)),Value::Integer(i64::from(p.has_video)),Value::Integer(i64::from(p.has_document)),
                    Value::Integer(i64::from(p.has_audio)),Value::Integer(i64::from(p.has_voice)),Value::Integer(i64::from(p.has_sticker)),
                    Value::Integer(i64::from(p.has_animation)),Value::Integer(i64::from(p.has_links)),Value::Integer(i64::from(p.is_forwarded)),
                    nullable_text(edited_text.as_deref()),text_value(&time_text(now)),Value::Integer(self.chat_id),
                    Value::Integer(i64::from(msg.id.0))])).await?;
                crate::db::native_decision_change::after_message_change(tx, decision_source, now)
                    .await?;
            }
            crate::db::personal_words::after(tx, personal_change).await?;
            if poll_path {
                let mut store = PollTransaction::new(tx, now)?
                    .with_personal_words(self.personal_words.as_ref());
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                if let Some(gate) = self.shadow_retention_gate_for_test()? {
                    store = store
                        .with_decision_revision_for_test(self.chat_id, gate)
                        .await?;
                }
                let progress =
                    poll_projection::on_message(&mut store, msg, outgoing, update, |chat| {
                        chat == self.chat_id && config.chat_allows(chat, |c| c.ingest)
                    })
                    .await?;
                if progress.deferred {
                    tracing::warn!(
                        chat_id = self.chat_id,
                        message_id = msg.id.0,
                        "staged poll replay deferred; pending rows retained"
                    );
                }
            }
            if inserted {
                identity::record_first_activity(tx, msg, &p, config, &time_text(now)).await?;
            }
            if self.url_evidence {
                let nonempty =
                    !crate::telegram::url_targets::extract_message_evidence(msg).is_empty();
                // PG initial incoming only materializes nonempty evidence;
                // revisions/outgoing also write an empty run on replacement.
                if nonempty || ((outgoing || edited.is_some()) && existing.is_some()) {
                    let clear_qr = edited.is_some() && {
                        let old_id = existing
                            .as_ref()
                            .and_then(|row| {
                                crate::telegram::entities::deserialize_stored_message(
                                    row.raw.clone(),
                                )
                                .ok()
                            })
                            .as_ref()
                            .and_then(crate::db::url_evidence::qr_media_candidate)
                            .map(|v| v.file_unique_id);
                        let new_id = crate::db::url_evidence::qr_media_candidate(msg)
                            .map(|v| v.file_unique_id);
                        old_id != new_id
                    };
                    crate::db::url_evidence::embedded::materialize(
                        tx,
                        msg,
                        clear_qr.then_some(&[][..]),
                        now,
                    )
                    .await?;
                }
            }
            if let Some(derived) = &self.derived {
                derived
                    .on_write(
                        tx,
                        msg,
                        config,
                        derived::AcceptedRevision {
                            outgoing,
                            inserted,
                            edited: edited.is_some(),
                            now,
                        },
                    )
                    .await?;
            }
            if let (Some(old), Some(edited)) = (existing.as_ref(), edited) {
                append_history(
                    tx,
                    self.chat_id,
                    msg.id.0,
                    p.user_id.or(old.user_id),
                    old.text.as_deref(),
                    p.text.as_deref(),
                    &old.raw,
                    &p.raw_json,
                    edited,
                    now,
                    false,
                )
                .await?;
            }
        } else if let Some(old) = existing.as_ref().filter(|_| !outgoing && edited.is_none()) {
            // PG backfills only the first edit-before-original gap, once.
            if let Some(old_edited) = old.edited.filter(|_| old.raw != p.raw_json) {
                append_history(
                    tx,
                    self.chat_id,
                    msg.id.0,
                    p.user_id,
                    p.text.as_deref(),
                    old.text.as_deref(),
                    &p.raw_json,
                    &old.raw,
                    old_edited,
                    now,
                    true,
                )
                .await?;
            }
        }
        if confirmed_text {
            // Fence must mean the precise bot reply is stored, not just that
            // SQL returned success. The exact replay may be a no-op.
            let current = old_row(tx, self.chat_id, msg.id.0)
                .await?
                .context("confirmed text archive row absent")?;
            ensure!(
                current.user_id == p.user_id
                    && current.raw == p.raw_json
                    && current.text == p.text
                    && current.edited == edited,
                "confirmed text archive row does not match acknowledgment"
            );
            let mut rows = tx.query("SELECT reply_to_message_id,reply_to_user_id,edit_count,EXISTS(SELECT 1 FROM telegram_message_edits WHERE chat_id=?1 AND message_id=?2) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",(self.chat_id,i64::from(msg.id.0))).await?;
            let row = rows.next().await?.context("confirmed reply row absent")?;
            for (index, expected) in [
                (0, p.reply_to_message_id.map(i64::from)),
                (1, p.reply_to_user_id),
            ] {
                if let Some(id) = expected {
                    ensure!(
                        matches!(row.get_value(index)?, Value::Integer(actual) if actual==id),
                        "confirmed reply target mismatch"
                    );
                }
            }
            let edit_count = row.get::<i64>(2)?;
            ensure!(edit_count >= 0, "invalid confirmed edit count");
            let has_history = row.get::<i64>(3)?;
            ensure!(
                matches!(has_history, 0 | 1),
                "invalid confirmed history flag"
            );
            ensure!(
                rows.next().await?.is_none(),
                "duplicate confirmed reply row"
            );
            drop(rows);
            if self.url_evidence {
                crate::db::url_evidence::embedded::validate_confirmed_projection(
                    tx,
                    msg,
                    // A first-seen edited receipt has edit_count=0 and
                    // PG materializes only nonempty evidence. Replays of
                    // an archived-to-archived edit must retain its run,
                    // including an intentionally empty revision run.
                    edited.is_some()
                        && (edit_count > 0 || has_history == 1 || (applied && !inserted)),
                )
                .await?;
            }
        }
        crate::db::personal_words::ensure_current(tx, self.personal_words.as_ref()).await?;
        Ok(MessagePersistenceOutcome {
            message: p.message,
            revision: MessageRevision::from_message(msg),
            inserted,
            applied,
        })
    }

    #[cfg(test)]
    pub(crate) fn require_plain_first_text_fixture(
        &self,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<()> {
        ensure!(
            msg.chat.id.0 == self.chat_id
                && !msg.chat.is_private()
                && config.chat_allows(self.chat_id, |c| c.ingest)
                && !config.new_user_audit_enabled
                && !config.chat_allows(self.chat_id, |c| c.moderation),
            "first text effect requires archive-only scope"
        );
        self.require_base_first_text_owner_fixture()?;
        Self::require_plain_first_text_shape_fixture(msg)
    }
    #[cfg(test)]
    pub(crate) fn require_base_first_text_owner_fixture(&self) -> anyhow::Result<()> {
        ensure!(
            !self.url_evidence && self.derived.is_none() && self.personal_words.is_none(),
            "first text effect requires base archive owner"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "first text effect refuses revision owner"
        );
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn require_plain_first_text_shape_fixture(msg: &Message) -> anyhow::Result<()> {
        Self::require_first_text_shape_fixture(msg, false)
    }
    #[cfg(test)]
    pub(crate) fn require_first_text_shape_fixture(
        msg: &Message,
        allow_url: bool,
    ) -> anyhow::Result<()> {
        Self::require_first_text_shape(msg, allow_url)
    }
    /// Existing exact standalone text shape, reused by actual receipt-only
    /// intake. This predicate does not admit a route or perform any effect.
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) fn require_first_text_shape(msg: &Message, allow_url: bool) -> anyhow::Result<()> {
        ensure!(
            msg.edit_date().is_none(),
            "unsupported first text effect shape"
        );
        Self::require_standalone_text_shape_fixture(msg, allow_url)
    }
    #[cfg(any(test, feature = "turso-origin-audit"))]
    fn require_standalone_text_shape_fixture(msg: &Message, allow_url: bool) -> anyhow::Result<()> {
        ensure!(
            msg.id.0 > 0
                && msg.ephemeral_message_id.is_none()
                && msg
                    .text()
                    .is_some_and(|text| !text.trim_start().starts_with('/'))
                && msg
                    .from
                    .as_ref()
                    .is_some_and(|u| !u.is_bot && i64::try_from(u.id.0).is_ok_and(|id| id > 0))
                && !msg.is_automatic_forward()
                && msg.forward_origin().is_none()
                && msg.sender_chat.is_none()
                && msg.via_bot.is_none()
                && msg.reply_to_message().is_none()
                && msg.external_reply().is_none()
                && msg.quote().is_none()
                && msg.reply_to_story().is_none()
                && msg.business_connection_id().is_none()
                && msg.poll().is_none()
                && (allow_url
                    || crate::telegram::url_targets::extract_message_evidence(msg).is_empty()),
            "unsupported first text effect shape"
        );
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn require_selected_edit_shape_fixture(msg: &Message) -> anyhow::Result<()> {
        Self::require_standalone_text_shape_fixture(msg, true)?;
        ensure!(
            msg.edit_date().is_some() && msg.text().is_some_and(|text| !text.trim().is_empty()),
            "selected edit requires versioned substantive text"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "voice"))]
    fn require_voice_message_base_fixture(msg: &Message) -> anyhow::Result<()> {
        ensure!(
            msg.id.0 > 0
                && msg.ephemeral_message_id.is_none()
                && msg.edit_date().is_none()
                && !msg.chat.is_private()
                && msg
                    .from
                    .as_ref()
                    .is_some_and(|u| !u.is_bot && i64::try_from(u.id.0).is_ok_and(|id| id > 0))
                && !msg.is_automatic_forward()
                && msg.forward_origin().is_none()
                && msg.sender_chat.is_none()
                && msg.via_bot.is_none()
                && msg.external_reply().is_none()
                && msg.quote().is_none()
                && msg.reply_to_story().is_none()
                && msg.business_connection_id().is_none()
                && msg.poll().is_none(),
            "unsupported selected manual voice identity/shape"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "voice"))]
    fn require_selected_voice_media_shape_fixture(
        msg: &Message,
    ) -> anyhow::Result<crate::features::voice::types::VoiceMedia> {
        Self::require_voice_message_base_fixture(msg)?;
        let media = crate::features::voice::types::VoiceMedia::from_message(msg)
            .context("selected voice media missing")?;
        ensure!(
            msg.reply_to_message().is_none()
                && msg.text().is_none()
                && !msg
                    .caption()
                    .is_some_and(|text| text.trim_start().starts_with('/'))
                && !media.file_id.is_empty()
                && media
                    .file_unique_id
                    .as_ref()
                    .is_some_and(|id| !id.is_empty())
                && media.duration_sec.is_none_or(|d| i32::try_from(d).is_ok())
                && media
                    .file_size
                    .is_none_or(|size| i64::try_from(size).is_ok()),
            "unsupported selected standalone voice media"
        );
        Ok(media)
    }
    #[cfg(all(test, feature = "voice"))]
    pub(crate) fn selected_voice_or_manual_shape_fixture(msg: &Message) -> anyhow::Result<bool> {
        if crate::features::voice::types::VoiceMedia::from_message(msg).is_some() {
            Self::require_selected_voice_media_shape_fixture(msg)?;
            return Ok(true);
        }
        if msg.text() != Some("/transcribe") {
            return Ok(false);
        }
        Self::require_voice_message_base_fixture(msg)?;
        ensure!(
            matches!(
                crate::telegram::router::parse_bot_command_with_usernames(msg, std::iter::empty()),
                Some(crate::telegram::commands::Command::Transcribe)
            ),
            "selected command parse mismatch"
        );
        let reply = msg
            .reply_to_message()
            .context("selected manual voice requires reply")?;
        ensure!(
            reply.chat.id == msg.chat.id,
            "selected manual voice foreign reply"
        );
        Self::require_selected_voice_media_shape_fixture(reply)?;
        Ok(true)
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_text_owner_fixture(
        &self,
        config: &Config,
    ) -> anyhow::Result<()> {
        let gate = self
            .search_revision
            .as_ref()
            .context("missing selected exact revision gate")?;
        let plan = gate.audited_shadow_plan_for_test()?;
        ensure!(
            (u8::from(plan.ingress_receipt_v7)
                + u8::from(plan.ingress_receipt_v8)
                + u8::from(plan.ingress_receipt_v9)
                + u8::from(plan.ingress_receipt_v10)
                + u8::from(plan.ingress_receipt_v11)
                + u8::from(plan.ingress_receipt_v12)
                == 1)
                && plan.full_cursed_fixture()
                && self
                    .personal_words
                    .as_ref()
                    .is_some_and(|p| p.base_plan().is_ok_and(|base| base == plan))
                && self.url_evidence
                && self
                    .derived
                    .as_ref()
                    .is_some_and(|d| d.supports_gemma2_worker() && d.is_shadow_retention_fixture()),
            "selected first text requires exact full66 receipt owner"
        );
        plan.require_shadow_retention_profile(config, self.chat_id)?;
        ensure!(
            config.chat_allows(self.chat_id, |c| c.ingest)
                && !config.chat_allows(self.chat_id, |c| c.moderation),
            "selected receipt requires archive scope"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_receipt_version_fixture(
        &self,
        config: &Config,
        durable: bool,
    ) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(
            !plan.ingress_receipt_v9
                && !plan.ingress_receipt_v10
                && !plan.ingress_receipt_v11
                && !plan.ingress_receipt_v12
                && plan.ingress_receipt_v8 == durable,
            "selected receipt version/owner mismatch"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_mixed_v9_fixture(&self, config: &Config) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(plan.ingress_receipt_v9, "mixed receipt requires v9 owner");
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_mixed_v10_fixture(&self, config: &Config) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(plan.ingress_receipt_v10, "mixed receipt requires v10 owner");
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_edit_fixture(
        &self,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(
            plan.ingress_receipt_v10 || plan.ingress_receipt_v11 || plan.ingress_receipt_v12,
            "selected edit requires v10/v11 owner"
        );
        ensure!(
            msg.chat.id.0 == self.chat_id && !msg.chat.is_private(),
            "out-of-scope selected edit"
        );
        Self::require_selected_edit_shape_fixture(msg)
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn require_existing_selected_edit_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<bool> {
        self.require_selected_edit_fixture(msg, config)?;
        self.require_layout(tx).await?;
        let old = old_row(tx, self.chat_id, msg.id.0)
            .await?
            .context("selected edit refuses missing original")?;
        let original = crate::telegram::entities::deserialize_stored_message(old.raw)
            .context("selected original cannot be decoded")?;
        Self::require_standalone_text_shape_fixture(&original, true)?;
        let user = msg.from.as_ref().context("missing selected sender")?;
        ensure!(
            original.id == msg.id
                && original.chat.id == msg.chat.id
                && original.date == msg.date
                && original.from.as_ref().is_some_and(|u| u.id == user.id)
                && old.user_id == i64::try_from(user.id.0).ok()
                && old.text.is_some()
                && original.text().is_some_and(|text| !text.trim().is_empty()),
            "selected edit original identity/shape mismatch"
        );
        let edited = crate::telegram::entities::timestamp_to_chrono(
            *msg.edit_date().context("missing selected edit version")?,
        );
        ensure!(
            original
                .edit_date()
                .copied()
                .map(crate::telegram::entities::timestamp_to_chrono)
                == old.edited,
            "selected original revision mismatch"
        );
        Ok(old.edited.is_none_or(|previous| edited > previous))
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn apply_selected_edit_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        let teloxide::types::UpdateKind::EditedMessage(msg) = &update.kind else {
            anyhow::bail!("not selected edited message")
        };
        let expected_applied = self
            .require_existing_selected_edit_fixture(tx, msg, config)
            .await?;
        // Same input as ArchiveIngressStore::edited_message, which intentionally
        // supplies no update sequence to archive storage. The typed receipt owns it.
        let prepared =
            self.prepare_archive_write(msg, config, ArchiveInput::Incoming { update: None })?;
        let outcome = self
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            !outcome.inserted && outcome.applied == expected_applied,
            "selected edit outcome differs from ordered existing revision"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) fn require_selected_mixed_v11_fixture(&self, config: &Config) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(
            plan.ingress_receipt_v11
                && config.voice.enabled
                && !config.voice.auto_transcribe
                && config.chat_allows(self.chat_id, |c| c.voice),
            "mixed receipt requires v11 manual voice owner"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) fn require_selected_mixed_v12_fixture(&self, config: &Config) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        ensure!(
            plan.ingress_receipt_v12
                && config.voice.enabled
                && !config.voice.auto_transcribe
                && config.chat_allows(self.chat_id, |c| c.voice),
            "mixed receipt requires v12 stats/voice owner"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) fn require_selected_voice_fixture(
        &self,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<()> {
        let plan = self
            .search_revision
            .as_ref()
            .context("missing selected revision owner")?
            .audited_shadow_plan_for_test()?;
        if plan.ingress_receipt_v12 {
            self.require_selected_mixed_v12_fixture(config)?;
        } else {
            self.require_selected_mixed_v11_fixture(config)?;
        }
        ensure!(
            msg.chat.id.0 == self.chat_id && Self::selected_voice_or_manual_shape_fixture(msg)?,
            "unsupported selected voice message"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    async fn selected_manual_media_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<crate::features::voice::types::VoiceMedia> {
        let requested = Self::require_selected_voice_media_shape_fixture(
            msg.reply_to_message()
                .context("selected manual voice requires reply")?,
        )?;
        ensure!(
            crate::features::voice::asr::staged_media_supported(config, &requested),
            "unsupported selected manual ASR media format"
        );
        let stored =
            crate::features::voice::pipeline::read_staged_voice_source(tx, &requested).await?;
        let authoritative = Self::require_selected_voice_media_shape_fixture(&stored)?;
        ensure!(
            authoritative == requested,
            "selected manual source identity mismatch"
        );
        Ok(authoritative)
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn require_first_voice_absent_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.require_selected_voice_fixture(msg, config)?;
        self.require_layout(tx).await?;
        ensure!(
            old_row(tx, self.chat_id, msg.id.0).await?.is_none(),
            "selected voice/command refuses existing message identity"
        );
        if msg.text().is_some() {
            self.selected_manual_media_fixture(tx, msg, config).await?;
        }
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn apply_selected_voice_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected voice source")
        };
        Self::require_selected_voice_media_shape_fixture(msg)?;
        self.require_first_voice_absent_fixture(tx, msg, config)
            .await?;
        let prepared = self.prepare_archive_write(
            msg,
            config,
            ArchiveInput::Incoming {
                update: Some(i64::from(update.id.0)),
            },
        )?;
        let outcome = self
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "selected voice source archive insertion failed"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice"))]
    pub(crate) async fn apply_selected_manual_voice_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<crate::features::voice::types::VoiceMedia> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected manual command")
        };
        ensure!(
            msg.text() == Some("/transcribe"),
            "not selected manual voice command"
        );
        self.require_first_voice_absent_fixture(tx, msg, config)
            .await?;
        let media = self.selected_manual_media_fixture(tx, msg, config).await?;
        let prepared = self.prepare_archive_write(
            msg,
            config,
            ArchiveInput::Incoming {
                update: Some(i64::from(update.id.0)),
            },
        )?;
        let outcome = self
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "selected manual voice command archive insertion failed"
        );
        Ok(media)
    }
    #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn apply_selected_stats_command_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.require_selected_mixed_v12_fixture(config)?;
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected stats command")
        };
        // Full reply semantics remain in the existing command key and incoming
        // archive projector. First-seen command identity is the sole supported
        // fixture effect; do not adopt earlier archive rows or edited commands.
        ensure!(
            msg.edit_date().is_none()
                && msg.text().is_some()
                && old_row(tx, self.chat_id, msg.id.0).await?.is_none(),
            "selected stats command requires fresh archived message"
        );
        let prepared = self.prepare_archive_write(
            msg,
            config,
            ArchiveInput::Incoming {
                update: Some(i64::from(update.id.0)),
            },
        )?;
        let outcome = self
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "selected stats command archive insertion failed"
        );
        Ok(())
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn validate_selected_text_layout_fixture(&self) -> anyhow::Result<()> {
        let conn = self.db.connect()?;
        enable_archive_fk(&conn).await?;
        self.require_layout(&conn).await
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn require_selected_first_text_fixture(
        &self,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.require_selected_text_owner_fixture(config)?;
        ensure!(
            msg.chat.id.0 == self.chat_id && !msg.chat.is_private(),
            "out of scope selected text"
        );
        Self::require_first_text_shape_fixture(msg, true)
    }
    #[cfg(test)]
    pub(crate) async fn lock_first_text_fixture(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.lock().await
    }
    #[cfg(test)]
    pub(crate) async fn require_first_text_connection_fixture(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<()> {
        enable_archive_fk(conn).await
    }
    #[cfg(test)]
    pub(crate) async fn require_first_text_absent_for_stage_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
        selected: bool,
    ) -> anyhow::Result<()> {
        if selected {
            #[cfg(feature = "search-turso")]
            self.require_selected_first_text_fixture(msg, config)?;
            #[cfg(not(feature = "search-turso"))]
            anyhow::bail!("selected first text requires revision owner");
        } else {
            self.require_plain_first_text_fixture(msg, config)?;
        }
        self.require_layout(tx).await?;
        if !selected {
            ensure!(
                !crate::db::native_decision_change::has_closure(tx).await?,
                "first text effect refuses Decision closure"
            );
        }
        Self::require_first_text_absent_on(tx, self.chat_id, msg.id.0).await
    }

    /// Same exact archive identity lookup as the selected first-text effect,
    /// no scan of historical inbox payloads. Scope and full owner layout
    /// must already have been independently checked by the caller.
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) async fn require_first_text_absent_on(
        conn: &Connection,
        chat: i64,
        message: i32,
    ) -> anyhow::Result<()> {
        ensure!(
            old_row(conn, chat, message).await?.is_none(),
            "first text effect refuses existing message identity"
        );
        Ok(())
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn verify_actual_mock_first_text_on(
        conn: &Connection,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<()> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("actual committed archive update kind differs")
        };
        let p = project_archive_message(msg, None)?;
        let old = old_row(conn, msg.chat.id.0, msg.id.0)
            .await?
            .context("actual committed archive row absent")?;
        ensure!(
            old.user_id == p.user_id
                && old.text == p.text
                && old.raw == p.raw_json
                && old.edited.is_none()
                && old.poll_update_id.is_none(),
            "actual committed archive row differs"
        );
        let mut rows = conn.query("SELECT status,attempts,embedding,embedding_model FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=?",(msg.chat.id.0,i64::from(msg.id.0))).await?;
        let row = rows
            .next()
            .await?
            .context("actual committed Gemma row absent")?;
        ensure!(
            row.get::<String>(0)? == "pending"
                && row.get::<i64>(1)? == 0
                && matches!(row.get_value(2)?, Value::Null)
                && matches!(row.get_value(3)?, Value::Null)
                && rows.next().await?.is_none(),
            "actual committed Gemma pending differs"
        );
        Ok(())
    }
    /// Authored actual synthetic first public plain bot confirmation only.
    /// This does not admit a route, send Telegram requests or accept an
    /// incoming update, edits, rich content, reply metadata or media.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    fn require_actual_health_text_shape(msg: &Message, chat: i64, bot: i64) -> anyhow::Result<()> {
        ensure!(
            (bot, chat) == (123456, -1004242)
                && crate::telegram::archive::eligible(
                    msg,
                    chat,
                    Some(bot),
                    crate::telegram::service_messages::MessageAudience::Public,
                )
                && msg.edit_date().is_none()
                && msg.text().is_some_and(|text| !text.trim().is_empty())
                && msg.entities().is_none_or(|entities| entities.is_empty())
                && crate::telegram::rich_content::rich_message(msg).is_none()
                && !msg.is_automatic_forward()
                && msg.forward_origin().is_none()
                && msg.sender_chat.is_none()
                && msg.via_bot.is_none()
                && msg.reply_to_message().is_none()
                && msg.external_reply().is_none()
                && msg.quote().is_none()
                && msg.reply_to_story().is_none()
                && msg.business_connection_id().is_none()
                && msg.poll().is_none()
                && crate::telegram::url_targets::extract_message_evidence(msg).is_empty(),
            "unsupported actual health confirmed text shape"
        );
        identity::validate_message_user_ids(msg)
    }

    /// The caller holds the independently checked actual synthetic health
    /// phase, same-owner immediate transaction, and opaque confirmation.
    /// Only the pre-existing confirmed-text reducer is executed. No
    /// provider, generic writer, cursor/terminal or checkpoint escapes.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn apply_actual_v4_confirmed_health_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        msg: &Message,
        config: &Config,
    ) -> anyhow::Result<crate::db::personal_words::ActualHealthPersonalEffect> {
        owner.require_health_archive_transition()?;
        let (bot, chat) = owner.health_archive_identity()?;
        let floors = owner.require_plain_text_archive_config(config)?;
        ensure!(
            personal.matches_actual_v4(&owner)
                && revision.matches_actual_v4(&owner)
                && personal.chat() == chat
                && floors.0 == chat,
            "actual health archive owner/scope mismatch"
        );
        Self::require_actual_health_text_shape(msg, chat, bot)?;
        let repo = Self::actual_full66_ephemeral_repository(owner.db(), floors, personal, revision);
        repo.require_confirmed_text(msg, config, bot, None)?;
        repo.require_layout(tx).await?;
        Self::require_first_text_absent_on(tx, chat, msg.id.0).await?;
        crate::db::url_evidence::embedded::validate_foreign_keys(tx).await?;
        repo.derived
            .as_ref()
            .context("missing actual derived effects")?
            .validate_foreign_keys(tx)
            .await?;
        let prepared =
            repo.prepare_archive_write(msg, config, ArchiveInput::ConfirmedText { reply: None })?;
        ensure!(
            prepared.outgoing
                && prepared.confirmed_text
                && prepared.update.is_none()
                && prepared.edited.is_none()
                && !prepared.poll_path
                && prepared.p.user_id == Some(bot)
                && prepared.p.source_channel_id.is_none()
                && prepared.p.source_message_id.is_none()
                && prepared.p.reply_to_message_id.is_none()
                && prepared.p.reply_to_user_id.is_none()
                && prepared.p.sender_chat_id.is_none()
                && prepared.p.via_bot_id.is_none()
                && !prepared.p.is_forwarded
                && !prepared.p.is_automatic_forward
                && !prepared.p.has_links
                && !prepared.p.has_photo
                && !prepared.p.has_video
                && !prepared.p.has_document
                && !prepared.p.has_audio
                && !prepared.p.has_voice
                && !prepared.p.has_sticker
                && !prepared.p.has_animation,
            "actual confirmed health projected non-plain effect"
        );
        // Outgoing created_at is the exact Telegram message date, not the
        // transaction clock. The activity reducer uses that persisted day.
        let proof = crate::db::personal_words::ActualHealthPersonalEffect::capture(
            tx,
            repo.personal_words
                .as_ref()
                .context("missing actual health personal owner")?,
            bot,
            prepared
                .p
                .text
                .as_deref()
                .context("missing actual confirmed text")?,
            crate::telegram::entities::timestamp_to_chrono(msg.date),
        )
        .await?;
        let outcome = repo
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "actual health must insert one fresh confirmed archive row"
        );
        proof.verify_on(tx).await?;
        Self::verify_actual_v4_confirmed_health_on(tx, msg).await?;
        owner.require_health_archive_transition()?;
        Ok(proof)
    }

    /// Exact affected archive row and forbidden per-message children,
    /// checked both before commit and after conclusive caller-held commit.
    /// Caller separately validates the rest of the closed owner/checkpoint.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn verify_actual_v4_confirmed_health_on(
        conn: &Connection,
        msg: &Message,
    ) -> anyhow::Result<()> {
        Self::require_actual_health_text_shape(msg, -1004242, 123456)?;
        let p = project_archive_message(msg, None)?;
        let chat = msg.chat.id.0;
        let id = i64::from(msg.id.0);
        let old = old_row(conn, chat, msg.id.0)
            .await?
            .context("actual confirmed health row absent")?;
        ensure!(
            old.user_id == p.user_id
                && old.text == p.text
                && old.raw == p.raw_json
                && old.edited.is_none()
                && old.poll_update_id.is_none()
                && old.poll_options.is_none(),
            "actual confirmed health row differs"
        );
        let mut rows = conn.query("SELECT created_at,updated_at,edit_count,source_channel_id,source_message_id,reply_to_message_id,reply_to_user_id,sender_chat_id,via_bot_id,is_automatic_forward,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded FROM telegram_messages WHERE chat_id=?1 AND message_id=?2", (chat,id)).await?;
        let row = rows
            .next()
            .await?
            .context("actual confirmed health row absent")?;
        ensure!(
            row.get::<String>(0)?
                == time_text(crate::telegram::entities::timestamp_to_chrono(msg.date))
                && row.get::<i64>(2)? == 0,
            "actual confirmed health clock or edit count differs"
        );
        parse_time(&row.get::<String>(1)?)?;
        for index in 3..9 {
            ensure!(
                matches!(row.get_value(index)?, Value::Null),
                "actual health unexpected source/reply reference"
            );
        }
        for index in 9..19 {
            ensure!(
                matches!(row.get_value(index)?, Value::Integer(0)),
                "actual health unexpected archive flag"
            );
        }
        ensure!(
            rows.next().await?.is_none(),
            "duplicate actual health archive row"
        );
        drop(rows);
        let mut rows = conn.query("SELECT EXISTS(SELECT 1 FROM telegram_message_edits WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_message_embeddings WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_message_embeddings_gemma WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM sticker_message_embeddings WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_qr_scan_jobs WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=?2 UNION ALL SELECT 1 FROM telegram_message_url_evidence_runs WHERE chat_id=?1 AND message_id=?2)", (chat,id)).await?;
        let row = rows
            .next()
            .await?
            .context("actual health child verification absent")?;
        ensure!(
            matches!(row.get_value(0)?, Value::Integer(0)) && rows.next().await?.is_none(),
            "unexpected actual health derived row or history"
        );
        Ok(())
    }

    /// Ephemeral archive binding for the single retained mock effect. Do not
    /// return a general repository or invoke any initializer/DDL.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn apply_actual_mock_first_text_on(
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<crate::db::personal_words::ActualMockPersonalEffect> {
        let (chat, message_floor, edit_floor, qr, shadow, gemma) =
            admission.require_plain_text_archive_config(config)?;
        ensure!(
            personal.matches_actual_mock(&admission)
                && revision.matches_actual_mock(&admission)
                && personal.chat() == chat,
            "actual personal/revision owner mismatch"
        );
        Self::apply_actual_full66_first_text_held(
            admission.db(),
            (chat, message_floor, edit_floor, qr, shadow, gemma),
            personal,
            revision,
            tx,
            update,
            config,
        )
        .await
    }

    /// Only the v4 in-flight owner's exact current receipt transaction can
    /// bind the shared archive reducer. No generic repository escapes.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn apply_actual_v4_first_text_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<crate::db::personal_words::ActualMockPersonalEffect> {
        owner.require_observed_transition()?;
        let floors = owner.require_plain_text_archive_config(config)?;
        ensure!(
            personal.matches_actual_v4(&owner)
                && revision.matches_actual_v4(&owner)
                && personal.chat() == floors.0,
            "actual v4 personal/revision owner mismatch"
        );
        Self::apply_actual_full66_first_text_held(
            owner.db(),
            floors,
            personal,
            revision,
            tx,
            update,
            config,
        )
        .await
    }

    /// Same exact full66 archive/derived/personal repository shape for the
    /// held ingress reducer and the separately guarded actual Gemma worker.
    /// No public repository, DDL, open-path, or transaction escapes here.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    fn actual_full66_ephemeral_repository(
        db: &turso::Database,
        (chat, message_floor, edit_floor, qr, shadow, gemma): (i64, i64, i64, i64, i64, i64),
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
    ) -> Self {
        Self {
            db: db.clone(),
            gate: Mutex::new(()),
            chat_id: chat,
            message_id_floor: message_floor,
            edit_id_floor: edit_floor,
            url_evidence: true,
            derived: Some(derived::DerivedRevisionEffects::with_actual_mock_floors(
                qr, shadow, gemma,
            )),
            personal_words: Some(personal),
            search_revision: Some(revision),
        }
    }

    /// Common previously qualified actual first-text reducer, reachable
    /// only after one of the distinct checked owner wrappers. The exact
    /// same archive, personal/activity, URL/Gemma and revision operations
    /// remain in the caller's held receipt transaction.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    async fn apply_actual_full66_first_text_held(
        db: &turso::Database,
        (chat, message_floor, edit_floor, qr, shadow, gemma): (i64, i64, i64, i64, i64, i64),
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<crate::db::personal_words::ActualMockPersonalEffect> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("actual mock first text requires message")
        };
        Self::require_first_text_shape(msg, false)?;
        Self::require_first_text_absent_on(tx, chat, msg.id.0).await?;
        let repo = Self::actual_full66_ephemeral_repository(
            db,
            (chat, message_floor, edit_floor, qr, shadow, gemma),
            personal,
            revision,
        );
        crate::db::url_evidence::embedded::validate_foreign_keys(tx).await?;
        repo.derived
            .as_ref()
            .context("missing actual derived effects")?
            .validate_foreign_keys(tx)
            .await?;
        let prepared = repo.prepare_archive_write(
            msg,
            config,
            ArchiveInput::Incoming {
                update: Some(i64::from(update.id.0)),
            },
        )?;
        ensure!(
            !prepared.p.has_links
                && !prepared.p.has_photo
                && !prepared.p.has_video
                && !prepared.p.has_document
                && !prepared.p.has_audio
                && !prepared.p.has_voice
                && !prepared.p.has_sticker
                && !prepared.p.has_animation
                && prepared.p.source_channel_id.is_none(),
            "actual plain text projected non-text effect"
        );
        let expected = crate::db::personal_words::ActualMockPersonalEffect::capture(
            tx,
            repo.personal_words
                .as_ref()
                .context("missing actual personal owner")?,
            prepared.p.user_id.context("missing actual actor")?,
            prepared
                .p
                .text
                .as_deref()
                .context("missing actual projected text")?,
            prepared.now,
        )
        .await?;
        let outcome = repo
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "actual mock text must insert exact archive row"
        );
        expected.verify_on(tx).await?;
        Ok(expected)
    }
    #[cfg(test)]
    pub(crate) async fn apply_first_text_effect_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.apply_first_text_for_stage_fixture(tx, update, config, false)
            .await
    }
    #[cfg(test)]
    pub(crate) async fn apply_first_text_for_stage_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
        selected: bool,
    ) -> anyhow::Result<()> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("unsupported first text effect")
        };
        self.require_first_text_absent_for_stage_fixture(tx, msg, config, selected)
            .await?;
        let prepared = self.prepare_archive_write(
            msg,
            config,
            ArchiveInput::Incoming {
                update: Some(i64::from(update.id.0)),
            },
        )?;
        let outcome = self
            .persist_prepared_archive_write(tx, msg, config, prepared)
            .await?;
        ensure!(
            outcome.inserted && outcome.applied,
            "first text effect must insert exact archive row"
        );
        Ok(())
    }

    /// Explicit staged equivalent of the PG live poll update handler.
    /// No Telegram I/O; scope and verified bot identity remain caller-owned.
    pub async fn apply_poll_update(
        &self,
        update: &teloxide::types::Update,
        bot_id: i64,
        config: &Config,
    ) -> anyhow::Result<usize> {
        ensure!(
            bot_id > 0 && config.chat_allows(self.chat_id, |c| c.ingest),
            "poll update requires verified bot and ingest scope"
        );
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if let Some(gate) = self.shadow_retention_gate_for_test()? {
            gate.audited_shadow_plan_for_test()?
                .require_shadow_retention_profile(config, self.chat_id)?;
        }
        if !matches!(
            update.kind,
            teloxide::types::UpdateKind::Poll(_) | teloxide::types::UpdateKind::PollAnswer(_)
        ) {
            return Ok(0);
        }
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let mut store = PollTransaction::new(&tx, Utc::now())?
            .with_personal_words(self.personal_words.as_ref());
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if let Some(gate) = self.shadow_retention_gate_for_test()? {
            store = store
                .with_decision_revision_for_test(self.chat_id, gate)
                .await?;
        }
        let changed = projection_store::apply_live_update(&mut store, update, bot_id, |chat| {
            chat == self.chat_id && config.chat_allows(chat, |c| c.ingest)
        })
        .await?;
        crate::db::personal_words::ensure_current(&tx, self.personal_words.as_ref()).await?;
        tx.commit().await?;
        Ok(changed)
    }

    /// Explicit bounded maintenance for the same dedicated native file.
    /// It shares the repository gate and cannot touch an unrelated chat.
    pub async fn maintain_polls(&self, config: &Config) -> anyhow::Result<MaintenanceReport> {
        ensure!(
            config.chat_allows(self.chat_id, |c| c.ingest),
            "poll maintenance requires ingest scope"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        self.require_layout(&conn).await?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if let Some(gate) = self.shadow_retention_gate_for_test()? {
            gate.audited_shadow_plan_for_test()?
                .require_shadow_retention_profile(config, self.chat_id)?;
            return poll_maintenance::maintain_with_revision_for_test(
                &mut conn,
                &[self.chat_id],
                Utc::now(),
                gate,
            )
            .await;
        }
        poll_maintenance::maintain_with_personal_words(
            &mut conn,
            &[self.chat_id],
            Utc::now(),
            self.personal_words.as_ref(),
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn append_history(
    conn: &Connection,
    chat: i64,
    id: i32,
    user: Option<i64>,
    old_text: Option<&str>,
    new_text: Option<&str>,
    old_raw: &serde_json::Value,
    new_raw: &serde_json::Value,
    edited: DateTime<Utc>,
    now: DateTime<Utc>,
    backfill_only: bool,
) -> anyhow::Result<()> {
    let timestamp = time_text(edited);
    let mut rows=conn.query("SELECT edited_at,old_raw_json,new_raw_json FROM telegram_message_edits WHERE chat_id=? AND message_id=?",
        (chat,i64::from(id))).await?;
    while let Some(row) = rows.next().await? {
        if backfill_only {
            return Ok(());
        }
        if row.get::<String>(0)? == timestamp
            && matches!(row.get_value(1)?,Value::Text(v) if serde_json::from_str::<serde_json::Value>(&v).ok().as_ref()==Some(old_raw))
            && serde_json::from_str::<serde_json::Value>(&row.get::<String>(2)?)? == *new_raw
        {
            return Ok(());
        }
    }
    drop(rows);
    conn.execute("INSERT INTO telegram_message_edits (chat_id,message_id,user_id,old_text,new_text,old_raw_json,new_raw_json,edited_at,observed_at) VALUES (?,?,?,?,?,?,?,?,?)",
        params_from_iter(vec![Value::Integer(chat),Value::Integer(i64::from(id)),nullable_int(user),nullable_text(old_text),
        nullable_text(new_text),text_value(&serde_json::to_string(old_raw)?),text_value(&serde_json::to_string(new_raw)?),
        text_value(&timestamp),text_value(&time_text(now))])).await?;
    conn.execute(
        "UPDATE telegram_messages SET edit_count=edit_count+1 WHERE chat_id=? AND message_id=?",
        (chat, i64::from(id)),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    mod derived_archive;
    mod derived_worker_lifecycle;
    mod gemma_worker_lifecycle;
    mod imported_runtime;
    mod membership_archive;
    mod ordinary_profile;
    mod poll_archive;
    mod reaction_archive;
    use serde_json::json;
    const CHAT: i64 = -1002;
    const MSG_FLOOR: i64 = 800;
    const EDIT_FLOOR: i64 = 700;
    fn fixture_config() -> Config {
        let mut c = crate::config::test_config();
        c.new_user_audit_enabled = true;
        c.chat_retrieval_embeddings_enabled = false;
        c
    }
    // Complete read-only source table shape used for reply_to_bot lookup;
    // no job creation or claim operation exists in this archive repository.
    const COMMENT_JOBS_FIXTURE_DDL:&str="CREATE TABLE post_comment_jobs (
      id INTEGER PRIMARY KEY AUTOINCREMENT, discussion_chat_id INTEGER NOT NULL, discussion_message_id INTEGER NOT NULL,
      source_channel_id INTEGER NOT NULL, source_message_id INTEGER NOT NULL, cleaned_post_text TEXT NOT NULL,
      status TEXT NOT NULL, error TEXT, bot_comment_message_id INTEGER, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
      attempts INTEGER NOT NULL,next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,error_kind TEXT,
      image_file_id TEXT,image_file_unique_id TEXT,sent_at TEXT,sending_started_at TEXT,operator_retry_only INTEGER NOT NULL,
      lease_reclaim_count INTEGER NOT NULL, UNIQUE(discussion_chat_id,discussion_message_id),UNIQUE(source_channel_id,source_message_id)
    )";
    fn fixture(id: i32, edit: Option<i64>, body: Option<&str>) -> Message {
        let mut v = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
            "from":{"id":9876543210_u64,"is_bot":false,"first_name":"Fixture","username":"fixture_user"}});
        if let Some(edit) = edit {
            v["edit_date"] = json!(edit);
        }
        if let Some(body) = body {
            v["text"] = json!(body);
        } else {
            v["photo"] = json!([{"file_id":"synthetic-file","file_unique_id":"unique","width":1,"height":1}]);
        }
        serde_json::from_value(v).unwrap()
    }
    fn sequence() -> Vec<(Message, bool, bool)> {
        vec![
            (fixture(1, None, Some("первый")), true, true),
            (fixture(1, None, Some("первый")), false, true),
            (fixture(1, Some(1700000100), Some("новый")), false, true),
            (fixture(1, Some(1700000100), Some("повтор")), false, false),
            (fixture(1, Some(1700000050), Some("старый")), false, false),
            (fixture(1, None, Some("первый")), false, false),
            (
                fixture(2, Some(1700000200), Some("edit before original")),
                true,
                true,
            ),
            (fixture(2, None, Some("late original")), false, false),
            (fixture(2, None, Some("late original")), false, false),
            (fixture(3, None, None), true, true),
            (fixture(3, Some(1700000300), Some("")), false, true),
        ]
    }
    fn fixture_path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "anatase-archive-{}-{}.db",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap()
        ))
    }
    async fn prepare(path: &Path) {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MESSAGES_DDL, ()).await.unwrap();
        conn.execute(NATIVE_EDITS_DDL, ()).await.unwrap();
        for ddl in [
            NATIVE_USER_PROFILES_DDL,
            NATIVE_USERNAME_ALIASES_DDL,
            NATIVE_CHAT_USERS_DDL,
            NATIVE_PROFILE_REFRESH_INTENTS_DDL,
            COMMENT_JOBS_FIXTURE_DDL,
        ] {
            conn.execute(ddl, ()).await.unwrap();
        }
        // Mirrors the independent migration tool's installed high-water floors.
        conn.execute("INSERT INTO sqlite_sequence(name,seq) VALUES ('telegram_messages',?),('telegram_message_edits',?)",
            (MSG_FLOOR,EDIT_FLOOR)).await.unwrap();
    }
    #[cfg(feature = "search-turso")]
    async fn exercise_native_exact_shadow(pool: Option<&PgPool>) {
        use crate::features::{
            chat_retrieval::literal_variants, lexical_profile::fixture_whole_word_profile,
            search::types::ResearchPlan,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shadow-exact.db");
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let mut config = fixture_config();
        let now = DateTime::from_timestamp(1700000000, 0).unwrap();
        let mut fixtures = vec![
            (1, "fooC++bar"),
            (2, "Sigma: Σσς"),
            (3, "строка [тест]"),
            (4, "skip C++"),
            (5, "skip C++"),
            (6, "skip C++"),
            (7, "skip C++"),
            (8, "literal \\.*"),
            (24, "cutoff"),
            (25, "skip"),
            (26, "skip"),
            (27, "ς"),
            (28, "σ"),
            (29, "Σ"),
            (31, "unknown"),
        ];
        fixtures.extend((10..=23).map(|id| (id, "C++ repeated")));
        for (id, body) in fixtures {
            let msg = fixture(id, None, Some(body));
            repo.persist_incoming(&msg, &config, None).await.unwrap();
            if let Some(pool) = pool {
                save_telegram_message(pool, &msg, &config).await.unwrap();
            }
        }
        let mut bot_message = serde_json::to_value(fixture(30, None, Some("skip"))).unwrap();
        bot_message["from"]["id"] = json!(9876543211_u64);
        bot_message["from"]["is_bot"] = json!(true);
        let bot_message: Message = serde_json::from_value(bot_message).unwrap();
        repo.persist_incoming(&bot_message, &config, None)
            .await
            .unwrap();
        if let Some(pool) = pool {
            save_telegram_message(pool, &bot_message, &config)
                .await
                .unwrap();
        }
        config.chat_retrieval_shadow_enabled = true;
        let conn = repo.connect().unwrap();
        // Both normal archive writers stamp their own actual ingest clock;
        // align the synthetic fixture once so age and tie behavior are tested
        // independently of the elapsed time between the two writes.
        conn.execute(
            "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2",
            (time_text(now), CHAT),
        )
        .await
        .unwrap();
        if let Some(pg) = pool {
            sqlx::query("UPDATE telegram_messages SET created_at=$1 WHERE chat_id=$2")
                .bind(now)
                .bind(CHAT)
                .execute(pg)
                .await
                .unwrap();
        }
        let cutoff = now - chrono::Duration::days(config.chat_retrieval_window_days);
        let fractional = now - chrono::Duration::microseconds(164741003919);
        conn.execute(
            "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id=31",
            (time_text(fractional), CHAT),
        )
        .await
        .unwrap();
        if let Some(pool) = pool {
            sqlx::query(
                "UPDATE telegram_messages SET created_at=$1 WHERE chat_id=$2 AND message_id=31",
            )
            .bind(fractional)
            .bind(CHAT)
            .execute(pool)
            .await
            .unwrap();
        }
        conn.execute(
            "UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id=24",
            (time_text(cutoff), CHAT),
        )
        .await
        .unwrap();
        conn.execute(
            "UPDATE telegram_messages SET user_id=NULL WHERE chat_id=?1 AND message_id=25",
            (CHAT,),
        )
        .await
        .unwrap();
        conn.execute(
            "UPDATE telegram_messages SET text=NULL WHERE chat_id=?1 AND message_id=26",
            (CHAT,),
        )
        .await
        .unwrap();
        if let Some(pool) = pool {
            sqlx::query(
                "UPDATE telegram_messages SET created_at=$1 WHERE chat_id=$2 AND message_id=24",
            )
            .bind(cutoff)
            .bind(CHAT)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query(
                "UPDATE telegram_messages SET user_id=NULL WHERE chat_id=$1 AND message_id=25",
            )
            .bind(CHAT)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query(
                "UPDATE telegram_messages SET text=NULL WHERE chat_id=$1 AND message_id=26",
            )
            .bind(CHAT)
            .execute(pool)
            .await
            .unwrap();
        }
        // Same instant for the repeated candidates (stable ID tiebreaker).
        for (id, deleted, spam, forward, old) in [
            (4, true, false, false, false),
            (5, false, true, false, false),
            (6, false, false, true, false),
            (7, false, false, false, true),
        ] {
            let created = if old {
                cutoff - chrono::Duration::microseconds(1)
            } else {
                now
            };
            conn.execute("UPDATE telegram_messages SET deleted_by_bot_at=?1,spam_marked_at=?2,is_automatic_forward=?3,created_at=?4 WHERE chat_id=?5 AND message_id=?6",turso::params![deleted.then(||time_text(now)),spam.then(||time_text(now)),i64::from(forward),time_text(created),CHAT,i64::from(id)]).await.unwrap();
            if let Some(pool) = pool {
                sqlx::query("UPDATE telegram_messages SET deleted_by_bot_at=$1,spam_marked_at=$2,is_automatic_forward=$3,created_at=$4 WHERE chat_id=$5 AND message_id=$6").bind(deleted.then_some(now)).bind(spam.then_some(now)).bind(forward).bind(created).bind(CHAT).bind(id).execute(pool).await.unwrap();
            }
        }
        let plan = ResearchPlan {
            chat_lexical_terms: vec![
                "C++".into(),
                "Σ".into(),
                "[тест]".into(),
                "\\.*".into(),
                "unknown".into(),
                "skip".into(),
                "cutoff".into(),
                "ς".into(),
            ],
            ..Default::default()
        };
        let profile = fixture_whole_word_profile();
        let groups = repo
            .exact_shadow_candidates(CHAT, &config, profile, &plan, now)
            .await
            .unwrap();
        let variants = plan
            .chat_lexical_terms
            .iter()
            .flat_map(|term| literal_variants(term))
            .collect::<Vec<_>>();
        assert_eq!(groups.len(), variants.len());
        assert_eq!(
            groups[0]
                .iter()
                .map(|row| row.message_id)
                .collect::<Vec<_>>(),
            (12..=23).rev().collect::<Vec<_>>()
        );
        assert!(
            groups
                .iter()
                .flatten()
                .all(|row| ![4, 5, 6, 7].contains(&row.message_id))
        );
        assert!(groups.iter().flatten().any(|row| row.message_id == 2));
        assert!(groups.iter().flatten().any(|row| row.message_id == 3));
        assert!(groups.iter().flatten().any(|row| row.message_id == 8));
        // Independent variant can't be masked by the top-12 cap for C++.
        let skip = variants.iter().position(|v| v == "skip").unwrap();
        assert!(groups[skip].is_empty());
        assert!(
            groups
                .iter()
                .flatten()
                .all(|row| ![4, 5, 6, 7, 25, 26, 30].contains(&row.message_id))
        );
        let fractional_variant = variants.iter().position(|v| v == "unknown").unwrap();
        assert_eq!(
            groups[fractional_variant]
                .iter()
                .map(|r| (r.message_id, r.freshness_score))
                .collect::<Vec<_>>(),
            [(31, 1.9067245823958332)]
        );
        let exact_cutoff = variants.iter().position(|v| v == "cutoff").unwrap();
        assert_eq!(
            groups[exact_cutoff]
                .iter()
                .map(|r| (r.message_id, r.freshness_score))
                .collect::<Vec<_>>(),
            [(24, config.chat_retrieval_window_days as f64)]
        );
        let cap_sigma = variants.iter().position(|v| v == "Σ").unwrap();
        let final_sigma = variants.iter().position(|v| v == "ς").unwrap();
        assert_eq!(
            groups[cap_sigma]
                .iter()
                .map(|r| r.message_id)
                .collect::<Vec<_>>(),
            [29, 28, 2]
        );
        assert_eq!(
            groups[final_sigma]
                .iter()
                .map(|r| r.message_id)
                .collect::<Vec<_>>(),
            [29, 27, 2]
        );
        if let Some(pool) = pool {
            for (variant, actual) in variants.iter().zip(&groups) {
                let expected: Vec<(i32,String,f64)> = sqlx::query_as("SELECT m.message_id,m.text,(extract(epoch from ($1::timestamptz-m.created_at))/86400.0)::double precision FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=$2 AND m.created_at>=$3 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL AND m.is_automatic_forward=false AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,false)=false AND m.text ~* $4 ORDER BY m.created_at DESC,m.message_id DESC LIMIT 12").bind(now).bind(CHAT).bind(cutoff).bind(variant).fetch_all(pool).await.unwrap();
                assert_eq!(
                    actual
                        .iter()
                        .map(|row| (row.message_id, row.text.clone(), row.freshness_score))
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
        assert!(
            repo.exact_shadow_candidates(CHAT + 1, &config, profile, &plan, now)
                .await
                .is_err()
        );
        config.chat_retrieval_shadow_enabled = false;
        assert!(
            repo.exact_shadow_candidates(CHAT, &config, profile, &plan, now)
                .await
                .is_err()
        );
    }

    #[cfg(feature = "search-turso")]
    #[tokio::test]
    async fn native_exact_shadow_literal_candidates() {
        exercise_native_exact_shadow(None).await;
    }

    #[cfg(feature = "search-turso")]
    #[tokio::test]
    #[ignore = "requires fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn native_exact_shadow_actual_pg_differential() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert_eq!(url.scheme(), "postgres");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/archive_mock_fixture");
        assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
        let pool = PgPool::connect(&dsn).await.unwrap();
        let version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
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
        crate::db::migrate(&pool).await.unwrap();
        // A broad numeric oracle independent of Rust's implementation. This
        // catches one-ULP age changes that otherwise alter score/tie ordering.
        let ages: Vec<(i64, f64)> = sqlx::query_as("WITH n AS (SELECT ((i::bigint*9876543210987)%15552000000000)-7776000000000 AS x FROM generate_series(1,10000) i UNION ALL SELECT x FROM (VALUES (-1::bigint),(0),(1),(999999),(1000000),(86399999999),(86400000000),(86400000001),(164741003919)) AS boundary(x)) SELECT x,(extract(epoch from x*interval '1 microsecond')/86400.0)::double precision FROM n").fetch_all(&pool).await.unwrap();
        assert_eq!(ages.len(), 10009);
        for (micros, pg_age) in ages {
            assert_eq!(
                crate::features::chat_retrieval::pg_shadow_age_days(micros).to_bits(),
                pg_age.to_bits(),
                "age {micros}"
            );
        }
        exercise_native_exact_shadow(Some(&pool)).await;
        pool.close().await;
    }

    async fn embedded_snapshot(repo: &TursoArchiveRepository) -> serde_json::Value {
        let conn = repo.connect().unwrap();
        let mut rows=conn.query("SELECT message_id,user_id,text,raw_json,edited_at,edit_count FROM telegram_messages WHERE chat_id=? ORDER BY message_id",(CHAT,)).await.unwrap();
        let mut messages = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            let text = |i| match row.get_value(i).unwrap() {
                Value::Null => None,
                Value::Text(v) => Some(v),
                _ => panic!("invalid fixture value"),
            };
            messages.push(json!([
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                text(2),
                serde_json::from_str::<serde_json::Value>(&row.get::<String>(3).unwrap()).unwrap(),
                text(4).map(|t| parse_time(&t).unwrap().timestamp()),
                row.get::<i64>(5).unwrap()
            ]));
        }
        let mut rows=conn.query("SELECT message_id,user_id,old_text,new_text,old_raw_json,new_raw_json,edited_at FROM telegram_message_edits WHERE chat_id=? ORDER BY message_id,edited_at,id",(CHAT,)).await.unwrap();
        let mut edits = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            let text = |i| match row.get_value(i).unwrap() {
                Value::Null => None,
                Value::Text(v) => Some(v),
                _ => panic!("invalid fixture value"),
            };
            edits.push(json!([
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                text(2),
                text(3),
                serde_json::from_str::<serde_json::Value>(&row.get::<String>(4).unwrap()).unwrap(),
                serde_json::from_str::<serde_json::Value>(&row.get::<String>(5).unwrap()).unwrap(),
                parse_time(&row.get::<String>(6).unwrap())
                    .unwrap()
                    .timestamp()
            ]));
        }
        json!({"messages":messages,"edits":edits})
    }
    async fn run_embedded(path: &Path) -> serde_json::Value {
        prepare(path).await;
        {
            let repo = TursoArchiveRepository::open(path, CHAT, MSG_FLOOR, EDIT_FLOOR)
                .await
                .unwrap();
            for (msg, inserted, applied) in sequence() {
                let out = repo
                    .persist_incoming(&msg, &fixture_config(), None)
                    .await
                    .unwrap();
                assert_eq!((out.inserted, out.applied), (inserted, applied));
            }
        }
        let repo = TursoArchiveRepository::open(path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let before = embedded_snapshot(&repo).await;
        for (msg, _, _) in sequence() {
            assert!(
                !repo
                    .persist_incoming(&msg, &fixture_config(), None)
                    .await
                    .unwrap()
                    .applied
            );
        }
        let after = embedded_snapshot(&repo).await;
        assert_eq!(before, after);
        let conn = repo.connect().unwrap();
        let mut ids = conn
            .query("SELECT min(id),max(id) FROM telegram_messages", ())
            .await
            .unwrap();
        let row = ids.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
            (MSG_FLOOR + 1, MSG_FLOOR + 3)
        );
        drop(ids);
        let mut ids = conn
            .query(
                "SELECT min(id),max(id),count(*) FROM telegram_message_edits",
                (),
            )
            .await
            .unwrap();
        let row = ids.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap()
            ),
            (EDIT_FLOOR + 1, EDIT_FLOOR + 3, 3)
        );
        drop(ids);
        let foreign = TursoArchiveRepository::open(path, CHAT - 1, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        assert!(
            foreign
                .persist_incoming(&fixture(1, None, Some("foreign")), &fixture_config(), None)
                .await
                .is_err()
        );
        assert_eq!(after, embedded_snapshot(&repo).await);
        after
    }
    #[tokio::test]
    async fn archive_row_native_reopen_sequence_floors_and_history() {
        let path = fixture_path();
        let snapshot = run_embedded(&path).await;
        assert_eq!(snapshot["messages"].as_array().unwrap().len(), 3);
        assert!(snapshot["edits"][2][2].is_null());
        assert_eq!(snapshot["edits"][2][3], "");
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn archive_row_generic_and_uninstalled_floors_refused() {
        let path = fixture_path();
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            conn.execute(
                NATIVE_MESSAGES_DDL.replace(
                    "INTEGER PRIMARY KEY AUTOINCREMENT",
                    "INTEGER NOT NULL PRIMARY KEY",
                ),
                (),
            )
            .await
            .unwrap();
            conn.execute(NATIVE_EDITS_DDL, ()).await.unwrap();
        }
        assert!(
            TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
                .await
                .is_err()
        );
        let _ = std::fs::remove_file(path);
        let path = fixture_path();
        prepare(&path).await;
        assert!(
            TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR + 1, EDIT_FLOOR)
                .await
                .is_err()
        );
        assert!(
            TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR + 1)
                .await
                .is_err()
        );
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn archive_row_preserves_imported_id_and_rolls_back_history_failure() {
        let path = fixture_path();
        prepare(&path).await;
        {
            let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
                .await
                .unwrap();
            repo.persist_incoming(
                &fixture(1, None, Some("imported original")),
                &fixture_config(),
                None,
            )
            .await
            .unwrap();
            let conn = repo.connect().unwrap();
            // The test fixture substitutes a migrated source row ID and restores
            // the independently supplied logical source high-water floor.
            conn.execute(
                "UPDATE telegram_messages SET id=42 WHERE chat_id=? AND message_id=1",
                (CHAT,),
            )
            .await
            .unwrap();
            conn.execute(
                "UPDATE sqlite_sequence SET seq=? WHERE name='telegram_messages'",
                (MSG_FLOOR,),
            )
            .await
            .unwrap();
        }
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let before = embedded_snapshot(&repo).await;
        {
            let conn = repo.connect().unwrap();
            conn.execute("CREATE TRIGGER fail_history BEFORE INSERT ON telegram_message_edits BEGIN SELECT RAISE(ABORT,'synthetic history write failure'); END",()).await.unwrap();
        }
        assert!(
            repo.persist_incoming(
                &fixture(1, Some(1700000100), Some("edit")),
                &fixture_config(),
                None
            )
            .await
            .is_err()
        );
        assert_eq!(before, embedded_snapshot(&repo).await);
        {
            let conn = repo.connect().unwrap();
            conn.execute("DROP TRIGGER fail_history", ()).await.unwrap();
        }
        repo.persist_incoming(
            &fixture(1, Some(1700000100), Some("edit")),
            &fixture_config(),
            None,
        )
        .await
        .unwrap();
        repo.persist_incoming(&fixture(2, None, Some("new")), &fixture_config(), None)
            .await
            .unwrap();
        drop(repo);
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let conn = repo.connect().unwrap();
        let mut ids = conn
            .query(
                "SELECT id FROM telegram_messages WHERE chat_id=? ORDER BY message_id",
                (CHAT,),
            )
            .await
            .unwrap();
        assert_eq!(
            ids.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            42
        );
        assert_eq!(
            ids.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            MSG_FLOOR + 1
        );
        assert!(ids.next().await.unwrap().is_none());
        let mut ids = conn
            .query(
                "SELECT id FROM telegram_message_edits WHERE chat_id=? AND message_id=1",
                (CHAT,),
            )
            .await
            .unwrap();
        assert_eq!(
            ids.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            EDIT_FLOOR + 1
        );
        assert!(ids.next().await.unwrap().is_none());
        let _ = std::fs::remove_file(path);
    }

    const ACTOR: i64 = 1234567890123;
    fn activity_sequence() -> Vec<(Message, bool, bool)> {
        let user = |id: i64, name: &str, bot: bool| json!({"id":id,"is_bot":bot,"first_name":"Synthetic","username":name});
        let mut forward = serde_json::to_value(fixture(10, None, Some("forwarded post"))).unwrap();
        forward["from"] = user(777, "channel_helper", false);
        forward["forward_origin"] = json!({"type":"channel","date":1700000000,"chat":{"id":-1008001,"type":"channel","title":"Synthetic source"},"message_id":88});
        let body = "https://example.test/a";
        let mut reply = serde_json::to_value(fixture(11, None, Some(body))).unwrap();
        reply["from"] = user(ACTOR, "Alias_one", false);
        reply["date"] = json!(1700001000);
        reply["reply_to_message"] = forward.clone();
        reply["entities"] = json!([{"type":"url","offset":0,"length":body.len()}]);
        let mut nested = serde_json::to_value(fixture(12, None, Some("nested"))).unwrap();
        nested["from"] = user(ACTOR, "Alias_two", false);
        nested["date"] = json!(1700000900);
        nested["reply_to_message"] = reply.clone();
        let mut bot_message = serde_json::to_value(fixture(99, None, Some("bot reply"))).unwrap();
        bot_message["from"] = user(888, "Helper_bot", true);
        let mut bot_reply = serde_json::to_value(fixture(13, None, Some("reply to bot"))).unwrap();
        bot_reply["from"] = user(ACTOR, "Alias_one", false);
        bot_reply["date"] = json!(1700001000);
        bot_reply["reply_to_message"] = bot_message;
        let mut edited = bot_reply.clone();
        edited["from"] = user(ACTOR, "Alias_three", false);
        edited["edit_date"] = json!(1700001100);
        edited["text"] = json!("edited reply");
        let mut anonymous = serde_json::to_value(fixture(14, None, Some("anonymous"))).unwrap();
        anonymous.as_object_mut().unwrap().remove("from");
        anonymous["sender_chat"] = json!({"id":CHAT,"type":"supergroup","title":"Synthetic chat"});
        [
            (forward, true, true),
            (reply, true, true),
            (nested, true, true),
            (bot_reply, true, true),
            (edited, false, true),
            (anonymous, true, true),
        ]
        .into_iter()
        .map(|(v, i, a)| (serde_json::from_value(v).unwrap(), i, a))
        .collect()
    }
    async fn seed_comment_job(repo: &TursoArchiveRepository) {
        let conn = repo.connect().unwrap();
        let now = time_text(Utc::now());
        conn.execute("INSERT INTO post_comment_jobs (discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,created_at,updated_at,attempts,next_attempt_at,operator_retry_only,lease_reclaim_count) VALUES (?1,98,-1008001,88,'synthetic','pending',99,?2,?2,0,?2,0,0)",(CHAT,now.as_str())).await.unwrap();
    }
    fn scalar(row: &turso::Row, index: usize) -> serde_json::Value {
        match row.get_value(index).unwrap() {
            Value::Null => serde_json::Value::Null,
            Value::Integer(v) => json!(v),
            Value::Text(v) => json!(v),
            _ => panic!("invalid fixture scalar"),
        }
    }
    async fn identity_snapshot(repo: &TursoArchiveRepository) -> serde_json::Value {
        let conn = repo.connect().unwrap();
        let mut profiles = vec![];
        let mut rows=conn.query("SELECT telegram_user_id,username,first_name,last_name,is_bot,is_premium,language_code,last_seen_at,updated_at FROM telegram_user_profiles ORDER BY telegram_user_id",()).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            parse_time(&row.get::<String>(7).unwrap()).unwrap();
            parse_time(&row.get::<String>(8).unwrap()).unwrap();
            profiles.push(json!((0..7).map(|i| scalar(&row, i)).collect::<Vec<_>>()));
        }
        let mut aliases = vec![];
        let mut rows=conn.query("SELECT username_normalized,telegram_peer_id,peer_type,source,is_active,observed_at FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source",()).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            parse_time(&row.get::<String>(5).unwrap()).unwrap();
            aliases.push(json!((0..5).map(|i| scalar(&row, i)).collect::<Vec<_>>()));
        }
        let mut activity = vec![];
        let mut rows=conn.query("SELECT telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,member_status,is_admin,is_present,is_spammer,spam_score,spam_message_count FROM telegram_chat_users WHERE chat_id=? ORDER BY telegram_user_id",(CHAT,)).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            let time = |i| match row.get_value(i).unwrap() {
                Value::Null => None,
                Value::Text(v) => Some(parse_time(&v).unwrap().timestamp()),
                _ => panic!("invalid activity timestamp"),
            };
            let mut v = vec![scalar(&row, 0), json!(time(1)), json!(time(2))];
            v.extend((3..17).map(|idx| scalar(&row, idx)));
            activity.push(json!(v));
        }
        let mut intents = vec![];
        let mut rows=conn.query("SELECT instance_id,chat_id,telegram_user_id,revision,attempts,completed_revision,failed_at,last_error,next_attempt_at,created_at,updated_at FROM telegram_profile_refresh_intents ORDER BY instance_id,chat_id,telegram_user_id",()).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            for i in 8..11 {
                parse_time(&row.get::<String>(i).unwrap()).unwrap();
            }
            intents.push(json!((0..8).map(|i| scalar(&row, i)).collect::<Vec<_>>()));
        }
        json!({"profiles":profiles,"aliases":aliases,"activity":activity,"intents":intents})
    }
    async fn run_activity(repo: &TursoArchiveRepository) {
        seed_comment_job(repo).await;
        for (msg, i, a) in activity_sequence() {
            let out = repo
                .persist_incoming(&msg, &fixture_config(), None)
                .await
                .unwrap();
            assert_eq!((out.inserted, out.applied), (i, a));
        }
    }
    #[tokio::test]
    async fn archive_row_identity_activity_and_intents_are_insert_only_and_restart_safe() {
        let path = fixture_path();
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        run_activity(&repo).await;
        let before = identity_snapshot(&repo).await;
        assert_eq!(
            before["activity"],
            json!([[
                ACTOR, 1700000900, 1700001000, 12, 11, 3, 3, 1, 0, 2, 1, null, 0, null, 0, 0, 0
            ]])
        );
        assert_eq!(
            before["intents"],
            json!([["test", CHAT, ACTOR, 3, 0, null, null, null]])
        );
        assert!(
            before["aliases"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a == &json!(["alias_three", ACTOR, "user", "user_update", 1]))
        );
        assert!(
            before["aliases"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a == &json!(["alias_two", ACTOR, "user", "user_update", 0]))
        );
        assert!(
            before["profiles"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p[0] == 888 && p[4] == 1)
        );
        drop(repo);
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        // Re-observing the same stream updates profile observation timestamps,
        // but must not repeat any activity counters or durable audit revisions.
        for (msg, _, _) in activity_sequence() {
            assert!(
                !repo
                    .persist_incoming(&msg, &fixture_config(), None)
                    .await
                    .unwrap()
                    .inserted
            );
        }
        assert_eq!(identity_snapshot(&repo).await, before);
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn archive_row_identity_activity_overflow_rolls_back_coupled_writes() {
        let path = fixture_path();
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        repo.persist_incoming(&fixture(1, None, Some("first")), &fixture_config(), None)
            .await
            .unwrap();
        let conn = repo.connect().unwrap();
        conn.execute(
            "UPDATE telegram_chat_users SET message_count=? WHERE chat_id=? AND telegram_user_id=?",
            (i64::MAX, CHAT, 9876543210_i64),
        )
        .await
        .unwrap();
        drop(conn);
        let before = identity_snapshot(&repo).await;
        let mut renamed = serde_json::to_value(fixture(2, None, Some("second"))).unwrap();
        renamed["from"]["username"] = json!("new_alias");
        let msg = serde_json::from_value(renamed).unwrap();
        assert!(
            repo.persist_incoming(&msg, &fixture_config(), None)
                .await
                .is_err()
        );
        assert_eq!(identity_snapshot(&repo).await, before);
        let conn = repo.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=2",
                (CHAT,),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn archive_row_preserves_enriched_identity_and_references() {
        let path = fixture_path();
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        repo.persist_incoming(&fixture(1, None, Some("first")), &fixture_config(), None)
            .await
            .unwrap();
        {
            let conn = repo.connect().unwrap();
            conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
            // The real source identity-observations table references profiles.
            conn.execute("CREATE TABLE telegram_profile_identity_observations (
                telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
                snapshot_key TEXT NOT NULL,username_normalized TEXT,display_name_normalized TEXT,
                profile_photo_file_unique_id TEXT,first_seen_at TEXT NOT NULL,last_seen_at TEXT NOT NULL,
                PRIMARY KEY (telegram_user_id,snapshot_key))",()).await.unwrap();
            let now = time_text(Utc::now());
            conn.execute("INSERT INTO telegram_profile_identity_observations (telegram_user_id,snapshot_key,first_seen_at,last_seen_at) VALUES (?1,'fixture',?2,?2)", (9876543210_i64,now.as_str())).await.unwrap();
            assert!(conn.execute("INSERT INTO telegram_profile_identity_observations (telegram_user_id,snapshot_key,first_seen_at,last_seen_at) VALUES (?1,'invalid',?2,?2)",(345_i64,now.as_str())).await.is_err());
            conn.execute("UPDATE telegram_user_profiles SET bio='imported bio',profile_photo_file_unique_id='avatar',profile_refresh_failure_count=4 WHERE telegram_user_id=9876543210",()).await.unwrap();
            conn.execute(r#"UPDATE telegram_chat_users SET member_status='administrator',is_admin=1,is_spammer=1,spam_score=7,spam_types='{"synthetic":true}' WHERE chat_id=? AND telegram_user_id=9876543210"#,(CHAT,)).await.unwrap();
        }
        let mut value = serde_json::to_value(fixture(2, None, Some("second"))).unwrap();
        value["from"]["username"] = json!("new_name");
        repo.persist_incoming(
            &serde_json::from_value(value).unwrap(),
            &fixture_config(),
            None,
        )
        .await
        .unwrap();
        drop(repo);
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let conn = repo.connect().unwrap();
        let mut rows=conn.query("SELECT username,bio,profile_photo_file_unique_id,profile_refresh_failure_count FROM telegram_user_profiles WHERE telegram_user_id=9876543210",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<String>(0).unwrap().as_str(),
                row.get::<String>(1).unwrap().as_str(),
                row.get::<String>(2).unwrap().as_str(),
                row.get::<i64>(3).unwrap()
            ),
            ("new_name", "imported bio", "avatar", 4)
        );
        drop(rows);
        let mut rows=conn.query("SELECT member_status,is_admin,is_spammer,spam_score,spam_types,message_count FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=9876543210",(CHAT,)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "administrator");
        assert_eq!(
            (
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap(),
                row.get::<i64>(5).unwrap()
            ),
            (1, 1, 7, 2)
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.get::<String>(4).unwrap()).unwrap(),
            json!({"synthetic":true})
        );
        drop(rows);
        let mut rows=conn.query("SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=9876543210 AND snapshot_key='fixture'",()).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
        let _ = std::fs::remove_file(path);
    }

    async fn exercise_shadow_context_kinds(pool: Option<&PgPool>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shadow-context.db");
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let config = fixture_config();
        for id in 1..=4 {
            let msg = fixture(id, None, Some("synthetic context"));
            repo.persist_incoming(&msg, &config, None).await.unwrap();
            if let Some(pool) = pool {
                save_telegram_message(pool, &msg, &config).await.unwrap();
            }
        }
        let conn = repo.connect().unwrap();
        // Root with a child; child; independent anchor; dangling parent.
        for (child, parent) in [(2_i32, 1_i32), (4, 999)] {
            conn.execute("UPDATE telegram_messages SET reply_to_message_id=?1 WHERE chat_id=?2 AND message_id=?3",(i64::from(parent),CHAT,i64::from(child))).await.unwrap();
            if let Some(pool) = pool {
                sqlx::query("UPDATE telegram_messages SET reply_to_message_id=$1 WHERE chat_id=$2 AND message_id=$3").bind(parent).bind(CHAT).bind(child).execute(pool).await.unwrap();
            }
        }
        let scenarios: &[(&[i32], &[bool])] = &[
            (&[], &[]),
            (&[1, 2, 3, 4], &[true, true, false, true]),
            (&[3, 1, 3, 999], &[false, true, false, false]),
            (&[i32::MIN, i32::MAX, 0, 2], &[false, false, false, true]),
        ];
        for (anchors, expected) in scenarios {
            assert_eq!(
                repo.shadow_context_kinds(CHAT, anchors).await.unwrap(),
                *expected
            );
            if let Some(pool) = pool {
                let batch =
                    crate::features::chat_retrieval::pg_shadow_context_kinds(pool, CHAT, anchors)
                        .await
                        .unwrap();
                let mut old = Vec::new();
                for anchor in *anchors {
                    old.push(sqlx::query_scalar::<_, bool>("select exists (select 1 from telegram_messages m where m.chat_id = $1 and m.message_id = $2 and (m.reply_to_message_id is not null or exists (select 1 from telegram_messages child where child.chat_id = m.chat_id and child.reply_to_message_id = m.message_id)))").bind(CHAT).bind(anchor).fetch_one(pool).await.unwrap());
                }
                assert_eq!(batch, old);
                assert_eq!(batch, *expected);
            }
        }
        assert!(repo.shadow_context_kinds(CHAT + 1, &[1]).await.is_err());
        assert!(
            repo.shadow_context_kinds(CHAT, &[1, 2, 3, 4, 5])
                .await
                .is_err()
        );
        if let Some(pool) = pool {
            assert!(
                crate::features::chat_retrieval::pg_shadow_context_kinds(
                    pool,
                    CHAT,
                    &[1, 2, 3, 4, 5]
                )
                .await
                .is_err()
            );
        }
        // A subsequent archive update changes the plan; no stale cache.
        conn.execute("UPDATE telegram_messages SET reply_to_message_id=NULL WHERE chat_id=?1 AND message_id=2",(CHAT,)).await.unwrap();
        assert_eq!(
            repo.shadow_context_kinds(CHAT, &[1, 2]).await.unwrap(),
            [false, false]
        );
        if let Some(pool) = pool {
            sqlx::query("UPDATE telegram_messages SET reply_to_message_id=NULL WHERE chat_id=$1 AND message_id=2").bind(CHAT).execute(pool).await.unwrap();
            assert_eq!(
                crate::features::chat_retrieval::pg_shadow_context_kinds(pool, CHAT, &[1, 2])
                    .await
                    .unwrap(),
                [false, false]
            );
        }
    }

    #[tokio::test]
    async fn native_shadow_context_kinds_matrix() {
        exercise_shadow_context_kinds(None).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn native_shadow_context_kinds_actual_pg_differential() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert_eq!(url.scheme(), "postgres");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/archive_mock_fixture");
        assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
        let pool = PgPool::connect(&dsn).await.unwrap();
        let version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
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
        crate::db::migrate(&pool).await.unwrap();
        exercise_shadow_context_kinds(Some(&pool)).await;
        pool.close().await;
    }

    async fn exercise_profile_freshness(pool: Option<&PgPool>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("profile-freshness.db");
        prepare(&path).await;
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let config = fixture_config();
        let message = fixture(1, None, Some("synthetic profile freshness"));
        repo.persist_incoming(&message, &config, None)
            .await
            .unwrap();
        let user = 9876543210_i64;
        let now: DateTime<Utc> = if let Some(pool) = pool {
            save_telegram_message(pool, &message, &config)
                .await
                .unwrap();
            sqlx::query_scalar("SELECT now()")
                .fetch_one(pool)
                .await
                .unwrap()
        } else {
            DateTime::from_timestamp(1700000100, 123456000).unwrap()
        };
        let past = now - chrono::Duration::days(1);
        let future = now + chrono::Duration::days(1);
        let conn = repo.connect().unwrap();
        let mut count = 0;
        for bot in [false, true] {
            for profile in [false, true] {
                for channel in [false, true] {
                    for error in [None, Some(""), Some("fixture error")] {
                        for (retry, is_due) in [
                            (None, true),
                            (Some(past), true),
                            (Some(now), true),
                            (Some(future), false),
                        ] {
                            let profile_at = profile.then_some(past);
                            let channel_at = channel.then_some(past);
                            conn.execute("UPDATE telegram_user_profiles SET is_bot=?2, profile_refreshed_at=?3, personal_channel_refreshed_at=?4, profile_refresh_error=?5, profile_refresh_retry_at=?6 WHERE telegram_user_id=?1",
                                (user, i64::from(bot), profile_at.map(time_text), channel_at.map(time_text), error, retry.map(time_text))).await.unwrap();
                            let expected = match (bot, error, profile, channel) {
                                (true, _, _, _) => false,
                                (false, Some(_), _, _) => is_due,
                                (false, None, true, true) => false,
                                (false, None, _, _) => true,
                            };
                            assert_eq!(
                                repo.profile_refresh_due_for_archived_author(user, now)
                                    .await
                                    .unwrap(),
                                expected,
                                "bot={bot}, profile={profile}, channel={channel}, error={error:?}, retry={retry:?}"
                            );
                            if let Some(pool) = pool {
                                sqlx::query("UPDATE telegram_user_profiles SET is_bot=$2, profile_refreshed_at=$3, personal_channel_refreshed_at=$4, profile_refresh_error=$5, profile_refresh_retry_at=$6 WHERE telegram_user_id=$1")
                                    .bind(user).bind(bot).bind(profile_at).bind(channel_at).bind(error).bind(retry).execute(pool).await.unwrap();
                                // Previous PG SQL is the independent oracle; now is fixed for the boundary.
                                let previous: bool = sqlx::query_scalar("SELECT not is_bot AND (profile_refreshed_at IS NULL OR personal_channel_refreshed_at IS NULL OR profile_refresh_error IS NOT NULL) AND (profile_refresh_error IS NULL OR profile_refresh_retry_at IS NULL OR profile_refresh_retry_at <= $2) FROM telegram_user_profiles WHERE telegram_user_id=$1")
                                    .bind(user).bind(now).fetch_one(pool).await.unwrap();
                                assert_eq!(previous, expected);
                                assert_eq!(
                                    crate::db::telegram::user_profile_needs_refresh(pool, user)
                                        .await
                                        .unwrap(),
                                    expected
                                );
                            }
                            count += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(count, 96);
        // A global profile not observed in the scoped archive is not a
        // license to read or refresh it. The missing-profile PG contract is
        // deliberately different and retains its historic true result.
        conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(?1,0,?2,?2,0,0)", (user+1,time_text(now))).await.unwrap();
        assert!(
            repo.profile_refresh_due_for_archived_author(user + 1, now)
                .await
                .is_err()
        );
        assert!(
            repo.profile_refresh_due_for_archived_author(user + 2, now)
                .await
                .is_err()
        );
        assert!(
            repo.profile_refresh_due_for_archived_author(0, now)
                .await
                .is_err()
        );
        if let Some(pool) = pool {
            assert!(
                crate::db::telegram::user_profile_needs_refresh(pool, user + 2)
                    .await
                    .unwrap()
            );
        }
        // Malformed imported state fails closed before any refresh is possible.
        for update in [
            "is_bot=2,profile_refresh_failure_count=0,profile_refresh_retry_at=NULL",
            "is_bot=0,profile_refresh_failure_count=-1,profile_refresh_retry_at=NULL",
            "is_bot=0,profile_refresh_failure_count=0,profile_refresh_retry_at='invalid'",
        ] {
            conn.execute(
                format!("UPDATE telegram_user_profiles SET {update} WHERE telegram_user_id=?1"),
                (user,),
            )
            .await
            .unwrap();
            assert!(
                repo.profile_refresh_due_for_archived_author(user, now)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn native_profile_freshness_scoped_matrix() {
        exercise_profile_freshness(None).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn native_profile_freshness_actual_pg_differential() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert_eq!(url.scheme(), "postgres");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/archive_mock_fixture");
        assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
        let pool = PgPool::connect(&dsn).await.unwrap();
        let version: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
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
        crate::db::migrate(&pool).await.unwrap();
        exercise_profile_freshness(Some(&pool)).await;
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
    async fn archive_row_pg_turso_differential() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let config = fixture_config();
        for (msg, inserted, applied) in sequence() {
            let out = if msg.edit_date().is_some() {
                save_edited_telegram_message(&pool, &msg, &config)
                    .await
                    .unwrap()
            } else {
                save_telegram_message(&pool, &msg, &config).await.unwrap()
            };
            assert_eq!((out.inserted, out.applied), (inserted, applied));
        }
        let path = fixture_path();
        let embedded = run_embedded(&path).await;
        let messages:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(message_id,user_id,text,raw_json,extract(epoch from edited_at)::bigint,edit_count) ORDER BY message_id),'[]') FROM telegram_messages WHERE chat_id=$1")
            .bind(CHAT).fetch_one(&pool).await.unwrap();
        let edits:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(message_id,user_id,old_text,new_text,old_raw_json,new_raw_json,extract(epoch from edited_at)::bigint) ORDER BY message_id,edited_at,id),'[]') FROM telegram_message_edits WHERE chat_id=$1")
            .bind(CHAT).fetch_one(&pool).await.unwrap();
        assert_eq!(embedded, json!({"messages":messages,"edits":edits}));
        sqlx::query("INSERT INTO post_comment_jobs (discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id) VALUES ($1,98,-1008001,88,'synthetic','pending',99)")
            .bind(CHAT).execute(&pool).await.unwrap();
        for (msg, inserted, applied) in activity_sequence() {
            let out = if msg.edit_date().is_some() {
                save_edited_telegram_message(&pool, &msg, &config)
                    .await
                    .unwrap()
            } else {
                save_telegram_message(&pool, &msg, &config).await.unwrap()
            };
            assert_eq!((out.inserted, out.applied), (inserted, applied));
        }
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        run_activity(&repo).await;
        let profiles:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,username,first_name,last_name,is_bot::int,is_premium::int,language_code) ORDER BY telegram_user_id),'[]') FROM telegram_user_profiles")
            .fetch_one(&pool).await.unwrap();
        let aliases:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,telegram_peer_id,peer_type,source,is_active::int) ORDER BY username_normalized,telegram_peer_id,peer_type,source),'[]') FROM telegram_username_aliases")
            .fetch_one(&pool).await.unwrap();
        let activity:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,extract(epoch from first_seen_at)::bigint,extract(epoch from last_seen_at)::bigint,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,member_status,is_admin::int,is_present::int,is_spammer::int,spam_score,spam_message_count) ORDER BY telegram_user_id),'[]') FROM telegram_chat_users WHERE chat_id=$1")
            .bind(CHAT).fetch_one(&pool).await.unwrap();
        let intents:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(instance_id,chat_id,telegram_user_id,revision,attempts,completed_revision,failed_at,last_error) ORDER BY instance_id,chat_id,telegram_user_id),'[]') FROM telegram_profile_refresh_intents")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(
            identity_snapshot(&repo).await,
            json!({"profiles":profiles,"aliases":aliases,"activity":activity,"intents":intents})
        );
        let _ = std::fs::remove_file(path);
    }
}
