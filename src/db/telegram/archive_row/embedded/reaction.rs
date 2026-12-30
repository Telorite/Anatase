//! Staged reaction event and count-snapshot writers using the actual
//! wire projections and native source catalog (source IDs preserved).
use super::*;

// The ordered epoch is authored and exercised only in isolated fixtures.
// Historical 66-table receipt owners and the production selector cannot enter.
#[cfg(test)]
mod ordered_fixture;

// No message foreign key in the PG source: reactions may arrive before
// archive messages or for messages older than the bot's archive.
pub const NATIVE_REACTIONS_DDL: &str = "CREATE TABLE telegram_message_reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL, user_id INTEGER, actor_chat_id INTEGER,
    old_reactions TEXT NOT NULL, new_reactions TEXT NOT NULL, raw_json TEXT NOT NULL,
    event_at TEXT NOT NULL, created_at TEXT NOT NULL
)";
pub const NATIVE_REACTION_COUNTS_DDL: &str = "CREATE TABLE telegram_message_reaction_counts (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, reactions TEXT NOT NULL,
    total_count INTEGER NOT NULL, raw_json TEXT NOT NULL, event_at TEXT NOT NULL,
    updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,message_id)
)";
pub const NATIVE_REACTION_EVENT_INDEX_DDL: &str = "CREATE UNIQUE INDEX telegram_message_reactions_unique_event_idx
    ON telegram_message_reactions(chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions)";

pub struct TursoReactionRepository {
    db: turso::Database,
    gate: Mutex<()>,
    chat_id: i64,
    event_id_floor: i64,
    #[cfg(feature = "search-turso")]
    search_revision:
        Option<std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>>,
}

async fn exact_layout(conn: &Connection, ty: &str, name: &str, ddl: &str) -> anyhow::Result<()> {
    let mut rows = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type=? AND name=?",
            (ty, name),
        )
        .await?;
    let actual = rows
        .next()
        .await?
        .context("missing native reaction schema object")?
        .get::<String>(0)?;
    ensure!(
        rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
        "incompatible native reaction schema object: {name}"
    );
    Ok(())
}

// Match migration import's sorted-object JSON TEXT irrespective of Cargo's
// serde_json preserve_order feature unification. Array order is meaningful.
fn canonical_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let sorted: std::collections::BTreeMap<_, _> = map
                .iter()
                .map(|(key, value)| (key.clone(), canonical_json(value)))
                .collect();
            serde_json::Value::Object(sorted.into_iter().collect())
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonical_json).collect())
        }
        value => value.clone(),
    }
}
fn canonical_json_text(value: &serde_json::Value) -> anyhow::Result<String> {
    Ok(serde_json::to_string(&canonical_json(value))?)
}

// The ordered Native79 current-state row is distinct from the legacy
// arrival-ordered journal and snapshot. Reuse this read/decoding kernel on
// the supplied connection; no owner, delivery or write is established here.
#[allow(dead_code)]
struct OrderedStateRow {
    at: DateTime<Utc>,
    origin: i64,
    bot: i64,
    seq: i64,
    payload: String,
    total: i64,
}
#[allow(dead_code)]
async fn read_ordered_state_on(
    conn: &Connection,
    chat: i64,
    message: i64,
    kind: i64,
    actor: i64,
) -> anyhow::Result<Option<OrderedStateRow>> {
    let mut rows = conn.query(
        "SELECT event_at,origin,bot_id,source_id,reactions,total_count
         FROM telegram_message_reaction_state WHERE chat_id=?1 AND message_id=?2 AND actor_kind=?3 AND actor_id=?4",
        (chat, message, kind, actor),
    ).await?;
    let result = if let Some(row) = rows.next().await? {
        let payload = row.get::<String>(4)?;
        let value: serde_json::Value = serde_json::from_str(&payload)?;
        ensure!(
            canonical_json_text(&value)? == payload,
            "noncanonical reaction state"
        );
        Some(OrderedStateRow {
            at: parse_time(&row.get::<String>(0)?)?,
            origin: row.get::<i64>(1)?,
            bot: row.get::<i64>(2)?,
            seq: row.get::<i64>(3)?,
            payload,
            total: row.get::<i64>(5)?,
        })
    } else {
        None
    };
    ensure!(
        rows.next().await?.is_none(),
        "nonunique ordered reaction state"
    );
    Ok(result)
}

impl TursoReactionRepository {
    /// Requires independently prepared native snapshot + installed sequence
    /// floors; generic import DDL is not a writable staging catalog.
    pub async fn open(path: &Path, chat_id: i64, event_id_floor: i64) -> anyhow::Result<Self> {
        ensure!(
            path.is_file(),
            "native staging file must be prepared and verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 reaction path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, chat_id, event_id_floor).await
    }

    pub(crate) async fn from_database(
        db: turso::Database,
        chat_id: i64,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            event_id_floor,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_reader(
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
        chat_id: i64,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_revision_writer(&reader.writer_binding(chat_id)?, event_id_floor).await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_writer(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        anyhow::ensure!(
            gate.personal_activation().is_some(),
            "combined owner required"
        );
        Self::from_database_inner(
            gate.database(),
            writer.scope_chat_id(),
            event_id_floor,
            Some(gate),
        )
        .await
    }

    async fn from_database_inner(
        db: turso::Database,
        chat_id: i64,
        event_id_floor: i64,
        #[cfg(feature = "search-turso")] search_revision: Option<
            std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> anyhow::Result<Self> {
        let repo = Self {
            db,
            gate: Mutex::new(()),
            chat_id,
            event_id_floor,
            #[cfg(feature = "search-turso")]
            search_revision,
        };
        let conn = repo.connect()?;
        repo.require_layout(&conn).await?;
        // Imported PostgreSQL JSONB keys are canonicalized during import.
        // Expression index equality needs the same representation as new
        // typed events. Refuse noncanonical JSON or timestamp key values.
        let mut rows = conn
            .query(
                "SELECT new_reactions,event_at FROM telegram_message_reactions",
                (),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let text = row.get::<String>(0)?;
            let value: serde_json::Value = serde_json::from_str(&text)?;
            ensure!(
                value.is_array() && canonical_json_text(&value)? == text,
                "imported reaction key JSON must be canonical"
            );
            parse_time(&row.get::<String>(1)?)?;
        }
        Ok(repo)
    }
    fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }
    async fn require_layout(&self, conn: &Connection) -> anyhow::Result<()> {
        require_native(
            conn,
            "telegram_message_reactions",
            NATIVE_REACTIONS_DDL,
            self.event_id_floor,
        )
        .await?;
        exact_layout(
            conn,
            "table",
            "telegram_message_reaction_counts",
            NATIVE_REACTION_COUNTS_DDL,
        )
        .await?;
        exact_layout(
            conn,
            "index",
            "telegram_message_reactions_unique_event_idx",
            NATIVE_REACTION_EVENT_INDEX_DDL,
        )
        .await?;
        identity::require_layout(conn).await?;
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            return gate
                .require_writer_tables(
                    conn,
                    &[
                        "telegram_message_reactions",
                        "telegram_message_reaction_counts",
                        "telegram_user_profiles",
                        "telegram_username_aliases",
                    ],
                )
                .await;
        }
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_message_reactions','telegram_message_reaction_counts','telegram_user_profiles','telegram_username_aliases') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected reaction archive trigger"
        );
        Ok(())
    }
    fn check_scope(&self, chat: i64, config: &Config) -> anyhow::Result<()> {
        ensure!(
            chat == self.chat_id && config.chat_allows(chat, |c| c.ingest),
            "out-of-scope reaction archive event"
        );
        Ok(())
    }
    pub(in crate::db::telegram) fn validate_reaction_event_input(
        &self,
        reaction: &MessageReactionUpdated,
        config: &Config,
    ) -> anyhow::Result<ReactionEventProjection> {
        let p = ReactionEventProjection::from_update(reaction)?;
        self.check_scope(p.chat_id, config)?;
        Ok(p)
    }
    pub(in crate::db::telegram) fn validate_reaction_count_input(
        &self,
        reaction: &MessageReactionCountUpdated,
        config: &Config,
    ) -> anyhow::Result<ReactionCountProjection> {
        let p = ReactionCountProjection::from_update(reaction)?;
        self.check_scope(p.chat_id, config)?;
        Ok(p)
    }
    /// Same first event by (chat, message, coalesced actor, time, new JSON)
    /// wins as in PostgreSQL's unique expression index. Profile observation
    /// still runs before duplicate suppression; no message parent required.
    pub async fn save_message_reaction(
        &self,
        reaction: &MessageReactionUpdated,
        config: &Config,
    ) -> anyhow::Result<()> {
        let p = self.validate_reaction_event_input(reaction, config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        self.apply_event_projection(&tx, reaction, p).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn apply_event_projection(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        reaction: &MessageReactionUpdated,
        p: ReactionEventProjection,
    ) -> anyhow::Result<()> {
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid reaction clock")?;
        if let Some(user) = reaction.user() {
            identity::observe_user(tx, user, &time_text(now)).await?;
        }
        #[cfg(feature = "search-turso")]
        let activation = self
            .search_revision
            .as_ref()
            .and_then(|gate| gate.personal_activation());
        #[cfg(not(feature = "search-turso"))]
        let activation: Option<crate::db::personal_words::Activation> = None;
        let change =
            crate::db::personal_words::before_reaction_event(tx, activation.as_ref(), p.chat_id)
                .await?;
        let sql="INSERT INTO telegram_message_reactions (chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at,created_at)
            VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT DO NOTHING";
        let values = params_from_iter(vec![
            Value::Integer(p.chat_id),
            Value::Integer(i64::from(p.message_id)),
            nullable_int(p.user_id),
            nullable_int(p.actor_chat_id),
            text_value(&canonical_json_text(&p.old_reactions)?),
            text_value(&canonical_json_text(&p.new_reactions)?),
            text_value(&canonical_json_text(&p.raw_json)?),
            text_value(&time_text(p.event_at)),
            text_value(&time_text(now)),
        ]);
        if let Some(change) = change {
            let mut rows = tx.query(&format!("{sql} RETURNING id"), values).await?;
            let inserted = rows
                .next()
                .await?
                .map(|row| row.get::<i64>(0))
                .transpose()?;
            ensure!(
                rows.next().await?.is_none(),
                "reaction event insert returned multiple ids"
            );
            drop(rows);
            crate::db::personal_words::after_reaction_event(tx, change, inserted).await?;
        } else {
            tx.execute(sql, values).await?;
        }
        crate::db::personal_words::ensure_current(tx, activation.as_ref()).await?;
        Ok(())
    }
    /// PostgreSQL intentionally overwrites the count snapshot on arrival,
    /// even if event_at is older. Do not silently add an event-time guard
    /// to the migration path.
    pub async fn save_message_reaction_count(
        &self,
        reaction: &MessageReactionCountUpdated,
        config: &Config,
    ) -> anyhow::Result<()> {
        let p = self.validate_reaction_count_input(reaction, config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        self.apply_count_projection(&tx, p).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn apply_count_projection(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        p: ReactionCountProjection,
    ) -> anyhow::Result<()> {
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid reaction count clock")?;
        #[cfg(feature = "search-turso")]
        let activation = self
            .search_revision
            .as_ref()
            .and_then(|gate| gate.personal_activation());
        #[cfg(not(feature = "search-turso"))]
        let activation: Option<crate::db::personal_words::Activation> = None;
        let change = crate::db::personal_words::before_reaction_snapshot(
            tx,
            activation.as_ref(),
            p.chat_id,
            p.message_id,
        )
        .await?;
        tx.execute("INSERT INTO telegram_message_reaction_counts (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at)
            VALUES (?1,?2,?3,?4,?5,?6,?7)
            ON CONFLICT(chat_id,message_id) DO UPDATE SET reactions=excluded.reactions,total_count=excluded.total_count,
            raw_json=excluded.raw_json,event_at=excluded.event_at,updated_at=excluded.updated_at",
            params_from_iter(vec![Value::Integer(p.chat_id),Value::Integer(i64::from(p.message_id)),
                text_value(&canonical_json_text(&p.reactions)?),Value::Integer(p.total_count),
                text_value(&canonical_json_text(&p.raw_json)?),text_value(&time_text(p.event_at)),text_value(&time_text(now))])).await?;
        crate::db::personal_words::after_reaction_snapshot(tx, change).await?;
        crate::db::personal_words::ensure_current(tx, activation.as_ref()).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn lock_reaction_fixture(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.lock().await
    }

    #[cfg(test)]
    pub(crate) async fn apply_reaction_effect_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.require_layout(tx).await?;
        match &update.kind {
            teloxide::types::UpdateKind::MessageReaction(event) => {
                let p = self.validate_reaction_event_input(event, config)?;
                self.apply_event_projection(tx, event, p).await
            }
            teloxide::types::UpdateKind::MessageReactionCount(event) => {
                let p = self.validate_reaction_count_input(event, config)?;
                self.apply_count_projection(tx, p).await
            }
            _ => anyhow::bail!("unsupported reaction effect"),
        }
    }
}

#[cfg(test)]
mod native79_source_fixture {
    use super::*;
    use sha2::{Digest, Sha256};

    /// Exact dense import, not an ordered fixture owner or writer.
    /// Exercise only the private canonical state-row read kernel.
    #[tokio::test]
    #[ignore = "requires exact generated dense native79 post-floor pair"]
    async fn native79_ordered_reaction_row_read_only() -> anyhow::Result<()> {
        let source =
            std::path::PathBuf::from(std::env::var("ANATASE_TEST_NATIVE79_DENSE_RUNTIME_DIR")?);
        let copy = tempfile::tempdir()?;
        let pins = [
            (
                "target.db",
                "f5b623197555c7b1de34cee6d294517b7c13e8bc21dabc532a1f5e009134ca13",
                1691648,
            ),
            (
                "target.db-wal",
                "5274ba9a61fcf9cf25015bb19b406541662fdb3c4504efbfaab9750baac8b53b",
                1268992,
            ),
        ];
        let digest = |bytes: &[u8]| {
            Sha256::digest(bytes)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        for (name, expected, size) in pins {
            let path = source.join(name);
            let metadata = std::fs::symlink_metadata(&path)?;
            ensure!(
                metadata.file_type().is_file() && metadata.len() == size,
                "synthetic dense fixture only"
            );
            let bytes = std::fs::read(path)?;
            ensure!(digest(&bytes) == expected, "synthetic dense fixture only");
            std::fs::write(copy.path().join(name), bytes)?;
        }
        let path = copy.path().join("target.db");
        let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        const CHAT: i64 = -1004242;
        // The authored ordered source catalogue names three distinct actor
        // kinds even when the ordinary user and channel share a message.
        let at = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")?.with_timezone(&Utc);
        let exact = [
            (
                0,
                0,
                0,
                10,
                r#"[{"total_count":2,"type":{"emoji":"👍","type":"emoji"}},{"total_count":3,"type":{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}},{"total_count":5,"type":{"type":"paid"}}]"#,
            ),
            (
                1,
                7002,
                4,
                2,
                r#"[{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"},{"emoji":"👍","type":"emoji"}]"#,
            ),
            (
                2,
                -1007777,
                3,
                2,
                r#"[{"emoji":"👍","type":"emoji"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]"#,
            ),
        ];
        for (kind, actor, seq, total, payload) in exact {
            let row = read_ordered_state_on(&conn, CHAT, 101, kind, actor)
                .await?
                .context("authored state row")?;
            assert_eq!(
                (row.at, row.origin, row.bot, row.seq, row.total),
                (at, 0, 0, seq, total)
            );
            assert_eq!(row.payload, payload);
        }
        let zero = read_ordered_state_on(&conn, CHAT, 102, 0, 0)
            .await?
            .context("explicit zero aggregate")?;
        assert_eq!(
            (zero.at, zero.origin, zero.bot, zero.seq, zero.total),
            (at + chrono::Duration::seconds(1), 0, 0, 0, 0)
        );
        assert_eq!(zero.payload, "[]");
        for (chat, message, kind, actor) in [
            (CHAT - 1, 101, 0, 0),
            (CHAT, 102, 1, 7002),
            (CHAT, 101, 2, 7002),
            (CHAT, 999, 0, 0),
        ] {
            assert!(
                read_ordered_state_on(&conn, chat, message, kind, actor)
                    .await?
                    .is_none()
            );
        }
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        for (name, expected, _) in pins {
            ensure!(
                digest(&std::fs::read(source.join(name))?) == expected,
                "source fixture changed"
            );
        }
        Ok(())
    }
}
