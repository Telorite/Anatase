//! Test-only ordered native epoch. It deliberately cannot provide a
//! NativeProjection/RevisionWriterBinding, reuse an old 66-table receipt, or
//! participate in a serving runtime. The actual TursoReactionRepository uses
//! the same Immediate transaction, scope, profile observation and domain
//! personal delta primitives in these explicitly gated fixtures.
use super::*;
use crate::db::personal_reactions as personal;
use crate::db::telegram::ReactionUpdateIdentity;

const EPOCH_DDL: &str = "CREATE TABLE native_reaction_fixture_epoch(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),epoch TEXT NOT NULL CHECK(epoch='ordered_reaction_v2_fixture_not_serving'),\"materialized\" INTEGER NOT NULL CHECK(materialized IN (0,1)))";
const EVENTS_DDL: &str = "CREATE TABLE telegram_message_reactions (
 id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,
 user_id INTEGER,actor_chat_id INTEGER,old_reactions TEXT NOT NULL,new_reactions TEXT NOT NULL,
 raw_json TEXT NOT NULL,event_at TEXT NOT NULL,created_at TEXT NOT NULL,
 reaction_bot_id INTEGER,reaction_update_id INTEGER,
 CHECK((reaction_bot_id IS NULL AND reaction_update_id IS NULL) OR
 (reaction_bot_id IS NOT NULL AND reaction_update_id IS NOT NULL AND reaction_bot_id>0 AND reaction_update_id>=0)))";
const LEGACY_INDEX_DDL: &str = "CREATE UNIQUE INDEX telegram_message_reactions_unique_event_idx
 ON telegram_message_reactions(chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions)
 WHERE reaction_bot_id IS NULL";
const UPDATE_INDEX_DDL: &str = "CREATE UNIQUE INDEX telegram_message_reactions_update_idx
 ON telegram_message_reactions(reaction_bot_id,reaction_update_id,event_at) WHERE reaction_bot_id IS NOT NULL";
const COUNTS_DDL: &str = "CREATE TABLE telegram_message_reaction_counts(
 chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,reactions TEXT NOT NULL,total_count INTEGER NOT NULL,
 raw_json TEXT NOT NULL,event_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 reaction_bot_id INTEGER,reaction_update_id INTEGER,PRIMARY KEY(chat_id,message_id),
 CHECK((reaction_bot_id IS NULL AND reaction_update_id IS NULL) OR
 (reaction_bot_id IS NOT NULL AND reaction_update_id IS NOT NULL AND reaction_bot_id>0 AND reaction_update_id>=0)))";
// Imported canonical state is a new declared source relation. Do not attempt
// to reconstruct an ambiguous legacy aggregate from a newer raw shadow row.
const STATE_DDL: &str = "CREATE TABLE telegram_message_reaction_state(
 chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,
 actor_kind INTEGER NOT NULL,actor_id INTEGER NOT NULL,
 event_at TEXT NOT NULL,origin INTEGER NOT NULL,bot_id INTEGER NOT NULL,source_id INTEGER NOT NULL,
 reactions TEXT NOT NULL CHECK(json_valid(reactions) AND json_type(reactions)='array'),
 total_count INTEGER NOT NULL CHECK(typeof(total_count)='integer' AND total_count>=0),
 PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),
 CHECK((actor_kind=0 AND actor_id=0) OR (actor_kind IN (1,2) AND actor_id<>0 AND total_count=json_array_length(reactions))),
 CHECK((origin=0 AND bot_id=0 AND source_id>=0) OR (origin=1 AND bot_id>0 AND source_id>=0)))";

struct StateWrite<'a> {
    chat: i64,
    message: i64,
    kind: i64,
    actor: i64,
    at: DateTime<Utc>,
    identity: ReactionUpdateIdentity,
    reactions: &'a serde_json::Value,
    total: i64,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Decision {
    Apply,
    Stale,
    Replay,
}

/// Immediate transaction is already held by the repository. A different bot
/// at equal event time or a different payload at an equal version is not a
/// comparable update. Return error before any durable state mutation.
async fn apply_state(
    tx: &turso::transaction::Transaction<'_>,
    w: StateWrite<'_>,
) -> anyhow::Result<Decision> {
    ensure!(w.identity.bot_id > 0, "invalid verified reaction bot");
    ensure!(
        w.reactions.is_array() && w.total >= 0,
        "invalid ordered reaction payload"
    );
    if w.kind != 0 {
        ensure!(
            w.actor != 0
                && i64::try_from(
                    w.reactions
                        .as_array()
                        .context("invalid reaction array")?
                        .len()
                )? == w.total,
            "invalid actor reaction length"
        );
    }
    let payload = canonical_json_text(w.reactions)?;
    let decision = match read_ordered_state_on(tx, w.chat, w.message, w.kind, w.actor).await? {
        None => Decision::Apply,
        Some(row) => {
            ensure!(
                !(row.at == w.at && row.origin == 1 && row.bot != w.identity.bot_id),
                "incomparable bot reaction version"
            );
            let old = (row.at, row.origin, row.seq);
            let new = (w.at, 1i64, i64::from(w.identity.update_id));
            match new.cmp(&old) {
                std::cmp::Ordering::Less => Decision::Stale,
                std::cmp::Ordering::Greater => Decision::Apply,
                std::cmp::Ordering::Equal => {
                    ensure!(
                        row.payload == payload && row.total == w.total,
                        "conflicting ordered reaction state version"
                    );
                    Decision::Replay
                }
            }
        }
    };
    if decision == Decision::Apply {
        ensure!(tx.execute(
            "INSERT INTO telegram_message_reaction_state VALUES(?1,?2,?3,?4,?5,1,?6,?7,?8,?9)
             ON CONFLICT(chat_id,message_id,actor_kind,actor_id) DO UPDATE SET
             event_at=excluded.event_at,origin=excluded.origin,bot_id=excluded.bot_id,
             source_id=excluded.source_id,reactions=excluded.reactions,total_count=excluded.total_count",
            turso::params![w.chat,w.message,w.kind,w.actor,time_text(w.at),w.identity.bot_id,
                           i64::from(w.identity.update_id),payload,w.total],
        ).await? == 1, "ordered state write not applied");
    }
    Ok(decision)
}

impl TursoReactionRepository {
    /// Build a schema only on the synthetic fixture prepared by this test
    /// module. Existing source relations cause CREATE to fail; not a migration
    /// or an import receipt. Explicit marker is never understood by legacy
    /// owners and contains no production/writer authorization.
    pub(in crate::db::telegram) async fn prepare_ordered_v2_fixture(
        path: &Path,
        floor: i64,
    ) -> anyhow::Result<()> {
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 fixture")?)
            .build()
            .await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let totals_ddl = personal::ordered_reaction_totals_view_ddl();
        for ddl in [
            EPOCH_DDL,
            EVENTS_DDL,
            LEGACY_INDEX_DDL,
            UPDATE_INDEX_DDL,
            COUNTS_DDL,
            STATE_DDL,
            totals_ddl.as_str(),
            personal::DDL,
        ] {
            tx.execute(ddl, ()).await?;
        }
        tx.execute(
            "INSERT INTO sqlite_sequence(name,seq) VALUES('telegram_message_reactions',?)",
            (floor,),
        )
        .await?;
        tx.execute("INSERT INTO native_reaction_fixture_epoch VALUES(1,'ordered_reaction_v2_fixture_not_serving',0)",()).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(in crate::db::telegram) async fn open_ordered_v2_fixture(
        path: &Path,
        chat_id: i64,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        ensure!(path.is_file(), "fixture must be explicitly prepared");
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 fixture")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let repo = Self {
            db,
            gate: Mutex::new(()),
            chat_id,
            event_id_floor,
            #[cfg(feature = "search-turso")]
            search_revision: None,
        };
        repo.require_ordered_v2_fixture(&repo.connect()?).await?;
        Ok(repo)
    }

    async fn require_ordered_v2_fixture(&self, conn: &Connection) -> anyhow::Result<()> {
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "existing revision owner cannot admit ordered fixture"
        );
        require_native(
            conn,
            "telegram_message_reactions",
            EVENTS_DDL,
            self.event_id_floor,
        )
        .await?;
        let totals_ddl = personal::ordered_reaction_totals_view_ddl();
        for (ty, name, ddl) in [
            ("table", "native_reaction_fixture_epoch", EPOCH_DDL),
            ("table", "telegram_message_reaction_counts", COUNTS_DDL),
            ("table", "telegram_message_reaction_state", STATE_DDL),
            ("table", "native_personal_reaction_totals", personal::DDL),
            (
                "view",
                "telegram_message_reaction_totals",
                totals_ddl.as_str(),
            ),
            (
                "index",
                "telegram_message_reactions_unique_event_idx",
                LEGACY_INDEX_DDL,
            ),
            (
                "index",
                "telegram_message_reactions_update_idx",
                UPDATE_INDEX_DDL,
            ),
        ] {
            exact_layout(conn, ty, name, ddl).await?;
        }
        identity::require_layout(conn).await?;
        let mut rows = conn
            .query(
                "SELECT epoch FROM native_reaction_fixture_epoch WHERE singleton=1",
                (),
            )
            .await?;
        ensure!(
            rows.next()
                .await?
                .context("missing ordered fixture epoch")?
                .get::<String>(0)?
                == "ordered_reaction_v2_fixture_not_serving"
                && rows.next().await?.is_none(),
            "wrong ordered fixture epoch"
        );
        drop(rows);
        let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN
            ('telegram_message_reactions','telegram_message_reaction_counts','telegram_message_reaction_state',
             'native_personal_reaction_totals','telegram_user_profiles','telegram_username_aliases') LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected ordered fixture trigger"
        );
        Ok(())
    }

    async fn require_ordered_v2_materialized(
        &self,
        conn: &Connection,
        expected: i64,
    ) -> anyhow::Result<()> {
        let mut rows = conn
            .query(
                "SELECT materialized FROM native_reaction_fixture_epoch WHERE singleton=1",
                (),
            )
            .await?;
        ensure!(
            rows.next()
                .await?
                .context("missing materialization marker")?
                .get::<i64>(0)?
                == expected
                && rows.next().await?.is_none(),
            "ordered fixture materialization gate"
        );
        Ok(())
    }

    /// Reuse the same database owner for read assertions, avoiding a second
    /// simultaneous database object on the same single-process fixture.
    pub(in crate::db::telegram) async fn ordered_v2_fixture_connection(
        &self,
    ) -> anyhow::Result<Connection> {
        let conn = self.connect()?;
        self.require_ordered_v2_fixture(&conn).await?;
        self.require_ordered_v2_materialized(&conn, 1).await?;
        Ok(conn)
    }

    /// One explicitly admitted fixture owner and one read snapshot supply
    /// both refresh candidates and ranking rows. No runtime selector and no
    /// inference of epoch from relation existence.
    pub(in crate::db::telegram) async fn ordered_v2_fixture_rank_pair(
        &self,
        limit: i64,
    ) -> anyhow::Result<(
        Vec<i64>,
        Vec<crate::features::stats::repo::TopReactedMessage>,
    )> {
        let conn = self.connect()?;
        conn.execute("BEGIN", ()).await?;
        self.require_ordered_v2_fixture(&conn).await?;
        self.require_ordered_v2_materialized(&conn, 1).await?;
        let pair =
            crate::features::stats::turso::top_reacted_pair_v2_fixture(&conn, self.chat_id, limit)
                .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(pair)
    }

    /// Build the fixture-only derived personal projection from imported
    /// canonical state, not the raw aggregate compatibility source.
    pub(in crate::db::telegram) async fn bootstrap_ordered_v2_fixture(&self) -> anyhow::Result<()> {
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_ordered_v2_fixture(&tx).await?;
        self.require_ordered_v2_materialized(&tx, 0).await?;
        personal::bootstrap_state_v2_fixture(&tx, self.chat_id).await?;
        ensure!(tx.execute("UPDATE native_reaction_fixture_epoch SET materialized=1 WHERE singleton=1 AND materialized=0",()).await?==1,"ordered fixture marker lost");
        tx.commit().await?;
        Ok(())
    }

    pub(in crate::db::telegram) async fn save_ordered_reaction_v2_fixture(
        &self,
        reaction: &MessageReactionUpdated,
        config: &Config,
        identity: ReactionUpdateIdentity,
    ) -> anyhow::Result<()> {
        let p = self.validate_reaction_event_input(reaction, config)?;
        ensure!(identity.bot_id > 0, "invalid verified reaction bot");
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_ordered_v2_fixture(&tx).await?;
        self.require_ordered_v2_materialized(&tx, 1).await?;
        let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid reaction clock")?;
        if let Some(user) = reaction.user() {
            identity::observe_user(&tx, user, &time_text(now)).await?;
        }
        let message = i64::from(p.message_id);
        let before = personal::capture_state_v2(&tx, p.chat_id, message).await?;
        let old_json = canonical_json_text(&p.old_reactions)?;
        let new_json = canonical_json_text(&p.new_reactions)?;
        let at = time_text(p.event_at);
        let mut rows=tx.query("INSERT INTO telegram_message_reactions
            (chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at,created_at,reaction_bot_id,reaction_update_id)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT DO NOTHING RETURNING id",
            params_from_iter(vec![Value::Integer(p.chat_id),Value::Integer(message),nullable_int(p.user_id),
                nullable_int(p.actor_chat_id),text_value(&old_json),text_value(&new_json),
                text_value(&canonical_json_text(&p.raw_json)?),text_value(&at),text_value(&time_text(now)),
                Value::Integer(identity.bot_id),Value::Integer(i64::from(identity.update_id))])).await?;
        let inserted = rows
            .next()
            .await?
            .map(|row| row.get::<i64>(0))
            .transpose()?;
        ensure!(
            rows.next().await?.is_none(),
            "ordered journal insert returned multiple IDs"
        );
        drop(rows);
        if let Some(id) = inserted {
            if let Some((kind, actor)) = match (p.user_id, p.actor_chat_id) {
                (Some(actor), None) if actor != 0 => Some((1, actor)),
                (None, Some(actor)) if actor != 0 => Some((2, actor)),
                _ => None,
            } {
                let total = i64::try_from(
                    p.new_reactions
                        .as_array()
                        .context("invalid actor list")?
                        .len(),
                )?;
                apply_state(
                    &tx,
                    StateWrite {
                        chat: p.chat_id,
                        message,
                        kind,
                        actor,
                        at: p.event_at,
                        identity,
                        reactions: &p.new_reactions,
                        total,
                    },
                )
                .await?;
            }
            let after = personal::capture_state_v2(&tx, p.chat_id, message).await?;
            let mut deltas = personal::Deltas::new();
            personal::transition(&mut deltas, before, after)?;
            personal::transition(
                &mut deltas,
                None,
                personal::capture_event(&tx, p.chat_id, id).await?,
            )?;
            personal::apply(&tx, p.chat_id, deltas).await?;
        } else {
            // Compare durable receipt, never infer replay merely from an
            // unrelated unique constraint or overwrite a conflicting event.
            let mut rows = tx
                .query(
                    "SELECT count(*) FROM telegram_message_reactions
                WHERE reaction_bot_id=?1 AND reaction_update_id=?2 AND event_at=?3
                  AND chat_id=?4 AND message_id=?5 AND user_id IS ?6 AND actor_chat_id IS ?7
                  AND old_reactions=?8 AND new_reactions=?9",
                    params_from_iter(vec![
                        Value::Integer(identity.bot_id),
                        Value::Integer(i64::from(identity.update_id)),
                        text_value(&at),
                        Value::Integer(p.chat_id),
                        Value::Integer(message),
                        nullable_int(p.user_id),
                        nullable_int(p.actor_chat_id),
                        text_value(&old_json),
                        text_value(&new_json),
                    ]),
                )
                .await?;
            ensure!(
                rows.next()
                    .await?
                    .context("missing journal replay result")?
                    .get::<i64>(0)?
                    == 1
                    && rows.next().await?.is_none(),
                "conflicting ordered journal update identity"
            );
        }
        tx.commit().await?;
        Ok(())
    }

    pub(in crate::db::telegram) async fn save_ordered_count_v2_fixture(
        &self,
        reaction: &MessageReactionCountUpdated,
        config: &Config,
        identity: ReactionUpdateIdentity,
    ) -> anyhow::Result<()> {
        let p = self.validate_reaction_count_input(reaction, config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_ordered_v2_fixture(&tx).await?;
        self.require_ordered_v2_materialized(&tx, 1).await?;
        let message = i64::from(p.message_id);
        let before = personal::capture_state_v2(&tx, p.chat_id, message).await?;
        let decision = apply_state(
            &tx,
            StateWrite {
                chat: p.chat_id,
                message,
                kind: 0,
                actor: 0,
                at: p.event_at,
                identity,
                reactions: &p.reactions,
                total: p.total_count,
            },
        )
        .await?;
        if decision == Decision::Apply {
            let now = DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
                .context("invalid reaction clock")?;
            ensure!(tx.execute("INSERT INTO telegram_message_reaction_counts
                (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at,reaction_bot_id,reaction_update_id)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                ON CONFLICT(chat_id,message_id) DO UPDATE SET reactions=excluded.reactions,total_count=excluded.total_count,
                raw_json=excluded.raw_json,event_at=excluded.event_at,updated_at=excluded.updated_at,
                reaction_bot_id=excluded.reaction_bot_id,reaction_update_id=excluded.reaction_update_id",
                turso::params![p.chat_id,message,canonical_json_text(&p.reactions)?,p.total_count,
                    canonical_json_text(&p.raw_json)?,time_text(p.event_at),time_text(now),
                    identity.bot_id,i64::from(identity.update_id)]).await?==1,"aggregate shadow write not applied");
            let after = personal::capture_state_v2(&tx, p.chat_id, message).await?;
            let mut deltas = personal::Deltas::new();
            personal::transition(&mut deltas, before, after)?;
            personal::apply(&tx, p.chat_id, deltas).await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

/// Decoder coverage on the existing authored ordered relation. Origin and
/// sequence are stored metadata only; this fixture grants no ownership.
#[tokio::test]
async fn ordered_state_reader_live_metadata_and_canonical_errors() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ordered-state-reader.db");
    let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute(STATE_DDL, ()).await?;
    const CHAT: i64 = -1004242;
    const CLOCK: &str = "2026-01-01 00:00:00.123456+00:00";
    const CANONICAL: &str = r#"[{"emoji":"👍","type":"emoji"}]"#;
    const NONCANONICAL: &str = r#"[{"type":"emoji","emoji":"👍"}]"#;
    // Same chat, message and kind with two independent actor identities.
    let insert = "INSERT INTO telegram_message_reaction_state
        (chat_id,message_id,actor_kind,actor_id,event_at,origin,bot_id,source_id,reactions,total_count)
        VALUES(?1,101,1,?2,?3,1,11,?4,?5,1)";
    for (actor, seq, clock, payload) in [
        (7001i64, 42i64, CLOCK, CANONICAL),
        (7002, 43, CLOCK, CANONICAL),
        (7003, 44, CLOCK, NONCANONICAL),
        (7004, 45, "2026-01-01T00:00:00.123456Z", CANONICAL),
    ] {
        assert_eq!(
            conn.execute(insert, (CHAT, actor, clock, seq, payload))
                .await?,
            1
        );
    }
    let at = DateTime::parse_from_rfc3339("2026-01-01T00:00:00.123456Z")?.with_timezone(&Utc);
    for (actor, seq) in [(7001, 42), (7002, 43)] {
        let row = read_ordered_state_on(&conn, CHAT, 101, 1, actor)
            .await?
            .context("live-origin fixture row")?;
        assert_eq!(
            (row.at, row.origin, row.bot, row.seq, row.total),
            (at, 1, 11, seq, 1)
        );
        assert_eq!(row.payload, CANONICAL);
    }
    assert!(
        read_ordered_state_on(&conn, CHAT, 101, 1, 7005)
            .await?
            .is_none()
    );
    // Valid JSON but noncanonical key order is accepted by the table's
    // JSON/array constraint; the decoder independently rejects it.
    assert_eq!(
        read_ordered_state_on(&conn, CHAT, 101, 1, 7003)
            .await
            .err()
            .context("noncanonical JSON must fail decoding")?
            .to_string(),
        "noncanonical reaction state"
    );
    // T/Z clock is a valid instant but not the canonical storage clock.
    assert_eq!(
        read_ordered_state_on(&conn, CHAT, 101, 1, 7004)
            .await
            .err()
            .context("noncanonical timestamp must fail decoding")?
            .to_string(),
        "archive timestamp isn't canonical UTC"
    );
    // Invalid JSON and non-array JSON are excluded by the authored DDL,
    // not evidence of reader-level rejection on that qualified layout.
    for payload in ["{", "{}"] {
        assert!(
            conn.execute(insert, (CHAT, 7006i64, CLOCK, 46i64, payload))
                .await
                .is_err()
        );
        assert!(
            read_ordered_state_on(&conn, CHAT, 101, 1, 7006)
                .await?
                .is_none()
        );
    }
    Ok(())
}
