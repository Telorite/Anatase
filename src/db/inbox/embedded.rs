use super::{InboxDecision, MAX_INBOX_ATTEMPTS, PendingUpdate};
use anyhow::Context;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// A single open store per staged, dedicated inbox file. One process only.
/// SQL operations are atomic statements; the gate serializes local access.
pub struct TursoInbox {
    db: turso::Database,
    gate: Mutex<()>,
}

/// Closed set matching the existing canonical inbox wire kinds. No caller
/// supplied string or arbitrary serialized value can select event preadmission.
#[derive(Clone, Copy)]
enum PreadmitKind {
    Message,
    EditedMessage,
    Reaction,
    ReactionCount,
    ChatMember,
}
impl PreadmitKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::EditedMessage => "edited_message",
            Self::Reaction => "message_reaction",
            Self::ReactionCount => "message_reaction_count",
            Self::ChatMember => "chat_member",
        }
    }
}

#[cfg(test)]
use crate::db::turso_time::canonical_timestamp;
use crate::db::turso_time::{canonical_imported_timestamp, canonical_pg_timestamp};

// The generic migration preserves declared column types but not defaults
// or CHECK constraints. Validate those types, key shape and existing values
// before adding our index or writing anything. This also rejects files made
// by the earlier milliseconds prototype instead of coercing their values.
async fn validate_existing_schema(conn: &turso::Connection) -> anyhow::Result<()> {
    let mut rows = conn
        .query("PRAGMA table_info(telegram_update_inbox)", ())
        .await?;
    let mut columns = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().await? {
        columns.insert(
            row.get::<String>(1)?,
            (
                row.get::<String>(2)?.to_uppercase(),
                row.get::<i64>(3)?,
                row.get::<i64>(5)?,
            ),
        );
    }
    if columns.is_empty() {
        return Ok(());
    }
    let spec = [
        ("bot_id", "INTEGER", 1, 1),
        ("update_id", "INTEGER", 1, 2),
        ("kind", "TEXT", 1, 0),
        ("payload", "TEXT", 1, 0),
        ("status", "TEXT", 1, 0),
        ("attempts", "INTEGER", 1, 0),
        ("last_error", "TEXT", 0, 0),
        ("received_at", "TEXT", 1, 0),
        ("processed_at", "TEXT", 0, 0),
    ];
    anyhow::ensure!(
        columns.len() == spec.len()
            && spec.iter().all(|(name, ty, notnull, pk)| {
                columns
                    .get(*name)
                    .is_some_and(|(actual, n, p)| actual == *ty && n == notnull && p == pk)
            }),
        "incompatible staged inbox schema"
    );
    let mut invalid = conn.query("SELECT 1 FROM telegram_update_inbox WHERE
        status NOT IN ('pending','done','dead') OR typeof(attempts) != 'integer' OR attempts<0
        OR kind NOT IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')
        OR typeof(bot_id)!='integer' OR typeof(update_id)!='integer' OR typeof(payload)!='text'
        OR typeof(received_at) != 'text' OR (processed_at IS NOT NULL AND (typeof(processed_at) != 'text' OR processed_at=''))
        LIMIT 1", ()).await?;
    anyhow::ensure!(
        invalid.next().await?.is_none(),
        "invalid imported inbox status, kind or timestamp type"
    );
    let mut times = conn
        .query(
            "SELECT received_at,COALESCE(processed_at,'') FROM telegram_update_inbox",
            (),
        )
        .await?;
    while let Some(row) = times.next().await? {
        let received: String = row.get(0)?;
        let processed: String = row.get(1)?;
        anyhow::ensure!(
            canonical_imported_timestamp(&received)
                && (processed.is_empty() || canonical_imported_timestamp(&processed)),
            "invalid imported inbox timestamp"
        );
    }
    Ok(())
}

/// The independently authored actual ingress program owns receipt/cursor
/// transitions, not this generic inbox. Recognize reserved actual objects
/// even in a non-audit build, including an incomplete/partial program.
/// Old fixture owner layouts do not contain these actual-only columns.
/// No fallback/repair and no inference from the numeric admission version.
async fn refuse_actual_generic(conn: &turso::Connection) -> anyhow::Result<()> {
    let mut rows = conn.query("SELECT 1 FROM sqlite_schema WHERE name IN ('native_actual_ingress_inbox_insert','native_actual_ingress_inbox_delete','native_actual_ingress_inbox_update','native_actual_ingress_marker_insert','native_actual_ingress_marker_delete','native_actual_ingress_marker_update') LIMIT 1", ()).await?;
    anyhow::ensure!(
        rows.next().await?.is_none(),
        "actual ingress program refuses generic inbox mutation/replay/prune"
    );
    drop(rows);
    // Any actual-only owner field is enough to refuse. This handles partial
    // setup or removed guards without treating old selected V1–12 as actual.
    let mut rows = conn
        .query("PRAGMA table_info(telegram_ingress_owner)", ())
        .await?;
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(1)?;
        anyhow::ensure!(
            !matches!(
                name.as_str(),
                "source_binding_digest"
                    | "cursor_domain"
                    | "cursor_epoch"
                    | "cursor_freeze"
                    | "cursor_next_offset"
                    | "cursor_serial"
                    | "cursor_observed_at"
            ),
            "actual ingress owner refuses generic inbox mutation/replay/prune"
        );
    }
    Ok(())
}

impl TursoInbox {
    pub async fn open(path: &Path) -> anyhow::Result<Arc<Self>> {
        let path = path.to_str().context("non-UTF8 inbox path")?;
        let db = turso::Builder::new_local(path)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db).await
    }

    pub(crate) async fn from_database(db: turso::Database) -> anyhow::Result<Arc<Self>> {
        let store = Arc::new(Self {
            db,
            gate: Mutex::new(()),
        });
        let conn = store.connect()?;
        refuse_actual_generic(&conn).await?;
        validate_existing_schema(&conn).await?;
        let mut mode = conn.query("PRAGMA journal_mode = WAL", ()).await?;
        let row = mode.next().await?.context("missing journal mode")?;
        anyhow::ensure!(
            row.get::<String>(0)?.eq_ignore_ascii_case("wal"),
            "inbox needs WAL"
        );
        drop(mode);
        conn.execute("CREATE TABLE IF NOT EXISTS telegram_update_inbox (
            bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK (kind IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','done','dead')),
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            received_at TEXT NOT NULL, processed_at TEXT,
            PRIMARY KEY (bot_id,update_id)
        )", ()).await?;
        conn.execute("CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx ON telegram_update_inbox(bot_id,update_id) WHERE status = 'pending'", ()).await?;
        Ok(store)
    }

    fn connect(&self) -> anyhow::Result<turso::Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(conn)
    }

    /// Storage-only preadmission. Success confirms a committed canonical row,
    /// not a handler claim or permission to ACK a complete ingress prefix.
    /// The caller must enforce the existing selected owner and route scope.
    #[allow(dead_code)] // Not wired into ordinary polling until claim/epoch qualify.
    pub(crate) async fn preadmit_text_message(
        &self,
        bot: i64,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<super::Preadmission> {
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("preadmission requires a new text message");
        };
        anyhow::ensure!(
            bot > 0 && msg.text().is_some(),
            "invalid text message preadmission"
        );
        self.preadmit_typed_update(bot, update, PreadmitKind::Message)
            .await
    }

    /// Existing non-command archive events only. Caller verifies exact
    /// selected owner and existing typed route eligibility before storage.
    #[allow(dead_code)] // Not wired into ordinary polling or claims.
    pub(crate) async fn preadmit_archive_event(
        &self,
        bot: i64,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<super::Preadmission> {
        use teloxide::types::UpdateKind;
        let kind = match &update.kind {
            UpdateKind::EditedMessage(msg) if msg.text().is_some() => PreadmitKind::EditedMessage,
            UpdateKind::MessageReaction(_) => PreadmitKind::Reaction,
            UpdateKind::MessageReactionCount(_) => PreadmitKind::ReactionCount,
            UpdateKind::ChatMember(_) => PreadmitKind::ChatMember,
            _ => anyhow::bail!("unsupported archive event preadmission kind"),
        };
        anyhow::ensure!(bot > 0, "invalid archive preadmission bot");
        self.preadmit_typed_update(bot, update, kind).await
    }

    async fn preadmit_typed_update(
        &self,
        bot: i64,
        update: &teloxide::types::Update,
        kind: PreadmitKind,
    ) -> anyhow::Result<super::Preadmission> {
        let id = i64::from(update.id.0);
        let (canonical, payload) = super::canonical_inbox_update(update)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        let decision =
            Self::preadmit_in_transaction(&tx, bot, id, kind, &canonical, payload).await?;
        // Any statement/COMMIT error (including uncertain success) returns Err.
        // An equivalent retry checks the first committed row without mutation.
        tx.commit().await?;
        Ok(decision)
    }

    #[cfg(test)]
    async fn preadmit_text_in_transaction(
        conn: &turso::Connection,
        bot: i64,
        id: i64,
        canonical: &serde_json::Value,
        payload: String,
    ) -> anyhow::Result<super::Preadmission> {
        Self::preadmit_in_transaction(conn, bot, id, PreadmitKind::Message, canonical, payload)
            .await
    }

    async fn preadmit_in_transaction(
        conn: &turso::Connection,
        bot: i64,
        id: i64,
        kind: PreadmitKind,
        canonical: &serde_json::Value,
        payload: String,
    ) -> anyhow::Result<super::Preadmission> {
        use super::Preadmission;
        // Insert-first ON CONFLICT cannot be used by the actual immutable
        // guard (which forbids any existing-key INSERT before REPLACE).
        refuse_actual_generic(conn).await?;
        let inserted = conn.execute(
            "INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,received_at,status,attempts)
             VALUES (?,?,?,?,?,'pending',0) ON CONFLICT(bot_id,update_id) DO NOTHING",
            (bot, id, kind.as_str(), payload, canonical_pg_timestamp(chrono::Utc::now())?),
        ).await?;
        anyhow::ensure!(inserted <= 1, "unexpected preadmission row count");
        let mut rows = conn.query(
            "SELECT kind,payload,status,attempts FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",
            (bot,id),
        ).await?;
        let row = rows.next().await?.context("preadmission row missing")?;
        let saved: serde_json::Value = serde_json::from_str(&row.get::<String>(1)?)?;
        anyhow::ensure!(
            row.get::<String>(0)? == kind.as_str() && saved == *canonical,
            "conflicting canonical inbox update"
        );
        let status = row.get::<String>(2)?;
        let attempts = row.get::<i64>(3)?;
        anyhow::ensure!(attempts >= 0, "invalid inbox attempts");
        let decision = match (inserted, status.as_str(), attempts) {
            (1, "pending", 0) => Preadmission::InsertedPending,
            (0, "pending", _) => Preadmission::ExistingPending,
            (0, "done" | "dead", _) => Preadmission::ExistingTerminal,
            _ => anyhow::bail!("invalid preadmission row state"),
        };
        anyhow::ensure!(rows.next().await?.is_none(), "multiple preadmission rows");
        drop(rows);
        Ok(decision)
    }

    #[cfg(test)]
    async fn refuse_v12_generic(&self, conn: &turso::Connection) -> anyhow::Result<()> {
        let mut rows=conn.query("SELECT sql FROM sqlite_schema WHERE type='table' AND name='telegram_ingress_owner'",()).await?;
        if let Some(row) = rows.next().await? {
            let got = row.get::<String>(0)?;
            let expected = claim_stage::selected_v12_objects()[0].1;
            anyhow::ensure!(
                crate::db::turso_native::norm_ddl(&got)
                    != crate::db::turso_native::norm_ddl(expected),
                "V12 owner refuses generic inbox mutation/replay/prune"
            );
        }
        Ok(())
    }
    pub async fn record_update(
        &self,
        bot: i64,
        update: i64,
        kind: &str,
        payload: serde_json::Value,
    ) -> anyhow::Result<InboxDecision> {
        let _guard = self.gate.lock().await;
        let conn = self.connect()?;
        refuse_actual_generic(&conn).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        anyhow::ensure!(
            matches!(
                kind,
                "message"
                    | "edited_message"
                    | "message_reaction"
                    | "message_reaction_count"
                    | "chat_member"
            ),
            "unsupported inbox kind"
        );
        let payload = serde_json::to_string(&payload)?;
        // First payload wins; terminal rows never resurrect. Return the
        // new attempt count, distinguishing an insertion from a replay.
        let mut rows = conn
            .query(
                "INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,received_at,status,attempts)
            VALUES (?,?,?,?,?,'pending',0) ON CONFLICT(bot_id,update_id) DO UPDATE SET attempts=attempts+1
            WHERE status='pending' RETURNING attempts",
                (
                    bot,
                    update,
                    kind,
                    payload.as_str(),
                    canonical_pg_timestamp(chrono::Utc::now())?,
                ),
            )
            .await?;
        let decision = match rows.next().await? {
            None => return Ok(InboxDecision::AlreadyDone),
            Some(row) if row.get::<i64>(0)? == 0 => InboxDecision::Recorded,
            Some(_) => InboxDecision::ReplayPending,
        };
        // Finish the returning statement before reporting durable success.
        anyhow::ensure!(rows.next().await?.is_none(), "multiple inbox rows affected");
        Ok(decision)
    }

    pub async fn mark_done(&self, bot: i64, update: i64) -> anyhow::Result<()> {
        let _guard = self.gate.lock().await;
        let conn = self.connect()?;
        refuse_actual_generic(&conn).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        conn.execute(
            "UPDATE telegram_update_inbox SET status='done', processed_at=?, last_error=NULL
          WHERE bot_id=? AND update_id=? AND status='pending'",
            (canonical_pg_timestamp(chrono::Utc::now())?, bot, update),
        )
        .await?;
        Ok(())
    }

    pub async fn record_failure(
        &self,
        bot: i64,
        update: i64,
        error_class: &str,
    ) -> anyhow::Result<()> {
        let _guard = self.gate.lock().await;
        let conn = self.connect()?;
        refuse_actual_generic(&conn).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        conn.execute(
            "UPDATE telegram_update_inbox SET attempts=attempts+1,last_error=?,
          status=CASE WHEN attempts+1>=? THEN 'dead' ELSE 'pending' END
          WHERE bot_id=? AND update_id=? AND status='pending'",
            (error_class, i64::from(MAX_INBOX_ATTEMPTS), bot, update),
        )
        .await?;
        Ok(())
    }

    pub async fn pending_updates(
        &self,
        bot: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<PendingUpdate>> {
        anyhow::ensure!(limit >= 0, "negative inbox limit");
        let _guard = self.gate.lock().await;
        let conn = self.connect()?;
        refuse_actual_generic(&conn).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        let mut rows = conn
            .query(
                "SELECT update_id,kind,payload FROM telegram_update_inbox
            WHERE bot_id=? AND status='pending' ORDER BY update_id LIMIT ?",
                (bot, limit),
            )
            .await?;
        let mut output = Vec::new();
        while let Some(row) = rows.next().await? {
            output.push(PendingUpdate {
                update_id: row.get(0)?,
                kind: row.get(1)?,
                payload: serde_json::from_str(&row.get::<String>(2)?)?,
            });
        }
        Ok(output)
    }

    pub async fn prune_done(&self, retention_days: i64) -> anyhow::Result<u64> {
        let _guard = self.gate.lock().await;
        let now = chrono::Utc::now();
        let cutoff = |days| -> anyhow::Result<String> {
            let duration = chrono::TimeDelta::try_days(days).context("inbox cutoff overflow")?;
            canonical_pg_timestamp(
                now.checked_sub_signed(duration)
                    .context("inbox cutoff overflow")?,
            )
        };
        let mut conn = self.connect()?;
        refuse_actual_generic(&conn).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&conn).await?;
        // Explicit typed command-intent rows reference the inbox; retention
        // must cascade rather than leave a dangling receipt on native files.
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut mode = conn.query("PRAGMA foreign_keys", ()).await?;
        anyhow::ensure!(
            mode.next()
                .await?
                .context("native inbox FK mode absent")?
                .get::<i64>(0)?
                == 1,
            "native inbox retention requires FK enforcement"
        );
        drop(mode);
        // A standalone legacy archive may have no rules schema. If rules
        // tables exist, require the progress relation instead of pruning
        // through a partial layout. Inspect and delete in the same writer
        // transaction so concurrent schema creation cannot split the check.
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        refuse_actual_generic(&tx).await?;
        #[cfg(test)]
        self.refuse_v12_generic(&tx).await?;
        let mut objects = tx.query(
            "select name,type from sqlite_schema where name glob 'rule_*' and type in ('table','view')",
            (),
        ).await?;
        let (mut any_rules, mut progress_table) = (false, false);
        while let Some(row) = objects.next().await? {
            any_rules = true;
            if row.get::<String>(0)? == "rule_event_progress" {
                anyhow::ensure!(
                    row.get::<String>(1)? == "table",
                    "invalid rules progress relation"
                );
                progress_table = true;
            }
        }
        drop(objects);
        anyhow::ensure!(
            !any_rules || progress_table,
            "partial rules schema refuses inbox prune"
        );
        let removed = if progress_table {
            let mut columns = tx
                .query("PRAGMA table_info(rule_event_progress)", ())
                .await?;
            let mut required = std::collections::BTreeSet::new();
            while let Some(row) = columns.next().await? {
                let name = row.get::<String>(1)?;
                let expected = match name.as_str() {
                    "bot_id" => Some("INTEGER"),
                    "event_id" | "status" => Some("TEXT"),
                    _ => None,
                };
                if let Some(expected) = expected {
                    anyhow::ensure!(
                        row.get::<String>(2)?.eq_ignore_ascii_case(expected)
                            && row.get::<i64>(3)? == 1,
                        "invalid rules progress column"
                    );
                    required.insert(name);
                }
            }
            drop(columns);
            anyhow::ensure!(required.len() == 3, "incomplete rules progress columns");
            tx.execute(
                ordinary_rule_retention_guard!(
                    "DELETE FROM telegram_update_inbox AS i WHERE \
                     ((i.status='done' AND i.processed_at<?) OR (i.status='dead' AND i.received_at<?))",
                    ""
                ),
                (cutoff(retention_days)?,cutoff(30)?),
            ).await?
        } else {
            tx.execute(
                "DELETE FROM telegram_update_inbox WHERE \
                 (status='done' AND processed_at<?) OR (status='dead' AND received_at<?)",
                (cutoff(retention_days)?, cutoff(30)?),
            )
            .await?
        };
        tx.commit().await?;
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::inbox::InboxStore;
    use serde_json::json;

    async fn lifecycle(store: &InboxStore, bot: i64) {
        assert_eq!(
            store
                .record_update(bot, 200, "message", json!({"value":42}))
                .await
                .unwrap(),
            InboxDecision::Recorded
        );
        assert_eq!(
            store
                .record_update(bot, 100, "message", json!({}))
                .await
                .unwrap(),
            InboxDecision::Recorded
        );
        assert_eq!(
            store
                .record_update(bot, 200, "message", json!({"value":99}))
                .await
                .unwrap(),
            InboxDecision::ReplayPending
        );
        let rows = store.pending_updates(bot, 2).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| r.update_id).collect::<Vec<_>>(),
            vec![100, 200]
        );
        assert_eq!(rows[1].payload, json!({"value":42}));
        assert_eq!(store.pending_updates(bot + 1, 2).await.unwrap().len(), 0);
        store.mark_done(bot, 100).await.unwrap();
        assert_eq!(
            store
                .record_update(bot, 100, "message", json!({}))
                .await
                .unwrap(),
            InboxDecision::AlreadyDone
        );
        for _ in 1..MAX_INBOX_ATTEMPTS {
            store.record_failure(bot, 200, "io").await.unwrap();
        }
        assert_eq!(
            store
                .record_update(bot, 200, "message", json!({}))
                .await
                .unwrap(),
            InboxDecision::AlreadyDone
        );
        store.mark_done(bot, 200).await.unwrap();
        assert!(store.pending_updates(bot, 100).await.unwrap().is_empty());
        assert_eq!(
            store
                .record_update(bot, 350, "edited_message", json!({"pending":true}))
                .await
                .unwrap(),
            InboxDecision::Recorded
        );
    }

    #[test]
    fn embedded_timestamp_order_tracks_real_instants_and_rejects_noncanonical_values() {
        let wire = [
            "2020-01-02T03:04:05Z",
            "2020-01-02T03:04:05.001Z",
            "2020-01-02T03:04:05.100Z",
            "2020-01-02T03:04:05.100001Z",
            "2020-01-02T03:04:05.100001001Z",
            "2020-01-02T03:04:05.999999Z",
            "2020-01-02T03:04:06Z",
        ];
        let canonical = |raw| {
            canonical_timestamp(
                chrono::DateTime::parse_from_rfc3339(raw)
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            )
        };
        let ordered = wire.map(canonical);
        assert!(ordered.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(
            ordered
                .iter()
                .all(|text| canonical_imported_timestamp(text))
        );
        assert_eq!(canonical("2020-01-02T04:04:05.100001+01:00"), ordered[3]);
        assert!(!canonical_imported_timestamp(
            "2020-01-02 04:04:05.100001+01:00"
        ));
        assert!(!canonical_imported_timestamp(
            "2020-01-02 03:04:05.10+00:00"
        ));
    }

    #[tokio::test]
    async fn embedded_new_inbox_times_are_exact_pg_precision() {
        let dir = tempfile::tempdir().unwrap();
        let store = TursoInbox::open(&dir.path().join("inbox.db"))
            .await
            .unwrap();
        store
            .record_update(1, 1, "message", json!({}))
            .await
            .unwrap();
        store.mark_done(1, 1).await.unwrap();
        let c = store.connect().unwrap();
        let mut rows = c
            .query(
                "SELECT received_at,processed_at FROM telegram_update_inbox",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        for i in [0, 1] {
            let text = row.get::<String>(i).unwrap();
            let time = crate::db::turso_time::parse_canonical_timestamp(&text).unwrap();
            assert_eq!(time.timestamp_subsec_nanos() % 1_000, 0);
            assert_eq!(canonical_pg_timestamp(time).unwrap(), text);
        }
        assert!(rows.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn embedded_real_inbox_lifecycle_and_reopen() {
        let path = std::env::temp_dir().join(format!(
            "anatase-inbox-{}-{}.db",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        {
            let store = InboxStore::Turso(TursoInbox::open(&path).await.unwrap());
            lifecycle(&store, 1).await;
        }
        {
            let store = InboxStore::Turso(TursoInbox::open(&path).await.unwrap());
            let rows = store.pending_updates(1, 10).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].update_id, 350);
            assert_eq!(rows[0].payload, json!({"pending":true}));
            assert_eq!(
                store
                    .record_update(1, 100, "message", json!({}))
                    .await
                    .unwrap(),
                InboxDecision::AlreadyDone
            );
            assert_eq!(
                store
                    .record_update(1, 200, "message", json!({}))
                    .await
                    .unwrap(),
                InboxDecision::AlreadyDone
            );
            assert_eq!(store.prune_done(7).await.unwrap(), 0);
            store.mark_done(1, 350).await.unwrap();
            assert!(store.pending_updates(1, 10).await.unwrap().is_empty());
        }
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn embedded_accepts_importer_shape_and_rejects_bad_schema_without_writing() {
        let path = std::env::temp_dir().join(format!(
            "anatase-import-inbox-{}-{}.db",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        {
            // Mirror the generic importer's schema: no SQL defaults or CHECKs.
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            conn.execute("CREATE TABLE telegram_update_inbox (
                bot_id INTEGER NOT NULL,update_id INTEGER NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL,
                status TEXT NOT NULL,attempts INTEGER NOT NULL,last_error TEXT,
                received_at TEXT NOT NULL,processed_at TEXT,PRIMARY KEY(bot_id,update_id))",()).await.unwrap();
            conn.execute("INSERT INTO telegram_update_inbox VALUES
                (7,1,'message','{}','pending',9,'io','2020-01-02 03:04:05.123456+00:00',NULL),
                (7,2,'message','{}','done',0,NULL,'2020-01-02 03:04:05+00:00','2020-01-02 03:04:06+00:00'),
                (7,3,'message','{}','dead',10,'io','2020-01-02 03:04:05+00:00',NULL)",()).await.unwrap();
        }
        {
            let store = TursoInbox::open(&path).await.unwrap();
            assert_eq!(store.pending_updates(7, 10).await.unwrap()[0].update_id, 1);
            assert_eq!(
                store
                    .record_update(7, 2, "message", json!({}))
                    .await
                    .unwrap(),
                InboxDecision::AlreadyDone
            );
            assert_eq!(
                store
                    .record_update(7, 3, "message", json!({}))
                    .await
                    .unwrap(),
                InboxDecision::AlreadyDone
            );
            store.record_failure(7, 1, "io").await.unwrap();
            assert!(store.pending_updates(7, 10).await.unwrap().is_empty());
            assert_eq!(store.prune_done(7).await.unwrap(), 3);
            // No defaults in imported schema: record_update must supply status and attempts.
            assert_eq!(
                store
                    .record_update(7, 4, "message", json!({}))
                    .await
                    .unwrap(),
                InboxDecision::Recorded
            );
            let conn = store.connect().unwrap();
            conn.execute(
                "UPDATE telegram_update_inbox SET received_at='not-a-date'",
                (),
            )
            .await
            .unwrap();
        }
        assert!(TursoInbox::open(&path).await.is_err());
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn
                .query(
                    "SELECT received_at FROM telegram_update_inbox WHERE bot_id=7 AND update_id=4",
                    (),
                )
                .await
                .unwrap();
            assert_eq!(
                rows.next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap(),
                "not-a-date"
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn embedded_refuses_incompatible_declared_timestamp_type() {
        let path = std::env::temp_dir().join(format!(
            "anatase-incompatible-inbox-{}-{}.db",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            conn.execute("CREATE TABLE telegram_update_inbox (
                bot_id INTEGER NOT NULL,update_id INTEGER NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL,
                status TEXT NOT NULL,attempts INTEGER NOT NULL,last_error TEXT,
                received_at INTEGER NOT NULL,processed_at INTEGER,PRIMARY KEY(bot_id,update_id))",()).await.unwrap();
            conn.execute("INSERT INTO telegram_update_inbox VALUES (7,1,'message','{}','pending',0,NULL,123,NULL)",()).await.unwrap();
        }
        assert!(TursoInbox::open(&path).await.is_err());
        {
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn
                .query(
                    "SELECT received_at FROM telegram_update_inbox WHERE bot_id=7 AND update_id=1",
                    (),
                )
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                123
            );
            let mut indexes = conn
                .query(
                    "SELECT 1 FROM sqlite_schema WHERE name='telegram_update_inbox_pending_idx'",
                    (),
                )
                .await
                .unwrap();
            assert!(indexes.next().await.unwrap().is_none());
        }
        let _ = std::fs::remove_file(path);
    }

    /// Requires a disposable, freshly migrated PostgreSQL database.
    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
    async fn postgres_inbox_same_lifecycle() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let bot = 902000000001;
        let store = InboxStore::Postgres(pool.clone());
        lifecycle(&store, bot).await;
        let rows = store.pending_updates(bot, 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload, json!({"pending":true}));
        sqlx::query("DELETE FROM public.telegram_update_inbox WHERE bot_id=$1")
            .bind(bot)
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[cfg(test)]
#[path = "claim_stage.rs"]
pub(crate) mod claim_stage;
