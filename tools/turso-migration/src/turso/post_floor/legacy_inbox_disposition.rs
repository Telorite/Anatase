//! Aggregate-only diagnostic for exact reconciled legacy inbox rows.
//! Called only inside the existing immutable post-floor read transaction.
//! Structural envelope checks are not a Telegram typed-parser/effect proof.
//! A pending row, including attempts=0, is never eligible for automatic replay.
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use turso::{Connection, Value};

#[derive(Clone, Copy)]
enum Scope {
    Selected {
        bot: i64,
        chat: i64,
    },
    #[cfg(test)]
    Unscoped,
}

/// In-process evidence, not a serialized trust token or runtime admission.
/// No raw payload, row identifiers, database handle or path escapes.
pub struct LegacyInboxDisposition {
    scope: Scope,
    pub total: usize,
    pub done: usize,
    pub dead: usize,
    pub pending: usize,
    pub pending_selected_envelope_uncertain: usize,
    pub pending_foreign_scope_uncertain: usize,
    pub pending_malformed_envelope_uncertain: usize,
    #[cfg(test)]
    pub(super) pending_unscoped_envelope_uncertain: usize,
    pub typed_sha256: String,
}
impl LegacyInboxDisposition {
    pub fn matches_scope(&self, bot: i64, chat: i64) -> bool {
        matches!(self.scope, Scope::Selected { bot: selected_bot, chat: selected_chat } if selected_bot == bot && selected_chat == chat)
    }
    pub fn requires_reconciliation(&self) -> bool {
        self.pending != 0
    }

    /// Read-only, cold-boundary comparison within a caller-held transaction.
    /// A caller must borrow this evidence from the verified scoped origin, not
    /// construct authority from observed counts or a digest. This method does
    /// not mint an owner, authorize writes/replay or prove an immutable fence.
    /// The caller must separately enforce legacy immutability and ownership
    /// before relying on an exact-key hot-path check.
    pub async fn verify_terminal_unmarked_in_transaction(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        bot: i64,
        chat: i64,
    ) -> Result<()> {
        ensure!(
            self.matches_scope(bot, chat)
                && !self.requires_reconciliation()
                && self.done.checked_add(self.dead) == Some(self.total),
            "legacy terminal comparison requires scoped terminal evidence"
        );
        let observed = read_scan(
            tx,
            Scan::new(bot, chat)?,
            self.total,
            ScanSource::UnmarkedReceiptJoin,
        )
        .await?;
        ensure!(
            !observed.requires_reconciliation()
                && observed.total == self.total
                && observed.done == self.done
                && observed.dead == self.dead
                && observed.typed_sha256 == self.typed_sha256,
            "unmarked terminal legacy evidence mismatch"
        );
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum ScanSource {
    FullSource,
    UnmarkedReceiptJoin,
}

struct Scan {
    report: LegacyInboxDisposition,
    previous: Option<(i64, i64)>,
    hash: Sha256,
}

#[derive(Clone, Copy)]
enum Envelope {
    SelectedUncertain,
    ForeignUncertain,
    MalformedUncertain,
    #[cfg(test)]
    UnscopedUncertain,
}

fn pending_envelope(
    bot: i64,
    update_id: i64,
    kind: &str,
    payload: &str,
    report: &LegacyInboxDisposition,
) -> Envelope {
    if matches!(report.scope, Scope::Selected { bot: selected_bot, .. } if bot != selected_bot) {
        // Foreign owner remains pending even if its opaque body is malformed.
        return Envelope::ForeignUncertain;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) else {
        return Envelope::MalformedUncertain;
    };
    let Some(value) = value.as_object() else {
        return Envelope::MalformedUncertain;
    };
    // Only the envelope, never a reconstructed Update or a source-effect
    // decision. Reject conflicting identity and additional top-level shapes.
    if value.len() != 2 || value.get("update_id").and_then(|v| v.as_i64()) != Some(update_id) {
        return Envelope::MalformedUncertain;
    }
    let Some(chat) = value
        .get(kind)
        .and_then(|v| v.get("chat"))
        .and_then(|v| v.get("id"))
        .and_then(|v| v.as_i64())
    else {
        return Envelope::MalformedUncertain;
    };
    match report.scope {
        Scope::Selected {
            chat: selected_chat,
            ..
        } if chat != selected_chat => Envelope::ForeignUncertain,
        Scope::Selected { .. } => Envelope::SelectedUncertain,
        #[cfg(test)]
        Scope::Unscoped => Envelope::UnscopedUncertain,
    }
}

impl Scan {
    fn new(bot: i64, chat: i64) -> Result<Self> {
        ensure!(bot > 0 && chat < 0, "invalid legacy disposition scope");
        Ok(Self::with_scope(Scope::Selected { bot, chat }))
    }

    fn with_scope(scope: Scope) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"anatase-legacy-inbox-disposition-v1");
        Self {
            report: LegacyInboxDisposition {
                scope,
                total: 0,
                done: 0,
                dead: 0,
                pending: 0,
                pending_selected_envelope_uncertain: 0,
                pending_foreign_scope_uncertain: 0,
                pending_malformed_envelope_uncertain: 0,
                #[cfg(test)]
                pending_unscoped_envelope_uncertain: 0,
                typed_sha256: String::new(),
            },
            previous: None,
            hash,
        }
    }

    fn push(&mut self, values: &[Value]) -> Result<()> {
        let [Value::Integer(bot), Value::Integer(update), Value::Text(kind), Value::Text(payload), Value::Text(status), Value::Integer(attempts), error, Value::Text(_received), processed] =
            values
        else {
            anyhow::bail!("legacy disposition row type mismatch");
        };
        ensure!(
            *bot > 0
                && (0..=i64::from(u32::MAX)).contains(update)
                && *attempts >= 0
                && matches!(
                    kind.as_str(),
                    "message"
                        | "edited_message"
                        | "message_reaction"
                        | "message_reaction_count"
                        | "chat_member"
                )
                && matches!(error, Value::Null | Value::Text(_))
                && matches!(processed, Value::Null | Value::Text(_)),
            "legacy disposition row domain mismatch"
        );
        let key = (*bot, *update);
        ensure!(
            self.previous.is_none_or(|old| old < key),
            "legacy disposition row order or identity conflict"
        );
        self.previous = Some(key);
        self.report.total = self
            .report
            .total
            .checked_add(1)
            .context("legacy disposition count overflow")?;
        match status.as_str() {
            "done" => self.report.done += 1,
            "dead" => self.report.dead += 1,
            "pending" => {
                self.report.pending += 1;
                match pending_envelope(*bot, *update, kind, payload, &self.report) {
                    Envelope::SelectedUncertain => {
                        self.report.pending_selected_envelope_uncertain += 1
                    }
                    Envelope::ForeignUncertain => self.report.pending_foreign_scope_uncertain += 1,
                    #[cfg(test)]
                    Envelope::UnscopedUncertain => {
                        self.report.pending_unscoped_envelope_uncertain += 1
                    }
                    Envelope::MalformedUncertain => {
                        self.report.pending_malformed_envelope_uncertain += 1
                    }
                }
            }
            _ => anyhow::bail!("legacy disposition status mismatch"),
        }
        // Hash every original typed cell, not a JSON reserialization or
        // selected subset. Use lengths/type tags for unambiguous boundaries.
        self.hash.update((values.len() as u64).to_be_bytes());
        for v in values {
            match v {
                Value::Null => self.hash.update([0]),
                Value::Integer(v) => {
                    self.hash.update([1]);
                    self.hash.update(v.to_be_bytes());
                }
                Value::Text(v) => {
                    self.hash.update([3]);
                    self.hash.update((v.len() as u64).to_be_bytes());
                    self.hash.update(v.as_bytes());
                }
                _ => anyhow::bail!("legacy disposition unsupported typed cell"),
            }
        }
        Ok(())
    }

    fn finish(mut self, expected: usize) -> Result<LegacyInboxDisposition> {
        let r = &mut self.report;
        let classified = r.pending_selected_envelope_uncertain
            + r.pending_foreign_scope_uncertain
            + r.pending_malformed_envelope_uncertain;
        #[cfg(test)]
        let classified = classified + r.pending_unscoped_envelope_uncertain;
        ensure!(
            r.total == expected
                && r.total == r.done + r.dead + r.pending
                && r.pending == classified,
            "legacy disposition census mismatch"
        );
        self.hash.update((r.total as u64).to_be_bytes());
        r.typed_sha256 = crate::model::hex_encode(&self.hash.finalize());
        Ok(self.report)
    }
}

pub(super) async fn read_disposition(
    conn: &Connection,
    bot: i64,
    chat: i64,
    expected_rows: usize,
) -> Result<LegacyInboxDisposition> {
    read_scan(
        conn,
        Scan::new(bot, chat)?,
        expected_rows,
        ScanSource::FullSource,
    )
    .await
}

#[cfg(test)]
pub(super) async fn read_unscoped_disposition(
    conn: &Connection,
    expected_rows: usize,
) -> Result<LegacyInboxDisposition> {
    read_scan(
        conn,
        Scan::with_scope(Scope::Unscoped),
        expected_rows,
        ScanSource::FullSource,
    )
    .await
}

async fn read_scan(
    conn: &Connection,
    mut scan: Scan,
    expected_rows: usize,
    source: ScanSource,
) -> Result<LegacyInboxDisposition> {
    let sql = match source {
        ScanSource::FullSource => "SELECT bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at FROM telegram_update_inbox ORDER BY bot_id,update_id",
        ScanSource::UnmarkedReceiptJoin => "SELECT i.bot_id,i.update_id,i.kind,i.payload,i.status,i.attempts,i.last_error,i.received_at,i.processed_at FROM telegram_update_inbox i LEFT JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.inbox_bot IS NULL ORDER BY i.bot_id,i.update_id",
    };
    let mut rows = conn.query(sql, ()).await?;
    while let Some(row) = rows.next().await? {
        let values = (0..9)
            .map(|i| row.get_value(i))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        scan.push(&values)?;
    }
    scan.finish(expected_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(bot: i64, id: i64, status: &str, payload: &str, attempts: i64) -> Vec<Value> {
        vec![
            Value::Integer(bot),
            Value::Integer(id),
            Value::Text("message".into()),
            Value::Text(payload.into()),
            Value::Text(status.into()),
            Value::Integer(attempts),
            Value::Null,
            Value::Text("2026-01-01 00:00:00+00".into()),
            Value::Null,
        ]
    }
    fn finish(rows: &[Vec<Value>]) -> Result<LegacyInboxDisposition> {
        let mut scan = Scan::new(1, -100)?;
        for row in rows {
            scan.push(row)?;
        }
        scan.finish(rows.len())
    }

    #[tokio::test]
    async fn terminal_unmarked_cold_comparison_streams_and_refuses_changes() -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("CREATE TABLE telegram_update_inbox(bot_id INTEGER NOT NULL,update_id INTEGER NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL,status TEXT NOT NULL,attempts INTEGER NOT NULL,last_error TEXT,received_at TEXT NOT NULL,processed_at TEXT,PRIMARY KEY(bot_id,update_id))", ()).await?;
        conn.execute("CREATE TABLE telegram_ingress_receipt(inbox_bot INTEGER NOT NULL,inbox_update INTEGER NOT NULL,PRIMARY KEY(inbox_bot,inbox_update))", ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        // Both bots have the same numeric update ID; these are distinct keys.
        for id in 100..1125 {
            tx.execute("INSERT INTO telegram_update_inbox VALUES(1,?,'message','opaque terminal','done',0,NULL,'2026-01-01 00:00:00+00',NULL)", (id,)).await?;
        }
        tx.execute("INSERT INTO telegram_update_inbox VALUES(2,100,'message','opaque other bot','dead',10,'reason','2026-01-01 00:00:00+00',NULL)", ()).await?;
        let expected = 1026;
        let pin = read_disposition(&tx, 1, -100, expected).await?;
        let old_model = {
            let mut rows = (100..1125)
                .map(|id| row(1, id, "done", "opaque terminal", 0))
                .collect::<Vec<_>>();
            let mut foreign = row(2, 100, "dead", "opaque other bot", 10);
            foreign[6] = Value::Text("reason".into());
            rows.push(foreign);
            finish(&rows)?
        };
        assert_eq!(pin.typed_sha256, old_model.typed_sha256);
        assert_eq!((pin.total, pin.done, pin.dead), (expected, 1025, 1));
        pin.verify_terminal_unmarked_in_transaction(&tx, 1, -100)
            .await?;
        assert!(pin
            .verify_terminal_unmarked_in_transaction(&tx, 2, -100)
            .await
            .is_err());
        assert!(pin
            .verify_terminal_unmarked_in_transaction(&tx, 1, -101)
            .await
            .is_err());
        let unscoped = read_unscoped_disposition(&tx, expected).await?;
        assert!(unscoped
            .verify_terminal_unmarked_in_transaction(&tx, 1, -100)
            .await
            .is_err());
        tx.commit().await?;

        // A newly marked lower numeric key is not a legacy row. The same
        // number under another bot would not be excluded by that marker.
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        tx.execute("INSERT INTO telegram_update_inbox VALUES(1,1,'message','{}','pending',0,NULL,'2026-01-01 00:00:00+00',NULL)", ()).await?;
        tx.execute("INSERT INTO telegram_ingress_receipt VALUES(1,1)", ())
            .await?;
        pin.verify_terminal_unmarked_in_transaction(&tx, 1, -100)
            .await?;
        tx.commit().await?;
        for sql in [
            "UPDATE telegram_update_inbox SET last_error='changed' WHERE bot_id=2 AND update_id=100",
            "DELETE FROM telegram_update_inbox WHERE bot_id=2 AND update_id=100",
            "INSERT INTO telegram_update_inbox VALUES(2,1,'message','opaque new','dead',10,NULL,'2026-01-01 00:00:00+00',NULL)",
            "INSERT INTO telegram_ingress_receipt VALUES(2,100)",
            "UPDATE telegram_update_inbox SET status='pending' WHERE bot_id=1 AND update_id=100",
        ] {
            let tx = conn.transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate).await?;
            assert_eq!(tx.execute(sql, ()).await?, 1);
            assert!(pin.verify_terminal_unmarked_in_transaction(&tx, 1, -100).await.is_err(), "did not refuse fixture perturbation: {sql}");
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        pin.verify_terminal_unmarked_in_transaction(&tx, 1, -100)
            .await?;
        let pending_source = read_disposition(&tx, 1, -100, expected + 1).await?;
        assert_eq!(pending_source.pending, 1);
        assert!(pending_source
            .verify_terminal_unmarked_in_transaction(&tx, 1, -100)
            .await
            .is_err());
        tx.commit().await?;
        Ok(())
    }

    #[test]
    fn legacy_disposition_all_pending_uncertain_and_terminal_retained() -> Result<()> {
        let rows = vec![
            row(1, 1, "done", "opaque historical terminal", 0),
            row(1, 2, "dead", "opaque historical terminal", 10),
            row(
                1,
                3,
                "pending",
                r#"{"update_id":3,"message":{"chat":{"id":-100}}}"#,
                0,
            ),
            row(
                1,
                4,
                "pending",
                r#"{"update_id":4,"message":{"chat":{"id":-101}}}"#,
                1,
            ),
            row(1, 5, "pending", "{malformed", 0),
            row(
                1,
                6,
                "pending",
                r#"{"update_id":7,"message":{"chat":{"id":-100}}}"#,
                0,
            ),
            row(2, 1, "pending", "opaque foreign pending", 2),
        ];
        let report = finish(&rows)?;
        assert!(report.matches_scope(1, -100) && !report.matches_scope(2, -100));
        assert_eq!(
            (report.total, report.done, report.dead, report.pending),
            (7, 1, 1, 5)
        );
        assert_eq!(
            (
                report.pending_selected_envelope_uncertain,
                report.pending_foreign_scope_uncertain,
                report.pending_malformed_envelope_uncertain
            ),
            (1, 2, 2)
        );
        assert!(report.requires_reconciliation());
        assert_eq!(report.typed_sha256, finish(&rows)?.typed_sha256);
        let mut changed = rows.clone();
        changed[2][6] = Value::Text("retry_after".into());
        assert_ne!(report.typed_sha256, finish(&changed)?.typed_sha256);
        assert!(!finish(&rows[..2])?.requires_reconciliation());
        Ok(())
    }

    #[test]
    fn unscoped_legacy_disposition_never_classifies_foreign_or_selected() -> Result<()> {
        let rows = [
            row(1, 1, "done", "opaque terminal", 0),
            row(
                1,
                2,
                "pending",
                r#"{"update_id":2,"message":{"chat":{"id":-100}}}"#,
                0,
            ),
            row(2, 1, "pending", "malformed other bot", 0),
            row(2, 2, "dead", "opaque terminal", 1),
        ];
        let mut scan = Scan::with_scope(Scope::Unscoped);
        for row in &rows {
            scan.push(row)?;
        }
        let global = scan.finish(rows.len())?;
        let scoped = finish(&rows)?;
        assert_eq!(
            (global.total, global.done, global.dead, global.pending),
            (4, 1, 1, 2)
        );
        assert_eq!(global.pending_unscoped_envelope_uncertain, 1);
        assert_eq!(global.pending_malformed_envelope_uncertain, 1);
        assert_eq!(global.pending_selected_envelope_uncertain, 0);
        assert_eq!(global.pending_foreign_scope_uncertain, 0);
        assert!(!global.matches_scope(1, -100));
        assert!(global.requires_reconciliation());
        assert_eq!(global.typed_sha256, scoped.typed_sha256);
        Ok(())
    }

    #[test]
    fn legacy_disposition_conflicting_identity_count_or_type_refuses() -> Result<()> {
        let a = row(1, 1, "pending", "one", 0);
        let b = row(1, 1, "dead", "different", 10);
        assert!(finish(&[a.clone(), b]).is_err());
        assert!(finish(&[row(1, 2, "pending", "two", 0), a.clone()]).is_err());
        assert!(finish(&[row(1, 1, "unknown", "bad", 0)]).is_err());
        let mut bad = a.clone();
        bad[3] = Value::Integer(3);
        assert!(finish(&[bad]).is_err());
        let mut scan = Scan::new(1, -100)?;
        scan.push(&a)?;
        assert!(scan.finish(2).is_err());
        Ok(())
    }
}
