//! Authored object fragment for the future actual-import ingress owner.
//! No owner, activation, listener or admission path may call it yet. The
//! old selected fixture contracts deliberately continue to reject triggers.
//! These guards protect existing composite keys and opaque terminal rows;
//! they cannot independently require an inbox+receipt pair at COMMIT because
//! the current immediate transaction inserts the inbox before its FK marker.
//! The future actual owner must also fence generic inbox/retention operations,
//! restrict writer capabilities, and verify the sealed cold typed census.
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use turso::{Connection, transaction::Transaction};

// Refuse any existing-key INSERT before SQLite-family REPLACE can implicitly
// delete the old row. The actual ingress kernel must classify exact marked /
// terminal legacy composite keys before INSERT; do not reuse the old fixture's
// insert-first ON CONFLICT path on this program. There is no retention until
// a separately qualified receipt/cursor retention contract is available.
const GUARDS: &[(&str, &str, &str)] = &[
    (
        "native_actual_ingress_inbox_insert",
        "telegram_update_inbox",
        "CREATE TRIGGER native_actual_ingress_inbox_insert BEFORE INSERT ON telegram_update_inbox BEGIN SELECT RAISE(ROLLBACK,'native actual inbox existing key or nonpending insert forbidden') WHERE NEW.status IS NOT 'pending' OR NEW.attempts IS NOT 0 OR NEW.last_error IS NOT NULL OR NEW.processed_at IS NOT NULL OR EXISTS(SELECT 1 FROM telegram_update_inbox i WHERE i.bot_id=NEW.bot_id AND i.update_id=NEW.update_id); END",
    ),
    (
        "native_actual_ingress_inbox_delete",
        "telegram_update_inbox",
        "CREATE TRIGGER native_actual_ingress_inbox_delete BEFORE DELETE ON telegram_update_inbox BEGIN SELECT RAISE(ROLLBACK,'native actual inbox retention forbidden'); END",
    ),
    (
        "native_actual_ingress_inbox_update",
        "telegram_update_inbox",
        "CREATE TRIGGER native_actual_ingress_inbox_update BEFORE UPDATE ON telegram_update_inbox BEGIN SELECT RAISE(ROLLBACK,'native actual unmarked or immutable inbox mutation forbidden') WHERE OLD.status IN ('done','dead') OR OLD.bot_id IS NOT NEW.bot_id OR OLD.update_id IS NOT NEW.update_id OR OLD.kind IS NOT NEW.kind OR OLD.payload IS NOT NEW.payload OR OLD.received_at IS NOT NEW.received_at OR NOT EXISTS(SELECT 1 FROM telegram_ingress_receipt r WHERE r.inbox_bot=OLD.bot_id AND r.inbox_update=OLD.update_id); END",
    ),
    (
        "native_actual_ingress_marker_insert",
        "telegram_ingress_receipt",
        "CREATE TRIGGER native_actual_ingress_marker_insert BEFORE INSERT ON telegram_ingress_receipt BEGIN SELECT RAISE(ROLLBACK,'native actual marker adoption or replacement forbidden') WHERE EXISTS(SELECT 1 FROM telegram_ingress_receipt r WHERE r.bot_id=NEW.bot_id AND r.update_id=NEW.update_id) OR NOT EXISTS(SELECT 1 FROM telegram_ingress_owner o JOIN telegram_update_inbox i ON i.bot_id=NEW.inbox_bot AND i.update_id=NEW.inbox_update WHERE o.bot_id=NEW.bot_id AND o.profile_digest=NEW.profile_digest AND o.scope_chat=NEW.scope_chat AND i.status='pending' AND i.attempts=0 AND i.processed_at IS NULL AND i.last_error IS NULL AND ((NEW.mode='inbox' AND NEW.phase='admitted' AND i.kind=NEW.route) OR (NEW.mode='stats' AND NEW.phase='delegated' AND i.kind='message'))); END",
    ),
    (
        "native_actual_ingress_marker_delete",
        "telegram_ingress_receipt",
        "CREATE TRIGGER native_actual_ingress_marker_delete BEFORE DELETE ON telegram_ingress_receipt BEGIN SELECT RAISE(ROLLBACK,'native actual marker retention forbidden'); END",
    ),
    (
        "native_actual_ingress_marker_update",
        "telegram_ingress_receipt",
        "CREATE TRIGGER native_actual_ingress_marker_update BEFORE UPDATE ON telegram_ingress_receipt BEGIN SELECT RAISE(ROLLBACK,'native actual marker identity or transition forbidden') WHERE OLD.bot_id IS NOT NEW.bot_id OR OLD.update_id IS NOT NEW.update_id OR OLD.inbox_bot IS NOT NEW.inbox_bot OR OLD.inbox_update IS NOT NEW.inbox_update OR OLD.profile_digest IS NOT NEW.profile_digest OR OLD.scope_chat IS NOT NEW.scope_chat OR OLD.route IS NOT NEW.route OR OLD.mode IS NOT NEW.mode OR OLD.poll_target IS NOT NEW.poll_target OR OLD.member_flags IS NOT NEW.member_flags OR OLD.callback_id IS NOT NEW.callback_id OR OLD.reason IS NOT NEW.reason OR OLD.admitted_at IS NOT NEW.admitted_at OR NOT EXISTS(SELECT 1 FROM telegram_ingress_owner o JOIN telegram_update_inbox i ON i.bot_id=NEW.inbox_bot AND i.update_id=NEW.inbox_update WHERE o.bot_id=NEW.bot_id AND o.profile_digest=NEW.profile_digest AND o.scope_chat=NEW.scope_chat AND ((OLD.mode='inbox' AND i.kind=NEW.route AND ((NEW.phase='claimed' AND NEW.claim_generation=o.generation AND i.status='pending' AND i.attempts=NEW.claim_serial-1 AND ((OLD.phase='admitted' AND NEW.claim_serial=1) OR (OLD.phase='claimed' AND NEW.claim_generation>OLD.claim_generation AND NEW.claim_serial=OLD.claim_serial+1))) OR (OLD.phase='claimed' AND NEW.phase='applied' AND OLD.claim_generation=o.generation AND NEW.claim_generation=OLD.claim_generation AND NEW.claim_serial=OLD.claim_serial AND i.status='done' AND i.attempts=NEW.claim_serial-1 AND i.processed_at=NEW.completed_at))) OR (OLD.mode='stats' AND OLD.phase='delegated' AND i.kind='message' AND i.attempts=0 AND i.processed_at=NEW.completed_at AND ((NEW.phase='applied' AND i.status='done') OR (NEW.phase='dead' AND i.status='dead'))))); END",
    ),
];

// The reference engine uses the exact shared receipt state machine and
// actual-only owner table. The scratch inbox shape is still reference-only.
type Objects = BTreeMap<(String, String), (String, String)>;

fn authored_objects() -> Objects {
    GUARDS
        .iter()
        .map(|(name, table, ddl)| {
            (
                ("trigger".into(), (*name).into()),
                ((*table).into(), (*ddl).into()),
            )
        })
        .collect()
}

/// Canonical expected parser output, never derived from actual observed DDL.
/// Caller must merge these exact objects into the independently validated
/// full catalogue union before sealing the actual revision/owner program.
pub(super) async fn canonical_objects() -> Result<Objects> {
    let db = turso::Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    super::actual_receipt_schema::create_reference_schema(&conn).await?;
    let mut objects = authored_objects();
    for (_, (_, ddl)) in &objects {
        conn.execute(ddl, ()).await?;
    }
    for ((kind, name), (table, ddl)) in &mut objects {
        let mut rows = conn
            .query(
                "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?",
                (name.as_str(),),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("canonical actual ingress guard missing")?;
        ensure!(
            row.get::<String>(0)? == *kind
                && row.get::<String>(1)? == *table
                && rows.next().await?.is_none(),
            "canonical actual ingress guard identity mismatch"
        );
        *ddl = row.get(2)?;
    }
    Ok(objects)
}

/// Install exact authored definitions only inside the future initial owner
/// transaction, after verified terminal/all-source evidence and exact owner
/// schema have been bound. This function confers no write/owner authority;
/// there is deliberately no runtime caller. No IF NOT EXISTS/upgrade.
pub(super) async fn prepare(tx: &Transaction<'_>) -> Result<()> {
    for (_, _, ddl) in GUARDS {
        tx.execute(ddl, ()).await?;
    }
    validate(tx, &canonical_objects().await?).await
}

/// Standalone exact fragment validation; full catalogue membership, receipt
/// closure and immutable source census still belong to the owning program.
pub(super) async fn validate(conn: &Connection, expected: &Objects) -> Result<()> {
    let mut rows = conn.query("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_update_inbox','telegram_ingress_receipt') ORDER BY name", ()).await?;
    let mut got = Objects::new();
    while let Some(row) = rows.next().await? {
        ensure!(
            got.insert((row.get(0)?, row.get(1)?), (row.get(2)?, row.get(3)?))
                .is_none(),
            "duplicate actual ingress guard"
        );
    }
    ensure!(
        got.len() == expected.len()
            && expected
                .iter()
                .all(|(key, (table, ddl))| got.get(key).is_some_and(
                    |(actual_table, actual_ddl)| actual_table == table
                        && crate::db::turso_native::norm_ddl(actual_ddl)
                            == crate::db::turso_native::norm_ddl(ddl)
                )),
        "actual ingress guard program mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::transaction::TransactionBehavior;

    async fn number(conn: &Connection, sql: &str) -> Result<i64> {
        let mut rows = conn.query(sql, ()).await?;
        let result = rows
            .next()
            .await?
            .context("synthetic guard count absent")?
            .get(0)?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected synthetic guard count rows"
        );
        Ok(result)
    }

    /// Check RAISE(ROLLBACK), not just an error return: a prior valid write
    /// disappears and COMMIT cannot rescue the transaction.
    async fn refuses(conn: &Connection, sql: &str) -> Result<()> {
        conn.execute("BEGIN IMMEDIATE", ()).await?;
        conn.execute(
            "UPDATE telegram_update_inbox SET attempts=attempts+1 WHERE bot_id=1 AND update_id=1",
            (),
        )
        .await?;
        assert!(
            conn.execute(sql, ()).await.is_err(),
            "guard allowed fixture mutation: {sql}"
        );
        assert!(
            conn.execute("COMMIT", ()).await.is_err(),
            "guard did not roll back transaction: {sql}"
        );
        assert_eq!(
            number(
                conn,
                "SELECT attempts FROM telegram_update_inbox WHERE bot_id=1 AND update_id=1"
            )
            .await?,
            1
        );
        assert_eq!(number(conn, "SELECT count(*) FROM telegram_update_inbox WHERE update_id=100 AND status IN ('done','dead') AND payload='opaque legacy'").await?, 2);
        Ok(())
    }

    #[tokio::test]
    async fn actual_legacy_guard_immutable_composite_keys_and_future_receipt_transitions()
    -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        assert_eq!(number(&conn, "PRAGMA foreign_keys").await?, 1);
        super::super::actual_receipt_schema::create_reference_schema(&conn).await?;
        for (bot, status) in [(1i64, "done"), (2, "dead")] {
            conn.execute("INSERT INTO telegram_update_inbox VALUES(?,100,'message','opaque legacy',?,0,NULL,'original',NULL)", (bot,status)).await?;
        }
        conn.execute("INSERT INTO telegram_ingress_owner(bot_id,generation,profile_digest,parser_version,admission_version,started_at,scope_chat,source_binding_digest,legacy_count,legacy_digest) VALUES(1,1,x'0000000000000000000000000000000000000000000000000000000000000000',1,12,'fixture',-100,x'0000000000000000000000000000000000000000000000000000000000000000',2,x'0000000000000000000000000000000000000000000000000000000000000000')", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        prepare(&tx).await?;
        tx.commit().await?;
        let canonical = canonical_objects().await?;
        validate(&conn, &canonical).await?;
        // Invalid owner scope/profile cannot leave a new unmarked inbox
        // row behind when the paired receipt insertion fails.
        for (chat, profile) in [(-101i64, vec![0u8; 32]), (-100, vec![1u8; 32])] {
            conn.execute("BEGIN IMMEDIATE", ()).await?;
            conn.execute("INSERT INTO telegram_update_inbox VALUES(1,2,'message','wrong scope','pending',0,NULL,'new',NULL)",()).await?;
            assert!(conn.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,2,?,'message','inbox',?,1,2,0,0,0,'admitted','new')",(profile,chat)).await.is_err());
            assert!(conn.execute("COMMIT", ()).await.is_err());
            assert_eq!(
                number(
                    &conn,
                    "SELECT count(*) FROM telegram_update_inbox WHERE bot_id=1 AND update_id=2"
                )
                .await?,
                0
            );
        }
        // Lower numeric key after higher legacy keys; no global watermark.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("INSERT INTO telegram_update_inbox VALUES(1,1,'message','new payload','pending',0,NULL,'new',NULL)", ()).await?;
        tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,1,x'0000000000000000000000000000000000000000000000000000000000000000','message','inbox',-100,1,1,0,0,0,'admitted','new')",()).await?;
        tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=1,claim_serial=1,claim_open=1,phase='claimed' WHERE bot_id=1 AND update_id=1",()).await?;
        tx.commit().await?;
        // Generation change is only a local test fixture, NOT an approved
        // actual epoch acquisition. Reclaim follows the existing row CAS.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("UPDATE telegram_ingress_owner SET generation=2,started_at='fixture2' WHERE bot_id=1 AND generation=1",()).await?;
        tx.execute("UPDATE telegram_update_inbox SET attempts=1 WHERE bot_id=1 AND update_id=1 AND status='pending' AND attempts=0",()).await?;
        tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=2,claim_serial=2,claim_open=1,phase='claimed' WHERE bot_id=1 AND update_id=1 AND claim_serial=1",()).await?;
        tx.commit().await?;
        for sql in [
            "UPDATE telegram_update_inbox SET payload='changed' WHERE bot_id=1 AND update_id=100",
            "UPDATE telegram_update_inbox SET status='done' WHERE bot_id=2 AND update_id=100",
            "DELETE FROM telegram_update_inbox WHERE bot_id=2 AND update_id=100",
            "INSERT OR REPLACE INTO telegram_update_inbox VALUES(1,100,'message','replacement','pending',0,NULL,'new',NULL)",
            "INSERT INTO telegram_update_inbox VALUES(2,100,'message','replacement','pending',0,NULL,'new',NULL) ON CONFLICT(bot_id,update_id) DO NOTHING",
            "INSERT OR REPLACE INTO telegram_update_inbox VALUES(1,1,'message','replacement','pending',0,NULL,'new',NULL)",
            "INSERT INTO telegram_update_inbox VALUES(1,3,'message','new terminal','done',0,NULL,'new',NULL)",
            "INSERT INTO telegram_update_inbox VALUES(1,3,'message','new attempted','pending',1,NULL,'new',NULL)",
            "UPDATE telegram_update_inbox SET payload='changed' WHERE bot_id=1 AND update_id=1",
            "DELETE FROM telegram_update_inbox WHERE bot_id=1 AND update_id=1",
            "INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,100,x'0000000000000000000000000000000000000000000000000000000000000000','message','inbox',-100,1,100,0,0,0,'admitted','new')",
            "INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(2,100,x'0000000000000000000000000000000000000000000000000000000000000000','message','inbox',-100,2,100,0,0,0,'admitted','new')",
            "INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,2,x'0000000000000000000000000000000000000000000000000000000000000000','message','inbox',-100,1,2,0,0,0,'admitted','new')",
            "INSERT OR REPLACE INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,1,x'0000000000000000000000000000000000000000000000000000000000000000','message','inbox',-100,1,1,0,0,0,'admitted','new')",
            "UPDATE telegram_ingress_receipt SET update_id=2,inbox_update=2 WHERE bot_id=1 AND update_id=1",
            "DELETE FROM telegram_ingress_receipt WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET scope_chat=-101 WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET profile_digest=x'0101010101010101010101010101010101010101010101010101010101010101' WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET route='edited_message' WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET claim_generation=3,claim_serial=3 WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET claim_generation=1,claim_serial=3 WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET claim_open=0,phase='applied',completed_at='absent' WHERE bot_id=1 AND update_id=1",
        ] {
            refuses(&conn, sql).await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("UPDATE telegram_update_inbox SET status='done',processed_at='complete',last_error=NULL WHERE bot_id=1 AND update_id=1 AND status='pending'", ()).await?;
        tx.execute("UPDATE telegram_ingress_receipt SET claim_open=0,phase='applied',completed_at='complete' WHERE bot_id=1 AND update_id=1 AND phase='claimed'", ()).await?;
        tx.commit().await?;
        assert_eq!(number(&conn,"SELECT count(*) FROM telegram_update_inbox i JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE i.status='done' AND r.phase='applied'").await?,1);
        for sql in [
            "UPDATE telegram_update_inbox SET status='pending' WHERE bot_id=1 AND update_id=1",
            "UPDATE telegram_ingress_receipt SET claim_open=1,phase='claimed',completed_at=NULL WHERE bot_id=1 AND update_id=1",
        ] {
            conn.execute("BEGIN IMMEDIATE", ()).await?;
            assert!(
                conn.execute(sql, ()).await.is_err(),
                "guard allowed marked terminal reset: {sql}"
            );
            assert!(conn.execute("COMMIT", ()).await.is_err());
        }
        assert_eq!(number(&conn,"SELECT count(*) FROM telegram_update_inbox i JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE i.status='done' AND r.phase='applied'").await?,1);
        // Exercise the same delegated stats receipt transitions, with no
        // intent/page/send claim. Actual wire and intent terminal CAS remain
        // the existing separate stats kernel obligations.
        for (id, status, phase) in [(3i64, "done", "applied"), (4, "dead", "dead")] {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("INSERT INTO telegram_update_inbox VALUES(1,?,'message','stats fixture','pending',0,NULL,'new',NULL)",(id,)).await?;
            tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,?,x'0000000000000000000000000000000000000000000000000000000000000000','command_stats','stats',-100,1,?,0,0,0,'delegated','new')",(id,id)).await?;
            tx.commit().await?;
            conn.execute("BEGIN IMMEDIATE", ()).await?;
            assert!(conn.execute("UPDATE telegram_ingress_receipt SET phase=?,completed_at='absent' WHERE bot_id=1 AND update_id=?",(phase,id)).await.is_err());
            assert!(conn.execute("COMMIT", ()).await.is_err());
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("UPDATE telegram_update_inbox SET status=?,processed_at='complete' WHERE bot_id=1 AND update_id=? AND status='pending'",(status,id)).await?;
            tx.execute("UPDATE telegram_ingress_receipt SET phase=?,completed_at='complete' WHERE bot_id=1 AND update_id=? AND phase='delegated'",(phase,id)).await?;
            tx.commit().await?;
        }
        assert_eq!(number(&conn,"SELECT count(*) FROM telegram_update_inbox i JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.mode='stats' AND ((i.status='done' AND r.phase='applied') OR (i.status='dead' AND r.phase='dead'))").await?,2);
        // No trigger pretends to enforce commit-level closure for brand-new
        // inbox keys. This deliberate raw orphan is observable to the existing
        // sealed cold anti-join comparison and must be forbidden by the future
        // generic-method/capability fence. Here it is confined and rolled back.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("INSERT INTO telegram_update_inbox VALUES(2,1,'message','orphan fixture','pending',0,NULL,'new',NULL)", ()).await?;
        assert_eq!(number(&tx, "SELECT count(*) FROM telegram_update_inbox i LEFT JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.inbox_bot IS NULL AND i.status='pending'").await?, 1);
        tx.rollback().await?;
        assert_eq!(
            number(&conn, "SELECT count(*) FROM telegram_update_inbox").await?,
            5
        );
        validate(&conn, &canonical).await?;
        // Exact drift must fail; no observed DDL gets promoted to authority.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("DROP TRIGGER native_actual_ingress_marker_delete", ())
            .await?;
        assert!(validate(&tx, &canonical).await.is_err());
        tx.rollback().await?;
        validate(&conn, &canonical).await?;
        Ok(())
    }
}
