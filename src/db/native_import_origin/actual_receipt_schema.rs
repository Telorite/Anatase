//! Exact authored table layout for the future actual-import receipt program.
//! No owner row, external preintent, epoch, admission or serving is granted.
//! The existing archive/stats state machine is shared byte-for-byte; the
//! actual-only owner schema binds scope and initial origin, not legacy max.
use anyhow::{Context, Result, ensure};
use turso::Connection;

use crate::{db::inbox::receipt_schema::ARCHIVE_STATS_RECEIPT_DDL, db::personal_words::Objects};

// admission_version=12 refers to the same existing receipt state machine,
// NOT the selected fixture witness. Owner DDL is distinct and contains no
// numeric legacy cutoff. A future real owner must verify the singleton row,
// generation CAS, independently approved external preintent/checkpoint and
// private file/lock identity before acquiring write authority. No such input
// can be minted from this schema fragment or from origin metadata alone.
const ACTUAL_OWNER_DDL: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=12),
 started_at TEXT NOT NULL, scope_chat INTEGER NOT NULL CHECK(typeof(scope_chat)='integer' AND scope_chat<0),
 source_binding_digest BLOB NOT NULL CHECK(typeof(source_binding_digest)='blob' AND length(source_binding_digest)=32),
 legacy_count INTEGER NOT NULL CHECK(typeof(legacy_count)='integer' AND legacy_count>=0),
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32),
 cursor_domain BLOB, cursor_epoch TEXT, cursor_freeze BLOB,
 cursor_next_offset INTEGER, cursor_serial INTEGER, cursor_observed_at INTEGER,
 CHECK((cursor_domain IS NULL AND cursor_epoch IS NULL AND cursor_freeze IS NULL AND cursor_next_offset IS NULL AND cursor_serial IS NULL AND cursor_observed_at IS NULL)
 OR (cursor_domain IS NOT NULL AND typeof(cursor_domain)='blob' AND length(cursor_domain)=32
 AND cursor_epoch IS NOT NULL AND typeof(cursor_epoch)='text' AND length(cursor_epoch)=32
 AND cursor_freeze IS NOT NULL AND typeof(cursor_freeze)='blob' AND length(cursor_freeze)=32
 AND cursor_next_offset IS NOT NULL AND typeof(cursor_next_offset)='integer' AND cursor_next_offset BETWEEN 0 AND 4294967296
 AND cursor_serial IS NOT NULL AND typeof(cursor_serial)='integer' AND cursor_serial>=0
 AND ((cursor_next_offset=0 AND cursor_serial=0 AND cursor_observed_at IS NULL)
 OR (cursor_next_offset>0 AND cursor_serial>0 AND cursor_observed_at IS NOT NULL AND typeof(cursor_observed_at)='integer' AND cursor_observed_at>0)))))";

// Scratch parser/test reference shape only. Never used to create/replace an
// imported source table; the sealed full66 manifest checks its exact DDL.
const REFERENCE_INBOX: &str = "CREATE TABLE telegram_update_inbox(bot_id INTEGER NOT NULL,update_id INTEGER NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL,status TEXT NOT NULL,attempts INTEGER NOT NULL,last_error TEXT,received_at TEXT NOT NULL,processed_at TEXT,PRIMARY KEY(bot_id,update_id))";

pub(super) async fn create_reference_schema(conn: &Connection) -> Result<()> {
    conn.execute(REFERENCE_INBOX, ()).await?;
    conn.execute(ACTUAL_OWNER_DDL, ()).await?;
    conn.execute(ARCHIVE_STATS_RECEIPT_DDL, ()).await?;
    Ok(())
}

/// Authored schema only within a caller-held initial transaction. No owner
/// row, epoch, receipt or write authority is minted by this kernel.
pub(super) async fn prepare_tables_on(tx: &turso::transaction::Transaction<'_>) -> Result<()> {
    tx.execute(ACTUAL_OWNER_DDL, ()).await?;
    tx.execute(ARCHIVE_STATS_RECEIPT_DDL, ()).await?;
    Ok(())
}

/// The exact expected pair from the pinned parser in an independent scratch
/// DB. Only a read-only initial fragment plan consumes this map; no actual
/// owner schema or row is installed, nor old fixture authority accepted.
pub(super) async fn canonical_objects() -> Result<Objects> {
    let db = turso::Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    create_reference_schema(&conn).await?;
    let mut objects = Objects::new();
    for name in ["telegram_ingress_owner", "telegram_ingress_receipt"] {
        let mut rows = conn
            .query(
                "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?",
                (name,),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("canonical actual receipt object missing")?;
        ensure!(
            row.get::<String>(0)? == "table"
                && row.get::<String>(1)? == name
                && rows.next().await?.is_none(),
            "canonical actual receipt object identity mismatch"
        );
        ensure!(
            objects
                .insert(("table".into(), name.into()), (name.into(), row.get(2)?))
                .is_none(),
            "duplicate canonical actual receipt object"
        );
    }
    Ok(objects)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn actual_receipt_program_refuses_every_generic_inbox_path_before_effect() -> Result<()> {
        use crate::db::inbox::TursoInbox;
        use turso::transaction::TransactionBehavior;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("generic-inbox.db");
        let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let generic = TursoInbox::from_database(db.clone()).await?;
        // This is a stale generic handle in the scratch-only test, not a
        // supported concurrent owner transition. Author the actual layout
        // through its real independent kernel; no actual owner row.
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        prepare_tables_on(&tx).await?;
        tx.commit().await?;
        assert!(TursoInbox::from_database(db.clone()).await.is_err());
        assert!(
            generic
                .record_update(1, 7, "message", serde_json::json!({"fixture":true}))
                .await
                .is_err()
        );
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        super::super::actual_legacy_guard::prepare(&tx).await?;
        tx.commit().await?;
        let update: teloxide::types::Update = serde_json::from_value(
            serde_json::json!({"update_id":7,"message":{"message_id":1,"date":1767225600,"chat":{"id":-100,"type":"supergroup","title":"fixture"},"text":"fixture"}}),
        )?;
        assert!(generic.preadmit_text_message(1, &update).await.is_err());
        assert!(
            generic
                .record_update(1, 7, "message", serde_json::to_value(&update)?)
                .await
                .is_err()
        );
        assert!(generic.mark_done(1, 7).await.is_err());
        assert!(generic.record_failure(1, 7, "fixture").await.is_err());
        assert!(generic.pending_updates(1, 10).await.is_err());
        assert!(generic.prune_done(7).await.is_err());
        assert!(TursoInbox::from_database(db.clone()).await.is_err());
        for table in [
            "telegram_update_inbox",
            "telegram_ingress_owner",
            "telegram_ingress_receipt",
        ] {
            let mut rows = conn
                .query(&format!("SELECT count(*) FROM {table}"), ())
                .await?;
            assert_eq!(
                rows.next()
                    .await?
                    .context("fixture row count")?
                    .get::<i64>(0)?,
                0
            );
            assert!(rows.next().await?.is_none());
        }
        super::super::actual_legacy_guard::validate(
            &conn,
            &super::super::actual_legacy_guard::canonical_objects().await?,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn actual_owner_schema_is_distinct_shared_receipt_row_ddl_is_unchanged() -> Result<()> {
        let canonical = canonical_objects().await?;
        let legacy = crate::db::inbox::selected_v12_objects();
        let normalize = crate::db::turso_native::norm_ddl;
        let owner = &canonical[&("table".into(), legacy[0].0.into())].1;
        let receipt = &canonical[&("table".into(), legacy[1].0.into())].1;
        assert_ne!(normalize(owner), normalize(legacy[0].1));
        assert_eq!(normalize(receipt), normalize(legacy[1].1));
        assert!(
            owner.contains("source_binding_digest")
                && owner.contains("scope_chat")
                && owner.contains("cursor_domain")
                && owner.contains("cursor_next_offset")
                && !owner.contains("legacy_max")
        );
        assert_eq!(canonical.len(), 2);
        Ok(())
    }
}
