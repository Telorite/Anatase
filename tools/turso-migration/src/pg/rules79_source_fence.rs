//! Physical PostgreSQL Rules79 *data* fence, not current controller evidence.
//! No connection is opened here. An explicitly authorized caller transfers
//! ownership of a fresh idle PgConnection. We hold transaction-level SHARE
//! relation locks (ordinary DML takes ROW EXCLUSIVE; typical table DDL takes
//! ACCESS EXCLUSIVE) in canonical schema/name order. ACCESS SHARE snapshot
//! reads remain compatible, but queued exclusive DDL can delay later readers.
//! The existing capture advisory-lock/RR export is unchanged; this fence
//! never holds that advisory lock. Independent stop of services/all writers,
//! current scope/profile, allocator recheck, and external controller locks
//! remain mandatory. Standalone nextval/setval and schema-wide CREATE are NOT
//! fenced; revalidation detects extra observed relations, not transient DDL.
#![allow(dead_code)] // Private controller prerequisite; no activation caller.
use super::{capture_missing_tables, discover_schema, read_instance_scope};
use crate::{
    model::quote_identifier,
    native_schema::{
        authored_ordered_rules_source_catalogue, validate_ordered_rules_source_catalogue,
    },
};
use anyhow::{ensure, Context, Result};
use sqlx::{postgres::PgConnection, Connection, Row};
use std::collections::{BTreeMap, BTreeSet};

// The two source migration journals are deliberately excluded from the
// imported payload profile but part of its exact physical source inventory.
// Scope and the capture journal are also separately protected relations.
const AUXILIARY: [(&str, &str); 4] = [
    ("public", "_sqlx_migrations"),
    ("public", "_anatase_poll_migrations"),
    ("mcp_private", "instance_scope"),
    ("turso_migration_capture", "change_log"),
];
type Relation = (String, String);
type Inventory = BTreeMap<Relation, i64>;

/// The owned connection is never returned to a pool or exposed as a writer.
/// Dropping closes its session, which PostgreSQL rolls back. Explicit async
/// release is preferable; every failed acquisition and failed revalidation
/// also attempts rollback and discards the connection.
pub(crate) struct Rules79SourceDataFence {
    conn: Option<PgConnection>,
    database: String,
    database_oid: i64,
    tables: Vec<String>,
    locked: Inventory,
}

fn expected_relations(tables: &[String]) -> Result<BTreeSet<Relation>> {
    let mut result: BTreeSet<_> = tables
        .iter()
        .map(|name| ("public".to_owned(), name.clone()))
        .collect();
    ensure!(
        tables.len() == 79 && result.len() == 79,
        "Rules79 fence requires exact authored payload set"
    );
    for (schema, table) in AUXILIARY {
        ensure!(
            result.insert((schema.into(), table.into())),
            "Rules79 fence auxiliary relation collision"
        );
    }
    Ok(result)
}

async fn require_database(conn: &mut PgConnection, expected: &str, oid: i64) -> Result<()> {
    let (actual,actual_oid):(String,i64)=sqlx::query_as("SELECT current_database()::text, oid::bigint FROM pg_database WHERE datname=current_database()").fetch_one(conn).await?;
    ensure!(
        !expected.is_empty()
            && (1..=i64::from(u32::MAX)).contains(&oid)
            && actual == expected
            && actual_oid == oid,
        "Rules79 fence source database identity mismatch"
    );
    Ok(())
}

async fn inventory(conn: &mut PgConnection, tables: &[String]) -> Result<Inventory> {
    // Existing ordinary tables only. No partitions, foreign/unlogged tables,
    // inherited children, or extra materialized payload relations. Ordinary
    // views and sequences are not falsely represented as table locks.
    let rows=sqlx::query("SELECT n.nspname::text,c.relname::text,c.oid::bigint,c.relkind::text,c.relpersistence::text, EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('public','mcp_private','turso_migration_capture') AND c.relkind IN ('r','p','f','m') ORDER BY n.nspname,c.relname").fetch_all(conn).await?;
    let mut result = Inventory::new();
    for row in rows {
        let oid: i64 = row.try_get(2)?;
        ensure!(
            row.try_get::<String, _>(3)? == "r"
                && row.try_get::<String, _>(4)? == "p"
                && !row.try_get::<bool, _>(5)?
                && (1..=i64::from(u32::MAX)).contains(&oid),
            "Rules79 fence requires ordinary logged non-inherited relations"
        );
        ensure!(
            result
                .insert((row.try_get(0)?, row.try_get(1)?), oid)
                .is_none(),
            "duplicate Rules79 fence relation"
        );
    }
    ensure!(
        result.keys().cloned().collect::<BTreeSet<_>>() == expected_relations(tables)?,
        "Rules79 fence physical catalogue mismatch"
    );
    Ok(result)
}

async fn verify_held_on(
    conn: &mut PgConnection,
    database: &str,
    database_oid: i64,
    tables: &[String],
    locked: &Inventory,
) -> Result<()> {
    require_database(conn, database, database_oid).await?;
    ensure!(
        &inventory(conn, tables).await? == locked,
        "Rules79 fence relation identity changed"
    );
    let held:BTreeSet<i64>=sqlx::query_scalar("SELECT relation::bigint FROM pg_locks WHERE locktype='relation' AND pid=pg_backend_pid() AND database::bigint=$1 AND relation IS NOT NULL AND mode='ShareLock' AND granted").bind(database_oid).fetch_all(&mut *conn).await?.into_iter().collect();
    ensure!(
        locked.values().all(|oid| held.contains(oid)),
        "Rules79 source data fence lock missing"
    );
    let source = discover_schema(conn, "public", tables).await?;
    validate_ordered_rules_source_catalogue(&source)?;
    ensure!(
        capture_missing_tables(conn, "public", tables)
            .await?
            .is_empty(),
        "Rules79 source capture triggers missing or malformed"
    );
    // Any extra capture invocation outside the exact source set invalidates
    // this fragment: that writer might hold the capture advisory lock while
    // blocked on our journal lock. This does not prevent noncooperating
    // advisory-lock users or establish all-writer service quiescence.
    let captures:Vec<(String,String,String)>=sqlx::query_as("SELECT n.nspname::text,c.relname::text,t.tgname::text FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_namespace pn ON pn.oid=p.pronamespace WHERE NOT t.tgisinternal AND (t.tgname IN ('turso_migration_capture','turso_migration_reject_truncate') OR (pn.nspname='turso_migration_capture' AND p.proname IN ('capture_change','reject_truncate')))").fetch_all(&mut *conn).await?;
    let expected: BTreeSet<_> = tables
        .iter()
        .flat_map(|table| {
            ["turso_migration_capture", "turso_migration_reject_truncate"]
                .map(|name| ("public".to_owned(), table.clone(), name.to_owned()))
        })
        .collect();
    ensure!(
        captures.len() == expected.len()
            && captures.into_iter().collect::<BTreeSet<_>>() == expected,
        "Rules79 unexpected capture trigger inventory"
    );
    // Reuse the exact existing typed scope singleton read. Its present value
    // is not approval; the actual snapshot/controller must compare expected
    // scope independently. Capture journal read/write semantics stay unchanged.
    read_instance_scope(conn).await?;
    Ok(())
}

async fn rollback_and_close(mut conn: PgConnection) {
    let _ = sqlx::query("ROLLBACK").execute(&mut conn).await;
    // If rollback failed, consuming/dropping the owned connection still
    // closes the session; no reusable pooled connection can retain locks.
}

/// Acquire a bound physical fence on the independently selected database.
/// The exact authored payload names, never caller supplied SQL, form the only
/// lock set. Lock/statement waits are bounded; no source DML or DDL here.
pub(crate) async fn acquire_on(
    mut conn: PgConnection,
    expected_database: &str,
    database_oid: i64,
    lock_timeout_ms: u32,
) -> Result<Rules79SourceDataFence> {
    ensure!(
        !conn.is_in_transaction(),
        "Rules79 fence requires a fresh idle owned connection"
    );
    ensure!(
        (1..=30_000).contains(&lock_timeout_ms),
        "Rules79 source fence timeout outside bound"
    );
    let source = authored_ordered_rules_source_catalogue()?;
    let tables: Vec<_> = source.iter().map(|table| table.name.clone()).collect();
    let names = expected_relations(&tables)?;
    let checked = async {
        require_database(&mut conn, expected_database, database_oid).await?;
        sqlx::query("BEGIN ISOLATION LEVEL READ COMMITTED")
            .execute(&mut conn)
            .await?;
        // lock_timeout applies per awaited relation; one bounded statement
        // also limits the entire multi-table lock statement.
        sqlx::query(
            "SELECT set_config('lock_timeout',$1,true),set_config('statement_timeout',$2,true)",
        )
        .bind(format!("{lock_timeout_ms}ms"))
        .bind(format!("{}ms", lock_timeout_ms * 2))
        .execute(&mut conn)
        .await?;
        let before = inventory(&mut conn, &tables).await?;
        let qualified = names
            .iter()
            .map(|(schema, table)| {
                Ok(format!(
                    "ONLY {}.{}",
                    quote_identifier(schema)?,
                    quote_identifier(table)?
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        // SQL fragments are exclusively the closed authored catalogue and
        // hardcoded auxiliary names, passed through strict identifier quoting.
        let sql = format!("LOCK TABLE {} IN SHARE MODE", qualified.join(", "));
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .context("acquire Rules79 source SHARE data locks")?;
        verify_held_on(&mut conn, expected_database, database_oid, &tables, &before).await?;
        Ok::<_, anyhow::Error>(before)
    }
    .await;
    match checked {
        Ok(locked) => Ok(Rules79SourceDataFence {
            conn: Some(conn),
            database: expected_database.to_owned(),
            database_oid,
            tables,
            locked,
        }),
        Err(err) => {
            rollback_and_close(conn).await;
            Err(err)
        }
    }
}
impl Rules79SourceDataFence {
    /// Call before and after the existing independent RR export. A drift or
    /// missing lock permanently invalidates the guard and releases the owned
    /// session. This comparison is not current source authority or freeze.
    pub(crate) async fn revalidate(&mut self) -> Result<()> {
        let result = verify_held_on(
            self.conn
                .as_mut()
                .context("Rules79 data fence already released")?,
            &self.database,
            self.database_oid,
            &self.tables,
            &self.locked,
        )
        .await;
        if result.is_err() {
            if let Some(conn) = self.conn.take() {
                rollback_and_close(conn).await;
            }
        }
        result
    }
    /// Release the physical locks without any source data commit. Drop is a
    /// cancellation fallback; explicit ROLLBACK lets the caller observe it.
    pub(crate) async fn release(mut self) -> Result<()> {
        let mut conn = self
            .conn
            .take()
            .context("Rules79 data fence already released")?;
        sqlx::query("ROLLBACK").execute(&mut conn).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
