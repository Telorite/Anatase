//! Read-only historical match of a separately addressed fallback PostgreSQL.
//! No restore lineage, reverse execution, owner or current authority claim.
use super::{post_floor::VerifiedRules79ReadOnlyOrigin, streaming::PreparedSource};
use crate::{model::quote_identifier, pg, sequences};
use anyhow::{ensure, Context, Result};
use sqlx::{postgres::PgConnectOptions, Connection as _};
use std::collections::BTreeSet;

pub(super) struct ExpectedFallback<'a> {
    pub url: &'a str,
    pub system_identifier: &'a str,
    pub database: &'a str,
    pub database_oid: i64,
    pub instance: &'a str,
    pub discussion: i64,
    pub channel: Option<i64>,
}

#[derive(serde::Serialize)]
pub struct Rules79FallbackDiagnostic {
    pub format: &'static str,
    pub tables: usize,
    pub rows: usize,
    pub foreign_keys: usize,
    pub allocators: usize,
    pub fallback_identity_matches_expected: bool,
    pub historical_scope_matches: bool,
    pub historical_baseline_matches: bool,
    pub restore_lineage_verified: bool,
    pub current_authority: bool,
    pub operator_apply_supported: bool,
}

pub(super) async fn verify_fallback_pg(
    origin: &VerifiedRules79ReadOnlyOrigin,
    source: &PreparedSource,
    expected: &ExpectedFallback<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    ensure!(
        source.header == *origin.header() && source.header.source_schema == "public",
        "fallback origin mismatch"
    );
    ensure!(
        expected.database_oid > 0
            && expected
                .system_identifier
                .parse::<u64>()
                .is_ok_and(|v| v > 0)
            && !expected.database.is_empty()
            && expected.database != origin.sequences().evidence.source_database,
        "distinct explicitly expected fallback database identity required"
    );
    // Never use ambient DATABASE_URL or an unverified remote destination.
    // The operator runs this diagnostic on the fallback host or via an
    // explicitly provided local endpoint. Actual endpoint identity is also
    // verified after connecting, before inspecting any payload table.
    let opts: PgConnectOptions = expected.url.parse()?;
    ensure!(
        opts.get_database() == Some(expected.database)
            && (opts.get_socket().is_some_and(|s| s.is_absolute())
                || matches!(opts.get_host(), "127.0.0.1" | "::1")),
        "explicit local fallback endpoint required"
    );
    let mut pg = pg::connect_pg(expected.url).await?;
    let mut tx = pg.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout='2s'")
        .execute(&mut *tx)
        .await?;
    let identity: (bool,String,i64,String)=sqlx::query_as(
        "SELECT (inet_server_addr() IS NULL OR inet_server_addr()<<='127.0.0.0/8'::inet OR inet_server_addr()='::1'::inet), current_database()::text, oid::bigint, (pg_control_system()).system_identifier::text FROM pg_database WHERE datname=current_database()"
    ).fetch_one(&mut *tx).await?;
    ensure!(
        identity
            == (
                true,
                expected.database.into(),
                expected.database_oid,
                expected.system_identifier.into()
            ),
        "fallback physical endpoint identity mismatch"
    );
    let names = source
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect::<Vec<_>>();
    // Read-only ACCESS SHARE locks pin the selected relation catalogue
    // against conflicting DDL for this transaction. They do not prove
    // writer exclusion; quiescence is asserted independently by caller.
    for t in &source.header.tables {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {}.{} IN ACCESS SHARE MODE",
            quote_identifier(&t.schema)?,
            quote_identifier(&t.name)?
        )))
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query("LOCK TABLE mcp_private.instance_scope IN ACCESS SHARE MODE")
        .execute(&mut *tx)
        .await?;
    let scope = pg::read_instance_scope(&mut tx).await?;
    ensure!(
        scope
            == (
                expected.instance.into(),
                expected.discussion,
                expected.channel
            ),
        "fallback scope mismatch"
    );
    // The two application SQLx metadata ledgers (_sqlx_migrations and
    // _anatase_poll_migrations, explicitly configured in src/db/mod.rs)
    // are not part of the 79-table payload. All other ordinary/partitioned/foreign public relations must be exactly
    // the qualified profile, with no silent unknown payload relations.
    let catalogue:Vec<String>=sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN('r','p','f') AND NOT(c.relkind='r' AND c.relname IN('_sqlx_migrations','_anatase_poll_migrations')) ORDER BY c.relname"
    ).fetch_all(&mut *tx).await?;
    ensure!(
        catalogue.iter().collect::<BTreeSet<_>>() == names.iter().collect::<BTreeSet<_>>(),
        "fallback public table inventory mismatch"
    );
    let discovered = pg::discover_schema(&mut tx, "public", &names).await?;
    ensure!(
        discovered == source.header.tables,
        "fallback source catalogue mismatch"
    );
    let foreign_keys = source
        .header
        .tables
        .iter()
        .map(|t| t.foreign_keys.len())
        .sum::<usize>();
    let (all_fk,validated_fk):(i64,i64)=sqlx::query_as(
        "SELECT count(*)::bigint,count(*) FILTER(WHERE c.convalidated)::bigint FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname='public' AND t.relname=ANY($1) AND c.contype='f'"
    ).bind(&names).fetch_one(&mut *tx).await?;
    ensure!(
        usize::try_from(all_fk)? == foreign_keys && all_fk == validated_fk,
        "fallback FK inventory or validation mismatch"
    );
    let sequence_before = sequences::observe_on(&mut tx, "public", &names).await?;
    let historical = &origin.sequences().evidence.sequences;
    ensure!(
        sequence_before.0 == expected.database
            && sequence_before.1 == expected.database_oid
            && sequence_before.2.len() == historical.len()
            && historical.len() == 36,
        "fallback allocator inventory mismatch"
    );
    for (actual, old) in sequence_before.2.iter().zip(historical) {
        // A newly restored PG legitimately allocates different object
        // OIDs; compare the exact owner/name/type/options/state, and pin
        // current sequence OIDs by the second observation below.
        let mut comparable = actual.clone();
        comparable.sequence_oid = old.sequence_oid;
        ensure!(&comparable == old, "fallback historical allocator mismatch");
    }
    let rows = source.verify_fallback_pg_rows_on(&mut tx).await?;
    ensure!(
        rows == origin.storage().rows,
        "fallback exact row census mismatch"
    );
    let sequence_after = sequences::observe_on(&mut tx, "public", &names).await?;
    ensure!(
        sequence_after == sequence_before,
        "fallback allocator drift during read"
    );
    let scope_after = pg::read_instance_scope(&mut tx).await?;
    ensure!(scope_after == scope, "fallback scope drift during read");
    tx.rollback()
        .await
        .context("close read-only fallback transaction")?;
    Ok(Rules79FallbackDiagnostic {
        format: "rules79-fallback-historical-match-v1",
        tables: names.len(),
        rows,
        foreign_keys,
        allocators: historical.len(),
        fallback_identity_matches_expected: true,
        historical_scope_matches: true,
        historical_baseline_matches: true,
        restore_lineage_verified: false,
        current_authority: false,
        operator_apply_supported: false,
    })
}
