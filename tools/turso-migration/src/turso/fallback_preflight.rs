//! Read-only historical match of a separately addressed fallback PostgreSQL.
//! No restore lineage, reverse execution, owner or current authority claim.
#[cfg(test)]
use super::post_floor::VerifiedRules79ReadOnlyOrigin;
use super::{post_floor::OrderedRulesStorageReadback, streaming::PreparedSource};
use crate::{model::quote_identifier, pg, sequences};
use anyhow::{ensure, Context, Result};
use sqlx::{postgres::PgConnectOptions, Connection as _};
use std::collections::BTreeSet;

#[derive(Clone, Copy)]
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

fn validate_expected_fallback(
    origin: &impl OrderedRulesStorageReadback,
    source: &PreparedSource,
    expected: &ExpectedFallback<'_>,
) -> Result<()> {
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
    Ok(())
}

pub(super) async fn verify_fallback_pg(
    origin: &impl OrderedRulesStorageReadback,
    source: &PreparedSource,
    expected: &ExpectedFallback<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    validate_expected_fallback(origin, source, expected)?;
    let mut pg = pg::connect_pg(expected.url).await?;
    let mut tx = pg.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout='2s'")
        .execute(&mut *tx)
        .await?;
    verify_fallback_identity_on(&mut tx, expected).await?;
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
    let report = verify_fallback_baseline_locked_on(&mut tx, origin, source, expected).await?;
    tx.rollback()
        .await
        .context("close read-only fallback transaction")?;
    Ok(report)
}

async fn verify_fallback_identity_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    expected: &ExpectedFallback<'_>,
) -> Result<()> {
    let identity: (bool,String,i64,String)=sqlx::query_as(
        "SELECT (inet_server_addr() IS NULL OR inet_server_addr()<<='127.0.0.0/8'::inet OR inet_server_addr()='::1'::inet), current_database()::text, oid::bigint, (pg_control_system()).system_identifier::text FROM pg_database WHERE datname=current_database()"
    ).fetch_one(&mut **tx).await?;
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
    Ok(())
}
// The caller holds the complete payload/scope relation locks in its own
// transaction. Shared exact readback only: no writing or authority creation.
async fn verify_fallback_baseline_locked_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    origin: &impl OrderedRulesStorageReadback,
    source: &PreparedSource,
    expected: &ExpectedFallback<'_>,
) -> Result<Rules79FallbackDiagnostic> {
    verify_fallback_identity_on(tx, expected).await?;
    let names = source
        .header
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect::<Vec<_>>();
    let scope = pg::read_instance_scope(tx).await?;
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
    ).fetch_all(&mut **tx).await?;
    ensure!(
        catalogue.iter().collect::<BTreeSet<_>>() == names.iter().collect::<BTreeSet<_>>(),
        "fallback public table inventory mismatch"
    );
    let discovered = pg::discover_schema(tx, "public", &names).await?;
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
    ).bind(&names).fetch_one(&mut **tx).await?;
    ensure!(
        usize::try_from(all_fk)? == foreign_keys && all_fk == validated_fk,
        "fallback FK inventory or validation mismatch"
    );
    let sequence_before = sequences::observe_on(tx, "public", &names).await?;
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
    let rows = source.verify_fallback_pg_rows_on(tx).await?;
    ensure!(
        rows == origin.storage().rows,
        "fallback exact row census mismatch"
    );
    let sequence_after = sequences::observe_on(tx, "public", &names).await?;
    ensure!(
        sequence_after == sequence_before,
        "fallback allocator drift during read"
    );
    let scope_after = pg::read_instance_scope(tx).await?;
    ensure!(scope_after == scope, "fallback scope drift during read");
    Ok(Rules79FallbackDiagnostic {
        format: origin.epoch().fallback_diagnostic_format()?,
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

// The only write-transaction consumer is the exact disposable synthetic
// fallback rehearsal. It receives no authorization type or public API.
// Require the independently expected endpoint and the test's own private
// Unix socket, take exclusive payload AND scope locks before rechecking the
// existing historical baseline, and return no write capability.
#[cfg(test)]
pub(super) async fn verify_synthetic_fallback_locked_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    origin: &VerifiedRules79ReadOnlyOrigin,
    source: &PreparedSource,
    expected: &ExpectedFallback<'_>,
) -> Result<()> {
    use std::{os::unix::fs::FileTypeExt, path::Path};
    validate_expected_fallback(origin, source, expected)?;
    let opts: PgConnectOptions = expected.url.parse()?;
    // Two exact bounded synthetic fixture classes only: the previously
    // pinned local scope export, and the fresh genuine mandatory CI source
    // handoff. No generic test URL or database name is admitted.
    let pinned_local = expected.database == "synthetic_scope79_reverse"
        && origin.sequences().evidence.source_database == "synthetic_scope79"
        && origin.storage().rows == 1001;
    let ci = expected.database == "synthetic_scope79_ci_fallback"
        && origin.sequences().evidence.source_database == "synthetic_scope79_ci_source"
        && origin.storage().rows == 8;
    ensure!(pinned_local || ci, "synthetic fallback only");
    if let Some(socket) = opts.get_socket() {
        let prefix = if pinned_local {
            "anasrev-"
        } else {
            "anaspreflight-ci-"
        };
        ensure!(
            socket.is_absolute()
                && socket.canonicalize()? == *socket
                && socket.starts_with("/tmp")
                && socket
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(prefix))
                && socket.file_name().and_then(|n| n.to_str()) == Some("socket")
                && std::fs::symlink_metadata(socket.join(".s.PGSQL.5432"))?
                    .file_type()
                    .is_socket(),
            "synthetic private Unix socket only"
        );
        let local: bool = sqlx::query_scalar("SELECT inet_server_addr() IS NULL")
            .fetch_one(&mut **tx)
            .await?;
        ensure!(local, "synthetic fallback requires Unix connection");
    } else {
        ensure!(
            ci && opts.get_host() == "127.0.0.1",
            "dedicated local CI fallback only"
        );
        let local: bool =
            sqlx::query_scalar("SELECT COALESCE(inet_server_addr()='127.0.0.1'::inet,false)")
                .fetch_one(&mut **tx)
                .await?;
        ensure!(local, "synthetic CI fallback requires loopback");
    }
    verify_fallback_identity_on(tx, expected).await?;
    // Lock every input relation before verification; no gap between the
    // exact baseline/profile/scope proof and the test-only apply.
    sqlx::query("SET LOCAL lock_timeout='2s'")
        .execute(&mut **tx)
        .await?;
    for t in &source.header.tables {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {}.{} IN ACCESS EXCLUSIVE MODE",
            quote_identifier(&t.schema)?,
            quote_identifier(&t.name)?
        )))
        .execute(&mut **tx)
        .await?;
    }
    sqlx::query("LOCK TABLE mcp_private.instance_scope IN ACCESS EXCLUSIVE MODE")
        .execute(&mut **tx)
        .await?;
    verify_fallback_baseline_locked_on(tx, origin, source, expected).await?;
    Ok(())
}
