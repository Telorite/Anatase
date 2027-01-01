use sqlx::{PgPool, postgres::PgPoolOptions};
use std::collections::HashSet;

pub mod inbox;
pub mod membership;
#[cfg(feature = "turso-ops")]
pub(crate) mod native_decision_change;
#[cfg(feature = "turso-origin-audit")]
mod native_import_origin;
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) use native_import_origin::{
    ActualCommittedDispatch, ActualFull66RevisionSource, ActualHealthArchiveRequest,
    ActualMembershipOperation, ActualProfileOperation, ActualSyntheticRuntimeOwner,
    MockRuntimeAdmission, RetainedSyntheticRequest, commit_actual_synthetic_observation,
};
#[cfg(all(feature = "turso-origin-audit", unix))]
pub use native_import_origin::{
    admit_prepared_genesis_from_file, build_prepared_index_from_file,
    inspect_initial_context_from_file, mock_runtime_admit_from_file,
    mock_runtime_plain_final_from_file, mock_runtime_plain_from_file,
    prepare_consumed_initial_from_file, verify_initialized_owner_from_file,
};
#[cfg(feature = "turso-ops")]
pub mod native_stage;
#[cfg(feature = "turso-ops")]
mod personal_reactions;
#[cfg(all(test, feature = "turso-ops"))]
pub(crate) use personal_reactions::ordered_reaction_totals_relation;
#[cfg(feature = "turso-ops")]
pub(crate) mod personal_words;
pub mod polls;
#[cfg(all(
    unix,
    any(
        feature = "turso-origin-audit",
        all(test, feature = "turso-ops", feature = "search-turso")
    )
))]
pub(crate) mod private_owner_lock;
#[cfg(any(feature = "moderation", feature = "manual-moderation"))]
pub(crate) mod restriction_guard;
pub mod telegram;
#[cfg(feature = "turso-ops")]
pub(crate) mod turso_native;
#[cfg(feature = "turso-ops")]
pub mod turso_ops;
#[cfg(feature = "turso-ops")]
pub(crate) mod turso_time;
pub mod url_evidence;
pub mod username_aliases;

/// Applied production migrations whose source is intentionally not
/// embedded in this binary (retired before the current tree). The
/// read-only journal check tolerates exactly these versions.
pub const KNOWN_UNRESOLVED_PRODUCTION_MIGRATIONS: &[i64] = &[20260927120000];

/// The preview compat step, chained only on databases that already
/// applied it (mirrors the conditional in `migrate`).
const PREVIEW_COMPAT_VERSION: i64 = 20261213121500;

pub async fn build_pool() -> anyhow::Result<PgPool> {
    let database_url = std::env::var("DATABASE_URL")?;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .map_err(|_| anyhow::anyhow!("database connection failed"))?;

    Ok(pool)
}

/// Default bound for waiting on the migration advisory lock. The wait
/// is outside a transaction (a blocking lock would retain a snapshot
/// the concurrent index builder needs to drain), so it must be
/// bounded and observable instead of a silent infinite poll.
pub const MIGRATION_LOCK_TIMEOUT_MS: u64 = 120_000;

pub fn migration_lock_timeout() -> anyhow::Result<std::time::Duration> {
    match optional_env("MIGRATION_LOCK_TIMEOUT_MS")? {
        Some(raw) => {
            let ms: u64 = raw.trim().parse().map_err(|_| {
                anyhow::anyhow!("MIGRATION_LOCK_TIMEOUT_MS must be a positive integer")
            })?;
            anyhow::ensure!(ms > 0, "MIGRATION_LOCK_TIMEOUT_MS must be greater than 0");
            Ok(std::time::Duration::from_millis(ms))
        }
        None => Ok(std::time::Duration::from_millis(MIGRATION_LOCK_TIMEOUT_MS)),
    }
}

pub async fn acquire_migration_lock(
    conn: &mut sqlx::PgConnection,
    timeout: std::time::Duration,
) -> anyhow::Result<()> {
    // Wall-clock deadline: under a degraded database each try round
    // trip itself takes time, so counting sleeps would overrun.
    let started_at = std::time::Instant::now();
    let Some(deadline) = started_at.checked_add(timeout) else {
        anyhow::bail!("migration lock timeout is too large");
    };
    let mut warned = false;
    loop {
        if sqlx::query_scalar::<_, bool>("select pg_try_advisory_lock(87211,42)")
            .fetch_one(&mut *conn)
            .await?
        {
            return Ok(());
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            anyhow::bail!(
                "timed out after {} ms waiting for the migration lock; another migrator may be stuck",
                timeout.as_millis()
            );
        }
        if !warned && started_at.elapsed() >= std::time::Duration::from_secs(5) {
            warned = true;
            tracing::warn!("waiting for another migrator to finish");
        }
        let remaining = deadline - now;
        tokio::time::sleep(remaining.min(std::time::Duration::from_millis(100))).await;
    }
}

pub async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    // Single choke point for every entry point (app startup, migrate
    // binary, helper bins): never apply migrations to a database the
    // instance is not bound to.
    check_expected_database(pool).await?;
    // Keep this macro adjacent to migrations so sqlx recompiles embedded migration changes,
    // including the explicit retirement of the unused LOLS mirror.
    // Touched with each migration addition because SQLx embeds this directory at compile time,
    // including current/legacy public Poll fields and all bounded private Poll media kinds.
    // Includes the durable profile refresh intent migration.
    // (KNOWN_UNRESOLVED_PRODUCTION_MIGRATIONS is module-level.)

    // A blocking advisory lock can retain a snapshot that the concurrent
    // index builder needs to drain. Poll outside a transaction instead,
    // with a bounded wait: a stuck migrator must surface as an error,
    // not as a silent hang of every instance sharing the database.
    let mut conn = pool.acquire().await?;
    conn.close_on_drop();
    acquire_migration_lock(&mut conn, migration_lock_timeout()?).await?;
    let migration_table_exists: bool =
        sqlx::query_scalar("select to_regclass('public._sqlx_migrations') is not null")
            .fetch_one(&mut *conn)
            .await?;
    let applied_versions = if migration_table_exists {
        sqlx::query_scalar::<_, i64>(
            "select version from public._sqlx_migrations where success order by version",
        )
        .fetch_all(&mut *conn)
        .await?
    } else {
        Vec::new()
    };

    let mut migrator = sqlx::migrate!("./migrations");
    // Validate the immutable single-step migration only on databases that
    // already ran the preview. Fresh installs use the independent poll ledger.
    if applied_versions.contains(&PREVIEW_COMPAT_VERSION) {
        let preview = sqlx::migrate!("./migrations/compat");
        migrator.migrations = migrator
            .iter()
            .chain(preview.iter())
            .cloned()
            .collect::<Vec<_>>()
            .into();
    }
    let resolved_versions = migrator
        .iter()
        .map(|migration| migration.version)
        .collect::<HashSet<_>>();
    let missing_versions = applied_versions
        .into_iter()
        .filter(|version| !resolved_versions.contains(version))
        .collect::<Vec<_>>();
    let unexpected_missing = missing_versions
        .iter()
        .filter(|version| !KNOWN_UNRESOLVED_PRODUCTION_MIGRATIONS.contains(version))
        .copied()
        .collect::<Vec<_>>();
    anyhow::ensure!(
        unexpected_missing.is_empty(),
        "applied SQLx migrations are missing from the embedded source: {unexpected_missing:?}"
    );
    if !missing_versions.is_empty() {
        tracing::warn!(
            migrations = ?missing_versions,
            "skipping only explicitly allowlisted applied migrations with unavailable source"
        );
    }
    migrator.set_ignore_missing(!missing_versions.is_empty());
    migrator.run(&mut *conn).await?;
    // Separate ledger keeps the previous release's strict migration guard
    // intact. The schema step commits before the concurrent index build.
    let mut polls = sqlx::migrate!("./migrations/polls");
    polls.dangerous_set_table_name("_anatase_poll_migrations");
    polls.run(&mut *conn).await?;
    ensure_poll_index(&mut conn).await
}

/// Read-only drift report for both migration journals. Every field
/// is empty exactly when the journal agrees with the embedded source;
/// `poll_index_ready` additionally requires the identity index to be
/// both valid and ready. This check never writes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MigrationJournalReport {
    pub main_pending: Vec<i64>,
    pub main_checksum_mismatches: Vec<i64>,
    pub main_failed: Vec<i64>,
    pub main_missing_from_source: Vec<i64>,
    pub poll_pending: Vec<i64>,
    pub poll_checksum_mismatches: Vec<i64>,
    pub poll_failed: Vec<i64>,
    pub poll_missing_from_source: Vec<i64>,
    pub poll_index_ready: bool,
}

impl MigrationJournalReport {
    pub fn journal_errors_empty(&self) -> bool {
        self.main_pending.is_empty()
            && self.main_checksum_mismatches.is_empty()
            && self.main_failed.is_empty()
            && self.main_missing_from_source.is_empty()
            && self.poll_pending.is_empty()
            && self.poll_checksum_mismatches.is_empty()
            && self.poll_failed.is_empty()
            && self.poll_missing_from_source.is_empty()
    }

    pub fn is_ready(&self) -> bool {
        self.journal_errors_empty() && self.poll_index_ready
    }

    pub fn describe(&self) -> String {
        format!(
            "main: pending={:?} checksum_mismatches={:?} failed={:?} missing_from_source={:?}; \
             poll: pending={:?} checksum_mismatches={:?} failed={:?} missing_from_source={:?}; \
             poll_index_ready={}",
            self.main_pending,
            self.main_checksum_mismatches,
            self.main_failed,
            self.main_missing_from_source,
            self.poll_pending,
            self.poll_checksum_mismatches,
            self.poll_failed,
            self.poll_missing_from_source,
            self.poll_index_ready
        )
    }
}

struct StoredMigration {
    version: i64,
    checksum: Vec<u8>,
    success: bool,
}

async fn read_journal(pool: &PgPool, poll: bool) -> anyhow::Result<Vec<StoredMigration>> {
    let exists: bool = if poll {
        sqlx::query_scalar("select to_regclass('public._anatase_poll_migrations') is not null")
            .fetch_one(pool)
            .await?
    } else {
        sqlx::query_scalar("select to_regclass('public._sqlx_migrations') is not null")
            .fetch_one(pool)
            .await?
    };
    if !exists {
        return Ok(Vec::new());
    }
    let rows: Vec<(i64, Vec<u8>, bool)> = if poll {
        sqlx::query_as(
            "select version, checksum, success from public._anatase_poll_migrations order by version",
        )
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as(
            "select version, checksum, success from public._sqlx_migrations order by version",
        )
        .fetch_all(pool)
        .await?
    };
    Ok(rows
        .into_iter()
        .map(|(version, checksum, success)| StoredMigration {
            version,
            checksum,
            success,
        })
        .collect())
}

fn compare_journal(
    stored: &[StoredMigration],
    resolved: &std::collections::HashMap<i64, Vec<u8>>,
    allow_missing: &[i64],
    pending: &mut Vec<i64>,
    mismatches: &mut Vec<i64>,
    failed: &mut Vec<i64>,
    missing_from_source: &mut Vec<i64>,
) {
    let stored_success: std::collections::HashSet<i64> = stored
        .iter()
        .filter(|row| row.success)
        .map(|row| row.version)
        .collect();
    for row in stored {
        if !row.success {
            failed.push(row.version);
            continue;
        }
        match resolved.get(&row.version) {
            Some(expected) if *expected != row.checksum => mismatches.push(row.version),
            Some(_) => {}
            None if allow_missing.contains(&row.version) => {}
            None => missing_from_source.push(row.version),
        }
    }
    for version in resolved.keys() {
        if !stored_success.contains(version) {
            pending.push(*version);
        }
    }
    pending.sort_unstable();
}

fn resolved_map(migrator: &sqlx::migrate::Migrator) -> std::collections::HashMap<i64, Vec<u8>> {
    migrator
        .iter()
        .map(|migration| {
            (
                migration.version,
                migration.checksum.iter().copied().collect(),
            )
        })
        .collect()
}

/// Read-only preflight over `_sqlx_migrations` and
/// `_anatase_poll_migrations`: versions, checksums and success flags
/// versus the embedded sources, the production legacy allowlist, and
/// the poll identity index validity/readiness. Performs no DDL, DML
/// or ACL changes.
pub async fn check_migration_journals(pool: &PgPool) -> anyhow::Result<MigrationJournalReport> {
    let main_stored = read_journal(pool, false).await?;
    let mut migrator = sqlx::migrate!("./migrations");
    if main_stored
        .iter()
        .any(|row| row.version == PREVIEW_COMPAT_VERSION)
    {
        let preview = sqlx::migrate!("./migrations/compat");
        migrator.migrations = migrator
            .iter()
            .chain(preview.iter())
            .cloned()
            .collect::<Vec<_>>()
            .into();
    }
    let mut report = MigrationJournalReport::default();
    compare_journal(
        &main_stored,
        &resolved_map(&migrator),
        KNOWN_UNRESOLVED_PRODUCTION_MIGRATIONS,
        &mut report.main_pending,
        &mut report.main_checksum_mismatches,
        &mut report.main_failed,
        &mut report.main_missing_from_source,
    );
    let poll_stored = read_journal(pool, true).await?;
    let mut polls = sqlx::migrate!("./migrations/polls");
    polls.dangerous_set_table_name("_anatase_poll_migrations");
    compare_journal(
        &poll_stored,
        &resolved_map(&polls),
        &[],
        &mut report.poll_pending,
        &mut report.poll_checksum_mismatches,
        &mut report.poll_failed,
        &mut report.poll_missing_from_source,
    );
    let index: Option<(bool, bool)> = sqlx::query_as(
        "select indisvalid, indisready from pg_index \
         where indexrelid = to_regclass('public.telegram_poll_identity') \
           and indrelid = to_regclass('public.telegram_messages')",
    )
    .fetch_optional(pool)
    .await?;
    report.poll_index_ready = index == Some((true, true));
    Ok(report)
}

/// How the main process treats schema at startup. `Migrate` is the
/// historical default (apply pending migrations); `Verify` is the
/// release mode: read-only journal verification, no DDL/ACL, for
/// operators who migrate both instances in a separate step first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupMigrationMode {
    Migrate,
    Verify,
}

pub fn parse_startup_migration_mode(raw: Option<&str>) -> anyhow::Result<StartupMigrationMode> {
    match raw.map(str::trim) {
        None | Some("migrate") => Ok(StartupMigrationMode::Migrate),
        Some("verify") => Ok(StartupMigrationMode::Verify),
        Some("") => {
            anyhow::bail!("ANATASE_STARTUP_MIGRATION_MODE must not be empty when set")
        }
        Some(_) => anyhow::bail!("ANATASE_STARTUP_MIGRATION_MODE must be 'migrate' or 'verify'"),
    }
}

/// Read an optional env var fail-closed: a present but non-UTF-8 value
/// is a misconfiguration, not "unset".
fn optional_env(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("{name} must be valid UTF-8")
        }
    }
}

pub fn startup_migration_mode() -> anyhow::Result<StartupMigrationMode> {
    parse_startup_migration_mode(optional_env("ANATASE_STARTUP_MIGRATION_MODE")?.as_deref())
}

/// Parse ANATASE_EXPECTED_DATABASE_NAME without connecting anywhere,
/// so `validate_instance_config` can mirror the startup check.
pub fn expected_database_name() -> anyhow::Result<Option<String>> {
    let Some(raw) = optional_env("ANATASE_EXPECTED_DATABASE_NAME")? else {
        return Ok(None);
    };
    let expected = raw.trim();
    anyhow::ensure!(
        !expected.is_empty(),
        "ANATASE_EXPECTED_DATABASE_NAME must not be empty when set"
    );
    Ok(Some(expected.to_string()))
}

/// Instance-to-database binding: when ANATASE_EXPECTED_DATABASE_NAME
/// is set, the connected database must be exactly that name, so a
/// swapped `.env` fails before any migration or verification runs
/// against the wrong database. Unset means "no binding configured".
pub async fn check_expected_database(pool: &PgPool) -> anyhow::Result<()> {
    let Some(expected) = expected_database_name()? else {
        return Ok(());
    };
    let actual: String = sqlx::query_scalar("select current_database()")
        .fetch_one(pool)
        .await?;
    anyhow::ensure!(
        actual == expected,
        "connected to database {actual}, but ANATASE_EXPECTED_DATABASE_NAME expects {expected}; refusing to continue (possible swapped .env)"
    );
    Ok(())
}

/// Verify-only startup gate: succeeds only when both journals fully
/// match the embedded sources and the poll index is valid and ready.
pub async fn verify_migration_journals(pool: &PgPool) -> anyhow::Result<MigrationJournalReport> {
    let report = check_migration_journals(pool).await?;
    anyhow::ensure!(
        report.is_ready(),
        "migration journals do not match the embedded sources: {}",
        report.describe()
    );
    Ok(report)
}

// IF NOT EXISTS may have skipped the invalid shell of an interrupted
// concurrent build. Serialize repairs and never pool the session lock.
async fn ensure_poll_index(conn: &mut sqlx::PgConnection) -> anyhow::Result<()> {
    let status = "select indisvalid from pg_index
        where indexrelid=to_regclass('public.telegram_poll_identity')
          and indrelid='public.telegram_messages'::regclass";
    match sqlx::query_scalar::<_, bool>(status)
        .fetch_optional(&mut *conn)
        .await?
    {
        Some(true) => return Ok(()),
        Some(false) => {
            tracing::warn!("rebuilding interrupted poll identity index");
            sqlx::query("reindex index concurrently public.telegram_poll_identity")
                .execute(&mut *conn)
                .await?;
        }
        None => {
            tracing::warn!("recreating missing poll identity index");
            sqlx::query(include_str!(
                "../../migrations/polls/20261213151100_identity.sql"
            ))
            .execute(&mut *conn)
            .await?;
        }
    }
    anyhow::ensure!(
        sqlx::query_scalar::<_, bool>(status)
            .fetch_optional(&mut *conn)
            .await?
            == Some(true),
        "poll identity index unavailable after recovery"
    );
    Ok(())
}
pub mod rich_backfill;

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    fn test_url() -> String {
        std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must be set by scripts/test.sh")
    }

    #[test]
    fn startup_migration_mode_parsing_is_strict() {
        assert_eq!(
            parse_startup_migration_mode(None).unwrap(),
            StartupMigrationMode::Migrate
        );
        assert!(parse_startup_migration_mode(Some("")).is_err());
        assert!(parse_startup_migration_mode(Some("  ")).is_err());
        assert_eq!(
            parse_startup_migration_mode(Some(" migrate ")).unwrap(),
            StartupMigrationMode::Migrate
        );
        assert_eq!(
            parse_startup_migration_mode(Some("verify")).unwrap(),
            StartupMigrationMode::Verify
        );
        // Unknown values fail closed and never echo the raw value,
        // which could be a mistyped secret.
        let error = parse_startup_migration_mode(Some("supersecretvalue"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("ANATASE_STARTUP_MIGRATION_MODE"), "{error}");
        assert!(!error.contains("supersecretvalue"), "{error}");
    }

    #[tokio::test]
    #[ignore = "run against the disposable local test database"]
    async fn migration_lock_wait_is_bounded() {
        let pool = PgPool::connect(&test_url()).await.unwrap();
        let mut holder = pool.acquire().await.unwrap();
        holder.close_on_drop();
        let locked: bool = sqlx::query_scalar("select pg_try_advisory_lock(87211,42)")
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        assert!(locked);
        let mut waiter = pool.acquire().await.unwrap();
        waiter.close_on_drop();
        let started = std::time::Instant::now();
        let error = acquire_migration_lock(&mut waiter, std::time::Duration::from_millis(300))
            .await
            .expect_err("held lock must time out instead of hanging");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert!(error.to_string().contains("timed out"), "{error}");
        sqlx::query("select pg_advisory_unlock(87211,42)")
            .execute(&mut *holder)
            .await
            .unwrap();
        acquire_migration_lock(&mut waiter, std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "run against the disposable local test database"]
    async fn journal_check_detects_drift_on_scratch_database() {
        let base = PgConnectOptions::from_str(&test_url()).unwrap();
        let maintenance = PgPoolOptions::new()
            .connect_with(base.clone().database("postgres"))
            .await
            .unwrap();
        let scratch_name = format!(
            "anatase_journal_check_{}",
            chrono::Utc::now().timestamp_micros()
        );
        // scratch_name is generated above from digits and underscores only.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "create database {scratch_name}"
        )))
        .execute(&maintenance)
        .await
        .unwrap();
        let pool = PgPoolOptions::new()
            .connect_with(base.database(&scratch_name))
            .await
            .unwrap();
        async {
            // Fresh database: everything pending, index absent.
            let report = check_migration_journals(&pool).await.unwrap();
            assert!(!report.main_pending.is_empty());
            assert!(!report.poll_pending.is_empty());
            assert!(!report.is_ready());

            migrate(&pool).await.unwrap();
            let report = check_migration_journals(&pool).await.unwrap();
            assert!(report.is_ready(), "{}", report.describe());
            verify_migration_journals(&pool).await.unwrap();

            // Checksum drift on the newest main migration.
            sqlx::query(
                "update _sqlx_migrations set checksum = decode('deadbeef','hex') || substring(checksum from 5) \
                 where version = (select max(version) from _sqlx_migrations)",
            )
            .execute(&pool)
            .await
            .unwrap();
            // Unknown applied version and the allowlisted legacy one.
            sqlx::query(
                "insert into _sqlx_migrations (version, description, installed_on, success, checksum, execution_time) \
                 values (99999999999999, 'bogus', now(), true, decode('00','hex'), 0)",
            )
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(
                "insert into _sqlx_migrations (version, description, installed_on, success, checksum, execution_time) \
                 values (20260927120000, 'legacy allowlisted', now(), true, decode('00','hex'), 0)",
            )
            .execute(&pool)
            .await
            .unwrap();
            // Failed row in the poll journal.
            sqlx::query(
                "update _anatase_poll_migrations set success = false \
                 where version = (select max(version) from _anatase_poll_migrations)",
            )
            .execute(&pool)
            .await
            .unwrap();

            let report = check_migration_journals(&pool).await.unwrap();
            assert_eq!(report.main_checksum_mismatches.len(), 1, "{}", report.describe());
            assert_eq!(report.main_missing_from_source, vec![99999999999999]);
            assert!(!report.main_failed.is_empty() || report.poll_failed.len() == 1);
            assert_eq!(report.poll_failed.len(), 1, "{}", report.describe());
            assert!(!report.is_ready());
            assert!(verify_migration_journals(&pool).await.is_err());
        }
        .await;
        pool.close().await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "drop database if exists {scratch_name} with (force)"
        )))
        .execute(&maintenance)
        .await
        .unwrap();
    }
}
