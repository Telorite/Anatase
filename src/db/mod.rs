use sqlx::{PgPool, postgres::PgPoolOptions};
use std::collections::HashSet;

pub mod membership;
pub mod polls;
pub mod telegram;
pub mod url_evidence;
pub mod username_aliases;

pub async fn build_pool() -> anyhow::Result<PgPool> {
    let database_url = std::env::var("DATABASE_URL")?;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .map_err(|_| anyhow::anyhow!("database connection failed"))?;

    Ok(pool)
}

pub async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    // Keep this macro adjacent to migrations so sqlx recompiles embedded migration changes,
    // including the explicit retirement of the unused LOLS mirror.
    // Touched with each migration addition because SQLx embeds this directory at compile time,
    // including current/legacy public Poll fields and all bounded private Poll media kinds.
    // Includes the durable profile refresh intent migration.
    const KNOWN_UNRESOLVED_PRODUCTION_MIGRATIONS: &[i64] = &[20260927120000];

    // A blocking advisory lock can retain a snapshot that the concurrent
    // index builder needs to drain. Poll outside a transaction instead.
    let mut conn = pool.acquire().await?;
    conn.close_on_drop();
    let mut waited_ms: u64 = 0;
    while !sqlx::query_scalar::<_, bool>("select pg_try_advisory_lock(87211,42)")
        .fetch_one(&mut *conn)
        .await?
    {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        waited_ms += 100;
        if waited_ms == 5_000 {
            tracing::warn!("waiting for another migrator to finish");
        }
    }
    if waited_ms >= 5_000 {
        tracing::info!(waited_ms, "migration lock acquired after waiting");
    }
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
    if applied_versions.contains(&20261213121500) {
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
