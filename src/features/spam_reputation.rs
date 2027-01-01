use std::{collections::HashSet, path::Path, time::Duration};

use crate::config_file::SqliteFilePermissions;
use anyhow::Context;
use sqlx::{PgPool, QueryBuilder, Row, SqlitePool, sqlite::SqlitePoolOptions};

// An ACL is an operator contract; the library must not replace it with chmod.
#[cfg(unix)]
async fn validate_managed_sqlite(path: &Path) -> anyhow::Result<()> {
    use std::{ffi::OsString, os::unix::fs::PermissionsExt, path::PathBuf};

    let parent = path
        .parent()
        .context("operator-managed SQLite requires a parent directory")?;
    let directory = tokio::fs::symlink_metadata(parent)
        .await
        .context("inspect operator-managed SQLite directory")?;
    anyhow::ensure!(
        directory.is_dir() && directory.permissions().mode() & 0o007 == 0,
        "operator-managed SQLite requires a real directory with no access for others"
    );
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut name = OsString::from(path.as_os_str());
        name.push(suffix);
        let entry = PathBuf::from(name);
        let metadata = match tokio::fs::symlink_metadata(&entry).await {
            Err(error) if !suffix.is_empty() && error.kind() == std::io::ErrorKind::NotFound => {
                continue;
            }
            result => result.with_context(|| {
                format!("inspect operator-managed SQLite file {}", entry.display())
            })?,
        };
        anyhow::ensure!(
            metadata.is_file() && metadata.permissions().mode() & 0o007 == 0,
            "operator-managed SQLite requires regular files with no access for others: {}",
            entry.display()
        );
    }
    Ok(())
}

#[cfg(not(unix))]
async fn validate_managed_sqlite(_path: &Path) -> anyhow::Result<()> {
    anyhow::bail!("operator-managed SQLite permissions are supported only on Unix")
}

#[derive(Clone)]
pub struct SpamReputationStore {
    pool: SqlitePool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncSummary {
    pub spammer_count: usize,
    pub source_decision_count: usize,
}

impl SpamReputationStore {
    pub async fn connect(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::connect_with_permissions(path, SqliteFilePermissions::Private).await
    }

    pub async fn connect_with_permissions(
        path: impl AsRef<Path>,
        permissions: SqliteFilePermissions,
    ) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let private = permissions == SqliteFilePermissions::Private;
        if !private {
            validate_managed_sqlite(path).await?;
        } else if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!("create spam reputation directory {}", parent.display())
            })?;
        }

        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(private)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(10))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .with_context(|| format!("open shared spam reputation database {}", path.display()))?;

        sqlx::query(
            "create table if not exists spammer_decisions (
                instance_id text not null,
                telegram_user_id integer not null,
                is_spammer integer not null check (is_spammer in (0, 1)),
                updated_at integer not null default (cast(strftime('%s', 'now') as integer)),
                primary key (instance_id, telegram_user_id)
            )",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "create index if not exists spammer_decisions_active_idx
             on spammer_decisions (telegram_user_id, instance_id) where is_spammer = 1",
        )
        .execute(&pool)
        .await?;

        #[cfg(unix)]
        if private {
            use std::os::unix::fs::PermissionsExt;
            let permissions = std::fs::Permissions::from_mode(0o600);
            tokio::fs::set_permissions(path, permissions)
                .await
                .with_context(|| {
                    format!(
                        "restrict permissions on spam reputation database {}",
                        path.display()
                    )
                })?;
        }

        Ok(Self { pool })
    }

    pub async fn synchronize_instance(
        &self,
        pg: &PgPool,
        instance_id: &str,
        chat_ids: &[i64],
    ) -> anyhow::Result<SyncSummary> {
        anyhow::ensure!(
            !instance_id.trim().is_empty(),
            "instance id must not be empty"
        );
        anyhow::ensure!(
            !chat_ids.is_empty(),
            "at least one managed chat is required"
        );

        let local_decisions = sqlx::query(
            "select telegram_user_id, bool_or(is_spammer) as is_spammer
             from telegram_chat_users
             where chat_id = any($1::bigint[])
             group by telegram_user_id",
        )
        .bind(chat_ids)
        .fetch_all(pg)
        .await?
        .into_iter()
        .map(|row| {
            (
                row.get::<i64, _>("telegram_user_id"),
                row.get::<bool, _>("is_spammer"),
            )
        })
        .collect::<Vec<_>>();

        let active_decisions = self
            .sync_shared_decisions(instance_id, &local_decisions)
            .await?;
        replace_postgres_snapshot(pg, &active_decisions).await?;
        Ok(summarize(&active_decisions))
    }

    // Shared local-source reconciliation, independent of the instance's
    // storage engine. The shared SQLite file remains the union authority.
    async fn sync_shared_decisions(
        &self,
        instance_id: &str,
        local_decisions: &[(i64, bool)],
    ) -> anyhow::Result<Vec<(i64, String)>> {
        self.reconcile_instance_decisions(instance_id, local_decisions)
            .await?;
        self.active_decisions().await
    }

    async fn reconcile_instance_decisions(
        &self,
        instance_id: &str,
        local_decisions: &[(i64, bool)],
    ) -> anyhow::Result<()> {
        // Acquire the SQLite writer reservation before reading the previous
        // instance snapshot. A deferred transaction can otherwise race another
        // process's read-to-write upgrade and fail with SQLITE_BUSY_SNAPSHOT.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let previously_active = sqlx::query_scalar::<_, i64>(
            "select telegram_user_id from spammer_decisions
             where instance_id = ? and is_spammer = 1",
        )
        .bind(instance_id)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect::<HashSet<_>>();

        // Bulk-путь: локальные решения инстанса могут быть десятками тысяч
        // строк; построчный execute на каждый id забивал SQLite-транзакцию.
        const CHUNK: usize = 500;
        let spammer_ids: Vec<i64> = local_decisions
            .iter()
            .filter(|(_, is_spammer)| *is_spammer)
            .map(|(id, _)| *id)
            .collect();
        // Multi-row VALUES через QueryBuilder: INSERT ... SELECT ...
        // ON CONFLICT не парсится используемой версией SQLite.
        for chunk in spammer_ids.chunks(200) {
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "insert into spammer_decisions (instance_id, telegram_user_id, is_spammer) ",
            );
            query.push_values(chunk.iter(), |mut builder, id| {
                builder
                    .push_bind(instance_id)
                    .push_bind(id)
                    .push_bind(1_i64);
            });
            query.push(
                " on conflict (instance_id, telegram_user_id) do update set \
                     is_spammer = 1, \
                     updated_at = cast(strftime('%s', 'now') as integer) \
                 where spammer_decisions.is_spammer <> 1",
            );
            query.build().execute(&mut *tx).await?;
        }
        let deactivations: Vec<i64> = local_decisions
            .iter()
            .filter(|(id, is_spammer)| !*is_spammer && previously_active.contains(id))
            .map(|(id, _)| *id)
            .collect();
        for chunk in deactivations.chunks(CHUNK) {
            let ids = serde_json::to_string(chunk)?;
            sqlx::query(
                "update spammer_decisions
                 set is_spammer = 0, updated_at = cast(strftime('%s', 'now') as integer)
                 where instance_id = ? and is_spammer = 1
                   and telegram_user_id in (select value from json_each(?))",
            )
            .bind(instance_id)
            .bind(ids)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn active_decisions(&self) -> anyhow::Result<Vec<(i64, String)>> {
        let rows = sqlx::query(
            "select telegram_user_id, instance_id from spammer_decisions
             where is_spammer = 1 order by telegram_user_id, instance_id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| (row.get("telegram_user_id"), row.get("instance_id")))
            .collect())
    }
}

fn summarize(active: &[(i64, String)]) -> SyncSummary {
    SyncSummary {
        spammer_count: active
            .iter()
            .map(|(id, _)| id)
            .collect::<HashSet<_>>()
            .len(),
        source_decision_count: active.len(),
    }
}

async fn replace_postgres_snapshot(
    pg: &PgPool,
    active_decisions: &[(i64, String)],
) -> anyhow::Result<()> {
    let current = sqlx::query(
        "select telegram_user_id, source_instance_id from shared_spam_reputation
         order by telegram_user_id, source_instance_id",
    )
    .fetch_all(pg)
    .await?
    .into_iter()
    .map(|row| (row.get("telegram_user_id"), row.get("source_instance_id")))
    .collect::<Vec<(i64, String)>>();
    if current == active_decisions {
        return Ok(());
    }

    let mut tx = pg.begin().await?;
    sqlx::query("delete from shared_spam_reputation")
        .execute(&mut *tx)
        .await?;

    if !active_decisions.is_empty() {
        let mut query = QueryBuilder::new(
            "insert into shared_spam_reputation
                (telegram_user_id, source_instance_id, synced_at) ",
        );
        query.push_values(
            active_decisions,
            |mut row, (telegram_user_id, instance_id)| {
                row.push_bind(telegram_user_id)
                    .push_bind(instance_id)
                    .push("now()");
            },
        );
        query.build().execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

use crate::features::jobs::worker::{WorkerId, WorkerSupervisor, run_fixed_delay_worker};

pub fn reputation_chat_ids(config: &crate::config::Config) -> Vec<i64> {
    config
        .community
        .chats
        .values()
        .map(|chat| chat.id)
        .collect()
}

// The shared worker loop and the union reconciliation are identical for
// both engines. Runtime admission remains the responsibility of the owner
// that supplies the already bound instance repository.
#[cfg(feature = "turso-ops")]
pub(crate) mod native;

enum SyncBackend {
    Postgres {
        pool: PgPool,
        instance_id: String,
        chat_ids: Vec<i64>,
    },
    #[cfg(feature = "turso-ops")]
    Native(std::sync::Arc<native::NativeReputationSnapshot>),
}

impl SyncBackend {
    async fn synchronize(&self, store: &SpamReputationStore) -> anyhow::Result<SyncSummary> {
        match self {
            Self::Postgres {
                pool,
                instance_id,
                chat_ids,
            } => {
                store
                    .synchronize_instance(pool, instance_id, chat_ids)
                    .await
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.synchronize(store).await,
        }
    }
}

pub fn spawn_sync_worker(
    supervisor: &mut WorkerSupervisor,
    store: Option<std::sync::Arc<SpamReputationStore>>,
    pool: sqlx::PgPool,
    config: std::sync::Arc<crate::config::Config>,
) {
    let Some(store) = store else {
        return;
    };
    spawn_sync_worker_with_backend(
        supervisor,
        store,
        SyncBackend::Postgres {
            pool,
            chat_ids: reputation_chat_ids(&config),
            instance_id: config.community.instance.id.clone(),
        },
    );
}

// No process backend is selected here. The future full runtime owner must
// independently qualify its database and config before binding this worker.
#[cfg(feature = "turso-ops")]
#[allow(dead_code)] // Not registered by app::run until native owner qualification.
pub(crate) fn spawn_native_sync_worker(
    supervisor: &mut WorkerSupervisor,
    store: std::sync::Arc<SpamReputationStore>,
    repo: std::sync::Arc<native::NativeReputationSnapshot>,
) {
    spawn_sync_worker_with_backend(supervisor, store, SyncBackend::Native(repo));
}

fn spawn_sync_worker_with_backend(
    supervisor: &mut WorkerSupervisor,
    store: std::sync::Arc<SpamReputationStore>,
    backend: SyncBackend,
) {
    supervisor.spawn(WorkerId::SpamReputationSync, move |shutdown| async move {
        run_fixed_delay_worker(
            WorkerId::SpamReputationSync,
            shutdown,
            std::time::Duration::from_secs(30),
            || async {
                match backend.synchronize(&store).await {
                    Ok(summary) => {
                        tracing::debug!(
                            spammer_count = summary.spammer_count,
                            source_decision_count = summary.source_decision_count,
                            "shared spam reputation synchronized"
                        );
                        None
                    }
                    Err(_) => Some("synchronization_failed"),
                }
            },
        )
        .await;
    });
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::SpamReputationStore;

    #[tokio::test]
    async fn unions_sources_and_retracts_only_the_source_that_changed() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("shared.sqlite");
        let main = SpamReputationStore::connect(&path).await.unwrap();
        let pvo = SpamReputationStore::connect(&path).await.unwrap();

        main.reconcile_instance_decisions("main", &[(42, true), (99, false)])
            .await
            .unwrap();
        pvo.reconcile_instance_decisions("pvo", &[(42, true)])
            .await
            .unwrap();
        main.reconcile_instance_decisions("main", &[(42, false), (99, false)])
            .await
            .unwrap();

        assert_eq!(
            main.active_decisions().await.unwrap(),
            vec![(42, "pvo".to_string())]
        );

        pvo.reconcile_instance_decisions("pvo", &[(42, false)])
            .await
            .unwrap();
        assert!(main.active_decisions().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn polling_without_changes_is_idempotent() {
        let directory = tempdir().unwrap();
        let store = SpamReputationStore::connect(directory.path().join("shared.sqlite"))
            .await
            .unwrap();

        for _ in 0..3 {
            store
                .reconcile_instance_decisions("main", &[(7, true)])
                .await
                .unwrap();
        }

        assert_eq!(
            store.active_decisions().await.unwrap(),
            vec![(7, "main".to_string())]
        );
    }

    #[tokio::test]
    async fn concurrent_instance_writers_keep_both_decision_sets() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("shared.sqlite");
        let nedonews = SpamReputationStore::connect(&path).await.unwrap();
        let pvo = SpamReputationStore::connect(&path).await.unwrap();

        let (first, second) = tokio::join!(
            nedonews.reconcile_instance_decisions("nedonews", &[(42, true), (43, true)]),
            pvo.reconcile_instance_decisions("pvo", &[(42, true), (44, true)])
        );
        first.unwrap();
        second.unwrap();

        let mut decisions = nedonews.active_decisions().await.unwrap();
        decisions.sort();
        assert_eq!(
            decisions,
            vec![
                (42, "nedonews".to_string()),
                (42, "pvo".to_string()),
                (43, "nedonews".to_string()),
                (44, "pvo".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn decisions_survive_store_restart() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("shared.sqlite");
        {
            let store = SpamReputationStore::connect(&path).await.unwrap();
            store
                .reconcile_instance_decisions("nedonews", &[(77, true)])
                .await
                .unwrap();
        }

        let restarted = SpamReputationStore::connect(&path).await.unwrap();
        assert_eq!(
            restarted.active_decisions().await.unwrap(),
            vec![(77, "nedonews".to_string())]
        );
    }
}

#[cfg(all(test, unix))]
mod operator_managed_tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    async fn set_mode(path: &Path, mode: u32) {
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn operator_permissions_preserve_shared_mode_and_private_remains_default() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shared.db");
        let p = SpamReputationStore::connect(&file).await.unwrap();
        p.pool.close().await;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        set_mode(dir.path(), 0o770).await;
        set_mode(&file, 0o660).await;
        let s = SpamReputationStore::connect_with_permissions(
            &file,
            SqliteFilePermissions::OperatorManaged,
        )
        .await
        .unwrap();
        sqlx::query("insert into spammer_decisions (instance_id, telegram_user_id, is_spammer) values ('fixture', 1, 1)")
            .execute(&s.pool).await.unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o660
        );
    }

    #[tokio::test]
    async fn managed_permissions_refuse_missing_world_access_and_symlink_paths() {
        let dir = tempfile::tempdir().unwrap();
        set_mode(dir.path(), 0o770).await;
        let file = dir.path().join("shared.db");
        let managed = SqliteFilePermissions::OperatorManaged;
        assert!(
            SpamReputationStore::connect_with_permissions(&file, managed)
                .await
                .is_err()
        );
        assert!(!file.exists());
        tokio::fs::write(&file, []).await.unwrap();
        set_mode(&file, 0o664).await;
        assert!(
            SpamReputationStore::connect_with_permissions(&file, managed)
                .await
                .is_err()
        );
        set_mode(&file, 0o660).await;
        set_mode(dir.path(), 0o775).await;
        assert!(
            SpamReputationStore::connect_with_permissions(&file, managed)
                .await
                .is_err()
        );
        set_mode(dir.path(), 0o770).await;
        let link = dir.path().join("linked.db");
        symlink(&file, &link).unwrap();
        assert!(
            SpamReputationStore::connect_with_permissions(&link, managed)
                .await
                .is_err()
        );
        let sidecar = dir.path().join("shared.db-wal");
        symlink(&file, &sidecar).unwrap();
        assert!(
            SpamReputationStore::connect_with_permissions(&file, managed)
                .await
                .is_err()
        );
        assert!(std::fs::symlink_metadata(sidecar).unwrap().is_symlink());
    }
}

#[cfg(all(test, feature = "turso-ops"))]
mod native_snapshot_tests;
