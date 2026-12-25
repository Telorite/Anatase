//! Sealed *synthetic fixture only* observation owner. No production/imported
//! witness, source mutation API, Deref, provider, startup or route. An exact
//! independently prepared schema fixture and frozen source closure are
//! required before the frozen owner can publish a private observation.
//! Separate fresh mutable synthetic composition below uses typed source writes,
//! not a relaxed frozen receipt or a production admission token.
#![cfg(test)]
use super::*;
use crate::features::url_feeds::FeedSnapshot;
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use tempfile::TempDir;

pub(in super::super) const FIXTURE_DB: &str = "shadow-materialization.db";
const LOCK_FILE: &str = "shadow-materialization.owner-lock";
const TABLES: &[&str] = &[
    "telegram_messages",
    "telegram_message_edits",
    "telegram_user_profiles",
    "telegram_username_aliases",
    "telegram_chat_users",
    "telegram_profile_refresh_intents",
    "post_comment_jobs",
    "telegram_message_url_evidence",
    "telegram_message_url_evidence_runs",
    "telegram_qr_scan_jobs",
    "telegram_message_embeddings_gemma2",
    "telegram_url_shadow_refresh_jobs",
    "telegram_linked_chat_cache",
    "spam_label_events",
    "telegram_url_shadow_observations",
    "telegram_poll_answers",
    "telegram_poll_inbox",
    "telegram_poll_option_events",
];
const MUTABLE_TABLES: &[&str] = &[
    "moderation_decision_jobs",
    "telegram_new_user_profile_audits",
    "telegram_risk_captcha_challenges",
];
const INDEXES: &[&str] = &[
    "telegram_linked_chat_cache_fresh_idx",
    "telegram_url_shadow_observations_recent_idx",
    "telegram_poll_inbox_expiry",
];

// Exact six AUTOINCREMENT source owners in the independently prepared
// synthetic catalogue. Match NativeProjectionPlan::engine_allocator_objects
// and the pinned engine sequence_backing_table_sql; no prefix wildcard.
const ALLOCATORS: &[&str] = &[
    "post_comment_jobs",
    "spam_label_events",
    "telegram_message_edits",
    "telegram_messages",
    "telegram_qr_scan_jobs",
    "telegram_url_shadow_refresh_jobs",
];
fn backing_name(table: &str) -> String {
    format!("__turso_internal_seq___turso_internal_autoincrement_{table}")
}
fn validate_engine_object(kind: &str, name: &str, table: &str, ddl: &str) -> anyhow::Result<()> {
    validate_engine_object_mode(kind, name, table, ddl, false)
}
fn validate_engine_object_mode(
    kind: &str,
    name: &str,
    table: &str,
    ddl: &str,
    mutable: bool,
) -> anyhow::Result<()> {
    let expected = if name == "sqlite_sequence" {
        "CREATE TABLE sqlite_sequence(name,seq)".to_owned()
    } else {
        ensure!(
            ALLOCATORS.iter().any(|source| backing_name(source) == name)
                || (mutable && name == backing_name("moderation_decision_jobs")),
            "unknown synthetic engine allocator backing table"
        );
        format!(
            "CREATE TABLE \"{name}\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)"
        )
    };
    ensure!(
        kind == "table"
            && table == name
            && crate::db::turso_native::norm_ddl(ddl)
                == crate::db::turso_native::norm_ddl(&expected),
        "incompatible synthetic engine allocator backing shape"
    );
    Ok(())
}
#[test]
fn shadow_fixture_allocator_contract_rejects_unknown_backing_shape() {
    for &source in ALLOCATORS {
        let name = backing_name(source);
        let ddl = format!(
            "CREATE TABLE \"{name}\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)"
        );
        validate_engine_object("table", &name, &name, &ddl).unwrap();
        assert!(
            validate_engine_object(
                "table",
                &name,
                &name,
                &ddl.replace("cycle INTEGER", "cycle TEXT")
            )
            .is_err()
        );
        assert!(validate_engine_object("index", &name, &name, &ddl).is_err());
    }
    let name = backing_name("unknown_fixture");
    let ddl = format!(
        "CREATE TABLE \"{name}\"(value INTEGER PRIMARY KEY,is_called INTEGER,start INTEGER,inc INTEGER,min INTEGER,max INTEGER,cycle INTEGER)"
    );
    assert!(validate_engine_object("table", &name, &name, &ddl).is_err());
    assert!(
        validate_engine_object(
            "table",
            "sqlite_sequence",
            "sqlite_sequence",
            "CREATE TABLE sqlite_sequence(name,seq)"
        )
        .is_ok()
    );
    assert!(
        validate_engine_object(
            "table",
            "sqlite_sequence",
            "sqlite_sequence",
            "CREATE TABLE sqlite_sequence(name,seq TEXT)"
        )
        .is_err()
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
}
fn identity(path: &Path) -> anyhow::Result<FileIdentity> {
    let meta = std::fs::symlink_metadata(path)?;
    ensure!(
        meta.is_file() && !meta.file_type().is_symlink(),
        "shadow fixture requires ordinary private file"
    );
    Ok(FileIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
    })
}
fn private_fixture_dir(temp: &TempDir) -> anyhow::Result<PathBuf> {
    let meta = std::fs::symlink_metadata(temp.path())?;
    ensure!(
        meta.is_dir() && !meta.file_type().is_symlink() && meta.mode() & 0o077 == 0,
        "shadow fixture requires private synthetic TempDir"
    );
    Ok(temp.path().canonicalize()?)
}
fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn config_signature(config: &Config, chat: i64) -> anyhow::Result<String> {
    let configured = config
        .chat_by_id(chat)
        .context("unconfigured shadow fixture chat")?;
    ensure!(
        config.chat_allows(chat, |c| c.ingest && c.moderation)
            && config.community.moderation.qr_evidence_enabled,
        "shadow fixture requires exact configured QR scope"
    );
    validate_shadow_instance(&config.community.instance.id)?;
    let mut routes = config
        .first_comment_route_for_chat(chat)
        .map(|r| r.source_channel_id)
        .collect::<Vec<_>>();
    routes.sort_unstable();
    Ok(lower_hex(&Sha256::digest(serde_json::to_vec(&(
        "synthetic-shadow-config-v1",
        chat,
        configured.key,
        &config.community.instance.id,
        routes,
        config.community.moderation.qr_evidence_enabled,
        config.new_user_audit_enabled,
    ))?)))
}
fn text_path(path: &Path) -> anyhow::Result<&str> {
    path.to_str().context("unsupported shadow fixture path")
}
async fn readonly(path: &Path) -> anyhow::Result<turso::Database> {
    turso::Builder::new_local(text_path(path)?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await
        .map_err(Into::into)
}
async fn catalog_signature(conn: &Connection) -> anyhow::Result<String> {
    catalog_signature_mode(conn, false).await
}
async fn catalog_signature_mode(conn: &Connection, mutable: bool) -> anyhow::Result<String> {
    let mut rows=conn.query("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' OR name='sqlite_sequence' ORDER BY type,name",()).await?;
    let mut observed = Vec::new();
    let mut objects = std::collections::BTreeSet::new();
    while let Some(row) = rows.next().await? {
        let kind = row.get::<String>(0)?;
        let name = row.get::<String>(1)?;
        let table = row.get::<String>(2)?;
        let ddl = row.get::<String>(3)?;
        if name == "sqlite_sequence" || name.starts_with("__turso_internal_seq_") {
            validate_engine_object_mode(&kind, &name, &table, &ddl, mutable)?;
        }
        ensure!(
            objects.insert((kind.clone(), name.clone())),
            "duplicate synthetic shadow schema object"
        );
        observed.push((kind, name, table, crate::db::turso_native::norm_ddl(&ddl)));
    }
    let mut expected = TABLES
        .iter()
        .map(|name| ("table".to_owned(), (*name).to_owned()))
        .chain(
            INDEXES
                .iter()
                .map(|name| ("index".to_owned(), (*name).to_owned())),
        )
        .chain(
            ALLOCATORS
                .iter()
                .map(|name| ("table".to_owned(), backing_name(name))),
        )
        .chain(std::iter::once((
            "table".to_owned(),
            "sqlite_sequence".to_owned(),
        )))
        .collect::<std::collections::BTreeSet<_>>();
    if mutable {
        expected.extend(
            MUTABLE_TABLES
                .iter()
                .map(|name| ("table".to_owned(), (*name).to_owned())),
        );
        expected.insert(("table".to_owned(), backing_name("moderation_decision_jobs")));
    }
    ensure!(
        objects == expected,
        "unexpected synthetic shadow schema closure: missing={:?}, extra={:?}",
        expected.difference(&objects).collect::<Vec<_>>(),
        objects.difference(&expected).collect::<Vec<_>>()
    );
    Ok(lower_hex(&Sha256::digest(serde_json::to_vec(&observed)?)))
}
fn hash_cell(hash: &mut Sha256, value: Value) {
    let (tag, bytes): (u8, Vec<u8>) = match value {
        Value::Null => (0, vec![]),
        Value::Integer(v) => (1, v.to_le_bytes().to_vec()),
        Value::Real(v) => (2, v.to_bits().to_le_bytes().to_vec()),
        Value::Text(v) => (3, v.into_bytes()),
        Value::Blob(v) => (4, v),
    };
    hash.update([tag]);
    hash.update((bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}
/// Typed bag signature, including duplicate rows and allocator state. Only
/// fixed synthetic source table names are interpolated. No row contents are
/// logged or returned, and no real imported receipt is synthesized.
async fn frozen_source_signature(conn: &Connection) -> anyhow::Result<String> {
    let mut hash = Sha256::new();
    let mut frozen = TABLES
        .iter()
        .filter(|&&name| {
            name != "telegram_url_shadow_refresh_jobs" && name != "telegram_url_shadow_observations"
        })
        .map(|name| (*name).to_owned())
        .collect::<Vec<_>>();
    frozen.extend(ALLOCATORS.iter().map(|name| backing_name(name)));
    frozen.push("sqlite_sequence".into());
    for table in frozen {
        hash.update(table.as_bytes());
        hash.update([0]);
        let mut rows = conn
            .query(&format!("SELECT * FROM \"{table}\""), ())
            .await?;
        let mut bag = Vec::new();
        while let Some(row) = rows.next().await? {
            let mut item = Sha256::new();
            let width = row.column_count();
            item.update((width as u64).to_le_bytes());
            for i in 0..width {
                hash_cell(&mut item, row.get_value(i)?);
            }
            bag.push(item.finalize().to_vec());
        }
        bag.sort();
        hash.update((bag.len() as u64).to_le_bytes());
        for item in bag {
            hash.update(item);
        }
    }
    Ok(lower_hex(&hash.finalize()))
}
async fn queue_keys(conn: &Connection, instance: &str, chat: i64) -> anyhow::Result<String> {
    let mut rows=conn.query("SELECT id,instance_id,chat_id,telegram_user_id,evidence_revision FROM telegram_url_shadow_refresh_jobs ORDER BY id",()).await?;
    let mut values = Vec::new();
    while let Some(row) = rows.next().await? {
        let value = (
            row.get::<i64>(0)?,
            row.get::<String>(1)?,
            row.get::<i64>(2)?,
            row.get::<i64>(3)?,
            row.get::<String>(4)?,
        );
        ensure!(
            value.1 == instance && value.2 == chat,
            "foreign queue row in sealed shadow fixture"
        );
        validate_shadow_identity(value.0, value.3, &value.4, 0, 0)?;
        values.push(value);
    }
    ensure!(
        !values.is_empty(),
        "empty synthetic shadow queue cannot qualify materialization"
    );
    Ok(lower_hex(&Sha256::digest(serde_json::to_vec(&values)?)))
}
async fn count(conn: &Connection, table: &str) -> anyhow::Result<i64> {
    ensure!(
        TABLES.contains(&table) || MUTABLE_TABLES.contains(&table),
        "not a fixed fixture table"
    );
    let mut rows = conn
        .query(&format!("SELECT count(*) FROM {table}"), ())
        .await?;
    let n = rows
        .next()
        .await?
        .context("missing fixture count")?
        .get::<i64>(0)?;
    ensure!(rows.next().await?.is_none(), "duplicate fixture count");
    Ok(n)
}

async fn verify_floors(
    conn: &Connection,
    floors: [i64; 4],
    exact_empty_reference: bool,
) -> anyhow::Result<()> {
    for (table, floor) in [
        "telegram_messages",
        "telegram_message_edits",
        "telegram_qr_scan_jobs",
        "telegram_url_shadow_refresh_jobs",
    ]
    .into_iter()
    .zip(floors)
    {
        ensure!(floor >= 0, "invalid synthetic source floor");
        let mut rows = conn
            .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
            .await?;
        let installed = match rows.next().await? {
            Some(row) => row.get::<i64>(0)?,
            None => 0,
        };
        ensure!(
            rows.next().await?.is_none()
                && if exact_empty_reference {
                    installed == floor
                } else {
                    installed >= floor
                },
            "synthetic shadow source floor mismatch"
        );
    }
    Ok(())
}

/// Private capability created only from two separate, closed, fresh test
/// fixtures. Its schema expectation comes from the independently prepared
/// empty reference; source/queue-key pins come from actual typed fixture
/// writes. It is not a storage migration receipt or runtime admission.
#[derive(Clone)]
pub(in super::super) struct SyntheticShadowReceipt {
    path: PathBuf,
    file: FileIdentity,
    lock_path: PathBuf,
    lock_file: FileIdentity,
    chat: i64,
    instance: String,
    config: String,
    schema: String,
    source: String,
    queue: String,
    floors: [i64; 4],
    feed: Option<FeedSnapshot>,
}
impl SyntheticShadowReceipt {
    pub(in super::super) async fn seal(
        candidate: &TempDir,
        reference: &TempDir,
        config: &Config,
        chat: i64,
        floors: [i64; 4],
        feed: Option<FeedSnapshot>,
    ) -> anyhow::Result<Self> {
        let directory = private_fixture_dir(candidate)?;
        let ref_dir = private_fixture_dir(reference)?;
        ensure!(
            directory != ref_dir,
            "independent shadow schema fixture required"
        );
        let path = directory.join(FIXTURE_DB);
        let reference = ref_dir.join(FIXTURE_DB);
        let file = identity(&path)?;
        ensure!(
            file != identity(&reference)?,
            "independent shadow fixture inode required"
        );
        let expected = readonly(&reference).await?;
        let expected = expected.connect()?;
        for &table in TABLES {
            ensure!(
                count(&expected, table).await? == 0,
                "nonempty independent shadow schema fixture"
            );
        }
        verify_floors(&expected, floors, true).await?;
        let schema = catalog_signature(&expected).await?;
        drop(expected);
        let db = readonly(&path).await?;
        let conn = db.connect()?;
        ensure!(
            catalog_signature(&conn).await? == schema,
            "candidate differs from independent synthetic schema"
        );
        ensure!(
            count(&conn, "telegram_url_shadow_observations").await? == 0,
            "fresh shadow fixture already contains observations"
        );
        let source = frozen_source_signature(&conn).await?;
        let instance = config.community.instance.id.clone();
        let queue = queue_keys(&conn, &instance, chat).await?;
        validate_shadow_queue_scope(&conn, &instance, chat).await?;
        let config = config_signature(config, chat)?;
        // Verify candidate floors against the independently prepared
        // reference, not a guessed value from retained source rows.
        verify_floors(&conn, floors, false).await?;
        drop(conn);
        drop(db);
        let lock_path = directory.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&lock_path)?;
        lock.sync_all()?;
        drop(lock);
        let lock_file = identity(&lock_path)?;
        File::open(&directory)?.sync_all()?;
        Ok(Self {
            path,
            file,
            lock_path,
            lock_file,
            chat,
            instance,
            config,
            schema,
            source,
            queue,
            floors,
            feed,
        })
    }
    async fn verify(&self, conn: &Connection) -> anyhow::Result<()> {
        ensure!(
            identity(&self.path)? == self.file && identity(&self.lock_path)? == self.lock_file,
            "shadow fixture receipt file identity mismatch"
        );
        ensure!(
            catalog_signature(conn).await? == self.schema,
            "shadow fixture receipt schema mismatch"
        );
        ensure!(
            frozen_source_signature(conn).await? == self.source,
            "shadow fixture frozen source changed"
        );
        ensure!(
            queue_keys(conn, &self.instance, self.chat).await? == self.queue,
            "shadow fixture immutable queue keys changed"
        );
        verify_floors(conn, self.floors, false).await?;
        validate_shadow_queue_scope(conn, &self.instance, self.chat).await?;
        let mut rows=conn.query("SELECT 1 FROM telegram_url_shadow_observations obs WHERE obs.chat_id<>?1 OR NOT EXISTS(SELECT 1 FROM telegram_url_shadow_refresh_jobs job WHERE job.chat_id=obs.chat_id AND job.telegram_user_id=obs.telegram_user_id AND job.instance_id=?2 AND job.status='completed') LIMIT 1",(self.chat,self.instance.as_str())).await?;
        ensure!(
            rows.next().await?.is_none(),
            "observation without scoped completed queue source"
        );
        drop(rows);
        let mut missing=conn.query("SELECT 1 FROM telegram_url_shadow_refresh_jobs job WHERE job.status='completed' AND NOT EXISTS(SELECT 1 FROM telegram_url_shadow_observations obs WHERE obs.chat_id=job.chat_id AND obs.telegram_user_id=job.telegram_user_id) LIMIT 1",()).await?;
        ensure!(
            missing.next().await?.is_none(),
            "completed synthetic queue without observation"
        );
        drop(missing);
        let mut rows=conn.query("SELECT source_fingerprint,observed_at,shadow_score,evidence FROM telegram_url_shadow_observations",()).await?;
        while let Some(row) = rows.next().await? {
            let fingerprint = row.get::<String>(0)?;
            ensure!(
                fingerprint.len() == 64 && fingerprint.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid synthetic observation fingerprint"
            );
            parse_time(&row.get::<String>(1)?)?;
            i16::try_from(row.get::<i64>(2)?)?;
            let value: serde_json::Value = serde_json::from_str(&row.get::<String>(3)?)?;
            ensure!(
                value.as_object().is_some_and(|o| o.len() == 2
                    && o.get("relationships")
                        .is_some_and(serde_json::Value::is_object)
                    && o.get("analysis").is_some_and(serde_json::Value::is_object)),
                "invalid synthetic observation evidence shape"
            );
        }
        Ok(())
    }
    /// Explicit negative test receipt; never accepted as a real proof.
    pub(in super::super) fn wrong_schema_for_test(&self) -> Self {
        let mut bad = self.clone();
        bad.schema = "0".repeat(64);
        bad
    }
}

/// No Deref or raw source mutation; the actual repository is privately owned
/// and exists only under the test-specific layout mode and stable lock.
pub(in super::super) struct ShadowMaterializationOwner<'a> {
    repo: TursoArchiveRepository,
    receipt: &'a SyntheticShadowReceipt,
    config: Config,
    _lock: File,
}
#[derive(Debug, PartialEq, Eq)]
pub(in super::super) struct FixtureObservation {
    pub(in super::super) fingerprint: String,
    pub(in super::super) observed_at: String,
    pub(in super::super) score: i16,
    pub(in super::super) evidence: serde_json::Value,
}
impl<'a> ShadowMaterializationOwner<'a> {
    pub(in super::super) async fn open(
        receipt: &'a SyntheticShadowReceipt,
        config: &Config,
    ) -> anyhow::Result<Self> {
        ensure!(
            config_signature(config, receipt.chat)? == receipt.config,
            "shadow fixture configured scope mismatch"
        );
        ensure!(
            identity(&receipt.lock_path)? == receipt.lock_file,
            "shadow fixture lock identity mismatch"
        );
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&receipt.lock_path)?;
        lock.try_lock()
            .context("shadow fixture already has owner")?;
        let meta = lock.metadata()?;
        ensure!(
            meta.dev() == receipt.lock_file.dev && meta.ino() == receipt.lock_file.ino,
            "shadow fixture lock replaced"
        );
        // Refuse bad receipt/schema/source before a writable builder opens.
        let db = readonly(&receipt.path).await?;
        let conn = db.connect()?;
        receipt.verify(&conn).await?;
        drop(conn);
        drop(db);
        let db = turso::Builder::new_local(text_path(&receipt.path)?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let [message_floor, edit_floor, qr_floor, shadow_floor] = receipt.floors;
        let repo = TursoArchiveRepository::from_database_inner(
            db,
            receipt.chat,
            message_floor,
            edit_floor,
            Some(
                derived::DerivedRevisionEffects::with_shadow_observation_fixture(
                    qr_floor,
                    shadow_floor,
                ),
            ),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await?;
        receipt.verify(&repo.connect()?).await?;
        Ok(Self {
            repo,
            receipt,
            config: config.clone(),
            _lock: lock,
        })
    }
    pub(in super::super) async fn claim(&self) -> anyhow::Result<Option<UrlShadowRefreshJob>> {
        self.receipt.verify(&self.repo.connect()?).await?;
        self.repo
            .claim_url_shadow_refresh_job(&self.receipt.instance)
            .await
    }
    pub(in super::super) async fn fail(
        &self,
        job: &UrlShadowRefreshJob,
        error: &str,
    ) -> anyhow::Result<()> {
        self.receipt.verify(&self.repo.connect()?).await?;
        self.repo
            .fail_url_shadow_refresh_job(&self.receipt.instance, job, error)
            .await
    }
    pub(in super::super) async fn complete(
        &self,
        job: &UrlShadowRefreshJob,
        inject_rollback: bool,
    ) -> anyhow::Result<()> {
        validate_shadow_identity(
            job.id,
            job.telegram_user_id,
            &job.evidence_revision,
            job.attempts,
            job.lease_generation,
        )?;
        ensure!(
            job.instance_id == self.receipt.instance
                && job.chat_id == self.receipt.chat
                && (1..=MAX_URL_SHADOW_REFRESH_ATTEMPTS).contains(&job.attempts)
                && job.lease_generation > 0,
            "invalid shadow fixture lease token"
        );
        self.repo.require_qr_worker()?;
        let _guard = self.repo.gate.lock().await;
        let mut conn = self.repo.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.repo.require_layout(&tx).await?;
        self.receipt.verify(&tx).await?;
        require_current_shadow_lease_in_transaction(&tx, job).await?;
        let now = now_micros()?;
        materialize_link_shadow_in_transaction(
            &tx,
            &self.config,
            job.chat_id,
            job.telegram_user_id,
            self.receipt.feed.as_ref(),
            now,
        )
        .await?;
        if inject_rollback {
            tx.rollback().await?;
            anyhow::bail!("synthetic shadow rollback after observation upsert");
        }
        complete_shadow_lease_in_transaction(&tx, job, now).await?;
        self.receipt.verify(&tx).await?;
        tx.commit().await?;
        Ok(())
    }
    pub(in super::super) async fn observation(
        &self,
        user: i64,
    ) -> anyhow::Result<Option<FixtureObservation>> {
        ensure!(user > 0, "invalid synthetic shadow subject");
        let _guard = self.repo.gate.lock().await;
        let conn = self.repo.connect()?;
        self.receipt.verify(&conn).await?;
        let mut rows=conn.query("SELECT source_fingerprint,observed_at,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=? AND telegram_user_id=?",(self.receipt.chat,user)).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let result = FixtureObservation {
            fingerprint: row.get(0)?,
            observed_at: row.get(1)?,
            score: i16::try_from(row.get::<i64>(2)?)?,
            evidence: serde_json::from_str(&row.get::<String>(3)?)?,
        };
        parse_time(&result.observed_at)?;
        ensure!(
            result.fingerprint.len() == 64
                && result.fingerprint.bytes().all(|b| b.is_ascii_hexdigit())
                && result.evidence.is_object()
                && rows.next().await?.is_none(),
            "invalid committed synthetic observation"
        );
        Ok(Some(result))
    }
    pub(in super::super) async fn queue_state(
        &self,
        job: &UrlShadowRefreshJob,
    ) -> anyhow::Result<(String, i32, i32, bool, String, Option<String>)> {
        ensure!(
            job.chat_id == self.receipt.chat && job.instance_id == self.receipt.instance,
            "foreign synthetic queue subject"
        );
        let _guard = self.repo.gate.lock().await;
        let conn = self.repo.connect()?;
        self.receipt.verify(&conn).await?;
        let mut rows=conn.query("SELECT status,attempts,lease_generation,lease_expires_at IS NOT NULL,retry_at,error_kind FROM telegram_url_shadow_refresh_jobs WHERE id=?1 AND chat_id=?2 AND instance_id=?3 AND telegram_user_id=?4 AND evidence_revision=?5",(job.id,job.chat_id,job.instance_id.as_str(),job.telegram_user_id,job.evidence_revision.as_str())).await?;
        let row = rows
            .next()
            .await?
            .context("missing synthetic queue subject")?;
        let result = (
            row.get(0)?,
            i32::try_from(row.get::<i64>(1)?)?,
            i32::try_from(row.get::<i64>(2)?)?,
            row.get::<i64>(3)? == 1,
            row.get(4)?,
            row.get(5)?,
        );
        ensure!(
            rows.next().await?.is_none(),
            "nonunique synthetic queue subject"
        );
        Ok(result)
    }
}

// A fresh synthetic mutable stage is not a frozen receipt or migration
// token. It owns a separately prepared empty catalogue and never opens a
// prepopulated archive. All source changes use the existing typed repository.
pub(in super::super) struct MutableShadowFixture {
    path: PathBuf,
    file: FileIdentity,
    lock_path: PathBuf,
    lock_file: FileIdentity,
    chat: i64,
    instance: String,
    config: String,
    schema: String,
    floors: [i64; 4],
    feed: Option<FeedSnapshot>,
}
impl MutableShadowFixture {
    pub(in super::super) async fn seal_empty(
        candidate: &TempDir,
        reference: &TempDir,
        config: &Config,
        chat: i64,
        floors: [i64; 4],
        feed: Option<FeedSnapshot>,
    ) -> anyhow::Result<Self> {
        let directory = private_fixture_dir(candidate)?;
        let reference = private_fixture_dir(reference)?.join(FIXTURE_DB);
        let path = directory.join(FIXTURE_DB);
        let file = identity(&path)?;
        ensure!(
            file != identity(&reference)?,
            "independent mutable shadow fixture required"
        );
        let mut schema = None;
        for path in [&reference, &path] {
            let db = readonly(path).await?;
            let conn = db.connect()?;
            for table in TABLES.iter().chain(MUTABLE_TABLES) {
                ensure!(
                    count(&conn, table).await? == 0,
                    "mutable shadow fixture must start empty"
                );
            }
            verify_floors(&conn, floors, true).await?;
            for table in [
                "post_comment_jobs",
                "spam_label_events",
                "moderation_decision_jobs",
            ] {
                let mut rows = conn
                    .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
                    .await?;
                if let Some(row) = rows.next().await? {
                    ensure!(
                        row.get::<i64>(0)? == 0 && rows.next().await?.is_none(),
                        "unexpected empty fixture allocator floor"
                    );
                }
            }
            ensure!(
                crate::features::decision_audit::repo::embedded::revocation::has_closure(&conn)
                    .await?,
                "missing mutable Decision complement"
            );
            let observed = catalog_signature_mode(&conn, true).await?;
            if let Some(expected) = &schema {
                ensure!(
                    &observed == expected,
                    "mutable shadow schema differs from independent reference"
                );
            } else {
                schema = Some(observed);
            }
        }
        let lock_path = directory.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&lock_path)?;
        lock.sync_all()?;
        drop(lock);
        let lock_file = identity(&lock_path)?;
        File::open(&directory)?.sync_all()?;
        Ok(Self {
            path,
            file,
            lock_path,
            lock_file,
            chat,
            instance: config.community.instance.id.clone(),
            config: config_signature(config, chat)?,
            schema: schema.context("missing independent mutable fixture schema")?,
            floors,
            feed,
        })
    }
    async fn verify(&self, conn: &Connection) -> anyhow::Result<()> {
        ensure!(
            identity(&self.path)? == self.file && identity(&self.lock_path)? == self.lock_file,
            "mutable shadow file identity mismatch"
        );
        ensure!(
            catalog_signature_mode(conn, true).await? == self.schema,
            "mutable shadow schema changed"
        );
        verify_floors(conn, self.floors, false).await?;
        ensure!(
            crate::features::decision_audit::repo::embedded::revocation::has_closure(conn).await?,
            "missing mutable Decision complement"
        );
        validate_shadow_queue_scope(conn, &self.instance, self.chat).await?;
        let mut rows=conn.query("SELECT 1 FROM telegram_url_shadow_refresh_jobs WHERE chat_id<>?1 OR instance_id<>?2 UNION ALL SELECT 1 FROM telegram_url_shadow_observations WHERE chat_id<>?1 LIMIT 1",(self.chat,self.instance.as_str())).await?;
        ensure!(rows.next().await?.is_none(), "foreign mutable shadow scope");
        Ok(())
    }
}

pub(in super::super) struct MutableShadowOwner<'a> {
    repo: TursoArchiveRepository,
    fixture: &'a MutableShadowFixture,
    config: Config,
    // Serializes the two committed PG-equivalent edit/direct-refresh stages;
    // actual storage still uses the repository's own writer gate.
    operations: tokio::sync::Mutex<()>,
    _lock: File,
}
impl<'a> MutableShadowOwner<'a> {
    pub(in super::super) async fn open(
        fixture: &'a MutableShadowFixture,
        config: &Config,
    ) -> anyhow::Result<Self> {
        ensure!(
            config_signature(config, fixture.chat)? == fixture.config,
            "mutable shadow config mismatch"
        );
        ensure!(
            identity(&fixture.lock_path)? == fixture.lock_file,
            "mutable shadow lock mismatch"
        );
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fixture.lock_path)?;
        lock.try_lock()
            .context("mutable shadow fixture already owned")?;
        let meta = lock.metadata()?;
        ensure!(
            meta.dev() == fixture.lock_file.dev && meta.ino() == fixture.lock_file.ino,
            "mutable shadow lock replaced"
        );
        let db = readonly(&fixture.path).await?;
        let conn = db.connect()?;
        fixture.verify(&conn).await?;
        drop(conn);
        drop(db);
        let db = turso::Builder::new_local(text_path(&fixture.path)?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let [message, edit, qr, shadow] = fixture.floors;
        // Existing exact synthetic-only mode; no new archive guard or
        // production selector. This wrapper additionally requires complete
        // Decision closure and independent empty initial schema.
        let repo = TursoArchiveRepository::from_database_inner(
            db,
            fixture.chat,
            message,
            edit,
            Some(derived::DerivedRevisionEffects::with_shadow_observation_fixture(qr, shadow)),
            None,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await?;
        fixture.verify(&repo.connect()?).await?;
        Ok(Self {
            repo,
            fixture,
            config: config.clone(),
            operations: tokio::sync::Mutex::new(()),
            _lock: lock,
        })
    }
    pub(in super::super) async fn persist(
        &self,
        msg: &Message,
        rollback_refresh: bool,
    ) -> anyhow::Result<(crate::db::telegram::MessagePersistenceOutcome, bool)> {
        let _operation = self.operations.lock().await;
        self.fixture.verify(&self.repo.connect()?).await?;
        let saved = self.repo.persist_incoming(msg, &self.config, None).await?;
        let mut refreshed = false;
        if saved.applied
            && msg.edit_date().is_some()
            && self.config.chat_allows(self.fixture.chat, |c| c.moderation)
        {
            if let Some(author) = msg.from.as_ref().filter(|u| !u.is_bot) {
                let user = i64::try_from(author.id.0)?;
                // Archive has already committed. Refresh error cannot roll
                // it back or acknowledge a QR wakeup.
                let result = self.direct_refresh(user, rollback_refresh).await;
                if rollback_refresh {
                    ensure!(
                        result
                            .as_ref()
                            .is_err_and(|e| e.to_string() == "synthetic direct refresh rollback"),
                        "direct refresh did not reach injected rollback"
                    );
                }
                refreshed = result.is_ok();
            }
        }
        Ok((saved, refreshed))
    }
    async fn direct_refresh(&self, user: i64, rollback: bool) -> anyhow::Result<()> {
        ensure!(user > 0, "invalid mutable shadow subject");
        let _guard = self.repo.gate.lock().await;
        let mut conn = self.repo.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.repo.require_layout(&tx).await?;
        self.fixture.verify(&tx).await?;
        materialize_link_shadow_in_transaction(
            &tx,
            &self.config,
            self.fixture.chat,
            user,
            self.fixture.feed.as_ref(),
            now_micros()?,
        )
        .await?;
        if rollback {
            tx.rollback().await?;
            anyhow::bail!("synthetic direct refresh rollback");
        }
        self.fixture.verify(&tx).await?;
        tx.commit().await?;
        Ok(())
    }
    pub(in super::super) async fn claim_qr(&self) -> anyhow::Result<Option<QrScanJob>> {
        let _operation = self.operations.lock().await;
        self.fixture.verify(&self.repo.connect()?).await?;
        self.repo.claim_qr_scan_job().await
    }
    pub(in super::super) async fn complete_qr(
        &self,
        job: &QrScanJob,
        urls: &[QrUrlEvidence],
    ) -> anyhow::Result<Option<usize>> {
        let _operation = self.operations.lock().await;
        self.fixture.verify(&self.repo.connect()?).await?;
        self.repo
            .complete_qr_scan_job(&self.fixture.instance, job, urls)
            .await
    }
    pub(in super::super) async fn claim(&self) -> anyhow::Result<Option<UrlShadowRefreshJob>> {
        let _operation = self.operations.lock().await;
        self.fixture.verify(&self.repo.connect()?).await?;
        self.repo
            .claim_url_shadow_refresh_job(&self.fixture.instance)
            .await
    }
    pub(in super::super) async fn complete(
        &self,
        job: &UrlShadowRefreshJob,
        rollback: bool,
    ) -> anyhow::Result<()> {
        let _operation = self.operations.lock().await;
        validate_shadow_identity(
            job.id,
            job.telegram_user_id,
            &job.evidence_revision,
            job.attempts,
            job.lease_generation,
        )?;
        ensure!(
            job.instance_id == self.fixture.instance
                && job.chat_id == self.fixture.chat
                && (1..=MAX_URL_SHADOW_REFRESH_ATTEMPTS).contains(&job.attempts)
                && job.lease_generation > 0,
            "invalid mutable shadow lease token"
        );
        self.repo.require_qr_worker()?;
        let _guard = self.repo.gate.lock().await;
        let mut conn = self.repo.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.repo.require_layout(&tx).await?;
        self.fixture.verify(&tx).await?;
        require_current_shadow_lease_in_transaction(&tx, job).await?;
        let now = now_micros()?;
        materialize_link_shadow_in_transaction(
            &tx,
            &self.config,
            job.chat_id,
            job.telegram_user_id,
            self.fixture.feed.as_ref(),
            now,
        )
        .await?;
        if rollback {
            tx.rollback().await?;
            anyhow::bail!("synthetic claimed refresh rollback");
        }
        complete_shadow_lease_in_transaction(&tx, job, now).await?;
        self.fixture.verify(&tx).await?;
        tx.commit().await?;
        Ok(())
    }
    pub(in super::super) async fn observation(
        &self,
        user: i64,
    ) -> anyhow::Result<Option<FixtureObservation>> {
        let _operation = self.operations.lock().await;
        let _guard = self.repo.gate.lock().await;
        let conn = self.repo.connect()?;
        self.fixture.verify(&conn).await?;
        let mut rows=conn.query("SELECT source_fingerprint,observed_at,shadow_score,evidence FROM telegram_url_shadow_observations WHERE chat_id=? AND telegram_user_id=?",(self.fixture.chat,user)).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let result = FixtureObservation {
            fingerprint: row.get(0)?,
            observed_at: row.get(1)?,
            score: i16::try_from(row.get::<i64>(2)?)?,
            evidence: serde_json::from_str(&row.get::<String>(3)?)?,
        };
        ensure!(
            rows.next().await?.is_none(),
            "duplicate mutable shadow observation"
        );
        Ok(Some(result))
    }
}
