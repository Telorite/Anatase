//! Explicit post-import staged transaction-linked native search revision.
//! No default activation, migration schema edit, or public reader hook.
//! Exact WAL/MVCC mechanism passed synthetic qualification; actual writer
//! coverage is separately staged. Full comparison remains available.
use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "turso-origin-audit"))]
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use turso::{Connection, Database};

const TABLE: &str = "_anatase_native_search_revision_v1";
const PREFIX: &str = "_anatase_native_search_revision_v1";
const SOURCES: &[&str] = &[
    "telegram_messages",
    "telegram_user_profiles",
    "voice_transcription_jobs",
    "telegram_message_embeddings_gemma2",
];
#[cfg(any(test, feature = "turso-origin-audit"))]
const MAX: i64 = i64::MAX;

#[cfg(any(test, feature = "turso-origin-audit"))]
const CREATE: &str = "CREATE TABLE _anatase_native_search_revision_v1(singleton INTEGER PRIMARY KEY CHECK(singleton=1),epoch TEXT NOT NULL,snapshot_id TEXT NOT NULL,capture_seq INTEGER NOT NULL CHECK(typeof(capture_seq)='integer' AND capture_seq>=0),source_schema_sha256 TEXT NOT NULL,schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=-1),mode TEXT NOT NULL CHECK(mode IN ('wal','mvcc')),revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0))";

#[derive(Clone, Default)]
pub(super) enum SourceIdentity {
    #[default]
    Imported,
    #[cfg(all(test, feature = "turso-ops"))]
    AuditedProjection(crate::db::native_stage::AuditedProjectionProof),
    #[cfg(all(test, feature = "turso-ops"))]
    AuditedPersonal {
        proof: crate::db::native_stage::AuditedProjectionProof,
        activation: Box<crate::db::personal_words::Activation>,
    },
    /// Real full66 imported-source verification, distinct from partial
    /// audited fixture plans. This variant is cold/read-only until a real
    /// runtime owner with independent retained lock/cursor is qualified.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualFull66ReadOnly(crate::db::ActualFull66RevisionSource),
    /// A separately consumed, retained, synthetic-only actual owner. The
    /// owned controller keeps the exact rollout/control/staging locks and
    /// the only same-handle local database through the lifetime of the gate.
    /// This currently qualifies opening/checking the gate, not serving or
    /// polling, and has no ordinary app::run selector.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualFull66MockOwner {
        source: crate::db::ActualFull66RevisionSource,
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    },
    /// Repeated authored synthetic owner only. Its exact current checkpoint
    /// and in-flight phase are independently retained by the real controller.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualFull66V4Owner {
        source: crate::db::ActualFull66RevisionSource,
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    },
}

impl SourceIdentity {
    async fn verify_origin(
        &self,
        conn: &Connection,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<()> {
        match self {
            Self::Imported => identity(conn, snapshot, capture).await,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualFull66ReadOnly(source) => {
                ensure!(
                    source.matches_origin(snapshot, capture),
                    "actual full66 revision origin mismatch"
                );
                identity(conn, snapshot, capture).await
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualFull66MockOwner { source, admission } => {
                admission.revalidate()?;
                ensure!(
                    source.matches_origin(snapshot, capture),
                    "actual mock full66 revision origin mismatch"
                );
                identity(conn, snapshot, capture).await
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualFull66V4Owner { source, owner } => {
                owner.revalidate_inflight()?;
                ensure!(
                    source.matches_origin(snapshot, capture),
                    "actual v4 full66 revision origin mismatch"
                );
                identity(conn, snapshot, capture).await
            }
            #[cfg(all(test, feature = "turso-ops"))]
            Self::AuditedProjection(proof) | Self::AuditedPersonal { proof, .. } => {
                ensure!(
                    proof.matches(snapshot, capture),
                    "audited projection origin mismatch"
                );
                proof.verify_no_import_marker(conn).await
            }
        }
    }
    pub(super) async fn verify(
        &self,
        conn: &Connection,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<()> {
        self.verify_origin(conn, snapshot, capture).await?;
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let Self::ActualFull66ReadOnly(source) = self {
            source.verify_initialized_owner_on(conn).await?;
        }
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let Self::ActualFull66MockOwner { source, .. } = self {
            source.verify_mock_owner_on(conn).await?;
        }
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let Self::ActualFull66V4Owner { owner, .. } = self {
            owner.verify_expected_owner_on(conn).await?;
        }
        // Both readers and writers refuse after a raw source mutation which
        // advanced the personal epoch without a matching aggregate delta.
        #[cfg(all(test, feature = "turso-ops"))]
        if let Self::AuditedPersonal { activation, .. } = self {
            activation.require_current_epoch(conn).await?;
        }
        Ok(())
    }
    pub(super) fn receipt_sha256(&self) -> Option<&str> {
        match self {
            Self::Imported => None,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualFull66ReadOnly(_)
            | Self::ActualFull66MockOwner { .. }
            | Self::ActualFull66V4Owner { .. } => None,
            #[cfg(all(test, feature = "turso-ops"))]
            Self::AuditedProjection(proof) | Self::AuditedPersonal { proof, .. } => {
                Some(proof.receipt_sha256())
            }
        }
    }
    pub(super) fn matches_scope(&self, scope: i64) -> bool {
        #[cfg(not(any(test, all(feature = "turso-origin-audit", unix))))]
        let _ = scope;
        match self {
            Self::Imported => true,
            #[cfg(all(feature = "turso-origin-audit", unix))]
            Self::ActualFull66ReadOnly(source)
            | Self::ActualFull66MockOwner { source, .. }
            | Self::ActualFull66V4Owner { source, .. } => source.scope_chat() == scope,
            #[cfg(all(test, feature = "turso-ops"))]
            Self::AuditedProjection(proof) | Self::AuditedPersonal { proof, .. } => {
                proof.scope() == scope
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RevisionToken {
    epoch: String,
    snapshot_id: String,
    capture_seq: i64,
    source_schema_sha256: String,
    program_sha256: String,
    /// Separate audited partial projection provenance, never an import marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projection_receipt_sha256: Option<String>,
    schema_cookie: i64,
    mode: String,
    revision: i64,
}

impl RevisionToken {
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) fn same_epoch_at_or_after(&self, activation: &Self) -> bool {
        let mut expected = activation.clone();
        expected.revision = self.revision;
        self == &expected && self.revision >= activation.revision
    }

    /// Match the independent actual full66 origin, never a partial
    /// projection token. The exact initial token must additionally be
    /// independently pinned, including its source schema and environment.
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn matches_actual_full66_origin(
        &self,
        epoch: &str,
        snapshot: &str,
        capture: i64,
        program: &str,
    ) -> bool {
        self.epoch == epoch
            && self.snapshot_id == snapshot
            && self.capture_seq == capture
            && self.program_sha256 == program
            && valid_hex(epoch, 32)
            && valid_hex(snapshot, 64)
            && valid_hex(program, 64)
            && valid_hex(&self.source_schema_sha256, 64)
            && self.capture_seq >= 0
            && self.schema_cookie >= 0
            && self.mode == "wal"
            && self.projection_receipt_sha256.is_none()
            && self.revision >= 0
    }

    /// Same exact source/program/schema/epoch identity, nonregressing
    /// revision; the independent initial token includes cookie and mode.
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn preserves_exact_epoch(&self, prior: &Self) -> bool {
        let mut expected = prior.clone();
        expected.revision = self.revision;
        self == &expected && self.revision >= prior.revision
    }

    /// One source transaction may bump multiple triggers, but cannot
    /// change its reviewed lineage or leave the revision unchanged.
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn advances_exact_epoch(&self, prior: &Self) -> bool {
        self.preserves_exact_epoch(prior) && self.revision > prior.revision
    }

    /// Compute the exact expected successor for a single source-row
    /// mutation; caller must independently verify it against the retained
    /// actual held transaction. This is not a readback or owner capability.
    #[cfg(feature = "turso-origin-audit")]
    pub(crate) fn expected_single_source_advance(&self) -> anyhow::Result<Self> {
        let mut next = self.clone();
        next.revision = next
            .revision
            .checked_add(1)
            .context("source revision exhausted")?;
        Ok(next)
    }

    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) const fn revision(&self) -> i64 {
        self.revision
    }
}

#[derive(Debug, Clone)]
struct ProgramObject {
    name: String,
    kind: &'static str,
    table: String,
    #[cfg(any(test, feature = "turso-origin-audit"))]
    sql: String,
}

/// A central program deliberately invalidates on *all* rows in the four
/// source tables, including foreign/irrelevant/no-op updates. This is safe
/// overinvalidation; no individual writer can omit an explicit counter bump.
fn program() -> Vec<ProgramObject> {
    let mut objects = vec![ProgramObject {
        name: TABLE.into(),
        kind: "table",
        table: TABLE.into(),
        #[cfg(any(test, feature = "turso-origin-audit"))]
        sql: CREATE.into(),
    }];
    for table in SOURCES {
        for (_verb, suffix) in [("INSERT", "ins"), ("UPDATE", "upd"), ("DELETE", "del")] {
            let name = format!("{PREFIX}_{table}_{suffix}");
            // Checked singleton increment in the same source statement.
            // At overflow or missing row, rollback the whole transaction,
            // not merely a partial archive mutation.
            #[cfg(any(test, feature = "turso-origin-audit"))]
            let sql = format!(
                "CREATE TRIGGER {name} AFTER {_verb} ON {table} BEGIN SELECT RAISE(ROLLBACK,'native search revision unavailable') WHERE NOT EXISTS(SELECT 1 FROM {TABLE} WHERE singleton=1 AND typeof(revision)='integer' AND revision>=0 AND revision<{MAX}); UPDATE {TABLE} SET revision=revision+1 WHERE singleton=1; END"
            );
            objects.push(ProgramObject {
                name,
                kind: "trigger",
                table: (*table).into(),
                #[cfg(any(test, feature = "turso-origin-audit"))]
                sql,
            });
        }
    }
    // Guards prevent accidental metadata reset (including INSERT OR REPLACE)
    // and identity mutation. A direct +1 is harmless overinvalidation.
    // These are also transaction-local AFTER triggers, not runtime callbacks.
    for (_verb, suffix, _when) in [
        ("INSERT", "guard_insert", ""),
        ("DELETE", "guard_delete", ""),
        (
            "UPDATE",
            "guard_update",
            " WHEN NEW.singleton IS NOT OLD.singleton OR NEW.epoch IS NOT OLD.epoch OR NEW.snapshot_id IS NOT OLD.snapshot_id OR NEW.capture_seq IS NOT OLD.capture_seq OR NEW.source_schema_sha256 IS NOT OLD.source_schema_sha256 OR NEW.mode IS NOT OLD.mode OR NOT ((OLD.schema_cookie=-1 AND NEW.schema_cookie>=0 AND NEW.revision IS OLD.revision) OR (OLD.schema_cookie>=0 AND NEW.schema_cookie IS OLD.schema_cookie AND OLD.revision<9223372036854775807 AND NEW.revision IS OLD.revision+1))",
        ),
    ] {
        let name = format!("{PREFIX}_{suffix}");
        #[cfg(any(test, feature = "turso-origin-audit"))]
        let sql = format!(
            "CREATE TRIGGER {name} AFTER {_verb} ON {TABLE}{_when} BEGIN SELECT RAISE(ROLLBACK,'native search revision reset forbidden'); END"
        );
        objects.push(ProgramObject {
            name,
            kind: "trigger",
            table: TABLE.into(),
            #[cfg(any(test, feature = "turso-origin-audit"))]
            sql,
        });
    }
    objects
}

fn valid_hex(value: &str, length: usize) -> bool {
    value.len() == length && value.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn source_meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query(
            "SELECT value FROM _turso_migration_meta WHERE key=?1",
            (key,),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .context("missing imported source identity")?;
    let value = row.get::<String>(0)?;
    ensure!(
        rows.next().await?.is_none(),
        "duplicate imported source identity"
    );
    Ok(value)
}
async fn identity(conn: &Connection, snapshot: &str, capture: i64) -> anyhow::Result<()> {
    ensure!(
        valid_hex(snapshot, 64) && capture >= 0,
        "invalid expected import pin"
    );
    ensure!(
        source_meta(conn, "snapshot_id").await? == snapshot
            && source_meta(conn, "last_change_seq").await?.parse::<i64>()? == capture,
        "revision source import pin mismatch"
    );
    Ok(())
}
async fn journal_mode(conn: &Connection) -> anyhow::Result<String> {
    let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
    let mode = rows
        .next()
        .await?
        .context("missing native journal mode")?
        .get::<String>(0)?
        .to_ascii_lowercase();
    ensure!(
        matches!(mode.as_str(), "wal" | "mvcc"),
        "unqualified search revision journal mode"
    );
    Ok(mode)
}
async fn schema_cookie(conn: &Connection) -> anyhow::Result<i64> {
    let mut rows = conn.query("PRAGMA schema_version", ()).await?;
    let value = rows
        .next()
        .await?
        .context("missing schema cookie")?
        .get::<i64>(0)?;
    ensure!(value >= 0, "invalid schema cookie");
    Ok(value)
}
#[cfg(any(test, feature = "turso-origin-audit"))]
fn normalize_generated_sql(sql: &str) -> &str {
    // Only trim outer whitespace / one terminal optional statement delimiter.
    // Do not collapse literals, case or internal whitespace: any semantic
    // ambiguity must refuse qualification rather than accept tampered DDL.
    sql.trim()
        .strip_suffix(';')
        .unwrap_or(sql.trim())
        .trim_end()
}
#[cfg(any(test, feature = "turso-origin-audit"))]
async fn schema_object(conn: &Connection, name: &str) -> anyhow::Result<(String, String, String)> {
    let mut rows = conn
        .query(
            "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?1",
            (name,),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .context("required native schema object missing")?;
    let result = (row.get(0)?, row.get(1)?, row.get(2)?);
    ensure!(
        rows.next().await?.is_none(),
        "duplicate native schema object"
    );
    Ok(result)
}
#[cfg(any(test, feature = "turso-origin-audit"))]
async fn source_schema(conn: &Connection) -> anyhow::Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"anatase-native-search-projection-schema-v1");
    for table in SOURCES {
        let (kind, target, sql) = schema_object(conn, table).await?;
        ensure!(
            kind == "table" && target == *table,
            "native search source is not a table"
        );
        for value in [*table, normalize_generated_sql(&sql)] {
            hash.update(u64::try_from(value.len())?.to_le_bytes());
            hash.update(value.as_bytes());
        }
    }
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}
#[cfg(any(test, feature = "turso-origin-audit"))]
async fn reserved_names(conn: &Connection) -> anyhow::Result<BTreeSet<String>> {
    let mut rows=conn.query(
        "SELECT name FROM sqlite_schema WHERE substr(name,1,?1)=?2 OR (type='trigger' AND tbl_name=?2)",
        (i64::try_from(PREFIX.len())?,PREFIX),
    ).await?;
    let mut names = BTreeSet::new();
    while let Some(row) = rows.next().await? {
        ensure!(
            names.insert(row.get::<String>(0)?),
            "duplicate native revision definition"
        );
    }
    Ok(names)
}
/// The pinned Turso engine reconstructs CREATE TRIGGER SQL from its AST
/// (core/translate/trigger.rs::create_trigger_to_sql). Use that exact parser/
/// renderer to produce the trusted reference in an independent in-memory DB,
/// never infer expected SQL from the actual potentially drifted archive.
#[cfg(any(test, feature = "turso-origin-audit"))]
async fn canonical_program() -> anyhow::Result<Vec<ProgramObject>> {
    let reference = turso::Builder::new_local(":memory:").build().await?;
    let conn = reference.connect()?;
    for table in SOURCES {
        conn.execute(&format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY)"), ())
            .await?;
    }
    let mut objects = program();
    for object in &objects {
        conn.execute(&object.sql, ()).await?;
    }
    for object in &mut objects {
        let (kind, table, sql) = schema_object(&conn, &object.name).await?;
        ensure!(
            kind == object.kind && table == object.table,
            "reference engine reconstructed unexpected revision object"
        );
        object.sql = sql;
    }
    Ok(objects)
}

#[cfg(any(all(test, feature = "turso-ops"), feature = "turso-origin-audit"))]
pub(crate) async fn canonical_objects() -> anyhow::Result<crate::db::personal_words::Objects> {
    Ok(canonical_program()
        .await?
        .into_iter()
        .map(|obj| ((obj.kind.to_owned(), obj.name), (obj.table, obj.sql)))
        .collect())
}
#[cfg(any(all(test, feature = "turso-ops"), feature = "turso-origin-audit"))]
fn authored_trigger_names(
    objects: &crate::db::personal_words::Objects,
    table: &str,
) -> BTreeSet<String> {
    objects
        .iter()
        .filter(|((kind, _), (target, _))| kind == "trigger" && target == table)
        .map(|((_, name), _)| name.clone())
        .collect()
}

fn extra_source_trigger_names(source: &SourceIdentity, table: &str) -> BTreeSet<String> {
    #[cfg(all(test, feature = "turso-ops"))]
    if let SourceIdentity::AuditedPersonal { activation, .. } = source {
        return authored_trigger_names(activation.composed_objects(), table);
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    if let SourceIdentity::ActualFull66ReadOnly(actual)
    | SourceIdentity::ActualFull66MockOwner { source: actual, .. }
    | SourceIdentity::ActualFull66V4Owner { source: actual, .. } = source
    {
        return authored_trigger_names(actual.canonical_objects(), table);
    }
    let _ = (source, table);
    BTreeSet::new()
}

async fn require_program_triggers(
    conn: &Connection,
    tables: &[&str],
    source: &SourceIdentity,
) -> anyhow::Result<()> {
    require_program_triggers_with(conn, tables, |table| {
        extra_source_trigger_names(source, table)
    })
    .await
}

async fn require_program_triggers_with(
    conn: &Connection,
    tables: &[&str],
    authored_extra: impl Fn(&str) -> BTreeSet<String>,
) -> anyhow::Result<()> {
    let objects = program();
    for &table in tables {
        let mut expected = objects
            .iter()
            .filter(|o| o.kind == "trigger" && o.table == table)
            .map(|o| o.name.clone())
            .collect::<BTreeSet<_>>();
        expected.extend(authored_extra(table));
        let mut rows = conn
            .query(
                "SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1",
                (table,),
            )
            .await?;
        let mut actual = BTreeSet::new();
        while let Some(row) = rows.next().await? {
            ensure!(
                actual.insert(row.get::<String>(0)?),
                "duplicate native writer trigger"
            );
        }
        ensure!(
            actual == expected,
            "native writer trigger set differs for {table}"
        );
    }
    Ok(())
}

#[cfg(any(test, feature = "turso-origin-audit"))]
async fn verify_revision_program(
    conn: &Connection,
    authored_extra: impl Fn(&str) -> BTreeSet<String>,
) -> anyhow::Result<Sha256> {
    let objects = canonical_program().await?;
    require_program_triggers_with(conn, SOURCES, authored_extra).await?;
    let expected = objects
        .iter()
        .map(|obj| obj.name.clone())
        .collect::<BTreeSet<_>>();
    ensure!(
        reserved_names(conn).await? == expected,
        "missing or unexpected native revision schema/trigger"
    );
    let mut hash = Sha256::new();
    hash.update(b"anatase-native-search-revision-program-v1");
    for object in &objects {
        let (kind, table, sql) = schema_object(conn, &object.name).await?;
        ensure!(
            kind == object.kind
                && table == object.table
                && normalize_generated_sql(&sql) == normalize_generated_sql(&object.sql),
            "native revision trigger/schema definition differs for {}",
            object.name
        );
        // Provenance is the canonical expected DDL validated against actual,
        // not an expectation copied from an observed or tampered source.
        for value in [
            object.name.as_str(),
            object.kind,
            object.table.as_str(),
            normalize_generated_sql(&object.sql),
        ] {
            hash.update(u64::try_from(value.len())?.to_le_bytes());
            hash.update(value.as_bytes());
        }
    }
    Ok(hash)
}

#[cfg(any(test, feature = "turso-origin-audit"))]
async fn verify_program(conn: &Connection, source: &SourceIdentity) -> anyhow::Result<String> {
    #[allow(unused_mut)]
    let mut hash =
        verify_revision_program(conn, |table| extra_source_trigger_names(source, table)).await?;
    // Actual full66 preparation has already bound the independently
    // authored *full* canonical map. Its exact program digest is distinct
    // from old import/partial modes; the above common revision verifier
    // independently checks every revision object and expected triggers.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    if let SourceIdentity::ActualFull66ReadOnly(actual)
    | SourceIdentity::ActualFull66MockOwner { source: actual, .. }
    | SourceIdentity::ActualFull66V4Owner { source: actual, .. } = source
    {
        return Ok(actual.program_sha256().to_owned());
    }
    // Bind the combined generation to the distinct personal owner and
    // exact extra program. Leave the old single-program digest byte-stable.
    #[cfg(all(test, feature = "turso-ops"))]
    if let SourceIdentity::AuditedPersonal { activation, .. } = source {
        if activation.base_plan()?.rag.is_some() && activation.supports_reaction_totals() {
            hash.update(b"anatase-native-search-personal-composed-cursed-local-reactions-rag-v1");
        } else if activation.base_plan()?.rag.is_some() {
            hash.update(b"anatase-native-search-personal-composed-rag-activity-v1");
        } else if activation.supports_reaction_totals() {
            hash.update(b"anatase-native-search-personal-composed-v3-reaction-totals-v1");
        } else if activation.supports_activity_days() {
            hash.update(b"anatase-native-search-personal-composed-v2-activity-days-v1");
        } else {
            hash.update(b"anatase-native-search-personal-composed-v1");
        }
        hash.update(activation.composed_binding().as_bytes());
        hash.update(serde_json::to_vec(
            &activation.composed_objects().iter().collect::<Vec<_>>(),
        )?);
    }
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}
/// Verify the same exact revision program used by a reopened gate, against
/// independently generated actual full-overlay trigger expectations. The
/// caller still verifies the complete canonical overlay and actual program
/// digest. No RevisionToken/RevisionGate or owner capability is returned.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn verify_actual_initial_revision_program(
    conn: &turso::transaction::Transaction<'_>,
    canonical: &crate::db::personal_words::Objects,
) -> anyhow::Result<()> {
    verify_revision_program(conn, |table| authored_trigger_names(canonical, table)).await?;
    Ok(())
}

async fn read_revision_token(
    conn: &Connection,
    program_sha256: &str,
    projection_receipt_sha256: Option<&str>,
) -> anyhow::Result<RevisionToken> {
    let mut rows=conn.query(
        "SELECT singleton,epoch,snapshot_id,capture_seq,source_schema_sha256,schema_cookie,mode,revision FROM _anatase_native_search_revision_v1",
        ()
    ).await?;
    let row = rows
        .next()
        .await?
        .context("missing native revision singleton")?;
    ensure!(row.get::<i64>(0)? == 1, "invalid native revision singleton");
    let token = RevisionToken {
        epoch: row.get(1)?,
        snapshot_id: row.get(2)?,
        capture_seq: row.get(3)?,
        source_schema_sha256: row.get(4)?,
        program_sha256: program_sha256.into(),
        projection_receipt_sha256: projection_receipt_sha256.map(str::to_owned),
        schema_cookie: row.get(5)?,
        mode: row.get(6)?,
        revision: row.get(7)?,
    };
    ensure!(
        valid_hex(&token.epoch, 32)
            && valid_hex(&token.snapshot_id, 64)
            && valid_hex(&token.source_schema_sha256, 64)
            && valid_hex(&token.program_sha256, 64)
            && token.capture_seq >= 0
            && token.schema_cookie >= 0
            && token.revision >= 0
            && matches!(token.mode.as_str(), "wal" | "mvcc")
            && rows.next().await?.is_none(),
        "invalid native revision token"
    );
    Ok(token)
}
async fn verify_revision_environment(
    conn: &Connection,
    token: &RevisionToken,
) -> anyhow::Result<()> {
    ensure!(
        schema_cookie(conn).await? == token.schema_cookie,
        "native revision activation schema cookie differs"
    );
    ensure!(
        journal_mode(conn).await? == token.mode,
        "native revision journal mode changed"
    );
    Ok(())
}
async fn token_on(
    conn: &Connection,
    program_sha256: &str,
    source: &SourceIdentity,
) -> anyhow::Result<RevisionToken> {
    let token = read_revision_token(conn, program_sha256, source.receipt_sha256()).await?;
    source
        .verify(conn, &token.snapshot_id, token.capture_seq)
        .await?;
    verify_revision_environment(conn, &token).await?;
    Ok(token)
}

/// No existing import schema or data are rewritten. Activation is an explicit
/// quiescent, post-audit operation on the same runtime Database handle. It
/// refuses all pre-existing reserved objects; restart must use open/verify.
#[cfg(test)]
async fn install(
    native: &Database,
    snapshot: &str,
    capture: i64,
    initial_revision: i64, // test-only injection for overflow qualification
    source: SourceIdentity,
) -> anyhow::Result<RevisionGate> {
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ensure!(
        !matches!(
            &source,
            SourceIdentity::ActualFull66ReadOnly(_)
                | SourceIdentity::ActualFull66MockOwner { .. }
                | SourceIdentity::ActualFull66V4Owner { .. }
        ),
        "actual initialized source cannot install revision program"
    );
    ensure!(initial_revision >= 0, "invalid initial revision");
    let conn = native.connect()?;
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    let installed = async {
        source.verify(&conn, snapshot, capture).await?;
        prepare_revision(&conn, snapshot, capture, initial_revision).await?;
        seal_revision(&conn, &source).await?;
        anyhow::Ok(())
    }
    .await;
    let finish = conn
        .execute(
            if installed.is_ok() {
                "COMMIT"
            } else {
                "ROLLBACK"
            },
            (),
        )
        .await;
    installed?;
    finish?;
    RevisionGate::open_bound(native.clone(), snapshot, capture, source).await
}

#[cfg(test)]
async fn prepare_revision(
    conn: &Connection,
    snapshot: &str,
    capture: i64,
    initial_revision: i64,
) -> anyhow::Result<()> {
    // Preserve the old allocation point: UUID is minted only after the
    // same reserved-name/journal/source-schema checks in the shared kernel.
    prepare_revision_with_epoch(conn, snapshot, capture, initial_revision, || {
        uuid::Uuid::new_v4().simple().to_string()
    })
    .await
}
#[cfg(any(test, feature = "turso-origin-audit"))]
async fn prepare_revision_with_epoch(
    conn: &Connection,
    snapshot: &str,
    capture: i64,
    initial_revision: i64,
    epoch: impl FnOnce() -> String,
) -> anyhow::Result<()> {
    ensure!(
        reserved_names(conn).await?.is_empty(),
        "native revision already provisioned or incomplete"
    );
    let mode = journal_mode(conn).await?;
    let source_schema_sha256 = source_schema(conn).await?;
    let epoch = epoch();
    conn.execute(CREATE, ()).await?;
    conn.execute(
        "INSERT INTO _anatase_native_search_revision_v1 VALUES(1,?1,?2,?3,?4,-1,?5,?6)",
        (
            epoch,
            snapshot,
            capture,
            source_schema_sha256,
            mode,
            initial_revision,
        ),
    )
    .await?;
    for object in program().iter().skip(1) {
        conn.execute(&object.sql, ()).await?;
    }
    Ok(())
}
#[cfg(any(test, feature = "turso-origin-audit"))]
pub(crate) async fn seal_revision_cookie(conn: &Connection) -> anyhow::Result<()> {
    // A single unobservable bootstrap sentinel is finalized after all
    // DDL in this transaction. Guard permits this exact one-time update,
    // never a reset on reopen. Persisted cookie detects dropped/restored
    // schema even across process restart.
    let cookie = schema_cookie(conn).await?;
    conn.execute(
        "UPDATE _anatase_native_search_revision_v1 SET schema_cookie=?1 WHERE singleton=1",
        (cookie,),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
async fn seal_revision(conn: &Connection, source: &SourceIdentity) -> anyhow::Result<()> {
    seal_revision_cookie(conn).await?;
    verify_program(conn, source).await?;
    Ok(())
}

/// Validated explicit revision identifier, not an external witness or
/// owner epoch. The private preparation binding qualifies its provenance
/// before passing this value to the low-level bootstrap kernel.
#[cfg(feature = "turso-origin-audit")]
pub(crate) struct ExplicitInitialRevisionEpoch(String);
#[cfg(feature = "turso-origin-audit")]
impl ExplicitInitialRevisionEpoch {
    pub(crate) fn parse(epoch: &str) -> anyhow::Result<Self> {
        ensure!(
            valid_hex(epoch, 32)
                && epoch
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid explicit actual initial revision epoch"
        );
        Ok(Self(epoch.to_owned()))
    }
}

/// Private initial imported-source preparation kernel only. This does not
/// select SourceIdentity::Imported as authority or return a RevisionGate.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn prepare_actual_initial_revision(
    tx: &turso::transaction::Transaction<'_>,
    snapshot: &str,
    capture: i64,
    epoch: &ExplicitInitialRevisionEpoch,
) -> anyhow::Result<()> {
    identity(tx, snapshot, capture).await?;
    prepare_revision_with_epoch(tx, snapshot, capture, 0, || epoch.0.clone()).await
}

/// Check the exact initial revision row and both source/environment pins
/// after the common cookie CAS. Full actual overlay and typed source proof
/// remains the private caller's obligation; no live token/owner escapes.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn validate_actual_initial_revision(
    tx: &turso::transaction::Transaction<'_>,
    snapshot: &str,
    capture: i64,
    epoch: &ExplicitInitialRevisionEpoch,
    program_sha256: &str,
) -> anyhow::Result<()> {
    let token = read_revision_token(tx, program_sha256, None).await?;
    ensure!(
        token.snapshot_id == snapshot
            && token.capture_seq == capture
            && token.epoch == epoch.0
            && token.revision == 0
            && token.source_schema_sha256 == source_schema(tx).await?,
        "actual initial revision binding mismatch"
    );
    identity(tx, snapshot, capture).await?;
    verify_revision_environment(tx, &token).await
}

/// Verify the initialized actual full66 source using the same program and
/// token machinery as a reopened gate, on the caller's exact held read-only
/// transaction. The caller has already checked the complete canonical
/// full66 overlay/source/materialized state and independently pinned current
/// owner/index/control. No RevisionGate or Database capability escapes.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn verify_actual_full66_initialized_on(
    tx: &turso::transaction::Transaction<'_>,
    actual: crate::db::ActualFull66RevisionSource,
) -> anyhow::Result<(String, RevisionToken)> {
    let source = SourceIdentity::ActualFull66ReadOnly(actual);
    let program = verify_program(tx, &source).await?;
    let token = token_on(tx, &program, &source).await?;
    let SourceIdentity::ActualFull66ReadOnly(actual) = source else {
        unreachable!()
    };
    ensure!(
        token.epoch == actual.revision_epoch()
            && token.revision == 0
            && source_schema(tx).await? == token.source_schema_sha256
            && token.program_sha256 == actual.program_sha256()
            && token.projection_receipt_sha256.is_none(),
        "actual initialized revision token mismatch"
    );
    Ok((actual.verification_digest(&token)?, token))
}

/// Constant-size token reads bound to an exact checked schema. Normal DDL
/// changes schema_version; refusal requires explicit reopen/full program
/// validation. Privileged writable_schema or a forged metadata DB is not a
/// supported runtime operation; those require a new migration/audit epoch.
pub(crate) struct RevisionGate {
    native: Database,
    initial: RevisionToken,
    schema_cookie: i64,
    source: SourceIdentity,
}
impl RevisionGate {
    /// Reopen existing explicitly activated runtime metadata; never install
    /// or repair a missing trigger/epoch automatically.
    #[cfg(test)]
    pub(crate) async fn open(
        native: Database,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<Self> {
        Self::open_bound(native, snapshot, capture, SourceIdentity::Imported).await
    }

    #[cfg(any(test, feature = "turso-origin-audit"))]
    async fn open_bound(
        native: Database,
        snapshot: &str,
        capture: i64,
        source: SourceIdentity,
    ) -> anyhow::Result<Self> {
        #[cfg(all(feature = "turso-origin-audit", unix))]
        ensure!(
            !matches!(&source, SourceIdentity::ActualFull66ReadOnly(_)),
            "actual readonly initialized source cannot open a live revision gate"
        );
        let conn = native.connect()?;
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let SourceIdentity::ActualFull66MockOwner { admission, .. } = &source {
            admission.revalidate()?;
            conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        }
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let SourceIdentity::ActualFull66V4Owner { owner, .. } = &source {
            owner.revalidate_inflight()?;
            conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        }
        conn.execute("BEGIN", ()).await?;
        let attempted = async {
            #[cfg(all(feature = "turso-origin-audit", unix))]
            if let SourceIdentity::ActualFull66MockOwner {
                source: actual,
                admission,
            } = &source
            {
                admission.revalidate()?;
                actual.verify_cold_schema_on(&conn).await?;
                actual.verify_initialized_owner_on(&conn).await?;
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            if let SourceIdentity::ActualFull66V4Owner {
                source: actual,
                owner,
            } = &source
            {
                owner.revalidate_inflight()?;
                actual.verify_cold_schema_on(&conn).await?;
                owner.verify_expected_owner_on(&conn).await?;
            }
            let program_sha256 = verify_program(&conn, &source).await?;
            #[cfg(all(test, feature = "turso-ops"))]
            if let SourceIdentity::AuditedProjection(proof) = &source {
                let objects = canonical_program()
                    .await?
                    .into_iter()
                    .map(|obj| ((obj.kind.to_owned(), obj.name), (obj.table, obj.sql)))
                    .collect();
                proof.validate_restart(&conn, objects).await?;
            }
            #[cfg(all(test, feature = "turso-ops"))]
            if let SourceIdentity::AuditedPersonal { proof, activation } = &source {
                proof
                    .validate_restart(&conn, activation.composed_objects().clone())
                    .await?;
                activation.validate(&conn).await?;
            }
            let token = token_on(&conn, &program_sha256, &source).await?;
            ensure!(
                token.snapshot_id == snapshot
                    && token.capture_seq == capture
                    && source_schema(&conn).await? == token.source_schema_sha256,
                "native revision source schema/import pin mismatch"
            );
            #[cfg(all(feature = "turso-origin-audit", unix))]
            if let SourceIdentity::ActualFull66MockOwner {
                source: actual,
                admission,
            } = &source
            {
                ensure!(
                    token.epoch == actual.revision_epoch()
                        && token.revision == 0
                        && token.program_sha256 == actual.program_sha256(),
                    "actual mock initial revision mismatch"
                );
                admission.revalidate()?;
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            if let SourceIdentity::ActualFull66V4Owner {
                source: actual,
                owner,
            } = &source
            {
                ensure!(
                    token == owner.expected_revision()?
                        && token.matches_actual_full66_origin(
                            actual.revision_epoch(),
                            snapshot,
                            capture,
                            actual.program_sha256()
                        ),
                    "actual v4 current revision mismatch"
                );
                owner.revalidate_inflight()?;
            }
            let cookie = schema_cookie(&conn).await?;
            anyhow::Ok((token, cookie))
        }
        .await;
        let finish = conn
            .execute(
                if attempted.is_ok() {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                },
                (),
            )
            .await;
        let (initial, schema_cookie) = attempted?;
        finish?;
        drop(conn);
        Ok(Self {
            native,
            initial,
            schema_cookie,
            source,
        })
    }

    /// Open the exact mutable local handle retained by an independently
    /// consumed mock-only owner context. No raw database/path constructor,
    /// verify-only receipt, old projection or ordinary startup can enter.
    /// Only the local verification entry currently uses this private gate.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn open_actual_mock_owner(
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    ) -> anyhow::Result<Self> {
        admission.revalidate()?;
        let source = admission.revision_source()?;
        let native = admission.db().clone();
        let snapshot = source.snapshot().to_owned();
        let capture = source.capture();
        Self::open_bound(
            native,
            &snapshot,
            capture,
            SourceIdentity::ActualFull66MockOwner { source, admission },
        )
        .await
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn matches_actual_mock(
        &self,
        expected: &std::sync::Arc<crate::db::MockRuntimeAdmission>,
    ) -> bool {
        matches!(&self.source, SourceIdentity::ActualFull66MockOwner { admission, .. } if std::sync::Arc::ptr_eq(admission, expected))
    }
    /// Recheck the retained initial token inside the same actual receipt
    /// transaction before any mutation. A repeated owner must later supply
    /// its separately qualified current token, never reset to this one.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn require_actual_mock_initial_revision_on(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<RevisionToken> {
        ensure!(
            matches!(&self.source, SourceIdentity::ActualFull66MockOwner { .. }),
            "actual receipt requires retained mock gate"
        );
        let token = self.in_snapshot(conn).await?;
        ensure!(
            token == self.initial,
            "actual receipt initial revision changed"
        );
        Ok(token)
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn actual_mock_effect_revision_on(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<RevisionToken> {
        ensure!(
            matches!(&self.source, SourceIdentity::ActualFull66MockOwner { .. }),
            "actual effect requires retained mock gate"
        );
        let token = self.in_snapshot(conn).await?;
        ensure!(
            token.revision > self.initial.revision,
            "actual mock archive revision did not advance"
        );
        Ok(token)
    }
    /// The caller already owns an active exact v4 in-flight operation.
    /// No path, initial reseal, old mock state, or arbitrary token can open
    /// this gate; it is not a general serving/search readiness capability.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn open_actual_v4_owner(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> anyhow::Result<Self> {
        owner.revalidate_inflight()?;
        let source = owner.revision_source()?;
        let native = owner.db().clone();
        let snapshot = source.snapshot().to_owned();
        let capture = source.capture();
        Self::open_bound(
            native,
            &snapshot,
            capture,
            SourceIdentity::ActualFull66V4Owner { source, owner },
        )
        .await
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn matches_actual_v4(
        &self,
        expected: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> bool {
        matches!(&self.source, SourceIdentity::ActualFull66V4Owner { owner, .. } if std::sync::Arc::ptr_eq(owner, expected))
    }

    /// The pre-effect token must equal the independently retained current
    /// checkpoint, including revision, not merely the original genesis.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn require_actual_v4_revision_on(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<RevisionToken> {
        let SourceIdentity::ActualFull66V4Owner { owner, .. } = &self.source else {
            anyhow::bail!("actual receipt requires retained v4 gate");
        };
        let token = self.in_snapshot(conn).await?;
        ensure!(
            token == self.initial && token == owner.expected_revision()?,
            "actual v4 predecessor revision changed"
        );
        Ok(token)
    }

    /// After the real archive effect but before cursor CAS, the held
    /// transaction has advanced personal/revision state. Do not call the
    /// predecessor-personal checker here or adopt a database-derived prior.
    /// The receipt transaction separately verifies exact personal delta,
    /// terminal receipt and cursor CAS before conclusive commit.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn actual_v4_effect_revision_on(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<RevisionToken> {
        let SourceIdentity::ActualFull66V4Owner { owner, .. } = &self.source else {
            anyhow::bail!("actual effect requires retained v4 gate");
        };
        owner.revalidate_inflight()?;
        let prior = owner.expected_revision()?;
        ensure!(
            prior == self.initial && schema_cookie(conn).await? == self.schema_cookie,
            "actual v4 effect predecessor changed"
        );
        let token = read_revision_token(conn, &self.initial.program_sha256, None).await?;
        self.source
            .verify_origin(conn, &token.snapshot_id, token.capture_seq)
            .await?;
        verify_revision_environment(conn, &token).await?;
        ensure!(
            token.advances_exact_epoch(&prior),
            "actual v4 archive revision did not advance exact lineage"
        );
        owner.revalidate_inflight()?;
        Ok(token)
    }

    /// Installation is callable only through the staged readiness activation
    /// path, which performs initial full comparison before and after the
    /// atomic trigger install. Runtime starts never call it automatically.
    #[cfg(test)]
    pub(super) async fn activate(
        native: Database,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<Self> {
        install(&native, snapshot, capture, 0, SourceIdentity::Imported).await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn activate_projection(
        proof: crate::db::native_stage::AuditedProjectionProof,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<Self> {
        ensure!(
            proof.plan().rag.is_none(),
            "plain revision cannot activate RAG plan"
        );
        proof.validate_initial().await?;
        install(
            &proof.database(),
            snapshot,
            capture,
            0,
            SourceIdentity::AuditedProjection(proof),
        )
        .await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn reopen_projection(
        proof: crate::db::native_stage::AuditedProjectionProof,
        snapshot: &str,
        capture: i64,
    ) -> anyhow::Result<Self> {
        ensure!(
            proof.plan().rag.is_none(),
            "plain revision cannot reopen RAG plan"
        );
        Self::open_bound(
            proof.database(),
            snapshot,
            capture,
            SourceIdentity::AuditedProjection(proof),
        )
        .await
    }
    /// One writer transaction, all DDL before either cookie seal. A failed
    /// backfill or schema proof rolls back both programs. No implicit upgrade
    /// of an already singly activated or partially activated projection.
    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn activate_composed_projection(
        proof: crate::db::native_stage::AuditedProjectionProof,
        snapshot: &str,
        capture: i64,
        profile: crate::features::lexical_profile::PgLexicalProfile,
        mode: crate::db::personal_words::ComposedPersonalMode,
    ) -> anyhow::Result<Self> {
        let activation = crate::db::personal_words::Activation::new_composed_user_reports(
            &proof, profile, snapshot, capture, mode,
        )
        .await?;
        let native = proof.database();
        let mut conn = native.connect()?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        proof.validate_initial_on(&tx).await?;
        let source = SourceIdentity::AuditedPersonal {
            proof,
            activation: Box::new(activation),
        };
        source.verify_origin(&tx, snapshot, capture).await?;
        let SourceIdentity::AuditedPersonal { proof, activation } = &source else {
            unreachable!()
        };
        activation.prepare(&tx).await?;
        prepare_revision(&tx, snapshot, capture, 0).await?;
        activation.seal(&tx).await?;
        seal_revision(&tx, &source).await?;
        proof
            .validate_restart(&tx, activation.composed_objects().clone())
            .await?;
        let program_sha = verify_program(&tx, &source).await?;
        token_on(&tx, &program_sha, &source).await?;
        tx.commit().await?;
        drop(conn);
        Self::open_bound(native, snapshot, capture, source).await
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(super) async fn reopen_composed_projection(
        proof: crate::db::native_stage::AuditedProjectionProof,
        snapshot: &str,
        capture: i64,
        profile: crate::features::lexical_profile::PgLexicalProfile,
        mode: crate::db::personal_words::ComposedPersonalMode,
    ) -> anyhow::Result<Self> {
        let activation = crate::db::personal_words::Activation::new_composed_user_reports(
            &proof, profile, snapshot, capture, mode,
        )
        .await?;
        Self::open_bound(
            proof.database(),
            snapshot,
            capture,
            SourceIdentity::AuditedPersonal {
                proof,
                activation: Box::new(activation),
            },
        )
        .await
    }
    #[cfg(feature = "turso-ops")]
    pub(crate) fn personal_activation(&self) -> Option<crate::db::personal_words::Activation> {
        #[cfg(all(test, feature = "turso-ops"))]
        if let SourceIdentity::AuditedPersonal { activation, .. } = &self.source {
            return Some(activation.as_ref().clone());
        }
        None
    }
    pub(super) fn source(&self) -> &SourceIdentity {
        &self.source
    }
    /// The dual writer can only derive its exact synthetic floor and plan
    /// from the audited same-handle plain projection, never caller input.
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) fn audited_shadow_plan_for_test(
        &self,
    ) -> anyhow::Result<crate::db::native_stage::NativeProjectionPlan> {
        let proof = match &self.source {
            SourceIdentity::AuditedProjection(proof) => proof,
            SourceIdentity::AuditedPersonal { proof, activation }
                if proof.plan().full_cursed_fixture()
                    && activation.supports_unified_stats()
                    && activation
                        .base_plan()
                        .is_ok_and(|base| base == proof.plan()) =>
            {
                proof
            }
            _ => anyhow::bail!("combined shadow writer requires exact audited projection"),
        };
        let plan = proof.plan();
        ensure!(
            plan.shadow_queue_floor.is_some(),
            "combined shadow writer requires independently audited queue plan"
        );
        Ok(plan)
    }
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) fn require_audited_shadow_scope_for_test(&self, chat: i64) -> anyhow::Result<()> {
        self.audited_shadow_plan_for_test()?;
        ensure!(
            self.source.matches_scope(chat),
            "audited shadow source scope mismatch"
        );
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn database(&self) -> Database {
        self.native.clone()
    }
    pub(super) fn connect(&self) -> anyhow::Result<Connection> {
        Ok(self.native.connect()?)
    }
    pub(super) fn matches_source(&self, snapshot: &str, capture: i64) -> bool {
        self.initial.snapshot_id == snapshot && self.initial.capture_seq == capture
    }

    /// The caller must pass a read transaction from the gate's *same*
    /// Database. This is the token linearization point for a future build/read.
    /// No O(N) row or vector scan here.
    pub(super) async fn in_snapshot(&self, conn: &Connection) -> anyhow::Result<RevisionToken> {
        ensure!(
            schema_cookie(conn).await? == self.schema_cookie,
            "native revision schema changed"
        );
        let token = token_on(conn, &self.initial.program_sha256, &self.source).await?;
        ensure!(
            token.epoch == self.initial.epoch
                && token.snapshot_id == self.initial.snapshot_id
                && token.capture_seq == self.initial.capture_seq
                && token.source_schema_sha256 == self.initial.source_schema_sha256
                && token.program_sha256 == self.initial.program_sha256
                && token.projection_receipt_sha256 == self.initial.projection_receipt_sha256
                && token.schema_cookie == self.initial.schema_cookie
                && token.mode == self.initial.mode
                && token.revision >= self.initial.revision,
            "native revision epoch/pin regressed"
        );
        #[cfg(all(feature = "turso-origin-audit", unix))]
        if let SourceIdentity::ActualFull66V4Owner { owner, .. } = &self.source {
            ensure!(
                token == self.initial && token == owner.expected_revision()?,
                "actual v4 current revision differs from retained predecessor"
            );
        }
        Ok(token)
    }
    /// Live personal/statistics reads use the source's same SQL snapshot,
    /// not the immutable search-generation token. Permit ordinary monotonic
    /// source revision advance, but refuse mismatched epoch/pin/scalar.
    /// `in_snapshot` only checks persisted scalar metadata, including the
    /// personal epoch on a composed owner; no new program/row scan.
    #[cfg(all(test, feature = "turso-ops"))]
    pub(crate) async fn require_live_owner_snapshot(
        &self,
        conn: &Connection,
    ) -> anyhow::Result<()> {
        self.in_snapshot(conn).await.map(|_| ())
    }

    /// Only a writer whose Database was obtained from this verified gate may
    /// pass its transaction. The schema cookie and epoch prevent later edits;
    /// each guarded table may have exactly the authored program triggers or,
    /// for nonprojection tables, none. No generic trigger allowlist.
    pub(crate) async fn require_writer_tables(
        &self,
        conn: &Connection,
        tables: &[&str],
    ) -> anyhow::Result<()> {
        self.in_snapshot(conn).await?;
        require_program_triggers(conn, tables, &self.source).await
    }
    #[cfg(any(test, feature = "turso-origin-audit"))]
    pub(crate) async fn current(&self) -> anyhow::Result<RevisionToken> {
        let conn = self.native.connect()?;
        conn.execute("BEGIN", ()).await?;
        let result = self.in_snapshot(&conn).await;
        let finish = conn
            .execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
            .await;
        let token = result?;
        finish?;
        Ok(token)
    }
}

/// Readback of independently retained precommit token only. The caller also
/// verifies exact source program, receipt, actual owner and cursor; no gate
/// can be opened or search generation declared current from this function.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn verify_actual_mock_committed_revision_on(
    conn: &Connection,
    expected: &RevisionToken,
) -> anyhow::Result<()> {
    let actual = read_revision_token(
        conn,
        &expected.program_sha256,
        expected.projection_receipt_sha256.as_deref(),
    )
    .await?;
    ensure!(
        &actual == expected,
        "actual committed revision token differs"
    );
    verify_revision_environment(conn, &actual).await
}
/// The consumed mock-only local entry exercises the actual same-handle
/// gate and drops it before returning a comparison digest. This is not a
/// serving owner, an update admission decision, a listener or a polling
/// permit. The consumed context remains the only source of writable handle.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn verify_mock_runtime_gate(
    admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
) -> anyhow::Result<String> {
    let gate = RevisionGate::open_actual_mock_owner(admission.clone()).await?;
    let SourceIdentity::ActualFull66MockOwner { source, .. } = gate.source() else {
        anyhow::bail!("wrong actual mock source")
    };
    let current = gate.current().await?;
    ensure!(
        current == gate.initial && current.revision == 0,
        "actual mock gate changed before check"
    );
    let control = admission.control_state_sha256();
    ensure!(
        valid_hex(control, 64),
        "actual mock consumed control digest malformed"
    );
    let digest = Sha256::digest(serde_json::to_vec(&(
        "anatase-actual-full66-mock-gate-verified-v1",
        control,
        source.verification_digest(&current)?,
    ))?)
    .iter()
    .map(|b| format!("{b:02x}"))
    .collect();
    drop(gate);
    admission.revalidate()?;
    Ok(digest)
}

#[cfg(all(test, feature = "turso-ops", unix))]
#[path = "checkpoint_store_model.rs"]
mod checkpoint_store_model;

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use turso::Builder;

    const CAPTURE: i64 = 77;
    const MODES: &[&str] = &["wal", "mvcc"];
    fn snapshot() -> String {
        "a".repeat(64)
    }

    struct Fixture {
        _tmp: tempfile::TempDir,
        path: PathBuf,
        native: Database,
    }
    impl Fixture {
        async fn create(mode: &str) -> anyhow::Result<Self> {
            let tmp = tempfile::tempdir()?;
            let path = tmp.path().join("archive.db");
            let native = Builder::new_local(path.to_str().context("test fixture path")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
            let conn = native.connect()?;
            let sql = match mode {
                "wal" => "PRAGMA journal_mode='wal'",
                "mvcc" => "PRAGMA journal_mode='mvcc'",
                _ => anyhow::bail!("unexpected test mode"),
            };
            let mut rows = conn.query(sql, ()).await?;
            while rows.next().await?.is_some() {}
            drop(rows);
            assert_eq!(
                journal_mode(&conn).await?,
                mode,
                "pinned engine must actually enter intended mode"
            );
            conn.execute("PRAGMA foreign_keys=ON", ()).await?;
            conn.execute_batch(r#"
                CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,name TEXT);
                CREATE TABLE telegram_messages(message_id INTEGER PRIMARY KEY,user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,text TEXT);
                CREATE TABLE voice_transcription_jobs(message_id INTEGER PRIMARY KEY REFERENCES telegram_messages(message_id) ON DELETE CASCADE,cleaned_text TEXT);
                CREATE TABLE telegram_message_embeddings_gemma2(message_id INTEGER PRIMARY KEY REFERENCES telegram_messages(message_id) ON DELETE CASCADE,vector TEXT);
                INSERT INTO telegram_user_profiles VALUES(10,'fixture'),(20,'other');
                INSERT INTO telegram_messages VALUES(1,10,'initial'),(2,20,'independent');
                INSERT INTO voice_transcription_jobs VALUES(1,'voice');
                INSERT INTO telegram_message_embeddings_gemma2 VALUES(1,'vector');
            "#).await?;
            conn.execute(
                "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq',?2)",
                (snapshot(), CAPTURE.to_string()),
            )
            .await?;
            drop(conn);
            Ok(Self {
                _tmp: tmp,
                path,
                native,
            })
        }
        async fn writer(&self) -> anyhow::Result<Connection> {
            let conn = self.native.connect()?;
            conn.execute("PRAGMA foreign_keys=ON", ()).await?;
            let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
            assert_eq!(
                rows.next().await?.context("foreign keys")?.get::<i64>(0)?,
                1
            );
            drop(rows);
            Ok(conn)
        }
        async fn activate(&self, revision: i64) -> anyhow::Result<RevisionGate> {
            install(
                &self.native,
                &snapshot(),
                CAPTURE,
                revision,
                SourceIdentity::Imported,
            )
            .await
        }
    }

    async fn scalar_i64(conn: &Connection, sql: &str) -> anyhow::Result<i64> {
        let mut rows = conn.query(sql, ()).await?;
        Ok(rows
            .next()
            .await?
            .context("missing synthetic aggregate")?
            .get(0)?)
    }
    async fn text(conn: &Connection, id: i64) -> anyhow::Result<String> {
        let mut rows = conn
            .query(
                "SELECT text FROM telegram_messages WHERE message_id=?1",
                (id,),
            )
            .await?;
        Ok(rows
            .next()
            .await?
            .context("missing synthetic message")?
            .get(0)?)
    }

    #[cfg(feature = "turso-ops")]
    #[tokio::test]
    #[ignore = "explicit pinned engine native revision WAL/MVCC live scalar guard"]
    async fn live_owner_scalar_guard_rejects_mismatched_pin_not_revision_advance()
    -> anyhow::Result<()> {
        for mode in MODES {
            let f = Fixture::create(mode).await?;
            let gate = f.activate(5).await?;
            let conn = f.writer().await?;
            gate.require_live_owner_snapshot(&conn).await?;
            conn.execute(
                "UPDATE telegram_messages SET text='revised' WHERE message_id=1",
                (),
            )
            .await?;
            assert_eq!(gate.current().await?.revision(), 6);
            gate.require_live_owner_snapshot(&conn).await?;
            // An ordinary connection cannot corrupt the epoch even before
            // the live read: preserve authored token-update trigger guard.
            let alternate = if gate.initial.epoch == "a".repeat(32) {
                "b".repeat(32)
            } else {
                "a".repeat(32)
            };
            assert!(
                conn.execute(
                    "UPDATE _anatase_native_search_revision_v1 SET epoch=?1",
                    (alternate.as_str(),)
                )
                .await
                .is_err()
            );
            // Independently simulate a well-shaped but corrupted expected
            // epoch at the scalar gate, with identical cookie and data.
            // No privileged catalog writes or weakening of real triggers.
            let mut initial = gate.initial.clone();
            initial.epoch = alternate;
            let wrong = RevisionGate {
                native: gate.native.clone(),
                initial,
                schema_cookie: gate.schema_cookie,
                source: gate.source.clone(),
            };
            let error = wrong.require_live_owner_snapshot(&conn).await.unwrap_err();
            assert!(format!("{error:#}").contains("native revision epoch/pin regressed"));
            gate.require_live_owner_snapshot(&conn).await?;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "explicit pinned engine native revision WAL/MVCC qualification; not serving"]
    async fn exact_revision_commit_rollback_noop_cascade_snapshot_and_restart() -> anyhow::Result<()>
    {
        for &mode in MODES {
            let f = Fixture::create(mode).await?;
            let before = f.writer().await?;
            let source_hash = source_schema(&before).await?;
            drop(before);
            let gate = f.activate(0).await?;
            let initial = gate.current().await?;
            assert_eq!(
                initial.revision, 0,
                "{mode}: activation cannot rewrite imported facts"
            );
            assert_eq!(initial.source_schema_sha256, source_hash);
            assert_eq!(initial.mode, mode);
            assert!(
                f.activate(0).await.is_err(),
                "{mode}: no automatic reinstall/reset"
            );
            let writer = f.writer().await?;
            assert_eq!(
                scalar_i64(&writer, "SELECT count(*) FROM telegram_messages").await?,
                2
            );
            identity(&writer, &snapshot(), CAPTURE).await?;

            // Independent observer has the old snapshot while writes and
            // revision increments are in one uncommitted transaction.
            writer.execute("BEGIN IMMEDIATE", ()).await?;
            for sql in [
                "UPDATE telegram_messages SET text='edited' WHERE message_id=1",
                "UPDATE telegram_user_profiles SET name='renamed' WHERE telegram_user_id=10",
                "UPDATE voice_transcription_jobs SET cleaned_text='updated voice' WHERE message_id=1",
                "UPDATE telegram_message_embeddings_gemma2 SET vector='updated vector' WHERE message_id=1",
            ] {
                writer.execute(sql, ()).await?;
            }
            assert_eq!(gate.in_snapshot(&writer).await?.revision, 4);
            assert_eq!(
                gate.current().await?,
                initial,
                "{mode}: uncommitted revision leaked"
            );
            writer.execute("COMMIT", ()).await?;
            let committed = gate.current().await?;
            assert_eq!(committed.revision, 4);

            writer.execute("BEGIN IMMEDIATE", ()).await?;
            writer
                .execute(
                    "UPDATE telegram_messages SET text='rollback' WHERE message_id=1",
                    (),
                )
                .await?;
            assert_eq!(gate.in_snapshot(&writer).await?.revision, 5);
            writer.execute("ROLLBACK", ()).await?;
            assert_eq!(gate.current().await?, committed);
            assert_eq!(text(&writer, 1).await?, "edited");
            writer.execute("BEGIN IMMEDIATE", ()).await?;
            writer.execute("SAVEPOINT staged", ()).await?;
            writer
                .execute(
                    "UPDATE telegram_messages SET text='savepoint' WHERE message_id=1",
                    (),
                )
                .await?;
            writer.execute("ROLLBACK TO staged", ()).await?;
            writer.execute("RELEASE staged", ()).await?;
            writer.execute("COMMIT", ()).await?;
            assert_eq!(gate.current().await?, committed);
            assert_eq!(text(&writer, 1).await?, "edited");

            // Zero affected rows and conflict DO NOTHING do not invalidate;
            // a qualifying UPDATE with exactly equal content intentionally
            // does, so no writer needs to infer whether values changed.
            writer
                .execute(
                    "UPDATE telegram_messages SET text='missing' WHERE message_id=999",
                    (),
                )
                .await?;
            writer.execute("INSERT INTO telegram_messages VALUES(1,10,'ignored') ON CONFLICT(message_id) DO NOTHING",()).await?;
            assert_eq!(gate.current().await?, committed);
            writer
                .execute(
                    "UPDATE telegram_messages SET text=text WHERE message_id=1",
                    (),
                )
                .await?;
            assert_eq!(gate.current().await?.revision, 5);

            // A read transaction linearizes before a later writer commit.
            let reader = f.native.connect()?;
            reader.execute("BEGIN", ()).await?;
            let observed = gate.in_snapshot(&reader).await?;
            writer
                .execute(
                    "UPDATE telegram_messages SET text='after reader' WHERE message_id=1",
                    (),
                )
                .await?;
            assert_eq!(
                gate.in_snapshot(&reader).await?,
                observed,
                "{mode}: read snapshot changed mid-operation"
            );
            reader.execute("COMMIT", ()).await?;
            assert_eq!(gate.current().await?.revision, 6);

            // INSERT and DELETE on each projection table, including cascade
            // children. One source-row write must not miss its trigger.
            writer
                .execute("INSERT INTO telegram_user_profiles VALUES(30,'new')", ())
                .await?;
            writer
                .execute("INSERT INTO telegram_messages VALUES(3,30,'new')", ())
                .await?;
            writer
                .execute(
                    "INSERT INTO voice_transcription_jobs VALUES(3,'new voice')",
                    (),
                )
                .await?;
            writer
                .execute(
                    "INSERT INTO telegram_message_embeddings_gemma2 VALUES(3,'new vector')",
                    (),
                )
                .await?;
            assert_eq!(gate.current().await?.revision, 10);
            writer
                .execute("DELETE FROM telegram_messages WHERE message_id=3", ())
                .await?;
            assert_eq!(
                gate.current().await?.revision,
                13,
                "{mode}: message + both FK child deletes"
            );
            assert_eq!(
                scalar_i64(
                    &writer,
                    "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=3"
                )
                .await?,
                0
            );
            assert_eq!(
                scalar_i64(
                    &writer,
                    "SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE message_id=3"
                )
                .await?,
                0
            );
            writer
                .execute(
                    "DELETE FROM telegram_user_profiles WHERE telegram_user_id=30",
                    (),
                )
                .await?;
            assert_eq!(gate.current().await?.revision, 14);
            writer
                .execute(
                    "INSERT OR REPLACE INTO telegram_user_profiles VALUES(20,'replace')",
                    (),
                )
                .await?;
            let replaced = gate.current().await?;
            assert!(replaced.revision > 14, "{mode}: OR REPLACE must invalidate");
            // Metadata mutation attempts must not reset identity/revision.
            for sql in [
                "UPDATE _anatase_native_search_revision_v1 SET revision=0",
                "UPDATE _anatase_native_search_revision_v1 SET epoch='reset'",
                "DELETE FROM _anatase_native_search_revision_v1",
                "INSERT OR REPLACE INTO _anatase_native_search_revision_v1 SELECT * FROM _anatase_native_search_revision_v1",
            ] {
                assert!(
                    writer.execute(sql, ()).await.is_err(),
                    "{mode}: forbidden metadata reset"
                );
                assert_eq!(gate.current().await?, replaced);
            }
            drop(reader);
            drop(writer);
            drop(gate);
            let Fixture { _tmp, path, native } = f;
            drop(native);
            // Real restart on the same local file, not just another clone.
            let reopened = Builder::new_local(path.to_str().context("fixture path")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
            let gate = RevisionGate::open(reopened.clone(), &snapshot(), CAPTURE).await?;
            assert_eq!(gate.current().await?, replaced);
            let writer = reopened.connect()?;
            writer.execute("UPDATE telegram_user_profiles SET name='after restart' WHERE telegram_user_id=10",()).await?;
            assert_eq!(gate.current().await?.revision, replaced.revision + 1);
            eprintln!(
                "synthetic revision commit/rollback/cascade/snapshot/restart mode={mode} pass"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "explicit pinned engine native revision WAL/MVCC qualification; not serving"]
    async fn exact_revision_overflow_rolls_back_whole_source_transaction() -> anyhow::Result<()> {
        for &mode in MODES {
            let f = Fixture::create(mode).await?;
            let gate = f.activate(MAX - 1).await?;
            let initial = gate.current().await?;
            let writer = f.writer().await?;
            writer.execute("BEGIN IMMEDIATE", ()).await?;
            writer
                .execute(
                    "UPDATE telegram_messages SET text='must roll back' WHERE message_id=1",
                    (),
                )
                .await?;
            assert_eq!(gate.in_snapshot(&writer).await?.revision, MAX);
            assert!(
                writer
                    .execute(
                        "UPDATE telegram_messages SET text='overflow' WHERE message_id=2",
                        ()
                    )
                    .await
                    .is_err(),
                "{mode}: checked overflow must refuse source mutation"
            );
            // RAISE(ROLLBACK), not statement-only ABORT. No explicit rescue
            // rollback before this assertion; whole source transaction is gone.
            assert_eq!(gate.current().await?, initial);
            assert_eq!(text(&writer, 1).await?, "initial");
            assert_eq!(text(&writer, 2).await?, "independent");
            assert!(
                writer.execute("COMMIT", ()).await.is_err(),
                "{mode}: overflow left transaction open"
            );
            eprintln!("synthetic revision overflow whole rollback mode={mode} pass");
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "explicit pinned engine native revision WAL/MVCC qualification; not serving"]
    async fn exact_revision_refuses_missing_tampered_restored_and_drifted_schema()
    -> anyhow::Result<()> {
        for &mode in MODES {
            let f = Fixture::create(mode).await?;
            let gate = f.activate(0).await?;
            let writer = f.writer().await?;
            let trigger = program()
                .into_iter()
                .find(|obj| obj.name.ends_with("telegram_messages_upd"))
                .context("fixture trigger")?;
            writer
                .execute(&format!("DROP TRIGGER {}", trigger.name), ())
                .await?;
            assert!(
                gate.current().await.is_err(),
                "{mode}: cheap gate accepted missing trigger"
            );
            assert!(
                RevisionGate::open(f.native.clone(), &snapshot(), CAPTURE)
                    .await
                    .is_err()
            );
            writer
                .execute(
                    &format!(
                        "CREATE TRIGGER {} AFTER UPDATE ON telegram_messages BEGIN SELECT 1; END",
                        trigger.name
                    ),
                    (),
                )
                .await?;
            assert!(
                RevisionGate::open(f.native.clone(), &snapshot(), CAPTURE)
                    .await
                    .is_err()
            );
            writer
                .execute(
                    "UPDATE telegram_messages SET text='untracked' WHERE message_id=1",
                    (),
                )
                .await?;
            writer
                .execute(&format!("DROP TRIGGER {}", trigger.name), ())
                .await?;
            writer.execute(&trigger.sql, ()).await?;
            // Even restored exact definitions cannot hide writes in the
            // interval; the persisted activation cookie survives restart.
            assert!(
                RevisionGate::open(f.native.clone(), &snapshot(), CAPTURE)
                    .await
                    .is_err()
            );
            drop(writer);
            drop(gate);

            let f = Fixture::create(mode).await?;
            let gate = f.activate(0).await?;
            let writer = f.writer().await?;
            writer
                .execute("ALTER TABLE telegram_messages ADD COLUMN extra TEXT", ())
                .await?;
            assert!(gate.current().await.is_err());
            assert!(
                RevisionGate::open(f.native.clone(), &snapshot(), CAPTURE)
                    .await
                    .is_err()
            );
            drop(writer);
            drop(gate);

            let f = Fixture::create(mode).await?;
            let gate = f.activate(0).await?;
            let writer = f.writer().await?;
            writer
                .execute(
                    "DROP TRIGGER _anatase_native_search_revision_v1_guard_delete",
                    (),
                )
                .await?;
            writer
                .execute("DELETE FROM _anatase_native_search_revision_v1", ())
                .await?;
            assert!(gate.current().await.is_err());
            assert!(
                RevisionGate::open(f.native.clone(), &snapshot(), CAPTURE)
                    .await
                    .is_err()
            );
            assert!(
                writer
                    .execute(
                        "UPDATE telegram_messages SET text='must refuse' WHERE message_id=1",
                        ()
                    )
                    .await
                    .is_err()
            );
            assert_eq!(text(&writer, 1).await?, "initial");
            // No silent repair/reset, even if an operator asks to activate again.
            assert!(f.activate(0).await.is_err());
            eprintln!("synthetic revision missing/tampered/restored schema mode={mode} pass");
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "explicit pinned engine native revision WAL/MVCC qualification; not serving"]
    async fn exact_revision_mvcc_concurrent_sources_cannot_lose_singleton_increment()
    -> anyhow::Result<()> {
        let f = Fixture::create("mvcc").await?;
        let gate = f.activate(0).await?;
        let a = f.writer().await?;
        let b = f.writer().await?;
        a.execute("BEGIN CONCURRENT", ()).await?;
        b.execute("BEGIN CONCURRENT", ()).await?;
        a.execute(
            "UPDATE telegram_messages SET text='writer a' WHERE message_id=1",
            (),
        )
        .await?;
        let b_write = b
            .execute(
                "UPDATE telegram_messages SET text='writer b' WHERE message_id=2",
                (),
            )
            .await;
        // The global singleton can create a conservative conflict even for
        // disjoint messages. Either transaction may fail; no silent lost bump.
        let a_commit = a.execute("COMMIT", ()).await.is_ok();
        if !a_commit {
            let _ = a.execute("ROLLBACK", ()).await;
        }
        let b_commit = b_write.is_ok() && b.execute("COMMIT", ()).await.is_ok();
        if !b_commit {
            let _ = b.execute("ROLLBACK", ()).await;
        }
        let committed = i64::from(a_commit) + i64::from(b_commit);
        assert!(
            committed >= 1,
            "at least one concurrent transaction must make progress"
        );
        assert_eq!(
            gate.current().await?.revision,
            committed,
            "MVCC lost or fabricated a native revision"
        );
        let observer = f.writer().await?;
        assert_eq!(
            text(&observer, 1).await?,
            if a_commit { "writer a" } else { "initial" }
        );
        assert_eq!(
            text(&observer, 2).await?,
            if b_commit { "writer b" } else { "independent" }
        );
        // Retry any conflict under normal serial transaction behavior.
        if !a_commit {
            observer
                .execute(
                    "UPDATE telegram_messages SET text='writer a' WHERE message_id=1",
                    (),
                )
                .await?;
        }
        if !b_commit {
            observer
                .execute(
                    "UPDATE telegram_messages SET text='writer b' WHERE message_id=2",
                    (),
                )
                .await?;
        }
        assert_eq!(gate.current().await?.revision, 2);
        Ok(())
    }
}
