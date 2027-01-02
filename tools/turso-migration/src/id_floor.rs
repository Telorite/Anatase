//! Narrow, offline WAL ID-floor rehearsal. This does not convert an
//! imported generic shadow into a writable Anatase database; an
//! independently authored target must already have the correct native
//! AUTOINCREMENT table layout and exactly the source snapshot's keys.
//! PostgreSQL nontransactional allocation semantics are not reproduced.

use crate::{
    model::{quote_identifier, LogicalValue, SnapshotData, SnapshotHeader, TargetKind},
    native_schema::NativeSchemaManifest,
    sequences::{OwnedSequence, SequenceManifest},
};
use anyhow::{bail, Context, Result};
use serde::Serialize;
use std::{collections::BTreeSet, path::Path};
use turso::{transaction::TransactionBehavior, Connection, Value};
use turso_ast::{
    Cmd, ColumnConstraint, CreateTableBody, ResolveType, SortOrder, Stmt, TableConstraint,
};
use turso_parser::parser::Parser;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdFloor {
    pub table: String,
    pub source_high_water: i64,
    pub target_max_id: Option<i64>,
    pub prior_target_floor: Option<i64>,
    pub installed_floor: i64,
}

fn require_source_layout(header: &SnapshotHeader, seq: &OwnedSequence) -> Result<()> {
    let table = header
        .tables
        .iter()
        .find(|table| table.name == seq.table_name)
        .context("sequence owner table missing")?;
    let column = table
        .column(&seq.column_name)
        .context("sequence owner column missing")?;
    let supported_default = match (seq.ownership.as_str(), seq.identity.as_str()) {
        ("a", "") => seq.default_is_owned_nextval,
        ("i", "d") => true, // BY DEFAULT only; ALWAYS explicit-ID semantics differ.
        _ => false,
    };
    if table.schema != seq.table_schema
        || seq.table_schema != header.source_schema
        || table.primary_key.as_slice() != [seq.column_name.as_str()]
        || column.target != TargetKind::Integer
        || column.data_type != "bigint"
        || column.nullable
        || seq.data_type != "bigint"
        || !supported_default
        || seq.increment != 1
        || seq.cycle
        || seq.minimum != 1
        || seq.maximum != i64::MAX
        || !(1..i64::MAX).contains(&seq.start)
        || seq.cache <= 0
        || !(1..i64::MAX).contains(&seq.last_value)
    {
        bail!(
            "unsupported source-owned sequence layout or bounds for {}.{}",
            seq.table_name,
            seq.column_name
        );
    }
    Ok(())
}

fn require_source_sequence(snapshot: &SnapshotData, seq: &OwnedSequence) -> Result<BTreeSet<i64>> {
    require_source_layout(&snapshot.header, seq)?;
    let rows = snapshot
        .rows_by_table
        .get(&seq.table_name)
        .context("sequence owner rows missing")?;
    let mut keys = BTreeSet::new();
    for row in rows {
        let Some(LogicalValue::Int(key)) = row.values.get(&seq.column_name) else {
            bail!("snapshot primary key is not an integer");
        };
        if !keys.insert(*key) {
            bail!("duplicate snapshot primary key");
        }
    }
    Ok(keys)
}

fn require_native_autoincrement(ddl: &str, table: &str, pk: &str) -> Result<()> {
    let mut parser = Parser::new(ddl.as_bytes());
    let Some(Cmd::Stmt(Stmt::CreateTable {
        temporary: false,
        tbl_name,
        body:
            CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                options,
            },
        ..
    })) = parser
        .next_cmd()
        .map_err(|e| anyhow::anyhow!("target DDL parse failed: {e}"))?
    else {
        bail!("target must be an ordinary native AUTOINCREMENT table");
    };
    if parser
        .next_cmd()
        .map_err(|e| anyhow::anyhow!("target DDL parse failed: {e}"))?
        .is_some()
        || !tbl_name.name.as_str().eq_ignore_ascii_case(table)
        || options.contains_without_rowid()
        || constraints
            .iter()
            .any(|c| matches!(c.constraint, TableConstraint::PrimaryKey { .. }))
    {
        bail!("target must have a single inline native AUTOINCREMENT primary key");
    }
    let mut found = false;
    for col in &columns {
        let is_owner = col.col_name.as_str().eq_ignore_ascii_case(pk);
        for c in &col.constraints {
            match &c.constraint {
                ColumnConstraint::PrimaryKey {
                    order,
                    conflict_clause,
                    auto_increment,
                } => {
                    let is_integer = col.col_type.as_ref().is_some_and(|t| {
                        t.name.eq_ignore_ascii_case("INTEGER") && t.size.is_none() && !t.is_array()
                    });
                    if found
                        || !is_owner
                        || !*auto_increment
                        || !is_integer
                        || *order == Some(SortOrder::Desc)
                        || !matches!(conflict_clause, None | Some(ResolveType::Abort))
                    {
                        bail!("target must have a single inline INTEGER PRIMARY KEY AUTOINCREMENT");
                    }
                    found = true;
                }
                ColumnConstraint::Generated { .. }
                | ColumnConstraint::Default(_)
                | ColumnConstraint::Identity(_)
                    if is_owner =>
                {
                    bail!("target allocator column has incompatible generated/default semantics");
                }
                _ => {}
            }
        }
    }
    if !found {
        bail!("target has no native INTEGER PRIMARY KEY AUTOINCREMENT; generic imports are not writable targets");
    }
    Ok(())
}

async fn get_single_text(conn: &Connection, sql: &str, name: &str) -> Result<Option<String>> {
    let mut rows = conn.query(sql, (name,)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let Value::Text(value) = row.get_value(0)? else {
        bail!("unexpected target schema value")
    };
    if rows.next().await?.is_some() {
        bail!("duplicate target schema entries")
    }
    Ok(Some(value))
}

async fn read_floor(conn: &Connection, table: &str) -> Result<Option<i64>> {
    let mut rows = conn
        .query("SELECT seq FROM sqlite_sequence WHERE name=?1", (table,))
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let Value::Integer(floor) = row.get_value(0)? else {
        bail!("target sqlite_sequence value is not an integer")
    };
    if floor < 0 || rows.next().await?.is_some() {
        bail!("invalid or duplicate target sqlite_sequence entry");
    }
    Ok(Some(floor))
}

fn require_manifest_header(h: &SnapshotHeader, manifest: &SequenceManifest) -> Result<()> {
    manifest.validate()?;
    let e = &manifest.evidence;
    if e.snapshot_id != h.snapshot_id
        || e.snapshot_rows_sha256 != h.rows_sha256
        || e.source_schema != h.source_schema
        || e.watermark_change_seq != h.watermark_change_seq
    {
        bail!("sequence manifest is not bound to the exact supplied snapshot");
    }
    if e.sequences.is_empty() {
        bail!("no owned sequence to seed")
    }
    Ok(())
}

async fn require_allocator(conn: &Connection, seq: &OwnedSequence) -> Result<()> {
    let ddl = get_single_text(
        conn,
        "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?1",
        &seq.table_name,
    )
    .await?
    .context("target allocator table missing")?;
    require_native_autoincrement(&ddl, &seq.table_name, &seq.column_name)
}

/// Install only monotonic ID floors in existing, independently prepared
/// native WAL schema. The caller must fence source and target externally;
/// source sequence evidence is already captured/audited separately.
/// Source and target key sets must match. This API never grants writable
/// readiness, rewrites schema, creates rows, lowers a floor or touches
/// generic migration-owned databases.
pub async fn seed_wal_id_floors(
    snapshot: &SnapshotData,
    manifest: &SequenceManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<Vec<IdFloor>> {
    if !target_quiesced {
        bail!("target ID-floor rehearsal requires an externally quiesced target");
    }
    snapshot.validate_payload()?;
    require_manifest_header(&snapshot.header, manifest)?;
    let e = &manifest.evidence;
    let h = &snapshot.header;
    let mut tables = BTreeSet::new();
    let mut source_keys = Vec::new();
    for seq in &e.sequences {
        if !tables.insert(seq.table_name.as_str()) {
            bail!("multiple owned sequences on one table not supported")
        }
        source_keys.push(require_source_sequence(snapshot, seq)?);
    }
    if !std::fs::symlink_metadata(Path::new(target_path))?
        .file_type()
        .is_file()
    {
        bail!("target must be an existing regular local database file");
    }
    let db = turso::Builder::new_local(target_path).build().await?;
    let mut conn = db.connect()?;
    {
        let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
        let Some(row) = rows.next().await? else {
            bail!("target journal mode unavailable");
        };
        if !matches!(row.get_value(0)?, Value::Text(s) if s.eq_ignore_ascii_case("wal")) {
            bail!("only native WAL AUTOINCREMENT floor seeding is supported");
        }
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    if get_single_text(
        &tx,
        "SELECT name FROM sqlite_schema WHERE name=?1",
        "_turso_migration_meta",
    )
    .await?
    .is_some()
    {
        if crate::turso::recorded_native_manifest(&tx, snapshot)
            .await?
            .is_none()
        {
            bail!("generic migration shadow is not a writable schema; prepare a separate target");
        }
        // Only a native target imported directly from this final snapshot
        // is admitted in this narrow stage. A replayed target needs a new
        // final audit/activation binding (not a silent base-ID substitution).
        if crate::turso::meta_get(&tx, "snapshot_id").await?.as_deref()
            != Some(h.snapshot_id.as_str())
            || crate::turso::meta_get(&tx, "snapshot_rows_sha256")
                .await?
                .as_deref()
                != Some(h.rows_sha256.as_str())
            || crate::turso::meta_get(&tx, "snapshot_import_complete")
                .await?
                .as_deref()
                != Some(crate::model::SNAPSHOT_FORMAT)
            || crate::turso::meta_get(&tx, "last_change_seq")
                .await?
                .as_deref()
                != Some(h.watermark_change_seq.to_string().as_str())
        {
            bail!("native ID floor requires complete direct final snapshot import (not replayed target)")
        }
        crate::turso::verify_native_direct_final(&tx, snapshot).await?;
    }
    let mut reports = Vec::new();
    // Validate every table and compute floors before performing any write.
    for (seq, expected_keys) in e.sequences.iter().zip(source_keys.iter()) {
        require_allocator(&tx, seq).await?;
        let sql = format!(
            "SELECT {} FROM {}",
            quote_identifier(&seq.column_name)?,
            quote_identifier(&seq.table_name)?
        );
        let mut rows = tx.query(&sql, ()).await?;
        let mut actual_keys = BTreeSet::new();
        while let Some(row) = rows.next().await? {
            let Value::Integer(key) = row.get_value(0)? else {
                bail!("target key is not an integer")
            };
            if !actual_keys.insert(key) {
                bail!("duplicate target key")
            }
        }
        if &actual_keys != expected_keys {
            bail!(
                "source and target primary-key sets differ for {}",
                seq.table_name
            )
        }
        let max_key = actual_keys.last().copied();
        reports.push(plan_floor(&tx, seq, max_key).await?);
    }
    install_floors(&tx, &reports).await?;
    tx.commit().await?;
    Ok(reports)
}

async fn plan_floor(
    conn: &Connection,
    seq: &OwnedSequence,
    max_key: Option<i64>,
) -> Result<IdFloor> {
    let prior = read_floor(conn, &seq.table_name).await?;
    // An ordinary native AUTOINCREMENT table with rows must have
    // a persisted sequence entry at least as large as its max key.
    // Missing/lowered metadata is not evidence that old allocations
    // may be forgotten. Refuse rather than "repair" from MAX(id).
    if max_key.is_some_and(|max| prior.is_none_or(|floor| floor < max)) {
        bail!(
            "target floor missing or below existing key for {}",
            seq.table_name
        );
    }
    // Reserve even an uncalled captured value: a conservative gap
    // is acceptable, an accidental duplicate allocation is not.
    let installed_floor = seq
        .last_value
        .max(max_key.unwrap_or(0))
        .max(prior.unwrap_or(0));
    if installed_floor == i64::MAX {
        bail!("target sequence exhausted")
    }
    Ok(IdFloor {
        table: seq.table_name.clone(),
        source_high_water: seq.last_value,
        target_max_id: max_key,
        prior_target_floor: prior,
        installed_floor,
    })
}

async fn install_floors(conn: &Connection, reports: &[IdFloor]) -> Result<()> {
    for report in reports {
        match report.prior_target_floor {
            Some(prior) if prior == report.installed_floor => {}
            Some(_) => {
                if conn
                    .execute(
                        "UPDATE sqlite_sequence SET seq=?1 WHERE name=?2",
                        (report.installed_floor, report.table.as_str()),
                    )
                    .await?
                    != 1
                {
                    bail!("target floor update did not affect exactly one row");
                }
            }
            None => {
                if conn
                    .execute(
                        "INSERT INTO sqlite_sequence(name,seq) VALUES(?1,?2)",
                        (report.table.as_str(), report.installed_floor),
                    )
                    .await?
                    != 1
                {
                    bail!("target floor insert did not affect exactly one row");
                }
            }
        }
        if read_floor(conn, &report.table).await? != Some(report.installed_floor) {
            bail!("target failed to store expected monotonic floor");
        }
    }
    Ok(())
}

/// Streamed activation only for a complete direct-final native import.
/// Independently supplied native manifest must match target and source;
/// unlike the old rehearsal this does not accept a standalone table.
/// Uses full streamed row/ledger/FK reconciliation under the same target
/// transaction before computing MAX(pk) and installing monotonic floors.
pub async fn seed_wal_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<Vec<IdFloor>> {
    if !target_quiesced {
        bail!("target ID-floor rehearsal requires an externally quiesced target");
    }
    let source = crate::turso::PreparedSource::prepare(snapshot_path, native_manifest).await?;
    require_manifest_header(&source.header, manifest)?;
    let e = &manifest.evidence;
    let mut tables = BTreeSet::new();
    for seq in &e.sequences {
        if !tables.insert(seq.table_name.as_str()) {
            bail!("multiple owned sequences on one table not supported");
        }
        require_source_layout(&source.header, seq)?;
    }
    crate::native_schema::require_existing_file(target_path)?;
    let db = turso::Builder::new_local(target_path).build().await?;
    let mut conn = db.connect()?;
    {
        let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
        let row = rows
            .next()
            .await?
            .context("target journal mode unavailable")?;
        if !matches!(row.get_value(0)?,Value::Text(s) if s.eq_ignore_ascii_case("wal")) {
            bail!("only native WAL AUTOINCREMENT floor seeding is supported");
        }
    }
    conn.execute_batch("PRAGMA foreign_keys=ON").await?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    crate::turso::verify_native_streamed_direct_final(&tx, &source, native_manifest).await?;
    let mut reports = Vec::new();
    for seq in &e.sequences {
        require_allocator(&tx, seq).await?;
        let sql = format!(
            "SELECT max({}) FROM {}",
            quote_identifier(&seq.column_name)?,
            quote_identifier(&seq.table_name)?
        );
        let mut rows = tx.query(&sql, ()).await?;
        let row = rows.next().await?.context("target max key unavailable")?;
        let max_key = match row.get_value(0)? {
            Value::Null => None,
            Value::Integer(n) => Some(n),
            _ => bail!("target max primary key is not integer"),
        };
        if rows.next().await?.is_some() {
            bail!("unexpected multiple target maxima");
        }
        drop(rows);
        reports.push(plan_floor(&tx, seq, max_key).await?);
    }
    install_floors(&tx, &reports).await?;
    tx.commit().await?;
    Ok(reports)
}

/// Exact core identity-only rehearsal; does not change the generic seed gate.
/// The separately authored native sequence exists only after full native row,
/// ledger, FK and source-owned sequence verification. The resulting runtime
/// schema is intentionally no longer the pre-activation import manifest.
#[derive(Debug, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreIdentityFloor {
    pub serial_floors: Vec<IdFloor>,
    pub observation_source_high_water: i64,
    pub observation_existing_max: Option<i64>,
    pub observation_first_candidate: i64,
}

pub async fn seed_core_observation_id_floor_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::CoreIdentityStorageV1,
    )
    .await
}

/// Separate exact unified-copy rehearsal of all 33 source-owned allocators.
/// No production activation; original preactivation manifest remains intact.
pub async fn seed_unified_data_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedDataV1,
    )
    .await
}

/// Separate 65-table epoch; all existing 33 source-owned allocators still
/// use the same validated algorithm. The clock is an exact imported row,
/// never seeded as an ID allocator.
pub async fn seed_unified_gemma2_v2_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedDataGemma2V2,
    )
    .await
}

pub async fn seed_unified_composite_v2_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedCompositeV2,
    )
    .await
}

pub async fn seed_unified_composite_voice_v3_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3,
    )
    .await
}

pub async fn seed_unified_composite_voice_v3_ordered_reactions_v1_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1,
    )
    .await
}

pub async fn seed_unified_ordered_rules_v1_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
    )
    .await
}

/// Explicit Avatar Claim V2 storage-only seeder. The V2 source catalogue is
/// checked by the selected import domain; the 36 allocator identities have
/// not changed. This does not select or authorize a runtime backend.
pub async fn seed_unified_ordered_rules_avatar_claim_v2_id_floors_streamed(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
) -> Result<CoreIdentityFloor> {
    seed_explicit_observation_allocator(
        snapshot_path,
        manifest,
        native_manifest,
        target_path,
        target_quiesced,
        crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
    )
    .await
}

async fn seed_explicit_observation_allocator(
    snapshot_path: &str,
    manifest: &SequenceManifest,
    native_manifest: &NativeSchemaManifest,
    target_path: &str,
    target_quiesced: bool,
    domain: crate::turso::NativeImportDomain,
) -> Result<CoreIdentityFloor> {
    if !target_quiesced {
        bail!("explicit identity allocator rehearsal requires externally quiesced target");
    }
    let source =
        crate::turso::PreparedSource::prepare_domain(snapshot_path, native_manifest, Some(domain))
            .await?;
    require_manifest_header(&source.header, manifest)?;
    let evidence = &manifest.evidence;
    let unified = matches!(
        domain,
        crate::turso::NativeImportDomain::UnifiedDataV1
            | crate::turso::NativeImportDomain::UnifiedDataGemma2V2
            | crate::turso::NativeImportDomain::UnifiedCompositeV2
            | crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3
            | crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1
    );
    let rules = matches!(
        domain,
        crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
            | crate::turso::NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
    );
    let expected: BTreeSet<(String, String)> = if rules {
        crate::native_schema::ordered_rules_sequence_columns()?
    } else if unified {
        crate::native_schema::unified_sequence_columns()?
    } else {
        [
            ("telegram_chats", "id"),
            ("telegram_profile_identity_observations", "observation_id"),
            ("telegram_users", "id"),
        ]
        .into_iter()
        .map(|(table, column)| (table.into(), column.into()))
        .collect()
    };
    let required_count = if rules {
        36
    } else if unified {
        33
    } else {
        3
    };
    let actual = evidence
        .sequences
        .iter()
        .map(|seq| (seq.table_name.clone(), seq.column_name.clone()))
        .collect::<BTreeSet<_>>();
    if source.header.source_schema != "public"
        || expected.len() != required_count
        || evidence.sequences.len() != required_count
        || actual != expected
    {
        bail!("explicit identity allocator requires exact selected public source sequence set");
    }
    let mut observation = None;
    let mut serials = Vec::new();
    let mut names = BTreeSet::new();
    for seq in &evidence.sequences {
        if !names.insert(seq.table_name.as_str()) {
            bail!("duplicate core identity owned sequence");
        }
        if seq.table_name == "telegram_profile_identity_observations" {
            if seq.table_schema != "public"
                || seq.sequence_schema != "public"
                || seq.column_name != "observation_id"
                || seq.ownership != "i"
                || seq.identity != "d"
                || seq.data_type != "bigint"
                || seq.increment != 1
                || seq.cycle
                || seq.minimum != 1
                || seq.maximum != i64::MAX
                || seq.start != 1
                || seq.cache <= 0
                || !(1..i64::MAX).contains(&seq.last_value)
            {
                bail!("unsupported core profile observation source identity");
            }
            observation = Some(seq);
        } else {
            // Exact source sequence name/column set was verified above.
            // Every other member must satisfy the ordinary allocator contract.
            require_source_layout(&source.header, seq)?;
            serials.push(seq);
        }
    }
    let observation = observation.context("missing core profile observation source identity")?;
    if serials.len() != required_count - 1 {
        bail!("missing expected serial allocators");
    }
    crate::native_schema::require_existing_file(target_path)?;
    let db = turso::Builder::new_local(target_path).build().await?;
    let mut conn = db.connect()?;
    {
        let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
        let row = rows
            .next()
            .await?
            .context("target journal mode unavailable")?;
        if !matches!(row.get_value(0)?, Value::Text(s) if s.eq_ignore_ascii_case("wal")) {
            bail!("core identity allocator rehearsal requires native WAL");
        }
    }
    conn.execute_batch("PRAGMA foreign_keys=ON").await?;
    {
        let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
        if !matches!(
            rows.next()
                .await?
                .context("target FK unavailable")?
                .get_value(0)?,
            Value::Integer(1)
        ) {
            bail!("core identity requires active FK enforcement");
        }
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    // Deliberately rejects a previous activation or any changed row/schema;
    // no CREATE IF NOT EXISTS/setval/reset on an already-live allocator.
    crate::turso::verify_native_streamed_direct_final(&tx, &source, native_manifest).await?;
    let max_id = {
        let mut rows = tx
            .query(
                "SELECT max(observation_id) FROM telegram_profile_identity_observations",
                (),
            )
            .await?;
        match rows
            .next()
            .await?
            .context("target observation max unavailable")?
            .get_value(0)?
        {
            Value::Null => None,
            Value::Integer(value) => Some(value),
            _ => bail!("target observation ID is not an integer"),
        }
    };
    let candidate = observation
        .last_value
        .max(max_id.unwrap_or(0))
        .checked_add(1)
        .context("core profile observation sequence exhausted")?;
    let mut reports = Vec::new();
    for seq in serials {
        require_allocator(&tx, seq).await?;
        let sql = format!(
            "SELECT max({}) FROM {}",
            quote_identifier(&seq.column_name)?,
            quote_identifier(&seq.table_name)?
        );
        let maximum = {
            let mut rows = tx.query(&sql, ()).await?;
            match rows
                .next()
                .await?
                .context("core target serial maximum missing")?
                .get_value(0)?
            {
                Value::Null => None,
                Value::Integer(n) => Some(n),
                _ => bail!("core target serial max is not integer"),
            }
        };
        reports.push(plan_floor(&tx, seq, maximum).await?);
    }
    // Pinned Turso supports named native sequences. Use a constant identifier
    // and a checked numeric literal, never a source-derived SQL identifier.
    tx.execute_batch(&format!("CREATE SEQUENCE anatase_profile_observation_ids START WITH {candidate} INCREMENT BY 1 MINVALUE 1 MAXVALUE {}", i64::MAX)).await?;
    install_floors(&tx, &reports).await?;
    tx.commit().await?;
    Ok(CoreIdentityFloor {
        serial_floors: reports,
        observation_source_high_water: observation.last_value,
        observation_existing_max: max_id,
        observation_first_candidate: candidate,
    })
}

/// Verify exact immutable post-floor WAL state, without advancing a sequence
/// or deriving a missing floor from MAX. Separate from the one-shot seeder.
pub(crate) async fn verify_composite_voice_v3_post_floor(
    conn: &Connection,
    header: &SnapshotHeader,
    manifest: &SequenceManifest,
    report: &CoreIdentityFloor,
) -> Result<()> {
    verify_exact_post_floor(
        conn,
        header,
        manifest,
        report,
        crate::native_schema::unified_sequence_columns()?,
        33,
    )
    .await
}

/// Separate 79-table storage-only floor verification. Never used by a runtime owner.
pub(crate) async fn verify_ordered_rules79_post_floor(
    conn: &Connection,
    header: &SnapshotHeader,
    manifest: &SequenceManifest,
    report: &CoreIdentityFloor,
) -> Result<()> {
    verify_exact_post_floor(
        conn,
        header,
        manifest,
        report,
        crate::native_schema::ordered_rules_sequence_columns()?,
        36,
    )
    .await
}

async fn verify_exact_post_floor(
    conn: &Connection,
    header: &SnapshotHeader,
    manifest: &SequenceManifest,
    report: &CoreIdentityFloor,
    expected: BTreeSet<(String, String)>,
    required_count: usize,
) -> Result<()> {
    require_manifest_header(header, manifest)?;
    let actual = manifest
        .evidence
        .sequences
        .iter()
        .map(|seq| (seq.table_name.clone(), seq.column_name.clone()))
        .collect::<BTreeSet<_>>();
    if header.source_schema != "public"
        || expected.len() != required_count
        || actual != expected
        || manifest.evidence.sequences.len() != required_count
        || report.serial_floors.len() != required_count - 1
    {
        bail!("post-floor source or report allocator inventory mismatch");
    }
    let mut reports = std::collections::BTreeMap::new();
    for r in &report.serial_floors {
        if reports.insert(r.table.as_str(), r).is_some() {
            bail!("duplicate serial report");
        }
    }
    let mut names = BTreeSet::new();
    let mut observation = None;
    for seq in &manifest.evidence.sequences {
        if seq.table_name == "telegram_profile_identity_observations" {
            if seq.table_schema != "public"
                || seq.sequence_schema != "public"
                || seq.column_name != "observation_id"
                || seq.ownership != "i"
                || seq.identity != "d"
                || seq.data_type != "bigint"
                || seq.increment != 1
                || seq.cycle
                || seq.minimum != 1
                || seq.maximum != i64::MAX
                || seq.start != 1
                || seq.cache <= 0
                || !(1..i64::MAX).contains(&seq.last_value)
            {
                bail!("unsupported source observation sequence");
            }
            observation = Some(seq);
            continue;
        }
        require_source_layout(header, seq)?;
        require_allocator(conn, seq).await?;
        if !names.insert(seq.table_name.as_str()) {
            bail!("duplicate serial allocator");
        }
        let r = reports
            .remove(seq.table_name.as_str())
            .context("missing serial report")?;
        let sql = format!(
            "SELECT max({}) FROM {}",
            quote_identifier(&seq.column_name)?,
            quote_identifier(&seq.table_name)?
        );
        let maximum = post_floor_max(conn, &sql).await?;
        if r.source_high_water != seq.last_value
            || r.target_max_id != maximum
            || r.prior_target_floor.is_some_and(|floor| floor < 0)
            || maximum.is_some_and(|m| r.prior_target_floor.is_none_or(|floor| floor < m))
            || r.installed_floor
                != seq
                    .last_value
                    .max(maximum.unwrap_or(0))
                    .max(r.prior_target_floor.unwrap_or(0))
            || !(1..i64::MAX).contains(&r.installed_floor)
            || read_floor(conn, &seq.table_name).await? != Some(r.installed_floor)
        {
            bail!("post-floor serial evidence mismatch");
        }
    }
    if !reports.is_empty() || names.len() != required_count - 1 {
        bail!("serial report inventory mismatch");
    }
    let mut rows = conn
        .query("SELECT name,seq FROM sqlite_sequence", ())
        .await?;
    let mut seen = BTreeSet::new();
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(0)?;
        let value = row.get::<i64>(1)?;
        if !names.contains(name.as_str()) || !seen.insert(name) || !(1..i64::MAX).contains(&value) {
            bail!("unexpected serial floor ledger row");
        }
    }
    if seen.len() != names.len() {
        bail!("incomplete serial floor ledger");
    }
    drop(rows);
    let seq = observation.context("missing observation allocator")?;
    let maximum = post_floor_max(
        conn,
        "SELECT max(observation_id) FROM telegram_profile_identity_observations",
    )
    .await?;
    let first = seq
        .last_value
        .max(maximum.unwrap_or(0))
        .checked_add(1)
        .context("observation sequence exhausted")?;
    if report.observation_source_high_water != seq.last_value
        || report.observation_existing_max != maximum
        || report.observation_first_candidate != first
        || !(1..i64::MAX).contains(&first)
    {
        bail!("post-floor observation evidence mismatch");
    }
    let mut rows=conn.query("SELECT value,is_called,start,inc,min,max,cycle FROM __turso_internal_seq_anatase_profile_observation_ids",()).await?;
    let row = rows
        .next()
        .await?
        .context("missing post-floor observation state")?;
    if (
        row.get::<i64>(0)?,
        row.get::<i64>(1)?,
        row.get::<i64>(2)?,
        row.get::<i64>(3)?,
        row.get::<i64>(4)?,
        row.get::<i64>(5)?,
        row.get::<i64>(6)?,
    ) != (first, 0, first, 1, 1, i64::MAX, 0)
        || rows.next().await?.is_some()
    {
        bail!("post-floor observation sequence state differs");
    }
    Ok(())
}
async fn post_floor_max(conn: &Connection, sql: &str) -> Result<Option<i64>> {
    let mut rows = conn.query(sql, ()).await?;
    let value = match rows
        .next()
        .await?
        .context("missing allocator maximum")?
        .get_value(0)?
    {
        Value::Null => None,
        Value::Integer(n) => Some(n),
        _ => bail!("noninteger allocator maximum"),
    };
    if rows.next().await?.is_some() {
        bail!("multiple allocator maxima")
    };
    Ok(value)
}

pub use crate::core_observation::{upsert_core_observation_in_transaction, CoreObservation};
