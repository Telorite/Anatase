//! Exact, caller-authored native schema manifests. No PostgreSQL DDL
//! translation: snapshot carries only a logical column/key/FK contract;
//! target defaults/CHECK/index definitions must be independently reviewed.
//! Capture from an empty reference file and pin actual stored schema SQL.

use crate::model::{
    quote_identifier, sha256_hex, SnapshotData, SnapshotHeader, TableSchema, TargetKind,
};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use turso::{Connection, Value};
use turso_ast::{Cmd, ColumnConstraint, CreateTableBody, InitDeferredPred, Stmt, TableConstraint};
use turso_parser::parser::Parser;

pub const NATIVE_SCHEMA_FORMAT: &str = "anatase-native-turso-schema-v1";
pub(crate) const NATIVE_META_KEY: &str = "native_schema_manifest_json";
const META_TABLES: &[&str] = &[
    "_turso_migration_meta",
    "_turso_migration_batches",
    "_turso_migration_applied_changes",
    "_turso_migration_tombstones",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaObject {
    pub kind: String,
    pub name: String,
    pub table_name: String,
    pub sql: Option<String>,
}

/// Only the exact authored manual moderation subset may stage a nullable
/// immediate self-reference. Existing v1 manifests omit this field and
/// retain identical serialized evidence/checksum. Unknown policies refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeImportPolicy {
    ManualModerationV1,
    /// Exact 64-table actual source union, direct-final only.
    UnifiedDataV1,
    /// Distinct generation-fenced selected archive+QR/Gemma2 source.
    Gemma2GenerationV2,
    /// Exact 65-table union including private Gemma2 generation clock.
    UnifiedDataGemma2V2,
    /// Distinct selected Ask source including the durable delivery ledger.
    AskDeliveryV2,
    /// Distinct source epoch with report delivery uncertainty fence.
    ReportDeliveryV2,
    /// Exact 66-table full coherent Gemma, Ask and report correction epoch.
    UnifiedCompositeV2,
    UnifiedCompositeVoiceV3,
    /// Exact 67-table ordered reaction source. Direct-final only, never serving.
    UnifiedCompositeVoiceV3OrderedReactionsV1,
    /// Exact 79-table offline rules storage domain. Direct-final only.
    UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
    /// Storage-only new claim token epoch, distinct from historical RulesV1.
    UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSchemaEvidence {
    pub format: String,
    pub source_schema: String,
    pub source_tables: Vec<TableSchema>,
    pub objects: Vec<SchemaObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_policy: Option<NativeImportPolicy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSchemaManifest {
    pub evidence: NativeSchemaEvidence,
    pub sha256: String,
}

impl NativeSchemaManifest {
    fn new(evidence: NativeSchemaEvidence) -> Result<Self> {
        let sha256 = sha256_hex(&[&serde_json::to_vec(&evidence)?]);
        Ok(Self { evidence, sha256 })
    }
    pub fn validate(&self) -> Result<()> {
        if self.evidence.format != NATIVE_SCHEMA_FORMAT
            || self.sha256 != sha256_hex(&[&serde_json::to_vec(&self.evidence)?])
        {
            bail!("invalid native schema manifest format or checksum");
        }
        validate_import_policy(
            self.evidence.import_policy,
            &self.evidence.source_tables,
            &self.evidence.objects,
        )?;
        Ok(())
    }
    pub(crate) fn require_source(&self, snapshot: &SnapshotData) -> Result<()> {
        self.require_header(&snapshot.header)
    }
    pub(crate) fn require_header(&self, header: &SnapshotHeader) -> Result<()> {
        self.validate()?;
        if self.evidence.source_schema != header.source_schema
            || self.evidence.source_tables != header.tables
        {
            bail!("native schema manifest does not match snapshot source schema");
        }
        Ok(())
    }
}

fn text(v: Value) -> Result<String> {
    match v {
        Value::Text(s) => Ok(s),
        _ => bail!("expected native schema text value"),
    }
}
fn integer(v: Value) -> Result<i64> {
    match v {
        Value::Integer(n) => Ok(n),
        _ => bail!("expected native schema integer value"),
    }
}

pub(crate) async fn read_objects(conn: &Connection) -> Result<(Vec<SchemaObject>, usize)> {
    let mut rows = conn
        .query(
            "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name",
            (),
        )
        .await?;
    let mut entries = Vec::new();
    let mut meta_tables = 0;
    while let Some(row) = rows.next().await? {
        let kind = text(row.get_value(0)?)?;
        let name = text(row.get_value(1)?)?;
        let table_name = text(row.get_value(2)?)?;
        let sql = match row.get_value(3)? {
            Value::Text(s) => Some(s),
            Value::Null => None,
            _ => bail!("unexpected native schema SQL value"),
        };
        // Exclude only the exact migration-owned tables and their automatic
        // indexes, never arbitrary user objects under a similar prefix.
        if kind == "table" && META_TABLES.contains(&name.as_str()) {
            meta_tables += 1;
            continue;
        }
        if kind == "index"
            && META_TABLES.contains(&table_name.as_str())
            && sql.is_none()
            && name.starts_with("sqlite_autoindex_")
        {
            continue;
        }
        entries.push(SchemaObject {
            kind,
            name,
            table_name,
            sql,
        });
    }
    Ok((entries, meta_tables))
}

fn expected_type(k: TargetKind) -> &'static str {
    match k {
        TargetKind::Integer | TargetKind::BooleanAsInteger => "INTEGER",
        TargetKind::Text => "TEXT",
        TargetKind::Blob => "BLOB",
    }
}

async fn validate_table(
    conn: &Connection,
    table: &TableSchema,
    ddl: &str,
    manual_self: bool,
) -> Result<()> {
    // Action-bearing native DDL is safe for insert-only direct-final
    // import; ordinary replay still rejects delete actions. The bounded
    // separate cascade rehearsal proves exact implicit effects.
    if table.foreign_keys.iter().any(|f| {
        !f.on_update.eq_ignore_ascii_case("NO ACTION")
            || !matches!(
                f.on_delete.to_ascii_uppercase().as_str(),
                "NO ACTION" | "CASCADE" | "SET NULL" | "RESTRICT"
            )
    }) {
        bail!("native stage does not support source ON UPDATE actions or ON DELETE SET DEFAULT");
    }
    let mut p = Parser::new(ddl.as_bytes());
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
    })) = p
        .next_cmd()
        .map_err(|e| anyhow::anyhow!("target DDL parse failed: {e}"))?
    else {
        bail!("native schema must use ordinary table definitions");
    };
    if tbl_name.name.as_str() != table.name
        || options.contains_without_rowid()
        || p.next_cmd()
            .map_err(|e| anyhow::anyhow!("target DDL parse failed: {e}"))?
            .is_some()
    {
        bail!("unsupported native table options");
    }
    // Parent-first insert-only imports can preserve actual immediate
    // cross-table FK constraints. Self-FKs need deferral because a row may
    // reference a later row within the single table batch. Replay keeps
    // its original all-deferred gate separately.
    let require_deferred = !manual_self
        && table
            .foreign_keys
            .iter()
            .any(|fk| fk.ref_table == table.name);
    let mut native_fk_count = 0usize;
    for col in &columns {
        for c in &col.constraints {
            match &c.constraint {
                ColumnConstraint::Generated { .. } | ColumnConstraint::Identity(_) => bail!(
                    "native stage does not support generated columns or named identity allocators"
                ),
                ColumnConstraint::ForeignKey { defer_clause, .. } => {
                    native_fk_count += 1;
                    if require_deferred
                        && !defer_clause.as_ref().is_some_and(|d| {
                            d.deferrable
                                && d.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
                        })
                    {
                        bail!("native self-FK table must use initially deferred FKs");
                    }
                }
                _ => {}
            }
        }
    }
    for c in &constraints {
        if let TableConstraint::ForeignKey { defer_clause, .. } = &c.constraint {
            native_fk_count += 1;
            if require_deferred
                && !defer_clause.as_ref().is_some_and(|d| {
                    d.deferrable && d.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
                })
            {
                bail!("native self-FK table must use initially deferred FKs");
            }
        }
    }
    if native_fk_count != table.foreign_keys.len() {
        bail!("native FK count differs from source logical contract");
    }
    let sql = format!("PRAGMA table_info({})", quote_identifier(&table.name)?);
    let mut rows = conn.query(&sql, ()).await?;
    let mut seen = BTreeSet::new();
    let mut pk = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let name = text(row.get_value(1)?)?;
        let source = table.column(&name).context("extra native column")?;
        if !seen.insert(name.clone()) {
            bail!("duplicate native column");
        }
        let ty = text(row.get_value(2)?)?;
        let notnull = integer(row.get_value(3)?)? != 0;
        let key_order = integer(row.get_value(5)?)?;
        if !ty.eq_ignore_ascii_case(expected_type(source.target))
            || (notnull || key_order > 0)
                != (!source.nullable || table.primary_key.contains(&source.name))
        {
            bail!(
                "native column shape differs from source logical contract: {}.{}",
                table.name,
                name
            );
        }
        if key_order > 0 && pk.insert(key_order, name).is_some() {
            bail!("duplicate native PK ordinal");
        }
    }
    if seen.len() != table.columns.len()
        || pk.into_values().collect::<Vec<_>>() != table.primary_key
    {
        bail!("native column/PK shape differs from source logical contract");
    }
    // A native PK on a normal rowid table only implies NOT NULL for an
    // INTEGER alias. Other key columns must actually declare NOT NULL.
    for col in &columns {
        if table.primary_key.iter().any(|k| k == col.col_name.as_str()) {
            let explicit_nonnull = col.constraints.iter().any(|c| {
                matches!(
                    c.constraint,
                    ColumnConstraint::NotNull {
                        nullable: false,
                        ..
                    }
                )
            });
            let integer_alias = table.primary_key.len() == 1
                && col.col_type.as_ref().is_some_and(|t| {
                    t.name.eq_ignore_ascii_case("INTEGER") && t.size.is_none() && !t.is_array()
                })
                && col.constraints.iter().any(|c| {
                    matches!(
                        c.constraint,
                        ColumnConstraint::PrimaryKey {
                            order: None | Some(turso_ast::SortOrder::Asc),
                            ..
                        }
                    )
                });
            if !explicit_nonnull && !integer_alias {
                bail!("native PK column can admit NULL");
            }
        }
    }
    // Require each source UNIQUE constraint in the real native index
    // inventory. Additional curated indexes are pinned by the manifest.
    let mut unique = BTreeSet::new();
    let sql = format!("PRAGMA index_list({})", quote_identifier(&table.name)?);
    let mut indexes = conn.query(&sql, ()).await?;
    let mut names = Vec::new();
    while let Some(row) = indexes.next().await? {
        if integer(row.get_value(2)?)? == 1 && integer(row.get_value(4)?)? == 0 {
            names.push(text(row.get_value(1)?)?);
        }
    }
    drop(indexes);
    for name in names {
        let sql = format!("PRAGMA index_info({})", quote_identifier(&name)?);
        let mut rows = conn.query(&sql, ()).await?;
        let mut cols = Vec::new();
        let mut plain = true;
        while let Some(row) = rows.next().await? {
            match row.get_value(2)? {
                Value::Text(s) => cols.push(s),
                _ => plain = false,
            }
        }
        if plain {
            unique.insert(cols);
        }
    }
    for key in &table.uniques {
        if !unique.contains(key) && key != &table.primary_key {
            bail!("native unique constraint missing for {}", table.name);
        }
    }
    // The exact authored Ask delivery DDL deliberately uses REFERENCES
    // ask_gateway_invocations without a referenced column list. Resolve an
    // implied FK only for this known versioned table using the independently
    // observed native parent's complete PK order; no general FK relaxation.
    let ask_parent_pk = if table.name == "ask_gateway_delivery" {
        let mut pk = BTreeMap::new();
        let mut rows = conn
            .query("PRAGMA table_info(ask_gateway_invocations)", ())
            .await?;
        while let Some(row) = rows.next().await? {
            let ordinal = integer(row.get_value(5)?)?;
            if ordinal > 0 && pk.insert(ordinal, text(row.get_value(1)?)?).is_some() {
                bail!("malformed native Ask parent PK");
            }
        }
        let ordered = pk.into_iter().collect::<Vec<_>>();
        if ordered
            != vec![
                (1, "instance_id".to_string()),
                (2, "chat_id".to_string()),
                (3, "message_id".to_string()),
            ]
        {
            bail!("native Ask parent PK differs from authored implicit FK");
        }
        Some(
            ordered
                .into_iter()
                .map(|(_, name)| name)
                .collect::<Vec<_>>(),
        )
    } else {
        None
    };
    let sql = format!(
        "PRAGMA foreign_key_list({})",
        quote_identifier(&table.name)?
    );
    let mut rows = conn.query(&sql, ()).await?;
    type FkShape = (String, Vec<String>, Vec<String>, String, String);
    let mut keys: BTreeMap<i64, FkShape> = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let id = integer(row.get_value(0)?)?;
        let seq = integer(row.get_value(1)?)?;
        let target = text(row.get_value(2)?)?;
        let from = text(row.get_value(3)?)?;
        let to = match row.get_value(4)? {
            Value::Null if target == "ask_gateway_invocations" && ask_parent_pk.is_some() => {
                ask_parent_pk
                    .as_ref()
                    .and_then(|pk| usize::try_from(seq).ok().and_then(|i| pk.get(i)))
                    .context("invalid native implicit Ask FK ordinal")?
                    .clone()
            }
            v => text(v)?,
        };
        let update = text(row.get_value(5)?)?.to_ascii_uppercase();
        let delete = text(row.get_value(6)?)?.to_ascii_uppercase();
        let entry = keys.entry(id).or_insert((
            target.clone(),
            vec![],
            vec![],
            update.clone(),
            delete.clone(),
        ));
        if seq != entry.1.len() as i64
            || entry.0 != target
            || entry.3 != update
            || entry.4 != delete
        {
            bail!("malformed native FK shape");
        }
        entry.1.push(from);
        entry.2.push(to);
    }
    let mut actual: Vec<_> = keys.into_values().collect();
    actual.sort();
    let mut expected: Vec<_> = table
        .foreign_keys
        .iter()
        .map(|f| {
            (
                f.ref_table.clone(),
                f.columns.clone(),
                f.ref_columns.clone(),
                f.on_update.to_ascii_uppercase(),
                f.on_delete.to_ascii_uppercase(),
            )
        })
        .collect();
    expected.sort();
    if actual != expected {
        bail!("native FK shape differs from source logical contract")
    }
    Ok(())
}

/// Exact authored DDL comparison for the *only* immediate-self staging
/// policy. The frozen literal has no semicolons in strings; actual SQL is
/// tokenized preserving quoted literals rather than lowercasing their values.
/// No extra UNIQUE/CHECK/index/trigger or other table shape is admitted.
pub(crate) fn strict_ddl_tokens(sql: &str) -> Result<Vec<String>> {
    let mut chars = sql.trim().trim_end_matches(';').chars().peekable();
    let mut out = Vec::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        if matches!(c, '\'' | '"') {
            let mut token = String::from(c);
            let mut closed = false;
            while let Some(n) = chars.next() {
                token.push(n);
                if n == c {
                    if chars.peek() == Some(&c) {
                        token.push(chars.next().unwrap());
                    } else {
                        closed = true;
                        break;
                    }
                }
            }
            if !closed {
                bail!("unterminated quoted DDL token");
            }
            out.push(token);
        } else if c.is_ascii_alphanumeric() || c == '_' {
            let mut word = String::from(c.to_ascii_lowercase());
            while chars
                .peek()
                .is_some_and(|n| n.is_ascii_alphanumeric() || *n == '_')
            {
                word.push(chars.next().unwrap().to_ascii_lowercase());
            }
            out.push(word);
        } else {
            out.push(c.to_string());
        }
    }
    Ok(out)
}
/// Require the literal authored schema for a narrow direct-final domain.
pub(crate) fn require_authored_domain_objects(
    objects: &[SchemaObject],
    names: &BTreeSet<&str>,
    ddl: &str,
) -> Result<()> {
    let authored = ddl
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let expected = authored
        .split(';')
        .filter(|s| !s.trim().is_empty())
        .map(strict_ddl_tokens)
        .collect::<Result<BTreeSet<_>>>()?;
    let actual = objects
        .iter()
        .filter(|o| {
            (o.kind == "table" && names.contains(o.name.as_str()))
                || (o.kind == "index" && names.contains(o.table_name.as_str()) && o.sql.is_some())
        })
        .map(|o| strict_ddl_tokens(o.sql.as_deref().context("missing authored domain DDL")?))
        .collect::<Result<Vec<_>>>()?;
    let actual_len = actual.len();
    let actual = actual.into_iter().collect::<BTreeSet<_>>();
    if actual_len != expected.len() || actual != expected {
        // Schema identifiers only, never source rows or values. Preserve the
        // exact strict token comparison; report changed/missing object names
        // so an authored canonical SQL mismatch is actionable.
        fn object_name(tokens: &[String]) -> String {
            let end = if tokens.get(1).is_some_and(|s| s == "unique") {
                4
            } else {
                3
            };
            let end = if tokens.get(end - 1).is_some_and(|s| s == "if") {
                end + 3
            } else {
                end
            };
            tokens
                .iter()
                .take(end)
                .cloned()
                .collect::<Vec<_>>()
                .join(" ")
        }
        let missing: Vec<_> = expected
            .difference(&actual)
            .map(|t| object_name(t))
            .take(16)
            .collect();
        let unexpected: Vec<_> = actual
            .difference(&expected)
            .map(|t| object_name(t))
            .take(16)
            .collect();
        bail!("authored domain requires exact native DDL and indexes (expected={}, actual={}, missing_or_changed={missing:?}, unexpected_or_changed={unexpected:?})", expected.len(), actual_len);
    }
    Ok(())
}
fn validate_manual_moderation_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    let expected_names = [
        "manual_moderation_actions",
        "manual_moderation_batches",
        "manual_moderation_events",
        "manual_moderation_operations",
        "manual_sender_chat_operations",
    ];
    let names = source_tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<BTreeSet<_>>();
    if names.len() != source_tables.len() || names != expected_names.into_iter().collect() {
        bail!("manual moderation policy requires exact five-table source set");
    }
    let actions = source_tables
        .iter()
        .find(|t| t.name == "manual_moderation_actions")
        .context("missing manual moderation actions")?;
    if actions.primary_key != ["id"]
        || !actions
            .column("id")
            .is_some_and(|c| c.target == TargetKind::Integer && !c.nullable)
        || !actions
            .column("supersedes_action_id")
            .is_some_and(|c| c.target == TargetKind::Integer && c.nullable)
    {
        bail!("manual moderation policy requires exact nullable self pointer and integer PK");
    }
    let self_fks = source_tables
        .iter()
        .flat_map(|t| {
            t.foreign_keys
                .iter()
                .filter(move |f| f.ref_table == t.name)
                .map(move |f| (t, f))
        })
        .collect::<Vec<_>>();
    if self_fks.len() != 1
        || self_fks[0].0.name != "manual_moderation_actions"
        || self_fks[0].1.columns != ["supersedes_action_id"]
        || self_fks[0].1.ref_columns != ["id"]
        || !self_fks[0].1.on_delete.eq_ignore_ascii_case("NO ACTION")
        || !self_fks[0].1.on_update.eq_ignore_ascii_case("NO ACTION")
    {
        bail!("manual moderation policy requires exact immediate nullable self-FK shape");
    }
    let authored = include_str!("../real-schema/manual_moderation_snapshot_native.sql")
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let expected = authored
        .split(';')
        .filter(|s| !s.trim().is_empty())
        .map(strict_ddl_tokens)
        .collect::<Result<BTreeSet<_>>>()?;
    let actual = objects
        .iter()
        .filter(|o| {
            (o.kind == "table" && names.contains(o.name.as_str()))
                || (o.kind == "index" && names.contains(o.table_name.as_str()) && o.sql.is_some())
        })
        .map(|o| {
            strict_ddl_tokens(
                o.sql
                    .as_deref()
                    .context("missing manual moderation schema SQL")?,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    if actual.len() != expected.len() || actual.into_iter().collect::<BTreeSet<_>>() != expected {
        bail!("manual moderation policy requires exact authored native DDL and indexes");
    }
    Ok(())
}

/// Pin the entire actual source union and exactly one supported self-FK.
/// No automatic admission of arbitrary extra tables/objects.
#[derive(Deserialize)]
struct UnifiedTopology {
    physical_fk_edges: Vec<(String, String, String)>,
    owned_sequence_columns: Vec<(String, String)>,
}
#[derive(Deserialize)]
struct UnifiedCatalog {
    tables: Vec<UnifiedCatalogTable>,
}
#[derive(Deserialize)]
struct UnifiedCatalogTable {
    name: String,
}

pub(crate) fn unified_sequence_columns() -> Result<BTreeSet<(String, String)>> {
    let t: UnifiedTopology =
        serde_json::from_str(include_str!("../real-schema/unified-source-topology.json"))?;
    Ok(t.owned_sequence_columns.into_iter().collect())
}

fn validate_unified_data_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
    gemma_v2: bool,
    composite: bool,
    voice_v3: bool,
    ordered_reactions: bool,
) -> Result<()> {
    let cat: UnifiedCatalog =
        serde_json::from_str(include_str!("../real-schema/unified-source-contract.json"))?;
    let mut expected: BTreeSet<_> = cat.tables.iter().map(|t| t.name.as_str()).collect();
    if gemma_v2 {
        expected.insert("telegram_gemma2_claim_clock");
    }
    if composite {
        expected.insert("ask_gateway_delivery");
    }
    if ordered_reactions {
        expected.insert("telegram_message_reaction_state");
        validate_ordered_reaction_source_schema(source_tables)?;
    }
    let count = if ordered_reactions {
        67
    } else if composite {
        66
    } else if gemma_v2 {
        65
    } else {
        64
    };
    let names: BTreeSet<_> = source_tables.iter().map(|t| t.name.as_str()).collect();
    if expected.len() != count
        || names != expected
        || source_tables.len() != count
        || source_tables.iter().any(|t| t.schema != "public")
    {
        bail!("unified policy requires exact public {count}-table source union");
    }
    let topology: UnifiedTopology =
        serde_json::from_str(include_str!("../real-schema/unified-source-topology.json"))?;
    let actual = source_tables
        .iter()
        .flat_map(|t| {
            t.foreign_keys
                .iter()
                .map(move |f| (t.name.clone(), f.ref_table.clone(), f.name.clone()))
        })
        .collect::<BTreeSet<_>>();
    let mut expected_fks: BTreeSet<_> = topology.physical_fk_edges.into_iter().collect();
    if composite {
        expected_fks.insert((
            "ask_gateway_delivery".into(),
            "ask_gateway_invocations".into(),
            "ask_gateway_delivery_instance_id_chat_id_message_id_fkey".into(),
        ));
    }
    if actual != expected_fks || actual.len() != if composite { 32 } else { 31 } {
        bail!("unified source physical FK topology drift");
    }
    let self_tables: Vec<_> = source_tables
        .iter()
        .filter(|t| t.foreign_keys.iter().any(|f| f.ref_table == t.name))
        .collect();
    if self_tables.len() != 1 || self_tables[0].name != "manual_moderation_actions" {
        bail!("unified source self-FK drift");
    }
    let manual_names = [
        "manual_moderation_actions",
        "manual_moderation_batches",
        "manual_moderation_events",
        "manual_moderation_operations",
        "manual_sender_chat_operations",
    ];
    let manual: Vec<_> = source_tables
        .iter()
        .filter(|t| manual_names.contains(&t.name.as_str()))
        .cloned()
        .collect();
    validate_manual_moderation_policy(&manual, objects)?;
    require_authored_domain_objects(
        objects,
        &names,
        if ordered_reactions {
            include_str!("../real-schema/composite_voice_v3_ordered_reactions_v1_native.sql")
        } else if voice_v3 {
            include_str!("../real-schema/composite_voice_v3_native.sql")
        } else if composite {
            include_str!("../real-schema/composite_v2_native.sql")
        } else if gemma_v2 {
            include_str!("../real-schema/gemma2_v2_unified_native.sql")
        } else {
            include_str!("../real-schema/unified_snapshot_native.sql")
        },
    )
}

fn validate_gemma2_selected_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    let cat: UnifiedCatalog = serde_json::from_str(include_str!(
        "../real-schema/combined-qr-gemma2-source-contract.json"
    ))?;
    let mut expected: BTreeSet<_> = cat.tables.iter().map(|t| t.name.as_str()).collect();
    expected.insert("telegram_gemma2_claim_clock");
    let names: BTreeSet<_> = source_tables.iter().map(|t| t.name.as_str()).collect();
    if expected.len() != 20
        || names != expected
        || source_tables.len() != 20
        || source_tables.iter().any(|t| t.schema != "public")
    {
        bail!("Gemma2 generation policy requires exact public twenty-table source set");
    }
    require_authored_domain_objects(
        objects,
        &names,
        include_str!("../real-schema/gemma2_v2_selected_native.sql"),
    )
}

fn validate_ask_delivery_v2_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    let archive: UnifiedCatalog = serde_json::from_str(include_str!(
        "../real-schema/combined-url-source-contract.json"
    ))?;
    let ask: UnifiedCatalog = serde_json::from_str(include_str!(
        "../real-schema/ask-storage-source-contract.json"
    ))?;
    let expected: BTreeSet<_> = archive
        .tables
        .iter()
        .chain(ask.tables.iter())
        .map(|t| t.name.as_str())
        .chain(["voice_transcription_jobs", "ask_gateway_delivery"])
        .collect();
    let names: BTreeSet<_> = source_tables.iter().map(|t| t.name.as_str()).collect();
    if expected.len() != 26
        || names != expected
        || source_tables.len() != 26
        || source_tables.iter().any(|t| t.schema != "public")
    {
        bail!("Ask delivery v2 requires exact public twenty-six-table selected source set");
    }
    require_authored_domain_objects(
        objects,
        &names,
        include_str!("../real-schema/combined_ask_delivery_v2_native.sql"),
    )
}

fn validate_report_delivery_v2_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    let contract: UnifiedCatalog = serde_json::from_str(include_str!(
        "../real-schema/moderation-reports-source-contract.json"
    ))?;
    let expected: BTreeSet<_> = contract.tables.iter().map(|t| t.name.as_str()).collect();
    let names: BTreeSet<_> = source_tables.iter().map(|t| t.name.as_str()).collect();
    if names != expected
        || source_tables.len() != 6
        || source_tables.iter().any(|t| t.schema != "public")
    {
        bail!("report delivery v2 requires exact six-table source set");
    }
    require_authored_domain_objects(
        objects,
        &names,
        include_str!("../real-schema/moderation_reports_v2_native.sql"),
    )
}

// The ordered receipt is a separate source epoch, not an extension of a
// previously admitted 66-table receipt. Pin the new state and metadata.
fn validate_ordered_reaction_source_schema(source_tables: &[TableSchema]) -> Result<()> {
    use crate::model::TargetKind;
    let state = source_tables
        .iter()
        .find(|t| t.name == "telegram_message_reaction_state")
        .context("missing authoritative reaction state relation")?;
    let fields = [
        ("chat_id", "bigint", "int8", TargetKind::Integer),
        ("message_id", "integer", "int4", TargetKind::Integer),
        ("actor_kind", "integer", "int4", TargetKind::Integer),
        ("actor_id", "bigint", "int8", TargetKind::Integer),
        (
            "event_at",
            "timestamp with time zone",
            "timestamptz",
            TargetKind::Text,
        ),
        ("origin", "integer", "int4", TargetKind::Integer),
        ("bot_id", "bigint", "int8", TargetKind::Integer),
        ("source_id", "bigint", "int8", TargetKind::Integer),
        ("reactions", "jsonb", "jsonb", TargetKind::Text),
        ("total_count", "bigint", "int8", TargetKind::Integer),
    ];
    if state.columns.len() != fields.len()
        || state.primary_key != ["chat_id", "message_id", "actor_kind", "actor_id"]
        || !state.foreign_keys.is_empty()
        || state
            .columns
            .iter()
            .zip(fields)
            .any(|(c, (name, ty, udt, target))| {
                c.name != name
                    || c.data_type != ty
                    || c.udt_name != udt
                    || c.nullable
                    || c.target != target
            })
    {
        bail!("ordered reaction state source schema drift");
    }
    for name in [
        "telegram_message_reactions",
        "telegram_message_reaction_counts",
    ] {
        let t = source_tables
            .iter()
            .find(|t| t.name == name)
            .context("missing reaction source")?;
        for key in ["reaction_bot_id", "reaction_update_id"] {
            if !t.column(key).is_some_and(|c| {
                c.data_type == "bigint"
                    && c.udt_name == "int8"
                    && c.nullable
                    && c.target == TargetKind::Integer
            }) {
                bail!("ordered reaction source metadata drift");
            }
        }
    }
    Ok(())
}

// Closed 79-table catalogue from independently exported, actual synthetic PG16
// migrations. Compare every table's source columns, types, key order, unique
// constraints and FK topology; a count or presence of tables cannot admit it.
pub(crate) fn authored_ordered_rules_source_catalogue() -> Result<Vec<TableSchema>> {
    Ok(serde_json::from_str(include_str!(
        "../real-schema/unified-ordered-rules-v1-source-contract.json"
    ))?)
}

fn validate_exact_ordered_rules_catalogue(
    source_tables: &[TableSchema],
    expected: Vec<TableSchema>,
) -> Result<()> {
    let expected_map: BTreeMap<_, _> = expected.iter().map(|t| (t.name.as_str(), t)).collect();
    let actual_map: BTreeMap<_, _> = source_tables.iter().map(|t| (t.name.as_str(), t)).collect();
    if expected.len() != 79
        || expected_map.len() != 79
        || source_tables.len() != 79
        || actual_map != expected_map
    {
        bail!(
            "ordered rules direct-final source catalogue differs from the exact authored profile"
        );
    }
    validate_ordered_reaction_source_schema(source_tables)?;
    Ok(())
}

pub(crate) fn validate_ordered_rules_source_catalogue(source_tables: &[TableSchema]) -> Result<()> {
    validate_exact_ordered_rules_catalogue(
        source_tables,
        authored_ordered_rules_source_catalogue()?,
    )
}

/// Independent schema delta from immutable historical V1. This describes exactly
/// the additive canonical PostgreSQL migration; a discovered real PG catalogue
/// must match the new contract, not be coerced into old V1 provenance.
pub(crate) fn authored_ordered_rules_avatar_claim_v2_source_catalogue() -> Result<Vec<TableSchema>>
{
    let mut expected = authored_ordered_rules_source_catalogue()?;
    let table = expected
        .iter_mut()
        .find(|t| t.name == "spammer_avatar_embeddings")
        .context("historical avatar source is missing")?;
    if table.column("claim_token").is_some() {
        bail!("historical avatar schema unexpectedly changed");
    }
    table.columns.push(crate::model::ColumnSchema {
        name: "claim_token".into(),
        data_type: "uuid".into(),
        udt_name: "uuid".into(),
        nullable: true,
        target: TargetKind::Text,
    });
    Ok(expected)
}

fn validate_ordered_rules_policy(
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
    avatar_claim_v2: bool,
) -> Result<()> {
    let ddl = if avatar_claim_v2 {
        validate_exact_ordered_rules_catalogue(
            source_tables,
            authored_ordered_rules_avatar_claim_v2_source_catalogue()?,
        )?;
        include_str!("../real-schema/unified_ordered_rules_avatar_claim_v2_native.sql")
    } else {
        validate_ordered_rules_source_catalogue(source_tables)?;
        include_str!("../real-schema/unified_ordered_rules_v1_native.sql")
    };
    let manual: Vec<_> = source_tables
        .iter()
        .filter(|t| {
            matches!(
                t.name.as_str(),
                "manual_moderation_actions"
                    | "manual_moderation_batches"
                    | "manual_moderation_events"
                    | "manual_moderation_operations"
                    | "manual_sender_chat_operations"
            )
        })
        .cloned()
        .collect();
    validate_manual_moderation_policy(&manual, objects)?;
    let names = source_tables.iter().map(|t| t.name.as_str()).collect();
    require_authored_domain_objects(objects, &names, ddl)
}

pub(crate) fn ordered_rules_sequence_columns() -> Result<BTreeSet<(String, String)>> {
    let mut expected = unified_sequence_columns()?;
    for t in ["rule_audit_log", "rule_outbox", "rule_rewards"] {
        if !expected.insert((t.into(), "id".into())) {
            bail!("rules sequence inventory collision");
        }
    }
    if expected.len() != 36 {
        bail!("rules sequence inventory mismatch");
    }
    Ok(expected)
}

fn validate_import_policy(
    policy: Option<NativeImportPolicy>,
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    let avatar_claim_v2 = policy
        == Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2);
    let has_avatar_claim = source_tables
        .iter()
        .any(|t| t.name == "spammer_avatar_embeddings" && t.column("claim_token").is_some());
    if has_avatar_claim != avatar_claim_v2 {
        bail!("avatar claim schema requires explicit matching versioned import policy");
    }
    let rules_policy = avatar_claim_v2
        || policy == Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1);
    let ordered_policy = policy
        == Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1)
        || rules_policy;
    let ordered_source = source_tables.iter().any(|t| {
        t.name == "telegram_message_reaction_state"
            || (matches!(
                t.name.as_str(),
                "telegram_message_reactions" | "telegram_message_reaction_counts"
            ) && (t.column("reaction_bot_id").is_some()
                || t.column("reaction_update_id").is_some()))
    });
    if ordered_source != ordered_policy {
        bail!("ordered reaction source requires its explicit versioned import policy");
    }
    let rules_source = source_tables.iter().any(|t| {
        t.name.starts_with("rule_")
            || (t.name == "telegram_update_inbox" && t.column("admission_version").is_some())
    });
    if rules_policy != (ordered_source && rules_source) {
        bail!("ordered rules source requires its exact versioned direct-final policy");
    }
    let has_generation_schema = source_tables.iter().any(|t| {
        t.name == "telegram_gemma2_claim_clock"
            || (t.name == "telegram_message_embeddings_gemma2"
                && t.column("claim_generation").is_some())
    });
    if has_generation_schema
        != matches!(
            policy,
            Some(
                NativeImportPolicy::Gemma2GenerationV2
                    | NativeImportPolicy::UnifiedDataGemma2V2
                    | NativeImportPolicy::UnifiedCompositeV2
                    | NativeImportPolicy::UnifiedCompositeVoiceV3
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        )
    {
        bail!("Gemma2 generation schema requires explicit matching versioned import policy");
    }
    let has_ledger = source_tables
        .iter()
        .any(|t| t.name == "ask_gateway_delivery");
    if has_ledger
        != matches!(
            policy,
            Some(
                NativeImportPolicy::AskDeliveryV2
                    | NativeImportPolicy::UnifiedCompositeV2
                    | NativeImportPolicy::UnifiedCompositeVoiceV3
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        )
    {
        bail!("Ask delivery ledger requires explicit matching versioned import policy");
    }
    let has_report_v2 = objects.iter().any(|o| {
        o.kind == "table"
            && o.name == "telegram_report_deliveries"
            && o.sql.as_deref().is_some_and(|sql| {
                sql.contains("'delivery_unknown'")
                    || sql.contains("'accepted_unaddressable'")
                    || sql.contains("'sending'")
            })
    });
    if has_report_v2
        != matches!(
            policy,
            Some(
                NativeImportPolicy::ReportDeliveryV2
                    | NativeImportPolicy::UnifiedCompositeV2
                    | NativeImportPolicy::UnifiedCompositeVoiceV3
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        )
    {
        bail!("report delivery v2 schema requires explicit matching versioned import policy");
    }
    let voice = source_tables
        .iter()
        .find(|t| t.name == "voice_transcription_jobs");
    let source_v3 = voice.is_some_and(|t| {
        t.column("full_text_delivery_state").is_some() || t.column("full_text_message_id").is_some()
    });
    let target_v3 = objects.iter().any(|o| {
        o.kind == "table"
            && o.name == "voice_transcription_jobs"
            && o.sql.as_deref().is_some_and(|q| {
                q.contains("full_text_delivery_state") || q.contains("full_text_message_id")
            })
    });
    let policy_v3 = policy == Some(NativeImportPolicy::UnifiedCompositeVoiceV3) || ordered_policy;
    if source_v3 != policy_v3
        || target_v3 != policy_v3
        || policy_v3
            && !voice.is_some_and(|t| {
                t.column("full_text_delivery_state").is_some_and(|c| {
                    c.data_type == "text"
                        && c.udt_name == "text"
                        && c.nullable
                        && c.target == crate::model::TargetKind::Text
                }) && t.column("full_text_message_id").is_some_and(|c| {
                    c.data_type == "integer"
                        && c.udt_name == "int4"
                        && c.nullable
                        && c.target == crate::model::TargetKind::Integer
                })
            })
    {
        bail!("voice document schema requires exact explicit matching v3 import policy");
    }
    match policy {
        None => Ok(()),
        Some(NativeImportPolicy::ManualModerationV1) => {
            validate_manual_moderation_policy(source_tables, objects)
        }
        Some(NativeImportPolicy::UnifiedDataV1) => {
            validate_unified_data_policy(source_tables, objects, false, false, false, false)
        }
        Some(NativeImportPolicy::Gemma2GenerationV2) => {
            validate_gemma2_selected_policy(source_tables, objects)
        }
        Some(NativeImportPolicy::UnifiedDataGemma2V2) => {
            validate_unified_data_policy(source_tables, objects, true, false, false, false)
        }
        Some(NativeImportPolicy::AskDeliveryV2) => {
            validate_ask_delivery_v2_policy(source_tables, objects)
        }
        Some(NativeImportPolicy::ReportDeliveryV2) => {
            validate_report_delivery_v2_policy(source_tables, objects)
        }
        Some(NativeImportPolicy::UnifiedCompositeV2) => {
            validate_unified_data_policy(source_tables, objects, true, true, false, false)
        }
        Some(NativeImportPolicy::UnifiedCompositeVoiceV3) => {
            validate_unified_data_policy(source_tables, objects, true, true, true, false)
        }
        Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1) => {
            validate_unified_data_policy(source_tables, objects, true, true, true, true)
        }
        Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1) => {
            validate_ordered_rules_policy(source_tables, objects, false)
        }
        Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2) => {
            validate_ordered_rules_policy(source_tables, objects, true)
        }
    }
}

pub(crate) async fn validate_objects(
    conn: &Connection,
    source_tables: &[TableSchema],
    objects: &[SchemaObject],
    policy: Option<NativeImportPolicy>,
) -> Result<()> {
    validate_import_policy(policy, source_tables, objects)?;
    let names: BTreeSet<_> = source_tables.iter().map(|t| t.name.as_str()).collect();
    if names.len() != source_tables.len()
        || source_tables.iter().any(|t| {
            t.foreign_keys
                .iter()
                .any(|f| !names.contains(f.ref_table.as_str()))
        })
    {
        bail!("native source table selection is not a unique closed FK set");
    }
    crate::model::topological_order(source_tables)?;

    let mut tables = BTreeSet::new();
    for obj in objects {
        match obj.kind.as_str() {
            "table" if names.contains(obj.name.as_str()) => {
                tables.insert(obj.name.as_str());
            }
            "table" if obj.name == "sqlite_sequence" => {}
            "table"
                if source_tables.iter().any(|t| {
                    obj.name
                        == format!(
                            "__turso_internal_seq___turso_internal_autoincrement_{}",
                            t.name
                        )
                }) => {}
            "index" if names.contains(obj.table_name.as_str()) => {}
            _ => bail!(
                "unsupported or extra native schema object {} ({})",
                obj.name,
                obj.kind
            ),
        }
    }
    if tables != names {
        bail!("native schema table set differs from selected source tables");
    }
    for table in source_tables {
        let ddl = objects
            .iter()
            .find(|o| o.kind == "table" && o.name == table.name)
            .and_then(|o| o.sql.as_deref())
            .context("native table SQL missing")?;
        validate_table(
            conn,
            table,
            ddl,
            (policy.is_some() && table.name == "manual_moderation_actions")
                || (matches!(policy, Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1 | NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2))
                    && table.name == "rule_rewards"),
        )
        .await?;
    }
    Ok(())
}

/// Native replay's previous all-initially-deferred FK restriction still
/// applies. Immediate parent-first constraints are admitted only for the
/// insert-only direct-final lane, never arbitrary transaction replay.
pub(crate) fn require_deferred_replay(manifest: &NativeSchemaManifest) -> Result<()> {
    if manifest.evidence.import_policy.is_some() {
        bail!("native manual moderation policy is direct-final only");
    }
    for table in &manifest.evidence.source_tables {
        if table.foreign_keys.is_empty() {
            continue;
        }
        let ddl = manifest
            .evidence
            .objects
            .iter()
            .find(|o| o.kind == "table" && o.name == table.name)
            .and_then(|o| o.sql.as_deref())
            .context("native replay table SQL missing")?;
        let mut parser = Parser::new(ddl.as_bytes());
        let Some(Cmd::Stmt(Stmt::CreateTable {
            body:
                CreateTableBody::ColumnsAndConstraints {
                    columns,
                    constraints,
                    ..
                },
            ..
        })) = parser
            .next_cmd()
            .map_err(|e| anyhow::anyhow!("target DDL parse failed: {e}"))?
        else {
            bail!("invalid native replay table DDL");
        };
        let mut count = 0usize;
        for col in &columns {
            for c in &col.constraints {
                if let ColumnConstraint::ForeignKey { defer_clause, .. } = &c.constraint {
                    count += 1;
                    if !defer_clause.as_ref().is_some_and(|d| {
                        d.deferrable && d.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
                    }) {
                        bail!("native replay requires initially deferred FKs; immediate FK native schema is direct-final only");
                    }
                }
            }
        }
        for c in &constraints {
            if let TableConstraint::ForeignKey { defer_clause, .. } = &c.constraint {
                count += 1;
                if !defer_clause.as_ref().is_some_and(|d| {
                    d.deferrable && d.init_deferred == Some(InitDeferredPred::InitiallyDeferred)
                }) {
                    bail!("native replay requires initially deferred FKs; immediate FK native schema is direct-final only");
                }
            }
        }
        if count != table.foreign_keys.len() {
            bail!("native replay FK count differs from source logical contract");
        }
    }
    Ok(())
}

pub(crate) async fn require_wal(conn: &Connection) -> Result<()> {
    let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
    if !matches!(rows.next().await?.context("native journal mode missing")?.get_value(0)?,
        Value::Text(s) if s.eq_ignore_ascii_case("wal")
    ) {
        bail!("native migration stage supports WAL only")
    }
    Ok(())
}

pub(crate) async fn validate_current_schema(
    conn: &Connection,
    manifest: &NativeSchemaManifest,
) -> Result<usize> {
    manifest.validate()?;
    require_wal(conn).await?;
    let (objects, meta_tables) = read_objects(conn).await?;
    if objects != manifest.evidence.objects {
        bail!("native schema differs from frozen manifest")
    }
    validate_objects(
        conn,
        &manifest.evidence.source_tables,
        &objects,
        manifest.evidence.import_policy,
    )
    .await?;
    Ok(meta_tables)
}

pub(crate) async fn require_empty_reference(
    conn: &Connection,
    tables: &[TableSchema],
    objects: &[SchemaObject],
) -> Result<()> {
    for table in tables {
        let sql = format!("SELECT 1 FROM {} LIMIT 1", quote_identifier(&table.name)?);
        if conn.query(&sql, ()).await?.next().await?.is_some() {
            bail!("native target/reference contains pre-existing application rows");
        }
    }
    if objects
        .iter()
        .any(|o| o.kind == "table" && o.name == "sqlite_sequence")
        && conn
            .query("SELECT 1 FROM sqlite_sequence LIMIT 1", ())
            .await?
            .next()
            .await?
            .is_some()
    {
        bail!("native target/reference has existing allocator history");
    }
    Ok(())
}

const COMPOSITE_VOICE_V3_DDL: &str = include_str!("../real-schema/composite_voice_v3_native.sql");
const COMPOSITE_VOICE_V3_DDL_SHA256: &str =
    "469748e755ac52b00aeba6733d86c5e0b4bb493bdae1662a77d9824c5e1bf121";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NativeEmptyPairReceipt {
    pub authored_ddl_sha256: String,
    pub stored_schema_sha256: String,
    pub application_tables: usize,
    pub named_indexes: usize,
    pub objects: usize,
    pub writable_target_supported: bool,
}

/// Offline initializer for exactly the reviewed composite-v3 authored DDL.
/// No input SQL, remote connection, data import or writer admission. The
/// explicit private workspace gets two fixed, previously nonexistent files.
/// On any failure leave the newly reserved files incomplete for diagnosis;
/// never overwrite or automatically delete an existing path.
pub async fn initialize_composite_voice_v3_pair(
    workspace: &std::path::Path,
) -> Result<NativeEmptyPairReceipt> {
    let cat: UnifiedCatalog =
        serde_json::from_str(include_str!("../real-schema/unified-source-contract.json"))?;
    let mut expected: BTreeSet<_> = cat.tables.iter().map(|t| t.name.as_str()).collect();
    expected.extend(["telegram_gemma2_claim_clock", "ask_gateway_delivery"]);
    if expected.len() != 66 {
        bail!("reviewed composite v3 table inventory drift");
    }
    initialize_reviewed_empty_pair(
        workspace,
        COMPOSITE_VOICE_V3_DDL,
        COMPOSITE_VOICE_V3_DDL_SHA256,
        expected,
        93,
    )
    .await
}

/// Explicit separate V2 authored empty schema. No supplied SQL, no existing
/// paths, no runtime admission. Same private file and full-catalogue checks
/// as the existing Legacy66 initializer.
pub async fn initialize_ordered_rules_avatar_claim_v2_pair(
    workspace: &std::path::Path,
) -> Result<NativeEmptyPairReceipt> {
    const DDL: &str =
        include_str!("../real-schema/unified_ordered_rules_avatar_claim_v2_native.sql");
    const SHA256: &str = "39a8d9a5e7a76f75296acd64903fdb122ea320a5cb76c2a35d476540094f3141";
    let tables = authored_ordered_rules_avatar_claim_v2_source_catalogue()?;
    let expected = tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<BTreeSet<_>>();
    ensure!(
        expected.len() == 79,
        "reviewed Avatar Claim V2 table inventory drift"
    );
    initialize_reviewed_empty_pair(workspace, DDL, SHA256, expected, 100).await
}

async fn initialize_reviewed_empty_pair(
    workspace: &std::path::Path,
    ddl: &str,
    approved_ddl_sha256: &str,
    expected: BTreeSet<&str>,
    expected_named_indexes: usize,
) -> Result<NativeEmptyPairReceipt> {
    use sha2::{Digest, Sha256};
    use std::{fs, io::ErrorKind};
    let raw_hash = crate::model::hex_encode(&Sha256::digest(ddl.as_bytes()));
    if raw_hash != approved_ddl_sha256 {
        bail!("reviewed empty-pair DDL digest drift");
    }
    let metadata = fs::symlink_metadata(workspace)?;
    if !metadata.file_type().is_dir() {
        bail!("schema workspace must be an existing local directory, not a symlink");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o077 != 0 {
            bail!("schema workspace must be owner-private (0700)");
        }
    }
    let workspace = workspace.canonicalize()?;
    let names = ["reference.db", "target.db"];
    // Preflight both paths and their engine sidecars before creating either
    // file. Symlinks (including dangling ones) are existing paths too.
    for name in names {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            match fs::symlink_metadata(workspace.join(format!("{name}{suffix}"))) {
                Ok(_) => bail!("schema output or sidecar already exists"),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    let paths = names.map(|name| workspace.join(name));
    for path in &paths {
        let mut opts = fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        opts.open(path)?.sync_all()?;
    }
    for path in &paths {
        // Same pinned Builder + execute_batch as the direct-final fixture.
        let db =
            turso::Builder::new_local(path.to_str().context("native schema path is not UTF8")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
        let conn = db.connect()?;
        conn.execute_batch(ddl).await?;
    }
    // Reopen persisted files sequentially after dropping creation handles.
    let mut pair = Vec::new();
    for path in &paths {
        let db =
            turso::Builder::new_local(path.to_str().context("native schema path is not UTF8")?)
                .experimental_multiprocess_wal(false)
                .build()
                .await?;
        let conn = db.connect()?;
        require_wal(&conn).await?;
        let (objects, meta) = read_objects(&conn).await?;
        if meta != 0 {
            bail!("unexpected migration metadata in empty schema");
        }
        let internal_sequence = |name: &str| {
            name == "sqlite_sequence"
                || expected.iter().any(|table| {
                    name == format!("__turso_internal_seq___turso_internal_autoincrement_{table}")
                })
        };
        let actual: BTreeSet<_> = objects
            .iter()
            .filter(|o| o.kind == "table" && !internal_sequence(&o.name))
            .map(|o| o.name.as_str())
            .collect();
        if actual != expected
            || objects.iter().any(|o| match o.kind.as_str() {
                "table" => false,
                "index" => !expected.contains(o.table_name.as_str()),
                _ => true,
            })
        {
            bail!("unexpected native schema object inventory");
        }
        require_authored_domain_objects(&objects, &expected, ddl)?;
        for name in expected
            .iter()
            .copied()
            .chain(std::iter::once("sqlite_sequence"))
        {
            if name == "sqlite_sequence"
                && !objects.iter().any(|o| o.kind == "table" && o.name == name)
            {
                continue;
            }
            let sql = format!("SELECT 1 FROM {} LIMIT 1", quote_identifier(name)?);
            if conn.query(&sql, ()).await?.next().await?.is_some() {
                bail!("empty schema contains rows or allocator history");
            }
        }
        pair.push(objects);
    }
    if pair[0] != pair[1] {
        bail!("empty schema pair stored objects differ");
    }
    let named_indexes = pair[0]
        .iter()
        .filter(|o| o.kind == "index" && o.sql.is_some())
        .count();
    if named_indexes != expected_named_indexes {
        bail!("reviewed empty-pair named index inventory drift");
    }
    Ok(NativeEmptyPairReceipt {
        authored_ddl_sha256: raw_hash,
        stored_schema_sha256: sha256_hex(&[&serde_json::to_vec(&pair[0])?]),
        application_tables: expected.len(),
        named_indexes,
        objects: pair[0].len(),
        writable_target_supported: false,
    })
}

pub async fn capture_native_schema_manifest(
    snapshot: &SnapshotData,
    reference_path: &str,
) -> Result<NativeSchemaManifest> {
    snapshot.validate_payload()?;
    capture_native_schema_header(&snapshot.header, reference_path, None).await
}

/// Validate a complete canonical file without loading payload rows.
pub async fn capture_native_schema_manifest_streamed(
    snapshot_path: &str,
    reference_path: &str,
) -> Result<NativeSchemaManifest> {
    capture_native_schema_manifest_streamed_with_policy(snapshot_path, reference_path, None).await
}

pub async fn capture_native_schema_manifest_streamed_with_policy(
    snapshot_path: &str,
    reference_path: &str,
    policy: Option<NativeImportPolicy>,
) -> Result<NativeSchemaManifest> {
    let (header, _) = crate::validate_streamed_snapshot(std::io::BufReader::new(
        std::fs::File::open(snapshot_path)?,
    ))?;
    capture_native_schema_header(&header, reference_path, policy).await
}

async fn capture_native_schema_header(
    header: &SnapshotHeader,
    reference_path: &str,
    policy: Option<NativeImportPolicy>,
) -> Result<NativeSchemaManifest> {
    require_existing_file(reference_path)?;
    let db = turso::Builder::new_local(reference_path).build().await?;
    let conn = db.connect()?;
    require_wal(&conn).await?;
    let (objects, meta) = read_objects(&conn).await?;
    if meta != 0 {
        bail!("native manifest reference must not contain migration metadata")
    }
    validate_objects(&conn, &header.tables, &objects, policy).await?;
    require_empty_reference(&conn, &header.tables, &objects).await?;
    NativeSchemaManifest::new(NativeSchemaEvidence {
        format: NATIVE_SCHEMA_FORMAT.into(),
        source_schema: header.source_schema.clone(),
        source_tables: header.tables.clone(),
        objects,
        import_policy: policy,
    })
}

pub(crate) fn require_existing_file(path: &str) -> Result<()> {
    if !std::fs::symlink_metadata(path)?.file_type().is_file() {
        bail!("native target/reference must be an existing regular local file");
    }
    Ok(())
}

pub fn write_native_schema_manifest(manifest: &NativeSchemaManifest, path: &str) -> Result<()> {
    manifest.validate()?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path)?;
    f.write_all(&serde_json::to_vec_pretty(manifest)?)?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    Ok(())
}
pub fn read_native_schema_manifest(path: &str) -> Result<NativeSchemaManifest> {
    let m: NativeSchemaManifest = serde_json::from_slice(&std::fs::read(path)?)?;
    m.validate()?;
    Ok(m)
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    #[test]
    fn absent_import_policy_keeps_original_v1_bytes_and_checksum() {
        let old = r#"{"format":"anatase-native-turso-schema-v1","source_schema":"public","source_tables":[],"objects":[]}"#;
        let evidence: NativeSchemaEvidence = serde_json::from_str(old).unwrap();
        assert_eq!(evidence.import_policy, None);
        assert_eq!(serde_json::to_string(&evidence).unwrap(), old);
        let manifest = NativeSchemaManifest::new(evidence).unwrap();
        assert_eq!(manifest.sha256, sha256_hex(&[old.as_bytes()]));
        manifest.validate().unwrap();
        assert!(serde_json::from_str::<NativeSchemaEvidence>(&old.replace(
            "\"objects\":[]",
            "\"objects\":[],\"import_policy\":\"unknown\""
        ))
        .is_err());
    }

    #[tokio::test]
    async fn ordered_rules_catalogue_refuses_drift_and_cross_epoch() -> Result<()> {
        let source: Vec<TableSchema> = serde_json::from_str(include_str!(
            "../real-schema/unified-ordered-rules-v1-source-contract.json"
        ))?;
        let db = turso::Builder::new_local(":memory:").build().await?;
        let conn = db.connect()?;
        conn.execute_batch(include_str!(
            "../real-schema/unified_ordered_rules_v1_native.sql"
        ))
        .await?;
        let (objects, meta) = read_objects(&conn).await?;
        assert_eq!(meta, 0);
        let policy = Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1);
        validate_objects(&conn, &source, &objects, policy).await?;
        assert_eq!(source.len(), 79);
        assert_eq!(unified_sequence_columns()?.len(), 33);
        assert_eq!(
            ordered_rules_sequence_columns()?
                .difference(&unified_sequence_columns()?)
                .cloned()
                .collect::<BTreeSet<_>>(),
            ["rule_audit_log", "rule_outbox", "rule_rewards"]
                .map(|t| (t.into(), "id".into()))
                .into_iter()
                .collect()
        );
        let rewards = source
            .iter()
            .position(|t| t.name == "rule_rewards")
            .unwrap();
        let mut cases = vec![];
        let mut missing = source.clone();
        missing.remove(rewards);
        cases.push(missing);
        let mut extra = source.clone();
        extra.push(source[rewards].clone());
        cases.push(extra);
        let mut name = source.clone();
        name[rewards].name = "rule_other".into();
        cases.push(name);
        let mut pk = source.clone();
        pk[rewards].primary_key = vec!["chat_id".into()];
        cases.push(pk);
        let mut fk = source.clone();
        fk[rewards].foreign_keys.clear();
        cases.push(fk);
        let mut ty = source.clone();
        ty[rewards].columns[0].udt_name = "int4".into();
        cases.push(ty);
        let mut nullable = source.clone();
        nullable[rewards].columns[0].nullable = true;
        cases.push(nullable);
        let mut unique = source.clone();
        unique[rewards].uniques.clear();
        cases.push(unique);
        for changed in cases {
            let err = validate_ordered_rules_policy(&changed, &objects, false).unwrap_err();
            assert!(err.to_string().contains("source catalogue differs"));
        }
        assert!(validate_import_policy(None, &source, &objects).is_err());
        assert!(validate_import_policy(
            Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1),
            &source,
            &objects
        )
        .is_err());
        let mut missing_index = objects.clone();
        missing_index.retain(|o| o.name != "rule_active");
        assert!(validate_ordered_rules_policy(&source, &missing_index, false).is_err());
        Ok(())
    }

    #[test]
    fn strict_policy_ddl_tokens_do_not_fold_sql_literals() {
        let a = "CREATE TABLE manual (status TEXT CHECK(status IN ('unknown','it''s')));";
        let b = "create table manual(status text check(status in ('unknown','it''s')))";
        assert_eq!(strict_ddl_tokens(a).unwrap(), strict_ddl_tokens(b).unwrap());
        assert_ne!(
            strict_ddl_tokens(a).unwrap(),
            strict_ddl_tokens(&b.replace("unknown", "UNKNOWN")).unwrap()
        );
        assert!(strict_ddl_tokens("CHECK(status='unterminated)").is_err());
    }
}

#[cfg(test)]
mod empty_pair_tests {
    use super::*;

    fn private_tempdir() -> Result<tempfile::TempDir> {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        Ok(builder.tempdir()?)
    }

    #[tokio::test]
    async fn composite_voice_v3_empty_pair_verified_and_no_overwrite() -> Result<()> {
        let workspace = private_tempdir()?;
        let receipt = initialize_composite_voice_v3_pair(workspace.path()).await?;
        assert_eq!(receipt.authored_ddl_sha256, COMPOSITE_VOICE_V3_DDL_SHA256);
        assert_eq!(receipt.application_tables, 66);
        assert!(
            receipt.named_indexes == 93
                && receipt.objects > receipt.application_tables
                && !receipt.writable_target_supported
        );
        let mut observed = Vec::new();
        for name in ["reference.db", "target.db"] {
            let path = workspace.path().join(name);
            let db = turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await?;
            let conn = db.connect()?;
            require_wal(&conn).await?;
            let (objects, metadata) = read_objects(&conn).await?;
            assert_eq!(metadata, 0);
            for object in objects.iter().filter(|o| {
                o.kind == "table"
                    && !o
                        .name
                        .starts_with("__turso_internal_seq___turso_internal_autoincrement_")
            }) {
                let sql = format!("SELECT 1 FROM {} LIMIT 1", quote_identifier(&object.name)?);
                assert!(conn.query(&sql, ()).await?.next().await?.is_none());
            }
            assert_eq!(
                sha256_hex(&[&serde_json::to_vec(&objects)?]),
                receipt.stored_schema_sha256
            );
            observed.push(objects);
        }
        assert_eq!(observed[0], observed[1]);
        let before = std::fs::read(workspace.path().join("reference.db"))?;
        assert!(initialize_composite_voice_v3_pair(workspace.path())
            .await
            .is_err());
        assert_eq!(
            std::fs::read(workspace.path().join("reference.db"))?,
            before
        );
        let other = private_tempdir()?;
        std::fs::write(other.path().join("target.db"), b"fixture sentinel")?;
        assert!(initialize_composite_voice_v3_pair(other.path())
            .await
            .is_err());
        assert!(!other.path().join("reference.db").exists());
        assert_eq!(
            std::fs::read(other.path().join("target.db"))?,
            b"fixture sentinel"
        );
        let sidecar = private_tempdir()?;
        std::fs::write(sidecar.path().join("reference.db-wal"), b"fixture sentinel")?;
        assert!(initialize_composite_voice_v3_pair(sidecar.path())
            .await
            .is_err());
        assert!(!sidecar.path().join("target.db").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let nonprivate = private_tempdir()?;
            std::fs::set_permissions(nonprivate.path(), std::fs::Permissions::from_mode(0o755))?;
            let error = initialize_composite_voice_v3_pair(nonprivate.path())
                .await
                .unwrap_err();
            assert!(error
                .to_string()
                .contains("schema workspace must be owner-private"));
            assert!(std::fs::read_dir(nonprivate.path())?.next().is_none());
            let symlink = private_tempdir()?;
            std::os::unix::fs::symlink("missing", symlink.path().join("target.db"))?;
            assert!(initialize_composite_voice_v3_pair(symlink.path())
                .await
                .is_err());
            assert!(!symlink.path().join("reference.db").exists());
        }
        Ok(())
    }
}
