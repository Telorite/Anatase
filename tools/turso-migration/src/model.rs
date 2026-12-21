//! Logical snapshot model shared by the PostgreSQL exporter and the
//! Turso importer.
//!
//! The snapshot is deliberately not a raw `pg_dump`: it records the
//! discovered logical schema, primary/unique keys, foreign keys, the
//! stable trigger change-log watermark, and rows encoded as typed
//! logical values. Rust logical IDs are stored verbatim; no surrogate
//! remapping is performed.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const SNAPSHOT_FORMAT: &str = "anatase-turso-snapshot-v1";
pub const CAPTURE_SCHEMA: &str = "turso_migration_capture";
pub const CAPTURE_LOCK_KEY: i64 = 727_271_001;

/// Validate a database identifier that will be interpolated into DDL/DML.
/// Values are never interpolated; identifiers come from catalog metadata
/// or CLI table selection and must pass this closed allowlist.
pub fn validate_identifier(name: &str, what: &str) -> Result<()> {
    let valid = !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .enumerate()
            .all(|(idx, b)| b.is_ascii_lowercase() || b == b'_' || (idx > 0 && b.is_ascii_digit()));
    if !valid {
        bail!("invalid {what} identifier {name:?}; expected [a-z_][a-z0-9_]*");
    }
    Ok(())
}

pub fn quote_identifier(name: &str) -> Result<String> {
    validate_identifier(name, "SQL")?;
    Ok(format!("\"{name}\""))
}

pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn hex_decode(text: &str) -> Result<Vec<u8>> {
    let text = text.strip_prefix("\\x").unwrap_or(text);
    if !text.len().is_multiple_of(2) {
        bail!("odd-length hex bytea value");
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    for pair in text.as_bytes().chunks(2) {
        let pair = std::str::from_utf8(pair).context("non-UTF8 hex bytea value")?;
        out.push(u8::from_str_radix(pair, 16).context("invalid hex bytea value")?);
    }
    Ok(out)
}

pub fn sha256_hex(parts: &[&[u8]]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
        hasher.update(b"\0");
    }
    hex_encode(&hasher.finalize())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    Integer,
    BooleanAsInteger,
    Text,
    Blob,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub data_type: String,
    pub udt_name: String,
    pub nullable: bool,
    pub target: TargetKind,
}

impl ColumnSchema {
    pub fn is_array(&self) -> bool {
        self.data_type.eq_ignore_ascii_case("ARRAY")
    }

    pub fn is_json(&self) -> bool {
        self.data_type.eq_ignore_ascii_case("json") || self.data_type.eq_ignore_ascii_case("jsonb")
    }

    pub fn is_timestamp_like(&self) -> bool {
        matches!(
            self.data_type.to_ascii_lowercase().as_str(),
            "timestamp with time zone"
                | "timestamp without time zone"
                | "time with time zone"
                | "time without time zone"
        )
    }

    pub fn is_float(&self) -> bool {
        matches!(
            self.data_type.to_ascii_lowercase().as_str(),
            "real" | "double precision"
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKey {
    pub name: String,
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    pub on_delete: String,
    pub on_update: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub schema: String,
    pub name: String,
    pub columns: Vec<ColumnSchema>,
    pub primary_key: Vec<String>,
    pub uniques: Vec<Vec<String>>,
    pub foreign_keys: Vec<ForeignKey>,
}

impl TableSchema {
    pub fn column(&self, name: &str) -> Option<&ColumnSchema> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn dependencies(&self, selected: &BTreeSet<String>) -> BTreeSet<String> {
        self.foreign_keys
            .iter()
            .map(|fk| fk.ref_table.clone())
            .filter(|t| t != &self.name && selected.contains(t))
            .collect()
    }

    pub fn pk_json(&self, values: &BTreeMap<String, LogicalValue>) -> Result<String> {
        let mut pk = BTreeMap::new();
        for col in &self.primary_key {
            let value = values
                .get(col)
                .with_context(|| format!("row for {} is missing PK column {col}", self.name))?;
            pk.insert(col.clone(), value.clone());
        }
        Ok(serde_json::to_string(&pk)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v", rename_all = "snake_case")]
pub enum LogicalValue {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
    BytesHex(String),
}

impl LogicalValue {
    pub fn bytes(bytes: &[u8]) -> Self {
        Self::BytesHex(hex_encode(bytes))
    }

    pub fn normalized(self) -> Self {
        match self {
            Self::BytesHex(hex) => Self::BytesHex(hex.to_ascii_lowercase()),
            other => other,
        }
    }
}

/// Deterministic, dependency-ordered table list. Referenced tables come
/// before referencing tables so snapshot import can run with FK checks on.
/// Cycles are rejected here; the generated FKs are deferrable, but this
/// first local slice intentionally keeps ordering explicit and fail-closed.
pub fn topological_order(tables: &[TableSchema]) -> Result<Vec<String>> {
    let selected: BTreeSet<String> = tables.iter().map(|t| t.name.clone()).collect();
    let mut remaining: BTreeMap<String, BTreeSet<String>> = tables
        .iter()
        .map(|t| (t.name.clone(), t.dependencies(&selected)))
        .collect();
    let mut done: BTreeSet<String> = BTreeSet::new();
    let mut order = Vec::with_capacity(tables.len());

    while !remaining.is_empty() {
        let ready: Vec<String> = remaining
            .iter()
            .filter(|(_, deps)| deps.iter().all(|d| done.contains(d)))
            .map(|(name, _)| name.clone())
            .collect();
        if ready.is_empty() {
            let names: Vec<String> = remaining.keys().cloned().collect();
            bail!(
                "foreign-key cycle among selected tables: {}",
                names.join(", ")
            );
        }
        for name in ready {
            remaining.remove(&name);
            done.insert(name.clone());
            order.push(name);
        }
    }
    Ok(order)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHeader {
    pub format: String,
    pub snapshot_id: String,
    pub source_schema: String,
    pub watermark_change_seq: i64,
    pub wal_lsn: String,
    pub tables: Vec<TableSchema>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRow {
    pub table: String,
    pub values: BTreeMap<String, LogicalValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotData {
    pub header: SnapshotHeader,
    pub rows_by_table: BTreeMap<String, Vec<SnapshotRow>>,
}

impl SnapshotData {
    pub fn table(&self, name: &str) -> Option<&TableSchema> {
        self.header.tables.iter().find(|t| t.name == name)
    }

    pub fn canonical_row_json(&self, row: &SnapshotRow) -> String {
        // BTreeMap order is deterministic. This is used for checksums and
        // audit comparison inside the tool; tests use independent literal
        // expectations for the actual row values.
        serde_json::to_string(&row.values).unwrap_or_else(|_| "\"<unserializable>\"".into())
    }

    pub fn row_checksum(&self, table: &str, rows: &[SnapshotRow]) -> String {
        let mut parts: Vec<Vec<u8>> = vec![table.as_bytes().to_vec()];
        for row in rows {
            parts.push(self.canonical_row_json(row).into_bytes());
        }
        let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
        sha256_hex(&refs)
    }
}

pub fn compute_snapshot_id(
    source_schema: &str,
    watermark_change_seq: i64,
    wal_lsn: &str,
    tables: &[TableSchema],
) -> Result<String> {
    let material = serde_json::json!({
        "format": SNAPSHOT_FORMAT,
        "source_schema": source_schema,
        "watermark_change_seq": watermark_change_seq,
        "wal_lsn": wal_lsn,
        "tables": tables,
    });
    Ok(sha256_hex(&[serde_json::to_vec(&material)?.as_slice()]))
}

/// Normalize PG textual timestamp forms from snapshot `::text` and from
/// `jsonb` row images to one target text form:
/// `YYYY-MM-DD HH:MM:SS[.fraction]+HH:MM` (or without offset).
pub fn normalize_timestamp_text(text: &str) -> String {
    let mut value = text.trim().replace('T', " ");
    if let Some(stripped) = value.strip_suffix('Z') {
        value = format!("{stripped}+00:00");
    }
    let bytes = value.as_bytes();
    if bytes.len() >= 3 {
        let tail = &value[value.len() - 3..];
        let sign = tail.as_bytes()[0];
        if (sign == b'+' || sign == b'-') && tail[1..].bytes().all(|b| b.is_ascii_digit()) {
            value = format!("{value}:00");
        }
    }
    value
}

pub fn normalize_float_text(text: &str) -> String {
    match text {
        "NaN" | "Infinity" | "-Infinity" | "inf" | "-inf" => text.to_string(),
        _ => match text.parse::<f64>() {
            Ok(v) if v.is_finite() => format!("{v}"),
            _ => text.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, ty: &str, target: TargetKind) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            data_type: ty.into(),
            udt_name: ty.into(),
            nullable: false,
            target,
        }
    }

    fn table(name: &str, deps: &[&str]) -> TableSchema {
        TableSchema {
            schema: "public".into(),
            name: name.into(),
            columns: vec![col("id", "bigint", TargetKind::Integer)],
            primary_key: vec!["id".into()],
            uniques: vec![],
            foreign_keys: deps
                .iter()
                .map(|d| ForeignKey {
                    name: format!("fk_{name}_{d}"),
                    columns: vec!["id".into()],
                    ref_table: (*d).into(),
                    ref_columns: vec!["id".into()],
                    on_delete: "CASCADE".into(),
                    on_update: "CASCADE".into(),
                })
                .collect(),
        }
    }

    #[test]
    fn topological_order_puts_referenced_tables_first() {
        let tables = vec![
            table("child", &["parent"]),
            table("parent", &[]),
            table("grandchild", &["child"]),
        ];
        assert_eq!(
            topological_order(&tables).unwrap(),
            vec!["parent", "child", "grandchild"]
        );
    }

    #[test]
    fn identifier_validation_is_fail_closed() {
        assert!(validate_identifier("telegram_messages", "table").is_ok());
        assert!(validate_identifier("x;drop", "table").is_err());
        assert!(validate_identifier("HasUpper", "table").is_err());
        assert!(validate_identifier("9lives", "table").is_err());
    }

    #[test]
    fn timestamp_normalization_unifies_pg_text_and_jsonb_forms() {
        assert_eq!(
            normalize_timestamp_text("2026-01-02T03:04:05+00:00"),
            "2026-01-02 03:04:05+00:00"
        );
        assert_eq!(
            normalize_timestamp_text("2026-01-02 03:04:05+00"),
            "2026-01-02 03:04:05+00:00"
        );
        assert_eq!(
            normalize_timestamp_text("2026-01-02T03:04:05Z"),
            "2026-01-02 03:04:05+00:00"
        );
    }
}
