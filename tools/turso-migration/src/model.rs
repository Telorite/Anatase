//! Logical snapshot model shared by the PostgreSQL exporter and the
//! Turso importer.
//!
//! The snapshot is deliberately not a raw `pg_dump`: it records the
//! discovered logical schema, primary/unique keys, foreign keys, the
//! stable trigger change-log watermark, and rows encoded as typed
//! logical values. Rust logical IDs are stored verbatim; no surrogate
//! remapping is performed.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, NaiveDateTime, NaiveTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const SNAPSHOT_FORMAT: &str = "anatase-turso-snapshot-v2";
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
    // from_str_radix accepts a leading '+'; hex wire/storage data does not.
    if !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("non-hex bytea value");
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
    pub fn has_integer_primary_key(&self) -> bool {
        !self.primary_key.is_empty()
            && self.primary_key.iter().all(|name| {
                self.column(name)
                    .is_some_and(|c| c.target == TargetKind::Integer)
            })
    }
    pub fn integer_key(&self, values: &BTreeMap<String, LogicalValue>) -> Result<Vec<i64>> {
        self.primary_key
            .iter()
            .map(|name| match values.get(name) {
                Some(LogicalValue::Int(value)) => Ok(*value),
                _ => bail!(
                    "non-integer primary key in numeric-order table {}",
                    self.name
                ),
            })
            .collect()
    }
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

/// v2 compatibility: legacy uses PostgreSQL projected text aliases for
/// ordering; explicit numeric mode sorts all-integer PK tuples by native
/// numeric columns and leaves other tables on the original comparator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotRowOrder {
    #[default]
    Legacy,
    IntegerPkNumericV1,
}
impl SnapshotRowOrder {
    fn is_legacy(&self) -> bool {
        *self == Self::Legacy
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHeader {
    pub format: String,
    #[serde(default, skip_serializing_if = "SnapshotRowOrder::is_legacy")]
    pub row_order: SnapshotRowOrder,
    pub snapshot_id: String,
    pub source_schema: String,
    pub watermark_change_seq: i64,
    pub wal_lsn: String,
    pub rows_sha256: String,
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
    /// Reject incomplete or corrupted snapshots before opening a target.
    pub fn validate_payload(&self) -> Result<()> {
        let header = &self.header;
        if header.format != SNAPSHOT_FORMAT {
            bail!("unsupported snapshot format {:?}", header.format);
        }
        let expected = compute_snapshot_id_with_order(
            &header.source_schema,
            header.watermark_change_seq,
            &header.wal_lsn,
            &header.tables,
            header.row_order,
        )?;
        if expected != header.snapshot_id {
            bail!("snapshot header checksum mismatch");
        }
        let expected_tables: BTreeSet<_> = header.tables.iter().map(|t| t.name.as_str()).collect();
        let actual_tables: BTreeSet<_> = self.rows_by_table.keys().map(String::as_str).collect();
        if expected_tables.len() != header.tables.len() || expected_tables != actual_tables {
            bail!("snapshot table set mismatch");
        }
        if header.row_order == SnapshotRowOrder::IntegerPkNumericV1 {
            for table in &header.tables {
                if !table.has_integer_primary_key() {
                    continue;
                }
                let mut previous: Option<Vec<i64>> = None;
                for row in &self.rows_by_table[&table.name] {
                    let key = table.integer_key(&row.values)?;
                    if previous.as_ref().is_some_and(|p| p >= &key) {
                        bail!(
                            "non-increasing numeric source primary key for {}",
                            table.name
                        );
                    }
                    previous = Some(key);
                }
            }
        }
        let recomputed = compute_rows_sha256(&header.tables, &self.rows_by_table);
        if header.rows_sha256 != recomputed {
            bail!("snapshot row payload checksum mismatch");
        }
        Ok(())
    }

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
    compute_snapshot_id_with_order(
        source_schema,
        watermark_change_seq,
        wal_lsn,
        tables,
        SnapshotRowOrder::Legacy,
    )
}

pub fn compute_snapshot_id_with_order(
    source_schema: &str,
    watermark_change_seq: i64,
    wal_lsn: &str,
    tables: &[TableSchema],
    order: SnapshotRowOrder,
) -> Result<String> {
    let mut material = serde_json::json!({

        "format": SNAPSHOT_FORMAT,
        "source_schema": source_schema,
        "watermark_change_seq": watermark_change_seq,
        "wal_lsn": wal_lsn,
        "tables": tables,
    });
    if !order.is_legacy() {
        material["row_order"] = serde_json::to_value(order)?;
    }
    Ok(sha256_hex(&[serde_json::to_vec(&material)?.as_slice()]))
}

/// Integrity hash over the actual snapshot rows, in header table order.
/// `snapshot_id` binds schema+watermark; this binds the row payload so a
/// tampered snapshot file is detectable on readback.
pub fn compute_rows_sha256(
    tables: &[TableSchema],
    rows_by_table: &BTreeMap<String, Vec<SnapshotRow>>,
) -> String {
    let mut parts: Vec<Vec<u8>> = Vec::new();
    for table in tables {
        parts.push(table.name.clone().into_bytes());
        if let Some(rows) = rows_by_table.get(&table.name) {
            for row in rows {
                parts.push(
                    serde_json::to_string(&row.values)
                        .unwrap_or_else(|_| "\"<unserializable>\"".into())
                        .into_bytes(),
                );
            }
        }
    }
    let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
    sha256_hex(&refs)
}

fn with_colon_offset(value: &str) -> Option<String> {
    if let Some(stripped) = value.strip_suffix('Z') {
        return Some(format!("{stripped}+00:00"));
    }
    let sign_pos = value.rfind(['+', '-'])?;
    if sign_pos <= 10 {
        return None;
    }
    let offset = &value[sign_pos..];
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if offset.len() == 3 && digits(&offset[1..]) {
        Some(format!("{value}:00"))
    } else if offset.len() == 5 && digits(&offset[1..]) {
        Some(format!(
            "{}:{}:{}",
            &value[..sign_pos],
            &offset[..3],
            &offset[3..]
        ))
    } else if offset.len() == 6 && offset.as_bytes()[3] == b':' {
        Some(value.to_string())
    } else {
        None
    }
}

fn parse_timestamptz_to_utc(value: &str) -> Option<String> {
    let with_offset = with_colon_offset(value)?;
    let rfc = with_offset.replacen(' ', "T", 1);
    let parsed = DateTime::parse_from_rfc3339(&rfc).ok()?;
    Some(format!(
        "{}+00:00",
        parsed.with_timezone(&Utc).format("%Y-%m-%d %H:%M:%S%.f")
    ))
}

fn parse_time_with_tz_to_utc(value: &str) -> Option<String> {
    let with_offset = with_colon_offset(value)?;
    let sign_pos = with_offset.rfind(['+', '-'])?;
    if sign_pos <= 8 {
        return None;
    }
    let (local_text, offset_text) = with_offset.split_at(sign_pos);
    let local = NaiveTime::parse_from_str(local_text, "%H:%M:%S%.f").ok()?;
    let sign: i64 = if offset_text.starts_with('-') { -1 } else { 1 };
    let mut parts = offset_text[1..].split(':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next().map(|m| m.parse::<i64>()).transpose().ok()??;
    let offset_seconds = sign * (hours * 3600 + minutes * 60);
    let utc = local - Duration::seconds(offset_seconds);
    Some(format!("{}+00:00", utc.format("%H:%M:%S%.f")))
}

/// Normalize PG textual timestamp forms from snapshot `::text` (exporter
/// session, UTC) and from `jsonb` row images (writer session, arbitrary
/// TZ) to one canonical UTC target text form:
/// `YYYY-MM-DD HH:MM:SS[.fraction]+00:00` for timestamptz, naive text
/// for timestamp without tz, and UTC time for time-with-tz. Converting
/// the instant (not just separators) is required for snapshot/replay
/// parity when the writer session TZ differs from UTC.
pub fn normalize_timestamp_text(text: &str) -> String {
    let raw = text.trim();
    let replaced = raw.replace('T', " ");
    let bytes = replaced.as_bytes();
    let is_datetime =
        replaced.len() > 10 && bytes.get(4) == Some(&b'-') && bytes.get(7) == Some(&b'-');
    if is_datetime {
        if let Some(converted) = parse_timestamptz_to_utc(&replaced) {
            return converted;
        }
        if let Ok(naive) = NaiveDateTime::parse_from_str(&replaced, "%Y-%m-%d %H:%M:%S%.f") {
            return naive.format("%Y-%m-%d %H:%M:%S%.f").to_string();
        }
        if let Some(with_offset) = with_colon_offset(&replaced) {
            return with_offset;
        }
        return replaced;
    }
    if let Some(converted) = parse_time_with_tz_to_utc(&replaced) {
        return converted;
    }
    replaced
}

/// Recursively sort JSON object keys so `json` vs `jsonb` key-order
/// differences between snapshot and change-log paths cannot diverge.
pub fn canonicalize_json_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<String, serde_json::Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), canonicalize_json_value(v)))
                .collect();
            serde_json::Value::Object(sorted.into_iter().collect())
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_json_value).collect())
        }
        other => other.clone(),
    }
}

/// Normalize a JSON/array column value for target TEXT storage: sort
/// object keys, and convert timestamptz/timestamp array elements to the
/// same canonical forms as scalar columns.
pub fn normalize_json_for_column(
    col: &ColumnSchema,
    value: &serde_json::Value,
) -> serde_json::Value {
    let mut normalized = canonicalize_json_value(value);
    if col.is_array() {
        if let serde_json::Value::Array(items) = &mut normalized {
            let convert = matches!(col.udt_name.as_str(), "_timestamptz" | "_timestamp");
            if convert {
                for item in items.iter_mut() {
                    if let serde_json::Value::String(s) = item {
                        *item = serde_json::Value::String(normalize_timestamp_text(s));
                    }
                }
            }
        }
    }
    normalized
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
        // Writer-session TZ must convert to the same UTC instant.
        assert_eq!(
            normalize_timestamp_text("2026-01-01T19:00:00-05:00"),
            "2026-01-02 00:00:00+00:00"
        );
        assert_eq!(
            normalize_timestamp_text("2026-01-02 05:30:00+05:30"),
            "2026-01-02 00:00:00+00:00"
        );
        assert_eq!(
            normalize_timestamp_text("2026-01-02T03:04:05"),
            "2026-01-02 03:04:05"
        );
    }
}
