//! Bounded data-only reverse comparison. No PostgreSQL write or owner API.
use super::*;
use crate::{pg, sequences::OwnedSequence};
use anyhow::ensure;
use serde_json::{json, Value as Json};
pub(super) type Row = BTreeMap<String, LogicalValue>;
#[cfg(test)]
pub(super) type Rows = BTreeMap<String, Row>;
#[cfg(test)]
pub(super) type Tables = BTreeMap<String, Rows>;
pub(super) type Floors = BTreeMap<String, i64>;
pub(super) type PgFloors = BTreeMap<String, (i64, bool)>;

#[path = "reverse_after_image.rs"]
pub(super) mod reverse_after_image;
#[path = "reverse_plan.rs"]
pub(super) mod reverse_plan;
#[cfg(test)]
use reverse_plan::PlanningBudget;
#[path = "reverse_stream.rs"]
mod reverse_stream;

#[cfg(test)]
pub(super) async fn read_native_with_budget(
    conn: &Connection,
    tables: &[TableSchema],
    mut budget: Option<&mut PlanningBudget>,
) -> Result<Tables> {
    let mut out = Tables::new();
    for t in tables {
        if let Some(budget) = budget.as_deref_mut() {
            budget.table(&t.name)?;
        }
        let cols = t
            .columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let mut query = conn
            .query(
                &format!("SELECT {cols} FROM {}", quote_identifier(&t.name)?),
                (),
            )
            .await?;
        let mut found = Rows::new();
        while let Some(row) = query.next().await? {
            let values = decode_reverse_row(t, &row)?;
            let key = t.pk_json(&values)?;
            if let Some(budget) = budget.as_deref_mut() {
                budget.row(&key, &values)?;
            }
            ensure!(found.insert(key, values).is_none(), "duplicate native key");
        }
        out.insert(t.name.clone(), found);
    }
    Ok(out)
}

pub(super) fn decode_reverse_row(t: &TableSchema, row: &turso::Row) -> Result<Row> {
    let mut values = Row::new();
    for (i, c) in t.columns.iter().enumerate() {
        let v = logical_from_turso(c, &row.get_value(i)?)?;
        let v = match &v {
            LogicalValue::Text(s) if c.is_json() || c.is_array() => {
                let value = serde_json::from_str::<Json>(s)?;
                if c.is_json() && value.is_null() {
                    // A physical SQLite TEXT "null" is a JSON value;
                    // SQL NULL arrived as LogicalValue::Null above.
                    LogicalValue::Text("null".into())
                } else {
                    pg::logical_from_json_value(c, &value)?
                }
            }
            LogicalValue::Text(s) if c.is_timestamp_like() || c.is_float() => {
                pg::logical_from_json_value(c, &json!(s))?
            }
            _ => v,
        };
        if c.is_timestamp_like() {
            if let LogicalValue::Text(s) = &v {
                ensure!(
                    c.data_type == "timestamp with time zone",
                    "unqualified reverse timestamp type"
                );
                let instant = chrono::DateTime::parse_from_rfc3339(&s.replace(' ', "T"))
                    .context("invalid canonical reverse timestamp")?;
                ensure!(
                    instant.timestamp_subsec_nanos() % 1_000 == 0,
                    "unrepresentable source timestamp precision in {}.{}",
                    t.name,
                    c.name
                );
            }
        }
        values.insert(c.name.clone(), v);
    }
    if t.name == "spammer_avatar_embeddings" && t.column("claim_token").is_some() {
        let row = crate::SnapshotRow {
            table: t.name.clone(),
            values,
        };
        NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            .validate_row(&row, t)?;
        return Ok(row.values);
    }
    Ok(values)
}

pub(super) async fn native_floors(conn: &Connection) -> Result<Floors> {
    let mut out = Floors::new();
    let mut rows = conn
        .query("SELECT name,seq FROM sqlite_sequence", ())
        .await?;
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(0)?;
        let floor = row.get::<i64>(1)?;
        ensure!(out.len() < 128, "native floor inventory limit");
        ensure!(
            floor >= 0 && out.insert(name, floor).is_none(),
            "invalid native floor"
        );
    }
    Ok(out)
}

pub(super) fn row_json(t: &TableSchema, row: &Row) -> Result<Json> {
    let mut obj = serde_json::Map::new();
    for c in &t.columns {
        ensure!(
            matches!(
                c.udt_name.as_str(),
                "_int4"
                    | "_text"
                    | "halfvec"
                    | "vector"
                    | "int8"
                    | "bool"
                    | "bpchar"
                    | "float8"
                    | "int4"
                    | "jsonb"
                    | "int2"
                    | "text"
                    | "timestamptz"
                    | "uuid"
            ),
            "unsupported source type"
        );
        let v = match row.get(&c.name).context("missing typed value")? {
            // A missing JSONB key represents SQL NULL, while an explicit
            // JSON null must remain present for the typed extraction below.
            LogicalValue::Null if c.udt_name == "jsonb" => continue,
            LogicalValue::Null => Json::Null,
            LogicalValue::Int(v) => json!(v),
            LogicalValue::Bool(v) => json!(v),
            LogicalValue::Text(s) if c.is_json() || c.is_array() => serde_json::from_str(s)?,
            LogicalValue::Text(s) => json!(s),
            LogicalValue::BytesHex(_) => bail!("blob recovery not qualified"),
        };
        obj.insert(c.name.clone(), v);
    }
    Ok(Json::Object(obj))
}
