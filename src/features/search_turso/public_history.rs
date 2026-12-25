//! Current-data read of the already selected archive membership relation.
//! The search revision covers index sources, not membership label state.
//! This method deliberately reads one current, same-owner transaction like
//! the canonical PG list view; it never claims membership is index-frozen.
use crate::features::chat_read_api::{catalog::PublicCatalog, query};
use anyhow::{Context, ensure};
use serde_json::{Value, json};
use turso::{Connection, Row};

const FIELDS: &[(&str, &str)] = &[
    ("chat_id", "bigint"),
    ("created_at", "timestamp with time zone"),
    ("first_joined_at", "timestamp with time zone"),
    ("first_message_id", "integer"),
    ("first_seen_at", "timestamp with time zone"),
    ("is_admin", "boolean"),
    ("is_present", "boolean"),
    ("is_spammer", "boolean"),
    ("last_joined_at", "timestamp with time zone"),
    ("last_left_at", "timestamp with time zone"),
    ("last_message_id", "integer"),
    ("last_seen_at", "timestamp with time zone"),
    ("link_count", "bigint"),
    ("media_count", "bigint"),
    ("member_observed_at", "timestamp with time zone"),
    ("member_status", "text"),
    ("message_count", "bigint"),
    ("reply_count", "bigint"),
    ("reply_to_bot_count", "bigint"),
    ("reply_to_channel_post_count", "bigint"),
    ("spam_last_marked_at", "timestamp with time zone"),
    ("spam_message_count", "bigint"),
    ("spam_profile_labels", "jsonb"),
    ("spam_profile_note", "text"),
    ("spam_reason", "text"),
    ("spam_score", "integer"),
    ("spam_type", "text"),
    ("spam_types", "jsonb"),
    ("telegram_user_id", "bigint"),
    ("updated_at", "timestamp with time zone"),
    ("via_chat_folder_invite_link", "boolean"),
];

pub(crate) fn qualify_membership_catalog(catalog: &PublicCatalog) -> anyhow::Result<()> {
    let table = catalog
        .tables
        .get("telegram_chat_users")
        .context("missing reviewed historical membership table")?;
    ensure!(
        table.primary_key == ["chat_id", "telegram_user_id"] && table.columns.len() == FIELDS.len(),
        "unqualified membership catalog shape"
    );
    for &(name, ty) in FIELDS {
        let field = table
            .columns
            .get(name)
            .context("missing reviewed membership column")?;
        ensure!(
            field.pg_type == ty && field.nullable,
            "unqualified membership field contract: {name}"
        );
    }
    Ok(())
}

fn pg_timestamp(raw: &str) -> anyhow::Result<String> {
    use chrono::Timelike;
    let value = crate::db::turso_time::parse_canonical_timestamp(raw)
        .context("invalid canonical membership timestamp")?;
    ensure!(
        value.nanosecond() % 1000 == 0,
        "membership timestamp has sub-PostgreSQL precision"
    );
    let fraction = value.nanosecond() / 1000;
    let mut stamp = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    if fraction != 0 {
        stamp.push('.');
        stamp.push_str(format!("{fraction:06}").trim_end_matches('0'));
    }
    stamp.push_str("+00:00");
    Ok(stamp)
}
fn cell(row: &Row, index: usize, ty: &str) -> anyhow::Result<Value> {
    Ok(match ty {
        "bigint" => serde_json::to_value(row.get::<Option<i64>>(index)?)?,
        "integer" => serde_json::to_value(
            row.get::<Option<i64>>(index)?
                .map(i32::try_from)
                .transpose()?,
        )?,
        "boolean" => match row.get::<Option<i64>>(index)? {
            None => Value::Null,
            Some(0) => json!(false),
            Some(1) => json!(true),
            _ => anyhow::bail!("invalid native reviewed membership boolean"),
        },
        "text" => serde_json::to_value(row.get::<Option<String>>(index)?)?,
        "timestamp with time zone" => serde_json::to_value(
            row.get::<Option<String>>(index)?
                .as_deref()
                .map(pg_timestamp)
                .transpose()?,
        )?,
        "jsonb" => row
            .get::<Option<String>>(index)?
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()?
            .unwrap_or(Value::Null),
        _ => anyhow::bail!("unqualified membership cell type"),
    })
}

/// The typed canonical list plan is reused; no generic query access. The
/// identifiers below are a closed schema-verified allowlist. The membership
/// table is part of the existing Archive relation, not an added projection.
pub(super) async fn spammers(
    conn: &Connection,
    chat_id: i64,
    catalog: &PublicCatalog,
    request: &query::SelectRequest,
) -> anyhow::Result<query::Page> {
    qualify_membership_catalog(catalog)?;
    query::validate_select(catalog, request)?;
    ensure!(
        request.table == "telegram_chat_users"
            && request.limit == Some(100)
            && request.offset == 0
            && request.order_by.len() == 1
            && request.order_by[0].column == "spam_score"
            && request.order_by[0].direction == query::OrderDirection::Desc
            && request.filters.len() == 1
            && request.filters[0].column == "is_spammer"
            && request.filters[0].op == query::FilterOp::Eq
            && request.filters[0].value == Some(Value::Bool(true))
            && request.filters[0].values.is_empty()
            && !request.filters[0].case_sensitive,
        "unqualified native historical request"
    );
    let columns = request
        .columns
        .iter()
        .map(|name| {
            FIELDS
                .iter()
                .copied()
                .find(|(column, _)| *column == name.as_str())
                .context("unqualified membership selection")
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    ensure!(
        columns.len() == FIELDS.len()
            && columns
                .iter()
                .map(|(name, _)| *name)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == FIELDS.len(),
        "incomplete membership selection"
    );
    let fields = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT {fields} FROM telegram_chat_users WHERE chat_id=?1 AND is_spammer=1 ORDER BY spam_score DESC,chat_id ASC,telegram_user_id ASC LIMIT 101"
    );
    let mut rows = conn.query(&sql, (chat_id,)).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        // The extra row is necessary for has_more; PG also materializes its
        // typed cell previews before truncating to the 100-row page.
        let mut object = serde_json::Map::new();
        for (index, (name, ty)) in columns.iter().enumerate() {
            query::native_membership_cell(&mut object, name, ty, cell(&row, index, ty)?)?;
        }
        result.push(query::native_membership_pg_jsonb_order(Value::Object(
            object,
        )));
    }
    ensure!(result.len() <= 101, "historical page bound exceeded");
    query::finish_selected_page(result, 100, 0)
}
