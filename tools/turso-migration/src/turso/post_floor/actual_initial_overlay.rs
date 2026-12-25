//! Closed actual initial runtime overlay, schema-only. The app supplies
//! independently parser-canonicalized authored definitions, not target SQL.
//! No activation, owner epoch, arbitrary extra objects or writable handle.
use crate::native_schema::{strict_ddl_tokens, SchemaObject};
use anyhow::{ensure, Context, Result};
use std::collections::BTreeMap;
use turso::Connection;

const TABLES: &[&str] = &[
    "native_personal_word_counts",
    "native_personal_word_state",
    "native_personal_activity_days",
    "native_personal_reaction_totals",
    "native_topword_reply_intents",
    "native_stats_reply_batches",
    "native_stats_reply_pages",
    "telegram_ingress_owner",
    "telegram_ingress_receipt",
    "_anatase_native_search_revision_v1",
];
const INDEXES: &[(&str, &str)] = &[
    ("native_personal_word_rank", "native_personal_word_counts"),
    ("native_personal_word_token", "native_personal_word_counts"),
];
// Closed inventory, independently mirrored against the exact authored app
// fragments. No matching by prefix or target-observed names. Any new program
// object requires a reviewed change here as well as in the authored program.
fn expected_explicit() -> BTreeMap<(String, String), String> {
    let mut out = BTreeMap::new();
    for &table in TABLES {
        out.insert(("table".into(), table.into()), table.into());
    }
    for &(name, table) in INDEXES {
        out.insert(("index".into(), name.into()), table.into());
    }
    for (prefix, table) in [
        ("native_personal_word_source", "telegram_messages"),
        ("native_personal_word_count", "native_personal_word_counts"),
        ("native_personal_word_state", "native_personal_word_state"),
        (
            "native_personal_activity_day",
            "native_personal_activity_days",
        ),
        (
            "native_personal_reaction_snapshot",
            "telegram_message_reaction_counts",
        ),
        (
            "native_personal_reaction_event",
            "telegram_message_reactions",
        ),
        (
            "native_personal_reaction_total",
            "native_personal_reaction_totals",
        ),
        ("native_actual_ingress_inbox", "telegram_update_inbox"),
        ("native_actual_ingress_marker", "telegram_ingress_receipt"),
    ] {
        for verb in ["insert", "delete", "update"] {
            out.insert(("trigger".into(), format!("{prefix}_{verb}")), table.into());
        }
    }
    for table in [
        "telegram_messages",
        "telegram_user_profiles",
        "voice_transcription_jobs",
        "telegram_message_embeddings_gemma2",
    ] {
        for suffix in ["ins", "upd", "del"] {
            out.insert(
                (
                    "trigger".into(),
                    format!("_anatase_native_search_revision_v1_{table}_{suffix}"),
                ),
                table.into(),
            );
        }
    }
    for suffix in ["insert", "delete", "update"] {
        out.insert(
            (
                "trigger".into(),
                format!("_anatase_native_search_revision_v1_guard_{suffix}"),
            ),
            "_anatase_native_search_revision_v1".into(),
        );
    }
    out
}

// Exact implicit index identity, SQLite origin and ordered key columns from
// the authored composite PK/UNIQUE constraints. Integer-PK tables have no
// implied entry in this inventory. Never accept arbitrary autoindex prefixes.
const AUTO: &[(&str, &str, &str, &[&str])] = &[
    (
        "sqlite_autoindex_native_personal_word_counts_1",
        "native_personal_word_counts",
        "pk",
        &["chat_id", "user_id", "word"],
    ),
    (
        "sqlite_autoindex_native_personal_activity_days_1",
        "native_personal_activity_days",
        "pk",
        &["chat_id", "user_id", "editorial_day"],
    ),
    (
        "sqlite_autoindex_native_personal_reaction_totals_1",
        "native_personal_reaction_totals",
        "pk",
        &["chat_id", "user_id"],
    ),
    (
        "sqlite_autoindex_native_topword_reply_intents_1",
        "native_topword_reply_intents",
        "pk",
        &["bot_id", "update_id"],
    ),
    (
        "sqlite_autoindex_native_stats_reply_batches_1",
        "native_stats_reply_batches",
        "pk",
        &["bot_id", "update_id"],
    ),
    (
        "sqlite_autoindex_native_stats_reply_pages_1",
        "native_stats_reply_pages",
        "pk",
        &["bot_id", "update_id", "ordinal"],
    ),
    (
        "sqlite_autoindex_native_stats_reply_pages_2",
        "native_stats_reply_pages",
        "u",
        &["bot_id", "update_id", "telegram_message_id"],
    ),
    (
        "sqlite_autoindex_telegram_ingress_receipt_1",
        "telegram_ingress_receipt",
        "pk",
        &["bot_id", "update_id"],
    ),
];

fn authored_sql_identity(kind: &str, name: &str, target: &str, sql: &str) -> Result<bool> {
    let t = strict_ddl_tokens(sql)?;
    let identifier =
        |token: &str, expected: &str| token == expected || token == format!("\"{expected}\"");
    if !(t.first().map(String::as_str) == Some("create")
        && t.get(1).map(String::as_str) == Some(kind)
        && t.get(2).is_some_and(|tok| identifier(tok, name)))
    {
        return Ok(false);
    }
    Ok(match kind {
        "table" => name == target,
        "index" | "trigger" => t
            .iter()
            .position(|tok| tok == "on")
            .and_then(|i| t.get(i + 1))
            .is_some_and(|tok| identifier(tok, target)),
        _ => false,
    })
}

/// Opaque schema comparison input, not a proof or authority. Construct from
/// independently rendered compiled definitions, never an observed target.
/// The exact closed names/targets and implicit-index contract are enforced
/// regardless of caller; the initial source schema remains independently
/// manifest-pinned. No data/path/connection is retained or exposed.
pub struct ActualInitialOverlay {
    objects: Vec<SchemaObject>,
}
impl ActualInitialOverlay {
    pub fn from_authored_objects(
        authored: &BTreeMap<(String, String), (String, String)>,
    ) -> Result<Self> {
        let expected = expected_explicit();
        ensure!(
            expected.len() == 54 && authored.len() == expected.len(),
            "actual initial overlay object count mismatch"
        );
        let mut objects = Vec::with_capacity(expected.len());
        for ((kind, name), (target, sql)) in authored {
            ensure!(
                expected.get(&(kind.clone(), name.clone())) == Some(target)
                    && authored_sql_identity(kind, name, target, sql)?,
                "actual initial overlay authored identity mismatch"
            );
            objects.push(SchemaObject {
                kind: kind.clone(),
                name: name.clone(),
                table_name: target.clone(),
                sql: Some(sql.clone()),
            });
        }
        Ok(Self { objects })
    }

    /// Check the independently built reference tables' complete implicit
    /// indexes. The source inbox scratch table is intentionally not an overlay
    /// table; its reference index is not authorized by this method.
    pub async fn verify_reference_autoindexes(&self, conn: &Connection) -> Result<()> {
        let mut rows=conn.query("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE type='index' AND sql IS NULL ORDER BY name",()).await?;
        let mut objects = Vec::new();
        while let Some(row) = rows.next().await? {
            let target = row.get::<String>(2)?;
            if TABLES.contains(&target.as_str()) {
                objects.push(SchemaObject {
                    kind: row.get(0)?,
                    name: row.get(1)?,
                    table_name: target,
                    sql: row.get(3)?,
                });
            }
        }
        drop(rows);
        self.remove_autoindexes(conn, &mut objects).await?;
        ensure!(
            objects.is_empty(),
            "unexpected actual initial reference autoindex"
        );
        Ok(())
    }

    async fn remove_autoindexes(
        &self,
        conn: &Connection,
        objects: &mut Vec<SchemaObject>,
    ) -> Result<()> {
        for &(name, table, origin, keys) in AUTO {
            let position = objects
                .iter()
                .position(|o| o.name == name)
                .context("missing exact actual initial autoindex")?;
            let actual = objects.remove(position);
            ensure!(
                actual.kind == "index" && actual.table_name == table && actual.sql.is_none(),
                "actual initial autoindex schema mismatch"
            );
            // Names and table identifiers are fixed reviewed constants here.
            let mut list = conn
                .query(&format!("PRAGMA index_list({table})"), ())
                .await?;
            let mut found = false;
            while let Some(row) = list.next().await? {
                if row.get::<String>(1)? == name {
                    ensure!(
                        !found
                            && row.get::<i64>(2)? == 1
                            && row.get::<String>(3)? == origin
                            && row.get::<i64>(4)? == 0,
                        "actual initial autoindex constraint mismatch"
                    );
                    found = true;
                }
            }
            ensure!(found, "actual initial autoindex constraint missing");
            drop(list);
            let mut info = conn
                .query(&format!("PRAGMA index_info({name})"), ())
                .await?;
            for (ordinal, key) in keys.iter().enumerate() {
                let row = info
                    .next()
                    .await?
                    .context("actual initial autoindex key missing")?;
                ensure!(
                    row.get::<i64>(0)? == i64::try_from(ordinal)? && row.get::<String>(2)? == *key,
                    "actual initial autoindex key order mismatch"
                );
            }
            ensure!(
                info.next().await?.is_none(),
                "extra actual initial autoindex key"
            );
        }
        Ok(())
    }

    /// Remove only the exact independently authored overlay from the full
    /// observed catalogue. Caller must independently compare the remaining
    /// source manifest/metadata/observation schema; no prefix exemptions.
    pub(super) async fn remove_and_verify(
        &self,
        conn: &Connection,
        observed: &mut Vec<SchemaObject>,
    ) -> Result<()> {
        for expected in &self.objects {
            let position = observed
                .iter()
                .position(|o| o.name == expected.name)
                .context("missing actual initial authored object")?;
            let actual = observed.remove(position);
            ensure!(
                actual.kind == expected.kind
                    && actual.table_name == expected.table_name
                    && strict_ddl_tokens(
                        actual
                            .sql
                            .as_deref()
                            .context("missing actual initial authored SQL")?
                    )? == strict_ddl_tokens(
                        expected
                            .sql
                            .as_deref()
                            .context("missing canonical actual initial SQL")?
                    )?,
                "actual initial authored object mismatch"
            );
        }
        self.remove_autoindexes(conn, observed).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn closed_actual_initial_overlay_rejects_missing_wrong_extra_names() -> Result<()> {
        let expected = expected_explicit();
        assert_eq!(expected.len(), 54);
        let mut authored = expected
            .into_iter()
            .map(|((kind, name), target)| {
                let sql = match kind.as_str() {
                    "table" => format!("CREATE TABLE {name}(id INTEGER)"),
                    "index" => format!("CREATE INDEX {name} ON {target}(id)"),
                    _ => format!(
                        "CREATE TRIGGER {name} BEFORE INSERT ON {target} BEGIN SELECT 1; END"
                    ),
                };
                ((kind, name), (target, sql))
            })
            .collect::<BTreeMap<_, _>>();
        // Positive actual authored definitions are checked by the existing
        // terminal-pinned application integration, not by dummy SQL here.
        let key = (
            "trigger".into(),
            "native_actual_ingress_marker_insert".into(),
        );
        let original = authored.remove(&key).unwrap();
        assert!(ActualInitialOverlay::from_authored_objects(&authored).is_err());
        authored.insert(key.clone(), ("wrong_table".into(), original.1.clone()));
        assert!(ActualInitialOverlay::from_authored_objects(&authored).is_err());
        authored.insert(key, original);
        authored.insert(
            ("table".into(), "native_personal_unexpected".into()),
            (
                "native_personal_unexpected".into(),
                "CREATE TABLE fixture(id INTEGER)".into(),
            ),
        );
        assert!(ActualInitialOverlay::from_authored_objects(&authored).is_err());
        Ok(())
    }
}
