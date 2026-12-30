//! Test-only synthetic post-ack fallback rehearsal; not a replay API.
//! The pinned fixture and its exact old/post checkpoints are mandatory.
use super::*;
use crate::{model::topological_order, pg, sequences::OwnedSequence};
use anyhow::ensure;
use serde_json::{json, Value as Json};
use sqlx::{postgres::PgConnection, Connection as _};

type Row = BTreeMap<String, LogicalValue>;
type Rows = BTreeMap<String, Row>;
type Tables = BTreeMap<String, Rows>;
type Floors = BTreeMap<String, i64>;
type PgFloors = BTreeMap<String, (i64, bool)>;

const SNAPSHOT: &str = "48e8286b6808af24561ef3074a716f4d94d4ea7c001671481581b93cffa25c1b";
const RECEIPT: &str = "0f4374df58f8ee14ed28639341bc8d47c639e22f95a37a4d02abe8b35c7b161b";
const RELATIONS: &[&str] = &[
    "post_comment_jobs",
    "telegram_chat_member_events",
    "telegram_chat_member_snapshots",
    "telegram_chat_users",
    "telegram_gemma2_claim_clock",
    "telegram_message_edits",
    "telegram_message_embeddings_gemma2",
    "telegram_message_reaction_counts",
    "telegram_message_reactions",
    "telegram_message_url_evidence",
    "telegram_message_url_evidence_runs",
    "telegram_messages",
    "telegram_poll_answers",
    "telegram_poll_inbox",
    "telegram_poll_option_events",
    "telegram_profile_refresh_intents",
    "telegram_qr_scan_jobs",
    "telegram_update_inbox",
    "telegram_user_profiles",
    "telegram_username_aliases",
    "voice_transcription_jobs",
];

fn qualified(schema: &str, name: &str) -> Result<String> {
    Ok(format!(
        "{}.{}",
        quote_identifier(schema)?,
        quote_identifier(name)?
    ))
}

fn digest(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    Ok(crate::model::hex_encode(&Sha256::digest(std::fs::read(
        path,
    )?)))
}

fn snapshot_rows(snapshot: &SnapshotData) -> Result<Tables> {
    snapshot
        .header
        .tables
        .iter()
        .map(|t| {
            let mut rows = Rows::new();
            for row in &snapshot.rows_by_table[&t.name] {
                ensure!(
                    rows.insert(t.pk_json(&row.values)?, row.values.clone())
                        .is_none(),
                    "duplicate baseline"
                );
            }
            Ok((t.name.clone(), rows))
        })
        .collect()
}

async fn read_pg(conn: &mut PgConnection, tables: &[TableSchema]) -> Result<Tables> {
    let mut out = Tables::new();
    for t in tables {
        out.insert(t.name.clone(), pg::recovery_read_rows_on(conn, t).await?);
    }
    Ok(out)
}

async fn read_native(conn: &Connection, tables: &[TableSchema]) -> Result<Tables> {
    let mut out = Tables::new();
    for t in tables {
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
            ensure!(
                found.insert(t.pk_json(&values)?, values).is_none(),
                "duplicate native key"
            );
        }
        out.insert(t.name.clone(), found);
    }
    Ok(out)
}

async fn native_floors(conn: &Connection) -> Result<Floors> {
    let mut out = Floors::new();
    let mut rows = conn
        .query("SELECT name,seq FROM sqlite_sequence", ())
        .await?;
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(0)?;
        let floor = row.get::<i64>(1)?;
        ensure!(
            floor >= 0 && out.insert(name, floor).is_none(),
            "invalid native floor"
        );
    }
    Ok(out)
}

async fn pg_floors(conn: &mut PgConnection, sequences: &[OwnedSequence]) -> Result<PgFloors> {
    let mut out = PgFloors::new();
    for s in sequences {
        let owned: Option<String> = sqlx::query_scalar("SELECT pg_get_serial_sequence($1,$2)")
            .bind(format!("{}.{}", s.table_schema, s.table_name))
            .bind(&s.column_name)
            .fetch_one(&mut *conn)
            .await?;
        ensure!(
            owned.as_deref() == Some(format!("{}.{}", s.sequence_schema, s.sequence_name).as_str()),
            "ownership drift"
        );
        let row: (i64, bool) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT last_value::bigint,is_called FROM {}",
            qualified(&s.sequence_schema, &s.sequence_name)?
        )))
        .fetch_one(&mut *conn)
        .await?;
        ensure!(
            out.insert(s.table_name.clone(), row).is_none(),
            "multiple sequence owners unsupported"
        );
    }
    Ok(out)
}

fn row_json(t: &TableSchema, row: &Row) -> Result<Json> {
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

async fn write_row(
    conn: &mut PgConnection,
    t: &TableSchema,
    before: Option<&Row>,
    after: &Row,
) -> Result<()> {
    let table = qualified(&t.schema, &t.name)?;
    let names = t
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    // jsonb_populate_record converts explicit JSON null to SQL NULL, even
    // for JSONB columns. Extract those columns from the original object
    // with bound keys; the missing-key/explicit-null distinction survives.
    let mut jsonb_keys = Vec::new();
    let projections = t
        .columns
        .iter()
        .zip(&names)
        .map(|(c, n)| {
            if c.udt_name == "jsonb" {
                jsonb_keys.push(&c.name);
                let param = jsonb_keys.len() + 1;
                format!("($1::jsonb -> ${param}::text) AS {n}")
            } else {
                format!("typed.{n}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let from = format!(
        "(SELECT {projections} FROM jsonb_populate_record(NULL::{table}, $1::jsonb) AS typed) AS src"
    );
    let sql = if let Some(old) = before {
        let sets = t
            .columns
            .iter()
            .zip(&names)
            .filter(|(c, _)| old.get(&c.name) != after.get(&c.name))
            .map(|(_, n)| format!("{n}=src.{n}"))
            .collect::<Vec<_>>()
            .join(", ");
        ensure!(!sets.is_empty(), "empty update");
        let predicate = t
            .primary_key
            .iter()
            .map(|n| quote_identifier(n).map(|q| format!("dst.{q} IS NOT DISTINCT FROM src.{q}")))
            .collect::<Result<Vec<_>>>()?
            .join(" AND ");
        format!("UPDATE {table} AS dst SET {sets} FROM {from} WHERE {predicate}")
    } else {
        format!(
            "INSERT INTO {table} ({}) SELECT {} FROM {from}",
            names.join(", "),
            names
                .iter()
                .map(|n| format!("src.{n}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_json(t, after)?);
    for key in jsonb_keys {
        query = query.bind(key);
    }
    let changed = query.execute(conn).await?.rows_affected();
    ensure!(changed == 1, "unexpected affected-row count");
    Ok(())
}

fn expected_after(frozen: &Tables, before: &Tables, after: &Tables) -> Result<Tables> {
    let mut expected = frozen.clone();
    ensure!(before.keys().eq(after.keys()), "partial checkpoints");
    for (name, old) in before {
        let post = &after[name];
        let target = expected.get_mut(name).context("no source table")?;
        ensure!(
            target == old,
            "partial or mismatched pre-checkpoint in {name}"
        );
        for (key, row) in old {
            ensure!(
                target.get(key) == Some(row),
                "old checkpoint mismatch in {name}"
            );
            ensure!(
                post.contains_key(key),
                "delete recovery not qualified in {name}"
            );
        }
        for (key, row) in post {
            if old.contains_key(key) || !target.contains_key(key) {
                target.insert(key.clone(), row.clone());
            } else {
                bail!("new key collides outside checkpoint in {name}");
            }
        }
    }
    Ok(expected)
}

#[allow(clippy::too_many_arguments)] // test-only exact input contract
async fn apply(
    conn: &mut PgConnection,
    schemas: &[TableSchema],
    selected: &[TableSchema],
    frozen: &Tables,
    before: &Tables,
    after: &Tables,
    expected: &Tables,
    seq: &[OwnedSequence],
    frozen_seq: &PgFloors,
    new_floors: &Floors,
    old_floors: &Floors,
) -> Result<()> {
    // All checks/readback are within the bounded transaction, with exclusive
    // table locks. Only synthetic isolated fallback is admitted.
    for t in schemas {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
            qualified(&t.schema, &t.name)?
        )))
        .execute(&mut *conn)
        .await?;
    }
    ensure!(
        &read_pg(conn, schemas).await? == frozen,
        "fallback is not exactly frozen"
    );
    ensure!(
        &pg_floors(conn, seq).await? == frozen_seq,
        "fallback sequence drift"
    );
    for name in topological_order(selected)? {
        let t = selected
            .iter()
            .find(|t| t.name == name)
            .context("missing table")?;
        for (key, row) in &after[&name] {
            let old = before[&name].get(key);
            if old != Some(row) {
                write_row(conn, t, old, row).await?;
            }
        }
    }
    let mut expected_seq = frozen_seq.clone();
    ensure!(
        old_floors.keys().eq(new_floors.keys()),
        "native floor set drift"
    );
    for (name, new) in new_floors {
        let old = old_floors[name];
        ensure!(*new >= old, "native floor regression");
        if *new == old {
            continue;
        }
        let s = seq
            .iter()
            .find(|s| s.table_name == *name)
            .context("changed unsupported allocator")?;
        ensure!(
            s.increment == 1 && s.cache == 1 && !s.cycle && frozen_seq[name] == (old, true),
            "native/PG floor mismatch"
        );
        let next = new.checked_add(1).context("floor overflow")?;
        ensure!(next <= s.maximum && next >= s.minimum, "floor range");
        // RESTART is transactional, unlike setval.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE {} RESTART WITH {next}",
            qualified(&s.sequence_schema, &s.sequence_name)?
        )))
        .execute(&mut *conn)
        .await?;
        expected_seq.insert(name.clone(), (next, false));
    }
    let actual = read_pg(conn, schemas).await?;
    if &actual != expected {
        // Only schema names and mismatch counts; no raw Telegram data,
        // primary keys, request bodies, or receipt identifiers.
        for (table, desired) in expected {
            let got = &actual[table];
            let missing = desired.keys().filter(|key| !got.contains_key(*key)).count();
            let extra = got.keys().filter(|key| !desired.contains_key(*key)).count();
            let mut fields = BTreeMap::<String, usize>::new();
            for (key, row) in desired {
                if let Some(other) = got.get(key) {
                    for (field, v) in row {
                        if other.get(field) != Some(v) {
                            *fields.entry(field.clone()).or_default() += 1;
                        }
                    }
                }
            }
            if missing > 0 || extra > 0 || !fields.is_empty() {
                eprintln!(
                    "reverse parity blocker table={table} missing={missing} extra={extra} differing_fields={fields:?}"
                );
            }
        }
        bail!("source triggers or typed data diverged");
    }
    ensure!(
        pg_floors(conn, seq).await? == expected_seq,
        "post-reconciliation sequence drift"
    );
    Ok(())
}

// A freshly reconstructed synthetic source has fixture default timestamps
// generated by clock_timestamp()/now(). Restore ONLY the independently
// frozen fixture's explicitly enumerated timestamp values, before defining
// the fallback checkpoint. This is not a general normalization policy.
async fn restore_fixture_clock(
    conn: &mut PgConnection,
    schemas: &[TableSchema],
    frozen: &Tables,
) -> Result<()> {
    let actual = read_pg(conn, schemas).await?;
    for t in schemas {
        let old = &actual[&t.name];
        let pinned = &frozen[&t.name];
        ensure!(old.keys().eq(pinned.keys()), "fixture key drift");
        for (key, row) in pinned {
            let other = &old[key];
            if row == other {
                continue;
            }
            for (field, v) in row {
                if other.get(field) == Some(v) {
                    continue;
                }
                ensure!(
                    matches!(
                        (t.name.as_str(), field.as_str()),
                        (
                            "post_comment_jobs",
                            "created_at" | "next_attempt_at" | "updated_at"
                        ) | ("telegram_chat_users", "created_at" | "updated_at")
                            | ("telegram_message_reaction_counts", "updated_at")
                            | ("telegram_message_reactions", "created_at")
                            | ("telegram_risk_captcha_challenges", "setup_next_attempt_at")
                            | ("voice_transcription_jobs", "updated_at")
                    ),
                    "fixture uses unqualified nondeterminism: {}.{}",
                    t.name,
                    field
                );
                let (LogicalValue::Text(a), Some(LogicalValue::Text(b))) = (v, other.get(field))
                else {
                    bail!("fixture timestamp type drift")
                };
                ensure!(
                    a.starts_with("2026-12-22 19:55")
                        && chrono::DateTime::parse_from_rfc3339(&a.replace(' ', "T")).is_ok()
                        && chrono::DateTime::parse_from_rfc3339(&b.replace(' ', "T")).is_ok(),
                    "fixture timestamp pin drift"
                );
            }
            write_row(conn, t, Some(other), row).await?;
        }
    }
    ensure!(
        &read_pg(conn, schemas).await? == frozen,
        "fixture not exactly restored; constraints/triggers not disabled"
    );
    Ok(())
}

// Exact engine-private autoincrement relations created by pinned Turso.
// Their state must remain the observed unused identity initializer;
// sqlite_sequence (not these tables) holds the tested application floors.
const ALLOCATORS: &[&str] = &[
    "post_comment_jobs",
    "telegram_chat_member_events",
    "telegram_message_edits",
    "telegram_message_reactions",
    "telegram_messages",
    "telegram_qr_scan_jobs",
    "voice_transcription_jobs",
];

async fn require_native_set(conn: &Connection, post: bool) -> Result<()> {
    let mut rows = conn
        .query("SELECT name FROM sqlite_schema WHERE type='table'", ())
        .await?;
    let mut seen = BTreeSet::new();
    while let Some(row) = rows.next().await? {
        seen.insert(row.get::<String>(0)?);
    }
    let mut required: BTreeSet<String> = RELATIONS.iter().map(|n| n.to_string()).collect();
    required.insert("sqlite_sequence".into());
    for name in ALLOCATORS {
        let internal = format!("__turso_internal_seq___turso_internal_autoincrement_{name}");
        required.insert(internal.clone());
        let mut internal_rows = conn
            .query(
                &format!("SELECT value,is_called,start,inc,min,max,cycle FROM \"{internal}\""),
                (),
            )
            .await?;
        let row = internal_rows
            .next()
            .await?
            .context("missing internal allocator")?;
        let values = (0..7)
            .map(|i| row.get::<i64>(i))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        ensure!(
            values == [1, 0, 1, 1, 1, i64::MAX, 0] && internal_rows.next().await?.is_none(),
            "changed engine-private allocator not qualified"
        );
    }
    if post {
        required.extend(
            [
                "_anatase_native_search_revision_v1",
                "native_personal_word_counts",
                "native_personal_word_state",
                "native_topword_reply_intents",
            ]
            .map(str::to_owned),
        );
        // The local personal word aggregate is reconstructible from the archived
        // text rows, not transferred as a source table. Require complete
        // source/applied epoch and single fixture scope. Never drop a durable
        // reply intent: only the empty relation is admissible in this lane.
        let mut r = conn
            .query("SELECT count(*) FROM native_topword_reply_intents", ())
            .await?;
        ensure!(
            r.next().await?.context("intent inventory")?.get::<i64>(0)? == 0,
            "nonempty reply receipt relation requires its own reverse lane"
        );
        let mut r = conn
            .query(
                "SELECT chat_id,source_epoch,applied_epoch FROM native_personal_word_state",
                (),
            )
            .await?;
        let state = r.next().await?.context("personal words state")?;
        ensure!(
            state.get::<i64>(0)? == -1004242
                && state.get::<i64>(1)? == state.get::<i64>(2)?
                && r.next().await?.is_none(),
            "incomplete/unscoped derived aggregate"
        );
        let mut r=conn.query("SELECT count(*) FROM native_personal_word_counts WHERE chat_id<>-1004242 OR occurrences<=0",()).await?;
        ensure!(
            r.next().await?.context("word inventory")?.get::<i64>(0)? == 0,
            "unqualified derived aggregate scope"
        );
        let mut r = conn
            .query(
                "SELECT snapshot_id,capture_seq FROM _anatase_native_search_revision_v1",
                (),
            )
            .await?;
        let row = r.next().await?.context("search revision")?;
        ensure!(
            row.get::<String>(0)? == SNAPSHOT
                && row.get::<i64>(1)? == 0
                && r.next().await?.is_none(),
            "search revision pin drift"
        );
    }
    ensure!(
        seen == required,
        "unqualified native relation set (missing {:?}, unknown {:?})",
        required.difference(&seen).collect::<Vec<_>>(),
        seen.difference(&required).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "independent synthetic actual PG16 fallback, source checkpoint and copied native v3 export"]
async fn synthetic_post_ack_reverse_reconciliation() -> Result<()> {
    let src = Path::new(&std::env::var("ANATASE_SYNTHETIC_REVERSE_SOURCE")?).to_owned();
    let folder = Path::new(&std::env::var("ANATASE_SYNTHETIC_REVERSE_CHECKPOINT")?).to_owned();
    let snap_path = src.join("final.jsonl");
    let seq_path = src.join("sequences.json");
    ensure!(
        digest(&snap_path)? == "86a9e1fafd08075ee509553e1a0ed50024a6a2eebfb811d64e9700b90ef70586",
        "unpinned source row file"
    );
    ensure!(
        digest(&seq_path)? == "698b6fa4f9ff963ffb84e1c9596032788905b40b6733e6f1aee71cb73ba3b975",
        "unpinned source sequence file"
    );
    let source = crate::read_snapshot_file(snap_path.to_str().context("snapshot path")?)?;
    source.validate_payload()?;
    ensure!(
        source.header.snapshot_id == SNAPSHOT
            && source.header.tables.len() == 66
            && source.rows_by_table.values().map(Vec::len).sum::<usize>() == 292,
        "incorrect synthetic source"
    );
    let schema = &source.header.tables;
    let selected: Vec<_> = schema
        .iter()
        .filter(|t| RELATIONS.contains(&t.name.as_str()))
        .cloned()
        .collect();
    ensure!(selected.len() == RELATIONS.len(), "missing selected schema");
    let checkpoint: Json = serde_json::from_slice(&std::fs::read(folder.join("checkpoint.json"))?)?;
    let tables: BTreeSet<String> = serde_json::from_value(checkpoint["tables"].clone())?;
    ensure!(
        checkpoint["format"] == json!("anatase-synthetic-post-ack-v1")
            && checkpoint["snapshot_id"] == json!(SNAPSHOT)
            && checkpoint["receipt_sha256"] == json!(RECEIPT)
            && checkpoint["scope"] == json!(-1004242)
            && checkpoint["bot_id"] == json!(123456)
            && checkpoint["modelled_next_offset"] == json!(999973)
            && tables == RELATIONS.iter().map(|t| t.to_string()).collect(),
        "checkpoint identity drift"
    );
    let updates: Vec<i64> = (998901..=998906).chain([999971, 999972]).collect();
    ensure!(
        checkpoint["done_update_ids"] == json!(updates),
        "checkpoint cursor drift"
    );
    let manifest =
        crate::sequences::read_sequence_manifest(seq_path.to_str().context("sequence path")?)?;
    ensure!(
        manifest.evidence.snapshot_id == SNAPSHOT
            && manifest.evidence.snapshot_rows_sha256 == source.header.rows_sha256
            && manifest.evidence.sequences.len() == 33,
        "sequence pin drift"
    );
    let sequences = &manifest.evidence.sequences;
    let frozen_seq: PgFloors = sequences
        .iter()
        .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
        .collect();
    ensure!(frozen_seq.len() == 33, "duplicate source sequence");
    let frozen = snapshot_rows(&source)?;
    // Work on copies only: the app-exported before/after evidence may include
    // uncheckpointed WAL frames. Never open the original files.
    let tmp = tempfile::tempdir()?;
    for name in ["before.db", "after.db"] {
        std::fs::copy(folder.join(name), tmp.path().join(name))?;
        let wal = format!("{name}-wal");
        if folder.join(&wal).exists() {
            std::fs::copy(folder.join(&wal), tmp.path().join(&wal))?;
        }
    }
    let pre = open_target(
        tmp.path().join("before.db").to_str().context("pre path")?,
        false,
    )
    .await?;
    let post = open_target(
        tmp.path().join("after.db").to_str().context("post path")?,
        false,
    )
    .await?;
    require_native_set(&pre.conn, false).await?;
    require_native_set(&post.conn, true).await?;
    let before = read_native(&pre.conn, &selected).await?;
    let after = read_native(&post.conn, &selected).await?;
    let old_floors = native_floors(&pre.conn).await?;
    let new_floors = native_floors(&post.conn).await?;
    let floor_names: BTreeSet<_> = ALLOCATORS.iter().copied().collect();
    ensure!(
        old_floors
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            == floor_names
            && new_floors
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>()
                == floor_names,
        "allocator relation set drift"
    );
    for (name, old) in &old_floors {
        ensure!(
            frozen_seq.get(name) == Some(&(*old, true)),
            "old allocator mismatch"
        );
    }

    let expected = expected_after(&frozen, &before, &after)?;
    let mut partial = before.clone();
    let first = partial
        .values_mut()
        .find(|r| !r.is_empty())
        .context("empty fixture")?;
    first.pop_first();
    ensure!(
        expected_after(&frozen, &partial, &after).is_err(),
        "partial old checkpoint accepted"
    );
    let mut deletion = after.clone();
    let (table, key) = before
        .iter()
        .find_map(|(t, r)| r.keys().next().map(|k| (t, k)))
        .context("no old key")?;
    deletion.get_mut(table).unwrap().remove(key);
    ensure!(
        expected_after(&frozen, &before, &deletion).is_err(),
        "unsupported deletion accepted"
    );
    ensure!(
        expected_after(&expected, &before, &after).is_err(),
        "stale checkpoint accepted"
    );
    ensure!(
        before != after
            && frozen != expected
            && new_floors["telegram_messages"] > old_floors["telegram_messages"]
            && new_floors["voice_transcription_jobs"] > old_floors["voice_transcription_jobs"],
        "no actual post-ack changes"
    );
    // All selected post rows are imported through source FK/check/trigger
    // semantics. Prove the snapshot alone misses the update and receipt.
    let contains = |map: &Tables, table: &str, column: &str, id: i64| {
        map[table]
            .values()
            .any(|r| r.get(column) == Some(&LogicalValue::Int(id)))
    };
    for id in updates {
        ensure!(
            !contains(&frozen, "telegram_update_inbox", "update_id", id)
                && contains(&expected, "telegram_update_inbox", "update_id", id),
            "modelled ack not recoverable from old snapshot"
        );
    }
    for (message_id, status) in [(998903, "confirmed"), (998905, "unknown")] {
        let row = expected["voice_transcription_jobs"]
            .values()
            .find(|r| r.get("message_id") == Some(&LogicalValue::Int(message_id)))
            .context("missing receipt")?;
        ensure!(
            row.get("full_text_delivery_state") == Some(&LogicalValue::Text(status.into())),
            "receipt state lost"
        );
        match status {
            "confirmed" => ensure!(
                matches!(row.get("full_text_message_id"), Some(LogicalValue::Int(n)) if *n > 0)
                    && matches!(row.get("full_text_file_id"),Some(LogicalValue::Text(s)) if !s.is_empty()),
                "confirmed receipt lost addressability"
            ),
            "unknown" => ensure!(
                row.get("full_text_message_id") == Some(&LogicalValue::Null)
                    && row.get("full_text_file_id") == Some(&LogicalValue::Null),
                "invented document receipt"
            ),
            _ => unreachable!(),
        }
        ensure!(
            !contains(
                &frozen,
                "voice_transcription_jobs",
                "message_id",
                message_id
            ),
            "receipt already in old checkpoint"
        );
    }

    let url = std::env::var("ANATASE_SYNTHETIC_REVERSE_PG_URL")?;
    let port = url
        .strip_prefix("postgres://postgres:synthetic-local-only@127.0.0.1:")
        .and_then(|u| u.strip_suffix("/anatase_reverse_probe"))
        .context("only isolated synthetic fallback is allowed")?;
    ensure!(port.parse::<u16>().is_ok(), "invalid fixture port");
    let mut pg = pg::connect_pg(&url).await?;
    let profile:(String,String,String,String,String,String,String,String)=sqlx::query_as("SELECT current_database()::text,current_setting('server_version_num'),current_setting('server_encoding'),datlocprovider::text,datcollate,datctype,datcollversion,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()").fetch_one(&mut pg).await?;
    ensure!(
        profile
            == (
                "anatase_reverse_probe".into(),
                "160014".into(),
                "UTF8".into(),
                "c".into(),
                "en_US.utf8".into(),
                "en_US.utf8".into(),
                "2.36".into(),
                "2.36".into()
            ),
        "PG profile drift"
    );
    let names: Vec<_> = schema.iter().map(|t| t.name.clone()).collect();
    let actual_schema = pg::discover_schema(&mut pg, "public", &names).await?;
    ensure!(
        actual_schema
            .iter()
            .map(|t| (&t.name, t))
            .collect::<BTreeMap<_, _>>()
            == schema.iter().map(|t| (&t.name, t)).collect(),
        "source schema drift"
    );
    let mut tx = pg.begin().await?;
    restore_fixture_clock(&mut tx, schema, &frozen).await?;
    tx.commit().await?;
    // Transaction abort is part of the proof, not an informal promise.
    let mut tx = pg.begin().await?;
    apply(
        &mut tx,
        schema,
        &selected,
        &frozen,
        &before,
        &after,
        &expected,
        sequences,
        &frozen_seq,
        &new_floors,
        &old_floors,
    )
    .await?;
    tx.rollback().await?;
    ensure!(
        read_pg(&mut pg, schema).await? == frozen
            && pg_floors(&mut pg, sequences).await? == frozen_seq,
        "rollback failed"
    );
    let mut tx = pg.begin().await?;
    apply(
        &mut tx,
        schema,
        &selected,
        &frozen,
        &before,
        &after,
        &expected,
        sequences,
        &frozen_seq,
        &new_floors,
        &old_floors,
    )
    .await?;
    tx.commit().await?;
    ensure!(
        read_pg(&mut pg, schema).await? == expected,
        "committed readback mismatch"
    );
    let mut tx = pg.begin().await?;
    ensure!(
        apply(
            &mut tx,
            schema,
            &selected,
            &frozen,
            &before,
            &after,
            &expected,
            sequences,
            &frozen_seq,
            &new_floors,
            &old_floors
        )
        .await
        .is_err(),
        "second application must refuse"
    );
    tx.rollback().await?;
    ensure!(
        read_pg(&mut pg, schema).await? == expected,
        "repeat changed fallback"
    );
    eprintln!(
        "synthetic reverse lane: 66 tables, 33 allocators, modelled cursor, exact typed readback; transaction rollback and replay refusal"
    );
    Ok(())
}

// Separate generated-only data-class lane. Original exact reverse gate,
// fixtures, supported types and delete refusal above remain unchanged.
#[path = "reverse_classes.rs"]
mod reverse_classes;

// Separate synthetic named non-PK public identity allocator lane.
#[path = "reverse_observation.rs"]
mod reverse_observation;

// Separate synthetic native-only receipt preservation/refusal proof.
#[path = "reverse_receipts.rs"]
mod reverse_receipts;

// Independent SQL NULL / JSON null reverse writer class.
#[path = "reverse_json_null.rs"]
mod reverse_json_null;

// Separate exact synthetic native79 DJS after-image lane (never a production API).
#[path = "reverse_native79_rules.rs"]
mod reverse_native79_rules;
