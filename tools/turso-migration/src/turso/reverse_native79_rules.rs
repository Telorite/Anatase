//! Round-trip of the exact 79-table synthetic input through real DJS
//! storage operations, then an isolated PostgreSQL fallback. No Telegram,
//! production connections, receipt promotion, or serving authorization.
use super::*;
use sqlx::postgres::{PgConnectOptions, PgSslMode};
#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;

#[tokio::test]
#[ignore = "requires pinned synthetic native79 before/after and a disposable local PG fixture"]
async fn synthetic_native79_rules_reverse_reconciliation() -> Result<()> {
    reconcile_pinned_fixture(false).await
}

#[tokio::test]
#[ignore = "requires pinned synthetic native79 reaction/flood after-image and a disposable local PG fixture"]
async fn synthetic_native79_rule_deletions_reverse() -> Result<()> {
    reconcile_pinned_fixture(true).await
}

// This is an independently authored, two-leaf-table synthetic deletion
// witness, not a general DELETE replay API. The old reconciliation helper
// still refuses deleted rows, including these rows, in its normal mode.
fn deletion_fixture_expected(
    schemas: &[TableSchema],
    frozen: &Tables,
    after: &Tables,
) -> Result<(Tables, Tables, Tables)> {
    let deleted_tables = ["rule_message_likes", "rule_flood_events"];
    for t in schemas {
        ensure!(
            !t.foreign_keys
                .iter()
                .any(|fk| deleted_tables.contains(&fk.ref_table.as_str()))
                && (!deleted_tables.contains(&t.name.as_str()) || t.foreign_keys.is_empty()),
            "deletion fixture tables must be independent leaves"
        );
    }
    let integer = LogicalValue::Int;
    let text = |value: &str| LogicalValue::Text(value.to_owned());
    let removed = [
        (
            "rule_message_likes",
            Row::from([
                ("bot_id".into(), integer(11)),
                ("chat_id".into(), integer(-22)),
                ("message_id".into(), integer(42)),
                ("user_id".into(), text("u")),
                (
                    "created_at".into(),
                    text("2026-01-02 03:04:05.123456+00:00"),
                ),
            ]),
        ),
        (
            "rule_flood_events",
            Row::from([
                ("bot_id".into(), integer(11)),
                ("chat_id".into(), integer(-22)),
                ("message_id".into(), integer(42)),
                ("user_id".into(), text("u")),
                ("occurred_at".into(), integer(123)),
            ]),
        ),
    ];
    let added = [
        (
            "rule_reaction_events",
            Row::from([
                ("bot_id".into(), integer(11)),
                ("chat_id".into(), integer(-22)),
                ("event_id".into(), text("fixture-delete-like")),
            ]),
        ),
        (
            "rule_flood_events",
            Row::from([
                ("bot_id".into(), integer(11)),
                ("chat_id".into(), integer(-22)),
                ("message_id".into(), integer(43)),
                ("user_id".into(), text("u")),
                ("occurred_at".into(), integer(172923)),
            ]),
        ),
    ];
    let lookup = |name: &str| {
        schemas
            .iter()
            .find(|table| table.name == name)
            .context("fixture table absent")
    };
    let mut intermediate = frozen.clone();
    for (name, row) in added {
        let key = lookup(name)?.pk_json(&row)?;
        ensure!(
            intermediate
                .get_mut(name)
                .context("fixture table absent")?
                .insert(key, row)
                .is_none(),
            "fixture insertion collides"
        );
    }
    let mut expected = intermediate.clone();
    for (name, row) in removed {
        let key = lookup(name)?.pk_json(&row)?;
        ensure!(
            expected
                .get_mut(name)
                .context("fixture table absent")?
                .remove(&key)
                == Some(row),
            "old deletion fixture mismatch"
        );
    }
    ensure!(
        &expected == after,
        "native deletion after-image differs from independent four-row model"
    );
    ensure!(
        expected_after(frozen, frozen, after)
            .is_err_and(|e| e.to_string().contains("delete recovery not qualified")),
        "existing no-delete rehearsal must still fail closed"
    );
    let expected_intermediate = expected_after(frozen, frozen, &intermediate)?;
    Ok((intermediate, expected_intermediate, expected))
}

// Only the two exact rows established by the synthetic snapshot/model may
// be removed, after the existing apply() has checked all tables and acquired
// exclusive locks in the same disposable transaction. No generic deletion
// path or runtime selector is introduced.
async fn finish_fixture_deletions(
    conn: &mut PgConnection,
    schemas: &[TableSchema],
    expected: &Tables,
) -> Result<()> {
    let likes = sqlx::query("DELETE FROM public.rule_message_likes WHERE bot_id=$1 AND chat_id=$2 AND message_id=$3 AND user_id=$4 AND created_at=$5::text::timestamptz")
        .bind(11_i64).bind(-22_i64).bind(42_i64).bind("u").bind("2026-01-02 03:04:05.123456+00:00")
        .execute(&mut *conn).await?.rows_affected();
    let flood = sqlx::query("DELETE FROM public.rule_flood_events WHERE bot_id=$1 AND chat_id=$2 AND message_id=$3 AND user_id=$4 AND occurred_at=$5")
        .bind(11_i64).bind(-22_i64).bind(42_i64).bind("u").bind(123_i64)
        .execute(&mut *conn).await?.rows_affected();
    ensure!((likes, flood) == (1, 1), "synthetic deletion row count");
    ensure!(
        &read_pg(conn, schemas).await? == expected,
        "synthetic deletion full-table parity"
    );
    Ok(())
}

async fn capture_shapes(
    conn: &mut PgConnection,
    after: i64,
) -> Result<BTreeMap<(String, String), i64>> {
    let rows: Vec<(String,String,i64)> = sqlx::query_as("SELECT table_name,operation,count(*) FROM turso_migration_capture.change_log WHERE change_seq>$1 GROUP BY table_name,operation")
        .bind(after).fetch_all(conn).await?;
    Ok(rows
        .into_iter()
        .map(|(table, operation, count)| ((table, operation), count))
        .collect())
}

// These are symbolic storage facts, not an owner receipt or an ACK. Keep
// both independently pinned historical images unchanged. Extend only their
// private native after-copy, and compare the actual readback against a
// separately authored typed model before attempting either reverse mode.
const PINNED_PAYLOAD: &str = r#"{"message":{"chat":{"id":-22,"type":"group"},"date":1767323045,"message_id":242,"text":"synthetic 🙂"},"update_id":124}"#;
const DISABLED_PAYLOAD: &str = r#"{"message":{"chat":{"id":-22,"type":"group"},"date":1767323046,"message_id":243,"text":"synthetic disabled"},"update_id":125}"#;
const PINNED_RECEIVED: &str = "2026-01-02 03:04:05.123456+00:00";
const DISABLED_RECEIVED: &str = "2026-01-02 03:04:06.654321+00:00";
const ARCHIVE_DONE: &str = "2026-01-02 03:04:07.001234+00:00";

fn receipt_fixture_rows() -> Vec<(&'static str, Row)> {
    let integer = LogicalValue::Int;
    let text = |s: &str| LogicalValue::Text(s.to_owned());
    let receipt = |pinned| {
        Row::from([
            ("bot_id".into(), integer(11)),
            ("update_id".into(), integer(if pinned { 124 } else { 125 })),
            ("kind".into(), text("message")),
            (
                "payload".into(),
                text(if pinned {
                    PINNED_PAYLOAD
                } else {
                    DISABLED_PAYLOAD
                }),
            ),
            (
                "status".into(),
                text(if pinned { "done" } else { "pending" }),
            ),
            ("attempts".into(), integer(if pinned { 1 } else { 0 })),
            ("last_error".into(), LogicalValue::Null),
            (
                "received_at".into(),
                text(if pinned {
                    PINNED_RECEIVED
                } else {
                    DISABLED_RECEIVED
                }),
            ),
            (
                "processed_at".into(),
                if pinned {
                    text(ARCHIVE_DONE)
                } else {
                    LogicalValue::Null
                },
            ),
            ("admission_version".into(), integer(1)),
            (
                "source_lineage_id".into(),
                text("synthetic-reverse79-receipts"),
            ),
            ("source_epoch".into(), integer(7)),
            ("admitted_owner_generation".into(), integer(11)),
            ("admitted_chat_id".into(), integer(-22)),
            (
                "rule_disposition".into(),
                text(if pinned {
                    "pinned"
                } else {
                    "authoritative_disabled"
                }),
            ),
            (
                "admitted_rule_revision_id".into(),
                if pinned {
                    integer(101)
                } else {
                    LogicalValue::Null
                },
            ),
            (
                "rule_disposition_reason".into(),
                if pinned {
                    LogicalValue::Null
                } else {
                    text("rules_disabled")
                },
            ),
        ])
    };
    vec![
        ("telegram_update_inbox", receipt(true)),
        ("telegram_update_inbox", receipt(false)),
        (
            "rule_event_progress",
            Row::from([
                ("bot_id".into(), integer(11)),
                ("chat_id".into(), integer(-22)),
                ("event_id".into(), text("124")),
                ("revision_id".into(), integer(101)),
                ("stopped_by_rule_id".into(), LogicalValue::Null),
                ("status".into(), text("running")),
                ("updated_at".into(), text(PINNED_RECEIVED)),
            ]),
        ),
    ]
}

fn add_receipt_model(schemas: &[TableSchema], target: &mut Tables) -> Result<()> {
    for (name, row) in receipt_fixture_rows() {
        let t = schemas
            .iter()
            .find(|t| t.name == name)
            .context("receipt fixture table absent")?;
        let key = t.pk_json(&row)?;
        ensure!(
            target
                .get_mut(name)
                .context("receipt fixture table absent")?
                .insert(key, row)
                .is_none(),
            "receipt fixture collision"
        );
    }
    Ok(())
}

async fn insert_receipt_fixture(conn: &Connection) -> Result<()> {
    // Use real native INSERTs (no mock normalizer) into a private copy. The
    // existing rule revision is 101; the disabled receipt deliberately has
    // no matching rule progress. Archive `done` is not rule completion.
    let sql = "INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,received_at,processed_at,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id,rule_disposition_reason) VALUES(11,?, 'message', ?, ?, ?, ?, ?, 1, 'synthetic-reverse79-receipts',7,11,-22,?,?,?)";
    ensure!(
        conn.execute(
            sql,
            turso::params![
                124i64,
                PINNED_PAYLOAD,
                "done",
                1i64,
                PINNED_RECEIVED,
                Some(ARCHIVE_DONE),
                "pinned",
                Some(101i64),
                None::<&str>
            ]
        )
        .await?
            == 1,
        "pinned synthetic receipt insert"
    );
    ensure!(
        conn.execute(
            sql,
            turso::params![
                125i64,
                DISABLED_PAYLOAD,
                "pending",
                0i64,
                DISABLED_RECEIVED,
                None::<&str>,
                "authoritative_disabled",
                None::<i64>,
                Some("rules_disabled")
            ]
        )
        .await?
            == 1,
        "disabled synthetic receipt insert"
    );
    ensure!(conn.execute("INSERT INTO rule_event_progress(bot_id,chat_id,event_id,revision_id,status,updated_at) VALUES(11,-22,'124',101,'running',?)", (PINNED_RECEIVED,)).await? == 1, "synthetic pinned progress insert");
    Ok(())
}

// A final row snapshot alone can miss a skipped/duplicated/reverted journal
// operation. Compare each committed OLD/NEW capture image to the exact
// frozen/expected model, including the explicit SQL-NULL column bitmap.
type CaptureRows = BTreeMap<(String, String), (Option<Row>, Option<Row>)>;

async fn require_capture_parity(
    conn: &mut PgConnection,
    schemas: &[TableSchema],
    names: &[String],
    cursor: i64,
    before: &Tables,
    after: &Tables,
) -> Result<Vec<pg::RawChange>> {
    let mut desired = CaptureRows::new();
    for t in schemas {
        let old = &before[&t.name];
        let new = &after[&t.name];
        for key in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
            if old.get(key) != new.get(key) {
                desired.insert(
                    (t.name.clone(), key.clone()),
                    (old.get(key).cloned(), new.get(key).cloned()),
                );
            }
        }
    }
    let changes = pg::fetch_changes_on(conn, "public", names, cursor, 100).await?;
    ensure!(
        changes.len() == desired.len() && !changes.is_empty(),
        "capture number differs from exact row delta"
    );
    let mut last = cursor;
    for c in &changes {
        ensure!(
            c.seq > last && c.txid == changes[0].txid,
            "capture order or transaction split"
        );
        last = c.seq;
        let t = schemas
            .iter()
            .find(|t| t.name == c.table)
            .context("unexpected capture table")?;
        let decode = |row: &Option<Json>| -> Result<Option<Row>> {
            row.as_ref()
                .map(|raw| {
                    let typed = pg::row_from_json_object(t, raw)?;
                    let marker = raw
                        .get("__anatase_capture_v2_sql_nulls")
                        .and_then(Json::as_array)
                        .context("missing capture SQL NULL bitmap")?;
                    let names = marker
                        .iter()
                        .map(|v| v.as_str().context("invalid SQL NULL bitmap"))
                        .collect::<Result<BTreeSet<_>>>()?;
                    let nulls = typed
                        .iter()
                        .filter(|(_, v)| **v == LogicalValue::Null)
                        .map(|(k, _)| k.as_str())
                        .collect::<BTreeSet<_>>();
                    ensure!(names == nulls, "capture NULL bitmap differs from typed row");
                    Ok(typed)
                })
                .transpose()
        };
        let old = decode(&c.old_row)?;
        let new = decode(&c.new_row)?;
        let operation = match (&old, &new) {
            (None, Some(_)) => "insert",
            (Some(_), None) => "delete",
            (Some(a), Some(b)) => {
                ensure!(
                    t.pk_json(a)? == t.pk_json(b)?,
                    "unexpected capture key rewrite"
                );
                "update"
            }
            _ => anyhow::bail!("empty capture operation"),
        };
        ensure!(c.operation == operation, "capture operation mismatch");
        let key = t.pk_json(
            old.as_ref()
                .or(new.as_ref())
                .context("capture row missing")?,
        )?;
        ensure!(
            desired.remove(&(t.name.clone(), key)) == Some((old, new)),
            "capture row-image mismatch"
        );
    }
    ensure!(desired.is_empty(), "uncaptured reverse row delta");
    Ok(changes)
}

async fn reconcile_pinned_fixture(with_rule_deletes: bool) -> Result<()> {
    let dir = Path::new(&std::env::var("ANATASE_SYNTHETIC_REVERSE79_DIR")?).canonicalize()?;
    ensure!(
        dir.file_name().and_then(|n| n.to_str()) == Some("native79-reverse-fixture"),
        "wrong fixture directory"
    );
    let after_wal = if with_rule_deletes {
        "a40acec82748ddb6a2c210022660862a22ba636ee8eb530698d91ef615efe597"
    } else {
        "f517d58906348ea27f5f37cae566d55ba4cfb41a9bdda8dbd77a6e5d0d1f80c7"
    };
    let pins: &[(&str, &str)] = &[
        (
            "before.db",
            "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134",
        ),
        (
            "before.db-wal",
            "0482995b84feb8d43b590017cd31dd8bdf04575265d485a24b4f1825465577ca",
        ),
        (
            "after.db",
            "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134",
        ),
        ("after.db-wal", after_wal),
        (
            "snapshot.jsonl",
            "f0c8f104e016b643b36c7aa3392046834b2549c565c9f2a7d0c916b19042ab4b",
        ),
        (
            "sequences.json",
            "e9338a0d6777ffa985829bd82365cbd417284a4a3fdf09d578a772fc3ce47ff0",
        ),
    ];
    for (name, expected) in pins {
        let path = dir.join(name);
        ensure!(
            std::fs::symlink_metadata(&path)?.file_type().is_file(),
            "not a pinned regular file"
        );
        ensure!(digest(&path)? == *expected, "synthetic pin mismatch {name}");
    }
    let source = crate::read_snapshot_file(
        dir.join("snapshot.jsonl")
            .to_str()
            .context("snapshot path")?,
    )?;
    source.validate_payload()?;
    let schemas = &source.header.tables;
    ensure!(
        schemas.len() == 79 && source.rows_by_table.values().map(Vec::len).sum::<usize>() == 16,
        "wrong source catalogue"
    );
    let manifest = crate::sequences::read_sequence_manifest(
        dir.join("sequences.json")
            .to_str()
            .context("sequence path")?,
    )?;
    ensure!(
        manifest.evidence.snapshot_id == source.header.snapshot_id
            && manifest.evidence.snapshot_rows_sha256 == source.header.rows_sha256
            && manifest.evidence.sequences.len() == 36,
        "sequence provenance mismatch"
    );
    let seq = &manifest.evidence.sequences;
    let frozen_seq: PgFloors = seq
        .iter()
        .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
        .collect();
    ensure!(frozen_seq.len() == 36, "sequence owner collision");
    let frozen = snapshot_rows(&source)?;
    let tmp = tempfile::tempdir()?;
    for name in ["before.db", "before.db-wal", "after.db", "after.db-wal"] {
        std::fs::copy(dir.join(name), tmp.path().join(name))?;
    }
    let pre = open_target(
        tmp.path()
            .join("before.db")
            .to_str()
            .context("before path")?,
        false,
    )
    .await?;
    let mut post = open_target(
        tmp.path().join("after.db").to_str().context("after path")?,
        false,
    )
    .await?;
    async fn catalogue(conn: &Connection) -> Result<BTreeMap<String, String>> {
        let mut rows = conn
            .query(
                "select name,sql from sqlite_schema where type='table' order by name",
                (),
            )
            .await?;
        let mut result = BTreeMap::new();
        while let Some(row) = rows.next().await? {
            let name = row.get::<String>(0)?;
            let sql = row.get::<Option<String>>(1)?.unwrap_or_default();
            ensure!(result.insert(name, sql).is_none(), "duplicate table");
        }
        Ok(result)
    }
    let before_catalogue = catalogue(&pre.conn).await?;
    ensure!(
        before_catalogue == catalogue(&post.conn).await?,
        "after catalogue drift"
    );
    ensure!(
        schemas
            .iter()
            .all(|t| before_catalogue.contains_key(&t.name)),
        "missing native payload tables"
    );
    let before = read_native(&pre.conn, schemas).await?;
    let after = read_native(&post.conn, schemas).await?;
    ensure!(
        before == frozen,
        "imported baseline differs from independently exported PostgreSQL"
    );
    let (mut apply_after, mut apply_expected, mut expected) = if with_rule_deletes {
        deletion_fixture_expected(schemas, &frozen, &after)?
    } else {
        let expected = expected_after(&frozen, &before, &after)?;
        (after.clone(), expected.clone(), expected)
    };
    for target in [&mut apply_after, &mut apply_expected, &mut expected] {
        add_receipt_model(schemas, target)?;
    }
    let tx = post
        .conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    insert_receipt_fixture(&tx).await?;
    tx.commit().await?;
    let after = read_native(&post.conn, schemas).await?;
    ensure!(
        after == expected,
        "receipt overlay differs from independently authored model"
    );
    ensure!(
        catalogue(&post.conn).await? == before_catalogue,
        "receipt overlay changed catalogue"
    );
    let changed_tables: BTreeSet<&str> = before
        .iter()
        .filter(|(k, v)| after.get(*k) != Some(*v))
        .map(|(k, _)| k.as_str())
        .collect();
    let expected_tables = if with_rule_deletes {
        BTreeSet::from([
            "rule_message_likes",
            "rule_flood_events",
            "rule_reaction_events",
            "telegram_update_inbox",
            "rule_event_progress",
        ])
    } else {
        BTreeSet::from([
            "rule_scope_state",
            "rule_event_progress",
            "rule_event_dedup",
            "rule_rewards",
            "rule_timers",
            "rule_outbox",
            "rule_audit_log",
            "telegram_update_inbox",
        ])
    };
    ensure!(
        changed_tables == expected_tables,
        "unexpected changed table class: {changed_tables:?}"
    );
    let old_floors = native_floors(&pre.conn).await?;
    let new_floors = native_floors(&post.conn).await?;
    ensure!(
        old_floors.len() == 35 && new_floors.len() == 35,
        "native allocator shape mismatch"
    );
    let changed_floors: BTreeMap<&str, i64> = new_floors
        .iter()
        .filter(|(k, v)| old_floors.get(*k) != Some(*v))
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    let expected_changed_floors = if with_rule_deletes {
        BTreeMap::new()
    } else {
        BTreeMap::from([
            ("rule_rewards", 112),
            ("rule_outbox", 121),
            ("rule_audit_log", 131),
        ])
    };
    ensure!(
        changed_floors == expected_changed_floors,
        "unexpected changed allocators"
    );
    // Only the local disposable CI loopback service or the fixture's
    // own Unix-domain socket, dedicated database and marker are accepted.
    let loopback = std::env::var("ANATASE_SYNTHETIC_REVERSE79_PG_URL").ok();
    // CI uses two distinct disposable databases, one for each exact pinned
    // scenario. The Unix-socket local fixture retains its original name.
    let fixture_database = if with_rule_deletes && loopback.is_some() {
        "synthetic_catalogue79_deletes"
    } else {
        "synthetic_catalogue79"
    };
    let (options, capture_url) = if let Some(url) = &loopback {
        let port = url
            .strip_prefix("postgres://postgres@127.0.0.1:")
            .and_then(|u| u.strip_suffix(&format!("/{fixture_database}")))
            .context("only dedicated synthetic loopback PostgreSQL")?;
        ensure!(
            port.parse::<u16>().is_ok_and(|p| p > 0),
            "invalid synthetic port"
        );
        (url.parse::<PgConnectOptions>()?, url.clone())
    } else {
        #[cfg(unix)]
        {
            let sock = dir.join("sock");
            ensure!(
                std::fs::symlink_metadata(sock.join(".s.PGSQL.5432"))?
                    .file_type()
                    .is_socket(),
                "missing isolated fixture socket"
            );
            let sock_str = sock.to_str().context("non-UTF8 synthetic socket")?;
            ensure!(
                sock_str
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/_-.".contains(&b)),
                "invalid synthetic socket path"
            );
            let url = format!(
                "postgresql://postgres@localhost/synthetic_catalogue79?host={sock_str}&sslmode=disable"
            );
            (
                PgConnectOptions::new()
                    .socket(&sock)
                    .port(5432)
                    .database("synthetic_catalogue79")
                    .username("postgres")
                    .ssl_mode(PgSslMode::Disable),
                url,
            )
        }
        #[cfg(not(unix))]
        anyhow::bail!("fixture socket is only supported on Unix");
    };
    let mut pg = PgConnection::connect_with(&options).await?;
    sqlx::query("SET TIME ZONE 'UTC'").execute(&mut pg).await?;
    let (local, database): (bool, String) =
        sqlx::query_as("select inet_server_addr() is null,current_database()::text")
            .fetch_one(&mut pg)
            .await?;
    ensure!(
        (loopback.is_some() || local) && database == fixture_database,
        "wrong synthetic fixture connection"
    );
    let marker: String = sqlx::query_scalar("select marker from reverse79_fixture.provenance")
        .fetch_one(&mut pg)
        .await?;
    ensure!(
        marker == "synthetic-native79-rules-fixture-dec30",
        "wrong fixture marker"
    );
    let names: Vec<_> = schemas.iter().map(|t| t.name.clone()).collect();
    let actual = pg::discover_schema(&mut pg, "public", &names).await?;
    ensure!(
        actual
            .iter()
            .map(|t| (&t.name, t))
            .collect::<BTreeMap<_, _>>()
            == schemas.iter().map(|t| (&t.name, t)).collect(),
        "fallback source catalogue mismatch"
    );
    // CI creates a fresh dedicated database with the application's actual
    // migrations. Reuse the production-independent capture installer and
    // deterministic synthetic SQL; never seed an existing/database of unknown
    // contents or use the fixture to grant an inbox/serving capability.
    if std::env::var("ANATASE_SYNTHETIC_REVERSE79_SEED_FROM_EMPTY").as_deref() == Ok("1") {
        // The migrations themselves create one exact Gemma claim-clock
        // singleton (before any fixture INSERT). All other payload tables
        // must be empty; the independently exported singleton must match.
        let seedless = read_pg(&mut pg, schemas).await?;
        ensure!(
            seedless.get("telegram_gemma2_claim_clock")
                == frozen.get("telegram_gemma2_claim_clock")
                && seedless["telegram_gemma2_claim_clock"].len() == 1
                && seedless
                    .iter()
                    .all(|(name, rows)| name == "telegram_gemma2_claim_clock" || rows.is_empty()),
            "synthetic seed requires the exact migration-created singleton and otherwise empty payload tables"
        );

        ensure!(
            pg::install_capture(&capture_url, "public", &names).await? == 79,
            "capture inventory incomplete"
        );
        const SEED: &str = include_str!("../../../../testing/rules/native79/source-fixture.pg.sql");
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(SEED.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        ensure!(
            digest == "09452bfbc54ea81a1302e510ba844be4e20cd69f10af4aeda784868637e12cea",
            "synthetic seed hash mismatch"
        );
        sqlx::raw_sql(SEED).execute(&mut pg).await?;
        sqlx::raw_sql("select setval('rule_rewards_id_seq',110,true); select setval('rule_outbox_id_seq',120,true); select setval('rule_audit_log_id_seq',130,true)").execute(&mut pg).await?;
    }
    ensure!(
        read_pg(&mut pg, schemas).await? == frozen,
        "fallback rows do not match frozen source"
    );
    ensure!(
        pg_floors(&mut pg, seq).await? == frozen_seq,
        "fallback allocator drift"
    );
    let capture_before: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(change_seq),0) FROM turso_migration_capture.change_log",
    )
    .fetch_one(&mut pg)
    .await?;
    let mut tx = pg.begin().await?;
    apply(
        &mut tx,
        schemas,
        schemas,
        &frozen,
        &before,
        &apply_after,
        &apply_expected,
        seq,
        &frozen_seq,
        &new_floors,
        &old_floors,
    )
    .await?;
    if with_rule_deletes {
        finish_fixture_deletions(&mut tx, schemas, &expected).await?;
    }
    tx.rollback().await?;
    ensure!(
        capture_shapes(&mut pg, capture_before).await?.is_empty(),
        "rolled-back reverse capture leaked"
    );
    ensure!(
        read_pg(&mut pg, schemas).await? == frozen && pg_floors(&mut pg, seq).await? == frozen_seq,
        "transaction rollback failed"
    );
    let mut tx = pg.begin().await?;
    apply(
        &mut tx,
        schemas,
        schemas,
        &frozen,
        &before,
        &apply_after,
        &apply_expected,
        seq,
        &frozen_seq,
        &new_floors,
        &old_floors,
    )
    .await?;
    if with_rule_deletes {
        finish_fixture_deletions(&mut tx, schemas, &expected).await?;
    }
    tx.commit().await?;
    let expected_capture = if with_rule_deletes {
        BTreeMap::from([
            (("rule_message_likes".into(), "delete".into()), 1),
            (("rule_flood_events".into(), "delete".into()), 1),
            (("rule_flood_events".into(), "insert".into()), 1),
            (("rule_reaction_events".into(), "insert".into()), 1),
            (("telegram_update_inbox".into(), "insert".into()), 2),
            (("rule_event_progress".into(), "insert".into()), 1),
        ])
    } else {
        BTreeMap::from([
            (("rule_audit_log".into(), "insert".into()), 1),
            (("rule_event_dedup".into(), "insert".into()), 2),
            (("rule_event_progress".into(), "insert".into()), 3),
            (("rule_event_progress".into(), "update".into()), 1),
            (("rule_outbox".into(), "insert".into()), 1),
            (("rule_rewards".into(), "insert".into()), 2),
            (("rule_scope_state".into(), "insert".into()), 1),
            (("rule_scope_state".into(), "update".into()), 1),
            (("rule_timers".into(), "insert".into()), 1),
            (("rule_timers".into(), "update".into()), 1),
            (("telegram_update_inbox".into(), "insert".into()), 2),
        ])
    };
    ensure!(
        capture_shapes(&mut pg, capture_before).await? == expected_capture,
        "capture operation census differs"
    );
    let captured =
        require_capture_parity(&mut pg, schemas, &names, capture_before, &frozen, &expected)
            .await?;
    // The real PG migration trigger must reject changing the imported
    // qualified fixture's original receive time. Do not assign new provenance
    // to the existing unqualified row or edit any real receipt.
    let mut immutable = pg.begin().await?;
    let refused = sqlx::query("UPDATE public.telegram_update_inbox SET received_at=received_at + interval '1 microsecond' WHERE bot_id=11 AND update_id=124").execute(&mut *immutable).await;
    ensure!(
        matches!(refused, Err(sqlx::Error::Database(e)) if e.code().as_deref()==Some("23514") && e.constraint()==Some("telegram_update_inbox_provenance_immutable")),
        "receipt immutability trigger did not refuse"
    );
    immutable.rollback().await?;
    ensure!(
        read_pg(&mut pg, schemas).await? == expected,
        "committed reverse row mismatch"
    );
    let mut expected_floors = frozen_seq.clone();
    for (table, new) in changed_floors {
        expected_floors.insert(table.to_string(), (new + 1, false));
    }
    ensure!(
        pg_floors(&mut pg, seq).await? == expected_floors,
        "committed reverse allocator mismatch"
    );
    let mut tx = pg.begin().await?;
    ensure!(
        apply(
            &mut tx,
            schemas,
            schemas,
            &frozen,
            &before,
            &apply_after,
            &apply_expected,
            seq,
            &frozen_seq,
            &new_floors,
            &old_floors
        )
        .await
        .is_err(),
        "repeat not refused"
    );
    tx.rollback().await?;
    ensure!(
        read_pg(&mut pg, schemas).await? == expected
            && pg_floors(&mut pg, seq).await? == expected_floors,
        "repeat changed fallback"
    );
    ensure!(
        capture_shapes(&mut pg, capture_before).await? == expected_capture
            && pg::fetch_changes_on(&mut pg, "public", &names, capture_before, 100).await?
                == captured,
        "repeat or immutable-refusal changed capture journal"
    );
    for (name, expected) in pins {
        ensure!(
            digest(&dir.join(name))? == *expected,
            "original fixture changed"
        );
    }
    eprintln!(
        "synthetic native79 reverse: 79 payload tables, {} before rows, {} after rows, 36 source allocators, {} changed table classes, rollback and repeat refusal",
        frozen.values().map(BTreeMap::len).sum::<usize>(),
        expected.values().map(BTreeMap::len).sum::<usize>(),
        changed_tables.len()
    );
    Ok(())
}
