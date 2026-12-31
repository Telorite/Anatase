//! Bounded native after-image data reader. A verified historical
//! origin supplies the *expected schema* and initial allocator bounds, not
//! trust in the current target. The returned facts cannot authorize rollback,
//! a writer, or an owner. The caller supplies a deferred transaction from a
//! read-only database handle; no arbitrary path is opened by this reader.
use super::reverse_plan::plan_allocator_restarts;
#[cfg(test)]
use super::reverse_plan::{plan_rows, PlanningBudget, RowDelta};
use super::*;
use crate::turso::post_floor::VerifiedRules79ReadOnlyOrigin;

#[derive(PartialEq, Eq)]
pub(super) struct ObservationFact {
    value: i64,
    called: bool,
    start: i64,
}

#[cfg(test)]
struct Native79Facts {
    rows: Tables,
    serial_floors: Floors,
    observation: ObservationFact,
    ledger: crate::turso::streaming::UnqualifiedRules79LedgerFacts,
}

#[cfg(test)]
fn max_positive_id(rows: &Tables, table: &str, column: &str) -> Result<Option<i64>> {
    let rows = rows.get(table).context("missing allocator relation")?;
    let mut maximum = None;
    for row in rows.values() {
        let Some(LogicalValue::Int(value)) = row.get(column) else {
            bail!("noninteger after-image allocator identity");
        };
        ensure!(*value > 0, "nonpositive after-image allocator identity");
        maximum = Some(maximum.map_or(*value, |old: i64| old.max(*value)));
    }
    Ok(maximum)
}

pub(super) async fn capture_native79_metadata_on(
    tx: &turso::transaction::Transaction<'_>,
    origin: &VerifiedRules79ReadOnlyOrigin,
) -> Result<Native79Metadata> {
    let manifest = origin.native_manifest();
    let header = origin.header();
    manifest.require_header(header)?;
    crate::turso::post_floor::verify_rules79_after_image_schema_on(tx, manifest).await?;
    ensure!(
        fk_violation_count_for_tables(tx, &header.tables).await? == 0,
        "after-image FK violation"
    );
    // The ordinary recorded_native_manifest_header helper intentionally
    // rejects post-floor schema extensions; the exact Rules79 post-floor
    // schema comparison above is the applicable gate here. Only compare
    // the recorded manifest bytes as data, then capture the existing ledger.
    let recorded: NativeSchemaManifest = serde_json::from_str(
        &meta_get(tx, NATIVE_META_KEY)
            .await?
            .context("missing after-image recorded manifest")?,
    )?;
    ensure!(
        &recorded == manifest,
        "after-image recorded schema manifest mismatch"
    );
    let ledger = crate::turso::streaming::read_unqualified_rules79_ledger_facts(
        tx,
        header,
        origin.storage().batches,
    )
    .await?;
    let serial_floors = native_floors(tx).await?;
    let expected = crate::native_schema::ordered_rules_sequence_columns()?;
    let source = origin
        .sequences()
        .evidence
        .sequences
        .iter()
        .map(|s| (s.table_name.clone(), s.column_name.clone()))
        .collect::<BTreeSet<_>>();
    ensure!(
        source == expected && source.len() == origin.sequences().evidence.sequences.len(),
        "after-image allocator source set mismatch"
    );
    let baseline = origin
        .floors()
        .serial_floors
        .iter()
        .map(|r| (r.table.as_str(), r.installed_floor))
        .collect::<BTreeMap<_, _>>();
    ensure!(
        baseline.len() == 35
            && serial_floors.len() == 35
            && serial_floors
                .keys()
                .map(String::as_str)
                .eq(baseline.keys().copied()),
        "after-image serial allocator inventory mismatch"
    );
    for (table, floor) in &serial_floors {
        ensure!(
            expected.contains(&(table.clone(), "id".into()))
                && (1..i64::MAX).contains(floor)
                && *floor >= baseline[table.as_str()],
            "after-image serial allocator bound mismatch"
        );
    }
    // Read the underlying named sequence state without allocating, resetting
    // or executing any sequence function. Schema DDL was checked above.
    let mut seq = tx.query("SELECT value,is_called,start,inc,min,max,cycle FROM __turso_internal_seq_anatase_profile_observation_ids",()).await?;
    let row = seq
        .next()
        .await?
        .context("missing after-image observation allocator")?;
    let value = row.get::<i64>(0)?;
    let called = row.get::<i64>(1)?;
    let start = row.get::<i64>(2)?;
    ensure!(
        start == origin.floors().observation_first_candidate
            && (1..i64::MAX).contains(&start)
            && (start..i64::MAX).contains(&value)
            && matches!(called, 0 | 1)
            && (called == 1 || value == start)
            && row.get::<i64>(3)? == 1
            && row.get::<i64>(4)? == 1
            && row.get::<i64>(5)? == i64::MAX
            && row.get::<i64>(6)? == 0
            && seq.next().await?.is_none(),
        "after-image observation allocator metadata mismatch"
    );
    Ok(Native79Metadata {
        serial_floors,
        observation: ObservationFact {
            value,
            called: called == 1,
            start,
        },
        ledger,
    })
}

pub(super) struct Native79Metadata {
    pub(super) serial_floors: Floors,
    pub(super) observation: ObservationFact,
    pub(super) ledger: crate::turso::streaming::UnqualifiedRules79LedgerFacts,
}

impl ObservationFact {
    pub(super) fn high_water(&self) -> i64 {
        if self.called {
            self.value
        } else {
            self.value - 1
        }
    }
}

#[cfg(test)]
async fn capture_native79_data_on(
    tx: &turso::transaction::Transaction<'_>,
    origin: &VerifiedRules79ReadOnlyOrigin,
) -> Result<Native79Facts> {
    let Native79Metadata {
        serial_floors,
        observation,
        ledger,
    } = capture_native79_metadata_on(tx, origin).await?;
    let mut budget = PlanningBudget::default();
    let rows = read_native_with_budget(tx, &origin.header().tables, Some(&mut budget)).await?;
    for (table, floor) in &serial_floors {
        ensure!(
            max_positive_id(&rows, table, "id")?.is_none_or(|m| *floor >= m),
            "after-image serial allocator bound mismatch"
        );
    }
    ensure!(
        max_positive_id(
            &rows,
            "telegram_profile_identity_observations",
            "observation_id"
        )?
        .is_none_or(|m| observation.high_water() >= m),
        "after-image observation allocator bound mismatch"
    );
    Ok(Native79Facts {
        rows,
        serial_floors,
        observation,
        ledger,
    })
}

#[derive(serde::Serialize)]
pub struct ReverseTableDeltaCounts {
    pub table: String,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
}

#[derive(serde::Serialize)]
pub struct Rules79ReverseDiagnostic {
    pub format: &'static str,
    pub tables: usize,
    pub before_rows: usize,
    pub after_rows: usize,
    pub deltas: Vec<ReverseTableDeltaCounts>,
    pub serial_allocators: usize,
    pub serial_floors_changed: usize,
    pub observation_allocator_changed: bool,
    pub current_authority: bool,
    pub operator_apply_supported: bool,
}

#[cfg(test)]
async fn capture_pair(
    path: &Path,
    origin: &VerifiedRules79ReadOnlyOrigin,
) -> Result<Native79Facts> {
    let db = turso::Builder::new_local(path.to_str().context("local private artifact path")?)
        .experimental_multiprocess_wal(false)
        .read_only(true)
        .build()
        .await?;
    let mut conn = db.connect()?;
    conn.execute_batch("PRAGMA foreign_keys=ON;").await?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let result = capture_native79_data_on(&tx, origin).await;
    tx.rollback().await?;
    drop(conn);
    drop(db);
    result
}

// Paths have been checked as distinct owner-private pinned files by the
// post-floor wrapper, which also rechecks them once these handles close.
pub(in crate::turso) async fn summarize_scoped_reverse_data(
    baseline: &Path,
    after_path: &Path,
    origin: &VerifiedRules79ReadOnlyOrigin,
) -> Result<Rules79ReverseDiagnostic> {
    let open = |path: &Path| -> Result<_> {
        Ok(
            turso::Builder::new_local(path.to_str().context("local private artifact path")?)
                .experimental_multiprocess_wal(false)
                .read_only(true),
        )
    };
    let before_db = open(baseline)?.build().await?;
    let after_db = open(after_path)?.build().await?;
    let mut before_conn = before_db.connect()?;
    let mut after_conn = after_db.connect()?;
    before_conn.execute_batch("PRAGMA foreign_keys=ON;").await?;
    after_conn.execute_batch("PRAGMA foreign_keys=ON;").await?;
    let before_tx = before_conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let after_tx = after_conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let before = capture_native79_metadata_on(&before_tx, origin).await?;
    let after = capture_native79_metadata_on(&after_tx, origin).await?;
    ensure!(before.ledger == after.ledger, "after-image ledger changed");
    let (before_rows, after_rows, deltas) = super::reverse_stream::compare_exact(
        &before_tx,
        &after_tx,
        &before,
        &after,
        &origin.header().tables,
        &origin.storage().table_counts,
        after_path
            .parent()
            .context("missing verified after artifact parent")?,
    )
    .await?;
    before_tx.rollback().await?;
    after_tx.rollback().await?;
    let seq = &origin.sequences().evidence.sequences;
    let frozen_seq = seq
        .iter()
        .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
        .collect::<PgFloors>();
    let (restarts, expected) = plan_allocator_restarts(
        seq,
        &frozen_seq,
        &after.serial_floors,
        &before.serial_floors,
    )?;
    ensure!(
        restarts
            .iter()
            .all(|r| expected.get(&r.sequence.table_name) == Some(&(r.next, false))),
        "reverse allocator plan mismatch"
    );
    ensure!(
        after.observation.high_water() >= before.observation.high_water(),
        "observation allocator regression"
    );
    Ok(Rules79ReverseDiagnostic {
        format: "rules79-streamed-reverse-diagnostic-v2",
        tables: origin.header().tables.len(),
        before_rows,
        after_rows,
        deltas,
        serial_allocators: before.serial_floors.len(),
        serial_floors_changed: restarts.len(),
        observation_allocator_changed: before.observation != after.observation,
        current_authority: false,
        operator_apply_supported: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turso::post_floor::{
        verify_ordered_rules_read_only_origin, verify_rules79_historical_scope, FilePin,
        PostFloorAuditInputs,
    };
    use crate::turso::reverse_rehearsal::{apply, digest, pg_floors, read_pg, snapshot_rows};
    use sqlx::{postgres::PgConnection, Connection as _};

    // The fixture is a separate, actually exported and imported synthetic
    // Rules79 scope rehearsal, not a replacement for the existing pinned
    // reverse fixture and never an admitted post-cutover checkpoint.
    const FIXTURE: &[(&str, &str)] = &[
        (
            "snapshot.jsonl",
            "c15acf7591ab7589767e3372a5d8f842fb72cb3bf518be6ad2b93473b3d06a6e",
        ),
        (
            "scope.json",
            "ef143631b59e17201cdf59cf229d5b6eca708814bb436fa43f8fd7bd415251ff",
        ),
        (
            "sequences.json",
            "b510fefe30e323204f854a0c36e7a37867d1ed0715c4b04789d6078a7a7e6f7f",
        ),
        (
            "manifest.json",
            "41218e7f616583b7d4582de5f6e2a4781cc390fc2648d426979ef7ed788733fa",
        ),
        (
            "floors.log",
            "21649ecb7f6db471f2a80d460a7e3ba509f8c6ebc84b987b67a1adaef297ab09",
        ),
        (
            "pins.json",
            "0d21a68f825d5652f8246d79158f89499cc3c5ae17f1121b7d32243d797af5ce",
        ),
        (
            "target.db",
            "55833bbac17b3729d0be769e6bc65ecef3ca34306cd5d9a75df33c2354f316da",
        ),
        (
            "target.db-wal",
            "34ef57c02982a2ac7a6255b0bd40603e640803d3ba272a75761aa1922e05f4eb",
        ),
    ];

    fn require_fixture(dir: &Path) -> Result<()> {
        for (name, expected) in FIXTURE {
            let path = dir.join(name);
            ensure!(
                std::fs::symlink_metadata(&path)?.file_type().is_file()
                    && digest(&path)? == *expected,
                "incorrect actual synthetic scope fixture"
            );
        }
        Ok(())
    }

    fn pair_pin(path: &Path) -> Result<(String, Option<String>)> {
        let mut wal = path.as_os_str().to_os_string();
        wal.push("-wal");
        for suffix in ["-shm", "-journal"] {
            let mut sidecar = path.as_os_str().to_os_string();
            sidecar.push(suffix);
            ensure!(
                !Path::new(&sidecar).exists(),
                "unexpected after-image sidecar"
            );
        }
        let wal = Path::new(&wal);
        Ok((
            digest(path)?,
            if wal.exists() {
                Some(digest(wal)?)
            } else {
                None
            },
        ))
    }

    async fn read_pair(
        path: &Path,
        origin: &VerifiedRules79ReadOnlyOrigin,
    ) -> Result<Native79Facts> {
        let before = pair_pin(path)?;
        let result = capture_pair(path, origin).await;
        ensure!(
            pair_pin(path)? == before,
            "read-only after-image capture changed pair bytes"
        );
        result
    }

    #[tokio::test]
    #[ignore = "requires exact prior actual synthetic Rules79 scope e2e artifacts"]
    async fn actual_rules79_after_image_readback_no_authority() -> Result<()> {
        run_actual_scope_fixture(false).await
    }

    #[tokio::test]
    #[ignore = "requires exact actual synthetic scope artifacts and a fresh isolated fallback PG fixture"]
    async fn actual_rules79_scope_reverse_fallback_no_authority() -> Result<()> {
        run_actual_scope_fixture(true).await
    }

    async fn run_actual_scope_fixture(reverse: bool) -> Result<()> {
        let dir = Path::new(&std::env::var("ANATASE_SYNTHETIC_AFTER_IMAGE_DIR")?).canonicalize()?;
        require_fixture(&dir)?;
        let snapshot = dir.join("snapshot.jsonl");
        let manifest = dir.join("manifest.json");
        let sequences = dir.join("sequences.json");
        let floor_report = dir.join("floors.log");
        let target = dir.join("target.db");
        let pins = dir.join("pins.json");
        let origin = verify_ordered_rules_read_only_origin(&PostFloorAuditInputs {
            snapshot: &snapshot,
            native_manifest: &manifest,
            sequences: &sequences,
            floor_report: &floor_report,
            target: &target,
            pins: &pins,
            approved_pins_sha256:
                "0d21a68f825d5652f8246d79158f89499cc3c5ae17f1121b7d32243d797af5ce",
            target_quiesced: true,
        })
        .await?;
        verify_rules79_historical_scope(
            &origin,
            &dir.join("scope.json"),
            &FilePin {
                sha256: "ef143631b59e17201cdf59cf229d5b6eca708814bb436fa43f8fd7bd415251ff".into(),
                bytes: 487,
            },
            "synthetic-scope79",
            -1004242,
            Some(-1004243),
        )?;
        let source = crate::read_snapshot_file(snapshot.to_str().context("snapshot path")?)?;
        source.validate_payload()?;
        let frozen = snapshot_rows(&source)?;
        let copy = tempfile::tempdir()?;
        for name in ["target.db", "target.db-wal"] {
            std::fs::copy(dir.join(name), copy.path().join(name))?;
        }
        let path = copy.path().join("target.db");
        let before = read_pair(&path, &origin).await?;
        ensure!(
            before.rows == frozen
                && before.rows.len() == 79
                && before.rows.values().map(BTreeMap::len).sum::<usize>() == 1001,
            "actual synthetic baseline mismatch"
        );
        // Construct an independent expected row map before any mutation.
        let schema = source
            .table("telegram_messages")
            .context("missing archive schema")?;
        let mut expected = frozen.clone();
        let archive = expected
            .get_mut("telegram_messages")
            .context("missing archive")?;
        let find_key = |rows: &Rows, id: i64| -> Result<String> {
            rows.iter()
                .find(|(_, r)| r.get("id") == Some(&LogicalValue::Int(id)))
                .map(|(k, _)| k.clone())
                .context("missing expected fixture id")
        };
        let update_key = find_key(archive, 1)?;
        archive.get_mut(&update_key).unwrap().insert(
            "text".into(),
            LogicalValue::Text("synthetic after-image edited".into()),
        );
        let delete_key = find_key(archive, 2)?;
        if !reverse {
            archive
                .remove(&delete_key)
                .context("missing deleted fixture row")?;
        }
        let model_key = find_key(archive, 3)?;
        let mut inserted = archive[&model_key].clone();
        for (k, v) in [
            ("id", LogicalValue::Int(1001)),
            ("message_id", LogicalValue::Int(1001)),
            (
                "text",
                LogicalValue::Text("synthetic after-image inserted".into()),
            ),
            (
                "raw_json",
                LogicalValue::Text("{\"synthetic\":true}".into()),
            ),
        ] {
            inserted.insert(k.into(), v);
        }
        ensure!(
            archive
                .insert(schema.pk_json(&inserted)?, inserted)
                .is_none(),
            "unexpected fixture insert key"
        );
        // Writes below are explicitly to the disposable synthetic copy, not
        // performed by the capture helper. No named-sequence allocation.
        let mut native = open_target(path.to_str().context("copy path")?, false).await?;
        let tx = native
            .conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        ensure!(
            tx.execute(
                "UPDATE telegram_messages SET text='synthetic after-image edited' WHERE id=1",
                ()
            )
            .await?
                == 1,
            "synthetic update count"
        );
        if !reverse {
            ensure!(
                tx.execute("DELETE FROM telegram_messages WHERE id=2", ())
                    .await?
                    == 1,
                "synthetic delete count"
            );
        }
        let columns = schema
            .columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Result<Vec<_>>>()?;
        let values = schema
            .columns
            .iter()
            .map(|c| match c.name.as_str() {
                "id" | "message_id" => Ok("1001".into()),
                "text" => Ok("'synthetic after-image inserted'".into()),
                "raw_json" => Ok("'{\"synthetic\":true}'".into()),
                name => quote_identifier(name),
            })
            .collect::<Result<Vec<String>>>()?;
        ensure!(
            tx.execute(
                &format!(
                    "INSERT INTO telegram_messages({}) SELECT {} FROM telegram_messages WHERE id=3",
                    columns.join(","),
                    values.join(",")
                ),
                ()
            )
            .await?
                == 1,
            "synthetic insert count"
        );
        tx.commit().await?;
        drop(native);
        let after = read_pair(&path, &origin).await?;
        ensure!(
            after.rows == expected && after.ledger == before.ledger,
            "after-image data or initial ledger differs from independent model"
        );
        let mut expected_floors = before.serial_floors.clone();
        expected_floors.insert("telegram_messages".into(), 1001);
        ensure!(
            after.serial_floors == expected_floors && after.observation == before.observation,
            "unexpected after-image allocator facts"
        );
        let plan = plan_rows(&frozen, &before.rows, &after.rows)?;
        plan.validate(origin.header().tables.as_slice())?;
        let archive_changes = &plan.by_table["telegram_messages"];
        ensure!(
            plan.by_table.values().map(Vec::len).sum::<usize>() == if reverse { 2 } else { 3 }
                && archive_changes
                    .iter()
                    .filter(|d| matches!(d, RowDelta::Insert { .. }))
                    .count()
                    == 1
                && archive_changes
                    .iter()
                    .filter(|d| matches!(d, RowDelta::Update { .. }))
                    .count()
                    == 1
                && archive_changes
                    .iter()
                    .filter(|d| matches!(d, RowDelta::Delete { .. }))
                    .count()
                    == usize::from(!reverse),
            "wrong exact readback delta"
        );
        if reverse {
            ensure!(
                plan.expected_without_deletes(&frozen)? == expected,
                "synthetic reverse plan differs from independent after-image"
            );
            reconcile_scoped_fallback(&source, &origin, &frozen, &before, &after, &expected)
                .await?;
            require_fixture(&dir)?;
            return Ok(());
        }
        ensure!(
            plan.expected_without_deletes(&frozen).is_err(),
            "existing no-delete apply fence changed"
        );
        // Distinct disposable pairs with extra/missing schema must fail the
        // same exact schema gate without mutating their bytes.
        for ddl in [
            "CREATE TABLE synthetic_after_extra(id INTEGER)",
            "DROP TABLE rule_reaction_events",
        ] {
            let bad = tempfile::tempdir()?;
            for name in ["target.db", "target.db-wal"] {
                let source = copy.path().join(name);
                if source.exists() {
                    std::fs::copy(source, bad.path().join(name))?;
                }
            }
            let p = bad.path().join("target.db");
            let bad_db = open_target(p.to_str().context("bad copy path")?, false).await?;
            bad_db.conn.execute_batch(ddl).await?;
            drop(bad_db);
            let before_refusal = pair_pin(&p)?;
            let refusal = read_pair(&p, &origin)
                .await
                .err()
                .context("after-image schema drift accepted")?;
            ensure!(
                refusal.to_string() == "post-floor exact schema overlay mismatch",
                "after-image refused for unexpected reason"
            );
            // Do not let an artifact mutation itself satisfy the negative test.
            ensure!(
                pair_pin(&p)? == before_refusal,
                "schema refusal changed pair bytes"
            );
        }
        require_fixture(&dir)?;
        eprintln!(
            "synthetic Rules79 after-image readback: 79 tables, 1001 rows; 1 insert/1 update/1 delete; 35 serial floors + observation facts; original/after pair unchanged during capture; no current authority"
        );
        Ok(())
    }
    // This local-only test requires the genuine pinned synthetic before
    // image, a newly reconstructed fallback from the real migration and
    // provisioner, and exact independent before/after row comparisons.
    // No new production rollback API or authority test fixture is created.
    async fn reconcile_scoped_fallback(
        source: &SnapshotData,
        origin: &VerifiedRules79ReadOnlyOrigin,
        frozen: &Tables,
        before: &Native79Facts,
        after: &Native79Facts,
        expected: &Tables,
    ) -> Result<()> {
        use sqlx::postgres::{PgConnectOptions, PgSslMode};
        use std::os::unix::fs::FileTypeExt;
        let socket =
            Path::new(&std::env::var("ANATASE_SYNTHETIC_SCOPE_REVERSE_SOCKET")?).canonicalize()?;
        ensure!(
            socket.starts_with("/tmp")
                && socket
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("anasrev-"))
                && socket.file_name().and_then(|n| n.to_str()) == Some("socket")
                && std::fs::symlink_metadata(socket.join(".s.PGSQL.5432"))?
                    .file_type()
                    .is_socket(),
            "dedicated disposable synthetic fallback socket required"
        );
        let mut pg = PgConnection::connect_with(
            &PgConnectOptions::new()
                .socket(&socket)
                .port(5432)
                .username("postgres")
                .database("synthetic_scope79_reverse")
                .ssl_mode(PgSslMode::Disable),
        )
        .await?;
        sqlx::query("SET TIME ZONE 'UTC'").execute(&mut pg).await?;
        let (local, db): (bool, String) =
            sqlx::query_as("SELECT inet_server_addr() IS NULL,current_database()::text")
                .fetch_one(&mut pg)
                .await?;
        ensure!(
            local && db == "synthetic_scope79_reverse",
            "wrong fallback database"
        );
        let scope: (bool, String, i64, Option<i64>) = sqlx::query_as(
            "SELECT scope_key,instance_id,discussion_chat_id,source_channel_id FROM mcp_private.instance_scope"
        ).fetch_one(&mut pg).await?;
        ensure!(
            scope == (true, "synthetic-scope79".into(), -1004242, Some(-1004243)),
            "wrong synthetic fallback scope"
        );
        let schemas = &source.header.tables;
        let names = schemas.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
        let actual = pg::discover_schema(&mut pg, "public", &names).await?;
        ensure!(
            actual
                .iter()
                .map(|t| (&t.name, t))
                .collect::<BTreeMap<_, _>>()
                == schemas.iter().map(|t| (&t.name, t)).collect(),
            "fallback catalogue mismatch"
        );
        let seq = &origin.sequences().evidence.sequences;
        let frozen_seq: PgFloors = seq
            .iter()
            .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
            .collect();
        ensure!(frozen_seq.len() == 36, "fallback allocator set mismatch");
        ensure!(
            read_pg(&mut pg, schemas).await? == *frozen
                && pg_floors(&mut pg, seq).await? == frozen_seq,
            "fallback baseline differs from separately exported source"
        );
        let mut expected_seq = frozen_seq.clone();
        ensure!(
            expected_seq.insert("telegram_messages".into(), (1002, false)) == Some((1000, true)),
            "unexpected source message floor"
        );
        for commit in [false, true] {
            let mut tx = pg.begin().await?;
            apply(
                &mut tx,
                schemas,
                schemas,
                frozen,
                &before.rows,
                &after.rows,
                expected,
                seq,
                &frozen_seq,
                &after.serial_floors,
                &before.serial_floors,
            )
            .await?;
            if !commit {
                // A real failed SQL statement aborts the transaction after
                // writes and transactional sequence restart are complete.
                let error = sqlx::query("SELECT 1 / 0")
                    .execute(&mut *tx)
                    .await
                    .err()
                    .context("synthetic injected failure did not fail")?;
                ensure!(
                    error.as_database_error().and_then(|e| e.code()).as_deref() == Some("22012"),
                    "unexpected injected failure"
                );
                tx.rollback().await?;
                ensure!(
                    read_pg(&mut pg, schemas).await? == *frozen
                        && pg_floors(&mut pg, seq).await? == frozen_seq,
                    "injected failure failed to restore complete baseline"
                );
            } else {
                tx.commit().await?;
            }
        }
        ensure!(
            read_pg(&mut pg, schemas).await? == *expected
                && pg_floors(&mut pg, seq).await? == expected_seq,
            "committed fallback mismatch"
        );
        // PostgreSQL enforces FKs during apply; independently verify the
        // full existing FK inventory is validated, not disabled/unvalidated.
        let validated: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE n.nspname='public' AND c.contype='f' AND c.convalidated")
            .fetch_one(&mut pg).await?;
        ensure!(
            validated
                == schemas
                    .iter()
                    .map(|t| t.foreign_keys.len() as i64)
                    .sum::<i64>(),
            "fallback FK inventory mismatch"
        );
        let mut tx = pg.begin().await?;
        let refusal = apply(
            &mut tx,
            schemas,
            schemas,
            frozen,
            &before.rows,
            &after.rows,
            expected,
            seq,
            &frozen_seq,
            &after.serial_floors,
            &before.serial_floors,
        )
        .await
        .err()
        .context("repeated reverse unexpectedly accepted")?;
        ensure!(
            refusal.to_string() == "fallback is not exactly frozen",
            "unexpected repeat refusal"
        );
        tx.rollback().await?;
        ensure!(
            read_pg(&mut pg, schemas).await? == *expected
                && pg_floors(&mut pg, seq).await? == expected_seq,
            "repeat refusal changed committed fallback"
        );
        eprintln!(
            "synthetic scoped reverse: 79 relations, 1001 to 1002 full rows, 1 insert/1 update, 36 exact allocator states, injected transaction failure and repeat refusal; no authority"
        );
        Ok(())
    }
}
