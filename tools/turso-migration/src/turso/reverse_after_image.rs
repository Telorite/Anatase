//! Bounded native after-image data reader. A verified historical
//! origin supplies the *expected schema* and initial allocator bounds, not
//! trust in the current target. The returned facts cannot authorize rollback,
//! a writer, or an owner. The caller supplies a deferred transaction from a
//! read-only database handle; no arbitrary path is opened by this reader.
use super::reverse_plan::plan_allocator_restarts;
#[cfg(test)]
use super::reverse_plan::{plan_rows, PlanningBudget, RowDelta};
use super::*;
use crate::turso::post_floor::OrderedRulesStorageReadback;
#[cfg(test)]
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
    origin: &impl OrderedRulesStorageReadback,
) -> Result<Native79Metadata> {
    let manifest = origin.native_manifest();
    let header = origin.header();
    manifest.require_header(header)?;
    crate::turso::post_floor::verify_rules79_after_image_schema_on(tx, manifest, origin.epoch())
        .await?;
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
    origin: &impl OrderedRulesStorageReadback,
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
        format: origin.epoch().reverse_diagnostic_format()?,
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
            reconcile_scoped_fallback(
                &snapshot, &source, &origin, &frozen, &before, &after, &expected,
            )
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
    // Data-only context for the existing bounded synthetic reverse writer.
    // No constructible runtime authority or public rollback API.
    struct SyntheticScopedReverse<'a> {
        prepared: &'a crate::turso::streaming::PreparedSource,
        origin: &'a VerifiedRules79ReadOnlyOrigin,
        frozen: &'a Tables,
        before: &'a Native79Facts,
        after: &'a Native79Facts,
        expected: &'a Tables,
        frozen_seq: &'a PgFloors,
        expected_seq: &'a PgFloors,
    }

    impl SyntheticScopedReverse<'_> {
        async fn apply_checked(
            &self,
            tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
            endpoint: &crate::turso::fallback_preflight::ExpectedFallback<'_>,
        ) -> Result<()> {
            // Shared exact baseline, endpoint, scope, catalogue and full
            // allocator check holds payload AND scope locks in this very
            // transaction. No separated verified receipt can be reused.
            crate::turso::fallback_preflight::verify_synthetic_fallback_locked_on(
                tx,
                self.origin,
                self.prepared,
                endpoint,
            )
            .await?;
            let schemas = &self.origin.header().tables;
            let names = schemas.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
            let held:i64=sqlx::query_scalar("SELECT count(*)::bigint FROM pg_locks l JOIN pg_class c ON c.oid=l.relation JOIN pg_namespace n ON n.oid=c.relnamespace WHERE l.pid=pg_backend_pid() AND l.granted AND l.mode='AccessExclusiveLock' AND ((n.nspname='public' AND c.relname=ANY($1)) OR (n.nspname='mcp_private' AND c.relname='instance_scope'))")
                .bind(&names).fetch_one(&mut **tx).await?;
            ensure!(
                held == i64::try_from(names.len())? + 1,
                "synthetic reverse scope/payload lock missing"
            );
            let mut expected_metadata = crate::sequences::observe_on(tx, "public", &names).await?;
            for s in &mut expected_metadata.2 {
                let (value, called) = self
                    .expected_seq
                    .get(&s.table_name)
                    .context("missing independent after floor")?;
                s.last_value = *value;
                s.is_called = *called;
            }
            // This is the existing test-only insert/update apply and exact
            // row/floor readback, not a second write/reconciliation engine.
            apply(
                tx,
                schemas,
                schemas,
                self.frozen,
                &self.before.rows,
                &self.after.rows,
                self.expected,
                &self.origin.sequences().evidence.sequences,
                self.frozen_seq,
                &self.after.serial_floors,
                &self.before.serial_floors,
            )
            .await?;
            ensure!(
                crate::sequences::observe_on(tx, "public", &names).await? == expected_metadata,
                "synthetic after allocator metadata differs"
            );
            ensure!(
                pg::read_instance_scope(tx).await?
                    == (
                        endpoint.instance.into(),
                        endpoint.discussion,
                        endpoint.channel
                    ),
                "synthetic after scope changed"
            );
            Ok(())
        }
    }

    // This local-only test requires the genuine pinned synthetic before
    // image, a newly reconstructed fallback from the real migration and
    // provisioner, and exact independent before/after row comparisons.
    // No new production rollback API or authority test fixture is created.
    async fn reconcile_scoped_fallback(
        snapshot_path: &Path,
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
        let system_identifier = std::env::var("ANATASE_SYNTHETIC_SCOPE_REVERSE_SYSTEM_IDENTIFIER")?;
        let database_oid =
            std::env::var("ANATASE_SYNTHETIC_SCOPE_REVERSE_DATABASE_OID")?.parse::<i64>()?;
        let socket_str = socket.to_str().context("synthetic socket path")?;
        ensure!(
            socket_str
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/_-.".contains(&b)),
            "synthetic socket syntax"
        );
        let url=format!("postgresql://postgres@localhost/synthetic_scope79_reverse?host={socket_str}&sslmode=disable");
        let endpoint = crate::turso::fallback_preflight::ExpectedFallback {
            url: &url,
            system_identifier: &system_identifier,
            database: "synthetic_scope79_reverse",
            database_oid,
            instance: "synthetic-scope79",
            discussion: -1004242,
            channel: Some(-1004243),
        };
        let prepared = crate::turso::streaming::PreparedSource::prepare(
            snapshot_path.to_str().context("synthetic snapshot path")?,
            origin.native_manifest(),
        )
        .await?;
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
        let scoped = SyntheticScopedReverse {
            prepared: &prepared,
            origin,
            frozen,
            before,
            after,
            expected,
            frozen_seq: &frozen_seq,
            expected_seq: &expected_seq,
        };
        exercise_checked_synthetic_reverse(&mut pg, &scoped, &endpoint).await
    }

    // One execution/rollback/refusal harness shared by the pinned local
    // and freshly reconstructed mandatory CI data fixtures.
    async fn exercise_checked_synthetic_reverse(
        pg: &mut PgConnection,
        scoped: &SyntheticScopedReverse<'_>,
        endpoint: &crate::turso::fallback_preflight::ExpectedFallback<'_>,
    ) -> Result<()> {
        let schemas = &scoped.origin.header().tables;
        let names = schemas.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
        let seq = &scoped.origin.sequences().evidence.sequences;
        let frozen = scoped.frozen;
        let expected = scoped.expected;
        let frozen_seq = scoped.frozen_seq;
        let expected_seq = scoped.expected_seq;
        let system_identifier = endpoint.system_identifier;
        let metadata_before = crate::sequences::observe_on(&mut *pg, "public", &names).await?;
        // Negative endpoint and scope expectations must fail before any
        // write on the in-transaction gate. The source pin remains intact.
        let wrong_system = (system_identifier
            .parse::<u64>()?
            .checked_add(1)
            .context("synthetic system id boundary")?)
        .to_string();
        for (mismatch, reason) in [
            (
                crate::turso::fallback_preflight::ExpectedFallback {
                    system_identifier: &wrong_system,
                    ..*endpoint
                },
                "fallback physical endpoint identity mismatch",
            ),
            (
                crate::turso::fallback_preflight::ExpectedFallback {
                    instance: "synthetic-wrong-scope",
                    ..*endpoint
                },
                "fallback scope mismatch",
            ),
        ] {
            let mut tx = pg.begin().await?;
            let refusal = scoped
                .apply_checked(&mut tx, &mismatch)
                .await
                .err()
                .context("mismatched synthetic apply accepted")?;
            ensure!(
                refusal.to_string() == reason,
                "unexpected synthetic recheck refusal"
            );
            tx.rollback().await?;
            ensure!(
                read_pg(&mut *pg, schemas).await? == *frozen
                    && crate::sequences::observe_on(&mut *pg, "public", &names).await?
                        == metadata_before,
                "synthetic recheck refusal changed baseline"
            );
        }
        // Real allocator metadata drift is transactional and confined to
        // this disposable database; state offset alone would not detect it.
        let mut tx = pg.begin().await?;
        sqlx::query("ALTER SEQUENCE public.telegram_messages_id_seq CACHE 2")
            .execute(&mut *tx)
            .await?;
        let changed_metadata = crate::sequences::observe_on(&mut tx, "public", &names).await?;
        ensure!(
            changed_metadata != metadata_before && pg_floors(&mut tx, seq).await? == *frozen_seq,
            "synthetic allocator metadata control must differ without floor drift"
        );
        let refusal = scoped
            .apply_checked(&mut tx, endpoint)
            .await
            .err()
            .context("allocator metadata drift accepted")?;
        ensure!(
            refusal.to_string() == "fallback historical allocator mismatch",
            "wrong allocator metadata refusal"
        );
        ensure!(
            read_pg(&mut tx, schemas).await? == *frozen
                && crate::sequences::observe_on(&mut tx, "public", &names).await?
                    == changed_metadata,
            "allocator drift refusal wrote data"
        );
        tx.rollback().await?;
        ensure!(
            crate::sequences::observe_on(&mut *pg, "public", &names).await? == metadata_before,
            "allocator metadata abort changed baseline"
        );

        for commit in [false, true] {
            let mut tx = pg.begin().await?;
            scoped.apply_checked(&mut tx, endpoint).await?;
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
                    read_pg(&mut *pg, schemas).await? == *frozen
                        && pg_floors(&mut *pg, seq).await? == *frozen_seq
                        && crate::sequences::observe_on(&mut *pg, "public", &names).await?
                            == metadata_before,
                    "injected failure failed to restore complete baseline"
                );
            } else {
                tx.commit().await?;
            }
        }
        ensure!(
            read_pg(&mut *pg, schemas).await? == *expected
                && pg_floors(&mut *pg, seq).await? == *expected_seq,
            "committed fallback mismatch"
        );
        // PostgreSQL enforces FKs during apply; independently verify the
        // full existing FK inventory is validated, not disabled/unvalidated.
        let validated: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE n.nspname='public' AND c.contype='f' AND c.convalidated")
            .fetch_one(&mut *pg).await?;
        ensure!(
            validated
                == schemas
                    .iter()
                    .map(|t| t.foreign_keys.len() as i64)
                    .sum::<i64>(),
            "fallback FK inventory mismatch"
        );
        let mut tx = pg.begin().await?;
        let refusal = scoped
            .apply_checked(&mut tx, endpoint)
            .await
            .err()
            .context("repeated reverse unexpectedly accepted")?;
        ensure!(
            refusal.to_string() == "fallback historical allocator mismatch",
            "unexpected repeat refusal"
        );
        tx.rollback().await?;
        ensure!(
            read_pg(&mut *pg, schemas).await? == *expected
                && pg_floors(&mut *pg, seq).await? == *expected_seq,
            "repeat refusal changed committed fallback"
        );
        eprintln!("synthetic scoped reverse: {} relations, {} to {} full rows, {} exact allocator states, transaction-bound endpoint/scope/metadata refusals, injected transaction failure and repeat refusal; no authority",
            schemas.len(),frozen.values().map(BTreeMap::len).sum::<usize>(),
            expected.values().map(BTreeMap::len).sum::<usize>(),seq.len());
        Ok(())
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CiReverseHandoff {
        format: String,
        approved_pins_sha256: String,
        scope_pin: FilePin,
        fallback_database: String,
        fallback_database_oid: i64,
        fallback_system_identifier: String,
    }

    /// The preceding mandatory actual CLI test creates the only admissible
    /// fresh source/fallback pair and independently pins its genuine same-RR
    /// scope artifact. This test never constructs replacement historical
    /// pins, never accepts generic PG, and uses the same bounded writer as
    /// the existing 1001-row pinned local scope rehearsal.
    #[tokio::test]
    #[ignore = "requires exact private handoff from mandatory genuine synthetic Rules79 fallback CLI fixture"]
    async fn actual_rules79_ci_handoff_reverse_apply_no_authority() -> Result<()> {
        use sqlx::postgres::PgConnectOptions;
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        let dir = Path::new(&std::env::var("ANATASE_SYNTHETIC_CI_REVERSE_DIR")?).canonicalize()?;
        ensure!(
            std::fs::metadata(&dir)?.permissions().mode() & 0o077 == 0,
            "private CI handoff required"
        );
        let facts_path = dir.join("expected.json");
        let facts_pin = std::env::var("ANATASE_SYNTHETIC_CI_REVERSE_HANDOFF_SHA256")?;
        ensure!(
            std::fs::symlink_metadata(&facts_path)?
                .file_type()
                .is_file()
                && std::fs::metadata(&facts_path)?.permissions().mode() & 0o077 == 0
                && std::fs::metadata(&facts_path)?.len() <= 4096
                && digest(&facts_path)? == facts_pin,
            "CI handoff pin rejected"
        );
        let handoff: CiReverseHandoff = serde_json::from_slice(&std::fs::read(&facts_path)?)?;
        ensure!(
            handoff.format == "rules79-synthetic-ci-reverse-handoff-v1"
                && handoff.fallback_database == "synthetic_scope79_ci_fallback",
            "wrong synthetic handoff"
        );
        let snapshot = dir.join("snapshot.jsonl");
        let manifest = dir.join("manifest.json");
        let sequences = dir.join("sequences.json");
        let floors = dir.join("floors.log");
        let target = dir.join("target.db");
        let pins = dir.join("pins.json");
        let scope = dir.join("scope.json");
        let wal = dir.join("target.db-wal");
        let files = [
            &snapshot,
            &manifest,
            &sequences,
            &floors,
            &target,
            &pins,
            &scope,
            &wal,
            &facts_path,
        ];
        let pinned = files
            .iter()
            .map(|p| digest(p))
            .collect::<Result<Vec<_>>>()?;
        let origin = verify_ordered_rules_read_only_origin(&PostFloorAuditInputs {
            snapshot: &snapshot,
            native_manifest: &manifest,
            sequences: &sequences,
            floor_report: &floors,
            target: &target,
            pins: &pins,
            approved_pins_sha256: &handoff.approved_pins_sha256,
            target_quiesced: true,
        })
        .await?;
        verify_rules79_historical_scope(
            &origin,
            &scope,
            &handoff.scope_pin,
            "synthetic-fallback-ci",
            -1004242,
            Some(-1004243),
        )?;
        ensure!(
            origin.header().tables.len() == 79
                && origin.storage().rows == 8
                && origin.storage().foreign_keys == 33
                && origin.sequences().evidence.source_database == "synthetic_scope79_ci_source",
            "wrong independent CI synthetic source shape"
        );
        let source = crate::read_snapshot_file(snapshot.to_str().context("synthetic snapshot")?)?;
        source.validate_payload()?;
        let frozen = snapshot_rows(&source)?;
        let nonempty = frozen
            .iter()
            .filter(|(_, r)| !r.is_empty())
            .map(|(t, r)| (t.as_str(), r.len()))
            .collect::<BTreeMap<_, _>>();
        ensure!(
            nonempty
                == BTreeMap::from([
                    ("telegram_messages", 3),
                    ("bot_settings", 2),
                    ("rule_scope_state", 2),
                    ("telegram_gemma2_claim_clock", 1)
                ]),
            "CI source seed inventory mismatch"
        );
        // Independent, known fixture identities and values. Do not infer the
        // intended synthetic scope, changed row, or allocator from the plan.
        let archive = &frozen["telegram_messages"];
        let key_for = |rows: &Rows, id: i64| -> Result<String> {
            rows.iter()
                .find(|(_, r)| r.get("id") == Some(&LogicalValue::Int(id)))
                .map(|(k, _)| k.clone())
                .context("missing CI synthetic ID")
        };
        for id in 1..=3 {
            let key = key_for(archive, id)?;
            let r = &archive[&key];
            ensure!(
                r["chat_id"] == LogicalValue::Int(-1004242)
                    && r["message_id"] == LogicalValue::Int(id)
                    && r["user_id"] == LogicalValue::Int(7000 + id)
                    && r["text"] == LogicalValue::Text(format!("synthetic-ci {id}")),
                "CI synthetic archive seed mismatch"
            );
        }
        let scope_rows = &frozen["rule_scope_state"];
        let mut scope_key = None;
        for (k, r) in scope_rows {
            ensure!(
                r["bot_id"] == LogicalValue::Int(12345)
                    && r["chat_id"] == LogicalValue::Int(-1004242)
                    && r["rule_id"] == LogicalValue::Text("synthetic-rule".into()),
                "CI rule seed mismatch"
            );
            match &r["state_key"] {
                LogicalValue::Text(v) if v == "a" => {
                    ensure!(
                        r["value_json"] == LogicalValue::Null,
                        "CI SQL null seed mismatch"
                    );
                    scope_key = Some(k.clone());
                }
                LogicalValue::Text(v) if v == "é" => ensure!(
                    r["value_json"] == LogicalValue::Text("null".into()),
                    "CI JSON null seed mismatch"
                ),
                _ => bail!("unexpected CI rule seed key"),
            }
        }
        let scope_key = scope_key.context("missing known CI rule key")?;
        let settings = frozen["bot_settings"]
            .values()
            .map(|r| match (&r["key"], &r["value"]) {
                (LogicalValue::Text(k), LogicalValue::Text(v)) => Ok((k.as_str(), v.as_str())),
                _ => bail!("invalid CI setting seed"),
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        ensure!(
            settings == BTreeMap::from([("synthetic:é", "v1"), ("synthetic:Z", "v2")]),
            "CI settings seed mismatch"
        );
        let archive_schema = source
            .table("telegram_messages")
            .context("CI archive schema")?;
        let update_key = key_for(archive, 1)?;
        let model_key = key_for(archive, 3)?;
        let mut expected = frozen.clone();
        let wanted = expected.get_mut("telegram_messages").unwrap();
        wanted.get_mut(&update_key).unwrap().insert(
            "text".into(),
            LogicalValue::Text("synthetic-ci reverse edit".into()),
        );
        let mut inserted = wanted[&model_key].clone();
        for (k, v) in [
            ("id", LogicalValue::Int(4)),
            ("message_id", LogicalValue::Int(4)),
            (
                "text",
                LogicalValue::Text("synthetic-ci reverse insert".into()),
            ),
            (
                "raw_json",
                LogicalValue::Text(r#"{"synthetic":true}"#.into()),
            ),
        ] {
            inserted.insert(k.into(), v);
        }
        ensure!(
            wanted
                .insert(archive_schema.pk_json(&inserted)?, inserted)
                .is_none(),
            "CI synthetic insert collides"
        );
        expected
            .get_mut("rule_scope_state")
            .unwrap()
            .get_mut(&scope_key)
            .unwrap()
            .insert("value_json".into(), LogicalValue::Text("null".into()));

        let copy = tempfile::tempdir()?;
        for name in ["target.db", "target.db-wal"] {
            std::fs::copy(dir.join(name), copy.path().join(name))?;
        }
        let path = copy.path().join("target.db");
        let before = read_pair(&path, &origin).await?;
        ensure!(before.rows == frozen, "CI synthetic before-image mismatch");
        let mut native = open_target(path.to_str().context("synthetic after copy")?, false).await?;
        let tx = native
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        ensure!(
            tx.execute(
                "UPDATE telegram_messages SET text='synthetic-ci reverse edit' WHERE id=1",
                ()
            )
            .await?
                == 1,
            "CI archive update count"
        );
        ensure!(tx.execute("UPDATE rule_scope_state SET value_json='null' WHERE bot_id=12345 AND chat_id=-1004242 AND rule_id='synthetic-rule' AND state_key='a' AND value_json IS NULL",()).await?==1,"CI mixed SQL/JSON null update count");
        let columns = archive_schema
            .columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Result<Vec<_>>>()?;
        let values = archive_schema
            .columns
            .iter()
            .map(|c| match c.name.as_str() {
                "id" | "message_id" => Ok("4".into()),
                "text" => Ok("'synthetic-ci reverse insert'".into()),
                "raw_json" => Ok(r#"'{"synthetic":true}'"#.into()),
                name => quote_identifier(name),
            })
            .collect::<Result<Vec<_>>>()?;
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
            "CI archive insert count"
        );
        tx.commit().await?;
        drop(native);
        let after = read_pair(&path, &origin).await?;
        let mut new_floors = before.serial_floors.clone();
        ensure!(
            new_floors.insert("telegram_messages".into(), 4) == Some(3),
            "CI baseline floor mismatch"
        );
        ensure!(
            after.rows == expected
                && after.ledger == before.ledger
                && after.serial_floors == new_floors
                && after.observation == before.observation,
            "CI after-image independent model mismatch"
        );
        let plan = plan_rows(&frozen, &before.rows, &after.rows)?;
        plan.validate(origin.header().tables.as_slice())?;
        ensure!(
            plan.by_table.values().map(Vec::len).sum::<usize>() == 3
                && plan.expected_without_deletes(&frozen)? == expected,
            "CI exact bounded plan mismatch"
        );
        let after_bytes = pair_pin(&path)?;
        let prepared = crate::turso::streaming::PreparedSource::prepare(
            snapshot.to_str().context("synthetic snapshot")?,
            origin.native_manifest(),
        )
        .await?;
        let url = std::env::var("ANATASE_SYNTHETIC_CI_REVERSE_PG_URL")?;
        let opts: PgConnectOptions = url.parse()?;
        ensure!(
            opts.get_database() == Some("synthetic_scope79_ci_fallback"),
            "dedicated CI fallback required"
        );
        if let Some(socket) = opts.get_socket() {
            ensure!(
                socket.canonicalize()? == *socket
                    && socket.starts_with("/tmp")
                    && socket
                        .parent()
                        .and_then(Path::file_name)
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("anaspreflight-ci-"))
                    && socket.file_name().and_then(|n| n.to_str()) == Some("socket")
                    && std::fs::symlink_metadata(socket.join(".s.PGSQL.5432"))?
                        .file_type()
                        .is_socket(),
                "dedicated CI fixture socket required"
            );
        } else {
            ensure!(
                opts.get_host() == "127.0.0.1",
                "dedicated CI loopback required"
            );
        }
        let mut pg = PgConnection::connect(&url).await?;
        sqlx::query("SET TIME ZONE 'UTC'").execute(&mut pg).await?;
        let identity:(bool,String,i64,String)=sqlx::query_as("SELECT (inet_server_addr() IS NULL OR inet_server_addr()='127.0.0.1'::inet), current_database()::text, oid::bigint, (pg_control_system()).system_identifier::text FROM pg_database WHERE datname=current_database()").fetch_one(&mut pg).await?;
        ensure!(
            identity
                == (
                    true,
                    handoff.fallback_database.clone(),
                    handoff.fallback_database_oid,
                    handoff.fallback_system_identifier.clone()
                ),
            "CI fallback physical identity differs"
        );
        ensure!(
            pg::read_instance_scope(&mut pg).await?
                == ("synthetic-fallback-ci".into(), -1004242, Some(-1004243)),
            "CI fallback scope differs"
        );
        let endpoint = crate::turso::fallback_preflight::ExpectedFallback {
            url: &url,
            system_identifier: &handoff.fallback_system_identifier,
            database: &handoff.fallback_database,
            database_oid: handoff.fallback_database_oid,
            instance: "synthetic-fallback-ci",
            discussion: -1004242,
            channel: Some(-1004243),
        };
        let frozen_seq: PgFloors = origin
            .sequences()
            .evidence
            .sequences
            .iter()
            .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
            .collect();
        ensure!(frozen_seq.len() == 36, "CI allocator set mismatch");
        let mut expected_seq = frozen_seq.clone();
        ensure!(
            expected_seq.insert("telegram_messages".into(), (5, false)) == Some((3, true)),
            "CI independent sequence expectation"
        );
        let scoped = SyntheticScopedReverse {
            prepared: &prepared,
            origin: &origin,
            frozen: &frozen,
            before: &before,
            after: &after,
            expected: &expected,
            frozen_seq: &frozen_seq,
            expected_seq: &expected_seq,
        };
        exercise_checked_synthetic_reverse(&mut pg, &scoped, &endpoint).await?;
        ensure!(
            pair_pin(&path)? == after_bytes
                && files
                    .iter()
                    .map(|p| digest(p))
                    .collect::<Result<Vec<_>>>()?
                    == pinned,
            "CI historical or disposable after-image files changed during apply"
        );
        Ok(())
    }
}
