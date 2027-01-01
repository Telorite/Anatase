//! Pure, bounded row/allocator planning for already qualified synthetic
//! reverse comparisons. This module is deliberately data-only: matching maps is NOT checkpoint identity, owner or
//! rollback authorization. No source connection, SQL or serving API here.
use super::*;

const MAX_TABLES: usize = 128;
const MAX_ROWS: usize = 100_000;
const MAX_VALUE_BYTES: usize = 64 * 1024 * 1024;

pub(in crate::turso) enum RowDelta<'a> {
    Insert {
        key: &'a str,
        after: &'a Row,
    },
    Update {
        key: &'a str,
        before: &'a Row,
        after: &'a Row,
    },
    Delete {
        key: &'a str,
        before: &'a Row,
    },
}

impl RowDelta<'_> {
    fn key(&self) -> &str {
        match self {
            Self::Insert { key, .. } | Self::Update { key, .. } | Self::Delete { key, .. } => key,
        }
    }

    pub(super) fn validate(&self, schema: &TableSchema) -> Result<()> {
        let validate_row = |row: &Row| -> Result<()> {
            ensure!(
                row.len() == schema.columns.len(),
                "partial typed reverse row"
            );
            ensure!(schema.pk_json(row)? == self.key(), "reverse key mismatch");
            for c in &schema.columns {
                let v = row.get(&c.name).context("missing typed reverse field")?;
                use crate::model::TargetKind;
                let compatible = match v {
                    LogicalValue::Null => c.nullable && !schema.primary_key.contains(&c.name),
                    LogicalValue::Int(n) if c.target == TargetKind::Integer => {
                        match c.udt_name.as_str() {
                            "int2" => i16::try_from(*n).is_ok(),
                            "int4" => i32::try_from(*n).is_ok(),
                            "int8" => true,
                            _ => false,
                        }
                    }
                    LogicalValue::Bool(_) => c.target == TargetKind::BooleanAsInteger,
                    LogicalValue::Text(_) => c.target == TargetKind::Text,
                    _ => false,
                };
                ensure!(compatible, "unqualified reverse value kind or range");
            }
            // Reuse the existing typed projection; don't add unsupported
            // bytea/JSON/time conversions or extrapolate fixture coverage.
            row_json(schema, row)?;
            Ok(())
        };
        match self {
            Self::Insert { after, .. } => validate_row(after),
            Self::Update { before, after, .. } => {
                validate_row(before)?;
                validate_row(after)
            }
            Self::Delete { before, .. } => validate_row(before),
        }
    }
}

#[cfg(test)]
pub(in crate::turso) struct RowPlan<'a> {
    pub(in crate::turso) by_table: BTreeMap<&'a str, Vec<RowDelta<'a>>>,
}

#[cfg(test)]
impl RowPlan<'_> {
    pub(in crate::turso) fn validate(&self, selected: &[TableSchema]) -> Result<()> {
        let names = selected
            .iter()
            .map(|t| t.name.as_str())
            .collect::<BTreeSet<_>>();
        ensure!(
            names.len() == selected.len() && names == self.by_table.keys().copied().collect(),
            "reverse plan relation set mismatch"
        );
        for schema in selected {
            for delta in &self.by_table[schema.name.as_str()] {
                delta.validate(schema)?;
            }
        }
        Ok(())
    }

    /// The existing ordinary reverse rehearsal remains insert/update-only.
    /// A recognized deletion is evidence, not permission to execute it.
    #[cfg(test)]
    pub(in crate::turso) fn expected_without_deletes(&self, frozen: &Tables) -> Result<Tables> {
        let mut expected = frozen.clone();
        for (&table, changes) in &self.by_table {
            let target = expected.get_mut(table).context("no source table")?;
            for change in changes {
                match change {
                    RowDelta::Insert { key, after } => {
                        ensure!(
                            !target.contains_key(*key),
                            "new key collides outside checkpoint in {table}"
                        );
                        target.insert((*key).to_owned(), (*after).clone());
                    }
                    RowDelta::Update { key, before, after } => {
                        ensure!(
                            target.get(*key) == Some(*before),
                            "old checkpoint mismatch in {table}"
                        );
                        target.insert((*key).to_owned(), (*after).clone());
                    }
                    RowDelta::Delete { .. } => bail!("delete recovery not qualified in {table}"),
                }
            }
        }
        Ok(expected)
    }
}

#[derive(Default)]
pub(in crate::turso) struct PlanningBudget {
    #[cfg(test)]
    tables: usize,
    rows: usize,
    bytes: usize,
}

impl PlanningBudget {
    fn charge(&mut self, n: usize) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_add(n)
            .context("reverse planning size overflow")?;
        ensure!(self.bytes <= MAX_VALUE_BYTES, "reverse planning byte limit");
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::turso) fn table(&mut self, name: &str) -> Result<()> {
        self.tables = self
            .tables
            .checked_add(1)
            .context("reverse planning table overflow")?;
        ensure!(self.tables <= MAX_TABLES, "reverse planning table limit");
        self.charge(name.len())
    }

    pub(in crate::turso) fn row(&mut self, key: &str, row: &Row) -> Result<()> {
        self.rows = self
            .rows
            .checked_add(1)
            .context("reverse planning row overflow")?;
        ensure!(self.rows <= MAX_ROWS, "reverse planning row limit");
        self.charge(key.len())?;
        for (name, value) in row {
            self.charge(name.len())?;
            self.charge(match value {
                LogicalValue::Text(s) | LogicalValue::BytesHex(s) => s.len(),
                _ => 8,
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
fn bounded_tables(tables: &Tables) -> Result<()> {
    let mut budget = PlanningBudget::default();
    for (table, entries) in tables {
        budget.table(table)?;
        for (key, row) in entries {
            budget.row(key, row)?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(in crate::turso) fn plan_rows<'a>(
    frozen: &Tables,
    before: &'a Tables,
    after: &'a Tables,
) -> Result<RowPlan<'a>> {
    bounded_tables(frozen)?;
    bounded_tables(before)?;
    bounded_tables(after)?;
    ensure!(before.keys().eq(after.keys()), "partial checkpoints");
    let mut by_table = BTreeMap::new();
    for (name, old) in before {
        let post = &after[name];
        ensure!(
            frozen.get(name) == Some(old),
            "partial or mismatched pre-checkpoint in {name}"
        );
        // Preserve the existing deterministic key order for insert/update.
        let keys = old
            .keys()
            .chain(post.keys())
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        let mut changes = Vec::new();
        for key in keys {
            match (old.get(key), post.get(key)) {
                (Some(before), Some(after)) if before != after => {
                    changes.push(RowDelta::Update { key, before, after })
                }
                (None, Some(after)) => changes.push(RowDelta::Insert { key, after }),
                (Some(before), None) => changes.push(RowDelta::Delete { key, before }),
                _ => {}
            }
        }
        by_table.insert(name.as_str(), changes);
    }
    Ok(RowPlan { by_table })
}

pub(in crate::turso) struct AllocatorRestart<'a> {
    pub(in crate::turso) sequence: &'a OwnedSequence,
    pub(in crate::turso) next: i64,
}

pub(in crate::turso) fn plan_allocator_restarts<'a>(
    seq: &'a [OwnedSequence],
    frozen_seq: &PgFloors,
    new_floors: &Floors,
    old_floors: &Floors,
) -> Result<(Vec<AllocatorRestart<'a>>, PgFloors)> {
    ensure!(
        old_floors.keys().eq(new_floors.keys()),
        "native floor set drift"
    );
    ensure!(
        seq.len() <= MAX_TABLES && old_floors.len() <= MAX_TABLES,
        "reverse allocator limit"
    );
    let names = seq
        .iter()
        .map(|s| s.table_name.as_str())
        .collect::<BTreeSet<_>>();
    ensure!(names.len() == seq.len(), "duplicate source allocator");
    let mut expected_seq = frozen_seq.clone();
    let mut restarts = Vec::new();
    for (name, new) in new_floors {
        let old = old_floors[name];
        ensure!(old >= 0 && *new >= old, "native floor regression");
        let s = seq
            .iter()
            .find(|s| s.table_name == *name)
            .context("unsupported allocator")?;
        // The independently verified importer reserves the PostgreSQL
        // last_value even if nextval has never been called, and may raise
        // it to cover explicit keys. The frozen PG state must still match
        // its exact captured pair, not the conservative SQLite floor.
        ensure!(
            frozen_seq.get(name) == Some(&(s.last_value, s.is_called)) && old >= s.last_value,
            "native/PG floor mismatch"
        );
        if *new == old {
            continue;
        }
        ensure!(
            s.increment == 1 && s.cache == 1 && !s.cycle,
            "native/PG floor mismatch"
        );
        let next = new.checked_add(1).context("floor overflow")?;
        ensure!(next <= s.maximum && next >= s.minimum, "floor range");
        restarts.push(AllocatorRestart { sequence: s, next });
        expected_seq.insert(name.clone(), (next, false));
    }
    Ok((restarts, expected_seq))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ColumnSchema, TargetKind};
    use crate::turso::reverse_rehearsal::{digest, read_native, snapshot_rows};

    fn schema() -> TableSchema {
        TableSchema {
            schema: "public".into(),
            name: "items".into(),
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: "bigint".into(),
                    udt_name: "int8".into(),
                    nullable: false,
                    target: TargetKind::Integer,
                },
                ColumnSchema {
                    name: "body".into(),
                    data_type: "text".into(),
                    udt_name: "text".into(),
                    nullable: false,
                    target: TargetKind::Text,
                },
            ],
            primary_key: vec!["id".into()],
            uniques: vec![],
            foreign_keys: vec![],
        }
    }

    fn items(schema: &TableSchema, values: &[(i64, &str)]) -> Tables {
        let rows = values
            .iter()
            .map(|(id, body)| {
                let row = Row::from([
                    ("id".into(), LogicalValue::Int(*id)),
                    ("body".into(), LogicalValue::Text((*body).into())),
                ]);
                (schema.pk_json(&row).unwrap(), row)
            })
            .collect();
        Tables::from([("items".into(), rows)])
    }

    #[test]
    fn diagnostic_budget_refuses_one_over_each_exact_limit() {
        let mut budget = PlanningBudget {
            rows: MAX_ROWS,
            ..Default::default()
        };
        assert!(budget.row("bounded", &Row::new()).is_err());
        let mut budget = PlanningBudget {
            tables: MAX_TABLES,
            ..Default::default()
        };
        assert!(budget.table("bounded").is_err());
        let mut budget = PlanningBudget {
            bytes: MAX_VALUE_BYTES,
            ..Default::default()
        };
        assert!(budget.charge(1).is_err());
    }

    #[test]
    fn row_plan_is_deterministic_detects_delete_and_refuses_bad_frozen_or_value() {
        let s = schema();
        let before = items(&s, &[(1, "unchanged"), (2, "old"), (3, "removed")]);
        let after = items(&s, &[(1, "unchanged"), (2, "new"), (4, "added")]);
        let plan = plan_rows(&before, &before, &after).unwrap();
        plan.validate(std::slice::from_ref(&s)).unwrap();
        let changes = &plan.by_table["items"];
        assert!(matches!(
            changes.as_slice(),
            [
                RowDelta::Update { .. },
                RowDelta::Delete { .. },
                RowDelta::Insert { .. }
            ]
        ));
        assert!(plan.expected_without_deletes(&before).is_err());
        assert!(plan_rows(&after, &before, &after).is_err());
        assert!(plan.validate(&[]).is_err());
        assert!(plan_rows(&before, &before, &Tables::new()).is_err());
        let mut bad = after.clone();
        let row = bad
            .get_mut("items")
            .unwrap()
            .values_mut()
            .find(|r| r["id"] == LogicalValue::Int(4))
            .unwrap();
        row.insert("body".into(), LogicalValue::Int(42));
        assert!(plan_rows(&before, &before, &bad)
            .unwrap()
            .validate(std::slice::from_ref(&s))
            .is_err());

        let retained = items(
            &s,
            &[(1, "unchanged"), (2, "new"), (3, "removed"), (4, "added")],
        );
        let plan = plan_rows(&before, &before, &retained).unwrap();
        assert_eq!(plan.expected_without_deletes(&before).unwrap(), retained);
    }

    #[test]
    fn allocator_plan_checks_exact_old_nonregression_and_range() {
        let s = OwnedSequence {
            table_schema: "public".into(),
            table_name: "items".into(),
            column_name: "id".into(),
            sequence_schema: "public".into(),
            sequence_name: "items_id_seq".into(),
            sequence_oid: 1,
            ownership: "a".into(),
            identity: String::new(),
            default_is_owned_nextval: true,
            data_type: "bigint".into(),
            start: 1,
            minimum: 1,
            maximum: 20,
            increment: 1,
            cache: 1,
            cycle: false,
            last_value: 10,
            is_called: true,
        };
        let frozen = PgFloors::from([("items".into(), (10, true))]);
        let old = Floors::from([("items".into(), 10)]);
        let new = Floors::from([("items".into(), 12)]);
        let (moves, expected) =
            plan_allocator_restarts(std::slice::from_ref(&s), &frozen, &new, &old).unwrap();
        assert!(moves.len() == 1 && moves[0].next == 13 && moves[0].sequence.table_name == "items");
        assert_eq!(expected, PgFloors::from([("items".into(), (13, false))]));
        for invalid in [
            Floors::from([("items".into(), 9)]),
            Floors::from([("items".into(), 20)]),
            Floors::from([("other".into(), 12)]),
        ] {
            assert!(
                plan_allocator_restarts(std::slice::from_ref(&s), &frozen, &invalid, &old).is_err()
            );
        }
        assert!(plan_allocator_restarts(&[], &frozen, &new, &old).is_err());
        // The importer reserves the stored value even when PostgreSQL has
        // never called nextval. The first native allocation advances past
        // that reserved value; a reverse plan must not reuse it.
        let mut uncalled = s.clone();
        uncalled.last_value = 1;
        uncalled.is_called = false;
        let frozen = PgFloors::from([("items".into(), (1, false))]);
        let old = Floors::from([("items".into(), 1)]);
        let new = Floors::from([("items".into(), 2)]);
        let (moves, expected) =
            plan_allocator_restarts(std::slice::from_ref(&uncalled), &frozen, &new, &old).unwrap();
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].next, 3);
        assert_eq!(expected, PgFloors::from([("items".into(), (3, false))]));
        let (moves, expected) =
            plan_allocator_restarts(std::slice::from_ref(&uncalled), &frozen, &old, &old).unwrap();
        assert!(moves.is_empty());
        assert_eq!(expected, frozen);
        // A source row inserted with an explicit ID may have raised the
        // imported SQLite floor, without calling the PostgreSQL sequence.
        for called in [true, false] {
            let mut observed = uncalled.clone();
            observed.is_called = called;
            let source = PgFloors::from([("items".into(), (1, called))]);
            let higher = Floors::from([("items".into(), 10)]);
            let allocated = Floors::from([("items".into(), 11)]);
            let (moves, expected) = plan_allocator_restarts(
                std::slice::from_ref(&observed),
                &source,
                &allocated,
                &higher,
            )
            .unwrap();
            assert_eq!(moves.len(), 1);
            assert_eq!(moves[0].next, 12);
            assert_eq!(expected, PgFloors::from([("items".into(), (12, false))]));
        }
        let below_source = Floors::from([("items".into(), 0)]);
        assert!(plan_allocator_restarts(
            std::slice::from_ref(&uncalled),
            &frozen,
            &old,
            &below_source,
        )
        .is_err());
        for wrong in [(1, true), (2, false), (0, false)] {
            assert!(plan_allocator_restarts(
                std::slice::from_ref(&uncalled),
                &PgFloors::from([("items".into(), wrong)]),
                &new,
                &old,
            )
            .is_err());
        }
    }

    // Uses the already existing dense fixture pins (not the older reverse
    // scenario's before/after pins). The delta is generated only in a local
    // temporary copy and is not a trusted post-cutover checkpoint.
    #[tokio::test]
    #[ignore = "requires exact existing dense native79 snapshot/runtime fixture"]
    async fn dense_native79_readonly_delta_plan() -> Result<()> {
        let dir =
            Path::new(&std::env::var("ANATASE_SYNTHETIC_REVERSE_PLAN_DIR")?).canonicalize()?;
        let pins = [
            (
                "snapshot.jsonl",
                "f9a1e38e3133ae2e532e58acbd280d37e8b95e6fb98489a6173ae512d4b456d7",
            ),
            (
                "sequences.json",
                "a9de8bf13bf7af8d872ad3949a4a48cc0cca79a54f1a0652b4726f9d272dc3e9",
            ),
            (
                "target.db",
                "f5b623197555c7b1de34cee6d294517b7c13e8bc21dabc532a1f5e009134ca13",
            ),
            (
                "target.db-wal",
                "5274ba9a61fcf9cf25015bb19b406541662fdb3c4504efbfaab9750baac8b53b",
            ),
        ];
        for (name, expected) in pins {
            let path = dir.join(name);
            ensure!(
                std::fs::symlink_metadata(&path)?.file_type().is_file()
                    && digest(&path)? == expected,
                "wrong existing dense fixture pin"
            );
        }
        let source = crate::read_snapshot_file(
            dir.join("snapshot.jsonl")
                .to_str()
                .context("snapshot path")?,
        )?;
        source.validate_payload()?;
        let schemas = &source.header.tables;
        ensure!(
            schemas.len() == 79
                && source.rows_by_table.values().map(Vec::len).sum::<usize>() == 270,
            "wrong dense fixture catalogue"
        );
        let frozen = snapshot_rows(&source)?;
        let tmp = tempfile::tempdir()?;
        for name in ["target.db", "target.db-wal"] {
            std::fs::copy(dir.join(name), tmp.path().join(name))?;
        }
        let mut native = open_target(
            tmp.path().join("target.db").to_str().context("copy path")?,
            false,
        )
        .await?;
        let before = read_native(&native.conn, schemas).await?;
        ensure!(
            before == frozen,
            "dense baseline differs from exported source"
        );
        let old_floors = native_floors(&native.conn).await?;
        let tx = native
            .conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        ensure!(tx.execute("UPDATE rule_flood_events SET occurred_at=456 WHERE bot_id=11 AND chat_id=-22 AND message_id=42 AND occurred_at=123",()).await?==1,"synthetic update expectation");
        ensure!(tx.execute("DELETE FROM rule_message_likes WHERE bot_id=11 AND chat_id=-22 AND message_id=42 AND user_id='u'",()).await?==1,"synthetic delete expectation");
        ensure!(tx.execute("INSERT INTO rule_reaction_events(bot_id,chat_id,event_id) VALUES(11,-22,'synthetic-plan-only')",()).await?==1,"synthetic insert expectation");
        tx.commit().await?;
        let after = read_native(&native.conn, schemas).await?;
        let plan = plan_rows(&frozen, &before, &after)?;
        plan.validate(schemas)?;
        // Independently authored exact three-row delta, not inferred from
        // the planner. Every other table/key must remain byte/logically equal.
        let mut expected = frozen.clone();
        let flood = expected
            .get_mut("rule_flood_events")
            .context("missing flood rows")?;
        ensure!(flood.len() == 1, "unexpected flood fixture");
        flood
            .values_mut()
            .next()
            .unwrap()
            .insert("occurred_at".into(), LogicalValue::Int(456));
        let likes = expected
            .get_mut("rule_message_likes")
            .context("missing likes rows")?;
        ensure!(likes.len() == 1, "unexpected like fixture");
        likes.clear();
        let reaction_schema = schemas
            .iter()
            .find(|s| s.name == "rule_reaction_events")
            .context("missing reaction schema")?;
        let inserted = Row::from([
            ("bot_id".into(), LogicalValue::Int(11)),
            ("chat_id".into(), LogicalValue::Int(-22)),
            (
                "event_id".into(),
                LogicalValue::Text("synthetic-plan-only".into()),
            ),
        ]);
        ensure!(
            expected
                .get_mut("rule_reaction_events")
                .context("missing reaction rows")?
                .insert(reaction_schema.pk_json(&inserted)?, inserted)
                .is_none(),
            "unexpected reaction key"
        );
        ensure!(
            after == expected,
            "synthetic post-image differs from independent model"
        );
        ensure!(
            plan.by_table.values().map(Vec::len).sum::<usize>() == 3
                && matches!(
                    plan.by_table["rule_flood_events"].as_slice(),
                    [RowDelta::Update { .. }]
                )
                && matches!(
                    plan.by_table["rule_message_likes"].as_slice(),
                    [RowDelta::Delete { .. }]
                )
                && matches!(
                    plan.by_table["rule_reaction_events"].as_slice(),
                    [RowDelta::Insert { .. }]
                ),
            "wrong exact plan"
        );
        ensure!(
            plan.expected_without_deletes(&frozen).is_err(),
            "ordinary reverse deletion fence changed"
        );
        ensure!(
            plan_rows(&after, &before, &after).is_err(),
            "stale frozen accepted"
        );
        let manifest = crate::sequences::read_sequence_manifest(
            dir.join("sequences.json")
                .to_str()
                .context("sequence path")?,
        )?;
        let seq = &manifest.evidence.sequences;
        let frozen_seq = seq
            .iter()
            .map(|s| (s.table_name.clone(), (s.last_value, s.is_called)))
            .collect::<PgFloors>();
        let new_floors = native_floors(&native.conn).await?;
        let (restarts, planned) =
            plan_allocator_restarts(seq, &frozen_seq, &new_floors, &old_floors)?;
        ensure!(
            old_floors.len() == 35
                && seq.len() == 36
                && old_floors == new_floors
                && restarts.is_empty()
                && planned == frozen_seq,
            "unexpected allocator change"
        );
        for (name, expected) in pins {
            ensure!(
                digest(&dir.join(name))? == expected,
                "original dense fixture changed"
            );
        }
        eprintln!(
            "synthetic dense79 data-only plan: 1 insert, 1 update, 1 delete; 79 tables, 270 rows; 36 source allocators; no fallback write or current authority"
        );
        Ok(())
    }
}
