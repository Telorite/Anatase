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
    before: &'a Tables,
    pub(in crate::turso) by_table: BTreeMap<&'a str, Vec<RowDelta<'a>>>,
}

#[cfg(test)]
pub(in crate::turso) struct OrderedPostImage {
    pub(in crate::turso) tables: Tables,
    pub(in crate::turso) deletion_order: Vec<(String, String)>,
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

    /// Deletion-aware counterpart to expected_without_deletes for disposable
    /// rehearsals only: pure tables-in/tables-out calculation, no SQL, and
    /// matching post-image is never rollback authorization. This orders
    /// deletions relative to deletions, not a general executable SQL plan.
    /// Fixtures use standard MATCH SIMPLE FK semantics; not a claim about
    /// unspecified production constraint modes.
    pub(in crate::turso) fn expected_with_deletes(
        &self,
        selected: &[TableSchema],
        frozen: &Tables,
    ) -> Result<OrderedPostImage> {
        self.validate(selected)?;
        ensure!(
            frozen == self.before,
            "reverse frozen pre-image differs from planned baseline"
        );
        bounded_tables(frozen)?;
        let schemas = selected
            .iter()
            .map(|s| (s.name.as_str(), s))
            .collect::<BTreeMap<_, _>>();
        ensure!(
            frozen.keys().map(String::as_str).collect::<BTreeSet<_>>()
                == schemas.keys().copied().collect::<BTreeSet<_>>(),
            "reverse post-image table set mismatch"
        );
        for schema in selected {
            for (key, row) in &frozen[schema.name.as_str()] {
                RowDelta::Delete { key, before: row }.validate(schema)?;
            }
        }
        let mut deleted = BTreeSet::new();
        for (table, changes) in &self.by_table {
            let frozen_rows = &frozen[*table];
            let mut seen = BTreeSet::new();
            for change in changes {
                ensure!(
                    seen.insert(change.key()),
                    "duplicate reverse delta key in {table}"
                );
                match change {
                    RowDelta::Insert { key, .. } => {
                        ensure!(
                            !frozen_rows.contains_key(*key),
                            "new key collides with pre-image in {table}"
                        );
                    }
                    RowDelta::Delete { key, before } => {
                        ensure!(
                            frozen_rows.get(*key) == Some(*before),
                            "old checkpoint mismatch in {table}"
                        );
                        deleted.insert(((*table).to_owned(), (*key).to_owned()));
                    }
                    RowDelta::Update { key, before, .. } => {
                        ensure!(
                            frozen_rows.get(*key) == Some(*before),
                            "old checkpoint mismatch in {table}"
                        );
                    }
                }
            }
        }
        let mut fks: Vec<(&TableSchema, &ForeignKey)> = Vec::new();
        for child in selected {
            for fk in &child.foreign_keys {
                ensure!(
                    !fk.columns.is_empty() && fk.columns.len() == fk.ref_columns.len(),
                    "foreign key {} in {} has mismatched arity",
                    fk.name,
                    child.name
                );
                ensure!(
                    fk.columns.iter().collect::<BTreeSet<_>>().len() == fk.columns.len()
                        && fk.ref_columns.iter().collect::<BTreeSet<_>>().len()
                            == fk.ref_columns.len(),
                    "foreign key {} in {} repeats a column",
                    fk.name,
                    child.name
                );
                ensure!(
                    fk.columns.iter().all(|c| child.column(c).is_some()),
                    "foreign key {} in {} names a missing column",
                    fk.name,
                    child.name
                );
                ensure!(
                    schemas.contains_key(fk.ref_table.as_str()),
                    "unresolved foreign key {} in {}: parent {} not selected",
                    fk.name,
                    child.name,
                    fk.ref_table
                );
                let parent = schemas[fk.ref_table.as_str()];
                ensure!(
                    fk.ref_columns.iter().all(|c| parent.column(c).is_some()),
                    "foreign key {} in {} names a missing parent column",
                    fk.name,
                    child.name
                );
                let ref_set = fk
                    .ref_columns
                    .iter()
                    .map(String::as_str)
                    .collect::<BTreeSet<_>>();
                let references_key = ref_set
                    == parent
                        .primary_key
                        .iter()
                        .map(String::as_str)
                        .collect::<BTreeSet<_>>()
                    || parent.uniques.iter().any(|unique| {
                        ref_set == unique.iter().map(String::as_str).collect::<BTreeSet<_>>()
                    });
                ensure!(
                    references_key,
                    "foreign key {} in {} does not reference a key of {}",
                    fk.name,
                    child.name,
                    fk.ref_table
                );
                fks.push((child, fk));
            }
        }
        let tuple_key = |row: &Row, columns: &[String]| -> Result<Option<String>> {
            let mut values = Vec::with_capacity(columns.len());
            for column in columns {
                let value = row
                    .get(column)
                    .with_context(|| format!("missing FK column {column}"))?;
                if matches!(value, LogicalValue::Null) {
                    return Ok(None);
                }
                values.push(value.clone());
            }
            Ok(Some(serde_json::to_string(&values)?))
        };
        let mut frozen_indexes = Vec::with_capacity(fks.len());
        for (child, fk) in &fks {
            let mut index = BTreeMap::new();
            for (pk, row) in &frozen[fk.ref_table.as_str()] {
                if let Some(key) = tuple_key(row, &fk.ref_columns)? {
                    ensure!(
                        index.insert(key, pk.clone()).is_none(),
                        "duplicate referenced key in pre-image for {} in {}",
                        fk.name,
                        child.name
                    );
                }
            }
            frozen_indexes.push(index);
        }
        // A missing reference in the old image is not repaired or ignored,
        // even if the invalid child is itself subsequently removed.
        for ((child, fk), index) in fks.iter().zip(&frozen_indexes) {
            for row in frozen[child.name.as_str()].values() {
                if let Some(tuple) = tuple_key(row, &fk.columns)? {
                    ensure!(
                        index.contains_key(&tuple),
                        "unresolved foreign key in pre-image"
                    );
                }
            }
        }
        let mut dependents: BTreeMap<(String, String), BTreeSet<(String, String)>> = deleted
            .iter()
            .map(|node| (node.clone(), BTreeSet::new()))
            .collect();
        let mut blockers: BTreeMap<(String, String), usize> =
            deleted.iter().map(|node| (node.clone(), 0)).collect();
        for child_node in &deleted {
            let (child_table, child_key) = child_node;
            let child_row = &frozen[child_table.as_str()][child_key.as_str()];
            for (index, (child, fk)) in fks.iter().enumerate() {
                if child.name.as_str() != child_table.as_str() {
                    continue;
                }
                let Some(tuple) = tuple_key(child_row, &fk.columns)? else {
                    continue;
                };
                let parent_key = frozen_indexes[index]
                    .get(&tuple)
                    .context("unresolved foreign key in deleted pre-image")?;
                let parent_node = (fk.ref_table.clone(), parent_key.clone());
                if &parent_node == child_node || !deleted.contains(&parent_node) {
                    continue;
                }
                if dependents
                    .entry(child_node.clone())
                    .or_default()
                    .insert(parent_node.clone())
                {
                    *blockers.entry(parent_node.clone()).or_default() += 1;
                }
            }
        }
        let mut ready = blockers
            .iter()
            .filter(|(_, count)| **count == 0)
            .map(|(node, _)| node.clone())
            .collect::<BTreeSet<_>>();
        let mut deletion_order = Vec::with_capacity(deleted.len());
        while let Some(node) = ready.iter().next().cloned() {
            ready.remove(&node);
            if let Some(parents) = dependents.get(&node) {
                for parent in parents {
                    let count = blockers.get_mut(parent).context("deleted parent missing")?;
                    *count = count
                        .checked_sub(1)
                        .context("reverse deletion dependency underflow")?;
                    if *count == 0 {
                        ready.insert(parent.clone());
                    }
                }
            }
            deletion_order.push(node);
        }
        ensure!(
            deletion_order.len() == deleted.len(),
            "cyclic foreign-key deletion dependency"
        );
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
                    RowDelta::Delete { key, before } => {
                        ensure!(
                            target.get(*key) == Some(*before),
                            "old checkpoint mismatch in {table}"
                        );
                        let _ = target.remove(*key);
                    }
                }
            }
        }
        let mut post_indexes = Vec::with_capacity(fks.len());
        for (child, fk) in &fks {
            let mut index = BTreeMap::new();
            for (pk, row) in &expected[fk.ref_table.as_str()] {
                if let Some(key) = tuple_key(row, &fk.ref_columns)? {
                    ensure!(
                        index.insert(key, pk.clone()).is_none(),
                        "duplicate referenced key in post-image for {} in {}",
                        fk.name,
                        child.name
                    );
                }
            }
            post_indexes.push(index);
        }
        for ((child, fk), index) in fks.iter().zip(&post_indexes) {
            for row in expected[child.name.as_str()].values() {
                if let Some(tuple) = tuple_key(row, &fk.columns)? {
                    ensure!(
                        index.contains_key(&tuple),
                        "unresolved foreign key {} in {}: missing {}",
                        fk.name,
                        child.name,
                        fk.ref_table
                    );
                }
            }
        }
        Ok(OrderedPostImage {
            tables: expected,
            deletion_order,
        })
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
    Ok(RowPlan { before, by_table })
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

    fn int_col(name: &str, nullable: bool) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            data_type: "bigint".into(),
            udt_name: "int8".into(),
            nullable,
            target: TargetKind::Integer,
        }
    }

    fn text_col(name: &str, nullable: bool) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            data_type: "text".into(),
            udt_name: "text".into(),
            nullable,
            target: TargetKind::Text,
        }
    }

    fn int(value: i64) -> LogicalValue {
        LogicalValue::Int(value)
    }

    fn txt(value: &str) -> LogicalValue {
        LogicalValue::Text(value.into())
    }

    fn null() -> LogicalValue {
        LogicalValue::Null
    }

    fn table_schema(
        name: &str,
        columns: Vec<ColumnSchema>,
        pk: &[&str],
        fks: Vec<ForeignKey>,
    ) -> TableSchema {
        TableSchema {
            schema: "public".into(),
            name: name.into(),
            columns,
            primary_key: pk.iter().map(|c| (*c).into()).collect(),
            uniques: vec![],
            foreign_keys: fks,
        }
    }

    fn fk(name: &str, columns: &[&str], ref_table: &str, ref_columns: &[&str]) -> ForeignKey {
        ForeignKey {
            name: name.into(),
            columns: columns.iter().map(|c| (*c).into()).collect(),
            ref_table: ref_table.into(),
            ref_columns: ref_columns.iter().map(|c| (*c).into()).collect(),
            on_delete: "RESTRICT".into(),
            on_update: "RESTRICT".into(),
        }
    }

    fn trow(values: &[(&str, LogicalValue)]) -> Row {
        values
            .iter()
            .map(|(k, v)| ((*k).into(), v.clone()))
            .collect()
    }

    fn tables_from(selected: &[TableSchema], rows: &[(&str, Vec<Row>)]) -> Tables {
        let mut out = Tables::new();
        for schema in selected {
            let mut entries = Rows::new();
            if let Some((_, found)) = rows.iter().find(|(name, _)| *name == schema.name.as_str()) {
                for row in found {
                    let key = schema.pk_json(row).unwrap();
                    assert!(entries.insert(key, row.clone()).is_none());
                }
            }
            out.insert(schema.name.clone(), entries);
        }
        out
    }

    fn put(tables: &mut Tables, schema: &TableSchema, row: Row) {
        let key = schema.pk_json(&row).unwrap();
        tables.get_mut(&schema.name).unwrap().insert(key, row);
    }

    fn parent_child_schemas() -> Vec<TableSchema> {
        vec![
            table_schema(
                "parents",
                vec![int_col("id", false), text_col("label", false)],
                &["id"],
                vec![],
            ),
            table_schema(
                "children",
                vec![
                    int_col("id", false),
                    int_col("parent_id", true),
                    text_col("note", false),
                ],
                &["id"],
                vec![fk("children_parent", &["parent_id"], "parents", &["id"])],
            ),
        ]
    }

    fn parent_child_fixture() -> (Vec<TableSchema>, Tables, Tables, Row, Row) {
        let schemas = parent_child_schemas();
        let p1 = trow(&[("id", int(1)), ("label", txt("p1"))]);
        let p2 = trow(&[("id", int(2)), ("label", txt("p2"))]);
        let p2_new = trow(&[("id", int(2)), ("label", txt("p2-new"))]);
        let p3 = trow(&[("id", int(3)), ("label", txt("p3"))]);
        let c10 = trow(&[("id", int(10)), ("parent_id", int(1)), ("note", txt("c10"))]);
        let c11 = trow(&[("id", int(11)), ("parent_id", int(2)), ("note", txt("old"))]);
        let c11_new = trow(&[("id", int(11)), ("parent_id", int(2)), ("note", txt("new"))]);
        let c12 = trow(&[("id", int(12)), ("parent_id", null()), ("note", txt("c12"))]);
        let c13 = trow(&[("id", int(13)), ("parent_id", int(3)), ("note", txt("c13"))]);
        let frozen = tables_from(
            &schemas,
            &[
                ("parents", vec![p1.clone(), p2]),
                ("children", vec![c10.clone(), c11, c12.clone()]),
            ],
        );
        let after = tables_from(
            &schemas,
            &[
                ("parents", vec![p2_new, p3]),
                ("children", vec![c11_new, c12, c13]),
            ],
        );
        (schemas, frozen, after, p1, c10)
    }

    fn composite_schemas() -> Vec<TableSchema> {
        vec![
            table_schema(
                "cparents",
                vec![
                    int_col("a", false),
                    text_col("b", false),
                    text_col("label", false),
                ],
                &["a", "b"],
                vec![],
            ),
            table_schema(
                "cchildren",
                vec![
                    int_col("id", false),
                    int_col("pa", true),
                    text_col("pb", true),
                ],
                &["id"],
                vec![fk(
                    "cchildren_parent",
                    &["pa", "pb"],
                    "cparents",
                    &["a", "b"],
                )],
            ),
        ]
    }

    #[test]
    fn deletion_aware_post_image_matches_after_and_deletes_child_first() {
        let (schemas, frozen, after, p1, c10) = parent_child_fixture();
        let plan = plan_rows(&frozen, &frozen, &after).unwrap();
        assert!(plan.expected_without_deletes(&frozen).is_err());
        let result = plan.expected_with_deletes(&schemas, &frozen).unwrap();
        assert_eq!(result.tables, after);
        assert_eq!(result.deletion_order.len(), 2);
        let child_key = schemas[1].pk_json(&c10).unwrap();
        let parent_key = schemas[0].pk_json(&p1).unwrap();
        let position = |table: &str, key: &str| {
            result
                .deletion_order
                .iter()
                .position(|(t, k)| t.as_str() == table && k.as_str() == key)
                .unwrap()
        };
        assert!(position("children", &child_key) < position("parents", &parent_key));
    }

    #[test]
    fn deletion_aware_rejects_surviving_or_inserted_dangling_children() {
        let (schemas, frozen, after, _p1, c10) = parent_child_fixture();
        let mut surviving = after.clone();
        put(&mut surviving, &schemas[1], c10);
        let plan = plan_rows(&frozen, &frozen, &surviving).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &frozen).is_err());
        let mut inserted = after;
        put(
            &mut inserted,
            &schemas[1],
            trow(&[
                ("id", int(14)),
                ("parent_id", int(99)),
                ("note", txt("bad")),
            ]),
        );
        let plan = plan_rows(&frozen, &frozen, &inserted).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &frozen).is_err());
    }

    #[test]
    fn deletion_aware_composite_partial_null_is_not_a_reference_but_full_tuple_is() {
        let schemas = composite_schemas();
        let cp1 = trow(&[("a", int(1)), ("b", txt("x")), ("label", txt("p1"))]);
        let cp2 = trow(&[("a", int(2)), ("b", txt("y")), ("label", txt("p2"))]);
        let c10 = trow(&[("id", int(10)), ("pa", int(1)), ("pb", txt("x"))]);
        let c11 = trow(&[("id", int(11)), ("pa", null()), ("pb", txt("x"))]);
        let c12 = trow(&[("id", int(12)), ("pa", int(1)), ("pb", null())]);
        let c13 = trow(&[("id", int(13)), ("pa", null()), ("pb", null())]);
        let frozen = tables_from(
            &schemas,
            &[
                ("cparents", vec![cp1.clone(), cp2.clone()]),
                (
                    "cchildren",
                    vec![c10.clone(), c11.clone(), c12.clone(), c13.clone()],
                ),
            ],
        );
        let after = tables_from(
            &schemas,
            &[("cparents", vec![cp2]), ("cchildren", vec![c11, c12, c13])],
        );
        let plan = plan_rows(&frozen, &frozen, &after).unwrap();
        let result = plan.expected_with_deletes(&schemas, &frozen).unwrap();
        assert_eq!(result.tables, after);
        assert_eq!(result.deletion_order.len(), 2);
        let child_key = schemas[1].pk_json(&c10).unwrap();
        let parent_key = schemas[0].pk_json(&cp1).unwrap();
        let position = |table: &str, key: &str| {
            result
                .deletion_order
                .iter()
                .position(|(t, k)| t.as_str() == table && k.as_str() == key)
                .unwrap()
        };
        assert!(position("cchildren", &child_key) < position("cparents", &parent_key));
        let mut surviving = after.clone();
        put(&mut surviving, &schemas[1], c10.clone());
        let plan = plan_rows(&frozen, &frozen, &surviving).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &frozen).is_err());
        let mut inserted = after;
        put(
            &mut inserted,
            &schemas[1],
            trow(&[("id", int(14)), ("pa", int(2)), ("pb", txt("x"))]),
        );
        let plan = plan_rows(&frozen, &frozen, &inserted).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &frozen).is_err());
    }

    #[test]
    fn deletion_aware_rejects_partial_extra_missing_and_tampered_preimage() {
        let (schemas, frozen, after, p1, _c10) = parent_child_fixture();
        let plan = plan_rows(&frozen, &frozen, &after).unwrap();
        let mut missing_table = frozen.clone();
        missing_table.remove("children");
        assert!(plan
            .expected_with_deletes(&schemas, &missing_table)
            .is_err());
        let mut extra_table = frozen.clone();
        extra_table.insert("extra".into(), Rows::new());
        assert!(plan.expected_with_deletes(&schemas, &extra_table).is_err());
        let mut missing_row = frozen.clone();
        let parent_key = schemas[0].pk_json(&p1).unwrap();
        let _ = missing_row.get_mut("parents").unwrap().remove(&parent_key);
        assert!(plan.expected_with_deletes(&schemas, &missing_row).is_err());
        let mut tampered = frozen.clone();
        put(
            &mut tampered,
            &schemas[0],
            trow(&[("id", int(1)), ("label", txt("tampered"))]),
        );
        assert!(plan.expected_with_deletes(&schemas, &tampered).is_err());
        let mut typed = frozen.clone();
        put(
            &mut typed,
            &schemas[1],
            trow(&[("id", int(12)), ("parent_id", null()), ("note", int(42))]),
        );
        assert!(plan.expected_with_deletes(&schemas, &typed).is_err());
        let mut collision = frozen.clone();
        put(
            &mut collision,
            &schemas[0],
            trow(&[("id", int(3)), ("label", txt("p3"))]),
        );
        assert!(plan.expected_with_deletes(&schemas, &collision).is_err());
    }

    #[test]
    fn deletion_aware_orders_self_reference_chain() {
        let schemas = vec![table_schema(
            "employees",
            vec![int_col("id", false), int_col("manager_id", true)],
            &["id"],
            vec![fk(
                "employees_manager",
                &["manager_id"],
                "employees",
                &["id"],
            )],
        )];
        let e1 = trow(&[("id", int(1)), ("manager_id", null())]);
        let e2 = trow(&[("id", int(2)), ("manager_id", int(1))]);
        let e3 = trow(&[("id", int(3)), ("manager_id", int(2))]);
        let frozen = tables_from(
            &schemas,
            &[("employees", vec![e1.clone(), e2.clone(), e3.clone()])],
        );
        let after = tables_from(&schemas, &[("employees", vec![])]);
        let plan = plan_rows(&frozen, &frozen, &after).unwrap();
        let result = plan.expected_with_deletes(&schemas, &frozen).unwrap();
        assert_eq!(result.tables, after);
        assert_eq!(result.deletion_order.len(), 3);
        let k1 = schemas[0].pk_json(&e1).unwrap();
        let k2 = schemas[0].pk_json(&e2).unwrap();
        let k3 = schemas[0].pk_json(&e3).unwrap();
        let position = |table: &str, key: &str| {
            result
                .deletion_order
                .iter()
                .position(|(t, k)| t.as_str() == table && k.as_str() == key)
                .unwrap()
        };
        assert!(position("employees", &k3) < position("employees", &k2));
        assert!(position("employees", &k2) < position("employees", &k1));
    }

    #[test]
    fn deletion_aware_rejects_dangling_deleted_preimage_and_changed_unchanged_row() {
        let (schemas, mut before, after, _, _) = parent_child_fixture();
        put(
            &mut before,
            &schemas[1],
            trow(&[
                ("id", int(10)),
                ("parent_id", int(99)),
                ("note", txt("c10")),
            ]),
        );
        let plan = plan_rows(&before, &before, &after).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &before).is_err());
        let (schemas, before, after, _, _) = parent_child_fixture();
        let plan = plan_rows(&before, &before, &after).unwrap();
        let mut tampered = before.clone();
        put(
            &mut tampered,
            &schemas[1],
            trow(&[
                ("id", int(12)),
                ("parent_id", null()),
                ("note", txt("changed unchanged row")),
            ]),
        );
        assert!(plan.expected_with_deletes(&schemas, &tampered).is_err());
    }

    #[test]
    fn deletion_aware_rejects_cyclic_deleted_references() {
        let schemas = vec![
            table_schema(
                "a",
                vec![int_col("id", false), int_col("b_id", true)],
                &["id"],
                vec![fk("a_b", &["b_id"], "b", &["id"])],
            ),
            table_schema(
                "b",
                vec![int_col("id", false), int_col("a_id", true)],
                &["id"],
                vec![fk("b_a", &["a_id"], "a", &["id"])],
            ),
        ];
        let frozen = tables_from(
            &schemas,
            &[
                ("a", vec![trow(&[("id", int(1)), ("b_id", int(1))])]),
                ("b", vec![trow(&[("id", int(1)), ("a_id", int(1))])]),
            ],
        );
        let after = tables_from(&schemas, &[("a", vec![]), ("b", vec![])]);
        let plan = plan_rows(&frozen, &frozen, &after).unwrap();
        assert!(plan.expected_with_deletes(&schemas, &frozen).is_err());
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
