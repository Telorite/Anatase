//! Exact ordered reverse comparison. Numeric tuples stream directly from
//! the two read-only checkpoints, using the same numeric tuple contract as
//! PreparedSource. Mixed keys use a per-relation private temporary database;
//! compare complete typed rows, never digests or approximate equality.
use super::reverse_after_image::{Native79Metadata, ReverseTableDeltaCounts};
use super::reverse_plan::{PlanningBudget, RowDelta};
use super::*;

const BATCH: usize = 256;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum OrderedKey {
    Integer(Vec<i64>),
    Canonical(String),
}

struct Entry {
    order: OrderedKey,
    key: String,
    values: Row,
}

#[derive(Clone, Copy, Default)]
struct RowLimits {
    serial: Option<i64>,
    observation: Option<i64>,
}
impl RowLimits {
    fn for_table(metadata: &Native79Metadata, table: &TableSchema) -> Self {
        Self {
            serial: metadata.serial_floors.get(&table.name).copied(),
            observation: (table.name == "telegram_profile_identity_observations")
                .then(|| metadata.observation.high_water()),
        }
    }
}

fn checked_key(table: &TableSchema, values: &Row, limits: RowLimits) -> Result<String> {
    ensure!(
        values.len() == table.columns.len()
            && !table.primary_key.is_empty()
            && table.primary_key.iter().all(|k| {
                values
                    .get(k)
                    .is_some_and(|v| !matches!(v, LogicalValue::Null))
            })
            && table.columns.iter().all(|c| {
                values
                    .get(&c.name)
                    .is_some_and(|v| c.nullable || !matches!(v, LogicalValue::Null))
            }),
        "null or missing primary/required key in reverse image"
    );
    let key = table.pk_json(values)?;
    // Bound a single retained row, not the corpus. Every oversized row
    // refuses the entire diagnostic; no partial or truncated report.
    PlanningBudget::default().row(&key, values)?;
    let check_floor = |column: &str, floor: i64| -> Result<()> {
        ensure!(
            matches!(values.get(column),Some(LogicalValue::Int(v)) if *v>0 && *v<=floor),
            "reverse image row exceeds allocator floor"
        );
        Ok(())
    };
    if let Some(floor) = limits.serial {
        check_floor("id", floor)?;
    }
    if let Some(floor) = limits.observation {
        check_floor("observation_id", floor)?;
    }
    Ok(key)
}

fn row_sql(table: &TableSchema, ordered: bool) -> Result<String> {
    let names = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let mut sql = format!("SELECT {names} FROM {}", quote_identifier(&table.name)?);
    if ordered {
        ensure!(
            table.has_integer_primary_key(),
            "numeric reverse cursor on mixed key"
        );
        let order = table
            .primary_key
            .iter()
            .map(|k| quote_identifier(k))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        sql.push_str(" ORDER BY ");
        sql.push_str(&order);
    }
    Ok(sql)
}

async fn exact_count(conn: &Connection, table: &TableSchema) -> Result<usize> {
    let mut rows = conn
        .query(
            &format!("SELECT count(*) FROM {}", quote_identifier(&table.name)?),
            (),
        )
        .await?;
    let count = rows
        .next()
        .await?
        .context("missing reverse image count")?
        .get::<i64>(0)?;
    ensure!(rows.next().await?.is_none(), "extra reverse image count");
    Ok(usize::try_from(count)?)
}

// Use one scratch relation per side. The owner-private TempDir is created by
// the caller and removed after both scratch handles close, on success or error.
// Only canonical keys and the complete typed rows are stored; SQL ordering of
// the original mixed text/timestamp tuple is not assumed to be canonical.
async fn spool_mixed(
    source: &Connection,
    table: &TableSchema,
    limits: RowLimits,
    count: usize,
    path: &Path,
) -> Result<Target> {
    let mut scratch =
        open_target(path.to_str().context("private reverse spool path")?, true).await?;
    scratch.conn.execute("CREATE TABLE reverse_rows(pk TEXT COLLATE BINARY NOT NULL PRIMARY KEY, payload TEXT NOT NULL)",()).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    let mut cursor = source.query(&row_sql(table, false)?, ()).await?;
    let mut remaining = count;
    while remaining > 0 {
        let tx = scratch
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut insert = tx
            .prepare("INSERT OR ABORT INTO reverse_rows(pk,payload) VALUES(?1,?2)")
            .await?;
        let batch = remaining.min(BATCH);
        for _ in 0..batch {
            let raw = cursor
                .next()
                .await?
                .context("truncated mixed reverse cursor")?;
            let values = decode_reverse_row(table, &raw)?;
            let key = checked_key(table, &values, limits)?;
            let payload = serde_json::to_string(&values)?;
            ensure!(
                insert.execute((key.as_str(), payload.as_str())).await? == 1,
                "mixed reverse duplicate or missing insert"
            );
        }
        drop(insert);
        tx.commit().await?;
        remaining -= batch;
    }
    ensure!(cursor.next().await?.is_none(), "extra mixed reverse row");
    Ok(scratch)
}

struct Cursor<'a> {
    rows: turso::Rows,
    table: &'a TableSchema,
    limits: RowLimits,
    numeric: bool,
    previous: Option<OrderedKey>,
    count: usize,
}

impl<'a> Cursor<'a> {
    fn new(rows: turso::Rows, table: &'a TableSchema, limits: RowLimits, numeric: bool) -> Self {
        Self {
            rows,
            table,
            limits,
            numeric,
            previous: None,
            count: 0,
        }
    }
    async fn next(&mut self) -> Result<Option<Entry>> {
        let Some(raw) = self.rows.next().await? else {
            return Ok(None);
        };
        let values = if self.numeric {
            decode_reverse_row(self.table, &raw)?
        } else {
            serde_json::from_str(&raw.get::<String>(1)?)?
        };
        let key = checked_key(self.table, &values, self.limits)?;
        let order = if self.numeric {
            OrderedKey::Integer(self.table.integer_key(&values)?)
        } else {
            ensure!(raw.get::<String>(0)? == key, "mixed spool key/row mismatch");
            OrderedKey::Canonical(key.clone())
        };
        ensure!(
            self.previous.as_ref().is_none_or(|old| old < &order),
            "duplicate or nonincreasing reverse key"
        );
        self.previous = Some(order.clone());
        self.count = self
            .count
            .checked_add(1)
            .context("reverse cursor count overflow")?;
        Ok(Some(Entry { order, key, values }))
    }
}

fn increment(n: &mut usize) -> Result<()> {
    *n = n.checked_add(1).context("reverse count overflow")?;
    Ok(())
}

async fn merge(
    mut left: Cursor<'_>,
    mut right: Cursor<'_>,
    expected_left: usize,
    expected_right: usize,
) -> Result<ReverseTableDeltaCounts> {
    let table = left.table;
    let mut counts = ReverseTableDeltaCounts {
        table: table.name.clone(),
        inserts: 0,
        updates: 0,
        deletes: 0,
    };
    let mut a = left.next().await?;
    let mut b = right.next().await?;
    // Consume every row once, in strict order. Comparison is of complete
    // canonical typed values; equal keys alone are never considered equal.
    while a.is_some() || b.is_some() {
        use std::cmp::Ordering::*;
        let order = match (&a, &b) {
            (Some(a), Some(b)) => a.order.cmp(&b.order),
            (Some(_), None) => Less,
            (None, Some(_)) => Greater,
            (None, None) => unreachable!(),
        };
        match order {
            Less => {
                let old = a.take().context("missing old reverse row")?;
                RowDelta::Delete {
                    key: &old.key,
                    before: &old.values,
                }
                .validate(table)?;
                increment(&mut counts.deletes)?;
                a = left.next().await?;
            }
            Greater => {
                let new = b.take().context("missing new reverse row")?;
                RowDelta::Insert {
                    key: &new.key,
                    after: &new.values,
                }
                .validate(table)?;
                increment(&mut counts.inserts)?;
                b = right.next().await?;
            }
            Equal => {
                let old = a.take().context("missing equal old reverse row")?;
                let new = b.take().context("missing equal new reverse row")?;
                ensure!(old.key == new.key, "reverse typed key identity mismatch");
                if old.values != new.values {
                    RowDelta::Update {
                        key: &old.key,
                        before: &old.values,
                        after: &new.values,
                    }
                    .validate(table)?;
                    increment(&mut counts.updates)?;
                }
                a = left.next().await?;
                b = right.next().await?;
            }
        }
    }
    ensure!(
        left.count == expected_left && right.count == expected_right,
        "reverse ordered cursor cardinality mismatch"
    );
    ensure!(
        expected_left
            .checked_sub(counts.deletes)
            .and_then(|n| n.checked_add(counts.inserts))
            == Some(expected_right),
        "reverse delta row conservation mismatch"
    );
    Ok(counts)
}

async fn compare_relation(
    before: &Connection,
    after: &Connection,
    t: &TableSchema,
    old: RowLimits,
    new: RowLimits,
    a: usize,
    b: usize,
    scratch_root: &Path,
) -> Result<ReverseTableDeltaCounts> {
    let counts = if t.has_integer_primary_key() {
        let sql = row_sql(t, true)?;
        let left = Cursor::new(before.query(&sql, ()).await?, t, old, true);
        let right = Cursor::new(after.query(&sql, ()).await?, t, new, true);
        merge(left, right, a, b).await?
    } else {
        let private = tempfile::tempdir_in(scratch_root)?;
        let result = async {
            let left = spool_mixed(before, t, old, a, &private.path().join("before.db")).await?;
            let right = spool_mixed(after, t, new, b, &private.path().join("after.db")).await?;
            let sql = "SELECT pk,payload FROM reverse_rows ORDER BY pk COLLATE BINARY";
            let l = Cursor::new(left.conn.query(sql, ()).await?, t, old, false);
            let r = Cursor::new(right.conn.query(sql, ()).await?, t, new, false);
            merge(l, r, a, b).await
        }
        .await;
        // A cleanup error is also a whole diagnostic failure. In all
        // cases the spool's DB handles have closed before removing it.
        private.close()?;
        result?
    };
    Ok(counts)
}

pub(super) async fn compare_exact(
    before: &Connection,
    after: &Connection,
    old: &Native79Metadata,
    new: &Native79Metadata,
    tables: &[TableSchema],
    verified_before: &BTreeMap<String, usize>,
    scratch_root: &Path,
) -> Result<(usize, usize, Vec<ReverseTableDeltaCounts>)> {
    ensure!(
        tables.len() == verified_before.len(),
        "reverse baseline inventory mismatch"
    );
    let mut old_count = 0usize;
    let mut new_count = 0usize;
    let mut deltas = Vec::new();
    // Stable aggregate output regardless of manifest traversal.
    let mut ordered = tables.iter().collect::<Vec<_>>();
    ordered.sort_by(|a, b| a.name.cmp(&b.name));
    for t in ordered {
        let a = exact_count(before, t).await?;
        let b = exact_count(after, t).await?;
        ensure!(
            verified_before.get(&t.name) == Some(&a),
            "reverse baseline table count mismatch"
        );
        old_count = old_count
            .checked_add(a)
            .context("reverse baseline count overflow")?;
        new_count = new_count
            .checked_add(b)
            .context("reverse after count overflow")?;
        if a == 0 && b == 0 {
            continue;
        }
        let counts = compare_relation(
            before,
            after,
            t,
            RowLimits::for_table(old, t),
            RowLimits::for_table(new, t),
            a,
            b,
            scratch_root,
        )
        .await?;
        if counts.inserts != 0 || counts.updates != 0 || counts.deletes != 0 {
            deltas.push(counts);
        }
    }
    Ok((old_count, new_count, deltas))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn col(
        name: &str,
        udt: &str,
        data_type: &str,
        target: TargetKind,
        nullable: bool,
    ) -> ColumnSchema {
        ColumnSchema {
            name: name.into(),
            udt_name: udt.into(),
            data_type: data_type.into(),
            target,
            nullable,
        }
    }
    fn relation(numeric: bool) -> TableSchema {
        let first = if numeric {
            col("a", "int8", "bigint", TargetKind::Integer, false)
        } else {
            col("a", "text", "text", TargetKind::Text, false)
        };
        TableSchema {
            schema: "public".into(),
            name: "fixture".into(),
            columns: vec![
                first,
                col("b", "int8", "bigint", TargetKind::Integer, false),
                col("body", "text", "text", TargetKind::Text, true),
            ],
            primary_key: vec!["a".into(), "b".into()],
            uniques: vec![],
            foreign_keys: vec![],
        }
    }

    #[tokio::test]
    async fn mixed_and_numeric_stream_merge_exact_tied_keys_nulls_and_duplicate_refusal(
    ) -> Result<()> {
        for numeric in [true, false] {
            let private = tempfile::tempdir()?;
            let old = open_target(private.path().join("old.db").to_str().unwrap(), true).await?;
            let new = open_target(private.path().join("new.db").to_str().unwrap(), true).await?;
            let kind = if numeric { "INTEGER" } else { "TEXT" };
            // Intentionally omit DB PK constraints in this kernel-only
            // fixture so duplicate and NULL refusal tests exercise the
            // streaming comparator itself rather than DDL admission.
            let ddl = format!("CREATE TABLE fixture(a {kind},b INTEGER,body TEXT)");
            old.conn.execute_batch(&ddl).await?;
            new.conn.execute_batch(&ddl).await?;
            let a = if numeric { "-10" } else { "'a'" };
            let b = if numeric { "2" } else { "'b'" };
            let c = if numeric { "10" } else { "'é'" };
            // Shuffled inserts, tied first components, SQL NULL versus
            // empty text, and non-ASCII ordering of canonical keys.
            old.conn
                .execute_batch(&format!(
                    "INSERT INTO fixture VALUES({b},1,'keep'),({a},2,NULL),({a},-1,'remove')"
                ))
                .await?;
            new.conn
                .execute_batch(&format!(
                    "INSERT INTO fixture VALUES({c},0,'new'),({a},2,''),({b},1,'keep')"
                ))
                .await?;
            let table = relation(numeric);
            let limits = RowLimits::default();
            let counts = compare_relation(
                &old.conn,
                &new.conn,
                &table,
                limits,
                limits,
                3,
                3,
                private.path(),
            )
            .await?;
            ensure!(
                (counts.inserts, counts.updates, counts.deletes) == (1, 1, 1),
                "mixed/numeric independent delta mismatch"
            );
            new.conn
                .execute_batch(&format!("INSERT INTO fixture VALUES({a},2,'duplicate')"))
                .await?;
            ensure!(
                compare_relation(
                    &old.conn,
                    &new.conn,
                    &table,
                    limits,
                    limits,
                    3,
                    4,
                    private.path()
                )
                .await
                .is_err(),
                "duplicate accepted"
            );
            new.conn.execute_batch(&format!("DELETE FROM fixture WHERE body='duplicate'; INSERT INTO fixture VALUES(NULL,2,'invalid')")).await?;
            ensure!(
                compare_relation(
                    &old.conn,
                    &new.conn,
                    &table,
                    limits,
                    limits,
                    3,
                    4,
                    private.path()
                )
                .await
                .is_err(),
                "null primary key accepted"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn mixed_spool_refuses_canonical_timestamp_aliases() -> Result<()> {
        let private = tempfile::tempdir()?;
        let source = open_target(private.path().join("source.db").to_str().unwrap(), true).await?;
        source.conn.execute_batch("CREATE TABLE fixture(a TEXT,b INTEGER,body TEXT); INSERT INTO fixture VALUES('2026-01-01 01:00:00+01:00',1,'one'),('2026-01-01 00:00:00+00:00',1,'two')").await?;
        let mut table = relation(false);
        table.columns[0] = col(
            "a",
            "timestamptz",
            "timestamp with time zone",
            TargetKind::Text,
            false,
        );
        // Assert normalization independently changes two physical strings
        // into one typed canonical identity before relying on duplicate refusal.
        let mut rows = source
            .conn
            .query("SELECT a,b,body FROM fixture", ())
            .await?;
        let a = decode_reverse_row(&table, &rows.next().await?.unwrap())?;
        let b = decode_reverse_row(&table, &rows.next().await?.unwrap())?;
        ensure!(
            table.pk_json(&a)? == table.pk_json(&b)?,
            "fixture timestamp alias mismatch"
        );
        drop(rows);
        ensure!(
            spool_mixed(
                &source.conn,
                &table,
                RowLimits::default(),
                2,
                &private.path().join("scratch.db")
            )
            .await
            .is_err(),
            "canonical duplicate accepted"
        );
        Ok(())
    }
}
