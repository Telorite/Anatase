//! Bounded, separate cascade replay rehearsal. No FK disable and no
//! guessing based solely on a missing before-image. Stage a committed
//! source transaction and model its *captured* logical transitions over
//! a bounded full target state; native SQL still executes FK actions.
//! Any implicit mutation must have FK provenance and match the earliest
//! captured transition chain for that row, with exact final row parity.

use super::{apply_change, clear_native_tombstone, logical_from_turso, put_tombstone};
use crate::{
    model::{quote_identifier, LogicalValue, SnapshotData},
    pg::{row_from_json_object, RawChange},
};
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use turso::Connection;

/// Hard, deliberately small limits: this research oracle scans the full
/// selected row-state after each explicit statement. It is not a
/// production-scale replayer or a substitute for application parity.
pub(super) const MAX_ROWS: usize = 2048;
pub(super) const MAX_CHANGES: usize = 256;
pub(super) const MAX_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_HISTORY_CHANGES: usize = 8192;

type Values = BTreeMap<String, LogicalValue>;
type Key = (String, String); // table, canonical primary key JSON
pub(super) type State = BTreeMap<Key, Values>;

struct Transition {
    key: Key,
    old: Option<Values>,
    new: Option<Values>,
}

async fn read_state(conn: &Connection, snapshot: &SnapshotData) -> Result<State> {
    let mut state = State::new();
    let mut bytes = 0usize;
    for table in &snapshot.header.tables {
        let cols = table
            .columns
            .iter()
            .map(|c| quote_identifier(&c.name))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let sql = format!("SELECT {cols} FROM {}", quote_identifier(&table.name)?);
        let mut rows = conn.query(&sql, ()).await?;
        while let Some(row) = rows.next().await? {
            if state.len() >= MAX_ROWS {
                bail!("bounded cascade oracle target row limit exceeded");
            }
            let mut values = BTreeMap::new();
            for (i, col) in table.columns.iter().enumerate() {
                values.insert(
                    col.name.clone(),
                    logical_from_turso(col, &row.get_value(i)?)?,
                );
            }
            let key = (table.name.clone(), table.pk_json(&values)?);
            bytes = bytes
                .saturating_add(key.0.len())
                .saturating_add(key.1.len())
                .saturating_add(serde_json::to_vec(&values)?.len());
            if bytes > MAX_BYTES {
                bail!("bounded cascade oracle target byte limit exceeded")
            }
            if state.insert(key, values).is_some() {
                bail!("duplicate key in bounded cascade target state")
            }
        }
    }
    Ok(state)
}

fn check_state_limits(state: &State) -> Result<()> {
    if state.len() > MAX_ROWS {
        bail!("bounded cascade state row limit exceeded")
    }
    let mut bytes = 0usize;
    for (key, values) in state {
        bytes = bytes
            .saturating_add(key.0.len())
            .saturating_add(key.1.len())
            .saturating_add(serde_json::to_vec(values)?.len());
        if bytes > MAX_BYTES {
            bail!("bounded cascade state byte limit exceeded")
        }
    }
    Ok(())
}

pub(super) fn base_state(snapshot: &SnapshotData) -> Result<State> {
    let mut state = State::new();
    for table in &snapshot.header.tables {
        let rows = snapshot
            .rows_by_table
            .get(&table.name)
            .context("cascade base rows missing")?;
        for row in rows {
            if state.len() >= MAX_ROWS {
                bail!("bounded cascade base snapshot row limit exceeded")
            }
            let key = (table.name.clone(), table.pk_json(&row.values)?);
            if state.insert(key, row.values.clone()).is_some() {
                bail!("duplicate cascade base snapshot key")
            }
        }
    }
    check_state_limits(&state)?;
    Ok(state)
}

pub(super) fn advance_model(
    snapshot: &SnapshotData,
    state: &mut State,
    raw: &RawChange,
) -> Result<String> {
    let t = parse(snapshot, raw)?;
    logical_step(state, &t)?;
    check_state_limits(state)?;
    Ok(t.key.1)
}

pub(super) async fn verify_state(
    conn: &Connection,
    snapshot: &SnapshotData,
    expected: &State,
) -> Result<()> {
    if &read_state(conn, snapshot).await? != expected {
        bail!("bounded cascade target deviates from complete source checkpoint (missing, extra or changed rows)");
    }
    Ok(())
}

fn parse(snapshot: &SnapshotData, raw: &RawChange) -> Result<Transition> {
    let table = snapshot
        .table(&raw.table)
        .context("cascade capture targets unselected table")?;
    let old = raw
        .old_row
        .as_ref()
        .map(|v| row_from_json_object(table, v))
        .transpose()?;
    let new = raw
        .new_row
        .as_ref()
        .map(|v| row_from_json_object(table, v))
        .transpose()?;
    if !matches!(
        (raw.operation.as_str(), &old, &new),
        ("insert", None, Some(_)) | ("update", Some(_), Some(_)) | ("delete", Some(_), None)
    ) {
        bail!("invalid capture transition shape")
    }
    let key = table.pk_json(
        old.as_ref()
            .or(new.as_ref())
            .context("empty capture transition")?,
    )?;
    if let Some(new) = &new {
        if table.pk_json(new)? != key {
            // PK moves plus FK delete actions need separate native
            // UPDATE/allocator proof rather than synthetic DELETE+INSERT.
            bail!("bounded cascade rehearsal does not support primary-key moves");
        }
    }
    Ok(Transition {
        key: (table.name.clone(), key),
        old,
        new,
    })
}

fn logical_step(state: &mut State, t: &Transition) -> Result<()> {
    if state.get(&t.key) != t.old.as_ref() {
        bail!(
            "staged source before-image differs from target logical state for {}",
            t.key.0
        );
    }
    if let Some(new) = &t.new {
        state.insert(t.key.clone(), new.clone());
    } else {
        state.remove(&t.key);
    }
    Ok(())
}

#[derive(Clone)]
struct Effect {
    old: Values,
    new: Option<Values>,
}
fn diff(expected: &State, actual: &State) -> Result<BTreeMap<Key, Effect>> {
    if actual.keys().any(|key| !expected.contains_key(key)) {
        bail!("unexpected implicit inserted target row");
    }
    let mut effects = BTreeMap::new();
    for (key, old) in expected {
        let new = actual.get(key);
        if new != Some(old) {
            effects.insert(
                key.clone(),
                Effect {
                    old: old.clone(),
                    new: new.cloned(),
                },
            );
        }
    }
    Ok(effects)
}

fn references_parent(
    child: &Values,
    parent: &Values,
    cols: &[String],
    refs: &[String],
) -> Result<bool> {
    if cols.is_empty() || cols.len() != refs.len() {
        bail!("malformed FK columns")
    }
    for (c, p) in cols.iter().zip(refs) {
        let cv = child.get(c).context("child FK column missing")?;
        let pv = parent.get(p).context("parent FK column missing")?;
        if cv == &LogicalValue::Null || cv != pv {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Prove implicit deletes are reachable by native ON DELETE CASCADE
/// from the explicit parent. Prove implicit same-key updates exactly
/// set nullable FK columns referencing deleted parents to NULL.
/// No triggers or ON UPDATE actions are allowed by the frozen manifest.
fn provenance(
    snapshot: &SnapshotData,
    explicit: &Transition,
    effects: &BTreeMap<Key, Effect>,
) -> Result<BTreeMap<Key, BTreeSet<String>>> {
    if explicit.new.is_some() || explicit.old.is_none() {
        bail!("unexpected implicit mutation from non-delete statement")
    }
    let mut deleted =
        BTreeMap::from([(explicit.key.clone(), explicit.old.as_ref().unwrap().clone())]);
    loop {
        let mut added = Vec::new();
        for (key, e) in effects {
            if e.new.is_some() || deleted.contains_key(key) {
                continue;
            }
            let table = snapshot
                .table(&key.0)
                .context("implicit deletion table missing")?;
            'found: for fk in &table.foreign_keys {
                if !fk.on_delete.eq_ignore_ascii_case("CASCADE") {
                    continue;
                }
                for (parent, pvals) in &deleted {
                    if parent.0 == fk.ref_table
                        && references_parent(&e.old, pvals, &fk.columns, &fk.ref_columns)?
                    {
                        added.push((key.clone(), e.old.clone()));
                        break 'found;
                    }
                }
            }
        }
        if added.is_empty() {
            break;
        }
        deleted.extend(added);
    }
    let mut null_columns = BTreeMap::new();
    for (key, e) in effects {
        if e.new.is_none() && !deleted.contains_key(key) {
            bail!("implicit target deletion lacks FK cascade provenance");
        }
        let table = snapshot
            .table(&key.0)
            .context("implicit effect table missing")?;
        let mut allowed = BTreeSet::new();
        for fk in &table.foreign_keys {
            if !fk.on_delete.eq_ignore_ascii_case("SET NULL") {
                continue;
            }
            for (parent, pvals) in &deleted {
                if parent.0 == fk.ref_table
                    && references_parent(&e.old, pvals, &fk.columns, &fk.ref_columns)?
                {
                    for col in &fk.columns {
                        if !table.column(col).is_some_and(|c| c.nullable)
                            || table.primary_key.contains(col)
                        {
                            bail!("unsupported SET NULL of required/key column");
                        }
                        allowed.insert(col.clone());
                    }
                }
            }
        }
        if let Some(after) = &e.new {
            let mut expected = e.old.clone();
            for col in &allowed {
                expected.insert(col.clone(), LogicalValue::Null);
            }
            if allowed.is_empty() || &expected != after {
                bail!("implicit target update differs from FK SET NULL postcondition");
            }
        }
        null_columns.insert(key.clone(), allowed);
    }
    Ok(null_columns)
}

fn allowed_null_transition(old: &Values, new: &Values, allowed: &BTreeSet<String>) -> bool {
    old.len() == new.len()
        && old != new
        && old.iter().all(|(k, v)| {
            new.get(k)
                .is_some_and(|n| n == v || (allowed.contains(k) && n == &LogicalValue::Null))
        })
}

/// Consume the earliest unmatched future source transitions for a
/// single affected key, composing SET NULL updates when multiple FK
/// actions hit that row in a single native statement. A capture event
/// may not be skipped around an intervening unmatched row transition.
fn match_effects(
    from: usize,
    steps: &[Transition],
    effects: &BTreeMap<Key, Effect>,
    allowed: &BTreeMap<Key, BTreeSet<String>>,
    consumed: &mut BTreeMap<usize, Option<Values>>,
) -> Result<usize> {
    let mut count = 0usize;
    for (key, e) in effects {
        let mut image = Some(e.old.clone());
        let mut chain = Vec::new();
        for (i, t) in steps.iter().enumerate().skip(from + 1) {
            if &t.key != key {
                continue;
            }
            if consumed.contains_key(&i) {
                // Multiple overlapping native effects on one key before
                // its capture chain is consumed need separate proof.
                bail!("overlapping already-applied cascade transitions");
            }
            if t.old != image {
                bail!("implicit effect lacks exact captured before-image chain")
            }
            match (&t.old, &t.new) {
                (Some(old), Some(new)) if allowed_null_transition(old, new, &allowed[key]) => {}
                (Some(_), None) if e.new.is_none() => {}
                _ => bail!("captured transition not a valid native FK effect"),
            }
            image = t.new.clone();
            chain.push(i);
            if image == e.new {
                break;
            }
        }
        if chain.is_empty() || image != e.new {
            bail!("implicit target effect missing exact captured post-image chain")
        }
        for i in chain {
            consumed.insert(i, e.new.clone());
            count += 1;
        }
    }
    Ok(count)
}

/// Executes one staged source transaction inside the caller's target
/// transaction. Any failure must roll back both application rows and
/// migration ledger. Returned PKs are in original source event order.
pub(super) async fn apply_staged(
    conn: &Connection,
    snapshot: &SnapshotData,
    changes: &[RawChange],
    expected_initial: &State,
) -> Result<(Vec<String>, usize, State)> {
    if changes.is_empty() || changes.len() > MAX_CHANGES {
        bail!("bounded cascade source change limit exceeded")
    }
    let mut bytes = 0usize;
    let mut steps = Vec::new();
    for raw in changes {
        let t = parse(snapshot, raw)?;
        bytes = bytes
            .saturating_add(t.key.0.len())
            .saturating_add(t.key.1.len())
            .saturating_add(serde_json::to_vec(&t.old)?.len())
            .saturating_add(serde_json::to_vec(&t.new)?.len());
        if bytes > MAX_BYTES {
            bail!("bounded cascade source byte limit exceeded")
        }
        steps.push(t);
    }
    let mut actual = read_state(conn, snapshot).await?;
    if &actual != expected_initial {
        bail!("bounded cascade target deviates from exact source checkpoint before replay");
    }
    let mut final_model = expected_initial.clone();
    for t in &steps {
        logical_step(&mut final_model, t)?;
    }
    if final_model.len() > MAX_ROWS {
        bail!("bounded cascade final row limit exceeded")
    }
    let mut consumed: BTreeMap<usize, Option<Values>> = BTreeMap::new();
    let mut ids = Vec::new();
    let mut dedup = 0usize;
    for (i, (t, raw)) in steps.iter().zip(changes).enumerate() {
        let table = snapshot.table(&t.key.0).context("cascade table missing")?;
        if let Some(endpoint) = consumed.remove(&i) {
            if actual.get(&t.key) != endpoint.as_ref() {
                bail!("already-applied cascade endpoint changed before captured event")
            }
            // Native SQL already performed the exact FK effect; only
            // the source-order migration bookkeeping remains.
            if let Some(values) = &t.new {
                clear_native_tombstone(conn, table, values).await?;
            } else {
                put_tombstone(conn, &table.name, &t.key.1, raw.seq).await?;
            }
            ids.push(t.key.1.clone());
            continue;
        }
        let mut explicit_model = actual.clone();
        logical_step(&mut explicit_model, t)?;
        let pk = apply_change(conn, snapshot, raw, true).await?;
        if pk != t.key.1 {
            bail!("unexpected native replay primary key")
        }
        let after = read_state(conn, snapshot).await?;
        // Explicit row itself must meet exact postconditions; all extra
        // changes must be FK-reachable and captured in the source tx.
        if after.get(&t.key) != t.new.as_ref() {
            bail!("native explicit postcondition differs")
        }
        let effects = diff(&explicit_model, &after)?;
        if !effects.is_empty() {
            let allowed = provenance(snapshot, t, &effects)?;
            dedup += match_effects(i, &steps, &effects, &allowed, &mut consumed)?;
        }
        actual = after;
        ids.push(pk);
    }
    if !consumed.is_empty() || actual != final_model {
        bail!("bounded cascade final row parity failed");
    }
    check_state_limits(&final_model)?;
    Ok((ids, dedup, final_model))
}
