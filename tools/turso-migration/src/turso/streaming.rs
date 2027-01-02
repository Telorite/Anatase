//! Native direct-final import with a private immutable source spool and
//! bounded payload memory. Exact source uniqueness is disk-backed; exact
//! target parity is membership by native PK + total cardinality, not a
//! count-only or digest-of-untrusted-target shortcut.
use super::{
    claim_native_import, fk_violation_count_for_tables, logical_from_turso, meta_get, meta_set,
    native_schema, open_target, row_at_pk, row_params, strict_insert_sql, ImportOptions,
    ImportReport, NativeSchemaManifest, TransactionBehavior, SNAPSHOT_FORMAT,
};
use crate::model::{
    hex_encode, quote_identifier, topological_order, LogicalValue, SnapshotHeader, SnapshotRow,
    SnapshotRowOrder, TableSchema,
};
use anyhow::{bail, Context, Result};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use turso::{Connection, Value};

#[path = "manual_action_pointer.rs"]
mod manual_action_pointer;

const KEY_BATCH: usize = 1024;

pub use super::runtime_domain::NativeImportDomain;

#[derive(Clone, Copy, Default)]
struct Range {
    start: u64,
    count: usize,
}

fn whole_table_batch(table: &TableSchema) -> bool {
    table
        .foreign_keys
        .iter()
        .any(|fk| fk.ref_table == table.name)
}

pub(crate) struct PreparedSource {
    pub(crate) header: SnapshotHeader,
    spool: File,
    ranges: Vec<Range>,
    fast: Vec<bool>,
}

impl PreparedSource {
    pub(crate) async fn prepare(input: &str, manifest: &NativeSchemaManifest) -> Result<Self> {
        // Internal verification/floor calls must enforce the recorded
        // policy's same source domain; user-facing import requires explicit opt-in.
        let domain = manifest.evidence.import_policy.map(|policy| match policy {
            crate::native_schema::NativeImportPolicy::ManualModerationV1 => {
                NativeImportDomain::ManualModerationV1
            }
            crate::native_schema::NativeImportPolicy::UnifiedDataV1 => {
                NativeImportDomain::UnifiedDataV1
            }
            crate::native_schema::NativeImportPolicy::Gemma2GenerationV2 => {
                NativeImportDomain::Gemma2GenerationV2
            }
            crate::native_schema::NativeImportPolicy::UnifiedDataGemma2V2 => {
                NativeImportDomain::UnifiedDataGemma2V2
            }
            crate::native_schema::NativeImportPolicy::AskDeliveryV2 => {
                NativeImportDomain::AskDeliveryV2
            }
            crate::native_schema::NativeImportPolicy::ReportDeliveryV2 => {
                NativeImportDomain::ReportDeliveryV2
            }
            crate::native_schema::NativeImportPolicy::UnifiedCompositeV2 => {
                NativeImportDomain::UnifiedCompositeV2
            }
            crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3 => {
                NativeImportDomain::UnifiedCompositeVoiceV3
            }
            crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1 => {
                NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1
            }
            crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1 => {
                NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
            }
            crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2 => NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
        });
        Self::prepare_domain(input, manifest, domain).await
    }

    pub(crate) async fn prepare_domain(
        input: &str,
        manifest: &NativeSchemaManifest,
        domain: Option<NativeImportDomain>,
    ) -> Result<Self> {
        // Copy caller-controlled input once to a private anonymous spool.
        // Validation and every later read use the same owned file, eliminating
        // mutation between validation, resumed import and final readback.
        let mut original = File::open(input)?;
        let mut spool = tempfile::tempfile()?;
        std::io::copy(&mut original, &mut spool)?;
        spool.rewind()?;
        let (header, expected_count) =
            crate::validate_streamed_snapshot(BufReader::new(&mut spool))?;
        manifest.require_header(&header)?;
        let required_policy = match domain {
            Some(NativeImportDomain::ManualModerationV1) => {
                Some(crate::native_schema::NativeImportPolicy::ManualModerationV1)
            }
            Some(NativeImportDomain::UnifiedDataV1) => {
                Some(crate::native_schema::NativeImportPolicy::UnifiedDataV1)
            }
            Some(NativeImportDomain::Gemma2GenerationV2) => {
                Some(crate::native_schema::NativeImportPolicy::Gemma2GenerationV2)
            }
            Some(NativeImportDomain::UnifiedDataGemma2V2) => {
                Some(crate::native_schema::NativeImportPolicy::UnifiedDataGemma2V2)
            }
            Some(NativeImportDomain::AskDeliveryV2) => {
                Some(crate::native_schema::NativeImportPolicy::AskDeliveryV2)
            }
            Some(NativeImportDomain::ReportDeliveryV2) => {
                Some(crate::native_schema::NativeImportPolicy::ReportDeliveryV2)
            }
            Some(NativeImportDomain::UnifiedCompositeV2) => {
                Some(crate::native_schema::NativeImportPolicy::UnifiedCompositeV2)
            }
            Some(NativeImportDomain::UnifiedCompositeVoiceV3) => {
                Some(crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3)
            }
            Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1) => Some(
                crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1,
            ),
            Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1) => Some(
                crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
            ),
            Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2) => Some(crate::native_schema::NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2),
            _ => None,
        };
        if manifest.evidence.import_policy != required_policy {
            bail!("native import policy and explicit domain must match");
        }
        if let Some(domain) = domain {
            domain.validate_header(&header, manifest)?;
        }
        topological_order(&header.tables)?;
        let positions: BTreeMap<_, _> = header
            .tables
            .iter()
            .enumerate()
            .map(|(i, t)| (t.name.as_str(), i))
            .collect();

        let mut ranges = vec![Range::default(); header.tables.len()];
        let fast: Vec<bool> = header
            .tables
            .iter()
            .map(|t| {
                header.row_order == SnapshotRowOrder::IntegerPkNumericV1
                    && t.has_integer_primary_key()
            })
            .collect();
        let mut reader = BufReader::new(&mut spool);
        reader.rewind()?;
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let mut total = 0usize;
        let mut gemma_clock = super::runtime_domain::Gemma2GenerationEvidence::for_domain(domain);
        loop {
            line.clear();
            let offset = reader.stream_position()?;
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            let row: SnapshotRow = serde_json::from_str(&line)?;
            let i = *positions
                .get(row.table.as_str())
                .context("unknown table in source spool")?;
            let table = &header.tables[i];
            if row.values.len() != table.columns.len()
                || table.primary_key.is_empty()
                || table
                    .primary_key
                    .iter()
                    .any(|k| matches!(row.values.get(k), None | Some(LogicalValue::Null)))
                || table.columns.iter().any(|c| {
                    !c.nullable
                        && matches!(row.values.get(&c.name), None | Some(LogicalValue::Null))
                })
            {
                bail!(
                    "invalid columns or null primary/required key in streamed source table {}",
                    table.name
                );
            }
            row_params(table, &row.values)?;
            if let Some(domain) = domain {
                domain.validate_row(&row, table)?;
            }
            if let Some(clock) = gemma_clock.as_mut() {
                clock.observe(&row)?;
            }
            let range = &mut ranges[i];
            if range.count == 0 {
                range.start = offset;
            }
            range.count = range
                .count
                .checked_add(1)
                .context("stream range count overflow")?;
            total = total
                .checked_add(1)
                .context("stream source count overflow")?;
        }
        if let Some(clock) = gemma_clock {
            clock.finish()?;
        }
        if total != expected_count {
            bail!("source spool count changed after validation");
        }

        // Logical Ask ownership is stronger than its physical FK: the
        // immutable source spool must bind every receipt to the exact
        // non-reclaimable gateway token and retained audit owner. Disk-backed
        // scratch keys bound memory for a large source, BEFORE target claim.
        if matches!(
            domain,
            Some(
                NativeImportDomain::AskDeliveryV2
                    | NativeImportDomain::UnifiedCompositeV2
                    | NativeImportDomain::UnifiedCompositeVoiceV3
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        ) {
            validate_ask_delivery_owners(&header, &ranges, &mut reader).await?;
        }

        // All numeric-mode integer keys were independently checked for
        // strict tuple increase during complete digest validation. They are
        // therefore unique without a second index. Every other table keeps
        // the conservative disk-backed exact canonical-key uniqueness proof.
        if ranges.iter().zip(&fast).any(|(r, f)| r.count > 0 && !*f) {
            let key_dir = tempfile::tempdir()?;
            let key_path = key_dir.path().join("keys.db");
            let mut keys =
                open_target(key_path.to_str().context("non-UTF8 scratch path")?, true).await?;
            keys.conn.execute("CREATE TABLE source_keys (table_no INTEGER NOT NULL, pk TEXT NOT NULL, PRIMARY KEY(table_no, pk))",()).await?;
            for (i, (range, is_fast)) in ranges.iter().zip(&fast).enumerate() {
                if *is_fast || range.count == 0 {
                    continue;
                }
                let table = &header.tables[i];
                reader.seek(SeekFrom::Start(range.start))?;
                let mut remaining = range.count;
                while remaining > 0 {
                    let tx = keys
                        .conn
                        .transaction_with_behavior(TransactionBehavior::Immediate)
                        .await?;
                    let mut insert = tx
                        .prepare("INSERT OR ABORT INTO source_keys(table_no,pk) VALUES (?1,?2)")
                        .await?;
                    let batch = remaining.min(KEY_BATCH);
                    for _ in 0..batch {
                        let row = read_source_row(&mut reader, table)?;
                        let key = table.pk_json(&row.values)?;
                        if insert.execute((i as i64, key.as_str())).await.context(
                            "duplicate or invalid source primary key in streamed snapshot",
                        )? != 1
                        {
                            bail!("source uniqueness insert did not insert exactly one key");
                        }
                    }
                    drop(insert);
                    tx.commit().await?;
                    remaining -= batch;
                }
            }
            drop(keys);
            drop(key_dir);
        }
        drop(reader);
        Ok(Self {
            header,
            spool,
            ranges,
            fast,
        })
    }

    pub(super) fn row_counts(&self) -> BTreeMap<String, usize> {
        self.header
            .tables
            .iter()
            .zip(&self.ranges)
            .map(|(table, range)| (table.name.clone(), range.count))
            .collect()
    }

    /// Reconcile a separately connected read-only fallback against this
    /// already validated exact immutable source spool. Numeric tables stream
    /// in numeric PK order. Mixed keys use exact typed membership and total
    /// cardinality, not collation ordering or digest-only comparison.
    pub(super) async fn verify_fallback_pg_rows_on(
        &self,
        conn: &mut sqlx::postgres::PgConnection,
    ) -> Result<usize> {
        use crate::pg::{
            decode_snapshot_row, fallback_snapshot_select_by_key, snapshot_select_sql,
            validate_actual_source_array_domain,
        };
        use futures_util::TryStreamExt;
        let mut total = 0usize;
        let mut expected = BufReader::new(self.spool.try_clone()?);
        for (i, table) in self.header.tables.iter().enumerate() {
            validate_actual_source_array_domain(conn, table).await?;
            let relation = format!(
                "{}.{}",
                quote_identifier(&table.schema)?,
                quote_identifier(&table.name)?
            );
            let actual: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT count(*)::bigint FROM {relation}"
            )))
            .fetch_one(&mut *conn)
            .await?;
            let count = self.ranges[i].count;
            anyhow::ensure!(
                usize::try_from(actual)? == count,
                "fallback row count differs"
            );
            total = total
                .checked_add(count)
                .context("fallback row count overflow")?;
            if count == 0 {
                continue;
            }
            expected.seek(SeekFrom::Start(self.ranges[i].start))?;
            if self.fast[i] {
                let sql = snapshot_select_sql(table, SnapshotRowOrder::IntegerPkNumericV1)?;
                let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch(&mut *conn);
                for _ in 0..count {
                    let wanted = read_source_row(&mut expected, table)?;
                    let row = rows
                        .try_next()
                        .await?
                        .context("fallback numeric cursor exhausted")?;
                    anyhow::ensure!(
                        decode_snapshot_row(table, &row)? == wanted.values,
                        "fallback numeric row mismatch"
                    );
                }
                anyhow::ensure!(
                    rows.try_next().await?.is_none(),
                    "extra fallback numeric row"
                );
            } else {
                let sql = fallback_snapshot_select_by_key(table)?;
                for _ in 0..count {
                    let wanted = read_source_row(&mut expected, table)?;
                    let mut keys = serde_json::Map::new();
                    for name in &table.primary_key {
                        let value = match wanted.values.get(name) {
                            Some(LogicalValue::Int(v)) => serde_json::json!(v),
                            Some(LogicalValue::Text(v)) => serde_json::json!(v),
                            _ => bail!("unsupported fallback key type"),
                        };
                        keys.insert(name.clone(), value);
                    }
                    // SQL LIMIT 2 keeps the independent cardinality check
                    // bounded even if a damaged relation gave multiple rows.
                    let found = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                        .bind(serde_json::Value::Object(keys))
                        .fetch_all(&mut *conn)
                        .await?;
                    anyhow::ensure!(
                        found.len() == 1 && decode_snapshot_row(table, &found[0])? == wanted.values,
                        "fallback mixed row mismatch"
                    );
                }
            }
        }
        Ok(total)
    }

    fn cursor(&self, batch_size: usize) -> Result<BatchCursor> {
        let order = topological_order(&self.header.tables)?
            .iter()
            .map(|name| {
                self.header
                    .tables
                    .iter()
                    .position(|t| &t.name == name)
                    .context("missing stream table")
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(BatchCursor {
            reader: BufReader::new(self.spool.try_clone()?),
            order,
            ranges: self.ranges.clone(),
            self_ref: self.header.tables.iter().map(whole_table_batch).collect(),
            batch_size,
            next_index: 0,
            table_remaining: 0,
            batch_remaining: 0,
            current: 0,
        })
    }

    fn batch_count(&self, batch_size: usize) -> Result<usize> {
        self.header
            .tables
            .iter()
            .zip(&self.ranges)
            .try_fold(0usize, |sum, (table, range)| {
                let count = if whole_table_batch(table) {
                    usize::from(range.count > 0)
                } else {
                    range.count.div_ceil(batch_size)
                };
                sum.checked_add(count)
                    .context("stream batch count overflow")
            })
    }
}

fn ask_owner_int(row: &SnapshotRow, name: &str) -> Result<i64> {
    match row.values.get(name) {
        Some(LogicalValue::Int(v)) => Ok(*v),
        _ => bail!("Ask owner integer is missing: {name}"),
    }
}
fn ask_owner_text<'a>(row: &'a SnapshotRow, name: &str) -> Result<&'a str> {
    match row.values.get(name) {
        Some(LogicalValue::Text(v)) => Ok(v),
        _ => bail!("Ask owner text is missing: {name}"),
    }
}
async fn validate_ask_delivery_owners(
    header: &SnapshotHeader,
    ranges: &[Range],
    reader: &mut (impl BufRead + Seek),
) -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let path = scratch.path().join("ask-owners.db");
    let mut keys = open_target(
        path.to_str().context("non-UTF8 Ask owner scratch path")?,
        true,
    )
    .await?;
    keys.conn.execute_batch("CREATE TABLE gateway(key TEXT PRIMARY KEY, token TEXT NOT NULL, completed INTEGER NOT NULL); CREATE TABLE runs(id INTEGER PRIMARY KEY, chat INTEGER NOT NULL, command INTEGER NOT NULL, actor INTEGER NOT NULL);").await?;
    let location = |name: &str| -> Result<(&TableSchema, &Range)> {
        let i = header
            .tables
            .iter()
            .position(|t| t.name == name)
            .context("missing Ask owner source dependency")?;
        Ok((&header.tables[i], &ranges[i]))
    };
    for (name, sql) in [
        (
            "ask_gateway_invocations",
            "INSERT OR ABORT INTO gateway(key,token,completed) VALUES(?1,?2,?3)",
        ),
        (
            "ask_runs",
            "INSERT OR ABORT INTO runs(id,chat,command,actor) VALUES(?1,?2,?3,?4)",
        ),
    ] {
        let (table, range) = location(name)?;
        if range.count == 0 {
            continue;
        }
        reader.seek(SeekFrom::Start(range.start))?;
        let mut remaining = range.count;
        while remaining > 0 {
            let tx = keys
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let mut insert = tx.prepare(sql).await?;
            let batch = remaining.min(KEY_BATCH);
            for _ in 0..batch {
                let row = read_source_row(reader, table)?;
                let n = if name == "ask_gateway_invocations" {
                    let key = table.pk_json(&row.values)?;
                    let token = ask_owner_text(&row, "claim_token")?;
                    let completed = match row.values.get("completed_at") {
                        Some(LogicalValue::Null) => 0_i64,
                        Some(LogicalValue::Text(_)) => 1,
                        _ => bail!("invalid Ask gateway completion fence"),
                    };
                    insert.execute((key.as_str(), token, completed)).await?
                } else {
                    insert
                        .execute((
                            ask_owner_int(&row, "id")?,
                            ask_owner_int(&row, "chat_id")?,
                            ask_owner_int(&row, "command_message_id")?,
                            ask_owner_int(&row, "requester_user_id")?,
                        ))
                        .await?
                };
                if n != 1 {
                    bail!("Ask owner scratch insert did not affect exactly one row");
                }
            }
            drop(insert);
            tx.commit().await?;
            remaining -= batch;
        }
    }
    let (table, range) = location("ask_gateway_delivery")?;
    if range.count > 0 {
        reader.seek(SeekFrom::Start(range.start))?;
        for _ in 0..range.count {
            let row = read_source_row(reader, table)?;
            let key = table.pk_json(&row.values)?;
            let token = ask_owner_text(&row, "claim_token")?;
            let mut found = keys
                .conn
                .query(
                    "SELECT 1 FROM gateway WHERE key=?1 AND token=?2 AND completed=1",
                    (key.as_str(), token),
                )
                .await?;
            if found.next().await?.is_none() || found.next().await?.is_some() {
                bail!("Ask delivery source missing exact completed gateway owner");
            }
            drop(found);
            if let Some(LogicalValue::Int(run)) = row.values.get("ask_run_id") {
                let mut owner = keys
                    .conn
                    .query("SELECT chat,command,actor FROM runs WHERE id=?1", (*run,))
                    .await?;
                if let Some(actual)=owner.next().await? {
                    if actual.get::<i64>(0)?!=ask_owner_int(&row,"chat_id")? || actual.get::<i64>(1)?!=ask_owner_int(&row,"message_id")? || actual.get::<i64>(2)?!=ask_owner_int(&row,"requester_user_id")? || owner.next().await?.is_some(){bail!("Ask delivery source retained audit owner mismatch");}
                } else if ["preview_state","rich_state","fallback_state"].iter().any(|name|matches!(row.values.get(*name),Some(LogicalValue::Text(v)) if v=="sending")) {
                    // Terminal historical audit can have been removed per source
                    // retention contract; never invent it or add a physical FK.
                    // A live sending intent with missing owner cannot safely be
                    // reconciled by the staged runtime.
                    bail!("Ask delivery source active intent audit owner missing");
                }
            }
        }
    }
    Ok(())
}

fn read_source_row(reader: &mut impl BufRead, table: &TableSchema) -> Result<SnapshotRow> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        bail!("unexpected EOF in validated source spool");
    }
    let row: SnapshotRow = serde_json::from_str(&line)?;
    if row.table != table.name {
        bail!("source spool table boundary mismatch");
    }
    Ok(row)
}

/// Caller consumes each batch fully before requesting the next. Only one
/// cursor is used at a time (cloned file handles share a seek position).
struct BatchCursor {
    reader: BufReader<File>,
    order: Vec<usize>,
    ranges: Vec<Range>,
    self_ref: Vec<bool>,
    batch_size: usize,
    next_index: usize,
    table_remaining: usize,
    batch_remaining: usize,
    current: usize,
}

impl BatchCursor {
    fn next_batch(&mut self) -> Result<Option<(usize, usize)>> {
        if self.batch_remaining != 0 {
            bail!("incomplete stream batch consumption");
        }
        while self.table_remaining == 0 {
            let Some(&i) = self.order.get(self.next_index) else {
                return Ok(None);
            };
            self.next_index += 1;
            let range = self.ranges[i];
            if range.count == 0 {
                continue;
            }
            self.reader.seek(SeekFrom::Start(range.start))?;
            self.current = i;
            self.table_remaining = range.count;
        }
        let count = if self.self_ref[self.current] {
            self.table_remaining
        } else {
            self.table_remaining.min(self.batch_size)
        };
        self.table_remaining -= count;
        self.batch_remaining = count;
        Ok(Some((self.current, count)))
    }

    fn row(&mut self, table: &TableSchema) -> Result<SnapshotRow> {
        if self.batch_remaining == 0 {
            bail!("stream batch exhausted");
        }
        let row = read_source_row(&mut self.reader, table)?;
        self.batch_remaining -= 1;
        Ok(row)
    }
}

async fn scalar_count(conn: &Connection, sql: &str) -> Result<usize> {
    let mut rows = conn.query(sql, ()).await?;
    let row = rows.next().await?.context("missing scalar count")?;
    let Value::Integer(n) = row.get_value(0)? else {
        bail!("invalid scalar count");
    };
    if rows.next().await?.is_some() {
        bail!("unexpected multiple scalar counts");
    }
    Ok(usize::try_from(n)?)
}

#[derive(Clone, Copy)]
enum Consume {
    Verify,
    Insert,
    Skip,
}

async fn consume_batch(
    conn: &Connection,
    cursor: &mut BatchCursor,
    table: &TableSchema,
    n: usize,
    mode: Consume,
) -> Result<String> {
    // Original v2 batch checksum: table name NUL, then canonical values NUL.
    let mut digest = Sha256::new();
    digest.update(table.name.as_bytes());
    digest.update(b"\0");
    let mut insert = if matches!(mode, Consume::Insert) {
        Some(conn.prepare(strict_insert_sql(table)?).await?)
    } else {
        None
    };
    for _ in 0..n {
        let row = cursor.row(table)?;
        digest.update(serde_json::to_vec(&row.values)?);
        digest.update(b"\0");
        match mode {
            Consume::Verify => {
                if row_at_pk(conn, table, &row.values).await?.as_ref() != Some(&row.values) {
                    bail!(
                        "native target row differs from committed stream prefix for {}",
                        table.name
                    );
                }
            }
            Consume::Insert => {
                if insert
                    .as_mut()
                    .context("missing prepared native insert")?
                    .execute(turso::params_from_iter(row_params(table, &row.values)?))
                    .await?
                    != 1
                {
                    bail!("native insert did not insert exactly one row");
                }
            }
            Consume::Skip => {}
        }
    }
    Ok(hex_encode(&digest.finalize()))
}

/// Exact special case authorized by the digest-bound manual moderation
/// manifest. The existing self-table cursor emits a single complete batch.
/// No FK disabling, no deferral, no graph held in memory: rescan the owned
/// immutable spool for the same range. First insert only the nullable self
/// pointer as NULL, then fill exact pointers after all IDs exist, then prove
/// complete original row parity before returning a checksum to the ledger.
#[derive(Clone, Copy)]
enum NullableSelfPointer {
    ManualAction,
    RuleReward,
}
impl NullableSelfPointer {
    fn layout(self) -> (&'static str, &'static str, &'static str, &'static str) {
        match self {
            Self::ManualAction => (
                "manual_moderation_actions",
                "supersedes_action_id",
                "SELECT COUNT(*) FROM manual_moderation_actions",
                "PRAGMA foreign_key_check(manual_moderation_actions)",
            ),
            Self::RuleReward => (
                "rule_rewards",
                "compensates_id",
                "SELECT COUNT(*) FROM rule_rewards",
                "PRAGMA foreign_key_check(rule_rewards)",
            ),
        }
    }
}
async fn consume_nullable_self_pointer_batch(
    conn: &Connection,
    cursor: &mut BatchCursor,
    table: &TableSchema,
    n: usize,
    pointer: NullableSelfPointer,
) -> Result<String> {
    let (name, column, count_sql, fk_sql) = pointer.layout();
    if table.name != name
        || cursor.batch_remaining != n
        || !cursor.self_ref[cursor.current]
        || cursor.table_remaining != 0
    {
        bail!("manual moderation staging requires whole self-table batch");
    }
    super::require_target_fk(conn).await?;
    let start = cursor.reader.stream_position()?;
    let mut digest = Sha256::new();
    digest.update(table.name.as_bytes());
    digest.update(b"\0");
    let mut insert = conn.prepare(strict_insert_sql(table)?).await?;
    for _ in 0..n {
        let mut row = cursor.row(table)?;
        digest.update(serde_json::to_vec(&row.values)?);
        digest.update(b"\0");
        row.values
            .insert(column.into(), LogicalValue::Null)
            .context("missing manual moderation pointer")?;
        if insert
            .execute(turso::params_from_iter(row_params(table, &row.values)?))
            .await?
            != 1
        {
            bail!("manual moderation stage insert did not insert exactly one row");
        }
    }
    drop(insert);
    let end = cursor.reader.stream_position()?;
    cursor.reader.seek(SeekFrom::Start(start))?;
    let mut fill = match pointer {
        NullableSelfPointer::ManualAction => manual_action_pointer::prepare(conn).await?,
        NullableSelfPointer::RuleReward => {
            conn.prepare(
                "UPDATE rule_rewards SET compensates_id=?1 WHERE id=?2 AND compensates_id IS NULL",
            )
            .await?
        }
    };
    for _ in 0..n {
        let row = read_source_row(&mut cursor.reader, table)?;
        match row.values.get(column) {
            Some(LogicalValue::Null) => {}
            Some(LogicalValue::Int(ptr)) => {
                let Some(LogicalValue::Int(id)) = row.values.get("id") else {
                    bail!("invalid manual moderation id")
                };
                manual_action_pointer::fill(&mut fill, *ptr, *id).await?;
            }
            _ => bail!("invalid manual moderation pointer"),
        }
    }
    drop(fill);
    if cursor.reader.stream_position()? != end {
        bail!("manual moderation staged range changed");
    }
    cursor.reader.seek(SeekFrom::Start(start))?;
    for _ in 0..n {
        let row = read_source_row(&mut cursor.reader, table)?;
        if row_at_pk(conn, table, &row.values).await?.as_ref() != Some(&row.values) {
            bail!("manual moderation staged row differs from immutable source");
        }
    }
    if cursor.reader.stream_position()? != end || scalar_count(conn, count_sql).await? != n {
        bail!("manual moderation staged row cardinality mismatch");
    }
    let mut violations = conn.query(fk_sql, ()).await?;
    if violations.next().await?.is_some() {
        bail!("manual moderation staged FK violation");
    }
    Ok(hex_encode(&digest.finalize()))
}

async fn verify_ordered_prefix(
    conn: &Connection,
    source: &PreparedSource,
    i: usize,
    count: usize,
) -> Result<()> {
    let table = &source.header.tables[i];
    let cols = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let order = table
        .primary_key
        .iter()
        .map(|c| Ok(format!("{} ASC", quote_identifier(c)?)))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let sql = format!(
        "SELECT {cols} FROM {} ORDER BY {order}",
        quote_identifier(&table.name)?
    );
    let mut rows = conn.query(sql, ()).await?;
    let mut input = BufReader::new(source.spool.try_clone()?);
    if count > 0 {
        input.seek(SeekFrom::Start(source.ranges[i].start))?;
    }
    for _ in 0..count {
        let expected = read_source_row(&mut input, table)?;
        let actual = rows
            .next()
            .await?
            .context("missing numeric ordered native target row")?;
        let mut values = BTreeMap::new();
        for (j, col) in table.columns.iter().enumerate() {
            values.insert(
                col.name.clone(),
                logical_from_turso(col, &actual.get_value(j)?)?,
            );
        }
        if values != expected.values {
            bail!(
                "native ordered target row differs from committed stream prefix for {}",
                table.name
            );
        }
    }
    if rows.next().await?.is_some() {
        bail!("extra native ordered target row for {}", table.name);
    }
    Ok(())
}

async fn verify_prefix(
    conn: &Connection,
    source: &PreparedSource,
    batch_size: usize,
) -> Result<usize> {
    let n = scalar_count(conn, "SELECT count(*) FROM _turso_migration_batches").await?;
    let total = source.batch_count(batch_size)?;
    if n > total || (meta_get(conn, "snapshot_import_complete").await?.is_some() && n != total) {
        bail!("native stream ledger count invalid");
    }
    let mut cursor = source.cursor(batch_size)?;
    let mut expected = vec![0usize; source.header.tables.len()];
    for batch_no in 0..n {
        let (i, count) = cursor
            .next_batch()?
            .context("extra native stream ledger batch")?;
        let table = &source.header.tables[i];
        let checksum = consume_batch(
            conn,
            &mut cursor,
            table,
            count,
            if source.fast[i] {
                Consume::Skip
            } else {
                Consume::Verify
            },
        )
        .await?;
        let mut ledger=conn.query("SELECT snapshot_id,table_name,row_count,checksum FROM _turso_migration_batches WHERE batch_no=?1",(i64::try_from(batch_no)?,)).await?;
        let row = ledger
            .next()
            .await?
            .context("missing native stream ledger batch")?;
        if row.get_value(0)? != Value::Text(source.header.snapshot_id.clone())
            || row.get_value(1)? != Value::Text(table.name.clone())
            || row.get_value(2)? != Value::Integer(i64::try_from(count)?)
            || row.get_value(3)? != Value::Text(checksum)
            || ledger.next().await?.is_some()
        {
            bail!("native stream ledger does not match contiguous snapshot prefix");
        }
        expected[i] = expected[i]
            .checked_add(count)
            .context("stream verified count overflow")?;
    }
    drop(cursor);
    // Numeric source tuples were strictly increasing; compare the exact
    // ordered target cursor, including exhaustion. Other tables retain
    // exact PK membership + total cardinality, with disk-proven uniqueness.
    for (i, table) in source.header.tables.iter().enumerate() {
        if source.fast[i] {
            verify_ordered_prefix(conn, source, i, expected[i]).await?;
            continue;
        }
        let sql = format!("SELECT count(*) FROM {}", quote_identifier(&table.name)?);
        if scalar_count(conn, &sql).await? != expected[i] {
            bail!(
                "native target row count differs from committed stream prefix for {}",
                table.name
            );
        }
    }
    Ok(n)
}

/// Verify exact completed direct-final import and its ledger, with no replay
/// artifacts, inside caller's target transaction before allocating new IDs.
pub(crate) async fn verify_native_streamed_direct_final(
    conn: &Connection,
    source: &PreparedSource,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let h = &source.header;
    manifest.require_header(h)?;
    if super::recorded_native_manifest_header(conn, h)
        .await?
        .as_ref()
        != Some(manifest)
    {
        bail!("streamed ID floor requires complete direct-final native snapshot import, no replay");
    }
    verify_direct_final_payload(conn, source).await.map(|_| ())
}

/// The exact direct-final marker checks used by the full payload proof and
/// a subsequent sealed, byte-bound initial transaction. No schema admission.
async fn direct_final_batch_size(conn: &Connection, h: &SnapshotHeader) -> Result<usize> {
    if meta_get(conn, "snapshot_id").await?.as_deref() != Some(h.snapshot_id.as_str())
        || meta_get(conn, "snapshot_rows_sha256").await?.as_deref() != Some(h.rows_sha256.as_str())
        || meta_get(conn, "snapshot_import_complete").await?.as_deref() != Some(SNAPSHOT_FORMAT)
        || meta_get(conn, "snapshot_watermark").await?.as_deref()
            != Some(h.watermark_change_seq.to_string().as_str())
        || meta_get(conn, "last_change_seq").await?.as_deref()
            != Some(h.watermark_change_seq.to_string().as_str())
        || scalar_count(
            conn,
            "SELECT count(*) FROM _turso_migration_applied_changes",
        )
        .await?
            != 0
        || scalar_count(conn, "SELECT count(*) FROM _turso_migration_tombstones").await? != 0
    {
        bail!("streamed ID floor requires complete direct-final native snapshot import, no replay");
    }
    let size = meta_get(conn, "native_batch_size")
        .await?
        .context("missing native batch size")?
        .parse::<usize>()?;
    if size == 0 {
        bail!("native stream final ledger incomplete");
    }
    Ok(size)
}

/// Private in-process witness of the small batch ledger. Construct only after
/// the exact full source/target reconciliation on the same read transaction.
/// Never serialize or reconstruct this from an unverified target.
pub(super) struct VerifiedInitialLedger(InitialLedgerCensus);

#[derive(PartialEq, Eq)]
struct InitialLedgerCensus {
    batch_size: usize,
    metadata: Vec<(String, String)>,
    entries: Vec<(String, i64, String, i64, String)>,
}

// A self-referencing relation is already imported/reconciled as one
// whole-table batch by the canonical cursor, even when it exceeds the
// configured size. All other relations retain the ordinary size bound.
fn initial_batch_count_valid(
    tables: &[TableSchema],
    table_name: &str,
    rows: i64,
    batch_size: usize,
) -> bool {
    let Ok(count) = usize::try_from(rows) else {
        return false;
    };
    count > 0
        && batch_size > 0
        && tables
            .iter()
            .find(|table| table.name == table_name)
            .is_some_and(|table| count <= batch_size || whole_table_batch(table))
}

impl InitialLedgerCensus {
    async fn read(conn: &Connection, h: &SnapshotHeader, expected_batches: usize) -> Result<Self> {
        let batch_size = direct_final_batch_size(conn, h).await?;
        // Exact typed metadata bytes, including the already validated
        // source schema and native manifest. No arbitrary key is accepted
        // by the surrounding existing catalogue verifier.
        let mut meta = conn
            .query(
                "SELECT key,value FROM _turso_migration_meta ORDER BY key",
                (),
            )
            .await?;
        let mut metadata = Vec::new();
        while let Some(row) = meta.next().await? {
            if metadata.len() >= 8 {
                bail!("initial metadata census mismatch");
            }
            metadata.push((row.get::<String>(0)?, row.get::<String>(1)?));
        }
        if metadata.len() != 8 {
            bail!("initial metadata census mismatch");
        }
        let mut rows = conn.query(
            "SELECT snapshot_id,batch_no,table_name,row_count,checksum FROM _turso_migration_batches ORDER BY batch_no",
            (),
        ).await?;
        let mut entries = Vec::new();
        while let Some(row) = rows.next().await? {
            let entry = (
                row.get::<String>(0)?,
                row.get::<i64>(1)?,
                row.get::<String>(2)?,
                row.get::<i64>(3)?,
                row.get::<String>(4)?,
            );
            if entry.0 != h.snapshot_id
                || entry.1 != i64::try_from(entries.len())?
                || !initial_batch_count_valid(&h.tables, &entry.2, entry.3, batch_size)
                || entries.len() >= expected_batches
            {
                bail!("initial batch ledger census mismatch");
            }
            entries.push(entry);
        }
        if entries.len() != expected_batches {
            bail!("initial batch ledger census mismatch");
        }
        Ok(Self {
            batch_size,
            metadata,
            entries,
        })
    }
}

impl VerifiedInitialLedger {
    pub(super) async fn capture_after_full_proof(
        conn: &Connection,
        h: &SnapshotHeader,
        expected_batches: usize,
    ) -> Result<Self> {
        Ok(Self(
            InitialLedgerCensus::read(conn, h, expected_batches).await?,
        ))
    }

    pub(super) async fn verify_on(&self, conn: &Connection, h: &SnapshotHeader) -> Result<()> {
        if InitialLedgerCensus::read(conn, h, self.0.entries.len()).await? != self.0 {
            bail!("initial metadata or batch ledger differs from sealed origin");
        }
        Ok(())
    }
}

/// Data-only census for an untrusted after-image. Unlike
/// VerifiedInitialLedger this type is not an immutable origin receipt or a
/// serving capability. A matching census cannot authenticate an after-image.
#[derive(PartialEq, Eq)]
pub(super) struct UnqualifiedRules79LedgerFacts(InitialLedgerCensus);

pub(super) async fn read_unqualified_rules79_ledger_facts(
    conn: &Connection,
    h: &SnapshotHeader,
    expected_batches: usize,
) -> Result<UnqualifiedRules79LedgerFacts> {
    if h.tables.len() != 79 || expected_batches > 100_000 {
        bail!("after-image ledger bound or profile mismatch");
    }
    let facts = InitialLedgerCensus::read(conn, h, expected_batches).await?;
    // Existing reader accepts only eight metadata rows and the exact batch
    // count. Also bound retained text bytes for this disposable test capture.
    let bytes = facts
        .metadata
        .iter()
        .map(|(k, v)| k.len().checked_add(v.len()))
        .chain(facts.entries.iter().map(|(id, _, name, _, checksum)| {
            id.len()
                .checked_add(name.len())
                .and_then(|n| n.checked_add(checksum.len()))
        }))
        .try_fold(0usize, |n, size| n.checked_add(size?))
        .context("after-image ledger size overflow")?;
    if bytes > 64 * 1024 * 1024 {
        bail!("after-image ledger byte limit");
    }
    Ok(UnqualifiedRules79LedgerFacts(facts))
}

/// Shared ledger and exact row reconciliation. Call only after a distinct
/// exact schema proof; no schema admission or mutable operation lives here.
pub(super) async fn verify_direct_final_payload(
    conn: &Connection,
    source: &PreparedSource,
) -> Result<usize> {
    let h = &source.header;
    let size = direct_final_batch_size(conn, h).await?;
    if verify_prefix(conn, source, size).await? != source.batch_count(size)? {
        bail!("native stream final ledger incomplete");
    }
    if fk_violation_count_for_tables(conn, &h.tables).await? != 0 {
        bail!("native stream final snapshot has FK violations");
    }
    source.batch_count(size)
}

/// Explicit native direct-final path. Uses same v2 metadata/ledger as the
/// existing native importer; can resume its canonical table-ordered files.
/// Externally fence source/target and require all application schema checks.
/// No production writers are enabled by this command.
pub async fn import_native_streamed_snapshot(
    snapshot_path: &str,
    manifest: &NativeSchemaManifest,
    turso_path: &str,
    opts: &ImportOptions,
    target_quiesced: bool,
) -> Result<ImportReport> {
    import_native_streamed_snapshot_domain(
        snapshot_path,
        manifest,
        turso_path,
        opts,
        target_quiesced,
        None,
    )
    .await
}

pub async fn import_native_streamed_snapshot_domain(
    snapshot_path: &str,
    manifest: &NativeSchemaManifest,
    turso_path: &str,
    opts: &ImportOptions,
    target_quiesced: bool,
    domain: Option<NativeImportDomain>,
) -> Result<ImportReport> {
    if !target_quiesced || opts.batch_size == 0 || opts.fail_after_batches == Some(0) {
        bail!("invalid native stream import options or target not quiesced");
    }
    let source = PreparedSource::prepare_domain(snapshot_path, manifest, domain).await?;
    let total = source.batch_count(opts.batch_size)?;
    native_schema::require_existing_file(turso_path)?;
    let mut target = open_target(turso_path, false).await?;
    claim_native_import(&mut target.conn, &source.header, manifest, opts.batch_size).await?;
    let n = verify_prefix(&target.conn, &source, opts.batch_size).await?;
    let mut report = ImportReport {
        snapshot_id: source.header.snapshot_id.clone(),
        batches_seen: total,
        batches_imported: 0,
        batches_skipped: n,
        rows_imported: 0,
    };
    let mut cursor = source.cursor(opts.batch_size)?;
    for batch_no in 0..total {
        let (i, count) = cursor
            .next_batch()?
            .context("missing native stream batch")?;
        let table = &source.header.tables[i];
        if batch_no < n {
            consume_batch(&target.conn, &mut cursor, table, count, Consume::Skip).await?;
            continue;
        }
        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let checksum = if matches!(
            domain,
            Some(
                NativeImportDomain::ManualModerationV1
                    | NativeImportDomain::UnifiedDataV1
                    | NativeImportDomain::UnifiedDataGemma2V2
                    | NativeImportDomain::UnifiedCompositeV2
                    | NativeImportDomain::UnifiedCompositeVoiceV3
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        ) && table.name == "manual_moderation_actions"
            || (matches!(domain, Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1 | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2))
                && table.name == "rule_rewards")
        {
            let pointer = if table.name == "rule_rewards" {
                NullableSelfPointer::RuleReward
            } else {
                NullableSelfPointer::ManualAction
            };
            match consume_nullable_self_pointer_batch(&tx, &mut cursor, table, count, pointer).await
            {
                Ok(checksum) => checksum,
                Err(error) => {
                    if let Err(rollback) = tx.rollback().await {
                        return Err(error.context(format!(
                            "manual moderation staged rollback failed: {rollback}"
                        )));
                    }
                    return Err(error);
                }
            }
        } else {
            consume_batch(&tx, &mut cursor, table, count, Consume::Insert).await?
        };
        tx.execute("INSERT INTO _turso_migration_batches (snapshot_id,batch_no,table_name,row_count,checksum) VALUES (?1,?2,?3,?4,?5)",
            (source.header.snapshot_id.as_str(),i64::try_from(batch_no)?,table.name.as_str(),i64::try_from(count)?,checksum.as_str())).await?;
        tx.commit().await?;
        report.batches_imported += 1;
        report.rows_imported = report
            .rows_imported
            .checked_add(count)
            .context("stream imported count overflow")?;
        if opts.fail_after_batches == Some(report.batches_imported) {
            bail!(
                "injected interruption after {} committed native snapshot batches",
                report.batches_imported
            );
        }
    }
    if cursor.next_batch()?.is_some() {
        bail!("extra native stream batch");
    }
    drop(cursor);
    let tx = target
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    native_schema::validate_current_schema(&tx, manifest).await?;
    if verify_prefix(&tx, &source, opts.batch_size).await? != total {
        bail!("native stream import ledger incomplete");
    }
    if fk_violation_count_for_tables(&tx, &source.header.tables).await? != 0 {
        bail!("native stream import has FK violations");
    }
    meta_set(&tx, "snapshot_import_complete", SNAPSHOT_FORMAT).await?;
    tx.commit().await?;
    Ok(report)
}

#[cfg(test)]
mod initial_batch_tests {
    use super::*;
    use crate::model::ForeignKey;

    #[test]
    fn initial_ledger_respects_canonical_whole_table_self_reference_batches() {
        let table = |name: &str, reference: &str| TableSchema {
            schema: "public".into(),
            name: name.into(),
            columns: vec![],
            primary_key: vec![],
            uniques: vec![],
            foreign_keys: vec![ForeignKey {
                name: "fixture_fk".into(),
                columns: vec!["parent".into()],
                ref_table: reference.into(),
                ref_columns: vec!["id".into()],
                on_delete: "NO ACTION".into(),
                on_update: "NO ACTION".into(),
            }],
        };
        let tables = [table("self_ref", "self_ref"), table("ordinary", "self_ref")];
        assert!(whole_table_batch(&tables[0]));
        assert!(!whole_table_batch(&tables[1]));
        assert!(initial_batch_count_valid(&tables, "self_ref", 5, 2));
        assert!(initial_batch_count_valid(&tables, "ordinary", 2, 2));
        assert!(!initial_batch_count_valid(&tables, "ordinary", 3, 2));
        assert!(!initial_batch_count_valid(&tables, "unknown", 1, 2));
        assert!(!initial_batch_count_valid(&tables, "self_ref", 0, 2));
        assert!(!initial_batch_count_valid(&tables, "self_ref", -1, 2));
        assert!(!initial_batch_count_valid(&tables, "self_ref", 5, 0));
    }
}
