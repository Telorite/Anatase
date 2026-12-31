//! Source sequence sidecar for a *quiesced* final row snapshot.
//!
//! PostgreSQL sequences are nontransactional. Capturing them inside a
//! REPEATABLE READ transaction does not make their allocations MVCC data.
//! We require an externally fenced source (including sequence callers and
//! DDL), bracket a final row re-export with two sequence observations,
//! and reject mismatches. This is source evidence, never target readiness.

use crate::{
    model::{quote_identifier, sha256_hex, SnapshotData, SnapshotHeader},
    pg::{connect_pg, export_snapshot_header},
};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Row};
use std::io::Write;

pub const SEQUENCE_FORMAT: &str = "anatase-pg-sequences-v2";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnedSequence {
    pub table_schema: String,
    pub table_name: String,
    pub column_name: String,
    pub sequence_schema: String,
    pub sequence_name: String,
    pub sequence_oid: i64,
    pub ownership: String,
    pub identity: String,
    pub default_is_owned_nextval: bool,
    pub data_type: String,
    pub start: i64,
    pub minimum: i64,
    pub maximum: i64,
    pub increment: i64,
    pub cache: i64,
    pub cycle: bool,
    /// Last value stored by the sequence; with CACHE > 1 this can be
    /// the reserved high-water bound, not the last value delivered.
    pub last_value: i64,
    pub is_called: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SequenceEvidence {
    pub format: String,
    pub snapshot_id: String,
    pub snapshot_rows_sha256: String,
    pub source_schema: String,
    pub watermark_change_seq: i64,
    pub source_database: String,
    pub source_database_oid: i64,
    pub sequences: Vec<OwnedSequence>,
    /// Always false: this tool cannot recreate a writable target.
    pub writable_target_supported: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SequenceManifest {
    pub evidence: SequenceEvidence,
    pub sha256: String,
}

impl SequenceManifest {
    fn new(evidence: SequenceEvidence) -> Result<Self> {
        let sha256 = sha256_hex(&[&serde_json::to_vec(&evidence)?]);
        Ok(Self { evidence, sha256 })
    }

    pub fn validate(&self) -> Result<()> {
        if self.evidence.format != SEQUENCE_FORMAT
            || self.evidence.writable_target_supported
            || self.sha256 != sha256_hex(&[&serde_json::to_vec(&self.evidence)?])
        {
            bail!("invalid sequence manifest format, checksum, or support claim");
        }
        Ok(())
    }
}

async fn observe(
    pg_url: &str,
    schema: &str,
    tables: &[String],
) -> Result<(String, i64, Vec<OwnedSequence>)> {
    let mut conn = connect_pg(pg_url).await?;
    let mut tx = conn.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let result = observe_on(&mut tx, schema, tables).await?;
    tx.commit().await?;
    Ok(result)
}

/// Reuse the exact existing sequence observation in an already opened
/// caller-owned RR READ ONLY fallback transaction. Sequences themselves
/// are non-MVCC, so callers must compare observations before and after.
pub(crate) async fn observe_on(
    conn: &mut sqlx::postgres::PgConnection,
    schema: &str,
    tables: &[String],
) -> Result<(String, i64, Vec<OwnedSequence>)> {
    let (database, database_oid): (String, i64) = sqlx::query_as(
        "SELECT current_database()::text, oid::bigint FROM pg_database WHERE datname=current_database()",
    )
    .fetch_one(&mut *conn)
    .await?;
    // The automatic (serial/OWNED BY) and internal (identity) ownership
    // dependency is authoritative. A sequence may reside in another
    // schema; do not infer names or use column MAX(id).
    let catalog = sqlx::query(
        "SELECT tn.nspname::text AS table_schema, t.relname::text AS table_name,
                a.attname::text AS column_name, sn.nspname::text AS sequence_schema,
                seq.relname::text AS sequence_name, seq.oid::bigint AS sequence_oid,
                d.deptype::text AS ownership, a.attidentity::text AS identity,
                format_type(s.seqtypid,NULL) AS data_type,
                COALESCE(pg_get_expr(ad.adbin,ad.adrelid)=format('nextval(%L::regclass)',seq.oid::regclass::text),false) AS default_is_owned_nextval,
                s.seqstart, s.seqmin, s.seqmax, s.seqincrement, s.seqcache, s.seqcycle
         FROM pg_class t
         JOIN pg_namespace tn ON tn.oid=t.relnamespace
         JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped
         JOIN pg_depend d ON d.refclassid='pg_class'::regclass
             AND d.refobjid=t.oid AND d.refobjsubid=a.attnum
             AND d.classid='pg_class'::regclass AND d.objsubid=0
             AND d.deptype IN ('a','i')
         JOIN pg_class seq ON seq.oid=d.objid AND seq.relkind='S'
         JOIN pg_namespace sn ON sn.oid=seq.relnamespace
         JOIN pg_sequence s ON s.seqrelid=seq.oid
         LEFT JOIN pg_attrdef ad ON ad.adrelid=t.oid AND ad.adnum=a.attnum
         WHERE tn.nspname=$1 AND t.relname=ANY($2)
         ORDER BY tn.nspname,t.relname,a.attname,sn.nspname,seq.relname",
    )
    .bind(schema)
    .bind(tables.to_vec())
    .fetch_all(&mut *conn)
    .await
    .context("discover source-owned sequence metadata")?;
    let mut sequences = Vec::with_capacity(catalog.len());
    for r in catalog {
        let sequence_schema: String = r.try_get("sequence_schema")?;
        let sequence_name: String = r.try_get("sequence_name")?;
        let sql = format!(
            "SELECT last_value::bigint,is_called FROM {}.{}",
            quote_identifier(&sequence_schema)?,
            quote_identifier(&sequence_name)?
        );
        let (last_value, is_called): (i64, bool) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut *conn)
            .await
            .context("read owned sequence state (SELECT privilege required)")?;
        sequences.push(OwnedSequence {
            table_schema: r.try_get("table_schema")?,
            table_name: r.try_get("table_name")?,
            column_name: r.try_get("column_name")?,
            sequence_schema,
            sequence_name,
            sequence_oid: r.try_get("sequence_oid")?,
            ownership: r.try_get("ownership")?,
            identity: r.try_get("identity")?,
            default_is_owned_nextval: r.try_get("default_is_owned_nextval")?,
            data_type: r.try_get("data_type")?,
            start: r.try_get("seqstart")?,
            minimum: r.try_get("seqmin")?,
            maximum: r.try_get("seqmax")?,
            increment: r.try_get("seqincrement")?,
            cache: r.try_get("seqcache")?,
            cycle: r.try_get("seqcycle")?,
            last_value,
            is_called,
        });
    }
    Ok((database, database_oid, sequences))
}

/// Bind sequence observations to a fresh, exact final row snapshot.
/// `source_quiesced` is an explicit external assertion, not a lock or
/// proof that other sessions cannot call nextval/setval.
pub async fn capture_sequence_manifest(
    pg_url: &str,
    snapshot: &SnapshotData,
    source_quiesced: bool,
) -> Result<SequenceManifest> {
    if !source_quiesced {
        bail!("sequence capture requires externally quiesced source writers, DDL and sequence callers");
    }
    snapshot.validate_payload()?;
    capture_sequence_manifest_header(pg_url, &snapshot.header, source_quiesced).await
}

/// Validate complete canonical v2 file, then bracket a fresh streaming
/// source digest with two sequence observations, without retaining rows.
pub async fn capture_sequence_manifest_streamed(
    pg_url: &str,
    snapshot_path: &str,
    source_quiesced: bool,
) -> Result<SequenceManifest> {
    if !source_quiesced {
        bail!("sequence capture requires externally quiesced source writers, DDL and sequence callers");
    }
    let (header, _) = crate::validate_streamed_snapshot(std::io::BufReader::new(
        std::fs::File::open(snapshot_path)?,
    ))?;
    capture_sequence_manifest_header(pg_url, &header, source_quiesced).await
}

async fn capture_sequence_manifest_header(
    pg_url: &str,
    header: &SnapshotHeader,
    source_quiesced: bool,
) -> Result<SequenceManifest> {
    if !source_quiesced {
        bail!("sequence capture requires externally quiesced source writers, DDL and sequence callers");
    }
    let tables: Vec<String> = header.tables.iter().map(|t| t.name.clone()).collect();
    let before = observe(pg_url, &header.source_schema, &tables).await?;
    let current =
        export_snapshot_header(pg_url, &header.source_schema, &tables, header.row_order).await?;
    let after = observe(pg_url, &header.source_schema, &tables).await?;
    if before != after {
        bail!("source sequence metadata/state changed during final snapshot verification");
    }
    if current.tables != header.tables
        || current.watermark_change_seq != header.watermark_change_seq
        || current.rows_sha256 != header.rows_sha256
    {
        bail!("source row snapshot, schema, or capture watermark changed; export a fresh final snapshot");
    }
    SequenceManifest::new(SequenceEvidence {
        format: SEQUENCE_FORMAT.into(),
        snapshot_id: header.snapshot_id.clone(),
        snapshot_rows_sha256: header.rows_sha256.clone(),
        source_schema: header.source_schema.clone(),
        watermark_change_seq: header.watermark_change_seq,
        source_database: after.0,
        source_database_oid: after.1,
        sequences: after.2,
        writable_target_supported: false,
    })
}

pub async fn audit_sequence_manifest(
    pg_url: &str,
    snapshot: &SnapshotData,
    manifest: &SequenceManifest,
    source_quiesced: bool,
) -> Result<()> {
    manifest.validate()?;
    let actual = capture_sequence_manifest(pg_url, snapshot, source_quiesced).await?;
    if &actual != manifest {
        bail!("source sequence manifest differs from current quiesced source or snapshot");
    }
    Ok(())
}

pub async fn audit_sequence_manifest_streamed(
    pg_url: &str,
    snapshot_path: &str,
    manifest: &SequenceManifest,
    source_quiesced: bool,
) -> Result<()> {
    manifest.validate()?;
    if capture_sequence_manifest_streamed(pg_url, snapshot_path, source_quiesced).await?
        != *manifest
    {
        bail!("source sequence manifest differs from current quiesced source or snapshot");
    }
    Ok(())
}

pub fn write_sequence_manifest(manifest: &SequenceManifest, path: &str) -> Result<()> {
    manifest.validate()?;
    let bytes = serde_json::to_vec_pretty(manifest)?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path).context("create new sequence manifest")?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

pub fn read_sequence_manifest(path: &str) -> Result<SequenceManifest> {
    let manifest: SequenceManifest =
        serde_json::from_slice(&std::fs::read(path)?).context("parse sequence manifest")?;
    manifest.validate()?;
    Ok(manifest)
}
