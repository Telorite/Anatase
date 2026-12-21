//! Offline per-instance shadow coordination and read-only boot gate.
//! Live writes and query responses remain PostgreSQL-authoritative.

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};
use turso::{Builder, Connection};

pub const SHADOW_MANIFEST_ENV: &str = "ANATASE_TURSO_SHADOW_MANIFEST";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShadowPin {
    pub instance_id: String,
    pub scope_chat_id: i64,
    pub snapshot_id: String,
    pub capture_seq: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub pin: ShadowPin,
    pub audited_file: PathBuf,
    pub output_parent: PathBuf,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadyEntry {
    pub pin: ShadowPin,
    pub index_file: PathBuf,
}

#[cfg(unix)]
fn path_identity(path: &Path) -> anyhow::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let stat = fs::metadata(path)?;
    Ok((stat.dev(), stat.ino()))
}

#[cfg(not(unix))]
fn path_identity(_path: &Path) -> anyhow::Result<(u64, u64)> {
    anyhow::bail!("shadow readiness currently requires Unix file identity")
}

fn validate_pin(pin: &ShadowPin, ids: &mut BTreeSet<String>) -> anyhow::Result<()> {
    ensure!(
        !pin.instance_id.is_empty()
            && pin.instance_id.len() <= 64
            && pin
                .instance_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
        "invalid instance identifier"
    );
    ensure!(
        ids.insert(pin.instance_id.clone()),
        "duplicate instance identifier"
    );
    ensure!(
        pin.scope_chat_id != 0 && pin.capture_seq >= 0,
        "invalid scope or capture sequence"
    );
    ensure!(
        pin.snapshot_id.len() == 64 && pin.snapshot_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid snapshot identifier"
    );
    Ok(())
}

fn file(path: &Path) -> anyhow::Result<PathBuf> {
    ensure!(path.is_absolute(), "shadow paths must be absolute");
    let canonical = path.canonicalize().context("resolve shadow path")?;
    ensure!(canonical.is_file(), "shadow is not a regular file");
    Ok(canonical)
}

fn parent(path: &Path) -> anyhow::Result<PathBuf> {
    ensure!(path.is_absolute(), "shadow paths must be absolute");
    let canonical = path.canonicalize().context("resolve generation parent")?;
    ensure!(canonical.is_dir(), "generation parent is not a directory");
    Ok(canonical)
}

async fn meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query("SELECT value FROM meta WHERE key = ?1", (key,))
        .await
        .context("read generation metadata")?;
    Ok(rows
        .next()
        .await?
        .with_context(|| format!("missing generation metadata {key}"))?
        .get(0)?)
}

async fn bind_generation(entry: &ReadyEntry) -> anyhow::Result<()> {
    let db = Builder::new_local(
        entry
            .index_file
            .to_str()
            .context("non-UTF8 generation path")?,
    )
    .experimental_index_method(true)
    .build()
    .await?;
    let conn = db.connect()?;
    conn.execute(
        "INSERT INTO meta(key, value) VALUES ('offline_instance_id', ?1), ('offline_scope_id', ?2)",
        (
            entry.pin.instance_id.as_str(),
            entry.pin.scope_chat_id.to_string(),
        ),
    )
    .await?;
    Ok(())
}

/// Build isolated unpublished generations from already audited, quiescent A
/// shadows. Does not connect to PG/TG. A failed lane does not publish a ready
/// manifest or overwrite old indexes. Returned paths are all validated.
pub async fn prepare(sources: Vec<Source>) -> anyhow::Result<Vec<ReadyEntry>> {
    ensure!(!sources.is_empty(), "empty source manifest");
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut mapped = Vec::new();
    for source in sources {
        validate_pin(&source.pin, &mut ids)?;
        let audited_file = file(&source.audited_file)?;
        let output_parent = parent(&source.output_parent)?;
        for p in [&audited_file, &output_parent] {
            ensure!(paths.insert(path_identity(p)?), "duplicate shadow path");
        }
        mapped.push((source.pin, audited_file, output_parent));
    }
    let mut ready = Vec::new();
    for (pin, audited_file, output_parent) in mapped {
        let generation = super::projection::build_shadow_generation(
            audited_file.to_str().context("non-UTF8 source path")?,
            &output_parent,
            pin.scope_chat_id,
            &pin.snapshot_id,
            pin.capture_seq,
        )
        .await
        .with_context(|| format!("build generation for {}", pin.instance_id))?;
        let entry = ReadyEntry {
            pin,
            index_file: generation.index_path,
        };
        bind_generation(&entry).await?;
        probe(&entry).await?;
        ready.push(entry);
    }
    Ok(ready)
}

fn load_for(path: &Path, instance: &str, chat_id: i64) -> anyhow::Result<ReadyEntry> {
    use std::io::Read;
    const MAX_MANIFEST_BYTES: u64 = 256 * 1024;
    let mut bytes = Vec::new();
    fs::File::open(file(path)?)?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_BYTES,
        "ready manifest exceeds size limit"
    );
    let manifest: Vec<ReadyEntry> =
        serde_json::from_slice(&bytes).context("decode ready manifest")?;
    let mut selected = None;
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut declared_paths = BTreeSet::new();
    for mut entry in manifest {
        ensure!(
            declared_paths.insert(entry.index_file.clone()),
            "duplicate declared generation path"
        );
        validate_pin(&entry.pin, &mut ids)?;
        // Validate every path's identity, but only require non-selected
        // files while they exist. A failed sibling cannot stop this bot
        // from starting its own valid generation.
        match file(&entry.index_file) {
            Ok(valid) => {
                ensure!(
                    paths.insert(path_identity(&valid)?),
                    "duplicate generation path"
                );
                entry.index_file = valid;
            }
            Err(err) if entry.pin.instance_id == instance || entry.index_file.exists() => {
                return Err(err);
            }
            Err(_) => ensure!(
                entry.index_file.is_absolute(),
                "generation paths must be absolute"
            ),
        }
        if entry.pin.instance_id == instance {
            ensure!(
                entry.pin.scope_chat_id == chat_id,
                "ready generation scope mismatch"
            );
            selected = Some(entry);
        }
    }
    selected.context("current instance absent from ready manifest")
}

/// Exercise the same pinned Turso FTS functionality on a read-only
/// connection, without exposing message contents or attaching a writer.
pub async fn probe(entry: &ReadyEntry) -> anyhow::Result<()> {
    let path = file(&entry.index_file)?;
    let db = Builder::new_local(path.to_str().context("non-UTF8 generation path")?)
        .experimental_index_method(true)
        .read_only(true)
        .build()
        .await
        .context("open pinned generation read-only")?;
    let conn = db.connect()?;
    ensure!(
        meta(&conn, "offline_snapshot_id").await? == entry.pin.snapshot_id
            && meta(&conn, "offline_capture_seq").await?.parse::<i64>()? == entry.pin.capture_seq
            && meta(&conn, "offline_instance_id").await? == entry.pin.instance_id
            && meta(&conn, "offline_scope_id").await?.parse::<i64>()? == entry.pin.scope_chat_id,
        "generation metadata does not match instance/scope/snapshot/capture pin"
    );
    // EXPLAIN isn't enough: read an actual native query plan against the
    // persisted index even if no document happens to match the sentinel.
    let mut rows = conn
        .query(
            "SELECT logical_key FROM docs WHERE fts_match(folded_text, ?1)
           AND chat_id = ?2 AND deleted = 0 LIMIT 1",
            ("anataseshadowreadiness", entry.pin.scope_chat_id),
        )
        .await
        .context("open native shadow lexical query")?;
    let _ = rows
        .next()
        .await
        .context("probe native shadow lexical query")?;
    Ok(())
}

pub async fn probe_manifest(path: &Path, instance: &str, chat_id: i64) -> anyhow::Result<i64> {
    let entry = load_for(path, instance, chat_id)?;
    probe(&entry).await?;
    Ok(entry.pin.capture_seq)
}
