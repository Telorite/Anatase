//! Staged native URL evidence projection. Incoming/confirmed archive
//! revisions and evidence writes use one native transaction. QR workers,
//! shadow refresh and vector jobs are deliberately not selected here.
use super::*;
use crate::db::{turso_native::norm_ddl, turso_time::canonical_timestamp};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use turso::{Connection, Value, params_from_iter};

pub const NATIVE_URL_EVIDENCE_DDL: &str = "CREATE TABLE telegram_message_url_evidence (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, parser_version INTEGER NOT NULL,
    item_index INTEGER NOT NULL, kind TEXT NOT NULL CHECK (kind IN ('url','mention','user_id','hashtag','cashtag','bot_command')),
    source TEXT NOT NULL CHECK (source IN ('visible_text','telegram_entity','rich_message','qr')),
    target_sha256 TEXT NOT NULL, host TEXT, display_hint TEXT NOT NULL,
    privacy_sensitive INTEGER NOT NULL CHECK (privacy_sensitive IN (0,1)), created_at TEXT NOT NULL,
    qr_relation TEXT CHECK (qr_relation IS NULL OR qr_relation IN ('affiliated','external','unresolved')),
    CHECK (qr_relation IS NULL OR (source='qr' AND kind='url')),
    PRIMARY KEY (chat_id,message_id,parser_version,source,item_index),
    FOREIGN KEY (chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)";
pub const NATIVE_URL_EVIDENCE_RUNS_DDL: &str = "CREATE TABLE telegram_message_url_evidence_runs (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, parser_version INTEGER NOT NULL,
    source_fingerprint TEXT NOT NULL, target_count INTEGER NOT NULL CHECK (target_count BETWEEN 0 AND 128),
    processed_at TEXT NOT NULL, PRIMARY KEY (chat_id,message_id,parser_version),
    FOREIGN KEY (chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)";

/// No archive revision may acquire a writer while an installed derived
/// domain would be left stale. Apply the same guard at selector and direct
/// repository boundaries, including while a handle is already open.
pub(crate) async fn reject_unported_archive_dependencies(conn: &Connection) -> anyhow::Result<()> {
    validate_archive_dependency_mode(conn, false).await
}

/// The explicitly staged QR/Gemma2 revision repository owns only those
/// two tables. Legacy vectors/sticker/URL-shadow remain outside its scope.
pub(crate) async fn validate_archive_dependency_mode(
    conn: &Connection,
    qr_gemma2: bool,
) -> anyhow::Result<()> {
    validate_archive_worker_mode(conn, qr_gemma2, false, false).await
}

/// A separate staged QR-worker mode owns the durable shadow refresh enqueue,
/// not the observation/refresh worker or unrelated derived projections.
pub(crate) async fn validate_archive_worker_mode(
    conn: &Connection,
    qr_gemma2: bool,
    shadow_queue: bool,
    gemma_generation: bool,
) -> anyhow::Result<()> {
    validate_archive_worker_mode_inner(conn, qr_gemma2, shadow_queue, gemma_generation, false).await
}

/// The sealed synthetic observation materializer is the only caller that
/// can request this additional exact table. Existing ordinary/full mode
/// always refuses it; no runtime selector can name this test-only function.
#[cfg(test)]
pub(crate) async fn validate_archive_shadow_observation_fixture_mode(
    conn: &Connection,
) -> anyhow::Result<()> {
    validate_archive_worker_mode_inner(conn, true, true, false, true).await
}

async fn validate_archive_worker_mode_inner(
    conn: &Connection,
    qr_gemma2: bool,
    shadow_queue: bool,
    gemma_generation: bool,
    shadow_observation_fixture: bool,
) -> anyhow::Result<()> {
    let mut rows = conn.query("SELECT name FROM sqlite_schema WHERE name IN (
        'telegram_qr_scan_jobs','telegram_message_embeddings',
        'telegram_message_embeddings_gemma','telegram_message_embeddings_gemma2',
        'sticker_message_embeddings','telegram_url_shadow_observations',
        'telegram_url_shadow_refresh_jobs','telegram_gemma2_claim_clock') AND (?1=0 OR name NOT IN ('telegram_qr_scan_jobs','telegram_message_embeddings_gemma2')) AND (?2=0 OR name<>'telegram_url_shadow_refresh_jobs') AND (?3=0 OR name<>'telegram_gemma2_claim_clock') AND (?4=0 OR name<>'telegram_url_shadow_observations') LIMIT 1",(i64::from(qr_gemma2),i64::from(shadow_queue),i64::from(gemma_generation),i64::from(shadow_observation_fixture))).await?;
    ensure!(
        rows.next().await?.is_none(),
        "native archive stage cannot select file with unported derived projection tables"
    );
    Ok(())
}

/// Must be either entirely absent (legacy archive-only stage) or an exact
/// pair of prepared writable tables. Never create missing projection DDL.
pub(crate) async fn validate_optional(conn: &Connection) -> anyhow::Result<bool> {
    let mut present = 0;
    for (name, ddl) in [
        ("telegram_message_url_evidence", NATIVE_URL_EVIDENCE_DDL),
        (
            "telegram_message_url_evidence_runs",
            NATIVE_URL_EVIDENCE_RUNS_DDL,
        ),
    ] {
        let mut rows = conn
            .query("SELECT type,sql FROM sqlite_schema WHERE name=?", (name,))
            .await?;
        if let Some(row) = rows.next().await? {
            ensure!(
                row.get::<String>(0)? == "table"
                    && norm_ddl(&row.get::<String>(1)?) == norm_ddl(ddl),
                "invalid native URL evidence DDL"
            );
            ensure!(
                rows.next().await?.is_none(),
                "duplicate URL evidence relation"
            );
            present += 1;
            let mut triggers = conn
                .query(
                    "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=? LIMIT 1",
                    (name,),
                )
                .await?;
            ensure!(
                triggers.next().await?.is_none(),
                "unexpected native URL evidence trigger"
            );
        }
    }
    ensure!(
        present == 0 || present == 2,
        "incomplete native URL evidence schema"
    );
    Ok(present == 2)
}

pub(crate) async fn validate_foreign_keys(conn: &Connection) -> anyhow::Result<()> {
    for query in [
        "PRAGMA foreign_key_check(telegram_message_url_evidence)",
        "PRAGMA foreign_key_check(telegram_message_url_evidence_runs)",
    ] {
        let mut violations = conn.query(query, ()).await?;
        ensure!(
            violations.next().await?.is_none(),
            "orphaned native URL evidence row"
        );
    }
    Ok(())
}

/// Shared parser produces no raw URL target or invite token in evidence rows.
/// None preserves same-media QR evidence at current parser revision; an
/// explicit empty slice clears it, matching PostgreSQL revision behavior.
pub(crate) async fn materialize(
    conn: &Connection,
    message: &Message,
    qr_urls: Option<&[QrUrlEvidence]>,
    now: DateTime<Utc>,
) -> anyhow::Result<usize> {
    let rows = store::project_rows(message, qr_urls)?;
    let (chat, id, version) = (
        message.chat.id.0,
        i64::from(message.id.0),
        i64::from(URL_EVIDENCE_PARSER_VERSION),
    );
    let deletion = if qr_urls.is_none() {
        "DELETE FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=?2 AND parser_version<=?3 AND (parser_version<?3 OR source<>'qr')"
    } else {
        "DELETE FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=?2 AND parser_version<=?3"
    };
    conn.execute(deletion, (chat, id, version)).await?;
    let timestamp = canonical_timestamp(now);
    for row in rows {
        conn.execute("INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            params_from_iter(vec![Value::Integer(chat),Value::Integer(id),Value::Integer(version),Value::Integer(i64::from(row.index)),Value::Text(row.kind.to_owned()),Value::Text(row.source.to_owned()),Value::Text(row.target_sha256),row.host.map_or(Value::Null,Value::Text),Value::Text(row.display_hint),Value::Integer(i64::from(row.privacy_sensitive)),row.qr_relation.map_or(Value::Null,|v|Value::Text(v.to_owned())),Value::Text(timestamp.clone())])).await?;
    }
    let mut qr=conn.query("SELECT target_sha256 FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=? AND parser_version=? AND source='qr' ORDER BY item_index",(chat,id,version)).await?;
    let mut hashes = Vec::new();
    while let Some(row) = qr.next().await? {
        hashes.push(row.get::<String>(0)?);
    }
    drop(qr);
    let fingerprint = source_fingerprint(message, &hashes)?;
    let mut counts=conn.query("SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=? AND parser_version=?",(chat,id,version)).await?;
    let count = counts
        .next()
        .await?
        .context("missing URL evidence count")?
        .get::<i64>(0)?;
    ensure!(
        (0..=128).contains(&count) && counts.next().await?.is_none(),
        "invalid native URL evidence count"
    );
    drop(counts);
    conn.execute("INSERT INTO telegram_message_url_evidence_runs(chat_id,message_id,parser_version,source_fingerprint,target_count,processed_at) VALUES (?,?,?,?,?,?) ON CONFLICT(chat_id,message_id,parser_version) DO UPDATE SET source_fingerprint=excluded.source_fingerprint,target_count=excluded.target_count,processed_at=excluded.processed_at",(chat,id,version,fingerprint,count,timestamp)).await?;
    Ok(usize::try_from(count)?)
}

/// The exact replay path may not change projection history, but an archive
/// fence cannot certify a link while its current evidence run is missing or
/// diverges. Compare actual projected fields, not just row counts.
pub(crate) async fn validate_confirmed_projection(
    conn: &Connection,
    message: &Message,
    require_revision_run: bool,
) -> anyhow::Result<()> {
    let desired = store::project_rows(message, None)?;
    let (chat, id, version) = (
        message.chat.id.0,
        i64::from(message.id.0),
        i64::from(URL_EVIDENCE_PARSER_VERSION),
    );
    let mut cur=conn.query("SELECT item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=? AND parser_version=? AND source<>'qr'",(chat,id,version)).await?;
    let mut actual = 0;
    while let Some(row) = cur.next().await? {
        let source = row.get::<String>(2)?;
        let index = row.get::<i64>(0)?;
        let matched = desired
            .iter()
            .find(|r| r.source == source && i64::from(r.index) == index)
            .context("unexpected native confirmed URL evidence row")?;
        ensure!(
            row.get::<String>(1)? == matched.kind
                && row.get::<String>(3)? == matched.target_sha256
                && row.get_value(4)? == matched.host.clone().map_or(Value::Null, Value::Text)
                && row.get::<String>(5)? == matched.display_hint
                && row.get::<i64>(6)? == i64::from(matched.privacy_sensitive)
                && matches!(row.get_value(7)?, Value::Null),
            "native confirmed URL evidence diverged"
        );
        actual += 1;
    }
    drop(cur);
    ensure!(
        actual == desired.len(),
        "native confirmed URL evidence incomplete"
    );
    let mut qr=conn.query("SELECT target_sha256 FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=? AND parser_version=? AND source='qr' ORDER BY item_index",(chat,id,version)).await?;
    let mut hashes = Vec::new();
    while let Some(row) = qr.next().await? {
        hashes.push(row.get::<String>(0)?);
    }
    drop(qr);
    let mut runs=conn.query("SELECT source_fingerprint,target_count FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=? AND parser_version=?",(chat,id,version)).await?;
    let Some(row) = runs.next().await? else {
        ensure!(
            !require_revision_run && desired.is_empty() && hashes.is_empty(),
            "native confirmed URL evidence run missing"
        );
        return Ok(());
    };
    ensure!(
        row.get::<String>(0)? == source_fingerprint(message, &hashes)?
            && row.get::<i64>(1)? == i64::try_from(actual + hashes.len())?
            && runs.next().await?.is_none(),
        "native confirmed URL evidence fingerprint diverged"
    );
    Ok(())
}
