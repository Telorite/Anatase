//! Offline, bounded bridge from an audited A shadow to a fresh C generation.
//! No application routing or automatic promotion. The caller must stop A's
//! writes and complete A's parity audit before invoking this local probe.

#[path = "gemma_vector.rs"]
mod gemma_vector;

use super::{IndexDoc, TursoSearchReadModel};
use anyhow::{Context, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use std::path::{Path, PathBuf};
use turso::{Builder, Connection, Row};

const ROW_LIMIT: usize = 10_000;

#[derive(Debug)]
pub struct ShadowGeneration {
    pub index_path: PathBuf,
    pub message_count: usize,
    pub snapshot_id: String,
    pub capture_seq: i64,
}

async fn meta(conn: &Connection, key: &str) -> anyhow::Result<String> {
    let mut rows = conn
        .query(
            "SELECT value FROM _turso_migration_meta WHERE key = ?1",
            (key,),
        )
        .await
        .context("read A shadow metadata")?;
    rows.next()
        .await?
        .with_context(|| format!("missing A metadata {key}"))?
        .get::<String>(0)
        .context("invalid A metadata")
}

fn id(value: i64) -> anyhow::Result<i32> {
    let value = i32::try_from(value).context("message ID outside i32")?;
    ensure!(value > 0, "nonpositive message ID");
    Ok(value)
}

fn timestamp(value: &str) -> anyhow::Result<String> {
    let stamp = DateTime::parse_from_rfc3339(&value.replacen(' ', "T", 1))
        .context("invalid imported timestamptz")?;
    // Canonical fixed-width fractions preserve chronological string ordering.
    Ok(stamp
        .with_timezone(&Utc)
        .to_rfc3339_opts(SecondsFormat::Nanos, true))
}

fn bool_fact(row: &Row, column: usize) -> anyhow::Result<bool> {
    match row.get::<i64>(column)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => bail!("invalid imported Boolean fact at field {column}"),
    }
}

fn author(row: &Row) -> anyhow::Result<String> {
    let first = row.get::<Option<String>>(11)?;
    let last = row.get::<Option<String>>(12)?;
    let name = [first.as_deref(), last.as_deref()]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    if !name.trim().is_empty() {
        Ok(name)
    } else {
        row.get::<Option<String>>(13)?
            .filter(|s| !s.trim().is_empty())
            .context("user profile has no supported display identity")
    }
}

fn convert(row: &Row, seq: i64) -> anyhow::Result<IndexDoc> {
    let chat_id = row.get::<i64>(0)?;
    ensure!(chat_id != 0, "zero Telegram chat ID");
    let user_id = row
        .get::<Option<i64>>(2)?
        .context("missing user author fact")?;
    ensure!(user_id > 0, "nonpositive Telegram user ID");
    ensure!(
        row.get::<Option<i64>>(9)?.is_none(),
        "sender_chat is not supported"
    );
    ensure!(
        row.get::<Option<i64>>(10)? == Some(user_id),
        "missing user profile"
    );
    let text = row
        .get::<Option<String>>(3)?
        .context("no text; caption/transcript projection is unsupported")?;
    ensure!(!text.trim().is_empty(), "blank message text is unsupported");
    let dated = |col| -> anyhow::Result<bool> {
        row.get::<Option<String>>(col)?
            .as_deref()
            .map(timestamp)
            .transpose()
            .map(|v| v.is_some())
    };
    Ok(IndexDoc {
        chat_id,
        message_id: id(row.get::<i64>(1)?)?,
        user_id: Some(user_id),
        author_name: author(row)?,
        text,
        created_at: timestamp(&row.get::<String>(4)?)?,
        reply_to_message_id: row.get::<Option<i64>>(5)?.map(id).transpose()?,
        source_seq: seq,
        embedding: Vec::new(),
        deleted: dated(6)?,
        spam_marked: dated(7)?,
        forwarded: bool_fact(row, 8)? | bool_fact(row, 14)?,
    })
}

/// The receipt is returned only after all facts validated and the isolated
/// generation closed. An error drops the unpublished private temp directory.
/// This gate intentionally does not activate or overwrite any previous index.
pub async fn build_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
) -> anyhow::Result<ShadowGeneration> {
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        None,
    )
    .await
}

/// Opt-in projection of ready 512D embeddings for one exact model.
/// Not-ready or missing embeddings remain lexical-only.
pub async fn build_gemma2_shadow_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
    expected_model: &str,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(
        !expected_model.trim().is_empty(),
        "expected Gemma2 model is required"
    );
    build_generation(
        shadow,
        output_parent,
        scope_chat_id,
        audited_snapshot_id,
        audited_capture_seq,
        Some(expected_model),
    )
    .await
}

async fn build_generation(
    shadow: &str,
    output_parent: &Path,
    scope_chat_id: i64,
    audited_snapshot_id: &str,
    audited_capture_seq: i64,
    expected_model: Option<&str>,
) -> anyhow::Result<ShadowGeneration> {
    ensure!(scope_chat_id != 0, "zero scope");
    ensure!(audited_capture_seq >= 0, "negative capture sequence");
    ensure!(!audited_snapshot_id.is_empty(), "empty snapshot identity");
    let source = Builder::new_local(shadow)
        .read_only(true)
        .build()
        .await
        .context("open existing A shadow read-only")?;
    let conn = source.connect()?;
    // A caller must quiesce source writes; additionally keep metadata and
    // both source tables under the same read transaction.
    conn.execute("BEGIN", ()).await?;
    let snapshot_id = meta(&conn, "snapshot_id").await?;
    let capture_seq: i64 = meta(&conn, "last_change_seq").await?.parse()?;
    ensure!(
        snapshot_id == audited_snapshot_id && capture_seq == audited_capture_seq,
        "A shadow differs from the audited snapshot id or capture sequence"
    );
    let (columns, join, filter) = if expected_model.is_some() {
        (
            ", e.status, e.embedding, e.embedding_model",
            "LEFT JOIN telegram_message_embeddings_gemma2 e
               ON e.chat_id=m.chat_id AND e.message_id=m.message_id AND e.status='ready'",
            "WHERE m.chat_id=?2",
        )
    } else {
        ("", "", "")
    };
    let sql = format!(
        "SELECT m.chat_id, m.message_id, m.user_id, m.text, m.created_at,
           m.reply_to_message_id, m.deleted_by_bot_at, m.spam_marked_at, m.is_forwarded,
           m.sender_chat_id, p.telegram_user_id, p.first_name, p.last_name, p.username,
           m.is_automatic_forward {columns}
         FROM telegram_messages m LEFT JOIN telegram_user_profiles p
           ON p.telegram_user_id = m.user_id
         {join} {filter}
         ORDER BY m.chat_id, m.message_id LIMIT ?1"
    );
    let limit = (ROW_LIMIT + 1) as i64;
    let mut rows = if expected_model.is_some() {
        conn.query(&sql, (limit, scope_chat_id)).await
    } else {
        conn.query(&sql, (limit,)).await
    }
    .context("missing expected Telegram message/profile/vector columns")?;
    let mut docs = Vec::new();
    let mut previous_key = None;
    while let Some(row) = rows.next().await? {
        ensure!(
            docs.len() < ROW_LIMIT,
            "offline projection exceeds {ROW_LIMIT} rows"
        );
        let mut doc =
            convert(&row, capture_seq).context("invalid or unsupported Telegram message facts")?;
        if let Some(model) = expected_model
            && row.get::<Option<String>>(15)?.is_some()
        {
            let text = row
                .get::<Option<String>>(16)?
                .context("ready Gemma2 without vector")?;
            let row_model = row
                .get::<Option<String>>(17)?
                .context("ready Gemma2 without model")?;
            doc.embedding = gemma_vector::project_gemma2(&text, &row_model, model)
                .map_err(anyhow::Error::msg)?;
        }
        let key = (doc.chat_id, doc.message_id);
        ensure!(previous_key != Some(key), "duplicate Telegram message key");
        previous_key = Some(key);
        docs.push(doc);
    }
    drop(rows);
    conn.execute("COMMIT", ()).await?;
    let staged = tempfile::Builder::new()
        .prefix("shadow-search-")
        .tempdir_in(output_parent)?;
    let path = staged.path().join("search.db");
    let model = TursoSearchReadModel::open(
        path.to_str().context("non-UTF8 generation path")?,
        scope_chat_id,
    )
    .await?;
    let progress = model.index_batch(&docs, ROW_LIMIT).await?;
    ensure!(
        progress.remaining == 0 && progress.applied == docs.len(),
        "projection incomplete"
    );
    // Generation identity is separate from index_batch's document high-water
    // (e.g. empty generations still have an A capture sequence).
    for (key, value) in [
        ("offline_snapshot_id", snapshot_id.clone()),
        ("offline_capture_seq", capture_seq.to_string()),
    ] {
        model
            .conn
            .execute("INSERT INTO meta(key, value) VALUES(?1, ?2)", (key, value))
            .await?;
    }
    if let Some(embedding_model) = expected_model {
        model
            .conn
            .execute(
                "INSERT INTO meta(key,value) VALUES ('offline_gemma2_model',?1)",
                (embedding_model,),
            )
            .await?;
    }
    drop(model);
    let index_path = staged.keep().join("search.db");
    Ok(ShadowGeneration {
        index_path,
        message_count: docs.len(),
        snapshot_id,
        capture_seq,
    })
}
