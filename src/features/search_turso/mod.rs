//! Turso-backed search read-model (stream C).
//!
//! Boundary: this module owns indexing + lexical/vector
//! read over a local Turso database file. Capture, runtime
//! storage and the write path are unchanged (other
//! streams); indexing consumes already-captured
//! `IndexDoc` values through `index_batch`. The existing
//! PostgreSQL read path (`chat_read_api::ChatReadApi`)
//! is untouched — this model mirrors its
//! `search_messages` entry point over the same request /
//! page types so the MCP layer can swap backends.
//!
//! MCP wiring note: `handle_mcp_search` below is the tool
//! handler. Registering it in `src/mcp/server.rs` (one
//! `#[tool]` method + one field) is left to the integrator
//! to avoid editing shared MCP files from this stream;
//! the handler itself is fully tested here.

use anyhow::{Context, bail};
use turso::{Builder, Connection, Value, params_from_iter};

use crate::features::chat_read_api::types::{
    ChatMediaFlags, ChatMessage, MessageMatch, MessageSearchPage, MessageSearchRequest, MessageSort,
};

/// One document to index. `source_seq` is the caller's
/// monotonic capture sequence for this logical document;
/// stale writes (lower seq than stored) are ignored.
#[derive(Clone, Debug)]
pub struct IndexDoc {
    pub chat_id: i64,
    pub message_id: i32,
    pub user_id: Option<i64>,
    pub author_name: String,
    pub text: String,
    pub created_at: String,
    pub reply_to_message_id: Option<i32>,
    pub source_seq: i64,
    pub embedding: Vec<f32>,
    pub deleted: bool,
}

impl IndexDoc {
    pub fn logical_key(&self) -> String {
        format!("{}:{}", self.chat_id, self.message_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LexicalMode {
    Fts5,
    FallbackScan,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndexProgress {
    pub applied: usize,
    pub remaining: usize,
    pub watermark: i64,
}

/// Fold text for token comparisons: lowercase + ё→е.
/// (FTS5 unicode61 remove_diacritics does the same at
/// index time when available; the fallback path and the
/// literal filter use this Rust-side fold.)
pub fn fold_text(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            'Ё' | 'ё' => 'е',
            other => other,
        })
        .collect::<String>()
        .to_lowercase()
}

fn tokens_of(text: &str) -> Vec<String> {
    fold_text(text)
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
        .collect()
}

fn embedding_blob(embedding: &[f32]) -> Vec<u8> {
    embedding.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn embedding_from_blob(blob: &[u8]) -> Vec<f32> {
    blob.as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect()
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || b.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let mut dot = 0f32;
    let mut na = 0f32;
    let mut nb = 0f32;
    for (x, y) in a.iter().zip(b) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na.sqrt() * nb.sqrt())
    }
}

/// Reciprocal-rank fusion of two ranked lists.
/// Scores are RRF sums `1/(k+rank)` (rank is 1-based);
/// ties break by logical key ascending so output order
/// is fully deterministic regardless of input order.
pub fn fuse_rrf(lexical: &[(String, f64)], vector: &[(String, f64)], k: u32) -> Vec<(String, f64)> {
    use std::collections::BTreeMap;
    let mut scores: BTreeMap<String, f64> = BTreeMap::new();
    for (rank, (id, _)) in lexical.iter().enumerate() {
        *scores.entry(id.clone()).or_insert(0.0) += 1.0 / (f64::from(k) + (rank as f64) + 1.0);
    }
    for (rank, (id, _)) in vector.iter().enumerate() {
        *scores.entry(id.clone()).or_insert(0.0) += 1.0 / (f64::from(k) + (rank as f64) + 1.0);
    }
    let mut fused: Vec<(String, f64)> = scores.into_iter().collect();
    fused.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.0.cmp(&b.0))
    });
    fused
}

pub struct TursoSearchReadModel {
    conn: Connection,
    scope_chat_id: i64,
    pub lexical_mode: LexicalMode,
}

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS docs(
        logical_key TEXT PRIMARY KEY,
        chat_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        user_id INTEGER,
        author_name TEXT NOT NULL,
        text TEXT NOT NULL,
        folded_text TEXT NOT NULL,
        created_at TEXT NOT NULL,
        reply_to INTEGER,
        source_seq INTEGER NOT NULL,
        embedding BLOB,
        deleted INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE INDEX IF NOT EXISTS docs_chat_idx ON docs(chat_id, deleted)",
    "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
];

const FTS_SCHEMA: &str = "CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(logical_key UNINDEXED, text, tokenize='unicode61 remove_diacritics 2')";

impl TursoSearchReadModel {
    /// Open (creating if needed) the local Turso file and
    /// scope this model to one discussion chat.
    pub async fn open(path: &str, scope_chat_id: i64) -> anyhow::Result<Self> {
        let db = Builder::new_local(path)
            .build()
            .await
            .context("turso open failed")?;
        let conn = db.connect().context("turso connect failed")?;
        for stmt in SCHEMA {
            conn.execute(stmt, ())
                .await
                .context("turso schema failed")?;
        }
        // FTS5 support depends on the engine build; fall back
        // to a Rust-side token scan when it is unavailable
        // instead of failing the whole read-model.
        if scope_chat_id == 0 {
            bail!("scope_chat_id must be non-zero");
        }
        let lexical_mode = match conn.execute(FTS_SCHEMA, ()).await {
            Ok(_) => LexicalMode::Fts5,
            Err(err) => {
                // Explicit, observable fallback: callers can read
                // `lexical_mode`; MCP/page consumers cannot (the
                // shared page DTO has no mode field) — documented
                // boundary, warned here at open time.
                tracing::warn!(error = %err, "turso FTS5 unavailable; lexical fallback scan in use");
                LexicalMode::FallbackScan
            }
        };
        Ok(Self {
            conn,
            scope_chat_id,
            lexical_mode,
        })
    }

    async fn watermark(&self) -> anyhow::Result<i64> {
        let mut rows = self
            .conn
            .query(
                "SELECT value FROM meta WHERE key='source_seq_watermark'",
                (),
            )
            .await
            .context("turso watermark read failed")?;
        match rows.next().await.context("turso watermark row failed")? {
            Some(row) => match row.get_value(0) {
                Ok(Value::Text(v)) => Ok(v.parse().unwrap_or(0)),
                Ok(_) => Ok(0),
                Err(e) => Err(e).context("turso watermark value failed"),
            },
            None => Ok(0),
        }
    }

    /// Index at most `max_batch` documents (backpressure:
    /// callers loop on `remaining`). Idempotent per
    /// logical key + source_seq; tombstones remove the
    /// document from lexical and vector results.
    pub async fn index_batch(
        &self,
        docs: &[IndexDoc],
        max_batch: usize,
    ) -> anyhow::Result<IndexProgress> {
        if max_batch == 0 {
            bail!("max_batch must be positive");
        }
        let take = max_batch.min(docs.len());
        let mut watermark = self.watermark().await?;
        for doc in &docs[..take] {
            let key = doc.logical_key();
            let blob = embedding_blob(&doc.embedding);
            let deleted = i64::from(doc.deleted);
            let affected = self
                .conn
                .execute(
                    "INSERT INTO docs(logical_key, chat_id, message_id, user_id, author_name, text, \
                     folded_text, created_at, reply_to, source_seq, embedding, deleted) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) \
                     ON CONFLICT(logical_key) DO UPDATE SET \
                     user_id=excluded.user_id, author_name=excluded.author_name, text=excluded.text, \
                     folded_text=excluded.folded_text, created_at=excluded.created_at, \
                     reply_to=excluded.reply_to, source_seq=excluded.source_seq, \
                     embedding=excluded.embedding, deleted=excluded.deleted \
                     WHERE excluded.source_seq >= docs.source_seq",
                    params_from_iter(vec![
                        Value::Text(key.clone()),
                        Value::Integer(doc.chat_id),
                        Value::Integer(i64::from(doc.message_id)),
                        doc.user_id.map_or(Value::Null, Value::Integer),
                        Value::Text(doc.author_name.clone()),
                        Value::Text(doc.text.clone()),
                        Value::Text(fold_text(&doc.text)),
                        Value::Text(doc.created_at.clone()),
                        doc.reply_to_message_id.map_or(Value::Null, |v| Value::Integer(i64::from(v))),
                        Value::Integer(doc.source_seq),
                        Value::Blob(blob.clone()),
                        Value::Integer(deleted),
                    ]),
                )
                .await
                .context("turso upsert failed")?;
            // Seq-guarded upsert: affected==0 means a stale write
            // was ignored; the FTS index must stay in sync with
            // the guarded docs row, so only sync when applied.
            if self.lexical_mode == LexicalMode::Fts5 && affected > 0 {
                self.conn
                    .execute(
                        "DELETE FROM docs_fts WHERE logical_key = ?1",
                        params_from_iter(vec![Value::Text(key.clone())]),
                    )
                    .await
                    .context("turso fts delete failed")?;
                if !doc.deleted {
                    self.conn
                        .execute(
                            "INSERT INTO docs_fts(logical_key, text) VALUES (?1, ?2)",
                            params_from_iter(vec![
                                Value::Text(key.clone()),
                                Value::Text(doc.text.clone()),
                            ]),
                        )
                        .await
                        .context("turso fts insert failed")?;
                }
            }
            watermark = watermark.max(doc.source_seq);
        }
        self.conn
            .execute(
                "INSERT INTO meta(key, value) VALUES('source_seq_watermark', ?1) \
                 ON CONFLICT(key) DO UPDATE SET value = \
                 CAST(max(CAST(meta.value AS INTEGER), CAST(excluded.value AS INTEGER)) AS TEXT)",
                params_from_iter(vec![Value::Text(watermark.to_string())]),
            )
            .await
            .context("turso watermark failed")?;
        Ok(IndexProgress {
            applied: take,
            remaining: docs.len() - take,
            watermark,
        })
    }

    async fn lexical_ranked(
        &self,
        query: &str,
        tokens: &[String],
        match_mode: &MessageMatch,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        let mut out: Vec<(String, f64)> = Vec::new();
        match self.lexical_mode {
            LexicalMode::Fts5 => {
                let joiner = if *match_mode == MessageMatch::FullText {
                    " AND "
                } else {
                    " OR "
                };
                let expr = tokens
                    .iter()
                    .map(|t| format!("\"{t}\""))
                    .collect::<Vec<_>>()
                    .join(joiner);
                let mut rows = self
                    .conn
                    .query(
                        "SELECT f.logical_key, bm25(docs_fts) FROM docs_fts f \
                         JOIN docs d ON d.logical_key = f.logical_key \
                         WHERE docs_fts MATCH ?1 AND d.chat_id = ?2 AND d.deleted = 0 \
                         ORDER BY bm25(docs_fts) ASC, f.logical_key ASC LIMIT 1000",
                        params_from_iter(vec![
                            Value::Text(expr),
                            Value::Integer(self.scope_chat_id),
                        ]),
                    )
                    .await
                    .context("turso fts query failed")?;
                while let Some(row) = rows.next().await.context("turso rows failed")? {
                    let key = match row.get_value(0)? {
                        Value::Text(v) => v,
                        _ => continue,
                    };
                    let score = match row.get_value(1)? {
                        Value::Real(v) => v,
                        _ => 0.0,
                    };
                    out.push((key, score));
                }
                let _ = query;
            }
            LexicalMode::FallbackScan => {
                let mut rows = self
                    .conn
                    .query(
                        "SELECT logical_key, folded_text FROM docs WHERE chat_id = ?1 AND deleted = 0 LIMIT 10000",
                        params_from_iter(vec![Value::Integer(self.scope_chat_id)]),
                    )
                    .await
                    .context("turso scan failed")?;
                while let Some(row) = rows.next().await.context("turso rows failed")? {
                    let key = match row.get_value(0)? {
                        Value::Text(v) => v,
                        _ => continue,
                    };
                    let folded = match row.get_value(1)? {
                        Value::Text(v) => v,
                        _ => continue,
                    };
                    let doc_tokens: std::collections::HashSet<&str> =
                        folded.split(|c: char| !c.is_alphanumeric()).collect();
                    let matched = tokens
                        .iter()
                        .filter(|t| doc_tokens.contains(t.as_str()))
                        .count();
                    if matched > 0 {
                        out.push((key, matched as f64));
                    }
                }
                out.sort_by(|a, b| {
                    b.1.partial_cmp(&a.1)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| a.0.cmp(&b.0))
                });
            }
        }
        Ok(out)
    }

    async fn vector_ranked(&self, query_embedding: &[f32]) -> anyhow::Result<Vec<(String, f64)>> {
        let mut rows = self
            .conn
            .query(
                "SELECT logical_key, embedding FROM docs WHERE chat_id = ?1 AND deleted = 0 LIMIT 10000",
                params_from_iter(vec![Value::Integer(self.scope_chat_id)]),
            )
            .await
            .context("turso vector scan failed")?;
        let mut scored: Vec<(String, f64)> = Vec::new();
        while let Some(row) = rows.next().await.context("turso rows failed")? {
            let key = match row.get_value(0)? {
                Value::Text(v) => v,
                _ => continue,
            };
            let blob = match row.get_value(1)? {
                Value::Blob(v) => v,
                _ => continue,
            };
            let emb = embedding_from_blob(&blob);
            let score = cosine(query_embedding, &emb);
            if score > 0.0 {
                scored.push((key, f64::from(score)));
            }
        }
        scored.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.0.cmp(&b.0))
        });
        Ok(scored)
    }

    /// Scoped search mirroring `ChatReadApi::search_messages`
    /// for the fields this index stores. Filter fields the
    /// index cannot honor (media kinds, forward flags) are
    /// rejected with an error when set — never silently
    /// ignored. Ranking differs from the PG path by design
    /// (RRF fusion vs weighted ts_rank blend); paging and
    /// DTO shapes mirror the existing contract.
    pub async fn search_messages(
        &self,
        request: &MessageSearchRequest,
        query_embedding: Option<&[f32]>,
    ) -> anyhow::Result<MessageSearchPage> {
        if request.query.trim().is_empty() {
            bail!("empty search query");
        }
        if request.offset > 10_000 {
            bail!("search offset exceeds maximum 10000");
        }
        // Fail closed on filters this index cannot honor (no
        // media/forward flags are stored): silently ignoring
        // them would return unfiltered results as if matched.
        let unsupported: &[(&str, bool)] = &[
            (
                "is_automatic_forward",
                request.is_automatic_forward.is_some(),
            ),
            ("is_forwarded", request.is_forwarded.is_some()),
            ("has_links", request.has_links.is_some()),
            ("has_media", request.has_media.is_some()),
            ("has_photo", request.has_photo.is_some()),
            ("has_video", request.has_video.is_some()),
            ("has_document", request.has_document.is_some()),
            ("has_audio", request.has_audio.is_some()),
            ("has_voice", request.has_voice.is_some()),
            ("has_sticker", request.has_sticker.is_some()),
            ("has_animation", request.has_animation.is_some()),
            ("has_video_note", request.has_video_note.is_some()),
            ("has_live_photo", request.has_live_photo.is_some()),
        ];
        if let Some((field, _)) = unsupported.iter().find(|(_, set)| *set) {
            bail!("unsupported search filter in turso read-model: {field}");
        }
        let tokens = tokens_of(&request.query);
        let lexical = match request.match_mode {
            MessageMatch::Literal => Vec::new(),
            _ => {
                self.lexical_ranked(&request.query, &tokens, &request.match_mode)
                    .await?
            }
        };
        let mut ranked: Vec<(String, f64)> = match request.match_mode {
            MessageMatch::FullText | MessageMatch::AnyTerms | MessageMatch::WholeWord => lexical,
            MessageMatch::Hybrid => {
                let vector = match query_embedding {
                    Some(emb) if !emb.is_empty() => self.vector_ranked(emb).await?,
                    _ => Vec::new(),
                };
                fuse_rrf(&lexical, &vector, 60)
            }
            MessageMatch::Literal => Vec::new(),
        };
        // Materialize candidate docs (scope-filtered, non-deleted).
        let mut rows = self
            .conn
            .query(
                "SELECT logical_key, message_id, user_id, author_name, text, created_at, reply_to \
                 FROM docs WHERE chat_id = ?1 AND deleted = 0 LIMIT 10000",
                params_from_iter(vec![Value::Integer(self.scope_chat_id)]),
            )
            .await
            .context("turso materialize failed")?;
        let mut by_key: std::collections::HashMap<String, ChatMessage> =
            std::collections::HashMap::new();
        while let Some(row) = rows.next().await.context("turso rows failed")? {
            let get_text = |i: usize| match row.get_value(i) {
                Ok(Value::Text(v)) => v,
                _ => String::new(),
            };
            let get_int = |i: usize| match row.get_value(i) {
                Ok(Value::Integer(v)) => Some(v),
                _ => None,
            };
            let key = get_text(0);
            let msg = ChatMessage {
                message_id: get_int(1).unwrap_or(0) as i32,
                user_id: get_int(2),
                via_bot_id: None,
                author_name: get_text(3).clone(),
                author: get_text(3),
                author_url: None,
                is_forwarded: false,
                forwarded_from: None,
                text: get_text(4),
                rich_message: None,
                media: ChatMediaFlags::default(),
                transcription: None,
                reply_to_message_id: get_int(6).map(|v| v as i32),
                created_at: get_text(5),
                relevance: 0,
                source_id: format!("chat:{}", get_int(1).unwrap_or(0)),
                message_url: None,
            };
            by_key.insert(key, msg);
        }
        // Literal mode: substring over folded text among materialized docs.
        if request.match_mode == MessageMatch::Literal {
            let needle = fold_text(&request.query);
            ranked = by_key
                .iter()
                .filter(|(_, m)| fold_text(&m.text).contains(&needle))
                .map(|(key, _)| (key.clone(), 0.0))
                .collect();
            ranked.sort_by(|a, b| a.0.cmp(&b.0));
        }
        // Request filters over stored fields.
        if let Some(uid) = request.user_id {
            ranked.retain(|(key, _)| by_key.get(key).and_then(|m| m.user_id) == Some(uid));
        }
        if let Some(reply_to) = request.reply_to_message_id {
            ranked.retain(|(key, _)| {
                by_key.get(key).and_then(|m| m.reply_to_message_id) == Some(reply_to)
            });
        }
        if let Some(has_reply) = request.has_reply {
            ranked.retain(|(key, _)| {
                by_key
                    .get(key)
                    .is_some_and(|m| m.reply_to_message_id.is_some() == has_reply)
            });
        }
        if let Some(from) = &request.date_from {
            let from_s = from.to_rfc3339();
            ranked.retain(|(key, _)| by_key.get(key).is_some_and(|m| m.created_at >= from_s));
        }
        if let Some(to) = &request.date_to {
            let to_s = to.to_rfc3339();
            ranked.retain(|(key, _)| by_key.get(key).is_some_and(|m| m.created_at <= to_s));
        }
        if request.match_mode == MessageMatch::WholeWord {
            ranked.retain(|(key, _)| {
                by_key.get(key).is_some_and(|m| {
                    let folded = fold_text(&m.text);
                    let doc_tokens: std::collections::HashSet<&str> =
                        folded.split(|c: char| !c.is_alphanumeric()).collect();
                    tokens.iter().all(|t| doc_tokens.contains(t.as_str()))
                })
            });
        }
        match request.sort {
            MessageSort::Newest => {
                ranked.sort_by(|a, b| {
                    let ca = by_key
                        .get(&a.0)
                        .map(|m| m.created_at.clone())
                        .unwrap_or_default();
                    let cb = by_key
                        .get(&b.0)
                        .map(|m| m.created_at.clone())
                        .unwrap_or_default();
                    cb.cmp(&ca).then_with(|| a.0.cmp(&b.0))
                });
            }
            MessageSort::Oldest => {
                ranked.sort_by(|a, b| {
                    let ca = by_key
                        .get(&a.0)
                        .map(|m| m.created_at.clone())
                        .unwrap_or_default();
                    let cb = by_key
                        .get(&b.0)
                        .map(|m| m.created_at.clone())
                        .unwrap_or_default();
                    ca.cmp(&cb).then_with(|| a.0.cmp(&b.0))
                });
            }
            MessageSort::Relevance => {}
        }
        let total = ranked.len() as i64;
        let offset = request.offset.max(0) as usize;
        let limit = request.limit.clamp(1, 50) as usize;
        let page: Vec<ChatMessage> = ranked
            .iter()
            .skip(offset)
            .take(limit)
            .filter_map(|(key, score)| {
                by_key.get(key).cloned().map(|mut m| {
                    m.relevance = (*score * 1000.0) as i32;
                    m
                })
            })
            .collect();
        let has_more = (offset + page.len()) < total as usize;
        Ok(MessageSearchPage {
            messages: page.clone(),
            total_count: total,
            has_more,
            next_offset: has_more.then_some((offset + page.len()) as i64),
            scan_limit_reached: by_key.len() >= 10000,
        })
    }
}

/// MCP tool handler (boundary): register in the MCP server
/// as `db.search_turso` by the integrator; tests call this
/// directly. Scope is fixed by the model's construction —
/// callers cannot widen it through tool input.
pub async fn handle_mcp_search(
    model: &TursoSearchReadModel,
    query: &str,
    query_embedding: Option<&[f32]>,
    limit: Option<i64>,
    offset: Option<i64>,
) -> anyhow::Result<MessageSearchPage> {
    let request = MessageSearchRequest {
        query: query.to_owned(),
        user_id: None,
        date_from: None,
        date_to: None,
        reply_to_message_id: None,
        is_automatic_forward: None,
        is_forwarded: None,
        has_reply: None,
        has_links: None,
        has_media: None,
        has_photo: None,
        has_video: None,
        has_document: None,
        has_audio: None,
        has_voice: None,
        has_sticker: None,
        has_animation: None,
        has_video_note: None,
        has_live_photo: None,
        match_mode: MessageMatch::Hybrid,
        sort: MessageSort::Relevance,
        limit: limit.unwrap_or(20),
        offset: offset.unwrap_or(0),
        include_forwards: false,
    };
    model.search_messages(&request, query_embedding).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(chat: i64, msg: i32, text: &str, seq: i64, emb: Vec<f32>) -> IndexDoc {
        IndexDoc {
            chat_id: chat,
            message_id: msg,
            user_id: Some(1000 + i64::from(msg)),
            author_name: format!("user{}", msg),
            text: text.to_owned(),
            created_at: format!("2026-01-{:02}T00:00:00Z", (msg % 28) + 1),
            reply_to_message_id: None,
            source_seq: seq,
            embedding: emb,
            deleted: false,
        }
    }

    fn corpus() -> Vec<IndexDoc> {
        // Synthetic Russian corpus with hand-authored embeddings:
        // topic vectors are near-orthogonal basis directions.
        vec![
            doc(-1001, 1, "ёлка в лесу стоит", 1, vec![1.0, 0.0, 0.0]),
            doc(-1001, 2, "елка украшена игрушками", 2, vec![0.9, 0.1, 0.0]),
            doc(
                -1001,
                3,
                "новогодняя ёлка и подарки",
                3,
                vec![0.8, 0.2, 0.0],
            ),
            doc(-1001, 4, "машина едет по дороге", 4, vec![0.0, 1.0, 0.0]),
            doc(
                -1001,
                5,
                "автомобиль и дорога домой",
                5,
                vec![0.1, 0.9, 0.0],
            ),
            doc(
                -1001,
                6,
                "стихи про ёлку на праздник",
                6,
                vec![0.7, 0.0, 0.3],
            ),
            doc(-2002, 7, "ёлка в другом чате", 7, vec![1.0, 0.0, 0.0]),
        ]
    }

    async fn model() -> TursoSearchReadModel {
        let path = "file:memdb1?mode=memory&cache=shared";
        let _ = path;
        TursoSearchReadModel::open(":memory:", -1001)
            .await
            .expect("open turso memory")
    }

    fn request(query: &str, mode: MessageMatch) -> MessageSearchRequest {
        MessageSearchRequest {
            query: query.to_owned(),
            user_id: None,
            date_from: None,
            date_to: None,
            reply_to_message_id: None,
            is_automatic_forward: None,
            is_forwarded: None,
            has_reply: None,
            has_links: None,
            has_media: None,
            has_photo: None,
            has_video: None,
            has_document: None,
            has_audio: None,
            has_voice: None,
            has_sticker: None,
            has_animation: None,
            has_video_note: None,
            has_live_photo: None,
            match_mode: mode,
            sort: MessageSort::Relevance,
            limit: 20,
            offset: 0,
            include_forwards: false,
        }
    }

    #[tokio::test]
    async fn yo_folding_lexical_matches_both_spellings() {
        // Empirical tokenizer check on the real engine:
        // remove_diacritics folds ё->е (or fallback scan does).
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let page = m
            .search_messages(&request("елка", MessageMatch::FullText), None)
            .await
            .unwrap();
        let ids: Vec<i32> = page.messages.iter().map(|x| x.message_id).collect();
        assert!(
            ids.contains(&1),
            "ёлка doc must match елка query: {ids:?} mode={:?}",
            m.lexical_mode
        );
        assert!(ids.contains(&2), "{ids:?}");
        assert!(!ids.contains(&7), "cross-chat leak: {ids:?}");
    }

    #[tokio::test]
    async fn hybrid_fusion_ranks_topic_first() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let page = m
            .search_messages(
                &request("ёлка", MessageMatch::Hybrid),
                Some(&[1.0, 0.0, 0.0]),
            )
            .await
            .unwrap();
        assert_eq!(page.messages[0].message_id, 1);
        assert!(page.messages.iter().all(|x| x.message_id != 7));
    }

    #[test]
    fn fusion_matches_independent_rrf_oracle_with_tiebreak() {
        // Independent oracle computed inline (not via fuse_rrf):
        // lex ranks: b(1) a(2); vec ranks: a(1) c(2); k=60.
        // Expected scores: a = 1/62 + 1/61, b = 1/61, c = 1/62.
        let lex = vec![("b".to_owned(), 2.0), ("a".to_owned(), 1.0)];
        let vecr = vec![("a".to_owned(), 0.9), ("c".to_owned(), 0.5)];
        let fused = fuse_rrf(&lex, &vecr, 60);
        let ids: Vec<&str> = fused.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b", "c"]);
        let a_score = fused.iter().find(|(id, _)| id == "a").unwrap().1;
        assert!((a_score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
        // Tie-break: equal RRF scores order by logical key ascending,
        // regardless of input order.
        let lex2 = vec![("z".to_owned(), 1.0)];
        let vec2 = vec![("y".to_owned(), 1.0)];
        let f1 = fuse_rrf(&lex2, &vec2, 60);
        let f2 = fuse_rrf(&vec2, &lex2, 60);
        assert_eq!(f1, f2);
        assert_eq!(f1[0].0, "y");
    }

    #[tokio::test]
    async fn batch_backpressure_and_idempotent_reindex() {
        let m = model().await;
        let docs = corpus();
        let p1 = m.index_batch(&docs, 3).await.unwrap();
        assert_eq!((p1.applied, p1.remaining), (3, 4));
        let p2 = m.index_batch(&docs[3..], 100).await.unwrap();
        assert_eq!((p2.applied, p2.remaining), (4, 0));
        assert_eq!(p2.watermark, 7);
        let before = m
            .search_messages(&request("елка", MessageMatch::FullText), None)
            .await
            .unwrap();
        // Re-index everything: same watermark, same results.
        let p3 = m.index_batch(&docs, 100).await.unwrap();
        assert_eq!(p3.watermark, 7);
        let after = m
            .search_messages(&request("елка", MessageMatch::FullText), None)
            .await
            .unwrap();
        assert_eq!(
            before
                .messages
                .iter()
                .map(|x| x.message_id)
                .collect::<Vec<_>>(),
            after
                .messages
                .iter()
                .map(|x| x.message_id)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn tombstone_and_stale_update_are_scoped() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        // Stale update (lower seq) must not overwrite newer text.
        let mut stale = doc(-1001, 1, "устаревший текст", 0, vec![1.0, 0.0, 0.0]);
        stale.source_seq = 0;
        m.index_batch(&[stale], 10).await.unwrap();
        let page = m
            .search_messages(&request("ёлка", MessageMatch::FullText), None)
            .await
            .unwrap();
        assert!(
            page.messages
                .iter()
                .any(|x| x.message_id == 1 && x.text.contains("ёлка"))
        );
        // Tombstone removes the document from results.
        let mut tomb = doc(-1001, 1, "ёлка в лесу стоит", 99, vec![1.0, 0.0, 0.0]);
        tomb.deleted = true;
        m.index_batch(&[tomb], 10).await.unwrap();
        let page2 = m
            .search_messages(&request("елка", MessageMatch::FullText), None)
            .await
            .unwrap();
        assert!(
            !page2.messages.iter().any(|x| x.message_id == 1),
            "tombstoned doc leaked"
        );
    }

    #[tokio::test]
    async fn literal_mode_returns_matches_with_consistent_totals() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let page = m
            .search_messages(&request("ёлка", MessageMatch::Literal), None)
            .await
            .unwrap();
        assert!(!page.messages.is_empty(), "literal mode must return hits");
        assert_eq!(
            page.total_count as usize,
            page.messages.len() + usize::from(page.has_more)
        );
        assert!(page.messages.iter().all(|x| x.message_id != 7));
    }

    #[tokio::test]
    async fn unsupported_filters_fail_closed() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let mut req = request("ёлка", MessageMatch::FullText);
        req.has_photo = Some(true);
        let err = m.search_messages(&req, None).await.unwrap_err().to_string();
        assert!(err.contains("has_photo"), "{err}");
        let mut req2 = request("ёлка", MessageMatch::FullText);
        req2.query = "   ".to_owned();
        assert!(m.search_messages(&req2, None).await.is_err());
        let mut req3 = request("ёлка", MessageMatch::FullText);
        req3.offset = 10_001;
        assert!(m.search_messages(&req3, None).await.is_err());
    }

    #[tokio::test]
    async fn whole_word_requires_whole_tokens() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        // "ёлка" as whole token matches docs containing that token.
        let page = m
            .search_messages(&request("ёлка", MessageMatch::WholeWord), None)
            .await
            .unwrap();
        assert!(page.messages.iter().any(|x| x.message_id == 1));
        // Substring-only query token must not whole-word match.
        let page2 = m
            .search_messages(&request("ёлк", MessageMatch::WholeWord), None)
            .await
            .unwrap();
        assert!(
            page2.messages.is_empty(),
            "partial token leaked: {:?}",
            page2.messages.len()
        );
    }

    #[tokio::test]
    async fn stale_write_does_not_poison_fts_or_watermark() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let wm_before = m.watermark().await.unwrap();
        // Stale text with a unique term must neither replace the
        // current text nor enter the lexical index.
        let mut stale = doc(
            -1001,
            1,
            "уникальныйустаревшийтермин",
            1,
            vec![1.0, 0.0, 0.0],
        );
        stale.source_seq = 0;
        m.index_batch(&[stale], 10).await.unwrap();
        let stale_hits = m
            .search_messages(
                &request("уникальныйустаревшийтермин", MessageMatch::FullText),
                None,
            )
            .await
            .unwrap();
        assert!(
            stale_hits.messages.is_empty(),
            "stale term matched: {:?}",
            stale_hits.messages.len()
        );
        let current = m
            .search_messages(&request("ёлка", MessageMatch::FullText), None)
            .await
            .unwrap();
        assert!(
            current
                .messages
                .iter()
                .any(|x| x.message_id == 1 && x.text.contains("ёлка"))
        );
        assert_eq!(m.watermark().await.unwrap(), wm_before);
    }

    #[tokio::test]
    async fn mcp_handler_roundtrip_scoped() {
        let m = model().await;
        m.index_batch(&corpus(), 100).await.unwrap();
        let page = handle_mcp_search(&m, "ёлка", Some(&[1.0, 0.0, 0.0]), Some(2), Some(0))
            .await
            .unwrap();
        assert_eq!(page.messages.len(), 2);
        assert!(page.has_more);
        assert_eq!(page.messages[0].message_id, 1);
        assert!(page.messages.iter().all(|x| x.message_id != 7));
    }
}
