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
pub(crate) mod compare;
mod metadata;
pub(crate) mod native_revision;
pub mod projection;
#[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
mod public_archive;
#[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
mod public_history;
pub mod readiness;
#[cfg(any(feature = "turso-origin-audit", all(test, feature = "turso-ops", unix)))]
pub(crate) mod witness_contract;
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) mod witness_control_read;
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) mod witness_control_record;
use turso::{Builder, Connection, Value, params_from_iter};

use crate::features::chat_read_api::types::{
    ChatMediaFlags, ChatMessage, MessageMatch, MessageSearchPage, MessageSearchRequest, MessageSort,
};
use crate::features::lexical_profile::{PgExactMatcher as PinnedExactMatcher, PgWholeWordProfile};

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
    pub spam_marked: bool,
    pub forwarded: bool,
}

impl IndexDoc {
    pub fn logical_key(&self) -> String {
        format!("{}:{}", self.chat_id, self.message_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LexicalMode {
    NativeRuStem,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndexProgress {
    pub applied: usize,
    pub remaining: usize,
    pub watermark: i64,
}

/// Fold text for token comparisons: lowercase + ё→е.
/// Used by literal mode and native indexing. The pinned
/// Turso ru_stem tokenizer supplies Russian Snowball stemming.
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

fn lexical_expression(tokens: &[String], match_mode: &MessageMatch) -> String {
    let joiner = if matches!(match_mode, MessageMatch::FullText | MessageMatch::WholeWord) {
        " AND "
    } else {
        " OR "
    };
    tokens
        .iter()
        .map(|t| format!("\"{t}\""))
        .collect::<Vec<_>>()
        .join(joiner)
}

/// Exact substring / phrase matcher for the text-only projection. Unlike
/// the native FTS lane, this preserves punctuation, the ё/е distinction,
/// whitespace inside messages, and the underscore word character. Search at
/// every candidate start because rejected overlapping occurrences may still
/// contain a later valid whole-word match.
fn exact_text_matches(text: &str, needle: &str, whole_word: bool) -> bool {
    let haystack = text.to_lowercase();
    if !whole_word {
        return haystack.contains(needle);
    }
    let word_char = |c: char| c.is_alphanumeric() || c == '_';
    let mut start = 0;
    while let Some(found) = haystack[start..].find(needle) {
        let at = start + found;
        let end = at + needle.len();
        if !haystack[..at].chars().next_back().is_some_and(word_char)
            && !haystack[end..].chars().next().is_some_and(word_char)
        {
            return true;
        }
        // needle is normalized non-empty; at is always a char boundary.
        start = at + haystack[at..].chars().next().map_or(0, char::len_utf8);
        if start >= haystack.len() {
            break;
        }
    }
    false
}

/// Shared typed structural filter for lexical pages and exact public counts.
/// Date parsing uses the same canonical timestamps; no raw SQL predicates
/// or caller-supplied scope are introduced by the count path.
fn matches_row_shape(
    request: &MessageSearchRequest,
    user_id: Option<i64>,
    reply_to: Option<i64>,
    date: chrono::DateTime<chrono::Utc>,
) -> bool {
    !(request.user_id.is_some_and(|id| user_id != Some(id))
        || request
            .reply_to_message_id
            .is_some_and(|id| reply_to != Some(i64::from(id)))
        || request
            .has_reply
            .is_some_and(|flag| flag != reply_to.is_some())
        || request.date_from.is_some_and(|bound| date < bound)
        || request.date_to.is_some_and(|bound| date > bound))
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
    public_metadata: bool,
    gemma2_model: Option<String>,
    word_profile: Option<PgWholeWordProfile>,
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
        deleted INTEGER NOT NULL DEFAULT 0,
        public_source_seq INTEGER,
        public_searchable INTEGER,
        public_ordinary_author INTEGER,
        public_is_forwarded INTEGER,
        public_is_automatic_forward INTEGER,
        public_facts TEXT
    )",
    "CREATE INDEX IF NOT EXISTS docs_chat_idx ON docs(chat_id, deleted)",
    "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
];

const FTS_SCHEMA: &str = "CREATE INDEX IF NOT EXISTS docs_ru_fts ON docs USING fts(folded_text) WITH (tokenizer = 'ru_stem')";

/// Ordinary open and incremental writes retain eager initialization.
/// Deferred initialization is reserved for a new unpublished generation.
#[derive(Clone, Copy)]
enum FtsBuildMode {
    Eager,
    DeferredFresh,
    #[cfg(test)]
    DeferredFreshAbortAfterDocs,
}

impl TursoSearchReadModel {
    /// Open (creating if needed) the local Turso file and
    /// scope this model to one discussion chat.
    pub async fn open(path: &str, scope_chat_id: i64) -> anyhow::Result<Self> {
        Self::open_with_fts(path, scope_chat_id, FtsBuildMode::Eager).await
    }

    async fn open_with_fts(
        path: &str,
        scope_chat_id: i64,
        mode: FtsBuildMode,
    ) -> anyhow::Result<Self> {
        if !matches!(mode, FtsBuildMode::Eager) {
            anyhow::ensure!(
                matches!(std::fs::symlink_metadata(path), Err(error) if error.kind() == std::io::ErrorKind::NotFound),
                "deferred FTS requires a new file"
            );
        }
        let db = Builder::new_local(path)
            .experimental_index_method(true)
            .build()
            .await
            .context("turso open failed")?;
        let conn = db.connect().context("turso connect failed")?;
        // A pinned immutable generation must not pass through the mutable
        // builder path (even schema/FTS setup). Fresh files have no meta yet.
        let mut metadata_table = conn
            .query(
                "SELECT 1 FROM sqlite_schema WHERE name='meta' AND type='table'",
                (),
            )
            .await?;
        let has_meta = metadata_table.next().await?.is_some();
        drop(metadata_table);
        if !matches!(mode, FtsBuildMode::Eager) {
            anyhow::ensure!(!has_meta, "deferred FTS file already initialized");
        }
        if has_meta {
            anyhow::ensure!(
                readiness::stored_lexical_pin(&conn).await?.is_none(),
                "pinned lexical generation must be opened via read-only manifest"
            );
        }
        for stmt in SCHEMA {
            conn.execute(stmt, ())
                .await
                .context("turso schema failed")?;
        }
        if scope_chat_id == 0 {
            bail!("scope_chat_id must be non-zero");
        }
        // Fail closed on missing engine/index support. A silently different
        // tokenizer would invalidate retrieval comparisons and restart parity.
        match mode {
            FtsBuildMode::Eager => {
                conn.execute(FTS_SCHEMA, ())
                    .await
                    .context("native ru_stem index failed")?;
            }
            FtsBuildMode::DeferredFresh => {}
            #[cfg(test)]
            FtsBuildMode::DeferredFreshAbortAfterDocs => {}
        }
        let lexical_mode = LexicalMode::NativeRuStem;
        let public_metadata = metadata::capability(&conn).await?;
        let gemma2_model = metadata::gemma2_model(&conn).await?;
        if public_metadata {
            metadata::verify(&conn, scope_chat_id, true).await?;
        }
        Ok(Self {
            conn,
            scope_chat_id,
            lexical_mode,
            public_metadata,
            gemma2_model,
            word_profile: None,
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
            let deleted = i64::from(doc.deleted || doc.spam_marked || doc.forwarded);
            self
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
                     WHERE excluded.source_seq > docs.source_seq",
                    params_from_iter(vec![
                        Value::Text(key),
                        Value::Integer(doc.chat_id),
                        Value::Integer(i64::from(doc.message_id)),
                        doc.user_id.map_or(Value::Null, Value::Integer),
                        Value::Text(doc.author_name.clone()),
                        Value::Text(doc.text.clone()),
                        Value::Text(fold_text(&doc.text)),
                        Value::Text(doc.created_at.clone()),
                        doc.reply_to_message_id.map_or(Value::Null, |v| Value::Integer(i64::from(v))),
                        Value::Integer(doc.source_seq),
                        Value::Blob(blob),
                        Value::Integer(deleted),
                    ]),
                )
                .await
                .context("turso upsert failed")?;
            // Turso maintains the FTS index in the same committed table write.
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

    /// The distinct public count predicates: an empty text predicate must
    /// include visible textless rows, whereas WholeWord uses only reviewed
    /// text/confirmed transcript and counts fixed regex matches without
    /// overlap. Never expose a row or raw source fact to the caller.
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    async fn exact_public_count(
        &self,
        request: &MessageSearchRequest,
        word_occurrences: bool,
    ) -> anyhow::Result<(i64, i64)> {
        anyhow::ensure!(self.public_metadata, "public metadata required");
        let matcher = if word_occurrences {
            anyhow::ensure!(
                request.match_mode == MessageMatch::WholeWord,
                "whole word mode required"
            );
            let query = anatase_engine_api::normalized_query(&request.query)
                .context("empty word count query")?;
            let profile = self
                .word_profile
                .context("verified PG lexical profile required")?;
            Some(PinnedExactMatcher::new(profile, &query, true))
        } else {
            anyhow::ensure!(
                request.query.trim().is_empty(),
                "structural count requires empty text predicate"
            );
            None
        };
        let visible = metadata::PUBLIC_VISIBLE.replace("?INCLUDE", "?2");
        let searchable = if word_occurrences {
            "AND public_searchable=1"
        } else {
            ""
        };
        let sql = format!(
            "SELECT user_id,reply_to,created_at,text,public_facts FROM docs WHERE chat_id=?1 AND {visible} {searchable}"
        );
        let mut rows = self
            .conn
            .query(
                &sql,
                (self.scope_chat_id, i64::from(request.include_forwards)),
            )
            .await?;
        let mut messages = 0i64;
        let mut occurrences = 0i64;
        while let Some(row) = rows.next().await? {
            let uid = row.get::<Option<i64>>(0)?;
            let reply_to = row.get::<Option<i64>>(1)?;
            let raw = row.get::<String>(2)?;
            let date = chrono::DateTime::parse_from_rfc3339(&raw)?.with_timezone(&chrono::Utc);
            if !matches_row_shape(request, uid, reply_to, date) {
                continue;
            }
            let facts: metadata::PublicFacts = serde_json::from_str(&row.get::<String>(4)?)?;
            if !facts.matches_visibility_and_filters(request, word_occurrences) {
                continue;
            }
            if let Some(matcher) = &matcher {
                // Stored body is the audited concat_ws equivalent, never
                // the truncated display text or the raw ASR transcript.
                let count = matcher.count_whole_word(&row.get::<String>(3)?)?;
                if count == 0 {
                    continue;
                }
                occurrences = occurrences
                    .checked_add(count)
                    .context("word occurrence count overflow")?;
            }
            messages = messages
                .checked_add(1)
                .context("public message count overflow")?;
        }
        Ok((messages, occurrences))
    }

    /// Full lexical paging over an immutable, scoped generation. Stream all
    /// matches to compute the exact filtered count; keep only the requested
    /// page in Rust. SQL owns score/date ordering without an arbitrary cap.
    async fn lexical_page(
        &self,
        query: &str,
        request: &MessageSearchRequest,
    ) -> anyhow::Result<MessageSearchPage> {
        let offset = request.offset.max(0) as usize;
        let limit = request.limit.clamp(1, 100) as usize;
        let mut messages = Vec::with_capacity(limit);
        let mut total_count = 0i64;
        let exact = matches!(
            request.match_mode,
            MessageMatch::Literal | MessageMatch::WholeWord
        );
        let needle = query.to_lowercase();
        let pinned = if exact {
            self.word_profile.map(|profile| {
                PinnedExactMatcher::new(
                    profile,
                    query,
                    request.match_mode == MessageMatch::WholeWord,
                )
            })
        } else {
            None
        };
        let tokens = tokens_of(query);
        if exact || !tokens.is_empty() {
            let order = match (&request.sort, exact) {
                (MessageSort::Relevance, false) => "score DESC, logical_key ASC",
                (MessageSort::Newest, false) => "created_at DESC, logical_key ASC",
                (MessageSort::Oldest, false) => "created_at ASC, logical_key ASC",
                // Exact match relevance is always 1; PG's stable tie-breaks
                // are chronological then descending message id.
                (MessageSort::Oldest, true) => "created_at ASC, message_id DESC",
                (_, true) => "created_at DESC, message_id DESC",
            };
            // Every sort fragment is from the closed enum above. Native FTS
            // determines membership/score, not Rust substring matching. Exact
            // phrase mode scans scoped raw text losslessly; it never relies on
            // stemming or an arbitrary FTS candidate cap.
            let mut rows = if self.public_metadata {
                // Scope, actual visibility and default-forward exclusion are
                // enforced by SQL before any candidate ordering or paging.
                let visible = format!("public_searchable=1 AND {}", metadata::PUBLIC_VISIBLE);
                let include = i64::from(request.include_forwards);
                if exact {
                    let visible = visible.replace("?INCLUDE", "?2");
                    let sql = format!(
                        "SELECT logical_key,message_id,user_id,author_name,text,created_at,reply_to,1.0 AS score,public_facts FROM docs WHERE chat_id=?1 AND {visible} ORDER BY {order}"
                    );
                    self.conn
                        .query(&sql, (self.scope_chat_id, include))
                        .await
                        .context("public exact text query failed")?
                } else {
                    let visible = visible.replace("?INCLUDE", "?3");
                    let expr = lexical_expression(&tokens, &request.match_mode);
                    let sql = format!(
                        "SELECT logical_key,message_id,user_id,author_name,text,created_at,reply_to,fts_score(folded_text,?1) AS score,public_facts FROM docs WHERE fts_match(folded_text,?1) AND chat_id=?2 AND {visible} ORDER BY {order}"
                    );
                    self.conn
                        .query(&sql, (expr, self.scope_chat_id, include))
                        .await
                        .context("public native ru_stem query failed")?
                }
            } else if exact {
                let sql = format!(
                    "SELECT logical_key,message_id,user_id,author_name,text,created_at,reply_to,1.0 AS score FROM docs WHERE chat_id=?1 AND deleted=0 ORDER BY {order}"
                );
                self.conn
                    .query(&sql, (self.scope_chat_id,))
                    .await
                    .context("exact text page query failed")?
            } else {
                let expr = lexical_expression(&tokens, &request.match_mode);
                let sql = format!("SELECT logical_key, message_id, user_id, author_name, text, created_at, reply_to, fts_score(folded_text, ?1) AS score
                    FROM docs WHERE fts_match(folded_text, ?1) AND chat_id = ?2 AND deleted = 0 ORDER BY {order}");
                self.conn
                    .query(&sql, (expr, self.scope_chat_id))
                    .await
                    .context("native ru_stem page query failed")?
            };
            while let Some(row) = rows.next().await? {
                let uid: Option<i64> = row.get(2)?;
                let reply: Option<i64> = row.get(6)?;
                let raw: String = row.get(5)?;
                let date = chrono::DateTime::parse_from_rfc3339(&raw)?.with_timezone(&chrono::Utc);
                if !matches_row_shape(request, uid, reply, date) {
                    continue;
                }
                let facts = if self.public_metadata {
                    let encoded: String = row.get(8)?;
                    let facts: metadata::PublicFacts = serde_json::from_str(&encoded)
                        .context("invalid reviewed metadata facts")?;
                    if !facts.matches_filters(request) {
                        continue;
                    }
                    Some(facts)
                } else {
                    None
                };
                let text: String = row.get(4)?;
                if exact
                    && !pinned.as_ref().map_or_else(
                        || {
                            exact_text_matches(
                                &text,
                                &needle,
                                request.match_mode == MessageMatch::WholeWord,
                            )
                        },
                        |matcher| matcher.matches(&text),
                    )
                {
                    continue;
                }
                if (total_count as usize) >= offset && messages.len() < limit {
                    let message_id = i32::try_from(row.get::<i64>(1)?)?;
                    let author_name: String = row.get(3)?;
                    let score: f64 = row.get(7)?;
                    let service = crate::features::chat_read_api::service::source_id;
                    let message = if let Some(facts) = facts {
                        use crate::features::chat_read_api::service;
                        ChatMessage {
                            message_id,
                            user_id: uid,
                            via_bot_id: facts.via_bot_id,
                            author_name: author_name.clone(),
                            author: author_name,
                            author_url: service::author_url(facts.username.as_deref()),
                            is_forwarded: facts.forwarded,
                            forwarded_from: facts.forwarded_from.clone(),
                            text: metadata::preview_text(&facts),
                            rich_message: None,
                            media: service::media_flags(facts.media.map(Some)),
                            transcription: facts.transcript.as_deref().map(|text| {
                                anatase_engine_api::first_chars(
                                    text,
                                    service::MAX_MESSAGE_PREVIEW_CHARS,
                                )
                            }),
                            poll: None,
                            reply_to_message_id: reply.map(i32::try_from).transpose()?,
                            created_at: date.to_rfc3339(),
                            relevance: (score * 1000.0).round() as i32,
                            source_id: service::source_id(message_id),
                            message_url: service::message_url(self.scope_chat_id, message_id),
                        }
                    } else {
                        ChatMessage {
                            message_id,
                            user_id: uid,
                            via_bot_id: None,
                            author_name: author_name.clone(),
                            author: author_name,
                            author_url: None,
                            is_forwarded: false,
                            forwarded_from: None,
                            text,
                            rich_message: None,
                            media: ChatMediaFlags::default(),
                            transcription: None,
                            poll: None,
                            reply_to_message_id: reply.map(i32::try_from).transpose()?,
                            created_at: raw,
                            relevance: (score * 1000.0) as i32,
                            source_id: service(message_id),
                            message_url: None,
                        }
                    };
                    messages.push(message);
                }
                total_count = total_count
                    .checked_add(1)
                    .context("lexical match count overflow")?;
            }
        }
        // This is the existing public offset contract, not a document/candidate cap.
        let (has_more, next_offset, scan_limit_reached) =
            crate::features::chat_read_api::service::page_metadata(
                total_count,
                offset as i64,
                messages.len(),
            );
        Ok(MessageSearchPage {
            messages,
            total_count,
            has_more,
            next_offset,
            scan_limit_reached,
        })
    }

    pub(crate) fn semantic_capable(&self) -> bool {
        self.public_metadata && self.gemma2_model.is_some()
    }

    /// Native exact semantic candidates using the same pinned f32 vector and
    /// eligibility/cap/threshold as PG. No approximate or document scan cap:
    /// the engine orders every scoped vector distance; Rust only retains the
    /// explicit PG top-K after typed metadata and structural filters.
    pub(crate) async fn semantic_candidates(
        &self,
        request: &MessageSearchRequest,
        query: &crate::features::chat_read_api::service::PreparedSemantic,
    ) -> anyhow::Result<Vec<crate::features::chat_read_api::service::SemanticCandidate>> {
        use crate::features::chat_read_api::service::{
            MAX_SEMANTIC_CANDIDATES, MIN_SEMANTIC_RELEVANCE, SemanticCandidate,
        };
        anyhow::ensure!(self.semantic_capable(), "public Gemma2 generation required");
        anyhow::ensure!(
            self.gemma2_model.as_deref() == Some(query.model.as_str()),
            "query and generation Gemma2 model differ"
        );
        anyhow::ensure!(
            query.vector.len() == 512
                && query.vector.iter().all(|value| value.is_finite())
                && query.vector.iter().any(|value| *value != 0.0),
            "invalid query vector for cosine search"
        );
        let include = i64::from(request.include_forwards);
        let sql = "SELECT message_id,user_id,reply_to,created_at,public_facts,CASE WHEN length(embedding)=2048 THEN vector_distance_cos(embedding,?1) END AS distance FROM docs WHERE chat_id=?2 AND length(embedding)=2048 AND public_searchable=1 AND (?3 OR NOT (public_is_forwarded=1 OR public_is_automatic_forward=1)) AND (public_ordinary_author=1 OR (?3 AND (public_is_forwarded=1 OR public_is_automatic_forward=1))) ORDER BY distance ASC,message_id DESC";
        let mut rows = self
            .conn
            .query(
                sql,
                (embedding_blob(&query.vector), self.scope_chat_id, include),
            )
            .await
            .context("native exact vector query failed")?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            let distance: f64 = row.get(5)?;
            anyhow::ensure!(distance.is_finite(), "non-finite native cosine distance");
            // PG casts positive similarity to REAL before comparing threshold.
            let score = (1.0 - distance).max(0.0) as f32;
            if score < MIN_SEMANTIC_RELEVANCE {
                break;
            }
            let uid: Option<i64> = row.get(1)?;
            let reply: Option<i64> = row.get(2)?;
            let date = chrono::DateTime::parse_from_rfc3339(&row.get::<String>(3)?)?
                .with_timezone(&chrono::Utc);
            let facts: metadata::PublicFacts = serde_json::from_str(&row.get::<String>(4)?)?;
            if request.user_id.is_some_and(|id| uid != Some(id))
                || request
                    .reply_to_message_id
                    .is_some_and(|id| reply != Some(i64::from(id)))
                || request
                    .has_reply
                    .is_some_and(|flag| flag != reply.is_some())
                || request.date_from.is_some_and(|bound| date < bound)
                || request.date_to.is_some_and(|bound| date > bound)
                || facts.original_text.is_none()
                || !facts.matches_filters(request)
            {
                continue;
            }
            candidates.push(SemanticCandidate {
                message_id: i32::try_from(row.get::<i64>(0)?)?,
                score: f64::from(score),
            });
            if candidates.len() >= MAX_SEMANTIC_CANDIDATES as usize {
                break;
            }
        }
        Ok(candidates)
    }

    async fn lexical_ranked(
        &self,
        tokens: &[String],
        match_mode: &MessageMatch,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let expr = lexical_expression(tokens, match_mode);
        let mut rows = self
            .conn
            .query(
                "SELECT logical_key, fts_score(folded_text, ?1) AS score FROM docs
             WHERE fts_match(folded_text, ?1) AND chat_id = ?2 AND deleted = 0
             ORDER BY score DESC, logical_key ASC LIMIT 1000",
                params_from_iter(vec![Value::Text(expr), Value::Integer(self.scope_chat_id)]),
            )
            .await
            .context("native ru_stem query failed")?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.context("turso rows failed")? {
            let key = row.get::<String>(0)?;
            let score = row.get::<f64>(1)?;
            out.push((key, score));
        }
        Ok(out)
    }

    async fn vector_ranked(&self, query_embedding: &[f32]) -> anyhow::Result<Vec<(String, f64)>> {
        let mut rows = self
            .conn
            .query(
                "SELECT logical_key, embedding FROM docs WHERE chat_id = ?1 AND deleted = 0 ORDER BY message_id DESC, logical_key ASC LIMIT 10000",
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

    /// True only when exact PG locale evidence was validated in the immutable
    /// read-only manifest. This is not a freshness or full Hybrid certificate.
    pub fn exact_locale_verified(&self) -> bool {
        self.word_profile.is_some()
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
        let query =
            anatase_engine_api::normalized_query(&request.query).context("empty search query")?;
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
            ("include_forwards", request.include_forwards),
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
        if self.public_metadata && request.match_mode == MessageMatch::Hybrid {
            bail!("hybrid search unavailable for public metadata generation until vector parity");
        }
        if !self.public_metadata
            && let Some((field, _)) = unsupported.iter().find(|(_, set)| *set)
        {
            bail!("unsupported search filter in turso read-model: {field}");
        }
        if request.match_mode != MessageMatch::Hybrid {
            return self.lexical_page(&query, request).await;
        }
        let tokens = tokens_of(&query);
        let lexical = self.lexical_ranked(&tokens, &request.match_mode).await?;
        let vector = match query_embedding {
            Some(emb) if !emb.is_empty() => self.vector_ranked(emb).await?,
            _ => Vec::new(),
        };
        let mut ranked = fuse_rrf(&lexical, &vector, 60);
        // Materialize the ranked keys themselves, not a second unrelated
        // recent-message window. Keep binding lists bounded; every ranked
        // key is visited, including lexical hits older than the vector scan.
        let mut by_key: std::collections::HashMap<String, ChatMessage> =
            std::collections::HashMap::new();
        for chunk in ranked.chunks(256) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT logical_key, message_id, user_id, author_name, text, created_at, reply_to \
                 FROM docs WHERE chat_id = ? AND deleted = 0 AND logical_key IN ({placeholders})"
            );
            // The owned binding vector must not capture the iterator's borrowed
            // chunk in an opaque IntoParams type across the async call.
            let params: Vec<Value> = std::iter::once(Value::Integer(self.scope_chat_id))
                .chain(
                    chunk
                        .iter()
                        .map(|(key, _): &(String, f64)| Value::Text(key.clone())),
                )
                .collect();
            let mut rows = self
                .conn
                .query(sql.as_str(), params)
                .await
                .context("turso ranked candidate materialize failed")?;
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
                    poll: None,
                    reply_to_message_id: get_int(6).map(|v| v as i32),
                    created_at: get_text(5),
                    relevance: 0,
                    source_id: format!("chat:{}", get_int(1).unwrap_or(0)),
                    message_url: None,
                };
                by_key.insert(key, msg);
            }
        }
        // Rows may cease to be eligible between rank and materialization.
        // Count and page only keys actually present in the scoped read.
        ranked.retain(|(key, _)| by_key.contains_key(key));
        // Preserve the existing scan-window diagnostic independently of
        // materialization, whose size is now the ranked candidate count.
        let mut scan = self.conn.query(
            "SELECT EXISTS(SELECT 1 FROM docs WHERE chat_id = ?1 AND deleted = 0 LIMIT 1 OFFSET 9999)",
            params_from_iter(vec![Value::Integer(self.scope_chat_id)]),
        ).await.context("turso scan-window census failed")?;
        let scan_window_reached = scan
            .next()
            .await?
            .context("missing scan-window census")?
            .get::<i64>(0)?
            != 0;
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
        let (has_more, next_offset, offset_limit_reached) =
            crate::features::chat_read_api::service::page_metadata(
                total,
                offset as i64,
                page.len(),
            );
        Ok(MessageSearchPage {
            messages: page,
            total_count: total,
            has_more,
            next_offset,
            scan_limit_reached: scan_window_reached || offset_limit_reached,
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
            spam_marked: false,
            forwarded: false,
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

    #[tokio::test]
    async fn staged_comparison_pins_scope_and_never_opens_writer() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let index = tmp.path().join("shadow.db");
        let model = TursoSearchReadModel::open(index.to_str().unwrap(), -1001).await?;
        model.index_batch(&corpus(), 100).await?;
        let snapshot = "a".repeat(64);
        model.conn.execute("INSERT INTO meta(key,value) VALUES ('offline_snapshot_id',?1),('offline_capture_seq','7'),('offline_instance_id','test'),('offline_scope_id','-1001')", (snapshot.as_str(),)).await?;
        let request = request("ёлка", MessageMatch::FullText);
        let mut primary = model.search_messages(&request, None).await?;
        let mut ids = primary
            .messages
            .iter()
            .map(|message| message.message_id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [1, 2, 3, 6]);
        // Independent expected missing/shadow-only result: remove exactly one
        // known hit from the primary fixture, leave the shadow unchanged.
        primary.messages.retain(|message| message.message_id != 6);
        primary.total_count = 3;
        drop(model);
        let manifest = tmp.path().join("manifest.json");
        std::fs::write(
            &manifest,
            serde_json::to_vec(&vec![readiness::ReadyEntry {
                pin: readiness::ShadowPin {
                    instance_id: "test".into(),
                    scope_chat_id: -1001,
                    capture_seq: 7,
                    public_metadata: false,
                    gemma2_model: None,
                    pg_lexical_profile: None,
                    snapshot_id: snapshot,
                },
                index_file: index,
            }])?,
        )?;
        assert!(
            readiness::open_manifest(&manifest, "wrong", -1001)
                .await
                .is_err()
        );
        assert!(
            readiness::open_manifest(&manifest, "test", -2002)
                .await
                .is_err()
        );
        let readonly = readiness::open_manifest(&manifest, "test", -1001).await?;
        assert!(readonly.conn.execute("DELETE FROM docs", ()).await.is_err());
        let metric = compare::compare(&readonly, &request, &primary)
            .await?
            .unwrap();
        assert_eq!(metric.primary_count, 3);
        assert_eq!(metric.shadow_count, 4);
        assert_eq!(metric.matching_ids, 3);
        assert!(!metric.same_order);
        let mut unsupported = request.clone();
        unsupported.match_mode = MessageMatch::Hybrid;
        assert!(
            compare::compare(&readonly, &unsupported, &primary)
                .await?
                .is_none()
        );
        unsupported.match_mode = MessageMatch::FullText;
        unsupported.has_photo = Some(true);
        assert!(
            compare::compare(&readonly, &unsupported, &primary)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn large_scoped_projection_streams_complete_lexical_pages() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let shadow = tmp.path().join("shadow.db");
        let snapshot = "b".repeat(64);
        let db = Builder::new_local(shadow.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        for sql in [
            "CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, username TEXT)",
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, user_id INTEGER, text TEXT, created_at TEXT, reply_to_message_id INTEGER, deleted_by_bot_at TEXT, spam_marked_at TEXT, is_forwarded INTEGER NOT NULL, sender_chat_id INTEGER, is_automatic_forward INTEGER NOT NULL, PRIMARY KEY(chat_id,message_id))",
            "INSERT INTO telegram_user_profiles VALUES(1001,'Синтетический',NULL,'fixture')",
        ] {
            conn.execute(sql, ()).await?;
        }
        conn.execute(
            "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9')",
            (snapshot.as_str(),),
        )
        .await?;
        conn.execute("BEGIN IMMEDIATE", ()).await?;
        // 10,010 scoped rows, of which old ID=1 would be lost by the
        // previous DESC LIMIT 10000 and newest relevant ID=10010 lies
        // past the first 10k imported rows. Foreign data never gets copied.
        for id in 1..=10_010i64 {
            let text = if id == 1 || id >= 10_007 {
                "ёлками украсили площадь"
            } else {
                " нейтральное сообщение"
            };
            let deleted = (id == 10_007).then_some("2026-03-02T00:00:00Z");
            let spam = (id == 10_008).then_some("2026-03-02T00:00:00Z");
            let date = if id == 10_010 {
                "2026-03-02T00:00:00Z"
            } else {
                "2026-03-01T00:00:00Z"
            };
            conn.execute(
                "INSERT INTO telegram_messages VALUES(-1001,?1,1001,?2,?3,NULL,?4,?5,?6,NULL,0)",
                (id, text, date, deleted, spam, i64::from(id == 10_009)),
            )
            .await?;
        }
        conn.execute("INSERT INTO telegram_messages VALUES(-2002,1,1001,'ёлка','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0)", ()).await?;
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        let pin = readiness::ShadowPin {
            instance_id: "fixture".into(),
            scope_chat_id: -1001,
            capture_seq: 9,
            public_metadata: false,
            gemma2_model: None,
            pg_lexical_profile: None,
            snapshot_id: snapshot.clone(),
        };
        let source = readiness::Source {
            pin: pin.clone(),
            audited_file: shadow.clone(),
            output_parent: tmp.path().join("out"),
        };
        std::fs::create_dir(&source.output_parent)?;
        let entries = readiness::prepare(vec![source.clone()]).await?;
        let manifest = tmp.path().join("manifest.json");
        std::fs::write(&manifest, serde_json::to_vec(&entries)?)?;
        let model = readiness::open_manifest(&manifest, "fixture", -1001).await?;
        let mut req = request("ёлка", MessageMatch::FullText);
        req.sort = MessageSort::Oldest;
        req.limit = 1;
        let first = model.search_messages(&req, None).await?;
        assert_eq!(first.total_count, 2);
        assert!(first.has_more);
        assert!(!first.scan_limit_reached);
        assert_eq!(first.messages[0].message_id, 1);
        assert_eq!(first.next_offset, Some(1));
        req.offset = 1;
        let second = model.search_messages(&req, None).await?;
        assert_eq!(second.messages[0].message_id, 10_010);
        assert!(!second.has_more);
        req.date_from = Some(
            chrono::DateTime::parse_from_rfc3339("2026-03-02T00:00:00Z")?
                .with_timezone(&chrono::Utc),
        );
        req.offset = 0;
        let filtered = model.search_messages(&req, None).await?;
        assert_eq!(filtered.total_count, 1);
        assert_eq!(filtered.messages[0].message_id, 10_010);
        assert!(
            compare::compare(&model, &req, &filtered)
                .await?
                .unwrap()
                .same_order
        );
        // Exact phrase/literal modes reach the same oldest and late rows
        // without relying on the FTS candidate pool.
        for mode in [MessageMatch::WholeWord, MessageMatch::Literal] {
            let mut exact = request("ёлками украсили площадь", mode);
            exact.sort = MessageSort::Oldest;
            exact.limit = 100;
            let page = model.search_messages(&exact, None).await?;
            assert_eq!(page.total_count, 2);
            assert_eq!(
                page.messages
                    .iter()
                    .map(|m| m.message_id)
                    .collect::<Vec<_>>(),
                [1, 10_010]
            );
            assert!(!page.scan_limit_reached);
        }
        drop(model);
        // Reopening retains native index, and an invalid later audited
        // materialization cannot publish any partially populated generation.
        let reopened = readiness::open_manifest(&manifest, "fixture", -1001).await?;
        assert_eq!(reopened.search_messages(&req, None).await?, filtered);
        let count = std::fs::read_dir(&source.output_parent)?.count();
        let db = Builder::new_local(shadow.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        conn.execute(
            "UPDATE telegram_messages SET user_id=999 WHERE chat_id=-1001 AND message_id=10010",
            (),
        )
        .await?;
        drop(conn);
        drop(db);
        assert!(readiness::prepare(vec![source]).await.is_err());
        assert_eq!(std::fs::read_dir(tmp.path().join("out"))?.count(), count);
        assert_eq!(reopened.search_messages(&req, None).await?, filtered);
        Ok(())
    }

    #[tokio::test]
    async fn reviewed_public_projection_reconstructs_media_voice_forward_and_scope()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let shadow = tmp.path().join("shadow.db");
        let db = Builder::new_local(shadow.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        for sql in [
            "CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,first_name TEXT,last_name TEXT,username TEXT)",
            "CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,text TEXT,created_at TEXT,reply_to_message_id INTEGER,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL,sender_chat_id INTEGER,is_automatic_forward INTEGER NOT NULL,via_bot_id INTEGER,has_links INTEGER NOT NULL,has_photo INTEGER NOT NULL,has_video INTEGER NOT NULL,has_document INTEGER NOT NULL,has_audio INTEGER NOT NULL,has_voice INTEGER NOT NULL,has_sticker INTEGER NOT NULL,has_animation INTEGER NOT NULL,raw_json TEXT,PRIMARY KEY(chat_id,message_id))",
            "CREATE TABLE voice_transcription_jobs(chat_id INTEGER,message_id INTEGER,status TEXT,cleaned_text TEXT,raw_transcript TEXT,file_id TEXT,PRIMARY KEY(chat_id,message_id))",
            "CREATE TABLE telegram_message_embeddings_gemma2(chat_id INTEGER,message_id INTEGER,status TEXT,embedding TEXT,embedding_model TEXT,PRIMARY KEY(chat_id,message_id))",
            "INSERT INTO telegram_user_profiles VALUES(1001,'Синтетический',NULL,'fixture_name')",
        ] {
            conn.execute(sql, ()).await?;
        }
        let snapshot = "c".repeat(64);
        conn.execute(
            "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9')",
            (snapshot.as_str(),),
        )
        .await?;
        // Every row shares the query token; default excludes forward, private,
        // deleted/spam, and unsent/null text jobs before the candidate page.
        for (
            chat,
            id,
            user,
            text,
            deleted,
            spam,
            is_forwarded,
            sender,
            auto,
            via,
            links,
            photo,
            voice,
            raw,
        ) in [
            (
                -1001234567890i64,
                1i64,
                Some(1001i64),
                Some("метка фотография"),
                None,
                None,
                0i64,
                None,
                0i64,
                Some(77i64),
                1i64,
                1i64,
                0i64,
                r#"{"private_key":"SECRET_RAW_SENTINEL"}"#,
            ),
            (
                -1001234567890,
                2,
                Some(1001),
                None,
                None,
                None,
                0,
                None,
                0,
                None,
                0,
                0,
                1,
                r#"{"private_key":"SECRET_RAW_SENTINEL"}"#,
            ),
            (
                -1001234567890,
                3,
                Some(1001),
                Some("метка пересылка"),
                None,
                None,
                1,
                None,
                0,
                None,
                0,
                0,
                0,
                r#"{"forward_origin":{"sender_user":{"username":"forward_fixture","other":"SECRET_RAW_SENTINEL"}}}"#,
            ),
            (
                -1001234567890,
                4,
                None,
                Some("метка авто"),
                None,
                None,
                0,
                None,
                1,
                None,
                0,
                0,
                0,
                r#"{"forward_origin":{"chat":{"title":"Synthetic Channel"}}}"#,
            ),
            (
                -1001234567890,
                5,
                Some(1001),
                Some("метка скрытая SECRET_HIDDEN_SENTINEL"),
                Some("2026-03-02T00:00:00Z"),
                None,
                0,
                None,
                0,
                None,
                0,
                0,
                1,
                "{}",
            ),
            (
                -1001234567890,
                6,
                Some(1001),
                Some("метка спам SECRET_HIDDEN_SENTINEL"),
                None,
                Some("2026-03-02T00:00:00Z"),
                0,
                None,
                0,
                None,
                0,
                0,
                0,
                "{}",
            ),
            (
                -1001234567890,
                7,
                None,
                Some("метка без автора SECRET_HIDDEN_SENTINEL"),
                None,
                None,
                0,
                None,
                0,
                None,
                0,
                0,
                0,
                "{}",
            ),
            (
                -1001234567890,
                8,
                Some(1001),
                None,
                None,
                None,
                0,
                None,
                0,
                None,
                0,
                0,
                1,
                "{}",
            ),
            (
                -1001234567890,
                9,
                None,
                Some("метка канал"),
                None,
                None,
                0,
                Some(-10042),
                0,
                None,
                0,
                0,
                0,
                r#"{"video_note":{},"live_photo":"malformed"}"#,
            ),
            (
                -1009999999999,
                10,
                Some(1001),
                Some("метка чужой SECRET_FOREIGN_SENTINEL"),
                None,
                None,
                0,
                None,
                0,
                None,
                0,
                0,
                0,
                "{}",
            ),
        ] {
            let date = if id == 2 {
                "2026-03-02T00:00:00Z"
            } else {
                "2026-03-01T00:00:00Z"
            };
            conn.execute("INSERT INTO telegram_messages VALUES(?1,?2,?3,?4,?5,NULL,?6,?7,?8,?9,?10,?11,?12,?13,0,0,0,?14,0,0,?15)",params_from_iter(vec![Value::Integer(chat),Value::Integer(id),user.map_or(Value::Null,Value::Integer),text.map_or(Value::Null,|s|Value::Text(s.into())),Value::Text(date.into()),deleted.map_or(Value::Null,|s|Value::Text(s.into())),spam.map_or(Value::Null,|s|Value::Text(s.into())),Value::Integer(is_forwarded),sender.map_or(Value::Null,Value::Integer),Value::Integer(auto),via.map_or(Value::Null,Value::Integer),Value::Integer(links),Value::Integer(photo),Value::Integer(voice),Value::Text(raw.into())])).await?;
        }
        // A thousand highly matching forwarded rows cannot displace the
        // three eligible default results. The forward filter may opt in
        // explicitly; the primary fixture author remains independently scoped.
        conn.execute("BEGIN IMMEDIATE", ()).await?;
        for id in 100..=1200i64 {
            conn.execute("INSERT INTO telegram_messages VALUES(-1001234567890,?1,1002,'метка метка метка','2026-03-03T00:00:00Z',NULL,NULL,NULL,1,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}')",(id,)).await?;
        }
        conn.execute("COMMIT", ()).await?;
        conn.execute("INSERT INTO voice_transcription_jobs VALUES(-1001234567890,2,'sent','метка речь','SECRET_RAW_ASR_SENTINEL','SECRET_FILE_SENTINEL'),(-1001234567890,8,'pending','метка SECRET_PENDING_SENTINEL','SECRET_RAW_ASR_SENTINEL','SECRET_FILE_SENTINEL'),(-1001234567890,5,'sent','SECRET_HIDDEN_SENTINEL',NULL,NULL)",()).await?;
        for (mid, body) in [
            (11i64, "weak semantic-only"),
            (12i64, "near-threshold semantic-only"),
        ] {
            conn.execute("INSERT INTO telegram_messages VALUES(-1001234567890,?1,1001,?2,'2026-03-04T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}')",(mid,body)).await?;
        }
        // A combined exact-model index should keep all eligible vectors, but
        // never vectorize hidden/foreign or transcript-only sources.
        let vector_text = |x: f32, y: f32| {
            let mut v = vec![0.0f32; 512];
            v[0] = x;
            v[1] = y;
            crate::features::memory::embedding::pgvector_literal_for_dimensions(&v, 512).unwrap()
        };
        let model_pin = "gemma2@fixture";
        conn.execute("BEGIN IMMEDIATE", ()).await?;
        for (chat, id, x, y) in [
            (-1001234567890i64, 1i64, 0.8f32, 0.6f32),
            (-1001234567890, 2, 1.0, 0.0),
            (-1001234567890, 3, 0.9, 0.4358899),
            (-1001234567890, 5, 1.0, 0.0),
            (-1001234567890, 6, 1.0, 0.0),
            (-1001234567890, 9, 0.7, 0.7141428),
            (-1009999999999, 10, 1.0, 0.0),
            (-1001234567890, 11, 0.59, (1.0f32 - 0.59f32 * 0.59).sqrt()),
            (-1001234567890, 12, 0.61, (1.0f32 - 0.61f32 * 0.61).sqrt()),
        ] {
            conn.execute(
                "INSERT INTO telegram_message_embeddings_gemma2 VALUES(?1,?2,'ready',?3,?4)",
                (chat, id, vector_text(x, y), model_pin),
            )
            .await?;
        }
        let strong = vector_text(1.0, 0.0);
        for id in 100..=1200i64 {
            conn.execute("INSERT INTO telegram_message_embeddings_gemma2 VALUES(-1001234567890,?1,'ready',?2,?3)",(id,strong.as_str(),model_pin)).await?;
        }
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        let pin = readiness::ShadowPin {
            instance_id: "public-fixture".into(),
            scope_chat_id: -1001234567890,
            snapshot_id: snapshot,
            capture_seq: 9,
            public_metadata: true,
            gemma2_model: Some(model_pin.into()),
            pg_lexical_profile: None,
        };
        let out = tmp.path().join("out");
        std::fs::create_dir(&out)?;
        let entries = readiness::prepare(vec![readiness::Source {
            pin: pin.clone(),
            audited_file: shadow,
            output_parent: out,
        }])
        .await?;
        let manifest = tmp.path().join("ready.json");
        std::fs::write(&manifest, serde_json::to_vec(&entries)?)?;
        let model =
            readiness::open_manifest(&manifest, "public-fixture", pin.scope_chat_id).await?;
        for mode in [MessageMatch::Literal, MessageMatch::FullText] {
            let mut req = request("метка", mode);
            req.sort = MessageSort::Oldest;
            let page = model.search_messages(&req, None).await?;
            assert_eq!(page.total_count, 3);
            let ids = page
                .messages
                .iter()
                .map(|message| message.message_id)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(ids, std::collections::BTreeSet::from([1, 2, 9]));
            req.has_photo = Some(true);
            req.has_links = Some(true);
            let photo = model.search_messages(&req, None).await?;
            assert_eq!(photo.total_count, 1);
            assert_eq!(photo.messages[0].message_id, 1);
            assert_eq!(photo.messages[0].via_bot_id, Some(77));
            assert_eq!(
                photo.messages[0].author_url.as_deref(),
                Some("https://t.me/fixture_name")
            );
            assert_eq!(
                photo.messages[0].message_url.as_deref(),
                Some("https://t.me/c/1234567890/1")
            );
            req.has_photo = None;
            req.has_links = None;
            req.has_voice = Some(true);
            req.date_from = Some(
                chrono::DateTime::parse_from_rfc3339("2026-03-02T00:00:00Z")?
                    .with_timezone(&chrono::Utc),
            );
            let voice = model.search_messages(&req, None).await?;
            assert_eq!(voice.total_count, 1);
            assert_eq!(voice.messages[0].message_id, 2);
            assert_eq!(voice.messages[0].text, "[медиа без текста]");
            assert_eq!(
                voice.messages[0].transcription.as_deref(),
                Some("метка речь")
            );
            req.has_voice = None;
            req.date_from = None;
            req.include_forwards = true;
            req.is_forwarded = Some(true);
            req.user_id = Some(1001);
            let fw = model.search_messages(&req, None).await?;
            assert_eq!(fw.total_count, 1);
            assert_eq!(fw.messages[0].message_id, 3);
            assert_eq!(
                fw.messages[0].forwarded_from.as_deref(),
                Some("forward_fixture")
            );
            req.is_forwarded = None;
            req.user_id = None;
            req.is_automatic_forward = Some(true);
            let auto = model.search_messages(&req, None).await?;
            assert_eq!(auto.total_count, 1);
            assert_eq!(auto.messages[0].message_id, 4);
            assert_eq!(
                auto.messages[0].forwarded_from.as_deref(),
                Some("Synthetic Channel")
            );
            req.include_forwards = false;
            req.is_automatic_forward = None;
            req.has_video_note = Some(true);
            req.has_live_photo = Some(false);
            req.has_media = Some(true);
            let channel = model.search_messages(&req, None).await?;
            assert_eq!(channel.total_count, 1);
            assert_eq!(channel.messages[0].message_id, 9);
        }
        let mut basis = vec![0.0f32; 512];
        basis[0] = 1.0;
        let prepared = crate::features::chat_read_api::service::PreparedSemantic::new(
            model_pin.into(),
            basis.clone(),
        )?;
        let mut semantic = request("метка", MessageMatch::Hybrid);
        let default = model.semantic_candidates(&semantic, &prepared).await?;
        assert_eq!(
            default
                .iter()
                .map(|candidate| candidate.message_id)
                .collect::<Vec<_>>(),
            [1, 9, 12]
        );
        assert!(
            (default[0].score - 0.8).abs() < 2e-6
                && (default[1].score - 0.7).abs() < 2e-6
                && (default[2].score - 0.61).abs() < 2e-6
        );
        semantic.include_forwards = true;
        semantic.is_forwarded = Some(true);
        semantic.user_id = Some(1001);
        let filtered = model.semantic_candidates(&semantic, &prepared).await?;
        assert_eq!(
            filtered
                .iter()
                .map(|candidate| candidate.message_id)
                .collect::<Vec<_>>(),
            [3]
        );
        semantic.user_id = Some(1002);
        let capped = model.semantic_candidates(&semantic, &prepared).await?;
        assert_eq!(
            capped.len(),
            crate::features::chat_read_api::service::MAX_SEMANTIC_CANDIDATES as usize
        );
        // Independent expected identity set/order for the tied unit vectors:
        // all 1,101 forwarded author-1002 rows are eligible, and the PG K cap
        // must retain exactly the newest 1,000. Every score is cosine(1,1).
        assert_eq!(
            capped
                .iter()
                .map(|candidate| candidate.message_id)
                .collect::<Vec<_>>(),
            (201..=1200).rev().collect::<Vec<_>>()
        );
        assert!(
            capped
                .iter()
                .all(|candidate| (candidate.score - 1.0).abs() < 2e-6)
        );
        let wrong = crate::features::chat_read_api::service::PreparedSemantic::new(
            "other-model".into(),
            basis,
        )?;
        assert!(model.semantic_candidates(&semantic, &wrong).await.is_err());
        let mut absent = model
            .conn
            .query(
                "SELECT length(embedding) FROM docs WHERE message_id IN (2,5,6)",
                (),
            )
            .await?;
        while let Some(row) = absent.next().await? {
            assert_eq!(row.get::<i64>(0)?, 0, "private/voice-only vector persisted");
        }
        drop(absent);
        let mut rows = model
            .conn
            .query(
                "SELECT text FROM docs UNION ALL SELECT public_facts FROM docs",
                (),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            assert!(
                !row.get::<String>(0)?.contains("SECRET_"),
                "private source bytes were copied"
            );
        }
        drop(rows);
        let mut false_pin = entries[0].clone();
        false_pin.pin.public_metadata = false;
        assert!(
            readiness::probe(&false_pin).await.is_err(),
            "capability downgrade must fail closed"
        );
        let mut wrong_pin = entries[0].clone();
        wrong_pin.pin.gemma2_model = Some("wrong-model".into());
        assert!(
            readiness::probe(&wrong_pin).await.is_err(),
            "Gemma2 pin mismatch must fail closed"
        );
        Ok(())
    }

    #[tokio::test]
    async fn native_bound_generation_rejects_changed_projected_facts_before_tool_reads()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let source_path = tmp.path().join("archive.db");
        let snapshot = "e".repeat(64);
        let scope = -1001234567890_i64;
        let db = Builder::new_local(source_path.to_str().context("test path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
            CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,first_name TEXT,last_name TEXT,username TEXT);
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,text TEXT,created_at TEXT,reply_to_message_id INTEGER,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL,sender_chat_id INTEGER,is_automatic_forward INTEGER NOT NULL,via_bot_id INTEGER,has_links INTEGER NOT NULL,has_photo INTEGER NOT NULL,has_video INTEGER NOT NULL,has_document INTEGER NOT NULL,has_audio INTEGER NOT NULL,has_voice INTEGER NOT NULL,has_sticker INTEGER NOT NULL,has_animation INTEGER NOT NULL,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE voice_transcription_jobs(chat_id INTEGER,message_id INTEGER,status TEXT,cleaned_text TEXT,raw_transcript TEXT,file_id TEXT,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_message_embeddings_gemma2(chat_id INTEGER,message_id INTEGER,status TEXT,embedding TEXT,embedding_model TEXT,PRIMARY KEY(chat_id,message_id));
            INSERT INTO telegram_user_profiles VALUES(10,'Fixture',NULL,'fixture'),(20,'Foreign',NULL,NULL);
            INSERT INTO telegram_messages VALUES
              (-1001234567890,1,10,'метка старая','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,1,0,0,0,0,0,0,'{}'),
              (-1001234567890,2,10,NULL,'2026-03-02T00:00:00Z',1,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,1,0,0,'{}'),
              (-1001234567890,3,10,'private sentinel','2026-03-03T00:00:00Z',NULL,'2026-03-04T00:00:00Z',NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}'),
              (-1009999999999,1,20,'foreign sentinel','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}');
            INSERT INTO voice_transcription_jobs VALUES(-1001234567890,2,'sent','метка речь','private raw','private file');
        "#).await?;
        conn.execute(
            "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9')",
            (snapshot.as_str(),),
        )
        .await?;
        let vector = |x: f32, y: f32| {
            let mut v = vec![0.0; 512];
            v[0] = x;
            v[1] = y;
            crate::features::memory::embedding::pgvector_literal_for_dimensions(&v, 512)
        };
        let original_vector = vector(1.0, 0.0)?;
        conn.execute("INSERT INTO telegram_message_embeddings_gemma2 VALUES(-1001234567890,1,'ready',?1,'fixture-model')",(original_vector.as_str(),)).await?;
        drop(conn);
        drop(db);
        let out = tmp.path().join("out");
        std::fs::create_dir(&out)?;
        let pin = readiness::ShadowPin {
            instance_id: "native-fixture".into(),
            scope_chat_id: scope,
            snapshot_id: snapshot,
            capture_seq: 9,
            public_metadata: true,
            gemma2_model: Some("fixture-model".into()),
            pg_lexical_profile: Some(readiness::PgSearchLexicalPin::fixture()),
        };
        let entries = readiness::prepare(vec![readiness::Source {
            pin: pin.clone(),
            audited_file: source_path.clone(),
            output_parent: out.clone(),
        }])
        .await?;
        let manifest = tmp.path().join("ready.json");
        std::fs::write(&manifest, serde_json::to_vec(&entries)?)?;
        // Simulates the runtime Database object that subsequent writers use.
        let native = Builder::new_local(source_path.to_str().context("test path")?)
            .build()
            .await?;
        #[cfg(feature = "turso-origin-audit")]
        {
            // Actual offline builder followed by repeated read-only reopen
            // on the same closed index. Metadata is never inserted again.
            let out = tmp.path().join("prepared-index");
            std::fs::create_dir(&out)?;
            let generation = readiness::build_checked_prepared_index(&native, &out, &pin).await?;
            let digest = generation
                .native_content_digest
                .as_deref()
                .context("missing test content digest")?;
            let closed = || -> anyhow::Result<_> {
                let mut files = std::collections::BTreeMap::new();
                let parent = generation
                    .index_path
                    .parent()
                    .context("missing index parent")?;
                for entry in std::fs::read_dir(parent)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    anyhow::ensure!(
                        name == "search.db" || name == "search.db-wal",
                        "unexpected closed index sidecar"
                    );
                    let bytes = std::fs::read(entry.path())?;
                    files.insert(name, bytes);
                }
                anyhow::ensure!(
                    files.contains_key(std::ffi::OsStr::new("search.db")),
                    "missing closed index"
                );
                Ok(files)
            };
            let before = closed()?;
            readiness::verify_checked_prepared_index(&native, &generation.index_path, &pin, digest)
                .await?;
            assert_eq!(closed()?, before);
            readiness::verify_checked_prepared_index(&native, &generation.index_path, &pin, digest)
                .await?;
            assert_eq!(closed()?, before);
            assert!(
                readiness::verify_checked_prepared_index(
                    &native,
                    &generation.index_path,
                    &pin,
                    &"0".repeat(64)
                )
                .await
                .is_err()
            );
            assert_eq!(closed()?, before);
        }
        let model =
            readiness::open_native_manifest(&manifest, "native-fixture", scope, &native).await?;
        let req = request("метка", MessageMatch::Literal);
        let before = model.search_native_messages(&native, &req).await?;
        assert_eq!(before.total_count, 2);
        let writer = native.connect()?;
        // Changes only to foreign rows or intentionally hidden raw fields
        // cannot change the authorised projected facts.
        writer
            .execute(
                "UPDATE telegram_messages SET text='foreign changed' WHERE chat_id=-1009999999999",
                (),
            )
            .await?;
        writer.execute("UPDATE telegram_messages SET text='hidden changed' WHERE chat_id=-1001234567890 AND message_id=3",()).await?;
        writer.execute("UPDATE voice_transcription_jobs SET raw_transcript='private changed' WHERE chat_id=-1001234567890",()).await?;
        assert_eq!(model.search_native_messages(&native, &req).await?, before);
        // Same row count, same original imported capture watermark. Verify
        // each public fact lane and restore it independently. Repeated errors
        // must not retain a source transaction that blocks subsequent writes.
        for (change, restore) in [
            (
                "UPDATE telegram_messages SET text='метка новая' WHERE chat_id=-1001234567890 AND message_id=1",
                "UPDATE telegram_messages SET text='метка старая' WHERE chat_id=-1001234567890 AND message_id=1",
            ),
            (
                "UPDATE telegram_user_profiles SET username='updated' WHERE telegram_user_id=10",
                "UPDATE telegram_user_profiles SET username='fixture' WHERE telegram_user_id=10",
            ),
            (
                "UPDATE voice_transcription_jobs SET cleaned_text='метка исправленная' WHERE chat_id=-1001234567890",
                "UPDATE voice_transcription_jobs SET cleaned_text='метка речь' WHERE chat_id=-1001234567890",
            ),
            (
                "UPDATE telegram_messages SET reply_to_message_id=3 WHERE chat_id=-1001234567890 AND message_id=2",
                "UPDATE telegram_messages SET reply_to_message_id=1 WHERE chat_id=-1001234567890 AND message_id=2",
            ),
            (
                "UPDATE telegram_messages SET is_forwarded=1 WHERE chat_id=-1001234567890 AND message_id=1",
                "UPDATE telegram_messages SET is_forwarded=0 WHERE chat_id=-1001234567890 AND message_id=1",
            ),
            (
                "UPDATE telegram_messages SET has_photo=0 WHERE chat_id=-1001234567890 AND message_id=1",
                "UPDATE telegram_messages SET has_photo=1 WHERE chat_id=-1001234567890 AND message_id=1",
            ),
            (
                "UPDATE telegram_messages SET spam_marked_at='2026-03-03T00:00:00Z' WHERE chat_id=-1001234567890 AND message_id=1",
                "UPDATE telegram_messages SET spam_marked_at=NULL WHERE chat_id=-1001234567890 AND message_id=1",
            ),
            (
                "UPDATE telegram_messages SET deleted_by_bot_at='2026-03-03T00:00:00Z' WHERE chat_id=-1001234567890 AND message_id=1",
                "UPDATE telegram_messages SET deleted_by_bot_at=NULL WHERE chat_id=-1001234567890 AND message_id=1",
            ),
            (
                "UPDATE telegram_messages SET message_id=4 WHERE chat_id=-1001234567890 AND message_id=3",
                "UPDATE telegram_messages SET message_id=3 WHERE chat_id=-1001234567890 AND message_id=4",
            ),
            (
                "UPDATE _turso_migration_meta SET value='10' WHERE key='last_change_seq'",
                "UPDATE _turso_migration_meta SET value='9' WHERE key='last_change_seq'",
            ),
        ] {
            writer.execute(change, ()).await?;
            assert!(
                model.search_native_messages(&native, &req).await.is_err(),
                "changed fact should refuse stale generation"
            );
            writer.execute(restore, ()).await?;
            assert_eq!(model.search_native_messages(&native, &req).await?, before);
        }
        writer.execute("UPDATE telegram_message_embeddings_gemma2 SET embedding=?1 WHERE chat_id=-1001234567890",(vector(0.0,1.0)?,)).await?;
        assert!(model.verify_native_source(&native).await.is_err());
        writer.execute("UPDATE telegram_message_embeddings_gemma2 SET embedding=?1 WHERE chat_id=-1001234567890",(original_vector.as_str(),)).await?;
        model.verify_native_source(&native).await?;
        // Extra final row must be rejected even when every previous row matches.
        writer.execute("INSERT INTO telegram_messages SELECT chat_id,99,user_id,text,created_at,reply_to_message_id,deleted_by_bot_at,spam_marked_at,is_forwarded,sender_chat_id,is_automatic_forward,via_bot_id,has_links,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,raw_json FROM telegram_messages WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        assert!(model.verify_native_source(&native).await.is_err());
        writer
            .execute(
                "DELETE FROM telegram_messages WHERE chat_id=-1001234567890 AND message_id=99",
                (),
            )
            .await?;
        model.verify_native_source(&native).await?;
        writer
            .execute(
                "DELETE FROM telegram_messages WHERE chat_id=-1001234567890 AND message_id=3",
                (),
            )
            .await?;
        assert!(model.verify_native_source(&native).await.is_err());
        assert!(
            readiness::open_native_manifest(&manifest, "native-fixture", scope, &native)
                .await
                .is_err()
        );
        assert!(
            readiness::open_native_manifest(&manifest, "native-fixture", scope - 1, &native)
                .await
                .is_err()
        );

        // Full same-handle rebuild: old reader remains immutable but refuses
        // new source facts. Source capture sequence is deliberately unchanged;
        // the native exact content digest distinguishes successive generations.
        let publisher =
            readiness::NativeSearchPublisher::new(native.clone(), pin.clone(), &out, &manifest)?;
        writer.execute("UPDATE telegram_messages SET text='новая версия' WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        let first = publisher.refresh().await?;
        assert_eq!(
            (
                first.snapshot_id.as_str(),
                first.capture_seq,
                first.message_count
            ),
            (pin.snapshot_id.as_str(), 9, 2)
        );
        assert!(
            entries[0].index_file.is_file(),
            "old immutable generation retained"
        );
        assert_ne!(first.index_file, entries[0].index_file);
        assert!(model.search_native_messages(&native, &req).await.is_err());
        let current = publisher.open_current().await?;
        assert_eq!(
            current
                .search_native_messages(&native, &req)
                .await?
                .total_count,
            1
        );
        let revised = request("новая версия", MessageMatch::Literal);
        assert_eq!(
            current
                .search_native_messages(&native, &revised)
                .await?
                .total_count,
            1
        );

        // A bad projection must never switch the manifest or remove the
        // previous audited generation. Restore the source fact and rebuild
        // to the same exact digest, but a fresh generation file.
        let published = std::fs::read(&manifest)?;
        writer.execute("UPDATE telegram_messages SET raw_json='not-json' WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        assert!(publisher.refresh().await.is_err());
        assert_eq!(std::fs::read(&manifest)?, published);
        assert!(first.index_file.is_file());
        assert!(publisher.open_current().await.is_err());
        writer.execute("UPDATE telegram_messages SET raw_json='{}' WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        let second = publisher.refresh().await?;
        assert_eq!(second.content_digest, first.content_digest);
        assert_ne!(second.index_file, first.index_file);

        writer.execute("UPDATE voice_transcription_jobs SET cleaned_text='новая версия' WHERE chat_id=-1001234567890 AND message_id=2",()).await?;
        let third = publisher.refresh().await?;
        assert_ne!(third.content_digest, second.content_digest);
        assert_eq!(third.capture_seq, second.capture_seq);
        assert!(current.search_native_messages(&native, &req).await.is_err());
        let newest = publisher.open_current().await?;
        assert_eq!(
            newest
                .search_native_messages(&native, &req)
                .await?
                .total_count,
            0
        );
        assert_eq!(
            newest
                .search_native_messages(&native, &revised)
                .await?
                .total_count,
            2
        );
        // Native envelope cannot be downgraded to legacy imported manifest
        // or switched to a mismatched declared digest.
        let mut envelope: serde_json::Value = serde_json::from_slice(&std::fs::read(&manifest)?)?;
        let tampered = tmp.path().join("tampered.json");
        std::fs::write(
            &tampered,
            serde_json::to_vec(&vec![envelope["entry"].clone()])?,
        )?;
        assert!(
            readiness::open_native_manifest(&tampered, "native-fixture", scope, &native)
                .await
                .is_err()
        );
        envelope["content_digest"] = serde_json::json!("0".repeat(64));
        std::fs::write(&tampered, serde_json::to_vec(&envelope)?)?;
        assert!(
            readiness::open_native_manifest(&tampered, "native-fixture", scope, &native)
                .await
                .is_err()
        );

        // Explicit post-audit activation on this same handle. It performs
        // full compare before/after installing the transaction program.
        let gate = readiness::activate_native_revision(native.clone(), &pin, &manifest).await?;
        assert_eq!(gate.current().await?.revision(), 0);
        let revision_publisher = readiness::NativeSearchPublisher::new_revision(
            gate.clone(),
            pin.clone(),
            &out,
            &manifest,
        )?;
        let first_revision = revision_publisher.refresh().await?;
        let initial_token = first_revision
            .revision_token
            .context("missing generation revision token")?;
        assert_eq!(initial_token.revision(), 0);
        assert_eq!(first_revision.content_digest, third.content_digest);
        let revision_reader = revision_publisher.open_revision_current().await?;
        assert_eq!(
            revision_reader.search_messages(&revised).await?.total_count,
            2
        );
        // A v2 manifest or publisher cannot silently fall back/downgrade.
        assert!(publisher.open_current().await.is_err());
        assert!(publisher.refresh().await.is_err());
        assert!(revision_publisher.open_current().await.is_err());
        assert!(
            readiness::open_native_manifest(&manifest, "native-fixture", scope, &native)
                .await
                .is_err()
        );

        // True rollback keeps token and current reader valid. A matching
        // no-op UPDATE increments conservatively even though digest is equal;
        // the cheap reader refuses stale generation without O(N) fallback.
        writer.execute("BEGIN IMMEDIATE", ()).await?;
        writer.execute("UPDATE telegram_messages SET text='rollback revision' WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        writer.execute("ROLLBACK", ()).await?;
        assert_eq!(gate.current().await?, initial_token);
        assert_eq!(
            revision_reader.search_messages(&revised).await?.total_count,
            2
        );
        writer.execute("UPDATE telegram_messages SET text=text WHERE chat_id=-1001234567890 AND message_id=1",()).await?;
        assert_eq!(gate.current().await?.revision(), 1);
        assert!(revision_reader.search_messages(&revised).await.is_err());
        let next = revision_publisher.refresh().await?;
        assert_eq!(next.content_digest, first_revision.content_digest);
        assert_eq!(next.revision_token.context("new token")?.revision(), 1);
        let current = revision_publisher.open_revision_current().await?;
        assert_eq!(current.search_messages(&revised).await?.total_count, 2);

        // Manifest-token forging/removal cannot select a revision-aware
        // generation, even with correct content digest and scope.
        let mut v2: serde_json::Value = serde_json::from_slice(&std::fs::read(&manifest)?)?;
        assert_eq!(v2["version"], serde_json::json!(2));
        assert_eq!(
            v2["revision_token"]["program_sha256"]
                .as_str()
                .context("program fingerprint")?
                .len(),
            64
        );
        v2["revision_token"]["revision"] = serde_json::json!(0);
        std::fs::write(&tampered, serde_json::to_vec(&v2)?)?;
        let tampered_publisher = readiness::NativeSearchPublisher::new_revision(
            gate.clone(),
            pin.clone(),
            &out,
            &tampered,
        )?;
        assert!(tampered_publisher.open_revision_current().await.is_err());

        // Reopening verified program provenance and exact initial content
        // proof after a runtime reconstruction retains the current token.
        let reopened = std::sync::Arc::new(
            crate::features::search_turso::native_revision::RevisionGate::open(
                native.clone(),
                &pin.snapshot_id,
                pin.capture_seq,
            )
            .await?,
        );
        let restarted =
            readiness::NativeSearchPublisher::new_revision(reopened, pin.clone(), &out, &manifest)?;
        assert_eq!(
            restarted
                .open_revision_current()
                .await?
                .search_messages(&revised)
                .await?
                .total_count,
            2
        );
        writer.execute("UPDATE voice_transcription_jobs SET cleaned_text='later voice' WHERE chat_id=-1001234567890 AND message_id=2",()).await?;
        assert!(current.search_messages(&revised).await.is_err());
        assert!(restarted.open_revision_current().await.is_err());
        let final_receipt = restarted.refresh().await?;
        assert_ne!(final_receipt.content_digest, next.content_digest);
        let final_reader = restarted.open_revision_current().await?;
        assert_eq!(final_reader.search_messages(&revised).await?.total_count, 1);
        // Drop one central invalidation trigger: even a still-identical
        // current index refuses a cheap read; no silent requalification.
        writer
            .execute(
                "DROP TRIGGER _anatase_native_search_revision_v1_telegram_messages_upd",
                (),
            )
            .await?;
        assert!(final_reader.search_messages(&revised).await.is_err());
        Ok(())
    }

    async fn model() -> TursoSearchReadModel {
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
        // Pinned native tokenizer, not SQLite FTS5 or fallback scan.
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
    async fn native_ru_stem_returns_inflections_after_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("stem.db");
        let p = db_path.to_str().unwrap();
        let m = TursoSearchReadModel::open(p, -1001).await.unwrap();
        assert_eq!(m.lexical_mode, LexicalMode::NativeRuStem);
        m.index_batch(
            &[
                doc(-1001, 1, "Отчёт про ёлку", 1, vec![]),
                doc(-1001, 2, "Отчёт про море", 2, vec![]),
            ],
            2,
        )
        .await
        .unwrap();
        drop(m);
        let reopened = TursoSearchReadModel::open(p, -1001).await.unwrap();
        let native = reopened
            .search_messages(&request("ёлка", MessageMatch::FullText), None)
            .await
            .unwrap();
        let literal = reopened
            .search_messages(&request("ёлка", MessageMatch::Literal), None)
            .await
            .unwrap();
        assert_eq!(
            native
                .messages
                .iter()
                .map(|m| m.message_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert!(literal.messages.is_empty());
    }

    #[tokio::test]
    async fn scope_deletion_and_spam_apply_before_native_candidate_cap() {
        let m = model().await;
        // Test the query boundary independently of IndexDoc adapter. Each
        // ineligible bucket alone can exhaust the lexical 1000-row cap.
        m.conn.execute(
            "WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<1010)
             INSERT INTO docs(logical_key,chat_id,message_id,author_name,text,folded_text,created_at,source_seq,deleted)
             SELECT '!other-' || i,-2002,2000+i,'synthetic','метка','метка','2026-01-01',1,0 FROM seq
             UNION ALL
             SELECT '!blocked-' || i,-1001,4000+i,'synthetic','метка','метка','2026-01-01',1,1 FROM seq",
            (),
        ).await.unwrap();
        let mut spam = doc(-1001, 6, "метка", 1, vec![1.0, 0.0]);
        spam.spam_marked = true;
        let mut deleted = doc(-1001, 7, "метка", 1, vec![1.0, 0.0]);
        deleted.deleted = true;
        m.index_batch(
            &[spam, deleted, doc(-1001, 8, "метка", 2, vec![1.0, 0.0])],
            3,
        )
        .await
        .unwrap();
        for mode in [
            MessageMatch::FullText,
            MessageMatch::Hybrid,
            MessageMatch::Literal,
        ] {
            let page = m
                .search_messages(&request("метка", mode), Some(&[1.0, 0.0]))
                .await
                .unwrap();
            assert_eq!(
                page.messages
                    .iter()
                    .map(|m| m.message_id)
                    .collect::<Vec<_>>(),
                vec![8]
            );
        }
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

    #[tokio::test]
    async fn hybrid_pages_materialize_old_ranked_keys_before_counting() -> anyhow::Result<()> {
        let m = model().await;
        m.index_batch(&[doc(-1001, 1, "старейшаяметка", 1, vec![1.0, 0.0])], 2)
            .await?;
        m.conn.execute(
            "WITH RECURSIVE seq(i) AS (VALUES(2) UNION ALL SELECT i+1 FROM seq WHERE i<10001)
             INSERT INTO docs(logical_key,chat_id,message_id,author_name,text,folded_text,created_at,source_seq,deleted)
             SELECT 'new-' || i,-1001,i,'synthetic','другое','другое','2026-01-01',1,0 FROM seq",
            (),
        ).await?;
        let mut req = request("старейшаяметка", MessageMatch::Hybrid);
        req.limit = 1;
        let first = m.search_messages(&req, None).await?;
        assert_eq!(first.total_count, 1);
        assert_eq!(
            first
                .messages
                .iter()
                .map(|m| m.message_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert!(!first.has_more);
        assert_eq!(first.next_offset, None);
        assert!(first.scan_limit_reached);
        // Add another matching row and prove strict progress, with neither
        // repeated offsets nor skipped materialized candidates.
        m.index_batch(&[doc(-1001, 10002, "старейшаяметка", 1, vec![1.0, 0.0])], 3)
            .await?;
        let first = m.search_messages(&req, None).await?;
        assert_eq!(first.total_count, 2);
        let next = first.next_offset.expect("second ranked result");
        assert!(next > req.offset);
        req.offset = next;
        let second = m.search_messages(&req, None).await?;
        assert_eq!(second.total_count, 2);
        assert_eq!(first.messages.len(), 1);
        assert_eq!(second.messages.len(), 1);
        assert_ne!(first.messages[0].message_id, second.messages[0].message_id);
        assert_eq!(second.next_offset, None);
        assert!(!second.has_more);
        Ok(())
    }

    #[tokio::test]
    async fn hybrid_materialization_chunk_boundaries_preserve_exact_keys() -> anyhow::Result<()> {
        let m = model().await;
        let cases = [
            ("небосвод", 0),
            ("калина", 1),
            ("тополь", 255),
            ("ромашка", 256),
            ("фиалка", 257),
            ("геодезия", 513),
        ];
        let docs: Vec<_> = (1..=513)
            .map(|id| {
                let text = cases
                    .iter()
                    .filter(|(_, n)| id <= *n)
                    .map(|(word, _)| *word)
                    .collect::<Vec<_>>()
                    .join(" ");
                doc(-1001, id, &text, i64::from(id), vec![1.0, 0.0])
            })
            .collect();
        let progress = m.index_batch(&docs, docs.len()).await?;
        assert_eq!(progress.applied, docs.len());
        for (word, expected) in cases {
            let mut req = request(word, MessageMatch::Hybrid);
            req.limit = 50;
            let mut seen = std::collections::BTreeSet::new();
            loop {
                let page = m.search_messages(&req, None).await?;
                assert_eq!(page.total_count, i64::from(expected), "{word}");
                for message in &page.messages {
                    assert!(seen.insert(message.message_id), "duplicate for {word}");
                }
                match page.next_offset {
                    Some(next) => {
                        assert!(page.has_more);
                        assert_eq!(next, req.offset + page.messages.len() as i64);
                        assert!(next > req.offset);
                        req.offset = next;
                    }
                    None => {
                        assert!(!page.has_more);
                        break;
                    }
                }
            }
            assert_eq!(seen, (1..=expected).collect(), "{word}");
        }
        Ok(())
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

    #[test]
    fn exact_match_keeps_phrase_order_punctuation_and_word_boundaries() {
        for (text, query, literal, whole) in [
            ("ОЛЯ, что ты сделала!", "оля, что ты сделала", true, true),
            ("оля что ты сделала", "оля, что ты сделала", false, false),
            ("оля, ты что сделала", "оля, что ты сделала", false, false),
            ("преоля, что ты сделала", "оля, что ты сделала", true, false),
            ("оля, что ты сделала_", "оля, что ты сделала", true, false),
            ("оля,  что ты сделала", "оля, что ты сделала", false, false),
            ("ЁЛКА", "ёлка", true, true),
            ("елка", "ёлка", false, false),
            ("Rust 1.85!", "rust 1.85", true, true),
            ("Rust 1x85", "rust 1.85", false, false),
            ("xa a a", "a a", true, true), // first occurrence fails boundary; overlap still matches
            ("_abc", "abc", true, false),
            ("abc2", "abc", true, false),
        ] {
            assert_eq!(
                exact_text_matches(text, query, false),
                literal,
                "literal {text:?}/{query:?}"
            );
            assert_eq!(
                exact_text_matches(text, query, true),
                whole,
                "whole word {text:?}/{query:?}"
            );
        }
    }

    const DIRECTIONAL_CASES: &[(&str, &str, bool, bool)] = &[
        ("ΟΣ", "ος", false, true),
        ("ος", "ΟΣ", false, false),
        ("Σ", "ς", false, true),
        ("ς", "Σ", false, false),
        ("σ", "ς", false, false),
        ("ς", "σ", false, false),
        ("i", "İ", true, true),
        ("İ", "i", true, false),
        ("I", "ı", false, true),
        ("ı", "I", false, false),
        ("k", "K", true, true),
        ("K", "k", true, false),
        ("S", "ſ", false, true),
        ("ſ", "S", false, false),
        ("ǅ", "ǅ", true, false),
        ("Ǆ", "ǅ", true, true),
        ("ǆ", "ǅ", true, true),
        ("word²", "word", true, true),
        ("word٣", "word", true, false),
        ("a_word", "word", true, false),
        ("word_", "word", true, false),
        ("ёж", "еж", false, false),
        ("Rust 1.85!", "rust 1.85", true, true),
        ("Rust 1x85", "rust 1.85", false, false),
        ("xa a a", "a a", true, true),
        ("ОЛЯ, что ты сделала!", "оля, что ты сделала", true, true),
    ];

    #[test]
    fn pinned_exact_matcher_preserves_directional_regex_cases() {
        let profile = readiness::PgSearchLexicalPin::fixture().verify().unwrap();
        for &(text, query, literal, whole) in DIRECTIONAL_CASES {
            assert_eq!(
                PinnedExactMatcher::new(profile, query, false).matches(text),
                literal,
                "literal {text:?}/{query:?}"
            );
            assert_eq!(
                PinnedExactMatcher::new(profile, query, true).matches(text),
                whole,
                "whole {text:?}/{query:?}"
            );
        }
    }

    #[tokio::test]
    async fn pinned_locale_generation_cannot_downgrade_or_open_writer() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let shadow = tmp.path().join("shadow.db");
        let snapshot = "c".repeat(64);
        let db = Builder::new_local(shadow.to_str().unwrap()).build().await?;
        let conn = db.connect()?;
        for sql in [
            "CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, username TEXT)",
            "CREATE TABLE telegram_messages(chat_id INTEGER, message_id INTEGER, user_id INTEGER, text TEXT, created_at TEXT, reply_to_message_id INTEGER, deleted_by_bot_at TEXT, spam_marked_at TEXT, is_forwarded INTEGER NOT NULL, sender_chat_id INTEGER, is_automatic_forward INTEGER NOT NULL, PRIMARY KEY(chat_id,message_id))",
            "INSERT INTO telegram_user_profiles VALUES(1001,'Синтетический',NULL,'fixture')",
        ] {
            conn.execute(sql, ()).await?;
        }
        conn.execute(
            "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9')",
            (snapshot.as_str(),),
        )
        .await?;
        for (mid, text) in [
            (1_i64, "ΟΣ"),
            (2, "ος"),
            (3, "İ"),
            (4, "i"),
            (5, "word²"),
            (6, "word٣"),
            (7, "ǅ"),
            (8, "Ǆ"),
            (9, "ǆ"),
        ] {
            conn.execute("INSERT INTO telegram_messages VALUES(-1001,?1,1001,?2,'2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0)",(mid,text)).await?;
        }
        conn.execute("INSERT INTO telegram_messages VALUES(-2002,1,1001,'word²','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0),(-1001,10,1001,'word²','2026-03-01T00:00:00Z',NULL,'2026-03-02T00:00:00Z',NULL,0,NULL,0)",()).await?;
        drop(conn);
        drop(db);
        let output = tmp.path().join("out");
        std::fs::create_dir(&output)?;
        let pin = readiness::ShadowPin {
            instance_id: "locale-fixture".into(),
            scope_chat_id: -1001,
            snapshot_id: snapshot,
            capture_seq: 9,
            public_metadata: false,
            gemma2_model: None,
            pg_lexical_profile: Some(readiness::PgSearchLexicalPin::fixture()),
        };
        let entries = readiness::prepare(vec![readiness::Source {
            pin: pin.clone(),
            audited_file: shadow,
            output_parent: output,
        }])
        .await?;
        let manifest = tmp.path().join("manifest.json");
        std::fs::write(&manifest, serde_json::to_vec(&entries)?)?;
        let read = readiness::open_manifest(&manifest, "locale-fixture", -1001).await?;
        assert!(read.exact_locale_verified());
        for (query, mode, expected) in [
            ("ος", MessageMatch::Literal, vec![2]),
            ("ος", MessageMatch::WholeWord, vec![2, 1]),
            ("ΟΣ", MessageMatch::WholeWord, vec![1]),
            ("i", MessageMatch::Literal, vec![4, 3]),
            ("i", MessageMatch::WholeWord, vec![4]),
            ("word", MessageMatch::Literal, vec![6, 5]),
            ("word", MessageMatch::WholeWord, vec![5]),
            ("ǅ", MessageMatch::Literal, vec![9, 8, 7]),
            ("ǅ", MessageMatch::WholeWord, vec![9, 8]),
        ] {
            let req = request(query, mode);
            let page = read.search_messages(&req, None).await?;
            assert_eq!(page.total_count, expected.len() as i64);
            assert_eq!(
                page.messages
                    .iter()
                    .map(|message| message.message_id)
                    .collect::<Vec<_>>(),
                expected
            );
            let metric = compare::compare(&read, &req, &page).await?.unwrap();
            assert_eq!(metric.exact_locale_verified, Some(true));
        }
        drop(read);
        assert!(
            TursoSearchReadModel::open(entries[0].index_file.to_str().unwrap(), -1001)
                .await
                .is_err()
        );
        let mut missing = entries[0].clone();
        missing.pin.pg_lexical_profile = None;
        let mut changed = entries[0].clone();
        changed
            .pin
            .pg_lexical_profile
            .as_mut()
            .unwrap()
            .uppercase_fingerprint = "wrong".into();
        let mut recorded = entries[0].clone();
        recorded
            .pin
            .pg_lexical_profile
            .as_mut()
            .unwrap()
            .collation_version = None;
        let mut stale = entries[0].clone();
        stale.pin.capture_seq += 1;
        for bad in [missing, changed, recorded, stale] {
            std::fs::write(&manifest, serde_json::to_vec(&vec![bad])?)?;
            assert!(
                readiness::open_manifest(&manifest, "locale-fixture", -1001)
                    .await
                    .is_err()
            );
        }
        Ok(())
    }

    #[ignore = "requires production-compatible disposable loopback PG database anatase_shadow_probe"]
    #[tokio::test]
    async fn verified_pg16_directional_regex_matches_exact_profile() -> anyhow::Result<()> {
        let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&url)?;
        anyhow::ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "synthetic loopback fixture required"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await?;
        let observed =
            crate::features::lexical_profile::probe_synthetic_pg_profile(&pool, true).await?;
        let pin = readiness::PgSearchLexicalPin::from_synthetic_observation(&observed)?;
        let profile = pin.verify()?;
        for &(text, query, literal, whole) in DIRECTIONAL_CASES {
            let pattern = crate::features::chat_read_api::service::whole_word_pattern(query);
            let pg: (bool, bool) = sqlx::query_as(
                "select position(lower($2::text) in lower($1::text))>0,$1::text~*$3::text",
            )
            .bind(text)
            .bind(query)
            .bind(pattern)
            .fetch_one(&pool)
            .await?;
            assert_eq!(
                pg,
                (literal, whole),
                "independent PG directional oracle {text:?}/{query:?}"
            );
            assert_eq!(
                (
                    PinnedExactMatcher::new(profile, query, false).matches(text),
                    PinnedExactMatcher::new(profile, query, true).matches(text)
                ),
                pg,
                "native directional mismatch"
            );
        }
        // Weighted cross-product of original/lower/upper variants and word
        // boundary characters. Query patterns contain literals only, not a
        // user-supplied arbitrary expression. PG supplies actual regex oracle.
        let points = [
            0x41, 0x61, 0x130, 0x131, 0x17F, 0x1C4, 0x1C5, 0x1C6, 0x3A3, 0x3C2, 0x3C3, 0x401,
            0x451, 0x212A, 0x212B, 0x24B6, 0x24D0, 0x10400, 0x10428, 0x1E9E, 0xDF, 0x1C80, 0x10A0,
            0x10D0,
        ];
        let mut weighted = 0;
        for cp in points {
            let c = char::from_u32(cp).unwrap();
            let (lo, up) = profile.pattern_cases(c);
            for pat in [c, lo, up] {
                let query = pat.to_string();
                let pattern = crate::features::chat_read_api::service::whole_word_pattern(&query);
                for actual in [c, lo, up] {
                    for surrounding in ["", "_", "²", "٣", "\u{345}", " "] {
                        let body = format!("{surrounding}{actual}{surrounding}");
                        let pg:(bool,bool)=sqlx::query_as("select position(lower($2::text) in lower($1::text))>0,$1::text~*$3::text").bind(&body).bind(&query).bind(&pattern).fetch_one(&pool).await?;
                        assert_eq!(
                            (
                                PinnedExactMatcher::new(profile, &query, false).matches(&body),
                                PinnedExactMatcher::new(profile, &query, true).matches(&body)
                            ),
                            pg,
                            "weighted U+{cp:04X} directional boundary"
                        );
                        weighted += 1;
                    }
                }
            }
        }
        eprintln!(
            "verified PG16 exact directional pairs={} weighted={} lower_fp={} upper_fp={}",
            DIRECTIONAL_CASES.len(),
            weighted,
            pin.lexical_fingerprint,
            pin.uppercase_fingerprint
        );
        Ok(())
    }

    #[ignore = "requires disposable loopback PG database anatase_shadow_probe"]
    #[tokio::test]
    async fn exact_unicode_differential_reports_postgres_collation() -> anyhow::Result<()> {
        let database_url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "synthetic loopback fixture required"
        );
        use sqlx::Connection;
        let mut pg = sqlx::PgConnection::connect(&database_url).await?;
        let locale: (String, String) = sqlx::query_as(
            "select datcollate,datctype from pg_database where datname=current_database()",
        )
        .fetch_one(&mut pg)
        .await?;
        eprintln!("fixture locale: {:?}", locale);
        let cases = [
            // Russian and ASCII are the explicit pilot contract.
            ("ru_case", "ЁЛКА", "ёлка", true),
            ("ru_yo_distinct", "елка", "ёлка", true),
            ("ru_underscore", "слово_тест", "слово", true),
            (
                "ru_phrase_punctuation",
                "ОЛЯ, что ты сделала!",
                "оля, что ты сделала",
                true,
            ),
            (
                "ru_missing_punctuation",
                "оля что ты сделала",
                "оля, что ты сделала",
                true,
            ),
            ("ascii_overlap", "xa a a", "a a", true),
            ("ascii_regex_literal", "Rust 1.85!", "rust 1.85", true),
            ("ascii_underscore", "_word", "word", true),
            ("ascii_digit", "word2", "word", true),
            ("emoji_boundary", "🙂слово🙂", "слово", true),
            ("combining_boundary", "слово\u{301}", "слово", false),
            ("combining_preceding", "\u{301}слово", "слово", false),
            ("canonical_distinction", "é", "e\u{301}", false),
            ("greek_sigma_medial", "ΟΣ", "οσ", false),
            ("greek_sigma_final", "ΟΣ", "ος", false),
            ("greek_final_vs_medial", "ς", "σ", false),
            ("greek_sigma_upper", "Σ", "ς", false),
            ("turkish_dotted", "İ", "i", false),
            ("turkish_reverse", "i", "İ", false),
            ("turkish_dotless", "I", "ı", false),
            ("german_expansion", "ß", "ss", false),
            ("german_uppercase", "ẞ", "ß", false),
            ("long_s", "ſ", "s", false),
            ("arabic_numeric_boundary", "word١", "word", false),
            ("unicode_number_boundary", "word²", "word", false),
            ("joiner_boundary", "word\u{200d}", "word", false),
        ];
        let mut literal_mismatches = Vec::new();
        let mut whole_mismatches = Vec::new();
        for (label, text, query, pilot) in cases {
            let query = anatase_engine_api::normalized_query(query).unwrap();
            let pattern = crate::features::chat_read_api::service::whole_word_pattern(&query);
            let expected: (bool, bool) = sqlx::query_as(
                "select position(lower($2::text) in lower($1::text))>0,$1::text ~* $3::text",
            )
            .bind(text)
            .bind(&query)
            .bind(pattern)
            .fetch_one(&mut pg)
            .await?;
            let needle = query.to_lowercase();
            let actual = (
                exact_text_matches(text, &needle, false),
                exact_text_matches(text, &needle, true),
            );
            if expected.0 != actual.0 {
                literal_mismatches.push(label);
            }
            if expected.1 != actual.1 {
                whole_mismatches.push(label);
            }
            if pilot {
                assert_eq!(expected, actual, "pilot case {label}");
            }
        }
        // Exploratory outside the pilot: visibly report measured mismatches
        // without changing production locale/casefold semantics for one DB.
        eprintln!(
            "unicode cases={} literal_mismatches={:?} whole_word_mismatches={:?}",
            cases.len(),
            literal_mismatches,
            whole_mismatches
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_phrase_pages_normalize_query_and_keep_pg_ties() -> anyhow::Result<()> {
        let m = model().await;
        let mut docs = vec![];
        for (id, text) in [
            (1, "ОЛЯ, что ты сделала!"),
            (2, "оля что ты сделала"),
            (3, "преоля, что ты сделала"),
            (4, "оля, что ты сделала_"),
            (5, "оля, ты что сделала"),
            (6, "оля, что ты сделала"),
            (7, "оля,  что ты сделала"),
        ] {
            let mut item = doc(-1001, id, text, i64::from(id), vec![]);
            item.created_at = "2026-03-01T00:00:00.000000000Z".into();
            docs.push(item);
        }
        m.index_batch(&docs, 100).await?;
        let mut req = request("  оля,   что ты сделала  ", MessageMatch::WholeWord);
        req.sort = MessageSort::Oldest;
        req.limit = 1;
        let first = m.search_messages(&req, None).await?;
        assert_eq!(first.total_count, 2);
        assert_eq!(first.messages[0].message_id, 6);
        assert_eq!(first.messages[0].relevance, 1000);
        assert_eq!(first.next_offset, Some(1));
        req.offset = 1;
        let second = m.search_messages(&req, None).await?;
        assert_eq!(second.messages[0].message_id, 1);
        assert!(!second.has_more);
        req.offset = 0;
        req.limit = 10;
        req.match_mode = MessageMatch::Literal;
        let literal = m.search_messages(&req, None).await?;
        assert_eq!(
            literal
                .messages
                .iter()
                .map(|message| message.message_id)
                .collect::<Vec<_>>(),
            [6, 4, 3, 1]
        );
        assert_eq!(literal.total_count, 4);
        Ok(())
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
