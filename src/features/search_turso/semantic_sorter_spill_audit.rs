//! Synthetic-only isolation of score/row association across the pinned
//! Turso in-memory sorter, external chunk merge, LIMIT heap and native
//! candidate read. No archive, READY, provider or public serving path.
use super::{PublicFacts, TursoSearchReadModel};
use crate::features::chat_read_api::{
    service::{MAX_SEMANTIC_CANDIDATES, MIN_SEMANTIC_RELEVANCE, PreparedSemantic},
    types::{MessageMatch, MessageSearchRequest, MessageSort},
};
use crate::features::search_turso::{LexicalMode, embedding_blob};
use anyhow::{Context, ensure};
use std::collections::{BTreeMap, BTreeSet};
use turso::{Builder, Connection, Value, params_from_iter};

const CHAT: i64 = -1001234567890;
const ROWS: i32 = 2049;
const DIMS: usize = 512;
const MODEL: &str = "synthetic-sorter-model";
const EPS: f64 = 2e-5;
// Source-linked exact statement, not an alternative implementation of search.
const EXACT_SQL: &str = "SELECT message_id,user_id,reply_to,created_at,public_facts,CASE WHEN length(embedding)=2048 THEN vector_distance_cos(embedding,?1) END AS distance FROM docs WHERE chat_id=?2 AND length(embedding)=2048 AND public_searchable=1 AND (?3 OR NOT (public_is_forwarded=1 OR public_is_automatic_forward=1)) AND (public_ordinary_author=1 OR (?3 AND (public_is_forwarded=1 OR public_is_automatic_forward=1))) ORDER BY distance ASC,message_id DESC";
const ORDER_SUFFIX: &str = " ORDER BY distance ASC,message_id DESC";

struct Expected {
    scoped: bool,
    uid: Option<i64>,
    reply: Option<i64>,
    date: String,
    facts_json: String,
    searchable: bool,
    ordinary: bool,
    forwarded: bool,
    automatic: bool,
    original: bool,
    photo: bool,
    scalar_distance: f64,
}

impl Expected {
    fn sql_eligible(&self, include: bool) -> bool {
        self.scoped
            && self.searchable
            && (include || !(self.forwarded || self.automatic))
            && (self.ordinary || (include && (self.forwarded || self.automatic)))
    }
}

fn mathematical_distance(a: &[f32], b: &[f32]) -> f64 {
    let (dot, na, nb) = a
        .iter()
        .zip(b)
        .fold((0.0, 0.0, 0.0), |(dot, na, nb), (&a, &b)| {
            let (a, b) = (f64::from(a), f64::from(b));
            (dot + a * b, na + a * a, nb + b * b)
        });
    1.0 - (dot / (na.sqrt() * nb.sqrt())).clamp(-1.0, 1.0)
}

fn vector(id: i32) -> Vec<f32> {
    let c = if id % 17 == 0 {
        0.4_f32
    } else {
        0.65 + 0.34 * (id % 251) as f32 / 250.0
    };
    let s = (1.0 - c * c).sqrt();
    let unit = 1.0 / (DIMS as f32).sqrt();
    // Two orthonormal dense directions; all normal-scale vectors. Identical
    // id%251 gives exact ties; sparse exceptions go below threshold.
    (0..DIMS)
        .map(|i| unit * (c + if i % 2 == 0 { s } else { -s }))
        .collect()
}

async fn scalar_i64(conn: &Connection, sql: &str) -> anyhow::Result<i64> {
    let mut rows = conn.query(sql, ()).await?;
    let result = rows
        .next()
        .await?
        .context("missing synthetic pragma result")?
        .get::<i64>(0)?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected synthetic pragma row"
    );
    Ok(result)
}

async fn setup(conn: &Connection, query: &[f32]) -> anyhow::Result<BTreeMap<i32, Expected>> {
    conn.execute_batch("PRAGMA page_size=4096; CREATE TABLE docs(logical_key TEXT PRIMARY KEY,chat_id INTEGER,message_id INTEGER,user_id INTEGER,reply_to INTEGER,created_at TEXT,embedding BLOB,public_facts TEXT,public_searchable INTEGER,public_is_forwarded INTEGER,public_is_automatic_forward INTEGER,public_ordinary_author INTEGER,deleted INTEGER); CREATE INDEX docs_chat_idx ON docs(chat_id,deleted);").await?;
    let mut reference = BTreeMap::new();
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    // One foreign chat sentinel with otherwise matching flags and valid vector.
    for id in 1..=ROWS + 1 {
        let scoped = id <= ROWS;
        let scope = if scoped { CHAT } else { CHAT - 1 };
        let ordinary = id % 29 != 0;
        let searchable = id % 31 != 0;
        let forwarded = id % 19 == 0;
        let automatic = id % 23 == 0;
        let original = id % 37 != 0;
        let photo = id % 3 == 0;
        let uid = ordinary.then_some(100_000 + i64::from(id));
        let reply = (id % 2 == 0).then_some(i64::from(id - 1));
        let date = format!("2026-01-{:02}T00:00:00Z", id % 28 + 1);
        // >3KiB of public_facts per row, deterministic association sentinel;
        // entirely synthetic. This forces many sorter chunks with low cache.
        let payload = format!(
            "synthetic-{id:04}-{}",
            "x".repeat(3300 + usize::try_from(id % 127)?)
        );
        let mut facts = PublicFacts {
            searchable,
            ordinary_author: ordinary,
            forwarded,
            automatic_forward: automatic,
            original_text: original.then(|| payload.clone()),
            transcript: (!original).then_some(payload),
            ..Default::default()
        };
        facts.media[0] = photo;
        let facts_json = serde_json::to_string(&facts)?;
        let doc = vector(id);
        let scalar_distance = mathematical_distance(&doc, query);
        conn.execute(
            "INSERT INTO docs VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            params_from_iter(vec![
                Value::Text(format!("{scope}:{id}")),
                Value::Integer(scope),
                Value::Integer(i64::from(id)),
                uid.map_or(Value::Null, Value::Integer),
                reply.map_or(Value::Null, Value::Integer),
                Value::Text(date.clone()),
                Value::Blob(embedding_blob(&doc)),
                Value::Text(facts_json.clone()),
                Value::Integer(i64::from(searchable)),
                Value::Integer(i64::from(forwarded)),
                Value::Integer(i64::from(automatic)),
                Value::Integer(i64::from(ordinary)),
                Value::Integer(i64::from(!searchable || forwarded)),
            ]),
        )
        .await?;
        reference.insert(
            id,
            Expected {
                scoped,
                uid,
                reply,
                date,
                facts_json,
                searchable,
                ordinary,
                forwarded,
                automatic,
                original,
                photo,
                scalar_distance,
            },
        );
    }
    conn.execute("COMMIT", ()).await?;
    Ok(reference)
}

// Raw f64 bits are retained per synthetic ID so the test cannot hide a
// changed numeric value behind an epsilon/order-only comparison.
type RowScore = (i32, u64);

async fn collect(
    conn: &Connection,
    sql: &str,
    query: &[f32],
    include: bool,
    reference: &BTreeMap<i32, Expected>,
    expected_count: usize,
) -> anyhow::Result<Vec<RowScore>> {
    let mut rows = conn
        .query(sql, (embedding_blob(query), CHAT, i64::from(include)))
        .await?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?)?;
        let expected = reference.get(&id).context("unknown synthetic ID")?;
        ensure!(
            expected.sql_eligible(include) && seen.insert(id),
            "synthetic row scope/duplication error"
        );
        ensure!(
            row.get::<Option<i64>>(1)? == expected.uid
                && row.get::<Option<i64>>(2)? == expected.reply
                && row.get::<String>(3)? == expected.date
                && row.get::<String>(4)? == expected.facts_json,
            "synthetic row metadata detached from ID {id}"
        );
        let score = row.get::<f64>(5)?;
        ensure!(
            score.is_finite()
                && (-EPS..=2.0 + EPS).contains(&score)
                && (score - expected.scalar_distance).abs() <= EPS,
            "synthetic ID {id} score {score} differs from scalar f64 {}",
            expected.scalar_distance
        );
        out.push((id, score.to_bits()));
    }
    ensure!(out.len() == expected_count, "synthetic row count mismatch");
    Ok(out)
}

fn raw_order(mut rows: Vec<RowScore>) -> Vec<RowScore> {
    rows.sort_by(|(ai, a), (bi, b)| {
        f64::from_bits(*a)
            .total_cmp(&f64::from_bits(*b))
            .then(bi.cmp(ai))
    });
    rows
}

async fn require_plan(
    conn: &Connection,
    sql: &str,
    query: &[f32],
    include: bool,
    wanted: &str,
) -> anyhow::Result<()> {
    let mut plan = conn
        .query(
            &format!("EXPLAIN QUERY PLAN {sql}"),
            (embedding_blob(query), CHAT, i64::from(include)),
        )
        .await?;
    let mut found = false;
    while let Some(row) = plan.next().await? {
        found |= row.get::<String>(3)?.contains(wanted);
    }
    ensure!(
        found,
        "synthetic query did not select expected sort mechanism {wanted}"
    );
    Ok(())
}

fn request(include: bool, photo: Option<bool>) -> MessageSearchRequest {
    MessageSearchRequest {
        query: "synthetic-sorter".into(),
        user_id: None,
        date_from: None,
        date_to: None,
        reply_to_message_id: None,
        is_automatic_forward: None,
        is_forwarded: None,
        has_reply: None,
        has_links: None,
        has_media: None,
        has_photo: photo,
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
        limit: 20,
        offset: 0,
        include_forwards: include,
    }
}

fn expected_candidates(
    rows: &[RowScore],
    reference: &BTreeMap<i32, Expected>,
    photo: Option<bool>,
) -> Vec<RowScore> {
    rows.iter()
        .filter_map(|&(id, bits)| {
            let r = &reference[&id];
            let score = (1.0 - f64::from_bits(bits)).max(0.0) as f32;
            (score >= MIN_SEMANTIC_RELEVANCE && r.original && photo.is_none_or(|f| f == r.photo))
                .then_some((id, f64::from(score).to_bits()))
        })
        .take(MAX_SEMANTIC_CANDIDATES as usize)
        .collect()
}

#[tokio::test]
async fn forced_sorter_spill_preserves_semantic_score_row_association() -> anyhow::Result<()> {
    ensure!(
        include_str!("mod.rs").contains(EXACT_SQL),
        "exact native candidate SQL changed; review synthetic test"
    );
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("synthetic-sorter.db");
    let db = Builder::new_local(path.to_str().context("synthetic path")?)
        .build()
        .await?;
    let conn = db.connect()?;
    let query = vec![1.0 / (DIMS as f32).sqrt(); DIMS];
    let reference = setup(&conn, &query).await?;
    conn.execute("PRAGMA temp_store=FILE", ()).await?;
    ensure!(
        scalar_i64(&conn, "PRAGMA temp_store").await? == 1,
        "synthetic spill temp store not FILE"
    );
    let page_size = scalar_i64(&conn, "PRAGMA page_size").await?;
    ensure!(page_size == 4096, "synthetic sorter page size differs");
    let prepared = PreparedSemantic::new(MODEL.into(), query.clone())?;
    // No serving manifest or lexical index: only the existing private local
    // candidate function is called against this entirely synthetic model.
    let model = TursoSearchReadModel {
        conn,
        scope_chat_id: CHAT,
        lexical_mode: LexicalMode::NativeRuStem,
        public_metadata: true,
        gemma2_model: Some(MODEL.into()),
        word_profile: None,
    };
    let direct = EXACT_SQL
        .strip_suffix(ORDER_SUFFIX)
        .context("unexpected query suffix")?;
    let limited = format!("{EXACT_SQL} LIMIT 257");
    for include in [false, true] {
        let eligible: Vec<_> = reference
            .values()
            .filter(|r| r.sql_eligible(include))
            .collect();
        let lower_bound: usize = eligible.iter().map(|r| r.facts_json.len()).sum();
        let expected = raw_order(
            collect(
                &model.conn,
                direct,
                &query,
                include,
                &reference,
                eligible.len(),
            )
            .await?,
        );
        ensure!(
            expected.len() > MAX_SEMANTIC_CANDIDATES as usize,
            "synthetic corpus lacks K pressure"
        );
        let photo = include.then_some(true);
        let expected_candidates = expected_candidates(&expected, &reference, photo);
        if !include {
            ensure!(
                expected_candidates.len() == MAX_SEMANTIC_CANDIDATES as usize,
                "synthetic cap not exercised"
            );
        }
        for low in [false, true] {
            let cache = if low { 200 } else { -32768 };
            model
                .conn
                .execute(&format!("PRAGMA cache_size={cache}"), ())
                .await?;
            ensure!(
                scalar_i64(&model.conn, "PRAGMA cache_size").await? == cache,
                "synthetic sorter cache pin mismatch"
            );
            let threshold = if cache < 0 {
                usize::try_from(-cache)? * 1024
            } else {
                usize::try_from(cache * page_size)?
            };
            if low {
                // In pinned op_sorter_open this is the exact buffer threshold.
                // public_facts alone exceeds it repeatedly, so full Sorter
                // records cannot all remain in memory; no private I/O tracing.
                ensure!(
                    lower_bound > threshold * 4,
                    "synthetic payload too small for forced spill"
                );
            } else {
                ensure!(
                    lower_bound + eligible.len() * 256 < threshold,
                    "synthetic high-cache control too small"
                );
            }
            require_plan(
                &model.conn,
                EXACT_SQL,
                &query,
                include,
                "USE SORTER FOR ORDER BY",
            )
            .await?;
            require_plan(
                &model.conn,
                &limited,
                &query,
                include,
                "USE TEMP B-TREE FOR ORDER BY",
            )
            .await?;
            let got = collect(
                &model.conn,
                EXACT_SQL,
                &query,
                include,
                &reference,
                expected.len(),
            )
            .await?;
            ensure!(
                got == expected,
                "synthetic sorted raw f64 score/ID association mismatch"
            );
            let got_limit =
                collect(&model.conn, &limited, &query, include, &reference, 257).await?;
            ensure!(
                got_limit == expected[..257],
                "synthetic LIMIT heap differs from exact full sort prefix"
            );
            let got = model
                .semantic_candidates(&request(include, photo), &prepared)
                .await?;
            let got = got
                .iter()
                .map(|c| (c.message_id, c.score.to_bits()))
                .collect::<Vec<_>>();
            ensure!(
                got == expected_candidates,
                "synthetic native cap/filter score-ID mismatch"
            );
            eprintln!(
                "synthetic_sorter include_forwards={include} low_cache={low} rows={} minimum_payload_bytes={lower_bound} sorter_threshold_bytes={threshold} candidate_rows={} exact_same_id_distance_bits=true heap_prefix=true",
                expected.len(),
                got.len()
            );
        }
    }
    Ok(())
}
