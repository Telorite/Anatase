//! Test-only numeric isolation. All vectors are synthetic; no provider, PG,
//! actual archive, readiness entry, public route or production mutation.
use super::{IndexDoc, PublicFacts, TursoSearchReadModel, gemma_vector};
use crate::features::chat_read_api::{
    service::PreparedSemantic,
    types::{MessageMatch, MessageSearchRequest, MessageSort},
};
use crate::features::memory::embedding::pgvector_literal_for_dimensions;
use crate::features::search_turso::{embedding_blob, embedding_from_blob};
use anyhow::{Context, ensure};
use std::collections::BTreeMap;
use turso::{Builder, Connection, Value};

const DIMS: usize = 512;
const MODEL: &str = "synthetic-exact-cosine-model";
const CHAT: i64 = -1001234567890;
const EPS: f64 = 2e-5;

fn projected(vector: &[f32]) -> anyhow::Result<(String, Vec<u8>)> {
    let literal = pgvector_literal_for_dimensions(vector, DIMS)?;
    let parsed =
        gemma_vector::project_gemma2(&literal, MODEL, MODEL).map_err(anyhow::Error::msg)?;
    ensure!(
        parsed
            .iter()
            .map(|x| x.to_bits())
            .eq(vector.iter().map(|x| x.to_bits())),
        "synthetic projection changed f32 bits"
    );
    let blob = embedding_blob(&parsed);
    ensure!(blob.len() == DIMS * 4, "synthetic projection shape differs");
    ensure!(
        embedding_from_blob(&blob)
            .iter()
            .map(|x| x.to_bits())
            .eq(vector.iter().map(|x| x.to_bits())),
        "synthetic BLOB round-trip changed bits"
    );
    Ok((literal, blob))
}

fn f64_distance(a: &[f32], b: &[f32]) -> f64 {
    assert_eq!(a.len(), b.len());
    let (dot, na, nb) = a
        .iter()
        .zip(b)
        .fold((0.0, 0.0, 0.0), |(dot, na, nb), (&a, &b)| {
            let (a, b) = (f64::from(a), f64::from(b));
            (dot + a * b, na + a * a, nb + b * b)
        });
    assert!(na > 0.0 && nb > 0.0);
    // Independent f64 mathematical reference, not a clamp applied to the
    // implementation output. Multiplying two f64 norms is safe for finite f32s.
    1.0 - (dot / (na.sqrt() * nb.sqrt())).clamp(-1.0, 1.0)
}

fn check_distance(observed: f64, expected: f64) -> anyhow::Result<()> {
    ensure!(
        observed.is_finite()
            && (-EPS..=2.0 + EPS).contains(&observed)
            && (observed - expected).abs() <= EPS,
        "synthetic cosine mismatch: observed={observed}, scalar_f64={expected}"
    );
    Ok(())
}

async fn direct_distance(conn: &Connection, a: &[f32], b: &[f32]) -> anyhow::Result<(f64, f64)> {
    let (a_text, a_blob) = projected(a)?;
    let (b_text, b_blob) = projected(b)?;
    let mut rows = conn
        .query(
            "SELECT vector_distance_cos(?1,?2), vector_distance_cos(?3,?4)",
            (a_blob, b_blob, a_text, b_text),
        )
        .await?;
    let row = rows.next().await?.context("missing synthetic cosine row")?;
    let a = row.get::<f64>(0)?;
    let b = row.get::<f64>(1)?;
    ensure!(
        rows.next().await?.is_none(),
        "multiple synthetic cosine rows"
    );
    Ok((a, b))
}

fn basis(x: f32, y: f32) -> Vec<f32> {
    let mut v = vec![0.0; DIMS];
    v[0] = x;
    v[1] = y;
    v
}

fn dense(seed: u64) -> Vec<f32> {
    let mut x = seed;
    (0..DIMS)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            ((x >> 40) as f32 / (1 << 23) as f32) - 1.0
        })
        .collect()
}

#[tokio::test]
async fn direct_blob_and_text_cosine_match_scalar_f64_at_ordinary_scales() -> anyhow::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let d = dense(7);
    let corpus = [
        basis(1.0, 0.0),
        basis(-1.0, 0.0),
        basis(0.0, 1.0),
        basis(0.8, 0.6),
        basis(8.0, 6.0),
        d.clone(),
        dense(99),
        d.iter().map(|v| -*v).collect(),
        d.iter().map(|v| v * 1e-8).collect(),
        d.iter().map(|v| v * 1e4).collect(),
    ];
    for a in &corpus {
        for b in &corpus {
            let expected = f64_distance(a, b);
            let (blob, text) = direct_distance(&conn, a, b).await?;
            check_distance(blob, expected)?;
            check_distance(text, expected)?;
        }
    }
    Ok(())
}

fn request() -> MessageSearchRequest {
    MessageSearchRequest {
        query: "synthetic-cosine-audit".into(),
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
        limit: 20,
        offset: 0,
        include_forwards: false,
    }
}

#[tokio::test]
async fn ordered_case_query_keeps_distance_identity_and_semantic_filters() -> anyhow::Result<()> {
    let mut model = TursoSearchReadModel::open(":memory:", CHAT).await?;
    // Local disposable test model only; never stamps or opens a serving manifest.
    model.public_metadata = true;
    model.gemma2_model = Some(MODEL.into());
    let vectors = [
        basis(1.0, 0.0),
        basis(1.0, 0.0),
        basis(0.8, 0.6),
        basis(0.72, 0.69),
        basis(0.63, 0.77),
        basis(0.0, 1.0),
        basis(-1.0, 0.0),
        basis(1.0, 0.0),
        basis(1.0, 0.0),
        basis(1.0, 0.0),
        basis(1.0, 0.0),
    ];
    let mut known = BTreeMap::new();
    for (i, vector) in vectors.into_iter().enumerate() {
        let id = (i + 1) as i32;
        let scope = if id == 10 { CHAT - 1 } else { CHAT };
        let forwarded = id == 8;
        let searchable = id != 9;
        let (_, blob) = projected(&vector)?;
        let doc = IndexDoc {
            chat_id: scope,
            message_id: id,
            user_id: Some(i64::from(id)),
            author_name: "synthetic".into(),
            text: "synthetic".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            reply_to_message_id: None,
            source_seq: 1,
            embedding: embedding_from_blob(&blob),
            deleted: !searchable,
            spam_marked: false,
            forwarded,
        };
        let mut facts = PublicFacts {
            searchable,
            ordinary_author: searchable,
            forwarded,
            original_text: (id != 11 && searchable).then(|| "synthetic".into()),
            ..Default::default()
        };
        facts.media[0] = matches!(id, 3 | 8);
        let progress = model.index_batch(std::slice::from_ref(&doc), 1).await?;
        ensure!(progress.applied == 1, "synthetic index failed");
        facts
            .insert(&model.conn, &doc.logical_key(), doc.source_seq)
            .await?;
        known.insert(id, vector);
    }
    let query = basis(2.0, 0.0);
    let (_, query_blob) = projected(&query)?;
    // Reproduce the exact distance expression and row ordering from the
    // semantic candidate SQL. Keep ID and original bytes beside the score to
    // isolate scalar-function issues from SELECT/ORDER BY row association.
    let mut rows = model.conn.query(
        "SELECT message_id,embedding,CASE WHEN length(embedding)=2048 THEN vector_distance_cos(embedding,?1) END AS distance FROM docs WHERE chat_id=?2 AND length(embedding)=2048 ORDER BY distance ASC,message_id DESC",
        (query_blob, CHAT),
    ).await?;
    let mut seen = Vec::new();
    let mut prev = f64::NEG_INFINITY;
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?)?;
        let Value::Blob(blob) = row.get_value(1)? else {
            anyhow::bail!("synthetic indexed vector is not a BLOB")
        };
        let distance = row.get::<f64>(2)?;
        let expected = known.get(&id).context("unknown synthetic document")?;
        ensure!(
            blob == projected(expected)?.1,
            "index row bytes/identity changed"
        );
        ensure!(distance >= prev, "distance sorting is nonmonotone");
        check_distance(distance, f64_distance(expected, &query))?;
        prev = distance;
        seen.push(id);
    }
    drop(rows);
    ensure!(
        seen.len() == known.len() - 1 && !seen.contains(&10),
        "synthetic scope mismatch"
    );
    let prepared = PreparedSemantic::new(MODEL.into(), query.clone())?;
    let mut req = request();
    for (include, photo, expected) in [
        (false, None, vec![2, 1, 3, 4, 5]),
        (true, None, vec![8, 2, 1, 3, 4, 5]),
        (true, Some(true), vec![8, 3]),
    ] {
        req.include_forwards = include;
        req.has_photo = photo;
        let got = model.semantic_candidates(&req, &prepared).await?;
        ensure!(
            got.iter().map(|c| c.message_id).eq(expected),
            "synthetic candidate order/filter mismatch"
        );
        for candidate in got {
            let distance = f64_distance(&known[&candidate.message_id], &query);
            check_distance(1.0 - candidate.score, distance)?;
        }
    }
    Ok(())
}

/// Strict, separately selected numerical boundary regression. The pinned
/// dependency's scalar f32 norm arithmetic can underflow on finite nonzero
/// inputs; this test is expected to expose the bug, not to bless or clamp
/// its output. Run explicitly and retain its failure until an upstream fix.
#[tokio::test]
#[ignore = "strict synthetic subnormal cosine audit; run separately"]
async fn finite_small_norm_cosine_must_not_escape_mathematical_range() -> anyhow::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    // 511 squares round down to zero in f32 even though the components
    // themselves are normal nonzero floats. Independent f64 norms retain all.
    let mut a = vec![2.5e-23_f32; DIMS];
    a[0] = 4e-23;
    let b = vec![1.0_f32; DIMS];
    let expected = f64_distance(&a, &b);
    let (blob, text) = direct_distance(&conn, &a, &b).await?;
    eprintln!("synthetic small norm: BLOB={blob}, TEXT={text}, scalar_f64={expected}");
    check_distance(blob, expected)?;
    check_distance(text, expected)?;
    Ok(())
}
