//! Test-only comparison of eager versus deferred creation of the exact same
//! FTS index. Completely synthetic source; no readiness manifest, provider,
//! routing, source writer, activation or real archive input.
use super::{
    FtsBuildMode, IndexDoc, ProjectionBuild, ProjectionOrigin, PublicFacts, SourceIdentity,
    build_snapshot, build_snapshot_with_fts, insert_batch,
};
use crate::features::{
    chat_read_api::{
        service::PreparedSemantic,
        types::{MessageMatch, MessageSearchRequest, MessageSort},
    },
    memory::embedding::{EMBEDDINGGEMMA2_DIMENSIONS, EMBEDDINGGEMMA2_MODEL_ID},
    search_turso::{LexicalMode, TursoSearchReadModel, lexical_expression, metadata, tokens_of},
};
use anyhow::{Context, ensure};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Instant,
};
use turso::{Builder, Connection, Value, params_from_iter};

const CHAT: i64 = -1004242;
const SNAPSHOT: &str = "synthetic-deferred-fts";
const CAPTURE: i64 = 9;

fn text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, |v| Value::Text(v.to_owned()))
}
fn int(value: Option<i64>) -> Value {
    value.map_or(Value::Null, Value::Integer)
}

async fn fixture(path: &Path, n: usize) -> anyhow::Result<()> {
    let db = Builder::new_local(path.to_str().context("synthetic path")?)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute_batch(r#"
        CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, username TEXT);
        CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,text TEXT,created_at TEXT,reply_to_message_id INTEGER,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL,sender_chat_id INTEGER,is_automatic_forward INTEGER NOT NULL,via_bot_id INTEGER,has_links INTEGER NOT NULL,has_photo INTEGER NOT NULL,has_video INTEGER NOT NULL,has_document INTEGER NOT NULL,has_audio INTEGER NOT NULL,has_voice INTEGER NOT NULL,has_sticker INTEGER NOT NULL,has_animation INTEGER NOT NULL,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
        CREATE TABLE voice_transcription_jobs(chat_id INTEGER,message_id INTEGER,status TEXT,cleaned_text TEXT,PRIMARY KEY(chat_id,message_id));
        CREATE TABLE telegram_message_embeddings_gemma2(chat_id INTEGER,message_id INTEGER,status TEXT,embedding TEXT,embedding_model TEXT,PRIMARY KEY(chat_id,message_id));
        INSERT INTO telegram_user_profiles VALUES(10,'Fixture',NULL,'fixture'),(20,NULL,NULL,'demo');
        "#).await?;
    conn.execute(
        "INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq',?2)",
        (SNAPSHOT, CAPTURE.to_string()),
    )
    .await?;
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    let mut msg=conn.prepare("INSERT INTO telegram_messages VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)").await?;
    let mut speech = conn
        .prepare("INSERT INTO voice_transcription_jobs VALUES(?1,?2,?3,?4)")
        .await?;
    let mut embed = conn
        .prepare("INSERT INTO telegram_message_embeddings_gemma2 VALUES(?1,?2,'ready',?3,?4)")
        .await?;
    let vectors: Vec<String> = {
        let mut basis = vec![0.0f32; EMBEDDINGGEMMA2_DIMENSIONS];
        let mut literals = Vec::new();
        for axis in 0..3 {
            basis.fill(0.0);
            basis[0] = 1.0;
            basis[axis] = 1.0;
            literals.push(
                crate::features::memory::embedding::pgvector_literal_for_dimensions(
                    &basis,
                    EMBEDDINGGEMMA2_DIMENSIONS,
                )?,
            );
        }
        literals
    };
    for id in 1..=i64::try_from(n)? {
        let v = id % 13;
        let deleted = (v == 0).then_some("2026-03-02T00:00:00Z");
        let spam = (v == 10).then_some("2026-03-02T00:00:00Z");
        let user = match v {
            4 | 8 | 11 => None,
            9 => Some(99),
            _ => Some(if id % 2 == 0 { 20 } else { 10 }),
        };
        let sender = (v == 8).then_some(-1005252);
        let body = match v {
            0 | 10 | 11 => Some("hidden sentinel"),
            1 => Some("Ёлками украсили площадь, ёлка зелёная"),
            2 => Some("яблоко яблоко и груша"),
            3 => Some("ёлка пересланная"),
            4 => Some("яблоко пересланное"),
            5 | 6 => None,
            7 => Some(""),
            8 => Some("канал: ели, яблоки"),
            9 => Some("Яблоко и груша"),
            _ => Some("mixed stem words ёлки"),
        };
        let raw = match v {
            0 | 10 | 11 => "invalid-hidden",
            3 | 4 => r#"{"forward_origin":{"chat":{"title":"fixture"}}}"#,
            8 => r#"{"video_note":{}}"#,
            _ => "{}",
        };
        msg.execute(params_from_iter(vec![
            Value::Integer(CHAT),
            Value::Integer(id),
            int(user),
            text(body),
            text(Some("2026-03-01T00:00:00Z")),
            int((v == 2 && id > 1).then_some(id - 1)),
            text(deleted),
            text(spam),
            Value::Integer(i64::from(v == 3)),
            int(sender),
            Value::Integer(i64::from(v == 4)),
            int((v == 1).then_some(77)),
            Value::Integer(i64::from(v == 1)),
            Value::Integer(i64::from(v == 2)),
            Value::Integer(i64::from(v == 12)),
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(i64::from(v == 5 || v == 6)),
            Value::Integer(0),
            Value::Integer(0),
            text(Some(raw)),
        ]))
        .await?;
        if v == 5 || v == 6 {
            speech
                .execute((
                    CHAT,
                    id,
                    if v == 5 { "sent" } else { "pending" },
                    "ёлки и груши в речи",
                ))
                .await?;
        }
        if id % 8 != 0 {
            embed
                .execute((
                    CHAT,
                    id,
                    vectors[(id % 3) as usize].as_str(),
                    EMBEDDINGGEMMA2_MODEL_ID,
                ))
                .await?;
        }
    }
    // Foreign malformed row must never be projected.
    msg.execute(params_from_iter(vec![
        Value::Integer(-1009999),
        Value::Integer(1),
        Value::Integer(10),
        text(Some("foreign")),
        text(Some("invalid-date")),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Integer(0),
        Value::Null,
        Value::Integer(0),
        Value::Null,
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(0),
        text(Some("invalid-foreign")),
    ]))
    .await?;
    conn.execute("COMMIT", ()).await?;
    Ok(())
}

fn source_image(path: &Path) -> anyhow::Result<Vec<Option<Vec<u8>>>> {
    ["", "-wal", "-shm", "-journal"]
        .into_iter()
        .map(|suffix| {
            let mut p = path.as_os_str().to_os_string();
            p.push(suffix);
            match fs::read(p) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error.into()),
            }
        })
        .collect()
}

fn directory_bytes(path: &Path) -> anyhow::Result<u64> {
    let mut sum = 0u64;
    for entry in fs::read_dir(path)? {
        let p = entry?.path();
        let m = fs::symlink_metadata(&p)?;
        let bytes = if m.file_type().is_dir() {
            directory_bytes(&p)?
        } else {
            ensure!(m.file_type().is_file(), "unexpected synthetic file");
            m.len()
        };
        sum = sum
            .checked_add(bytes)
            .context("synthetic byte count overflow")?;
    }
    Ok(sum)
}

struct BuildMeasure {
    path: PathBuf,
    ms: u128,
    bytes: u64,
}
async fn build(
    source: &Connection,
    parent: &Path,
    n: usize,
    mode: FtsBuildMode,
) -> anyhow::Result<BuildMeasure> {
    let start = Instant::now();
    // The deferred side now exercises the ordinary fresh-generation entry
    // point; the eager side remains the exact historical comparator.
    let generation = if matches!(mode, FtsBuildMode::DeferredFresh) {
        build_snapshot(
            source,
            ProjectionBuild {
                output_parent: parent,
                scope_chat_id: CHAT,
                expected_model: Some(EMBEDDINGGEMMA2_MODEL_ID),
                public_metadata: true,
                native_digest: false,
            },
            ProjectionOrigin {
                snapshot_id: SNAPSHOT,
                capture_seq: CAPTURE,
                revision_gate: None,
                origin: &SourceIdentity::Imported,
            },
        )
        .await?
    } else {
        build_snapshot_with_fts(
            source,
            ProjectionBuild {
                output_parent: parent,
                scope_chat_id: CHAT,
                expected_model: Some(EMBEDDINGGEMMA2_MODEL_ID),
                public_metadata: true,
                native_digest: false,
            },
            ProjectionOrigin {
                snapshot_id: SNAPSHOT,
                capture_seq: CAPTURE,
                revision_gate: None,
                origin: &SourceIdentity::Imported,
            },
            mode,
        )
        .await?
    };
    let ms = start.elapsed().as_millis();
    ensure!(
        generation.message_count == n
            && generation.snapshot_id == SNAPSHOT
            && generation.capture_seq == CAPTURE
            && generation.native_content_digest.is_none()
            && generation.revision_token.is_none(),
        "unexpected synthetic generation receipt"
    );
    Ok(BuildMeasure {
        bytes: directory_bytes(parent)?,
        path: generation.index_path,
        ms,
    })
}

async fn readonly(path: &Path) -> anyhow::Result<TursoSearchReadModel> {
    let db = Builder::new_local(path.to_str().context("synthetic index path")?)
        .experimental_index_method(true)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    metadata::verify(&conn, CHAT, true).await?;
    let gemma2_model = metadata::gemma2_model(&conn).await?;
    ensure!(
        gemma2_model.as_deref() == Some(EMBEDDINGGEMMA2_MODEL_ID),
        "synthetic model mismatch"
    );
    let mut markers=conn.query("SELECT count(*) FROM meta WHERE key IN ('offline_instance_id','offline_scope_id','offline_native_content_digest_v1','offline_native_revision_token_v1')",()).await?;
    ensure!(
        markers
            .next()
            .await?
            .context("missing marker count")?
            .get::<i64>(0)?
            == 0,
        "unexpected synthetic readiness markers"
    );
    drop(markers);
    ensure!(
        crate::features::search_turso::readiness::stored_lexical_pin(&conn)
            .await?
            .is_none(),
        "unexpected synthetic lexical readiness pin"
    );
    Ok(TursoSearchReadModel {
        conn,
        scope_chat_id: CHAT,
        lexical_mode: LexicalMode::NativeRuStem,
        public_metadata: true,
        gemma2_model,
        word_profile: None,
    })
}

async fn compare_sql(
    a: &Connection,
    b: &Connection,
    sql: &str,
    columns: usize,
) -> anyhow::Result<usize> {
    let mut ar = a.query(sql, ()).await?;
    let mut br = b.query(sql, ()).await?;
    let mut n = 0usize;
    loop {
        match (ar.next().await?, br.next().await?) {
            (None, None) => return Ok(n),
            (Some(x), Some(y)) => {
                for i in 0..columns {
                    ensure!(
                        x.get_value(i)? == y.get_value(i)?,
                        "synthetic row value mismatch"
                    );
                }
                n += 1;
            }
            _ => anyhow::bail!("synthetic row count mismatch"),
        }
    }
}

fn request(query: &str, mode: MessageMatch, include_forwards: bool) -> MessageSearchRequest {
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
        include_forwards,
    }
}

async fn compare_pair(
    a: &TursoSearchReadModel,
    b: &TursoSearchReadModel,
    n: usize,
) -> anyhow::Result<()> {
    let docs=compare_sql(&a.conn,&b.conn,"SELECT logical_key,chat_id,message_id,user_id,author_name,text,folded_text,created_at,reply_to,source_seq,embedding,deleted,public_source_seq,public_searchable,public_ordinary_author,public_is_forwarded,public_is_automatic_forward,public_facts FROM docs ORDER BY logical_key",18).await?;
    ensure!(docs == n, "synthetic docs cardinality differs");
    compare_sql(
        &a.conn,
        &b.conn,
        "SELECT key,value FROM meta ORDER BY key",
        2,
    )
    .await?;
    for (query, mode) in [
        ("ёлками", MessageMatch::FullText),
        ("яблоко груши", MessageMatch::AnyTerms),
        ("mixed", MessageMatch::FullText),
        ("newedit", MessageMatch::FullText),
        ("неизвестный", MessageMatch::FullText),
    ] {
        let expr = lexical_expression(&tokens_of(query), &mode);
        let visible = metadata::PUBLIC_VISIBLE.replace("?INCLUDE", "?3");
        let sql = format!(
            "SELECT logical_key,fts_score(folded_text,?1) AS score FROM docs WHERE fts_match(folded_text,?1) AND chat_id=?2 AND public_searchable=1 AND {visible} ORDER BY score DESC,logical_key ASC"
        );
        for include in [false, true] {
            let mut ar = a
                .conn
                .query(&sql, (expr.as_str(), CHAT, i64::from(include)))
                .await?;
            let mut br = b
                .conn
                .query(&sql, (expr.as_str(), CHAT, i64::from(include)))
                .await?;
            loop {
                match (ar.next().await?, br.next().await?) {
                    (None, None) => break,
                    (Some(x), Some(y)) => {
                        let xs = x.get::<f64>(1)?;
                        let ys = y.get::<f64>(1)?;
                        ensure!(
                            x.get::<String>(0)? == y.get::<String>(0)?
                                && xs.is_finite()
                                && ys.is_finite()
                                && xs.to_bits() == ys.to_bits(),
                            "synthetic FTS membership/order/exact-score mismatch"
                        );
                    }
                    _ => anyhow::bail!("synthetic FTS match count differs"),
                }
            }
            drop(ar);
            drop(br);
            let mut req = request(query, mode.clone(), include);
            for sort in [
                MessageSort::Relevance,
                MessageSort::Newest,
                MessageSort::Oldest,
            ] {
                req.sort = sort;
                req.offset = 0;
                ensure!(
                    a.search_messages(&req, None).await? == b.search_messages(&req, None).await?,
                    "synthetic lexical page mismatch"
                );
                req.offset = 7;
                ensure!(
                    a.search_messages(&req, None).await? == b.search_messages(&req, None).await?,
                    "synthetic lexical offset page mismatch"
                );
            }
        }
    }
    let mut basis = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
    basis[0] = 1.0;
    let prepared = PreparedSemantic::new(EMBEDDINGGEMMA2_MODEL_ID.to_owned(), basis)?;
    for include in [false, true] {
        let req = request("synthetic", MessageMatch::Hybrid, include);
        ensure!(
            a.search_messages(&req, None).await.is_err()
                && b.search_messages(&req, None).await.is_err(),
            "unexpected Hybrid activation"
        );
        let av = a.semantic_candidates(&req, &prepared).await?;
        let bv = b.semantic_candidates(&req, &prepared).await?;
        ensure!(
            av.len() == bv.len()
                && av
                    .iter()
                    .zip(&bv)
                    .all(|(a, b)| a.message_id == b.message_id
                        && a.score.to_bits() == b.score.to_bits()),
            "synthetic vector candidate mismatch"
        );
    }
    Ok(())
}

fn edited_doc(id: i32, seq: i64, deleted: bool) -> (IndexDoc, PublicFacts) {
    let body = (!deleted).then_some("newedit ёлка".to_owned());
    let mut embedding = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
    embedding[0] = 1.0;
    if deleted {
        embedding.clear();
    }
    let doc = IndexDoc {
        chat_id: CHAT,
        message_id: id,
        user_id: (!deleted).then_some(10),
        author_name: if deleted {
            "Неизвестный пользователь".into()
        } else {
            "Fixture".into()
        },
        text: body.clone().unwrap_or_default(),
        created_at: "2026-03-01T00:00:00.000000000Z".into(),
        reply_to_message_id: None,
        source_seq: seq,
        embedding,
        deleted,
        spam_marked: false,
        forwarded: false,
    };
    let facts = if deleted {
        PublicFacts::default()
    } else {
        PublicFacts {
            searchable: true,
            ordinary_author: true,
            original_text: body,
            username: Some("fixture".into()),
            ..PublicFacts::default()
        }
    };
    (doc, facts)
}
async fn edit_and_tombstone(path: &Path) -> anyhow::Result<()> {
    // Synthetic only: ordinary eager API and exact public metadata insertion
    // must continue to be identical after a deferred-built index is reopened.
    let m = TursoSearchReadModel::open(path.to_str().context("synthetic path")?, CHAT).await?;
    let (doc, facts) = edited_doc(1, 10, false);
    insert_batch(
        &m,
        std::slice::from_ref(&doc),
        std::slice::from_ref(&facts),
        true,
    )
    .await?;
    // Repeat exact same base update with its already identical typed facts.
    // The existing incremental API's source-seq fence must not duplicate it.
    m.conn.execute("BEGIN IMMEDIATE", ()).await?;
    ensure!(
        m.index_batch(std::slice::from_ref(&doc), 1)
            .await?
            .watermark
            == 10,
        "synthetic repeat changed watermark"
    );
    m.conn.execute("COMMIT", ()).await?;
    let (tomb, tombfacts) = edited_doc(2, 11, true);
    insert_batch(
        &m,
        std::slice::from_ref(&tomb),
        std::slice::from_ref(&tombfacts),
        true,
    )
    .await?;
    // The existing incremental idempotence contract declines an older seq.
    let (old, _) = edited_doc(1, 9, false);
    m.conn.execute("BEGIN IMMEDIATE", ()).await?;
    let progress = m.index_batch(&[old], 1).await?;
    ensure!(progress.watermark == 11, "synthetic watermark regressed");
    m.conn.execute("COMMIT", ()).await?;
    Ok(())
}

async fn pair(n: usize, deferred_first: bool, edit: bool) -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source_path = temp.path().join("synthetic.db");
    fixture(&source_path, n).await?;
    let before = source_image(&source_path)?;
    let source_db = Builder::new_local(source_path.to_str().context("synthetic source path")?)
        .read_only(true)
        .build()
        .await?;
    let source = source_db.connect()?;
    source.execute("BEGIN", ()).await?;
    let a = temp.path().join("eager");
    let b = temp.path().join("deferred");
    fs::create_dir(&a)?;
    fs::create_dir(&b)?;
    let (eager, deferred) = if deferred_first {
        let d = build(&source, &b, n, FtsBuildMode::DeferredFresh).await?;
        let e = build(&source, &a, n, FtsBuildMode::Eager).await?;
        (e, d)
    } else {
        let e = build(&source, &a, n, FtsBuildMode::Eager).await?;
        let d = build(&source, &b, n, FtsBuildMode::DeferredFresh).await?;
        (e, d)
    };
    source.execute("COMMIT", ()).await?;
    drop(source);
    drop(source_db);
    ensure!(
        source_image(&source_path)? == before,
        "synthetic source bytes changed"
    );
    // Open both generations independently read-only; compare full facts and
    // exact raw FTS scores, not merely rounded public relevance.
    let ar = readonly(&eager.path).await?;
    let br = readonly(&deferred.path).await?;
    compare_pair(&ar, &br, n).await?;
    drop(ar);
    drop(br);
    if edit {
        edit_and_tombstone(&eager.path).await?;
        edit_and_tombstone(&deferred.path).await?;
        let ar = readonly(&eager.path).await?;
        let br = readonly(&deferred.path).await?;
        compare_pair(&ar, &br, n).await?;
    }
    println!(
        "synthetic_deferred_fts rows={n} deferred_first={deferred_first} eager_ms={} deferred_ms={} eager_bytes={} deferred_bytes={} docs_metadata_lexical_scores_vectors_exact=true repeated_edit_tombstone_checked={edit} runtime_admission=false",
        eager.ms, deferred.ms, eager.bytes, deferred.bytes
    );
    Ok(())
}

#[tokio::test]
async fn exact_deferred_fts_synthetic_parity_and_incremental_updates() -> anyhow::Result<()> {
    pair(257, false, true).await
}

#[tokio::test]
async fn exact_deferred_fts_empty_generation_and_existing_file_refusal() -> anyhow::Result<()> {
    // Zero selected docs still needs the exact FTS index/capture identity.
    pair(0, false, false).await?;

    // The deferred private mode must not open either a preexisting empty
    // file or a normally initialized mutable index, even with no documents.
    let temp = tempfile::tempdir()?;
    let empty = temp.path().join("already-empty.db");
    fs::write(&empty, [])?;
    let existing = temp.path().join("already-indexed.db");
    let model =
        TursoSearchReadModel::open(existing.to_str().context("existing path")?, CHAT).await?;
    drop(model);
    for path in [&empty, &existing] {
        let before = source_image(path)?;
        let result = TursoSearchReadModel::open_with_fts(
            path.to_str().context("existing path")?,
            CHAT,
            FtsBuildMode::DeferredFresh,
        )
        .await;
        ensure!(result.is_err(), "existing file admitted to deferred build");
        ensure!(
            source_image(path)? == before,
            "existing index bytes changed"
        );
    }
    Ok(())
}

#[tokio::test]
async fn exact_deferred_fts_synthetic_aborts_without_exposed_generation() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let source_path = temp.path().join("synthetic.db");
    fixture(&source_path, 257).await?;
    let before = source_image(&source_path)?;
    let output = temp.path().join("disposable");
    fs::create_dir(&output)?;
    let source_db = Builder::new_local(source_path.to_str().context("synthetic path")?)
        .read_only(true)
        .build()
        .await?;
    let source = source_db.connect()?;
    source.execute("BEGIN", ()).await?;
    // All docs committed privately, then deliberate interruption immediately
    // before index creation. This tests cleanup, not a fabricated engine
    // CREATE INDEX failure/DDL rollback claim.
    let failure = match build(
        &source,
        &output,
        257,
        FtsBuildMode::DeferredFreshAbortAfterDocs,
    )
    .await
    {
        Ok(_) => anyhow::bail!("synthetic failpoint admitted"),
        Err(error) => error,
    };
    ensure!(
        failure.to_string() == "synthetic abort after docs before FTS",
        "synthetic did not reach post-doc interruption boundary"
    );
    ensure!(
        fs::read_dir(&output)?.next().is_none(),
        "interrupted synthetic generation exposed"
    );
    source.execute("ROLLBACK", ()).await?;
    drop(source);
    drop(source_db);
    ensure!(
        source_image(&source_path)? == before,
        "synthetic source bytes changed on abort"
    );

    // Independently fail late source conversion after a full 256-doc batch.
    let db = Builder::new_local(source_path.to_str().context("synthetic path")?)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("UPDATE telegram_messages SET created_at='invalid-late' WHERE chat_id=?1 AND message_id=257",(CHAT,)).await?;
    drop(conn);
    drop(db);
    let before = source_image(&source_path)?;
    let source_db = Builder::new_local(source_path.to_str().context("synthetic path")?)
        .read_only(true)
        .build()
        .await?;
    let source = source_db.connect()?;
    source.execute("BEGIN", ()).await?;
    ensure!(
        build(&source, &output, 257, FtsBuildMode::DeferredFresh)
            .await
            .is_err(),
        "late synthetic conversion admitted"
    );
    ensure!(
        fs::read_dir(&output)?.next().is_none(),
        "partial synthetic generation exposed"
    );
    source.execute("ROLLBACK", ()).await?;
    drop(source);
    drop(source_db);
    ensure!(
        source_image(&source_path)? == before,
        "synthetic source bytes changed on late refusal"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "explicit generated corpus only; run release benchmark with bounded rows and order"]
async fn exact_deferred_fts_synthetic_release_benchmark() -> anyhow::Result<()> {
    let n = std::env::var("ANATASE_TEST_DEFERRED_FTS_ROWS")?.parse::<usize>()?;
    ensure!(
        matches!(n, 257 | 2049 | 10001),
        "unsupported synthetic benchmark size"
    );
    let deferred_first = match std::env::var("ANATASE_TEST_DEFERRED_FTS_ORDER")?.as_str() {
        "eager-first" => false,
        "deferred-first" => true,
        _ => anyhow::bail!("unsupported synthetic benchmark order"),
    };
    pair(n, deferred_first, false).await
}
