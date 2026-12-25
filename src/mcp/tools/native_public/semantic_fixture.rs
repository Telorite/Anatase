//! Isolated query-provider and exact candidate contract. The weighted hybrid
//! page is deliberately not advertised until PG lexical/trigram parity.
use super::{NativePublicMcpServer, chat, deserialize};
use crate::features::{
    chat_read_api::{
        service,
        types::{MessageSearchRequest, SemanticSearchConfig},
    },
    memory::embedding::{
        EMBEDDINGGEMMA2_MODEL_ID, EMBEDDINGGEMMA2_RAG_QUERY_PREFIX, pgvector_literal_for_dimensions,
    },
};
use anyhow::{Context, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};
use tokio::sync::Notify;

const ACTOR: i64 = 900000092;
const CAP_ACTOR: i64 = 900000093;
const CHAT: i64 = -1004242;
#[derive(Clone, Copy)]
struct FixtureRow {
    id: i32,
    actor: Option<i64>,
    text: Option<&'static str>,
    score: f32,
    forwarded: bool,
    automatic: bool,
    photo: bool,
    voice: bool,
    deleted: bool,
    spam: bool,
}
fn rows() -> Vec<FixtureRow> {
    let base = FixtureRow {
        id: 853001,
        actor: Some(ACTOR),
        text: Some("метка точное совпадение"),
        score: 0.8,
        forwarded: false,
        automatic: false,
        photo: true,
        voice: false,
        deleted: false,
        spam: false,
    };
    let mut rows = vec![
        base,
        FixtureRow {
            id: 853002,
            text: Some("semantic only unrelated"),
            score: 0.99,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853003,
            text: Some("метка пересланное"),
            score: 0.95,
            forwarded: true,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853004,
            actor: None,
            text: Some("метка канал"),
            score: 0.85,
            automatic: true,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853005,
            text: Some("метка hidden"),
            score: 0.999,
            deleted: true,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853006,
            text: Some("метка spam"),
            score: 0.998,
            spam: true,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853007,
            text: None,
            score: 1.0,
            voice: true,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853008,
            text: Some("weak unrelated"),
            score: 0.59,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853009,
            text: Some("near threshold unrelated"),
            score: 0.61,
            photo: false,
            ..base
        },
        FixtureRow {
            id: 853010,
            text: Some("метка без вектора"),
            score: 0.0,
            photo: false,
            ..base
        },
    ];
    // Distinct scores at the cutoff: PG's exact fixture query has no
    // secondary tie-break at the semantic K boundary.
    rows.extend((0..1002).map(|i| FixtureRow {
        id: 854000 + i,
        actor: Some(CAP_ACTOR),
        text: Some("cap fixture row"),
        score: 0.65 + i as f32 * 0.0002,
        photo: false,
        ..base
    }));
    rows
}
fn vector(x: f32) -> anyhow::Result<String> {
    let mut v = vec![0.0; 512];
    v[0] = x;
    v[1] = (1.0 - x * x).sqrt();
    pgvector_literal_for_dimensions(&v, 512)
}
pub(crate) async fn seed(conn: &turso::Connection, chat_id: i64) -> anyhow::Result<()> {
    ensure!(chat_id == CHAT, "fixed synthetic semantic scope");
    let stamp = crate::db::turso_time::canonical_timestamp(
        chrono::DateTime::<chrono::Utc>::from_timestamp(1700000000, 0).unwrap(),
    );
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    let result=async {
        for r in rows() {
            conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count,deleted_by_bot_at,spam_marked_at) VALUES(?1,?2,?3,?4,?5,'{}',?6,0,0,0,?7,0,0,0,?8,?9,?9,0,?10,?11)",turso::params![chat_id,r.id,r.actor,i64::from(r.automatic),r.text,i64::from(r.photo),i64::from(r.voice),i64::from(r.forwarded),stamp.as_str(),r.deleted.then_some(stamp.as_str()),r.spam.then_some(stamp.as_str())]).await?;
            if r.score>0.0 {
                conn.execute("INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,status,embedding,embedding_model,next_attempt_at,created_at,updated_at) VALUES(?1,?2,'ready',?3,?4,?5,?5,?5)",(chat_id,r.id,vector(r.score)?,EMBEDDINGGEMMA2_MODEL_ID,stamp.as_str())).await?;
            }
        }
        anyhow::Ok(())
    }.await;
    conn.execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
        .await?;
    result
}

#[derive(Default)]
struct Provider {
    mode: AtomicU8,
    requests: Mutex<Vec<Value>>,
    entered: Notify,
    release: Notify,
}
async fn embed(State(state): State<Arc<Provider>>, Json(request): Json<Value>) -> Response {
    state.requests.lock().unwrap().push(request);
    let mode = state.mode.load(Ordering::SeqCst);
    if mode == 4 {
        state.entered.notify_one();
        state.release.notified().await;
    }
    if mode == 2 {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let mut v = vec![0.0f32; if mode == 3 { 511 } else { 512 }];
    if mode != 1 {
        v[0] = 1.0;
    }
    Json(v).into_response()
}
fn request(args: Value) -> anyhow::Result<MessageSearchRequest> {
    Ok(chat::search_request(deserialize(&args)?)?)
}
fn ids(candidates: &[service::SemanticCandidate]) -> Vec<i32> {
    candidates.iter().map(|c| c.message_id).collect()
}
/// A fresh loopback-only PG query oracle; no live data or actual provider
/// tokens. The pinned runner checks all source fixture hashes independently.
pub(crate) async fn verify(
    server: &NativePublicMcpServer,
    mutate: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.username() == "shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "isolated synthetic semantic PG required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    ensure!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.telegram_message_embeddings_gemma2') IS NULL"
        )
        .fetch_one(&pool)
        .await?,
        "fresh isolated semantic table required"
    );
    sqlx::query("CREATE SCHEMA mcp_public")
        .execute(&pool)
        .await?;
    let provider = Arc::new(Provider::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let config = SemanticSearchConfig {
        embedding_url: format!("http://{}", listener.local_addr()?),
        embedding_model: EMBEDDINGGEMMA2_MODEL_ID.into(),
        timeout_sec: 10,
        query_prefix: EMBEDDINGGEMMA2_RAG_QUERY_PREFIX.into(),
    };
    let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
    let app = Router::new()
        .route("/embed", post(embed))
        .with_state(provider.clone());
    let http = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = signal.await;
            })
            .await
    });
    let result=async {
        sqlx::raw_sql(r#"
          CREATE TABLE mcp_public.telegram_messages (
            chat_id bigint,message_id integer,user_id bigint,text text,
            sender_chat_id bigint,via_bot_id bigint,forwarded_from text,
            created_at timestamptz NOT NULL DEFAULT '2023-11-14 22:13:20+00',
            reply_to_message_id integer,deleted_by_bot_at timestamptz,spam_marked_at timestamptz,
            is_forwarded boolean NOT NULL,is_automatic_forward boolean NOT NULL,
            has_links boolean NOT NULL DEFAULT false,has_photo boolean NOT NULL,
            has_video boolean NOT NULL DEFAULT false,has_document boolean NOT NULL DEFAULT false,
            has_audio boolean NOT NULL DEFAULT false,has_voice boolean NOT NULL,
            has_sticker boolean NOT NULL DEFAULT false,has_animation boolean NOT NULL DEFAULT false,
            has_video_note boolean NOT NULL DEFAULT false,has_live_photo boolean NOT NULL DEFAULT false
          );
          CREATE VIEW mcp_public.telegram_user_profiles AS SELECT NULL::bigint AS telegram_user_id,NULL::text AS first_name,NULL::text AS last_name,NULL::text AS username WHERE false;
          CREATE VIEW mcp_public.voice_transcription_jobs AS SELECT NULL::bigint AS chat_id,NULL::integer AS message_id,NULL::text AS status,NULL::text AS cleaned_text WHERE false;
          CREATE TABLE public.telegram_message_embeddings_gemma2(chat_id bigint,message_id integer,status text,embedding vector(512),embedding_model text);
        "#).execute(&pool).await?;
        let mut tx=pool.begin().await?;
        for r in rows(){
            sqlx::query("INSERT INTO mcp_public.telegram_messages(chat_id,message_id,user_id,text,is_forwarded,is_automatic_forward,has_photo,has_voice,deleted_by_bot_at,spam_marked_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,case when $9 then now() else null end,case when $10 then now() else null end)")
                .bind(CHAT).bind(r.id).bind(r.actor).bind(r.text).bind(r.forwarded).bind(r.automatic).bind(r.photo).bind(r.voice).bind(r.deleted).bind(r.spam).execute(&mut *tx).await?;
            if r.score>0.0 {
                sqlx::query("INSERT INTO public.telegram_message_embeddings_gemma2 VALUES($1,$2,'ready',$3::vector,$4)").bind(CHAT).bind(r.id).bind(vector(r.score)?).bind(EMBEDDINGGEMMA2_MODEL_ID).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        let default_args=json!({"query":"  метка  ","user_id":ACTOR,"match_mode":"hybrid","limit":10});
        let default=request(default_args.clone())?;
        for (args,expected) in [
            (default_args.clone(),vec![853002,853001,853009]),
            (json!({"query":"метка","user_id":ACTOR,"match_mode":"hybrid","include_forwards":true}),vec![853002,853003,853001,853009]),
            (json!({"query":"метка","user_id":ACTOR,"match_mode":"hybrid","has_photo":true}),vec![853001]),
            (json!({"query":"метка","user_id":ACTOR,"match_mode":"hybrid","has_voice":true}),vec![]),
            (json!({"query":"метка","user_id":ACTOR,"match_mode":"hybrid","date_from":"2023-11-15"}),vec![]),
            (json!({"query":"метка","user_id":ACTOR,"match_mode":"hybrid","include_forwards":true,"is_forwarded":true}),vec![853003]),
            (json!({"query":"метка","match_mode":"hybrid","include_forwards":true,"is_automatic_forward":true}),vec![853004]),
            (json!({"query":"capnomatchtoken","user_id":CAP_ACTOR,"match_mode":"hybrid","limit":5}), (854002..=855001).rev().collect()),
        ] {
            let req=request(args)?;
            let native=server.prepare_semantic_candidates(&config,&req).await?.context("expected exact prepared candidate trace")?;
            let pg=service::search_messages_prepared(&pool,CHAT,&req,Some(native.query.clone()),true).await?;
            let pg=pg.semantic.context("PG candidate trace")?;
            ensure!(ids(&pg.candidates)==expected && ids(&native.candidates)==expected,"native/PG semantic filter or exact K/order mismatch");
            ensure!(native.candidates.iter().zip(&pg.candidates).all(|(n,p)|(n.score-p.score).abs()<2e-6),"cosine score precision mismatch");
        }
        let current=server.prepare_semantic_candidates(&config,&default).await?.context("prepared default trace")?;
        let pg_hybrid=service::search_messages_prepared(&pool,CHAT,&default,Some(current.query.clone()),false).await?.page;
        let lexical=server.call("chat.search_messages",&json!({"query":"метка","user_id":ACTOR,"match_mode":"literal","limit":10})).await?;
        let pg_literal=service::search_messages(&pool,CHAT,&request(json!({"query":"метка","user_id":ACTOR,"match_mode":"literal","limit":10}))?).await?;
        ensure!(lexical==serde_json::to_value(&pg_literal)?,"literal control differs from the canonical PG page");
        ensure!(pg_hybrid.messages.iter().any(|m|m.message_id==853002) && !pg_literal.messages.iter().any(|m|m.message_id==853002),"semantic-only witness missing");
        // Never expose candidate diagnostics or silently substitute a lexical
        // page under the hybrid contract, including after provider fallback.
        ensure!(server.call("chat.search_messages",&default_args).await.is_err(),"unqualified weighted hybrid leaked");
        for mode in [1,2,3] {
            provider.mode.store(mode,Ordering::SeqCst);
            ensure!(server.prepare_semantic_candidates(&config,&default).await?.is_none(),"invalid/failing provider did not produce explicit fallback");
            let pg_actual=service::search_messages_with_semantic_capture(&pool,CHAT,&default,Some(&config),true).await?;
            let pg_fallback=service::search_messages_prepared(&pool,CHAT,&default,None,false).await?;
            ensure!(pg_actual.semantic.is_none() && pg_actual.page==pg_fallback.page,"canonical provider fallback changed PG page");
            ensure!(server.call("chat.search_messages",&default_args).await.is_err(),"approximate native fallback escaped");
        }
        let seen=provider.requests.lock().unwrap().clone();
        ensure!(seen.first().is_some_and(|v|v==&json!({"inputs":format!("{EMBEDDINGGEMMA2_RAG_QUERY_PREFIX}метка"),"truncate":true})),"canonical embedding query prefix/normalization mismatch");
        let mut wrong=config.clone();wrong.embedding_model="wrong".into();
        ensure!(server.prepare_semantic_candidates(&wrong,&default).await.is_err(),"unqualified query model accepted");
        ensure!(provider.requests.lock().unwrap().len()==seen.len(),"wrong model invoked provider");
        // Delay actual inference, prove the reader lock is free for an existing
        // qualified route, then advance the same-owner revision before return.
        provider.mode.store(4,Ordering::SeqCst);
        let stage_server=(*server).clone();let stage_config=config.clone();let stage_request=default.clone();
        let pending=tokio::spawn(async move{stage_server.prepare_semantic_candidates(&stage_config,&stage_request).await});
        tokio::time::timeout(std::time::Duration::from_secs(3),provider.entered.notified()).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3),server.call("chat.count_messages",&json!({"user_id":ACTOR}))).await??;
        mutate.await?;
        provider.release.notify_one();
        ensure!(pending.await?.is_err(),"stale query completed against a superseded generation");
        anyhow::Ok(())
    }.await;
    // Do not hang the fixture shutdown when an earlier assertion aborted a
    // provider pause. These are fresh synthetic schema objects only.
    provider.release.notify_one();
    let _ = shutdown.send(());
    http.await??;
    // The test refused any preexisting schema; the embeddings table is
    // created without IF NOT EXISTS in the same disposable fixture.
    let cleanup=sqlx::raw_sql("DROP TABLE IF EXISTS public.telegram_message_embeddings_gemma2; DROP VIEW IF EXISTS mcp_public.voice_transcription_jobs; DROP VIEW IF EXISTS mcp_public.telegram_user_profiles; DROP TABLE IF EXISTS mcp_public.telegram_messages; DROP SCHEMA mcp_public;").execute(&pool).await;
    pool.close().await;
    cleanup?;
    result
}
