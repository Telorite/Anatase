//! Actual copied corrective v3, one revision-bound source, real dispatcher,
//! real supervised worker and local-only Gemma2 wire. The local vectors are
//! deterministic fixtures, not a model-quality or public hybrid proof.
use super::*;
use crate::features::{
    chat_retrieval::{
        EmbeddingJob, process_next_selected_embedding_batch, spawn_selected_embedding_worker,
    },
    jobs::{claim::CasResult, worker::WorkerSupervisor},
    memory::embedding::{
        EMBEDDINGGEMMA2_MODEL_ID, EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX,
        EMBEDDINGGEMMA2_RAG_QUERY_PREFIX, pgvector_literal,
    },
    search_turso::readiness::{self, NativeSearchPublisher, ShadowPin},
};
use axum::{
    Json as AxumJson, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

const ACTOR: i64 = 998701;
const NEW: i64 = 998711;
const RATE: i64 = 998712;
const ZERO: i64 = 998713;
const UNKNOWN: i64 = 998714;
const FIRST_TEXT: &str = "fixture ordered gemma new source";
const EDIT_TEXT: &str = "fixture renewed imported gemma source";
const RATE_TEXT: &str = "fixture gemma rate deadline";
const ZERO_TEXT: &str = "fixture gemma invalid zero response";
const UNKNOWN_TEXT: &str = "fixture gemma interrupted response";

fn vector(text: &str) -> Vec<f32> {
    let mut values = vec![0.125f32; 512];
    values[0] = if text.contains(FIRST_TEXT) {
        0.75
    } else if text.contains(EDIT_TEXT) {
        -0.5
    } else if text.contains(RATE_TEXT) {
        0.5
    } else if text.contains(ZERO_TEXT) {
        -0.25
    } else if text.contains(UNKNOWN_TEXT) {
        0.875
    } else {
        0.25
    };
    values
}

enum Reply {
    Good,
    RateLimit,
    Malformed,
    Zero,
    Hold {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
}
#[derive(Default)]
struct Wire {
    calls: Vec<Vec<String>>,
    script: VecDeque<Reply>,
}
struct Local {
    wire: Arc<Mutex<Wire>>,
    url: String,
    task: tokio::task::JoinHandle<()>,
    request_probe: crate::telegram::test_wire::MockRequestProbe,
}
impl Drop for Local {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Local {
    async fn start() -> Self {
        let wire = Arc::new(Mutex::new(Wire::default()));
        let app = Router::new()
            .route("/embed", post(embed))
            .with_state(wire.clone());
        let (app, request_probe) = crate::telegram::test_wire::MockRequestProbe::instrument(app);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            wire,
            url,
            task,
            request_probe,
        }
    }
    fn script(&self, replies: impl IntoIterator<Item = Reply>) {
        self.wire.lock().unwrap().script.extend(replies);
    }
    fn calls(&self) -> Vec<Vec<String>> {
        self.wire.lock().unwrap().calls.clone()
    }
}
async fn embed(State(wire): State<Arc<Mutex<Wire>>>, AxumJson(body): AxumJson<Json>) -> Response {
    assert_eq!(body["truncate"], true);
    let inputs = body["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert!(
        !inputs.is_empty()
            && inputs
                .iter()
                .all(|text| text.starts_with(EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX))
    );
    let reply = {
        let mut w = wire.lock().unwrap();
        w.calls.push(inputs.clone());
        w.script.pop_front().unwrap_or(Reply::Good)
    };
    match reply {
        Reply::RateLimit => (
            StatusCode::TOO_MANY_REQUESTS,
            AxumJson(json!({"error":"fixture limit"})),
        )
            .into_response(),
        Reply::Malformed => (StatusCode::OK, "{fixture malformed body").into_response(),
        Reply::Zero => AxumJson(json!(vec![vec![0.0f32; 512]; inputs.len()])).into_response(),
        Reply::Hold { entered, release } => {
            entered.notify_one();
            release.notified().await;
            AxumJson(json!(
                inputs.iter().map(|text| vector(text)).collect::<Vec<_>>()
            ))
            .into_response()
        }
        Reply::Good => AxumJson(json!(
            inputs.iter().map(|text| vector(text)).collect::<Vec<_>>()
        ))
        .into_response(),
    }
}

fn configured(local: &Local) -> crate::config::Config {
    let mut c = config();
    c.voice.auto_transcribe = false;
    c.voice.asr_provider = "gemini".into();
    c.voice.asr_model = "fixture-gemini".into();
    c.voice.asr_shadow_model = "fixture-groq-video".into();
    c.voice.send_full_file = true;
    c.community.chats.get_mut("main").unwrap().stats = true;
    c.chat_registry = crate::community::ChatRegistry::new(&c.community).unwrap();
    c.chat_retrieval_embeddings_enabled = true;
    c.chat_retrieval_embedding_url = local.url.clone();
    c.chat_retrieval_embedding_model = EMBEDDINGGEMMA2_MODEL_ID.into();
    c.chat_retrieval_embedding_document_prefix = EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX.into();
    c.chat_retrieval_embedding_query_prefix = EMBEDDINGGEMMA2_RAG_QUERY_PREFIX.into();
    c.chat_retrieval_embedding_timeout_sec = 5;
    c.chat_retrieval_embedding_batch_size = 16;
    c.chat_retrieval_embedding_poll_sec = 1;
    c
}
/// Existing local Gemma wire, reusable without constructing another owner.
pub(super) struct CursedGemmaFixture(Local);
impl CursedGemmaFixture {
    pub(super) async fn start() -> Self {
        Self(Local::start().await)
    }
    pub(super) fn configure(&self, c: &mut crate::config::Config) {
        c.chat_retrieval_embeddings_enabled = true;
        c.chat_retrieval_embedding_url = self.0.url.clone();
        c.chat_retrieval_embedding_model = EMBEDDINGGEMMA2_MODEL_ID.into();
        c.chat_retrieval_embedding_document_prefix = EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX.into();
        c.chat_retrieval_embedding_query_prefix = EMBEDDINGGEMMA2_RAG_QUERY_PREFIX.into();
        c.chat_retrieval_embedding_timeout_sec = 5;
        c.chat_retrieval_embedding_batch_size = 16;
        c.chat_retrieval_embedding_poll_sec = 1;
    }
    pub(super) fn assert_mock_clean(&self) {
        self.0.request_probe.assert_clean();
        assert_eq!(
            self.0.request_probe.requests(),
            self.0.calls().len(),
            "unrecorded Gemma wire request"
        );
    }
    pub(super) fn calls(&self) -> usize {
        self.0.calls().len()
    }
    pub(super) async fn exercise(&self, state: &AppState) {
        let native = state.native_archive_database().unwrap();
        dispatch(state, incoming(NEW, ACTOR, FIRST_TEXT))
            .await
            .unwrap();
        let mut edit = incoming(201, 7001, EDIT_TEXT)["message"].clone();
        edit["edit_date"] = json!(1767225615);
        dispatch(state, json!({"update_id":998710,"edited_message":edit}))
            .await
            .unwrap();
        assert_eq!(job(&native, NEW).await.status, "pending");
        assert_eq!(job(&native, 201).await.status, "pending");
        let mut supervisor = WorkerSupervisor::new();
        spawn_selected_embedding_worker(&mut supervisor, state.clone()).unwrap();
        supervisor
            .supervise_until(async {
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        if job(&native, NEW).await.status == "ready"
                            && job(&native, 201).await.status == "ready"
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        for _ in 0..16 {
            if !process_next_selected_embedding_batch(state).await.unwrap() {
                break;
            }
        }
        assert!(!process_next_selected_embedding_batch(state).await.unwrap());
        assert_ready(&job(&native, NEW).await, FIRST_TEXT);
        assert_ready(&job(&native, 201).await, EDIT_TEXT);
        let calls = self.0.calls();
        assert!(
            calls.iter().flatten().any(|t| t.ends_with(FIRST_TEXT))
                && calls.iter().flatten().any(|t| t.ends_with(EDIT_TEXT))
        );
    }
    pub(super) async fn assert_grouped_ready(&self, state: &AppState, id: i64, text: &str) {
        let db = state.native_archive_database().unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if job(&db, id).await.status == "ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_ready(&job(&db, id).await, text);
        assert!(self.0.calls().iter().flatten().any(|t| t.ends_with(text)));
    }
    pub(super) async fn verify_vector(
        &self,
        reader: &crate::features::search_turso::readiness::RevisionBoundNativeReader,
    ) {
        reader
            .verify_published_gemma_vector(NEW, EMBEDDINGGEMMA2_MODEL_ID, &vector(FIRST_TEXT))
            .await
            .unwrap();
    }
}

fn incoming(id: i64, user: i64, text: &str) -> Json {
    json!({"update_id":id,"message":{"message_id":id,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":user,"is_bot":false,"first_name":"fixture"},"text":text}})
}
#[derive(Debug)]
struct Job {
    status: String,
    attempts: i64,
    generation: i64,
    model: Option<String>,
    embedding: Option<String>,
    error: Option<String>,
    deadline: String,
    lease: Option<String>,
}
async fn job(db: &turso::Database, id: i64) -> Job {
    let c = db.connect().unwrap();
    let mut rows=c.query("SELECT status,attempts,claim_generation,embedding_model,embedding,error_kind,next_attempt_at,lease_expires_at FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=?",(CHAT,id)).await.unwrap();
    let r = rows
        .next()
        .await
        .unwrap()
        .expect("actual embedding job missing");
    Job {
        status: r.get(0).unwrap(),
        attempts: r.get(1).unwrap(),
        generation: r.get(2).unwrap(),
        model: r.get(3).unwrap(),
        embedding: r.get(4).unwrap(),
        error: r.get(5).unwrap(),
        deadline: r.get(6).unwrap(),
        lease: r.get(7).unwrap(),
    }
}
fn assert_ready(job: &Job, text: &str) {
    assert_eq!(job.status, "ready");
    assert_eq!(job.model.as_deref(), Some(EMBEDDINGGEMMA2_MODEL_ID));
    assert_eq!(
        job.embedding.as_deref(),
        Some(pgvector_literal(&vector(text)).unwrap().as_str())
    );
    assert!(job.error.is_none() && job.lease.is_none() && job.generation > 0);
}
fn assert_retry(job: &Job, kind: &str, before: DateTime<Utc>) {
    assert_eq!(job.status, "retry_wait");
    assert_eq!(job.error.as_deref(), Some(kind));
    assert_eq!(job.attempts, 1);
    assert!(job.embedding.is_none() && job.model.is_none() && job.lease.is_none());
    let deadline = crate::db::turso_time::parse_canonical_timestamp(&job.deadline).unwrap();
    assert!(
        deadline >= before + chrono::Duration::seconds(15)
            && deadline <= Utc::now() + chrono::Duration::seconds(16)
    );
}
async fn due(db: &turso::Database, id: i64, expired: bool) {
    // Synthetic test clock injection only; verify worker originally chose
    // its genuine future deadline before expiring this isolated test row.
    let c = db.connect().unwrap();
    let sql = if expired {
        "UPDATE telegram_message_embeddings_gemma2 SET lease_expires_at=?1 WHERE chat_id=?2 AND message_id=?3 AND status='processing'"
    } else {
        "UPDATE telegram_message_embeddings_gemma2 SET next_attempt_at=?1 WHERE chat_id=?2 AND message_id=?3 AND status='retry_wait'"
    };
    let past =
        crate::db::turso_time::canonical_timestamp(Utc::now() - chrono::Duration::seconds(60));
    assert_eq!(c.execute(sql, (past.as_str(), CHAT, id)).await.unwrap(), 1);
}

#[test]
#[ignore = "requires independently audited corrective v3 receipt + disposable PG16 lexical fixture + loopback Gemma2 provider"]
fn actual_corrective21_composed_gemma2_supervisor_and_vector_freshness() {
    run_on_stack(run);
}
async fn run() {
    let (source, activated, hashes, expected, plan, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    let projected = dir.path().join("gemma-source.db");
    copy_pair(&activated, &copy);
    {
        let db = database(&copy).await;
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT key,value FROM _turso_migration_meta WHERE key IN ('snapshot_id','last_change_seq') ORDER BY key",()).await.unwrap();
        let mut seen = Vec::new();
        while let Some(r) = rows.next().await.unwrap() {
            seen.push((r.get::<String>(0).unwrap(), r.get::<String>(1).unwrap()));
        }
        assert_eq!(
            seen,
            [
                ("last_change_seq".into(), "0".into()),
                ("snapshot_id".into(), origin.snapshot.clone())
            ]
        );
        drop(rows);
        create_projection(&c, &projected, plan, &expected).await;
    }
    let native = database(&projected).await;
    let proof = AuditedProjectionProof {
        native: native.clone(),
        plan,
        origin_snapshot: origin.snapshot.clone(),
        capture_seq: 0,
        scope: CHAT,
        receipt_sha256: origin.receipt_sha,
    };
    proof.validate_initial().await.unwrap();
    let pin = ShadowPin {
        instance_id: "combined-gemma2".into(),
        scope_chat_id: CHAT,
        snapshot_id: origin.snapshot,
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("lexical-generations");
    std::fs::create_dir(&out).unwrap();
    let (publisher, gate) = readiness::activate_verified_composed_projection(
        proof,
        pin.clone(),
        &out,
        &dir.path().join("lexical-ready.json"),
    )
    .await
    .unwrap();
    publisher.refresh().await.unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    let mut vector_pin = pin;
    vector_pin.gemma2_model = Some(EMBEDDINGGEMMA2_MODEL_ID.into());
    let vector_out = dir.path().join("vector-generations");
    std::fs::create_dir(&vector_out).unwrap();
    let vector_publisher = NativeSearchPublisher::new_revision(
        gate.clone(),
        vector_pin,
        &vector_out,
        &dir.path().join("vector-ready.json"),
    )
    .unwrap();
    // Historical copied ready vector uses an intentionally different model;
    // exact publisher must refuse, never coerce or silently relabel it.
    assert_eq!(
        job(&native, 201).await.model.as_deref(),
        Some("synthetic-512")
    );
    assert!(vector_publisher.refresh().await.is_err());
    assert!(!dir.path().join("vector-ready.json").exists());
    let local = Local::start().await;
    for domain in 0..7 {
        let mut cfg = configured(&local);
        match domain {
            0 => cfg.chat_retrieval_embedding_model = "wrong".into(),
            1 => cfg.chat_retrieval_embedding_document_prefix = "wrong".into(),
            2 => cfg.chat_retrieval_embedding_url = "http://192.0.2.1:1".into(),
            3 => cfg.chat_retrieval_shadow_enabled = true,
            4 => cfg.chat_retrieval_evidence_enabled = true,
            5 => cfg.rag_enabled = true,
            _ => cfg.community.public_mcp.enabled = true,
        }
        assert!(
            fresh_state(cfg)
                .await
                .with_staged_native_composed_reports_voice_embeddings_at(&reader, CHAT, Utc::now)
                .await
                .is_err()
        );
    }
    assert!(local.calls().is_empty());
    assert!(reader.writer_binding(CHAT - 1).is_err());
    let writer = reader.writer_binding(CHAT).unwrap();
    assert_eq!(writer.scope_chat_id(), CHAT);
    assert!(Arc::ptr_eq(
        &writer.current_gate().await.unwrap(),
        &reader.qualified_writer_gate(CHAT).await.unwrap()
    ));
    let state = fresh_state(configured(&local))
        .await
        .with_staged_native_composed_reports_voice_embeddings_at(&reader, CHAT, Utc::now)
        .await
        .unwrap();
    assert!(
        state
            .fixture_postgres_origin()
            .is_some_and(|pool| pool.is_closed())
    );
    assert!(state.staged_voice_repo().unwrap().is_some());
    assert!(state.native_topword.is_some());
    let mut bad = state.clone();
    Arc::make_mut(&mut bad.config).chat_retrieval_embedding_url = "http://192.0.2.1:1".into();
    assert!(process_next_selected_embedding_batch(&bad).await.is_err());
    assert!(local.calls().is_empty());
    dispatch(&state, incoming(NEW, ACTOR, FIRST_TEXT))
        .await
        .unwrap();
    // Rewrite the *actual source* through its normal edit route in the
    // disposable copied fixture; no direct mutation of imported model IDs.
    let mut edit = incoming(201, 7001, EDIT_TEXT)["message"].clone();
    edit["edit_date"] = json!(1767225615);
    dispatch(&state, json!({"update_id":998710,"edited_message":edit}))
        .await
        .unwrap();
    assert_eq!(job(&native, NEW).await.status, "pending");
    assert_eq!(job(&native, 201).await.status, "pending");
    let mut supervisor = WorkerSupervisor::new();
    spawn_selected_embedding_worker(&mut supervisor, state.clone()).unwrap();
    supervisor
        .supervise_until(async {
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if job(&native, NEW).await.status == "ready"
                        && job(&native, 201).await.status == "ready"
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        })
        .await
        .unwrap();
    // Finish any other *synthetic imported* due jobs with the same local
    // provider. Do not edit imported deadlines or operate real profiles.
    for _ in 0..8 {
        if !process_next_selected_embedding_batch(&state).await.unwrap() {
            break;
        }
    }
    assert!(!process_next_selected_embedding_batch(&state).await.unwrap());
    assert_ready(&job(&native, NEW).await, FIRST_TEXT);
    assert_ready(&job(&native, 201).await, EDIT_TEXT);
    let calls = local.calls();
    assert!(
        calls.iter().flatten().any(|t| t.ends_with(FIRST_TEXT))
            && calls.iter().flatten().any(|t| t.ends_with(EDIT_TEXT))
    );
    assert!(reader.qualified_writer_gate(CHAT).await.is_err());
    assert!(writer.current_gate().await.is_err());
    vector_publisher.refresh().await.unwrap();
    let first_vector = vector_publisher.open_revision_current().await.unwrap();
    first_vector
        .verify_published_gemma_vector(NEW, EMBEDDINGGEMMA2_MODEL_ID, &vector(FIRST_TEXT))
        .await
        .unwrap();
    first_vector
        .verify_published_gemma_vector(201, EMBEDDINGGEMMA2_MODEL_ID, &vector(EDIT_TEXT))
        .await
        .unwrap();

    dispatch(&state, incoming(RATE, ACTOR, RATE_TEXT))
        .await
        .unwrap();
    assert!(
        first_vector
            .verify_published_gemma_vector(NEW, EMBEDDINGGEMMA2_MODEL_ID, &vector(FIRST_TEXT))
            .await
            .is_err()
    );
    local.script([Reply::RateLimit, Reply::RateLimit]);
    let before = Utc::now();
    let calls = local.calls().len();
    assert!(process_next_selected_embedding_batch(&state).await.unwrap());
    assert_eq!(local.calls().len(), calls + 2);
    assert_retry(&job(&native, RATE).await, "http_429", before);
    assert!(!process_next_selected_embedding_batch(&state).await.unwrap());
    assert_eq!(local.calls().len(), calls + 2);
    due(&native, RATE, false).await;
    local.script([Reply::Malformed, Reply::Good]);
    assert!(process_next_selected_embedding_batch(&state).await.unwrap());
    assert_eq!(local.calls().len(), calls + 4);
    assert_ready(&job(&native, RATE).await, RATE_TEXT);

    dispatch(&state, incoming(ZERO, ACTOR, ZERO_TEXT))
        .await
        .unwrap();
    local.script([Reply::Zero, Reply::Zero]);
    let before = Utc::now();
    let calls = local.calls().len();
    assert!(process_next_selected_embedding_batch(&state).await.unwrap());
    assert_eq!(local.calls().len(), calls + 2);
    assert_retry(&job(&native, ZERO).await, "embedding_failed", before);
    due(&native, ZERO, false).await;
    assert!(process_next_selected_embedding_batch(&state).await.unwrap());
    assert_ready(&job(&native, ZERO).await, ZERO_TEXT);

    dispatch(&state, incoming(UNKNOWN, ACTOR, UNKNOWN_TEXT))
        .await
        .unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    local.script([Reply::Hold {
        entered: entered.clone(),
        release: release.clone(),
    }]);
    let task = tokio::spawn({
        let state = state.clone();
        async move { process_next_selected_embedding_batch(&state).await }
    });
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    let old = job(&native, UNKNOWN).await;
    assert_eq!(old.status, "processing");
    assert!(old.embedding.is_none());
    assert!(
        crate::db::turso_time::parse_canonical_timestamp(old.lease.as_deref().unwrap()).unwrap()
            > Utc::now()
    );
    let old_claim = {
        let c = native.connect().unwrap();
        let mut rows=c.query("SELECT text,raw_json,edited_at FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,UNKNOWN)).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        EmbeddingJob {
            chat_id: CHAT,
            message_id: UNKNOWN.try_into().unwrap(),
            text: r.get(0).unwrap(),
            attempts: old.attempts.try_into().unwrap(),
            claim_generation: old.generation,
            revision_raw: r.get(1).unwrap(),
            revision_edited_at: r
                .get::<Option<String>>(2)
                .unwrap()
                .map(|s| crate::db::turso_time::parse_canonical_timestamp(&s).unwrap()),
        }
    };
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    release.notify_one();
    assert_eq!(job(&native, UNKNOWN).await.generation, old.generation);
    assert!(!process_next_selected_embedding_batch(&state).await.unwrap());
    due(&native, UNKNOWN, true).await;
    assert!(process_next_selected_embedding_batch(&state).await.unwrap());
    let recovered = job(&native, UNKNOWN).await;
    assert_ready(&recovered, UNKNOWN_TEXT);
    assert!(recovered.generation > old.generation);
    let (repo, _) = state
        .archive_ingress
        .staged_embedding_worker(&state.inbox, state.archive_bot_id, &state.config)
        .unwrap();
    assert_eq!(
        repo.mark_gemma2_ready(&old_claim, &vec![0.5; 512], EMBEDDINGGEMMA2_MODEL_ID)
            .await
            .unwrap(),
        CasResult::LeaseLost
    );
    assert_ready(&job(&native, UNKNOWN).await, UNKNOWN_TEXT);
    assert!(!process_next_selected_embedding_batch(&state).await.unwrap());
    vector_publisher.refresh().await.unwrap();
    let fresh = vector_publisher.open_revision_current().await.unwrap();
    for (id, text) in [
        (NEW, FIRST_TEXT),
        (201, EDIT_TEXT),
        (RATE, RATE_TEXT),
        (ZERO, ZERO_TEXT),
        (UNKNOWN, UNKNOWN_TEXT),
    ] {
        fresh
            .verify_published_gemma_vector(id, EMBEDDINGGEMMA2_MODEL_ID, &vector(text))
            .await
            .unwrap();
    }
    let c = native.connect().unwrap();
    gate.require_live_owner_snapshot(&c).await.unwrap();
    gate.personal_activation()
        .unwrap()
        .validate(&c)
        .await
        .unwrap();
    super::personal_words::parity(&c).await;
    assert!(local.wire.lock().unwrap().script.is_empty());
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
}
