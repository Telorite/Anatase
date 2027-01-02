//! Loopback wire harness for the actual worker. No real providers, credentials
//! or Telegram endpoints. Native archive integration uses this same harness.
use super::*;
use crate::features::first_comment::repo::inspect_post_comment_job;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

const CHAT: i64 = -1002;
const CHANNEL: i64 = -1001;
const BOT_ID: u64 = 777001;
const DRAFT: &str = "Память дорожает, а заводы не успевают. Прайсы в {CHAT_LINK:чатике}";
const ARCHIVED_TEXT: &str = "Память дорожает, а заводы не успевают. Прайсы в чатике";
const TEST_KEY: &str = "ANATASE_FIRST_COMMENT_WIRE_FIXTURE_KEY";
const TEST_INVITE: &str = "ANATASE_FIRST_COMMENT_WIRE_FIXTURE_INVITE";
static FIXTURE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
struct FixtureEnvironment;
impl FixtureEnvironment {
    fn new() -> Self {
        assert!(std::env::var_os(TEST_KEY).is_none());
        assert!(std::env::var_os(TEST_INVITE).is_none());
        unsafe {
            std::env::set_var(TEST_KEY, "local-fixture-only");
            std::env::set_var(TEST_INVITE, "https://t.me/fixture");
        }
        Self
    }
}
impl Drop for FixtureEnvironment {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var(TEST_KEY);
            std::env::remove_var(TEST_INVITE);
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum SendCase {
    Confirmed,
    RateLimited,
    Unknown,
    UnverifiedBot,
}

#[derive(Default)]
struct Wire {
    model_calls: Vec<Value>,
    send_calls: Vec<Value>,
    member_calls: usize,
    file_lookups: Vec<String>,
    file_downloads: Vec<String>,
    outcomes: VecDeque<SendCase>,
}
struct Loopback {
    address: std::net::SocketAddr,
    wire: Arc<Mutex<Wire>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Loopback {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Loopback {
    async fn start() -> Self {
        let wire = Arc::new(Mutex::new(Wire::default()));
        let app = Router::new()
            .route("/v1/chat/completions", post(model))
            .route("/file/{*path}", get(telegram_file))
            .route("/{*path}", post(telegram))
            .with_state(wire.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            address,
            wire,
            task,
        }
    }
    fn bot(&self) -> teloxide::adaptors::DefaultParseMode<Bot> {
        Bot::new("777001:LOCAL_FIXTURE_ONLY")
            .set_api_url(format!("http://{}/", self.address).parse().unwrap())
            .parse_mode(teloxide::types::ParseMode::Html)
    }
    fn config(&self) -> Config {
        let mut config = crate::config::test_config();
        config.community.first_comment.enabled = true;
        config.community.first_comment.routes = vec![crate::config_file::FirstCommentRoute {
            source_channel_id: CHANNEL,
            discussion_chat: "main".into(),
            post_signature_marker: "fixture marker".into(),
            post_signature_aliases: Vec::new(),
            blocked_post_terms: vec!["blocked fixture".into()],
            invite_label: "чате".into(),
            invite_url_env: Some(TEST_INVITE.into()),
            prompt_profile: None,
        }];
        config
            .community
            .chats
            .get_mut("main")
            .unwrap()
            .invite_url_env = None;
        config.chat_invite_url = "https://t.me/fixture".into();
        config.search_enabled = false;
        config.rag_enabled = false;
        config.chat_retrieval_shadow_enabled = false;
        config.chat_retrieval_evidence_enabled = false;
        config.chat_retrieval_embeddings_enabled = false;
        config.send_owner_preview = false;
        config.comment_custom_emoji_id = None;
        config.tech_custom_emoji_id = None;
        config.amd_custom_emoji_id = None;
        config.radeon_custom_emoji_id = None;
        config.ryzen_custom_emoji_id = None;
        config.llm_proxy_url = None;
        config.llm_max_tokens = 256;
        config.first_comment_max_image_mb = 1;
        config.llm_profiles = Some(
            crate::llm::profiles::LlmProfiles::from_toml(&format!(
                r#"
[providers.fixture]
driver = "openai_compatible"
base_url = "http://{}/v1"
api_key_env = "{TEST_KEY}"
[models.fixture]
provider = "fixture"
model = "local-fixture"
[models.fixture.capabilities]
supports_images = true
supports_tools = false
supports_system_prompt = true
structured_output = "prompt_only"
context_window_tokens = 4096
max_output_tokens = 1024
request_timeout_sec = 2
thinking = "none"
[routes.first_comment]
models = ["fixture"]
[runtime]
"#,
                self.address
            ))
            .unwrap(),
        );
        config
    }
    fn script(&self, cases: &[SendCase]) {
        self.wire
            .lock()
            .unwrap()
            .outcomes
            .extend(cases.iter().copied());
    }
}

async fn model(State(wire): State<Arc<Mutex<Wire>>>, Json(request): Json<Value>) -> Json<Value> {
    let invalid = request.to_string().contains("bad-model-case");
    wire.lock().unwrap().model_calls.push(request);
    let output = if invalid {
        "{\"comment\":\"невалидный ответ\",\"used_search_result_id\":null,\"used_chat_message_ids\":[]}".to_owned()
    } else {
        json!({"comment":DRAFT,"used_search_result_id":null,"used_chat_message_ids":[]}).to_string()
    };
    Json(
        json!({"id":"local-comment-model","object":"chat.completion","created":1,"model":"local-fixture","choices":[{"index":0,"message":{"role":"assistant","content":output},"finish_reason":"stop"}]}),
    )
}
async fn telegram(
    Path(path): Path<String>,
    State(wire): State<Arc<Mutex<Wire>>>,
    body: axum::body::Bytes,
) -> Response {
    let request: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body).expect("local Telegram request JSON")
    };
    match path.rsplit('/').next().unwrap().to_ascii_lowercase().as_str(){
        "getfile" => {
            let id = request["file_id"].as_str().expect("file ID");
            wire.lock().unwrap().file_lookups.push(id.to_owned());
            if id == "lookup-refused" {
                return (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error_code":400,"description":"Bad Request: wrong file identifier"}))).into_response();
            }
            let size = match id {
                "image-ok" => 13,
                "declared-oversized" => 1024*1024+1,
                "actual-oversized" | "download-refused" => 1,
                other => panic!("unexpected fixture file ID {other}"),
            };
            Json(json!({"ok":true,"result":{"file_id":id,"file_unique_id":id,"file_size":size,"file_path":format!("photos/{id}.jpg")}})).into_response()
        }
        "getchatmembercount"=>{
            assert_eq!(request["chat_id"],CHAT);
            wire.lock().unwrap().member_calls+=1;
            Json(json!({"ok":true,"result":123})).into_response()
        }
        "getme"=>Json(json!({"ok":true,"result":{"id":BOT_ID,"is_bot":true,"first_name":"fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false}})).into_response(),
        "sendmessage"=>{
            assert_eq!(request["chat_id"],CHAT);
            let mut wire=wire.lock().unwrap();
            let case=wire.outcomes.pop_front().expect("unexpected local Telegram send");
            let reply_id=i32::try_from(request["reply_parameters"]["message_id"].as_i64().expect("real reply parameters")).unwrap();
            let reply=serde_json::to_value(forwarded(reply_id,CHANNEL,"Проверка поста о памяти и заводах\nfixture marker",true)).unwrap();
            wire.send_calls.push(request);
            let message_id=1900000000+wire.send_calls.len() as i32;
            match case {
                SendCase::RateLimited=>(StatusCode::TOO_MANY_REQUESTS,Json(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response(),
                SendCase::Unknown=>(StatusCode::OK,"{invalid-json").into_response(),
                SendCase::Confirmed|SendCase::UnverifiedBot=>{
                    let bot_id=if matches!(case,SendCase::Confirmed){BOT_ID}else{BOT_ID+1};
                    // Telegram resolves the rendered HTML link to a text_link
                    // entity. Preserve the actual UTF-16 range and URL; a
                    // plain-text fixture would wrongly skip URL evidence.
                    let label="чатике";
                    let offset=ARCHIVED_TEXT.rfind(label).map(|pos|ARCHIVED_TEXT[..pos].encode_utf16().count()).unwrap();
                    Json(json!({"ok":true,"result":{"message_id":message_id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":bot_id,"is_bot":true,"first_name":"fixture"},"text":ARCHIVED_TEXT,
                        "entities":[{"type":"text_link","offset":offset,"length":label.encode_utf16().count(),"url":"https://t.me/fixture"}],
                        "reply_to_message":reply}})).into_response()
                }
            }
        }
        other=>panic!("unexpected local Telegram request {other}"),
    }
}

async fn telegram_file(Path(path): Path<String>, State(wire): State<Arc<Mutex<Wire>>>) -> Response {
    let id = path
        .strip_prefix("bot777001:LOCAL_FIXTURE_ONLY/photos/")
        .and_then(|path| path.strip_suffix(".jpg"))
        .expect("local file path");
    wire.lock().unwrap().file_downloads.push(id.to_owned());
    match id {
        "image-ok" => b"fixture image".to_vec().into_response(),
        "actual-oversized" => vec![7u8; 1024 * 1024 + 1].into_response(),
        "download-refused" => StatusCode::NOT_FOUND.into_response(),
        other => panic!("unexpected local file download {other}"),
    }
}

fn forwarded(id: i32, channel: i64, text: &str, automatic: bool) -> Message {
    serde_json::from_value(json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "sender_chat":{"id":channel,"type":"channel","title":"fixture"},
        "is_automatic_forward":automatic,"forward_origin":{"type":"channel","date":1699999999,"chat":{"id":channel,"type":"channel","title":"fixture"},"message_id":id+1000},"text":text})).unwrap()
}

const PHOTO_CASES: [&str; 5] = [
    "image-ok",
    "declared-oversized",
    "actual-oversized",
    "lookup-refused",
    "download-refused",
];

fn photo_messages() -> Vec<Message> {
    PHOTO_CASES.iter().enumerate().map(|(index, id)| {
        let mut wire = serde_json::to_value(forwarded(400 + index as i32, CHANNEL, "Проверка поста с фото о памяти\nfixture marker", true)).unwrap();
        let text = wire.as_object_mut().unwrap().remove("text").unwrap();
        wire["caption"] = text;
        wire["photo"] = json!([
            {"file_id":"thumbnail-not-selected","file_unique_id":"thumbnail-not-selected","width":10,"height":10,"file_size":1},
            {"file_id":id,"file_unique_id":id,"width":100,"height":100,"file_size":13}
        ]);
        serde_json::from_value(wire).unwrap()
    }).collect()
}

/// Same worker/Telegram/model fixture for both stores, after all existing
/// text-delivery and restart assertions have already completed.
async fn exercise_photo_runtime<R: PipelineCommentRepository>(
    local: &Loopback,
    state: &AppState,
    repo: &R,
    mode: PreparationMode,
) {
    let (model_before, send_before, member_before) = {
        let wire = local.wire.lock().unwrap();
        (
            wire.model_calls.len(),
            wire.send_calls.len(),
            wire.member_calls,
        )
    };
    local.script(&[SendCase::Confirmed]);
    for (index, message) in photo_messages().iter().enumerate() {
        let id = maybe_comment_post_with_repo(message, state, repo)
            .await
            .unwrap()
            .unwrap();
        assert!(
            process_next_comment_with_repo(&local.bot(), state, repo, mode)
                .await
                .unwrap()
        );
        let stored = inspect_post_comment_job(repo, id).await.unwrap().unwrap();
        assert_eq!(stored.attempts, 1);
        if index == 0 {
            assert_eq!(stored.status, "sent");
            assert_eq!(stored.error_kind, None);
            assert!(stored.bot_comment_message_id.is_some());
        } else {
            assert_eq!(stored.status, "retry_wait");
            assert_eq!(stored.error_kind.as_deref(), Some("image_unavailable"));
            assert!(stored.bot_comment_message_id.is_none());
        }
    }
    let wire = local.wire.lock().unwrap();
    assert_eq!(wire.file_lookups, PHOTO_CASES);
    assert_eq!(
        wire.file_downloads,
        ["image-ok", "actual-oversized", "download-refused"]
    );
    assert_eq!(wire.model_calls.len(), model_before + 1);
    assert_eq!(wire.send_calls.len(), send_before + 1);
    assert_eq!(wire.member_calls, member_before + 1);
    assert!(wire.outcomes.is_empty());
    assert_eq!(
        wire.send_calls[send_before]["reply_parameters"]["message_id"],
        400
    );
    let parts = wire.model_calls[model_before]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .collect::<Vec<_>>();
    let images = parts
        .iter()
        .filter(|part| part["type"] == "image_url")
        .map(|part| part["image_url"]["url"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(images, ["data:image/jpeg;base64,Zml4dHVyZSBpbWFnZQ=="]);
}

struct Outcomes {
    confirmed: i64,
    rejected: i64,
    unknown: i64,
    unverified: i64,
    invalid_model: i64,
    archived_message: i32,
}
async fn exercise_runtime<R: PipelineCommentRepository>(
    local: &Loopback,
    state: &AppState,
    repo: &R,
    mode: PreparationMode,
) -> Outcomes {
    let bot = local.bot();
    local.script(&[
        SendCase::Confirmed,
        SendCase::RateLimited,
        SendCase::Unknown,
        SendCase::UnverifiedBot,
    ]);
    for msg in [
        forwarded(10, CHANNEL, "Пост\nfixture marker", false),
        forwarded(11, CHANNEL - 99, "Пост\nfixture marker", true),
        forwarded(12, CHANNEL, "Пост без подписи", true),
        forwarded(13, CHANNEL, "blocked fixture\nfixture marker", true),
    ] {
        assert!(
            maybe_comment_post_with_repo(&msg, state, repo)
                .await
                .unwrap()
                .is_none()
        );
    }
    let mut ids = Vec::new();
    for (offset, expected) in ["sent", "retry_wait", "delivery_unknown", "delivery_unknown"]
        .into_iter()
        .enumerate()
    {
        let message = forwarded(
            100 + offset as i32,
            CHANNEL,
            "Проверка поста о памяти и заводах\nfixture marker",
            true,
        );
        let id = maybe_comment_post_with_repo(&message, state, repo)
            .await
            .unwrap()
            .unwrap();
        assert!(
            maybe_comment_post_with_repo(&message, state, repo)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            process_next_comment_with_repo(&bot, state, repo, mode)
                .await
                .unwrap()
        );
        let stored = inspect_post_comment_job(repo, id).await.unwrap().unwrap();
        assert_eq!((stored.status.as_str(), stored.attempts), (expected, 1));
        if expected == "sent" {
            assert_eq!(stored.bot_comment_message_id, Some(1900000001));
        } else {
            assert_eq!(stored.bot_comment_message_id, None);
        }
        ids.push(id);
    }
    let bad = forwarded(200, CHANNEL, "bad-model-case\nfixture marker", true);
    let invalid_model = maybe_comment_post_with_repo(&bad, state, repo)
        .await
        .unwrap()
        .unwrap();
    assert!(
        process_next_comment_with_repo(&bot, state, repo, mode)
            .await
            .unwrap()
    );
    let state_row = inspect_post_comment_job(repo, invalid_model)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state_row.status, "retry_wait");
    assert!(state_row.bot_comment_message_id.is_none());
    assert!(
        !process_next_comment_with_repo(&bot, state, repo, mode)
            .await
            .unwrap()
    );
    let observed = local.wire.lock().unwrap();
    assert_eq!(
        observed.send_calls.len(),
        4,
        "one wire attempt per delivery, none for invalid model"
    );
    assert!(observed.outcomes.is_empty());
    assert_eq!(observed.member_calls, 5);
    assert!(
        observed.model_calls.len() >= 6,
        "validator retry must happen for invalid structured response"
    );
    for (index, request) in observed.send_calls.iter().enumerate() {
        assert_eq!(
            request["reply_parameters"]["message_id"],
            100 + index as i32
        );
        let rendered = request["text"].as_str().unwrap();
        assert!(rendered.contains("Память дорожает"));
        assert!(rendered.contains("https://t.me/fixture"));
        assert!(!rendered.contains("{CHAT_LINK"));
    }
    assert!(
        observed.model_calls[0]
            .to_string()
            .contains("Проверка поста")
    );
    assert!(
        !observed.model_calls[0]
            .to_string()
            .contains("fixture marker")
    );
    Outcomes {
        confirmed: ids[0],
        rejected: ids[1],
        unknown: ids[2],
        unverified: ids[3],
        invalid_model,
        archived_message: 1900000001,
    }
}

fn fixture_runtime<Fut: std::future::Future<Output = ()> + 'static>(run: fn() -> Fut) {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run())
        })
        .unwrap()
        .join()
        .unwrap();
}

fn expected_url_evidence() -> (String, String, String, String, String, i64, i64) {
    use sha2::{Digest, Sha256};
    let hash: String = Sha256::digest(b"nedobot-url-evidence-v1\0url\0https://t.me/fixture")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    (
        "url".into(),
        "telegram_entity".into(),
        "t.me".into(),
        "https://t.me/…".into(),
        hash,
        1,
        1,
    )
}

#[test]
#[ignore = "requires disposable PostgreSQL first-comment runtime fixture"]
fn postgres_actual_first_comment_loopback_runtime() {
    fixture_runtime(run_postgres_actual_first_comment_loopback_runtime);
}
async fn run_postgres_actual_first_comment_loopback_runtime() {
    let url = std::env::var("TEST_DATABASE_URL").expect("disposable PG fixture required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "poll_contract"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.post_comment_jobs') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    crate::db::migrate(&pool).await.unwrap();
    // Unique local synthetic values, never provider credentials.
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_environment = FixtureEnvironment::new();
    let local = Loopback::start().await;
    let mut state = AppState::new(pool.clone(), local.config());
    let identity = local.bot().get_me().await.unwrap();
    state.archive_bot_id = Some(i64::try_from(identity.id.0).unwrap());
    assert_eq!(state.archive_bot_id, Some(BOT_ID as i64));
    // The discussion posts enter the real archive before the worker.
    for id in 100..=103 {
        let msg = forwarded(
            id,
            CHANNEL,
            "Проверка поста о памяти и заводах\nfixture marker",
            true,
        );
        crate::db::telegram::save_telegram_message(&pool, &msg, &state.config)
            .await
            .unwrap();
    }
    let out = exercise_runtime(&local, &state, &pool, PreparationMode::Postgres).await;
    let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM telegram_messages WHERE chat_id=$1 AND message_id BETWEEN $2 AND $2+4),(SELECT count(*) FROM llm_generations WHERE post_comment_job_id=$3),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id=$3)")
        .bind(CHAT).bind(out.archived_message).bind(out.confirmed).fetch_one(&pool).await.unwrap();
    assert_eq!(
        counts,
        (1, 1, 1),
        "archive fence must correspond to an actual stored confirmed public message"
    );
    let text: String =
        sqlx::query_scalar("SELECT text FROM telegram_messages WHERE chat_id=$1 AND message_id=$2")
            .bind(CHAT)
            .bind(out.archived_message)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(text, ARCHIVED_TEXT);
    let evidence:Vec<(String,String,String,String,String,i64,i64)>=sqlx::query_as("SELECT e.kind,e.source,e.host,e.display_hint,e.target_sha256::text,e.privacy_sensitive::int::bigint,r.target_count::bigint FROM telegram_message_url_evidence e JOIN telegram_message_url_evidence_runs r USING(chat_id,message_id,parser_version) WHERE e.chat_id=$1 AND e.message_id BETWEEN $2 AND $2+4").bind(CHAT).bind(out.archived_message).fetch_all(&pool).await.unwrap();
    assert_eq!(evidence, vec![expected_url_evidence()]);

    let rejected_counts:(i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM llm_generations WHERE post_comment_job_id=ANY($1)),(SELECT count(*) FROM post_history_entries WHERE post_comment_job_id=ANY($1))")
        .bind(&[out.rejected,out.unknown,out.unverified,out.invalid_model][..]).fetch_one(&pool).await.unwrap();
    assert_eq!(rejected_counts, (0, 0));
    // Fresh pool and worker state must not retransmit uncertain jobs.
    pool.close().await;
    let reopened = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .unwrap();
    let mut restarted = AppState::new(reopened.clone(), local.config());
    restarted.archive_bot_id = Some(BOT_ID as i64);
    assert!(
        !process_next_post_comment_job(&local.bot(), &restarted)
            .await
            .unwrap()
    );
    assert_eq!(local.wire.lock().unwrap().send_calls.len(), 4);
    for msg in photo_messages() {
        crate::db::telegram::save_telegram_message(&reopened, &msg, &restarted.config)
            .await
            .unwrap();
    }
    exercise_photo_runtime(&local, &restarted, &reopened, PreparationMode::Postgres).await;
    native::verify_native_research_worker_and_pg(Some(&reopened)).await;
}

#[path = "runtime_tests/native.rs"]
mod native;
