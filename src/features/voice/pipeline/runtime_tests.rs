//! Actual PostgreSQL voice worker over loopback Telegram, ASR and cleanup.
//! No real credentials, providers, external network requests or production.
use super::*;
use crate::{config::Config, telegram_fixture::fixture_request};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const CHAT: i64 = -1002;
const BOT_ID: u64 = 777002;
const USER_ID: u64 = 700001;
const SPEECH: &str = "Тестовая запись о проверке очереди.";
const TEST_KEY: &str = "ANATASE_VOICE_WIRE_FIXTURE_KEY";

#[derive(Clone, Copy, Debug)]
enum AsrCase {
    Speech,
    LongSpeech,
    Silence,
    Malformed,
}
#[derive(Clone, Copy, Debug)]
enum EditCase {
    Confirmed,
    Unknown,
    RateLimited,
    UnverifiedBot,
}
#[derive(Clone, Copy, Debug)]
enum FileCase {
    Audio,
    Video,
    Oversized,
}
#[derive(Clone, Copy, Debug)]
enum PreviewCase {
    Confirmed,
    UnknownAfterAcceptance,
    RateLimited,
    AcceptedWithoutId,
}

#[derive(Clone, Copy, Debug)]
enum DocumentCase {
    Confirmed,
    Rejected,
    UnknownAfterAcceptance,
}
fn long_speech() -> String {
    format!("{} {}", SPEECH, "проверка ".repeat(600))
}

// Both actual runtime fixtures prove that the persisted active marker
// precedes the mock HTTP request. Native checks use the same clock and DB
// handle as the selected repository, not a second writer.
#[derive(Clone)]
enum MarkerStore {
    Pg(sqlx::PgPool),
    #[cfg(feature = "turso-ops")]
    Native {
        db: turso::Database,
        clock: std::sync::Arc<std::sync::atomic::AtomicI64>,
    },
}
impl MarkerStore {
    async fn assert_document_sending(&self, chat_id: i64, reply: i32) {
        let marker=match self {
            Self::Pg(pool)=>sqlx::query_as::<_,(String,String)>("SELECT status,full_text_delivery_state FROM voice_transcription_jobs WHERE chat_id=$1 AND message_id=$2").bind(chat_id).bind(reply).fetch_one(pool).await.unwrap(),
            #[cfg(feature="turso-ops")]
            Self::Native{db,..}=>{
                let c=db.connect().unwrap();let mut rows=c.query("SELECT status,full_text_delivery_state FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=?2",turso::params![chat_id,i64::from(reply)]).await.unwrap();let row=rows.next().await.unwrap().unwrap();(row.get(0).unwrap(),row.get(1).unwrap())
            }
        };
        assert_eq!(marker, ("delivering".into(), "sending".into()));
    }
    async fn assert_active(&self, chat_id: i64, reply: i32) {
        let marker=match self {
            Self::Pg(pool)=>sqlx::query_as::<_,(String,Option<i32>,bool)>("SELECT status,progress_message_id,lease_expires_at>now() FROM voice_transcription_jobs WHERE chat_id=$1 AND message_id=$2").bind(chat_id).bind(reply).fetch_one(pool).await.unwrap(),
            #[cfg(feature="turso-ops")]
            Self::Native{db,clock}=>{
                let c=db.connect().unwrap();
                let now=crate::db::turso_time::canonical_timestamp(chrono::DateTime::from_timestamp(clock.load(std::sync::atomic::Ordering::SeqCst),0).unwrap());
                let mut rows=c.query("SELECT status,progress_message_id,lease_expires_at>?3 FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=?2",turso::params![chat_id,i64::from(reply),now]).await.unwrap();
                let row=rows.next().await.unwrap().unwrap();
                (row.get::<String>(0).unwrap(),row.get::<Option<i64>>(1).unwrap().map(|v|i32::try_from(v).unwrap()),row.get::<i64>(2).unwrap()==1)
            }
        };
        assert_eq!(
            marker,
            ("preview_sending".to_owned(), None, true),
            "durable active marker must precede every actual mock preview request"
        );
    }
}
static FIXTURE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Wire {
    chat_id: i64,
    bot_id: u64,
    asr: VecDeque<AsrCase>,
    edit: VecDeque<EditCase>,
    file: VecDeque<FileCase>,
    preview: VecDeque<PreviewCase>,
    preview_fence: Option<MarkerStore>,
    updates: VecDeque<Vec<Value>>,
    get_file_calls: usize,
    downloads: usize,
    asr_calls: Vec<Vec<u8>>,
    gemini_calls: usize,
    cleanup_calls: Vec<Value>,
    send_calls: Vec<Value>,
    edit_calls: Vec<Value>,
    rich_rejections: usize,
    fallback_calls: usize,
    document_cases: VecDeque<DocumentCase>,
    document_calls: Vec<(i32, String)>,
    // Exact mapping from mock preview ID to original source message.
    replies: std::collections::BTreeMap<i32, i32>,
    video_sources: std::collections::BTreeSet<i32>,
}

struct Local {
    addr: std::net::SocketAddr,
    wire: Arc<Mutex<Wire>>,
    task: tokio::task::JoinHandle<()>,
    #[cfg(feature = "turso-ops")]
    request_probe: crate::telegram::test_wire::MockRequestProbe,
}
impl Drop for Local {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Local {
    async fn start() -> Self {
        Self::start_for(CHAT, BOT_ID).await
    }
    async fn start_for(chat_id: i64, bot_id: u64) -> Self {
        let wire = Arc::new(Mutex::new(Wire {
            chat_id,
            bot_id,
            ..Default::default()
        }));
        let app = Router::new()
            .route("/openai/v1/audio/transcriptions", post(asr))
            .route("/v1beta/interactions", post(gemini_asr))
            .route("/v1/chat/completions", post(cleanup))
            .route("/{*path}", post(telegram).get(download))
            .with_state(wire.clone());
        #[cfg(feature = "turso-ops")]
        let (app, request_probe) = crate::telegram::test_wire::MockRequestProbe::instrument(app);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            addr,
            wire,
            task,
            #[cfg(feature = "turso-ops")]
            request_probe,
        }
    }
    fn bot(&self) -> teloxide::adaptors::DefaultParseMode<Bot> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let bot_id = self.wire.lock().unwrap().bot_id;
        Bot::with_client(format!("{bot_id}:VOICE_LOCAL_FIXTURE"), client)
            .set_api_url(format!("http://{}/", self.addr).parse().unwrap())
            .parse_mode(teloxide::types::ParseMode::Html)
    }
    fn execution(&self) -> AsrExecution {
        AsrExecution::loopback(
            format!("http://{}/openai/v1/audio/transcriptions", self.addr),
            Some(format!("http://{}/v1beta", self.addr)),
        )
        .unwrap()
    }
    fn config(&self) -> Config {
        let mut c = crate::config::test_config();
        c.voice.enabled = true;
        c.voice.auto_transcribe = true;
        c.community.voice.enabled = true;
        c.community.chats.get_mut("main").unwrap().voice = true;
        c.voice.asr_provider = "groq".into();
        c.voice.asr_model = "fixture-asr".into();
        c.voice.asr_shadow_model = "fixture-video-fallback".into();
        c.voice.asr_shadow_enabled = false;
        c.voice.language = "ru".into();
        c.voice.max_duration_sec = 60;
        c.voice.max_file_mb = 1;
        c.voice.short_text_max_chars = 1000;
        c.voice.send_full_file = false;
        c.voice.cleanup_max_tokens = 256;
        c.groq_api_key.clear(); // test proves fixture does not need real key
        c.llm_proxy_url = None;
        c.llm_profiles = Some(
            crate::llm::profiles::LlmProfiles::from_toml(&format!(
                r#"
[providers.fixture]
driver = "openai_compatible"
base_url = "http://{}/v1"
api_key_env = "{TEST_KEY}"
[models.fixture]
provider = "fixture"
model = "local-cleanup"
[models.fixture.capabilities]
supports_images = false
supports_tools = false
supports_system_prompt = true
structured_output = "prompt_only"
context_window_tokens = 4096
max_output_tokens = 1024
request_timeout_sec = 2
thinking = "none"
[routes.voice_cleanup]
models = ["fixture"]
[runtime]
"#,
                self.addr
            ))
            .unwrap(),
        );
        c
    }
    fn script(&self, file: Option<FileCase>, asr: Option<AsrCase>, edit: EditCase) {
        let mut w = self.wire.lock().unwrap();
        if let Some(case) = file {
            w.file.push_back(case);
        }
        if let Some(case) = asr {
            w.asr.push_back(case);
        }
        w.edit.push_back(edit);
    }
    fn counts(&self) -> (usize, usize, usize, usize, usize) {
        let w = self.wire.lock().unwrap();
        (
            w.send_calls.len(),
            w.edit_calls.len(),
            w.get_file_calls,
            w.asr_calls.len() + w.gemini_calls,
            w.cleanup_calls.len(),
        )
    }
}

fn wav() -> Vec<u8> {
    let samples = (0..160u16)
        .flat_map(|i| (if i % 2 == 0 { 100i16 } else { -100i16 }).to_le_bytes())
        .collect::<Vec<_>>();
    let mut b = Vec::new();
    b.extend_from_slice(b"RIFF");
    b.extend_from_slice(&(36 + samples.len() as u32).to_le_bytes());
    b.extend_from_slice(b"WAVEfmt ");
    b.extend_from_slice(&16u32.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&16000u32.to_le_bytes());
    b.extend_from_slice(&32000u32.to_le_bytes());
    b.extend_from_slice(&2u16.to_le_bytes());
    b.extend_from_slice(&16u16.to_le_bytes());
    b.extend_from_slice(b"data");
    b.extend_from_slice(&(samples.len() as u32).to_le_bytes());
    b.extend_from_slice(&samples);
    b
}
const VIDEO_BYTES: &[u8] = include_bytes!("../../../../test-data/voice/short-video-note.mp4");
fn video_wire(id: i32) -> Value {
    json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"video_note":{"file_id":format!("synthetic-video-{id}"),"file_unique_id":format!("synthetic-video-unique-{id}"),"length":32,"duration":1,"file_size":VIDEO_BYTES.len()}})
}
fn video_command_wire(id: i32, reply: Value) -> Value {
    json!({"message_id":id,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},"text":"/transcribe","entities":[{"type":"bot_command","offset":0,"length":11}],"reply_to_message":reply})
}
fn audio_message(id: i32, duration: u32) -> Message {
    serde_json::from_value(audio_wire(id, duration)).unwrap()
}
fn audio_wire(id: i32, duration: u32) -> Value {
    json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":USER_ID,"is_bot":false,"first_name":"fixture"},
        "audio":{"file_id":format!("synthetic-audio-{id}"),"file_unique_id":format!("synthetic-unique-{id}"),"duration":duration,"mime_type":"audio/wav","file_size":wav().len(),"file_name":"sample.wav"}})
}
async fn download(Path(path): Path<String>, State(wire): State<Arc<Mutex<Wire>>>) -> Response {
    let mut w = wire.lock().unwrap();
    w.downloads += 1;
    let (mime, bytes) = match w.file.pop_front().expect("unexpected download") {
        FileCase::Audio => {
            assert!(path.ends_with("/voice/sample.wav"));
            ("audio/wav", wav())
        }
        FileCase::Video => {
            assert!(path.ends_with("/voice/sample.mp4"));
            ("video/mp4", VIDEO_BYTES.to_vec())
        }
        FileCase::Oversized => {
            assert!(path.ends_with("/voice/sample.wav"));
            ("audio/wav", vec![0u8; 2 * 1024 * 1024])
        }
    };
    ([(axum::http::header::CONTENT_TYPE, mime)], bytes).into_response()
}
async fn asr(State(wire): State<Arc<Mutex<Wire>>>, headers: HeaderMap, body: Bytes) -> Response {
    assert_eq!(
        headers.get("authorization").unwrap(),
        "Bearer local-fixture-key"
    );
    assert!(
        headers
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("multipart/form-data;")
    );
    let body_text = String::from_utf8_lossy(&body);
    if body_text.contains("telegram-video_note.mp4") {
        assert!(
            body.windows(VIDEO_BYTES.len()).any(|w| w == VIDEO_BYTES),
            "exact downloaded MP4 bytes must reach multipart body"
        );
        assert!(body_text.contains("video/mp4"));
        assert!(body_text.contains("fixture-video-fallback"));
        assert!(!body_text.contains("fixture-gemini-asr"));
    } else {
        let expected = wav();
        assert!(
            body.windows(expected.len())
                .any(|w| w == expected.as_slice()),
            "actual downloaded WAV bytes must reach multipart body"
        );
        assert!(body_text.contains("fixture-asr"));
        assert!(body_text.contains("telegram-audio.wav"));
    }
    assert!(body_text.contains("verbose_json"));
    let mut w = wire.lock().unwrap();
    w.asr_calls.push(body.to_vec());
    match w.asr.pop_front().expect("unexpected ASR request"){
        AsrCase::Speech=>Json(json!({"text":SPEECH,"segments":[{"start":0.0,"end":1.0,"text":SPEECH}],"x_groq":{"id":"fixture-asr-response"}})).into_response(),
        AsrCase::LongSpeech=>{let text=format!("{} {}",SPEECH,"проверка ".repeat(600));Json(json!({"text":text,"segments":[],"x_groq":{"id":"fixture-long-response"}})).into_response()},

        AsrCase::Silence=>Json(json!({"text":"тишина","segments":[],"x_groq":{"id":"fixture-silence"}})).into_response(),
        AsrCase::Malformed=>(StatusCode::OK,"{invalid-json").into_response(),
    }
}
async fn gemini_asr(
    State(wire): State<Arc<Mutex<Wire>>>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> Response {
    use base64::Engine as _;
    assert_eq!(
        headers.get("x-goog-api-key").and_then(|v| v.to_str().ok()),
        Some("local-fixture-key")
    );
    assert_eq!(request["model"], "fixture-gemini-asr");
    assert_eq!(request["store"], false);
    assert_eq!(
        request["generation_config"]["transcription_config"]["language_codes"],
        json!(["ru-RU"])
    );
    assert_eq!(request["input"][0]["mime_type"], "audio/wav");
    let audio = base64::engine::general_purpose::STANDARD
        .decode(request["input"][0]["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(&audio[..4], b"RIFF");
    assert_eq!(u32::from_le_bytes(audio[24..28].try_into().unwrap()), 16000);
    let mut w = wire.lock().unwrap();
    w.gemini_calls += 1;
    match w.asr.pop_front().expect("unexpected Gemini ASR request"){
        AsrCase::Speech=>Json(json!({"status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":SPEECH}]}]})).into_response(),
        AsrCase::LongSpeech=>Json(json!({"status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":long_speech()}]}]})).into_response(),
        _=>panic!("only speech is qualified by this fixture"),
    }
}
async fn cleanup(State(wire): State<Arc<Mutex<Wire>>>, Json(request): Json<Value>) -> Json<Value> {
    assert!(
        request.to_string().contains(SPEECH),
        "actual raw transcript must enter cleanup prompt"
    );
    wire.lock().unwrap().cleanup_calls.push(request);
    let output =
        json!({"mode":"short","text":SPEECH,"chapters":[],"short_summary":null}).to_string();
    Json(
        json!({"id":"fixture-cleanup","object":"chat.completion","created":1,"model":"local-cleanup","choices":[{"index":0,"message":{"role":"assistant","content":output},"finish_reason":"stop"}]}),
    )
}
fn bot_message(id: i32, reply: i32, text: &str, bot_id: u64, edit: Option<i64>) -> Value {
    let mut result = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":bot_id,"is_bot":true,"first_name":"fixture"},"text":text,"reply_to_message":audio_wire(reply,1)});
    if let Some(t) = edit {
        result["edit_date"] = json!(t);
    }
    json!({"ok":true,"result":result})
}

fn bot_message_for_source(
    wire: &Wire,
    id: i32,
    reply: i32,
    text: &str,
    bot_id: u64,
    edit: Option<i64>,
) -> Value {
    let mut result = bot_message(id, reply, text, bot_id, edit);
    if wire.video_sources.contains(&reply) {
        result["result"]["reply_to_message"] = video_wire(reply);
    }
    result["result"]["chat"]["id"] = json!(wire.chat_id);
    result["result"]["reply_to_message"]["chat"]["id"] = json!(wire.chat_id);
    result
}

async fn telegram(
    Path(path): Path<String>,
    State(wire): State<Arc<Mutex<Wire>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (chat_id, bot_id) = {
        let w = wire.lock().unwrap();
        (w.chat_id, w.bot_id)
    };
    let method = path.rsplit('/').next().unwrap().to_ascii_lowercase();
    if method == "senddocument" {
        let ct = headers.get("content-type").unwrap().to_str().unwrap();
        let boundary = ct
            .strip_prefix("multipart/form-data; boundary=")
            .unwrap()
            .trim_matches('"');
        let marker = format!("--{boundary}");
        let text = std::str::from_utf8(&body).unwrap();
        let mut reply = None;
        let mut chat = None;
        let mut upload = None;
        for part in text.split(&marker).skip(1) {
            if part.starts_with("--") {
                break;
            }
            let (header, value) = part
                .strip_prefix("\r\n")
                .unwrap()
                .split_once("\r\n\r\n")
                .unwrap();
            let value = value.strip_suffix("\r\n").unwrap();
            if header.contains("filename=\"voice-transcript.txt\"") {
                assert!(upload.replace(value.to_owned()).is_none());
            } else if header.contains("name=\"chat_id\"") {
                chat = Some(value.parse::<i64>().unwrap());
            } else if header.contains("name=\"reply_parameters\"") {
                let p: Value = serde_json::from_str(value).unwrap();
                reply = Some(i32::try_from(p["message_id"].as_i64().unwrap()).unwrap());
            }
        }
        assert_eq!(chat, Some(chat_id));
        let reply = reply.unwrap();
        let upload = upload.unwrap();
        assert_eq!(upload.trim(), long_speech().trim());
        let file_size = upload.len();
        let marker = wire.lock().unwrap().preview_fence.clone().unwrap();
        marker.assert_document_sending(chat_id, reply).await;
        let mut w = wire.lock().unwrap();
        w.document_calls.push((reply, upload));
        let id = 1810000000 + w.document_calls.len() as i32;
        return match w.document_cases.pop_front().expect("unexpected document") {
            DocumentCase::Confirmed => {
                let mut ack = bot_message_for_source(&w, id, reply, "", bot_id, None);
                ack["result"].as_object_mut().unwrap().remove("text");
                ack["result"]["document"] = json!({"file_id":format!("fixture-document-{id}"),"file_unique_id":format!("fixture-document-unique-{id}"),"file_name":"voice-transcript.txt","mime_type":"text/plain","file_size":file_size});
                Json(ack).into_response()
            }
            DocumentCase::Rejected => (
                StatusCode::BAD_REQUEST,
                Json(
                    json!({"ok":false,"error_code":400,"description":"Bad Request: file rejected"}),
                ),
            )
                .into_response(),
            DocumentCase::UnknownAfterAcceptance => {
                (StatusCode::OK, "{accepted-but-unparseable").into_response()
            }
        };
    }
    let req = fixture_request(&headers, &body);
    match path.rsplit('/').next().unwrap().to_ascii_lowercase().as_str(){
        "getme"=>Json(json!({"ok":true,"result":{"id":bot_id,"is_bot":true,"first_name":"fixture","username":"fixture_voice_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false}})).into_response(),
        "getupdates"=>Json(json!({"ok":true,"result":wire.lock().unwrap().updates.pop_front().expect("unexpected fixture getUpdates")})).into_response(),
        "getfile"=>{
            let file=req["file_id"].as_str().unwrap();
            let video=file.starts_with("synthetic-video-");
            assert!(video || file.starts_with("synthetic-audio-"));
            wire.lock().unwrap().get_file_calls+=1;
            let (size,path)=if video{(VIDEO_BYTES.len(),"voice/sample.mp4")}else{(wav().len(),"voice/sample.wav")};
            Json(json!({"ok":true,"result":{"file_id":"synthetic-download","file_unique_id":"synthetic-unique","file_size":size,"file_path":path}})).into_response()
        }
        "sendrichmessage"=>{
            let mut w=wire.lock().unwrap();assert!(!w.document_cases.is_empty());w.rich_rejections+=1;
            (StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}))).into_response()
        }
        "sendmessage"=>{
            assert_eq!(req["chat_id"],chat_id);
            if req["text"]!="Расшифровка…" {
                let reply=i32::try_from(req["reply_parameters"]["message_id"].as_i64().unwrap()).unwrap();let text=req["text"].as_str().unwrap();let mut w=wire.lock().unwrap();assert!(!w.document_cases.is_empty() && w.rich_rejections>w.fallback_calls);w.fallback_calls+=1;let id=1820000000+w.fallback_calls as i32;return Json(bot_message_for_source(&w,id,reply,text,bot_id,None)).into_response();
            }
            let reply=i32::try_from(req["reply_parameters"]["message_id"].as_i64().unwrap()).unwrap();
            let marker=wire.lock().unwrap().preview_fence.clone().expect("synthetic marker proof");
            marker.assert_active(chat_id, reply).await;
            let mut w=wire.lock().unwrap();
            w.send_calls.push(req);
            let id=1800000000+w.send_calls.len() as i32;
            let case=w.preview.pop_front().unwrap_or(PreviewCase::Confirmed);
            // Record actual mock acceptance separately from attempted sends.
            if !matches!(case, PreviewCase::RateLimited) {
                assert!(w.replies.insert(id,reply).is_none());
            }
            match case {
                PreviewCase::Confirmed=>Json(bot_message_for_source(&w,id,reply,"Расшифровка…",bot_id,None)).into_response(),
                PreviewCase::UnknownAfterAcceptance=>(StatusCode::OK,"{accepted-but-unparseable").into_response(),
                PreviewCase::AcceptedWithoutId=>Json(bot_message_for_source(&w,0,reply,"Расшифровка…",bot_id,None)).into_response(),
                PreviewCase::RateLimited=>(StatusCode::TOO_MANY_REQUESTS,Json(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 900","parameters":{"retry_after":900}}))).into_response(),
            }
        }
        "editmessagetext"=>{
            assert_eq!(req["chat_id"],chat_id);
            let id=i32::try_from(req["message_id"].as_i64().unwrap()).unwrap();
            let text=req["text"].as_str().unwrap().to_owned();
            let mut w=wire.lock().unwrap();
            let reply=*w.replies.get(&id).expect("edit must reuse confirmed preview");
            w.edit_calls.push(req);
            let edit_date=1700000100+w.edit_calls.len() as i64;
            match w.edit.pop_front().expect("unexpected edit"){
                EditCase::Confirmed=>Json(bot_message_for_source(&w,id,reply,&text,bot_id,Some(edit_date))).into_response(),
                EditCase::UnverifiedBot=>Json(bot_message_for_source(&w,id,reply,&text,bot_id+1,Some(edit_date))).into_response(),
                EditCase::Unknown=>(StatusCode::OK,"{invalid-json").into_response(),
                EditCase::RateLimited=>(StatusCode::TOO_MANY_REQUESTS,Json(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response(),
            }
        }
        other=>panic!("unexpected local Telegram request {other}"),
    }
}

#[derive(sqlx::FromRow, Debug)]
struct JobState {
    status: String,
    attempts: i32,
    failure_count: i32,
    progress_message_id: Option<i32>,
    raw_transcript: Option<String>,
    cleaned_text: Option<String>,
    final_html: Option<String>,
    error_kind: Option<String>,
    lease: bool,
    asr_provider: Option<String>,
    asr_request_id: Option<String>,
    cleanup_provider: Option<String>,
}
async fn job_state(pool: &sqlx::PgPool, id: i64) -> JobState {
    sqlx::query_as("SELECT status,attempts,failure_count,progress_message_id,raw_transcript,cleaned_text,final_html,error_kind,lease_expires_at IS NOT NULL AS lease,asr_provider,asr_request_id,cleanup_provider FROM voice_transcription_jobs WHERE id=$1").bind(id).fetch_one(pool).await.unwrap()
}
async fn archived_text_optional(pool: &sqlx::PgPool, id: i32) -> Option<String> {
    sqlx::query_scalar("SELECT text FROM telegram_messages WHERE chat_id=$1 AND message_id=$2")
        .bind(CHAT)
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
}
async fn archived_text(pool: &sqlx::PgPool, id: i32) -> String {
    sqlx::query_scalar("SELECT text FROM telegram_messages WHERE chat_id=$1 AND message_id=$2")
        .bind(CHAT)
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}
async fn enqueue(state: &AppState, message: i32, duration: u32) -> i64 {
    let msg = audio_message(message, duration);
    crate::db::telegram::save_telegram_message(
        state.require_postgres_pool().unwrap(),
        &msg,
        &state.config,
    )
    .await
    .unwrap();
    let VoiceEnqueueOutcome::Enqueued { job_id } =
        maybe_transcribe_voice(&msg, state).await.unwrap()
    else {
        panic!("voice fixture must enqueue")
    };
    assert_eq!(
        maybe_transcribe_voice(&msg, state).await.unwrap(),
        VoiceEnqueueOutcome::AlreadyPresent
    );
    job_id
}
async fn defer_retry(pool: &sqlx::PgPool, id: i64) {
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT next_attempt_at>now() FROM voice_transcription_jobs WHERE id=$1"
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
    );
    sqlx::query(
        "UPDATE voice_transcription_jobs SET next_attempt_at=now()+ interval '1 day' WHERE id=$1",
    )
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
}

struct FixtureKey;
impl FixtureKey {
    fn new() -> Self {
        assert!(std::env::var_os(TEST_KEY).is_none());
        unsafe {
            std::env::set_var(TEST_KEY, "local-cleanup-fixture");
        }
        Self
    }
}
impl Drop for FixtureKey {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var(TEST_KEY);
        }
    }
}

#[test]
#[ignore = "requires disposable PostgreSQL actual voice runtime fixture"]
fn postgres_actual_voice_loopback_runtime() {
    // The full unoptimized application future is large; keep the fixture's
    // stack provision local rather than changing ambient test configuration.
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_postgres_actual_voice_loopback_runtime())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn run_postgres_actual_voice_loopback_runtime() {
    let url = std::env::var("TEST_DATABASE_URL").expect("disposable PostgreSQL required");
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
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.voice_transcription_jobs') IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    crate::db::migrate(&pool).await.unwrap();
    let _fixture_lock = FIXTURE_LOCK.lock().await;
    let _fixture_key = FixtureKey::new();
    let local = Local::start().await;
    local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Pg(pool.clone()));
    let bot = local.bot();
    let execution = local.execution();
    let mut state = AppState::new(pool.clone(), local.config());
    state.archive_bot_id = Some(i64::try_from(bot.get_me().await.unwrap().id.0).unwrap());
    assert_eq!(state.archive_bot_id, Some(BOT_ID as i64));

    // Valid path: actual download and multipart ASR, cleanup LLM, short
    // renderer, actual edit and committed archive before terminal state.
    let id = enqueue(&state, 101, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let sent = job_state(&pool, id).await;
    assert_eq!(
        (
            sent.status.as_str(),
            sent.attempts,
            sent.failure_count,
            sent.lease
        ),
        ("sent", 1, 0, false)
    );
    assert_eq!(sent.raw_transcript.as_deref(), Some(SPEECH));
    assert_eq!(sent.cleaned_text.as_deref(), Some(SPEECH));
    assert_eq!(sent.final_html.as_deref(), Some(SPEECH));
    assert_eq!(sent.asr_provider.as_deref(), Some("groq"));
    assert_eq!(sent.asr_request_id.as_deref(), Some("fixture-asr-response"));
    assert_eq!(sent.cleanup_provider.as_deref(), Some("fixture"));
    assert_eq!(
        archived_text(&pool, sent.progress_message_id.unwrap()).await,
        SPEECH
    );
    assert_eq!(local.counts(), (1, 1, 1, 1, 1));

    // Invalid provider response: retry only once, edit the existing preview
    // and no cleanup call. Preserve actual retry ordinal.
    let id = enqueue(&state, 102, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Malformed),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let failed = job_state(&pool, id).await;
    assert_eq!(
        (
            failed.status.as_str(),
            failed.failure_count,
            failed.error_kind.as_deref()
        ),
        ("retry_wait", 1, Some("asr_failed"))
    );
    assert!(failed.raw_transcript.is_none());
    assert!(failed.final_html.is_none());
    assert!(
        archived_text(&pool, failed.progress_message_id.unwrap())
            .await
            .contains("не удалось")
            || archived_text(&pool, failed.progress_message_id.unwrap())
                .await
                .contains("Не смог")
    );
    defer_retry(&pool, id).await;
    assert_eq!(local.counts(), (2, 2, 2, 2, 1));

    // A real ambiguous edit response cannot finalize or be re-sent. The
    // locally accepted request count remains one even after another poll.
    let id = enqueue(&state, 103, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Unknown,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let unknown = job_state(&pool, id).await;
    assert_eq!(
        (
            unknown.status.as_str(),
            unknown.failure_count,
            unknown.error_kind.as_deref()
        ),
        ("delivery_unknown", 0, Some("delivery_unknown"))
    );
    assert!(unknown.final_html.is_none());
    assert_eq!(
        archived_text_optional(&pool, unknown.progress_message_id.unwrap()).await,
        None
    );
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (3, 3, 3, 3, 2));

    // Known rejection differs from uncertainty: same attempt gets retry
    // state, but no additional edit or new progress send.
    let id = enqueue(&state, 104, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::RateLimited,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let rejected = job_state(&pool, id).await;
    assert_eq!(
        (
            rejected.status.as_str(),
            rejected.failure_count,
            rejected.error_kind.as_deref()
        ),
        ("retry_wait", 1, Some("delivery_rejected"))
    );
    defer_retry(&pool, id).await;
    assert_eq!(local.counts(), (4, 4, 4, 4, 3));

    // No speech success goes terminal only after confirmed idempotent edit
    // appears in the actual archive, with no fabricated cleanup.
    let id = enqueue(&state, 105, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Silence),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let skipped = job_state(&pool, id).await;
    assert_eq!(
        (
            skipped.status.as_str(),
            skipped.failure_count,
            skipped.error_kind.as_deref()
        ),
        ("skipped", 0, Some("no_speech"))
    );
    assert!(skipped.cleaned_text.is_none());
    assert_eq!(
        archived_text(&pool, skipped.progress_message_id.unwrap()).await,
        NO_SPEECH_MESSAGE
    );
    assert_eq!(local.counts(), (5, 5, 5, 5, 3));

    // Characterize actual original no-speech archive gap, not just direct
    // repository calls. An unverified response never commits into archive;
    // current Transcribing attempt remains lease-owned, then reclaims with
    // same preview ID and zero burned provider-failure budget.
    let id = enqueue(&state, 106, 1).await;
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Silence),
        EditCase::UnverifiedBot,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let gap = job_state(&pool, id).await;
    assert_eq!(
        (
            gap.status.as_str(),
            gap.attempts,
            gap.failure_count,
            gap.lease
        ),
        ("transcribing", 1, 0, true)
    );
    let progress = gap.progress_message_id.unwrap();
    assert_eq!(archived_text_optional(&pool, progress).await, None);
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE voice_transcription_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(id).execute(&pool).await.unwrap();
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Silence),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let recovered = job_state(&pool, id).await;
    assert_eq!(
        (
            recovered.status.as_str(),
            recovered.attempts,
            recovered.failure_count,
            recovered.progress_message_id
        ),
        ("skipped", 2, 0, Some(progress))
    );
    assert_eq!(archived_text(&pool, progress).await, NO_SPEECH_MESSAGE);
    assert_eq!(
        local.counts(),
        (6, 7, 7, 7, 3),
        "reclaim never sends replacement preview"
    );

    // Validation rejects oversize duration before any file/provider call.
    let id = enqueue(&state, 107, 61).await;
    local.script(None, None, EditCase::Confirmed);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let validation = job_state(&pool, id).await;
    assert_eq!(
        (validation.status.as_str(), validation.error_kind.as_deref()),
        ("failed", Some("validation_failed"))
    );
    assert_eq!(local.counts(), (7, 8, 7, 7, 3));

    // Actual bounded downloader receives more bytes than declared; it must
    // error locally before multipart/provider and then retry, no fake ASR.
    let id = enqueue(&state, 108, 1).await;
    local.script(Some(FileCase::Oversized), None, EditCase::Confirmed);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let bounded = job_state(&pool, id).await;
    assert_eq!(
        (bounded.status.as_str(), bounded.error_kind.as_deref()),
        ("retry_wait", Some("download_failed"))
    );
    defer_retry(&pool, id).await;
    assert_eq!(local.counts(), (8, 9, 8, 7, 3));

    // Actual accepted but unparseable preview is terminal uncertainty:
    // neither expiry nor reopen may cause another wire request.
    let id = enqueue(&state, 109, 1).await;
    local
        .wire
        .lock()
        .unwrap()
        .preview
        .push_back(PreviewCase::UnknownAfterAcceptance);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let gap = job_state(&pool, id).await;
    assert_eq!(
        (
            gap.status.as_str(),
            gap.attempts,
            gap.failure_count,
            gap.progress_message_id,
            gap.lease,
            gap.error_kind.as_deref()
        ),
        (
            "delivery_unknown",
            1,
            0,
            None,
            false,
            Some("preview_delivery_unknown")
        )
    );
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (9, 9, 8, 7, 3));

    // Telegram can accept a delayed send with ID zero. It is not a
    // usable address or evidence that sending failed.
    let id = enqueue(&state, 110, 1).await;
    local
        .wire
        .lock()
        .unwrap()
        .preview
        .push_back(PreviewCase::AcceptedWithoutId);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let zero = job_state(&pool, id).await;
    assert_eq!(
        (
            zero.status.as_str(),
            zero.progress_message_id,
            zero.error_kind.as_deref()
        ),
        ("delivery_unknown", None, Some("preview_delivery_unknown"))
    );
    assert_eq!(local.counts(), (10, 9, 8, 7, 3));

    // Explicit confirmed non-delivery is retryable, respecting actual 429
    // retry-after. The next send is a new attempt, not a duplicate acceptance.
    let id = enqueue(&state, 111, 1).await;
    local
        .wire
        .lock()
        .unwrap()
        .preview
        .push_back(PreviewCase::RateLimited);
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let rejected = job_state(&pool, id).await;
    assert_eq!(
        (
            rejected.status.as_str(),
            rejected.failure_count,
            rejected.progress_message_id,
            rejected.error_kind.as_deref()
        ),
        ("retry_wait", 1, None, Some("preview_rejected"))
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT extract(epoch from next_attempt_at-updated_at)::bigint FROM voice_transcription_jobs WHERE id=$1").bind(id).fetch_one(&pool).await.unwrap(),900);
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    sqlx::query(
        "UPDATE voice_transcription_jobs SET next_attempt_at=now()-interval '1 second' WHERE id=$1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    let sent = job_state(&pool, id).await;
    assert_eq!(
        (sent.status.as_str(), sent.attempts, sent.failure_count),
        ("sent", 2, 1)
    );
    assert_eq!(local.counts(), (12, 10, 9, 8, 4));
    {
        let w = local.wire.lock().unwrap();
        for source in [109, 110, 111] {
            assert_eq!(
                w.replies.values().filter(|v| **v == source).count(),
                1,
                "one accepted preview per source"
            );
        }
    }

    // Failure after the mock accepted a valid preview, but before storing
    // its ID: source transaction rollback preserves the durable marker.
    let id = enqueue(&state, 112, 1).await;
    sqlx::raw_sql("CREATE FUNCTION fixture_fail_preview() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
      IF NEW.message_id=112 AND OLD.status='preview_sending' AND NEW.status='processing' THEN RAISE EXCEPTION 'fixture fail confirmation write'; END IF;
      IF NEW.message_id=113 AND NEW.status='preview_sending' THEN RAISE EXCEPTION 'fixture fail begin marker'; END IF;
      RETURN NEW; END $$; CREATE TRIGGER fixture_fail_preview BEFORE UPDATE ON voice_transcription_jobs FOR EACH ROW EXECUTE FUNCTION fixture_fail_preview();").execute(&pool).await.unwrap();
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .is_err()
    );
    let marker = job_state(&pool, id).await;
    assert_eq!(
        (
            marker.status.as_str(),
            marker.progress_message_id,
            marker.lease
        ),
        ("preview_sending", None, true)
    );
    sqlx::query("UPDATE voice_transcription_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(id).execute(&pool).await.unwrap();
    assert!(
        !process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    assert_eq!(
        job_state(&pool, id).await.error_kind.as_deref(),
        Some("preview_delivery_unknown")
    );
    assert_eq!(local.counts(), (13, 10, 9, 8, 4));

    // Beginning the durable send fails: no transport call occurs at all.
    let id = enqueue(&state, 113, 1).await;
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .is_err()
    );
    assert_eq!(job_state(&pool, id).await.status, "processing");
    assert_eq!(local.counts(), (13, 10, 9, 8, 4));
    sqlx::raw_sql("DROP TRIGGER fixture_fail_preview ON voice_transcription_jobs; DROP FUNCTION fixture_fail_preview();").execute(&pool).await.unwrap();
    sqlx::query("UPDATE voice_transcription_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(id).execute(&pool).await.unwrap();
    local.script(
        Some(FileCase::Audio),
        Some(AsrCase::Speech),
        EditCase::Confirmed,
    );
    assert!(
        process_next_voice_job_with_execution(&bot, &state, &pool, &execution)
            .await
            .unwrap()
    );
    assert_eq!(job_state(&pool, id).await.status, "sent");
    assert_eq!(local.counts(), (14, 11, 10, 9, 5));

    // Reopen production default storage, no uncertain final delivery or
    // completed job replay, including all ambiguous previews.
    local.wire.lock().unwrap().preview_fence = None;
    pool.close().await;
    let reopened = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .unwrap();
    let mut restarted = AppState::new(reopened.clone(), local.config());
    restarted.archive_bot_id = Some(BOT_ID as i64);
    assert!(
        !process_next_voice_job_with_execution(&bot, &restarted, &reopened, &execution)
            .await
            .unwrap()
    );
    let wire = local.wire.lock().unwrap();
    assert!(wire.asr.is_empty() && wire.edit.is_empty() && wire.file.is_empty());
    assert!(wire.preview.is_empty());
    assert_eq!(wire.send_calls.len(), 14);
    assert_eq!(wire.downloads, 10);
}

#[cfg(feature = "turso-ops")]
#[path = "runtime_tests/native.rs"]
mod native;
#[cfg(all(feature = "turso-ops", feature = "search-turso", feature = "ask"))]
pub(crate) use native::{
    CursedVoiceFixture, exercise_composed_voice, exercise_composed_voice_for_reverse,
    exercise_cursed_local_voice,
};

#[test]
#[ignore = "requires fresh disposable poll_contract PostgreSQL database for actual document delivery"]
fn postgres_actual_voice_full_transcript_document_fence() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(postgres_document_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
async fn postgres_document_run() {
    let url = std::env::var("TEST_DATABASE_URL").expect("disposable PG required");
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
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.voice_transcription_jobs') IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    crate::db::migrate(&pool).await.unwrap();
    let _lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Pg(pool.clone()));
    let mut config = local.config();
    config.voice.send_full_file = true;
    let mut state = AppState::new(pool.clone(), config);
    state.archive_bot_id = Some(i64::try_from(local.bot().get_me().await.unwrap().id.0).unwrap());
    for (i, case, expected) in [
        (0, DocumentCase::Confirmed, "confirmed"),
        (1, DocumentCase::Rejected, "rejected"),
        (2, DocumentCase::UnknownAfterAcceptance, "unknown"),
    ] {
        let source = 701 + i;
        let id = enqueue(&state, source, 1).await;
        local.script(
            Some(FileCase::Audio),
            Some(AsrCase::LongSpeech),
            EditCase::Confirmed,
        );
        {
            let mut w = local.wire.lock().unwrap();
            w.document_cases.push_back(case);
            if expected != "confirmed" {
                w.edit.push_back(EditCase::Confirmed);
            }
        }
        assert!(
            process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
        let row=sqlx::query_as::<_,(String,String,Option<i32>,Option<String>)>("SELECT status,full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE id=$1").bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(
            row.0,
            if expected == "confirmed" {
                "sent"
            } else {
                "delivery_unknown"
            }
        );
        assert_eq!(row.1, expected);
        if expected == "confirmed" {
            let msg = row.2.unwrap();
            let archived=sqlx::query_as::<_,(bool,Option<i32>,Option<i64>,Value)>("SELECT has_document,reply_to_message_id,user_id,raw_json FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(msg).fetch_one(&pool).await.unwrap();
            assert_eq!(
                (archived.0, archived.1, archived.2),
                (true, Some(source), Some(BOT_ID as i64))
            );
            assert_eq!(archived.3["document"]["file_id"], row.3.unwrap());
        } else {
            assert_eq!((row.2, row.3), (None, None));
        }
    }
    assert!(
        !process_next_selected_voice_job_with_execution(&local.bot(), &state, &local.execution())
            .await
            .unwrap()
    );
    {
        let w = local.wire.lock().unwrap();
        assert_eq!(
            (w.rich_rejections, w.fallback_calls, w.document_calls.len()),
            (3, 3, 3)
        );
    }
    let id = enqueue(&state, 709, 1).await;
    let crash_job = pool.claim_voice_job(id).await.unwrap().unwrap();
    assert!(pool.begin_voice_preview(&crash_job).await.unwrap());
    assert!(
        pool.save_progress_message(&crash_job, 1900000709)
            .await
            .unwrap()
    );
    assert!(
        pool.mark_voice_job_phase(&crash_job, VoiceJobPhase::Delivering)
            .await
            .unwrap()
    );
    assert!(pool.begin_voice_file(&crash_job).await.unwrap());
    assert!(!pool.begin_voice_file(&crash_job).await.unwrap());
    sqlx::query("UPDATE voice_transcription_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(id).execute(&pool).await.unwrap();
    assert_eq!(pool.recover_expired_voice_deliveries().await.unwrap(), 1);
    assert!(
        !pool
            .resolve_voice_file(
                &crash_job,
                crate::features::voice::repo::VoiceFileOutcome::Confirmed {
                    message_id: 123,
                    file_id: "fixture-late"
                }
            )
            .await
            .unwrap()
    );
    assert!(pool.claim_voice_job(id).await.unwrap().is_none());
    assert_eq!(sqlx::query_as::<_,(String,String,Option<i32>,Option<String>)>("SELECT status,full_text_delivery_state,full_text_message_id,full_text_file_id FROM voice_transcription_jobs WHERE id=$1").bind(id).fetch_one(&pool).await.unwrap(),("delivery_unknown".into(),"unknown".into(),None,None));
}

fn video_scenarios() -> [(AsrCase, EditCase, Option<DocumentCase>, &'static str); 5] {
    [
        (AsrCase::Speech, EditCase::Confirmed, None, "sent"),
        (AsrCase::Speech, EditCase::RateLimited, None, "sent"),
        (AsrCase::Speech, EditCase::Unknown, None, "delivery_unknown"),
        (
            AsrCase::LongSpeech,
            EditCase::Confirmed,
            Some(DocumentCase::Confirmed),
            "sent",
        ),
        (
            AsrCase::LongSpeech,
            EditCase::Confirmed,
            Some(DocumentCase::Rejected),
            "delivery_unknown",
        ),
    ]
}
impl Local {
    fn script_video(&self, asr: AsrCase, edit: EditCase, doc: Option<DocumentCase>) {
        self.script(Some(FileCase::Video), Some(asr), edit);
        if let Some(doc) = doc {
            let mut w = self.wire.lock().unwrap();
            w.document_cases.push_back(doc);
            if matches!(doc, DocumentCase::Rejected) {
                w.edit.push_back(EditCase::Confirmed);
            }
        }
    }
}
#[test]
#[ignore = "requires fresh disposable poll_contract PG16 for real Gemini video fallback"]
fn postgres_actual_gemini_video_groq_fallback() {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(pg_video_run())
        })
        .unwrap()
        .join()
        .unwrap();
}
async fn pg_video_run() {
    let url = std::env::var("TEST_DATABASE_URL").expect("disposable PG required");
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
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.voice_transcription_jobs') IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    crate::db::migrate(&pool).await.unwrap();
    let _lock = FIXTURE_LOCK.lock().await;
    let _key = FixtureKey::new();
    let local = Local::start().await;
    local.wire.lock().unwrap().preview_fence = Some(MarkerStore::Pg(pool.clone()));
    let mut config = local.config();
    config.voice.asr_provider = "gemini".into();
    config.voice.asr_model = "fixture-gemini-asr".into();
    config.voice.auto_transcribe = false;
    config.voice.send_full_file = true;
    let mut state = AppState::new(pool.clone(), config);
    state.archive_bot_id = Some(i64::try_from(local.bot().get_me().await.unwrap().id.0).unwrap());
    for (i, (asr, edit, doc, status)) in video_scenarios().into_iter().enumerate() {
        let source_id = 901 + i as i32 * 2;
        let source = video_wire(source_id);
        local.wire.lock().unwrap().video_sources.insert(source_id);
        let msg: Message = serde_json::from_value(source.clone()).unwrap();
        crate::db::telegram::save_telegram_message(&pool, &msg, &state.config)
            .await
            .unwrap();
        assert_eq!(
            maybe_transcribe_voice(&msg, &state).await.unwrap(),
            VoiceEnqueueOutcome::NotTriggered
        );
        let cmd: Message =
            serde_json::from_value(video_command_wire(source_id + 1, source.clone())).unwrap();
        let VoiceEnqueueOutcome::Enqueued { job_id } =
            transcribe_reply(&local.bot(), &cmd, &state).await.unwrap()
        else {
            panic!("actual source manual video must enqueue")
        };
        assert_eq!(
            transcribe_reply(&local.bot(), &cmd, &state).await.unwrap(),
            VoiceEnqueueOutcome::AlreadyPresent
        );
        local.script_video(asr, edit, doc);
        assert!(
            process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
        let first = job_state(&pool, job_id).await;
        if matches!(edit, EditCase::RateLimited) {
            assert_eq!(first.status, "retry_wait");
            assert_eq!(first.failure_count, 1);
            let progress = first.progress_message_id.unwrap();
            assert!(archived_text_optional(&pool, progress).await.is_none());
            sqlx::query("UPDATE voice_transcription_jobs SET next_attempt_at=now()-interval '1 second' WHERE id=$1").bind(job_id).execute(&pool).await.unwrap();
            local.script_video(AsrCase::Speech, EditCase::Confirmed, None);
            assert!(
                process_next_selected_voice_job_with_execution(
                    &local.bot(),
                    &state,
                    &local.execution()
                )
                .await
                .unwrap()
            );
            assert_eq!(
                job_state(&pool, job_id).await.progress_message_id,
                Some(progress)
            );
        }
        let done = job_state(&pool, job_id).await;
        assert_eq!(done.status, status);
        assert_eq!(done.asr_provider.as_deref(), Some("groq"));
        let progress = done.progress_message_id.unwrap();
        let row=sqlx::query_as::<_,(String,String,String,Option<String>,Option<i32>)>("SELECT media_kind,mime_type,asr_model,full_text_delivery_state,full_text_message_id FROM voice_transcription_jobs WHERE id=$1").bind(job_id).fetch_one(&pool).await.unwrap();
        assert_eq!(
            (row.0.as_str(), row.1.as_str(), row.2.as_str()),
            ("video_note", "video/mp4", "fixture-video-fallback")
        );
        match doc {
            Some(DocumentCase::Confirmed) => {
                assert_eq!(row.3.as_deref(), Some("confirmed"));
                let (raw,reply)=sqlx::query_as::<_,(Value,Option<i32>)>("SELECT raw_json,reply_to_message_id FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(row.4.unwrap()).fetch_one(&pool).await.unwrap();
                assert_eq!(reply, Some(source_id));
                assert!(
                    raw["document"]["file_id"]
                        .as_str()
                        .unwrap()
                        .starts_with("fixture-document-")
                );
                assert_eq!(
                    raw["reply_to_message"]["video_note"]["file_id"],
                    source["video_note"]["file_id"]
                );
            }
            Some(DocumentCase::Rejected) => {
                assert_eq!(row.3.as_deref(), Some("rejected"));
                assert!(row.4.is_none());
                let (edits,history,reply)=sqlx::query_as::<_,(i32,i64,Option<i32>)>("SELECT edit_count,(SELECT count(*) FROM telegram_message_edits e WHERE e.chat_id=m.chat_id AND e.message_id=m.message_id),reply_to_message_id FROM telegram_messages m WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(progress).fetch_one(&pool).await.unwrap();
                assert_eq!((edits, history, reply), (1, 1, Some(source_id)));
            }
            Some(DocumentCase::UnknownAfterAcceptance) => unreachable!(),
            None if matches!(edit, EditCase::Unknown) => {
                assert!(archived_text_optional(&pool, progress).await.is_none())
            }
            None => {
                assert_eq!(archived_text(&pool, progress).await, SPEECH);
                let (edits,history,reply)=sqlx::query_as::<_,(i32,i64,Option<i32>)>("SELECT edit_count,(SELECT count(*) FROM telegram_message_edits e WHERE e.chat_id=m.chat_id AND e.message_id=m.message_id),reply_to_message_id FROM telegram_messages m WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(progress).fetch_one(&pool).await.unwrap();
                assert_eq!((edits, history, reply), (0, 0, Some(source_id)));
            }
        }
        assert!(
            !process_next_selected_voice_job_with_execution(
                &local.bot(),
                &state,
                &local.execution()
            )
            .await
            .unwrap()
        );
    }
    let w = local.wire.lock().unwrap();
    assert_eq!(
        (
            w.send_calls.len(),
            w.asr_calls.len(),
            w.gemini_calls,
            w.document_calls.len()
        ),
        (5, 6, 0, 2)
    );
    for source in [901, 903, 905, 907, 909] {
        assert_eq!(w.replies.values().filter(|v| **v == source).count(), 1);
    }
}
