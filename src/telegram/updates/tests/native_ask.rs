//! Actual native staged router qualification. Requires the independently
//! imported synthetic archive+Ask+voice projection artifact and reviewed
//! catalog manifest. No PostgreSQL fallback, external model or Telegram.
use super::*;
use crate::{
    db::telegram::NativeArchiveFloors,
    features::{
        ask::{
            notes::embedded::NoteIdentityFloors,
            profile::AgentProfile,
            repo::embedded::{AuditIdentityFloors, fixture_rich_request},
        },
        search_turso::readiness::ShadowPin,
    },
    llm::profiles::{AgentBudgets, AgentMemoryConfig, LlmProfiles},
    state::{NativeAskFloors, NativeAskSearchSpec},
};
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, routing::post};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    ops::ControlFlow,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use teloxide::{
    dptree,
    types::{Me, ParseMode},
};

const CHAT: i64 = -1002;
const OTHER_CHAT: i64 = -1003;
const ACTOR: i64 = 700001;
const BOT: i64 = 123456;
const COMMAND: i32 = 700002;
const PREVIEW: i32 = 700003;
const SEARCH_MARKER: &str = "native ask orchid fixture";
const HIDDEN_MARKER: &str = "foreign source never visible";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    version: u32,
    database_sha256: String,
    wal_sha256: String,
    pin: ShadowPin,
    message_floor: i64,
    edit_floor: i64,
    reaction_floor: i64,
    member_floor: i64,
    ask_runs_floor: i64,
    tool_calls_floor: i64,
    chat_notes_floor: i64,
    user_notes_floor: i64,
}
fn digest(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn copied_fixture(dir: &Path, target: &Path, expected_version: u32) -> Result<Fixture> {
    let spec: Fixture = serde_json::from_slice(&std::fs::read(dir.join("fixture.json"))?)?;
    ensure!(
        spec.version == expected_version
            && spec.pin.instance_id == "test"
            && spec.pin.scope_chat_id == CHAT
            && spec.pin.public_metadata
            && spec.pin.gemma2_model.is_none(),
        "not the synthetic native Ask fixture contract"
    );
    for (name, dst, expected) in [
        (
            "final-target.db",
            target.join("runtime.db"),
            spec.database_sha256.as_str(),
        ),
        (
            "final-target.db-wal",
            target.join("runtime.db-wal"),
            spec.wal_sha256.as_str(),
        ),
    ] {
        let src = dir.join(name);
        ensure!(
            std::fs::metadata(&src)?.len() <= 64 * 1024 * 1024,
            "unexpected synthetic fixture size"
        );
        let bytes = std::fs::read(&src)?;
        ensure!(
            digest(&bytes) == expected,
            "synthetic fixture digest mismatch"
        );
        std::fs::write(dst, bytes)?;
    }
    Ok(spec)
}

fn config(address: std::net::SocketAddr) -> Result<crate::config::Config> {
    let mut c = crate::config::test_config();
    c.new_user_audit_enabled = false;
    c.chat_retrieval_embeddings_enabled = false;
    c.chat_retrieval_shadow_enabled = false;
    c.chat_retrieval_evidence_enabled = false;
    c.ask_enabled = true;
    c.community.ask.enabled = true;
    c.community.ask.gateway.mention_enabled = false;
    c.community.voice.enabled = false;
    c.voice.asr_shadow_enabled = false;
    c.community.first_comment.enabled = false;
    c.ask_db_mcp_command = None;
    c.youtube_subtitles_enabled = false;
    c.ask_python_sandbox_enabled = false;
    c.search_enabled = false;
    let chat = c
        .community
        .chats
        .get_mut("main")
        .context("synthetic main chat")?;
    chat.ingest = true;
    chat.moderation = false;
    chat.ask = true;
    chat.voice = false;
    chat.stats = false;
    chat.review_destination = false;
    chat.invite_url_env = None;
    c.agent_profile = Some(AgentProfile {
        key: "native-fixture".into(),
        identity: "fixture".into(),
        display_name: "fixture".into(),
        community_context: "synthetic".into(),
        system_prompt: "Use supplied tools, then answer.".into(),
        response_style: String::new(),
        capability_document: None,
        model_route: "ask".into(),
        tool_allowlist: vec!["chat.search_messages".into(), "chat.count_messages".into()],
        budgets: AgentBudgets {
            max_steps: 4,
            max_tool_calls: 4,
            action_timeout_sec: 12,
            total_timeout_sec: 45,
            max_output_tokens: 128,
        },
        memory: AgentMemoryConfig {
            enabled: true,
            ..Default::default()
        },
    });
    c.llm_profiles = Some(LlmProfiles::from_toml(&format!(
        r#"
[providers.fixture]
driver="openai_compatible"
base_url="http://{address}/v1"
api_key_env="ANATASE_NATIVE_ASK_FIXTURE_KEY"
[models.fixture]
provider="fixture"
model="fixture-model"
[models.fixture.capabilities]
supports_images=false
supports_tools=true
supports_system_prompt=true
structured_output="prompt_only"
context_window_tokens=32768
max_output_tokens=1024
request_timeout_sec=10
thinking="none"
[routes.ask]
models=["fixture"]
[runtime]
"#
    ))?);
    Ok(c)
}

async fn run(
    router: &crate::telegram::router::Handler,
    update: Update,
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    me: &Me,
    state: AppState,
    queue: &ProfileRefreshQueue,
) -> ResponseResult<()> {
    let deps = dptree::deps![update, bot.clone(), me.clone(), state, queue.clone()];
    let result = if tokio::runtime::Handle::current().runtime_flavor()
        == tokio::runtime::RuntimeFlavor::MultiThread
    {
        // Production dispatch uses a Tokio worker task; the synthetic fixture
        // and its assertions remain in the harness, not on the worker stack.
        let router = router.clone();
        let harness_thread = std::thread::current().id();
        tokio::spawn(async move {
            assert_ne!(std::thread::current().id(), harness_thread);
            assert_eq!(std::thread::current().name(), Some("tokio-rt-worker"));
            router.dispatch(deps).await
        })
        .await
        .expect("synthetic production router task did not complete")
    } else {
        router.dispatch(deps).await
    };
    match result {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(_) => panic!("production native Ask router did not handle fixture"),
    }
}
fn update(id: u32, message: i32, text: &str) -> Result<Update> {
    Ok(serde_json::from_value(
        json!({"update_id":id,"message":{"message_id":message,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":ACTOR,"is_bot":false,"first_name":"Fixture"},"text":text}}),
    )?)
}

#[tokio::test]
#[ignore = "requires independently imported synthetic native Ask/Archive/voice source closure and actual reviewed catalog; isolated loopback fixture"]
async fn actual_native_ask_dispatcher_refresh_generation_and_lease() -> Result<()> {
    actual_native_ask_dispatcher_fixture(false, DeliveryCase::Confirmed).await
}

#[tokio::test]
#[ignore = "requires independently migrated version2 native Ask delivery ledger fixture; no real providers"]
async fn actual_native_ask_dispatcher_delivery_fence_revision() -> Result<()> {
    actual_native_ask_dispatcher_fixture(true, DeliveryCase::Confirmed).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires independently migrated version2 native Ask fixture; worker task execution only"]
async fn native_ask_delivery_fence_on_tokio_worker() -> Result<()> {
    actual_native_ask_dispatcher_fixture(true, DeliveryCase::Confirmed).await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DeliveryCase {
    Confirmed,
    AcceptedZeroPreview,
    UnknownFinal,
    RejectedRichFallback,
}
#[tokio::test]
#[ignore = "requires independently migrated version2 native Ask delivery ledger fixture"]
async fn actual_native_ask_accepted_zero_preview_no_replacement() -> Result<()> {
    actual_native_ask_dispatcher_fixture(true, DeliveryCase::AcceptedZeroPreview).await
}
#[tokio::test]
#[ignore = "requires independently migrated version2 native Ask delivery ledger fixture"]
async fn actual_native_ask_unknown_final_no_resend() -> Result<()> {
    actual_native_ask_dispatcher_fixture(true, DeliveryCase::UnknownFinal).await
}
#[tokio::test]
#[ignore = "requires independently migrated version2 native Ask delivery ledger fixture"]
async fn actual_native_ask_known_rejection_separate_fallback_receipt() -> Result<()> {
    actual_native_ask_dispatcher_fixture(true, DeliveryCase::RejectedRichFallback).await
}

// The fixture is a test harness, not a production dispatcher task. Own
// its large synthetic setup/replay state on the heap before polling the
// actual route; retain the exact libtest default stack and every assertion.
fn actual_native_ask_dispatcher_fixture(
    fenced: bool,
    case: DeliveryCase,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> {
    Box::pin(async move {
        ensure!(
            [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
                "ANATASE_NATIVE_ASK_FIXTURE_KEY"
            ]
            .iter()
            .all(|k| std::env::var_os(k).is_none()),
            "run native Ask fixture in isolated process"
        );
        let dir = std::path::PathBuf::from(
            std::env::var_os(if fenced {
                "TEST_NATIVE_ASK_DELIVERY_FIXTURE_DIR"
            } else {
                "TEST_NATIVE_ASK_FIXTURE_DIR"
            })
            .context("actual synthetic fixture directory required")?,
        );
        let temp = tempfile::tempdir()?;
        let spec = copied_fixture(&dir, temp.path(), if fenced { 2 } else { 1 })?;
        let path = temp.path().join("runtime.db");
        let output = temp.path().join("generations");
        std::fs::create_dir(&output)?;
        let manifest = temp.path().join("native-search.json");
        let requests = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let generated = Arc::new(AtomicUsize::new(0));
        let sent = Arc::new(AtomicUsize::new(0));
        let final_edits = Arc::new(AtomicUsize::new(0));
        let forget_sent = Arc::new(AtomicUsize::new(0));
        let r = requests.clone();
        let g = generated.clone();
        let s = sent.clone();
        let f = final_edits.clone();
        let clear = forget_sent.clone();
        let app=Router::new().route("/v1/chat/completions",post(move |Json(body):Json<Value>|{let seen=r.clone();let calls=g.clone();async move{
        seen.lock().unwrap().push(body);let n=calls.fetch_add(1,Ordering::SeqCst);
        let response=if n==0{let args=json!({"query":SEARCH_MARKER,"match_mode":"literal","limit":5}).to_string();json!({"role":"assistant","content":null,"tool_calls":[{"id":"call-one","type":"function","function":{"name":"chat__search_messages","arguments":args}},{"id":"call-two","type":"function","function":{"name":"chat__search_messages","arguments":args}}]})}else{json!({"role":"assistant","content":"Fixture final"})};
        Json(json!({"id":format!("fixture-{n}"),"object":"chat.completion","created":1,"model":"fixture-model","choices":[{"index":0,"message":response,"finish_reason":if n==0{"tool_calls"}else{"stop"}}]}))
    }})).route("/{bot}/{method}",post(move |axum::extract::Path((bot,method)):axum::extract::Path<(String,String)>,headers:axum::http::HeaderMap,bytes:axum::body::Bytes|{let sends=s.clone();let finals=f.clone();let forget=clear.clone();async move{
        let bad=||(axum::http::StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"unexpected fixture request"})));
        if bot!="bot123456:fixture"{return bad();}
        let method=method.to_ascii_lowercase();
        if method=="getme"{return (axum::http::StatusCode::OK,Json(json!({"ok":true,"result":{"id":BOT,"is_bot":true,"first_name":"Fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false}})));}
        let Some(body)=fixture_rich_request(&headers,&bytes)else{return bad();};
        if body["chat_id"].as_i64()!=Some(CHAT){return bad();}
        let rich=body["rich_message"].to_string();let is_final=rich.contains("Fixture final");
        let (id,text,edited)=match method.as_str(){
            "sendrichmessage" if body["reply_parameters"]["message_id"].as_i64()==Some(i64::from(COMMAND)) && !is_final=>{sends.fetch_add(1,Ordering::SeqCst);(if case==DeliveryCase::AcceptedZeroPreview{0}else{PREVIEW},"Preview",false)},
            "editmessagetext" if body["message_id"].as_i64()==Some(i64::from(PREVIEW))=>{if is_final{finals.fetch_add(1,Ordering::SeqCst);if case==DeliveryCase::UnknownFinal{return (axum::http::StatusCode::OK,Json(json!({"ok":true,"result":{"synthetic_accepted_but_ack_lost":true}})));}
                if case==DeliveryCase::RejectedRichFallback{return (axum::http::StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"Bad Request: synthetic typed rich rejection"})));}(PREVIEW,"Fixture final",true)}else{(PREVIEW,"Preview",true)}},
            "sendmessage"=>{forget.fetch_add(1,Ordering::SeqCst);(PREVIEW+2,if case==DeliveryCase::RejectedRichFallback{"Fixture final"}else{"Контекст удалён"},false)},
            _=>return bad(),
        };
        let mut message=json!({"message_id":id,"date":1767225601,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":BOT,"is_bot":true,"first_name":"Fixture","username":"fixture_bot"},"text":text});
        if edited{message["edit_date"]=json!(1767225602);}
        if is_final {
            // Actual Telegram rich-only final edit, not an invented ordinary
            // text acknowledgment. Source projector must materialize text
            // and raw rich blocks and preserve the original command reply.
            message.as_object_mut().unwrap().remove("text");
            message["rich_message"]=json!({"blocks":[{"type":"paragraph","text":"Fixture final"}]});
        }
        (axum::http::StatusCode::OK,Json(json!({"ok":true,"result":message})))
    }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        struct Server(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for Server {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _server = Server(tokio::spawn(
            async move { axum::serve(listener, app).await },
        ));
        struct Key;
        impl Drop for Key {
            fn drop(&mut self) {
                unsafe { std::env::remove_var("ANATASE_NATIVE_ASK_FIXTURE_KEY") }
            }
        }
        let _key = Key;
        unsafe { std::env::set_var("ANATASE_NATIVE_ASK_FIXTURE_KEY", "fixture-only") };
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(8))
            .build()?;
        let bot = Bot::with_client("123456:fixture", client)
            .set_api_url(url::Url::parse(&format!("http://{address}"))?);
        let me = bot.get_me().await?;
        ensure!(me.id.0 == BOT as u64, "fixture bot identity");
        let parsed = bot.parse_mode(ParseMode::Html);
        let closed = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(100))
            .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/native_ask_no_pg")?;
        closed.close().await;
        let mut state = AppState::new(closed, config(address)?);
        state.archive_bot_id = Some(BOT);
        state.telegram_bot_identity = Some(crate::state::TelegramBotIdentity {
            user_id: BOT,
            username: Some("fixture_bot".into()),
        });
        let state = state
            .with_staged_native_ask(
                &path,
                CHAT,
                NativeArchiveFloors {
                    message: spec.message_floor,
                    edit: spec.edit_floor,
                    reaction: spec.reaction_floor,
                    member: spec.member_floor,
                },
                NativeAskFloors {
                    audit: AuditIdentityFloors {
                        ask_runs: spec.ask_runs_floor,
                        tool_calls: spec.tool_calls_floor,
                    },
                    notes: NoteIdentityFloors {
                        ask_runs: spec.ask_runs_floor,
                        chat_notes: spec.chat_notes_floor,
                        user_notes: spec.user_notes_floor,
                    },
                },
                NativeAskSearchSpec {
                    pin: spec.pin,
                    output_parent: output,
                    manifest_path: manifest.clone(),
                },
                &dir.join("catalog.toml"),
            )
            .await?;
        let state = if fenced {
            state.with_staged_ask_delivery_fence()
        } else {
            state
        };
        let db = state
            .native_archive_database()
            .context("native staged handle")?;
        let c = db.connect()?;
        // Independent source fixture must contain visible and forbidden facts,
        // and the command itself must NOT be preindexed: refresh must see it.
        let mut rows = c
            .query(
                "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND text LIKE ?2",
                (CHAT, format!("%{SEARCH_MARKER}%")),
            )
            .await?;
        assert!(rows.next().await?.unwrap().get::<i64>(0)? > 0);
        drop(rows);
        let mut rows = c
            .query(
                "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND text LIKE ?2",
                (OTHER_CHAT, format!("%{HIDDEN_MARKER}%")),
            )
            .await?;
        assert!(rows.next().await?.unwrap().get::<i64>(0)? > 0);
        drop(rows);
        let mut rows = c
            .query(
                "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (CHAT, i64::from(COMMAND)),
            )
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        drop(rows);
        let router = crate::app::production_update_router();
        let (queue, _receiver) = ProfileRefreshQueue::new(32);
        // Force a real invalid projected Boolean on the disposable imported
        // source. Refresh must fail before model/provider/preview and keep a
        // native command inbox row. Restore the exact value and replay through
        // startup's command endpoint, not the ordinary message handler.
        let mut rows=c.query("SELECT message_id,has_photo FROM telegram_messages WHERE chat_id=?1 AND text LIKE ?2 ORDER BY message_id LIMIT 1",(CHAT,format!("%{SEARCH_MARKER}%"))).await?;
        let row = rows.next().await?.context("visible fixture source")?;
        let source_id = row.get::<i64>(0)?;
        let original_flag = row.get::<i64>(1)?;
        drop(rows);
        c.execute(
            "UPDATE telegram_messages SET has_photo=2 WHERE chat_id=? AND message_id=?",
            (CHAT, source_id),
        )
        .await?;
        let ask = update(810000, COMMAND, "/ask Найди факт")?;
        assert!(
            run(&router, ask.clone(), &parsed, &me, state.clone(), &queue)
                .await
                .is_err()
        );
        assert_eq!(generated.load(Ordering::SeqCst), 0);
        assert_eq!(sent.load(Ordering::SeqCst), 0);
        let pending = state.inbox.pending_updates(BOT, 100).await?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].kind, "message");
        c.execute(
            "UPDATE telegram_messages SET has_photo=? WHERE chat_id=? AND message_id=?",
            (original_flag, CHAT, source_id),
        )
        .await?;
        // Startup replay is measured separately; don't reserve its entire
        // suspended future in the synthetic harness while polling the live route.
        let replayed = Box::pin(replay_pending_inbox(
            parsed.clone(),
            state.clone(),
            queue.clone(),
            me.clone(),
        ))
        .await?;
        assert_eq!(
            replayed,
            if case == DeliveryCase::AcceptedZeroPreview {
                0
            } else {
                1
            }
        );
        // Same update and a different update ID carrying the same message:
        // inbox and gateway dedup independently; do not generate or send twice.
        run(&router, ask, &parsed, &me, state.clone(), &queue).await?;
        run(
            &router,
            update(810001, COMMAND, "/ask Найди факт")?,
            &parsed,
            &me,
            state.clone(),
            &queue,
        )
        .await?;
        if case != DeliveryCase::Confirmed {
            assert!(fenced);
            assert_eq!(sent.load(Ordering::SeqCst), 1);
            assert_eq!(
                generated.load(Ordering::SeqCst),
                if case == DeliveryCase::AcceptedZeroPreview {
                    0
                } else {
                    2
                }
            );
            assert_eq!(
                final_edits.load(Ordering::SeqCst),
                if case == DeliveryCase::AcceptedZeroPreview {
                    0
                } else {
                    1
                }
            );
            assert_eq!(
                forget_sent.load(Ordering::SeqCst),
                if case == DeliveryCase::RejectedRichFallback {
                    1
                } else {
                    0
                }
            );
            let mut rows=c.query("SELECT preview_state,rich_state,fallback_state,rich_message_id,fallback_message_id FROM ask_gateway_delivery WHERE instance_id='test' AND chat_id=? AND message_id=? AND requester_user_id=?",(CHAT,i64::from(COMMAND),ACTOR)).await?;
            let row = rows
                .next()
                .await?
                .context("durable non-happy-path ledger")?;
            match case {
                DeliveryCase::AcceptedZeroPreview => {
                    assert_eq!(row.get::<String>(0)?, "accepted_without_id");
                    assert!(row.get::<Option<String>>(1)?.is_none());
                    assert!(row.get::<Option<String>>(2)?.is_none());
                }
                DeliveryCase::UnknownFinal => {
                    assert_eq!(row.get::<String>(0)?, "public_addressable");
                    assert_eq!(row.get::<String>(1)?, "unknown");
                    assert!(row.get::<Option<String>>(2)?.is_none());
                    assert!(row.get::<Option<i64>>(3)?.is_none());
                }
                DeliveryCase::RejectedRichFallback => {
                    assert_eq!(row.get::<String>(1)?, "rejected");
                    assert_eq!(row.get::<String>(2)?, "confirmed");
                    assert_eq!(row.get::<i64>(4)?, i64::from(PREVIEW + 2));
                }
                _ => unreachable!(),
            };
            assert!(rows.next().await?.is_none());
            drop(rows);
            let mut rows=c.query("SELECT count(*) FROM ask_conversation_memory WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=? AND participant_user_id=? AND command_message_id=?",(CHAT,ACTOR,i64::from(COMMAND))).await?;
            assert_eq!(
                rows.next().await?.unwrap().get::<i64>(0)?,
                if case == DeliveryCase::RejectedRichFallback {
                    1
                } else {
                    0
                }
            );
            drop(rows);
            assert_eq!(state.inbox.pending_updates(BOT, 100).await?.len(), 0);
            return Ok(());
        }
        assert_eq!(generated.load(Ordering::SeqCst), 2);
        assert_eq!(sent.load(Ordering::SeqCst), 1);
        assert_eq!(final_edits.load(Ordering::SeqCst), 1);
        if fenced {
            let mut rows=c.query("SELECT preview_mode,preview_state,preview_message_id,rich_state,rich_message_id,fallback_state FROM ask_gateway_delivery WHERE instance_id='test' AND chat_id=? AND message_id=? AND requester_user_id=?",(CHAT,i64::from(COMMAND),ACTOR)).await?;
            let row = rows
                .next()
                .await?
                .context("durable native delivery receipt")?;
            assert_eq!(row.get::<String>(0)?, "public_edit");
            assert_eq!(row.get::<String>(1)?, "public_addressable");
            assert_eq!(row.get::<i64>(2)?, i64::from(PREVIEW));
            assert_eq!(row.get::<String>(3)?, "confirmed");
            assert_eq!(row.get::<i64>(4)?, i64::from(PREVIEW));
            assert!(row.get::<Option<String>>(5)?.is_none());
            assert!(rows.next().await?.is_none());
            drop(rows);
        }

        {
            let calls = requests.lock().unwrap();
            assert_eq!(calls.len(), 2);
            let observed = calls[1].to_string();
            assert!(observed.contains(SEARCH_MARKER) && !observed.contains(HIDDEN_MARKER));
        }
        let mut rows=c.query("SELECT status,delivery_outcome,tool_call_count FROM ask_runs WHERE chat_id=?1 AND command_message_id=?2 AND requester_user_id=?3",(CHAT,i64::from(COMMAND),ACTOR)).await?;
        let row = rows.next().await?.context("native audit run")?;
        assert_eq!(row.get::<String>(0)?, "completed");
        assert_eq!(row.get::<String>(1)?, "rich_delivered");
        assert_eq!(row.get::<i64>(2)?, 2);
        assert!(rows.next().await?.is_none());
        drop(rows);
        let mut rows=c.query("SELECT text,raw_json,reply_to_message_id,edit_count FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,i64::from(PREVIEW))).await?;
        let row = rows
            .next()
            .await?
            .context("native confirmed rich final archive row")?;
        assert!(row.get::<String>(0)?.contains("Fixture final"));
        let raw: Value = serde_json::from_str(&row.get::<String>(1)?)?;
        assert!(raw.get("rich_message").is_some());
        assert!(raw.get("text").is_none_or(Value::is_null));
        assert_eq!(row.get::<i64>(2)?, i64::from(COMMAND));
        assert_eq!(row.get::<i64>(3)?, 0);
        assert!(rows.next().await?.is_none());
        drop(rows);
        let mut rows=c.query("SELECT count(*) FROM ask_conversation_memory WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=? AND participant_user_id=? AND command_message_id=?",(CHAT,ACTOR,i64::from(COMMAND))).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        drop(rows);
        run(
            &router,
            update(810002, COMMAND + 10, "/forget")?,
            &parsed,
            &me,
            state.clone(),
            &queue,
        )
        .await?;
        let mut rows=c.query("SELECT count(*) FROM ask_conversation_memory WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=? AND participant_user_id=?",(CHAT,ACTOR)).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        drop(rows);
        assert_eq!(forget_sent.load(Ordering::SeqCst), 1);
        assert_eq!(state.inbox.pending_updates(BOT, 100).await?.len(), 0);
        assert!(
            run(
                &router,
                update(810003, COMMAND + 11, "/db")?,
                &parsed,
                &me,
                state,
                &queue
            )
            .await
            .is_err()
        );
        Ok(())
    })
}

/// Layout-only probe. No futures are polled; no model, Telegram, or PG I/O.
/// Run on debug and release builds with `--ignored --nocapture`. Use an
/// enlarged test-thread stack only for this *diagnostic*, never production.
#[tokio::test]
#[ignore = "diagnose debug/release generated future sizes; no network or data access"]
async fn report_native_ask_async_future_layout() -> Result<()> {
    let closed = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/native_layout_fixture")?;
    closed.close().await;
    let state = AppState::new(closed, crate::config::test_config());
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder().no_proxy().build()?,
    )
    .set_api_url(url::Url::parse("http://127.0.0.1:1")?)
    .parse_mode(ParseMode::Html);
    let me: Me = serde_json::from_value(
        json!({"id":BOT,"is_bot":true,"first_name":"Fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false}),
    )?;
    let update = update(810000, COMMAND, "/ask synthetic layout only")?;
    let teloxide::types::UpdateKind::Message(msg) = update.kind.clone() else {
        anyhow::bail!("fixture message")
    };
    let command = crate::telegram::router::parse_bot_command(msg.clone(), me.clone())
        .context("fixture parsed command")?;
    let (queue, _receiver) = ProfileRefreshQueue::new(1);
    let router = crate::app::production_update_router();
    macro_rules! layout {
        ($label:literal,$future:expr) => {{
            let future = $future;
            println!("{}={}", $label, std::mem::size_of_val(&future));
            drop(future);
        }};
    }
    println!("debug_assertions={}", cfg!(debug_assertions));
    layout!(
        "router_dispatch",
        router.dispatch(dptree::deps![
            update.clone(),
            bot.clone(),
            me.clone(),
            state.clone(),
            queue.clone()
        ])
    );
    layout!(
        "handle_message",
        handle_message(
            update.clone(),
            bot.clone(),
            msg.clone(),
            state.clone(),
            queue.clone(),
            me.clone()
        )
    );
    layout!(
        "handle_command_update",
        crate::telegram::command_handler::handle_command_update(
            update.clone(),
            bot.clone(),
            msg.clone(),
            command,
            state.clone()
        )
    );
    layout!(
        "replay_message_update",
        replay_message_update(
            update.clone(),
            bot.clone(),
            msg.clone(),
            state.clone(),
            queue.clone(),
            me.clone()
        )
    );
    layout!(
        "replay_pending_inbox",
        replay_pending_inbox(bot.clone(), state.clone(), queue, me)
    );
    crate::telegram::command_handler::report_ask_inner_future_layout(&bot, &msg, &state)?;
    Ok(())
}

/// The same production command endpoint must continue the existing PG
/// action/ingest/reply path after isolating its native branch. Only a fresh
/// migrated synthetic PG fixture and a local Telegram mock are permitted.
#[tokio::test]
#[ignore = "requires fresh migrated loopback ask_worker_fixture; no providers or real Telegram"]
async fn postgres_command_forget_route_keeps_scope_ingest_and_reply() -> Result<()> {
    postgres_command_fixture().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires fresh migrated loopback PG fixture; worker task execution only"]
async fn postgres_forget_on_tokio_worker() -> Result<()> {
    postgres_command_fixture().await
}
fn postgres_command_fixture() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> {
    Box::pin(async {
        let dsn = std::env::var("TEST_ASK_WORKER_ADMIN_URL")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_worker_fixture",
            "not a disposable PG fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_worker_fixture",
            "wrong fixture database"
        );
        // Two independently scoped private memory rows; actual /forget must
        // reset only the genuine Telegram actor's no-reply conversation.
        let command = 730002_i32;
        let response_id = 730010_i32;
        for actor in [ACTOR, ACTOR + 1] {
            sqlx::query("INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,user_text,assistant_text,expires_at) VALUES('test','native-fixture',$1,0,$2,$3,'synthetic input','synthetic answer',now()+interval '1 day')").bind(CHAT).bind(actor).bind(command-1).execute(&pool).await?;
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let app=Router::new().route("/{bot}/{method}",post(move |axum::extract::Path((bot,method)):axum::extract::Path<(String,String)>,headers:axum::http::HeaderMap,bytes:axum::body::Bytes|{let calls=observed.clone();async move{
        let valid=bot=="bot123456:fixture" && method.eq_ignore_ascii_case("sendMessage") && fixture_rich_request(&headers,&bytes).is_some_and(|body|body["chat_id"].as_i64()==Some(CHAT)&&body["text"].as_str()==Some("Память этого диалога забыта."));
        if !valid{return (axum::http::StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"unexpected synthetic PG command request"})));}
        calls.fetch_add(1,Ordering::SeqCst);(axum::http::StatusCode::OK,Json(json!({"ok":true,"result":{"message_id":response_id,"date":1767225601,"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":BOT,"is_bot":true,"first_name":"Fixture","username":"fixture_bot"},"text":"Память этого диалога забыта."}})))
    }}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        struct Abort(tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _server = Abort(server);
        let bot = Bot::with_client(
            "123456:fixture",
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(8))
                .build()?,
        )
        .set_api_url(url::Url::parse(&format!("http://{address}"))?)
        .parse_mode(ParseMode::Html);
        let me: Me = serde_json::from_value(
            json!({"id":BOT,"is_bot":true,"first_name":"Fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false}),
        )?;
        let mut state = AppState::new(pool.clone(), config(address)?);
        state.archive_bot_id = Some(BOT);
        assert!(!state.archive_ingress.is_native());
        assert!(!state.staged_ask_delivery_fence);
        let (queue, _receiver) = ProfileRefreshQueue::new(1);
        let router = crate::app::production_update_router();
        run(
            &router,
            update(830000, command, "/forget")?,
            &bot,
            &me,
            state,
            &queue,
        )
        .await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let actor_rows=sqlx::query_scalar::<_,i64>("SELECT count(*) FROM ask_conversation_memory WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=$1 AND participant_user_id=$2").bind(CHAT).bind(ACTOR).fetch_one(&pool).await?;
        let other_rows=sqlx::query_scalar::<_,i64>("SELECT count(*) FROM ask_conversation_memory WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=$1 AND participant_user_id=$2").bind(CHAT).bind(ACTOR+1).fetch_one(&pool).await?;
        assert_eq!((actor_rows, other_rows), (0, 1));
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT epoch FROM ask_conversation_memory_epochs WHERE instance_id='test' AND profile_key='native-fixture' AND chat_id=$1 AND thread_root_message_id=0 AND participant_user_id=$2").bind(CHAT).bind(ACTOR).fetch_one(&pool).await?,1);
        let archived=sqlx::query_as::<_,(i32,String)>("SELECT message_id,text FROM telegram_messages WHERE chat_id=$1 AND message_id IN ($2,$3) ORDER BY message_id").bind(CHAT).bind(command).bind(response_id).fetch_all(&pool).await?;
        assert_eq!(
            archived,
            vec![
                (command, "/forget".into()),
                (response_id, "Память этого диалога забыта.".into())
            ]
        );
        Ok(())
    })
}
