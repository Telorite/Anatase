//! One exact unified64 source and independent floor-only activated copy.
//! All data are the previously audited synthetic fixture. The third file
//! is an intentionally incomplete disposable projection; never an import
//! artifact, production database or replacement of the full source.
use super::*;
use crate::{features::voice::queue::VoiceQueue, state::AppState};
use chrono::{DateTime, Utc};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ops::ControlFlow,
    path::{Path, PathBuf},
};
use teloxide::{
    dptree,
    prelude::*,
    types::{Me, ParseMode},
};
use turso::{Connection, Value, params_from_iter};
#[cfg(feature = "search-turso")]
mod actor_index_owner;
#[cfg(feature = "search-turso")]
mod full_import_refusal;
#[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
mod gemma_embeddings;
#[cfg(feature = "search-turso")]
mod owner_checkpoint;
#[cfg(feature = "search-turso")]
mod passive_historical_owner;
mod personal_words;
#[cfg(feature = "search-turso")]
mod profile_refresh;
#[cfg(feature = "search-turso")]
mod rag_empty;
#[cfg(feature = "search-turso")]
mod rag_history;
#[cfg(all(feature = "search-turso", feature = "moderation"))]
mod revision_shadow_inputs;
#[cfg(feature = "search-turso")]
mod revision_shadow_owner;
#[cfg(feature = "search-turso")]
mod revision_writer;
#[cfg(all(feature = "search-turso", feature = "moderation"))]
mod shadow_retention_owner;

const CHAT: i64 = CORRECTIVE_SYNTHETIC_CHAT;
const BOT_ID: i64 = 123456;
const SOURCE_MAIN_SHA: &str = "34f1e7aa2a8bff38c2604c5a7150e52f779f979713ec0082d9d1b17a874ce36d";
const SOURCE_WAL_SHA: &str = "ffbc6c178e836c77331786fc3139e98df3f4d5c177f6dedd4ec66e4d541122a3";
const CORRECTIVE_EXPECTED_SHA: &str =
    "0107eb818778ac4c6f7383bf05be462ad17f81b959503fb04cae0431e3e12cef";
const CORRECTIVE_RECEIPT_SHA: &str =
    "a9ab34a6e79aece13168bba54f7a181600a6f748b0999f83ffb48cfcd23fa3c6";
const CORRECTIVE_MAIN_SHA: &str =
    "6f240bf2b6ae61ab21c4fc4f7ee4eafa249f9de168ea4b36b5d5e315b776d5a6";
const CORRECTIVE_PRISTINE_WAL_SHA: &str =
    "01ce0b50ab16383b33b8d85aa5971ea36c0c7f1c453bc0ce287de7abd7d44c48";
const CORRECTIVE_ACTIVATED_WAL_SHA: &str =
    "eb20519164d3e9adb0e2ba12cd8f4e9283bdf80f54db514687d2a5475a4ba009";
// Exact independently completed import 2d725a99. Do not derive these
// expected digests from the runtime file offered to the test.
const CORRECTIVE_V3_EXPECTED_SHA: &str =
    "37a91e134d290b652e2842e11075b94f6acf0c189aa04875e375257f2484b0c8";
const CORRECTIVE_V3_MAIN_SHA: &str =
    "2aa06e6f24e93f3a94e0a758c35b0af3c1b5ef79d532b50e5abeb63b24479ffc";
const CORRECTIVE_V3_PRISTINE_WAL_SHA: &str =
    "0c6f005e5758ef37a90d5934376e5146cbd7f700e21a6963ebb8da51d3e2ecaf";
const CORRECTIVE_V3_ACTIVATED_WAL_SHA: &str =
    "b26ab1840d3de705232e3e1f2e09897d3e8e3bb076a0a6eb76c5a045ab3e3a43";
fn wal(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", path.display()))
}
fn hash(path: &Path) -> String {
    Sha256::digest(std::fs::read(path).unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn copy_pair(source: &Path, target: &Path) {
    std::fs::copy(source, target).unwrap();
    std::fs::copy(wal(source), wal(target)).unwrap();
}
async fn database(path: &Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}
fn fixture_expected() -> Json {
    serde_json::from_str(include_str!(
        "../../../tools/turso-migration/real-schema/unified-fixture-expected.json"
    ))
    .unwrap()
}
fn expected_rows(expected: &Json) -> BTreeMap<String, usize> {
    expected["table_counts"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, n)| (name.clone(), usize::try_from(n.as_u64().unwrap()).unwrap()))
        .collect()
}
fn expected_floors(expected: &Json) -> BTreeMap<String, i64> {
    expected["source_sequence_floors"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["column"] == "id")
        .map(|v| {
            (
                v["table"].as_str().unwrap().to_owned(),
                v["last_value"].as_i64().unwrap(),
            )
        })
        .collect()
}
fn plan() -> NativeProjectionPlan {
    NativeProjectionPlan {
        archive: NativeArchiveFloors {
            message: 16,
            edit: 3,
            reaction: 8,
            member: 6,
        },
        qr_revision_floor: Some(5),
        gemma_generation_floor: None,
        voice_queue_floor: Some(10),
        voice_epoch: NativeVoiceProjectionEpoch::PreviewV2,
        topword_reply_intents: false,
        stats_reply_pages: false,
        rag: None,
        rag_source: NativeRagSource::CorrectiveV3,
        profile_observation_floor: None,
        shadow_queue_floor: None,
        passive_historical: false,
        shadow_observation_retention: false,
        ingress_receipt_v7: false,
        ingress_receipt_v8: false,
        ingress_receipt_v9: false,
        ingress_receipt_v10: false,
        ingress_receipt_v11: false,
        ingress_receipt_v12: false,
    }
}
fn approved_name(name: &str) -> bool {
    corrective_relations().any(|(n, _)| n == name)
}
async fn read_rows(conn: &Connection, name: &str) -> Vec<Vec<Value>> {
    assert!(approved_name(name));
    let mut rs = conn
        .query(&format!("SELECT * FROM \"{name}\""), ())
        .await
        .unwrap();
    let mut rows = Vec::new();
    while let Some(row) = rs.next().await.unwrap() {
        rows.push(
            (0..row.column_count())
                .map(|i| row.get_value(i).unwrap())
                .collect(),
        );
    }
    rows
}
// Type tag and length for every cell; real numbers preserve exact bits.
// No JSON stringification, rounding or text normalization.
fn typed_key(row: &[Value]) -> Vec<u8> {
    let mut output = Vec::new();
    for cell in row {
        match cell {
            Value::Null => output.push(0),
            Value::Integer(v) => {
                output.push(1);
                output.extend(v.to_be_bytes())
            }
            Value::Real(v) => {
                output.push(2);
                output.extend(v.to_bits().to_be_bytes())
            }
            Value::Text(v) => {
                output.push(3);
                output.extend((v.len() as u64).to_be_bytes());
                output.extend(v.as_bytes())
            }
            Value::Blob(v) => {
                output.push(4);
                output.extend((v.len() as u64).to_be_bytes());
                output.extend(v)
            }
        }
    }
    output
}
async fn row_bag(conn: &Connection, name: &str) -> BTreeMap<Vec<u8>, usize> {
    let mut bag = BTreeMap::new();
    for row in read_rows(conn, name).await {
        *bag.entry(typed_key(&row)).or_default() += 1;
    }
    bag
}
async fn sequence_floor(conn: &Connection, table: &str) -> i64 {
    let mut rows = conn
        .query("SELECT seq FROM sqlite_sequence WHERE name=?1", (table,))
        .await
        .unwrap();
    let result = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert!(rows.next().await.unwrap().is_none());
    result
}
#[path = "../../../tools/turso-migration/src/turso/manual_action_pointer.rs"]
mod manual_action_pointer;

fn insertion_order(selected: &BTreeSet<&str>) -> Vec<String> {
    let topology: Json = serde_json::from_str(include_str!(
        "../../../tools/turso-migration/real-schema/unified-source-topology.json"
    ))
    .unwrap();
    let mut edges: Vec<_> = topology["physical_fk_edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e[0].as_str().unwrap(), e[1].as_str().unwrap()))
        .collect();
    if selected.len() == 66 {
        // Corrective21 adds the composite gateway-delivery FK; the
        // historical unified64 topology deliberately predates it.
        edges.push(("ask_gateway_delivery", "ask_gateway_invocations"));
    }
    let mut remaining: BTreeSet<_> = selected.iter().map(|v| (*v).to_owned()).collect();
    let mut ordered = Vec::new();
    while !remaining.is_empty() {
        let ready: Vec<_> = remaining
            .iter()
            .filter(|child| {
                edges
                    .iter()
                    .filter(|(c, p)| {
                        *c == child.as_str()
                            && !(selected.len() == 66
                                && *c == "manual_moderation_actions"
                                && *p == *c)
                    })
                    .all(|(_, p)| selected.contains(p) && !remaining.contains(*p))
            })
            .cloned()
            .collect();
        assert!(!ready.is_empty(), "projection FK closure or cycle mismatch");
        for name in ready {
            remaining.remove(&name);
            ordered.push(name);
        }
    }
    ordered
}
async fn create_projection(
    activated: &Connection,
    path: &Path,
    plan: NativeProjectionPlan,
    expected: &Json,
) -> usize {
    // New file, not delete/drop from the full activated copy. Use the same
    // authoritative fixed DDL, every native typed cell and witnessed
    // sequence floor. This helper is test-only projection, not a second
    // production importer/replay implementation.
    let db = database(path).await;
    let mut c = db.connect().unwrap();
    let objects = plan.objects().unwrap();
    c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    for ((kind, name), (table, ddl)) in &objects {
        let mut rows = activated
            .query(
                "SELECT sql FROM sqlite_schema WHERE type=?1 AND name=?2 AND tbl_name=?3",
                (kind.as_str(), name.as_str(), table.as_str()),
            )
            .await
            .unwrap();
        let actual = rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap();
        assert_eq!(
            crate::db::turso_native::norm_ddl(&actual),
            crate::db::turso_native::norm_ddl(ddl)
        );
        assert!(rows.next().await.unwrap().is_none());
        if kind == "table" {
            c.execute(ddl, ()).await.unwrap();
        }
    }
    let selected = plan.tables();
    let mut count = 0;
    for name in insertion_order(&selected) {
        if plan.full_cursed_fixture() && name == "manual_moderation_actions" {
            // Same exact nullable self-reference protocol as canonical import;
            // prove authored column identity, FK remains enabled, and bags.
            let mut columns = activated
                .query("PRAGMA table_info(manual_moderation_actions)", ())
                .await
                .unwrap();
            let mut names = Vec::new();
            while let Some(row) = columns.next().await.unwrap() {
                names.push(row.get::<String>(1).unwrap());
            }
            assert_eq!(names.first().unwrap(), "id");
            let pointer = names
                .iter()
                .position(|v| v == "supersedes_action_id")
                .unwrap();
            let rows = read_rows(activated, &name).await;
            let tx = c
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await
                .unwrap();
            let mut fk = tx.query("PRAGMA foreign_keys", ()).await.unwrap();
            assert_eq!(fk.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
            drop(fk);
            let placeholders = std::iter::repeat_n("?", names.len())
                .collect::<Vec<_>>()
                .join(",");
            let stmt = format!("INSERT INTO manual_moderation_actions VALUES({placeholders})");
            for row in &rows {
                assert_eq!(row.len(), names.len());
                let mut staged = row.clone();
                staged[pointer] = Value::Null;
                assert_eq!(
                    tx.execute(&stmt, params_from_iter(staged)).await.unwrap(),
                    1
                );
                count += 1;
            }
            let mut fill = manual_action_pointer::prepare(&tx).await.unwrap();
            for row in rows {
                let Value::Integer(id) = row[0] else {
                    panic!("manual action missing typed id")
                };
                match row[pointer] {
                    Value::Null => {}
                    Value::Integer(ptr) => manual_action_pointer::fill(&mut fill, ptr, id)
                        .await
                        .unwrap(),
                    _ => panic!("manual action pointer wrong typed shape"),
                }
            }
            drop(fill);
            assert_eq!(row_bag(&tx, &name).await, row_bag(activated, &name).await);
            assert!(
                tx.query("PRAGMA foreign_key_check(manual_moderation_actions)", ())
                    .await
                    .unwrap()
                    .next()
                    .await
                    .unwrap()
                    .is_none()
            );
            tx.commit().await.unwrap();
            continue;
        }
        for row in read_rows(activated, &name).await {
            let placeholders = std::iter::repeat_n("?", row.len())
                .collect::<Vec<_>>()
                .join(",");
            let stmt = format!("INSERT INTO \"{name}\" VALUES({placeholders})");
            assert_eq!(c.execute(&stmt, params_from_iter(row)).await.unwrap(), 1);
            count += 1;
        }
    }
    for ((kind, _), (_, ddl)) in objects {
        if kind == "index" {
            c.execute(&ddl, ()).await.unwrap();
        }
    }
    for (name, floor) in expected_floors(expected)
        .into_iter()
        .filter(|(name, _)| selected.contains(name.as_str()))
    {
        assert_eq!(sequence_floor(activated, &name).await, floor);
        if plan.rag_source.is_empty_cursed()
            && (matches!(name.as_str(), "post_comment_jobs" | "post_history_entries")
                || (plan.full_cursed_fixture()
                    && expected["source_sequence_floors"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|entry| {
                            entry["table"] == name
                                && entry["column"] == "id"
                                && entry["last_value"] == 1
                                && entry["is_called"] == false
                        })))
        {
            assert_eq!(floor, 1);
            assert!(read_rows(&c, &name).await.is_empty());
            let mut rows = c
                .query(
                    "SELECT seq FROM sqlite_sequence WHERE name=?",
                    (name.as_str(),),
                )
                .await
                .unwrap();
            assert!(rows.next().await.unwrap().is_none());
            drop(rows);
            // Same audited allocator-floor protocol as the canonical importer:
            // no record exists yet for a new empty AUTOINCREMENT table.
            assert_eq!(
                c.execute(
                    "INSERT INTO sqlite_sequence(name,seq) VALUES(?1,?2)",
                    (name.as_str(), floor)
                )
                .await
                .unwrap(),
                1
            );
        } else {
            assert!(sequence_floor(&c, &name).await <= floor);
            assert_eq!(
                c.execute(
                    "UPDATE sqlite_sequence SET seq=?1 WHERE name=?2 AND seq<=?1",
                    (floor, name.as_str())
                )
                .await
                .unwrap(),
                1
            );
        }
        assert_eq!(sequence_floor(&c, &name).await, floor);
    }
    if let Some(floor) = plan.profile_observation_floor {
        plan.validate_profile_observation_floor(activated, true)
            .await
            .unwrap();
        c.execute(&format!("CREATE SEQUENCE anatase_profile_observation_ids START WITH {floor} INCREMENT BY 1 MINVALUE 1 MAXVALUE {}", i64::MAX), ()).await.unwrap();
        plan.validate_profile_observation_floor(&c, true)
            .await
            .unwrap();
    }
    for name in selected {
        assert_eq!(
            row_bag(&c, name).await,
            row_bag(activated, name).await,
            "projection typed row mismatch: {name}"
        );
    }
    assert!(
        c.query("PRAGMA foreign_key_check", ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none()
    );
    if plan.ingress_receipt_v7
        || plan.ingress_receipt_v8
        || plan.ingress_receipt_v9
        || plan.ingress_receipt_v10
        || plan.ingress_receipt_v11
        || plan.ingress_receipt_v12
    {
        assert!(
            plan.full_cursed_fixture()
                && (u8::from(plan.ingress_receipt_v7)
                    + u8::from(plan.ingress_receipt_v8)
                    + u8::from(plan.ingress_receipt_v9)
                    + u8::from(plan.ingress_receipt_v10)
                    + u8::from(plan.ingress_receipt_v11)
                    + u8::from(plan.ingress_receipt_v12)
                    == 1)
        );
        for (_, ddl) in if plan.ingress_receipt_v12 {
            crate::db::inbox::selected_v12_objects()
        } else if plan.ingress_receipt_v11 {
            crate::db::inbox::selected_v11_objects()
        } else if plan.ingress_receipt_v10 {
            crate::db::inbox::selected_v10_objects()
        } else if plan.ingress_receipt_v9 {
            crate::db::inbox::selected_v9_objects()
        } else {
            crate::db::inbox::selected_ingress_objects(plan.ingress_receipt_v8)
        } {
            c.execute(ddl, ()).await.unwrap();
        }
    }
    plan.validate_relations(&c).await.unwrap();
    c.execute("CREATE TABLE fixture_unqualified_relation (id INTEGER)", ())
        .await
        .unwrap();
    assert!(plan.validate_relations(&c).await.is_err());
    c.execute("DROP TABLE fixture_unqualified_relation", ())
        .await
        .unwrap();
    c.execute(
        "CREATE INDEX fixture_unqualified_index ON telegram_messages(chat_id)",
        (),
    )
    .await
    .unwrap();
    assert!(plan.validate_relations(&c).await.is_err());
    c.execute("DROP INDEX fixture_unqualified_index", ())
        .await
        .unwrap();
    plan.validate_relations(&c).await.unwrap();
    count
}
fn config() -> crate::config::Config {
    let mut c = crate::config::test_config();
    c.discussion_chat_id = CHAT;
    c.community.chats.get_mut("main").unwrap().id = CHAT;
    c.chat_registry = crate::community::ChatRegistry::new(&c.community).unwrap();
    c.new_user_audit_enabled = false;
    c.chat_retrieval_embeddings_enabled = false;
    c.ask_enabled = false;
    c.community.first_comment.enabled = false;
    c.voice.enabled = true;
    c.voice.auto_transcribe = true;
    c.voice.asr_provider = "groq".into();
    c.voice.asr_model = "fixture-only".into();
    c.voice.asr_shadow_enabled = false;
    c.voice.send_full_file = false;
    c.community.voice.enabled = true;
    c.community.voice.private_enabled = false;
    let chat = c.community.chats.get_mut("main").unwrap();
    chat.ingest = true;
    chat.moderation = false;
    chat.ask = false;
    chat.voice = true;
    chat.stats = false;
    chat.review_destination = false;
    c
}
async fn fresh_state(c: crate::config::Config) -> AppState {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/unified_projection_fixture")
        .unwrap();
    pool.close().await;
    let mut state = AppState::new(pool, c);
    state.archive_bot_id = Some(BOT_ID);
    state
}
fn bot_and_me() -> (teloxide::adaptors::DefaultParseMode<Bot>, Me) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    // This composition test has no outbound effects. Accidental calls
    // cannot leave loopback, and must fail rather than be mocked as success.
    let bot = Bot::with_client("123456:COMPOSITION_FIXTURE", client)
        .set_api_url("http://127.0.0.1:1/".parse().unwrap())
        .parse_mode(ParseMode::Html);
    let me=serde_json::from_value(json!({"id":BOT_ID,"is_bot":true,"first_name":"fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false})).unwrap();
    (bot, me)
}
async fn dispatch(state: &AppState, payload: Json) -> ResponseResult<()> {
    let update: teloxide::types::Update = serde_json::from_value(payload).unwrap();
    let (bot, me) = bot_and_me();
    let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
    match crate::app::production_update_router()
        .dispatch(dptree::deps![state.clone(), update, bot, me, queue])
        .await
    {
        ControlFlow::Break(v) => v,
        ControlFlow::Continue(_) => panic!("actual dispatcher did not consume staged update"),
    }
}
async fn count(conn: &Connection, sql: &str, values: impl turso::IntoParams) -> i64 {
    let mut rows = conn.query(sql, values).await.unwrap();
    let value = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert!(rows.next().await.unwrap().is_none());
    value
}

fn run_on_stack<F: std::future::Future<Output = ()> + 'static>(run: fn() -> F) {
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
#[test]
#[ignore = "requires exact pristine unified64 and floor-only activated synthetic artifact"]
fn actual_unified64_composed_native_projection() {
    run_on_stack(run_legacy);
}
#[test]
#[ignore = "requires verified corrective unified66 pristine/floor-only synthetic artifact and audited receipt"]
fn actual_unified66_corrective_composed_native_projection() {
    run_on_stack(run_corrective);
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires verified corrective receipt and actual disposable PG16 lexical source"]
fn actual_corrective21_revision_writers_preserve_bound_generation() {
    run_on_stack(run_corrective_revision);
}
#[cfg(all(feature = "search-turso", feature = "public-mcp"))]
#[test]
#[ignore = "requires verified corrective receipt and actual disposable PG16 lexical source"]
fn actual_corrective21_native_public_mcp_lexical_http() {
    run_on_stack(run_corrective_mcp);
}
#[cfg(all(feature = "search-turso", feature = "public-mcp"))]
async fn run_corrective_mcp() {
    run_corrective_impl(NativeVoiceProjectionEpoch::PreviewV2, true, true, false).await;
}
#[cfg(feature = "search-turso")]
async fn run_corrective_revision() {
    run_corrective_impl(NativeVoiceProjectionEpoch::PreviewV2, true, false, false).await;
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires verified corrective receipt and actual disposable PG16 lexical source"]
fn actual_corrective21_durable_witness_restart() {
    run_on_stack(run_corrective_durable);
}
#[cfg(feature = "search-turso")]
async fn run_corrective_durable() {
    run_corrective_impl(NativeVoiceProjectionEpoch::PreviewV2, true, false, true).await;
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires independently approved corrective66 document v3 receipt and actual synthetic PG16 lexical source"]
fn actual_corrective21_document_v3_durable_witness_restart() {
    run_on_stack(run_corrective_v3_durable);
}
#[cfg(feature = "search-turso")]
async fn run_corrective_v3_durable() {
    run_corrective_impl(NativeVoiceProjectionEpoch::DocumentV3, true, false, true).await;
}
#[cfg(all(feature = "search-turso", feature = "public-mcp"))]
#[test]
#[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture; no real providers"]
fn actual_corrective21_composed_v3_words_revision_and_mcp() {
    run_on_stack(run_composed_v3_mcp);
}
#[cfg(all(feature = "search-turso", feature = "public-mcp"))]
async fn run_composed_v3_mcp() {
    run_corrective_impl(NativeVoiceProjectionEpoch::DocumentV3, true, true, false).await;
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture"]
fn actual_corrective21_composed_v3_durable_witness_restart() {
    run_on_stack(run_composed_v3_durable);
}
#[cfg(feature = "search-turso")]
async fn run_composed_v3_durable() {
    run_corrective_impl(NativeVoiceProjectionEpoch::DocumentV3, true, true, true).await;
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture; composed activity witness v4"]
fn actual_corrective21_composed_activity_v4_durable_witness_restart() {
    run_on_stack(run_composed_activity_v4_durable);
}
#[cfg(feature = "search-turso")]
async fn run_composed_activity_v4_durable() {
    run_corrective_impl_mode(
        NativeVoiceProjectionEpoch::DocumentV3,
        true,
        true,
        true,
        true,
        false,
    )
    .await;
}
#[cfg(feature = "search-turso")]
#[test]
#[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture; V5 reaction owner lifecycle"]
fn actual_corrective21_composed_reaction_v5_durable_lifecycle() {
    run_on_stack(run_composed_reaction_v5);
}
#[cfg(feature = "search-turso")]
async fn run_composed_reaction_v5() {
    run_corrective_impl_mode(
        NativeVoiceProjectionEpoch::DocumentV3,
        true,
        true,
        true,
        true,
        true,
    )
    .await;
}
async fn run_legacy() {
    let source = PathBuf::from(
        std::env::var("ANATASE_UNIFIED_PRISTINE_COPY").expect("synthetic verified unified64 file"),
    );
    let activated = PathBuf::from(
        std::env::var("ANATASE_UNIFIED_ACTIVATED_COPY")
            .expect("synthetic floor-only activated file"),
    );
    let expected_hashes = [
        SOURCE_MAIN_SHA,
        SOURCE_WAL_SHA,
        SOURCE_MAIN_SHA,
        "bb9624675ebcfef5affd05a6f13655d0c876aacf8bb2d9b6847c02d1fb4422d5",
    ]
    .map(str::to_owned);
    run_common(CommonFixture {
        source,
        activated,
        expected_hashes,
        fixture: fixture_expected(),
        plan: plan(),
        expected_total: 237,
        approved_origin: None,
        revision_probe: false,
        mcp_probe: false,
        durable_probe: false,
        activity_composed: false,
        reaction_composed: false,
    })
    .await;
}
#[cfg_attr(not(feature = "search-turso"), allow(dead_code))]
struct AuditedFixtureOrigin {
    snapshot: String,
    receipt_sha: String,
}
fn corrective_inputs(
    epoch: NativeVoiceProjectionEpoch,
) -> (
    PathBuf,
    PathBuf,
    [String; 4],
    Json,
    NativeProjectionPlan,
    AuditedFixtureOrigin,
) {
    // Receipt is generated outside the app only after actual unified66
    // migration and allocator-only activation audits pass; this test does
    // not create a mixed schema or fabricate a capture/receipt. Parent must
    // pin the exact receipt hash from those independent migration logs.
    let document_v3 = epoch == NativeVoiceProjectionEpoch::DocumentV3;
    let (receipt_path, receipt_sha, snapshot, expected_sha, total_rows, voice_floor) =
        if document_v3 {
            (
                PathBuf::from(
                    std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")
                        .expect("audited corrective document v3 receipt"),
                ),
                CORRECTIVE_V3_RECEIPT_SHA.to_owned(),
                CORRECTIVE_V3_SNAPSHOT.to_owned(),
                CORRECTIVE_V3_EXPECTED_SHA,
                292,
                15,
            )
        } else {
            (
                PathBuf::from(
                    std::env::var("ANATASE_COMPOSITION_V2_RECEIPT")
                        .expect("audited corrective v2 receipt"),
                ),
                CORRECTIVE_RECEIPT_SHA.to_owned(),
                "81800e4c70f5a18b377e43d757cba1419f4345e0be0fab68b124a0b0378d06cf".to_owned(),
                CORRECTIVE_EXPECTED_SHA,
                287,
                10,
            )
        };
    assert_eq!(hash(&receipt_path), receipt_sha);
    assert!(snapshot.len() == 64 && snapshot.bytes().all(|b| b.is_ascii_hexdigit()));
    let receipt: Json = serde_json::from_slice(&std::fs::read(&receipt_path).unwrap()).unwrap();
    let source = PathBuf::from(receipt["source"].as_str().unwrap());
    let activated = PathBuf::from(receipt["activated"].as_str().unwrap());
    let expected_path = PathBuf::from(receipt["expected_manifest"].as_str().unwrap());
    assert_eq!(
        hash(&expected_path),
        receipt["expected_manifest_sha256"].as_str().unwrap()
    );
    assert_eq!(hash(&expected_path), expected_sha);
    let expected: Json = serde_json::from_slice(&std::fs::read(expected_path).unwrap()).unwrap();
    assert_eq!(expected["fk_count"].as_u64(), Some(32));
    assert_eq!(expected["clock_floor"].as_i64(), Some(11));
    assert_eq!(
        expected["source_sequence_floors"].as_array().unwrap().len(),
        33
    );
    assert_eq!(
        expected_rows(&expected)
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        corrective_relations().map(|(name, _)| name).collect()
    );
    assert_eq!(expected_rows(&expected).values().sum::<usize>(), total_rows);
    let floors = expected_floors(&expected);
    let corrected = NativeProjectionPlan {
        archive: NativeArchiveFloors {
            message: floors["telegram_messages"],
            edit: floors["telegram_message_edits"],
            reaction: floors["telegram_message_reactions"],
            member: floors["telegram_chat_member_events"],
        },
        qr_revision_floor: Some(floors["telegram_qr_scan_jobs"]),
        gemma_generation_floor: Some(11),
        voice_queue_floor: Some(floors["voice_transcription_jobs"]),
        voice_epoch: epoch,
        topword_reply_intents: false,
        stats_reply_pages: false,
        rag: None,
        rag_source: NativeRagSource::CorrectiveV3,
        profile_observation_floor: None,
        shadow_queue_floor: None,
        passive_historical: false,
        shadow_observation_retention: false,
        ingress_receipt_v7: false,
        ingress_receipt_v8: false,
        ingress_receipt_v9: false,
        ingress_receipt_v10: false,
        ingress_receipt_v11: false,
        ingress_receipt_v12: false,
    };
    assert_eq!(corrected.archive.message, 17);
    assert_eq!(corrected.voice_queue_floor, Some(voice_floor));
    assert_eq!(corrected.tables().len(), 21);
    let expected_hashes = [
        "source_main_sha256",
        "source_wal_sha256",
        "activated_main_sha256",
        "activated_wal_sha256",
    ]
    .map(|key| receipt[key].as_str().unwrap().to_owned());
    let reviewed = if document_v3 {
        [
            CORRECTIVE_V3_MAIN_SHA,
            CORRECTIVE_V3_PRISTINE_WAL_SHA,
            CORRECTIVE_V3_MAIN_SHA,
            CORRECTIVE_V3_ACTIVATED_WAL_SHA,
        ]
    } else {
        [
            CORRECTIVE_MAIN_SHA,
            CORRECTIVE_PRISTINE_WAL_SHA,
            CORRECTIVE_MAIN_SHA,
            CORRECTIVE_ACTIVATED_WAL_SHA,
        ]
    };
    assert_eq!(expected_hashes, reviewed.map(str::to_owned));
    assert_eq!(expected_hashes[0], expected_hashes[2]);
    (
        source,
        activated,
        expected_hashes,
        expected,
        corrected,
        AuditedFixtureOrigin {
            snapshot,
            receipt_sha,
        },
    )
}
async fn run_corrective() {
    run_corrective_impl(NativeVoiceProjectionEpoch::PreviewV2, false, false, false).await;
}
async fn run_corrective_impl(
    epoch: NativeVoiceProjectionEpoch,
    revision_probe: bool,
    mcp_probe: bool,
    durable_probe: bool,
) {
    run_corrective_impl_mode(
        epoch,
        revision_probe,
        mcp_probe,
        durable_probe,
        false,
        false,
    )
    .await;
}
async fn run_corrective_impl_mode(
    epoch: NativeVoiceProjectionEpoch,
    revision_probe: bool,
    mcp_probe: bool,
    durable_probe: bool,
    activity_composed: bool,
    reaction_composed: bool,
) {
    assert!(
        !activity_composed
            || (epoch == NativeVoiceProjectionEpoch::DocumentV3
                && revision_probe
                && mcp_probe
                && durable_probe)
    );
    let (source, activated, hashes, expected, plan, origin) = corrective_inputs(epoch);
    let total_rows = expected_rows(&expected).values().sum();
    run_common(CommonFixture {
        source,
        activated,
        expected_hashes: hashes,
        fixture: expected,
        plan,
        expected_total: total_rows,
        approved_origin: Some(origin),
        revision_probe,
        mcp_probe,
        durable_probe,
        activity_composed,
        reaction_composed,
    })
    .await;
}
struct CommonFixture {
    source: PathBuf,
    activated: PathBuf,
    expected_hashes: [String; 4],
    fixture: Json,
    plan: NativeProjectionPlan,
    expected_total: usize,
    approved_origin: Option<AuditedFixtureOrigin>,
    revision_probe: bool,
    mcp_probe: bool,
    durable_probe: bool,
    activity_composed: bool,
    reaction_composed: bool,
}
async fn run_common(input: CommonFixture) {
    let CommonFixture {
        source,
        activated,
        expected_hashes,
        fixture,
        plan,
        expected_total,
        approved_origin,
        revision_probe,
        mcp_probe,
        durable_probe,
        activity_composed,
        reaction_composed,
    } = input;
    #[cfg(not(feature = "search-turso"))]
    let _ = (&approved_origin, reaction_composed);
    let before = [
        hash(&source),
        hash(&wal(&source)),
        hash(&activated),
        hash(&wal(&activated)),
    ];
    assert_eq!(before, expected_hashes);
    let dir = tempfile::tempdir().unwrap();
    let source_copy = dir.path().join("pristine.db");
    let activated_copy = dir.path().join("activated.db");
    let projected = dir.path().join("runtime-projection.db");
    copy_pair(&source, &source_copy);
    copy_pair(&activated, &activated_copy);
    // Full native activation must refuse before any worker binding. Not
    // merely config flags: relation/floor manifest refuses dormant data.
    let refused = fresh_state(config())
        .await
        .with_staged_native_projection(&activated_copy, CHAT, plan)
        .await
        .err()
        .expect("full artifact must be refused");
    let reason = format!("{refused:#}");
    assert!(
        reason.contains("native runtime projection refusal")
            && reason.contains("telegram_url_shadow_refresh_jobs")
            && reason.contains("telegram_message_embeddings")
            && reason.contains("moderation_decision_jobs")
            && reason.contains("ask_runs")
            && reason.contains("telegram_reports")
    );
    if plan.gemma_generation_floor.is_some() {
        assert!(
            reason.contains("ask_gateway_delivery"),
            "corrective dormant Ask intent not refused"
        );
    }
    {
        let a = database(&source_copy).await;
        let b = database(&activated_copy).await;
        let ac = a.connect().unwrap();
        let bc = b.connect().unwrap();
        let mut total = 0;
        for (name, n) in expected_rows(&fixture) {
            let src = row_bag(&ac, &name).await;
            let full = row_bag(&bc, &name).await;
            assert_eq!(src, full, "activation changed typed data in {name}");
            assert_eq!(src.values().sum::<usize>(), n);
            total += n;
        }
        assert_eq!(total, expected_total);
        let selected = plan.tables();
        let expected = expected_rows(&fixture);
        let expected_count = selected.iter().map(|name| expected[*name]).sum::<usize>();
        assert_eq!(
            create_projection(&bc, &projected, plan, &fixture).await,
            expected_count
        );
        assert!(expected_count < expected_total);
        if plan.gemma_generation_floor.is_some() {
            assert_eq!(count(&bc,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND message_id=203 AND status='retry_wait' AND claim_generation=7",(CHAT,)).await,1);
            assert_eq!(count(&bc,"SELECT count(*) FROM telegram_gemma2_claim_clock WHERE singleton=1 AND generation=11",()).await,1);
            // v2 refuses old layout and cannot silently omit the clock.
            let wrong = NativeProjectionPlan {
                gemma_generation_floor: None,
                ..plan
            };
            let check = database(&projected).await;
            assert!(
                wrong
                    .validate_relations(&check.connect().unwrap())
                    .await
                    .is_err()
            );
            let wrong_voice = NativeProjectionPlan {
                voice_epoch: match plan.voice_epoch {
                    NativeVoiceProjectionEpoch::PreviewV2 => NativeVoiceProjectionEpoch::DocumentV3,
                    NativeVoiceProjectionEpoch::DocumentV3 => NativeVoiceProjectionEpoch::PreviewV2,
                },
                ..plan
            };
            assert!(
                wrong_voice
                    .validate_relations(&check.connect().unwrap())
                    .await
                    .is_err()
            );
            drop(check);
        }
        #[cfg(feature = "search-turso")]
        if revision_probe {
            // Derive origin from the actual checked source copies, never
            // write full-import metadata into the selected file. Existing
            // create_projection validated exact typed rows/DDL/floors/FKs.
            async fn origin(c: &Connection, key: &str) -> String {
                let mut rows = c
                    .query(
                        "SELECT value FROM _turso_migration_meta WHERE key=?",
                        (key,),
                    )
                    .await
                    .unwrap();
                let value = rows
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap();
                assert!(rows.next().await.unwrap().is_none());
                value
            }
            let snapshot = origin(&ac, "snapshot_id").await;
            let capture: i64 = origin(&ac, "last_change_seq").await.parse().unwrap();
            assert_eq!(snapshot, origin(&bc, "snapshot_id").await);
            assert_eq!(
                capture,
                origin(&bc, "last_change_seq").await.parse::<i64>().unwrap()
            );
            let approved =
                approved_origin.expect("independently approved corrective origin required");
            assert_eq!(snapshot, approved.snapshot);
            assert_eq!(
                capture, 0,
                "direct-final corrective fixture has zero capture"
            );

            let native = database(&projected).await;
            let proof = AuditedProjectionProof {
                native,
                plan,
                origin_snapshot: snapshot,
                capture_seq: capture,
                scope: CHAT,
                receipt_sha256: approved.receipt_sha,
            };
            proof.validate_initial().await.unwrap();
            let composed = plan.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3 && mcp_probe;
            if reaction_composed {
                assert!(durable_probe && composed && activity_composed);
                revision_writer::reaction_durable_lifecycle(proof, dir.path(), &projected)
                    .await
                    .unwrap();
            } else if durable_probe && composed {
                revision_writer::composed_durable_restart(
                    proof,
                    dir.path(),
                    &projected,
                    b.clone(),
                    activity_composed,
                )
                .await
                .unwrap();
            } else if durable_probe {
                revision_writer::durable_restart(proof, dir.path(), &projected, b.clone())
                    .await
                    .unwrap();
            } else {
                revision_writer::run(proof, dir.path(), mcp_probe, composed)
                    .await
                    .unwrap();
            }
            assert_eq!(
                before,
                [
                    hash(&source),
                    hash(&wal(&source)),
                    hash(&activated),
                    hash(&wal(&activated))
                ]
            );
            return;
        }
    }
    assert!(
        !revision_probe && !mcp_probe && !durable_probe && !activity_composed,
        "revision/MCP probe requires search-turso"
    );
    // Even the exact selected projection cannot enable unsupported
    // configured effects by claiming an unrelated checked storage domain.
    for domain in 0..4 {
        let mut c = config();
        match domain {
            0 => c.community.moderation.enabled = true,
            1 => c.community.chats.get_mut("main").unwrap().reports = true,
            2 => c.community.chats.get_mut("main").unwrap().ask = true,
            _ => c.community.chats.get_mut("main").unwrap().stats = true,
        }
        assert!(
            fresh_state(c)
                .await
                .with_staged_native_projection(&projected, CHAT, plan)
                .await
                .is_err()
        );
    }
    // Clock precedes all imported pending voice rows; do not drain them
    // or invoke providers. Direct actual worker HTTP parity was qualified
    // separately; composition proves the exact selected dispatcher seam.
    let clock = || DateTime::<Utc>::from_timestamp(1767225540, 0).unwrap();
    let state = fresh_state(config())
        .await
        .with_staged_native_projection_with_clock(&projected, CHAT, plan, clock)
        .await
        .unwrap();
    assert!(
        crate::app::require_postgres_worker_registration(&state).is_err(),
        "native projection must not accidentally register PostgreSQL startup workers"
    );
    let audio = json!({"update_id":990010,"message":{"message_id":990010,"date":1767225540,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":990001,"is_bot":false,"first_name":"synthetic"},"audio":{"file_id":"fixture-audio","file_unique_id":"fixture-audio-unique","duration":1,"mime_type":"audio/wav","file_size":128,"file_name":"fixture.wav"}}});
    dispatch(&state, audio.clone()).await.unwrap();
    dispatch(&state, audio).await.unwrap();
    // Imported row 203 has pending QR and retry_wait Gemma2. The real edit
    // dispatcher revision must invalidate these existing jobs, even with
    // their providers/worker admission disabled.
    dispatch(&state,json!({"update_id":990011,"edited_message":{"message_id":203,"date":1767225602,"edit_date":1767225900,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"text":"fixture new revision"}})).await.unwrap();
    let db = state.native_archive_database().unwrap();
    let c = db.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND has_audio=1 AND id>?3",(CHAT,990010i64,plan.archive.message)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=?1 AND message_id=?2 AND status='pending' AND id>?3",(CHAT,990010i64,plan.voice_queue_floor.unwrap())).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=?1 AND update_id IN (990010,990011) AND status='done'",(BOT_ID,)).await,2);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_qr_scan_jobs WHERE chat_id=?1 AND message_id=203 AND status='failed' AND error_kind='message_media_superseded' AND lease_generation=1 AND lease_expires_at IS NULL",(CHAT,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=?1 AND message_id=203",(CHAT,)).await,0);
    if let Some(floor) = plan.gemma_generation_floor {
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_gemma2_claim_clock WHERE singleton=1 AND generation=?1",(floor,)).await,1);
        // Revision-only composition must not allocate a model claim or
        // start a provider. Stale revision rows are invalidated only.
    }
    // Retained source voice row IDs and imported terminal outcomes remain.
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM voice_transcription_jobs WHERE id BETWEEN 1 AND 7",
            ()
        )
        .await,
        7
    );
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE id=7 AND status='delivery_unknown' AND error_kind='legacy_preview_delivery_unknown'",()).await,1);
    drop(c);
    drop(db);
    let repo = state.staged_voice_repo().unwrap().unwrap();
    let poll = VoiceQueue::new(repo).poll().await.unwrap();
    assert_eq!(poll.recovered_deliveries, 0);
    let claim = poll.claim.unwrap();
    assert_eq!(claim.job().message_id, 990010);
    assert!(claim.job().id > plan.voice_queue_floor.unwrap());
    // No provider/Telegram call. This claim stays local to the disposable
    // projection; do not interpret a claim as delivery evidence.
    drop(claim);
    drop(state);
    assert_eq!(
        before,
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ]
    );
}

#[cfg(feature = "ask")]
mod topword_dispatch {
    use super::*;
    use crate::features::{
        lexical_profile::{PgLexicalObservation, PgLexicalProfile},
        stats::native_topword::{Admission, INTENT_DDL},
    };
    use axum::{
        Json as AxumJson, Router,
        body::Bytes,
        extract::{Path as AxumPath, State},
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::post,
    };
    use std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex,
            atomic::{AtomicI64, Ordering},
        },
    };
    #[derive(Clone, Copy)]
    enum Outcome {
        Confirmed,
        RejectedPayload,
        RetryAfter,
        Unknown,
        IdZero,
    }
    #[derive(Default)]
    struct Wire {
        requests: Vec<(String, Json)>,
        script: VecDeque<Outcome>,
        accepted: usize,
        member_script: VecDeque<Option<i64>>,
        member_queries: usize,
        scope: i64,
        ranked_members: VecDeque<(i64, Option<Json>)>,
        ranked_queries: Vec<i64>,
        member_retry_after: Option<i64>,
        member_delay_ms: u64,
        member_in_flight: usize,
        max_member_in_flight: usize,
        personal_report: bool,
        profile_fail: bool,
        profile_queries: Vec<(String, i64)>,
        // Enabled only by the prepared selected startup fixture; ordinary
        // command wires still reject unexpected polling/preflight requests.
        startup_updates: Option<Vec<Json>>,
        startup_methods: Vec<String>,
        startup_offsets: Vec<i64>,
        startup_final_acks: Vec<i64>,
    }
    struct Local {
        wire: Arc<Mutex<Wire>>,
        url: url::Url,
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
            Self::start_for(CHAT).await
        }
        async fn start_for(scope: i64) -> Self {
            let wire = Arc::new(Mutex::new(Wire {
                scope,
                ..Default::default()
            }));
            let router = Router::new()
                .route("/{token}/{method}", post(send))
                .with_state(wire.clone());
            let (router, request_probe) =
                crate::telegram::test_wire::MockRequestProbe::instrument(router);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", listener.local_addr().unwrap())
                .parse()
                .unwrap();
            let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            Self {
                wire,
                url,
                task,
                request_probe,
            }
        }
        fn bot(&self) -> (teloxide::adaptors::DefaultParseMode<Bot>, Me) {
            let (_, me) = bot_and_me();
            let client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            (
                Bot::with_client("123456:TOPWORD_FIXTURE", client)
                    .set_api_url(self.url.clone())
                    .parse_mode(ParseMode::Html),
                me,
            )
        }
        fn script(&self, outcome: Outcome) {
            self.wire.lock().unwrap().script.push_back(outcome);
        }
        fn count(&self) -> (usize, usize) {
            let w = self.wire.lock().unwrap();
            (w.requests.len(), w.accepted)
        }
    }
    // Strict fixture decoder for the actual topword Rich renderer subset;
    // typed headings/paragraphs/links derive from submitted HTML, not a
    // fabricated plain response or a general Telegram markup parser.
    fn rich_topword_blocks(html: &str) -> Json {
        let (heading, tail) = html
            .strip_prefix("<h1>")
            .unwrap()
            .split_once("</h1>")
            .unwrap();
        let body = tail
            .strip_prefix("<p>")
            .unwrap()
            .strip_suffix("</p>")
            .unwrap();
        let mut elements = Vec::new();
        for (index, line) in body.split("<br>").enumerate() {
            if index != 0 {
                elements.push(json!("\n"));
            }
            if let Some(after) = line.strip_prefix("<a href=\"") {
                let (url, after) = after.split_once("\">").unwrap();
                let (label, suffix) = after.split_once("</a>").unwrap();
                assert!(!suffix.contains('<'));
                elements.push(json!({"type":"url","url":url,"text":crate::telegram::service_messages::html_to_plain_text(label)}));
                elements.push(json!(suffix));
            } else {
                assert!(!line.contains('<'));
                elements.push(json!(
                    crate::telegram::service_messages::html_to_plain_text(line)
                ));
            }
        }
        json!({"blocks":[{"type":"heading","size":1,"text":crate::telegram::service_messages::html_to_plain_text(heading)}, {"type":"paragraph","text":elements}]})
    }
    // Exact fixture subset of the existing ranked_users Rich table/details
    // renderer. No generic HTML-to-Rich production parser; unsupported tags
    // or an unexpected renderer shape fail the local fixture immediately.
    fn ranking_cell(text: &str) -> Json {
        if let Some(after) = text.strip_prefix("<a href=\"") {
            let (url, label) = after.split_once("\">").unwrap();
            let label = label.strip_suffix("</a>").unwrap();
            assert!(!label.contains('<'));
            json!({"type":"url","url":url,"text":crate::telegram::service_messages::html_to_plain_text(label)})
        } else if let Some(body) = text.strip_prefix("<strong>") {
            let body = body.strip_suffix("</strong>").unwrap();
            assert!(!body.contains('<'));
            json!({"type":"bold","text":crate::telegram::service_messages::html_to_plain_text(body)})
        } else {
            assert!(!text.contains('<'));
            json!(crate::telegram::service_messages::html_to_plain_text(text))
        }
    }
    fn ranking_table(input: &str, width: usize) -> (Json, &str) {
        let (body, tail) = input
            .strip_prefix("<table bordered striped>")
            .unwrap()
            .split_once("</table>")
            .unwrap();
        let mut body = body;
        let mut cells = Vec::new();
        while !body.is_empty() {
            let (mut row, rest) = body
                .strip_prefix("<tr>")
                .unwrap()
                .split_once("</tr>")
                .unwrap();
            let mut out = Vec::new();
            while !row.is_empty() {
                let header = row.starts_with("<th>");
                let (open, close) = if header {
                    ("<th>", "</th>")
                } else {
                    ("<td>", "</td>")
                };
                let (text, rest) = row.strip_prefix(open).unwrap().split_once(close).unwrap();
                assert_eq!(header, cells.is_empty());
                out.push(json!({"text":ranking_cell(text),"is_header":header,"align":"left","valign":"top"}));
                row = rest;
            }
            assert_eq!(out.len(), width, "existing ranking renderer column width");
            cells.push(out);
            body = rest;
        }
        assert!(cells.len() > 1);
        (
            json!({"type":"table","cells":cells,"is_bordered":true,"is_striped":true}),
            tail,
        )
    }
    fn rich_period_blocks(html: &str) -> Json {
        let (title, tail) = html
            .strip_prefix("<h1>")
            .unwrap()
            .split_once("</h1>")
            .unwrap();
        let (period, tail) = tail
            .strip_prefix("<p>")
            .unwrap()
            .split_once("</p>")
            .unwrap();
        let mut blocks = vec![
            json!({"type":"heading","size":1,"text":ranking_cell(title)}),
            json!({"type":"paragraph","text":ranking_cell(period)}),
        ];
        if tail.starts_with("<p>") {
            // Empty report path has a separate no-data paragraph.
            blocks.push(json!({"type":"paragraph","text":ranking_cell(tail.strip_prefix("<p>").unwrap().strip_suffix("</p>").unwrap())}));
        } else {
            let (table, tail) = ranking_table(tail, 4);
            let (summary, tail) = tail
                .strip_prefix("<details><summary>")
                .unwrap()
                .split_once("</summary>")
                .unwrap();
            let detail_width = if title
                == crate::features::stats::strings::StatsStrings::russian().top_reactions_short
            {
                3
            } else {
                4
            };
            let (detail, tail) = ranking_table(tail, detail_width);
            assert_eq!(tail, "</details>");
            assert_eq!(
                table["cells"].as_array().unwrap().len(),
                detail["cells"].as_array().unwrap().len()
            );
            blocks.push(table);
            blocks.push(json!({"type":"details","summary":ranking_cell(summary),"blocks":[detail],"is_open":false}));
        }
        json!({"blocks":blocks})
    }
    // Existing chat stats emits mixed inline nodes inside two-column
    // summary/detail tables. Strict local fixture subset only; preserve
    // text boundaries, typed date-time, links and bold instead of flattening.
    fn inline_plain(text: &str) -> String {
        assert!(!text.contains('<'));
        let marked = format!("x{text}x");
        let plain = crate::telegram::service_messages::html_to_plain_text(&marked);
        plain
            .strip_prefix('x')
            .unwrap()
            .strip_suffix('x')
            .unwrap()
            .to_owned()
    }
    fn chat_inline(mut input: &str) -> Json {
        let mut nodes = Vec::new();
        while !input.is_empty() {
            if let Some(after) = input.strip_prefix("<strong>") {
                let (text, tail) = after.split_once("</strong>").unwrap();
                nodes.push(json!({"type":"bold","text":inline_plain(text)}));
                input = tail;
            } else if let Some(after) = input.strip_prefix("<a href=\"") {
                let (url, after) = after.split_once("\">").unwrap();
                let (label, tail) = after.split_once("</a>").unwrap();
                nodes
                    .push(json!({"type":"url","url":inline_plain(url),"text":inline_plain(label)}));
                input = tail;
            } else if let Some(after) = input.strip_prefix("<tg-time unix=\"") {
                let (unix, after) = after.split_once("\" format=\"").unwrap();
                let (format, after) = after.split_once("\">").unwrap();
                let (text, tail) = after.split_once("</tg-time>").unwrap();
                nodes.push(json!({"type":"date_time","unix_time":unix.parse::<i64>().unwrap(),"date_time_format":format,"text":inline_plain(text)}));
                input = tail;
            } else {
                let pos = input.find('<').unwrap_or(input.len());
                assert!(pos > 0, "unsupported stats Rich fixture inline shape");
                nodes.push(json!(inline_plain(&input[..pos])));
                input = &input[pos..];
            }
        }
        if nodes.len() == 1 {
            nodes.pop().unwrap()
        } else {
            json!(nodes)
        }
    }
    fn chat_table(input: &str) -> (Json, &str) {
        let (mut body, tail) = input
            .strip_prefix("<table bordered striped>")
            .unwrap()
            .split_once("</table>")
            .unwrap();
        let mut rows = Vec::new();
        while !body.is_empty() {
            let (mut row, rest) = body
                .strip_prefix("<tr>")
                .unwrap()
                .split_once("</tr>")
                .unwrap();
            let mut cells = Vec::new();
            while !row.is_empty() {
                let (text, remain) = row
                    .strip_prefix("<td>")
                    .unwrap()
                    .split_once("</td>")
                    .unwrap();
                cells.push(json!({"text":chat_inline(text),"is_header":false,"align":"left","valign":"top"}));
                row = remain;
            }
            assert_eq!(cells.len(), 2, "chat stats no-header tables have two cells");
            rows.push(cells);
            body = rest;
        }
        assert!(!rows.is_empty());
        (
            json!({"type":"table","cells":rows,"is_bordered":true,"is_striped":true}),
            tail,
        )
    }
    fn open_summary(input: &str) -> (Json, &str) {
        let (summary, tail) = input
            .strip_prefix("<details open><summary>")
            .unwrap()
            .split_once("</summary>")
            .unwrap();
        (chat_inline(summary), tail)
    }
    fn rich_chat_blocks(html: &str) -> Json {
        let (title, tail) = html
            .strip_prefix("<h1>")
            .unwrap()
            .split_once("</h1>")
            .unwrap();
        let (summary, tail) = open_summary(tail);
        let (summary_table, tail) = chat_table(tail);
        let tail = tail.strip_prefix("</details>").unwrap();
        let (top_summary, mut tail) = open_summary(tail);
        let mut top = Vec::new();
        if tail.starts_with("<p>") {
            let (p, rest) = tail
                .strip_prefix("<p>")
                .unwrap()
                .split_once("</p>")
                .unwrap();
            top.push(json!({"type":"paragraph","text":chat_inline(p)}));
            tail = rest;
        } else {
            while tail.starts_with("<details open>") {
                let (name, rest) = open_summary(tail);
                let (table, rest) = chat_table(rest);
                tail = rest.strip_prefix("</details>").unwrap();
                assert_eq!(table["cells"].as_array().unwrap().len(), 4);
                top.push(json!({"type":"details","summary":name,"blocks":[table],"is_open":true}));
            }
        }
        assert_eq!(tail, "</details>");
        assert!(!top.is_empty());
        json!({"blocks":[{"type":"heading","size":1,"text":chat_inline(title)},{"type":"details","summary":summary,"blocks":[summary_table],"is_open":true},{"type":"details","summary":top_summary,"blocks":top,"is_open":true}]})
    }
    /// Independent strict wire decoder for personal profile/activity/extra
    /// sections. In particular summary is inline text, never a table.
    fn rich_personal_blocks(html: &str) -> Json {
        let (title, tail) = html
            .strip_prefix("<h1>")
            .unwrap()
            .split_once("</h1>")
            .unwrap();
        let (summary, tail) = open_summary(tail);
        let (profile, tail) = chat_table(tail);
        let mut tail = tail.strip_prefix("</details>").unwrap();
        let mut blocks = vec![
            json!({"type":"heading","size":1,"text":chat_inline(title)}),
            json!({"type":"details","summary":summary,"blocks":[profile],"is_open":true}),
        ];
        if let Some(after) = tail.strip_prefix("<section><h3>") {
            let (heading, after) = after.split_once("</h3>").unwrap();
            let (bio, after) = after
                .strip_prefix("<p>")
                .unwrap()
                .split_once("</p></section>")
                .unwrap();
            blocks.push(json!({"type":"heading","size":3,"text":chat_inline(heading)}));
            blocks.push(json!({"type":"paragraph","text":chat_inline(bio)}));
            tail = after;
        }
        let (summary, tail) = open_summary(tail);
        let (activity, tail) = chat_table(tail);
        blocks.push(json!({"type":"details","summary":summary,"blocks":[activity],"is_open":true}));
        let (summary, tail) = tail
            .strip_prefix("</details><details><summary>")
            .unwrap()
            .split_once("</summary>")
            .unwrap();
        let (extra, tail) = chat_table(tail);
        assert_eq!(tail, "</details>");
        blocks.push(json!({"type":"details","summary":chat_inline(summary),"blocks":[extra],"is_open":false}));
        json!({"blocks":blocks})
    }
    async fn send(
        AxumPath((_token, method)): AxumPath<(String, String)>,
        State(wire): State<Arc<Mutex<Wire>>>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        let method = method.to_ascii_lowercase();
        let body = crate::telegram::test_wire::wire_body(&headers, &bytes);
        let scope = wire.lock().unwrap().scope;
        if matches!(method.as_str(), "getwebhookinfo" | "getme" | "getupdates") {
            let (response, empty_poll) = {
                let mut w = wire.lock().unwrap();
                assert!(
                    w.startup_updates.is_some(),
                    "unexpected startup polling request"
                );
                if w.startup_methods.len() < 128 {
                    w.startup_methods.push(method.clone());
                }
                match method.as_str() {
                    "getwebhookinfo" => (
                        json!({"url":"","has_custom_certificate":false,"pending_update_count":0}),
                        false,
                    ),
                    "getme" => (serde_json::to_value(bot_and_me().1).unwrap(), false),
                    _ => {
                        let offset = body["offset"].as_i64().unwrap_or(0);
                        if body["timeout"].as_i64() == Some(0) && body["limit"].as_i64() == Some(1)
                        {
                            w.startup_final_acks.push(offset);
                        }
                        if w.startup_offsets.last() != Some(&offset) {
                            w.startup_offsets.push(offset);
                        }
                        let limit = usize::try_from(body["limit"].as_u64().unwrap_or(100))
                            .expect("synthetic polling limit");
                        let updates = crate::telegram::test_wire::retaining_poll_batch(
                            w.startup_updates.as_mut().unwrap(),
                            offset,
                            limit,
                        );
                        let empty = updates.is_empty();
                        (json!(updates), empty)
                    }
                }
            };
            if empty_poll {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            return AxumJson(json!({"ok":true,"result":response})).into_response();
        }
        if method == "getchatmember" {
            assert_eq!(body["chat_id"].as_i64(), Some(scope));
            let user = body["user_id"].as_i64().unwrap();
            let (result, delay, retry_after) = {
                let mut w = wire.lock().unwrap();
                w.ranked_queries.push(user);
                let index = w
                    .ranked_members
                    .iter()
                    .position(|(id, _)| *id == user)
                    .expect("unexpected ranked member refresh");
                let (_, result) = w.ranked_members.remove(index).unwrap();
                w.member_in_flight += 1;
                w.max_member_in_flight = w.max_member_in_flight.max(w.member_in_flight);
                let retry_after = w.member_retry_after == Some(user);
                if retry_after {
                    w.member_retry_after = None;
                }
                (result, w.member_delay_ms, retry_after)
            };
            if delay > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
            wire.lock().unwrap().member_in_flight -= 1;
            if retry_after {
                return (StatusCode::TOO_MANY_REQUESTS, AxumJson(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response();
            }
            return match result{Some(member)=>AxumJson(json!({"ok":true,"result":member})).into_response(),None=>(StatusCode::BAD_REQUEST,AxumJson(json!({"ok":false,"error_code":400,"description":"Bad Request: user not found"}))).into_response()};
        }
        if matches!(method.as_str(), "getchat" | "getuserprofilephotos") {
            let user = if method == "getchat" {
                body["chat_id"].as_i64().unwrap()
            } else {
                body["user_id"].as_i64().unwrap()
            };
            let mut w = wire.lock().unwrap();
            assert!(w.personal_report, "unexpected personal profile observation");
            w.profile_queries.push((method.clone(), user));
            if w.profile_fail {
                return (StatusCode::BAD_REQUEST,AxumJson(json!({"ok":false,"error_code":400,"description":"Bad Request: user not found"}))).into_response();
            }
            let result = if method == "getchat" {
                json!({"id":user,"type":"private","first_name":format!("Profile {user}"),"username":format!("profile_{user}"),"bio":format!("synthetic bio for {user}"),"accepted_gift_types":{"unlimited_gifts":true,"limited_gifts":true,"unique_gifts":true,"premium_subscription":true},"max_reaction_count":0})
            } else {
                assert_eq!(body["limit"].as_i64(), Some(1));
                json!({"total_count":0,"photos":[]})
            };
            return AxumJson(json!({"ok":true,"result":result})).into_response();
        }
        if method == "getchatmembercount" {
            assert_eq!(body["chat_id"].as_i64(), Some(scope));
            let mut w = wire.lock().unwrap();
            w.member_queries += 1;
            return match w.member_script.pop_front().expect("unexpected member count request") {Some(count)=>AxumJson(json!({"ok":true,"result":count})).into_response(),None=>(StatusCode::BAD_REQUEST,AxumJson(json!({"ok":false,"error_code":400,"description":"Bad Request: chat not found"}))).into_response()};
        }
        assert!(matches!(method.as_str(), "sendmessage" | "sendrichmessage"));
        assert_eq!(body["chat_id"].as_i64(), Some(scope));
        assert!(body.get("ephemeral_message_parameters").is_none());
        let mut w = wire.lock().unwrap();
        w.requests.push((method.clone(), body.clone()));
        let outcome = w.script.pop_front().expect("unexpected topword delivery");
        match outcome {
            Outcome::RejectedPayload => (StatusCode::BAD_REQUEST,AxumJson(json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}))).into_response(),
            Outcome::RetryAfter => (StatusCode::TOO_MANY_REQUESTS,AxumJson(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response(),
            case=> {
                w.accepted+=1;
                if matches!(case,Outcome::Unknown){return(StatusCode::OK,"{accepted-malformed").into_response();}
                let id=if matches!(case,Outcome::IdZero){0}else{995500+i64::try_from(w.accepted).unwrap()};
                let mut result=json!({"message_id":id,"date":1767225600,"chat":{"id":scope,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture"}});
                if method=="sendrichmessage" {
                    let html=body["rich_message"]["html"].as_str().unwrap();
                    result["rich_message"]=if w.personal_report && html.split_once("</h1>").is_some_and(|(_,tail)|tail.starts_with("<details open><summary>")){rich_personal_blocks(html)} else if html.split_once("</h1>").is_some_and(|(_,tail)|tail.starts_with("<details open><summary>")){rich_chat_blocks(html)} else if html.contains("<table bordered striped>") || html.matches("<p>").count()>1 {rich_period_blocks(html)} else {rich_topword_blocks(html)};
                } else {
                    let html=body["text"].as_str().unwrap();
                    let text=crate::telegram::service_messages::html_to_plain_text(html);
                    let mut entities=Vec::new();
                    let mut remainder=html;
                    let mut offset_floor=0;
                    while let Some((_,tail))=remainder.split_once("<a href=\"") {
                        let (url,tail)=tail.split_once("\">").unwrap();
                        let (label,rest)=tail.split_once("</a>").unwrap();
                        let label=crate::telegram::service_messages::html_to_plain_text(label);
                        let start=offset_floor+text[offset_floor..].find(&label).expect("renderer link label appears in plain result");
                        entities.push(json!({"type":"text_link","offset":text[..start].encode_utf16().count(),"length":label.encode_utf16().count(),"url":url}));
                        offset_floor=start+label.len(); remainder=rest;
                    }
                    let mut remainder=html;let mut time_floor=0;
                    while let Some((_,tail))=remainder.split_once("<tg-time unix=\"") {
                        let (unix,tail)=tail.split_once("\" format=\"").unwrap();let (format,tail)=tail.split_once("\">").unwrap();let (label,rest)=tail.split_once("</tg-time>").unwrap();let label=crate::telegram::service_messages::html_to_plain_text(label);let start=time_floor+text[time_floor..].find(&label).expect("renderer time label in plain response");
                        entities.push(json!({"type":"date_time","offset":text[..start].encode_utf16().count(),"length":label.encode_utf16().count(),"unix_time":unix.parse::<i64>().unwrap(),"date_time_format":format}));time_floor=start+label.len();remainder=rest;
                    }
                    entities.sort_by_key(|e|e["offset"].as_u64().unwrap());
                    result["text"]=json!(text);result["entities"]=json!(entities);
                }
                AxumJson(json!({"ok":true,"result":result})).into_response()
            }
        }
    }
    fn stats_config() -> crate::config::Config {
        let mut c = config();
        let chat = c.community.chats.get_mut("main").unwrap();
        chat.stats = true;
        chat.ephemeral_command_replies = false;
        c
    }
    fn message(id: i64, user: i64, text: &str) -> Json {
        json!({"update_id":id,"message":{"message_id":id,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":user,"is_bot":false,"first_name":format!("Fixture {user}"),"username":format!("fixture_user_{user}")},"text":text}})
    }
    fn command(id: i64, text: &str) -> Json {
        message(id, 995001, text)
    }
    async fn dispatch_to(state: &AppState, local: &Local, payload: Json) -> ResponseResult<()> {
        let (bot, me) = local.bot();
        let update = serde_json::from_value::<teloxide::types::Update>(payload).unwrap();
        let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
        match crate::app::production_update_router()
            .dispatch(dptree::deps![state.clone(), update, bot, me, queue])
            .await
        {
            ControlFlow::Break(v) => v,
            ControlFlow::Continue(_) => panic!("actual router did not handle fixture"),
        }
    }
    fn profile() -> PgLexicalObservation<'static> {
        PgLexicalObservation {
            server_version_num: 160014,
            server_encoding: "UTF8",
            provider: "c",
            collate: "en_US.utf8",
            ctype: "en_US.utf8",
            collation_version: Some("2.36"),
            actual_collation_version: Some("2.36"),
            libc: "glibc 2.36-9+deb12u13",
            fingerprint: PgLexicalProfile::fingerprint(),
        }
    }
    async fn selected(path: &Path, plan: NativeProjectionPlan, clock: Arc<AtomicI64>) -> AppState {
        let mut state = fresh_state(stats_config())
            .await
            .with_staged_native_topword_at(path, CHAT, plan, profile(), move || {
                DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap();
        state.command_usernames = Arc::from(["fixture_bot".into()]);
        assert!(
            state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed())
        );
        state
    }
    async fn intent(state: &AppState, id: i64) -> (String, i64, Option<i64>, String) {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT i.state,i.attempts,i.telegram_message_id,u.status FROM native_topword_reply_intents i JOIN telegram_update_inbox u USING(bot_id,update_id) WHERE i.bot_id=?1 AND i.update_id=?2",(BOT_ID,id)).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (
            row.get(0).unwrap(),
            row.get(1).unwrap(),
            row.get(2).unwrap(),
            row.get(3).unwrap(),
        )
    }
    async fn pg_state() -> AppState {
        let raw = std::env::var("TEST_DATABASE_URL").expect("fresh network-none PG16 fixture");
        let parsed = url::Url::parse(&raw).unwrap();
        assert_eq!(parsed.host_str(), Some("localhost"));
        assert_eq!(parsed.path(), "/poll_contract");
        assert!(
            parsed
                .query_pairs()
                .any(|(k, v)| k == "host" && v.starts_with("/srv/cache/tmp/"))
        );
        let pool = sqlx::PgPool::connect(&raw).await.unwrap();
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.telegram_messages') IS NULL")
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW server_version_num")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "160014"
        );
        let locale:(String,String,String,Option<String>,String)=sqlx::query_as("SELECT datcollate,datctype,datlocprovider::text,datcollversion,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()").fetch_one(&pool).await.unwrap();
        assert_eq!(
            locale,
            (
                "en_US.utf8".into(),
                "en_US.utf8".into(),
                "c".into(),
                Some("2.36".into()),
                "2.36".into()
            )
        );
        crate::db::migrate(&pool).await.unwrap();
        let mut state = AppState::new(pool, stats_config());
        state.archive_bot_id = Some(BOT_ID);
        state.command_usernames = Arc::from(["fixture_bot".into()]);
        state
    }
    async fn compare_rich_archived(native: &AppState, pg: &AppState, chat: i64, id: i64) -> Json {
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let pg_row:Json=sqlx::query_scalar("SELECT jsonb_build_array(user_id,text,raw_json,has_links::int) FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(chat).bind(i32::try_from(id).unwrap()).fetch_one(pg.require_postgres_pool().unwrap()).await.unwrap();
        let row = {
            let mut rs=c.query("SELECT user_id,text,raw_json,has_links FROM telegram_messages WHERE chat_id=? AND message_id=?2",(chat,id)).await.unwrap();
            rs.next().await.unwrap().unwrap()
        };
        let actual = json!([
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            serde_json::from_str::<Json>(&row.get::<String>(2).unwrap()).unwrap(),
            row.get::<i64>(3).unwrap()
        ]);
        assert_eq!(actual, pg_row);
        assert!(actual[2].pointer("/rich_message/blocks/0").is_some());
        assert!(actual[2].get("text").is_none());
        assert_eq!(actual[3], 1);
        let pg_urls:Json=sqlx::query_scalar("SELECT jsonb_agg(jsonb_build_array(parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int) ORDER BY source,item_index) FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=$2").bind(chat).bind(i32::try_from(id).unwrap()).fetch_one(pg.require_postgres_pool().unwrap()).await.unwrap();
        let mut rs=c.query("SELECT parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive FROM telegram_message_url_evidence WHERE chat_id=? AND message_id=?2 ORDER BY source,item_index",(chat,id)).await.unwrap();
        let mut actual_urls = Vec::new();
        while let Some(r) = rs.next().await.unwrap() {
            actual_urls.push(json!([
                r.get::<i64>(0).unwrap(),
                r.get::<i64>(1).unwrap(),
                r.get::<String>(2).unwrap(),
                r.get::<String>(3).unwrap(),
                r.get::<String>(4).unwrap(),
                r.get::<Option<String>>(5).unwrap(),
                r.get::<String>(6).unwrap(),
                r.get::<i64>(7).unwrap()
            ]));
        }
        assert!(!actual_urls.is_empty() && actual_urls.iter().any(|r| r[3] == "rich_message"));
        assert_eq!(json!(actual_urls), pg_urls);
        drop(rs);
        drop(c);
        drop(db);
        actual[2].clone()
    }
    // Incoming archive rows intentionally use arrival time, not Telegram
    // Message.date, in both PG and Turso. For this synthetic *historical*
    // corpus only, set explicit stored dates after real dispatcher ingress.
    // No original migration file is modified; the current stage is the
    // disposable projection and PG is fresh.
    async fn historical_arrival(native: &AppState, pg: &AppState, chat: i64, id: i64, at: i64) {
        let instant = DateTime::<Utc>::from_timestamp(at, 0).unwrap();
        let value = crate::db::turso_time::canonical_timestamp(instant);
        assert_eq!(
            sqlx::query(
                "UPDATE telegram_messages SET created_at=$3 WHERE chat_id=$1 AND message_id=$2"
            )
            .bind(chat)
            .bind(i32::try_from(id).unwrap())
            .bind(instant)
            .execute(pg.require_postgres_pool().unwrap())
            .await
            .unwrap()
            .rows_affected(),
            1
        );
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        assert_eq!(
            c.execute(
                "UPDATE telegram_messages SET created_at=?3 WHERE chat_id=?1 AND message_id=?2",
                (chat, id, value)
            )
            .await
            .unwrap(),
            1
        );
        let mut rows = c
            .query(
                "SELECT created_at FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
                (chat, id),
            )
            .await
            .unwrap();
        assert_eq!(
            crate::db::turso_time::parse_canonical_timestamp(
                &rows
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap()
            ),
            Some(instant)
        );
        let pg_time: DateTime<Utc> = sqlx::query_scalar(
            "SELECT created_at FROM telegram_messages WHERE chat_id=$1 AND message_id=$2",
        )
        .bind(chat)
        .bind(i32::try_from(id).unwrap())
        .fetch_one(pg.require_postgres_pool().unwrap())
        .await
        .unwrap();
        assert_eq!(pg_time, instant);
    }
    async fn prepared_without_send(state: &AppState, payload: Json, sending: bool) {
        let update = serde_json::from_value::<teloxide::types::Update>(payload).unwrap();
        let teloxide::types::UpdateKind::Message(msg) = &update.kind else {
            panic!()
        };
        let cmd = crate::telegram::router::parse_bot_command_with_usernames(msg, ["fixture_bot"])
            .unwrap();
        let stage = state.native_topword.as_ref().unwrap();
        let key = stage.key(state, msg, &cmd, i64::from(update.id.0)).unwrap();
        state
            .inbox
            .record_update(
                BOT_ID,
                i64::from(update.id.0),
                "message",
                serde_json::to_value(&update).unwrap(),
            )
            .await
            .unwrap();
        state
            .archive_ingress
            .ingest_message(msg, &state.config, Some(i64::from(update.id.0)))
            .await
            .unwrap();
        assert_eq!(stage.prepare(&key).await.unwrap(), Admission::Ready);
        if sending {
            assert_eq!(stage.begin_sending(&key).await.unwrap(), 1);
        }
    }
    const RANK_CHAT: i64 = -100424299;
    fn alltime_config() -> crate::config::Config {
        let mut cfg = stats_config();
        cfg.discussion_chat_id = RANK_CHAT;
        let c = cfg.community.chats.get_mut("main").unwrap();
        c.id = RANK_CHAT;
        c.voice = false;
        cfg.voice.enabled = false;
        cfg.voice.auto_transcribe = false;
        cfg.community.voice.enabled = false;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        cfg
    }
    async fn alltime_selected(
        path: &Path,
        plan: NativeProjectionPlan,
        clock: Arc<AtomicI64>,
    ) -> AppState {
        let mut state = fresh_state(alltime_config())
            .await
            .with_staged_native_topword_at(path, RANK_CHAT, plan, profile(), move || {
                DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap();
        state.command_usernames = Arc::from(["fixture_bot".into()]);
        assert!(
            state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed())
        );
        state
    }
    fn rank_message(id: i64, user: i64, text: &str) -> Json {
        let mut p = message(id, user, text);
        p["message"]["chat"]["id"] = json!(RANK_CHAT);
        p
    }
    fn ranked_member(id: i64, status: &str) -> Json {
        json!({"status":status,"user":{"id":id,"is_bot":false,"first_name":format!("Refreshed {id}"),"username":format!("refreshed_{id}")}})
    }
    fn script_ranked(local: &Local) {
        let mut w = local.wire.lock().unwrap();
        w.ranked_members.extend([
            (998001, Some(ranked_member(998001, "member"))),
            (998002, None),
            (998003, Some(ranked_member(998003, "left"))),
        ]);
    }
    const PERSONAL_A: i64 = 999101;
    const PERSONAL_B: i64 = 999102;
    fn personal_config() -> crate::config::Config {
        let mut cfg = alltime_config();
        cfg.discussion_chat_id = CHAT;
        cfg.community.chats.get_mut("main").unwrap().id = CHAT;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        cfg.public_base_url = None;
        cfg
    }
    async fn personal_selected(
        path: &Path,
        activation: crate::db::personal_words::Activation,
        clock: Arc<AtomicI64>,
    ) -> AppState {
        let mut state = fresh_state(personal_config())
            .await
            .with_staged_native_personal_reports_at(path, CHAT, activation, move || {
                DateTime::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
            })
            .await
            .unwrap();
        state.command_usernames = Arc::from(["fixture_bot".into()]);
        assert!(
            state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed())
        );
        state
    }
    fn personal_command(id: i64, text: &str, reply: Option<i64>) -> Json {
        let mut input = message(id, PERSONAL_A, text);
        if let Some(peer) = reply {
            input["message"]["reply_to_message"] =
                message(999113, peer, "synthetic replied message")["message"].clone();
        }
        input
    }
    fn personal_refresh(local: &Local, user: i64, ok: bool) {
        let mut w = local.wire.lock().unwrap();
        w.profile_fail = !ok;
        w.ranked_members
            .push_back((user, ok.then(|| ranked_member(user, "member"))));
    }
    fn personal_io(local: &Local) -> (usize, usize, usize, usize) {
        let w = local.wire.lock().unwrap();
        (
            w.requests.len(),
            w.accepted,
            w.ranked_queries.len(),
            w.profile_queries.len(),
        )
    }
    fn assert_personal_refresh(local: &Local, previous: (usize, usize, usize, usize), user: i64) {
        let w = local.wire.lock().unwrap();
        assert_eq!(&w.ranked_queries[previous.2..], &[user]);
        let mut actual = w.profile_queries[previous.3..].to_vec();
        actual.sort();
        assert_eq!(
            actual,
            [
                ("getchat".into(), user),
                ("getuserprofilephotos".into(), user)
            ]
        );
    }
    #[test]
    #[ignore = "actual corrective v3 aggregate+user receipt projection, isolated PG16 data comparator and local personal profile/report wire"]
    fn actual_native_personal_user_stats_dispatcher_current_and_receipts() {
        run_on_stack(run_personal_reports);
    }
    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[test]
    #[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture + local voice and stats mocks"]
    fn actual_corrective21_composed_dispatcher_stats_voice_and_public_read() {
        run_on_stack(run_composed_dispatcher);
    }

    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    async fn run_composed_dispatcher() {
        run_composed_dispatcher_mode(false).await;
    }

    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[test]
    #[ignore = "requires independent corrective66 document v3 receipt + disposable PG16 lexical fixture + local voice and activity V4 stats/MCP mocks"]
    fn actual_corrective21_composed_activity_v4_dispatcher_stats_voice_and_public_read() {
        run_on_stack(run_composed_activity_dispatcher);
    }
    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    async fn run_composed_activity_dispatcher() {
        run_composed_dispatcher_mode(true).await;
    }

    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    async fn run_composed_dispatcher_mode(activity_days: bool) {
        use crate::features::chat_read_api::{catalog::PublicCatalog, types::ChatReadScope};
        use crate::features::search_turso::readiness::{self, ShadowPin};
        use crate::mcp::tools::native_public::NativePublicMcpServer;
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
        let projected = dir.path().join("combined-dispatcher.db");
        copy_pair(&activated, &copy);
        {
            let db = database(&copy).await;
            let c = db.connect().unwrap();
            // Receipt and copied activated bytes were independently pinned;
            // additionally check observed migration capture metadata.
            let mut rows = c.query("SELECT key,value FROM _turso_migration_meta WHERE key IN ('snapshot_id','last_change_seq') ORDER BY key",()).await.unwrap();
            let mut meta = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                meta.push((row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap()));
            }
            assert_eq!(
                meta,
                [
                    ("last_change_seq".into(), "0".into()),
                    ("snapshot_id".into(), origin.snapshot.clone())
                ]
            );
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
            instance_id: "combined-dispatcher".into(),
            scope_chat_id: CHAT,
            snapshot_id: origin.snapshot,
            capture_seq: 0,
            public_metadata: true,
            gemma2_model: None,
            pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
        };
        let out = dir.path().join("generations");
        std::fs::create_dir(&out).unwrap();
        let (publisher, gate) = if activity_days {
            readiness::activate_verified_composed_activity_projection(
                proof,
                pin.clone(),
                &out,
                &dir.path().join("ready.json"),
            )
            .await
            .unwrap()
        } else {
            readiness::activate_verified_composed_projection(
                proof,
                pin.clone(),
                &out,
                &dir.path().join("ready.json"),
            )
            .await
            .unwrap()
        };
        publisher.refresh().await.unwrap();
        let reader = publisher.open_revision_current().await.unwrap();
        let words = gate.personal_activation().unwrap();
        assert_eq!(words.supports_activity_days(), activity_days);
        // A valid manual baseline for each independent rejection. Auto,
        // shadow, private, embeddings, public listener/RAG and moderation
        // must never be silently masked to qualify this profile.
        for domain in 0..7 {
            let mut cfg = personal_config();
            cfg.voice.enabled = true;
            cfg.community.voice.enabled = true;
            cfg.voice.auto_transcribe = false;
            cfg.voice.asr_provider = "groq".into();
            cfg.voice.asr_model = "fixture-only".into();
            cfg.voice.send_full_file = true;
            cfg.community.chats.get_mut("main").unwrap().voice = true;
            cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
            match domain {
                0 => cfg.chat_retrieval_embeddings_enabled = true,
                1 => cfg.community.public_mcp.enabled = true,
                2 => cfg.rag_enabled = true,
                3 => cfg.community.moderation.enabled = true,
                4 => cfg.voice.auto_transcribe = true,
                5 => cfg.voice.asr_shadow_enabled = true,
                _ => cfg.community.voice.private_enabled = true,
            }
            let state = fresh_state(cfg).await;
            let result = if activity_days {
                state
                    .with_staged_native_composed_activity_reports_voice_at(&reader, CHAT, Utc::now)
                    .await
            } else {
                state
                    .with_staged_native_composed_reports_voice_at(&reader, CHAT, Utc::now)
                    .await
            };
            let error = result
                .err()
                .expect("unsupported combined configuration admitted");
            let expected = if domain == 4 {
                "combined voice stage is manual-only"
            } else {
                "native archive staging does not support configured runtime side effects"
            };
            assert!(
                format!("{error:#}").contains(expected),
                "domain {domain}: {error:#}"
            );
        }
        // A wrong explicit selector cannot activate the other exact program.
        let mut valid = personal_config();
        valid.voice.enabled = true;
        valid.community.voice.enabled = true;
        valid.voice.auto_transcribe = false;
        valid.voice.asr_provider = "groq".into();
        valid.voice.asr_model = "fixture-only".into();
        valid.voice.send_full_file = true;
        valid.community.chats.get_mut("main").unwrap().voice = true;
        valid.chat_registry = crate::community::ChatRegistry::new(&valid.community).unwrap();
        let state = fresh_state(valid).await;
        let wrong = if activity_days {
            state
                .with_staged_native_composed_reports_voice_at(&reader, CHAT, Utc::now)
                .await
        } else {
            state
                .with_staged_native_composed_activity_reports_voice_at(&reader, CHAT, Utc::now)
                .await
        };
        assert!(
            format!(
                "{:#}",
                wrong.err().expect("wrong program selector admitted")
            )
            .contains("owner/program")
        );
        let mut state = crate::features::voice::pipeline::exercise_composed_voice(
            personal_config(),
            &reader,
            CHAT,
            BOT_ID,
            activity_days,
        )
        .await;
        assert!(
            state
                .fixture_postgres_origin()
                .is_some_and(|pool| pool.is_closed())
        );
        assert!(
            state.config.voice.enabled
                && state.config.voice.send_full_file
                && !state.config.voice.auto_transcribe
                && !state.config.voice.asr_shadow_enabled
                && !state.config.community.voice.private_enabled
                && state.config.chat_allows(CHAT, |c| c.stats && c.voice)
        );
        for domain in 0..3 {
            let mut changed = state.clone();
            let config = Arc::make_mut(&mut changed.config);
            match domain {
                0 => config.voice.auto_transcribe = true,
                1 => config.voice.asr_shadow_enabled = true,
                _ => config.community.voice.private_enabled = true,
            }
            assert!(
                changed.staged_voice_repo().is_err(),
                "combined runtime voice config broadened"
            );
        }
        assert!(state.staged_voice_repo().unwrap().is_some());
        assert!(reader.qualified_writer_gate(CHAT).await.is_err());
        // Source advanced through real voice/archive writes. Live stats is
        // still permitted through the same gate without publishing a new
        // immutable search generation.
        gate.require_live_owner_snapshot(&native.connect().unwrap())
            .await
            .unwrap();
        state.command_usernames = Arc::from(["fixture_bot".into()]);
        let nw = Local::start_for(CHAT).await;
        {
            let mut w = nw.wire.lock().unwrap();
            w.personal_report = true;
            w.accepted = 700;
        }
        dispatch_to(
            &state,
            &nw,
            message(999110, PERSONAL_A, "combineddispatchersource alpha alpha"),
        )
        .await
        .unwrap();
        let chat = json!({"id":CHAT,"type":"supergroup","title":"fixture"});
        let user = json!({"id":PERSONAL_A,"is_bot":false,"first_name":"Fixture","username":"fixture_user_999101"});
        let peer = json!({"id":PERSONAL_B,"is_bot":false,"first_name":"Peer","username":"fixture_user_999102"});
        for payload in [
            json!({"update_id":996000,"message_reaction":{"chat":chat,"message_id":999110,"user":user,"date":1700000000,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]}}),
            json!({"update_id":996001,"message_reaction_count":{"chat":chat,"message_id":999110,"date":1700000000,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]}}),
            json!({"update_id":996002,"chat_member":{"chat":chat,"from":user,"date":1700000000,"old_chat_member":{"status":"left","user":peer},"new_chat_member":{"status":"member","user":peer}}}),
        ] {
            dispatch_to(&state, &nw, payload.clone()).await.unwrap();
            dispatch_to(&state, &nw, payload).await.unwrap();
        }
        let before = personal_io(&nw);
        let me = personal_command(999120, "/me -p", Some(PERSONAL_B));
        personal_refresh(&nw, PERSONAL_A, true);
        nw.script(Outcome::Confirmed);
        dispatch_to(&state, &nw, me.clone()).await.unwrap();
        assert_personal_refresh(&nw, before, PERSONAL_A);
        assert_eq!(
            intent(&state, 999120).await,
            ("confirmed".into(), 1, Some(996201), "done".into())
        );
        let before = personal_io(&nw);
        dispatch_to(&state, &nw, me).await.unwrap();
        assert_eq!(personal_io(&nw), before);
        let conn = native.connect().unwrap();
        assert_eq!(count(&conn,"SELECT count(*) FROM telegram_message_reactions WHERE chat_id=? AND message_id=999110",(CHAT,)).await,1);
        assert_eq!(count(&conn,"SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=? AND message_id=999110",(CHAT,)).await,2);
        assert_eq!(count(&conn,"SELECT count(*) FROM telegram_chat_member_events WHERE chat_id=? AND telegram_user_id=?",(CHAT,PERSONAL_B)).await,1);
        assert_eq!(count(&conn,"SELECT is_present FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",(CHAT,PERSONAL_B)).await,1);
        assert_eq!(count(&conn,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=? AND username='refreshed_999101'",(PERSONAL_A,)).await,1);
        words.validate(&conn).await.unwrap();
        gate.require_live_owner_snapshot(&conn).await.unwrap();
        super::personal_words::parity(&conn).await;
        if activity_days {
            let expected=count(&conn,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND user_id=?2 AND source_channel_id IS NULL",(CHAT,PERSONAL_A)).await;
            let mut reader = native.connect().unwrap();
            let read = reader
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
                .await
                .unwrap();
            let (activity, days) = words
                .activity_totals(&read, PERSONAL_A)
                .await
                .unwrap()
                .expect("same-owner V2 activity projection");
            assert_eq!(activity.messages, expected);
            assert!(days > 0);
            read.commit().await.unwrap();
        }
        drop(conn);
        publisher.refresh().await.unwrap();
        let scope = ChatReadScope::new(pin.instance_id, CHAT, None).unwrap();
        let path = dir.path().join("catalog.toml");
        let mut catalog: toml::Value =
            toml::from_str(include_str!("../../../config/mcp_db_manifest.toml")).unwrap();
        let section = catalog.get_mut("scope").unwrap().as_table_mut().unwrap();
        section.insert(
            "instance_id".into(),
            toml::Value::String(scope.instance_id().into()),
        );
        section.insert("discussion_chat_id".into(), toml::Value::Integer(CHAT));
        section.remove("source_channel_id");
        std::fs::write(&path, toml::to_string(&catalog).unwrap()).unwrap();
        let catalog = PublicCatalog::load(path.to_str().unwrap(), &scope).unwrap();
        let mcp = NativePublicMcpServer::new(
            scope,
            catalog,
            publisher.open_revision_current().await.unwrap(),
        )
        .await
        .unwrap();
        crate::mcp::tools::native_public::verify_composed_http_fixture(mcp, PERSONAL_A, async {
            dispatch_to(
                &state,
                &nw,
                message(999125, PERSONAL_A, "combineddispatchersource new message"),
            )
            .await
            .unwrap();
        })
        .await
        .unwrap();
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

    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[path = "composition_tests/cursed_local_dispatcher.rs"]
    mod cursed_local_dispatcher;
    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[path = "composition_tests/cursed_profile_owner.rs"]
    mod cursed_profile_owner;
    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[path = "composition_tests/reaction_dispatcher.rs"]
    mod reaction_dispatcher;
    #[cfg(all(
        feature = "search-turso",
        feature = "public-mcp",
        feature = "voice",
        feature = "ask"
    ))]
    #[path = "composition_tests/reverse_recovery_export.rs"]
    mod reverse_recovery_export;

    async fn run_personal_reports() {
        run_personal_reports_mode(false).await;
    }

    #[test]
    #[ignore = "actual corrective v3 activity V2 projection, PG16 data comparator and local personal profile/report wire"]
    fn actual_native_personal_activity_user_stats_dispatcher_current_and_receipts() {
        run_on_stack(run_personal_activity_reports);
    }
    async fn run_personal_activity_reports() {
        run_personal_reports_mode(true).await;
    }

    async fn run_personal_reports_mode(activity_days: bool) {
        use crate::features::stats::{
            repo,
            service::{self, UserMetrics},
            types::PersonalWordOrder,
        };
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
        let copied = dir.path().join("activated.db");
        let projected = dir.path().join("personal-report.db");
        copy_pair(&activated, &copied);
        {
            let db = database(&copied).await;
            let c = db.connect().unwrap();
            create_projection(&c, &projected, plan, &expected).await;
        }
        let lexical =
            crate::features::lexical_profile::PgLexicalProfile::verify(profile()).unwrap();
        let activation = if activity_days {
            crate::db::personal_words::Activation::new_user_reports_with_activity(
                plan,
                CHAT,
                lexical,
                &origin.receipt_sha,
            )
            .await
            .unwrap()
        } else {
            crate::db::personal_words::Activation::new_user_reports(
                plan,
                CHAT,
                lexical,
                &origin.receipt_sha,
            )
            .await
            .unwrap()
        };
        {
            let db = database(&projected).await;
            let mut c = db.connect().unwrap();
            activation.install(&mut c).await.unwrap();
        }
        let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
        let mut native = personal_selected(&projected, activation.clone(), clock.clone()).await;
        let fresh = pg_state().await;
        let mut pg = AppState::new(
            fresh.require_postgres_pool().unwrap().clone(),
            personal_config(),
        );
        pg.archive_bot_id = Some(BOT_ID);
        pg.command_usernames = Arc::from(["fixture_bot".into()]);
        let nw = Local::start_for(CHAT).await;
        let pw = Local::start_for(CHAT).await;
        {
            let mut w = nw.wire.lock().unwrap();
            w.personal_report = true;
            w.accepted = 700;
        }
        for (mid, user, text) in [
            (999110, PERSONAL_A, "alpha alpha beta ёжик ежик café"),
            (999111, PERSONAL_A, "alpha beta"),
            (999113, PERSONAL_B, "foreign actor words"),
        ] {
            let input = message(mid, user, text);
            dispatch_to(&pg, &pw, input.clone()).await.unwrap();
            dispatch_to(&native, &nw, input).await.unwrap();
        }
        if activity_days {
            // Live current reaction snapshots are not materialized into the
            // message day projection. A reaction-count update after message
            // archive must be visible to the same actual report immediately.
            let reaction = json!({"update_id":999114,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":999110,"date":1767225600,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":7}]}});
            dispatch_to(&pg, &pw, reaction.clone()).await.unwrap();
            dispatch_to(&native, &nw, reaction).await.unwrap();
        }
        // Independent PG actual ingress + repository and shared native
        // current-owner report: stable policy is explicit on PG comparator,
        // ordinary PG serving order remains unchanged.
        let stage = native.native_topword.as_ref().unwrap();
        let (bot, _) = nw.bot();
        let metrics = UserMetrics {
            comments: false,
            moderation: false,
        };
        let target = format!("@fixture_user_{PERSONAL_A}");
        let n = stage
            .user_report(
                CHAT,
                Some(&target),
                Some(PERSONAL_B),
                &bot,
                &native.config,
                metrics,
            )
            .await
            .unwrap()
            .unwrap();
        let p = service::user_stats_report_data(
            pg.require_postgres_pool().unwrap(),
            CHAT,
            Some(&target),
            Some(PERSONAL_B),
            1,
            metrics,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(n.user.user_id, p.user.user_id);
        if activity_days {
            assert_eq!(n.activity.reactions_received, 7);
            assert_eq!(p.activity.reactions_received, 7);
        }
        assert_eq!(n.user.display_name, p.user.display_name);
        assert_eq!(n.username, p.username);
        assert_eq!(n.bio, p.bio);
        assert_eq!(n.membership_context, p.membership_context);
        assert_eq!(n.activity, p.activity);
        assert_eq!(n.activity_extras.active_days, p.activity_extras.active_days);
        assert_eq!(
            n.activity_extras.post_comments,
            p.activity_extras.post_comments
        );
        assert_eq!(
            n.activity_extras.reactions_given,
            p.activity_extras.reactions_given
        );
        assert_eq!(
            n.activity_extras.replies_to_bot,
            p.activity_extras.replies_to_bot
        );
        assert_eq!(n.first_message_id, p.first_message_id);
        assert_eq!(n.last_message_id, p.last_message_id);
        let stable = repo::user_top_words_with_order(
            pg.require_postgres_pool().unwrap(),
            CHAT,
            PERSONAL_A,
            &[],
            service::USER_TOP_WORDS_LIMIT,
            PersonalWordOrder::StableUtf8V1,
        )
        .await
        .unwrap();
        assert_eq!(n.top_words, stable);
        assert_eq!(
            n.top_words
                .iter()
                .map(|(w, c)| (w.as_str(), *c))
                .collect::<Vec<_>>(),
            [
                ("alpha", 3),
                ("beta", 2),
                ("café", 1),
                ("ежик", 1),
                ("ёжик", 1)
            ]
        );
        assert_eq!(personal_io(&nw), (0, 700, 0, 0));
        // /me ignores reply; ordinary /userstats uses reply, explicit alias
        // selects its own user and performs no unrelated Telegram refresh.
        let before = personal_io(&nw);
        let me = personal_command(999120, "/me -p", Some(PERSONAL_B));
        personal_refresh(&nw, PERSONAL_A, true);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, me.clone()).await.unwrap();
        assert_personal_refresh(&nw, before, PERSONAL_A);
        assert_eq!(
            intent(&native, 999120).await,
            ("confirmed".into(), 1, Some(996201), "done".into())
        );
        {
            let w = nw.wire.lock().unwrap();
            let (method, body) = &w.requests[0];
            assert_eq!(method, "sendmessage");
            let text = body["text"].as_str().unwrap();
            assert!(
                text.contains("Profile 999101")
                    && text.contains("synthetic bio for 999101")
                    && !text.contains("Profile 999102")
            );
        }
        let before = personal_io(&nw);
        dispatch_to(&native, &nw, me).await.unwrap();
        assert_eq!(personal_io(&nw), before);
        let userstats = personal_command(999121, "/userstats -p", Some(PERSONAL_B));
        personal_refresh(&nw, PERSONAL_B, true);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, userstats).await.unwrap();
        assert_personal_refresh(&nw, before, PERSONAL_B);
        {
            let w = nw.wire.lock().unwrap();
            assert!(
                w.requests[1].1["text"]
                    .as_str()
                    .unwrap()
                    .contains("Profile 999102")
            );
        }
        let before = personal_io(&nw);
        let alias = personal_command(999122, "/userstats @refreshed_999102 -p", None);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, alias).await.unwrap();
        assert_eq!(
            personal_io(&nw),
            (before.0 + 1, before.1 + 1, before.2, before.3)
        );
        {
            let w = nw.wire.lock().unwrap();
            assert!(
                w.requests[2].1["text"]
                    .as_str()
                    .unwrap()
                    .contains("Refreshed 999102")
            );
        }
        // Rich normal /me, exact typed server acknowledgement archived with
        // the existing receipt. Bio section and valid inline summary/table.
        let before = personal_io(&nw);
        personal_refresh(&nw, PERSONAL_A, true);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, personal_command(999123, "/me", None))
            .await
            .unwrap();
        assert_personal_refresh(&nw, before, PERSONAL_A);
        assert_eq!(
            intent(&native, 999123).await,
            ("confirmed".into(), 1, Some(996204), "done".into())
        );
        {
            let w = nw.wire.lock().unwrap();
            let (method, body) = &w.requests[3];
            assert_eq!(method, "sendrichmessage");
            let html = body["rich_message"]["html"].as_str().unwrap();
            assert!(
                html.contains("Profile 999101")
                    && html.contains("synthetic bio for 999101")
                    && !html.contains("<summary><table")
            );
        }
        {
            let db = native.native_archive_database().unwrap();
            let c = db.connect().unwrap();
            let mut rows = c
                .query(
                    "SELECT raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=996204",
                    (CHAT,),
                )
                .await
                .unwrap();
            let raw: Json = serde_json::from_str(
                &rows
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(raw["rich_message"]["blocks"][5]["type"], "details");
        }
        // Known output 429 can retry only at deadline. Changed reply on the
        // same update id cannot replace the original target during recovery.
        let retry = personal_command(999124, "/userstats -p", Some(PERSONAL_B));
        personal_refresh(&nw, PERSONAL_B, true);
        nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(
            intent(&native, 999124).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        let before = personal_io(&nw);
        assert!(
            dispatch_to(
                &native,
                &nw,
                personal_command(999124, "/userstats -p", Some(PERSONAL_A))
            )
            .await
            .is_err()
        );
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(personal_io(&nw), before);
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = personal_selected(&projected, activation.clone(), clock.clone()).await;
        personal_refresh(&nw, PERSONAL_B, true);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, retry).await.unwrap();
        assert_personal_refresh(&nw, before, PERSONAL_B);
        assert_eq!(
            intent(&native, 999124).await,
            ("confirmed".into(), 2, Some(996205), "done".into())
        );
        // Known profile failures preserve latest archived report facts; uncertain
        // output acceptance remains terminal unknown, not a second send.
        let uncertain = personal_command(999125, "/me -p", None);
        let before = personal_io(&nw);
        personal_refresh(&nw, PERSONAL_A, false);
        nw.script(Outcome::Unknown);
        assert!(dispatch_to(&native, &nw, uncertain.clone()).await.is_err());
        assert_personal_refresh(&nw, before, PERSONAL_A);
        assert_eq!(
            intent(&native, 999125).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        {
            let w = nw.wire.lock().unwrap();
            assert!(
                w.requests.last().unwrap().1["text"]
                    .as_str()
                    .unwrap()
                    .contains("Fixture 999101")
            );
            assert!(w.ranked_members.is_empty());
        }
        let before = personal_io(&nw);
        dispatch_to(&native, &nw, uncertain).await.unwrap();
        assert_eq!(personal_io(&nw), before);
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        activation.validate(&c).await.unwrap();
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
    #[test]
    #[ignore = "actual corrective copied projection new scoped corpus; actual PG16 and local GetChatMember/ranking wire"]
    fn actual_native_alltime_rankings_refresh_and_receipt() {
        run_on_stack(run_alltime);
    }
    async fn run_alltime() {
        let (source, activated, expected_hashes, expected, mut plan, _origin) =
            corrective_inputs(NativeVoiceProjectionEpoch::PreviewV2);
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
        let dir = tempfile::tempdir().unwrap();
        let copied = dir.path().join("activated.db");
        let projected = dir.path().join("alltime.db");
        copy_pair(&activated, &copied);
        // New isolated managed chat (not deleting or backdating imported rows).
        // The adopted selected subset keeps actual archive/URL/QR/Gemma rows
        // and their floors; voice remains inactive in this explicit fixture.
        plan.voice_queue_floor = None;
        {
            let db = database(&copied).await;
            let c = db.connect().unwrap();
            create_projection(&c, &projected, plan, &expected).await;
        }
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute(INTENT_DDL, ()).await.unwrap();
            plan.topword_reply_intents = true;
            plan.validate_relations(&c).await.unwrap();
        }
        let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
        let mut native = alltime_selected(&projected, plan, clock.clone()).await;
        let fresh = pg_state().await;
        let mut pg = AppState::new(
            fresh.require_postgres_pool().unwrap().clone(),
            alltime_config(),
        );
        pg.archive_bot_id = Some(BOT_ID);
        pg.command_usernames = Arc::from(["fixture_bot".into()]);
        let nw = Local::start_for(RANK_CHAT).await;
        let pw = Local::start_for(RANK_CHAT).await;
        for local in [&nw, &pw] {
            local.wire.lock().unwrap().accepted = 600;
        }
        for (msg, user) in [
            (998010, 998001),
            (998011, 998001),
            (998012, 998001),
            (998013, 998002),
            (998014, 998002),
            (998015, 998003),
            (998016, 998003),
        ] {
            let input = rank_message(msg, user, "synthetic all-time ranking");
            dispatch_to(&pg, &pw, input.clone()).await.unwrap();
            dispatch_to(&native, &nw, input).await.unwrap();
        }
        // B/C have equal count; C has more reactions. Actual refresh order
        // must be A,B,C (count then id) while final top report is A,C,B.
        let chat = json!({"id":RANK_CHAT,"type":"supergroup","title":"fixture"});
        let reaction = json!({"update_id":998020,"message_reaction_count":{"chat":chat,"message_id":998015,"date":Utc::now().timestamp(),"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":7}]}});
        dispatch_to(&pg, &pw, reaction.clone()).await.unwrap();
        dispatch_to(&native, &nw, reaction).await.unwrap();
        // A newly observed snapshot for C with a later event timestamp must
        // survive the later fetched older present-state observation. The
        // returned user profile still refreshes in both source contracts.
        let user = json!({"id":998003,"is_bot":false,"first_name":"Fixture 998003","username":"fixture_user_998003"});
        let member = json!({"update_id":998021,"chat_member":{"chat":chat,"from":user,"date":Utc::now().timestamp()+86400,"old_chat_member":{"status":"left","user":user},"new_chat_member":{"status":"member","user":user}}});
        dispatch_to(&pg, &pw, member.clone()).await.unwrap();
        dispatch_to(&native, &nw, member).await.unwrap();
        // A controlled loopback delay exposes the concurrency bound, not
        // a timing assertion dependent on CI scheduling or external network.
        nw.wire.lock().unwrap().member_delay_ms = 100;
        pw.wire.lock().unwrap().member_delay_ms = 100;
        for (offset, route) in ["/topmsg -p", "/topmsg", "/bottommsg -p", "/bottommsg"]
            .iter()
            .enumerate()
        {
            let id = 998030 + offset as i64;
            let input = rank_message(id, 998001, route);
            for local in [&nw, &pw] {
                script_ranked(local);
                local.script(Outcome::Confirmed);
            }
            dispatch_to(&pg, &pw, input.clone()).await.unwrap();
            dispatch_to(&native, &nw, input.clone()).await.unwrap();
            {
                let a = pw.wire.lock().unwrap();
                let b = nw.wire.lock().unwrap();
                assert_eq!(a.requests, b.requests);
                assert_eq!(
                    &a.ranked_queries[offset * 3..offset * 3 + 3],
                    &[998001, 998002, 998003]
                );
                let mut actual = b.ranked_queries[offset * 3..offset * 3 + 3].to_vec();
                actual.sort_unstable();
                assert_eq!(actual, [998001, 998002, 998003]);
                assert_eq!(a.max_member_in_flight, 1);
                assert!((2..=4).contains(&b.max_member_in_flight));
                let (method, payload) = &b.requests[offset];
                assert_eq!(
                    method,
                    if offset % 2 == 0 {
                        "sendmessage"
                    } else {
                        "sendrichmessage"
                    }
                );
                let wire = if offset % 2 == 0 {
                    payload["text"].as_str().unwrap()
                } else {
                    payload["rich_message"]["html"].as_str().unwrap()
                };
                let a = wire.find("Refreshed 998001").unwrap();
                let b = wire.find("Fixture 998002").unwrap();
                let c = wire.find("Refreshed 998003").unwrap();
                if offset < 2 {
                    assert!(a < c && c < b);
                } else {
                    assert!(b < c && c < a);
                }
            }
            let message = 996101 + offset as i64;
            assert_eq!(
                intent(&native, id).await,
                ("confirmed".into(), 1, Some(message), "done".into())
            );
            if offset % 2 == 1 {
                let raw = compare_rich_archived(&native, &pg, RANK_CHAT, message).await;
                assert_eq!(raw["rich_message"]["blocks"][2]["type"], "table");
            }
            dispatch_to(&native, &nw, input).await.unwrap();
            assert_eq!(nw.count(), (offset + 1, 601 + offset));
            assert_eq!(
                nw.wire.lock().unwrap().ranked_queries.len(),
                3 * (offset + 1)
            );
        }
        // Actual native and PG profile/snapshot/alias facts include success,
        // failed lookup unchanged, and future C member state not regressed.
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        type ProfileSnapshotRow = (i64, String, Option<String>, Option<String>, Option<bool>);
        let pg_rows:Vec<ProfileSnapshotRow>=sqlx::query_as("SELECT p.telegram_user_id,p.first_name,p.username,s.status,s.is_present FROM telegram_user_profiles p LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=$1 AND s.telegram_user_id=p.telegram_user_id WHERE p.telegram_user_id BETWEEN 998001 AND 998003 ORDER BY p.telegram_user_id").bind(RANK_CHAT).fetch_all(pg.require_postgres_pool().unwrap()).await.unwrap();
        let mut rs=c.query("SELECT p.telegram_user_id,p.first_name,p.username,s.status,s.is_present FROM telegram_user_profiles p LEFT JOIN telegram_chat_member_snapshots s ON s.chat_id=?1 AND s.telegram_user_id=p.telegram_user_id WHERE p.telegram_user_id BETWEEN 998001 AND 998003 ORDER BY p.telegram_user_id",(RANK_CHAT,)).await.unwrap();
        let mut actual = Vec::new();
        while let Some(r) = rs.next().await.unwrap() {
            actual.push((
                r.get::<i64>(0).unwrap(),
                r.get::<String>(1).unwrap(),
                r.get::<Option<String>>(2).unwrap(),
                r.get::<Option<String>>(3).unwrap(),
                r.get::<Option<i64>>(4).unwrap().map(|b| b == 1),
            ));
        }
        assert_eq!(actual, pg_rows);
        assert_eq!(actual[0].1, "Refreshed 998001");
        assert_eq!(actual[1].1, "Fixture 998002");
        assert_eq!(actual[2].3.as_deref(), Some("member"));
        assert_eq!(actual[2].4, Some(true));
        drop(rs);
        let pg_alias:Vec<(String,i64,bool)>=sqlx::query_as("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases WHERE telegram_peer_id BETWEEN 998001 AND 998003 ORDER BY telegram_peer_id,username_normalized").fetch_all(pg.require_postgres_pool().unwrap()).await.unwrap();
        let mut rs=c.query("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases WHERE telegram_peer_id BETWEEN 998001 AND 998003 ORDER BY telegram_peer_id,username_normalized",()).await.unwrap();
        let mut aliases = Vec::new();
        while let Some(r) = rs.next().await.unwrap() {
            aliases.push((
                r.get::<String>(0).unwrap(),
                r.get::<i64>(1).unwrap(),
                r.get::<i64>(2).unwrap() == 1,
            ));
        }
        assert_eq!(aliases, pg_alias);
        drop(rs);
        drop(c);
        drop(db);
        // Uncertain outbound delivery cannot cause a second refresh/send;
        // returned user identity mismatch is refused without foreign writes.
        let input = rank_message(998040, 998001, "/topmsg");
        {
            let mut w = nw.wire.lock().unwrap();
            w.ranked_members.extend([
                (998001, Some(ranked_member(998099, "member"))),
                (998002, None),
                (998003, Some(ranked_member(998003, "left"))),
            ]);
        }
        nw.script(Outcome::Unknown);
        assert!(dispatch_to(&native, &nw, input.clone()).await.is_err());
        assert_eq!(
            intent(&native, 998040).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        assert_eq!(
            count(
                &c,
                "SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=998099",
                ()
            )
            .await,
            0
        );
        drop(c);
        drop(db);
        let count = nw.count();
        let members = nw.wire.lock().unwrap().ranked_queries.len();
        dispatch_to(&native, &nw, input).await.unwrap();
        assert_eq!(nw.count(), count);
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), members);
        let retry = rank_message(998041, 998001, "/bottommsg");
        script_ranked(&nw);
        nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(
            intent(&native, 998041).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        let members = nw.wire.lock().unwrap().ranked_queries.len();
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), members);
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = alltime_selected(&projected, plan, clock.clone()).await;
        script_ranked(&nw);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, retry).await.unwrap();
        assert_eq!(
            intent(&native, 998041).await,
            ("confirmed".into(), 2, Some(996106), "done".into())
        );
        assert!(nw.wire.lock().unwrap().ranked_members.is_empty());
        // A real GetChatMember 429, separate from the outbound send 429
        // above. Six eligible authors require two chunks. The first chunk
        // may already be in flight, but the second must not be launched.
        for (msg, user) in [(998050, 998004), (998051, 998005), (998052, 998006)] {
            dispatch_to(&native, &nw, rank_message(msg, user, "extra ranking actor"))
                .await
                .unwrap();
        }
        let named_member = |id, generation: &str| {
            let mut member = ranked_member(id, "member");
            member["user"]["first_name"] = json!(format!("Rate {generation} {id}"));
            member["user"]["username"] = json!(format!("rate_{generation}_{id}"));
            member
        };
        let users = [998001, 998002, 998003, 998004, 998005, 998006];
        let before_queries = nw.wire.lock().unwrap().ranked_queries.len();
        let (before_requests, before_accepted) = nw.count();
        {
            let mut w = nw.wire.lock().unwrap();
            w.max_member_in_flight = 0;
            w.member_retry_after = Some(998002);
            w.ranked_members
                .extend(users.map(|id| (id, Some(named_member(id, "initial")))));
        }
        // Best-effort membership refresh does not certify report delivery:
        // this later outbound reply is independently accepted but unknown.
        let limited = rank_message(998053, 998001, "/topmsg -p");
        nw.script(Outcome::Unknown);
        assert!(dispatch_to(&native, &nw, limited.clone()).await.is_err());
        assert_eq!(
            intent(&native, 998053).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        assert_eq!(nw.count(), (before_requests + 1, before_accepted + 1));
        {
            let mut w = nw.wire.lock().unwrap();
            let mut called = w.ranked_queries[before_queries..].to_vec();
            called.sort_unstable();
            assert_eq!(called, users[..4]);
            assert_eq!(w.max_member_in_flight, 4);
            assert_eq!(w.member_in_flight, 0);
            assert!(w.member_retry_after.is_none());
            assert_eq!(
                w.ranked_members
                    .iter()
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>(),
                users[4..]
            );
            w.ranked_members.clear();
        }
        // New unique aliases are rowid-table inserts, so their rowid order
        // on this disposable DB is an observation of persistence order.
        // The rejected author and the unlaunched chunk get no new alias.
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows = c.query("SELECT telegram_peer_id FROM telegram_username_aliases WHERE username_normalized LIKE 'rate_initial_%' ORDER BY rowid",()).await.unwrap();
        let mut stored = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            stored.push(row.get::<i64>(0).unwrap());
        }
        assert_eq!(stored, [998001, 998003, 998004]);
        drop(rows);
        drop(c);
        drop(db);
        dispatch_to(&native, &nw, limited).await.unwrap();
        assert_eq!(nw.count(), (before_requests + 1, before_accepted + 1));
        assert_eq!(
            nw.wire.lock().unwrap().ranked_queries.len(),
            before_queries + 4
        );
        // An independent later command may refresh normally once the
        // Telegram throttle response is no longer present.
        nw.wire
            .lock()
            .unwrap()
            .ranked_members
            .extend(users.map(|id| (id, Some(named_member(id, "next")))));
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, rank_message(998054, 998001, "/topmsg -p"))
            .await
            .unwrap();
        assert_eq!(nw.count(), (before_requests + 2, before_accepted + 2));
        assert_eq!(
            intent(&native, 998054).await,
            (
                "confirmed".into(),
                1,
                Some(995500 + (before_accepted + 2) as i64),
                "done".into()
            )
        );
        {
            let w = nw.wire.lock().unwrap();
            let mut called = w.ranked_queries[before_queries + 4..].to_vec();
            called.sort_unstable();
            assert_eq!(called, users);
            assert!(w.ranked_members.is_empty());
        }
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows = c.query("SELECT telegram_peer_id FROM telegram_username_aliases WHERE username_normalized LIKE 'rate_next_%' ORDER BY rowid",()).await.unwrap();
        let mut stored = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            stored.push(row.get::<i64>(0).unwrap());
        }
        assert_eq!(stored, users);
        drop(rows);
        drop(c);
        drop(db);
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
    }
    #[test]
    #[ignore = "actual corrective copied projection new scope, PG16 and local Rich top reaction wire"]
    fn actual_native_topreact_rich_latest_snapshot_and_refresh() {
        run_on_stack(run_topreact);
    }
    async fn run_topreact() {
        let (source, activated, expected_hashes, expected, mut plan, _origin) =
            corrective_inputs(NativeVoiceProjectionEpoch::PreviewV2);
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
        let dir = tempfile::tempdir().unwrap();
        let copied = dir.path().join("activated.db");
        let projected = dir.path().join("topreact.db");
        copy_pair(&activated, &copied);
        plan.voice_queue_floor = None;
        {
            let db = database(&copied).await;
            let c = db.connect().unwrap();
            create_projection(&c, &projected, plan, &expected).await;
        }
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute(INTENT_DDL, ()).await.unwrap();
            plan.topword_reply_intents = true;
            plan.validate_relations(&c).await.unwrap();
        }
        let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
        let mut native = alltime_selected(&projected, plan, clock.clone()).await;
        let fresh = pg_state().await;
        let mut pg = AppState::new(
            fresh.require_postgres_pool().unwrap().clone(),
            alltime_config(),
        );
        pg.archive_bot_id = Some(BOT_ID);
        pg.command_usernames = Arc::from(["fixture_bot".into()]);
        let nw = Local::start_for(RANK_CHAT).await;
        let pw = Local::start_for(RANK_CHAT).await;
        for local in [&nw, &pw] {
            local.wire.lock().unwrap().accepted = 700;
            local.script(Outcome::Confirmed);
        }
        let empty = rank_message(999000, 998001, "/topreact");
        dispatch_to(&pg, &pw, empty.clone()).await.unwrap();
        dispatch_to(&native, &nw, empty).await.unwrap();
        assert_eq!(
            pw.wire.lock().unwrap().requests,
            nw.wire.lock().unwrap().requests
        );
        assert!(nw.wire.lock().unwrap().ranked_queries.is_empty());
        assert_eq!(
            intent(&native, 999000).await,
            ("confirmed".into(), 1, Some(996201), "done".into())
        );
        let now = clock.load(Ordering::SeqCst);
        for (msg, user, arrival) in [
            (999010, 998001, now - 20),
            (999011, 998001, now - 10),
            (999012, 998002, now - 10),
            (999013, 998003, now - 5),
            (999014, 998004, now - 4),
        ] {
            let mut input =
                rank_message(msg, user, "synthetic reaction ranking <escaped> & preview");
            if msg == 999013 {
                input["message"].as_object_mut().unwrap().remove("text");
                input["message"]["photo"] = json!([{"file_id":"synthetic-photo","file_unique_id":"synthetic-photo-unique","width":100,"height":100}]);
            }
            dispatch_to(&pg, &pw, input.clone()).await.unwrap();
            dispatch_to(&native, &nw, input).await.unwrap();
            historical_arrival(&native, &pg, RANK_CHAT, msg, arrival).await;
        }
        // Latest snapshot only, zero excludes, same-count date then message
        // id ties. Author refresh order differs from displayed message order.
        let chat = json!({"id":RANK_CHAT,"type":"supergroup","title":"fixture"});
        for (offset, (msg, count)) in [
            (999010, 8),
            (999011, 8),
            (999012, 9),
            (999012, 8),
            (999013, 5),
            (999014, 5),
            (999014, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let update = json!({"update_id":999020+offset as i64,"message_reaction_count":{"chat":chat,"message_id":msg,"date":now-60+offset as i64,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":count}]}});
            dispatch_to(&pg, &pw, update.clone()).await.unwrap();
            dispatch_to(&native, &nw, update).await.unwrap();
        }
        let command = rank_message(999040, 998001, "/topreact");
        for local in [&nw, &pw] {
            script_ranked(local);
            local.script(Outcome::Confirmed);
        }
        dispatch_to(&pg, &pw, command.clone()).await.unwrap();
        dispatch_to(&native, &nw, command.clone()).await.unwrap();
        {
            let a = pw.wire.lock().unwrap();
            let b = nw.wire.lock().unwrap();
            assert_eq!(a.requests, b.requests);
            assert_eq!(a.ranked_queries, [998001, 998002, 998003]);
            let mut actual = b.ranked_queries.clone();
            actual.sort_unstable();
            assert_eq!(actual, [998001, 998002, 998003]);
            let (method, body) = &b.requests[1];
            assert_eq!(method, "sendrichmessage");
            let html = body["rich_message"]["html"].as_str().unwrap();
            let ids = [999012, 999011, 999010, 999013];
            let pos = ids.map(|id| html.find(&format!("/{id}\"")).unwrap());
            assert!(pos.windows(2).all(|p| p[0] < p[1]));
            assert!(!html.contains("/999014\""));
        }
        assert_eq!(
            intent(&native, 999040).await,
            ("confirmed".into(), 1, Some(996202), "done".into())
        );
        let raw = compare_rich_archived(&native, &pg, RANK_CHAT, 996202).await;
        assert_eq!(
            raw["rich_message"]["blocks"][2]["cells"][0]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            raw["rich_message"]["blocks"][3]["blocks"][0]["cells"][0]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            raw["rich_message"]["blocks"][2]["cells"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        assert_eq!(
            raw["rich_message"]["blocks"][3]["blocks"][0]["cells"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        dispatch_to(&native, &nw, command).await.unwrap();
        assert_eq!(nw.count(), (2, 702));
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), 3);
        // HTML may require multiple pages; one-address intent cannot claim
        // its delivery, so this exact stage refuses it before refresh/send.
        for (id, text) in [(999041, "/topreact -p"), (999042, "/topreact -e")] {
            assert!(
                dispatch_to(&native, &nw, rank_message(id, 998001, text))
                    .await
                    .is_err()
            );
        }
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), 3);
        let retry = rank_message(999043, 998001, "/topreact");
        script_ranked(&nw);
        nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(
            intent(&native, 999043).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        let calls = nw.wire.lock().unwrap().ranked_queries.len();
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), calls);
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = alltime_selected(&projected, plan, clock.clone()).await;
        script_ranked(&nw);
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, retry).await.unwrap();
        assert_eq!(
            intent(&native, 999043).await,
            ("confirmed".into(), 2, Some(996203), "done".into())
        );
        for (id, outcome, terminal) in [
            (999044, Outcome::Unknown, "unknown"),
            (999045, Outcome::IdZero, "accepted_unaddressable"),
        ] {
            let p = rank_message(id, 998001, "/topreact");
            script_ranked(&nw);
            nw.script(outcome);
            assert!(dispatch_to(&native, &nw, p.clone()).await.is_err());
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let calls = nw.wire.lock().unwrap().ranked_queries.len();
            let counts = nw.count();
            dispatch_to(&native, &nw, p).await.unwrap();
            assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), calls);
            assert_eq!(nw.count(), counts);
        }
        assert!(nw.wire.lock().unwrap().ranked_members.is_empty());
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
    }
    async fn stored_pages(
        state: &AppState,
        id: i64,
    ) -> Vec<(i64, String, i64, Option<i64>, String)> {
        let db = state.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT ordinal,state,attempts,telegram_message_id,html FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? ORDER BY ordinal",(BOT_ID,id)).await.unwrap();
        let mut out = Vec::new();
        while let Some(r) = rows.next().await.unwrap() {
            out.push((
                r.get(0).unwrap(),
                r.get(1).unwrap(),
                r.get(2).unwrap(),
                r.get(3).unwrap(),
                r.get(4).unwrap(),
            ));
        }
        out
    }
    fn page_key(state: &AppState, payload: Json) -> crate::features::stats::native_topword::Key {
        let update = serde_json::from_value::<teloxide::types::Update>(payload).unwrap();
        let teloxide::types::UpdateKind::Message(msg) = update.kind else {
            panic!()
        };
        let cmd = crate::telegram::router::parse_bot_command_with_usernames(&msg, ["fixture_bot"])
            .unwrap();
        state
            .native_topword
            .as_ref()
            .unwrap()
            .key(state, &msg, &cmd, i64::from(update.id.0))
            .unwrap()
    }
    fn page_refresh(local: &Local, member: &Json) {
        local
            .wire
            .lock()
            .unwrap()
            .ranked_members
            .push_back((998001, Some(member.clone())));
    }
    #[test]
    #[ignore = "actual corrective copied projection new scope PG16+local paginated topReact with old parent layout, ordered per-page real receipts"]
    fn actual_native_topreact_html_frozen_page_receipts_and_restart() {
        run_on_stack(run_topreact_pages);
    }
    async fn run_topreact_pages() {
        use crate::features::stats::native_topword::{
            BATCH_DDL, PAGE_DDL, PageClaim, PageFinish, Receipt,
        };
        let (source, activated, expected_hashes, expected, mut plan, _origin) =
            corrective_inputs(NativeVoiceProjectionEpoch::PreviewV2);
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
        let dir = tempfile::tempdir().unwrap();
        let copied = dir.path().join("activated.db");
        let projected = dir.path().join("topreact-pages.db");
        copy_pair(&activated, &copied);
        plan.voice_queue_floor = None;
        {
            let db = database(&copied).await;
            let c = db.connect().unwrap();
            create_projection(&c, &projected, plan, &expected).await;
        }
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute(INTENT_DDL, ()).await.unwrap();
            plan.topword_reply_intents = true;
            plan.validate_relations(&c).await.unwrap();
        }
        let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
        let mut native = alltime_selected(&projected, plan, clock.clone()).await;
        let fresh = pg_state().await;
        let mut pg = AppState::new(
            fresh.require_postgres_pool().unwrap().clone(),
            alltime_config(),
        );
        pg.archive_bot_id = Some(BOT_ID);
        pg.command_usernames = Arc::from(["fixture_bot".into()]);
        let nw = Local::start_for(RANK_CHAT).await;
        let pw = Local::start_for(RANK_CHAT).await;
        nw.wire.lock().unwrap().accepted = 800;
        // Exact additive v2 activation on closed disposable fixture retains
        // old v1 terminal and pending intent rows without fabricating bodies.
        let legacy = rank_message(999100, 998001, "/topword migrationproof -p");
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, legacy).await.unwrap();
        let legacy_ready = rank_message(999101, 998001, "/topword migrationproof -p");
        let legacy_sending = rank_message(999102, 998001, "/topword migrationproof -p");
        prepared_without_send(&native, legacy_ready.clone(), false).await;
        prepared_without_send(&native, legacy_sending.clone(), true).await;
        drop(native);
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute(BATCH_DDL, ()).await.unwrap();
            c.execute(PAGE_DDL, ()).await.unwrap();
            assert!(plan.validate_relations(&c).await.is_err());
            plan.stats_reply_pages = true;
            plan.validate_relations(&c).await.unwrap();
        }
        native = alltime_selected(&projected, plan, clock.clone()).await;
        assert_eq!(
            intent(&native, 999100).await,
            ("confirmed".into(), 1, Some(996301), "done".into())
        );
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, legacy_ready).await.unwrap();
        dispatch_to(&native, &nw, legacy_sending).await.unwrap();
        assert_eq!(
            intent(&native, 999101).await,
            ("confirmed".into(), 1, Some(996302), "done".into())
        );
        assert_eq!(
            intent(&native, 999102).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        assert!(stored_pages(&native, 999100).await.is_empty());
        pw.wire.lock().unwrap().accepted = 802;
        let chat = json!({"id":RANK_CHAT,"type":"supergroup","title":"fixture"});
        let name = "A".repeat(64);
        let username = "fixture_user_998001";
        let member = json!({"status":"member","user":{"id":998001,"is_bot":false,"first_name":name,"username":username}});
        // Long escaped previews force genuinely multiple pages with ranked
        // row boundaries; same actual PG/native source messages and snapshots.
        for i in 0..20i64 {
            let id = 999110 + i;
            let mut input = rank_message(id, 998001, &format!("{} message {i}", "<".repeat(160)));
            input["message"]["from"]["first_name"] = json!(name);
            input["message"]["from"]["username"] = json!(username);
            dispatch_to(&pg, &pw, input.clone()).await.unwrap();
            dispatch_to(&native, &nw, input).await.unwrap();
            let reaction = json!({"update_id":999150+i,"message_reaction_count":{"chat":chat,"message_id":id,"date":clock.load(Ordering::SeqCst)-10,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":20-i}]}});
            dispatch_to(&pg, &pw, reaction.clone()).await.unwrap();
            dispatch_to(&native, &nw, reaction).await.unwrap();
        }
        let render = |data: &crate::features::stats::types::TopReactedReportData| {
            crate::features::stats::render_html::top_reacted_pages(
                data,
                RANK_CHAT,
                &crate::features::stats::strings::StatsStrings::russian(),
            )
        };
        let data = crate::features::stats::service::top_reacted_report_data(
            pg.require_postgres_pool().unwrap(),
            RANK_CHAT,
            20,
        )
        .await
        .unwrap();
        let pages = render(&data);
        assert!(pages.len() >= 3, "need true multi-page corpus");
        let offset = nw.count().0;
        let accepted = nw.count().1;
        let command = rank_message(999180, 998001, "/topreact -p");
        for local in [&nw, &pw] {
            page_refresh(local, &member);
            for _ in &pages {
                local.script(Outcome::Confirmed);
            }
        }
        dispatch_to(&pg, &pw, command.clone()).await.unwrap();
        dispatch_to(&native, &nw, command.clone()).await.unwrap();
        {
            let a = pw.wire.lock().unwrap();
            let b = nw.wire.lock().unwrap();
            assert_eq!(a.requests.as_slice(), &b.requests[offset..]);
            assert_eq!(
                a.requests
                    .iter()
                    .map(|(method, p)| {
                        assert_eq!(method, "sendmessage");
                        p["text"].as_str().unwrap().to_owned()
                    })
                    .collect::<Vec<_>>(),
                pages
            );
        }
        let rows = stored_pages(&native, 999180).await;
        assert_eq!(rows.len(), pages.len());
        for (i, (ordinal, state, attempt, address, html)) in rows.iter().enumerate() {
            assert_eq!(
                (*ordinal, state.as_str(), *attempt, *address, html),
                (
                    i as i64,
                    "confirmed",
                    1,
                    Some(995500 + accepted as i64 + i as i64 + 1),
                    &pages[i]
                )
            );
        }
        assert_eq!(
            intent(&native, 999180).await,
            ("confirmed".into(), 1, rows.last().unwrap().3, "done".into())
        );
        // Each archived actual address has the same raw text/entities and
        // link evidence on the independently run PG dispatcher.
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        for row in &rows {
            let id = row.3.unwrap();
            let pg_fact:Json=sqlx::query_scalar("SELECT jsonb_build_array(user_id,text,raw_json,has_links::int) FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(RANK_CHAT).bind(i32::try_from(id).unwrap()).fetch_one(pg.require_postgres_pool().unwrap()).await.unwrap();
            let mut q=c.query("SELECT user_id,text,raw_json,has_links FROM telegram_messages WHERE chat_id=? AND message_id=?2",(RANK_CHAT,id)).await.unwrap();
            let r = q.next().await.unwrap().unwrap();
            let actual = json!([
                r.get::<i64>(0).unwrap(),
                r.get::<String>(1).unwrap(),
                serde_json::from_str::<Json>(&r.get::<String>(2).unwrap()).unwrap(),
                r.get::<i64>(3).unwrap()
            ]);
            assert_eq!(actual, pg_fact);
            assert_eq!(actual[3], 1);
            assert!(count(&c,"SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=?2",(RANK_CHAT,id)).await>0);
        }
        drop(c);
        drop(db);
        let sends = nw.count();
        let refreshes = nw.wire.lock().unwrap().ranked_queries.len();
        dispatch_to(&native, &nw, command).await.unwrap();
        assert_eq!(nw.count(), sends);
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), refreshes);
        // First page confirmed, second known429; freeze the exact vector,
        // do not refresh or send again until retry due, even after source edit.
        let retry = rank_message(999181, 998001, "/topreact -p");
        page_refresh(&nw, &member);
        nw.script(Outcome::Confirmed);
        nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        let rows = stored_pages(&native, 999181).await;
        assert_eq!(rows[0].1, "confirmed");
        assert_eq!((rows[1].1.as_str(), rows[1].2), ("prepared", 1));
        assert!(rows[2..].iter().all(|r| r.1 == "prepared" && r.2 == 0));
        let frozen = rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>();
        assert_eq!(frozen, pages);
        let sends = nw.count();
        let refreshes = nw.wire.lock().unwrap().ranked_queries.len();
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(nw.count(), sends);
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), refreshes);
        let mut edited = rank_message(999110, 998001, "changed current ranking text");
        edited["message"]["from"]["first_name"] = json!(name);
        edited["message"]["from"]["username"] = json!(username);
        edited["message"]["edit_date"] = json!(clock.load(Ordering::SeqCst) + 1);
        let edit = json!({"update_id":999182,"edited_message":edited["message"]});
        dispatch_to(&pg, &pw, edit.clone()).await.unwrap();
        dispatch_to(&native, &nw, edit).await.unwrap();
        let current = render(
            &crate::features::stats::service::top_reacted_report_data(
                pg.require_postgres_pool().unwrap(),
                RANK_CHAT,
                20,
            )
            .await
            .unwrap(),
        );
        assert_ne!(current, pages);
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = alltime_selected(&projected, plan, clock.clone()).await;
        for _ in &frozen[1..] {
            nw.script(Outcome::Confirmed);
        }
        let offset = nw.count().0;
        dispatch_to(&native, &nw, retry).await.unwrap();
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), refreshes);
        assert_eq!(
            nw.wire.lock().unwrap().requests[offset..]
                .iter()
                .map(|(_, body)| body["text"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            frozen[1..]
        );
        let rows = stored_pages(&native, 999181).await;
        assert_eq!(rows[0].2, 1);
        assert_eq!(rows[1].2, 2);
        assert!(rows.iter().all(|p| p.1 == "confirmed"));
        assert_eq!(
            intent(&native, 999181).await,
            ("confirmed".into(), 1, rows.last().unwrap().3, "done".into())
        );
        // Accepted malformed second page after an earlier confirmed one is
        // terminal unknown; unreached pages and prior receipt remain intact.
        let ambiguous = rank_message(999183, 998001, "/topreact -p");
        page_refresh(&nw, &member);
        nw.script(Outcome::Confirmed);
        nw.script(Outcome::Unknown);
        assert!(dispatch_to(&native, &nw, ambiguous.clone()).await.is_err());
        let rows = stored_pages(&native, 999183).await;
        assert_eq!(rows[0].1, "confirmed");
        assert_eq!(rows[1].1, "unknown");
        assert!(rows[2..].iter().all(|p| p.1 == "prepared" && p.2 == 0));
        assert_eq!(
            intent(&native, 999183).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        let sends = nw.count();
        let refreshes = nw.wire.lock().unwrap().ranked_queries.len();
        dispatch_to(&native, &nw, ambiguous).await.unwrap();
        assert_eq!(nw.count(), sends);
        assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), refreshes);
        // A later accepted ID0 and a definitive rejection are distinct
        // terminal page failures; no third ordinal or new refresh follows.
        for (id, case, terminal) in [
            (999186, Outcome::IdZero, "accepted_unaddressable"),
            (999187, Outcome::RejectedPayload, "rejected"),
        ] {
            let input = rank_message(id, 998001, "/topreact -p");
            page_refresh(&nw, &member);
            nw.script(Outcome::Confirmed);
            nw.script(case);
            if matches!(case, Outcome::RejectedPayload) {
                nw.script(Outcome::RejectedPayload);
            } // existing plain fallback also rejected
            assert!(dispatch_to(&native, &nw, input.clone()).await.is_err());
            let rows = stored_pages(&native, id).await;
            assert_eq!(rows[0].1, "confirmed");
            assert_eq!(rows[1].1, terminal);
            assert!(rows[2..].iter().all(|p| p.1 == "prepared" && p.2 == 0));
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let count = nw.count();
            let members = nw.wire.lock().unwrap().ranked_queries.len();
            dispatch_to(&native, &nw, input).await.unwrap();
            assert_eq!(nw.count(), count);
            assert_eq!(nw.wire.lock().unwrap().ranked_queries.len(), members);
        }
        // Crash before a page wire call but after durable sending is still
        // uncertain; never infer not-sent from absent Telegram receipt.
        let crash = rank_message(999184, 998001, "/topreact -p");
        prepared_without_send(&native, crash.clone(), false).await;
        let key = page_key(&native, crash.clone());
        let stage = native.native_topword.as_ref().unwrap();
        stage.freeze_pages(&key, current.clone()).await.unwrap();
        assert!(matches!(
            stage.next_page(&key).await.unwrap(),
            PageClaim::Send { ordinal: 0, .. }
        ));
        assert!(
            stage
                .finish_page(&key, 0, 2, Receipt::Confirmed(999999))
                .await
                .is_err()
        );
        assert_eq!(stored_pages(&native, 999184).await[0].1, "sending");
        drop(native);
        native = alltime_selected(&projected, plan, clock.clone()).await;
        let sends = nw.count();
        dispatch_to(&native, &nw, crash).await.unwrap();
        assert_eq!(nw.count(), sends);
        assert_eq!(
            intent(&native, 999184).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        assert_eq!(stored_pages(&native, 999184).await[0].1, "unknown");
        // Cancellation after a real first confirmed address but before next
        // page must resume at ordinal1, never re-send page0.
        let between = rank_message(999185, 998001, "/topreact -p");
        prepared_without_send(&native, between.clone(), false).await;
        let key = page_key(&native, between.clone());
        let stage = native.native_topword.as_ref().unwrap();
        stage.freeze_pages(&key, current.clone()).await.unwrap();
        let PageClaim::Send {
            ordinal,
            attempt,
            html,
        } = stage.next_page(&key).await.unwrap()
        else {
            panic!("expected first page")
        };
        assert_eq!(ordinal, 0);
        nw.script(Outcome::Confirmed);
        let (bot, _) = nw.bot();
        crate::telegram::archive::scope(&native, async {
            let m = crate::telegram::render::send_html(&bot, ChatId(RANK_CHAT), html)
                .await
                .unwrap();
            assert!(crate::telegram::archive::committed().await);
            assert_eq!(
                stage
                    .finish_page(&key, ordinal, attempt, Receipt::Confirmed(m.id.0))
                    .await
                    .unwrap(),
                PageFinish::Continue
            );
        })
        .await;
        let first = stored_pages(&native, 999185).await[0].3;
        drop(native);
        native = alltime_selected(&projected, plan, clock.clone()).await;
        let offset = nw.count().0;
        for _ in &current[1..] {
            nw.script(Outcome::Confirmed);
        }
        dispatch_to(&native, &nw, between).await.unwrap();
        assert_eq!(
            nw.wire.lock().unwrap().requests[offset..]
                .iter()
                .map(|(_, body)| body["text"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            current[1..]
        );
        assert_eq!(stored_pages(&native, 999185).await[0].3, first);
        // Corruption of frozen page digest is a startup refusal, not repair
        // or a new send. Only this disposable test copy is modified.
        drop(native);
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute("UPDATE native_stats_reply_pages SET payload_sha256=? WHERE bot_id=? AND update_id=? AND ordinal=0",("0".repeat(64),BOT_ID,999185i64)).await.unwrap();
        }
        let bad = fresh_state(alltime_config())
            .await
            .with_staged_native_topword_at(&projected, RANK_CHAT, plan, profile(), Utc::now)
            .await;
        assert!(bad.is_err());
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
    }
    #[test]
    #[ignore = "actual corrective immutable copy, local HTTP and fresh disposable PG16 native topword dispatcher proof"]
    fn actual_native_topword_html_dispatcher_current_and_restart() {
        run_on_stack(run);
    }
    async fn run() {
        let (source, activated, expected_hashes, expected, mut plan, _) =
            corrective_inputs(NativeVoiceProjectionEpoch::PreviewV2);
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
        let dir = tempfile::tempdir().unwrap();
        let copy = dir.path().join("activated.db");
        let projected = dir.path().join("topword.db");
        copy_pair(&activated, &copy);
        {
            let db = database(&copy).await;
            let c = db.connect().unwrap();
            create_projection(&c, &projected, plan, &expected).await;
        }
        // Explicit new stage-local relation, empty by design. The existing
        // 21-table source projection is exact before the staged extension;
        // no migration metadata or application source data is invented.
        {
            let db = database(&projected).await;
            let c = db.connect().unwrap();
            c.execute(INTENT_DDL, ()).await.unwrap();
            assert!(plan.validate_relations(&c).await.is_err());
            plan.topword_reply_intents = true;
            plan.validate_relations(&c).await.unwrap();
        }
        let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
        let mut native = selected(&projected, plan, clock.clone()).await;
        let pg = pg_state().await;
        let nw = Local::start().await;
        let pw = Local::start().await;
        let query = "топвордпроверкасинтетика фраза";
        assert!(
            native
                .native_topword
                .as_ref()
                .unwrap()
                .rows(CHAT, query, 20)
                .await
                .unwrap()
                .is_empty()
        );
        for p in [
            message(
                995010,
                995001,
                "топвордпроверкасинтетика, фраза топвордпроверкасинтетика фраза",
            ),
            message(995011, 995002, "топвордпроверкасинтетика фраза"),
        ] {
            dispatch_to(&pg, &pw, p.clone()).await.unwrap();
            dispatch_to(&native, &nw, p).await.unwrap();
        }
        let cmd = "/topword топвордпроверкасинтетика, фраза -p";
        let c = command(995020, cmd);
        pw.script(Outcome::Confirmed);
        nw.script(Outcome::Confirmed);
        dispatch_to(&pg, &pw, c.clone()).await.unwrap();
        dispatch_to(&native, &nw, c.clone()).await.unwrap();
        assert_eq!(nw.count(), (1, 1));
        assert_eq!(
            pw.wire.lock().unwrap().requests[0],
            nw.wire.lock().unwrap().requests[0]
        );
        assert_eq!(
            intent(&native, 995020).await,
            ("confirmed".into(), 1, Some(995501), "done".into())
        );
        dispatch_to(&native, &nw, c).await.unwrap();
        assert_eq!(nw.count(), (1, 1));
        // Actual response is archived with typed text/link confirmation;
        // the command itself must not contribute another phrase match.
        let db = native.native_archive_database().unwrap();
        let c = db.connect().unwrap();
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=995501 AND user_id=?2 AND text IS NOT NULL",(CHAT,BOT_ID)).await,1);
        drop(c);
        drop(db);
        let rows = native
            .native_topword
            .as_ref()
            .unwrap()
            .rows(CHAT, query, 20)
            .await
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|u| (u.user_id, u.occurrences, u.messages))
                .collect::<Vec<_>>(),
            vec![(995001, 2, 1), (995002, 1, 1)]
        );
        for rejected in [command(
            995022,
            "/topword топвордпроверкасинтетика фраза -p -e",
        )] {
            assert!(dispatch_to(&native, &nw, rejected).await.is_err());
        }
        assert_eq!(nw.count(), (1, 1));
        // A known 429 persists a safe prepared retry; early replay makes no
        // request, then reopen + due replay executes the actual command.
        let retry = command(995024, cmd);
        nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &nw, retry.clone()).await.is_err());
        assert_eq!(
            intent(&native, 995020).await,
            ("confirmed".into(), 1, Some(995501), "done".into())
        );
        assert_eq!(
            intent(&native, 995024).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        assert!(dispatch_to(&native, &nw, retry).await.is_err());
        assert_eq!(nw.count(), (2, 1));
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = selected(&projected, plan, clock.clone()).await;
        nw.script(Outcome::Confirmed);
        let (bot, me) = nw.bot();
        let (queue, _rx) = crate::features::user_profiles::enrichment::ProfileRefreshQueue::new(8);
        crate::telegram::updates::replay_pending_inbox(bot, native.clone(), queue, me)
            .await
            .unwrap();
        assert_eq!(
            intent(&native, 995024).await,
            ("confirmed".into(), 2, Some(995502), "done".into())
        );
        assert_eq!(
            intent(&native, 995020).await,
            ("confirmed".into(), 1, Some(995501), "done".into())
        );
        let ready = command(995025, cmd);
        let ambiguous = command(995026, cmd);
        prepared_without_send(&native, ready.clone(), false).await;
        prepared_without_send(&native, ambiguous.clone(), true).await;
        // Same update ID with a different command cannot change archived
        // input or the stored typed intent, and never reaches the mock.
        let forged = command(995025, "/topword чужой запрос -p");
        assert!(dispatch_to(&native, &nw, forged).await.is_err());
        assert_eq!(
            intent(&native, 995025).await,
            ("prepared".into(), 0, None, "pending".into())
        );
        drop(native);
        native = selected(&projected, plan, clock.clone()).await;
        nw.script(Outcome::Confirmed);
        dispatch_to(&native, &nw, ready).await.unwrap();
        dispatch_to(&native, &nw, ambiguous).await.unwrap();
        assert_eq!(
            intent(&native, 995025).await,
            ("confirmed".into(), 1, Some(995503), "done".into())
        );
        assert_eq!(
            intent(&native, 995026).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        for (id, outcome, terminal) in [
            (995027, Outcome::Unknown, "unknown"),
            (995028, Outcome::IdZero, "accepted_unaddressable"),
        ] {
            let p = command(id, cmd);
            nw.script(outcome);
            assert!(dispatch_to(&native, &nw, p.clone()).await.is_err());
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let count = nw.count();
            dispatch_to(&native, &nw, p).await.unwrap();
            assert_eq!(nw.count(), count);
        }
        assert_eq!(nw.count(), (6, 5));
        assert!(nw.wire.lock().unwrap().script.is_empty());
        // A separate identical address range lets the actual PG/native Rich
        // response projection be compared byte-for-value without fabricated
        // or remapped raw receipts. Existing HTML outcomes remain intact.
        let rich_nw = Local::start().await;
        let rich_pw = Local::start().await;
        for local in [&rich_nw, &rich_pw] {
            local.wire.lock().unwrap().accepted = 100;
            local.script(Outcome::Confirmed);
        }
        let rich_cmd = "/topword топвордпроверкасинтетика, фраза";
        let rich = command(995030, rich_cmd);
        dispatch_to(&pg, &rich_pw, rich.clone()).await.unwrap();
        dispatch_to(&native, &rich_nw, rich.clone()).await.unwrap();
        {
            let pw = rich_pw.wire.lock().unwrap();
            let nw = rich_nw.wire.lock().unwrap();
            assert_eq!(pw.requests, nw.requests);
            let (method, body) = &nw.requests[0];
            assert_eq!(method, "sendrichmessage");
            assert!(
                body["rich_message"]["html"]
                    .as_str()
                    .unwrap()
                    .starts_with("<h1>")
            );
        }
        assert_eq!(
            intent(&native, 995030).await,
            ("confirmed".into(), 1, Some(995601), "done".into())
        );
        compare_rich_archived(&native, &pg, CHAT, 995601).await;
        dispatch_to(&native, &rich_nw, rich).await.unwrap();
        assert_eq!(rich_nw.count(), (1, 101));
        // Only a definitive Rich payload rejection may fall back to HTML.
        let fallback = command(995031, rich_cmd);
        for local in [&rich_nw, &rich_pw] {
            local.script(Outcome::RejectedPayload);
            local.script(Outcome::Confirmed);
        }
        dispatch_to(&pg, &rich_pw, fallback.clone()).await.unwrap();
        dispatch_to(&native, &rich_nw, fallback).await.unwrap();
        {
            let pw = rich_pw.wire.lock().unwrap();
            let nw = rich_nw.wire.lock().unwrap();
            assert_eq!(pw.requests, nw.requests);
            assert_eq!(nw.requests[1].0, "sendrichmessage");
            assert_eq!(nw.requests[2].0, "sendmessage");
        }
        assert_eq!(
            intent(&native, 995031).await,
            ("confirmed".into(), 1, Some(995602), "done".into())
        );
        // 429 on Rich itself is a known no-send. Reopen requires due time,
        // normal replay prefers Rich again, never assumes HTML delivery.
        let flood = command(995032, rich_cmd);
        rich_nw.script(Outcome::RetryAfter);
        assert!(dispatch_to(&native, &rich_nw, flood.clone()).await.is_err());
        assert_eq!(
            intent(&native, 995032).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        assert!(dispatch_to(&native, &rich_nw, flood.clone()).await.is_err());
        assert_eq!(rich_nw.count(), (4, 102));
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = selected(&projected, plan, clock.clone()).await;
        rich_nw.script(Outcome::Confirmed);
        dispatch_to(&native, &rich_nw, flood).await.unwrap();
        assert_eq!(
            intent(&native, 995032).await,
            ("confirmed".into(), 2, Some(995603), "done".into())
        );
        // Malformed accepted Rich and accepted ID0 never fall back or retry.
        for (id, outcome, terminal) in [
            (995033, Outcome::Unknown, "unknown"),
            (995034, Outcome::IdZero, "accepted_unaddressable"),
        ] {
            let p = command(id, rich_cmd);
            rich_nw.script(outcome);
            assert!(dispatch_to(&native, &rich_nw, p.clone()).await.is_err());
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let count = rich_nw.count();
            dispatch_to(&native, &rich_nw, p).await.unwrap();
            assert_eq!(rich_nw.count(), count);
        }
        assert_eq!(rich_nw.count(), (7, 105));
        assert!(rich_nw.wire.lock().unwrap().script.is_empty());
        // Period rankings use real parser duration units, not an all-time
        // approximation. Actual PG now differs slightly from the injected
        // native deadline clock, so wire corpus stays away from boundaries;
        // exact boundary parity is verified separately with shared bounds.
        let period_nw = Local::start().await;
        let period_pw = Local::start().await;
        for local in [&period_nw, &period_pw] {
            local.wire.lock().unwrap().accepted = 200;
        }
        let end = clock.load(Ordering::SeqCst);
        // Earlier topword comparisons deliberately use a unique lexical term
        // on the imported history. Rolling aggregate comparisons cannot
        // compare different prior corpora. Retain every existing row but
        // move the disposable fixture's prior arrivals outside all tested
        // windows, on both backends. Original actual source stays pinned.
        let prior = DateTime::<Utc>::from_timestamp(end - 365 * 86400, 0).unwrap();
        sqlx::query("UPDATE telegram_messages SET created_at=$2 WHERE chat_id=$1")
            .bind(CHAT)
            .bind(prior)
            .execute(pg.require_postgres_pool().unwrap())
            .await
            .unwrap();
        {
            let db = native.native_archive_database().unwrap();
            let c = db.connect().unwrap();
            let at = crate::db::turso_time::canonical_timestamp(prior);
            c.execute(
                "UPDATE telegram_messages SET created_at=?2 WHERE chat_id=?1",
                (CHAT, at),
            )
            .await
            .unwrap();
        }
        for (id, user, age) in [
            (995040, 995101, 3600),
            (995041, 995101, 7200),
            (995042, 995102, 4 * 86400),
            (995043, 995103, 20 * 86400),
            (995044, 995104, 40 * 86400),
        ] {
            let mut input = message(id, user, "synthetic rolling ranking");
            input["message"]["date"] = json!(end - age);
            dispatch_to(&pg, &period_pw, input.clone()).await.unwrap();
            dispatch_to(&native, &period_nw, input).await.unwrap();
            historical_arrival(&native, &pg, CHAT, id, end - age).await;
        }
        for (offset, unit) in ["1d", "1w", "1m", "2W", "30d"].iter().enumerate() {
            let id = 995050 + i64::try_from(offset).unwrap();
            let mut query = command(id, &format!("/topmsg {unit} -p"));
            query["message"]["date"] = json!(end - 600);
            period_pw.script(Outcome::Confirmed);
            period_nw.script(Outcome::Confirmed);
            dispatch_to(&pg, &period_pw, query.clone()).await.unwrap();
            dispatch_to(&native, &period_nw, query.clone())
                .await
                .unwrap();
            assert_eq!(
                period_pw.wire.lock().unwrap().requests,
                period_nw.wire.lock().unwrap().requests
            );
            assert_eq!(
                intent(&native, id).await,
                (
                    "confirmed".into(),
                    1,
                    Some(995701 + i64::try_from(offset).unwrap()),
                    "done".into()
                )
            );
            dispatch_to(&native, &period_nw, query).await.unwrap();
            assert_eq!(period_nw.count(), (offset + 1, 201 + offset));
        }
        for (offset, text) in ["/topmsg 0d -p", "/topmsg 65535m -p", "/topmsg 1d -p -e"]
            .iter()
            .enumerate()
        {
            assert!(
                dispatch_to(
                    &native,
                    &period_nw,
                    command(995060 + i64::try_from(offset).unwrap(), text)
                )
                .await
                .is_err()
            );
        }
        assert_eq!(period_nw.count(), (5, 205));
        // Actual default Rich period ranking uses real table and expandable
        // details payloads, not the topword's simple heading/list or HTML.
        let table_nw = Local::start().await;
        let table_pw = Local::start().await;
        for local in [&table_nw, &table_pw] {
            local.wire.lock().unwrap().accepted = 300;
        }
        for (offset, unit) in ["1d", "1w", "1m", "2W", "30d"].iter().enumerate() {
            let id = 995090 + i64::try_from(offset).unwrap();
            let mut query = command(id, &format!("/topmsg {unit}"));
            query["message"]["date"] = json!(end - 600);
            table_nw.script(Outcome::Confirmed);
            table_pw.script(Outcome::Confirmed);
            dispatch_to(&pg, &table_pw, query.clone()).await.unwrap();
            dispatch_to(&native, &table_nw, query.clone())
                .await
                .unwrap();
            {
                let a = table_pw.wire.lock().unwrap();
                let b = table_nw.wire.lock().unwrap();
                assert_eq!(a.requests, b.requests);
                let (method, body) = &b.requests[offset];
                assert_eq!(method, "sendrichmessage");
                let html = body["rich_message"]["html"].as_str().unwrap();
                assert!(
                    html.contains("<table bordered striped>")
                        && html.contains("<details><summary>")
                );
            }
            let message = 995801 + i64::try_from(offset).unwrap();
            assert_eq!(
                intent(&native, id).await,
                ("confirmed".into(), 1, Some(message), "done".into())
            );
            let raw = compare_rich_archived(&native, &pg, CHAT, message).await;
            assert_eq!(raw["rich_message"]["blocks"][2]["type"], "table");
            assert_eq!(
                raw["rich_message"]["blocks"][2]["cells"][0][0]["is_header"],
                true
            );
            assert_eq!(
                raw["rich_message"]["blocks"][2]["cells"][1][1]["text"]["type"],
                "url"
            );
            assert_eq!(
                raw["rich_message"]["blocks"][2]["cells"][1][2]["text"]["type"],
                "bold"
            );
            assert_eq!(raw["rich_message"]["blocks"][3]["type"], "details");
            assert_eq!(
                raw["rich_message"]["blocks"][3]["blocks"][0]["type"],
                "table"
            );
            dispatch_to(&native, &table_nw, query).await.unwrap();
            assert_eq!(table_nw.count(), (offset + 1, 301 + offset));
        }
        // Both rich table and ordinary HTML table are explicitly rejected;
        // existing transport can make one final plain accepted request only.
        let fallback = command(995095, "/topmsg 1w");
        for local in [&table_nw, &table_pw] {
            local.script(Outcome::RejectedPayload);
            local.script(Outcome::RejectedPayload);
            local.script(Outcome::Confirmed);
        }
        dispatch_to(&pg, &table_pw, fallback.clone()).await.unwrap();
        dispatch_to(&native, &table_nw, fallback).await.unwrap();
        {
            let a = table_pw.wire.lock().unwrap();
            let b = table_nw.wire.lock().unwrap();
            assert_eq!(a.requests, b.requests);
            assert_eq!(b.requests[5].0, "sendrichmessage");
            assert_eq!(b.requests[6].0, "sendmessage");
            assert!(b.requests[6].1["text"].as_str().unwrap().contains("<table"));
            assert_eq!(b.requests[7].0, "sendmessage");
            assert!(!b.requests[7].1["text"].as_str().unwrap().contains("<table"));
        }
        assert_eq!(
            intent(&native, 995095).await,
            ("confirmed".into(), 1, Some(995806), "done".into())
        );
        assert_eq!(table_nw.count(), (8, 306));
        // Chat editorial stats exercise actual shared typed data, existing
        // HTML renderer and best-effort member count. Imported/off-route
        // history remains present, but earlier events are outside the
        // current synthetic period on both copies.
        let chat_nw = Local::start().await;
        let chat_pw = Local::start().await;
        for local in [&chat_nw, &chat_pw] {
            local.wire.lock().unwrap().accepted = 400;
        }
        let prior = DateTime::<Utc>::from_timestamp(end - 365 * 86400, 0).unwrap();
        for table in [
            "telegram_message_reactions",
            "telegram_message_reaction_counts",
            "telegram_chat_member_events",
        ] {
            // Fixed test-only table list, both disposable fixtures.
            let sql = format!("UPDATE {table} SET event_at=$2 WHERE chat_id=$1");
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(CHAT)
                .bind(prior)
                .execute(pg.require_postgres_pool().unwrap())
                .await
                .unwrap();
            let db = native.native_archive_database().unwrap();
            let c = db.connect().unwrap();
            c.execute(
                &format!("UPDATE {table} SET event_at=?2 WHERE chat_id=?1"),
                (CHAT, crate::db::turso_time::canonical_timestamp(prior)),
            )
            .await
            .unwrap();
        }
        let chat = json!({"id":CHAT,"type":"supergroup","title":"fixture"});
        let user = json!({"id":995101,"is_bot":false,"first_name":"Fixture 995101","username":"fixture_user_995101"});
        let user2 = json!({"id":995102,"is_bot":false,"first_name":"Fixture 995102","username":"fixture_user_995102"});
        let event_date = end - 600;
        for payload in [
            json!({"update_id":996000,"message_reaction":{"chat":chat,"message_id":995040,"user":user,"date":event_date,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"fixture_custom"}]}}),
            json!({"update_id":996001,"message_reaction_count":{"chat":chat,"message_id":995040,"date":event_date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]}}),
            json!({"update_id":996002,"chat_member":{"chat":chat,"from":user,"date":event_date,"old_chat_member":{"status":"left","user":user2},"new_chat_member":{"status":"member","user":user2}}}),
        ] {
            dispatch_to(&pg, &chat_pw, payload.clone()).await.unwrap();
            dispatch_to(&native, &chat_nw, payload).await.unwrap();
        }
        for (offset, period) in [
            crate::features::stats::types::StatsPeriod::Day,
            crate::features::stats::types::StatsPeriod::Week,
            crate::features::stats::types::StatsPeriod::Month,
        ]
        .into_iter()
        .enumerate()
        {
            let window = crate::features::stats::turso_chat::editorial_window(
                DateTime::from_timestamp(end, 0).unwrap(),
                period,
            )
            .unwrap();
            let oracle = crate::features::stats::service::chat_stats_report_data_at(
                pg.require_postgres_pool().unwrap(),
                CHAT,
                period,
                false,
                window,
            )
            .await
            .unwrap();
            let actual = native
                .native_topword
                .as_ref()
                .unwrap()
                .chat_stats(CHAT, period)
                .await
                .unwrap();
            let strings = crate::features::stats::strings::StatsStrings::russian();
            let time = &native.render_time;
            assert_eq!(
                crate::features::stats::render_html::chat_stats(&actual, time, &strings),
                crate::features::stats::render_html::chat_stats(&oracle, time, &strings)
            );
            assert_eq!(
                crate::features::stats::render_rich::chat_stats(&actual, CHAT, time, &strings),
                crate::features::stats::render_rich::chat_stats(&oracle, CHAT, time, &strings)
            );
            assert_eq!(actual.reaction_sentiment, oracle.reaction_sentiment);
            let summary_values = |s: &crate::features::stats::types::ChatStatsSummary| {
                (
                    s.start_at,
                    [
                        s.messages,
                        s.active_users,
                        s.replies,
                        s.links,
                        s.media,
                        s.channel_posts,
                        s.reaction_additions,
                        s.messages_with_reaction_count_update,
                        s.joins,
                        s.leaves,
                    ],
                    [s.bot_comments, s.replies_to_bot, s.bot_comment_reactions],
                )
            };
            assert_eq!(
                summary_values(&actual.summary),
                summary_values(&oracle.summary)
            );
            let top_values = |data: &crate::features::stats::types::ChatStatsReportData| {
                data.top_users
                    .iter()
                    .map(|u| {
                        json!([
                            u.user.user_id,
                            u.user.display_name,
                            u.username,
                            u.messages,
                            u.replies,
                            u.links,
                            u.media,
                            u.user.status,
                            u.user.is_present,
                            u.user.is_admin
                        ])
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(top_values(&actual), top_values(&oracle));
            assert_eq!(
                actual
                    .daily_active
                    .iter()
                    .map(|d| (d.day, d.users))
                    .collect::<Vec<_>>(),
                oracle
                    .daily_active
                    .iter()
                    .map(|d| (d.day, d.users))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                (
                    actual.retention.d1,
                    actual.retention.d7,
                    actual.retention.d30
                ),
                (
                    oracle.retention.d1,
                    oracle.retention.d7,
                    oracle.retention.d30
                )
            );
            assert_eq!(actual.summary.bot_comments, None);
            assert!(actual.attraction.is_none());
            let text = ["/stats_day -p", "/stats_week -p", "/stats_month -p"][offset];
            let input = command(996010 + offset as i64, text);
            for local in [&chat_nw, &chat_pw] {
                local
                    .wire
                    .lock()
                    .unwrap()
                    .member_script
                    .push_back(if offset == 1 { None } else { Some(1234) });
                local.script(Outcome::Confirmed);
            }
            dispatch_to(&pg, &chat_pw, input.clone()).await.unwrap();
            dispatch_to(&native, &chat_nw, input.clone()).await.unwrap();
            assert_eq!(
                chat_pw.wire.lock().unwrap().requests,
                chat_nw.wire.lock().unwrap().requests
            );
            assert_eq!(
                intent(&native, 996010 + offset as i64).await,
                (
                    "confirmed".into(),
                    1,
                    Some(995901 + offset as i64),
                    "done".into()
                )
            );
            dispatch_to(&native, &chat_nw, input).await.unwrap();
            assert_eq!(chat_nw.wire.lock().unwrap().member_queries, offset + 1);
        }
        let status = command(996013, "/status week -p");
        for local in [&chat_nw, &chat_pw] {
            local
                .wire
                .lock()
                .unwrap()
                .member_script
                .push_back(Some(1234));
            local.script(Outcome::Confirmed);
        }
        dispatch_to(&pg, &chat_pw, status.clone()).await.unwrap();
        dispatch_to(&native, &chat_nw, status).await.unwrap();
        assert_eq!(
            chat_pw.wire.lock().unwrap().requests,
            chat_nw.wire.lock().unwrap().requests
        );
        assert_eq!(
            intent(&native, 996013).await,
            ("confirmed".into(), 1, Some(995904), "done".into())
        );
        assert!(
            dispatch_to(&native, &chat_nw, command(996015, "/status week -p -e"))
                .await
                .is_err()
        );
        assert_eq!(chat_nw.wire.lock().unwrap().member_queries, 4);
        assert_eq!(chat_nw.count(), (4, 404));
        // Default Rich ChatStats is the same report model and prepared
        // member lookup, with actual nested table/date-time/link projection.
        let rich_chat_nw = Local::start().await;
        let rich_chat_pw = Local::start().await;
        for local in [&rich_chat_nw, &rich_chat_pw] {
            local.wire.lock().unwrap().accepted = 500;
        }
        for (offset, route) in ["/stats_day", "/stats_week", "/stats_month", "/status week"]
            .iter()
            .enumerate()
        {
            let id = 996020 + offset as i64;
            let input = command(id, route);
            for local in [&rich_chat_nw, &rich_chat_pw] {
                local
                    .wire
                    .lock()
                    .unwrap()
                    .member_script
                    .push_back(if offset == 1 { None } else { Some(1234) });
                local.script(Outcome::Confirmed);
            }
            dispatch_to(&pg, &rich_chat_pw, input.clone())
                .await
                .unwrap();
            dispatch_to(&native, &rich_chat_nw, input.clone())
                .await
                .unwrap();
            {
                let a = rich_chat_pw.wire.lock().unwrap();
                let b = rich_chat_nw.wire.lock().unwrap();
                assert_eq!(a.requests, b.requests);
                let (method, body) = &b.requests[offset];
                assert_eq!(method, "sendrichmessage");
                let html = body["rich_message"]["html"].as_str().unwrap();
                assert!(
                    html.contains("<tg-time unix=")
                        && html.contains("<details open><summary>")
                        && html.contains("<table bordered striped>")
                );
                assert_eq!(a.member_queries, b.member_queries);
                assert_eq!(b.member_queries, offset + 1);
            }
            let message = 996001 + offset as i64;
            assert_eq!(
                intent(&native, id).await,
                ("confirmed".into(), 1, Some(message), "done".into())
            );
            let raw = compare_rich_archived(&native, &pg, CHAT, message).await;
            assert_eq!(raw["rich_message"]["blocks"][1]["type"], "details");
            assert_eq!(raw["rich_message"]["blocks"][1]["is_open"], true);
            let summary = &raw["rich_message"]["blocks"][1]["blocks"][0];
            assert_eq!(summary["type"], "table");
            assert_eq!(summary["cells"][0][1]["text"]["type"], "date_time");
            assert!(
                summary["cells"][0][1]["text"]["unix_time"]
                    .as_i64()
                    .is_some()
            );
            let user = &raw["rich_message"]["blocks"][2]["blocks"][0];
            assert_eq!(user["type"], "details");
            assert_eq!(user["blocks"][0]["type"], "table");
            assert!(
                user["summary"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|node| node["type"] == "url")
            );
            dispatch_to(&native, &rich_chat_nw, input).await.unwrap();
            assert_eq!(rich_chat_nw.wire.lock().unwrap().member_queries, offset + 1);
            assert_eq!(rich_chat_nw.count(), (offset + 1, 501 + offset));
        }
        // Both rich and ordinary HTML table markup explicitly rejected;
        // existing fallback accepts only one final plain delivery.
        let fallback = command(996024, "/status month");
        for local in [&rich_chat_nw, &rich_chat_pw] {
            local
                .wire
                .lock()
                .unwrap()
                .member_script
                .push_back(Some(1234));
            local.script(Outcome::RejectedPayload);
            local.script(Outcome::RejectedPayload);
            local.script(Outcome::Confirmed);
        }
        dispatch_to(&pg, &rich_chat_pw, fallback.clone())
            .await
            .unwrap();
        dispatch_to(&native, &rich_chat_nw, fallback).await.unwrap();
        {
            let a = rich_chat_pw.wire.lock().unwrap();
            let b = rich_chat_nw.wire.lock().unwrap();
            assert_eq!(a.requests, b.requests);
            assert_eq!(b.requests[4].0, "sendrichmessage");
            assert_eq!(b.requests[5].0, "sendmessage");
            assert!(b.requests[5].1["text"].as_str().unwrap().contains("<table"));
            assert_eq!(b.requests[6].0, "sendmessage");
            assert!(!b.requests[6].1["text"].as_str().unwrap().contains("<table"));
        }
        assert_eq!(
            intent(&native, 996024).await,
            ("confirmed".into(), 1, Some(996005), "done".into())
        );
        assert_eq!(rich_chat_nw.count(), (7, 505));
        assert_eq!(rich_chat_nw.wire.lock().unwrap().member_queries, 5);
        // Verify exact left-inclusive/right-exclusive boundaries at sampled
        // native clock against the actual PG query at those SAME bounds.
        let period = crate::features::stats::types::RankingLookback::from_days(1).unwrap();
        for (i, date) in [end - 86401, end - 86400, end - 1, end, end + 1]
            .into_iter()
            .enumerate()
        {
            let mut input = message(
                995070 + i as i64,
                995201 + i as i64,
                "synthetic rolling boundary",
            );
            input["message"]["date"] = json!(date);
            dispatch_to(&pg, &period_pw, input.clone()).await.unwrap();
            dispatch_to(&native, &period_nw, input).await.unwrap();
            historical_arrival(&native, &pg, CHAT, 995070 + i as i64, date).await;
        }
        let stage = native.native_topword.as_ref().unwrap();
        let window = crate::features::stats::types::ReportWindow::new(
            DateTime::from_timestamp(end - 86400, 0).unwrap(),
            DateTime::from_timestamp(end, 0).unwrap(),
            0,
        );
        let oracle = crate::features::stats::repo::top_message_users_in_window(
            pg.require_postgres_pool().unwrap(),
            CHAT,
            100,
            window,
        )
        .await
        .unwrap();
        let current = stage.ranked_period_rows(CHAT, period, 100).await.unwrap();
        assert_eq!(current, oracle);
        for (id, included) in [
            (995201, false),
            (995202, true),
            (995203, true),
            (995204, false),
            (995205, false),
        ] {
            assert_eq!(current.iter().any(|r| r.user_id == id), included);
        }
        // The same reply-intent fence applies to a known safe retry or an
        // uncertain transport; no repeated send after ambiguous acceptance.
        let mut retry = command(995080, "/topmsg 2d -p");
        retry["message"]["date"] = json!(end - 600);
        period_nw.script(Outcome::RetryAfter);
        assert!(
            dispatch_to(&native, &period_nw, retry.clone())
                .await
                .is_err()
        );
        assert_eq!(
            intent(&native, 995080).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = selected(&projected, plan, clock.clone()).await;
        period_nw.script(Outcome::Confirmed);
        dispatch_to(&native, &period_nw, retry).await.unwrap();
        assert_eq!(
            intent(&native, 995080).await,
            ("confirmed".into(), 2, Some(995706), "done".into())
        );
        let uncertain = command(995081, "/topmsg 2d -p");
        period_nw.script(Outcome::Unknown);
        assert!(
            dispatch_to(&native, &period_nw, uncertain.clone())
                .await
                .is_err()
        );
        assert_eq!(
            intent(&native, 995081).await,
            ("unknown".into(), 1, None, "dead".into())
        );
        let count = period_nw.count();
        dispatch_to(&native, &period_nw, uncertain).await.unwrap();
        assert_eq!(period_nw.count(), count);
        // Rich table known-429 remains retriable after reopen. Unknown and
        // unaddressable accepted receipts cannot trigger HTML/plain fallback.
        let flood = command(995096, "/topmsg 2d");
        table_nw.script(Outcome::RetryAfter);
        assert!(
            dispatch_to(&native, &table_nw, flood.clone())
                .await
                .is_err()
        );
        assert_eq!(
            intent(&native, 995096).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        assert!(
            dispatch_to(&native, &table_nw, flood.clone())
                .await
                .is_err()
        );
        assert_eq!(table_nw.count(), (9, 306));
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = selected(&projected, plan, clock.clone()).await;
        table_nw.script(Outcome::Confirmed);
        dispatch_to(&native, &table_nw, flood).await.unwrap();
        assert_eq!(
            intent(&native, 995096).await,
            ("confirmed".into(), 2, Some(995807), "done".into())
        );
        for (id, outcome, terminal) in [
            (995097, Outcome::Unknown, "unknown"),
            (995098, Outcome::IdZero, "accepted_unaddressable"),
        ] {
            let command = command(id, "/topmsg 2d");
            table_nw.script(outcome);
            assert!(
                dispatch_to(&native, &table_nw, command.clone())
                    .await
                    .is_err()
            );
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let count = table_nw.count();
            dispatch_to(&native, &table_nw, command).await.unwrap();
            assert_eq!(table_nw.count(), count);
        }
        assert_eq!(table_nw.count(), (12, 309));
        assert!(table_nw.wire.lock().unwrap().script.is_empty());
        let flood = command(996025, "/status day");
        rich_chat_nw
            .wire
            .lock()
            .unwrap()
            .member_script
            .push_back(Some(1234));
        rich_chat_nw.script(Outcome::RetryAfter);
        assert!(
            dispatch_to(&native, &rich_chat_nw, flood.clone())
                .await
                .is_err()
        );
        assert_eq!(
            intent(&native, 996025).await,
            ("prepared".into(), 1, None, "pending".into())
        );
        assert!(
            dispatch_to(&native, &rich_chat_nw, flood.clone())
                .await
                .is_err()
        );
        assert_eq!(rich_chat_nw.count(), (8, 505));
        assert_eq!(rich_chat_nw.wire.lock().unwrap().member_queries, 6);
        drop(native);
        clock.fetch_add(121, Ordering::SeqCst);
        native = selected(&projected, plan, clock.clone()).await;
        rich_chat_nw
            .wire
            .lock()
            .unwrap()
            .member_script
            .push_back(Some(1234));
        rich_chat_nw.script(Outcome::Confirmed);
        dispatch_to(&native, &rich_chat_nw, flood).await.unwrap();
        assert_eq!(
            intent(&native, 996025).await,
            ("confirmed".into(), 2, Some(996006), "done".into())
        );
        for (id, outcome, terminal) in [
            (996026, Outcome::Unknown, "unknown"),
            (996027, Outcome::IdZero, "accepted_unaddressable"),
        ] {
            let input = command(id, "/status day");
            rich_chat_nw
                .wire
                .lock()
                .unwrap()
                .member_script
                .push_back(Some(1234));
            rich_chat_nw.script(outcome);
            assert!(
                dispatch_to(&native, &rich_chat_nw, input.clone())
                    .await
                    .is_err()
            );
            assert_eq!(
                intent(&native, id).await,
                (terminal.into(), 1, None, "dead".into())
            );
            let count = rich_chat_nw.count();
            let members = rich_chat_nw.wire.lock().unwrap().member_queries;
            dispatch_to(&native, &rich_chat_nw, input).await.unwrap();
            assert_eq!(rich_chat_nw.count(), count);
            assert_eq!(rich_chat_nw.wire.lock().unwrap().member_queries, members);
        }
        assert_eq!(rich_chat_nw.count(), (11, 508));
        assert_eq!(rich_chat_nw.wire.lock().unwrap().member_queries, 9);
        assert!(rich_chat_nw.wire.lock().unwrap().script.is_empty());
        assert_eq!(
            [
                hash(&source),
                hash(&wal(&source)),
                hash(&activated),
                hash(&wal(&activated))
            ],
            expected_hashes
        );
    }
}
