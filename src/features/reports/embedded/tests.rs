//! Actual local HTTP and independent PG/Turso report repository fixtures.
use super::*;
use crate::telegram::test_wire::wire_body;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Mutex as StdMutex,
        atomic::{AtomicI64, Ordering},
    },
};

const CHAT: i64 = -1004242;
const ADMIN_A: i64 = 9001;
const ADMIN_B: i64 = 9002;
const TARGET: i64 = 7002;
const TEXT: &str = "Synthetic report payload <safe> & reason";
#[derive(Clone, Copy)]
enum Outcome {
    Confirmed,
    RejectedPayload,
    RetryAfter,
    UnknownAfterAcceptance,
    AcceptedUnaddressable,
    WrongReceiptChat,
    AcceptedHoldReply,
}
#[derive(Default)]
struct Wire {
    script: VecDeque<Outcome>,
    requests: Vec<(String, Value)>,
    accepted: Vec<(i64, i32)>,
    release_reply: Arc<tokio::sync::Notify>,
}
struct Loopback {
    url: url::Url,
    wire: Arc<StdMutex<Wire>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Loopback {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Loopback {
    async fn start() -> Self {
        let wire = Arc::new(StdMutex::new(Wire::default()));
        let router = Router::new()
            .route("/{token}/{method}", post(telegram))
            .with_state(wire.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            url: format!("http://{addr}/").parse().unwrap(),
            wire,
            task,
        }
    }
    fn bot(&self) -> Bot {
        Bot::with_client(
            "123456:REPORT_FIXTURE",
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        )
        .set_api_url(self.url.clone())
    }
    fn script(&self, cases: &[Outcome]) {
        self.wire
            .lock()
            .unwrap()
            .script
            .extend(cases.iter().copied());
    }
    fn counts(&self) -> (usize, usize) {
        let w = self.wire.lock().unwrap();
        (w.requests.len(), w.accepted.len())
    }
}
async fn telegram(
    AxumPath((token, method)): AxumPath<(String, String)>,
    State(wire): State<Arc<StdMutex<Wire>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    assert_eq!(token, "bot123456:REPORT_FIXTURE");
    let method = method.to_ascii_lowercase();
    assert!(matches!(method.as_str(), "sendrichmessage" | "sendmessage"));
    let body = wire_body(&headers, &body);
    let chat = body["chat_id"].as_i64().unwrap();
    assert!(
        matches!(chat, ADMIN_A | ADMIN_B),
        "report recipient must be private fixture admin"
    );
    let controls = body["reply_markup"].to_string();
    assert!(
        controls.contains("report:")
            && controls.contains(":accept")
            && controls.contains(":reject")
    );
    if method == "sendrichmessage" {
        assert!(body["rich_message"].to_string().contains("Новый репорт"));
    } else {
        assert!(body["text"].as_str().unwrap().contains("Новый репорт"));
    }
    let (response, hold) = {
        let mut w = wire.lock().unwrap();
        w.requests.push((method, body));
        match w.script.pop_front().expect("unexpected report Telegram send") {
            Outcome::RejectedPayload=>((StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}))).into_response(),None),
            Outcome::RetryAfter=>((StatusCode::TOO_MANY_REQUESTS,Json(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response(),None),
            case=>{
                let id=if matches!(case,Outcome::AcceptedUnaddressable){0}else{700000+i32::try_from(w.accepted.len()).unwrap()+1};w.accepted.push((chat,id));
                let receipt_chat=if matches!(case,Outcome::WrongReceiptChat){chat+10}else{chat};
                if matches!(case,Outcome::UnknownAfterAcceptance){((StatusCode::OK,"{accepted-unparseable").into_response(),None)} else {
                    let hold=matches!(case,Outcome::AcceptedHoldReply).then(||w.release_reply.clone());
                    (Json(json!({"ok":true,"result":{"message_id":id,"date":1767225600,"chat":{"id":receipt_chat,"type":"private","first_name":"fixture admin"},"from":{"id":123456,"is_bot":true,"first_name":"fixture bot"},"text":"fixture report"}})).into_response(),hold)
                }
            }
        }
    };
    if let Some(release) = hold {
        release.notified().await;
    }
    response
}

fn target(mid: i32, reporter: i64) -> ReportTarget {
    ReportTarget {
        chat_id: CHAT,
        message_id: mid,
        reporter_user_id: reporter,
        reported_user_id: TARGET,
        reason: "fixture reason".into(),
        target_text: Some(TEXT.into()),
        target_media: "текст".into(),
        target_reply_to_message_id: Some(10),
        target_created_at: DateTime::parse_from_rfc3339("2026-01-01T02:00:00.123456+02:00")
            .unwrap()
            .with_timezone(&Utc),
        reporter_snapshot: json!({"first_name":"Fixture reporter","exact":9007199254740993i64}),
        target_snapshot: json!({"first_name":"Fixture target","is_bot":false}),
    }
}
#[derive(Debug, PartialEq, Eq)]
struct DeliveryState {
    status: String,
    attempts: i32,
    message_id: Option<i32>,
    kind: Option<String>,
    lease: bool,
    report_status: String,
    delay: i64,
}
trait Harness {
    type Repo: ReportDeliveryRepository + Send + 'static;
    fn worker_repo(&self) -> Arc<Self::Repo>;
    fn start_worker(&self, supervisor: &mut WorkerSupervisor, bot: Bot);
    fn repo(&self) -> &Self::Repo;
    async fn advance(&mut self, seconds: i64);
    async fn state(&self, report: i64, admin: i64) -> DeliveryState;
    async fn status(&self, report: i64) -> String;
    async fn set_attempts(&self, report: i64, admin: i64, attempts: i32);
    async fn reopen(&mut self);
}
async fn create(h: &impl Harness, mid: i32, reporter: i64, admins: &[i64]) -> i64 {
    let ReportCreation::Created(id) = h
        .repo()
        .create(&target(mid, reporter), admins)
        .await
        .unwrap()
    else {
        panic!("expected new report")
    };
    id
}
async fn exercise(h: &mut impl Harness) -> ReportCard {
    let report = create(h, 11, 8001, &[ADMIN_A, ADMIN_B]).await;
    assert_eq!(
        h.repo()
            .create(&target(11, 8001), &[ADMIN_B])
            .await
            .unwrap(),
        ReportCreation::AlreadyExists(report)
    );
    assert_eq!(
        h.repo()
            .create(&target(12, 8001), &[ADMIN_A])
            .await
            .unwrap(),
        ReportCreation::RateLimited
    );
    let card = h.repo().load(report).await.unwrap();
    assert_eq!(card.target_created_at, target(11, 8001).target_created_at);
    assert_eq!(
        card.reporter_snapshot["exact"].as_i64(),
        Some(9007199254740993)
    );
    assert_eq!(card.profile_username.as_deref(), Some("fixture_target"));
    assert_eq!(card.message_count, Some(12));
    assert_eq!(card.audit_risk_score, Some(43));
    let local = Loopback::start().await;
    let bot = local.bot();
    local.script(&[Outcome::Confirmed, Outcome::RetryAfter]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let sent = h.state(report, ADMIN_A).await;
    assert_eq!(
        (
            sent.status.as_str(),
            sent.message_id,
            sent.report_status.as_str(),
            sent.lease
        ),
        ("sent", Some(700001), "partial", false)
    );
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let retry = h.state(report, ADMIN_B).await;
    assert_eq!(
        (
            retry.status.as_str(),
            retry.attempts,
            retry.kind.as_deref(),
            retry.delay
        ),
        ("failed", 1, Some("telegram_retry_after"), 120)
    );
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    h.advance(121).await;
    local.script(&[Outcome::UnknownAfterAcceptance]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let unknown = h.state(report, ADMIN_B).await;
    assert_eq!(
        (
            unknown.status.as_str(),
            unknown.attempts,
            unknown.kind.as_deref(),
            unknown.report_status.as_str()
        ),
        (
            "delivery_unknown",
            2,
            Some("telegram_delivery_unknown"),
            "partial"
        )
    );
    assert_eq!(local.counts(), (3, 2));
    h.reopen().await;
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (3, 2));
    {
        let w = local.wire.lock().unwrap();
        assert_eq!(w.requests[0].0, "sendrichmessage");
        assert_eq!(
            w.requests[0].1["rich_message"],
            serde_json::to_value(render_report(&card)).unwrap()
        );
        assert_eq!(
            w.requests[0].1["reply_markup"],
            serde_json::to_value(render_report_keyboard(&card)).unwrap()
        );
        assert_eq!(
            w.accepted.iter().map(|(chat, _)| *chat).collect::<Vec<_>>(),
            vec![ADMIN_A, ADMIN_B]
        );
    }

    // Only confirmed payload rejections fall back rich -> HTML -> plain.
    let id = create(h, 21, 8002, &[ADMIN_A]).await;
    local.script(&[
        Outcome::RejectedPayload,
        Outcome::RejectedPayload,
        Outcome::Confirmed,
    ]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(h.status(id).await, "sent");
    assert_eq!(local.counts(), (6, 3));
    {
        let w = local.wire.lock().unwrap();
        assert_eq!(w.requests[3].0, "sendrichmessage");
        assert_eq!(w.requests[4].0, "sendmessage");
        assert_eq!(w.requests[4].1["parse_mode"], "HTML");
        assert!(w.requests[5].1.get("parse_mode").is_none());
    }
    assert!(
        h.repo()
            .create(&target(22, 8003), &[ADMIN_A, ADMIN_A])
            .await
            .is_err()
    );
    let no_recipients = create(h, 22, 8003, &[]).await;
    assert_eq!(h.status(no_recipients).await, "failed");

    // Confirmed response lost before the status transaction, including
    // reopen. Recovery must quarantine rather than send a second time.
    let id = create(h, 23, 8004, &[ADMIN_A]).await;
    let owner = h.repo().claim().await.unwrap().unwrap();
    assert_eq!(owner.report_id, id);
    let card_to_send = h.repo().load(id).await.unwrap();
    assert!(h.repo().begin_sending(&owner).await.unwrap());
    assert!(!h.repo().begin_sending(&owner).await.unwrap());
    local.script(&[Outcome::Confirmed]);
    let first = send_report_notification(&bot, ADMIN_A, &card_to_send)
        .await
        .unwrap();
    assert_eq!(h.state(id, ADMIN_A).await.status, "sending");
    h.reopen().await;
    h.advance(601).await;
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (7, 4));
    let final_state = h.state(id, ADMIN_A).await;
    assert_eq!(
        (
            final_state.status.as_str(),
            final_state.attempts,
            final_state.message_id,
            final_state.report_status.as_str()
        ),
        ("delivery_unknown", 1, None, "failed")
    );
    assert!(h.repo().mark_sent(&owner, first.id.0).await.is_err());
    h.repo()
        .mark_failed(
            &owner,
            DeliveryFailure {
                error_kind: "stale",
                retryable: false,
                delay_seconds: 0,
            },
        )
        .await
        .unwrap();
    assert_eq!(h.state(id, ADMIN_A).await, final_state);

    // Last allowed attempt: a real 429 is a refusal, but no attempts remain.
    let id = create(h, 24, 8005, &[ADMIN_A]).await;
    h.set_attempts(id, ADMIN_A, 4).await;
    local.script(&[Outcome::RetryAfter]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    h.advance(121).await;
    let exhausted = h.state(id, ADMIN_A).await;
    assert_eq!(
        (
            exhausted.status.as_str(),
            exhausted.attempts,
            exhausted.report_status.as_str(),
            exhausted.kind.as_deref()
        ),
        ("unreachable", 5, "failed", Some("telegram_retry_exhausted"))
    );
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (8, 4));

    // Safe expired pre-send claim can be retried, with stale owner fenced.
    let id = create(h, 26, 8007, &[ADMIN_A]).await;
    let stale = h.repo().claim().await.unwrap().unwrap();
    assert_eq!(stale.report_id, id);
    h.advance(601).await;
    assert!(!h.repo().begin_sending(&stale).await.unwrap());
    local.script(&[Outcome::Confirmed]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(
        (
            h.state(id, ADMIN_A).await.status.as_str(),
            h.state(id, ADMIN_A).await.attempts
        ),
        ("sent", 2)
    );
    assert!(!h.repo().begin_sending(&stale).await.unwrap());
    // Accepted without an address is not a confirmed addressable result.
    let id = create(h, 27, 8008, &[ADMIN_A]).await;
    local.script(&[Outcome::AcceptedUnaddressable]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let zero = h.state(id, ADMIN_A).await;
    assert_eq!(
        (
            zero.status.as_str(),
            zero.message_id,
            zero.kind.as_deref(),
            zero.report_status.as_str()
        ),
        (
            "accepted_unaddressable",
            None,
            Some("telegram_report_address_missing"),
            "failed"
        )
    );
    let id = create(h, 28, 8009, &[ADMIN_A]).await;
    local.script(&[Outcome::WrongReceiptChat]);
    assert!(
        process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    assert_eq!(h.state(id, ADMIN_A).await.status, "delivery_unknown");
    h.advance(601).await;
    h.reopen().await;
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let id = create(h, 29, 8010, &[ADMIN_A]).await;
    h.set_attempts(id, ADMIN_A, 4).await;
    let final_claim = h.repo().claim().await.unwrap().unwrap();
    assert_eq!(final_claim.report_id, id);
    h.advance(601).await;
    assert!(!h.repo().begin_sending(&final_claim).await.unwrap());
    assert!(
        !process_next_delivery_with_repo(&bot, h.repo())
            .await
            .unwrap()
    );
    let dead = h.state(id, ADMIN_A).await;
    assert_eq!(
        (
            dead.status.as_str(),
            dead.kind.as_deref(),
            dead.report_status.as_str()
        ),
        ("unreachable", Some("telegram_retry_exhausted"), "failed")
    );
    assert_eq!(local.counts(), (11, 7));
    assert!(local.wire.lock().unwrap().script.is_empty());
    card
}

struct PgHarness {
    pool: PgPool,
    url: String,
}
impl Harness for PgHarness {
    type Repo = PgPool;
    fn worker_repo(&self) -> Arc<PgPool> {
        Arc::new(self.pool.clone())
    }
    fn start_worker(&self, supervisor: &mut WorkerSupervisor, bot: Bot) {
        spawn_delivery_worker(supervisor, bot, self.pool.clone());
    }
    fn repo(&self) -> &PgPool {
        &self.pool
    }
    async fn advance(&mut self, s: i64) {
        // Move only disposable synthetic fixture deadlines relative to the
        // real PostgreSQL clock; no waiting on wall-clock minutes.
        sqlx::query("UPDATE telegram_report_deliveries SET next_attempt_at=next_attempt_at-($1*interval '1 second'),lease_expires_at=lease_expires_at-($1*interval '1 second')").bind(s).execute(&self.pool).await.unwrap();
        sqlx::query("UPDATE telegram_reports SET created_at=created_at-($1*interval '1 second')")
            .bind(s)
            .execute(&self.pool)
            .await
            .unwrap();
    }
    async fn state(&self, report: i64, admin: i64) -> DeliveryState {
        let r=sqlx::query("SELECT d.status,d.attempt_count,d.telegram_message_id,d.error_kind,d.lease_expires_at IS NOT NULL AS lease,r.status AS report_status,extract(epoch from d.next_attempt_at-d.updated_at)::bigint AS delay FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id WHERE d.report_id=$1 AND d.admin_user_id=$2").bind(report).bind(admin).fetch_one(&self.pool).await.unwrap();
        DeliveryState {
            status: r.get("status"),
            attempts: r.get("attempt_count"),
            message_id: r.get("telegram_message_id"),
            kind: r.get("error_kind"),
            lease: r.get("lease"),
            report_status: r.get("report_status"),
            delay: r.get("delay"),
        }
    }
    async fn status(&self, report: i64) -> String {
        sqlx::query_scalar("SELECT status FROM telegram_reports WHERE id=$1")
            .bind(report)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
    async fn set_attempts(&self, report: i64, admin: i64, attempts: i32) {
        sqlx::query("UPDATE telegram_report_deliveries SET attempt_count=$3 WHERE report_id=$1 AND admin_user_id=$2").bind(report).bind(admin).bind(attempts).execute(&self.pool).await.unwrap();
    }
    async fn reopen(&mut self) {
        self.pool.close().await;
        self.pool = PgPool::connect(&self.url).await.unwrap();
    }
}
struct NativeHarness {
    repo: Option<Arc<TursoReportRepository>>,
    path: PathBuf,
    clock: Arc<AtomicI64>,
}
async fn actual_native_repo(
    path: &Path,
    clock: Arc<AtomicI64>,
    floor: i64,
) -> TursoReportRepository {
    TursoReportRepository::open_with_clock(path, CHAT, &[ADMIN_A, ADMIN_B], floor, move || {
        DateTime::<Utc>::from_timestamp(clock.load(Ordering::SeqCst), 0).unwrap()
    })
    .await
    .unwrap()
}
impl Harness for NativeHarness {
    type Repo = TursoReportRepository;
    fn worker_repo(&self) -> Arc<Self::Repo> {
        self.repo.as_ref().unwrap().clone()
    }
    fn start_worker(&self, supervisor: &mut WorkerSupervisor, bot: Bot) {
        self.worker_repo()
            .spawn_staged_delivery_worker(supervisor, bot);
    }
    fn repo(&self) -> &Self::Repo {
        self.repo.as_deref().unwrap()
    }
    async fn advance(&mut self, s: i64) {
        self.clock.fetch_add(s, Ordering::SeqCst);
    }
    async fn state(&self, report: i64, admin: i64) -> DeliveryState {
        let c = self.repo().connect().await.unwrap();
        let mut rs=c.query("SELECT d.status,d.attempt_count,d.telegram_message_id,d.error_kind,d.lease_expires_at IS NOT NULL,r.status,d.next_attempt_at,d.updated_at FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id WHERE d.report_id=?1 AND d.admin_user_id=?2",turso::params![report,admin]).await.unwrap();
        let r = rs.next().await.unwrap().unwrap();
        let delay = parse_canonical_timestamp(&r.get::<String>(6).unwrap())
            .unwrap()
            .signed_duration_since(parse_canonical_timestamp(&r.get::<String>(7).unwrap()).unwrap())
            .num_seconds();
        DeliveryState {
            status: r.get(0).unwrap(),
            attempts: i32::try_from(r.get::<i64>(1).unwrap()).unwrap(),
            message_id: opt_i32(&r, 2).unwrap(),
            kind: r.get(3).unwrap(),
            lease: r.get::<i64>(4).unwrap() != 0,
            report_status: r.get(5).unwrap(),
            delay,
        }
    }
    async fn status(&self, report: i64) -> String {
        let c = self.repo().connect().await.unwrap();
        let mut rs = c
            .query(
                "SELECT status FROM telegram_reports WHERE id=?1",
                turso::params![report],
            )
            .await
            .unwrap();
        rs.next().await.unwrap().unwrap().get(0).unwrap()
    }
    async fn set_attempts(&self, report: i64, admin: i64, attempts: i32) {
        let c = self.repo().connect().await.unwrap();
        c.execute("UPDATE telegram_report_deliveries SET attempt_count=?3 WHERE report_id=?1 AND admin_user_id=?2",turso::params![report,admin,i64::from(attempts)]).await.unwrap();
    }
    async fn reopen(&mut self) {
        drop(self.repo.take());
        self.repo = Some(Arc::new(
            actual_native_repo(&self.path, self.clock.clone(), 0).await,
        ));
    }
}
const PROFILE_SQL: &str = "INSERT INTO telegram_user_profiles(telegram_user_id,username,first_name,last_name,is_bot,is_premium,language_code,last_seen_at,updated_at,bio,personal_channel_title,personal_channel_username,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(7002,'fixture_target','Fixture','Target',FALSE,TRUE,'ru','2026-01-01 00:00:00.123456+00:00','2026-01-01 00:00:00.123456+00:00','fixture bio','Synthetic channel','fixture_channel',TRUE,0)";
const CHAT_SQL: &str = "INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,member_status,is_admin,is_present,member_observed_at,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_reason,spam_type,spam_types,spam_profile_labels) VALUES(-1004242,7002,'2026-01-01 00:00:00.123456+00:00','2026-01-01 00:00:01+00:00',12,3,2,1,1,0,'member',FALSE,TRUE,'2026-01-01 00:00:01+00:00',FALSE,'2026-01-01 00:00:00+00:00','2026-01-01 00:00:01+00:00',TRUE,43,2,'synthetic reason','fixture','[\"fixture\"]','[\"fixture\"]')";
const AUDIT_SQL: &str = "INSERT INTO telegram_new_user_profile_audits(chat_id,telegram_user_id,analyzed_at,risk_score,risk_level,primary_risk_class,risk_labels,risk_reasons) VALUES(-1004242,7002,'2026-01-01 00:00:01.123456+00:00',43,'medium','fixture','[\"fixture\"]','[\"reason\"]')";
fn source_ddl(name: &str) -> &'static str {
    let source =
        include_str!("../../../../tools/turso-migration/real-schema/unified_snapshot_native.sql");
    let start = source.find(&format!("CREATE TABLE {name} (")).unwrap();
    let tail = &source[start..];
    let end = tail.find("\n);").unwrap() + 3;
    &tail[..end]
}
async fn prepare_native(path: &Path) -> NativeHarness {
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        for ddl in [
            NATIVE_USER_PROFILES_DDL,
            NATIVE_CHAT_USERS_DDL,
            source_ddl("moderation_decision_jobs"),
            audit_ddl().unwrap(),
        ] {
            c.execute(ddl, ()).await.unwrap();
        }
        c.execute_batch(NATIVE_REPORT_SCHEMA).await.unwrap();
        for sql in [PROFILE_SQL, CHAT_SQL, AUDIT_SQL] {
            c.execute(sql, ()).await.unwrap();
        }
    }
    let clock = Arc::new(AtomicI64::new(1767225900));
    let repo = actual_native_repo(path, clock.clone(), 0).await;
    NativeHarness {
        repo: Some(Arc::new(repo)),
        path: path.to_owned(),
        clock,
    }
}
async fn prepare_pg() -> PgHarness {
    let url = std::env::var("TEST_DATABASE_URL").expect("disposable PostgreSQL required");
    let pool = PgPool::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "poll_contract"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.telegram_reports') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    crate::db::migrate(&pool).await.unwrap();
    for sql in [PROFILE_SQL, CHAT_SQL, AUDIT_SQL] {
        sqlx::raw_sql(sql).execute(&pool).await.unwrap();
    }
    PgHarness { pool, url }
}

fn on_stack<F: std::future::Future<Output = ()> + 'static>(run: fn() -> F) {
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
#[ignore = "fresh disposable PostgreSQL actual report oracle"]
fn actual_report_pg_native_wire_differential() {
    on_stack(run_differential);
}
async fn verify_legacy_report_migration(pool: &PgPool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA fixture_report_v1; SET LOCAL search_path TO fixture_report_v1,pg_catalog;",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::raw_sql(include_str!(
        "../../../../migrations/20260828120000_telegram_reports.sql"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::raw_sql("INSERT INTO telegram_reports(id,chat_id,message_id,reporter_user_id,reported_user_id,target_created_at) SELECT i,-1004242,i,7001,7002,now() FROM generate_series(1,5)i; INSERT INTO telegram_report_deliveries(report_id,admin_user_id,status,attempt_count,lease_expires_at,telegram_message_id,error_kind) VALUES (1,9001,'processing',2,now()+interval '1 hour',NULL,NULL),(2,9001,'failed',5,NULL,NULL,'telegram_retry_after'),(3,9001,'sent',1,NULL,0,NULL),(4,9001,'sent',1,NULL,77,NULL),(5,9001,'pending',0,NULL,NULL,NULL);").execute(&mut *tx).await.unwrap();
    sqlx::raw_sql("SAVEPOINT before_report_fence;")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../../../migrations/20261222190100_report_delivery_fence.sql"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    type DeliveryRow = (i64, String, i32, Option<i32>, Option<String>, String);
    let rows: Vec<DeliveryRow>=sqlx::query_as("SELECT d.report_id,d.status,d.attempt_count,d.telegram_message_id,d.error_kind,r.status FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id ORDER BY d.report_id").fetch_all(&mut *tx).await.unwrap();
    assert_eq!(
        rows,
        vec![
            (
                1,
                "delivery_unknown".into(),
                2,
                None,
                Some("legacy_report_delivery_unknown".into()),
                "failed".into()
            ),
            (
                2,
                "unreachable".into(),
                5,
                None,
                Some("telegram_retry_exhausted".into()),
                "failed".into()
            ),
            (
                3,
                "accepted_unaddressable".into(),
                1,
                Some(0),
                Some("legacy_report_address_missing".into()),
                "failed".into()
            ),
            (4, "sent".into(), 1, Some(77), None, "sent".into()),
            (5, "pending".into(), 0, None, None, "pending".into()),
        ]
    );
    // Rollback before application activation restores legacy data and old
    // check constraint, not just the aggregate. Never downgrade after send.
    sqlx::raw_sql("ROLLBACK TO SAVEPOINT before_report_fence;")
        .execute(&mut *tx)
        .await
        .unwrap();
    let states:Vec<(String,String)>=sqlx::query_as("SELECT d.status,r.status FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id ORDER BY d.report_id").fetch_all(&mut *tx).await.unwrap();
    assert_eq!(
        states,
        vec![
            ("processing".into(), "pending".into()),
            ("failed".into(), "pending".into()),
            ("sent".into(), "pending".into()),
            ("sent".into(), "pending".into()),
            ("pending".into(), "pending".into())
        ]
    );
    let check =
        sqlx::query("UPDATE telegram_report_deliveries SET status='sending' WHERE report_id=1")
            .execute(&mut *tx)
            .await;
    assert!(check.is_err());
    tx.rollback().await.unwrap();
}
async fn run_differential() {
    let dir = tempfile::tempdir().unwrap();
    let mut pg = prepare_pg().await;
    verify_legacy_report_migration(&pg.pool).await;
    let mut native = prepare_native(&dir.path().join("report.db")).await;
    let pg_card = exercise(&mut pg).await;
    let native_card = exercise(&mut native).await;
    assert_eq!(pg_card, native_card);
    assert_eq!(
        render_report_html_fallback(&pg_card),
        render_report_html_fallback(&native_card)
    );
    assert_eq!(
        serde_json::to_value(render_report(&pg_card)).unwrap(),
        serde_json::to_value(render_report(&native_card)).unwrap()
    );
    // Actual source worker failure after a confirmed mock response but
    // before sent CAS. This is stronger than the shared dropped-ack case.
    let id = create(&pg, 25, 8006, &[ADMIN_A]).await;
    sqlx::raw_sql("CREATE FUNCTION fixture_fail_report() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='sent' THEN RAISE EXCEPTION 'fixture fail report sent CAS'; END IF; RETURN NEW; END $$; CREATE TRIGGER fixture_fail_report BEFORE UPDATE ON telegram_report_deliveries FOR EACH ROW EXECUTE FUNCTION fixture_fail_report();").execute(&pg.pool).await.unwrap();
    let local = Loopback::start().await;
    local.script(&[Outcome::Confirmed]);
    assert!(process_next_delivery(&local.bot(), &pg.pool).await.is_err());
    assert_eq!(pg.state(id, ADMIN_A).await.status, "sending");
    assert_eq!(local.counts(), (1, 1));
    sqlx::raw_sql("DROP TRIGGER fixture_fail_report ON telegram_report_deliveries; DROP FUNCTION fixture_fail_report();").execute(&pg.pool).await.unwrap();
    pg.advance(601).await;
    pg.reopen().await;
    assert!(!process_next_delivery(&local.bot(), &pg.pool).await.unwrap());
    assert_eq!(local.counts(), (1, 1));
    let state = pg.state(id, ADMIN_A).await;
    assert_eq!(
        (state.status.as_str(), state.attempts, state.message_id),
        ("delivery_unknown", 1, None)
    );

    // Fail aggregate write after the child status update. The transaction
    // must roll both back to sending, so recovery cannot duplicate.
    let aggregate = create(&pg, 30, 8011, &[ADMIN_A]).await;
    sqlx::raw_sql("CREATE FUNCTION fixture_fail_aggregate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='sent' THEN RAISE EXCEPTION 'fixture fail report aggregate'; END IF; RETURN NEW; END $$; CREATE TRIGGER fixture_fail_aggregate BEFORE UPDATE ON telegram_reports FOR EACH ROW EXECUTE FUNCTION fixture_fail_aggregate();").execute(&pg.pool).await.unwrap();
    let local = Loopback::start().await;
    local.script(&[Outcome::Confirmed]);
    assert!(process_next_delivery(&local.bot(), &pg.pool).await.is_err());
    assert_eq!(pg.state(aggregate, ADMIN_A).await.status, "sending");
    assert_eq!(pg.state(aggregate, ADMIN_A).await.report_status, "pending");
    sqlx::raw_sql("DROP TRIGGER fixture_fail_aggregate ON telegram_reports; DROP FUNCTION fixture_fail_aggregate();").execute(&pg.pool).await.unwrap();
    pg.advance(601).await;
    pg.reopen().await;
    assert!(!process_next_delivery(&local.bot(), &pg.pool).await.unwrap());
    assert_eq!(local.counts(), (1, 1));
    assert_eq!(
        pg.state(aggregate, ADMIN_A).await.status,
        "delivery_unknown"
    );
    assert_eq!(pg.state(aggregate, ADMIN_A).await.report_status, "failed");

    // Native source scope checks and true reopen from fresh connection.
    let path = native.path.clone();
    let clock = native.clock.clone();
    let other = ReportTarget {
        chat_id: CHAT - 1,
        ..target(99, 8999)
    };
    assert!(
        native
            .repo()
            .create_report(&other, &[ADMIN_A])
            .await
            .is_err()
    );
    assert!(
        native
            .repo()
            .create_report(&target(99, 8999), &[9999])
            .await
            .is_err()
    );
    // Exact deterministic inclusive boundary; production PG uses NOW().
    let boundary_reporter = 8998;
    native
        .repo()
        .create_report(&target(98, boundary_reporter), &[])
        .await
        .unwrap();
    native.advance(600).await;
    assert_eq!(
        native
            .repo()
            .create_report(&target(97, boundary_reporter), &[])
            .await
            .unwrap(),
        ReportCreation::RateLimited
    );
    native.advance(1).await;
    assert!(matches!(
        native
            .repo()
            .create_report(&target(97, boundary_reporter), &[])
            .await
            .unwrap(),
        ReportCreation::Created(_)
    ));
    drop(native);
    let reopened = actual_native_repo(&path, clock, 0).await;
    assert!(
        reopened.claim().await.unwrap().is_none(),
        "no unexpected native delivery after reopen"
    );
}
async fn wait_for_state(h: &impl Harness, report: i64, status: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if h.state(report, ADMIN_A).await.status == status {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("staged report supervisor did not reach expected state");
}
async fn scheduler_lifecycle(h: &mut impl Harness) {
    let local = Loopback::start().await;
    let first = create(h, 810, 9101, &[ADMIN_A]).await;
    local.script(&[Outcome::RetryAfter]);
    let mut supervisor = WorkerSupervisor::new();
    h.start_worker(&mut supervisor, local.bot());
    wait_for_state(h, first, "failed").await;
    supervisor.shutdown_and_drain().await;
    drop(supervisor);
    assert_eq!(local.counts(), (1, 0));
    h.advance(121).await;
    h.reopen().await;
    local.script(&[Outcome::Confirmed]);
    let mut supervisor = WorkerSupervisor::new();
    h.start_worker(&mut supervisor, local.bot());
    wait_for_state(h, first, "sent").await;
    supervisor.shutdown_and_drain().await;
    drop(supervisor);
    assert_eq!(local.counts(), (2, 1));
    assert_eq!(h.state(first, ADMIN_A).await.attempts, 2);

    // Real local HTTP accepts a notification, but deliberately withholds
    // its response until the owning supervisor task has been cancelled.
    let second = create(h, 811, 9102, &[ADMIN_A]).await;
    local.script(&[Outcome::AcceptedHoldReply]);
    let repo = h.worker_repo();
    let baseline = Arc::strong_count(&repo);
    let mut crashing = WorkerSupervisor::new();
    spawn_delivery_worker_with_repo(&mut crashing, local.bot(), repo.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while local.counts() != (3, 2) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture local acceptance before cancellation");
    assert_eq!(h.state(second, ADMIN_A).await.status, "sending");
    // Dropping the supervisor aborts JoinSet tasks, unlike graceful drain.
    drop(crashing);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while Arc::strong_count(&repo) != baseline {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled report worker released its repository");
    local.wire.lock().unwrap().release_reply.notify_one();
    drop(repo);
    h.advance(601).await;
    h.reopen().await;
    let third = create(h, 812, 9103, &[ADMIN_A]).await;
    local.script(&[Outcome::Confirmed]);
    let mut restart = WorkerSupervisor::new();
    h.start_worker(&mut restart, local.bot());
    wait_for_state(h, third, "sent").await;
    restart.shutdown_and_drain().await;
    drop(restart);
    let uncertain = h.state(second, ADMIN_A).await;
    assert_eq!(
        (
            uncertain.status.as_str(),
            uncertain.attempts,
            uncertain.message_id,
            uncertain.report_status.as_str()
        ),
        ("delivery_unknown", 1, None, "failed")
    );
    assert_eq!(local.counts(), (4, 3));
    assert!(local.wire.lock().unwrap().script.is_empty());
}
#[test]
#[ignore = "fresh disposable PG and native report supervisor local HTTP restart/cancellation fixture"]
fn actual_report_supervisor_restart_contract() {
    on_stack(run_supervisor);
}
async fn run_supervisor() {
    let dir = tempfile::tempdir().unwrap();
    let mut pg = prepare_pg().await;
    let mut native = prepare_native(&dir.path().join("report-supervisor.db")).await;
    scheduler_lifecycle(&mut pg).await;
    scheduler_lifecycle(&mut native).await;
}

#[test]
#[ignore = "actual immutable migrated report v2 source fixture, local loopback only"]
fn actual_migrated_report_v2_supervised_lifecycle() {
    on_stack(run_migrated_v2);
}
async fn report_delivery_rows(
    repo: &TursoReportRepository,
) -> std::collections::BTreeMap<(i64, i64), Vec<turso::Value>> {
    let c = repo.connect().await.unwrap();
    let mut rows = c
        .query(
            "SELECT * FROM telegram_report_deliveries ORDER BY report_id,admin_user_id",
            (),
        )
        .await
        .unwrap();
    let mut result = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let key = (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap());
        let cells = (0..row.column_count())
            .map(|i| row.get_value(i).unwrap())
            .collect();
        assert!(result.insert(key, cells).is_none());
    }
    result
}
async fn report_parent_statuses(
    repo: &TursoReportRepository,
) -> std::collections::BTreeMap<i64, String> {
    let c = repo.connect().await.unwrap();
    let mut rows = c
        .query("SELECT id,status FROM telegram_reports ORDER BY id", ())
        .await
        .unwrap();
    let mut result = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        result.insert(row.get::<i64>(0).unwrap(), row.get::<String>(1).unwrap());
    }
    result
}
async fn run_migrated_v2() {
    use sha2::{Digest, Sha256};
    let hash = |p: &Path| {
        Sha256::digest(std::fs::read(p).unwrap())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    let hashes = |source: &Path| {
        [
            hash(source),
            hash(&PathBuf::from(format!("{}-wal", source.display()))),
        ]
    };
    let copy = |source: &Path, target: &Path| {
        std::fs::copy(source, target).unwrap();
        std::fs::copy(
            format!("{}-wal", source.display()),
            format!("{}-wal", target.display()),
        )
        .unwrap();
    };
    let dir = tempfile::tempdir().unwrap();
    // Independently migrated six-table report storage artifact is not a
    // runtime fixture: strict card context requires actual read dependencies.
    let incomplete = PathBuf::from(
        std::env::var("ANATASE_REPORT_V2_FIXTURE")
            .expect("closed synthetic report-v2 artifact directory"),
    )
    .join("final-target.db");
    let incomplete_before = hashes(&incomplete);
    assert_eq!(
        incomplete_before,
        [
            "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134",
            "0ffde97205e398d9313e1f2fdc06ead6520dbf6f627190e3340a00e42de78c53"
        ]
    );
    let incomplete_copy = dir.path().join("incomplete-report-v2.db");
    copy(&incomplete, &incomplete_copy);
    let refused = TursoReportRepository::open_with_clock(
        &incomplete_copy,
        CHAT,
        &[ADMIN_A, ADMIN_B],
        8,
        || DateTime::from_timestamp(1767225900, 0).unwrap(),
    )
    .await
    .err()
    .expect("missing card context must fail closed");
    assert!(format!("{refused:#}").contains("table:telegram_user_profiles"));
    assert_eq!(hashes(&incomplete), incomplete_before);
    // Complete actual corrective fixture has *the same* authoritative
    // report rows plus actual migrated profile, chat-user and audit context.
    // Never synthesize absent DDL or import data from another source.
    let receipt_path = PathBuf::from(
        std::env::var("ANATASE_COMPOSITION_V2_RECEIPT")
            .expect("audited corrective complete fixture receipt"),
    );
    assert_eq!(
        hash(&receipt_path),
        "a9ab34a6e79aece13168bba54f7a181600a6f748b0999f83ffb48cfcd23fa3c6"
    );
    let receipt: Value = serde_json::from_slice(&std::fs::read(&receipt_path).unwrap()).unwrap();
    let pristine = PathBuf::from(receipt["source"].as_str().unwrap());
    let source = PathBuf::from(receipt["activated"].as_str().unwrap());
    let pristine_before = hashes(&pristine);
    let before = hashes(&source);
    assert_eq!(
        pristine_before,
        [
            "6f240bf2b6ae61ab21c4fc4f7ee4eafa249f9de168ea4b36b5d5e315b776d5a6",
            "01ce0b50ab16383b33b8d85aa5971ea36c0c7f1c453bc0ce287de7abd7d44c48"
        ]
    );
    assert_eq!(
        before,
        [
            "6f240bf2b6ae61ab21c4fc4f7ee4eafa249f9de168ea4b36b5d5e315b776d5a6",
            "eb20519164d3e9adb0e2ba12cd8f4e9283bdf80f54db514687d2a5475a4ba009"
        ]
    );
    let path = dir.path().join("complete-report-v2.db");
    copy(&source, &path);
    let clock = Arc::new(AtomicI64::new(1767225900)); // 00:05Z
    let repo = actual_native_repo(&path, clock.clone(), 8).await;
    let original = report_delivery_rows(&repo).await;
    assert_eq!(original.len(), 13);
    let parent_before = report_parent_statuses(&repo).await;
    assert_eq!(
        parent_before
            .iter()
            .map(|(id, status)| (*id, status.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (1, "pending"),
            (2, "partial"),
            (3, "pending"),
            (6, "failed"),
            (7, "sent"),
            (8, "pending")
        ]
    );
    assert_eq!(
        repo.load_report(1).await.unwrap().reporter_snapshot["exact"].as_i64(),
        Some(9007199254740993)
    );
    assert_eq!(
        original[&(1, 9003)][2],
        turso::Value::Text("delivery_unknown".into())
    );
    assert_eq!(original[&(1, 9003)][3], turso::Value::Integer(4));
    assert_eq!(original[&(1, 9003)][6], turso::Value::Integer(9303));
    assert_eq!(
        original[&(2, 9003)][2],
        turso::Value::Text("accepted_unaddressable".into())
    );
    assert_eq!(original[&(2, 9003)][6], turso::Value::Integer(0));
    let local = Loopback::start().await;
    local.script(&[Outcome::Confirmed]);
    assert!(
        repo.process_next_staged_delivery(&local.bot())
            .await
            .unwrap()
    );
    assert!(
        !repo
            .process_next_staged_delivery(&local.bot())
            .await
            .unwrap()
    );
    let after = report_delivery_rows(&repo).await;
    assert_eq!(after[&(1, ADMIN_B)][2], turso::Value::Text("sent".into()));
    assert_eq!(after[&(1, ADMIN_B)][6], turso::Value::Integer(700001));
    assert_eq!(after[&(8, ADMIN_A)], original[&(8, ADMIN_A)]);
    assert_eq!(local.counts(), (1, 1));
    // Imported corrected sending is active until expiry and then becomes
    // unknown; no send on reopen. Legacy rows remain bit-for-bit unchanged.
    drop(repo);
    clock.fetch_add(301, Ordering::SeqCst);
    let repo = actual_native_repo(&path, clock.clone(), 8).await;
    assert!(
        !repo
            .process_next_staged_delivery(&local.bot())
            .await
            .unwrap()
    );
    let recovered = report_delivery_rows(&repo).await;
    let mut parents = parent_before;
    parents.insert(1, "partial".into());
    parents.insert(8, "failed".into());
    assert_eq!(report_parent_statuses(&repo).await, parents);
    assert_eq!(
        recovered[&(8, ADMIN_A)][2],
        turso::Value::Text("delivery_unknown".into())
    );
    assert_eq!(recovered[&(8, ADMIN_A)][3], turso::Value::Integer(1));
    assert_eq!(local.counts(), (1, 1));
    for (key, row) in original {
        if key != (1, ADMIN_B) && key != (8, ADMIN_A) {
            assert_eq!(
                recovered[&key], row,
                "historical imported delivery changed unexpectedly {key:?}"
            );
        }
    }
    let ReportCreation::Created(id) = repo
        .create_report(&target(990001, 990001), &[ADMIN_A])
        .await
        .unwrap()
    else {
        panic!("new scoped row must be created")
    };
    assert_eq!(id, 9);
    let mut supervisor = WorkerSupervisor::new();
    let repo = Arc::new(repo);
    local.script(&[Outcome::Confirmed]);
    repo.clone()
        .spawn_staged_delivery_worker(&mut supervisor, local.bot());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if report_delivery_rows(&repo).await[&(id, ADMIN_A)][2]
                == turso::Value::Text("sent".into())
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    supervisor.shutdown_and_drain().await;
    drop(supervisor);
    drop(repo);
    let reopened = actual_native_repo(&path, clock, 8).await;
    assert_eq!(reopened.load_report(id).await.unwrap().message_id, 990001);
    assert!(
        !reopened
            .process_next_staged_delivery(&local.bot())
            .await
            .unwrap()
    );
    assert_eq!(local.counts(), (2, 2));
    assert_eq!(report_delivery_rows(&reopened).await.len(), 14);
    parents.insert(id, "sent".into());
    assert_eq!(report_parent_statuses(&reopened).await, parents);
    assert_eq!(hashes(&source), before);
    assert_eq!(hashes(&pristine), pristine_before);
    assert_eq!(hashes(&incomplete), incomplete_before);
}

#[test]
#[ignore = "closed actual unified64 floor-only synthetic artifact"]
fn actual_imported_report_repository_scope_and_floor() {
    on_stack(run_imported);
}
async fn run_imported() {
    let source = PathBuf::from(
        std::env::var("ANATASE_UNIFIED_ACTIVATED_COPY")
            .expect("synthetic floor-only activated file"),
    );
    use sha2::{Digest, Sha256};
    let source_hashes = || {
        [
            source.clone(),
            PathBuf::from(format!("{}-wal", source.display())),
        ]
        .map(|p| {
            Sha256::digest(std::fs::read(p).unwrap())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        })
    };
    let immutable_hashes = source_hashes();
    assert_eq!(
        immutable_hashes,
        [
            "34f1e7aa2a8bff38c2604c5a7150e52f779f979713ec0082d9d1b17a874ce36d",
            "bb9624675ebcfef5affd05a6f13655d0c876aacf8bb2d9b6847c02d1fb4422d5",
        ]
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reports.db");
    std::fs::copy(&source, &path).unwrap();
    std::fs::copy(
        format!("{}-wal", source.display()),
        format!("{}-wal", path.display()),
    )
    .unwrap();
    let opened =
        TursoReportRepository::open_with_clock(&path, CHAT, &[ADMIN_A, ADMIN_B], 5, || {
            DateTime::from_timestamp(1767225900, 0).unwrap()
        })
        .await;
    assert!(
        opened.is_err(),
        "legacy report schema must not be used by v2 worker"
    );
    assert_eq!(source_hashes(), immutable_hashes);
}
