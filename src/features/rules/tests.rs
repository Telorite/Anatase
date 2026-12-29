use super::{
    delivery::{MockTransport, drain_outbox},
    loader::ScopeRuleRouter,
    plan::*,
    scenarios::*,
    store::*,
};
use crate::telegram::delivery::{DeliveryEffect, DeliveryErrorKind, DeliveryFailure};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, sync::Arc};
const RULES: &str = include_str!("../../../testing/rules/rules.json");
const CASES: &str = include_str!("../../../testing/rules/cases.json");

#[test]
fn raw_updates_survive_the_pinned_transport_bridge() {
    let chat = json!({"id":-100123,"type":"supergroup","title":"Synthetic"});
    let user = json!({"id":44,"is_bot":false,"first_name":"U"});
    let message = json!({"chat":chat,"message_id":55,"from":user,"date":1700000000,"text":"x"});
    let convert = |key: &str, data: Value| {
        let raw: teloxide::types::Update =
            serde_json::from_value(json!({"update_id":1001,key:data})).unwrap();
        let bridge = serde_json::from_value(serde_json::to_value(raw).unwrap()).unwrap();
        super::ingress::normalize(&bridge, 9, 1700000100).unwrap()
    };
    assert_eq!(
        convert("message", message.clone()).event_kind,
        "message.created"
    );
    let mut edit = message.clone();
    edit["edit_date"] = json!(1700000002);
    assert_eq!(convert("edited_message", edit).occurred_at, 1700000002);
    let mut anon = message.clone();
    anon["sender_chat"] = chat.clone();
    let mut reply = message;
    reply["reply_to_message"] = anon.clone();
    assert_eq!(convert("message", anon).actor, None);
    assert_eq!(convert("message", reply).target, None);
    for (old, new, kind) in [
        ("left", "member", "member.joined"),
        ("member", "left", "member.left"),
    ] {
        let e = convert(
            "chat_member",
            json!({"chat":chat,"date":1700000000,"from":{"id":100,"is_bot":false,"first_name":"Inviter"},"old_chat_member":{"status":old,"user":user},"new_chat_member":{"status":new,"user":user}}),
        );
        assert_eq!(e.event_kind, kind);
        assert_eq!(e.actor.as_deref(), Some("44"));
    }
    let r = convert(
        "message_reaction",
        json!({"chat":chat,"date":1700000000,"message_id":55,"user":user,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]}),
    );
    assert_eq!(r.new_reactions, ["👍"]);
    assert!(r.old_reactions.is_empty());
    let aggregate = convert(
        "message_reaction_count",
        json!({"chat":chat,"date":1700000000,"message_id":55,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":10}]}),
    );
    assert!(aggregate.is_anonymous_reaction_count && aggregate.actor.is_none());
}

#[test]
fn fresh_policy_is_unconfirmed_and_binding_requires_numeric_admin() {
    assert!(!ScopePolicy::new(9, -1, "operator_name").authorized());
    let binding = |admin: &str| super::ingress::Binding {
        bot_id: 9,
        chat_id: -1,
        directory: ".".into(),
        responsible_admin: admin.into(),
        grants: vec![],
        admin_confirmed: true,
        bot_admin: false,
    };
    assert!(binding("operator_name").router().is_err());
    assert!(binding("").router().is_err());
    assert!(binding("0").router().is_err());
    assert!(binding("17").router().is_ok());
    let mut unconfirmed = binding("17");
    unconfirmed.admin_confirmed = false;
    assert!(unconfirmed.router().is_err());
}

#[test]
fn store_plan_validation_bounds_ranges() {
    let p = policy(9, -1);
    let bad: Vec<Vec<RuleAction>> = vec![
        vec![RuleAction::Mute {
            user_id: "1".into(),
            seconds: 86_401,
        }],
        vec![RuleAction::Mute {
            user_id: "1".into(),
            seconds: 0,
        }],
        vec![RuleAction::Points {
            user_id: "1".into(),
            delta: 2_000_000,
            business_key: "k".into(),
            reason: "r".into(),
        }],
        vec![RuleAction::Points {
            user_id: "1".into(),
            delta: 0,
            business_key: "k".into(),
            reason: "r".into(),
        }],
        vec![RuleAction::Points {
            user_id: "u".repeat(129),
            delta: 1,
            business_key: "k".into(),
            reason: "r".into(),
        }],
        vec![RuleAction::Schedule {
            job_key: "j".into(),
            after_seconds: 2_592_001,
            payload: serde_json::json!({}),
        }],
        vec![RuleAction::Cancel {
            job_key: "j".repeat(257),
        }],
    ];
    for plan in &bad {
        assert!(
            matches!(
                super::store::validate_plan(&p, plan),
                Err(PlanRejection::InvalidAction(_))
            ),
            "{plan:?}"
        );
    }
    let ok = vec![RuleAction::Mute {
        user_id: "1".into(),
        seconds: 86_400,
    }];
    assert!(super::store::validate_plan(&p, &ok).is_ok());
}

#[test]
fn diagnostics_mask_secret_shaped_values() {
    let masked = super::governance::mask_secrets(
        "Authorization Bearer abcdefghijklmnopqrstuvwxyz0123456789 token 110201543:AAEabcdefghijklmnopqrstuvwxyz0123 sk-live-0123456789abcdefghij plain",
    );
    assert!(!masked.contains("abcdefghijklmnopqrstuvwxyz0123456789"));
    assert!(!masked.contains("sk-live-0123456789abcdefghij"));
    assert!(masked.contains("110201543:[REDACTED]"), "{masked}");
    assert!(masked.contains("plain"));
    // Attached punctuation/quotes and assignments must not bypass masking.
    let bypass = super::governance::mask_secrets(
        "h1 \"sk-live-0123456789abcdefghij\" h2 token=0123456789abcdefghijklmnopqrstuvwxyz h3 Bearer:0123456789abcdefghijklmnopqrstuvwxyz h4 (110201543:AAEabcdefghijklmnopqrstuvwxyz0123) end",
    );
    assert!(!bypass.contains("sk-live-0123456789abcdefghij"), "{bypass}");
    assert!(
        !bypass.contains("token=0123456789abcdefghijklmnopqrstuvwxyz"),
        "{bypass}"
    );
    assert!(
        !bypass.contains("0123456789abcdefghijklmnopqrstuvwxyz"),
        "{bypass}"
    );
    assert!(!bypass.contains("110201543:AAE"), "{bypass}");
    assert!(bypass.contains("token=[REDACTED]"), "{bypass}");
    assert!(bypass.contains("h1") && bypass.contains("end"));
    let report = super::governance::format_trace_report(
        "r",
        1,
        "miss",
        &[telorite_dptree::declarative::TraceEntry {
            path: "when".into(),
            op: Some("text.eq".into()),
            outcome: telorite_dptree::declarative::TraceOutcome::Miss,
            reason: Some("Bearer 0123456789abcdefghijklmnopqrstuvwxyz".into()),
        }],
        &[],
        Some("failed Bearer 0123456789abcdefghijklmnopqrstuvwxyz"),
    );
    assert!(
        !report.contains("0123456789abcdefghijklmnopqrstuvwxyz"),
        "{report}"
    );
}

#[test]
fn catalog_and_editor_contract_dont_drift() {
    use super::registry::*;
    assert_eq!(
        generate_dts(),
        include_str!("../../../testing/rules/register.d.ts")
    );
    let registry = build_registry();
    let schema = generate_schema_json();
    assert_eq!(
        schema["operations"].as_array().unwrap().len(),
        registry.predicates().len() + registry.actions().len()
    );
    for op in CATALOG {
        let mut rule: Value = serde_json::from_str::<Value>(RULES).unwrap()[1].clone();
        let example: Value = serde_json::from_str(op.example).unwrap();
        if op.kind == "predicate" {
            rule["when"] = example;
        } else {
            rule["then"] = json!([example]);
        }
        let spec = telorite_dptree::declarative::RuleSpec::from_json_value(&rule).unwrap();
        registry.compile_rule(&spec).unwrap();
    }
}
fn dir() -> tempfile::TempDir {
    let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/test-tmp");
    fs::create_dir_all(&base).unwrap();
    tempfile::tempdir_in(base).unwrap()
}
fn policy(bot: i64, chat: i64) -> ScopePolicy {
    let mut p = ScopePolicy::new(bot, chat, "17");
    p.reconfirm_admin("17");
    p.bot_admin = true;
    p.with_grants([
        Grant::StateWrite,
        Grant::StateRead,
        Grant::Interaction,
        Grant::Review,
        Grant::Reply,
        Grant::After,
        Grant::Cancel,
        Grant::Delete,
        Grant::Points,
        Grant::PointsCompensate,
        Grant::Mute,
    ])
}
fn msg(id: impl ToString) -> NormalizedEvent {
    NormalizedEvent::message(9, -1, id.to_string(), "1", Some("цены"))
}
fn request<'a>(
    policy: &'a ScopePolicy,
    event_id: &'a str,
    plan: &'a [RuleAction],
) -> CommitRequest<'a> {
    CommitRequest {
        policy,
        event_id,
        rule_id: "a",
        revision_id: 1,
        is_stop: false,
        now: 100,
        read_set: &[],
        plan,
        timer_job_key: None,
        timer_generation: None,
    }
}
fn cases() -> Vec<(NormalizedEvent, Value)> {
    serde_json::from_str::<Vec<Value>>(CASES)
        .unwrap()
        .into_iter()
        .enumerate()
        .map(|(i, row)| {
            let input = &row["input"];
            let mut e = msg(i);
            e.text = input["text"].as_str().map(str::to_owned);
            e.topic_id = Some(input["topic"].as_str().unwrap_or("7").into());
            e.target = input["replyUser"].as_str().map(str::to_owned);
            e.reply_message_id = e.target.as_ref().map(|_| 41);
            e.occurred_at = input["at"].as_i64().unwrap_or(100);
            if input["kind"] == "edit" {
                e.event_kind = "message.edited".into();
            }
            if input["chat"] == "B" {
                e.chat_id = -2;
            }
            (e, row["want"].clone())
        })
        .collect()
}
#[tokio::test]
async fn twelve_handler_plans_before_commit_and_isolated_preview() {
    let specs = telorite_dptree::declarative::parse_rule_set_json(RULES).unwrap();
    let mut states = BTreeMap::<i64, BTreeMap<_, _>>::new();
    assert_eq!(cases().len(), 12);
    for (event, want) in cases() {
        let state = states.entry(event.chat_id).or_default();
        let result = ScopeRuleRouter::dry_run(&specs, &event, state.clone())
            .await
            .unwrap();
        assert_eq!(json!(result.planned_actions), want, "{}", event.event_id);
        if event.occurred_at == 159 {
            assert_eq!(result.cooldown_seconds["faq"], 1);
        }
        for action in result.planned_actions {
            if action[0] == "put" {
                state.insert(
                    ("faq".into(), action[1].as_str().unwrap().into()),
                    action[2].clone(),
                );
            }
        }
    }
}
#[tokio::test]
async fn atomic_reload_recovery_redelivery_and_rollback() {
    let d = dir();
    let path = d.path().join("rules.rule.json");
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let make = || ScopeRuleRouter::new(policy(9, -1), d.path());
    let router = make();
    fs::write(&path, RULES).unwrap();
    assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 1);
    let held = router.pin_snapshot().await;
    let weak = Arc::downgrade(&held);
    db.pin_event(9, -1, "retry", 1).await.unwrap();
    let tmp = d.path().join("save");
    fs::write(&tmp, RULES.replace("цены", "товар")).unwrap();
    fs::rename(tmp, &path).unwrap();
    assert_eq!(router.reload(&db).await.unwrap().active_revision, 2);
    assert!(
        router
            .dispatch_event(&db, msg("new"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        router
            .execute_snapshot(&db, held, msg("old"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(weak.upgrade().is_none());
    let mut retry = msg("retry");
    retry.occurred_at = 160;
    assert_eq!(
        router
            .dispatch_event(&db, retry.clone())
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(router.dispatch_event(&db, retry).await.unwrap().is_empty());
    fs::write(&path, "{").unwrap();
    assert!(router.reload(&db).await.is_err());
    let restored = make();
    assert_eq!(restored.startup_load(&db).await.unwrap().active_revision, 2);
    assert!(restored.status().last_error.is_some());
    fs::remove_file(path).unwrap();
    assert_eq!(restored.reload(&db).await.unwrap().rule_count, 0);
    assert!(restored.rollback_to(&db, 1).await.unwrap().pinned);
    assert_eq!(make().startup_load(&db).await.unwrap().rule_count, 3);
    assert_eq!(restored.unpin(&db).await.unwrap().rule_count, 0);
    assert_eq!(db.list_revisions(9, -1).await.unwrap().len(), 5);
    assert_eq!(db.pending_outbox(999, 20).await.unwrap().len(), 2);
}
#[tokio::test]
async fn state_is_per_rule_even_for_identical_keys_and_stop_is_durable() {
    let d = dir();
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path());
    let mut foo = serde_json::from_str::<Value>(RULES).unwrap()[2].clone();
    let mut bar = foo.clone();
    foo["id"] = json!("a");
    bar["id"] = json!("b");
    bar["flow"] = json!("stop");
    fs::write(d.path().join("a.rule.json"), json!([foo, bar]).to_string()).unwrap();
    router.reload(&db).await.unwrap();
    let p = policy(9, -1);
    db.commit_plan(request(
        &p,
        "seed",
        &[RuleAction::StatePut {
            key: "faq/7".into(),
            value: json!(900),
        }],
    ))
    .await
    .unwrap();
    let out = router.dispatch_event(&db, msg(11)).await.unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, "b");
    assert!(
        router
            .dispatch_event(&db, msg(11))
            .await
            .unwrap()
            .is_empty()
    );
    let mut req = request(&p, "11", &[]);
    req.rule_id = "c";
    assert!(matches!(
        db.commit_plan(req).await.unwrap(),
        CommitOutcome::SkippedAfterStop { .. }
    ));
    assert_eq!(
        db.read_state(9, -1, "a", "faq/7").await.unwrap().value,
        Some(json!(900))
    );
}
async fn storage_contract(db: &dyn RuleStore) {
    let mut p = policy(9, -1);
    p.grants.remove(&Grant::Reply);
    let plan = [
        RuleAction::StatePut {
            key: "k".into(),
            value: json!(1),
        },
        RuleAction::Reply { text: "a".into() },
    ];
    assert!(matches!(
        db.commit_plan(request(&p, "denied", &plan)).await.unwrap(),
        CommitOutcome::Rejected(_)
    ));
    assert_eq!(db.read_state(9, -1, "a", "k").await.unwrap().version, 0);
    p.grants.insert(Grant::Reply);
    let reads = [("k".into(), 0)];
    let mut a = request(&p, "a", &plan);
    a.read_set = &reads;
    let mut b = a.clone();
    b.event_id = "b";
    let (a, b) = tokio::join!(db.commit_plan(a), db.commit_plan(b));
    assert!(matches!(
        (a, b),
        (
            Ok(CommitOutcome::Committed { .. }),
            Err(StoreError::Conflict)
        ) | (
            Err(StoreError::Conflict),
            Ok(CommitOutcome::Committed { .. })
        )
    ));
    assert_eq!(db.read_state(10, -1, "a", "k").await.unwrap().version, 0);
    let mock = MockTransport::default();
    let failure = DeliveryFailure {
        kind: DeliveryErrorKind::RateLimited,
        retry_after_seconds: Some(10),
    };
    mock.force_next(DeliveryEffect::Rejected(failure));
    let drain = |at| drain_outbox(db, &mock, |_, _| Some(p.clone()), at, 10);
    let (x, y) = tokio::join!(drain(100), drain(100));
    assert_eq!(x.unwrap().retry_wait + y.unwrap().retry_wait, 1);
    assert_eq!(drain(109).await.unwrap().sent, 0);
    mock.force_next(DeliveryEffect::Unknown(failure));
    assert_eq!(drain(110).await.unwrap().unknown, 1);
    assert_eq!(drain(999).await.unwrap().sent, 0);
    assert_eq!(mock.recorded().len(), 2);
    let mut first = msg(40);
    first.quiz_round = Some("round".into());
    first.quiz_answer = first.text.clone();
    let mut second = first.clone();
    second.actor = Some("2".into());
    second.event_id = "41".into();
    let (x, y) = tokio::join!(run_quiz(db, &p, 1, &first), run_quiz(db, &p, 1, &second));
    let winners = [x.unwrap(), y.unwrap()]
        .into_iter()
        .filter(|o| matches!(o, CommitOutcome::Committed { .. }))
        .count();
    assert_eq!(winners, 1);
    assert_eq!(
        db.reward_balance(9, -1, "1").await.unwrap() + db.reward_balance(9, -1, "2").await.unwrap(),
        5
    );
    first.quiz_round = Some("next".into());
    first.event_id = "42".into();
    assert!(matches!(
        run_quiz(db, &p, 1, &first).await.unwrap(),
        CommitOutcome::Committed { .. }
    ));
}
#[tokio::test]
async fn sqlite_transactions() {
    storage_contract(&SqliteRuleStore::in_memory().await.unwrap()).await;
}
#[tokio::test]
async fn rate_limit_backoff_is_clamped_and_bounded() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1);
    db.commit_plan(request(
        &p,
        "rl",
        &[RuleAction::Reply { text: "hi".into() }],
    ))
    .await
    .unwrap();
    let mock = MockTransport::default();
    let failure = DeliveryFailure {
        kind: DeliveryErrorKind::RateLimited,
        retry_after_seconds: Some(999_999),
    };
    mock.force_next(DeliveryEffect::Rejected(failure));
    let stats = drain_outbox(&db, &mock, |_, _| Some(p.clone()), 100, 10)
        .await
        .unwrap();
    assert_eq!(stats.retry_wait, 1);
    // Clamped to one hour, not the requested ~11 days.
    assert!(db.pending_outbox(100 + 3599, 10).await.unwrap().is_empty());
    assert_eq!(db.pending_outbox(100 + 3600, 10).await.unwrap().len(), 1);
    // Repeated rate limiting dead-letters after the attempt budget.
    let mut now = 100 + 3600;
    for _ in 0..10 {
        mock.force_next(DeliveryEffect::Rejected(failure));
        drain_outbox(&db, &mock, |_, _| Some(p.clone()), now, 10)
            .await
            .unwrap();
        now += 3600;
    }
    let (_, delivery) = db.diagnostics(9, -1, "rl").await.unwrap();
    assert_eq!(delivery[0].status, "rejected");
    assert_eq!(
        delivery[0].last_error_kind.as_deref(),
        Some("rate_limited_exhausted")
    );
    assert!(
        db.pending_outbox(now + 10_000_000, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[cfg(feature = "rules-turso")]
#[tokio::test]
async fn turso_transactions_and_reopen() {
    use super::store_turso::TursoRuleStore;
    storage_contract(&TursoRuleStore::in_memory().await.unwrap()).await;
    // File-backed reopen keeps committed state (real embedded backend).
    let d = dir();
    let path = d.path().join("rules-turso.db");
    let path = path.to_str().unwrap().to_owned();
    {
        let db = TursoRuleStore::open(&path).await.unwrap();
        db.save_revision(9, -1, 7, "hash7", &serde_json::json!({"v": 1}), true)
            .await
            .unwrap();
        db.append_audit(
            9,
            -1,
            &AuditEntry {
                event_id: "evt-1".into(),
                rule_id: "r".into(),
                revision_id: 7,
                outcome: "committed".into(),
                reason: None,
                trace_json: serde_json::json!({"nodes": []}),
                fuel_used: Some(3),
                duration_us: Some(9),
            },
        )
        .await
        .unwrap();
    }
    let db = TursoRuleStore::open(&path).await.unwrap();
    let active = db
        .load_active_revision(9, -1)
        .await
        .unwrap()
        .expect("pinned revision");
    assert_eq!(active.revision_id, 7);
    assert!(active.is_pinned && active.is_active);
    let (audit, _) = db.diagnostics(9, -1, "evt-1").await.unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].fuel_used, Some(3));
}
#[tokio::test]
#[ignore = "requires disposable empty local PostgreSQL with RULES_TEST_DATABASE_URL"]
async fn pg_transactions() {
    let url = std::env::var("RULES_TEST_DATABASE_URL").unwrap();
    let (port, name) = url
        .strip_prefix("postgres://postgres@127.0.0.1:")
        .unwrap()
        .split_once('/')
        .unwrap();
    assert!(
        port.parse::<u16>().is_ok()
            && name.ends_with("rules_synthetic")
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    );
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let mut previous = sqlx::migrate!("./migrations");
    previous.migrations = previous
        .iter()
        .filter(|m| m.version < 20261223200000)
        .cloned()
        .collect::<Vec<_>>()
        .into();
    previous.run(&pool).await.unwrap();
    sqlx::query("insert into public.telegram_messages(chat_id,message_id,user_id,text) values(-1,42,100,'fixture')").execute(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let db = PgRuleStore::new(pool.clone());
    let mut reaction = msg(13);
    reaction.event_kind = "reaction.changed".into();
    db.event_facts(&mut reaction).await.unwrap();
    assert_eq!(reaction.message_author.as_deref(), Some("100"));
    storage_contract(&db).await;
    control_plane(&db).await;
    let receipt = prepare_inbox_consumer_fixture(&pool).await;
    pool.close().await;
    let reopened = sqlx::PgPool::connect(&url).await.unwrap();
    crate::db::verify_migration_journals(&reopened)
        .await
        .unwrap();
    replay_inbox_consumer_fixture(&reopened, receipt).await;
    let reopened = PgRuleStore::new(reopened);
    assert_eq!(
        reopened.reward_balance(9, -1, "1").await.unwrap()
            + reopened.reward_balance(9, -1, "2").await.unwrap(),
        10
    );
    assert_eq!(
        reopened.revision_info(9, -99, 1).await.unwrap()[0].revision_id,
        4
    );
}

// These test-only constants live in the already mandatory, disposable
// PostgreSQL rules fixture. No schema, app worker or polling path is changed.
const INBOX_FIXTURE_BOT: i64 = 711_300_017;
const INBOX_FIXTURE_CHAT: i64 = -711_300_019;
const INBOX_FIXTURE_UPDATE: i64 = 3107;
const INBOX_FIXTURE_EVENT: &str = "3107";

type InboxFixtureReceipt = (Value, chrono::DateTime<chrono::Utc>);
type PendingRuleReceipt = (i64, String, Value, chrono::DateTime<chrono::Utc>, i64);

// Investigative selector, NOT production replay. It demonstrates that the
// existing two durable facts can be joined without duplicating raw payload.
// The real consumer still needs an admitted scope/owner and retention gate.
async fn fixture_pending_rule_receipts(pool: &sqlx::PgPool) -> Vec<PendingRuleReceipt> {
    sqlx::query_as(
        "select i.update_id, i.kind, i.payload, i.received_at, p.revision_id \
         from public.telegram_update_inbox i \
         join public.rule_event_progress p on p.bot_id = i.bot_id \
             and p.event_id = cast(i.update_id as text) \
         where p.bot_id = $1 and p.chat_id = $2 and p.status = 'running' \
         order by i.update_id",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_CHAT)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn prepare_inbox_consumer_fixture(pool: &sqlx::PgPool) -> InboxFixtureReceipt {
    use crate::db::inbox::{self, InboxDecision};

    let wire: teloxide::types::Update = serde_json::from_value(json!({
        "update_id": INBOX_FIXTURE_UPDATE,
        "message": {
            "message_id": 55,
            "chat": {"id": INBOX_FIXTURE_CHAT, "type": "supergroup", "title": "Synthetic"},
            "from": {"id": 44, "is_bot": false, "first_name": "Synthetic"},
            "date": 1700000000,
            "text": "inbox fixture"
        }
    }))
    .unwrap();
    let payload = serde_json::to_value(wire).unwrap();

    // Deliberately separate current primitives, so no claim of an atomic
    // acceptance receipt or pre-ACK integration is made by this probe.
    assert_eq!(
        inbox::record_update(
            pool,
            INBOX_FIXTURE_BOT,
            INBOX_FIXTURE_UPDATE,
            "message",
            payload.clone(),
        )
        .await
        .unwrap(),
        InboxDecision::Recorded
    );
    let (stored, received_at): InboxFixtureReceipt = sqlx::query_as(
        "select payload, received_at from public.telegram_update_inbox \
         where bot_id = $1 and update_id = $2",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_UPDATE)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(stored, payload);

    let source = dir();
    let file = source.path().join("all.rule.json");
    fs::write(&file, RULES).unwrap();
    let store = PgRuleStore::new(pool.clone());
    let router = ScopeRuleRouter::new(policy(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT), source.path());
    assert_eq!(
        router.startup_load(&store).await.unwrap().active_revision,
        1
    );
    let normalized = super::ingress::normalize(
        &serde_json::from_value(stored.clone()).unwrap(),
        INBOX_FIXTURE_BOT,
        received_at.timestamp(),
    )
    .unwrap();
    assert_eq!(normalized.chat_id, INBOX_FIXTURE_CHAT);
    assert_eq!(normalized.event_id, INBOX_FIXTURE_EVENT);
    assert_eq!(normalized.received_at, received_at.timestamp());
    assert_eq!(normalized.occurred_at, 1700000000);
    assert_eq!(
        store
            .pin_event(
                INBOX_FIXTURE_BOT,
                INBOX_FIXTURE_CHAT,
                INBOX_FIXTURE_EVENT,
                1
            )
            .await
            .unwrap(),
        (1, false)
    );

    fs::write(&file, RULES.replace("цены", "новый тариф")).unwrap();
    assert_eq!(router.reload(&store).await.unwrap().active_revision, 2);

    let before = inbox::pending_updates(pool, INBOX_FIXTURE_BOT, 10)
        .await
        .unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].update_id, INBOX_FIXTURE_UPDATE);
    assert_eq!(before[0].payload, payload);
    inbox::mark_done(pool, INBOX_FIXTURE_BOT, INBOX_FIXTURE_UPDATE)
        .await
        .unwrap();
    assert!(
        inbox::pending_updates(pool, INBOX_FIXTURE_BOT, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        fixture_pending_rule_receipts(pool).await,
        vec![(
            INBOX_FIXTURE_UPDATE,
            "message".into(),
            payload.clone(),
            received_at,
            1
        )]
    );
    (payload, received_at)
}

// Reads only our two synthetic bot IDs. The separate age precondition below
// checks the entire disposable fixture so global prune never touches other data.
async fn fixture_inbox_rows(pool: &sqlx::PgPool) -> Vec<(i64, i64)> {
    sqlx::query_as(
        "select bot_id, update_id from public.telegram_update_inbox \
         where bot_id in ($1, $2) order by bot_id, update_id",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_BOT + 1)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn fixture_old_prune_candidates(pool: &sqlx::PgPool) -> Vec<(i64, i64)> {
    sqlx::query_as(
        "select bot_id, update_id from public.telegram_update_inbox \
         where (status='done' and processed_at < now() - interval '7 days') \
         or (status='dead' and received_at < now() - interval '30 days') \
         order by bot_id, update_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn replay_inbox_consumer_fixture(pool: &sqlx::PgPool, receipt: InboxFixtureReceipt) {
    use crate::db::inbox::{self, InboxDecision};

    let (payload, received_at) = receipt;
    let store = PgRuleStore::new(pool.clone());
    assert_eq!(
        store
            .load_active_revision(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT)
            .await
            .unwrap()
            .unwrap()
            .revision_id,
        2
    );
    let archive: (String, Value, chrono::DateTime<chrono::Utc>, i32) = sqlx::query_as(
        "select status, payload, received_at, attempts from public.telegram_update_inbox \
         where bot_id = $1 and update_id = $2",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_UPDATE)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(archive, ("done".into(), payload.clone(), received_at, 0));
    // Reconnected archive owner already considers the base handler terminal,
    // yet the independent pending rule still uses its original clock/pin.
    assert_eq!(
        inbox::record_update(
            pool,
            INBOX_FIXTURE_BOT,
            INBOX_FIXTURE_UPDATE,
            "message",
            payload.clone(),
        )
        .await
        .unwrap(),
        InboxDecision::AlreadyDone
    );
    assert!(
        inbox::pending_updates(pool, INBOX_FIXTURE_BOT, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let expected = vec![(
        INBOX_FIXTURE_UPDATE,
        "message".into(),
        payload.clone(),
        received_at,
        1,
    )];
    assert_eq!(fixture_pending_rule_receipts(pool).await, expected);

    // A retryable outcome has no terminal receipt. Re-observe rather than
    // write a fake success. The pin must not advance to the active rev2.
    for _ in 0..2 {
        assert_eq!(
            store
                .pin_event(
                    INBOX_FIXTURE_BOT,
                    INBOX_FIXTURE_CHAT,
                    INBOX_FIXTURE_EVENT,
                    2
                )
                .await
                .unwrap(),
            (1, false)
        );
        assert_eq!(fixture_pending_rule_receipts(pool).await, expected);
    }
    assert_eq!(
        store
            .diagnostics(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, INBOX_FIXTURE_EVENT)
            .await
            .unwrap()
            .0
            .len(),
        0
    );

    // Backdate only the synthetic original archive-done row; it still has
    // independently pending rule progress and its original receipt clock.
    sqlx::query(
        "update public.telegram_update_inbox set processed_at = '2000-01-01T00:00:00Z'::timestamptz \
         where bot_id=$1 and update_id=$2",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_UPDATE)
    .execute(pool)
    .await
    .unwrap();

    let other_bot = INBOX_FIXTURE_BOT + 1;
    let adjacent = INBOX_FIXTURE_UPDATE + 1;
    let dead_hold = INBOX_FIXTURE_UPDATE + 2;
    let fresh = INBOX_FIXTURE_UPDATE + 3;
    let dead_event = dead_hold.to_string();
    let fresh_event = fresh.to_string();
    for (bot, update, dead, old) in [
        (INBOX_FIXTURE_BOT, adjacent, false, true),
        (other_bot, INBOX_FIXTURE_UPDATE, false, true),
        (INBOX_FIXTURE_BOT, dead_hold, true, true),
        (INBOX_FIXTURE_BOT, fresh, false, false),
    ] {
        let mut synthetic_payload = payload.clone();
        synthetic_payload["update_id"] = json!(update);
        assert_eq!(
            inbox::record_update(pool, bot, update, "message", synthetic_payload)
                .await
                .unwrap(),
            InboxDecision::Recorded
        );
        if dead {
            for _ in 0..inbox::MAX_INBOX_ATTEMPTS {
                inbox::record_failure(pool, bot, update, "fixture")
                    .await
                    .unwrap();
            }
        } else {
            inbox::mark_done(pool, bot, update).await.unwrap();
        }
        if old {
            sqlx::query(
                "update public.telegram_update_inbox \
                 set received_at='2000-01-01T00:00:00Z'::timestamptz, \
                     processed_at='2000-01-01T00:00:00Z'::timestamptz \
                 where bot_id=$1 and update_id=$2",
            )
            .bind(bot)
            .bind(update)
            .execute(pool)
            .await
            .unwrap();
        }
    }

    // Halted has no accepted terminal rule-consumer meaning in the current
    // pin API; retain it conservatively. Fresh completed must survive age.
    assert_eq!(
        store
            .pin_event(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, &dead_event, 1)
            .await
            .unwrap(),
        (1, false)
    );
    let halted = sqlx::query(
        "update public.rule_event_progress set status='halted' \
         where bot_id=$1 and chat_id=$2 and event_id=$3",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_CHAT)
    .bind(&dead_event)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(halted.rows_affected(), 1);
    assert_eq!(
        store
            .pin_event(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, &fresh_event, 1)
            .await
            .unwrap(),
        (1, false)
    );
    store
        .mark_event_completed(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, &fresh_event, 1)
        .await
        .unwrap();

    // Precondition in the validated disposable DB: no other rows are old
    // enough to be considered by the existing global retention entry point.
    assert_eq!(
        fixture_old_prune_candidates(pool).await,
        vec![
            (INBOX_FIXTURE_BOT, INBOX_FIXTURE_UPDATE),
            (INBOX_FIXTURE_BOT, adjacent),
            (INBOX_FIXTURE_BOT, dead_hold),
            (other_bot, INBOX_FIXTURE_UPDATE),
        ]
    );
    assert_eq!(
        inbox::prune_done(pool, 7).await.unwrap(),
        2,
        "prune adjacent update and other bot, retain pending and halted original receipts"
    );
    assert_eq!(
        fixture_inbox_rows(pool).await,
        vec![
            (INBOX_FIXTURE_BOT, INBOX_FIXTURE_UPDATE),
            (INBOX_FIXTURE_BOT, dead_hold),
            (INBOX_FIXTURE_BOT, fresh),
        ]
    );
    assert_eq!(fixture_pending_rule_receipts(pool).await, expected);

    // Explicit terminal completion of this synthetic no-effect consumer.
    // The test does not execute rules or call a transport.
    store
        .mark_event_completed(
            INBOX_FIXTURE_BOT,
            INBOX_FIXTURE_CHAT,
            INBOX_FIXTURE_EVENT,
            1,
        )
        .await
        .unwrap();
    assert!(fixture_pending_rule_receipts(pool).await.is_empty());
    assert_eq!(
        store
            .pin_event(
                INBOX_FIXTURE_BOT,
                INBOX_FIXTURE_CHAT,
                INBOX_FIXTURE_EVENT,
                2
            )
            .await
            .unwrap(),
        (1, true)
    );
    assert_eq!(
        inbox::record_update(
            pool,
            INBOX_FIXTURE_BOT,
            INBOX_FIXTURE_UPDATE,
            "message",
            payload.clone(),
        )
        .await
        .unwrap(),
        InboxDecision::AlreadyDone
    );
    let (stored, observed): InboxFixtureReceipt = sqlx::query_as(
        "select payload, received_at from public.telegram_update_inbox \
         where bot_id = $1 and update_id = $2",
    )
    .bind(INBOX_FIXTURE_BOT)
    .bind(INBOX_FIXTURE_UPDATE)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!((stored, observed), (payload, received_at));
    let (audit, delivery) = store
        .diagnostics(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, INBOX_FIXTURE_EVENT)
        .await
        .unwrap();
    assert!(audit.is_empty() && delivery.is_empty());

    // Both old rows are now explicitly complete, so they may be pruned.
    // The independently young terminal row must remain.
    store
        .mark_event_completed(INBOX_FIXTURE_BOT, INBOX_FIXTURE_CHAT, &dead_event, 1)
        .await
        .unwrap();
    assert_eq!(
        fixture_old_prune_candidates(pool).await,
        vec![
            (INBOX_FIXTURE_BOT, INBOX_FIXTURE_UPDATE),
            (INBOX_FIXTURE_BOT, dead_hold)
        ]
    );
    assert_eq!(
        inbox::prune_done(pool, 7).await.unwrap(),
        2,
        "old completed done and dead rows must not be retained forever"
    );
    assert_eq!(
        fixture_inbox_rows(pool).await,
        vec![(INBOX_FIXTURE_BOT, fresh)]
    );

    for event in [
        INBOX_FIXTURE_EVENT,
        dead_event.as_str(),
        fresh_event.as_str(),
    ] {
        sqlx::query(
            "delete from public.rule_event_progress where bot_id=$1 and chat_id=$2 and event_id=$3",
        )
        .bind(INBOX_FIXTURE_BOT)
        .bind(INBOX_FIXTURE_CHAT)
        .bind(event)
        .execute(pool)
        .await
        .unwrap();
    }
    sqlx::query("delete from public.rule_revisions where bot_id=$1 and chat_id=$2")
        .bind(INBOX_FIXTURE_BOT)
        .bind(INBOX_FIXTURE_CHAT)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("delete from public.telegram_update_inbox where bot_id=$1 and update_id=$2")
        .bind(INBOX_FIXTURE_BOT)
        .bind(fresh)
        .execute(pool)
        .await
        .unwrap();
}

async fn control_plane(db: &dyn RuleStore) {
    let d = dir();
    let make = || ScopeRuleRouter::new(policy(9, -99), d.path());
    let (worker, ctl) = (make(), make());
    let path = d.path().join("faq.rule.json");
    fs::write(&path, RULES).unwrap();
    worker.reload(db).await.unwrap();
    fs::write(&path, RULES.replace("Тарифы в закрепе", "private marker")).unwrap();
    assert_eq!(ctl.reload(db).await.unwrap().active_revision, 2);
    assert_eq!(worker.reload(db).await.unwrap().active_revision, 2);
    let mut event = msg(1);
    event.chat_id = -99;
    worker.dispatch_event(db, event).await.unwrap();
    let (audit, delivery) = db.diagnostics(9, -99, "1").await.unwrap();
    assert!(
        audit
            .iter()
            .any(|a| a.rule_id == "faq" && a.outcome == "committed")
    );
    assert!(
        !serde_json::to_string(&audit)
            .unwrap()
            .contains("private marker")
    );
    assert_eq!(delivery.len(), 1);
    assert_eq!(delivery[0].status, "pending");
    assert!(db.diagnostics(10, -99, "1").await.unwrap().0.is_empty());
    ctl.rollback_to(db, 1).await.unwrap();
    let restored = worker.reload(db).await.unwrap();
    assert!(restored.pinned);
    assert_eq!(restored.active_revision, 3);
    ctl.unpin(db).await.unwrap();
    assert_eq!(worker.reload(db).await.unwrap().active_revision, 4);
    assert_eq!(db.diagnostics(9, -99, "1").await.unwrap().1.len(), 1);
    assert_eq!(
        db.read_state(9, -99, "faq", "faq/7").await.unwrap().value,
        Some(json!(160))
    );
}

#[tokio::test]
async fn operator_and_worker_reconcile_external_rollback() {
    control_plane(&SqliteRuleStore::in_memory().await.unwrap()).await;
}

#[tokio::test]
async fn correction_after_firing_and_late_older_edit_fence_delete() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1);
    let mut e = msg(1);
    e.blocked = true;
    run_game(&db, &p, 1, &e).await.unwrap();
    let due = db.due_timers(9, -1, 105, 1).await.unwrap().pop().unwrap();
    fire_game_timer(&db, &p, &due, 105).await.unwrap();
    e.event_kind = "message.edited".into();
    e.event_id = "3".into();
    e.occurred_at = 106;
    e.blocked = false;
    run_game(&db, &p, 1, &e).await.unwrap();
    e.event_id = "2".into();
    e.occurred_at = 104;
    e.blocked = true;
    run_game(&db, &p, 1, &e).await.unwrap();
    assert!(db.due_timers(9, -1, 200, 1).await.unwrap().is_empty());
    let m = MockTransport::default();
    assert_eq!(
        drain_outbox(&db, &m, |_, _| Some(p.clone()), 200, 5)
            .await
            .unwrap()
            .cancelled,
        1
    );
    assert!(m.recorded().is_empty());
}

#[tokio::test]
async fn crash_after_claim_never_blindly_retries() {
    let d = dir();
    let url = format!("sqlite://{}?mode=rwc", d.path().join("crash.db").display());
    let p = policy(9, -1);
    let plan = [RuleAction::Reply { text: "ok".into() }];
    {
        let db = SqliteRuleStore::open(&url).await.unwrap();
        db.commit_plan(request(&p, "evt", &plan)).await.unwrap();
        let row = db.pending_outbox(100, 1).await.unwrap().pop().unwrap();
        assert!(db.claim_send(&row, 100).await.unwrap());
        assert!(!db.claim_send(&row, 100).await.unwrap());
    }
    let db = SqliteRuleStore::open(&url).await.unwrap();
    assert_eq!(
        db.commit_plan(request(&p, "evt", &plan)).await.unwrap(),
        CommitOutcome::Duplicate
    );
    assert!(db.pending_outbox(9999, 5).await.unwrap().is_empty());
    let (_, delivery) = db.diagnostics(9, -1, "evt").await.unwrap();
    assert_eq!(delivery[0].status, "unknown");
    assert_eq!(delivery[0].attempts, 1);
}

#[tokio::test]
async fn import_context_and_inversion_preview() {
    use super::governance::*;
    let specs = telorite_dptree::declarative::parse_rule_set_json(RULES).unwrap();
    let mut bundle = export_rules(&specs);
    let (disabled, requested) = import_rules_disabled(&bundle).unwrap();
    assert!(disabled.iter().all(|r| !r.enabled));
    assert_eq!(
        requested,
        [
            Grant::StateWrite,
            Grant::StateRead,
            Grant::Interaction,
            Grant::Reply
        ]
        .into_iter()
        .collect()
    );
    bundle.rules[0].id = "other".into();
    assert!(import_rules_disabled(&bundle).is_err());
    let mut rule = specs[1].clone();
    rule.on = "member.joined".into();
    assert!(
        super::registry::build_registry()
            .compile_rule(&rule)
            .is_err()
    );
    rule.on = "message.created".into();
    use telorite_dptree::declarative::Condition;
    let Condition::All(mut parts) = rule.when else {
        panic!()
    };
    rule.when = Condition::Not(Box::new(parts.pop().unwrap()));
    let mut event = msg(1);
    for (text, matched) in [
        (None, false),
        (Some("Пр1иВет"), false),
        (Some("добрый вечер"), true),
    ] {
        event.text = text.map(str::to_owned);
        let result =
            ScopeRuleRouter::dry_run(std::slice::from_ref(&rule), &event, Default::default())
                .await
                .unwrap();
        assert_eq!(!result.planned_actions.is_empty(), matched);
        assert_eq!(result.inverted_warnings.len(), 1);
        if text.is_some() {
            assert!(result.traces["support"].iter().any(|s| s.contains(":not=")));
        }
    }
}
#[cfg(feature = "rules-djs")]
mod scripts {
    use super::*;
    use crate::features::rules::djs::{self, ast::parse_trigger_ts};
    const SOCIAL: &str = include_str!("../../../testing/rules/social.trigger.ts");
    const FAQ: &str = include_str!("../../../testing/rules/faq.trigger.ts");
    const SUPPORT: &str = include_str!("../../../testing/rules/support.trigger.ts");
    fn engine() -> djs::SharedEngine {
        static VM: std::sync::OnceLock<djs::SharedEngine> = std::sync::OnceLock::new();
        VM.get_or_init(|| {
            djs::load_engine_from_path(
                &std::env::var("ANATASE_DJS_WASM")
                    .expect("set ANATASE_DJS_WASM to the 0.3.1 guest"),
            )
            .unwrap()
        })
        .clone()
    }

    // This exercises the rule store after a simulated durable pin. It does
    // not assert that the current polling dispatcher owns a pre-ACK receipt.
    #[cfg(feature = "rules-turso")]
    #[tokio::test]
    async fn wire_replay_keeps_pinned_djs_revision_after_turso_reopen() {
        use super::super::store_turso::TursoRuleStore;

        let rules = dir();
        let storage = dir();
        let db_path = storage.path().join("wire-replay.db");
        let db_path = db_path.to_str().unwrap();
        let source = rules.path().join("wire.trigger.ts");
        let program = "register({id:'wire-replay',on:'message.created',needs:['reply']},async(e: Message)=>{return [['reply','old']]})";
        fs::write(&source, program).unwrap();
        let make_router =
            || ScopeRuleRouter::new(policy(9, -1), rules.path()).with_engine(engine());

        let raw = |update_id: u32, message_id: u32| -> Value {
            let update: teloxide::types::Update = serde_json::from_value(json!({
                "update_id": update_id,
                "message": {
                    "message_id": message_id,
                    "chat": {"id": -1,"type": "supergroup","title": "Synthetic"},
                    "from": {"id": 44,"is_bot": false,"first_name": "Synthetic"},
                    "date": 1700000000,
                    "text": "wire replay"
                }
            }))
            .unwrap();
            serde_json::to_value(update).unwrap()
        };
        let normalize = |payload: &Value, received| {
            let update = serde_json::from_value(payload.clone()).unwrap();
            super::super::ingress::normalize(&update, 9, received).unwrap()
        };
        let payload = raw(1001, 55);
        let accepted_at = 1700000010;
        let before = normalize(&payload, accepted_at);
        assert_eq!(before.event_id, "1001", "wire update identity");
        assert_eq!(before.occurred_at, 1700000000);
        assert_eq!(before.actor.as_deref(), Some("44"));

        // Persist only the revision pin, not a plan or side effect. The
        // real ingress owner will have to store this accepted payload and
        // receipt timestamp before advancing the Telegram offset.
        {
            let db = TursoRuleStore::open(db_path).await.unwrap();
            let router = make_router();
            assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 1);
            assert_eq!(db.pin_event(9, -1, "1001", 1).await.unwrap(), (1, false));
            assert!(db.pending_outbox(1700000100, 10).await.unwrap().is_empty());
            let (audit, delivery) = db.diagnostics(9, -1, "1001").await.unwrap();
            assert!(
                audit.is_empty() && delivery.is_empty(),
                "pin alone must not execute a rule"
            );

            fs::write(&source, program.replace("'old'", "'new'")).unwrap();
            assert_eq!(router.reload(&db).await.unwrap().active_revision, 2);
        }

        let (rows, old_audit, new_audit) = {
            let db = TursoRuleStore::open(db_path).await.unwrap();
            let router = make_router();
            assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 2);
            let restored = normalize(&payload, accepted_at);
            assert_eq!(restored, before, "same accepted payload and receipt clock");
            let redelivered = normalize(&payload, accepted_at + 100);
            assert_eq!(
                redelivered.event_id, "1001",
                "later arrival cannot change the event key"
            );
            assert_eq!(redelivered.occurred_at, before.occurred_at);
            assert_eq!(db.pin_event(9, -1, "1001", 2).await.unwrap(), (1, false));

            let outcome = router.dispatch_event(&db, restored).await.unwrap();
            assert_eq!(outcome.len(), 1);
            assert!(matches!(&outcome[0].1, CommitOutcome::Committed { .. }));
            let old = db.pending_outbox(1700000200, 10).await.unwrap();
            assert_eq!(old.len(), 1);
            assert_eq!(old[0].event_id, "1001");
            assert_eq!(old[0].revision_id, 1);
            assert_eq!(old[0].action, RuleAction::Reply { text: "old".into() });
            let (old_audit, delivery) = db.diagnostics(9, -1, "1001").await.unwrap();
            assert_eq!(old_audit.len(), 1);
            assert_eq!(old_audit[0].outcome, "committed");
            assert_eq!(old_audit[0].revision_id, 1);
            assert_eq!(delivery.len(), 1);
            assert_eq!(delivery[0].status, "pending");
            assert_eq!(delivery[0].attempts, 0);

            assert!(
                router
                    .dispatch_event(&db, redelivered)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(db.pending_outbox(1700000200, 10).await.unwrap(), old);
            assert_eq!(
                db.diagnostics(9, -1, "1001").await.unwrap().0,
                old_audit,
                "redelivery must not evaluate/audit a completed event again"
            );

            let latest = normalize(&raw(1002, 56), accepted_at + 101);
            assert_eq!(latest.event_id, "1002");
            assert_eq!(router.dispatch_event(&db, latest).await.unwrap().len(), 1);
            let rows = db.pending_outbox(1700000200, 10).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0], old[0]);
            assert_eq!(rows[1].event_id, "1002");
            assert_eq!(rows[1].revision_id, 2);
            assert_eq!(rows[1].action, RuleAction::Reply { text: "new".into() });
            assert_ne!(rows[0].idempotency_key, rows[1].idempotency_key);
            let (new_audit, new_delivery) = db.diagnostics(9, -1, "1002").await.unwrap();
            assert_eq!(new_audit.len(), 1);
            assert_eq!(new_audit[0].revision_id, 2);
            assert_eq!(new_audit[0].outcome, "committed");
            assert_eq!(new_delivery.len(), 1);
            assert_eq!(new_delivery[0].status, "pending");
            assert_eq!(new_delivery[0].attempts, 0);
            (rows, old_audit, new_audit)
        };
        let db = TursoRuleStore::open(db_path).await.unwrap();
        assert_eq!(db.pin_event(9, -1, "1001", 2).await.unwrap(), (1, true));
        assert_eq!(db.pin_event(9, -1, "1002", 2).await.unwrap(), (2, true));
        let router = make_router();
        assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 2);
        // Actual post-reopen no-op: a terminal status observation by itself
        // is not proof that the dispatch path suppresses evaluation.
        for replay in [
            normalize(&payload, accepted_at),
            normalize(&raw(1002, 56), accepted_at + 101),
        ] {
            assert!(router.dispatch_event(&db, replay).await.unwrap().is_empty());
        }
        assert_eq!(db.pending_outbox(1700000200, 10).await.unwrap(), rows);
        assert_eq!(db.diagnostics(9, -1, "1001").await.unwrap().0, old_audit);
        assert_eq!(db.diagnostics(9, -1, "1002").await.unwrap().0, new_audit);
    }

    #[tokio::test]
    async fn cancellation_deadline_limits_and_clean_retry() {
        let vm = engine();
        let policy = policy(9, -1);
        let e = msg("seed");
        let mut db = SqliteRuleStore::in_memory().await.unwrap();
        let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        db.pause_read = Some(pause.clone());
        let program = |body: &str| {
            parse_trigger_ts("bounded.trigger.ts",&format!("register({{id:'bound',on:'message.created',needs:['state.get','state.put','reply']}},async (e: Message)=>{{{body}}})")).unwrap()
        };
        let wait = program("await state.get('x'); return []");
        // Generous deadline: this run must reach the paused host read, not
        // expire first (500 ms default is too tight under parallel load).
        let limits = djs::TriggerLimits {
            deadline: std::time::Duration::from_secs(10),
            ..djs::TriggerLimits::default()
        };
        {
            let suspended = djs::execute_trigger(&vm, &wait, &db, &policy, &e, &limits);
            tokio::pin!(suspended);
            tokio::select! {
                r=&mut suspended=>panic!("no suspension: {r:?}"),
                _=pause.0.notified()=>{}
            }
            // Leaving the scope drops the suspended future: run cancelled,
            // its sandbox dropped, nothing poisoned for the next run.
        }
        let short = djs::TriggerLimits {
            deadline: std::time::Duration::from_millis(150),
            ..limits.clone()
        };
        assert!(matches!(
            djs::execute_trigger(&vm, &wait, &db, &policy, &e, &short).await,
            Err(djs::TriggerRunError::LimitExceeded(_))
        ));
        db.pause_read = None;
        let random = program("return [['put','rng',Math.random()]]");
        let first = djs::execute_trigger(&vm, &random, &db, &policy, &e, &limits)
            .await
            .unwrap();
        let retry = djs::execute_trigger(&vm, &random, &db, &policy, &e, &limits)
            .await
            .unwrap();
        assert_eq!(first.actions, retry.actions);
        assert_ne!(
            first.actions,
            djs::execute_trigger(&vm, &random, &db, &policy, &msg("other"), &limits)
                .await
                .unwrap()
                .actions
        );
        for (src, limits) in [
            (
                "return [['reply','x']]",
                djs::TriggerLimits {
                    max_actions: 0,
                    ..limits.clone()
                },
            ),
            (
                "await state.get('k');return []",
                djs::TriggerLimits {
                    max_state_reads: 0,
                    ..limits.clone()
                },
            ),
            (
                "return []",
                djs::TriggerLimits {
                    host_memory_bytes: 65536,
                    ..limits.clone()
                },
            ),
            ("return [['put','bad',undefined]]", limits.clone()),
            ("return [['reply','x'.repeat(65537)]]", limits.clone()),
        ] {
            assert!(
                djs::execute_trigger(&vm, &program(src), &db, &policy, &e, &limits)
                    .await
                    .is_err(),
                "{src}"
            );
        }
        assert!(
            djs::execute_trigger(&vm, &wait, &db, &policy, &e, &limits)
                .await
                .unwrap()
                .actions
                .is_empty()
        );
    }
    #[test]
    fn registration_is_static_and_closures_are_local() {
        assert_eq!(parse_trigger_ts("s", SOCIAL).unwrap().priority, 10);
        for invalid in [
            format!("{SOCIAL}\nfoo()"),
            SOCIAL.replace("id:", "id:'x',id:"),
            SOCIAL.replace("id:", "['id']:"),
            SOCIAL.replace("id:", "...x,id:"),
            SOCIAL.replace("\"social\"", "unknown"),
            SOCIAL.replace("e.user", "captured"),
            SOCIAL.replace("e.user", "await import('x')"),
            SOCIAL.replace("Message", "Reaction"),
            SOCIAL.replace("interaction", "delete_all"),
            SOCIAL.replace("e.user", "await state.get('k')"),
        ] {
            let err = parse_trigger_ts("test.trigger.ts", &invalid).unwrap_err();
            assert!(err.line.is_some() && err.column.is_some());
        }
    }
    #[tokio::test]
    async fn three_pairs_match_plans_state_and_transport() {
        let vm = engine();
        let d = dir();
        let j = dir();
        fs::write(j.path().join("rules.rule.json"), RULES).unwrap();
        for (name, src) in [("social", SOCIAL), ("support", SUPPORT), ("faq", FAQ)] {
            fs::write(d.path().join(format!("{name}.trigger.ts")), src).unwrap();
        }
        let db = SqliteRuleStore::in_memory().await.unwrap();
        let jsondb = SqliteRuleStore::in_memory().await.unwrap();
        let mut scopes = BTreeMap::new();
        for chat in [-1, -2] {
            let ts = ScopeRuleRouter::new(policy(9, chat), d.path()).with_engine(vm.clone());
            let json = ScopeRuleRouter::new(policy(9, chat), j.path());
            ts.reload(&db).await.unwrap();
            json.reload(&jsondb).await.unwrap();
            scopes.insert(chat, (ts, json));
        }
        for (e, want) in cases() {
            let (ts, json) = &scopes[&e.chat_id];
            let mut actual = vec![];
            for code in [SOCIAL, SUPPORT, FAQ] {
                let t = parse_trigger_ts("fixture", code).unwrap();
                if t.on != e.event_kind {
                    continue;
                }
                let output =
                    djs::execute_trigger(&vm, &t, &db, &ts.policy(), &e, &Default::default())
                        .await
                        .unwrap();
                actual.extend(output.actions.iter().map(RuleAction::to_compact_json));
            }
            assert_eq!(json!(actual), want, "{}", e.event_id);
            let jt = json.dispatch_event(&jsondb, e.clone()).await.unwrap();
            let st = ts.dispatch_event(&db, e.clone()).await.unwrap();
            assert_eq!(jt, st, "{}", e.event_id);
            assert_eq!(
                db.read_state(9, e.chat_id, "faq", "faq/7").await.unwrap(),
                jsondb
                    .read_state(9, e.chat_id, "faq", "faq/7")
                    .await
                    .unwrap()
            );
        }
        let mock = MockTransport::default();
        let control = MockTransport::default();
        drain_outbox(&db, &mock, |b, c| Some(policy(b, c)), 1000, 30)
            .await
            .unwrap();
        drain_outbox(&jsondb, &control, |b, c| Some(policy(b, c)), 1000, 30)
            .await
            .unwrap();
        assert_eq!(mock.recorded().len(), 5);
        assert_eq!(mock.recorded(), control.recorded());
    }
    #[tokio::test]
    async fn live_social_rejects_bad_generation_and_forged_target() {
        let d = dir();
        let db = SqliteRuleStore::in_memory().await.unwrap();
        let router = ScopeRuleRouter::new(policy(9, -1), d.path()).with_engine(engine());
        let path = d.path().join("s.trigger.ts");
        fs::write(&path, SOCIAL).unwrap();
        router.reload(&db).await.unwrap();
        let old = router.pin_snapshot().await;
        let mut e = msg("old");
        e.text = Some("пожать руку".into());
        e.target = Some("2".into());
        fs::write(&path, SOCIAL.replace("пожать руку", "обнять")).unwrap();
        router.reload(&db).await.unwrap();
        assert_eq!(
            router
                .execute_snapshot(&db, old, e.clone())
                .await
                .unwrap()
                .len(),
            1
        );
        e.event_id = "new".into();
        e.text = Some("обнять".into());
        assert_eq!(
            router.dispatch_event(&db, e.clone()).await.unwrap().len(),
            1
        );
        for bad in [
            "register(".into(),
            format!("{SOCIAL}\nfoo()"),
            SOCIAL.replace("[\"interaction\"]", "[\"stats.count\"]"),
        ] {
            fs::write(&path, bad).unwrap();
            assert!(router.reload(&db).await.is_err());
            assert_eq!(router.status().active_revision, 2);
        }
        fs::write(&path, SOCIAL).unwrap();
        fs::write(d.path().join("x.rule.json"), RULES).unwrap();
        assert!(router.reload(&db).await.is_err());
        fs::remove_file(d.path().join("x.rule.json")).unwrap();
        router.reload(&db).await.unwrap();
        for body in [
            "return [['put','key',42],['interaction',e.user,'test','999']]",
            "return [['put','key',42],['reply','a','extra']]",
            "while(true) {}",
        ] {
            let source = format!(
                "register({{id:'x',on:'message.created',needs:['interaction','state.put','reply']}},async (e: Message)=>{{{body}}})"
            );
            let trigger = parse_trigger_ts("bad", &source).unwrap();
            assert!(
                djs::execute_trigger(
                    &engine(),
                    &trigger,
                    &db,
                    &router.policy(),
                    &e,
                    &Default::default()
                )
                .await
                .is_err()
            );
        }
        assert_eq!(db.pending_outbox(999, 10).await.unwrap().len(), 2);
    }
}
#[tokio::test]
async fn timer_generation_reopen_correction_and_republish() {
    let d = dir();
    let url = format!("sqlite://{}?mode=rwc", d.path().join("db").display());
    let p = policy(9, -1);
    let mut event = msg(0);
    event.blocked = true;
    event.occurred_at = 0;
    {
        let db = SqliteRuleStore::open(&url).await.unwrap();
        // Production invariant: sanction outbox rows are pinned to a saved
        // active revision; delivery cancels them when none exists.
        db.save_revision(9, -1, 1, "h", &json!({}), false)
            .await
            .unwrap();
        run_game(&db, &p, 1, &event).await.unwrap();
        for (time, blocked) in [(2, false), (3, true)] {
            event.blocked = blocked;
            event.event_id = time.to_string();
            event.occurred_at = time;
            event.event_kind = "message.edited".into();
            run_game(&db, &p, 1, &event).await.unwrap();
        }
    }
    let db = SqliteRuleStore::open(&url).await.unwrap();
    assert!(db.due_timers(9, -1, 5, 5).await.unwrap().is_empty());
    let timer = db.due_timers(9, -1, 8, 5).await.unwrap().pop().unwrap();
    assert_eq!(timer.generation, 3);
    fire_game_timer(&db, &p, &timer, 8).await.unwrap();
    fire_game_timer(&db, &p, &timer, 9).await.unwrap();
    let mock = MockTransport::default();
    assert_eq!(
        drain_outbox(&db, &mock, |_, _| Some(p.clone()), 9, 10)
            .await
            .unwrap()
            .sent,
        1
    );
    assert_eq!(mock.recorded()[0].2, RuleAction::Delete { message_id: 42 });
    event.event_id = "another".into();
    event.message_id = Some(88);
    run_game(&db, &p, 1, &event).await.unwrap();
    let stale = db.due_timers(9, -1, 10, 10).await.unwrap().pop().unwrap();
    db.save_revision(9, -1, 2, "new", &json!({}), false)
        .await
        .unwrap();
    assert_eq!(
        fire_game_timer(&db, &p, &stale, 20).await.unwrap(),
        CommitOutcome::Duplicate
    );
    assert!(db.pending_outbox(20, 10).await.unwrap().is_empty());
}
#[tokio::test]
async fn ledger_award_replay_and_compensation() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1);
    let mut e = msg("1");
    e.actor_is_admin = Some(true);
    e.target = Some("2".into());
    e.reply_message_id = Some(17);
    e.text = Some("спикер".into());
    run_award(&db, &p, 1, &e).await.unwrap();
    e.event_id = "2".into();
    run_award(&db, &p, 2, &e).await.unwrap();
    assert_eq!(db.reward_balance(9, -1, "2").await.unwrap(), 10);
    db.commit_plan(request(
        &p,
        "undo",
        &[RuleAction::PointsCompensate {
            original_business_key: "award/17/спикер".into(),
            reason: "correction".into(),
        }],
    ))
    .await
    .unwrap();
    assert_eq!(db.reward_balance(9, -1, "2").await.unwrap(), 0);
    let rows = db.reward_rows(9, -1).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[1].3.is_some());
}
#[tokio::test]
async fn first_observed_text_atomic_queue_and_caption_policy() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1);
    let mut e = msg(0);
    e.text = Some("  ".into());
    e.caption = Some("caption".into());
    run_first_text(&db, &p, 1, &e, false).await.unwrap();
    e.is_sticker = true;
    run_first_text(&db, &p, 1, &e, true).await.unwrap();
    e.is_sticker = false;
    e.event_kind = "member.joined".into();
    run_first_text(&db, &p, 1, &e, true).await.unwrap();
    assert!(db.pending_outbox(100, 10).await.unwrap().is_empty());
    e.event_kind = "message.created".into();
    let mut other = msg(1);
    other.message_id = Some(43);
    let mut denied = p.clone();
    denied.grants.remove(&Grant::Review);
    assert!(matches!(
        run_first_text(&db, &denied, 1, &other, false)
            .await
            .unwrap(),
        CommitOutcome::Rejected(_)
    ));
    let (a, b) = tokio::join!(
        run_first_text(&db, &p, 1, &e, true),
        run_first_text(&db, &p, 1, &other, false)
    );
    assert_eq!(
        [a.unwrap(), b.unwrap()]
            .iter()
            .filter(|o| matches!(o, CommitOutcome::Committed { .. }))
            .count(),
        1
    );
    for i in 2..7 {
        run_first_text(&db, &p, 1, &msg(i), false).await.unwrap();
    }
    assert_eq!(db.pending_outbox(999, 10).await.unwrap().len(), 1);
}
#[tokio::test]
async fn reactions_are_a_set_and_old_redeliveries_do_not_restore_removed_likes() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1);
    let mut e = msg("self");
    e.event_kind = "reaction.changed".into();
    e.new_reactions = vec!["👍".into()];
    run_likes(&db, &p, 1, &e, 10).await.unwrap();
    e.message_author = Some("1".into());
    run_likes(&db, &p, 1, &e, 10).await.unwrap();
    e.is_anonymous_reaction_count = true;
    e.actor = None;
    run_likes(&db, &p, 1, &e, 10).await.unwrap();
    e.is_anonymous_reaction_count = false;
    for i in 2..=10 {
        e.actor = Some(i.to_string());
        e.event_id = i.to_string();
        run_likes(&db, &p, 1, &e, 10).await.unwrap();
    }
    let old = e.clone();
    e.old_reactions = std::mem::take(&mut e.new_reactions);
    e.event_id = "off".into();
    run_likes(&db, &p, 1, &e, 10).await.unwrap();
    run_likes(&db, &p, 1, &old, 10).await.unwrap();
    e = old;
    e.actor = Some("11".into());
    e.event_id = "11".into();
    run_likes(&db, &p, 1, &e, 10).await.unwrap();
    assert_eq!(db.reward_balance(9, -1, "1").await.unwrap(), 0);
    for id in ["again", "duplicate"] {
        e.actor = Some("10".into());
        e.event_id = id.into();
        run_likes(&db, &p, 1, &e, 10).await.unwrap();
    }
    assert_eq!(db.reward_balance(9, -1, "1").await.unwrap(), 1);
}
#[tokio::test]
async fn exact_window_500_501_edit_and_cooldown() {
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let p = policy(9, -1).with_grants([Grant::StatsRead]);
    let mut e = msg("500");
    e.message_id = Some(500);
    e.occurred_at = 86400;
    for id in 0..500 {
        db.record_flood_message(9, -1, "1", id, if id == 0 { 0 } else { 80000 })
            .await
            .unwrap();
    }
    run_flood(&db, &p, 1, &e, 500, 300).await.unwrap();
    run_flood(&db, &p, 1, &e, 500, 300).await.unwrap();
    assert_eq!(db.flood_count_24h(9, -1, "1", 86400).await.unwrap(), 500);
    e.message_id = Some(501);
    e.event_kind = "message.edited".into();
    run_flood(&db, &p, 1, &e, 500, 300).await.unwrap();
    assert_eq!(db.flood_count_24h(9, -1, "1", 86400).await.unwrap(), 500);
    e.event_kind = "message.created".into();
    e.event_id = "501".into();
    let mut denied = p.clone();
    denied.grants.remove(&Grant::Mute);
    assert!(matches!(
        run_flood(&db, &denied, 1, &e, 500, 300).await.unwrap(),
        CommitOutcome::Rejected(_)
    ));
    assert_eq!(
        db.read_state(9, -1, "flood", "mute/1")
            .await
            .unwrap()
            .version,
        0
    );
    for (i, t) in [(501, 86400), (502, 86699), (503, 86700)] {
        e.event_id = i.to_string();
        e.message_id = Some(i);
        e.occurred_at = t;
        run_flood(&db, &p, 1, &e, 500, 300).await.unwrap();
    }
    assert_eq!(db.pending_outbox(99999, 10).await.unwrap().len(), 2);
}
#[cfg(feature = "rules-djs")]
#[tokio::test]
async fn swap_during_await_and_revoke_at_commit() {
    let vm =
        super::djs::load_engine_from_path(&std::env::var("ANATASE_DJS_WASM").unwrap()).unwrap();
    let d = dir();
    let path = d.path().join("wait.trigger.ts");
    let mut db = SqliteRuleStore::in_memory().await.unwrap();
    let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    db.pause_read = Some(pause.clone());
    let router = ScopeRuleRouter::new(policy(9, -1), d.path()).with_engine(vm);
    let rule = "register({id:'s',on:'message.created',needs:['state.get','reply']},async(e: Message)=>{await state.get('k');return [['reply','old']]})";
    fs::write(&path, rule).unwrap();
    router.reload(&db).await.unwrap();
    let run = router.dispatch_event(&db, msg("a"));
    tokio::pin!(run);
    tokio::select! {out=&mut run=>panic!("ended early {out:?}"),_=pause.0.notified()=>{}}
    fs::write(&path, rule.replace("'old'", "'new'")).unwrap();
    router.reload(&db).await.unwrap();
    pause.1.notify_one();
    run.await.unwrap();
    assert_eq!(
        db.pending_outbox(100, 5).await.unwrap()[0].action,
        RuleAction::Reply { text: "old".into() }
    );
    let next = router.dispatch_event(&db, msg("b"));
    tokio::pin!(next);
    tokio::select! {out=&mut next=>panic!("ended early {out:?}"),_=pause.0.notified()=>{}}
    let mut p = router.policy();
    p.revoke_admin();
    router.set_policy(p).await.unwrap();
    pause.1.notify_one();
    assert!(matches!(
        next.await.unwrap()[0].1,
        CommitOutcome::Rejected(_)
    ));
    let m = MockTransport::default();
    assert_eq!(
        drain_outbox(&db, &m, |_, _| Some(router.policy()), 100, 10)
            .await
            .unwrap()
            .cancelled,
        1
    );
    assert!(m.recorded().is_empty());
}
#[tokio::test]
async fn operator_presets_dispatch_and_replacement_fences_due_actions() {
    let d = dir();
    let path = d.path().join("game.rule.json");
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path());
    fs::write(
        &path,
        r#"{"v":1,"native":{"kind":"game","blocked_term":"цены"}}"#,
    )
    .unwrap();
    router.reload(&db).await.unwrap();
    router.dispatch_event(&db, msg(1)).await.unwrap();
    let timer = db.due_timers(9, -1, 105, 1).await.unwrap().pop().unwrap();
    fire_game_timer(&db, &router.policy(), &timer, 105)
        .await
        .unwrap();
    fs::write(
        &path,
        r#"{"v":1,"native":{"kind":"game","blocked_term":"other"}}"#,
    )
    .unwrap();
    router.reload(&db).await.unwrap();
    let m = MockTransport::default();
    assert_eq!(
        drain_outbox(&db, &m, |_, _| Some(router.policy()), 106, 10)
            .await
            .unwrap()
            .cancelled,
        1
    );
    assert!(m.recorded().is_empty());
}
#[tokio::test]
async fn watcher_rename_burst_missing_directory_and_periodic_rescan() {
    use std::time::Duration;
    let root = dir();
    let path = root.path().join("rules");
    fs::create_dir(&path).unwrap();
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), &path);
    router.reload(&db).await.unwrap();
    let watch = router.watch(&db, Duration::from_millis(100));
    let exercise = async {
        let view = &router;
        let wait = |count| async move {
            loop {
                if view.status().rule_count == count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let tmp = root.path().join("edit");
        let file = path.join("a.rule.json");
        for data in ["{", RULES] {
            fs::write(&tmp, data).unwrap();
            fs::rename(&tmp, &file).unwrap();
        }
        wait(3).await;
        fs::rename(&path, root.path().join("hidden")).unwrap();
        assert!(router.reload(&db).await.is_err());
        assert_eq!(router.status().rule_count, 3);
        fs::create_dir(&path).unwrap();
        wait(0).await;
    };
    tokio::select! {_=watch=>panic!("watcher quit"),res=tokio::time::timeout(Duration::from_secs(5),exercise)=>res.unwrap()}
}

#[tokio::test]
async fn review_flow_stop_conflict_retries_same_revision_before_tail() {
    let d = dir();
    let path = d.path().join("rules.rule.json");
    let mut db = SqliteRuleStore::in_memory().await.unwrap();
    db.fail_rule_commits = Some((
        "review-first".into(),
        Arc::new(std::sync::atomic::AtomicU32::new(MAX_CONFLICT_RETRIES)),
    ));
    let mut first = serde_json::from_str::<Value>(RULES).unwrap()[2].clone();
    first["id"] = json!("review-first");
    first["priority"] = json!(1);
    first["flow"] = json!("stop");
    let mut tail = first.clone();
    tail["id"] = json!("tail");
    tail["priority"] = json!(2);
    tail["flow"] = json!("continue");
    fs::write(&path, json!([first, tail]).to_string()).unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path());
    router.reload(&db).await.unwrap();
    let event = msg("retry-conflict");
    assert!(matches!(
        router.dispatch_event(&db, event.clone()).await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(
        db.pin_event(9, -1, &event.event_id, 1).await.unwrap(),
        (1, false)
    );
    assert!(db.pending_outbox(99999, 10).await.unwrap().is_empty());
    fs::write(&path, "[]").unwrap();
    router.reload(&db).await.unwrap();
    let completed = router.dispatch_event(&db, event.clone()).await.unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].0, "review-first");
    assert_eq!(
        db.pin_event(9, -1, &event.event_id, 2).await.unwrap(),
        (1, true)
    );
    assert!(router.dispatch_event(&db, event).await.unwrap().is_empty());
    assert_eq!(db.pending_outbox(99999, 10).await.unwrap().len(), 1);
}

#[cfg(feature = "rules-djs")]
#[tokio::test]
#[ignore = "exclusive global VM capacity regression; run alone with verified local guest"]
async fn review_vm_capacity_redelivery() {
    let d = dir();
    let path = d.path().join("stop.trigger.ts");
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let vm =
        super::djs::load_engine_from_path(&std::env::var("ANATASE_DJS_WASM").unwrap()).unwrap();
    let source = "register({id:'review-first',on:'message.created',priority:1,flow:'stop',needs:['reply']},async(e: Message)=>{return [['reply','old']]})";
    fs::write(&path, source).unwrap();
    let mut tail = serde_json::from_str::<Value>(RULES).unwrap()[2].clone();
    tail["id"] = json!("tail");
    fs::write(d.path().join("tail.rule.json"), json!([tail]).to_string()).unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path()).with_engine(vm);
    router.reload(&db).await.unwrap();
    let held = super::djs::hold_vm_capacity_for_test().await;
    let event = msg("retry-vm-capacity");
    assert!(matches!(
        router.dispatch_event(&db, event.clone()).await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(
        db.pin_event(9, -1, &event.event_id, 1).await.unwrap(),
        (1, false)
    );
    assert!(db.pending_outbox(99999, 10).await.unwrap().is_empty());
    fs::write(&path, source.replace("'old'", "'new'")).unwrap();
    router.reload(&db).await.unwrap();
    drop(held);
    let completed = router.dispatch_event(&db, event.clone()).await.unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].0, "review-first");
    assert_eq!(
        db.pin_event(9, -1, &event.event_id, 2).await.unwrap(),
        (1, true)
    );
    assert!(router.dispatch_event(&db, event).await.unwrap().is_empty());
    let outbox = db.pending_outbox(99999, 10).await.unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].action, RuleAction::Reply { text: "old".into() });
}

#[tokio::test]
async fn review_grant_reduction_allows_valid_catalogue_replacement_but_keeps_pin() {
    let d = dir();
    let path = d.path().join("rules.rule.json");
    let db = SqliteRuleStore::in_memory().await.unwrap();
    fs::write(&path, RULES).unwrap();
    let original = ScopeRuleRouter::new(policy(9, -1), d.path());
    original.reload(&db).await.unwrap();
    original.rollback_to(&db, 1).await.unwrap();
    let mut reduced = policy(9, -1);
    reduced.grants.remove(&Grant::Reply);
    let router = ScopeRuleRouter::new(reduced, d.path());
    router.restore(&db).await.unwrap();
    let status = router.status();
    assert_eq!(status.active_revision, 2);
    assert!(status.pinned);
    assert!(status.last_error.is_some());
    assert!(
        router
            .dispatch_event(&db, msg("denied"))
            .await
            .unwrap()
            .is_empty()
    );
    fs::write(&path, "[]").unwrap();
    assert_eq!(router.reload(&db).await.unwrap().active_revision, 2);
    assert_eq!(router.unpin(&db).await.unwrap().active_revision, 3);
    assert!(!router.status().pinned);
    // A nonpinned incompatible stored revision can be replaced automatically.
    let other = ScopeRuleRouter::new(policy(9, -1), d.path());
    other.restore(&db).await.unwrap();
    fs::write(&path, RULES).unwrap();
    other.reload(&db).await.unwrap();
    fs::write(&path, "[]").unwrap();
    let mut reduced = policy(9, -1);
    reduced.grants.remove(&Grant::Reply);
    let fresh = ScopeRuleRouter::new(reduced, d.path());
    assert_eq!(fresh.startup_load(&db).await.unwrap().active_revision, 5);
    assert_eq!(fresh.status().rule_count, 0);
}

#[tokio::test]
async fn review_stale_binding_cannot_undo_membership_demotion() {
    let d = dir();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path());
    let observed = router.policy();
    let mut candidate = policy(9, -1);
    candidate.grants.remove(&Grant::Reply);
    router.observe_member_rights(17, false, false, false).await;
    assert!(router.reconcile_policy(&observed, candidate).await.is_err());
    assert!(!router.policy().admin_confirmed);
    let current = router.policy();
    let candidate = policy(9, -1);
    router.reconcile_policy(&current, candidate).await.unwrap();
    assert!(!router.policy().admin_confirmed);
}

#[tokio::test]
async fn review_bot_revocation_survives_responsible_admin_rotation() {
    let d = dir();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path());
    assert!(router.policy().allows(Grant::Delete));
    router.observe_member_rights(9, true, false, true).await;
    assert!(!router.policy().authorized());

    let old = router.policy();
    let mut rotated = policy(9, -1);
    rotated.reconfirm_admin("18");
    router.reconcile_policy(&old, rotated).await.unwrap();
    let after = router.policy();
    assert_eq!(after.responsible_admin, "18");
    assert!(!after.bot_admin);
    assert!(!after.authorized());
    assert!(!after.allows(Grant::Delete));

    // The existing observer is restrictive only. A positive event alone
    // cannot silently restore the previously lost authority.
    router.observe_member_rights(9, true, true, true).await;
    assert!(!router.policy().authorized());

    // Observe unavailable rights even while no current rule requests them.
    let mut limited = policy(10, -1);
    limited.grants.remove(&Grant::Delete);
    let other = ScopeRuleRouter::new(limited, d.path());
    other.observe_member_rights(10, true, false, true).await;
    assert!(other.policy().allows(Grant::Reply));
    let old = other.policy();
    let mut expanded = policy(10, -1);
    expanded.reconfirm_admin("18");
    other.reconcile_policy(&old, expanded).await.unwrap();
    assert!(!other.policy().authorized());
    assert!(!other.policy().allows(Grant::Delete));
}

#[tokio::test]
async fn unchanged_sources_are_retried_after_grant_change() {
    let d = dir();
    fs::write(d.path().join("all.rule.json"), RULES).unwrap();
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let mut restricted = policy(9, -1);
    restricted.grants.remove(&Grant::Reply);
    let router = ScopeRuleRouter::new(restricted, d.path());
    assert_eq!(router.reload(&db).await.unwrap_err().kind, "permission");
    let previous = router.policy();
    router
        .reconcile_policy(&previous, policy(9, -1))
        .await
        .unwrap();
    assert_eq!(router.reload(&db).await.unwrap().rule_count, 3);
}

#[cfg(feature = "rules-djs")]
#[tokio::test]
async fn mute_requires_bot_admin_even_with_explicit_grant() {
    let d = dir();
    fs::write(d.path().join("mute.trigger.ts"),
        "register({id:'m',on:'message.created',needs:['mute']},async(e: Message)=>{if(!e.user)return [];return [['mute',e.user,60]]})").unwrap();
    let db = SqliteRuleStore::in_memory().await.unwrap();
    let vm =
        super::djs::load_engine_from_path(&std::env::var("ANATASE_DJS_WASM").unwrap()).unwrap();
    let router = ScopeRuleRouter::new(policy(9, -1), d.path())
        .with_bot_admin(false)
        .with_engine(vm);
    assert_eq!(router.reload(&db).await.unwrap_err().kind, "permission");
    assert!(db.pending_outbox(999, 5).await.unwrap().is_empty());
    let previous = router.policy();
    router
        .reconcile_policy(&previous, policy(9, -1))
        .await
        .unwrap();
    assert_eq!(router.reload(&db).await.unwrap().rule_count, 1);
}
