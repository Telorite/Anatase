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

// Expectations are from the six PostgreSQL mutations and the public RuleStore
// lifecycle, not from either embedded query implementation.
const CLOCK_HISTORY: &str = "2026-01-02 03:04:05.123456+00:00";
const CLOCK_SEED: &str = "
insert into rule_scope_state(bot_id,chat_id,rule_id,state_key,value_json,version,updated_at)
values(9,-1,'a','k','1',1,'2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'a','guard','2',1,'2026-01-02 03:04:05.123456+00:00');
insert into rule_event_progress(bot_id,chat_id,event_id,revision_id,status,updated_at)
values(9,-1,'stop',1,'running','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'complete',1,'running','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'pin',1,'running','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'duplicate',1,'running','2026-01-02 03:04:05.123456+00:00');
insert into rule_event_dedup(bot_id,chat_id,event_id,rule_id,revision_id,outcome)
values(9,-1,'duplicate','a',1,'committed');
insert into rule_timers(bot_id,chat_id,rule_id,job_key,generation,rule_revision,due_at,payload_json,status,updated_at)
values(9,-1,'a','schedule',1,1,100,'null','pending','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'a','cancel',1,1,100,'null','pending','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'other','all',1,1,100,'null','fired','2026-01-02 03:04:05.123456+00:00'),
      (9,-1,'guard','guard',1,1,100,'null','pending','2026-01-02 03:04:05.123456+00:00');
";
const CLOCK_CHECKS: &[(&str, bool)] = &[
    (
        "select updated_at from rule_scope_state where state_key='k'",
        true,
    ),
    (
        "select updated_at from rule_scope_state where state_key='guard'",
        false,
    ),
    (
        "select updated_at from rule_event_progress where event_id='stop'",
        true,
    ),
    (
        "select updated_at from rule_event_progress where event_id='complete'",
        true,
    ),
    (
        "select updated_at from rule_event_progress where event_id='pin'",
        false,
    ),
    (
        "select updated_at from rule_event_progress where event_id='duplicate'",
        false,
    ),
    (
        "select updated_at from rule_timers where job_key='schedule'",
        true,
    ),
    (
        "select updated_at from rule_timers where job_key='cancel'",
        true,
    ),
    (
        "select updated_at from rule_timers where job_key='all'",
        true,
    ),
    (
        "select updated_at from rule_timers where job_key='guard'",
        false,
    ),
];

async fn exercise_clock_mutations(db: &dyn RuleStore) {
    let p = policy(9, -1);
    let actions = [
        RuleAction::StatePut {
            key: "k".into(),
            value: json!(3),
        },
        RuleAction::Schedule {
            job_key: "schedule".into(),
            after_seconds: 30,
            payload: json!({"new":true}),
        },
        RuleAction::Cancel {
            job_key: "cancel".into(),
        },
    ];
    assert!(matches!(
        db.commit_plan(request(&p, "mutate", &actions))
            .await
            .unwrap(),
        CommitOutcome::Committed { .. }
    ));
    let mut stop = request(&p, "stop", &[]);
    stop.is_stop = true;
    assert!(matches!(
        db.commit_plan(stop).await.unwrap(),
        CommitOutcome::Committed { .. }
    ));
    db.mark_event_completed(9, -1, "complete", 1).await.unwrap();
    assert_eq!(db.cancel_timers_for_rule(9, -1, "other").await.unwrap(), 1);
    assert_eq!(db.pin_event(9, -1, "pin", 1).await.unwrap(), (1, false));
    let unchanged = [RuleAction::StatePut {
        key: "guard".into(),
        value: json!(4),
    }];
    assert!(matches!(
        db.commit_plan(request(&p, "duplicate", &unchanged))
            .await
            .unwrap(),
        CommitOutcome::Duplicate
    ));
    let mut conflict = request(&p, "conflict", &unchanged);
    let read = [("guard".into(), 999)];
    conflict.read_set = &read;
    assert!(matches!(
        db.commit_plan(conflict).await,
        Err(StoreError::Conflict)
    ));
    let state = db.read_state(9, -1, "a", "k").await.unwrap();
    assert_eq!((state.value, state.version), (Some(json!(3)), 2));
    let guard = db.read_state(9, -1, "a", "guard").await.unwrap();
    assert_eq!((guard.value, guard.version), (Some(json!(2)), 1));
    let timers = db.due_timers(9, -1, 999, 20).await.unwrap();
    assert!(
        timers
            .iter()
            .any(|t| t.job_key == "schedule" && t.generation == 2 && t.due_at == 130)
    );
    assert!(
        timers
            .iter()
            .any(|t| t.job_key == "guard" && t.generation == 1)
    );
    assert!(
        !timers
            .iter()
            .any(|t| t.job_key == "cancel" || t.job_key == "all")
    );
}

fn assert_clock_change(value: &str, changed: bool, sql: &str, started: i64, ended: i64) {
    if changed {
        let clock = chrono::DateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f%:z")
            .unwrap()
            .timestamp();
        assert!((started - 1..=ended + 1).contains(&clock), "{sql}: {value}");
    } else {
        assert_eq!(value, CLOCK_HISTORY, "{sql}");
    }
}

#[test]
fn embedded_clock_layout_and_direct_final_schema_contract() {
    use super::embedded_schema::Layout;
    for tables in 0..=12 {
        for clocks in 0..=10 {
            let actual = Layout::classify(tables, clocks);
            let expected = match (tables, clocks) {
                (0, 0) => Some(Layout::Empty),
                (12, 0) => Some(Layout::Legacy),
                (12, 10) => Some(Layout::Clocked),
                _ => None,
            };
            assert_eq!(actual.ok(), expected);
        }
    }
    let full = include_str!(
        "../../../tools/turso-migration/real-schema/unified_ordered_rules_v1_native.sql"
    );
    let (_, rules) = full.split_once("create table rule_revisions (").unwrap();
    let canonical = format!("create table rule_revisions ({rules}");
    assert_eq!(
        include_str!("embedded.sql").replace(" if not exists", ""),
        canonical
    );
}

#[tokio::test]
async fn sqlite_complete_and_legacy_clock_contract() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    let d = dir();
    for legacy in [false, true] {
        let path = d
            .path()
            .join(if legacy { "legacy.db" } else { "modern.db" });
        let url = format!("sqlite://{}", path.display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        if legacy {
            sqlx::raw_sql(include_str!("embedded_legacy_fixture.sql"))
                .execute(&pool)
                .await
                .unwrap();
        }
        let db = SqliteRuleStore::open(&url).await.unwrap();
        if legacy {
            storage_contract(&db).await;
            drop(db);
            let db = SqliteRuleStore::open(&url).await.unwrap();
            assert_eq!(db.read_state(9, -1, "a", "k").await.unwrap().version, 1);
            let count:i64=sqlx::query_scalar("select count(*) from pragma_table_info('rule_scope_state') where name='updated_at'").fetch_one(&pool).await.unwrap();
            assert_eq!(count, 0);
        } else {
            sqlx::raw_sql(CLOCK_SEED).execute(&pool).await.unwrap();
            let start = chrono::Utc::now().timestamp();
            exercise_clock_mutations(&db).await;
            let end = chrono::Utc::now().timestamp();
            drop(db);
            let _reopened = SqliteRuleStore::open(&url).await.unwrap();
            for (query, changed) in CLOCK_CHECKS {
                let value: String = sqlx::query_scalar(*query).fetch_one(&pool).await.unwrap();
                assert_clock_change(&value, *changed, query, start, end);
            }
        }
        pool.close().await;
    }
}

#[cfg(feature = "rules-turso")]
#[tokio::test]
async fn turso_complete_and_legacy_clock_contract() {
    use super::store_turso::TursoRuleStore;
    let d = dir();
    for legacy in [false, true] {
        let path = d
            .path()
            .join(if legacy { "legacy.db" } else { "modern.db" });
        let path = path.to_str().unwrap();
        if legacy {
            let raw = turso::Builder::new_local(path).build().await.unwrap();
            raw.connect()
                .unwrap()
                .execute_batch(include_str!("embedded_legacy_fixture.sql"))
                .await
                .unwrap();
        } else {
            drop(TursoRuleStore::open(path).await.unwrap());
            let raw = turso::Builder::new_local(path).build().await.unwrap();
            raw.connect()
                .unwrap()
                .execute_batch(CLOCK_SEED)
                .await
                .unwrap();
        }
        let db = TursoRuleStore::open(path).await.unwrap();
        let start = chrono::Utc::now().timestamp();
        if legacy {
            storage_contract(&db).await;
        } else {
            exercise_clock_mutations(&db).await;
        }
        let end = chrono::Utc::now().timestamp();
        drop(db);
        let reopened = TursoRuleStore::open(path).await.unwrap();
        if legacy {
            assert_eq!(
                reopened.read_state(9, -1, "a", "k").await.unwrap().version,
                1
            );
        }
        drop(reopened);
        let raw = turso::Builder::new_local(path).build().await.unwrap();
        let conn = raw.connect().unwrap();
        if legacy {
            let mut rows = conn
                .query("PRAGMA table_info(rule_scope_state)", ())
                .await
                .unwrap();
            let mut names = vec![];
            while let Some(row) = rows.next().await.unwrap() {
                names.push(row.get::<String>(1).unwrap());
            }
            assert!(!names.iter().any(|name| name == "updated_at"));
        } else {
            for (query, changed) in CLOCK_CHECKS {
                let mut rows = conn.query(*query, ()).await.unwrap();
                let value = rows
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap();
                assert_clock_change(&value, *changed, query, start, end);
                assert!(rows.next().await.unwrap().is_none());
            }
        }
    }
}

const INCOMPLETE_CLOCK_SCHEMAS: &[(&str, bool, &str)] = &[
    (
        "partial",
        false,
        "create table rule_scope_state(bot_id integer not null)",
    ),
    (
        "mixed",
        true,
        "alter table rule_scope_state add column updated_at text not null default '2026-01-02 03:04:05.123456+00:00'",
    ),
    (
        "wrong-type",
        true,
        "alter table rule_scope_state add column updated_at integer not null default 1",
    ),
    (
        "nullable",
        true,
        "alter table rule_scope_state add column updated_at text",
    ),
];

#[tokio::test]
async fn sqlite_incomplete_clock_schemas_refuse_without_schema_changes() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    let d = dir();
    for (name, legacy, ddl) in INCOMPLETE_CLOCK_SCHEMAS {
        let path = d.path().join(format!("{name}.db"));
        let url = format!("sqlite://{}", path.display());
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        if *legacy {
            sqlx::raw_sql(include_str!("embedded_legacy_fixture.sql"))
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query(*ddl).execute(&pool).await.unwrap();
        let before: Vec<(String, Option<String>)> =
            sqlx::query_as("select name,sql from sqlite_schema order by name")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert!(SqliteRuleStore::open(&url).await.is_err(), "{name}");
        let after: Vec<(String, Option<String>)> =
            sqlx::query_as("select name,sql from sqlite_schema order by name")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(before, after, "{name}");
        pool.close().await;
    }
}

#[cfg(feature = "rules-turso")]
#[tokio::test]
async fn turso_incomplete_clock_schemas_refuse_without_schema_changes() {
    use super::store_turso::TursoRuleStore;
    async fn catalogue(path: &str) -> Vec<(String, Option<String>)> {
        let db = turso::Builder::new_local(path).build().await.unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("select name,sql from sqlite_schema order by name", ())
            .await
            .unwrap();
        let mut out = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            out.push((row.get(0).unwrap(), row.get(1).unwrap()));
        }
        out
    }
    let d = dir();
    for (name, legacy, ddl) in INCOMPLETE_CLOCK_SCHEMAS {
        let path = d.path().join(format!("{name}.db"));
        let path = path.to_str().unwrap();
        {
            let db = turso::Builder::new_local(path).build().await.unwrap();
            let conn = db.connect().unwrap();
            if *legacy {
                conn.execute_batch(include_str!("embedded_legacy_fixture.sql"))
                    .await
                    .unwrap();
            }
            conn.execute(*ddl, ()).await.unwrap();
        }
        let before = catalogue(path).await;
        assert!(TursoRuleStore::open(path).await.is_err(), "{name}");
        assert_eq!(before, catalogue(path).await, "{name}");
    }
}

// Both existing stores on a fresh legacy generic inbox (no actual owner).
// Expected retention comes from the established PostgreSQL contract:
// a nonterminal rule pin protects its exact (bot, update) archive row.
#[cfg(all(feature = "rules-turso", feature = "turso-ops"))]
#[tokio::test]
async fn legacy_turso_inbox_retains_unfinished_rules() {
    use super::store_turso::TursoRuleStore;
    use crate::db::inbox::{InboxDecision, MAX_INBOX_ATTEMPTS, TursoInbox};
    let d = dir();
    let path = d.path().join("legacy-rule-retention.db");
    let path_str = path.to_str().unwrap();
    let payload = |id| json!({"update_id":id,"message":{"message_id":55,"chat":{"id":-1,"type":"supergroup","title":"Synthetic"},"from":{"id":44,"is_bot":false,"first_name":"Synthetic"},"date":1700000000,"text":"retention fixture"}});
    {
        let inbox = TursoInbox::open(&path).await.unwrap();
        for (bot, id, kind) in [
            (9, 101, "done"),
            (9, 102, "dead"),
            (9, 103, "done"),
            (10, 101, "done"),
            (9, 104, "done"),
            (9, 105, "done"),
            (9, 106, "pending"),
        ] {
            assert_eq!(
                inbox
                    .record_update(bot, id, "message", payload(id))
                    .await
                    .unwrap(),
                InboxDecision::Recorded
            );
            match kind {
                "done" => inbox.mark_done(bot, id).await.unwrap(),
                "dead" => {
                    for _ in 0..MAX_INBOX_ATTEMPTS {
                        inbox.record_failure(bot, id, "synthetic").await.unwrap();
                    }
                }
                _ => {}
            }
        }
    }
    {
        let db = TursoRuleStore::open(path_str).await.unwrap();
        db.save_revision(9, -1, 1, "fixture", &json!({}), true)
            .await
            .unwrap();
        for id in ["101", "102", "104", "105"] {
            assert_eq!(db.pin_event(9, -1, id, 1).await.unwrap(), (1, false));
        }
        db.mark_event_completed(9, -1, "104", 1).await.unwrap();
        db.mark_event_completed(9, -1, "105", 1).await.unwrap();
    }
    // Seed independent age and the distinct halted state, only synthetic rows.
    {
        let raw = turso::Builder::new_local(path_str).build().await.unwrap();
        let conn = raw.connect().unwrap();
        conn.execute("update rule_event_progress set status='halted' where bot_id=9 and chat_id=-1 and event_id='102'",()).await.unwrap();
        conn.execute("update telegram_update_inbox set received_at='2000-01-01 00:00:00+00:00',processed_at=case when status='done' then '2000-01-01 00:00:00+00:00' else processed_at end where update_id<>104",()).await.unwrap();
    }
    {
        let inbox = TursoInbox::open(&path).await.unwrap();
        let removed = inbox.prune_done(7).await.unwrap();
        assert_eq!(
            removed, 3,
            "old adjacent, other bot and completed may prune; running and halted must survive"
        );
        assert_eq!(
            inbox
                .pending_updates(9, 10)
                .await
                .unwrap()
                .iter()
                .map(|u| u.update_id)
                .collect::<Vec<_>>(),
            [106]
        );
    }
    {
        let raw = turso::Builder::new_local(path_str).build().await.unwrap();
        let conn = raw.connect().unwrap();
        let mut rows=conn.query("select bot_id,update_id,payload from telegram_update_inbox order by bot_id,update_id",()).await.unwrap();
        let mut keys = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            let bot = row.get::<i64>(0).unwrap();
            let id = row.get::<i64>(1).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&row.get::<String>(2).unwrap()).unwrap(),
                payload(id)
            );
            keys.push((bot, id));
        }
        assert_eq!(keys, [(9, 101), (9, 102), (9, 104), (9, 106)]);
    }
    {
        let db = TursoRuleStore::open(path_str).await.unwrap();
        db.mark_event_completed(9, -1, "101", 1).await.unwrap();
        db.mark_event_completed(9, -1, "102", 1).await.unwrap();
    }
    {
        let inbox = TursoInbox::open(&path).await.unwrap();
        assert_eq!(inbox.prune_done(7).await.unwrap(), 2);
        assert_eq!(inbox.prune_done(7).await.unwrap(), 0);
    }
    let raw = turso::Builder::new_local(path_str).build().await.unwrap();
    let conn = raw.connect().unwrap();
    let mut rows = conn
        .query(
            "select update_id from telegram_update_inbox order by update_id",
            (),
        )
        .await
        .unwrap();
    let mut ids = vec![];
    while let Some(row) = rows.next().await.unwrap() {
        ids.push(row.get::<i64>(0).unwrap());
    }
    assert_eq!(ids, [104, 106]);
}

#[cfg(all(feature = "rules-turso", feature = "turso-ops"))]
#[tokio::test]
async fn legacy_turso_inbox_partial_rules_schema_refuses_prune() {
    use crate::db::inbox::TursoInbox;
    let d = dir();
    for (name, ddl) in [
        (
            "missing",
            "create table rule_revisions(bot_id integer not null)",
        ),
        (
            "nullable",
            "create table rule_event_progress(bot_id integer not null,event_id text not null,status text)",
        ),
        (
            "wrong_type",
            "create table rule_event_progress(bot_id text not null,event_id text not null,status text not null)",
        ),
        (
            "view",
            "create view rule_event_progress as select 9 as bot_id,'1' as event_id,'completed' as status",
        ),
    ] {
        let path = d.path().join(format!("{name}.db"));
        {
            let inbox = TursoInbox::open(&path).await.unwrap();
            inbox
                .record_update(9, 1, "message", json!({}))
                .await
                .unwrap();
            inbox.mark_done(9, 1).await.unwrap();
        }
        let path_str = path.to_str().unwrap();
        {
            let raw = turso::Builder::new_local(path_str).build().await.unwrap();
            let conn = raw.connect().unwrap();
            conn.execute(
                "update telegram_update_inbox set processed_at='2000-01-01 00:00:00+00:00'",
                (),
            )
            .await
            .unwrap();
            conn.execute(ddl, ()).await.unwrap();
        }
        {
            let inbox = TursoInbox::open(&path).await.unwrap();
            assert!(inbox.prune_done(7).await.is_err(), "{name}");
        }
        let raw = turso::Builder::new_local(path_str).build().await.unwrap();
        let conn = raw.connect().unwrap();
        let mut rows = conn
            .query("select count(*) from telegram_update_inbox", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1,
            "{name}"
        );
    }
}

#[cfg(all(feature = "rules-turso", feature = "turso-ops"))]
#[tokio::test]
#[ignore = "requires exact pinned synthetic native79 post-floor fixture directory"]
async fn imported_native79_generic_inbox_refuses_before_mutation() {
    use crate::db::inbox::TursoInbox;
    let d = copy_pinned_native79_fixture();
    let path = d.path().join("target.db");
    async fn observe(
        path: &std::path::Path,
    ) -> (
        Vec<(String, Option<String>)>,
        Vec<(i64, i64, String, String, Option<i64>)>,
    ) {
        let raw = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = raw.connect().unwrap();
        let mut rows = conn
            .query("select name,sql from sqlite_schema order by name", ())
            .await
            .unwrap();
        let mut catalogue = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            catalogue.push((row.get(0).unwrap(), row.get(1).unwrap()));
        }
        drop(rows);
        let mut rows=conn.query("select bot_id,update_id,payload,status,admission_version from telegram_update_inbox order by bot_id,update_id",()).await.unwrap();
        let mut receipts = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            receipts.push((
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
                row.get(3).unwrap(),
                row.get(4).unwrap(),
            ));
        }
        (catalogue, receipts)
    }
    let before = observe(&path).await;
    assert_eq!(before.1, [(11, 123, "{}".into(), "pending".into(), None)]);
    let error = match TursoInbox::open(&path).await {
        Ok(_) => panic!("legacy generic inbox admitted versioned schema"),
        Err(e) => e,
    };
    assert!(
        error
            .to_string()
            .contains("incompatible staged inbox schema"),
        "{error}"
    );
    assert_eq!(observe(&path).await, before);
}

// Capability experiment on a disposable future-schema fixture only. Do not
// install this guard into any existing pinned native profile or treat it as
// owner/admission evidence. Canonically stored JSON text is compared as text;
// PostgreSQL JSONB semantic equivalence is a separate profile contract.
#[cfg(feature = "rules-turso")]
#[tokio::test]
async fn synthetic_future_receipt_immutable_guard_preserves_lifecycle() -> anyhow::Result<()> {
    use turso::Builder;
    const GUARD: &str = "fixture immutable receipt";
    const CLOCK: &str = "2026-01-02 03:04:05.123456+00:00";
    const LATER: &str = "2026-01-02 03:04:06.123456+00:00";
    const PROVENANCE: [&str; 8] = [
        "admission_version",
        "source_lineage_id",
        "source_epoch",
        "admitted_owner_generation",
        "admitted_chat_id",
        "rule_disposition",
        "admitted_rule_revision_id",
        "rule_disposition_reason",
    ];
    const IDENTITY: [&str; 5] = ["bot_id", "update_id", "kind", "payload", "received_at"];

    async fn observe(conn: &turso::Connection) -> anyhow::Result<Vec<Value>> {
        let mut rows = conn.query("SELECT bot_id, update_id, kind, payload, status, attempts,
            last_error, received_at, processed_at, admission_version, source_lineage_id, source_epoch,
            admitted_owner_generation, admitted_chat_id, rule_disposition, admitted_rule_revision_id,
            rule_disposition_reason FROM receipt_guard_fixture ORDER BY bot_id, update_id", ()).await?;
        let mut observed = Vec::new();
        while let Some(row) = rows.next().await? {
            observed.push(json!([
                row.get::<i64>(0)?,
                row.get::<i64>(1)?,
                row.get::<String>(2)?,
                row.get::<String>(3)?,
                row.get::<String>(4)?,
                row.get::<i64>(5)?,
                row.get::<Option<String>>(6)?,
                row.get::<String>(7)?,
                row.get::<Option<String>>(8)?,
                row.get::<Option<i64>>(9)?,
                row.get::<Option<String>>(10)?,
                row.get::<Option<i64>>(11)?,
                row.get::<Option<i64>>(12)?,
                row.get::<Option<i64>>(13)?,
                row.get::<Option<String>>(14)?,
                row.get::<Option<i64>>(15)?,
                row.get::<Option<String>>(16)?
            ]));
        }
        Ok(observed)
    }

    let temp = dir();
    let path = temp.path().join("receipt-guard-future.db");
    let path = path.to_str().unwrap();
    // Reuse authored columns and shape, rename only this private test table.
    let schema = include_str!(
        "../../../tools/turso-migration/real-schema/unified_ordered_rules_v1_native.sql"
    );
    let (_, tail) = schema
        .split_once("CREATE TABLE telegram_update_inbox (")
        .unwrap();
    let (columns, _) = tail.split_once(");").unwrap();
    let difference = |names: &[&str]| {
        names
            .iter()
            .map(|name| format!("OLD.{name} IS NOT NEW.{name}"))
            .collect::<Vec<_>>()
            .join(" OR ")
    };
    let guard = format!(
        "CREATE TRIGGER receipt_guard_fixture_immutable BEFORE UPDATE ON receipt_guard_fixture
        FOR EACH ROW WHEN ({}) OR (OLD.admission_version IS NOT NULL AND ({}))
        BEGIN SELECT RAISE(ABORT, '{GUARD}'); END",
        difference(&PROVENANCE),
        difference(&IDENTITY)
    );
    let mut expected = vec![
        json!([
            11, 1, "message", "{}", "pending", 0, null, CLOCK, null, null, null, null, null, null,
            null, null, null
        ]),
        json!([
            11,
            2,
            "message",
            "{\"case\":\"pinned\"}",
            "pending",
            0,
            null,
            CLOCK,
            null,
            1,
            "synthetic",
            7,
            8,
            -22,
            "pinned",
            101,
            null
        ]),
        json!([
            11,
            3,
            "message",
            "{\"case\":\"disabled\"}",
            "pending",
            0,
            null,
            CLOCK,
            null,
            1,
            "synthetic",
            7,
            8,
            -22,
            "authoritative_disabled",
            null,
            "rules_disabled"
        ]),
    ];
    {
        let db = Builder::new_local(path).build().await?;
        let conn = db.connect()?;
        conn.execute(
            format!("CREATE TABLE receipt_guard_fixture ({columns});"),
            (),
        )
        .await?;
        conn.execute(guard.as_str(), ()).await?;
        conn.execute("INSERT INTO receipt_guard_fixture (bot_id,update_id,kind,payload,received_at) VALUES(11,1,'message','{}',?1)", (CLOCK,)).await?;
        conn.execute("INSERT INTO receipt_guard_fixture(bot_id,update_id,kind,payload,received_at,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id,rule_disposition_reason) VALUES(11,2,'message',?1,?2,1,'synthetic',7,8,-22,'pinned',101,NULL),(11,3,'message',?3,?2,1,'synthetic',7,8,-22,'authoritative_disabled',NULL,'rules_disabled')", ("{\"case\":\"pinned\"}",CLOCK,"{\"case\":\"disabled\"}")).await?;
        assert_eq!(observe(&conn).await?, expected);
        let no_op = PROVENANCE
            .iter()
            .chain(IDENTITY.iter())
            .map(|name| format!("{name}={name}"))
            .collect::<Vec<_>>()
            .join(",");
        conn.execute(format!("UPDATE receipt_guard_fixture SET {no_op}"), ())
            .await?;
        assert_eq!(observe(&conn).await?, expected);
        conn.execute("UPDATE receipt_guard_fixture SET status='done',attempts=1,last_error='fixture',processed_at=?1", (LATER,)).await?;
        for row in &mut expected {
            row[4] = json!("done");
            row[5] = json!(1);
            row[6] = json!("fixture");
            row[8] = json!(LATER);
        }
        // Established legacy identity behavior remains accepted; provenance
        // is not implicitly promoted by an ordinary lifecycle operation.
        conn.execute(
            "UPDATE receipt_guard_fixture SET kind='edited_message' WHERE update_id=1",
            (),
        )
        .await?;
        expected[0][2] = json!("edited_message");
        assert_eq!(observe(&conn).await?, expected);
    }
    let db = Builder::new_local(path).build().await?;
    let conn = db.connect()?;
    assert_eq!(observe(&conn).await?, expected);
    // A replacement of immutable identity/provenance on a versioned row
    // must be rejected specifically by the guard, not the shape CHECK.
    let protected = [
        "kind='edited_message'",
        "payload='{}'",
        "received_at='2026-01-03 00:00:00+00:00'",
        "bot_id=12",
        "update_id=4",
        "source_lineage_id='different'",
        "source_epoch=9",
        "admitted_owner_generation=9",
        "admitted_chat_id=-23",
    ];
    for id in [2_i64, 3] {
        for change in protected {
            let error = conn
                .execute(
                    format!("UPDATE receipt_guard_fixture SET {change} WHERE update_id=?1"),
                    (id,),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(&error, turso::Error::Constraint(detail) if detail.contains(GUARD)),
                "{error}"
            );
            assert_eq!(observe(&conn).await?, expected);
        }
    }
    for statement in [
        "UPDATE receipt_guard_fixture SET admitted_rule_revision_id=102 WHERE update_id=2",
        "UPDATE receipt_guard_fixture SET rule_disposition='authoritative_disabled',admitted_rule_revision_id=NULL,rule_disposition_reason='rules_disabled' WHERE update_id=2",
        "UPDATE receipt_guard_fixture SET rule_disposition='pinned',admitted_rule_revision_id=101,rule_disposition_reason=NULL WHERE update_id=3",
        "UPDATE receipt_guard_fixture SET admission_version=1,source_lineage_id='synthetic',source_epoch=7,admitted_owner_generation=8,admitted_chat_id=-22,rule_disposition='pinned',admitted_rule_revision_id=101 WHERE update_id=1",
    ] {
        let error = conn.execute(statement, ()).await.unwrap_err();
        assert!(
            matches!(&error, turso::Error::Constraint(detail) if detail.contains(GUARD)),
            "{error}"
        );
        assert_eq!(observe(&conn).await?, expected);
    }
    // ABORT preserves earlier statements in a transaction and rolls back
    // the whole rejected multi-row statement; explicit rollback restores the
    // previous transaction image. This is only a disposable synthetic DB.
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    conn.execute(
        "UPDATE receipt_guard_fixture SET attempts=2 WHERE update_id=1",
        (),
    )
    .await?;
    let mut during = expected.clone();
    during[0][5] = json!(2);
    let error = conn
        .execute(
            "UPDATE receipt_guard_fixture SET kind='message_reaction'",
            (),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, turso::Error::Constraint(detail) if detail.contains(GUARD)),
        "{error}"
    );
    assert_eq!(observe(&conn).await?, during);
    conn.execute("ROLLBACK", ()).await?;
    let observer = db.connect()?;
    assert_eq!(observe(&observer).await?, expected);
    Ok(())
}

#[cfg(feature = "rules-turso")]
fn copy_pinned_native79_fixture() -> tempfile::TempDir {
    use sha2::{Digest, Sha256};
    let source = std::path::PathBuf::from(
        std::env::var("ANATASE_TEST_NATIVE79_FIXTURE_DIR")
            .expect("explicit test requires the synthetic fixture directory"),
    );
    let d = dir();
    for (name, expected) in [
        (
            "target.db",
            "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134",
        ),
        (
            "target.db-wal",
            "0482995b84feb8d43b590017cd31dd8bdf04575265d485a24b4f1825465577ca",
        ),
    ] {
        let input = source.join(name);
        assert!(fs::symlink_metadata(&input).unwrap().file_type().is_file());
        let bytes = fs::read(input).unwrap();
        assert_eq!(
            Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
            expected,
            "synthetic fixture only"
        );
        fs::write(d.path().join(name), bytes).unwrap();
    }
    d
}

/// Exercise the private data reader on the exact imported schema, not a
/// general owner/admission or full Telegram payload validator.
#[cfg(all(feature = "rules-turso", feature = "turso-ops"))]
#[tokio::test]
#[ignore = "requires exact pinned synthetic native79 post-floor fixture directory"]
async fn imported_native79_receipt_reader_storage_error_branches() -> anyhow::Result<()> {
    use crate::db::inbox::versioned_receipt::{
        ArchiveStatus, StoredReceiptEvidence, read_native_receipt_on,
    };
    use anyhow::Context;
    let storage = copy_pinned_native79_fixture();
    let path = storage.path().join("target.db");
    let raw = turso::Builder::new_local(path.to_str().context("fixture path")?)
        .build()
        .await?;
    let mut conn = raw.connect()?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
        .await?;
    const BOT: i64 = 9921;
    const CLOCK: &str = "2026-01-02 03:04:05.123456+00:00";
    const NONCANONICAL: &str = "2026-01-02T03:04:05.123456Z";
    const INSERT:&str="INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)";
    // Historical, explicitly unqualified rows. Kinds and payloads are stored
    // data, not evidence that these bytes represent an admitted update.
    for (id, kind) in [
        (601i64, "edited_message"),
        (602, "message_reaction"),
        (603, "message_reaction_count"),
        (604, "chat_member"),
    ] {
        assert_eq!(
            tx.execute(
                INSERT,
                turso::params![
                    BOT,
                    id,
                    kind,
                    "{ \"x\": null }",
                    "dead",
                    i64::from(i32::MAX),
                    "synthetic archive failure",
                    CLOCK,
                    CLOCK
                ]
            )
            .await?,
            1
        );
        let receipt = read_native_receipt_on(&tx, BOT, id)
            .await?
            .context("stored positive row")?;
        assert_eq!(
            (receipt.bot_id, receipt.update_id, receipt.kind.as_str()),
            (BOT, id, kind)
        );
        assert_eq!(receipt.payload_text, "{ \"x\": null }");
        assert_eq!(receipt.payload, json!({"x":null}));
        assert_eq!(receipt.received_at, CLOCK);
        assert_eq!(receipt.evidence, StoredReceiptEvidence::LegacyUnqualified);
        assert_eq!(
            (
                receipt.archive.status,
                receipt.archive.attempts,
                receipt.archive.last_error.as_deref(),
                receipt.archive.processed_at.as_deref()
            ),
            (
                ArchiveStatus::Dead,
                i32::MAX,
                Some("synthetic archive failure"),
                Some(CLOCK)
            )
        );
    }
    // Each malformed value lives in its own row. These values are allowed by
    // the authored TEXT/INTEGER schema, so rejection genuinely tests the
    // reader rather than a failed INSERT or a missing key.
    for (id, attempts, payload, received, processed, expected) in [
        (
            611i64,
            i64::from(i32::MAX) + 1,
            "{}",
            CLOCK,
            CLOCK,
            "invalid stored archive attempts",
        ),
        (
            612,
            -1,
            "{}",
            CLOCK,
            CLOCK,
            "negative stored archive attempts",
        ),
        (
            613,
            0,
            "{}",
            NONCANONICAL,
            CLOCK,
            "invalid stored archive clock",
        ),
        (
            614,
            0,
            "{}",
            CLOCK,
            NONCANONICAL,
            "invalid stored archive clock",
        ),
        (615, 0, "{", CLOCK, CLOCK, "invalid stored inbox JSON"),
    ] {
        assert_eq!(
            tx.execute(
                INSERT,
                turso::params![
                    BOT,
                    id,
                    "message",
                    payload,
                    "done",
                    attempts,
                    "synthetic",
                    received,
                    processed
                ]
            )
            .await?,
            1
        );
        assert_eq!(
            read_native_receipt_on(&tx, BOT, id)
                .await
                .err()
                .context("present malformed row must fail decoding")?
                .to_string(),
            expected
        );
    }
    // Rejected by the real CHECK constraints. These are storage guards,
    // deliberately not presented as direct reader-level rejection tests.
    for (id, kind, status) in [
        (621i64, "bad-kind", "pending"),
        (622, "message", "bad-status"),
    ] {
        assert!(
            tx.execute(
                INSERT,
                turso::params![BOT, id, kind, "{}", status, 0i64, "synthetic", CLOCK, CLOCK]
            )
            .await
            .is_err()
        );
        assert!(read_native_receipt_on(&tx, BOT, id).await?.is_none());
    }
    assert!(tx.execute("INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,received_at,source_epoch)
        VALUES(?1,623,'message','{}',?2,1)",(BOT,CLOCK)).await.is_err());
    assert!(read_native_receipt_on(&tx, BOT, 623).await?.is_none());
    tx.rollback().await?;
    Ok(())
}

#[cfg(feature = "rules-turso")]
#[tokio::test]
#[ignore = "requires exact pinned synthetic native79 post-floor fixture directory"]
async fn imported_native79_rules_storage_lifecycle_preserves_source_clocks() {
    use super::store_turso::TursoRuleStore;
    let d = copy_pinned_native79_fixture();
    let path = d.path().join("target.db");
    let path = path.to_str().unwrap();
    let db = TursoRuleStore::open(path).await.unwrap();
    let state = db.read_state(11, -22, "r", "k").await.unwrap();
    assert_eq!((state.value, state.version), (None, 1));
    let state = db.read_state(11, -22, "r", "literal").await.unwrap();
    assert_eq!((state.value, state.version), (Some(Value::Null), 1));
    assert_eq!(
        db.revision(11, -22, 101).await.unwrap(),
        ("digest".into(), json!({"x":[null,true,7]}))
    );
    assert_eq!(db.reward_balance(11, -22, "u").await.unwrap(), 0);
    let due = db.due_timers(11, -22, 123, 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].payload, json!({"x":[null,true,7]}));
    let p = policy(11, -22);
    let plan = [
        RuleAction::StatePut {
            key: "k".into(),
            value: json!("updated"),
        },
        RuleAction::Points {
            user_id: "u".into(),
            delta: 1,
            business_key: "native79-storage-runtime".into(),
            reason: "synthetic".into(),
        },
    ];
    let read = [("k".to_owned(), 1)];
    let request = || CommitRequest {
        policy: &p,
        event_id: "native79-storage-runtime",
        rule_id: "r",
        revision_id: 101,
        is_stop: false,
        now: 124,
        read_set: &read,
        plan: &plan,
        timer_job_key: None,
        timer_generation: None,
    };
    assert!(matches!(
        db.commit_plan(request()).await.unwrap(),
        CommitOutcome::Committed { .. }
    ));
    assert!(matches!(
        db.commit_plan(request()).await.unwrap(),
        CommitOutcome::Duplicate
    ));
    db.mark_event_completed(11, -22, "e", 101).await.unwrap();
    assert_eq!(db.cancel_timers_for_rule(11, -22, "r").await.unwrap(), 1);
    drop(db);
    let reopened = TursoRuleStore::open(path).await.unwrap();
    assert_eq!(reopened.reward_balance(11, -22, "u").await.unwrap(), 1);
    let state = reopened.read_state(11, -22, "r", "k").await.unwrap();
    assert_eq!((state.value, state.version), (Some(json!("updated")), 2));
    drop(reopened);
    let database = turso::Builder::new_local(path).build().await.unwrap();
    let conn = database.connect().unwrap();
    let mut row = conn
        .query(
            "SELECT id FROM rule_rewards WHERE business_key='native79-storage-runtime'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        row.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        111
    );
    drop(row);
    // These are pre-existing historical clocks. PostgreSQL updates these three
    // fields on the equivalent storage mutations. No invented source history.
    let historical = "2026-01-02 03:04:05.123456+00:00";
    let mut stale = Vec::new();
    for (name, sql) in [
        (
            "state",
            "SELECT updated_at FROM rule_scope_state WHERE bot_id=11 AND chat_id=-22 AND rule_id='r' AND state_key='k'",
        ),
        (
            "event",
            "SELECT updated_at FROM rule_event_progress WHERE bot_id=11 AND chat_id=-22 AND event_id='e'",
        ),
        (
            "timer",
            "SELECT updated_at FROM rule_timers WHERE bot_id=11 AND chat_id=-22 AND rule_id='r' AND job_key='job'",
        ),
    ] {
        let mut rows = conn.query(sql, ()).await.unwrap();
        let value = rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap();
        if value == historical {
            stale.push(name);
        }
    }
    assert!(
        stale.is_empty(),
        "imported historical clocks failed to update: {stale:?}"
    );
    drop(conn);
    drop(database);

    // Explicit, synthetic-only after-image for a separate offline reverse
    // rehearsal. The default fixture test does not leave database files.
    if std::env::var("ANATASE_KEEP_SYNTHETIC_NATIVE79_AFTER").as_deref() == Ok("1") {
        let db = TursoRuleStore::open(path).await.unwrap();
        let actions = [
            RuleAction::StatePut {
                key: "reverse-json-null".into(),
                value: Value::Null,
            },
            RuleAction::PointsCompensate {
                original_business_key: "native79-storage-runtime".into(),
                reason: "synthetic reverse".into(),
            },
            RuleAction::Reply {
                text: "synthetic reverse queued effect".into(),
            },
            RuleAction::Schedule {
                job_key: "reverse-timer".into(),
                after_seconds: 10,
                payload: json!({"synthetic":true}),
            },
        ];
        let req = CommitRequest {
            policy: &p,
            event_id: "native79-reverse-after",
            rule_id: "r",
            revision_id: 101,
            is_stop: false,
            now: 125,
            read_set: &[],
            plan: &actions,
            timer_job_key: None,
            timer_generation: None,
        };
        let outcome = db.commit_plan(req.clone()).await.unwrap();
        assert!(matches!(outcome,CommitOutcome::Committed{outbox_ids} if outbox_ids==[121]));
        assert!(matches!(
            db.commit_plan(req).await.unwrap(),
            CommitOutcome::Duplicate
        ));
        db.mark_event_completed(11, -22, "native79-reverse-after", 101)
            .await
            .unwrap();
        db.append_audit(
            11,
            -22,
            &AuditEntry {
                event_id: "native79-reverse-after".into(),
                rule_id: "r".into(),
                revision_id: 101,
                outcome: "committed".into(),
                reason: None,
                trace_json: json!({"synthetic":true}),
                fuel_used: Some(3),
                duration_us: Some(7),
            },
        )
        .await
        .unwrap();
        assert_eq!(db.reward_balance(11, -22, "u").await.unwrap(), 0);
        let v = db
            .read_state(11, -22, "r", "reverse-json-null")
            .await
            .unwrap();
        assert_eq!((v.value, v.version), (Some(Value::Null), 1));
        assert!(
            db.due_timers(11, -22, 135, 10)
                .await
                .unwrap()
                .iter()
                .any(|t| t.job_key == "reverse-timer" && t.due_at == 135)
        );
        drop(db);
        let raw = turso::Builder::new_local(path).build().await.unwrap();
        let conn = raw.connect().unwrap();
        let mut rows = conn
            .query("select payload_json from rule_outbox where id=121", ())
            .await
            .unwrap();
        let payload = rows
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap();
        assert_eq!(
            serde_json::from_str::<RuleAction>(&payload).unwrap(),
            actions[2]
        );
        drop(rows);
        for (sql, expected) in [
            ("select compensates_id from rule_rewards where id=112", 111),
            (
                "select id from rule_audit_log where event_id='native79-reverse-after'",
                131,
            ),
        ] {
            let mut rows = conn.query(sql, ()).await.unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                expected
            );
        }
        drop(conn);
        drop(raw);
        let retained = d.keep();
        println!("SYNTHETIC_NATIVE79_AFTER={}", retained.display());
    }
}

#[cfg(feature = "rules-turso")]
#[tokio::test]
#[ignore = "requires exact pinned synthetic native79 post-floor fixture directory"]
async fn imported_native79_rules_reaction_and_flood_deletions() {
    use super::store_turso::TursoRuleStore;
    let d = copy_pinned_native79_fixture();
    let path = d.path().join("target.db");
    let path = path.to_str().unwrap();
    let db = TursoRuleStore::open(path).await.unwrap();
    // Both rows are part of the independently pinned source. Repeated
    // delivery must not restore the old reaction. An event precisely on
    // the two-day flood retention edge must disappear, not merely hide.
    assert_eq!(
        db.apply_reaction(11, -22, 42, "u", false, "fixture-delete-like")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        db.apply_reaction(11, -22, 42, "u", true, "fixture-delete-like")
            .await
            .unwrap(),
        0
    );
    db.record_flood_message(11, -22, "u", 43, 172923)
        .await
        .unwrap();
    assert_eq!(db.flood_count_24h(11, -22, "u", 172923).await.unwrap(), 1);
    drop(db);
    let db = TursoRuleStore::open(path).await.unwrap();
    assert_eq!(db.flood_count_24h(11, -22, "u", 172923).await.unwrap(), 1);
    drop(db);
    let raw = turso::Builder::new_local(path).build().await.unwrap();
    let conn = raw.connect().unwrap();
    for (sql, expected) in [
        (
            "SELECT count(*) FROM rule_message_likes WHERE bot_id=11 AND chat_id=-22 AND message_id=42 AND user_id='u'",
            0,
        ),
        (
            "SELECT count(*) FROM rule_reaction_events WHERE bot_id=11 AND chat_id=-22 AND event_id='fixture-delete-like'",
            1,
        ),
        (
            "SELECT count(*) FROM rule_reaction_events WHERE bot_id=11 AND chat_id=-22 AND event_id='e'",
            1,
        ),
        (
            "SELECT count(*) FROM rule_flood_events WHERE bot_id=11 AND chat_id=-22 AND message_id=42",
            0,
        ),
        (
            "SELECT count(*) FROM rule_flood_events WHERE bot_id=11 AND chat_id=-22 AND message_id=43 AND user_id='u' AND occurred_at=172923",
            1,
        ),
    ] {
        let mut rows = conn.query(sql, ()).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            expected
        );
        assert!(rows.next().await.unwrap().is_none());
    }
    drop(conn);
    drop(raw);
    if std::env::var("ANATASE_KEEP_SYNTHETIC_NATIVE79_DELETE_AFTER").as_deref() == Ok("1") {
        let retained = d.keep();
        println!("SYNTHETIC_NATIVE79_DELETE_AFTER={}", retained.display());
    }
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
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    let socket_fixture = std::env::var_os("RULES_TEST_PG_SOCKET");
    let options: PgConnectOptions = if let Some(directory) = &socket_fixture {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileTypeExt;
            let directory = std::path::Path::new(directory).canonicalize().unwrap();
            assert_eq!(
                directory.file_name().unwrap(),
                "rules-pg-retention-synthetic"
            );
            assert!(
                fs::symlink_metadata(directory.join(".s.PGSQL.5432"))
                    .unwrap()
                    .file_type()
                    .is_socket()
            );
            PgConnectOptions::new()
                .socket(&directory)
                .port(5432)
                .username("postgres")
                .database("anatase_rules_synthetic")
                .ssl_mode(sqlx::postgres::PgSslMode::Disable)
        }
        #[cfg(not(unix))]
        panic!("Unix fixture socket is only available on Unix");
    } else {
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
        url.parse().unwrap()
    };
    let pool = PgPoolOptions::new()
        .connect_with(options.clone())
        .await
        .unwrap();
    if socket_fixture.is_some() {
        let local: bool = sqlx::query_scalar(
            "select inet_server_addr() is null and current_database()='anatase_rules_synthetic'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(local, "only a local fixture socket");
        let marker: String = sqlx::query_scalar("select marker from rules_pg_fixture.provenance")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(marker, "local-synthetic-rules-retention");
    }
    let mut previous = sqlx::migrate!("./migrations");
    previous.migrations = previous
        .iter()
        .filter(|m| m.version < 20261223200000)
        .cloned()
        .collect::<Vec<_>>()
        .into();
    previous.run(&pool).await.unwrap();
    // Existing inbox schema, before provenance/rules migrations. This legacy
    // row must survive the additive upgrade bit-for-bit, unqualified.
    let legacy_payload = acceptance_payload(ACCEPT_UPGRADE_LEGACY);
    assert_eq!(
        crate::db::inbox::record_update(
            &pool,
            ACCEPT_FIXTURE_BOT,
            ACCEPT_UPGRADE_LEGACY,
            "message",
            legacy_payload
        )
        .await
        .unwrap(),
        crate::db::inbox::InboxDecision::Recorded
    );
    let pre_upgrade = acceptance_archive(&pool, ACCEPT_UPGRADE_LEGACY)
        .await
        .unwrap();
    sqlx::query("insert into public.telegram_messages(chat_id,message_id,user_id,text) values(-1,42,100,'fixture')").execute(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        acceptance_archive(&pool, ACCEPT_UPGRADE_LEGACY)
            .await
            .unwrap(),
        pre_upgrade
    );
    assert_eq!(
        observe_stored_provenance(&pool, ACCEPT_UPGRADE_LEGACY).await,
        Some(StoredReceiptEvidence::LegacyUnqualified)
    );
    assert_provenance_shape(&pool).await;
    let db = PgRuleStore::new(pool.clone());
    let mut reaction = msg(13);
    reaction.event_kind = "reaction.changed".into();
    db.event_facts(&mut reaction).await.unwrap();
    assert_eq!(reaction.message_author.as_deref(), Some("100"));
    storage_contract(&db).await;
    control_plane(&db).await;
    let receipt = prepare_inbox_consumer_fixture(&pool).await;
    let (accepted, canonical) = prepare_transactional_acceptance_fixture(&pool).await;
    pool.close().await;
    let reopened = PgPoolOptions::new().connect_with(options).await.unwrap();
    crate::db::verify_migration_journals(&reopened)
        .await
        .unwrap();
    replay_inbox_consumer_fixture(&reopened, receipt).await;
    replay_transactional_acceptance_fixture(&reopened, accepted, canonical).await;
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

// Synthetic transaction seam only. There is deliberately no production API:
// the historical receipt schema carries no admission provenance or epoch.
const ACCEPT_FIXTURE_BOT: i64 = 721_400_017;
const ACCEPT_FIXTURE_CHAT: i64 = -721_400_019;
const ACCEPT_COMMITTED: i64 = 4101;
const ACCEPT_ROLLBACK: i64 = 4102;
const ACCEPT_LEGACY: i64 = 4103;
const ACCEPT_STALE: i64 = 4104;
const ACCEPT_ORPHAN: i64 = 4105;
const ACCEPT_LEGACY_PAIRED: i64 = 4106;
const ACCEPT_PIN_MISMATCH: i64 = 4107;
const ACCEPT_V1_COMMITTED: i64 = 4108;
const ACCEPT_V1_ROLLBACK: i64 = 4109;
const ACCEPT_V1_STALE: i64 = 4110;
const ACCEPT_UPGRADE_LEGACY: i64 = 4111;
const ACCEPT_V1_BAD_SCOPE: i64 = 4112;
type StagedAcceptance = (chrono::DateTime<chrono::Utc>, i64);
type AcceptanceArchive = (String, Value, chrono::DateTime<chrono::Utc>, String, i32);
type AcceptancePin = (i64, i64, String);

fn acceptance_payload(id: i64) -> Value {
    let wire: teloxide::types::Update = serde_json::from_value(json!({
        "update_id": id,
        "message": {
            "message_id": 55,
            "chat": {"id": ACCEPT_FIXTURE_CHAT, "type": "supergroup", "title": "Synthetic"},
            "from": {"id": 44, "is_bot": false, "first_name": "Synthetic"},
            "date": 1700000000,
            "text": "transaction fixture"
        }
    }))
    .unwrap();
    serde_json::to_value(wire).unwrap()
}

async fn acceptance_archive(pool: &sqlx::PgPool, id: i64) -> Option<AcceptanceArchive> {
    sqlx::query_as(
        "select kind, payload, received_at, status, attempts \
         from public.telegram_update_inbox where bot_id=$1 and update_id=$2",
    )
    .bind(ACCEPT_FIXTURE_BOT)
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn acceptance_pins(pool: &sqlx::PgPool, id: i64) -> Vec<AcceptancePin> {
    sqlx::query_as(
        "select chat_id, revision_id, status from public.rule_event_progress \
         where bot_id=$1 and event_id=$2 order by chat_id",
    )
    .bind(ACCEPT_FIXTURE_BOT)
    .bind(id.to_string())
    .fetch_all(pool)
    .await
    .unwrap()
}

// Synthetic source labels are explicit test input, NOT an authority token.
#[derive(Clone, Copy)]
struct FixtureSource {
    lineage: &'static str,
    epoch: i64,
    generation: i64,
}
const FIXTURE_SOURCE: FixtureSource = FixtureSource {
    lineage: "fixture-source",
    epoch: 1,
    generation: 11,
};
use crate::db::inbox::versioned_receipt::{
    ProvenanceColumns, StoredDisposition, StoredReceiptEvidence,
};
const PROVENANCE_READ: &str = "select admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id,rule_disposition_reason from public.telegram_update_inbox where bot_id=$1 and update_id=$2";
async fn observe_stored_provenance(pool: &sqlx::PgPool, id: i64) -> Option<StoredReceiptEvidence> {
    sqlx::query_as::<_, ProvenanceColumns>(PROVENANCE_READ)
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
        .map(|row| row.decode().unwrap())
}
#[derive(Debug, PartialEq, Eq)]
struct StagedReceiptStorage {
    original: StagedAcceptance,
    evidence: StoredReceiptEvidence,
}

// Observations from legacy rows remain unqualified even with new nullable
// schema fields. This is not an ACK/authority decision.
#[derive(Debug, PartialEq, Eq)]
enum CurrentReceiptEvidence {
    AbsentBoth,
    ArchiveWithoutPin,
    MatchingPairUnqualified,
    ObservedPinMismatch,
    SourceEpochUnresolved,
}

// Model outcomes were generated independently from the reviewed v2 finite
// contract. Current-schema evidence is intentionally weaker than that model.
// This helper cannot convert a SQL pair into a receipt/ACK capability.
async fn observe_receipt_contract(
    pool: &sqlx::PgPool,
    update: i64,
    independently_expected_pin: i64,
    compare_source_epoch: bool,
) -> CurrentReceiptEvidence {
    let archive = acceptance_archive(pool, update).await;
    let pins = acceptance_pins(pool, update).await;
    // New columns don't imply eligibility: only legacy all-null evidence
    // belongs in this prior projection, including the atomic legacy pair.
    let evidence = observe_stored_provenance(pool, update).await;
    assert_eq!(
        evidence,
        archive
            .as_ref()
            .map(|_| StoredReceiptEvidence::LegacyUnqualified)
    );
    if archive.is_none() {
        assert!(
            pins.is_empty(),
            "this gate expects neither durable fact, not an orphan"
        );
        return CurrentReceiptEvidence::AbsentBoth;
    }
    if pins.is_empty() {
        return CurrentReceiptEvidence::ArchiveWithoutPin;
    }
    if pins.len() != 1
        || pins[0].0 != ACCEPT_FIXTURE_CHAT
        || pins[0].1 != independently_expected_pin
    {
        return CurrentReceiptEvidence::ObservedPinMismatch;
    }
    if compare_source_epoch {
        return CurrentReceiptEvidence::SourceEpochUnresolved;
    }
    CurrentReceiptEvidence::MatchingPairUnqualified
}

fn assert_receipt_model_vectors() {
    let vectors: Value =
        serde_json::from_str(include_str!("receipt_contract_v2_cases.json")).unwrap();
    assert_eq!(
        vectors["model_sha256"],
        "6968c85e3179fedff3c1c1a2c3ac80858ed03f4278f0a79ed4b7e5be42befd03"
    );
    let cases = vectors["cases"].as_object().unwrap();
    assert_eq!(cases.len(), 6);
    // These are independent model expectations, not observed ACKs in SQL.
    for (id, ack, reason) in [
        ("receipt_rollback_no_facts", false, "rolled-back"),
        (
            "legacy_unpinned_no_admission",
            false,
            "unqualified-or-unsupported-provenance",
        ),
        (
            "legacy_paired_no_admission",
            false,
            "unqualified-or-unsupported-provenance",
        ),
        ("unknown_commit_reopen_original", true, "existing-original"),
        ("source_epoch_collision", false, "source-collision"),
    ] {
        assert_eq!(cases[id]["expected_model_ack"], ack, "{id}");
        assert_eq!(cases[id]["model_result"], reason, "{id}");
    }
    assert_eq!(
        cases["original_pin_mismatch"]["model_mutant_rejected"],
        "original receipt rewritten"
    );
}

// This fixture receives only known synthetic rows under its unique scope.
// Returns an UNCONFIRMED staged tuple: the caller must commit before use.
// A matching historical row in production is not an admitted receipt proof.
async fn stage_acceptance_fixture(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &Value,
    proposed_revision: i64,
) -> anyhow::Result<StagedAcceptance> {
    Ok(
        stage_pinned_storage_fixture(tx, payload, proposed_revision, None)
            .await?
            .original,
    )
}

// Storage-only stage. All fields are synthetic; no production caller, lease,
// policy selection, ACK or rule execution. Both writes use caller's transaction.
async fn stage_pinned_storage_fixture(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &Value,
    proposed_revision: i64,
    source: Option<FixtureSource>,
) -> anyhow::Result<StagedReceiptStorage> {
    use teloxide::types::UpdateKind;
    let wire: teloxide::types::Update = serde_json::from_value(payload.clone())?;
    // Only the existing five-kind inbox profile, no widening or discard hack.
    let kind = match wire.kind {
        UpdateKind::Message(_) => "message",
        UpdateKind::EditedMessage(_) => "edited_message",
        UpdateKind::MessageReaction(_) => "message_reaction",
        UpdateKind::MessageReactionCount(_) => "message_reaction_count",
        UpdateKind::ChatMember(_) => "chat_member",
        _ => anyhow::bail!("outside fixture receipt profile"),
    };
    let id = i64::from(wire.id.0);
    let normalized = super::ingress::normalize(
        &serde_json::from_value(payload.clone())?,
        ACCEPT_FIXTURE_BOT,
        0,
    )
    .ok_or_else(|| anyhow::anyhow!("fixture normalization absent"))?;
    anyhow::ensure!(
        normalized.chat_id == ACCEPT_FIXTURE_CHAT && normalized.event_id == id.to_string(),
        "fixture scope/event mismatch"
    );
    let inserted = sqlx::query_scalar::<_, i64>(
        "insert into public.telegram_update_inbox(bot_id,update_id,kind,payload,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id) \
         values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) on conflict(bot_id,update_id) do nothing returning update_id",
    )
    .bind(ACCEPT_FIXTURE_BOT)
    .bind(id)
    .bind(kind)
    .bind(payload)
    .bind(source.map(|_|1_i16)).bind(source.map(|v|v.lineage)).bind(source.map(|v|v.epoch)).bind(source.map(|v|v.generation))
    .bind(source.map(|_|ACCEPT_FIXTURE_CHAT)).bind(source.map(|_|"pinned")).bind(source.map(|_|proposed_revision))
    .fetch_optional(&mut **tx)
    .await?
    .is_some();
    let (old_kind, old_payload, clock): (String, Value, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as(
            "select kind,payload,received_at from public.telegram_update_inbox \
                        where bot_id=$1 and update_id=$2 for update",
        )
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
    anyhow::ensure!(
        old_kind == kind && &old_payload == payload,
        "receipt kind/payload mismatch before pin"
    );
    let evidence = sqlx::query_as::<_, ProvenanceColumns>(PROVENANCE_READ)
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?
        .decode()?;
    match (source, &evidence) {
        (None, StoredReceiptEvidence::LegacyUnqualified) => {}
        (
            Some(input),
            StoredReceiptEvidence::VersionedShape {
                lineage,
                epoch,
                chat,
                disposition: StoredDisposition::Pinned(_),
                ..
            },
        ) => {
            anyhow::ensure!(
                lineage == input.lineage && *epoch == input.epoch,
                "source lineage/epoch collision"
            );
            anyhow::ensure!(*chat == ACCEPT_FIXTURE_CHAT, "admitted scope mismatch");
        }
        (Some(_), StoredReceiptEvidence::LegacyUnqualified) => {
            anyhow::bail!("legacy receipt lacks admission provenance")
        }
        _ => anyhow::bail!("incompatible receipt disposition/profile"),
    }
    let pins: Vec<AcceptancePin> = sqlx::query_as(
        "select chat_id,revision_id,status from public.rule_event_progress \
         where bot_id=$1 and event_id=$2 order by chat_id for update",
    )
    .bind(ACCEPT_FIXTURE_BOT)
    .bind(id.to_string())
    .fetch_all(&mut **tx)
    .await?;
    let revision =
        if inserted {
            anyhow::ensure!(pins.is_empty(), "new receipt has orphan rule pin");
            // New pin must still be the accepted active revision. Lock its
            // row through commit; do not hold this across external operations.
            let active: Option<i64> = sqlx::query_scalar(
                "select revision_id from public.rule_revisions \
             where bot_id=$1 and chat_id=$2 and is_active for share",
            )
            .bind(ACCEPT_FIXTURE_BOT)
            .bind(ACCEPT_FIXTURE_CHAT)
            .fetch_optional(&mut **tx)
            .await?;
            anyhow::ensure!(
                active == Some(proposed_revision),
                "proposed active revision changed"
            );
            sqlx::query(
            "insert into public.rule_event_progress(bot_id,chat_id,event_id,revision_id,status) \
             values($1,$2,$3,$4,'running')",
        ).bind(ACCEPT_FIXTURE_BOT).bind(ACCEPT_FIXTURE_CHAT).bind(id.to_string())
            .bind(proposed_revision).execute(&mut **tx).await?;
            proposed_revision
        } else {
            anyhow::ensure!(
                pins.len() == 1 && pins[0].0 == ACCEPT_FIXTURE_CHAT,
                "existing receipt lacks unique original rule pin"
            );
            let revision = pins[0].1;
            let known: Option<i64> = sqlx::query_scalar(
                "select revision_id from public.rule_revisions \
             where bot_id=$1 and chat_id=$2 and revision_id=$3",
            )
            .bind(ACCEPT_FIXTURE_BOT)
            .bind(ACCEPT_FIXTURE_CHAT)
            .bind(revision)
            .fetch_optional(&mut **tx)
            .await?;
            anyhow::ensure!(known == Some(revision), "original revision missing");
            revision
        };
    if let StoredReceiptEvidence::VersionedShape {
        disposition: StoredDisposition::Pinned(witness),
        ..
    } = &evidence
    {
        anyhow::ensure!(*witness == revision, "original revision witness mismatch");
    }
    Ok(StagedReceiptStorage {
        original: (clock, revision),
        evidence,
    })
}

async fn prepare_transactional_acceptance_fixture(
    pool: &sqlx::PgPool,
) -> (StagedAcceptance, StagedReceiptStorage) {
    use crate::db::inbox::{self, InboxDecision};
    let store = PgRuleStore::new(pool.clone());
    let source = dir();
    let file = source.path().join("all.rule.json");
    fs::write(&file, RULES).unwrap();
    let router = ScopeRuleRouter::new(
        policy(ACCEPT_FIXTURE_BOT, ACCEPT_FIXTURE_CHAT),
        source.path(),
    );
    assert_eq!(
        router.startup_load(&store).await.unwrap().active_revision,
        1
    );

    // Independent connection cannot see either uncommitted fact. Rollback
    // removes both: this is a real transaction, not two mock status flags.
    let mut tx = pool.begin().await.unwrap();
    let staged = stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_ROLLBACK), 1)
        .await
        .unwrap();
    assert_eq!(staged.1, 1);
    assert!(acceptance_archive(pool, ACCEPT_ROLLBACK).await.is_none());
    assert!(acceptance_pins(pool, ACCEPT_ROLLBACK).await.is_empty());
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, ACCEPT_ROLLBACK).await.is_none());
    assert!(acceptance_pins(pool, ACCEPT_ROLLBACK).await.is_empty());
    assert_receipt_model_vectors();
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_ROLLBACK, 1, false).await,
        CurrentReceiptEvidence::AbsentBoth,
        "receipt_rollback_no_facts"
    );

    let mut tx = pool.begin().await.unwrap();
    let witness = stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_COMMITTED), 1)
        .await
        .unwrap();
    assert!(acceptance_archive(pool, ACCEPT_COMMITTED).await.is_none());
    assert!(acceptance_pins(pool, ACCEPT_COMMITTED).await.is_empty());
    tx.commit().await.unwrap();
    // Commit really succeeded for this observer. Simulate only the caller
    // losing the local confirmation by not yielding the staged tuple to a
    // consumer; the next owner must reconstruct it from durable readback.
    // This is NOT a PostgreSQL driver/transport lost-response test.
    let confirmed = acceptance_archive(pool, ACCEPT_COMMITTED).await.unwrap();
    assert_eq!(
        confirmed,
        (
            "message".into(),
            acceptance_payload(ACCEPT_COMMITTED),
            witness.0,
            "pending".into(),
            0
        )
    );
    assert_eq!(
        acceptance_pins(pool, ACCEPT_COMMITTED).await,
        vec![(ACCEPT_FIXTURE_CHAT, 1, "running".into())]
    );
    inbox::mark_done(pool, ACCEPT_FIXTURE_BOT, ACCEPT_COMMITTED)
        .await
        .unwrap();

    // Legacy receipt has no independent pinned disposition. Do not silently
    // claim it as a new accepted rule event after a version transition.
    assert_eq!(
        inbox::record_update(
            pool,
            ACCEPT_FIXTURE_BOT,
            ACCEPT_LEGACY,
            "message",
            acceptance_payload(ACCEPT_LEGACY)
        )
        .await
        .unwrap(),
        InboxDecision::Recorded
    );
    assert!(acceptance_pins(pool, ACCEPT_LEGACY).await.is_empty());
    assert_eq!(
        inbox::record_update(
            pool,
            ACCEPT_FIXTURE_BOT,
            ACCEPT_LEGACY_PAIRED,
            "message",
            acceptance_payload(ACCEPT_LEGACY_PAIRED)
        )
        .await
        .unwrap(),
        InboxDecision::Recorded
    );
    assert_eq!(
        store
            .pin_event(
                ACCEPT_FIXTURE_BOT,
                ACCEPT_FIXTURE_CHAT,
                &ACCEPT_LEGACY_PAIRED.to_string(),
                1
            )
            .await
            .unwrap(),
        (1, false)
    );
    inbox::mark_done(pool, ACCEPT_FIXTURE_BOT, ACCEPT_LEGACY_PAIRED)
        .await
        .unwrap();
    let canonical = prepare_versioned_storage_fixture(pool).await;
    fs::write(&file, RULES.replace("цены", "новый тариф")).unwrap();
    assert_eq!(router.reload(&store).await.unwrap().active_revision, 2);
    // Synthetic mismatching independent pin: old archive plus separately
    // pinned revision 2 is not evidence of the independently expected rev1.
    assert_eq!(
        inbox::record_update(
            pool,
            ACCEPT_FIXTURE_BOT,
            ACCEPT_PIN_MISMATCH,
            "message",
            acceptance_payload(ACCEPT_PIN_MISMATCH)
        )
        .await
        .unwrap(),
        InboxDecision::Recorded
    );
    assert_eq!(
        store
            .pin_event(
                ACCEPT_FIXTURE_BOT,
                ACCEPT_FIXTURE_CHAT,
                &ACCEPT_PIN_MISMATCH.to_string(),
                2
            )
            .await
            .unwrap(),
        (2, false)
    );
    // The test observer retains the original durable tuple only as its oracle,
    // not as runtime input to the reconstructed acceptance stage.
    ((confirmed.2, 1), canonical)
}

async fn replay_transactional_acceptance_fixture(
    pool: &sqlx::PgPool,
    oracle: StagedAcceptance,
    canonical: StagedReceiptStorage,
) {
    let payload = acceptance_payload(ACCEPT_COMMITTED);
    let store = PgRuleStore::new(pool.clone());
    let old = acceptance_archive(pool, ACCEPT_COMMITTED).await.unwrap();
    let pins = acceptance_pins(pool, ACCEPT_COMMITTED).await;
    assert_eq!(
        old,
        (
            "message".into(),
            payload.clone(),
            oracle.0,
            "done".into(),
            0
        )
    );
    assert_eq!(pins, vec![(ACCEPT_FIXTURE_CHAT, 1, "running".into())]);
    assert_eq!(
        store
            .load_active_revision(ACCEPT_FIXTURE_BOT, ACCEPT_FIXTURE_CHAT)
            .await
            .unwrap()
            .unwrap()
            .revision_id,
        2
    );

    let mut tx = pool.begin().await.unwrap();
    let recovered = stage_acceptance_fixture(&mut tx, &payload, 2)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        recovered, oracle,
        "equivalent replay retains original clock and rev1"
    );

    // The current schema preserved the transaction's original facts, but
    // cannot supply admission authority. Even the model's valid v1 reopen
    // must be reported as unresolved in this legacy SQL projection.
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_COMMITTED, oracle.1, false).await,
        CurrentReceiptEvidence::MatchingPairUnqualified,
        "unknown_commit_reopen_original"
    );
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_COMMITTED, oracle.1, true).await,
        CurrentReceiptEvidence::SourceEpochUnresolved,
        "source_epoch_collision: no stored source epoch to compare"
    );
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_LEGACY, 1, false).await,
        CurrentReceiptEvidence::ArchiveWithoutPin,
        "legacy_unpinned_no_admission"
    );
    let legacy_pair = acceptance_archive(pool, ACCEPT_LEGACY_PAIRED)
        .await
        .unwrap();
    let legacy_pin = acceptance_pins(pool, ACCEPT_LEGACY_PAIRED).await;
    assert_eq!(legacy_pin, vec![(ACCEPT_FIXTURE_CHAT, 1, "running".into())]);
    let mut tx = pool.begin().await.unwrap();
    let legacy_tuple =
        stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_LEGACY_PAIRED), 2)
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        legacy_tuple,
        (legacy_pair.2, 1),
        "existing helper returns structure, not provenance"
    );
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_LEGACY_PAIRED, 1, false).await,
        CurrentReceiptEvidence::MatchingPairUnqualified,
        "legacy_paired_no_admission"
    );
    let wrong_pin = acceptance_pins(pool, ACCEPT_PIN_MISMATCH).await;
    assert_eq!(wrong_pin, vec![(ACCEPT_FIXTURE_CHAT, 2, "running".into())]);
    let wrong_archive = acceptance_archive(pool, ACCEPT_PIN_MISMATCH).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let wrong_tuple =
        stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_PIN_MISMATCH), 2)
            .await
            .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        wrong_tuple,
        (wrong_archive.2, 2),
        "current helper cannot establish independently expected original pin"
    );
    assert_eq!(
        observe_receipt_contract(pool, ACCEPT_PIN_MISMATCH, 1, false).await,
        CurrentReceiptEvidence::ObservedPinMismatch,
        "original_pin_mismatch"
    );
    assert_eq!(
        acceptance_archive(pool, ACCEPT_LEGACY_PAIRED)
            .await
            .unwrap(),
        legacy_pair
    );
    assert_eq!(
        acceptance_pins(pool, ACCEPT_LEGACY_PAIRED).await,
        legacy_pin
    );
    assert_eq!(
        acceptance_archive(pool, ACCEPT_PIN_MISMATCH).await.unwrap(),
        wrong_archive
    );
    assert_eq!(acceptance_pins(pool, ACCEPT_PIN_MISMATCH).await, wrong_pin);
    assert_eq!(
        acceptance_archive(pool, ACCEPT_COMMITTED).await.unwrap(),
        old
    );
    assert_eq!(acceptance_pins(pool, ACCEPT_COMMITTED).await, pins);

    // Same update identity with changed content or a different valid legacy
    // kind must be rejected before the existing pin or receipt is touched.
    let mut changed = payload.clone();
    changed["message"]["text"] = json!("changed synthetic text");
    let mut edited = payload.clone();
    let mut message = edited.as_object_mut().unwrap().remove("message").unwrap();
    message["edit_date"] = json!(1700000001);
    edited["edited_message"] = message;
    for conflict in [changed, edited] {
        let mut tx = pool.begin().await.unwrap();
        let err = stage_acceptance_fixture(&mut tx, &conflict, 2)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "receipt kind/payload mismatch before pin");
        tx.rollback().await.unwrap();
        assert_eq!(
            acceptance_archive(pool, ACCEPT_COMMITTED).await.unwrap(),
            old
        );
        assert_eq!(acceptance_pins(pool, ACCEPT_COMMITTED).await, pins);
    }

    let legacy_before = acceptance_archive(pool, ACCEPT_LEGACY).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_LEGACY), 2)
            .await
            .unwrap_err()
            .to_string(),
        "existing receipt lacks unique original rule pin"
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        acceptance_archive(pool, ACCEPT_LEGACY).await.unwrap(),
        legacy_before
    );
    assert!(acceptance_pins(pool, ACCEPT_LEGACY).await.is_empty());

    // A stale captured active revision cannot confirm a new receipt; no
    // leftover raw row when the same transaction is rolled back.
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_STALE), 1)
            .await
            .unwrap_err()
            .to_string(),
        "proposed active revision changed"
    );
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, ACCEPT_STALE).await.is_none());
    assert!(acceptance_pins(pool, ACCEPT_STALE).await.is_empty());

    // A historical progress row alone is not authority to recreate its
    // missing receipt. Keep the existing pin; reject the tentative insert.
    store
        .pin_event(
            ACCEPT_FIXTURE_BOT,
            ACCEPT_FIXTURE_CHAT,
            &ACCEPT_ORPHAN.to_string(),
            1,
        )
        .await
        .unwrap();
    let orphan = acceptance_pins(pool, ACCEPT_ORPHAN).await;
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        stage_acceptance_fixture(&mut tx, &acceptance_payload(ACCEPT_ORPHAN), 2)
            .await
            .unwrap_err()
            .to_string(),
        "new receipt has orphan rule pin"
    );
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, ACCEPT_ORPHAN).await.is_none());
    assert_eq!(acceptance_pins(pool, ACCEPT_ORPHAN).await, orphan);

    replay_versioned_storage_fixture(pool, canonical).await;
    // The acceptance seam has no transport or rule-evaluation side effect.
    for id in [
        ACCEPT_COMMITTED,
        ACCEPT_ROLLBACK,
        ACCEPT_LEGACY,
        ACCEPT_STALE,
        ACCEPT_ORPHAN,
        ACCEPT_LEGACY_PAIRED,
        ACCEPT_PIN_MISMATCH,
        ACCEPT_V1_COMMITTED,
        ACCEPT_V1_ROLLBACK,
        ACCEPT_V1_STALE,
        ACCEPT_UPGRADE_LEGACY,
        ACCEPT_V1_BAD_SCOPE,
    ] {
        let (audit, delivery) = store
            .diagnostics(ACCEPT_FIXTURE_BOT, ACCEPT_FIXTURE_CHAT, &id.to_string())
            .await
            .unwrap();
        assert!(audit.is_empty() && delivery.is_empty());
        sqlx::query(
            "delete from public.rule_event_progress where bot_id=$1 and chat_id=$2 and event_id=$3",
        )
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(ACCEPT_FIXTURE_CHAT)
        .bind(id.to_string())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("delete from public.telegram_update_inbox where bot_id=$1 and update_id=$2")
            .bind(ACCEPT_FIXTURE_BOT)
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("delete from public.rule_revisions where bot_id=$1 and chat_id=$2")
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(ACCEPT_FIXTURE_CHAT)
        .execute(pool)
        .await
        .unwrap();
}

// No new CI test inventory: invoked by the existing isolated PG test.
fn assert_provenance_constraint(error: sqlx::Error, expected: &str) {
    let db = error
        .as_database_error()
        .expect("database constraint error");
    assert_eq!(db.code().as_deref(), Some("23514"));
    assert_eq!(db.constraint(), Some(expected));
}

async fn assert_provenance_shape(pool: &sqlx::PgPool) {
    // Same independently specified malformed shapes as the planned TEMP-only SQL;
    // exercise the actual additive migration against disposable synthetic rows.
    #[derive(Clone, Copy)]
    struct Shape {
        version: Option<i16>,
        lineage: Option<&'static str>,
        epoch: Option<i64>,
        generation: Option<i64>,
        chat: Option<i64>,
        disposition: Option<&'static str>,
        revision: Option<i64>,
        reason: Option<&'static str>,
    }
    let pinned = Shape {
        version: Some(1),
        lineage: Some("S"),
        epoch: Some(1),
        generation: Some(1),
        chat: Some(-1),
        disposition: Some("pinned"),
        revision: Some(1),
        reason: None,
    };
    let legacy = Shape {
        version: None,
        lineage: None,
        epoch: None,
        generation: None,
        chat: None,
        disposition: None,
        revision: None,
        reason: None,
    };
    let disabled = Shape {
        disposition: Some("authoritative_disabled"),
        revision: None,
        reason: Some("rules_disabled"),
        ..pinned
    };
    let cases = [
        (
            "legacy partial",
            Shape {
                lineage: Some("S"),
                ..legacy
            },
        ),
        (
            "missing version",
            Shape {
                version: None,
                ..pinned
            },
        ),
        (
            "missing source",
            Shape {
                lineage: None,
                ..pinned
            },
        ),
        (
            "missing epoch",
            Shape {
                epoch: None,
                ..pinned
            },
        ),
        (
            "missing owner",
            Shape {
                generation: None,
                ..pinned
            },
        ),
        (
            "zero owner",
            Shape {
                generation: Some(0),
                ..pinned
            },
        ),
        (
            "missing scope",
            Shape {
                chat: None,
                ..pinned
            },
        ),
        (
            "missing disposition",
            Shape {
                disposition: None,
                ..pinned
            },
        ),
        (
            "missing revision",
            Shape {
                revision: None,
                ..pinned
            },
        ),
        (
            "pin terminal reason",
            Shape {
                reason: Some("rules_disabled"),
                ..pinned
            },
        ),
        (
            "disabled with pin",
            Shape {
                revision: Some(1),
                ..disabled
            },
        ),
        (
            "disabled missing reason",
            Shape {
                reason: None,
                ..disabled
            },
        ),
        (
            "disabled invalid reason",
            Shape {
                reason: Some("transient_unavailable"),
                ..disabled
            },
        ),
        (
            "unavailable terminal",
            Shape {
                disposition: Some("retryable"),
                reason: None,
                ..disabled
            },
        ),
        (
            "future version",
            Shape {
                version: Some(99),
                ..pinned
            },
        ),
    ];
    const INSERT: &str = "insert into public.telegram_update_inbox(bot_id,update_id,kind,payload,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id,rule_disposition_reason) values($1,$2,'message',$3,$4,$5,$6,$7,$8,$9,$10,$11)";
    for (
        offset,
        (
            label,
            Shape {
                version,
                lineage,
                epoch,
                generation,
                chat,
                disposition,
                revision,
                reason,
            },
        ),
    ) in cases.into_iter().enumerate()
    {
        let id = 4200 + i64::try_from(offset).unwrap();
        let mut tx = pool.begin().await.unwrap();
        let result = sqlx::query(INSERT)
            .bind(ACCEPT_FIXTURE_BOT)
            .bind(id)
            .bind(acceptance_payload(id))
            .bind(version)
            .bind(lineage)
            .bind(epoch)
            .bind(generation)
            .bind(chat)
            .bind(disposition)
            .bind(revision)
            .bind(reason)
            .execute(&mut *tx)
            .await;
        let error = result.expect_err(label);
        assert_provenance_constraint(error, "telegram_update_inbox_provenance_shape");
        tx.rollback().await.unwrap();
        assert!(acceptance_archive(pool, id).await.is_none());
        assert!(observe_stored_provenance(pool, id).await.is_none());
        assert!(acceptance_pins(pool, id).await.is_empty());
    }
    // Positive *shape only*: no authority asserted for disabled configuration.
    // The test writes a symbolic disposition then rolls it back; no rule pin.
    let id = 4215;
    let mut tx = pool.begin().await.unwrap();
    let result = sqlx::query(INSERT)
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(id)
        .bind(acceptance_payload(id))
        .bind(1_i16)
        .bind("S")
        .bind(1_i64)
        .bind(11_i64)
        .bind(ACCEPT_FIXTURE_CHAT)
        .bind("authoritative_disabled")
        .bind(None::<i64>)
        .bind("rules_disabled")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(result.rows_affected(), 1);
    let stored = sqlx::query_as::<_, ProvenanceColumns>(PROVENANCE_READ)
        .bind(ACCEPT_FIXTURE_BOT)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .unwrap()
        .decode()
        .unwrap();
    assert_eq!(
        stored,
        StoredReceiptEvidence::VersionedShape {
            lineage: "S".into(),
            epoch: 1,
            original_generation: 11,
            chat: ACCEPT_FIXTURE_CHAT,
            disposition: StoredDisposition::ExplicitDisabled
        }
    );
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, id).await.is_none());
    assert!(acceptance_pins(pool, id).await.is_empty());
}

async fn prepare_versioned_storage_fixture(pool: &sqlx::PgPool) -> StagedReceiptStorage {
    let mut tx = pool.begin().await.unwrap();
    let staged = stage_pinned_storage_fixture(
        &mut tx,
        &acceptance_payload(ACCEPT_V1_ROLLBACK),
        1,
        Some(FIXTURE_SOURCE),
    )
    .await
    .unwrap();
    assert_eq!(staged.original.1, 1);
    assert!(acceptance_archive(pool, ACCEPT_V1_ROLLBACK).await.is_none());
    assert!(
        observe_stored_provenance(pool, ACCEPT_V1_ROLLBACK)
            .await
            .is_none()
    );
    assert!(acceptance_pins(pool, ACCEPT_V1_ROLLBACK).await.is_empty());
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, ACCEPT_V1_ROLLBACK).await.is_none());
    assert!(
        observe_stored_provenance(pool, ACCEPT_V1_ROLLBACK)
            .await
            .is_none()
    );
    assert!(acceptance_pins(pool, ACCEPT_V1_ROLLBACK).await.is_empty());
    let mut tx = pool.begin().await.unwrap();
    let staged = stage_pinned_storage_fixture(
        &mut tx,
        &acceptance_payload(ACCEPT_V1_COMMITTED),
        1,
        Some(FIXTURE_SOURCE),
    )
    .await
    .unwrap();
    assert_eq!(
        staged.evidence,
        StoredReceiptEvidence::VersionedShape {
            lineage: FIXTURE_SOURCE.lineage.into(),
            epoch: 1,
            original_generation: 11,
            chat: ACCEPT_FIXTURE_CHAT,
            disposition: StoredDisposition::Pinned(1)
        }
    );
    assert!(
        acceptance_archive(pool, ACCEPT_V1_COMMITTED)
            .await
            .is_none()
    );
    assert!(acceptance_pins(pool, ACCEPT_V1_COMMITTED).await.is_empty());
    tx.commit().await.unwrap();
    assert_eq!(
        acceptance_archive(pool, ACCEPT_V1_COMMITTED)
            .await
            .unwrap()
            .2,
        staged.original.0
    );
    assert_eq!(
        observe_stored_provenance(pool, ACCEPT_V1_COMMITTED)
            .await
            .as_ref(),
        Some(&staged.evidence)
    );
    assert_eq!(
        acceptance_pins(pool, ACCEPT_V1_COMMITTED).await,
        vec![(ACCEPT_FIXTURE_CHAT, 1, "running".into())]
    );
    // Mutable archive status/processed_at remains distinct from immutable provenance.
    // This is a synthetic observer's known commit, not a real driver unknown fault.
    crate::db::inbox::record_failure(pool, ACCEPT_FIXTURE_BOT, ACCEPT_V1_COMMITTED, "fixture")
        .await
        .unwrap();
    assert_eq!(
        acceptance_archive(pool, ACCEPT_V1_COMMITTED)
            .await
            .unwrap()
            .4,
        1
    );
    crate::db::inbox::mark_done(pool, ACCEPT_FIXTURE_BOT, ACCEPT_V1_COMMITTED)
        .await
        .unwrap();
    staged
}

async fn replay_versioned_storage_fixture(pool: &sqlx::PgPool, original: StagedReceiptStorage) {
    let payload = acceptance_payload(ACCEPT_V1_COMMITTED);
    let archive = acceptance_archive(pool, ACCEPT_V1_COMMITTED).await.unwrap();
    let pins = acceptance_pins(pool, ACCEPT_V1_COMMITTED).await;
    assert_eq!(
        archive,
        (
            "message".into(),
            payload.clone(),
            original.original.0,
            "done".into(),
            1
        )
    );
    // A changed synthetic owner generation is historical metadata input, not
    // permission. Same source+epoch recovers exactly the committed old facts.
    let reopened = FixtureSource {
        generation: 12,
        ..FIXTURE_SOURCE
    };
    let mut tx = pool.begin().await.unwrap();
    let current = stage_pinned_storage_fixture(&mut tx, &payload, 2, Some(reopened))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(current, original);
    for input in [
        FixtureSource {
            epoch: 2,
            ..reopened
        },
        FixtureSource {
            lineage: "other-source",
            ..reopened
        },
    ] {
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(
            stage_pinned_storage_fixture(&mut tx, &payload, 2, Some(input))
                .await
                .unwrap_err()
                .to_string(),
            "source lineage/epoch collision"
        );
        tx.rollback().await.unwrap();
    }
    let mut changed = payload.clone();
    changed["message"]["text"] = json!("other synthetic text");
    let mut wrong_scope = payload.clone();
    wrong_scope["message"]["chat"]["id"] = json!(ACCEPT_FIXTURE_CHAT + 1);
    for (input, expected) in [
        (changed, "receipt kind/payload mismatch before pin"),
        (wrong_scope, "fixture scope/event mismatch"),
    ] {
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(
            stage_pinned_storage_fixture(&mut tx, &input, 2, Some(reopened))
                .await
                .unwrap_err()
                .to_string(),
            expected
        );
        tx.rollback().await.unwrap();
    }
    // A structurally legal but inconsistent stored scope isn't admission.
    // Deliberately create a wrong-scope synthetic row inside a rolled-back tx.
    let mut tx = pool.begin().await.unwrap();
    let inserted=sqlx::query("insert into public.telegram_update_inbox(bot_id,update_id,kind,payload,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id) values($1,$2,'message',$3,1,$4,$5,$6,$7,'pinned',1)").bind(ACCEPT_FIXTURE_BOT).bind(ACCEPT_V1_BAD_SCOPE).bind(acceptance_payload(ACCEPT_V1_BAD_SCOPE)).bind(reopened.lineage).bind(reopened.epoch).bind(reopened.generation).bind(ACCEPT_FIXTURE_CHAT+1).execute(&mut *tx).await.unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    assert_eq!(
        stage_pinned_storage_fixture(
            &mut tx,
            &acceptance_payload(ACCEPT_V1_BAD_SCOPE),
            2,
            Some(reopened)
        )
        .await
        .unwrap_err()
        .to_string(),
        "admitted scope mismatch"
    );
    tx.rollback().await.unwrap();
    assert!(
        acceptance_archive(pool, ACCEPT_V1_BAD_SCOPE)
            .await
            .is_none()
    );
    assert!(acceptance_pins(pool, ACCEPT_V1_BAD_SCOPE).await.is_empty());
    let legacy_before = acceptance_archive(pool, ACCEPT_LEGACY_PAIRED)
        .await
        .unwrap();
    let legacy_pins = acceptance_pins(pool, ACCEPT_LEGACY_PAIRED).await;
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        stage_pinned_storage_fixture(
            &mut tx,
            &acceptance_payload(ACCEPT_LEGACY_PAIRED),
            2,
            Some(reopened)
        )
        .await
        .unwrap_err()
        .to_string(),
        "legacy receipt lacks admission provenance"
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        observe_stored_provenance(pool, ACCEPT_LEGACY_PAIRED).await,
        Some(StoredReceiptEvidence::LegacyUnqualified)
    );
    assert_eq!(
        acceptance_archive(pool, ACCEPT_LEGACY_PAIRED)
            .await
            .unwrap(),
        legacy_before
    );
    assert_eq!(
        acceptance_pins(pool, ACCEPT_LEGACY_PAIRED).await,
        legacy_pins
    );
    // A full structurally valid legacy promotion is still an illegal UPDATE.
    let mut tx = pool.begin().await.unwrap();
    let e=sqlx::query("update public.telegram_update_inbox set admission_version=1,source_lineage_id='S',source_epoch=1,admitted_owner_generation=11,admitted_chat_id=$3,rule_disposition='pinned',admitted_rule_revision_id=1 where bot_id=$1 and update_id=$2").bind(ACCEPT_FIXTURE_BOT).bind(ACCEPT_UPGRADE_LEGACY).bind(ACCEPT_FIXTURE_CHAT).execute(&mut *tx).await.unwrap_err();
    assert_provenance_constraint(e, "telegram_update_inbox_provenance_immutable");
    tx.rollback().await.unwrap();
    assert_eq!(
        observe_stored_provenance(pool, ACCEPT_UPGRADE_LEGACY).await,
        Some(StoredReceiptEvidence::LegacyUnqualified)
    );
    // Canonical key, payload, time, provenance and witness may not be rewritten.
    for query in [
        "update public.telegram_update_inbox set admitted_owner_generation=12 where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set source_epoch=2 where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set admitted_rule_revision_id=2 where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set received_at=received_at+interval '1 second' where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set payload='{}'::jsonb where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set kind='edited_message' where bot_id=$1 and update_id=$2",
        "update public.telegram_update_inbox set update_id=update_id+100 where bot_id=$1 and update_id=$2",
    ] {
        let mut tx = pool.begin().await.unwrap();
        let error = sqlx::query(query)
            .bind(ACCEPT_FIXTURE_BOT)
            .bind(ACCEPT_V1_COMMITTED)
            .execute(&mut *tx)
            .await
            .unwrap_err();
        assert_provenance_constraint(error, "telegram_update_inbox_provenance_immutable");
        tx.rollback().await.unwrap();
    }
    // Cross-table revision mismatch deliberately staged in same disposable
    // transaction; the receipt witness refuses it before any rule effect.
    let mut tx = pool.begin().await.unwrap();
    let changed=sqlx::query("update public.rule_event_progress set revision_id=2 where bot_id=$1 and chat_id=$2 and event_id=$3").bind(ACCEPT_FIXTURE_BOT).bind(ACCEPT_FIXTURE_CHAT).bind(ACCEPT_V1_COMMITTED.to_string()).execute(&mut *tx).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    assert_eq!(
        stage_pinned_storage_fixture(&mut tx, &payload, 2, Some(reopened))
            .await
            .unwrap_err()
            .to_string(),
        "original revision witness mismatch"
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        stage_pinned_storage_fixture(
            &mut tx,
            &acceptance_payload(ACCEPT_V1_STALE),
            1,
            Some(reopened)
        )
        .await
        .unwrap_err()
        .to_string(),
        "proposed active revision changed"
    );
    tx.rollback().await.unwrap();
    assert!(acceptance_archive(pool, ACCEPT_V1_STALE).await.is_none());
    assert!(acceptance_pins(pool, ACCEPT_V1_STALE).await.is_empty());
    assert_eq!(
        acceptance_archive(pool, ACCEPT_V1_COMMITTED).await.unwrap(),
        archive
    );
    assert_eq!(acceptance_pins(pool, ACCEPT_V1_COMMITTED).await, pins);
    assert_eq!(
        observe_stored_provenance(pool, ACCEPT_V1_COMMITTED)
            .await
            .as_ref(),
        Some(&original.evidence)
    );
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

    // Storage-only fixture: versioned shape labels are synthetic, NOT an
    // owner credential or a receipt capability. Existing real DJS execution
    // consumes the observed immutable payload and pin after reopen. No
    // actual intake/ACK or retention authority is enabled by this test.
    #[cfg(feature = "rules-turso")]
    #[tokio::test]
    #[ignore = "requires exact pinned synthetic native79 post-floor fixture directory and pinned DJS guest"]
    async fn imported_native79_atomic_receipt_pin_and_rule_recovery() {
        use super::super::store_turso::TursoRuleStore;
        #[cfg(feature = "turso-ops")]
        use crate::db::inbox::versioned_receipt::{ArchiveStatus, read_native_receipt_on};
        use turso::transaction::TransactionBehavior;
        const BOT: i64 = ACCEPT_FIXTURE_BOT;
        const CHAT: i64 = ACCEPT_FIXTURE_CHAT;
        const OLD: i64 = ACCEPT_V1_COMMITTED;
        const ABORT: i64 = ACCEPT_V1_ROLLBACK;
        const CLOCK: &str = "2026-01-02 03:04:05.123456+00:00";
        #[cfg(feature = "turso-ops")]
        const DISABLED: i64 = 5125;
        let storage = copy_pinned_native79_fixture();
        let path = storage.path().join("target.db");
        let path = path.to_str().unwrap();
        let rules = dir();
        let source = rules.path().join("receipt.trigger.ts");
        let program = "register({id:'receipt',on:'message.created',needs:['state.put']},async(e: Message)=>{return [['put','observed','old']]})";
        fs::write(&source, program).unwrap();
        let make_router =
            || ScopeRuleRouter::new(policy(BOT, CHAT), rules.path()).with_engine(engine());
        {
            let db = TursoRuleStore::open(path).await.unwrap();
            let router = make_router();
            assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 1);
        }
        // Test-only transaction staging: both real relations are written,
        // then observed independently. Never call this an admitted receipt.
        async fn stage(conn: &turso::Connection, id: i64, payload: &Value) -> anyhow::Result<()> {
            let payload = serde_json::to_string(payload)?;
            anyhow::ensure!(conn.execute(
                "insert into telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,received_at,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id)
                 values(?,?,'message',?,'pending',0,?,1,'fixture-native79',1,11,?,'pinned',1)",
                turso::params![BOT,id,payload,CLOCK,CHAT],
            ).await?==1,"fixture archive insert");
            anyhow::ensure!(
                TursoRuleStore::pin_event_on(conn, BOT, CHAT, &id.to_string(), 1).await?
                    == (1, false),
                "fixture rule pin"
            );
            anyhow::ensure!(
                !conn.is_autocommit()?,
                "pin must preserve caller transaction"
            );
            Ok(())
        }
        async fn observed(conn: &turso::Connection, id: i64) -> (i64, i64) {
            let mut rows=conn.query("select (select count(*) from telegram_update_inbox where bot_id=?1 and update_id=?2),(select count(*) from rule_event_progress where bot_id=?1 and event_id=cast(?2 as text))",turso::params![BOT,id]).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            (row.get(0).unwrap(), row.get(1).unwrap())
        }
        let payload = acceptance_payload(OLD);
        {
            let raw = turso::Builder::new_local(path).build().await.unwrap();
            let observer = raw.connect().unwrap();
            let mut writer = raw.connect().unwrap();
            let tx = writer
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            stage(&tx, ABORT, &acceptance_payload(ABORT)).await.unwrap();
            assert_eq!(observed(&tx, ABORT).await, (1, 1));
            assert_eq!(observed(&observer, ABORT).await, (0, 0));
            #[cfg(feature = "turso-ops")]
            {
                let staged = read_native_receipt_on(&tx, BOT, ABORT)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(staged.archive.status, ArchiveStatus::Pending);
                assert!(!staged.archive.status.is_terminal());
                assert_eq!(staged.received_at, CLOCK);
                assert!(
                    read_native_receipt_on(&observer, BOT, ABORT)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            tx.rollback().await.unwrap();
            assert_eq!(observed(&observer, ABORT).await, (0, 0));
            #[cfg(feature = "turso-ops")]
            assert!(
                read_native_receipt_on(&observer, BOT, ABORT)
                    .await
                    .unwrap()
                    .is_none()
            );
            let tx = writer
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            stage(&tx, OLD, &payload).await.unwrap();
            assert_eq!(observed(&observer, OLD).await, (0, 0));
            #[cfg(feature = "turso-ops")]
            {
                // Separate explicit disposition fixture, no rule pin or admission.
                let body = serde_json::to_string(&acceptance_payload(DISABLED)).unwrap();
                assert_eq!(tx.execute("INSERT INTO telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,received_at,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,rule_disposition_reason) VALUES(?,?,'message',?,'dead',10,?,1,'fixture-native79',1,11,?,'authoritative_disabled','rules_disabled')",turso::params![BOT,DISABLED,body,CLOCK,CHAT]).await.unwrap(),1);
                assert!(
                    read_native_receipt_on(&observer, BOT, DISABLED)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            tx.commit().await.unwrap();
            assert_eq!(observed(&observer, OLD).await, (1, 1));
            // Simulate ordinary archive completion, not a production owner
            // operation: test-only source fixture marks its own row done.
            writer.execute("update telegram_update_inbox set status='done',processed_at=? where bot_id=? and update_id=?",turso::params![CLOCK,BOT,OLD]).await.unwrap();
        }
        {
            let db = TursoRuleStore::open(path).await.unwrap();
            let router = make_router();
            fs::write(&source, program.replace("'old'", "'new'")).unwrap();
            assert_eq!(router.reload(&db).await.unwrap().active_revision, 2);
        }
        // Observe through a fresh connection after both local owners dropped.
        // Match exact durable source/pin facts; legacy all-null evidence is
        // never selected here. The join is a fixture observer, not serving.
        let restored = {
            let raw = turso::Builder::new_local(path).build().await.unwrap();
            let conn = raw.connect().unwrap();
            let mut rows=conn.query(
                "select i.payload,i.received_at,p.revision_id from telegram_update_inbox i join rule_event_progress p
                 on p.bot_id=i.bot_id and p.event_id=cast(i.update_id as text) and p.chat_id=i.admitted_chat_id
                 where i.bot_id=?1 and i.update_id=?2 and i.admission_version=1 and i.source_lineage_id='fixture-native79'
                 and i.source_epoch=1 and i.admitted_owner_generation=11 and i.rule_disposition='pinned'
                 and p.revision_id=i.admitted_rule_revision_id and p.status='running' and i.status='done'",
                turso::params![BOT,OLD],
            ).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            let raw_value: Value = serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap();
            assert_eq!(raw_value, payload);
            assert_eq!(row.get::<String>(1).unwrap(), CLOCK);
            assert_eq!(row.get::<i64>(2).unwrap(), 1);
            assert!(rows.next().await.unwrap().is_none());
            drop(rows);
            #[cfg(feature = "turso-ops")]
            {
                let receipt = read_native_receipt_on(&conn, BOT, OLD)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(receipt.payload, raw_value);
                assert_eq!(
                    receipt.payload_text,
                    serde_json::to_string(&payload).unwrap()
                );
                assert_eq!(receipt.received_at, CLOCK);
                assert_eq!(receipt.archive.status, ArchiveStatus::Done);
                assert!(receipt.archive.status.is_terminal());
                assert_eq!(
                    (
                        receipt.archive.attempts,
                        receipt.archive.last_error,
                        receipt.archive.processed_at.as_deref()
                    ),
                    (0, None, Some(CLOCK))
                );
                assert_eq!(
                    receipt.evidence,
                    StoredReceiptEvidence::VersionedShape {
                        lineage: "fixture-native79".into(),
                        epoch: 1,
                        original_generation: 11,
                        chat: CHAT,
                        disposition: StoredDisposition::Pinned(1)
                    }
                );
                let disabled = read_native_receipt_on(&conn, BOT, DISABLED)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    disabled.evidence,
                    StoredReceiptEvidence::VersionedShape {
                        lineage: "fixture-native79".into(),
                        epoch: 1,
                        original_generation: 11,
                        chat: CHAT,
                        disposition: StoredDisposition::ExplicitDisabled
                    }
                );
                assert_eq!(
                    (
                        disabled.archive.status,
                        disabled.archive.attempts,
                        disabled.archive.processed_at
                    ),
                    (ArchiveStatus::Dead, 10, None)
                );
                assert_eq!(observed(&conn, DISABLED).await, (1, 0));
                let legacy = read_native_receipt_on(&conn, 11, 123)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(legacy.evidence, StoredReceiptEvidence::LegacyUnqualified);
                assert_eq!(legacy.archive.status, ArchiveStatus::Pending);
                assert!(
                    read_native_receipt_on(&conn, BOT + 1, OLD)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let timestamp = chrono::DateTime::parse_from_rfc3339(&CLOCK.replace(' ', "T"))
                .unwrap()
                .timestamp();
            super::super::ingress::normalize(
                &serde_json::from_value(raw_value).unwrap(),
                BOT,
                timestamp,
            )
            .unwrap()
        };
        assert_eq!(restored.event_id, OLD.to_string());
        {
            let db = TursoRuleStore::open(path).await.unwrap();
            let router = make_router();
            assert_eq!(router.startup_load(&db).await.unwrap().active_revision, 2);
            assert_eq!(
                db.pin_event(BOT, CHAT, &OLD.to_string(), 2).await.unwrap(),
                (1, false)
            );
            assert!(
                matches!(router.dispatch_event(&db,restored.clone()).await.unwrap().as_slice(),
                [(key,CommitOutcome::Committed{..})] if key=="receipt")
            );
            let state = db
                .read_state(BOT, CHAT, "receipt", "observed")
                .await
                .unwrap();
            assert_eq!((state.value, state.version), (Some(json!("old")), 1));
            assert!(
                router
                    .dispatch_event(&db, restored)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                db.pin_event(BOT, CHAT, &OLD.to_string(), 2).await.unwrap(),
                (1, true)
            );
            assert_eq!(
                db.read_state(BOT, CHAT, "receipt", "observed")
                    .await
                    .unwrap()
                    .version,
                1
            );
            assert_eq!(
                db.diagnostics(BOT, CHAT, &OLD.to_string())
                    .await
                    .unwrap()
                    .0
                    .len(),
                1
            );
        }
        let raw = turso::Builder::new_local(path).build().await.unwrap();
        let conn = raw.connect().unwrap();
        let mut rows=conn.query("select admission_version,source_epoch,admitted_owner_generation,admitted_rule_revision_id,received_at,status,payload from telegram_update_inbox where bot_id=? and update_id=?",turso::params![BOT,OLD]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<i64>(0).unwrap(),
                row.get::<i64>(1).unwrap(),
                row.get::<i64>(2).unwrap(),
                row.get::<i64>(3).unwrap()
            ),
            (1, 1, 11, 1)
        );
        assert_eq!(row.get::<String>(4).unwrap(), CLOCK);
        assert_eq!(row.get::<String>(5).unwrap(), "done");
        assert_eq!(
            serde_json::from_str::<Value>(&row.get::<String>(6).unwrap()).unwrap(),
            payload
        );
        drop(rows);
        assert_eq!(observed(&conn, ABORT).await, (0, 0));
        let mut legacy=conn.query("select admission_version,rule_disposition from telegram_update_inbox where bot_id=11 and update_id=123",()).await.unwrap();
        let row = legacy.next().await.unwrap().unwrap();
        assert_eq!(
            (
                row.get::<Option<i64>>(0).unwrap(),
                row.get::<Option<String>>(1).unwrap()
            ),
            (None, None)
        );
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
        // This is a cancellation/host-read test, not a VM startup benchmark.
        // Debug interpreters on slow CI hardware must actually reach the host
        // read, not pass or fail on an unrelated cold compilation deadline.
        let limits = djs::TriggerLimits {
            deadline: std::time::Duration::from_secs(60),
            ..djs::TriggerLimits::default()
        };
        {
            let suspended = djs::execute_trigger(&vm, &wait, &db, &policy, &e, &limits);
            tokio::pin!(suspended);
            tokio::select! {
                biased;
                _=pause.0.notified()=>{},
                r=&mut suspended=>panic!("no suspension: {r:?}"),
            }
            // Leaving the scope drops the suspended future: run cancelled,
            // its sandbox dropped, nothing poisoned for the next run.
        }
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
        db.pause_read = Some(pause.clone());
        {
            // Confirm the second run got to the same host suspension. Then
            // advance only Tokio's host timeout clock; guest compilation uses
            // wall time and must not be mistaken for a host-read timeout.
            let suspended = djs::execute_trigger(&vm, &wait, &db, &policy, &e, &limits);
            tokio::pin!(suspended);
            tokio::select! {
                biased;
                _=pause.0.notified()=>{},
                r=&mut suspended=>panic!("no host suspension before deadline: {r:?}"),
            }
            tokio::time::pause();
            tokio::time::advance(limits.deadline + std::time::Duration::from_millis(1)).await;
            let outcome = suspended.await;
            tokio::time::resume();
            assert_eq!(
                outcome.unwrap_err(),
                djs::TriggerRunError::LimitExceeded("deadline".into())
            );
        }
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
        // This is a semantic comparison, not a 500ms debug throughput
        // benchmark. The independent deadline test controls host time.
        let limits = djs::TriggerLimits {
            deadline: std::time::Duration::from_secs(60),
            ..djs::TriggerLimits::default()
        };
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
            let ts = ScopeRuleRouter::new(policy(9, chat), d.path())
                .with_engine(vm.clone())
                .with_test_trigger_deadline(limits.deadline);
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
                let output = djs::execute_trigger(&vm, &t, &db, &ts.policy(), &e, &limits)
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
    // A real reload compiles a different guest while the previous callback
    // remains suspended. Do not equate how long that takes on a busy runner
    // with the snapshot/permission property this test checks.
    let router = ScopeRuleRouter::new(policy(9, -1), d.path())
        .with_engine(vm)
        .with_test_trigger_deadline(std::time::Duration::from_secs(60));
    let rule = "register({id:'s',on:'message.created',needs:['state.get','reply']},async(e: Message)=>{await state.get('k');return [['reply','old']]})";
    fs::write(&path, rule).unwrap();
    router.reload(&db).await.unwrap();
    let run = router.dispatch_event(&db, msg("a"));
    tokio::pin!(run);
    tokio::select! {out=&mut run=>panic!("ended early {out:?}"),_=pause.0.notified()=>{}}
    fs::write(&path, rule.replace("'old'", "'new'")).unwrap();
    router.reload(&db).await.unwrap();
    pause.1.notify_one();
    let outcome = run.await.unwrap();
    assert!(
        matches!(outcome.as_slice(), [(_, CommitOutcome::Committed { .. })]),
        "old snapshot did not commit: {outcome:?}"
    );
    let outbox = db.pending_outbox(100, 5).await.unwrap();
    assert_eq!(outbox.len(), 1, "expected one old-snapshot action");
    assert_eq!(outbox[0].action, RuleAction::Reply { text: "old".into() });
    let next = router.dispatch_event(&db, msg("b"));
    tokio::pin!(next);
    tokio::select! {out=&mut next=>panic!("ended early {out:?}"),_=pause.0.notified()=>{}}
    let mut p = router.policy();
    p.revoke_admin();
    router.set_policy(p).await.unwrap();
    pause.1.notify_one();
    let outcome = next.await.unwrap();
    assert!(
        matches!(outcome.as_slice(), [(_, CommitOutcome::Rejected(_))]),
        "revoked callback did not reject exactly once: {outcome:?}"
    );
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
