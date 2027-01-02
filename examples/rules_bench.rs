//! Local synthetic benchmark. No credentials, real transport or production database.
use anyhow::Result;
use std::{fs, sync::Arc, time::Instant};
use telorite_dptree::{
    declarative::CommitError, declarative::parse_rule_set_json, di::DependencyMap,
};
use tg_ai_bot_teloxide::features::rules::{
    delivery::{MockTransport, drain_outbox},
    loader::ScopeRuleRouter,
    plan::*,
    registry::build_registry,
    store::{CommitRequest, RuleStore, SqliteRuleStore},
};
fn report(label: &str, mut ns: Vec<u128>) {
    ns.sort_unstable();
    let n = ns.len();
    let p = |i: usize| ns[(i * n).div_ceil(100) - 1];
    let rss = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let mem = |s: &str| rss.lines().find(|line| line.starts_with(s)).unwrap_or("?");
    println!(
        "{label} n={n} ns p50={} p95={} p99={} ops/s={:.1} {} {}",
        p(50),
        p(95),
        p(99),
        1e9 * n as f64 / ns.iter().sum::<u128>() as f64,
        mem("VmRSS"),
        mem("VmHWM")
    );
}
fn corpus(n: usize, hits: usize) -> String {
    serde_json::Value::Array((0..n).map(|i|serde_json::json!({"v":1,"id":format!("r{i:04}"),"on":"message.created","when":{"op":"text.command","one_of":[if i<hits{"yes"}else{"no"}]},"then":[{"op":"reply","text":"ok"}]})).collect()).to_string()
}
fn event(i: usize) -> NormalizedEvent {
    NormalizedEvent::message(9, -1, i.to_string(), "17", Some("yes"))
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let registry = build_registry();
    let mut deps = DependencyMap::new();
    deps.insert(event(0));
    let base: telorite_dptree::Handler<'static, i32> = telorite_dptree::endpoint(|| async { 1 });
    let mut times = vec![];
    for _ in 0..1000 {
        let t = Instant::now();
        let _ = std::hint::black_box(base.dispatch(deps.clone()).await);
        times.push(t.elapsed().as_nanos());
    }
    report("endpoint", times);
    for n in [0, 10, 100, 1000] {
        for hits in if n == 0 { vec![0] } else { vec![0, 1, n] } {
            let rules = registry.compile_set(parse_rule_set_json(&corpus(n, hits))?)?;
            let mut times = vec![];
            for _ in 0..100 {
                let t = Instant::now();
                let result = rules
                    .execute("message.created", deps.clone(), |_, _| async {
                        Ok::<_, CommitError<()>>(())
                    })
                    .await;
                times.push(t.elapsed().as_nanos());
                assert_eq!(
                    result.outcomes.iter().filter(|o| o.committed()).count(),
                    hits
                );
            }
            report(&format!("handler/{n}/{hits}"), times);
        }
    }
    let db = SqliteRuleStore::in_memory().await?;
    let mut p = ScopePolicy::new(9, -1, "17");
    p.reconfirm_admin("17");
    let p = p.with_grants([Grant::Reply]);
    let scratch = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/test-tmp");
    fs::create_dir_all(&scratch)?;
    let d = tempfile::tempdir_in(&scratch)?;
    let router = ScopeRuleRouter::new(p.clone(), d.path());
    let path = d.path().join("rules.rule.json");
    let selection_db = SqliteRuleStore::in_memory().await?;
    let selection = ScopeRuleRouter::new(p.clone(), d.path());
    for n in [0, 10, 100, 1000] {
        for hits in if n == 0 { vec![0] } else { vec![0, 1, n] } {
            fs::write(&path, corpus(n, hits))?;
            selection.reload(&selection_db).await?;
            let snapshot = selection.pin_snapshot().await;
            let input = event(0);
            let mut timings = Vec::new();
            for _ in 0..1000 {
                let t = Instant::now();
                let count = snapshot.candidate_count(std::hint::black_box(&input));
                timings.push(t.elapsed().as_nanos());
                assert_eq!(count, hits);
            }
            report(&format!("select/{n}/{hits}"), timings);
        }
    }
    fs::write(&path, corpus(10, 1))?;
    router.reload(&db).await?;
    let mut reload = vec![];
    let mut during = vec![];
    let mut dispatch = vec![];
    for i in 0..100 {
        let prev = Arc::downgrade(&router.pin_snapshot().await);
        let next = corpus(10, 1).replace("\"ok\"", &format!("\"ok{i}\""));
        let t = Instant::now();
        fs::write(&path, next)?;
        let (status, _) = tokio::join!(router.reload(&db), async {
            for j in 0..4 {
                let tick = Instant::now();
                let snapshot = std::hint::black_box(router.pin_snapshot().await);
                during.push(tick.elapsed().as_nanos());
                let mut input = event(1000 + i * 4 + j);
                input.text = Some("not matched".into());
                assert!(
                    router
                        .execute_snapshot(&db, snapshot, input)
                        .await
                        .unwrap()
                        .is_empty()
                );
                dispatch.push(tick.elapsed().as_nanos());
            }
        });
        assert_eq!(
            router.pin_snapshot().await.revision_id,
            status?.active_revision
        );
        assert!(prev.upgrade().is_none());
        assert_eq!(router.dispatch_event(&db, event(i)).await?.len(), 1);
        reload.push(t.elapsed().as_nanos());
    }
    report("save-to-committed-event", reload);
    report("pin-during-replacement", during);
    report("dispatch-miss-during-replacement", dispatch);
    let mut reads = vec![];
    let mut writes = vec![];
    let mut queue = vec![];
    let mock = MockTransport::default();
    for i in 0..100 {
        let id = format!("direct{i}");
        let t = Instant::now();
        let _ = db.read_state(9, -1, "r", "key").await?;
        reads.push(t.elapsed().as_nanos());
        let t = Instant::now();
        db.commit_plan(CommitRequest {
            policy: &p,
            revision_id: 101,
            event_id: &id,
            rule_id: "r",
            is_stop: false,
            now: 100,
            read_set: &[],
            plan: &[RuleAction::Reply { text: "ok".into() }],
            timer_job_key: None,
            timer_generation: None,
        })
        .await?;
        writes.push(t.elapsed().as_nanos());
        let t = Instant::now();
        assert_eq!(
            drain_outbox(&db, &mock, |_, _| Some(p.clone()), 100, 1)
                .await?
                .sent,
            1
        );
        queue.push(t.elapsed().as_nanos());
    }
    report("sqlite-read", reads);
    report("sqlite-commit", writes);
    report("claim-mock-finalize", queue);
    #[cfg(feature = "rules-djs")]
    {
        use tg_ai_bot_teloxide::features::rules::djs::{self, ast::parse_trigger_ts};
        let path = std::env::var("ANATASE_DJS_WASM")?;
        let trigger = parse_trigger_ts("s", include_str!("../testing/rules/social.trigger.ts"))?;
        let policy = p.with_grants([Grant::Interaction]);
        let mut cold = vec![];
        let mut warm = vec![];
        let engine = djs::load_engine_from_path(&path).map_err(anyhow::Error::msg)?;
        let heavy_dir = tempfile::tempdir_in(&scratch)?;
        let heavy_db = SqliteRuleStore::in_memory().await?;
        let mut heavy_policy = ScopePolicy::new(9, -2, "17");
        heavy_policy.reconfirm_admin("17");
        let heavy =
            ScopeRuleRouter::new(heavy_policy, heavy_dir.path()).with_engine(engine.clone());
        fs::write(
            heavy_dir.path().join("slow.trigger.ts"),
            "register({id:'busy',on:'message.created',needs:[]},async(e: Message)=>{while(true) {}})",
        )?;
        heavy.reload(&heavy_db).await?;
        for i in 0..100 {
            let mut unrelated = event(i);
            unrelated.chat_id = -2;
            unrelated.event_kind = "message.edited".into();
            assert!(heavy.dispatch_event(&heavy_db, unrelated).await?.is_empty());
        }
        assert_eq!(djs::starts(&engine), 0);
        println!("unrelated subscriptions n=100 vm_starts=0");
        for i in 0..10 {
            let t = Instant::now();
            let fresh = djs::load_engine_from_path(&path).map_err(anyhow::Error::msg)?;
            djs::execute_trigger(
                &fresh,
                &trigger,
                &db,
                &policy,
                &event(i),
                &Default::default(),
            )
            .await?;
            cold.push(t.elapsed().as_nanos());
        }
        for i in 0..100 {
            let e = event(i);
            let limits = Default::default();
            let t = Instant::now();
            djs::execute_trigger(&engine, &trigger, &db, &policy, &e, &limits).await?;
            warm.push(t.elapsed().as_nanos());
        }
        report("cold-module-and-vm", cold);
        report("warm-module-fresh-vm", warm);
        assert_eq!(djs::starts(&engine), 100);
        for busy in [false, true] {
            let mut neighbor = vec![];
            for i in 0..100 {
                let mut input = event(3000 + i);
                input.chat_id = -2;
                let (slow, ()) = tokio::join!(
                    async {
                        if busy {
                            let out = heavy.dispatch_event(&heavy_db, input).await?;
                            assert!(matches!(out[0].1, CommitOutcome::Rejected(_)));
                        }
                        Ok::<_, anyhow::Error>(())
                    },
                    async {
                        let t = Instant::now();
                        assert_eq!(
                            router
                                .dispatch_event(&db, event(4000 + i + usize::from(busy) * 100))
                                .await
                                .unwrap()
                                .len(),
                            1
                        );
                        neighbor.push(t.elapsed().as_nanos());
                    }
                );
                slow?;
            }
            report(
                if busy {
                    "neighbor-with-fuel-exhaustion"
                } else {
                    "neighbor-alone"
                },
                neighbor,
            );
        }
        assert_eq!(djs::starts(&engine), 200);
        drop(heavy);
        assert_eq!(Arc::strong_count(&engine), 1);
        println!("cold starts=10 warm starts=100 heavy starts=100 retained guest handles=0");
    }
    Ok(())
}
