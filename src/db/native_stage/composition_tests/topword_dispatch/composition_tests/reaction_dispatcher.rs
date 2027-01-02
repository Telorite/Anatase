//! Actual V5 composed owner + production update router + shared stats renderer
//! and durable outbound receipt. PostgreSQL is the independent local PG16
//! oracle only; no live Telegram, ASR provider, production data or keys.
use super::*;
use crate::{
    db::personal_words::ComposedPersonalMode,
    features::{
        search_turso::readiness::{self, NativeSearchPublisher, ProjectionMode, ShadowPin},
        stats::{
            repo,
            service::{self, UserMetrics},
            types::PersonalWordOrder,
        },
    },
};

fn v5_config() -> crate::config::Config {
    let mut cfg = personal_config();
    cfg.voice.enabled = true;
    cfg.community.voice.enabled = true;
    cfg.voice.auto_transcribe = false;
    cfg.voice.asr_provider = "groq".into();
    cfg.voice.asr_model = "fixture-only".into();
    cfg.voice.send_full_file = true;
    cfg.community.chats.get_mut("main").unwrap().voice = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    cfg
}
async fn select_v5(publisher: &NativeSearchPublisher, clock: Arc<AtomicI64>) -> AppState {
    publisher.refresh().await.unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    let mut state = fresh_state(v5_config())
        .await
        .with_staged_native_composed_reaction_reports_voice_at(&reader, CHAT, move || {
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
    assert!(state.native_voice.is_some());
    state
}
fn reaction_count(update_id: i64, date: i64, n: u64) -> Json {
    json!({"update_id":update_id,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":999110,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":n}]}})
}
fn reaction_event(update_id: i64, old: Json) -> Json {
    json!({"update_id":update_id,"message_reaction":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":999111,"date":1767225600,"user":{"id":PERSONAL_A,"is_bot":false,"first_name":"Fixture","username":format!("fixture_user_{PERSONAL_A}")},"old_reaction":old,"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"emoji","emoji":"👍"}]}})
}
pub(super) fn assert_html_reactions(text: &str, received: i64, given: i64) {
    assert!(
        [
            "Реакции на сообщениях (последние снимки)",
            "Reactions on messages (latest snapshots)"
        ]
        .iter()
        .any(|label| text.contains(&format!("{label}: <b>{received}</b>"))),
        "HTML snapshot count missing"
    );
    assert!(
        ["Событий добавления реакций", "Reaction-addition events"]
            .iter()
            .any(|label| text.contains(&format!("{label}: <b>{given}</b>"))),
        "HTML addition count missing"
    );
}

#[test]
#[ignore = "requires independent corrective66 document v3 receipt, synthetic PG16 lexical and fresh network-none PG activity oracle, local stats mocks"]
fn actual_corrective21_composed_reaction_v5_dispatcher_full_personal_report() {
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
    let projected = dir.path().join("reaction-dispatcher.db");
    copy_pair(&activated, &copy);
    {
        let db = database(&copy).await;
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT key,value FROM _turso_migration_meta WHERE key IN ('snapshot_id','last_change_seq') ORDER BY key",()).await.unwrap();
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
        instance_id: "reaction-v5-dispatcher".into(),
        scope_chat_id: CHAT,
        snapshot_id: origin.snapshot,
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(revision_writer::profile().await.unwrap()),
    };
    let out = dir.path().join("generations");
    std::fs::create_dir(&out).unwrap();
    let (publisher, gate) = readiness::activate_verified_projection_mode(
        proof,
        pin,
        &out,
        &dir.path().join("ready.json"),
        ProjectionMode::Composed(ComposedPersonalMode::ReactionV3),
    )
    .await
    .unwrap();
    publisher.refresh().await.unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    let activation = gate.personal_activation().unwrap();
    assert!(activation.supports_activity_days() && activation.supports_reaction_totals());
    for wrong in [
        fresh_state(v5_config())
            .await
            .with_staged_native_composed_reports_voice_at(&reader, CHAT, Utc::now)
            .await,
        fresh_state(v5_config())
            .await
            .with_staged_native_composed_activity_reports_voice_at(&reader, CHAT, Utc::now)
            .await,
    ] {
        assert!(
            format!("{:#}", wrong.err().expect("old selector admitted V5"))
                .contains("owner/program")
        );
    }
    let clock = Arc::new(AtomicI64::new(Utc::now().timestamp()));
    let mut state = select_v5(&publisher, clock.clone()).await;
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
    // Orphan snapshot and event first: event is independently authored;
    // snapshot attaches only after the actual archive message arrives.
    let rows = [
        reaction_count(999100, 1767225601, 9),
        reaction_event(999104, json!([])),
        message(999110, PERSONAL_A, "alpha alpha beta ёжик ежик café"),
        message(999111, PERSONAL_A, "alpha beta"),
        message(999113, PERSONAL_B, "foreign actor words"),
        reaction_count(999114, 1767225600, 7),
        reaction_count(999115, 1767225600, 7),
        reaction_event(999116, json!([{"type":"emoji","emoji":"👍"}])),
    ];
    for payload in rows {
        dispatch_to(&pg, &pw, payload.clone()).await.unwrap();
        dispatch_to(&state, &nw, payload).await.unwrap();
    }
    let c = native.connect().unwrap();
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_message_reactions WHERE chat_id=?1 AND message_id=999111 AND user_id=?2",(CHAT,PERSONAL_A)).await,1);
    assert_eq!(count(&c,"SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=?1 AND message_id=999110",(CHAT,)).await,7);
    activation.validate(&c).await.unwrap();
    gate.require_live_owner_snapshot(&c).await.unwrap();
    super::super::personal_words::parity(&c).await;
    drop(c);
    // Complete actual shared service report, not only raw scalars. Same PG
    // oracle comparator and explicit stable-word order as V2 fixture.
    let stage = state.native_topword.as_ref().unwrap();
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
            &state.config,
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
    assert_eq!(n.user.display_name, p.user.display_name);
    assert_eq!(n.username, p.username);
    assert_eq!(n.bio, p.bio);
    assert_eq!(n.membership_context, p.membership_context);
    assert_eq!(n.activity, p.activity);
    assert_eq!(n.activity.reactions_received, 7);
    assert_eq!(n.activity_extras.active_days, p.activity_extras.active_days);
    assert_eq!(
        n.activity_extras.post_comments,
        p.activity_extras.post_comments
    );
    assert_eq!(
        n.activity_extras.reactions_given,
        p.activity_extras.reactions_given
    );
    assert_eq!(n.activity_extras.reactions_given, 2);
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
    assert_eq!(personal_io(&nw), (0, 700, 0, 0));
    // /me ignores reply; confirm that actual HTML contains the correct two
    // distinct counts, and that replay cannot deliver again.
    let me = personal_command(999120, "/me -p", Some(PERSONAL_B));
    let before = personal_io(&nw);
    personal_refresh(&nw, PERSONAL_A, true);
    nw.script(Outcome::Confirmed);
    dispatch_to(&state, &nw, me.clone()).await.unwrap();
    assert_personal_refresh(&nw, before, PERSONAL_A);
    assert_eq!(
        intent(&state, 999120).await,
        ("confirmed".into(), 1, Some(996201), "done".into())
    );
    {
        let w = nw.wire.lock().unwrap();
        let (method, body) = &w.requests[0];
        assert_eq!(method, "sendmessage");
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("Profile 999101") && !text.contains("Profile 999102"));
        assert_html_reactions(text, 7, 2);
    }
    let before = personal_io(&nw);
    dispatch_to(&state, &nw, me).await.unwrap();
    assert_eq!(personal_io(&nw), before);
    // Real current delta replaces snapshot after a report. Rich renderer
    // must pick up the new count without stale report cache or repeated event.
    let edit = reaction_count(999117, 1767225599, 11);
    dispatch_to(&state, &nw, edit).await.unwrap();
    let before = personal_io(&nw);
    personal_refresh(&nw, PERSONAL_A, true);
    nw.script(Outcome::Confirmed);
    dispatch_to(&state, &nw, personal_command(999121, "/me", None))
        .await
        .unwrap();
    assert_personal_refresh(&nw, before, PERSONAL_A);
    assert_eq!(
        intent(&state, 999121).await,
        ("confirmed".into(), 1, Some(996202), "done".into())
    );
    {
        let w = nw.wire.lock().unwrap();
        let (method, body) = &w.requests[1];
        assert_eq!(method, "sendrichmessage");
        let html = body["rich_message"]["html"].as_str().unwrap();
        assert!(html.contains("Profile 999101"));
        assert!(
            [
                "добавил (события) <strong>2</strong> / получено (снимки) <strong>11</strong>",
                "added (events) <strong>2</strong> / received (snapshots) <strong>11</strong>"
            ]
            .iter()
            .any(|text| html.contains(text)),
            "Rich reaction values missing"
        );
    }
    // Known delivery 429: no retry before exact deadline; a new binding on
    // the same qualified owner can resume once, with current typed counts.
    let retry = personal_command(999122, "/me -p", None);
    personal_refresh(&nw, PERSONAL_A, true);
    nw.script(Outcome::RetryAfter);
    assert!(dispatch_to(&state, &nw, retry.clone()).await.is_err());
    assert_eq!(
        intent(&state, 999122).await,
        ("prepared".into(), 1, None, "pending".into())
    );
    let before = personal_io(&nw);
    assert!(dispatch_to(&state, &nw, retry.clone()).await.is_err());
    assert_eq!(personal_io(&nw), before);
    drop(state);
    clock.fetch_add(121, Ordering::SeqCst);
    state = select_v5(&publisher, clock.clone()).await;
    personal_refresh(&nw, PERSONAL_A, true);
    nw.script(Outcome::Confirmed);
    dispatch_to(&state, &nw, retry).await.unwrap();
    assert_personal_refresh(&nw, before, PERSONAL_A);
    assert_eq!(
        intent(&state, 999122).await,
        ("confirmed".into(), 2, Some(996203), "done".into())
    );
    {
        let w = nw.wire.lock().unwrap();
        assert_html_reactions(
            w.requests.last().unwrap().1["text"].as_str().unwrap(),
            11,
            2,
        );
    }
    // Unknown outbound acceptance terminal, despite subsequent replay and
    // failed live enrichment: no cached delivery, no duplicate send.
    let uncertain = personal_command(999123, "/me -p", None);
    let before = personal_io(&nw);
    personal_refresh(&nw, PERSONAL_A, false);
    nw.script(Outcome::Unknown);
    assert!(dispatch_to(&state, &nw, uncertain.clone()).await.is_err());
    assert_personal_refresh(&nw, before, PERSONAL_A);
    assert_eq!(
        intent(&state, 999123).await,
        ("unknown".into(), 1, None, "dead".into())
    );
    let before = personal_io(&nw);
    dispatch_to(&state, &nw, uncertain).await.unwrap();
    assert_eq!(personal_io(&nw), before);
    {
        let mut c = native.connect().unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
            .await
            .unwrap();
        activation.validate(&tx).await.unwrap();
        assert_eq!(
            activation.reaction_totals(&tx, PERSONAL_A).await.unwrap(),
            Some((11, 2))
        );
        gate.require_live_owner_snapshot(&tx).await.unwrap();
        tx.commit().await.unwrap();
    }
    // Actual V5 all-time top/bottom commands through the same receipt and
    // member refresh path. Old native source fold supplies exact candidate
    // IDs and full DTOs; previous independent PG rank gate qualified that fold.
    // Compare the actual rendered wire after current observations, not just
    // scalar rank score or a pre-refresh name snapshot.
    use crate::features::stats::{
        render_html, render_rich, strings::StatsStrings, turso::verify_v5_rank_projection_snapshot,
    };
    // V5 admission deliberately does not enable rolling rankings or
    // unrelated routes through this personal owner.
    let before = personal_io(&nw);
    assert!(
        dispatch_to(&state, &nw, personal_command(999129, "/topmsg 7d -p", None))
            .await
            .is_err()
    );
    assert_eq!(personal_io(&nw), before);
    for (offset, route, ascending, rich) in [
        (0, "/topmsg -p", false, false),
        (1, "/bottommsg", true, true),
    ] {
        let c = native.connect().unwrap();
        c.execute("BEGIN", ()).await.unwrap();
        let (refresh, _, _) = verify_v5_rank_projection_snapshot(&c, CHAT, &activation)
            .await
            .unwrap();
        c.execute("COMMIT", ()).await.unwrap();
        drop(c);
        assert!(!refresh.is_empty());
        let before = personal_io(&nw);
        {
            let mut w = nw.wire.lock().unwrap();
            w.personal_report = false;
            w.ranked_members.extend(
                refresh
                    .iter()
                    .map(|id| (*id, Some(ranked_member(*id, "member")))),
            );
        }
        nw.script(Outcome::Confirmed);
        let id = 999130 + offset;
        let input = personal_command(id, route, None);
        dispatch_to(&state, &nw, input.clone()).await.unwrap();
        let c = native.connect().unwrap();
        c.execute("BEGIN", ()).await.unwrap();
        let (_, top, bottom) = verify_v5_rank_projection_snapshot(&c, CHAT, &activation)
            .await
            .unwrap();
        c.execute("COMMIT", ()).await.unwrap();
        let report = service::ranked_message_report(if ascending { bottom } else { top }, None);
        {
            let w = nw.wire.lock().unwrap();
            let mut called = w.ranked_queries[before.2..].to_vec();
            called.sort_unstable();
            let mut expected = refresh.clone();
            expected.sort_unstable();
            assert_eq!(called, expected);
            assert!(w.ranked_members.is_empty());
            let (method, body) = w.requests.last().unwrap();
            assert_eq!(
                method,
                if rich {
                    "sendrichmessage"
                } else {
                    "sendmessage"
                }
            );
            let actual = if rich {
                body["rich_message"]["html"].as_str().unwrap()
            } else {
                body["text"].as_str().unwrap()
            };
            let expected =
                [StatsStrings::russian(), StatsStrings::english()].map(|strings| {
                    match (ascending, rich) {
                        (false, false) => render_html::top_messages(&report, &strings),
                        (false, true) => render_rich::top_messages(&report, &strings),
                        (true, false) => render_html::bottom_messages(&report, &strings),
                        (true, true) => render_rich::bottom_messages(&report, &strings),
                    }
                });
            assert!(
                expected.iter().any(|text| text == actual),
                "V5 actual rank renderer differs from old source DTO"
            );
        }
        assert_eq!(
            intent(&state, id).await,
            (
                "confirmed".into(),
                1,
                Some(995500 + before.1 as i64 + 1),
                "done".into()
            )
        );
        let before = personal_io(&nw);
        dispatch_to(&state, &nw, input).await.unwrap();
        assert_eq!(personal_io(&nw), before);
    }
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
