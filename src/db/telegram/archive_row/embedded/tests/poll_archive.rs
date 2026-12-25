use super::*;
use crate::db::polls::inbox_store::PollInbox;
use teloxide::types::Update;
const PARENT: i32 = 70;
const BOT: i64 = 123456789012;
const PID: &str = "actual-archive-poll-fixture";

fn poll_wire(id: &str, count: u32) -> serde_json::Value {
    json!({"id":id,"question":"Synthetic","type":"regular","is_anonymous":false,
        "is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":count,
        "options":[{"persistent_id":"orig0","text":"Zero","voter_count":2},{"persistent_id":"orig1","text":"One","voter_count":3}]})
}
fn poll_parent(id: i32, pid: &str, bot: bool, edit: Option<i64>) -> Message {
    let mut value = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":if bot{BOT}else{9876543210_i64},"is_bot":bot,"first_name":"Synthetic"},"poll":poll_wire(pid,0)});
    if let Some(edit) = edit {
        value["edit_date"] = json!(edit);
    }
    serde_json::from_value(value).unwrap()
}
fn snapshot(pid: &str, seq: u32, count: u32) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll":poll_wire(pid,count)})).unwrap()
}
fn answer(seq: u32, choice: u8) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll_answer":{"poll_id":PID,
        "user":{"id":222333444555_u64,"is_bot":false,"first_name":"Voter"},
        "option_ids":[choice],"option_persistent_ids":[format!("orig{choice}")]}}))
    .unwrap()
}
fn option(service: i32, persistent: &str, text: Option<&str>) -> Message {
    let key = if text.is_some() {
        "poll_option_added"
    } else {
        "poll_option_deleted"
    };
    let mut value = json!({"message_id":service,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup"},
      "from":{"id":9876543210_u64,"is_bot":false,"first_name":"Fixture"},
      (key):{"poll_message":{"chat":{"id":CHAT,"type":"supergroup"},"message_id":PARENT,"date":0},
        "option_persistent_id":persistent,"option_text":"Deleted"}});
    if let Some(text) = text {
        value[key]["option_text"] = json!(text);
    }
    serde_json::from_value(value).unwrap()
}
fn forwarded_parent() -> Message {
    let mut raw = serde_json::to_value(poll_parent(PARENT + 1, PID, true, None)).unwrap();
    raw["forward_origin"] =
        json!({"type":"hidden_user","date":1699999999,"sender_user_name":"Fixture"});
    serde_json::from_value(raw).unwrap()
}
fn count(row: &turso::Row, i: usize) -> i64 {
    row.get::<i64>(i).unwrap()
}
fn opt_int(row: &turso::Row, i: usize) -> Option<i64> {
    match row.get_value(i).unwrap() {
        Value::Null => None,
        Value::Integer(v) => Some(v),
        _ => panic!("invalid fixture integer"),
    }
}
fn opt_text(row: &turso::Row, i: usize) -> Option<String> {
    match row.get_value(i).unwrap() {
        Value::Null => None,
        Value::Text(v) => Some(v),
        _ => panic!("invalid fixture text"),
    }
}
fn opt_json(row: &turso::Row, i: usize) -> Option<serde_json::Value> {
    opt_text(row, i).map(|v| serde_json::from_str(&v).unwrap())
}
async fn embedded_poll_state(repo: &TursoArchiveRepository) -> serde_json::Value {
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT raw_json,poll_options,text,poll_update_id,poll_origin,poll_snapshot_at IS NOT NULL,poll_delta_at IS NOT NULL,edit_count FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,i64::from(PARENT))).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    let parent = json!([
        opt_json(&r, 0),
        opt_json(&r, 1),
        opt_text(&r, 2),
        opt_int(&r, 3),
        opt_text(&r, 4),
        count(&r, 5),
        count(&r, 6),
        count(&r, 7)
    ]);
    drop(rows);
    let mut rows=conn.query("SELECT actor_kind,actor_id,update_id,option_ids,persistent_ids FROM telegram_poll_answers WHERE chat_id=? AND message_id=? ORDER BY actor_kind,actor_id",(CHAT,i64::from(PARENT))).await.unwrap();
    let mut answers = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        answers.push(json!([
            opt_text(&r, 0),
            count(&r, 1),
            count(&r, 2),
            opt_json(&r, 3),
            opt_json(&r, 4)
        ]));
    }
    let mut rows=conn.query("SELECT persistent_id,service_id,update_id,option_data FROM telegram_poll_option_events WHERE chat_id=? AND message_id=? ORDER BY persistent_id",(CHAT,i64::from(PARENT))).await.unwrap();
    let mut options = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        options.push(json!([
            opt_text(&r, 0),
            count(&r, 1),
            opt_int(&r, 2),
            opt_json(&r, 3)
        ]));
    }
    let mut rows=conn.query("SELECT target,seq,rejected_at IS NOT NULL FROM telegram_poll_inbox ORDER BY target,seq",()).await.unwrap();
    let mut pending = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        pending.push(json!([opt_text(&r, 0), count(&r, 1), count(&r, 2)]));
    }
    let mut rows=conn.query("SELECT old_raw_json,new_raw_json,old_text,new_text FROM telegram_message_edits WHERE chat_id=? AND message_id=? ORDER BY edited_at,id",(CHAT,i64::from(PARENT))).await.unwrap();
    let mut edits = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        edits.push(json!([
            opt_json(&r, 0),
            opt_json(&r, 1),
            opt_text(&r, 2),
            opt_text(&r, 3)
        ]));
    }
    json!({"parent":parent,"answers":answers,"options":options,"pending":pending,"edits":edits})
}

async fn early_embedded(repo: &TursoArchiveRepository) {
    let config = fixture_config();
    for update in [
        answer(30, 1),
        snapshot(PID, 20, 5),
        answer(17, 0),
        snapshot(PID, 20, 99),
    ] {
        assert_eq!(
            repo.apply_poll_update(&update, BOT, &config).await.unwrap(),
            0
        );
    }
    for (msg, seq) in [
        (option(95, "orig0", None), 26),
        (option(90, "old", Some("Old")), 15),
        (option(94, "new", Some("New")), 25),
    ] {
        assert!(
            repo.persist_incoming(&msg, &config, Some(seq))
                .await
                .unwrap()
                .inserted
        );
    }
    assert!(
        repo.persist_incoming(&forwarded_parent(), &config, Some(12))
            .await
            .unwrap()
            .inserted
    );
    let conn = repo.connect().unwrap();
    let mut rows = conn
        .query("SELECT count(*) FROM telegram_poll_inbox", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        6
    );
}
async fn parent_embedded(repo: &TursoArchiveRepository) -> (serde_json::Value, serde_json::Value) {
    let config = fixture_config();
    let parent = poll_parent(PARENT, PID, true, None);
    assert!(
        repo.persist_incoming(&parent, &config, Some(10))
            .await
            .unwrap()
            .inserted
    );
    let initial = embedded_poll_state(repo).await;
    assert_eq!(initial["parent"][0]["poll"]["total_voter_count"], 5);
    assert_eq!(initial["parent"][2], "Synthetic\nOne\nNew");
    assert_eq!(initial["parent"][3], 20);
    assert_eq!(initial["parent"][4], "bot");
    assert_eq!(
        initial["answers"],
        json!([["user", 222333444555_i64, 30, [1], ["orig1"]]])
    );
    assert_eq!(initial["pending"], json!([]));
    assert!(
        !repo
            .persist_incoming(&parent, &config, Some(10))
            .await
            .unwrap()
            .applied
    );
    assert_eq!(embedded_poll_state(repo).await, initial);
    let edited = poll_parent(PARENT, PID, true, Some(1700000100));
    assert!(
        repo.persist_incoming(&edited, &config, Some(31))
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_incoming(&edited, &config, Some(32))
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_incoming(
                &poll_parent(PARENT, PID, true, Some(1700000050)),
                &config,
                Some(33)
            )
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_incoming(
                &poll_parent(PARENT, "other-poll", true, Some(1700000500)),
                &config,
                Some(34)
            )
            .await
            .unwrap()
            .applied
    );
    let edited_state = embedded_poll_state(repo).await;
    assert_eq!(edited_state["parent"][0]["poll"]["total_voter_count"], 5);
    assert_eq!(edited_state["parent"][2], "Synthetic\nOne\nNew");
    assert_eq!(edited_state["parent"][7], 1);
    assert_eq!(edited_state["edits"][0][0]["poll"]["total_voter_count"], 5);
    assert_eq!(edited_state["edits"][0][1]["poll"]["total_voter_count"], 5);
    (initial, edited_state)
}
async fn live_embedded(repo: &TursoArchiveRepository) -> serde_json::Value {
    let config = fixture_config();
    assert_eq!(
        repo.apply_poll_update(&snapshot(PID, 40, 8), BOT, &config)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.apply_poll_update(&snapshot(PID, 39, 99), BOT, &config)
            .await
            .unwrap(),
        0
    );
    let option = option(96, "late", Some("Late"));
    assert!(
        repo.persist_incoming(&option, &config, Some(45))
            .await
            .unwrap()
            .inserted
    );
    assert!(
        !repo
            .persist_incoming(&option, &config, Some(45))
            .await
            .unwrap()
            .inserted
    );
    assert_eq!(
        repo.apply_poll_update(&answer(50, 0), BOT, &config)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        repo.apply_poll_update(&answer(50, 1), BOT, &config)
            .await
            .unwrap(),
        0
    );
    // Simulate a durable row left by a previous interrupted replay. Use
    // the real poll inbox store, not a bespoke test table.
    {
        let mut conn = repo.connect().unwrap();
        enable_archive_fk(&conn).await.unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut s = PollTransaction::new(&tx, Utc::now()).unwrap();
        s.stage(
            &format!("poll:{PID}"),
            60,
            Some(BOT),
            serde_json::to_value(snapshot(PID, 60, 9)).unwrap(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let report = repo.maintain_polls(&config).await.unwrap();
    assert_eq!(
        (
            report.valid_parents,
            report.consumed,
            report.deferred_parents
        ),
        (1, 1, 0)
    );
    assert_eq!(repo.maintain_polls(&config).await.unwrap().consumed, 0);
    let state = embedded_poll_state(repo).await;
    assert_eq!(state["parent"][0]["poll"]["total_voter_count"], 9);
    assert_eq!(state["parent"][2], "Synthetic\nZero\nOne");
    assert_eq!(state["parent"][3], 60);
    assert_eq!(state["options"], json!([]));
    assert_eq!(state["pending"], json!([]));
    state
}

#[tokio::test]
async fn archive_poll_actual_parent_replay_edits_and_maintenance_survive_reopen() {
    let path = fixture_path();
    prepare(&path).await;
    {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        early_embedded(&repo).await;
    }
    let before = {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        parent_embedded(&repo).await.1
    };
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    assert_eq!(embedded_poll_state(&repo).await, before);
    let after = live_embedded(&repo).await;
    drop(repo);
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    assert_eq!(embedded_poll_state(&repo).await, after);
    let mut denied = fixture_config();
    denied.community.chats.get_mut("main").unwrap().ingest = false;
    denied.chat_registry = crate::community::ChatRegistry::new(&denied.community).unwrap();
    assert!(
        repo.apply_poll_update(&snapshot(PID, 70, 99), BOT, &denied)
            .await
            .is_err()
    );
    assert!(repo.maintain_polls(&denied).await.is_err());
    assert_eq!(embedded_poll_state(&repo).await, after);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn archive_poll_parent_failure_rolls_back_replay_and_inbox_consumption() {
    let path = fixture_path();
    prepare(&path).await;
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let cfg = fixture_config();
    repo.persist_incoming(&fixture(1, None, Some("existing activity")), &cfg, None)
        .await
        .unwrap();
    let conn = repo.connect().unwrap();
    conn.execute("UPDATE telegram_chat_users SET message_count=? WHERE chat_id=? AND telegram_user_id=9876543210",(i64::MAX,CHAT)).await.unwrap();
    drop(conn);
    let pid = "rollback-archive-poll";
    assert_eq!(
        repo.apply_poll_update(&snapshot(pid, 30, 7), BOT, &cfg)
            .await
            .unwrap(),
        0
    );
    let parent = poll_parent(88, pid, false, None);
    assert!(
        repo.persist_incoming(&parent, &cfg, Some(10))
            .await
            .is_err()
    );
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=88),(SELECT count(*) FROM telegram_poll_inbox WHERE target=?2 AND rejected_at IS NULL)",(CHAT,format!("poll:{pid}"))).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!((count(&r, 0), count(&r, 1)), (0, 1));
    drop(rows);
    conn.execute("UPDATE telegram_chat_users SET message_count=1 WHERE chat_id=? AND telegram_user_id=9876543210",(CHAT,)).await.unwrap();
    drop(conn);
    assert!(
        repo.persist_incoming(&parent, &cfg, Some(10))
            .await
            .unwrap()
            .inserted
    );
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT json_extract(raw_json,'$.poll.total_voter_count'),poll_update_id,(SELECT count(*) FROM telegram_poll_inbox WHERE target=?2) FROM telegram_messages WHERE chat_id=?1 AND message_id=88",(CHAT,format!("poll:{pid}"))).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!((count(&r, 0), count(&r, 1), count(&r, 2)), (7, 30, 0));
    let _ = std::fs::remove_file(path);
}

async fn pg_poll_state(pool: &PgPool) -> serde_json::Value {
    let parent:serde_json::Value=sqlx::query_scalar("SELECT jsonb_build_array(raw_json,poll_options,text,poll_update_id,poll_origin,(poll_snapshot_at IS NOT NULL)::int,(poll_delta_at IS NOT NULL)::int,edit_count) FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(PARENT).fetch_one(pool).await.unwrap();
    let answers:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(actor_kind,actor_id,update_id,option_ids,persistent_ids) ORDER BY actor_kind,actor_id),'[]') FROM telegram_poll_answers WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(PARENT).fetch_one(pool).await.unwrap();
    let options:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(persistent_id,service_id,update_id,option_data) ORDER BY persistent_id),'[]') FROM telegram_poll_option_events WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(PARENT).fetch_one(pool).await.unwrap();
    let pending:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(target,seq,(rejected_at IS NOT NULL)::int) ORDER BY target,seq),'[]') FROM telegram_poll_inbox").fetch_one(pool).await.unwrap();
    let edits:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(old_raw_json,new_raw_json,old_text,new_text) ORDER BY edited_at,id),'[]') FROM telegram_message_edits WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(PARENT).fetch_one(pool).await.unwrap();
    json!({"parent":parent,"answers":answers,"options":options,"pending":pending,"edits":edits})
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
async fn archive_poll_pg_turso_actual_message_differential() {
    let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let cfg = fixture_config();
    let path = fixture_path();
    prepare(&path).await;
    {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        early_embedded(&repo).await;
    }
    for update in [
        answer(30, 1),
        snapshot(PID, 20, 5),
        answer(17, 0),
        snapshot(PID, 20, 99),
    ] {
        assert_eq!(
            crate::db::polls::apply_update(&pool, &update, BOT, |chat| chat == CHAT)
                .await
                .unwrap(),
            0
        );
    }
    for (msg, seq) in [
        (option(95, "orig0", None), 26),
        (option(90, "old", Some("Old")), 15),
        (option(94, "new", Some("New")), 25),
    ] {
        assert!(
            save_update_message(&pool, &msg, &cfg, Some(seq))
                .await
                .unwrap()
                .inserted
        );
    }
    assert!(
        save_update_message(&pool, &forwarded_parent(), &cfg, Some(12))
            .await
            .unwrap()
            .inserted
    );
    assert!(
        save_update_message(&pool, &poll_parent(PARENT, PID, true, None), &cfg, Some(10))
            .await
            .unwrap()
            .inserted
    );
    let initial_pg = pg_poll_state(&pool).await;
    assert!(
        !save_update_message(&pool, &poll_parent(PARENT, PID, true, None), &cfg, Some(10))
            .await
            .unwrap()
            .applied
    );
    assert!(
        save_update_message(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000100)),
            &cfg,
            Some(31)
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_update_message(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000100)),
            &cfg,
            Some(32)
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_update_message(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000050)),
            &cfg,
            Some(33)
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_update_message(
            &pool,
            &poll_parent(PARENT, "other-poll", true, Some(1700000500)),
            &cfg,
            Some(34)
        )
        .await
        .unwrap()
        .applied
    );
    {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let (initial, edited) = parent_embedded(&repo).await;
        assert_eq!(initial, initial_pg);
        assert_eq!(edited, pg_poll_state(&pool).await);
    }
    assert_eq!(
        crate::db::polls::apply_update(&pool, &snapshot(PID, 40, 8), BOT, |chat| chat == CHAT)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        crate::db::polls::apply_update(&pool, &snapshot(PID, 39, 99), BOT, |chat| chat == CHAT)
            .await
            .unwrap(),
        0
    );
    let option = option(96, "late", Some("Late"));
    assert!(
        save_update_message(&pool, &option, &cfg, Some(45))
            .await
            .unwrap()
            .inserted
    );
    assert!(
        !save_update_message(&pool, &option, &cfg, Some(45))
            .await
            .unwrap()
            .inserted
    );
    assert_eq!(
        crate::db::polls::apply_update(&pool, &answer(50, 0), BOT, |chat| chat == CHAT)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        crate::db::polls::apply_update(&pool, &answer(50, 1), BOT, |chat| chat == CHAT)
            .await
            .unwrap(),
        0
    );
    {
        let mut tx = pool.begin().await.unwrap();
        tx.stage(
            &format!("poll:{PID}"),
            60,
            Some(BOT),
            serde_json::to_value(snapshot(PID, 60, 9)).unwrap(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let report = crate::db::polls::maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
        .await
        .unwrap();
    assert_eq!(
        (
            report.valid_parents,
            report.consumed,
            report.deferred_parents
        ),
        (1, 1, 0)
    );
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    assert_eq!(live_embedded(&repo).await, pg_poll_state(&pool).await);
    let _ = std::fs::remove_file(path);
}

async fn confirmed_delivery_state(repo: &TursoArchiveRepository) -> serde_json::Value {
    let conn = repo.connect().unwrap();
    let mut rows=conn.query("SELECT created_at,reply_to_message_id,reply_to_user_id FROM telegram_messages WHERE chat_id=? AND message_id=?",(CHAT,i64::from(PARENT))).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    json!([
        parse_time(&r.get::<String>(0).unwrap())
            .unwrap()
            .timestamp(),
        opt_int(&r, 1),
        opt_int(&r, 2)
    ])
}
async fn confirmed_embedded(
    repo: &TursoArchiveRepository,
) -> (serde_json::Value, serde_json::Value, serde_json::Value) {
    use crate::telegram::service_messages::MessageAudience;
    let config = fixture_config();
    let parent = poll_parent(PARENT, PID, true, None);
    let command = fixture(1, None, Some("/poll fixture"));
    assert!(
        repo.persist_confirmed_poll(
            &parent,
            &config,
            BOT + 1,
            MessageAudience::Public,
            Some((&command, None))
        )
        .await
        .is_err()
    );
    assert!(
        repo.persist_confirmed_poll(
            &parent,
            &config,
            BOT,
            MessageAudience::Ephemeral {
                receiver_user_id: teloxide::types::UserId(123),
                message_thread_id: None
            },
            None
        )
        .await
        .is_err()
    );
    assert!(
        repo.persist_confirmed_poll(
            &poll_parent(0, PID, true, None),
            &config,
            BOT,
            MessageAudience::Public,
            None
        )
        .await
        .is_err()
    );
    let mut foreign = serde_json::to_value(&command).unwrap();
    foreign["chat"]["id"] = json!(CHAT - 1);
    let foreign = serde_json::from_value(foreign).unwrap();
    assert!(
        repo.persist_confirmed_poll(
            &parent,
            &config,
            BOT,
            MessageAudience::Public,
            Some((&foreign, None))
        )
        .await
        .is_err()
    );
    {
        let conn = repo.connect().unwrap();
        let mut rows = conn
            .query("SELECT count(*) FROM telegram_poll_inbox", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            6
        );
    }
    let out = repo
        .persist_confirmed_poll(
            &parent,
            &config,
            BOT,
            MessageAudience::Public,
            Some((&command, Some("supplemental reply"))),
        )
        .await
        .unwrap();
    assert!(out.inserted && out.applied);
    let initial = embedded_poll_state(repo).await;
    assert_eq!(initial["parent"][0]["poll"]["total_voter_count"], 5);
    assert_eq!(initial["parent"][2], "Synthetic\nOne\nNew");
    assert_eq!(initial["parent"][4], "own_bot");
    assert_eq!(
        initial["answers"],
        json!([["user", 222333444555_i64, 30, [1], ["orig1"]]])
    );
    assert_eq!(initial["pending"], json!([]));
    let delivery = confirmed_delivery_state(repo).await;
    assert_eq!(delivery, json!([1700000000, 1, 9876543210_i64]));
    assert!(
        !repo
            .persist_confirmed_poll(&parent, &config, BOT, MessageAudience::Public, None)
            .await
            .unwrap()
            .applied
    );
    assert_eq!(embedded_poll_state(repo).await, initial);
    assert_eq!(confirmed_delivery_state(repo).await, delivery);
    let edited = poll_parent(PARENT, PID, true, Some(1700000100));
    assert!(
        repo.persist_confirmed_poll(&edited, &config, BOT, MessageAudience::Public, None)
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_confirmed_poll(&edited, &config, BOT, MessageAudience::Public, None)
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_confirmed_poll(
                &poll_parent(PARENT, PID, true, Some(1700000050)),
                &config,
                BOT,
                MessageAudience::Public,
                None
            )
            .await
            .unwrap()
            .applied
    );
    assert!(
        !repo
            .persist_confirmed_poll(
                &poll_parent(PARENT, "other-poll", true, Some(1700000500)),
                &config,
                BOT,
                MessageAudience::Public,
                None
            )
            .await
            .unwrap()
            .applied
    );
    let edited_state = embedded_poll_state(repo).await;
    assert_eq!(edited_state["parent"][0]["poll"]["total_voter_count"], 5);
    assert_eq!(edited_state["parent"][4], "own_bot");
    assert_eq!(edited_state["parent"][7], 1);
    assert_eq!(confirmed_delivery_state(repo).await, delivery);
    // A forged matching message ID must not replace an existing human
    // archive row: outgoing SQL requires the same sender identity.
    repo.persist_incoming(&fixture(PARENT + 5, None, Some("human")), &config, None)
        .await
        .unwrap();
    assert!(
        !repo
            .persist_confirmed_poll(
                &poll_parent(PARENT + 5, "foreign-id", true, None),
                &config,
                BOT,
                MessageAudience::Public,
                None
            )
            .await
            .unwrap()
            .applied
    );
    let conn = repo.connect().unwrap();
    let mut rows = conn
        .query(
            "SELECT user_id,text FROM telegram_messages WHERE chat_id=? AND message_id=?",
            (CHAT, i64::from(PARENT + 5)),
        )
        .await
        .unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (r.get::<i64>(0).unwrap(), r.get::<String>(1).unwrap()),
        (9876543210_i64, "human".into())
    );
    (initial, edited_state, delivery)
}
#[tokio::test]
async fn archive_poll_confirmed_own_bot_acknowledgment_replays_and_keeps_delivery_metadata() {
    let path = fixture_path();
    prepare(&path).await;
    {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        early_embedded(&repo).await;
    }
    let (before, delivery) = {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        let (_, edited, delivery) = confirmed_embedded(&repo).await;
        (edited, delivery)
    };
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    assert_eq!(embedded_poll_state(&repo).await, before);
    assert_eq!(confirmed_delivery_state(&repo).await, delivery);
    let after = live_embedded(&repo).await;
    assert_eq!(after["parent"][4], "own_bot");
    assert_eq!(confirmed_delivery_state(&repo).await, delivery);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
async fn archive_poll_pg_turso_confirmed_poll_differential() {
    let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let cfg = fixture_config();
    let path = fixture_path();
    prepare(&path).await;
    {
        let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
        early_embedded(&repo).await;
    }
    for update in [
        answer(30, 1),
        snapshot(PID, 20, 5),
        answer(17, 0),
        snapshot(PID, 20, 99),
    ] {
        assert_eq!(
            crate::db::polls::apply_update(&pool, &update, BOT, |chat| chat == CHAT)
                .await
                .unwrap(),
            0
        );
    }
    for (msg, seq) in [
        (option(95, "orig0", None), 26),
        (option(90, "old", Some("Old")), 15),
        (option(94, "new", Some("New")), 25),
    ] {
        assert!(
            save_update_message(&pool, &msg, &cfg, Some(seq))
                .await
                .unwrap()
                .inserted
        );
    }
    assert!(
        save_update_message(&pool, &forwarded_parent(), &cfg, Some(12))
            .await
            .unwrap()
            .inserted
    );
    let parent = poll_parent(PARENT, PID, true, None);
    let command = fixture(1, None, Some("/poll fixture"));
    let out = save_confirmed(
        &pool,
        &parent,
        &cfg,
        Some((&command, Some("supplemental reply"))),
    )
    .await
    .unwrap();
    assert!(out.inserted && out.applied);
    let initial_pg = pg_poll_state(&pool).await;
    assert!(
        !save_confirmed(&pool, &parent, &cfg, None)
            .await
            .unwrap()
            .applied
    );
    assert!(
        save_confirmed(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000100)),
            &cfg,
            None
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_confirmed(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000100)),
            &cfg,
            None
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_confirmed(
            &pool,
            &poll_parent(PARENT, PID, true, Some(1700000050)),
            &cfg,
            None
        )
        .await
        .unwrap()
        .applied
    );
    assert!(
        !save_confirmed(
            &pool,
            &poll_parent(PARENT, "other-poll", true, Some(1700000500)),
            &cfg,
            None
        )
        .await
        .unwrap()
        .applied
    );
    save_update_message(&pool, &fixture(PARENT + 5, None, Some("human")), &cfg, None)
        .await
        .unwrap();
    assert!(
        !save_confirmed(
            &pool,
            &poll_parent(PARENT + 5, "foreign-id", true, None),
            &cfg,
            None
        )
        .await
        .unwrap()
        .applied
    );
    let delivery:serde_json::Value=sqlx::query_scalar("SELECT jsonb_build_array(extract(epoch from created_at)::bigint,reply_to_message_id,reply_to_user_id) FROM telegram_messages WHERE chat_id=$1 AND message_id=$2").bind(CHAT).bind(PARENT).fetch_one(&pool).await.unwrap();
    let repo = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let (initial, edited, actual_delivery) = confirmed_embedded(&repo).await;
    assert_eq!(initial, initial_pg);
    assert_eq!(edited, pg_poll_state(&pool).await);
    assert_eq!(actual_delivery, delivery);
    let _ = std::fs::remove_file(path);
}
