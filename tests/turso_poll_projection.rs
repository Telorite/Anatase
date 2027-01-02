#![cfg(feature = "turso-ops")]
use serde_json::{Value, json};
use teloxide::types::{Message, Update};
use tg_ai_bot_teloxide::db::polls::{
    self,
    inbox_store::{PollInbox, embedded},
    maintenance_store::{self, embedded as maintenance},
    projection_store::{
        PollProjectionStore, apply_live_update, apply_option, embedded as projection,
    },
};
const CHAT: i64 = -10;
const MID: i32 = 7;
const BOT: i64 = 12;
fn keys() -> [String; 2] {
    ["poll:fixture-project".into(), "option:-10:7".into()]
}
fn base_poll(count: u32) -> Value {
    json!({"id":"fixture-project","is_closed":false,"is_anonymous":false,
          "allows_multiple_answers":true,"type":"regular","allows_revoting":true,
          "total_voter_count":count,"question":"Synthetic",
          "options":[{"persistent_id":"orig0","text":"Zero","voter_count":2},
              {"persistent_id":"orig1","text":"One","voter_count":3}]})
}
fn msg() -> Message {
    serde_json::from_value(json!({"message_id":MID,"date":1700000000,
        "chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":BOT,"is_bot":true,"first_name":"Synthetic"},"poll":base_poll(0)}))
    .unwrap()
}
fn snapshot(seq: u32, count: u32) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll":base_poll(count)})).unwrap()
}
fn answer(seq: u32, choices: &[u8]) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll_answer":{"poll_id":"fixture-project",
        "user":{"id":123,"is_bot":false,"first_name":"Synthetic"},
        "option_ids":choices,"option_persistent_ids":choices.iter().map(|n|format!("orig{n}")).collect::<Vec<_>>()
    }})).unwrap()
}
fn option(service: i32, id: &str, text: Option<&str>) -> Message {
    let key = if text.is_some() {
        "poll_option_added"
    } else {
        "poll_option_deleted"
    };
    let mut value = json!({"message_id":service,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":123,"is_bot":false,"first_name":"Synthetic"},
        (key):{"poll_message":{"chat":{"id":CHAT,"type":"supergroup"},"message_id":MID,"date":0},
               "option_persistent_id":id,"option_text":"Deleted"}});
    if let Some(text) = text {
        value[key]["option_text"] = json!(text);
        value[key]["option_text_entities"] =
            json!([{"type":"custom_emoji","offset":0,"length":1,"custom_emoji_id":"123"}]);
    }
    serde_json::from_value(value).unwrap()
}
async fn stage_events(s: &mut impl PollProjectionStore) {
    // Arrival order deliberately differs from update sequence order.
    apply_option(s, &option(13, "orig0", None), Some(26))
        .await
        .unwrap();
    assert_eq!(
        apply_live_update(s, &answer(30, &[1]), BOT, |_| true)
            .await
            .unwrap(),
        0
    );
    apply_option(s, &option(10, "old", Some("Old")), Some(15))
        .await
        .unwrap();
    assert_eq!(
        apply_live_update(s, &snapshot(20, 5), BOT, |_| true)
            .await
            .unwrap(),
        0
    );
    apply_option(s, &option(12, "new", Some("New")), Some(25))
        .await
        .unwrap();
    assert_eq!(
        apply_live_update(s, &answer(17, &[0]), BOT, |_| true)
            .await
            .unwrap(),
        0
    );
    let mut invalid = serde_json::to_value(answer(22, &[0])).unwrap();
    invalid["poll_answer"]["poll_id"] = json!("wrong");
    s.stage(&keys()[0], 22, Some(BOT), invalid).await.unwrap();
    assert_eq!(
        s.pending(&keys())
            .await
            .unwrap()
            .iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>(),
        vec![15, 17, 20, 22, 25, 26, 30]
    );
}
async fn stale_and_duplicate(s: &mut impl PollProjectionStore) {
    assert_eq!(
        apply_live_update(s, &snapshot(19, 1), BOT, |_| true)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        apply_live_update(s, &snapshot(20, 99), BOT, |_| true)
            .await
            .unwrap(),
        0
    );
    apply_option(s, &option(11, "orig0", Some("Wrong")), Some(27))
        .await
        .unwrap();
    apply_option(s, &option(12, "new", Some("Duplicate")), Some(28))
        .await
        .unwrap();
}
async fn next_snapshot(s: &mut impl PollProjectionStore) {
    assert_eq!(
        apply_live_update(s, &snapshot(40, 8), BOT, |id| id == CHAT)
            .await
            .unwrap(),
        1
    );
    apply_option(s, &option(50, "late", Some("Late")), Some(28))
        .await
        .unwrap();
}
fn assert_first(
    raw: Value,
    opts: Option<Value>,
    text: String,
    last: Option<i64>,
    delta: bool,
    events: i64,
    answer_rows: i64,
) {
    assert_eq!(raw["poll"]["total_voter_count"], json!(5));
    assert_eq!(raw["poll"]["options"].as_array().unwrap().len(), 2);
    let opts = opts.unwrap();
    assert_eq!(opts[0]["persistent_id"], json!("orig1"));
    assert_eq!(opts[0]["voter_count"], json!(3));
    assert_eq!(opts[1]["persistent_id"], json!("new"));
    assert_eq!(opts[1]["text_entities"][0]["custom_emoji_id"], json!("123"));
    assert!(opts[1].get("voter_count").is_none());
    assert_eq!(opts.as_array().unwrap().len(), 2);
    assert_eq!(text, "Synthetic\nOne\nNew");
    assert_eq!(last, Some(20));
    assert!(delta);
    assert_eq!(events, 2);
    assert_eq!(answer_rows, 1);
}
fn assert_next(
    raw: Value,
    opts: Option<Value>,
    text: String,
    last: Option<i64>,
    delta: bool,
    events: i64,
    answer_rows: i64,
) {
    assert_eq!(raw["poll"]["total_voter_count"], json!(8));
    assert!(opts.is_none());
    assert_eq!(text, "Synthetic\nZero\nOne");
    assert_eq!(last, Some(40));
    assert!(!delta);
    assert_eq!(events, 0);
    assert_eq!(answer_rows, 1);
}
async fn fault(s: &mut impl PollProjectionStore) {
    s.stage(
        &keys()[1],
        50,
        None,
        serde_json::to_value(option(51, "fault", Some("fault"))).unwrap(),
    )
    .await
    .unwrap();
}
async fn open(path: &std::path::Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}
async fn read_turso(
    c: &turso::Connection,
) -> (Value, Option<Value>, String, Option<i64>, bool, i64, i64) {
    let mut rows=c.query("SELECT raw_json,poll_options,text,poll_update_id,poll_delta_at IS NOT NULL,
        (SELECT count(*) FROM telegram_poll_option_events),(SELECT count(*) FROM telegram_poll_answers)
        FROM telegram_messages WHERE chat_id=-10 AND message_id=7",()).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    (
        serde_json::from_str(&r.get::<String>(0).unwrap()).unwrap(),
        r.get::<Option<String>>(1)
            .unwrap()
            .map(|s| serde_json::from_str(&s).unwrap()),
        r.get(2).unwrap(),
        r.get(3).unwrap(),
        r.get::<i64>(4).unwrap() != 0,
        r.get(5).unwrap(),
        r.get(6).unwrap(),
    )
}
async fn count_turso(c: &turso::Connection, sql: &str) -> i64 {
    c.query(sql, ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap()
}
#[tokio::test]
async fn embedded_full_ordered_replay_projection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("projection.db");
    let parent = msg();
    let now = chrono::DateTime::from_timestamp(1700000100, 0).unwrap();
    {
        let db = open(&path).await;
        let mut c = db.connect().unwrap();
        c.execute("CREATE TABLE telegram_messages(id INTEGER PRIMARY KEY,chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,
          user_id INTEGER,raw_json TEXT NOT NULL,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL DEFAULT 0,
          poll_update_id INTEGER,poll_delta_at TEXT,poll_origin TEXT,poll_snapshot_at TEXT,poll_options TEXT,
          text TEXT,updated_at TEXT,UNIQUE(chat_id,message_id),CHECK(poll_options IS NULL OR poll_options NOT LIKE '%fault%'))",()).await.unwrap();
        projection::init(&c).await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(&tx, now).unwrap();
        stage_events(&mut store).await;
        tx.execute(
            "UPDATE telegram_poll_inbox SET expires_at='2023-01-01 00:00:00+00:00' WHERE seq=17",
            (),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    {
        let db = open(&path).await;
        let mut c = db.connect().unwrap();
        projection::init(&c).await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(?1,?2,?3,?4)",
            turso::params![CHAT,i64::from(MID),BOT,serde_json::to_string(&parent).unwrap()]).await.unwrap();
        let mut store = embedded::Transaction::new(&tx, now).unwrap();
        let progress = projection::on_message(&mut store, &parent, true, None, |id| id == CHAT)
            .await
            .unwrap();
        assert_eq!(
            (progress.consumed, progress.quarantined, progress.deferred),
            (6, 1, false)
        );
        assert!(store.pending(&keys()).await.unwrap().is_empty());
        stale_and_duplicate(&mut store).await;
        tx.commit().await.unwrap();
        let (raw, opts, text, last, delta, events, answers) = read_turso(&c).await;
        assert_first(raw, opts, text, last, delta, events, answers);
        assert_eq!(
            count_turso(
                &c,
                "SELECT count(*) FROM telegram_poll_inbox WHERE rejected_at IS NOT NULL"
            )
            .await,
            1
        );
        let mut rows = c
            .query(
                "SELECT poll_origin FROM telegram_messages WHERE chat_id=-10 AND message_id=7",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "own_bot"
        );
        drop(rows);
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(&tx, now).unwrap();
        next_snapshot(&mut store).await;
        tx.commit().await.unwrap();
        let (raw, opts, text, last, delta, events, answers) = read_turso(&c).await;
        assert_next(raw, opts, text, last, delta, events, answers);
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(&tx, now).unwrap();
        fault(&mut store).await;
        let progress = projection::replay(&mut store, &parent, |_| true)
            .await
            .unwrap();
        assert_eq!(
            (progress.consumed, progress.quarantined, progress.deferred),
            (0, 1, false)
        );
        tx.commit().await.unwrap();
        assert_eq!(
            count_turso(&c, "SELECT count(*) FROM telegram_poll_option_events").await,
            0
        );
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(&tx, now).unwrap();
        apply_option(
            &mut store,
            &option(52, "rollback", Some("Rollback")),
            Some(52),
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
    }
    {
        let db = open(&path).await;
        let c = db.connect().unwrap();
        projection::init(&c).await.unwrap();
        let (raw, opts, text, last, delta, events, answers) = read_turso(&c).await;
        assert_next(raw, opts, text, last, delta, events, answers);
        assert_eq!(
            count_turso(
                &c,
                "SELECT count(*) FROM telegram_poll_inbox WHERE rejected_at IS NOT NULL"
            )
            .await,
            2
        );
        c.execute(
            "DELETE FROM telegram_messages WHERE chat_id=-10 AND message_id=7",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            count_turso(&c, "SELECT count(*) FROM telegram_poll_answers").await,
            0
        );
    }
    exercise_maintenance_embedded(&path).await;
}

fn maintenance_parent(chat: i64, mid: i32, pid: &str) -> Value {
    let mut raw = serde_json::to_value(msg()).unwrap();
    raw["chat"]["id"] = json!(chat);
    raw["message_id"] = json!(mid);
    raw["poll"]["id"] = json!(pid);
    raw
}
fn maintenance_snapshot(pid: &str, seq: u32) -> Value {
    let mut raw = serde_json::to_value(snapshot(seq, 1)).unwrap();
    raw["poll"]["id"] = json!(pid);
    raw
}
struct Work {
    chat: i64,
    mid: i32,
    pid: String,
    seq: i64,
    target: String,
    bot: Option<i64>,
    event: Value,
}
fn maintenance_work() -> Vec<Work> {
    let mut work = vec![];
    for (chat, n) in [(CHAT, 35), (-20, 33)] {
        for offset in 0..n {
            let mid = 100 + offset;
            let pid = format!("maint:{chat}:{mid}");
            let seq = i64::from(1000 + offset);
            let mut item = Work {
                chat,
                mid,
                pid: pid.clone(),
                seq,
                target: format!("poll:{pid}"),
                bot: Some(BOT),
                event: maintenance_snapshot(&pid, seq as u32),
            };
            if chat == CHAT && offset == 34 {
                let mut raw =
                    serde_json::to_value(option(200, "maint-option", Some("Later"))).unwrap();
                raw["poll_option_added"]["poll_message"]["message_id"] = json!(mid);
                item.target = format!("option:{chat}:{mid}");
                item.bot = None;
                item.event = raw;
            }
            work.push(item);
        }
    }
    work
}
async fn stage_maintenance(s: &mut impl PollProjectionStore, work: &[Work]) {
    for w in work {
        s.stage(&w.target, w.seq, w.bot, w.event.clone())
            .await
            .unwrap();
    }
    for i in 0..140_i64 {
        s.stage(&format!("poll:expired:{i}"), 8000 + i, Some(BOT), json!({}))
            .await
            .unwrap();
    }
    s.stage("option:999999999999999999999999:100", 9001, None, json!({}))
        .await
        .unwrap();
    s.stage(
        "poll:missing",
        3000,
        Some(BOT),
        maintenance_snapshot("missing", 3000),
    )
    .await
    .unwrap();
}
fn assert_batch(report: &maintenance_store::MaintenanceReport, expired: u64, n: usize) {
    assert_eq!(
        (
            report.expired,
            report.candidates,
            report.valid_parents,
            report.consumed,
            report.quarantined,
            report.deferred_parents
        ),
        (expired, n, n, n, 0, 0)
    );
}
async fn exercise_maintenance_embedded(path: &std::path::Path) {
    let now = chrono::DateTime::from_timestamp(1700000400, 0).unwrap();
    let work = maintenance_work();
    {
        let db = open(path).await;
        let mut c = db.connect().unwrap();
        projection::init(&c).await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        for w in &work {
            tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(?1,?2,?3,?4)",
                turso::params![w.chat,i64::from(w.mid),BOT,serde_json::to_string(&maintenance_parent(w.chat,w.mid,&w.pid)).unwrap()]).await.unwrap();
        }
        let mut s = embedded::Transaction::new(&tx, now).unwrap();
        stage_maintenance(&mut s, &work).await;
        tx.execute("UPDATE telegram_poll_inbox SET expires_at='2023-01-01 00:00:00+00:00' WHERE target LIKE 'poll:expired:%'",()).await.unwrap();
        tx.commit().await.unwrap();

        assert_batch(
            &maintenance::maintain(&mut c, &[CHAT], now).await.unwrap(),
            128,
            32,
        );
        assert_batch(
            &maintenance::maintain(&mut c, &[CHAT], now).await.unwrap(),
            12,
            3,
        );
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id BETWEEN 100 AND 133 AND poll_update_id IS NOT NULL").await,34);
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=134 AND poll_options IS NOT NULL").await,1);
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=-20 AND poll_update_id IS NOT NULL").await,0);

        c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-10,300,12,?1)",
            turso::params![serde_json::to_string(&maintenance_parent(CHAT,300,"missing")).unwrap()]).await.unwrap();
        assert_batch(
            &maintenance::maintain(&mut c, &[CHAT], now).await.unwrap(),
            0,
            1,
        );

        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-10,500,12,?1)",
            turso::params![serde_json::to_string(&maintenance_parent(CHAT,500,"retry")).unwrap()]).await.unwrap();
        let mut s = embedded::Transaction::new(&tx, now).unwrap();
        s.stage(
            "poll:retry",
            4000,
            Some(BOT),
            maintenance_snapshot("retry", 4000),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        c.execute(
            "ALTER TABLE telegram_poll_option_events RENAME TO telegram_poll_option_events_offline",
            (),
        )
        .await
        .unwrap();
        let failed = maintenance::maintain(&mut c, &[CHAT], now).await.unwrap();
        assert_eq!(
            (
                failed.candidates,
                failed.valid_parents,
                failed.consumed,
                failed.quarantined,
                failed.deferred_parents
            ),
            (1, 1, 0, 0, 1)
        );
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:retry' AND rejected_at IS NULL").await,1);
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=500 AND poll_update_id IS NULL").await,1);
        c.execute(
            "ALTER TABLE telegram_poll_option_events_offline RENAME TO telegram_poll_option_events",
            (),
        )
        .await
        .unwrap();
    }
    {
        let db = open(path).await;
        let mut c = db.connect().unwrap();
        projection::init(&c).await.unwrap();
        assert_batch(
            &maintenance::maintain(&mut c, &[CHAT], now).await.unwrap(),
            0,
            1,
        );
        assert_batch(
            &maintenance::maintain(&mut c, &[CHAT], now).await.unwrap(),
            0,
            0,
        );
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=500 AND poll_update_id=4000").await,1);
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target LIKE 'poll:maint:-20:%' AND rejected_at IS NULL").await,33);
        assert_eq!(count_turso(&c,"SELECT count(*) FROM telegram_poll_inbox WHERE target='option:999999999999999999999999:100' AND rejected_at IS NULL").await,1);
    }
}
async fn count_pg(pool: &sqlx::PgPool, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}
async fn exercise_maintenance_pg(url: &str) {
    let pool = sqlx::PgPool::connect(url).await.unwrap();
    let work = maintenance_work();
    let mut tx = pool.begin().await.unwrap();
    for w in &work {
        sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES($1,$2,$3,$4)")
            .bind(w.chat).bind(w.mid).bind(BOT).bind(maintenance_parent(w.chat,w.mid,&w.pid)).execute(&mut *tx).await.unwrap();
    }
    stage_maintenance(&mut *tx, &work).await;
    sqlx::query("UPDATE telegram_poll_inbox SET expires_at=now()-interval '1 second' WHERE target LIKE 'poll:expired:%'").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    assert_batch(
        &maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
            .await
            .unwrap(),
        128,
        32,
    );
    assert_batch(
        &maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
            .await
            .unwrap(),
        12,
        3,
    );
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id BETWEEN 100 AND 133 AND poll_update_id IS NOT NULL").await,34);
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=134 AND poll_options IS NOT NULL").await,1);
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_messages WHERE chat_id=-20 AND poll_update_id IS NOT NULL").await,0);

    sqlx::query(
        "INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-10,300,12,$1)",
    )
    .bind(maintenance_parent(CHAT, 300, "missing"))
    .execute(&pool)
    .await
    .unwrap();
    assert_batch(
        &maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
            .await
            .unwrap(),
        0,
        1,
    );

    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-10,500,12,$1)",
    )
    .bind(maintenance_parent(CHAT, 500, "retry"))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.stage(
        "poll:retry",
        4000,
        Some(BOT),
        maintenance_snapshot("retry", 4000),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sqlx::query(
        "ALTER TABLE telegram_poll_option_events RENAME TO telegram_poll_option_events_offline",
    )
    .execute(&pool)
    .await
    .unwrap();
    let failed = maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
        .await
        .unwrap();
    assert_eq!(
        (
            failed.candidates,
            failed.valid_parents,
            failed.consumed,
            failed.quarantined,
            failed.deferred_parents
        ),
        (1, 1, 0, 0, 1)
    );
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_poll_inbox WHERE target='poll:retry' AND rejected_at IS NULL").await,1);
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=500 AND poll_update_id IS NULL").await,1);
    sqlx::query(
        "ALTER TABLE telegram_poll_option_events_offline RENAME TO telegram_poll_option_events",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let pool = sqlx::PgPool::connect(url).await.unwrap();
    assert_batch(
        &maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
            .await
            .unwrap(),
        0,
        1,
    );
    assert_batch(
        &maintenance_store::maintain_scoped_pg(&pool, &[CHAT])
            .await
            .unwrap(),
        0,
        0,
    );
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_messages WHERE chat_id=-10 AND message_id=500 AND poll_update_id=4000").await,1);
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_poll_inbox WHERE target LIKE 'poll:maint:-20:%' AND rejected_at IS NULL").await,33);
    assert_eq!(count_pg(&pool,"SELECT count(*) FROM telegram_poll_inbox WHERE target='option:999999999999999999999999:100' AND rejected_at IS NULL").await,1);
    pool.close().await;
}

async fn read_pg(
    c: &mut sqlx::PgConnection,
) -> (Value, Option<Value>, String, Option<i64>, bool, i64, i64) {
    sqlx::query_as("SELECT raw_json,poll_options,text,poll_update_id,poll_delta_at IS NOT NULL,
        (SELECT count(*) FROM telegram_poll_option_events),(SELECT count(*) FROM telegram_poll_answers)
        FROM telegram_messages WHERE chat_id=-10 AND message_id=7").fetch_one(c).await.unwrap()
}
#[tokio::test]
#[ignore = "run only against fresh disposable PostgreSQL poll_contract"]
async fn postgres_same_ordered_replay_actual_projection_functions() {
    use sqlx::Connection;
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&mut c)
            .await
            .unwrap(),
        "poll_contract"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.telegram_messages') IS NULL")
            .fetch_one(&mut c)
            .await
            .unwrap()
    );
    for ddl in [
      "CREATE TABLE public.telegram_messages(id bigserial primary key,chat_id bigint not null,message_id integer not null,
        user_id bigint,raw_json jsonb not null,deleted_by_bot_at timestamptz,spam_marked_at timestamptz,is_forwarded bool not null default false,
        poll_update_id bigint,poll_delta_at timestamptz,poll_origin text,poll_snapshot_at timestamptz,poll_options jsonb,
        text text,updated_at timestamptz,UNIQUE(chat_id,message_id),CHECK(poll_options IS NULL OR poll_options::text NOT LIKE '%fault%'))",
      "CREATE TABLE public.telegram_poll_inbox(target text not null,seq bigint not null,bot_id bigint,event jsonb not null,
        expires_at timestamptz not null default now()+interval '24 hours',rejected_at timestamptz,PRIMARY KEY(target,seq))",
      "CREATE TABLE public.telegram_poll_answers(chat_id bigint not null,message_id integer not null,actor_kind text not null,
        actor_id bigint not null,update_id bigint not null,option_ids jsonb not null,persistent_ids jsonb not null,
        PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),FOREIGN KEY(chat_id,message_id) REFERENCES public.telegram_messages(chat_id,message_id) ON DELETE CASCADE)",
      "CREATE TABLE public.telegram_poll_option_events(chat_id bigint not null,message_id integer not null,persistent_id text not null,
        service_id integer not null,update_id bigint,option_data jsonb,PRIMARY KEY(chat_id,message_id,persistent_id),
        FOREIGN KEY(chat_id,message_id) REFERENCES public.telegram_messages(chat_id,message_id) ON DELETE CASCADE)"
    ]{sqlx::query(ddl).execute(&mut c).await.unwrap();}
    let migration = include_str!("../migrations/polls/20261213151000_schema.sql");
    let start = migration
        .find("create or replace function public.telegram_poll_text")
        .unwrap();
    let end = migration
        .find("create or replace view mcp_private.telegram_poll_status")
        .unwrap();
    sqlx::raw_sql(&migration[start..end])
        .execute(&mut c)
        .await
        .unwrap();
    let parent = msg();
    let mut tx = c.begin().await.unwrap();
    stage_events(&mut *tx).await;
    sqlx::query("UPDATE telegram_poll_inbox SET expires_at=now()-interval '1 second' WHERE seq=17")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut tx = c.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES($1,$2,$3,$4)",
    )
    .bind(CHAT)
    .bind(MID)
    .bind(BOT)
    .bind(serde_json::to_value(&parent).unwrap())
    .execute(&mut *tx)
    .await
    .unwrap();
    // Invoke the actual PG archive callback and savepoint replay entry.
    polls::on_message(&mut tx, &parent, true, None)
        .await
        .unwrap();
    assert!(tx.pending(&keys()).await.unwrap().is_empty());
    stale_and_duplicate(&mut *tx).await;
    tx.commit().await.unwrap();
    let (raw, opts, text, last, delta, events, answers) = read_pg(&mut c).await;
    assert_first(raw, opts, text, last, delta, events, answers);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM telegram_poll_inbox WHERE rejected_at IS NOT NULL"
        )
        .fetch_one(&mut c)
        .await
        .unwrap(),
        1
    );
    let mut tx = c.begin().await.unwrap();
    next_snapshot(&mut *tx).await;
    tx.commit().await.unwrap();
    let (raw, opts, text, last, delta, events, answers) = read_pg(&mut c).await;
    assert_next(raw, opts, text, last, delta, events, answers);
    let mut tx = c.begin().await.unwrap();
    fault(&mut *tx).await;
    polls::on_message(&mut tx, &parent, true, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_poll_option_events")
            .fetch_one(&mut c)
            .await
            .unwrap(),
        0
    );
    let mut tx = c.begin().await.unwrap();
    apply_option(
        &mut *tx,
        &option(52, "rollback", Some("Rollback")),
        Some(52),
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    let (raw, opts, text, last, delta, events, answers) = read_pg(&mut c).await;
    assert_next(raw, opts, text, last, delta, events, answers);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM telegram_poll_inbox WHERE rejected_at IS NOT NULL"
        )
        .fetch_one(&mut c)
        .await
        .unwrap(),
        2
    );
    sqlx::query("DELETE FROM telegram_messages WHERE chat_id=-10 AND message_id=7")
        .execute(&mut c)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_poll_answers")
            .fetch_one(&mut c)
            .await
            .unwrap(),
        0
    );
    drop(c);
    exercise_maintenance_pg(&url).await;
}
