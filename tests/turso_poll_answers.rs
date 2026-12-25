#![cfg(feature = "turso-ops")]
use serde_json::{Value, json};
use teloxide::types::{Message, Update};
use tg_ai_bot_teloxide::db::polls::{
    answer_store::{PollAnswerStore, apply_live_answer, embedded as answers, replay_answer_prefix},
    inbox_store::embedded,
};

fn parent() -> Message {
    serde_json::from_value(json!({"message_id":7,"date":1700000000,
        "chat":{"id":-10,"type":"supergroup"},
        "from":{"id":12,"is_bot":true,"first_name":"Synthetic"},
        "poll":{"id":"fixture-poll","is_closed":false,"is_anonymous":false,
          "allows_multiple_answers":true,"type":"regular","allows_revoting":true,
          "total_voter_count":3,"question":"Synthetic","options":[
              {"persistent_id":"p0","text":"Zero","voter_count":3}]}
    }))
    .unwrap()
}
fn update(seq: u32, choices: &[u8]) -> Update {
    serde_json::from_value(json!({"update_id":seq,"poll_answer":{"poll_id":"fixture-poll",
        "user":{"id":123,"is_bot":false,"first_name":"Synthetic"},
        "option_ids":choices,"option_persistent_ids":choices.iter().map(|n|format!("p{n}")).collect::<Vec<_>>()
    }})).unwrap()
}
fn keys() -> [String; 2] {
    ["poll:fixture-poll".into(), "option:-10:7".into()]
}
async fn pre_parent(store: &mut impl PollAnswerStore) {
    assert_eq!(
        apply_live_answer(store, &update(10, &[0]), 12, |_| true)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        apply_live_answer(store, &update(10, &[1]), 12, |_| true)
            .await
            .unwrap(),
        0
    );
    let rows = store.pending(&keys()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event["poll_answer"]["option_ids"], json!([0]));
}
async fn answer_lifecycle(store: &mut impl PollAnswerStore, msg: &Message) {
    assert_eq!(
        replay_answer_prefix(store, msg, |_| false).await.unwrap(),
        0
    );
    assert_eq!(store.pending(&keys()).await.unwrap().len(), 1);
    assert_eq!(
        replay_answer_prefix(store, msg, |id| id == -10)
            .await
            .unwrap(),
        1
    );
    assert!(store.pending(&keys()).await.unwrap().is_empty());
    assert_eq!(
        apply_live_answer(store, &update(10, &[1]), 12, |id| id == CHAT)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        apply_live_answer(store, &update(11, &[1]), 99, |_| true)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        apply_live_answer(store, &update(11, &[1]), 12, |_| false)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        apply_live_answer(store, &update(11, &[1]), 12, |id| id == -10)
            .await
            .unwrap(),
        1
    );
}
async fn retract(store: &mut impl PollAnswerStore) {
    assert_eq!(
        apply_live_answer(store, &update(25, &[]), 12, |id| id == -10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        apply_live_answer(store, &update(24, &[0]), 12, |id| id == -10)
            .await
            .unwrap(),
        0
    );
    assert!(store.pending(&keys()).await.unwrap().is_empty());
    // Known anonymous parent: no answer eligibility, no staging for unknown poll.
    let mut other = serde_json::to_value(update(26, &[0])).unwrap();
    other["poll_answer"]["poll_id"] = json!("anonymous");
    assert_eq!(
        apply_live_answer(store, &serde_json::from_value(other).unwrap(), 12, |_| true)
            .await
            .unwrap(),
        0
    );
    assert!(
        store
            .pending(&["poll:anonymous".into(), "other".into()])
            .await
            .unwrap()
            .is_empty()
    );
}
async fn mixed_prefix(store: &mut impl PollAnswerStore, msg: &Message) {
    store
        .stage(
            &keys()[0],
            31,
            Some(BOT),
            json!({"update_id":31,"poll":serde_json::to_value(msg.poll().unwrap()).unwrap()}),
        )
        .await
        .unwrap();
    store
        .stage(
            &keys()[0],
            32,
            Some(BOT),
            serde_json::to_value(update(32, &[0])).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        replay_answer_prefix(store, msg, |id| id == CHAT)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .pending(&keys())
            .await
            .unwrap()
            .iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>(),
        vec![31, 32]
    );
}
const CHAT: i64 = -10;
const BOT: i64 = 12;
const MID: i64 = 7;
fn raw_anonymous() -> Value {
    let mut raw = serde_json::to_value(parent()).unwrap();
    raw["poll"]["id"] = json!("anonymous");
    raw["poll"]["is_anonymous"] = json!(true);
    raw
}
const ARCHIVE:&str="CREATE TABLE telegram_messages(id INTEGER PRIMARY KEY,chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,user_id INTEGER,
    raw_json TEXT NOT NULL,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL DEFAULT 0,
    poll_update_id INTEGER,poll_delta_at TEXT,UNIQUE(chat_id,message_id))";
async fn open(path: &std::path::Path) -> turso::Database {
    turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap()
}
#[tokio::test]
async fn embedded_answer_replay_scope_retraction_reopen_rollback_and_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("poll-answer.db");
    let msg = parent();
    {
        let db = open(&path).await;
        let mut c = db.connect().unwrap();
        c.execute(ARCHIVE, ()).await.unwrap();
        embedded::init(&c).await.unwrap();
        answers::init(&c).await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(
            &tx,
            chrono::DateTime::from_timestamp(1700000100, 0).unwrap(),
        )
        .unwrap();
        pre_parent(&mut store).await;
        tx.commit().await.unwrap();
    }
    {
        let db = open(&path).await;
        let mut c = db.connect().unwrap();
        answers::init(&c).await.unwrap();
        c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json,poll_update_id) VALUES(?1,?2,?3,?4,20)",
            turso::params![CHAT,MID,BOT,serde_json::to_string(&msg).unwrap()]).await.unwrap();
        // Another eligible parent outside the authorized managed chat.
        c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-20,7,12,?1)",
            turso::params![serde_json::to_string(&msg).unwrap()]).await.unwrap();
        c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-10,8,12,?1)",
            turso::params![serde_json::to_string(&raw_anonymous()).unwrap()]).await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(
            &tx,
            chrono::DateTime::from_timestamp(1700000200, 0).unwrap(),
        )
        .unwrap();
        answer_lifecycle(&mut store, &msg).await;
        let mut rows = tx
            .query(
                "SELECT poll_delta_at FROM telegram_messages WHERE chat_id=-10 AND message_id=7",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<Option<String>>(0)
                .unwrap(),
            None
        );
        drop(rows);
        retract(&mut store).await;
        tx.commit().await.unwrap();
        let tx = c
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await
            .unwrap();
        let mut store = embedded::Transaction::new(
            &tx,
            chrono::DateTime::from_timestamp(1700000300, 0).unwrap(),
        )
        .unwrap();
        assert_eq!(
            apply_live_answer(&mut store, &update(30, &[0]), 12, |id| id == CHAT)
                .await
                .unwrap(),
            1
        );
        mixed_prefix(&mut store, &msg).await;
        tx.rollback().await.unwrap();
    }
    {
        let db = open(&path).await;
        let c = db.connect().unwrap();
        answers::init(&c).await.unwrap();
        let mut rows = c
            .query(
                "SELECT chat_id,update_id,option_ids,persistent_ids FROM telegram_poll_answers",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()),
            (CHAT, 25)
        );
        assert_eq!(
            serde_json::from_str::<Value>(&row.get::<String>(2).unwrap()).unwrap(),
            json!([])
        );
        assert_eq!(
            serde_json::from_str::<Value>(&row.get::<String>(3).unwrap()).unwrap(),
            json!([])
        );
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        let mut rows=c.query("SELECT raw_json,poll_delta_at FROM telegram_messages WHERE chat_id=-10 AND message_id=7",()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&row.get::<String>(0).unwrap()).unwrap()["poll"]["total_voter_count"],
            json!(3)
        );
        assert_eq!(row.get::<String>(1).unwrap(), "2023-11-14 22:16:40+00:00");
        drop(rows);
        c.execute(
            "DELETE FROM telegram_messages WHERE chat_id=-10 AND message_id=7",
            (),
        )
        .await
        .unwrap();
        let mut rows = c
            .query("SELECT count(*) FROM telegram_poll_answers", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
    }
}
#[tokio::test]
#[ignore = "run only against disposable PostgreSQL"]
async fn postgres_same_answer_contract() {
    use sqlx::Connection;
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
    for ddl in [
        "CREATE TEMP TABLE telegram_messages(id bigserial primary key,chat_id bigint not null,message_id integer not null,user_id bigint,
         raw_json jsonb not null,deleted_by_bot_at timestamptz,spam_marked_at timestamptz,is_forwarded bool not null default false,
         poll_update_id bigint,poll_delta_at timestamptz,UNIQUE(chat_id,message_id))",
        "CREATE TEMP TABLE telegram_poll_inbox(target text not null,seq bigint not null,bot_id bigint,event jsonb not null,
        expires_at timestamptz not null default now()+interval '24 hours',rejected_at timestamptz,PRIMARY KEY(target,seq))",
        "CREATE TEMP TABLE telegram_poll_answers(chat_id bigint not null,message_id integer not null,actor_kind text not null,
        actor_id bigint not null,update_id bigint not null,option_ids jsonb not null,persistent_ids jsonb not null,
        PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE)"
    ]{sqlx::query(ddl).execute(&mut c).await.unwrap();}
    let mut tx = c.begin().await.unwrap();
    pre_parent(&mut *tx).await;
    tx.commit().await.unwrap();
    let msg = parent();
    for (chat, mid, raw, last) in [
        (CHAT, 7, serde_json::to_value(&msg).unwrap(), Some(20_i64)),
        (-20, 7, serde_json::to_value(&msg).unwrap(), None),
        (CHAT, 8, raw_anonymous(), None),
    ] {
        sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json,poll_update_id) VALUES($1,$2,$3,$4,$5)")
            .bind(chat).bind(mid).bind(BOT).bind(raw).bind(last).execute(&mut c).await.unwrap();
    }
    let mut tx = c.begin().await.unwrap();
    answer_lifecycle(&mut *tx, &msg).await;
    assert_eq!(
        sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
            "SELECT poll_delta_at FROM telegram_messages WHERE chat_id=-10 AND message_id=7"
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap(),
        None
    );
    retract(&mut *tx).await;
    tx.commit().await.unwrap();
    let mut tx = c.begin().await.unwrap();
    assert_eq!(
        apply_live_answer(&mut *tx, &update(30, &[0]), 12, |id| id == CHAT)
            .await
            .unwrap(),
        1
    );
    mixed_prefix(&mut *tx, &msg).await;
    tx.rollback().await.unwrap();
    let rows: Vec<(i64, i64, Value, Value)> = sqlx::query_as(
        "SELECT chat_id,update_id,option_ids,persistent_ids FROM telegram_poll_answers",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(rows, vec![(CHAT, 25, json!([]), json!([]))]);
    let (raw, delta): (Value, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT raw_json,poll_delta_at FROM telegram_messages WHERE chat_id=-10 AND message_id=7",
    )
    .fetch_one(&mut c)
    .await
    .unwrap();
    assert_eq!(raw["poll"]["total_voter_count"], json!(3));
    assert!(delta.is_some());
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
}
