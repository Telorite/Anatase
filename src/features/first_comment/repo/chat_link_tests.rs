//! Actual backend query differential, entirely synthetic, no caller/provider
//! execution or new native authority. The native source is exact imported
//! data copied through the existing pinned dense fixture checker.
use super::*;
use crate::features::stats::turso::dense_fixture::{
    copy_dense_fixture, verify_dense_fixture_unchanged,
};
use anyhow::{Context, Result, ensure};
use turso::transaction::TransactionBehavior;

const CHAT: i64 = -1004242;
const OTHER: i64 = -1004243;
const UNLINKABLE: i64 = -42;
const AT: &str = "2026-01-02 00:00:00+00:00";

fn target(message_id: i32, name: &str, username: Option<&str>, internal: i64) -> ChatLinkTarget {
    ChatLinkTarget {
        message_id,
        author_name: name.into(),
        author_username: username.map(str::to_owned),
        message_url: format!("https://t.me/c/{internal}/{message_id}"),
    }
}

fn cases() -> Vec<(i64, Vec<i32>, Vec<ChatLinkTarget>)> {
    vec![
        (CHAT, vec![], vec![]),
        (
            CHAT,
            vec![
                i32::MAX,
                101,
                102,
                500,
                500,
                501,
                502,
                503,
                504,
                505,
                104,
                777,
                999,
                i32::MIN,
            ],
            vec![
                target(i32::MIN, "Demo", Some("fixturehuman"), 4242),
                target(101, "Участник", None, 4242),
                target(102, "Human", Some("fixtureuser"), 4242),
                target(500, "Demo", Some("fixturehuman"), 4242),
                target(502, "clean_fixture", Some("clean_fixture"), 4242),
                target(503, "Участник", None, 4242),
                // PostgreSQL trim() removes U+0020, not other whitespace.
                target(504, "\t", Some("tab_fixture"), 4242),
                target(505, "Bot", Some("bot_fixture"), 4242),
                target(i32::MAX, "Участник", None, 4242),
            ],
        ),
        (CHAT, vec![501, 104, 777, 999], vec![]),
        (
            OTHER,
            vec![500, 777, 101],
            vec![
                target(500, "\t", Some("tab_fixture"), 4243),
                target(777, "Human", Some("fixtureuser"), 4243),
            ],
        ),
        (UNLINKABLE, vec![1], vec![]),
    ]
}

fn sorted(mut rows: Vec<ChatLinkTarget>) -> Vec<ChatLinkTarget> {
    rows.sort_by_key(|row| row.message_id);
    rows
}

async fn native_cases() -> Result<Vec<Vec<ChatLinkTarget>>> {
    let (temp, source) = copy_dense_fixture()?;
    let path = temp.path().join("target.db");
    let path = path.to_str().context("synthetic fixture path")?;
    {
        let db = turso::Builder::new_local(path)
            .read_only(true)
            .build()
            .await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        assert_eq!(
            sorted(load_native_chat_link_targets_on(&tx, CHAT, &[101, 500, 500, 777]).await?),
            vec![
                target(101, "Участник", None, 4242),
                target(500, "Demo", Some("fixturehuman"), 4242)
            ]
        );
        assert!(
            load_native_chat_link_targets_on(&tx, CHAT, &[])
                .await?
                .is_empty()
        );
        tx.commit().await?;
    }
    // Deliberate mutations on the disposable copy only. These are storage
    // fixtures, not a production writer or imported-source qualification.
    {
        let db = turso::Builder::new_local(path).build().await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        for (uid, name, username) in [
            (7001_i64, "  Demo  ", " fixturehuman "),
            (7101, "   ", "  clean_fixture  "),
            (7102, "  ", "   "),
            (7103, "\t", "  tab_fixture  "),
        ] {
            assert_eq!(tx.execute("UPDATE telegram_user_profiles SET first_name=?1,username=?2 WHERE telegram_user_id=?3", (name,username,uid)).await?,1);
        }
        assert_eq!(tx.execute("UPDATE telegram_messages SET deleted_by_bot_at=?1 WHERE chat_id=?2 AND message_id=501", (AT,CHAT)).await?,1);
        assert_eq!(tx.execute("UPDATE telegram_messages SET spam_marked_at=?1 WHERE chat_id=?2 AND message_id=104", (AT,CHAT)).await?,1);
        for (chat, mid, uid) in [
            (CHAT, i32::MIN, Some(7001_i64)),
            (CHAT, i32::MAX, None),
            (OTHER, 500, Some(7103)),
            (OTHER, 777, Some(7002)),
            (UNLINKABLE, 1, Some(7002)),
        ] {
            assert_eq!(tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) VALUES(?1,?2,?3,0,'{}',0,0,0,0,0,0,0,0,0,?4,?4,0)", (chat,i64::from(mid),uid,AT)).await?,1);
        }
        tx.commit().await?;
    }
    let db = turso::Builder::new_local(path)
        .read_only(true)
        .build()
        .await?;
    let mut conn = db.connect()?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let mut result = Vec::new();
    for (chat, ids, expected) in cases() {
        let actual = sorted(load_native_chat_link_targets_on(&tx, chat, &ids).await?);
        assert_eq!(actual, expected);
        result.push(actual);
    }
    tx.commit().await?;
    drop(conn);
    drop(db);
    verify_dense_fixture_unchanged(&source)?;
    Ok(result)
}

#[tokio::test]
#[ignore = "requires exact generated dense native79 post-floor pair"]
async fn dense_native79_chat_link_targets() -> Result<()> {
    native_cases().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires exact generated dense native79 pair and disposable loopback PG synthetic_comment_links"]
async fn native79_chat_link_targets_postgres_differential() -> Result<()> {
    let options: sqlx::postgres::PgConnectOptions =
        std::env::var("ANATASE_TEST_COMMENT_LINK_PG_URL")?.parse()?;
    ensure!(
        options.get_host() == "127.0.0.1"
            && options.get_database() == Some("synthetic_comment_links"),
        "dedicated synthetic loopback PostgreSQL only"
    );
    // One session: temporary exact query-column projection shadows any
    // permanent relations, and the actual PG caller uses this same pool.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let db: String = sqlx::query_scalar("select current_database()")
        .fetch_one(&pool)
        .await?;
    ensure!(
        db == "synthetic_comment_links",
        "unexpected synthetic PostgreSQL database"
    );
    sqlx::raw_sql("CREATE TEMP TABLE telegram_messages(chat_id bigint NOT NULL,message_id integer NOT NULL,user_id bigint,deleted_by_bot_at timestamptz,spam_marked_at timestamptz,UNIQUE(chat_id,message_id));
        CREATE TEMP TABLE telegram_user_profiles(telegram_user_id bigint PRIMARY KEY,first_name text,username text);")
        .execute(&pool).await?;
    for (uid, name, username) in [
        (7001_i64, "  Demo  ", " fixturehuman "),
        (7002, "Human", "fixtureuser"),
        (7101, "   ", "  clean_fixture  "),
        (7102, "  ", "   "),
        (7103, "\t", "  tab_fixture  "),
        (7104, "Bot", "bot_fixture"),
    ] {
        sqlx::query("INSERT INTO telegram_user_profiles VALUES($1,$2,$3)")
            .bind(uid)
            .bind(name)
            .bind(username)
            .execute(&pool)
            .await?;
    }
    for (chat, mid, uid, deleted, spam) in [
        (CHAT, 101, Some(7199_i64), false, false),
        (CHAT, 102, Some(7002), false, false),
        (CHAT, 500, Some(7001), false, false),
        (CHAT, 501, Some(7001), true, false),
        (CHAT, 502, Some(7101), false, false),
        (CHAT, 503, Some(7102), false, false),
        (CHAT, 504, Some(7103), false, false),
        (CHAT, 505, Some(7104), false, false),
        (CHAT, 104, Some(7002), false, true),
        (CHAT, i32::MIN, Some(7001), false, false),
        (CHAT, i32::MAX, None, false, false),
        (OTHER, 500, Some(7103), false, false),
        (OTHER, 777, Some(7002), false, false),
        (UNLINKABLE, 1, Some(7002), false, false),
    ] {
        sqlx::query("INSERT INTO telegram_messages VALUES($1,$2,$3,case when $4 then timestamptz '2026-01-02 00:00:00+00:00' end,case when $5 then timestamptz '2026-01-02 00:00:00+00:00' end)")
            .bind(chat).bind(mid).bind(uid).bind(deleted).bind(spam).execute(&pool).await?;
    }
    let native = native_cases().await?;
    for ((chat, ids, expected), actual_native) in cases().into_iter().zip(native) {
        let pg = sorted(load_chat_link_targets(&pool, chat, &ids).await?);
        assert_eq!(pg, expected);
        assert_eq!(pg, actual_native);
    }
    pool.close().await;
    Ok(())
}
