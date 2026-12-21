use chrono::{TimeZone, Utc};
use sqlx::PgPool;
use tg_ai_bot_teloxide::features::stats::{
    repo::{
        rolling_ranking_window, top_message_users, top_message_users_in_window, top_word_users,
        user_top_words,
    },
    types::{RankingLookback, ReportWindow},
};

#[tokio::test]
#[ignore = "requires disposable loopback PostgreSQL; run scripts/check-stats-rankings.sh"]
async fn pg_words_and_rolling_rankings_follow_archive_boundaries() -> anyhow::Result<()> {
    let source = std::env::var("ANATASE_TEST_STATS_PG_URL")?;
    let parsed = url::Url::parse(&source)?;
    assert_eq!(parsed.scheme(), "postgres");
    assert_eq!(parsed.host_str(), Some("127.0.0.1"));
    assert_eq!(parsed.path(), "/anatase_stats_probe");
    assert!(parsed.port().is_some() && parsed.query().is_none());
    let pool = PgPool::connect(&source).await?;
    sqlx::raw_sql(r#"
        create table telegram_user_profiles (
           telegram_user_id bigint primary key, username text, first_name text, last_name text, is_bot boolean);
        create table telegram_chat_member_snapshots (
           chat_id bigint, telegram_user_id bigint, status text, is_admin bool, is_present bool);
        create table telegram_message_reaction_counts (
           chat_id bigint, message_id int, total_count int);
        create table telegram_messages (
           chat_id bigint not null, message_id int not null, user_id bigint, source_channel_id bigint,
           text text, created_at timestamptz not null default now(), raw_json jsonb,
           reply_to_message_id int, has_links bool default false, has_photo bool default false,
           has_video bool default false, has_document bool default false, has_audio bool default false,
           has_voice bool default false, has_sticker bool default false, has_animation bool default false,
           primary key(chat_id, message_id));
        insert into telegram_user_profiles values (77,null,'fixture',null,true);
        insert into telegram_messages(chat_id,message_id,user_id,text) values
          (42,1,1,'ЖИВАЯ вода, живая ВОДА!'),
          (42,2,1,'живая https://youtube.com/watch?v=fixture вода'),
          (42,3,2,'Живая—вода'),
          (42,4,2,'неживая водами'),
          (42,5,1,'https://example.test/живая/вода www.example.test/watch'),
          (42,6,1,'/watch@fixture_bot а а а'),
          (42,7,1,'watch'),
          (42,8,77,'живая вода'),
          (43,1,2,'живая вода'),
          (42,9,1,'Живая вода2'),
          (42,10,1,'ΟΣ İSTANBUL notwww.example');
        insert into telegram_messages(chat_id,message_id,user_id,text,created_at) values
          (88,1,2,'before','2026-03-09T23:59:59Z'),
          (88,2,3,'at start','2026-03-10T00:00:00Z'),
          (88,3,3,'inside','2026-03-16T23:59:59Z'),
          (88,4,2,'at end','2026-03-17T00:00:00Z'),
          (88,5,2,'after','2026-03-18T00:00:00Z'),
          (89,1,2,'other chat','2026-03-11T00:00:00Z');
    "#).execute(&pool).await?;

    let phrase = top_word_users(&pool, 42, "живая вода", 20).await?;
    let compact = |rows: Vec<_>| {
        rows.into_iter()
            .map(
                |r: tg_ai_bot_teloxide::features::stats::repo::TopWordUserRow| {
                    (r.user_id, r.occurrences, r.messages)
                },
            )
            .collect::<Vec<_>>()
    };
    assert_eq!(compact(phrase), [(1, 2, 1), (2, 1, 1)]);
    assert_eq!(
        compact(top_word_users(&pool, 42, "а а", 20).await?),
        [(1, 2, 1)]
    );
    assert_eq!(
        compact(top_word_users(&pool, 42, "watch", 20).await?),
        [(1, 1, 1)]
    );
    for original in ["ΟΣ", "İSTANBUL", "notwww"] {
        assert_eq!(
            compact(top_word_users(&pool, 42, original, 20).await?),
            [(1, 1, 1)]
        );
    }
    let personal = user_top_words(&pool, 42, 1, &[], 20).await?;
    assert_eq!(
        personal.iter().find(|r| r.0 == "watch").map(|r| r.1),
        Some(1)
    );
    assert!(
        !personal
            .iter()
            .any(|r| ["youtube", "fixture", "example", "https"].contains(&r.0.as_str()))
    );

    let start = Utc.with_ymd_and_hms(2026, 3, 10, 0, 0, 0).unwrap();
    let end = Utc.with_ymd_and_hms(2026, 3, 17, 0, 0, 0).unwrap();
    let ranked =
        top_message_users_in_window(&pool, 88, 20, ReportWindow::new(start, end, 0)).await?;
    assert_eq!(
        ranked
            .iter()
            .map(|r| (r.user_id, r.messages))
            .collect::<Vec<_>>(),
        [(3, 2)]
    );
    let all = top_message_users(&pool, 88, 20).await?;
    assert_eq!(
        all.iter()
            .map(|r| (r.user_id, r.messages))
            .collect::<Vec<_>>(),
        [(2, 3), (3, 2)]
    );
    for days in [1_u16, 2, 7, 21, 30, 60, u16::MAX] {
        let w = rolling_ranking_window(&pool, RankingLookback::from_days(days).unwrap()).await?;
        assert_eq!((w.end_at - w.start_at).num_hours(), i64::from(days) * 24);
    }
    Ok(())
}
