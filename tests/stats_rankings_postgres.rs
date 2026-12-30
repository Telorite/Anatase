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
           chat_id bigint not null, message_id int not null, total_count bigint not null default 0,
           reactions jsonb not null default '[]', raw_json jsonb not null default '{}',
           event_at timestamptz not null default now(), updated_at timestamptz not null default now(),
           primary key(chat_id,message_id));
        create table telegram_message_reactions (
           id bigserial primary key, chat_id bigint not null, message_id int not null,
           user_id bigint, actor_chat_id bigint, old_reactions jsonb not null default '[]',
           new_reactions jsonb not null default '[]', raw_json jsonb not null default '{}',
           event_at timestamptz not null default now());
        create unique index telegram_message_reactions_unique_event_idx on telegram_message_reactions
           (chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions);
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
          (42,10,1,'ΟΣ İSTANBUL notwww.embedded');
        insert into telegram_messages(chat_id,message_id,user_id,text,created_at) values
          (88,1,2,'before','2026-03-09T23:59:59Z'),
          (88,2,3,'at start','2026-03-10T00:00:00Z'),
          (88,3,3,'inside','2026-03-16T23:59:59Z'),
          (88,4,2,'at end','2026-03-17T00:00:00Z'),
          (88,5,2,'after','2026-03-18T00:00:00Z'),
          (89,1,2,'other chat','2026-03-11T00:00:00Z');
    "#).execute(&pool).await?;

    sqlx::raw_sql(include_str!(
        "../migrations/20261227120000_unified_reaction_state.sql"
    ))
    .execute(&pool)
    .await?;
    // One observer's latest non-aggregate list contributes current state,
    // removal replaces the previous list and no second source is needed.
    sqlx::raw_sql(
        r#"
        insert into telegram_message_reactions(chat_id,message_id,user_id,new_reactions,event_at)
        values (42,1,100,'[{"type":"emoji","emoji":"👍"}]','2026-03-10T00:00:00Z'),
               (42,1,101,'[{"type":"emoji","emoji":"🔥"}]','2026-03-10T00:00:00Z'),
               (42,1,100,'[]','2026-03-10T00:00:01Z'),
               (43,1,100,'[{"type":"emoji","emoji":"👍"}]','2026-03-10T00:00:00Z');
        insert into telegram_message_reaction_counts(chat_id,message_id,total_count,reactions)
        values (42,2,9,'[]');
    "#,
    )
    .execute(&pool)
    .await?;
    let top =
        tg_ai_bot_teloxide::features::stats::repo::top_reacted_messages(&pool, 42, 20).await?;
    assert_eq!(
        top.iter()
            .map(|r| (r.message_id, r.total_count))
            .collect::<Vec<_>>(),
        [(2, 9), (1, 1)]
    );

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

    use tg_ai_bot_teloxide::features::stats::repo::resolve_user_id;
    for malformed in ["@", "@@@", "  @  ", ""] {
        assert_eq!(
            resolve_user_id(&pool, 42, Some(malformed), Some(2)).await?,
            None
        );
    }
    assert_eq!(resolve_user_id(&pool, 42, None, Some(2)).await?, Some(2));
    assert_eq!(
        resolve_user_id(&pool, 42, Some("33"), Some(2)).await?,
        Some(33)
    );
    assert_eq!(resolve_user_id(&pool, 42, None, None).await?, None);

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
    check_independent_word_classes(&pool).await?;
    check_word_search_commands_do_not_count_themselves(&pool).await?;
    Ok(())
}

#[test]
fn shared_stats_headings_escape_markup_and_report_matching_units() {
    use tg_ai_bot_teloxide::features::stats::{
        render_html, render_rich,
        strings::StatsStrings,
        types::{TopWordReportData, TopWordUser, UserPresentation},
    };
    let data = TopWordReportData {
        word: "<script>&«ёж»".into(),
        users: vec![TopWordUser {
            user: UserPresentation {
                user_id: 1,
                display_name: "a<b>&c".into(),
                is_bot: false,
                status: None,
                is_admin: false,
                is_present: None,
            },
            username: None,
            occurrences: 13,
            messages: 5,
        }],
    };
    let heading = "«&lt;script&gt;&amp;«ёж»»";
    for (strings, multiple, single) in [
        (
            StatsStrings::russian(),
            "13 раз в 5 сообщениях",
            "5 сообщений",
        ),
        (
            StatsStrings::english(),
            "13 times in 5 messages",
            "5 messages",
        ),
    ] {
        for render in [render_html::top_word, render_rich::top_word] {
            let fragment = render(&data, &strings);
            assert!(fragment.contains(heading), "{fragment}");
            assert!(fragment.contains("a&lt;b&gt;&amp;c"), "{fragment}");
            assert!(!fragment.contains("<script>"), "{fragment}");
            assert!(!fragment.contains("<table"), "{fragment}");
            assert!(fragment.contains(&format!(" · {multiple}")), "{fragment}");

            let mut once_per_message = data.clone();
            once_per_message.users[0].occurrences = 5;
            let fragment = render(&once_per_message, &strings);
            assert!(fragment.contains(&format!(" · {single}")), "{fragment}");
            assert!(!fragment.contains(" раз в ") && !fragment.contains(" times in "));
        }
    }
}

async fn check_independent_word_classes(pool: &PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        r#"
      insert into telegram_user_profiles values (901,null,'FixtureBot',null,true);
      insert into telegram_messages(chat_id,message_id,user_id,text,source_channel_id) values
        (4242,1,1,E'\t/COMMAND@OtherBot\tЁж — ёж\nЕж; ЁЖ',null),
        (4242,2,1,'ЁЖ––ёж… ЁЖ',null),
        (4242,3,1,'Ёжика Ёж 12ёж ёж2 _ёж_',null),
        (4242,4,2,'Ёж www.example.test/ёж ёж',null),
        (4242,5,2,'Ёж <tg://resolve?domain=ёж> ёж',null),
        (4242,6,2,'Ёж <HTTPS://Example.test/ёж> ёж',null),
        (4242,7,2,'Ёж ☃ ёж',null),
        (4242,8,2,'Ёж лишний ёж',null),
        (4242,9,null,'Ёж ёж',null),
        (4242,10,3,'Ёж ёж',-1234),
        (4242,11,777000,'Ёж ёж',null),
        (4242,12,901,'Ёж ёж',null),
        (4242,13,2,null,null),
        (4242,14,2,'example.test/watch',null),
        (4243,1,1,'Ёж ёж',null);
    "#,
    )
    .execute(pool)
    .await?;
    use tg_ai_bot_teloxide::features::stats::repo::TopWordUserRow;
    let compact = |rows: Vec<TopWordUserRow>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        compact(top_word_users(pool, 4242, "ёж ёж", 20).await?),
        [(1, 3, 2), (2, 1, 1)]
    );
    assert_eq!(
        compact(top_word_users(pool, 4242, "ёж ёж", 1).await?),
        [(1, 3, 2)]
    );
    assert!(top_word_users(pool, 4242, "command", 20).await?.is_empty());
    assert!(top_word_users(pool, 4242, "otherbot", 20).await?.is_empty());
    assert!(top_word_users(pool, 4242, "www", 20).await?.is_empty());
    assert!(top_word_users(pool, 4242, "resolve", 20).await?.is_empty());
    assert_eq!(
        compact(top_word_users(pool, 4242, "watch", 20).await?),
        [(2, 1, 1)],
        "schemaless hosts are still not classified as URLs by the documented lexical rule"
    );
    let own = user_top_words(pool, 4242, 2, &["лишний".into()], 50).await?;
    assert!(
        !own.iter()
            .any(|(token, _)| ["лишний", "resolve", "https", "www"].contains(&token.as_str()))
    );
    // Distinct scope, full/partial tokens, exact ё vs е and overlapping matches.
    assert_eq!(
        compact(top_word_users(pool, 4243, "ёж ёж", 20).await?),
        [(1, 1, 1)]
    );
    assert_eq!(
        compact(top_word_users(pool, 4242, "еж", 20).await?),
        [(1, 1, 1)]
    );
    // Round-trip the actual public command parser through the repository:
    // neither source case nor punctuation normalization may create an
    // impossible needle relative to the same PostgreSQL collation.
    sqlx::raw_sql(
        r#"
      insert into telegram_messages(chat_id,message_id,user_id,text) values
        (4299,1,1,'ΟΣ İ é ЁЖ'),
        (4299,2,2,'newww.fixture/look'),
        (4299,3,2,'www.fixture/look'),
        (4299,4,2,'namehttp://inside.invalid/seed'),
        (4299,5,2,'http://external.invalid/seed'),
        (4300,1,1,'Бобёр, где твой дом?!'),
        (4300,2,1,'бобёр — где твой дом'),
        (4300,3,2,'БОБЁР где твой дом'),
        (4300,4,3,'бобёр где твой домбот'),
        (4300,5,3,'бобёр твой где дом'),
        (4300,6,3,'бобёр https://example.invalid где твой дом'),
        (4301,1,3,'бобёр, где твой дом');
    "#,
    )
    .execute(pool)
    .await?;
    for (typed, expected_user) in [
        ("ΟΣ", 1),
        ("İ", 1),
        ("é", 1),
        ("ЁЖ", 1),
        ("newww", 2),
        ("namehttp", 2),
    ] {
        let args = anatase_commands::parse_top_word_args(typed).expect("valid command token");
        assert_eq!(
            compact(top_word_users(pool, 4299, &args.word, 20).await?),
            [(expected_user, 1, 1)],
            "{typed:?}"
        );
    }
    assert!(top_word_users(pool, 4299, "ne", 20).await?.is_empty());
    for typed in [
        "бобёр, где твой дом",
        "«бобёр — где твой дом?»",
        "бобёр где твой дом",
    ] {
        let phrase = anatase_commands::parse_top_word_args(typed).expect("valid phrase");
        assert_eq!(
            compact(top_word_users(pool, 4300, &phrase.word, 20).await?),
            [(1, 2, 2), (2, 1, 1)],
            "{typed:?}"
        );
    }
    Ok(())
}

async fn check_word_search_commands_do_not_count_themselves(pool: &PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        r#"
        insert into telegram_messages(chat_id,message_id,user_id,text) values
          (4310,1,1,'/topword «лунный кратер»'),
          (4310,2,1,E'\t/TOPWORD@FixtureBot\nлунный, кратер'),
          (4310,3,1,'Лунный кратер!'),
          (4310,4,2,'/topwording лунный кратер'),
          (4310,5,2,'сравним /topword лунный кратер'),
          (4310,6,2,'/other лунный кратер'),
          (4311,1,1,'/topword@FixtureBot лунный кратер');
        "#,
    )
    .execute(pool)
    .await?;

    assert!(
        top_word_users(pool, 4311, "лунный кратер", 20)
            .await?
            .is_empty()
    );
    let rows = top_word_users(pool, 4310, "лунный кратер", 20).await?;
    assert_eq!(
        rows.into_iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>(),
        [(2, 3, 3), (1, 1, 1)]
    );
    let words = user_top_words(pool, 4310, 1, &[], 20).await?;
    assert!(words.iter().any(|(word, n)| word == "лунный" && *n == 1));
    assert!(user_top_words(pool, 4311, 1, &[], 20).await?.is_empty());
    let archived: i64 =
        sqlx::query_scalar("select count(*) from telegram_messages where chat_id = $1")
            .bind(4311_i64)
            .fetch_one(pool)
            .await?;
    assert_eq!(
        archived, 1,
        "word reports must not delete commands from the archive"
    );
    Ok(())
}
