#[path = "support/topword_history_fixture.rs"]
mod topword_history_fixture;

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
           chat_id bigint, telegram_user_id bigint, status text, is_admin bool, is_present bool, primary key(chat_id, telegram_user_id));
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
    // Frequent first-token phrase hit, frequent-first miss with absent last
    // token, and a miss where both tokens occur but not consecutively.
    // Repeats and URL-separated spans never affect the historical counts.
    sqlx::raw_sql(
        r#"
        INSERT INTO telegram_messages(chat_id,message_id,user_id,text,created_at)
        SELECT 543210,i,CASE WHEN i % 2=0 THEN 1 ELSE 2 END,
          CASE WHEN i % 2=0 THEN 'обычное сообщение обычное сообщение'
               ELSE 'обычное лишнее сообщение обычное https://example.invalid/path сообщение' END,
          '2020-01-01T00:00:00Z' FROM generate_series(1,1200) i;
        INSERT INTO telegram_messages(chat_id,message_id,user_id,text,created_at)
        VALUES(543210,1201,1,'/topword обычное сообщение','2020-01-01T00:00:00Z');
    "#,
    )
    .execute(&pool)
    .await?;
    let first = top_word_users(&pool, 543210, "обычное сообщение", 20).await?;
    assert_eq!(compact(first.clone()), [(1, 1200, 600)]);
    assert_eq!(
        top_word_users(&pool, 543210, "обычное сообщение", 20).await?,
        first
    );
    assert!(
        top_word_users(&pool, 543210, "обычное несуществующее", 20)
            .await?
            .is_empty()
    );
    assert!(
        top_word_users(&pool, 543210, "сообщение лишнее", 20)
            .await?
            .is_empty()
    );
    check_topword_templates_and_shared_counting(&pool).await?;
    check_full_history_template_boundaries(&pool).await?;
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
        kind: tg_ai_bot_teloxide::features::stats::types::TopWordKind::Phrase,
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
        let word = args.query.phrase().expect("phrase query");
        assert_eq!(
            compact(top_word_users(pool, 4299, word, 20).await?),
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
        let word = phrase.query.phrase().expect("phrase query");
        assert_eq!(
            compact(top_word_users(pool, 4300, word, 20).await?),
            [(1, 2, 2), (2, 1, 1)],
            "{typed:?}"
        );
    }
    Ok(())
}

async fn check_topword_templates_and_shared_counting(pool: &PgPool) -> anyhow::Result<()> {
    use anatase_engine_api::WordQuery;
    use std::time::{Duration, Instant};
    use tg_ai_bot_teloxide::features::stats::{
        repo::{TopWordUserRow, top_word_users_template},
        word_pattern::{InvalidTemplate, TemplateTimedOut, WordPattern},
    };
    let compact = |rows: Vec<TopWordUserRow>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    let compile = |query: WordQuery<'_>| WordPattern::compile(&query).expect("valid template");
    let deadline = Instant::now() + Duration::from_secs(30);
    sqlx::raw_sql(
        r#"
      insert into telegram_messages(chat_id,message_id,user_id,text) values
        (4400,1,1,'Кот, коты и котлета'),
        (4400,2,1,'КОТА'),
        (4400,3,2,'кот кот'),
        (4400,9,901,'кот кот кот кот'),
        (4400,10,777000,'кот кот'),
        (4401,1,1,'а а а'),
        (4402,1,1,'кот https://example.org кот'),
        (4403,1,1,'Ёж ёж 42'),
        (4404,1,1,'/topword@FixtureBot кот'),
        (4404,2,1,'/topword --re кот'),
        (4405,1,2,'кот кот кот'),
        (4407,1,1,'ΟΣ Α'),
        (4407,2,1,'İSTANBUL map');
    "#,
    )
    .execute(pool)
    .await?;
    // Spec acceptance rows, independently computed from the fixtures above.
    // Bot author 901 and the Telegram service account never enter a ranking.
    assert_eq!(
        compact(
            top_word_users_template(
                pool,
                4400,
                &compile(WordQuery::Regex("кот[ыа]?")),
                20,
                deadline,
            )
            .await?
        ),
        [(1, 3, 2), (2, 2, 1)]
    );
    assert_eq!(
        compact(
            top_word_users_template(pool, 4400, &compile(WordQuery::Mask("кот*")), 20, deadline)
                .await?
        ),
        [(1, 4, 2), (2, 2, 1)]
    );
    assert_eq!(
        compact(
            top_word_users_template(pool, 4400, &compile(WordQuery::Mask("*")), 20, deadline)
                .await?
        ),
        [(1, 5, 2), (2, 2, 1)]
    );
    assert_eq!(
        compact(
            top_word_users_template(pool, 4401, &compile(WordQuery::Regex("а а")), 20, deadline)
                .await?
        ),
        [(1, 2, 1)]
    );
    assert!(
        top_word_users_template(
            pool,
            4402,
            &compile(WordQuery::Regex("кот кот")),
            20,
            deadline,
        )
        .await?
        .is_empty(),
        "a phrase must not bridge a discarded URL"
    );
    assert_eq!(
        compact(
            top_word_users_template(pool, 4402, &compile(WordQuery::Mask("*")), 20, deadline)
                .await?
        ),
        [(1, 2, 1)]
    );
    assert_eq!(
        compact(
            top_word_users_template(
                pool,
                4403,
                &compile(WordQuery::Regex("[а-яё]+")),
                20,
                deadline,
            )
            .await?
        ),
        [(1, 2, 1)]
    );
    assert!(
        top_word_users_template(pool, 4404, &compile(WordQuery::Mask("*")), 20, deadline)
            .await?
            .is_empty(),
        "archived /topword commands must not count themselves"
    );
    assert_eq!(
        compact(
            top_word_users_template(
                pool,
                4405,
                &compile(WordQuery::Regex("кот[ыа]?")),
                20,
                deadline,
            )
            .await?
        ),
        [(2, 3, 1)],
        "another chat keeps its own ranking"
    );
    // Mask literals go through PostgreSQL lower() in the service path, so
    // collation-specific cases (Greek sigma, dotted capital I) match the
    // tokens the same lower() produces in SQL.
    for query in [WordQuery::Mask("ΟΣ *"), WordQuery::Mask("İSTANBUL *")] {
        let report = tg_ai_bot_teloxide::features::stats::service::top_word_template_report_data(
            pool, 4407, &query, 20, deadline,
        )
        .await?;
        assert_eq!(report.word, query.display(), "{query:?}");
        assert_eq!(
            report
                .users
                .iter()
                .map(|u| (u.user.user_id, u.occurrences, u.messages))
                .collect::<Vec<_>>(),
            [(1, 1, 1)],
            "{query:?}"
        );
    }
    // An expired deadline aborts the scan instead of publishing a ranking.
    let expired = top_word_users_template(
        pool,
        4400,
        &compile(WordQuery::Mask("*")),
        20,
        Instant::now() - Duration::from_secs(1),
    )
    .await;
    assert!(
        expired
            .unwrap_err()
            .downcast_ref::<TemplateTimedOut>()
            .is_some()
    );
    assert!(matches!(
        WordPattern::compile(&WordQuery::Regex("кот(")),
        Err(InvalidTemplate)
    ));
    // A template accepting the empty word is rejected.
    assert!(matches!(
        WordPattern::compile(&WordQuery::Regex("(кот)*")),
        Err(InvalidTemplate)
    ));
    // Tie at the twentieth place: equal occurrences order by author id and
    // the twenty-first author is cut off.
    for user_id in 100..=120_i64 {
        sqlx::query(
            "insert into telegram_messages(chat_id,message_id,user_id,text) values (4406,$1,$1,'кот')",
        )
        .bind(user_id)
        .execute(pool)
        .await?;
    }
    let tied = top_word_users_template(pool, 4406, &compile(WordQuery::Mask("кот*")), 20, deadline)
        .await?;
    assert_eq!(
        compact(tied),
        (100..120_i64)
            .map(|user_id| (user_id, 1, 1))
            .collect::<Vec<_>>()
    );
    check_shared_me_topword_counting(pool).await
}

async fn check_full_history_template_boundaries(pool: &PgPool) -> anyhow::Result<()> {
    use anatase_engine_api::WordQuery;
    use std::time::{Duration, Instant};
    use tg_ai_bot_teloxide::features::stats::{
        render_html, render_rich, service,
        strings::StatsStrings,
        types::{TopWordKind, TopWordReportData},
    };
    use topword_history_fixture::{FRAGMENT_COUNTS, PAIR, SINGLE, history};
    let deadline = || Instant::now() + Duration::from_secs(30);
    let compact = |report: &TopWordReportData| {
        report
            .users
            .iter()
            .map(|r| (r.user.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    for fragments in FRAGMENT_COUNTS {
        let chat = 50_000 + i64::from(fragments);
        let messages = history(fragments);
        let mut insert = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO telegram_messages(chat_id,message_id,user_id,text,created_at) ",
        );
        // All rows are historical, including the late winning author.
        let old = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
        insert.push_values(messages, |mut row, (mid, user, text)| {
            row.push_bind(chat)
                .push_bind(mid)
                .push_bind(user)
                .push_bind(text)
                .push_bind(old);
        });
        assert_eq!(
            insert.build().execute(pool).await?.rows_affected(),
            u64::try_from(fragments - 2)?
        );
        let phrase = service::top_word_report_data(pool, chat, "кот кот", 20).await?;
        assert_eq!(compact(&phrase), PAIR, "{fragments} phrase");
        assert_eq!(phrase.kind, TopWordKind::Phrase);
        let single = service::top_word_report_data(pool, chat, "кот", 20).await?;
        assert_eq!(compact(&single), SINGLE, "{fragments} single phrase");
        for word in ["кот", "кот кот", "КОТ", "absent"] {
            let full = top_word_users(pool, chat, word, 20).await?;
            for k in [0, 1, 2, 20] {
                let limited = top_word_users(pool, chat, word, k as i64).await?;
                assert_eq!(
                    limited,
                    full[..full.len().min(k)],
                    "{fragments} {word} limit {k}: exact ranked metadata"
                );
            }
        }
        for (pair, single, kind, ru, en) in [
            (
                WordQuery::Mask("кот* кот*"),
                WordQuery::Mask("кот*"),
                TopWordKind::Mask,
                "Кто писал по маске",
                "Who wrote by mask",
            ),
            (
                WordQuery::Regex("кот кот"),
                WordQuery::Regex("кот"),
                TopWordKind::Regex,
                "Кто писал по шаблону",
                "Who wrote by pattern",
            ),
        ] {
            let report =
                service::top_word_template_report_data(pool, chat, &pair, 20, deadline()).await?;
            assert_eq!(compact(&report), PAIR, "{fragments} {kind:?}");
            assert_eq!(report.kind, kind);
            assert_eq!(report.word, pair.display());
            // Do not manufacture a kind in the renderer fixture: consume the
            // actual PostgreSQL service result and assert both exact titles.
            for (strings, title) in [(StatsStrings::russian(), ru), (StatsStrings::english(), en)] {
                let expected = format!("{title} «{}»", pair.display());
                assert!(
                    render_html::top_word(&report, &strings)
                        .starts_with(&format!("<b>{expected}</b>"))
                );
                assert!(
                    render_rich::top_word(&report, &strings)
                        .starts_with(&format!("<h1>{expected}</h1>"))
                );
            }
            // Limit one must select the late winner after the complete scan.
            let winner =
                service::top_word_template_report_data(pool, chat, &pair, 1, deadline()).await?;
            assert_eq!(
                compact(&winner),
                PAIR[..1],
                "{fragments} {kind:?} late winner"
            );
            let report =
                service::top_word_template_report_data(pool, chat, &single, 20, deadline()).await?;
            assert_eq!(compact(&report), SINGLE, "{fragments} {kind:?} single");
        }
        if fragments == 1001 {
            let report = service::top_word_template_report_data(
                pool,
                chat,
                &WordQuery::Mask("*"),
                20,
                deadline(),
            )
            .await?;
            assert_eq!(report.kind, TopWordKind::AllWords);
            assert_eq!(
                compact(&report),
                [(9, 994, 994), (2, 6, 1), (3, 4, 3), (1, 2, 1)]
            );
            for (strings, title) in [
                (StatsStrings::russian(), "Кто написал больше слов"),
                (StatsStrings::english(), "Who wrote the most words"),
            ] {
                assert!(
                    render_html::top_word(&report, &strings)
                        .starts_with(&format!("<b>{title}</b>"))
                );
                assert!(
                    render_rich::top_word(&report, &strings)
                        .starts_with(&format!("<h1>{title}</h1>"))
                );
            }
        }
    }
    Ok(())
}

/// Before personal filters/limits, `/me` word counts and single-word
/// `/topword` occurrences are the same `(author, word)` numbers on one
/// snapshot, including after an edit and a delete. Words the personal
/// report filters out (short, digit-only, stop words) stay queryable.
async fn check_shared_me_topword_counting(pool: &PgPool) -> anyhow::Result<()> {
    use tg_ai_bot_teloxide::features::stats::repo::{top_word_users, user_top_words};
    let compact = |rows: Vec<tg_ai_bot_teloxide::features::stats::repo::TopWordUserRow>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    let personal_word = |rows: &[(String, i64)], word: &str| {
        rows.iter()
            .find(|(token, _)| token == word)
            .map(|(_, count)| *count)
    };
    sqlx::query(
        "insert into telegram_messages(chat_id,message_id,user_id,text) values \
         (4410,1,1,'Кот, кот и коты'), (4410,2,1,'будет 2026 ёж ёж')",
    )
    .execute(pool)
    .await?;
    let stops = ["будет".to_string()];
    let personal = user_top_words(pool, 4410, 1, &stops, 50).await?;
    assert_eq!(personal_word(&personal, "кот"), Some(2));
    assert_eq!(personal_word(&personal, "коты"), Some(1));
    assert_eq!(
        personal_word(&personal, "ёж"),
        None,
        "short words are personal-filtered"
    );
    assert_eq!(
        personal_word(&personal, "2026"),
        None,
        "digit-only words are personal-filtered"
    );
    assert_eq!(
        personal_word(&personal, "будет"),
        None,
        "stop words are personal-filtered"
    );
    for (word, expected) in [
        ("кот", (1_i64, 2_i64, 1_i64)),
        ("коты", (1, 1, 1)),
        ("будет", (1, 1, 1)),
        ("2026", (1, 1, 1)),
        ("ёж", (1, 2, 1)),
    ] {
        assert_eq!(
            compact(top_word_users(pool, 4410, word, 20).await?),
            [expected],
            "{word}"
        );
    }
    // Edit: both reports recompute from the new text only.
    sqlx::query(
        "update telegram_messages set text='Кот и коты' where chat_id=4410 and message_id=1",
    )
    .execute(pool)
    .await?;
    let personal = user_top_words(pool, 4410, 1, &stops, 50).await?;
    assert_eq!(personal_word(&personal, "кот"), Some(1));
    assert_eq!(personal_word(&personal, "коты"), Some(1));
    assert_eq!(
        compact(top_word_users(pool, 4410, "кот", 20).await?),
        [(1, 1, 1)]
    );
    // Delete: the old contribution disappears from both reports.
    sqlx::query("delete from telegram_messages where chat_id=4410 and message_id=1")
        .execute(pool)
        .await?;
    let personal = user_top_words(pool, 4410, 1, &stops, 50).await?;
    assert_eq!(personal_word(&personal, "кот"), None);
    assert_eq!(personal_word(&personal, "коты"), None);
    assert!(top_word_users(pool, 4410, "кот", 20).await?.is_empty());
    assert!(top_word_users(pool, 4410, "коты", 20).await?.is_empty());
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
