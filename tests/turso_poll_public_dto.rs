#![cfg(feature = "turso-ops")]
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tg_ai_bot_teloxide::features::chat_read_api::{
    poll_projection::{
        EmbeddedPollFields, REVIEWED_POLL_SQL, finalize_reviewed_poll, project_embedded_fields,
    },
    types::ChatPoll,
};

#[derive(Clone)]
struct Case {
    id: i32,
    chat: i64,
    poll: Value,
    overlay: Option<Value>,
    snapshot: Option<DateTime<Utc>>,
    delta: Option<DateTime<Utc>>,
    origin: Option<&'static str>,
    update: Option<i64>,
    hidden: bool,
    spam: bool,
}
fn cases() -> Vec<Case> {
    let time = DateTime::from_timestamp(1700000100, 123456000).unwrap();
    let delta = DateTime::from_timestamp(1700000200, 0).unwrap();
    let emoji = json!({"type":"custom_emoji","offset":0,"length":1,"custom_emoji_id":"123","private":"LEAK_EMOJI"});
    let poll = json!({
        "id":"LEAK_POLL_ID","question":"Question","question_entities":[emoji.clone(),{"type":"text_link","url":"LEAK_URL","offset":0,"length":1}],
        "description":"Description","description_entities":[emoji.clone()],
        "type":"quiz","is_closed":true,"is_anonymous":false,"allows_multiple_answers":true,
        "allows_revoting":true,"members_only":false,"total_voter_count":4,
        "correct_option_id":0,"explanation":"LEAK_ANSWER","explanation_media":{"file_id":"LEAK_MEDIA"},
        "options":[{"persistent_id":"LEAK_PERSISTENT","text":"Zero","voter_count":2,"media":{"file_id":"LEAK_OPTION_MEDIA"}},
                   {"persistent_id":"LEAK_OTHER","text":"One","voter_count":3,"text_entities":[emoji.clone()]}],
        "actor":{"id":987,"name":"LEAK_ACTOR"}
    });
    let partial = Case {
        id: 1,
        chat: -10,
        poll: poll.clone(),
        overlay: Some(json!([
            {"persistent_id":"LEAK_OTHER","text":"One","voter_count":3,"text_entities":[emoji.clone()]},
            {"persistent_id":"LEAK_ADDED","text":"Added","text_entities":[emoji]}
        ])),
        snapshot: Some(time),
        delta: Some(delta),
        origin: Some("own_bot"),
        update: Some(42),
        hidden: false,
        spam: false,
    };
    let closed = Case {
        id: 2,
        overlay: None,
        delta: None,
        ..partial.clone()
    };
    let legacy = Case {
        id: 3,
        chat: -10,
        poll: json!({"question":"Legacy","type":"regular","total_voters":"6","closed":false,
        "answers":[{"option":"Old","voters":"6"}]}),
        overlay: None,
        snapshot: None,
        delta: None,
        origin: None,
        update: None,
        hidden: false,
        spam: false,
    };
    let open = Case {
        id: 4,
        snapshot: Some(time),
        ..legacy.clone()
    };
    let missing = Case {
        id: 5,
        poll: json!({"id":"LEAK_NO_QUESTION"}),
        ..closed.clone()
    };
    let denied = Case {
        id: 6,
        chat: -20,
        ..closed.clone()
    };
    let hidden = Case {
        id: 7,
        hidden: true,
        ..closed.clone()
    };
    let spam = Case {
        id: 8,
        spam: true,
        ..closed.clone()
    };
    vec![partial, closed, legacy, open, missing, denied, hidden, spam]
}
fn project(case: &Case) -> Option<ChatPoll> {
    project_embedded_fields(EmbeddedPollFields {
        poll: &case.poll,
        option_overlay: case.overlay.as_ref(),
        snapshot_at: case.snapshot,
        last_delta_at: case.delta,
        origin: case.origin,
        has_poll_update: case.update.is_some(),
    })
    .unwrap()
}
fn assert_reviewed(rows: &BTreeMap<i32, ChatPoll>) {
    assert_eq!(rows.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
    let partial = &rows[&1];
    assert_eq!(partial.freshness, "partial_after_snapshot");
    assert_eq!(partial.snapshot_voter_count, Some(4));
    assert_eq!(partial.snapshot_selection_count, None);
    assert_eq!(
        (partial.total_voter_count, partial.selection_count),
        (None, None)
    );
    assert_eq!(partial.options[0].snapshot_voter_count, Some(3));
    assert_eq!(partial.options[1].snapshot_voter_count, None);
    assert!(
        partial
            .options
            .iter()
            .all(|option| option.voter_count.is_none())
    );
    assert_eq!(
        partial.options[1].text_entities[0],
        json!({"type":"custom_emoji","offset":0,"length":1,"custom_emoji_id":"123"})
    );
    assert_eq!(partial.has_media, Some(true));
    let closed = &rows[&2];
    assert_eq!(closed.freshness, "closed_snapshot");
    assert_eq!(
        (closed.total_voter_count, closed.selection_count),
        (Some(4), Some(5))
    );
    assert_eq!(
        closed
            .options
            .iter()
            .map(|o| o.voter_count)
            .collect::<Vec<_>>(),
        vec![Some(2), Some(3)]
    );
    let legacy = &rows[&3];
    assert_eq!(legacy.freshness, "unknown_age");
    assert_eq!(legacy.source, "legacy_message");
    assert_eq!(legacy.origin, "unknown");
    assert_eq!(legacy.snapshot_selection_count, Some(6));
    assert_eq!(legacy.selection_count, None);
    assert_eq!(rows[&4].freshness, "open_snapshot");
    assert_eq!(rows[&4].source, "message");
    let wire = serde_json::to_string(rows).unwrap();
    assert!(!wire.contains("LEAK_"));
    for key in [
        "persistent_id",
        "poll_id",
        "correct_option_id",
        "file_id",
        "actor",
        "explanation_media",
    ] {
        assert!(!wire.contains(&format!("\"{key}\"")));
    }
}

#[tokio::test]
async fn embedded_staged_dto_from_authorized_fixture_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = turso::Builder::new_local(dir.path().join("dto.db").to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE fixture(id INTEGER PRIMARY KEY,chat INTEGER,raw TEXT,options TEXT,snapshot TEXT,
        delta TEXT,origin TEXT,poll_update INTEGER,hidden INTEGER,spam INTEGER)",()).await.unwrap();
    for case in cases() {
        conn.execute(
            "INSERT INTO fixture VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            turso::params![
                i64::from(case.id),
                case.chat,
                serde_json::to_string(&case.poll).unwrap(),
                case.overlay
                    .as_ref()
                    .map(|v| serde_json::to_string(v).unwrap()),
                case.snapshot
                    .map(|t| format!("{}+00:00", t.format("%Y-%m-%d %H:%M:%S%.f"))),
                case.delta
                    .map(|t| format!("{}+00:00", t.format("%Y-%m-%d %H:%M:%S%.f"))),
                case.origin,
                case.update,
                i64::from(case.hidden),
                i64::from(case.spam)
            ],
        )
        .await
        .unwrap();
    }
    // Fixture-only scope selection. This is not an embedded authorization
    // implementation; the production read layer must provide reviewed rows.
    let mut rows = conn
        .query(
            "SELECT id,raw,options,snapshot,delta,origin,poll_update FROM fixture
        WHERE chat=-10 AND NOT hidden AND NOT spam",
            (),
        )
        .await
        .unwrap();
    let mut results = BTreeMap::new();
    while let Some(r) = rows.next().await.unwrap() {
        let poll: Value = serde_json::from_str(&r.get::<String>(1).unwrap()).unwrap();
        let overlay = r
            .get::<Option<String>>(2)
            .unwrap()
            .map(|s| serde_json::from_str::<Value>(&s).unwrap());
        let parse = |i| {
            r.get::<Option<String>>(i).unwrap().map(|s| {
                DateTime::parse_from_rfc3339(&s.replacen(" ", "T", 1))
                    .unwrap()
                    .with_timezone(&Utc)
            })
        };
        let origin = r.get::<Option<String>>(5).unwrap();
        if let Some(dto) = project_embedded_fields(EmbeddedPollFields {
            poll: &poll,
            option_overlay: overlay.as_ref(),
            snapshot_at: parse(3),
            last_delta_at: parse(4),
            origin: origin.as_deref(),
            has_poll_update: r.get::<Option<i64>>(6).unwrap().is_some(),
        })
        .unwrap()
        {
            results.insert(i32::try_from(r.get::<i64>(0).unwrap()).unwrap(), dto);
        }
    }
    assert_reviewed(&results);
    let mut malformed = cases().remove(0);
    malformed.poll["question_entities"][0]["custom_emoji_id"] = json!({"leak":"LEAK_NESTED"});
    assert!(
        project_embedded_fields(EmbeddedPollFields {
            poll: &malformed.poll,
            option_overlay: None,
            snapshot_at: None,
            last_delta_at: None,
            origin: None,
            has_poll_update: false
        })
        .is_err()
    );
}
#[tokio::test]
#[ignore = "run only against fresh disposable PostgreSQL poll_contract"]
async fn postgres_actual_reviewed_views_equal_embedded_dto() {
    use sqlx::{Connection, types::Json};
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
    sqlx::raw_sql("CREATE SCHEMA mcp_public;CREATE SCHEMA mcp_private;
      CREATE TABLE mcp_private.instance_scope(scope_key bool,discussion_chat_id bigint);
      INSERT INTO mcp_private.instance_scope VALUES(true,-10);
      CREATE TABLE public.telegram_messages(id bigserial primary key,chat_id bigint,message_id integer,user_id bigint,
        source_channel_id bigint,source_message_id integer,is_automatic_forward bool,text text,
        reply_to_message_id integer,reply_to_user_id bigint,sender_chat_id bigint,via_bot_id bigint,
        has_photo bool,has_video bool,has_document bool,has_audio bool,has_voice bool,has_sticker bool,has_animation bool,has_links bool,
        created_at timestamptz,updated_at timestamptz,edited_at timestamptz,edit_count integer,deleted_by_bot_at timestamptz,
        deleted_by_bot_reason text,deleted_by_bot_actor_id bigint,spam_marked_at timestamptz,spam_reason text,spam_source text,
        spam_marked_by_user_id bigint,spam_type text,is_forwarded bool,raw_json jsonb,poll_options jsonb,
        poll_snapshot_at timestamptz,poll_delta_at timestamptz,poll_origin text,poll_update_id bigint);")
        .execute(&mut c).await.unwrap();
    let mcp = include_str!("../migrations/20261129190000_mcp_public_telegram_poll_entities.sql");
    let end = mcp
        .find("create or replace view mcp_public.telegram_poll_options")
        .unwrap();
    sqlx::raw_sql(&mcp[..end]).execute(&mut c).await.unwrap();
    let poll = include_str!("../migrations/polls/20261213151000_schema.sql");
    let start = poll
        .find("create or replace view mcp_private.telegram_poll_status")
        .unwrap();
    let end = poll
        .find("revoke all on mcp_private.telegram_poll_status")
        .unwrap();
    sqlx::raw_sql(&poll[start..end])
        .execute(&mut c)
        .await
        .unwrap();
    let start = poll
        .find("create or replace view mcp_public.telegram_poll_options")
        .unwrap();
    let end = poll[start..].find("-- Short-lived").unwrap() + start;
    sqlx::raw_sql(&poll[start..end])
        .execute(&mut c)
        .await
        .unwrap();
    let all = cases();
    for case in &all {
        sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json,poll_options,poll_snapshot_at,
            poll_delta_at,poll_origin,poll_update_id,deleted_by_bot_at,spam_marked_at)
            VALUES($1,$2,123,$3,$4,$5,$6,$7,$8,$9,$10)")
            .bind(case.chat).bind(case.id).bind(json!({"poll":case.poll}))
            .bind(case.overlay.clone()).bind(case.snapshot).bind(case.delta).bind(case.origin).bind(case.update)
            .bind(case.hidden.then(||DateTime::from_timestamp(1700000000,0).unwrap()))
            .bind(case.spam.then(||DateTime::from_timestamp(1700000000,0).unwrap()))
            .execute(&mut c).await.unwrap();
    }
    let ids = all.iter().map(|case| case.id).collect::<Vec<_>>();
    let rows: Vec<(i32, Json<ChatPoll>)> = sqlx::query_as(REVIEWED_POLL_SQL)
        .bind(-10_i64)
        .bind(&ids)
        .fetch_all(&mut c)
        .await
        .unwrap();
    let pg = rows
        .into_iter()
        .map(|(id, Json(dto))| (id, finalize_reviewed_poll(dto)))
        .collect::<BTreeMap<_, _>>();
    let embedded = all
        .iter()
        .filter(|case| case.chat == -10 && !case.hidden && !case.spam)
        .filter_map(|case| project(case).map(|p| (case.id, p)))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(pg, embedded);
    assert_reviewed(&pg);
}
