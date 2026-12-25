use super::*;
use teloxide::types::Update;
const REACTION_FLOOR: i64 = 40;
const ACTOR_ID: i64 = 700145;

fn event(
    chat: i64,
    actor: Option<&str>,
    date: i64,
    old: serde_json::Value,
    new: serde_json::Value,
) -> MessageReactionUpdated {
    let mut raw = json!({"chat":{"id":chat,"type":"supergroup"},"message_id":55,"date":date,"old_reaction":old,"new_reaction":new});
    if let Some(name) = actor {
        raw["user"] =
            json!({"id":ACTOR_ID,"is_bot":false,"first_name":"Synthetic","username":name});
    } else {
        raw["actor_chat"] = json!({"id":-1007777,"type":"channel","title":"Synthetic"});
    }
    let update: Update =
        serde_json::from_value(json!({"update_id":9002,"message_reaction":raw})).unwrap();
    let teloxide::types::UpdateKind::MessageReaction(value) = update.kind else {
        panic!("fixture reaction")
    };
    value
}
fn count_update(chat: i64, date: i64, count: u64) -> MessageReactionCountUpdated {
    let update: Update = serde_json::from_value(json!({"update_id":9011,"message_reaction_count":{
        "chat":{"id":chat,"type":"supergroup"},"message_id":55,"date":date,
        "reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":count}]
    }}))
    .unwrap();
    let teloxide::types::UpdateKind::MessageReactionCount(value) = update.kind else {
        panic!("fixture counts")
    };
    value
}
fn emoji() -> serde_json::Value {
    json!([{"type":"emoji","emoji":"👍"}])
}
fn custom() -> serde_json::Value {
    json!([{"type":"custom_emoji","custom_emoji_id":"123456789012345"}])
}
fn events() -> Vec<MessageReactionUpdated> {
    vec![
        event(CHAT, Some("Old_alias"), 1700000010, json!([]), emoji()),
        // Same actor, event time and new reactions => duplicate despite
        // different old reactions and user snapshot. First event row wins.
        event(CHAT, Some("New_alias"), 1700000010, custom(), emoji()),
        event(CHAT, Some("New_alias"), 1700000010, emoji(), custom()),
        event(CHAT, None, 1700000010, json!([]), emoji()),
        event(CHAT, None, 1700000010, custom(), emoji()),
        event(CHAT, Some("New_alias"), 1700000011, custom(), json!([])),
    ]
}
fn snapshots() -> Vec<MessageReactionCountUpdated> {
    vec![
        count_update(CHAT, 1700000020, 4_000_000_000),
        count_update(CHAT, 1700000020, 7),
        // The real PG writer is deliberately arrival ordered.
        count_update(CHAT, 1700000015, 9),
    ]
}
async fn prepare_reactions(path: &Path) {
    prepare(path).await;
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(NATIVE_REACTIONS_DDL, ()).await.unwrap();
    conn.execute(NATIVE_REACTION_COUNTS_DDL, ()).await.unwrap();
    conn.execute(NATIVE_REACTION_EVENT_INDEX_DDL, ())
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO sqlite_sequence(name,seq) VALUES('telegram_message_reactions',?)",
        (REACTION_FLOOR,),
    )
    .await
    .unwrap();
}
fn iopt(row: &turso::Row, i: usize) -> Option<i64> {
    match row.get_value(i).unwrap() {
        Value::Null => None,
        Value::Integer(n) => Some(n),
        _ => panic!("invalid int"),
    }
}
fn val(row: &turso::Row, i: usize) -> serde_json::Value {
    serde_json::from_str(&row.get::<String>(i).unwrap()).unwrap()
}
async fn staged_state(path: &Path) -> serde_json::Value {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows=conn.query("SELECT chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at FROM telegram_message_reactions ORDER BY id",()).await.unwrap();
    let mut events = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        events.push(json!([
            iopt(&r, 0),
            iopt(&r, 1),
            iopt(&r, 2),
            iopt(&r, 3),
            val(&r, 4),
            val(&r, 5),
            val(&r, 6),
            parse_time(&r.get::<String>(7).unwrap())
                .unwrap()
                .timestamp()
        ]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT chat_id,message_id,reactions,total_count,raw_json,event_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id",()).await.unwrap();
    let mut counts = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        counts.push(json!([
            iopt(&r, 0),
            iopt(&r, 1),
            val(&r, 2),
            iopt(&r, 3),
            val(&r, 4),
            parse_time(&r.get::<String>(5).unwrap())
                .unwrap()
                .timestamp()
        ]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT telegram_user_id,username FROM telegram_user_profiles ORDER BY telegram_user_id",()).await.unwrap();
    let mut profiles = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        profiles.push(json!([iopt(&r, 0), r.get::<String>(1).unwrap()]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id",()).await.unwrap();
    let mut aliases = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        aliases.push(json!([
            r.get::<String>(0).unwrap(),
            iopt(&r, 1),
            iopt(&r, 2)
        ]));
    }
    json!({"events":events,"counts":counts,"profiles":profiles,"aliases":aliases})
}
async fn run_staged(path: &Path) {
    let config = fixture_config();
    let repo = TursoReactionRepository::open(path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    for reaction in events().iter().take(3) {
        repo.save_message_reaction(reaction, &config).await.unwrap();
    }
    repo.save_message_reaction_count(&snapshots()[0], &config)
        .await
        .unwrap();
    drop(repo);
    let state = staged_state(path).await;
    assert_eq!(state["events"].as_array().unwrap().len(), 2);
    assert_eq!(state["counts"][0][3], 4_000_000_000u64);
    assert_eq!(state["profiles"][0][1], "New_alias");
    let repo = TursoReactionRepository::open(path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    for reaction in events().iter().skip(3) {
        repo.save_message_reaction(reaction, &config).await.unwrap();
    }
    for reaction in snapshots().iter().skip(1) {
        repo.save_message_reaction_count(reaction, &config)
            .await
            .unwrap();
    }
    assert!(
        repo.save_message_reaction(
            &event(CHAT - 1, Some("Denied"), 1700000000, json!([]), emoji()),
            &config
        )
        .await
        .is_err()
    );
    assert!(
        repo.save_message_reaction_count(&count_update(CHAT - 1, 1700000000, 1), &config)
            .await
            .is_err()
    );
    // Replay the final event: no additional row or resurrected alias.
    repo.save_message_reaction(&events()[5], &config)
        .await
        .unwrap();
    drop(repo);
}
#[tokio::test]
async fn reaction_archive_native_restart_dedup_profiles_and_stale_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reaction.db");
    prepare_reactions(&path).await;
    run_staged(&path).await;
    let repo = TursoReactionRepository::open(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    drop(repo);
    let state = staged_state(&path).await;
    assert_eq!(state["events"].as_array().unwrap().len(), 4);
    assert_eq!(state["counts"][0][3], 9);
    assert_eq!(state["counts"][0][5], 1700000015);
    assert_eq!(
        state["aliases"],
        json!([["new_alias", ACTOR_ID, 1], ["old_alias", ACTOR_ID, 0]])
    );
    assert_eq!(state["events"][0][4], json!([])); // first event wins
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT min(id) FROM telegram_message_reactions", ())
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap() > REACTION_FLOOR);
    // Source has no FK to message archive: all these reaction rows preceded messages.
    let mut rows = conn
        .query("SELECT count(*) FROM telegram_messages", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}
#[tokio::test]
#[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
async fn reaction_archive_actual_pg_turso_differential() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    for event in events() {
        crate::db::telegram::save_message_reaction(&pool, &event)
            .await
            .unwrap();
    }
    for reaction in snapshots() {
        crate::db::telegram::save_message_reaction_count(&pool, &reaction)
            .await
            .unwrap();
    }
    crate::db::telegram::save_message_reaction(&pool, &events()[5])
        .await
        .unwrap();
    let events:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,extract(epoch from event_at)::bigint) ORDER BY id),'[]') FROM telegram_message_reactions").fetch_one(&pool).await.unwrap();
    let counts:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,reactions,total_count,raw_json,extract(epoch from event_at)::bigint) ORDER BY chat_id,message_id),'[]') FROM telegram_message_reaction_counts").fetch_one(&pool).await.unwrap();
    let profiles:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,username) ORDER BY telegram_user_id),'[]') FROM telegram_user_profiles").fetch_one(&pool).await.unwrap();
    let aliases:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,telegram_peer_id,is_active::int) ORDER BY username_normalized,telegram_peer_id),'[]') FROM telegram_username_aliases").fetch_one(&pool).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reaction.db");
    prepare_reactions(&path).await;
    run_staged(&path).await;
    assert_eq!(
        staged_state(&path).await,
        json!({"events":events,"counts":counts,"profiles":profiles,"aliases":aliases})
    );
}

#[tokio::test]
async fn reaction_archive_imported_dedup_and_schema_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("imported.db");
    prepare_reactions(&path).await;
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let source_event = ReactionEventProjection::from_update(&events()[0]).unwrap();
        // Actual migration canonical format, explicit old ID lower than
        // the independently installed source sequence floor.
        conn.execute("INSERT INTO telegram_message_reactions (id,chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at,created_at)
            VALUES(7,?1,?2,?3,'[]','[{\"emoji\":\"👍\",\"type\":\"emoji\"}]',?4,?5,?5)",
            (CHAT,55i64,ACTOR_ID,serde_json::to_string(&source_event.raw_json).unwrap(),time_text(source_event.event_at))).await.unwrap();
    }
    let repo = TursoReactionRepository::open(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    repo.save_message_reaction(&events()[1], &fixture_config())
        .await
        .unwrap();
    assert!(
        repo.save_message_reaction_count(
            &count_update(CHAT, 1700000000, u64::MAX),
            &fixture_config()
        )
        .await
        .is_err()
    );
    drop(repo);
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("SELECT id FROM telegram_message_reactions ORDER BY id", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            7
        );
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        let mut rows = conn
            .query("SELECT count(*) FROM telegram_message_reaction_counts", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        drop(rows);
        // Corrupt canonical import key (semantically same but unsafe for
        // expression index raw TEXT equality). Refuse to open before writes.
        conn.execute("UPDATE telegram_message_reactions SET new_reactions='[ { \"emoji\": \"👍\", \"type\": \"emoji\" } ]' WHERE id=7",()).await.unwrap();
    }
    assert!(
        TursoReactionRepository::open(&path, CHAT, REACTION_FLOOR)
            .await
            .is_err()
    );
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query(
            "SELECT id,new_reactions FROM telegram_message_reactions",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 7);
    assert!(row.get::<String>(1).unwrap().contains("[ { "));
}

#[tokio::test]
#[ignore = "requires closed synthetic reaction migration target via TEST_TURSO_IMPORTED_REACTION_PATH"]
async fn reaction_archive_actual_import_runtime_gate() {
    // Closed artifact from migration tool's real-schema reaction fixture.
    // Always use an independent temp copy; the original WAL is not opened.
    let source = std::path::PathBuf::from(
        std::env::var_os("TEST_TURSO_IMPORTED_REACTION_PATH")
            .expect("supply the closed synthetic reaction migration fixture"),
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reaction-import.db");
    std::fs::copy(&source, &path).unwrap();
    for suffix in ["-wal", "-shm"] {
        let sidecar = |p: &Path| {
            let mut name = p.as_os_str().to_os_string();
            name.push(suffix);
            std::path::PathBuf::from(name)
        };
        let side = sidecar(&source);
        if side.is_file() {
            std::fs::copy(side, sidecar(&path)).unwrap();
        }
    }
    const CHAT_IMPORT: i64 = -1004242;
    const FLOOR_IMPORT: i64 = 8;
    async fn archive_rows(path: &Path) -> Vec<(i64, String, String)> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT id,raw_json,new_reactions FROM telegram_message_reactions ORDER BY id",
                (),
            )
            .await
            .unwrap();
        let mut result = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            result.push((
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
            ));
        }
        result
    }
    let repo = TursoReactionRepository::open(&path, CHAT_IMPORT, FLOOR_IMPORT)
        .await
        .unwrap();
    drop(repo);
    let initial = archive_rows(&path).await;
    assert_eq!(
        initial.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
        vec![1, 3, 4, 5]
    );
    assert!(initial[0].2.contains("90071992547409931234"));
    let mut cfg = fixture_config();
    cfg.discussion_chat_id = CHAT_IMPORT;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT_IMPORT;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();

    let repo = TursoReactionRepository::open(&path, CHAT_IMPORT, FLOOR_IMPORT)
        .await
        .unwrap();
    let mut fresh: serde_json::Value = serde_json::from_str(&initial[0].1).unwrap();
    fresh["message_id"] = json!(9901);
    fresh["date"] = json!(1767225610);
    let fresh: MessageReactionUpdated = serde_json::from_value(fresh).unwrap();
    repo.save_message_reaction(&fresh, &cfg).await.unwrap();
    // Replay the exact typed source cases for user, actor chat and reversed
    // array order. Legacy absent actor=0 follows the PG COALESCE key.
    for source_row in initial.iter().take(3) {
        let e: MessageReactionUpdated = serde_json::from_str(&source_row.1).unwrap();
        repo.save_message_reaction(&e, &cfg).await.unwrap();
    }
    let legacy: MessageReactionUpdated = serde_json::from_value(json!({
        "chat":{"id":CHAT_IMPORT,"type":"supergroup"},"message_id":101,"date":1767225600,
        "user":{"id":0,"is_bot":false,"first_name":"Synthetic legacy zero"},
        "old_reaction":[],"new_reaction":[{"type":"paid"}]
    }))
    .unwrap();
    repo.save_message_reaction(&legacy, &cfg).await.unwrap();
    let mut denied = serde_json::to_value(&fresh).unwrap();
    denied["chat"]["id"] = json!(CHAT_IMPORT - 1);
    assert!(
        repo.save_message_reaction(&serde_json::from_value(denied).unwrap(), &cfg)
            .await
            .is_err()
    );
    let count: MessageReactionCountUpdated = serde_json::from_value(json!({
        "chat":{"id":CHAT_IMPORT,"type":"supergroup"},"message_id":101,"date":1767225599,
        "reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":4000000000_u64}]
    }))
    .unwrap();
    repo.save_message_reaction_count(&count, &cfg)
        .await
        .unwrap();
    drop(repo);

    let repo = TursoReactionRepository::open(&path, CHAT_IMPORT, FLOOR_IMPORT)
        .await
        .unwrap();
    repo.save_message_reaction(&fresh, &cfg).await.unwrap();
    drop(repo);
    let after = archive_rows(&path).await;
    assert_eq!(&after[..4], &initial);
    assert_eq!(after.len(), 5);
    assert_eq!(after[4].0, FLOOR_IMPORT + 1);
    let raw: serde_json::Value = serde_json::from_str(&after[4].1).unwrap();
    assert_eq!(raw["message_id"], 9901);
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows=conn.query("SELECT message_id,total_count,event_at FROM telegram_message_reaction_counts ORDER BY message_id",()).await.unwrap();
    let one = rows.next().await.unwrap().unwrap();
    let two = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (one.get::<i64>(0).unwrap(), one.get::<i64>(1).unwrap()),
        (101, 4_000_000_000)
    );
    assert_eq!(
        parse_time(&one.get::<String>(2).unwrap())
            .unwrap()
            .timestamp(),
        1767225599
    );
    assert_eq!(
        (two.get::<i64>(0).unwrap(), two.get::<i64>(1).unwrap()),
        (102, 0)
    );
    assert!(rows.next().await.unwrap().is_none());
}
