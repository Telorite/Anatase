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
#[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
async fn ordered_pg_ingress_preserves_same_second_replacements_and_aggregate_zero() {
    use crate::db::telegram::{ReactionUpdateIdentity, ingress_store::ArchiveIngressStore};
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let chat = CHAT - 9999;
    let bot = 770145_i64;
    let config = fixture_config();
    let ingress = ArchiveIngressStore::Postgres(pool.clone());
    let date = 1700000030;
    for (id, value) in [(1, emoji()), (2, json!([])), (3, emoji()), (3, emoji())] {
        ingress
            .reaction(
                &event(chat, None, date, json!([]), value),
                &config,
                Some(ReactionUpdateIdentity::new(bot, id)),
            )
            .await
            .unwrap();
    }
    let count: i64 = sqlx::query_scalar(
        "select count(*) from telegram_message_reactions where chat_id = $1 and reaction_bot_id = $2",
    )
    .bind(chat)
    .bind(bot)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 3);
    let count: i64 = sqlx::query_scalar(
        "select total_count from telegram_message_reaction_totals where chat_id = $1 and message_id = 55",
    )
    .bind(chat)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    // Compare the entire new actor state at the same Update identity.
    assert!(
        ingress
            .reaction(
                &event(chat, None, date, json!([]), json!([])),
                &config,
                Some(ReactionUpdateIdentity::new(bot, 3)),
            )
            .await
            .is_err()
    );
    for (id, count) in [(4, 9), (5, 0), (4, 9)] {
        ingress
            .reaction_count(
                &count_update(chat, date, count),
                &config,
                Some(ReactionUpdateIdentity::new(bot, id)),
            )
            .await
            .unwrap();
    }
    let observed: (i64, bool) = sqlx::query_as(
        "select total_count,has_aggregate from telegram_message_reaction_totals where chat_id = $1 and message_id = 55",
    )
    .bind(chat)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(observed, (0, true));
    let compatibility: i64 = sqlx::query_scalar(
        "select total_count from telegram_message_reaction_counts where chat_id = $1 and message_id = 55",
    )
    .bind(chat)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(compatibility, 0);
    for sql in [
        "delete from telegram_message_reactions where chat_id = $1",
        "delete from telegram_message_reaction_counts where chat_id = $1",
        "delete from telegram_message_reaction_state where chat_id = $1",
    ] {
        sqlx::query(sql).bind(chat).execute(&pool).await.unwrap();
    }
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

#[tokio::test]
async fn ordered_native_fixture_import_current_state_and_personal_deltas() {
    use crate::db::telegram::ReactionUpdateIdentity;
    use crate::features::stats::turso::top_reacted_v2_fixture;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ordered_not_serving.db");
    prepare(&path).await;
    let config = fixture_config();
    // Use the actual archive writer to prepare two authored source messages.
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    for message in [55, 56] {
        archive
            .persist_incoming(&fixture(message, None, Some("synthetic")), &config, None)
            .await
            .unwrap();
    }
    drop(archive);
    let at = time_text(DateTime::from_timestamp(1700000010, 0).unwrap());
    TursoReactionRepository::prepare_ordered_v2_fixture(&path, REACTION_FLOOR)
        .await
        .unwrap();
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MEMBER_SNAPSHOTS_DDL, ()).await.unwrap();
        // Witness a legacy shadow overwritten by an incomparable snapshot:
        // its raw value 7 cannot recreate imported canonical observed 9.
        conn.execute(
            "INSERT INTO telegram_message_reaction_counts
         (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at)
         VALUES(?1,55,'[]',7,'{}',?2,?2)",
            (CHAT, at.as_str()),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO telegram_message_reaction_state
         VALUES(?1,55,0,0,?2,0,0,0,'[]',9)",
            (CHAT, at.as_str()),
        )
        .await
        .unwrap();
        // One independent historical addition remains 'given' even while
        // the authoritative aggregate controls the received total.
        let payload = r#"[{"emoji":"👍","type":"emoji"}]"#;
        conn.execute(
            "INSERT INTO telegram_message_reactions
         (id,chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at,created_at)
         VALUES(7,?1,55,?2,'[]',?3,'{}',?4,?4)",
            (CHAT, ACTOR_ID, payload, at.as_str()),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO telegram_message_reaction_state
         VALUES(?1,55,1,?2,?3,0,0,7,?4,1)",
            (CHAT, ACTOR_ID, at.as_str(), payload),
        )
        .await
        .unwrap();
    }
    // Historical exact writer/catalogue must not infer the ordered epoch.
    assert!(
        TursoReactionRepository::open(&path, CHAT, REACTION_FLOOR)
            .await
            .is_err()
    );
    let repo = TursoReactionRepository::open_ordered_v2_fixture(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    let date = 1700000020;
    let bot = 900_i64;
    let make_event = |old: serde_json::Value, new: serde_json::Value| {
        let mut raw =
            serde_json::to_value(event(CHAT, Some("Synthetic_actor"), date, old, new)).unwrap();
        raw["message_id"] = json!(56);
        serde_json::from_value::<MessageReactionUpdated>(raw).unwrap()
    };
    assert!(
        repo.save_ordered_reaction_v2_fixture(
            &make_event(json!([]), emoji()),
            &config,
            ReactionUpdateIdentity::new(bot, 1)
        )
        .await
        .is_err()
    );
    repo.bootstrap_ordered_v2_fixture().await.unwrap();
    assert!(repo.bootstrap_ordered_v2_fixture().await.is_err());

    async fn personal_fact(conn: &Connection, user: i64) -> (i64, i64) {
        let mut rows = conn
            .query(
                "SELECT received,given,bad_received,bad_given FROM native_personal_reaction_totals
            WHERE chat_id=?1 AND user_id=?2",
                (CHAT, user),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().expect("materialized fact");
        assert_eq!(
            (row.get::<i64>(2).unwrap(), row.get::<i64>(3).unwrap()),
            (0, 0)
        );
        let result = (
            row.get::<String>(0).unwrap().parse().unwrap(),
            row.get::<String>(1).unwrap().parse().unwrap(),
        );
        assert!(rows.next().await.unwrap().is_none());
        result
    }
    const AUTHOR: i64 = 9876543210;
    let conn = repo.ordered_v2_fixture_connection().await.unwrap();
    assert_eq!(personal_fact(&conn, AUTHOR).await, (9, 0));
    assert_eq!(personal_fact(&conn, ACTOR_ID).await, (0, 1));
    let ranked = top_reacted_v2_fixture(&conn, CHAT, 20).await.unwrap();
    assert_eq!(
        ranked
            .iter()
            .map(|m| (m.message_id, m.total_count))
            .collect::<Vec<_>>(),
        [(55, 9)]
    );
    drop(conn);

    // Ordered A-B-A, including retry and both conflict classes.
    for (id, old, new) in [
        (1, json!([]), emoji()),
        (2, emoji(), json!([])),
        (3, json!([]), emoji()),
        (3, json!([]), emoji()),
    ] {
        repo.save_ordered_reaction_v2_fixture(
            &make_event(old, new),
            &config,
            ReactionUpdateIdentity::new(bot, id),
        )
        .await
        .unwrap();
    }
    assert!(
        repo.save_ordered_reaction_v2_fixture(
            &make_event(emoji(), json!([])),
            &config,
            ReactionUpdateIdentity::new(bot, 3)
        )
        .await
        .is_err()
    );
    assert!(
        repo.save_ordered_reaction_v2_fixture(
            &make_event(emoji(), json!([])),
            &config,
            ReactionUpdateIdentity::new(bot + 1, 7)
        )
        .await
        .is_err()
    );
    let conn = repo.ordered_v2_fixture_connection().await.unwrap();
    let mut rows = conn
        .query(
            "SELECT count(*) FROM telegram_message_reactions WHERE chat_id=?1 AND message_id=56",
            (CHAT,),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        3
    );
    drop(rows);
    assert_eq!(personal_fact(&conn, AUTHOR).await, (10, 0));
    assert_eq!(personal_fact(&conn, ACTOR_ID).await, (0, 3));
    drop(conn);

    // Aggregate zero remains authoritative, delayed older snapshot cannot
    // change either canonical state or the compatibility shadow.
    repo.save_ordered_count_v2_fixture(
        &count_update(CHAT, date + 1, 0),
        &config,
        ReactionUpdateIdentity::new(bot, 5),
    )
    .await
    .unwrap();
    repo.save_ordered_count_v2_fixture(
        &count_update(CHAT, date, 8),
        &config,
        ReactionUpdateIdentity::new(bot, 4),
    )
    .await
    .unwrap();
    drop(repo);
    let repo = TursoReactionRepository::open_ordered_v2_fixture(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    assert!(
        repo.save_ordered_count_v2_fixture(
            &count_update(CHAT, date + 1, 8),
            &config,
            ReactionUpdateIdentity::new(bot, 5)
        )
        .await
        .is_err()
    );
    let conn = repo.ordered_v2_fixture_connection().await.unwrap();
    let ranked = top_reacted_v2_fixture(&conn, CHAT, 20).await.unwrap();
    assert_eq!(
        ranked
            .iter()
            .map(|m| (m.message_id, m.total_count))
            .collect::<Vec<_>>(),
        [(56, 1)]
    );
    assert_eq!(personal_fact(&conn, AUTHOR).await, (1, 0));
    assert_eq!(personal_fact(&conn, ACTOR_ID).await, (0, 3));
    let mut rows=conn.query("SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=?1 AND message_id=55",(CHAT,)).await.unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(rows);
    assert!(
        top_reacted_v2_fixture(&conn, CHAT - 1, 20)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn ordered_native_fixture_rank_pair_has_one_source_owner() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rank-pair-not-serving.db");
    prepare(&path).await;
    let config = fixture_config();
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    const A: i64 = 700001;
    const B: i64 = 700002;
    for (message, author) in [(55, A), (56, B), (57, A)] {
        let mut raw = serde_json::to_value(fixture(message, None, Some("synthetic"))).unwrap();
        raw["from"]["id"] = json!(author);
        raw["from"]["username"] = json!(format!("fixture_{author}"));
        let message = serde_json::from_value::<Message>(raw).unwrap();
        archive
            .persist_incoming(&message, &config, None)
            .await
            .unwrap();
    }
    drop(archive);
    let at = time_text(DateTime::from_timestamp(1700000010, 0).unwrap());
    TursoReactionRepository::prepare_ordered_v2_fixture(&path, REACTION_FLOOR)
        .await
        .unwrap();
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_MEMBER_SNAPSHOTS_DDL, ()).await.unwrap();
        // Contradictory old shadow: B's 8 beats A's maximum 7. A's sum 13
        // is not the author-refresh comparator. Neither is canonical truth.
        for (mid, count) in [(55_i64, 7_i64), (56, 8), (57, 6)] {
            conn.execute(
                "INSERT INTO telegram_message_reaction_counts
                 (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at)
                 VALUES(?1,?2,'[]',?3,'{}',?4,?4)",
                (CHAT, mid, count, at.as_str()),
            )
            .await
            .unwrap();
        }
        // Canonical source: authoritative A=9, B=8 from eight actor snapshots,
        // zero on A's other message masks its actor state. A foreign-chat
        // aggregate and an orphan cannot contribute to this result.
        for (chat, mid, count) in [
            (CHAT, 55_i64, 9_i64),
            (CHAT, 57, 0),
            (CHAT, 999, 100),
            (CHAT - 1, 55, 100),
        ] {
            conn.execute(
                "INSERT INTO telegram_message_reaction_state
                 VALUES(?1,?2,0,0,?3,0,0,0,'[]',?4)",
                (chat, mid, at.as_str(), count),
            )
            .await
            .unwrap();
        }
        let payload = serde_json::to_string(&emoji()).unwrap();
        for actor in 710001_i64..710009 {
            conn.execute(
                "INSERT INTO telegram_message_reaction_state
                 VALUES(?1,56,1,?2,?3,0,0,?2,?4,1)",
                (CHAT, actor, at.as_str(), payload.as_str()),
            )
            .await
            .unwrap();
        }
        conn.execute(
            "INSERT INTO telegram_message_reaction_state
             VALUES(?1,57,1,710010,?2,0,0,710010,?3,1)",
            (CHAT, at.as_str(), payload.as_str()),
        )
        .await
        .unwrap();
    }
    let repo = TursoReactionRepository::open_ordered_v2_fixture(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    assert!(repo.ordered_v2_fixture_rank_pair(20).await.is_err());
    repo.bootstrap_ordered_v2_fixture().await.unwrap();
    for limit in [1, 2, 20] {
        let (ids, rows) = repo.ordered_v2_fixture_rank_pair(limit).await.unwrap();
        let n = usize::try_from(limit).unwrap().min(2);
        assert_eq!(ids.as_slice(), &[A, B][..n]);
        assert_eq!(
            rows.iter()
                .map(|m| (m.message_id, m.total_count))
                .collect::<Vec<_>>()
                .as_slice(),
            &[(55, 9), (56, 8)][..n],
        );
    }
    drop(repo);
    let repo = TursoReactionRepository::open_ordered_v2_fixture(&path, CHAT, REACTION_FLOOR)
        .await
        .unwrap();
    let (ids, rows) = repo.ordered_v2_fixture_rank_pair(20).await.unwrap();
    assert_eq!(ids, [A, B]);
    assert_eq!(
        rows.iter()
            .map(|m| (m.message_id, m.total_count))
            .collect::<Vec<_>>(),
        [(55, 9), (56, 8)],
    );
}

#[tokio::test]
async fn ordered_native_fixture_rank_pair_generated_reference() -> anyhow::Result<()> {
    // Independent in-memory reference: message ranks use total, date, ID;
    // author-refresh ranks use max(total), then ascending author ID. Aggregate
    // presence, including zero, overrides the sum of individual actor states.
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("rank-reference-not-serving.db");
    prepare(&path).await;
    let config = fixture_config();
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR).await?;
    let mut cases = Vec::new();
    for i in 0..128_i32 {
        let mid = 100 + i;
        let author = 810001 + i64::from((i * 13) % 70);
        let date = 1700000000 + i64::from((i * 7) % 9);
        let user_count = i64::from(i % 4);
        let channel_count = i64::from((i / 4) % 4);
        let aggregate = match i % 8 {
            0 => Some(0),
            1 => Some(4_000_000_000),
            2 => Some(4),
            3 => Some(i64::from(i % 13)),
            _ => None,
        };
        let mut raw = serde_json::to_value(fixture(mid, None, Some("synthetic ranking")))?;
        // Incoming Telegram date is not the archive created_at clock. Keep
        // the raw dates identical so the test cannot pass on the wrong clock.
        raw["from"]["id"] = json!(author);
        raw["from"]["username"] = json!(format!("fixture_{author}"));
        let message = serde_json::from_value::<Message>(raw)?;
        archive.persist_incoming(&message, &config, None).await?;
        cases.push((mid, author, date, user_count, channel_count, aggregate));
    }
    drop(archive);
    TursoReactionRepository::prepare_ordered_v2_fixture(&path, REACTION_FLOOR).await?;
    let at = time_text(DateTime::from_timestamp(1700000010, 0).unwrap());
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let mut conn = db.connect()?;
        conn.execute(NATIVE_MEMBER_SNAPSHOTS_DDL, ()).await?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        // Reverse insertion order; the oracle never uses SQL or fixture reads.
        for &(mid, _, date, user_count, channel_count, aggregate) in cases.iter().rev() {
            // Exactly authored historical archive time, not the wall-clock
            // ingestion time assigned by both PG and Turso to incoming rows.
            let created = time_text(DateTime::from_timestamp(date, 0).unwrap());
            assert_eq!(
                tx.execute(
                    "UPDATE telegram_messages SET created_at=?3 WHERE chat_id=?1 AND message_id=?2",
                    (CHAT, i64::from(mid), created.as_str())
                )
                .await?,
                1
            );
            let mut observed = tx
                .query(
                    "SELECT created_at FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
                    (CHAT, i64::from(mid)),
                )
                .await?;
            assert_eq!(observed.next().await?.unwrap().get::<String>(0)?, created);
            assert!(observed.next().await?.is_none());
            drop(observed);
            tx.execute("INSERT INTO telegram_message_reaction_counts (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at) VALUES(?1,?2,'[]',?3,'{}',?4,?4)", (CHAT, i64::from(mid), i64::from(1 + mid % 19), at.as_str())).await?;
            if let Some(total) = aggregate {
                tx.execute("INSERT INTO telegram_message_reaction_state VALUES(?1,?2,0,0,?3,0,0,0,'[]',?4)", (CHAT, i64::from(mid), at.as_str(), total)).await?;
            }
            for (kind, actor, count) in
                [(1_i64, 820001_i64, user_count), (2, -820001, channel_count)]
            {
                let reactions = serde_json::to_string(
                    &["👍", "❤️", "🔥"]
                        .iter()
                        .take(count as usize)
                        .map(|symbol| json!({"type":"emoji","emoji":symbol}))
                        .collect::<Vec<_>>(),
                )?;
                tx.execute("INSERT INTO telegram_message_reaction_state VALUES(?1,?2,?3,?4,?5,0,0,1,?6,?7)", turso::params![CHAT, i64::from(mid), kind, actor, at.as_str(), reactions, count]).await?;
            }
        }
        // A message missing the archive row and a foreign chat never rank.
        for (chat, mid) in [(CHAT, 9999_i64), (CHAT - 1, 100_i64)] {
            tx.execute(
                "INSERT INTO telegram_message_reaction_state VALUES(?1,?2,0,0,?3,0,0,0,'[]',?4)",
                (chat, mid, at.as_str(), 8_000_000_000_i64),
            )
            .await?;
        }
        tx.commit().await?;
    }
    let mut expected = Vec::new();
    let mut maxima = std::collections::BTreeMap::<i64, i64>::new();
    for &(mid, author, date, user, channel, aggregate) in &cases {
        let total = aggregate.unwrap_or(user + channel);
        if total > 0 {
            expected.push((mid, total, date));
            maxima
                .entry(author)
                .and_modify(|v| *v = (*v).max(total))
                .or_insert(total);
        }
    }
    expected.sort_by_key(|&(mid, total, date)| std::cmp::Reverse((total, date, mid)));
    let mut authors = maxima.into_iter().collect::<Vec<_>>();
    authors.sort_by_key(|&(author, total)| (std::cmp::Reverse(total), author));
    let expected_rows = expected
        .into_iter()
        .map(|(mid, total, _)| (mid, total))
        .collect::<Vec<_>>();
    let expected_ids = authors
        .into_iter()
        .map(|(author, _)| author)
        .collect::<Vec<_>>();
    let repo =
        TursoReactionRepository::open_ordered_v2_fixture(&path, CHAT, REACTION_FLOOR).await?;
    repo.bootstrap_ordered_v2_fixture().await?;
    for limit in [0_i64, 1, 2, 7, 31, 63, 64, 65, 127, 128, 200] {
        let (ids, rows) = repo.ordered_v2_fixture_rank_pair(limit).await?;
        let n = usize::try_from(limit)?;
        assert_eq!(
            ids,
            expected_ids[..n.min(expected_ids.len())],
            "author limit={limit}"
        );
        assert_eq!(
            rows.iter()
                .map(|m| (m.message_id, m.total_count))
                .collect::<Vec<_>>(),
            expected_rows[..n.min(expected_rows.len())],
            "message limit={limit}"
        );
    }
    Ok(())
}
