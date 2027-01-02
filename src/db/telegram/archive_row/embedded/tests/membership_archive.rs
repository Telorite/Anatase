use super::*;
const FLOOR: i64 = 60;
const PERFORMER: i64 = 10500;

fn member_value(user: i64, name: &str, status: &str) -> serde_json::Value {
    let mut raw = json!({"user":{"id":user,"first_name":"Synthetic","is_bot":false,"username":name},"status":status});
    match status {
        "creator" => raw["is_anonymous"] = json!(false),
        "kicked" => raw["until_date"] = json!(0),
        _ => {}
    }
    raw
}
fn member_event(
    chat: i64,
    user: i64,
    name: &str,
    transition: (&str, &str),
    at: i64,
    invite: bool,
    folder: bool,
) -> ChatMemberUpdated {
    let (old, new) = transition;
    let mut raw = json!({
        "chat":{"id":chat,"type":"supergroup","title":"Synthetic"},
        "from":{"id":PERFORMER,"is_bot":false,"first_name":"Synthetic performer","username":"fixture_actor"},
        "date":at,"old_chat_member":member_value(user,name,old),"new_chat_member":member_value(user,name,new),
        "via_chat_folder_invite_link":folder
    });
    if invite {
        raw["invite_link"] = json!({"invite_link":"https://example.test/fixture","creator":{"id":PERFORMER,"is_bot":false,"first_name":"Synthetic"},
        "creates_join_request":false,"is_primary":false,"is_revoked":false});
    }
    serde_json::from_value(raw).unwrap()
}
fn member_events() -> Vec<ChatMemberUpdated> {
    vec![
        member_event(
            CHAT,
            10001,
            "first_alias",
            ("left", "member"),
            1700000100,
            true,
            false,
        ),
        member_event(
            CHAT,
            10001,
            "second_alias",
            ("member", "left"),
            1700000200,
            false,
            false,
        ),
        // Late joins update history and evidence, not current snapshot.
        member_event(
            CHAT,
            10001,
            "second_alias",
            ("left", "member"),
            1700000050,
            false,
            true,
        ),
        // Duplicate event identity, but equal time replaces snapshot raw
        // and arrival-order folder flag; first event raw remains untouched.
        member_event(
            CHAT,
            10001,
            "second_alias",
            ("member", "left"),
            1700000200,
            false,
            true,
        ),
        member_event(
            CHAT,
            10002,
            "banned_only",
            ("kicked", "left"),
            1700000100,
            false,
            false,
        ),
        member_event(
            CHAT,
            10003,
            "departed_only",
            ("member", "left"),
            1700000100,
            false,
            false,
        ),
        member_event(
            CHAT,
            10004,
            "owner",
            ("member", "creator"),
            1700000300,
            false,
            false,
        ),
    ]
}
fn observations() -> Vec<(teloxide::types::ChatMember, DateTime<Utc>)> {
    [
        (10001, "second_alias", "creator", 1700000150, 0),
        (10001, "second_alias", "member", 1700000200, 1000),
        (10005, "snapshot_only", "member", 1700000000, 123456000),
        (10005, "snapshot_only", "left", 1700000000, 123457000),
    ]
    .into_iter()
    .map(|(id, name, status, sec, nano)| {
        (
            serde_json::from_value(member_value(id, name, status)).unwrap(),
            DateTime::from_timestamp(sec, nano).unwrap(),
        )
    })
    .collect()
}
async fn prepare_member(path: &Path) {
    prepare(path).await;
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(NATIVE_MEMBER_EVENTS_DDL, ()).await.unwrap();
    conn.execute(NATIVE_MEMBER_SNAPSHOTS_DDL, ()).await.unwrap();
    conn.execute(
        "INSERT INTO sqlite_sequence(name,seq) VALUES('telegram_chat_member_events',?)",
        (FLOOR,),
    )
    .await
    .unwrap();
}
fn iopt(r: &turso::Row, i: usize) -> Option<i64> {
    match r.get_value(i).unwrap() {
        Value::Null => None,
        Value::Integer(v) => Some(v),
        _ => panic!("invalid int"),
    }
}
fn sopt(r: &turso::Row, i: usize) -> Option<String> {
    match r.get_value(i).unwrap() {
        Value::Null => None,
        Value::Text(v) => Some(v),
        _ => panic!("invalid text"),
    }
}
fn ts(r: &turso::Row, i: usize) -> Option<i64> {
    sopt(r, i).map(|s| parse_time(&s).unwrap().timestamp_micros())
}
fn value(r: &turso::Row, i: usize) -> serde_json::Value {
    serde_json::from_str(&r.get::<String>(i).unwrap()).unwrap()
}
async fn state(path: &Path) -> serde_json::Value {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows=conn.query("SELECT chat_id,telegram_user_id,actor_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at FROM telegram_chat_member_events ORDER BY id",()).await.unwrap();
    let mut events = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        events.push(json!([
            iopt(&r, 0),
            iopt(&r, 1),
            iopt(&r, 2),
            sopt(&r, 3),
            sopt(&r, 4),
            sopt(&r, 5),
            iopt(&r, 6),
            value(&r, 7),
            ts(&r, 8)
        ]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at FROM telegram_chat_member_snapshots ORDER BY chat_id,telegram_user_id",()).await.unwrap();
    let mut snapshots = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        snapshots.push(json!([
            iopt(&r, 0),
            iopt(&r, 1),
            sopt(&r, 2),
            iopt(&r, 3),
            iopt(&r, 4),
            value(&r, 5),
            ts(&r, 6)
        ]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT telegram_user_id,member_status,is_admin,is_present,member_observed_at,first_joined_at,last_joined_at,last_left_at,last_invite_link,via_chat_folder_invite_link,membership_first_confirmed_at,membership_last_confirmed_at,message_count FROM telegram_chat_users ORDER BY telegram_user_id",()).await.unwrap();
    let mut users = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        users.push(json!([
            iopt(&r, 0),
            sopt(&r, 1),
            iopt(&r, 2),
            iopt(&r, 3),
            ts(&r, 4),
            ts(&r, 5),
            ts(&r, 6),
            ts(&r, 7),
            sopt(&r, 8),
            iopt(&r, 9),
            ts(&r, 10),
            ts(&r, 11),
            iopt(&r, 12)
        ]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT telegram_user_id,username FROM telegram_user_profiles ORDER BY telegram_user_id",()).await.unwrap();
    let mut profiles = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        profiles.push(json!([iopt(&r, 0), sopt(&r, 1)]));
    }
    drop(rows);
    let mut rows=conn.query("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id",()).await.unwrap();
    let mut aliases = vec![];
    while let Some(r) = rows.next().await.unwrap() {
        aliases.push(json!([sopt(&r, 0), iopt(&r, 1), iopt(&r, 2)]));
    }
    json!({"events":events,"snapshots":snapshots,"users":users,"profiles":profiles,"aliases":aliases})
}
async fn exercise_ordinary_startup_members(pool: Option<&PgPool>) {
    use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
    use std::sync::{Arc, Mutex};
    use teloxide::types::ParseMode;
    #[derive(Default)]
    struct Mock {
        wrong_identity: bool,
        calls: Vec<(i64, i64)>,
    }
    async fn get_member(
        State(mock): State<Arc<Mutex<Mock>>>,
        body: axum::body::Bytes,
    ) -> (StatusCode, Json<serde_json::Value>) {
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let chat = payload["chat_id"].as_i64().unwrap();
        let user = payload["user_id"].as_i64().unwrap();
        let mut mock = mock.lock().unwrap();
        mock.calls.push((chat, user));
        assert_eq!(chat, CHAT);
        if user == 102 || user >= 104 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"ok":false,"error_code":400,"description":"synthetic missing member"})),
            );
        }
        assert!(matches!(user, 101 | 103));
        let returned = if mock.wrong_identity && user == 101 {
            999
        } else {
            user
        };
        let status = if user == 103 { "creator" } else { "member" };
        (
            StatusCode::OK,
            Json(
                json!({"ok":true,"result":member_value(returned,&format!("observed_{returned}"),status)}),
            ),
        )
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("ordinary-startup-member.db");
    prepare_member(&path).await;
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    // Independently archive users out of order, including a duplicate.
    for (mid, user) in [(1, 103), (2, 101), (3, 102), (4, 101)] {
        let mut raw =
            serde_json::to_value(fixture(mid, None, Some("synthetic archived member"))).unwrap();
        raw["from"]["id"] = json!(user);
        raw["from"]["username"] = json!(format!("initial_{user}"));
        let message: Message = serde_json::from_value(raw).unwrap();
        archive
            .persist_incoming(&message, &cfg, None)
            .await
            .unwrap();
        if let Some(pg) = pool {
            save_telegram_message(pg, &message, &cfg).await.unwrap();
        }
    }
    let conn = archive.connect().unwrap();
    let mock = Arc::new(Mutex::new(Mock::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .fallback(post(get_member))
        .with_state(mock.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap())
    .parse_mode(ParseMode::Html);
    // A bad scope or a bad verified floor cannot cause even one lookup.
    let mut wrong = cfg.clone();
    wrong.community.chats.get_mut("main").unwrap().id = CHAT - 1;
    wrong.chat_registry = crate::community::ChatRegistry::new(&wrong.community).unwrap();
    assert!(
        archive
            .refresh_ordinary_startup_members(&bot, &wrong, FLOOR)
            .await
            .is_err()
    );
    assert!(
        archive
            .refresh_ordinary_startup_members(&bot, &cfg, FLOOR + 1)
            .await
            .is_err()
    );
    assert!(mock.lock().unwrap().calls.is_empty());
    archive
        .refresh_ordinary_startup_members(&bot, &cfg, FLOOR)
        .await
        .unwrap();
    assert_eq!(
        std::mem::take(&mut mock.lock().unwrap().calls),
        [(CHAT, 101), (CHAT, 102), (CHAT, 103)]
    );
    if let Some(pg) = pool {
        crate::db::telegram::refresh_known_member_snapshots(&bot, pg, &cfg)
            .await
            .unwrap();
        assert_eq!(
            std::mem::take(&mut mock.lock().unwrap().calls),
            [(CHAT, 101), (CHAT, 102), (CHAT, 103)]
        );
    }
    let mut rows = conn.query("SELECT s.telegram_user_id,s.status,s.is_admin,s.is_present,p.username,s.raw_json FROM telegram_chat_member_snapshots s JOIN telegram_user_profiles p ON p.telegram_user_id=s.telegram_user_id WHERE s.chat_id=?1 ORDER BY s.telegram_user_id",(CHAT,)).await.unwrap();
    let mut native = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        native.push((
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<i64>(2).unwrap() == 1,
            row.get::<i64>(3).unwrap() == 1,
            row.get::<String>(4).unwrap(),
            value(&row, 5),
        ));
    }
    drop(rows);
    assert_eq!(
        native
            .iter()
            .map(|r| (r.0, r.1.as_str(), r.2, r.3, r.4.as_str()))
            .collect::<Vec<_>>(),
        [
            (101, "member", false, true, "observed_101"),
            (103, "creator", true, true, "observed_103")
        ]
    );
    if let Some(pg) = pool {
        let expected:Vec<(i64,String,bool,bool,String,serde_json::Value)>=sqlx::query_as("SELECT s.telegram_user_id,s.status,s.is_admin,s.is_present,p.username,s.raw_json FROM telegram_chat_member_snapshots s JOIN telegram_user_profiles p ON p.telegram_user_id=s.telegram_user_id WHERE s.chat_id=$1 ORDER BY s.telegram_user_id").bind(CHAT).fetch_all(pg).await.unwrap();
        assert_eq!(native, expected);
    }
    let mut rows = conn.query("SELECT telegram_user_id,member_status,is_admin,is_present,message_count,(membership_first_confirmed_at IS NOT NULL),(membership_last_confirmed_at IS NOT NULL) FROM telegram_chat_users WHERE chat_id=?1 ORDER BY telegram_user_id",(CHAT,)).await.unwrap();
    let mut member_users = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        member_users.push((
            row.get::<i64>(0).unwrap(),
            row.get::<Option<String>>(1).unwrap(),
            row.get::<Option<i64>>(2).unwrap().map(|n| n == 1),
            row.get::<Option<i64>>(3).unwrap().map(|n| n == 1),
            row.get::<i64>(4).unwrap(),
            row.get::<i64>(5).unwrap() == 1,
            row.get::<i64>(6).unwrap() == 1,
        ));
    }
    drop(rows);
    assert_eq!(
        member_users
            .iter()
            .map(|r| (r.0, r.1.as_deref(), r.4, r.5, r.6))
            .collect::<Vec<_>>(),
        [
            (101, Some("member"), 2, true, true),
            (102, None, 1, false, false),
            (103, Some("creator"), 1, true, true)
        ]
    );
    let mut rows = conn.query("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases ORDER BY 1,2",()).await.unwrap();
    let mut aliases = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        aliases.push((
            row.get::<String>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<i64>(2).unwrap() == 1,
        ));
    }
    drop(rows);
    assert!(
        aliases
            .iter()
            .any(|r| r.0 == "observed_101" && r.1 == 101 && r.2)
    );
    assert!(
        aliases
            .iter()
            .any(|r| r.0 == "observed_103" && r.1 == 103 && r.2)
    );
    assert!(!aliases.iter().any(|r| r.0 == "initial_101" && r.2));
    let mut rows = conn
        .query("SELECT COUNT(*) FROM telegram_chat_member_events", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(rows);
    if let Some(pg) = pool {
        type MemberUserState = (
            i64,
            Option<String>,
            Option<bool>,
            Option<bool>,
            i64,
            bool,
            bool,
        );
        let expected: Vec<MemberUserState> = sqlx::query_as("SELECT telegram_user_id,member_status,is_admin,is_present,message_count,(membership_first_confirmed_at IS NOT NULL),(membership_last_confirmed_at IS NOT NULL) FROM telegram_chat_users WHERE chat_id=$1 ORDER BY telegram_user_id").bind(CHAT).fetch_all(pg).await.unwrap();
        assert_eq!(member_users, expected);
        let expected:Vec<(String,i64,bool)>=sqlx::query_as("SELECT username_normalized,telegram_peer_id,is_active FROM telegram_username_aliases ORDER BY 1,2").fetch_all(pg).await.unwrap();
        assert_eq!(aliases, expected);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_chat_member_events")
            .fetch_one(pg)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
    // The strict existing native observation reducer rejects a mismatched
    // response and never creates that profile or advances to later users.
    mock.lock().unwrap().wrong_identity = true;
    assert!(
        archive
            .refresh_ordinary_startup_members(&bot, &cfg, FLOOR)
            .await
            .is_err()
    );
    assert_eq!(
        std::mem::take(&mut mock.lock().unwrap().calls),
        [(CHAT, 101)]
    );
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM telegram_user_profiles WHERE telegram_user_id=999",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(rows);
    mock.lock().unwrap().wrong_identity = false;
    // Populate bounded synthetic history for the original 250-author cap.
    // Distinct ID order, negative-ID skip, NULL exclusion and foreign-chat
    // exclusion are observable through the actual shared mock client loop.
    for (chat, mid, user) in [
        (CHAT, 800, Some(-1_i64)),
        (CHAT, 801, None),
        (CHAT - 1, 802, Some(50)),
    ]
    .into_iter()
    .chain((104_i64..=360).map(|id| (CHAT, 1000 + id, Some(id))))
    {
        conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) SELECT ?1,?2,?3,0,text,'{}',0,0,0,0,0,0,0,0,0,created_at,updated_at,0 FROM telegram_messages WHERE chat_id=?4 AND message_id=1",(chat,mid,user,CHAT)).await.unwrap();
    }
    archive
        .refresh_ordinary_startup_members(&bot, &cfg, FLOOR)
        .await
        .unwrap();
    let calls = std::mem::take(&mut mock.lock().unwrap().calls);
    // Negative ID occupies a slot in the original SQL cap but is not sent
    // to Telegram (249 valid IDs remain); null and foreign rows consume none.
    assert_eq!(
        calls,
        (101_i64..=349).map(|id| (CHAT, id)).collect::<Vec<_>>()
    );
    server.abort();
}

#[tokio::test]
async fn ordinary_native_startup_membership_uses_shared_loop() {
    exercise_ordinary_startup_members(None).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn ordinary_startup_membership_actual_pg_native_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert_eq!(url.scheme(), "postgres");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(url.path(), "/archive_mock_fixture");
    assert!(url.query().is_none() && url.fragment().is_none() && url.port().is_some());
    let pg = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pg)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    let empty: bool =
        sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public')")
            .fetch_one(&pg)
            .await
            .unwrap();
    assert!(empty, "fixture must be empty");
    crate::db::migrate(&pg).await.unwrap();
    exercise_ordinary_startup_members(Some(&pg)).await;
    pg.close().await;
}

async fn run_local(path: &Path) {
    let config = fixture_config();
    let repo = TursoMembershipRepository::open(path, CHAT, FLOOR)
        .await
        .unwrap();
    for e in member_events().iter().take(2) {
        repo.save_chat_member_event(e, &config).await.unwrap();
    }
    drop(repo);
    let before = state(path).await;
    assert_eq!(before["events"].as_array().unwrap().len(), 2);
    assert_eq!(before["users"][0][1], "left");
    let repo = TursoMembershipRepository::open(path, CHAT, FLOOR)
        .await
        .unwrap();
    for e in member_events().iter().skip(2) {
        repo.save_chat_member_event(e, &config).await.unwrap();
    }
    assert!(
        repo.save_chat_member_event(
            &member_event(
                CHAT - 1,
                19999,
                "denied",
                ("left", "member"),
                1700000000,
                false,
                false
            ),
            &config
        )
        .await
        .is_err()
    );
    for (member, at) in observations() {
        repo.save_chat_member_snapshot(&member, at, &config)
            .await
            .unwrap();
    }
    drop(repo);
}
#[tokio::test]
async fn membership_archive_native_history_snapshot_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("member.db");
    prepare_member(&path).await;
    run_local(&path).await;
    let repo = TursoMembershipRepository::open(&path, CHAT, FLOOR)
        .await
        .unwrap();
    drop(repo);
    let s = state(&path).await;
    assert_eq!(s["events"].as_array().unwrap().len(), 6);
    let users = &s["users"];
    assert_eq!(users[0][1], "member");
    assert_eq!(users[0][5], 1700000050_i64 * 1_000_000);
    assert_eq!(users[0][6], 1700000100_i64 * 1_000_000);
    assert_eq!(users[0][7], 1700000200_i64 * 1_000_000);
    assert_eq!(users[0][8], "https://example.test/fixture");
    assert_eq!(users[0][9], 1);
    assert_eq!(users[0][10], 1700000050_i64 * 1_000_000);
    assert_eq!(users[0][11], 1700000200_i64 * 1_000_000 + 1);
    assert!(users[1][10].is_null()); // banned->left not positive evidence
    assert_eq!(users[2][10], 1700000100_i64 * 1_000_000); // departure evidence
    assert_eq!(users[3][2], 1); // owner is privileged
    assert_eq!(users[4][1], "left");
    assert_eq!(users[4][10], 1700000000_i64 * 1_000_000 + 123456);
    assert!(
        s["profiles"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p[0] != 10005)
    ); // snapshot-only no profile
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT min(id) FROM telegram_chat_member_events", ())
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap() > FLOOR);
}

#[tokio::test]
async fn membership_archive_imported_invalid_time_rolls_back_coupled_event() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("member.db");
    prepare_member(&path).await;
    let repo = TursoMembershipRepository::open(&path, CHAT, FLOOR)
        .await
        .unwrap();
    let config = fixture_config();
    repo.save_chat_member_event(&member_events()[0], &config)
        .await
        .unwrap();
    drop(repo);
    {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "UPDATE telegram_chat_users SET member_observed_at='bad' WHERE telegram_user_id=10001",
            (),
        )
        .await
        .unwrap();
    }
    let repo = TursoMembershipRepository::open(&path, CHAT, FLOOR)
        .await
        .unwrap();
    assert!(
        repo.save_chat_member_event(&member_events()[1], &config)
            .await
            .is_err()
    );
    drop(repo);
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT count(*) FROM telegram_chat_member_events", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        1
    );
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT username FROM telegram_user_profiles WHERE telegram_user_id=10001",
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
        "first_alias"
    );
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL via TEST_DATABASE_URL"]
async fn membership_archive_actual_pg_turso_differential() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    for event in member_events() {
        crate::db::telegram::save_chat_member_event(&pool, &event)
            .await
            .unwrap();
    }
    for (member, at) in observations() {
        crate::db::telegram::save_chat_member_snapshot(&pool, CHAT, &member, at)
            .await
            .unwrap();
    }
    let events:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,telegram_user_id,actor_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link::int,raw_json,(extract(epoch from event_at)*1000000)::bigint) ORDER BY id),'[]') FROM telegram_chat_member_events").fetch_one(&pool).await.unwrap();
    let snapshots:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,telegram_user_id,status,is_admin::int,is_present::int,raw_json,(extract(epoch from observed_at)*1000000)::bigint) ORDER BY chat_id,telegram_user_id),'[]') FROM telegram_chat_member_snapshots").fetch_one(&pool).await.unwrap();
    let users:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,member_status,is_admin::int,is_present::int,
        (extract(epoch from member_observed_at)*1000000)::bigint,(extract(epoch from first_joined_at)*1000000)::bigint,(extract(epoch from last_joined_at)*1000000)::bigint,
        (extract(epoch from last_left_at)*1000000)::bigint,last_invite_link,via_chat_folder_invite_link::int,
        (extract(epoch from membership_first_confirmed_at)*1000000)::bigint,(extract(epoch from membership_last_confirmed_at)*1000000)::bigint,message_count)
        ORDER BY telegram_user_id),'[]') FROM telegram_chat_users").fetch_one(&pool).await.unwrap();
    let profiles:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,username) ORDER BY telegram_user_id),'[]') FROM telegram_user_profiles").fetch_one(&pool).await.unwrap();
    let aliases:serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,telegram_peer_id,is_active::int) ORDER BY username_normalized,telegram_peer_id),'[]') FROM telegram_username_aliases").fetch_one(&pool).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("member.db");
    prepare_member(&path).await;
    run_local(&path).await;
    assert_eq!(
        state(&path).await,
        json!({"events":events,"snapshots":snapshots,"users":users,"profiles":profiles,"aliases":aliases})
    );
}

#[tokio::test]
#[ignore = "requires closed synthetic membership migration target via TEST_TURSO_IMPORTED_MEMBERSHIP_PATH"]
async fn membership_archive_actual_import_runtime_gate() {
    // Use the closed real-schema fixture produced from actual PostgreSQL
    // migration/replay. Never open the original, copy its whole recoverable
    // file set including WAL into an independently owned temp directory.
    let source = std::path::PathBuf::from(
        std::env::var_os("TEST_TURSO_IMPORTED_MEMBERSHIP_PATH")
            .expect("supply the closed synthetic membership migration fixture"),
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("membership-import.db");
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

    const IMPORT_CHAT: i64 = -1004242;
    const IMPORT_FLOOR: i64 = 6;
    const BASE_SECONDS: i64 = 1767225600;
    const TARGET: i64 = 7002;

    async fn archive_events(path: &Path) -> Vec<serde_json::Value> {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT id,chat_id,telegram_user_id,actor_user_id,old_status,new_status,
             invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at
             FROM telegram_chat_member_events ORDER BY id",
                (),
            )
            .await
            .unwrap();
        let mut events = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            events.push(json!([
                iopt(&row, 0),
                iopt(&row, 1),
                iopt(&row, 2),
                iopt(&row, 3),
                sopt(&row, 4),
                sopt(&row, 5),
                sopt(&row, 6),
                iopt(&row, 7),
                sopt(&row, 8),
                sopt(&row, 9),
                sopt(&row, 10)
            ]));
        }
        events
    }

    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .expect("actual imported membership schema and floor");
    drop(repo);
    let initial_events = archive_events(&path).await;
    assert_eq!(
        initial_events
            .iter()
            .map(|r| r[0].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(initial_events[0][3], 7001);
    assert_eq!(initial_events[1][3], 7001);
    assert_eq!(initial_events[0][9], initial_events[1][9]);
    assert_ne!(initial_events[0][8], initial_events[1][8]);
    assert_eq!(initial_events[2][3], 7003);
    assert!(initial_events[3][3].is_null());

    let initial = state(&path).await;
    assert_eq!(initial["snapshots"][0][1], 7001);
    assert_eq!(initial["snapshots"][0][2], "administrator");
    assert_eq!(initial["snapshots"][1][1], TARGET);
    assert_eq!(initial["snapshots"][1][2], "left");
    assert_eq!(
        initial["snapshots"][1][6],
        BASE_SECONDS * 1_000_000 + 123457
    );
    assert_eq!(initial["users"][1][12], 2);

    let mut cfg = fixture_config();
    cfg.discussion_chat_id = IMPORT_CHAT;
    cfg.community.chats.get_mut("main").unwrap().id = IMPORT_CHAT;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();

    let member: teloxide::types::ChatMember =
        serde_json::from_value(member_value(TARGET, "fixture_member", "member")).unwrap();
    let departed: teloxide::types::ChatMember =
        serde_json::from_value(member_value(TARGET, "fixture_member", "left")).unwrap();
    let precise =
        |micro: i64| DateTime::from_timestamp_micros(BASE_SECONDS * 1_000_000 + micro).unwrap();

    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .unwrap();
    // Older observation must not overwrite the imported latest snapshot.
    repo.save_chat_member_snapshot(&member, precise(123456), &cfg)
        .await
        .unwrap();
    drop(repo);
    assert_eq!(state(&path).await["snapshots"], initial["snapshots"]);

    // Equal observation replaces current snapshot, strictly later departure
    // replaces it again, including lossless microsecond ordering.
    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .unwrap();
    repo.save_chat_member_snapshot(&member, precise(123457), &cfg)
        .await
        .unwrap();
    drop(repo);
    let equal = state(&path).await;
    assert_eq!(equal["snapshots"][1][2], "member");
    assert_eq!(equal["users"][1][1], "member");
    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .unwrap();
    repo.save_chat_member_snapshot(&departed, precise(123458), &cfg)
        .await
        .unwrap();
    drop(repo);
    let latest = state(&path).await;
    assert_eq!(latest["snapshots"][1][2], "left");
    assert_eq!(latest["snapshots"][1][6], BASE_SECONDS * 1_000_000 + 123458);

    // Telegram updates expose integer-second dates. The PG fixture has
    // historical .123456/.123457 event keys: never truncate those to
    // manufacture false duplicate identity. Whole-second new typed events
    // are distinct; replay of the exact new typed identity is a duplicate.
    let typed_event = |actor: i64| {
        let mut raw = serde_json::to_value(member_event(
            IMPORT_CHAT,
            TARGET,
            "fixture_member",
            ("left", "member"),
            BASE_SECONDS,
            false,
            true,
        ))
        .unwrap();
        raw["from"] = json!({"id":actor,"is_bot":false,"first_name":"Synthetic actor","username":format!("fixture_actor_{actor}")});
        serde_json::from_value::<ChatMemberUpdated>(raw).unwrap()
    };
    let one = typed_event(7001);
    let two = typed_event(7003);
    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .unwrap();
    repo.save_chat_member_event(&one, &cfg).await.unwrap();
    repo.save_chat_member_event(&one, &cfg).await.unwrap();
    repo.save_chat_member_event(&two, &cfg).await.unwrap();
    let denied = member_event(
        IMPORT_CHAT - 1,
        9999,
        "denied",
        ("left", "member"),
        BASE_SECONDS,
        false,
        false,
    );
    assert!(repo.save_chat_member_event(&denied, &cfg).await.is_err());
    let mut denied_cfg = cfg.clone();
    denied_cfg.community.chats.get_mut("main").unwrap().ingest = false;
    assert!(
        repo.save_chat_member_snapshot(&member, precise(123459), &denied_cfg)
            .await
            .is_err()
    );
    drop(repo);

    let repo = TursoMembershipRepository::open(&path, IMPORT_CHAT, IMPORT_FLOOR)
        .await
        .unwrap();
    repo.save_chat_member_event(&one, &cfg).await.unwrap();
    repo.save_chat_member_event(&two, &cfg).await.unwrap();
    drop(repo);

    let events = archive_events(&path).await;
    assert_eq!(&events[..4], &initial_events);
    assert_eq!(events.len(), 6);
    assert_eq!(events[4][0], IMPORT_FLOOR + 1);
    assert_eq!(events[5][0], IMPORT_FLOOR + 2);
    assert_eq!(events[4][3], 7001);
    assert_eq!(events[5][3], 7003);
    assert_eq!(events[4][9], "2026-01-01 00:00:00+00:00");
    let after = state(&path).await;
    // Unrelated imported admin snapshot and chat-user state are untouched,
    // target still precisely left, positive historical evidence and activity
    // counters intact. Arrival-order folder flag still gets applied.
    assert_eq!(after["snapshots"][0], initial["snapshots"][0]);
    assert_eq!(after["users"][0], initial["users"][0]);
    assert_eq!(after["snapshots"][1], latest["snapshots"][1]);
    let user = &after["users"][1];
    assert_eq!(user[1], "left");
    assert_eq!(user[3], 0);
    assert_eq!(user[4], BASE_SECONDS * 1_000_000 + 123458);
    assert_eq!(user[5], BASE_SECONDS * 1_000_000);
    assert_eq!(user[6], BASE_SECONDS * 1_000_000 + 123456);
    assert_eq!(user[7], BASE_SECONDS * 1_000_000 + 123457);
    assert_eq!(user[9], 1);
    assert_eq!(user[10], BASE_SECONDS * 1_000_000);
    assert_eq!(user[11], (BASE_SECONDS + 1) * 1_000_000);
    assert_eq!(user[12], 2);
    assert_eq!(after["users"].as_array().unwrap().len(), 2);
}
