use super::*;
use crate::db::telegram::{
    UserProfileDetails, mark_user_profile_refresh_error, update_user_profile_details,
};

const FLOOR: i64 = 51;
const USER: i64 = 9_876_543_210;
const PROFILE_SCHEMA: &str = include_str!(
    "../../../../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
);

fn profile_details(
    user: i64,
    username: &str,
    chat_ok: bool,
    channel_complete: bool,
) -> UserProfileDetails {
    UserProfileDetails {
        telegram_user_id: user,
        chat_fetched: chat_ok,
        photos_fetched: true,
        username: Some(username.into()),
        active_usernames: Some(vec!["fixture_alias".into(), username.into()]),
        first_name: Some("Fixture".into()),
        last_name: Some("Updated".into()),
        bio: Some("Synthetic biography".into()),
        small_photo_file_id: Some("fixture_small".into()),
        small_photo_file_unique_id: Some("fixture_sm".into()),
        big_photo_file_id: Some("fixture_big".into()),
        big_photo_file_unique_id: Some("fixture_bg".into()),
        profile_photo_file_id: Some("fixture_photo".into()),
        profile_photo_file_unique_id: Some("fixture_unique".into()),
        profile_photo_width: Some(40),
        profile_photo_height: Some(60),
        profile_photo_count: Some(1),
        emoji_status_custom_emoji_id: None,
        profile_accent_color_id: Some(2),
        personal_channel_chat_id: channel_complete.then_some(-100991),
        personal_channel_title: channel_complete.then(|| "Synthetic channel".into()),
        personal_channel_username: channel_complete.then(|| "fixture_channel".into()),
        personal_channel_message_count: channel_complete.then_some(1),
        personal_channel_last_message_id: channel_complete.then_some(3),
        personal_channel_last_message_at: channel_complete
            .then(|| DateTime::from_timestamp(1700000000, 0).unwrap()),
        personal_channel_last_text: channel_complete.then(|| "Synthetic text".into()),
        personal_channel_has_adult_links: false,
        personal_channel_raw_json: channel_complete.then(|| json!({"fixture":true})),
        personal_channel_refreshed_at: channel_complete
            .then(|| DateTime::from_timestamp(1700000001, 0).unwrap()),
        personal_channel_fetch_error: (!channel_complete).then(|| "fixture channel failure".into()),
        raw_json: json!({"fixture":"synthetic","chat_fetched":chat_ok}),
        profile_refresh_error: (!chat_ok).then(|| "fixture chat failure".into()),
    }
}

fn as_json(value: Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Integer(n) => json!(n),
        Value::Text(s) => json!(s),
        other => panic!("unexpected profile fixture value {other:?}"),
    }
}

async fn native_profile_state(conn: &Connection) -> serde_json::Value {
    let mut rows = conn.query(
        "SELECT username,first_name,last_name,bio,profile_photo_small_file_id,profile_photo_big_file_unique_id,profile_photo_file_id,profile_photo_file_unique_id,profile_photo_width,profile_photo_height,profile_photo_count,profile_accent_color_id,personal_channel_chat_id,personal_channel_title,personal_channel_username,personal_channel_message_count,personal_channel_last_message_id,personal_channel_last_text,personal_channel_has_adult_links,profile_refresh_error,profile_refresh_failure_count,personal_channel_fetch_error,profile_refreshed_at IS NOT NULL,personal_channel_refreshed_at IS NOT NULL,profile_raw_json,personal_channel_raw_json,profile_refresh_retry_at,updated_at FROM telegram_user_profiles WHERE telegram_user_id=?1",
        (USER,),
    ).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let mut fields: Vec<_> = (0..24)
        .map(|i| as_json(row.get_value(i).unwrap()))
        .collect();
    for i in [24, 25] {
        fields.push(
            row.get::<Option<String>>(i)
                .unwrap()
                .map(|s| serde_json::from_str::<serde_json::Value>(&s).unwrap())
                .unwrap_or_default(),
        );
    }
    let retry = row.get::<Option<String>>(26).unwrap().map(|s| {
        (parse_time(&s).unwrap() - parse_time(&row.get::<String>(27).unwrap()).unwrap())
            .num_seconds()
    });
    fields.push(json!(retry));
    assert!(rows.next().await.unwrap().is_none());
    drop(rows);
    let mut observations = conn.query("SELECT observation_id,snapshot_key,username_normalized,display_name_normalized,profile_photo_file_unique_id FROM telegram_profile_identity_observations WHERE telegram_user_id=?1 ORDER BY observation_id",(USER,)).await.unwrap();
    let mut obs = Vec::new();
    while let Some(row) = observations.next().await.unwrap() {
        obs.push(
            (0..5)
                .map(|i| as_json(row.get_value(i).unwrap()))
                .collect::<Vec<_>>(),
        );
    }
    drop(observations);
    let mut alias_rows=conn.query("SELECT username_normalized,source,is_active FROM telegram_username_aliases WHERE telegram_peer_id=?1 AND peer_type='user' ORDER BY username_normalized,source",(USER,)).await.unwrap();
    let mut aliases = Vec::new();
    while let Some(row) = alias_rows.next().await.unwrap() {
        aliases.push(
            (0..3)
                .map(|i| as_json(row.get_value(i).unwrap()))
                .collect::<Vec<_>>(),
        );
    }
    json!({"profile":fields,"observations":obs,"aliases":aliases})
}

async fn pg_profile_state(pool: &PgPool) -> serde_json::Value {
    let profile: serde_json::Value=sqlx::query_scalar("SELECT jsonb_build_array(username,first_name,last_name,bio,profile_photo_small_file_id,profile_photo_big_file_unique_id,profile_photo_file_id,profile_photo_file_unique_id,profile_photo_width,profile_photo_height,profile_photo_count,profile_accent_color_id,personal_channel_chat_id,personal_channel_title,personal_channel_username,personal_channel_message_count,personal_channel_last_message_id,personal_channel_last_text,personal_channel_has_adult_links::int,profile_refresh_error,profile_refresh_failure_count,personal_channel_fetch_error,(profile_refreshed_at IS NOT NULL)::int,(personal_channel_refreshed_at IS NOT NULL)::int,profile_raw_json,personal_channel_raw_json,extract(epoch from profile_refresh_retry_at-updated_at)::bigint) FROM telegram_user_profiles WHERE telegram_user_id=$1").bind(USER).fetch_one(pool).await.unwrap();
    let observations: serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(observation_id,snapshot_key,username_normalized,display_name_normalized,profile_photo_file_unique_id) ORDER BY observation_id),'[]') FROM telegram_profile_identity_observations WHERE telegram_user_id=$1").bind(USER).fetch_one(pool).await.unwrap();
    let aliases: serde_json::Value=sqlx::query_scalar("SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,source,is_active::int) ORDER BY username_normalized,source),'[]') FROM telegram_username_aliases WHERE telegram_peer_id=$1 AND peer_type='user'").bind(USER).fetch_one(pool).await.unwrap();
    json!({"profile":profile,"observations":observations,"aliases":aliases})
}

async fn native_retry_deadline(conn: &Connection) -> String {
    let mut rows = conn
        .query(
            "SELECT profile_refresh_retry_at FROM telegram_user_profiles WHERE telegram_user_id=?1",
            (USER,),
        )
        .await
        .unwrap();
    let value = rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<String>(0)
        .unwrap();
    assert!(rows.next().await.unwrap().is_none());
    value
}

async fn pg_retry_deadline(pool: &PgPool) -> DateTime<Utc> {
    sqlx::query_scalar(
        "SELECT profile_refresh_retry_at FROM telegram_user_profiles WHERE telegram_user_id=$1",
    )
    .bind(USER)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn compare(conn: &Connection, pool: Option<&PgPool>) -> serde_json::Value {
    let state = native_profile_state(conn).await;
    if let Some(pool) = pool {
        assert_eq!(state, pg_profile_state(pool).await);
    }
    state
}

async fn prepare_profile_tables(conn: &Connection) {
    conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
    // Independently authored latest schema and an imported public ID with
    // an explicit separately installed next candidate, not max-derived.
    for stmt in PROFILE_SCHEMA.split(';').map(str::trim).filter(|s| {
        s.starts_with("CREATE TABLE telegram_profile_identity_observations (")
            || ((s.starts_with("CREATE INDEX ") || s.starts_with("CREATE UNIQUE INDEX "))
                && s.contains(" ON telegram_profile_identity_observations("))
    }) {
        conn.execute(stmt, ()).await.unwrap();
    }
    conn.execute("CREATE SEQUENCE anatase_profile_observation_ids START WITH 51 INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807",()).await.unwrap();
}

async fn exercise(pool: Option<&PgPool>) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ordinary-profile.db");
    prepare(&path).await;
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.profile_refresh_concurrency = 1;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    let message = fixture(1, None, Some("Synthetic profile author"));
    archive
        .persist_incoming(&message, &cfg, None)
        .await
        .unwrap();
    if let Some(pool) = pool {
        save_telegram_message(pool, &message, &cfg).await.unwrap();
    }
    let conn = archive.connect().unwrap();
    prepare_profile_tables(&conn).await;
    let now = DateTime::from_timestamp(1700001000, 0).unwrap();
    let at = time_text(now);
    conn.execute("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,username_normalized,first_seen_at,last_seen_at,observation_id) VALUES(?1,'historic','old',?2,?2,50)",(USER,at.as_str())).await.unwrap();
    if let Some(pool) = pool {
        sqlx::query("INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,username_normalized,first_seen_at,last_seen_at,observation_id) VALUES($1,'historic','old',$2,$2,50)").bind(USER).bind(now).execute(pool).await.unwrap();
        sqlx::query("SELECT setval(pg_get_serial_sequence('telegram_profile_identity_observations','observation_id'),51,false)").execute(pool).await.unwrap();
    }
    let before = compare(&conn, pool).await;
    assert!(
        archive
            .begin_ordinary_profile(&cfg, USER, FLOOR + 1, now)
            .await
            .is_err()
    );
    assert!(
        archive
            .begin_ordinary_profile(&cfg, 77, FLOOR, now)
            .await
            .is_err()
    );
    let mut other_cfg = cfg.clone();
    other_cfg.community.chats.get_mut("main").unwrap().id = CHAT - 1;
    other_cfg.chat_registry = crate::community::ChatRegistry::new(&other_cfg.community).unwrap();
    assert!(
        archive
            .begin_ordinary_profile(&other_cfg, USER, FLOOR, now)
            .await
            .is_err()
    );
    let other =
        TursoArchiveRepository::from_database(archive.db.clone(), CHAT, MSG_FLOOR, EDIT_FLOOR)
            .await
            .unwrap();
    let wrong = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    assert!(
        other
            .finish_ordinary_profile(
                &cfg,
                wrong,
                profile_details(USER, "must_not_write", true, false),
                now
            )
            .await
            .is_err()
    );
    let wrong = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    assert!(
        archive
            .finish_ordinary_profile(
                &cfg,
                wrong,
                profile_details(USER + 1, "must_not_write", true, false),
                now
            )
            .await
            .is_err()
    );
    let mut other_instance = cfg.clone();
    other_instance.community.instance.id = "fixture-other-instance".into();
    let wrong = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    assert!(
        archive
            .fail_ordinary_profile(&other_instance, wrong, "must_not_write", now)
            .await
            .is_err()
    );
    let drifted = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    conn.execute("CREATE TABLE unrelated_profile_fixture (id INTEGER)", ())
        .await
        .unwrap();
    assert!(
        archive
            .finish_ordinary_profile(
                &cfg,
                drifted,
                profile_details(USER, "must_not_write", true, false),
                now
            )
            .await
            .is_err()
    );
    conn.execute("DROP TABLE unrelated_profile_fixture", ())
        .await
        .unwrap();
    assert_eq!(before, compare(&conn, pool).await);

    let token = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    let stale = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, now)
        .await
        .unwrap()
        .unwrap();
    archive
        .finish_ordinary_profile(
            &cfg,
            token,
            profile_details(USER, "fixture_new", true, false),
            now,
        )
        .await
        .unwrap();
    if let Some(pool) = pool {
        update_user_profile_details(pool, profile_details(USER, "fixture_new", true, false))
            .await
            .unwrap();
    }
    let partial = compare(&conn, pool).await;
    assert_eq!(partial["profile"][0], json!("fixture_new"));
    assert_eq!(partial["profile"][22], json!(1));
    assert_eq!(partial["profile"][23], json!(0));
    assert_eq!(partial["observations"][1][0], json!(51));
    assert!(
        archive
            .fail_ordinary_profile(&cfg, stale, "stale error", now)
            .await
            .is_err()
    );
    assert_eq!(partial, compare(&conn, pool).await);

    let t1 = now + chrono::Duration::seconds(1);
    let token = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, t1)
        .await
        .unwrap()
        .unwrap();
    archive
        .fail_ordinary_profile(&cfg, token, "fixture refresh failure", t1)
        .await
        .unwrap();
    if let Some(pool) = pool {
        mark_user_profile_refresh_error(pool, USER, "fixture refresh failure")
            .await
            .unwrap();
    }
    let failed = compare(&conn, pool).await;
    assert_eq!(failed["profile"][20], json!(1));
    assert_eq!(failed["profile"][26], json!(60));
    assert!(
        archive
            .begin_ordinary_profile(&cfg, USER, FLOOR, t1 + chrono::Duration::seconds(59))
            .await
            .unwrap()
            .is_none()
    );
    let t2 = t1 + chrono::Duration::seconds(60);
    let token = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, t2)
        .await
        .unwrap()
        .unwrap();
    archive
        .finish_ordinary_profile(
            &cfg,
            token,
            profile_details(USER, "not_authoritative", false, false),
            t2,
        )
        .await
        .unwrap();
    if let Some(pool) = pool {
        update_user_profile_details(
            pool,
            profile_details(USER, "not_authoritative", false, false),
        )
        .await
        .unwrap();
    }
    let retry = compare(&conn, pool).await;
    assert_eq!(retry["profile"][0], json!("fixture_new"));
    assert_eq!(retry["profile"][20], json!(2));
    assert_eq!(retry["profile"][26], json!(120));
    assert!(
        archive
            .begin_ordinary_profile(&cfg, USER, FLOOR, t2 + chrono::Duration::seconds(119))
            .await
            .unwrap()
            .is_none()
    );

    let t3 = t2 + chrono::Duration::seconds(120);
    let stale = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, t3)
        .await
        .unwrap()
        .unwrap();
    // An actual incoming message updates the author's profile facts while an
    // earlier refresh is outstanding. The old response must not overwrite it.
    let native_deadline = native_retry_deadline(&conn).await;
    let pg_deadline = if let Some(pool) = pool {
        Some(pg_retry_deadline(pool).await)
    } else {
        None
    };
    let later_message = fixture(2, None, Some("Synthetic later identity"));
    archive
        .persist_incoming(&later_message, &cfg, None)
        .await
        .unwrap();
    if let Some(pool) = pool {
        save_telegram_message(pool, &later_message, &cfg)
            .await
            .unwrap();
    }
    let newer = native_profile_state(&conn).await;
    assert_eq!(newer["profile"][0], json!("fixture_user"));
    // The archive uses its real wall clock, while our native retry boundary
    // uses a synthetic clock. Ingest changes updated_at but must preserve
    // the absolute previously stored retry deadline byte-for-byte. Comparing
    // offsets from the unrelated new updated_at would compare unlike clocks.
    // Check that deadline independently on each backend, then compare every
    // other business field exactly.
    assert_eq!(native_retry_deadline(&conn).await, native_deadline);
    if let Some(pool) = pool {
        assert_eq!(pg_retry_deadline(pool).await, pg_deadline.unwrap());
        let mut native_fields = newer.clone();
        let mut pg_fields = pg_profile_state(pool).await;
        assert!(
            native_fields["profile"]
                .as_array_mut()
                .unwrap()
                .pop()
                .unwrap()
                .is_number()
        );
        assert!(
            pg_fields["profile"]
                .as_array_mut()
                .unwrap()
                .pop()
                .unwrap()
                .is_number()
        );
        assert_eq!(native_fields, pg_fields);
    }
    assert!(
        archive
            .finish_ordinary_profile(
                &cfg,
                stale,
                profile_details(USER, "must_not_write", true, false),
                t3
            )
            .await
            .is_err()
    );
    assert_eq!(newer, native_profile_state(&conn).await);
    assert_eq!(native_retry_deadline(&conn).await, native_deadline);
    let token = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, t3)
        .await
        .unwrap()
        .unwrap();
    archive
        .finish_ordinary_profile(
            &cfg,
            token,
            profile_details(USER, "fixture_new", true, false),
            t3,
        )
        .await
        .unwrap();
    if let Some(pool) = pool {
        update_user_profile_details(pool, profile_details(USER, "fixture_new", true, false))
            .await
            .unwrap();
    }
    let repeated = compare(&conn, pool).await;
    assert_eq!(repeated["observations"].as_array().unwrap().len(), 2);
    assert_eq!(repeated["observations"][1][0], json!(51));
    let t4 = t3 + chrono::Duration::seconds(1);
    let token = archive
        .begin_ordinary_profile(&cfg, USER, FLOOR, t4)
        .await
        .unwrap()
        .unwrap();
    archive
        .finish_ordinary_profile(
            &cfg,
            token,
            profile_details(USER, "fixture_last", true, true),
            t4,
        )
        .await
        .unwrap();
    if let Some(pool) = pool {
        update_user_profile_details(pool, profile_details(USER, "fixture_last", true, true))
            .await
            .unwrap();
    }
    let completed = compare(&conn, pool).await;
    assert_eq!(completed["profile"][0], json!("fixture_last"));
    assert_eq!(completed["profile"][20], json!(0));
    assert_eq!(completed["profile"][23], json!(1));
    assert_eq!(completed["profile"][26], serde_json::Value::Null);
    assert_eq!(completed["observations"][2][0], json!(53));
    assert!(
        archive
            .begin_ordinary_profile(&cfg, USER, FLOOR, t4)
            .await
            .unwrap()
            .is_none()
    );

    // An incompatible authored index or trigger is refused even by read
    // preflight; this does not add a generic schema exception.
    conn.execute(
        "DROP INDEX telegram_profile_identity_observations_avatar_idx",
        (),
    )
    .await
    .unwrap();
    assert!(
        archive
            .begin_ordinary_profile(&cfg, USER, FLOOR, t4)
            .await
            .is_err()
    );
    assert_eq!(completed, native_profile_state(&conn).await);
}

#[tokio::test]
async fn ordinary_native_profile_atomic_storage_and_staleness() {
    exercise(None).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn ordinary_native_profile_actual_pg_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_user_profiles")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    exercise(Some(&pool)).await;
}

async fn exercise_profile_wire(pool: Option<&PgPool>) {
    use crate::features::user_profiles::enrichment::{
        OrdinaryProfileFetchOutcome, refresh_ordinary_profile_details,
    };
    use axum::{
        Json, Router,
        body::Bytes,
        http::{StatusCode, Uri},
        routing::post,
    };
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ordinary-profile-wire.db");
    prepare(&path).await;
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.profile_refresh_concurrency = 2;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();

    for (i, user) in [USER, USER + 1, USER + 2, USER + 3].into_iter().enumerate() {
        let mut raw = serde_json::to_value(fixture(
            i32::try_from(i + 1).unwrap(),
            None,
            Some("Synthetic profile author"),
        ))
        .unwrap();
        raw["from"]["id"] = json!(user);
        let message: Message = serde_json::from_value(raw).unwrap();
        archive
            .persist_incoming(&message, &cfg, None)
            .await
            .unwrap();
        if let Some(pool) = pool {
            save_telegram_message(pool, &message, &cfg).await.unwrap();
        }
    }
    let conn = archive.connect().unwrap();
    prepare_profile_tables(&conn).await;
    if let Some(pool) = pool {
        sqlx::query("SELECT setval(pg_get_serial_sequence('telegram_profile_identity_observations','observation_id'),51,false)").execute(pool).await.unwrap();
    }

    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(Mutex::new(Vec::<(String, i64)>::new()));
    let handler = {
        let (arrived, release, calls) = (arrived.clone(), release.clone(), calls.clone());
        move |uri: Uri, body: Bytes| {
            let (arrived, release, calls) = (arrived.clone(), release.clone(), calls.clone());
            async move {
                let method = uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let user = payload[if method == "getchat" {
                    "chat_id"
                } else {
                    "user_id"
                }]
                .as_i64()
                .unwrap();
                let first = {
                    let mut calls = calls.lock().unwrap();
                    let first = !calls.iter().any(|(m, u)| m == &method && *u == user);
                    calls.push((method.clone(), user));
                    first
                };
                if user == USER + 1 || user == USER + 3 && method == "getuserpersonalchatmessages" {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(
                            json!({"ok":false,"error_code":500,"description":"synthetic failure"}),
                        ),
                    );
                }
                let result = match method.as_str() {
                    "getchat" => {
                        if user == USER && first {
                            arrived.notify_one();
                            release.notified().await;
                        }
                        json!({
                            "id": if user==USER+2 {USER+100} else {user},
                            "type":"private","first_name":"Fixture",
                            "username":"fixture_wire","active_usernames":["fixture_alias"],
                            "max_reaction_count":0,
                            "accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}
                        })
                    }
                    "getuserprofilephotos" => json!({"total_count":0,"photos":[]}),
                    "getuserpersonalchatmessages" => json!([]),
                    other => panic!("unexpected profile wire method {other}"),
                };
                (StatusCode::OK, Json(json!({"ok":true,"result":result})))
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(post(handler)))
            .await
            .unwrap();
    });
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    assert!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER, FLOOR + 1)
            .await
            .is_err()
    );
    assert!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER + 100, FLOOR)
            .await
            .is_err()
    );
    assert!(calls.lock().unwrap().is_empty());

    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        let first = refresh_ordinary_profile_details(&archive, &bot, &cfg, USER, FLOOR);
        tokio::pin!(first);
        tokio::select! {
            _=&mut first=>panic!("ordinary refresh completed before mock released the fetch"),
            _=arrived.notified()=>{}
        }
        let second = refresh_ordinary_profile_details(&archive, &bot, &cfg, USER, FLOOR);
        tokio::pin!(second);
        tokio::select! {
            biased;
            _=&mut second=>panic!("second fetch did not wait for the user gate"),
            _=std::future::ready(())=>{}
        }
        release.notify_one();
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap(), OrdinaryProfileFetchOutcome::Stored);
        assert_eq!(second.unwrap(), OrdinaryProfileFetchOutcome::NotDue);
    })
    .await
    .unwrap();
    {
        let mut actual = calls.lock().unwrap().clone();
        actual.sort();
        assert_eq!(
            actual,
            vec![
                ("getchat".into(), USER),
                ("getuserpersonalchatmessages".into(), USER),
                ("getuserprofilephotos".into(), USER)
            ]
        );
    }
    // The identical real shared fetch against actual PG produces the same
    // profile, aliases and generated observation as the native service.
    if let Some(pool) = pool {
        crate::features::user_profiles::service::refresh_profile(&bot, pool, USER)
            .await
            .unwrap();
    }
    let state = compare(&conn, pool).await;
    assert_eq!(state["profile"][0], json!("fixture_wire"));
    assert_eq!(state["profile"][22], json!(1));
    assert_eq!(state["profile"][23], json!(1));
    assert_eq!(state["observations"][0][0], json!(51));

    assert_eq!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER + 1, FLOOR)
            .await
            .unwrap(),
        OrdinaryProfileFetchOutcome::RetryScheduled
    );
    assert_eq!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER + 1, FLOOR)
            .await
            .unwrap(),
        OrdinaryProfileFetchOutcome::NotDue
    );
    assert!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER + 2, FLOOR)
            .await
            .is_err()
    );
    assert_eq!(
        refresh_ordinary_profile_details(&archive, &bot, &cfg, USER + 3, FLOOR)
            .await
            .unwrap(),
        OrdinaryProfileFetchOutcome::Stored
    );
    let mut rows=conn.query("SELECT telegram_user_id,username,profile_refresh_failure_count,profile_refresh_error,profile_refreshed_at IS NOT NULL,personal_channel_refreshed_at IS NOT NULL FROM telegram_user_profiles WHERE telegram_user_id IN (?1,?2,?3) ORDER BY telegram_user_id",(USER+1,USER+2,USER+3)).await.unwrap();
    let mut result = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        result.push((
            row.get::<i64>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
            row.get::<Option<String>>(3).unwrap(),
            row.get::<i64>(4).unwrap(),
            row.get::<i64>(5).unwrap(),
        ));
    }
    assert_eq!(
        result,
        vec![
            (
                USER + 1,
                "fixture_user".into(),
                1,
                Some("profile fetch failed".into()),
                0,
                0
            ),
            (USER + 2, "fixture_user".into(), 0, None, 0, 0),
            (USER + 3, "fixture_wire".into(), 0, None, 1, 0),
        ]
    );
    for user in [USER + 1, USER + 2, USER + 3] {
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, u)| *u == user)
                .count(),
            3
        );
    }
    // A profile-only substep cannot materialize an audit or create review
    // effects. Existing caller obligations remain independent.
    let mut rows = conn
        .query("SELECT count(*) FROM telegram_profile_refresh_intents", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    server.abort();
}

#[tokio::test]
async fn ordinary_native_profile_wire_fetch_coalesces_and_refuses_bad_identity() {
    exercise_profile_wire(None).await;
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG16 archive_mock_fixture"]
async fn ordinary_native_profile_wire_actual_pg_differential() {
    let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = dsn.parse().unwrap();
    assert!(matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(url.path(), "/archive_mock_fixture");
    let pool = PgPool::connect(&dsn).await.unwrap();
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(version / 10000, 16);
    crate::db::migrate(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_user_profiles")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    exercise_profile_wire(Some(&pool)).await;
}

/// Actual ordinary queue + recovery supervisor on one native database, not
/// a selected AppState fixture or a pretend PG pool. All profile wire I/O is
/// local and synthetic; this does not register bot ingress or a live owner.
#[tokio::test]
async fn ordinary_native_profile_worker_recovery_and_drain() {
    use crate::{
        db::telegram::profile_refresh_native::OrdinaryProfileWorkerStore,
        features::{
            jobs::worker::{WorkerId, WorkerSupervisor},
            user_profiles::enrichment::register_ordinary_native_profile_workers,
        },
    };
    use axum::{Json, Router, body::Bytes, http::Uri, routing::post};
    use std::sync::{Arc, Mutex};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ordinary-profile-worker.db");
    prepare(&path).await;
    let archive = TursoArchiveRepository::open(&path, CHAT, MSG_FLOOR, EDIT_FLOOR)
        .await
        .unwrap();
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.avatar_embeddings_enabled = false;
    cfg.community.moderation.decision.enabled = false;
    cfg.profile_refresh_concurrency = 2;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    let mut raw = serde_json::to_value(fixture(1, None, Some("Synthetic worker profile"))).unwrap();
    raw["from"]["id"] = json!(USER);
    let message: Message = serde_json::from_value(raw).unwrap();
    archive
        .persist_incoming(&message, &cfg, None)
        .await
        .unwrap();
    let conn = archive.connect().unwrap();
    prepare_profile_tables(&conn).await;
    // Keep an unrelated authored native table: this worker owns only the
    // profile data, independent of the still-unqualified archive writer.
    let extra = PROFILE_SCHEMA
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE moderation_text_observations ("))
        .unwrap();
    conn.execute(extra, ()).await.unwrap();
    let db = archive.db.clone();
    drop(archive);
    let wrong =
        OrdinaryProfileWorkerStore::bind(db.clone(), &cfg, CHAT, MSG_FLOOR, FLOOR + 1).await;
    assert!(wrong.is_err());
    let repo = Arc::new(
        OrdinaryProfileWorkerStore::bind(db, &cfg, CHAT, MSG_FLOOR, FLOOR)
            .await
            .unwrap(),
    );
    let cfg = Arc::new(cfg);
    let calls = Arc::new(Mutex::new(Vec::<(String, i64)>::new()));
    let handler = {
        let calls = calls.clone();
        move |uri: Uri, body: Bytes| {
            let calls = calls.clone();
            async move {
                let method = uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let who = payload[if method == "getchat" {
                    "chat_id"
                } else {
                    "user_id"
                }]
                .as_i64()
                .unwrap();
                assert_eq!(who, USER);
                calls.lock().unwrap().push((method.clone(), who));
                let result = match method.as_str() {
                    "getchat" => {
                        json!({"id":USER,"type":"private","first_name":"Native worker","username":"fixture_worker",
                      "max_reaction_count":0,"accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}})
                    }
                    "getuserprofilephotos" => json!({"total_count":0,"photos":[]}),
                    "getuserpersonalchatmessages" => json!([]),
                    unexpected => panic!("unexpected fixture profile method {unexpected}"),
                };
                Json(json!({"ok":true,"result":result}))
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(post(handler)))
            .await
            .unwrap();
    });
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    let mut bad = (*cfg).clone();
    bad.new_user_audit_enabled = true;
    let mut rejected = WorkerSupervisor::new();
    assert!(
        register_ordinary_native_profile_workers(
            &mut rejected,
            bot.clone(),
            repo.clone(),
            Arc::new(bad),
            std::time::Duration::from_millis(20)
        )
        .is_err()
    );
    assert_eq!(rejected.registered_count(WorkerId::ProfileRefresh), 0);
    assert!(calls.lock().unwrap().is_empty());

    let mut supervisor = WorkerSupervisor::new();
    let queue = register_ordinary_native_profile_workers(
        &mut supervisor,
        bot.clone(),
        repo.clone(),
        cfg.clone(),
        std::time::Duration::from_millis(20),
    )
    .unwrap();
    assert_eq!(supervisor.registered_count(WorkerId::ProfileRefresh), 2);
    assert_eq!(
        supervisor.registered_count(WorkerId::ProfileRefreshReconciler),
        1
    );
    // Duplicate registration on either the same store or the same supervisor
    // cannot run another profile/retention loop.
    let mut second = WorkerSupervisor::new();
    assert!(
        register_ordinary_native_profile_workers(
            &mut second,
            bot,
            repo.clone(),
            cfg.clone(),
            std::time::Duration::from_millis(20)
        )
        .is_err()
    );
    // The persisted-author recovery alone discovers USER after startup. A
    // foreign queue item is never sent over this scoped profile transport.
    queue.try_enqueue(CHAT - 1, USER + 4);
    tokio::time::timeout(std::time::Duration::from_secs(8),async {
        loop {
            let mut rows=conn.query("SELECT username, profile_refreshed_at IS NOT NULL FROM telegram_user_profiles WHERE telegram_user_id=?1",(USER,)).await.unwrap();
            let row=rows.next().await.unwrap().unwrap();
            if row.get::<String>(0).unwrap()=="fixture_worker" && row.get::<i64>(1).unwrap()==1 {break;}
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let mut actual = calls.lock().unwrap().clone();
    actual.sort();
    assert_eq!(
        actual,
        vec![
            ("getchat".into(), USER),
            ("getuserpersonalchatmessages".into(), USER),
            ("getuserprofilephotos".into(), USER)
        ]
    );
    supervisor.shutdown_and_drain().await;
    assert_eq!(supervisor.registered_count(WorkerId::ProfileRefresh), 0);
    assert_eq!(
        supervisor.registered_count(WorkerId::ProfileRefreshReconciler),
        0
    );
    assert_eq!(
        queue.try_enqueue(CHAT, USER + 1),
        crate::features::user_profiles::enrichment::ProfileRefreshEnqueueResult::Closed
    );
    server.abort();
}

#[tokio::test]
async fn ordinary_native_background_workers_bind_current_schema_and_drain() {
    use crate::features::jobs::{
        native_background::{NativeBackgroundFloors, PreparedNativeBackground},
        worker::WorkerId,
    };
    use std::{sync::Arc, time::Duration};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("background.db");
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    for stmt in PROFILE_SCHEMA
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        conn.execute(stmt, ()).await.unwrap();
    }
    conn.execute("CREATE SEQUENCE anatase_profile_observation_ids START WITH 51 INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807",()).await.unwrap();
    conn.execute(
        "INSERT INTO telegram_gemma2_claim_clock(singleton,generation) VALUES(1,40)",
        (),
    )
    .await
    .unwrap();
    let mut cfg = fixture_config();
    cfg.new_user_audit_enabled = false;
    cfg.avatar_embeddings_enabled = false;
    cfg.community.moderation.decision.enabled = false;
    cfg.profile_refresh_concurrency = 2;
    cfg.discussion_chat_id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().id = CHAT;
    cfg.community.chats.get_mut("main").unwrap().ingest = true;
    cfg.voice.enabled = false;
    cfg.community.voice.enabled = false;
    cfg.community.chats.get_mut("main").unwrap().voice = false;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    cfg.chat_retrieval_embeddings_enabled = true;
    cfg.chat_retrieval_embedding_batch_size = 1;
    cfg.chat_retrieval_embedding_poll_sec = 1;
    cfg.chat_retrieval_embedding_timeout_sec = 1;
    cfg.chat_retrieval_embedding_url = "http://127.0.0.1:1".into();
    cfg.rag_enabled = true;
    cfg.rag_embedding_model = crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID.into();
    cfg.community.moderation.enabled = false;
    cfg.community.moderation.url_feed_enabled = false;
    let matrix_config = cfg.clone();
    let matrix_db = db.clone();
    let floors = || NativeBackgroundFloors {
        messages: 0,
        profile_observations: 51,
        gemma_generation: Some(40),
        history_jobs: Some(0),
        history_entries: Some(0),
        voice: None,
    };
    if !cfg!(feature = "moderation") {
        // Native79 includes Decision closure tables: without moderation,
        // poll maintenance must refuse the group before any task starts.
        assert!(
            PreparedNativeBackground::bind(db, Arc::new(cfg), floors())
                .await
                .is_err()
        );
        return;
    }
    let mut invalid = floors();
    invalid.gemma_generation = Some(41);
    assert!(
        PreparedNativeBackground::bind(db.clone(), Arc::new(cfg.clone()), invalid)
            .await
            .is_err()
    );
    let mut invalid = floors();
    invalid.voice = Some(0);
    assert!(
        PreparedNativeBackground::bind(db.clone(), Arc::new(cfg.clone()), invalid)
            .await
            .is_err()
    );
    #[cfg(feature = "voice")]
    let (group, expect_voice) = {
        let disabled = PreparedNativeBackground::bind(db.clone(), Arc::new(cfg.clone()), floors())
            .await
            .unwrap();
        drop(disabled);
        cfg.voice.enabled = true;
        cfg.voice.auto_transcribe = false;
        cfg.voice.asr_provider = "gemini".into();
        cfg.voice.asr_model = "fixture-asr".into();
        cfg.voice.asr_shadow_model = "fixture-video".into();
        cfg.voice.asr_shadow_enabled = false;
        cfg.voice.send_full_file = true;
        cfg.community.voice.enabled = true;
        cfg.community.voice.private_enabled = false;
        cfg.community.chats.get_mut("main").unwrap().voice = true;
        cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
        assert!(
            PreparedNativeBackground::bind(db.clone(), Arc::new(cfg.clone()), floors())
                .await
                .is_err()
        );
        let mut bad = floors();
        bad.voice = Some(1);
        assert!(
            PreparedNativeBackground::bind(db.clone(), Arc::new(cfg.clone()), bad)
                .await
                .is_err()
        );
        let mut good = floors();
        good.voice = Some(0);
        let mut bad_cfg = cfg.clone();
        bad_cfg.voice.asr_model.clear();
        let mut valid_floor = floors();
        valid_floor.voice = Some(0);
        assert!(
            PreparedNativeBackground::bind(db.clone(), Arc::new(bad_cfg), valid_floor)
                .await
                .is_err()
        );
        (
            PreparedNativeBackground::bind(db, Arc::new(cfg), good)
                .await
                .unwrap(),
            true,
        )
    };
    #[cfg(not(feature = "voice"))]
    let group = PreparedNativeBackground::bind(db, Arc::new(cfg), floors())
        .await
        .unwrap();
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap(),
    )
    .set_api_url("http://127.0.0.1:1/".parse().unwrap());
    let health = Arc::new(crate::features::health::HealthRegistry::new());
    let started = group
        .start(bot, Duration::from_millis(10), &health)
        .await
        .unwrap();
    #[cfg(feature = "voice")]
    {
        assert_eq!(started.voice_data.is_some(), expect_voice);
        assert!(
            started
                .voice_data
                .as_ref()
                .unwrap()
                .supports_file_delivery()
        );
        assert_eq!(
            started
                .workers
                .registered_count(WorkerId::VoiceTranscription),
            0
        );
        assert!(
            started
                .unbound_lanes
                .contains(&crate::app::worker_plan::OrdinaryLane::VoiceTranscription)
        );
    }
    assert!(
        !started
            .unbound_lanes
            .contains(&crate::app::worker_plan::OrdinaryLane::PollMaintenance)
    );
    assert_eq!(
        started
            .workers
            .registered_count(WorkerId::LinkedChatRefresh),
        0
    );
    #[cfg(feature = "moderation")]
    {
        assert_eq!(
            started.workers.registered_count(WorkerId::UrlFeedRefresh),
            0
        );
        assert!(started.url_feed_snapshot.read().await.is_none());
    }
    let mut workers = started.workers;
    let queue = started.profile_queue;
    let snapshot = health.snapshot();
    assert!(!snapshot.busy);
    for id in ["turso", "queues", "ask", "voice", "moderation", "qr"] {
        assert_eq!(
            snapshot.checks[id].status,
            crate::features::health::HealthStatus::Healthy,
            "{id}"
        );
    }
    assert!(!snapshot.checks.contains_key("postgres"));
    for (id, count) in [
        (WorkerId::ProfileRefresh, 2),
        (WorkerId::ProfileRefreshReconciler, 1),
        (WorkerId::ChatRetrievalEmbedding, 1),
        (WorkerId::PostHistory, 1),
        (
            WorkerId::AskMemoryExpiry,
            usize::from(cfg!(feature = "ask")),
        ),
        (WorkerId::PollInbox, 1),
    ] {
        assert_eq!(workers.registered_count(id), count);
    }
    tokio::time::timeout(Duration::from_secs(2), workers.shutdown_and_drain())
        .await
        .unwrap();
    assert!(matches!(
        queue.try_enqueue(CHAT, USER),
        crate::features::user_profiles::enrichment::ProfileRefreshEnqueueResult::Closed
    ));

    for (document, history) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut config = matrix_config.clone();
        config.chat_retrieval_embeddings_enabled = document;
        config.rag_enabled = history;
        let config = Arc::new(config);
        let make_floors = || NativeBackgroundFloors {
            messages: 0,
            profile_observations: 51,
            gemma_generation: document.then_some(40),
            history_jobs: history.then_some(0),
            history_entries: history.then_some(0),
            voice: None,
        };
        let mut bad = make_floors();
        bad.gemma_generation = (!document).then_some(40);
        assert!(
            PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), bad)
                .await
                .is_err()
        );
        let mut bad = make_floors();
        bad.history_entries = (!history).then_some(0);
        assert!(
            PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), bad)
                .await
                .is_err()
        );
        let group = PreparedNativeBackground::bind(matrix_db.clone(), config, make_floors())
            .await
            .unwrap();
        let bot = Bot::with_client(
            "123456:fixture",
            reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(1))
                .build()
                .unwrap(),
        )
        .set_api_url("http://127.0.0.1:1/".parse().unwrap());
        let health = Arc::new(crate::features::health::HealthRegistry::new());
        let started = group
            .start(bot, Duration::from_millis(10), &health)
            .await
            .unwrap();
        assert_eq!(
            started
                .workers
                .registered_count(WorkerId::ChatRetrievalEmbedding),
            usize::from(document)
        );
        assert_eq!(
            started.workers.registered_count(WorkerId::PostHistory),
            usize::from(history)
        );
        assert_eq!(
            started.workers.registered_count(WorkerId::AskMemoryExpiry),
            usize::from(cfg!(feature = "ask"))
        );
        assert_eq!(started.workers.registered_count(WorkerId::PollInbox), 1);
        assert_eq!(
            started.workers.registered_count(WorkerId::ProfileRefresh),
            2
        );
        assert_eq!(
            started
                .workers
                .registered_count(WorkerId::ProfileRefreshReconciler),
            1
        );
        let mut workers = started.workers;
        tokio::time::timeout(Duration::from_secs(2), workers.shutdown_and_drain())
            .await
            .unwrap();
    }

    // Actual caller-owned ordinary group; no outside API calls and no
    // changes to the archive, ingress or serving owner.
    {
        use crate::features::jobs::worker::WorkerSupervisor;
        async fn wait_for_shutdown(mut stop: tokio::sync::watch::Receiver<bool>) {
            if !*stop.borrow() {
                let _ = stop.changed().await;
            }
        }
        let floors = || NativeBackgroundFloors {
            messages: 0,
            profile_observations: 51,
            gemma_generation: Some(40),
            history_jobs: Some(0),
            history_entries: Some(0),
            voice: None,
        };
        let bot = || {
            Bot::with_client(
                "123456:fixture",
                reqwest::Client::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(1))
                    .build()
                    .unwrap(),
            )
            .set_api_url("http://127.0.0.1:1/".parse().unwrap())
        };
        let health = Arc::new(crate::features::health::HealthRegistry::new());
        let config = Arc::new(matrix_config.clone());
        let mut supervisor = WorkerSupervisor::new();
        supervisor.spawn(WorkerId::Unknown, wait_for_shutdown);
        let first = PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), floors())
            .await
            .unwrap()
            .register_on(&mut supervisor, bot(), Duration::from_millis(10), &health)
            .await
            .unwrap();
        for (id, count) in [
            (WorkerId::Unknown, 1),
            (WorkerId::PollInbox, 1),
            (WorkerId::ProfileRefresh, 2),
            (WorkerId::ProfileRefreshReconciler, 1),
            (WorkerId::ChatRetrievalEmbedding, 1),
            (WorkerId::PostHistory, 1),
            (
                WorkerId::AskMemoryExpiry,
                usize::from(cfg!(feature = "ask")),
            ),
        ] {
            assert_eq!(supervisor.registered_count(id), count, "{id:?}");
        }
        // Duplicate group refuses before adding a task and drains all siblings.
        let result = PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), floors())
            .await
            .unwrap()
            .register_on(&mut supervisor, bot(), Duration::from_millis(10), &health)
            .await;
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("already registered")
        );
        assert_eq!(supervisor.registered_count(WorkerId::Unknown), 0);
        assert_eq!(supervisor.registered_count(WorkerId::PollInbox), 0);
        assert_eq!(supervisor.registered_count(WorkerId::ProfileRefresh), 0);
        assert!(matches!(
            first.profile_queue.try_enqueue(CHAT, USER),
            crate::features::user_profiles::enrichment::ProfileRefreshEnqueueResult::Closed
        ));
        let result = PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), floors())
            .await
            .unwrap()
            .register_on(&mut supervisor, bot(), Duration::from_millis(10), &health)
            .await;
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("already stopping")
        );
        for conflict in [
            WorkerId::PollInbox,
            WorkerId::ProfileRefresh,
            WorkerId::AskMemoryExpiry,
        ] {
            let mut supervisor = WorkerSupervisor::new();
            supervisor.spawn(conflict, wait_for_shutdown);
            let result =
                PreparedNativeBackground::bind(matrix_db.clone(), config.clone(), floors())
                    .await
                    .unwrap()
                    .register_on(&mut supervisor, bot(), Duration::from_millis(10), &health)
                    .await;
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains(conflict.as_str())
            );
            assert_eq!(supervisor.registered_count(conflict), 0);
            assert_eq!(
                supervisor.registered_count(WorkerId::ProfileRefreshReconciler),
                0
            );
        }
    }

    #[cfg(feature = "moderation")]
    {
        use axum::{Json, Router, body::Bytes, routing::post};
        use std::sync::Mutex;
        const SOURCE: i64 = -10071001;
        let mut config = matrix_config.clone();
        config.community.first_comment.enabled = true;
        config.community.first_comment.routes = vec![crate::config_file::FirstCommentRoute {
            source_channel_id: SOURCE,
            discussion_chat: "main".into(),
            post_signature_marker: "fixture".into(),
            post_signature_aliases: vec![],
            blocked_post_terms: vec![],
            invite_label: "fixture".into(),
            invite_url_env: None,
            prompt_profile: None,
        }];
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
        let floors = || NativeBackgroundFloors {
            messages: 0,
            profile_observations: 51,
            gemma_generation: Some(40),
            history_jobs: Some(0),
            history_entries: Some(0),
            voice: None,
        };
        conn.execute("INSERT INTO telegram_linked_chat_cache(source_channel_id,linked_chat_id,observed_at,checked_at) VALUES(?1,?2,'not-a-timestamp','not-a-timestamp')", (SOURCE, CHAT)).await.unwrap();
        // Disabled never binds linked repository; corrupt timestamp would
        // reject its exact constructor.
        let disabled =
            PreparedNativeBackground::bind(matrix_db.clone(), Arc::new(config.clone()), floors())
                .await
                .unwrap();
        drop(disabled);
        config.community.moderation.enabled = true;
        assert!(
            PreparedNativeBackground::bind(matrix_db.clone(), Arc::new(config.clone()), floors())
                .await
                .is_err()
        );
        conn.execute(
            "DELETE FROM telegram_linked_chat_cache WHERE source_channel_id=?1",
            (SOURCE,),
        )
        .await
        .unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let requests = calls.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(post(move |body: Bytes| {
                let requests = requests.clone();
                async move {
                    let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let id = request["chat_id"].as_i64().unwrap();
                    requests.lock().unwrap().push(id);
                    let gifts = json!({"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false});
                    let result = if id == SOURCE {
                        json!({"id":SOURCE,"type":"channel","title":"Synthetic source","username":"fixture_source","linked_chat_id":CHAT,"max_reaction_count":0,"accepted_gift_types":gifts})
                    } else {
                        assert_eq!(id, CHAT);
                        json!({"id":CHAT,"type":"supergroup","title":"Synthetic discussion","username":"fixture_discussion","max_reaction_count":0,"accepted_gift_types":gifts})
                    };
                    Json(json!({"ok":true,"result":result}))
                }
            }))).await.unwrap();
        });
        let bot = Bot::with_client(
            "123456:fixture",
            reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
        )
        .set_api_url(format!("http://{addr}/").parse().unwrap());
        config.community.moderation.url_feed_enabled = true;
        config.community.moderation.url_feed_refresh_seconds = 3600;
        config.community.moderation.url_feed_max_age_seconds = 3600;
        config.community.chats.get_mut("main").unwrap().moderation = true;
        config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
        let mut bad = config.clone();
        bad.community.moderation.url_feed_refresh_seconds = 0;
        assert!(
            PreparedNativeBackground::bind(matrix_db.clone(), Arc::new(bad), floors())
                .await
                .is_err()
        );
        let enabled = PreparedNativeBackground::bind(matrix_db.clone(), Arc::new(config), floors())
            .await
            .unwrap();
        let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = fetches.clone();
        let started = enabled
            .start_with_test_feed(
                bot,
                Duration::from_millis(10),
                &Arc::new(crate::features::health::HealthRegistry::new()),
                move || {
                    use crate::features::url_feeds::{FeedSnapshot, MatchScope};
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    std::future::ready(
                        FeedSnapshot::from_lines(
                            "fixture",
                            "MIT",
                            "fixture-revision",
                            100,
                            3600,
                            MatchScope::ExactUrl,
                            "https://bad.example/path",
                        )
                        .map_err(anyhow::Error::msg),
                    )
                },
            )
            .await
            .unwrap();
        assert_eq!(
            started
                .workers
                .registered_count(WorkerId::LinkedChatRefresh),
            1
        );
        assert_eq!(
            started.workers.registered_count(WorkerId::UrlFeedRefresh),
            1
        );
        assert!(
            !started
                .unbound_lanes
                .contains(&crate::app::worker_plan::OrdinaryLane::UrlFeed)
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(snapshot) = started.url_feed_snapshot.read().await.as_ref() {
                    assert_eq!(snapshot.revision, "fixture-revision");
                    assert!(snapshot.lookup("https://bad.example/path", 101).is_some());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fetches.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(*calls.lock().unwrap(), vec![SOURCE, CHAT]);
        let mut rows = conn
            .query(
                "SELECT linked_chat_id FROM telegram_linked_chat_cache WHERE source_channel_id=?1",
                (SOURCE,),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            CHAT
        );
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        let mut workers = started.workers;
        tokio::time::timeout(Duration::from_secs(2), workers.shutdown_and_drain())
            .await
            .unwrap();
        server.abort();
    }
}
