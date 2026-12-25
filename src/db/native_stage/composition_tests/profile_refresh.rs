//! Exact independent full imported fixture. No V8 projection, no queue or
//! startup admission. Real local HTTP wire plus atomic native writer.
use super::*;
use crate::{
    db::telegram::profile_refresh_native::AuditedProfileProbe,
    features::user_profiles::service::fetch_selected_profile_details,
};
use axum::{
    Json as AxumJson, Router,
    http::{StatusCode, Uri},
    response::IntoResponse,
    routing::post,
};
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

#[test]
#[ignore = "requires independently audited full empty-RAG fixture and local Telegram wire"]
fn actual_independent_author_profile_refresh_and_public_ids() {
    run_on_stack(run);
}

async fn run() {
    let source = rag_empty::empty_inputs();
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("full-profile.db");
    copy_pair(&source.activated, &copy);
    let native = database(&copy).await;
    let repo = AuditedProfileProbe::from_exact_empty_rag_fixture(native.clone(), CHAT)
        .await
        .unwrap();
    let conn = native.connect().unwrap();
    let now = Utc::now();
    assert!(repo.begin(7104, now).await.unwrap().is_none());
    assert!(repo.begin(999999, now).await.is_err());
    let control = Arc::new(AtomicU8::new(0));
    let script = control.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(post(move |uri:Uri| {
            let mode=script.load(Ordering::SeqCst);
            async move {
                let method=uri.path().rsplit('/').next().unwrap().to_ascii_lowercase();
                if mode==1 || (mode==0 && method=="getuserpersonalchatmessages") {
                    return (StatusCode::INTERNAL_SERVER_ERROR, AxumJson(json!({"ok":false,"error_code":500,"description":"synthetic upstream failure"}))).into_response();
                }
                let result=match method.as_str() {
                    "getchat"=>json!({
                        "id":if mode==3 {7002} else {7001},
                        "type":"private",
                        "first_name":"Native fixture",
                        "username":if mode==2 {"native_new"} else {"native_fixture"},
                        "active_usernames":["native_alias"],
                        "bio":"synthetic biography",
                        "max_reaction_count":0,
                        "accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}
                    }),
                    "getuserprofilephotos"=>json!({"total_count":0,"photos":[]}),
                    "getuserpersonalchatmessages"=>json!([]),
                    _=>panic!("unexpected profile wire method {method}"),
                };
                AxumJson(json!({"ok":true,"result":result})).into_response()
            }
        }))).await.unwrap();
    });
    let bot = Bot::with_client(
        "123456:AUTHOR_FIXTURE",
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());
    let token = repo.begin(7001, now).await.unwrap().unwrap();
    let stale = repo.begin(7001, now).await.unwrap().unwrap();
    let details = fetch_selected_profile_details(&bot, 7001).await.unwrap();
    assert!(details.chat_fetched && details.photos_fetched);
    assert!(details.personal_channel_refreshed_at.is_none());
    repo.finish(token, details, now).await.unwrap();
    assert!(repo.fail(stale, "stale error", now).await.is_err());
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7001 AND username='native_fixture' AND bio='synthetic biography' AND profile_photo_count=0 AND profile_refresh_error IS NULL AND personal_channel_refreshed_at IS NULL",()).await,1);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=7001 AND observation_id=51 AND username_normalized='native_fixture'",()).await,1);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=7001 AND peer_type='user' AND is_active=1 AND source='profile_refresh'",()).await,2);
    let later = now + chrono::Duration::seconds(1);
    let token = repo.begin(7001, later).await.unwrap().unwrap();
    repo.finish(
        token,
        fetch_selected_profile_details(&bot, 7001).await.unwrap(),
        later,
    )
    .await
    .unwrap();
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=7001 AND username_normalized='native_fixture' AND observation_id=51",()).await,1);
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM telegram_profile_identity_observations",
            ()
        )
        .await,
        4
    );

    control.store(3, Ordering::SeqCst);
    assert!(fetch_selected_profile_details(&bot, 7001).await.is_err());
    control.store(1, Ordering::SeqCst);
    let token = repo.begin(7001, later).await.unwrap().unwrap();
    let error = fetch_selected_profile_details(&bot, 7001)
        .await
        .err()
        .unwrap();
    repo.fail(token, &error.to_string(), later).await.unwrap();
    assert!(
        repo.begin(7001, later + chrono::Duration::seconds(59))
            .await
            .unwrap()
            .is_none()
    );
    let due = later + chrono::Duration::seconds(60);
    let token = repo.begin(7001, due).await.unwrap().unwrap();
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7001 AND profile_refresh_failure_count=1 AND username='native_fixture'",()).await,1);
    control.store(2, Ordering::SeqCst);
    repo.finish(
        token,
        fetch_selected_profile_details(&bot, 7001).await.unwrap(),
        due,
    )
    .await
    .unwrap();
    assert!(repo.begin(7001, due).await.unwrap().is_none());
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_user_profiles WHERE telegram_user_id=7001 AND username='native_new' AND profile_refresh_failure_count=0 AND profile_refresh_retry_at IS NULL AND profile_refresh_error IS NULL AND personal_channel_refreshed_at IS NOT NULL",()).await,1);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_profile_identity_observations WHERE telegram_user_id=7001 AND observation_id>51 AND username_normalized='native_new'",()).await,1);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=7001 AND username_normalized='native_fixture' AND is_active=1",()).await,0);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_username_aliases WHERE telegram_peer_id=7001 AND username_normalized='native_new' AND is_active=1",()).await,1);
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_profile_identity_observations WHERE observation_id IN (1,2,50)",()).await,3);
    conn.execute("CREATE TABLE unrelated_profile_drift(id INTEGER)", ())
        .await
        .unwrap();
    assert!(repo.begin(7001, due).await.is_err());
    server.abort();
    rag_empty::audit_files(&source.receipt_path, &source.receipt);
}
