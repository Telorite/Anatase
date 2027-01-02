//! Keep process stop observation in the same task as the dispatch future.

use std::future::Future;
use teloxide::dispatching::ShutdownToken;

pub(super) async fn dispatch_until_stop(
    dispatch: impl Future<Output = ()>,
    token: ShutdownToken,
    stop: impl Future<Output = ()>,
) {
    tokio::pin!(dispatch);
    tokio::select! {
        biased;
        () = stop => {
            tracing::info!("Process stop requested, shutting down the dispatcher...");
            // Both futures are polled exclusively here. An idle token means
            // setup has not begun dispatching and dropping that future is safe;
            // there cannot be a concurrent transition to running between this
            // check and the drop. Never cancel a running dispatch: finish its
            // graceful listener and handler drain instead.
            if let Ok(done) = token.shutdown() {
                dispatch.await;
                done.await;
            }
        }
        () = &mut dispatch => {}
    }
}

pub(super) async fn process_stop() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::SignalKind;
        tokio::select! {
            () = unix_stop(SignalKind::terminate()) => {},
            () = unix_stop(SignalKind::interrupt()) => {},
        }
    }
    #[cfg(not(unix))]
    if let Err(err) = tokio::signal::ctrl_c().await {
        tracing::warn!(%err, "could not install interrupt handler");
        std::future::pending::<()>().await;
    }
}

#[cfg(unix)]
async fn unix_stop(kind: tokio::signal::unix::SignalKind) {
    match tokio::signal::unix::signal(kind) {
        Ok(mut signal) => {
            if signal.recv().await.is_some() {
                return;
            }
            tracing::warn!(?kind, "process signal stream closed");
        }
        Err(err) => tracing::warn!(%err, ?kind, "could not install process signal handler"),
    }
    std::future::pending::<()>().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::{Request, State},
        response::Json,
    };
    use serde_json::{Value, json};
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use teloxide::{Bot, dispatching::Dispatcher, prelude::*};
    use tokio::sync::{Notify, oneshot};

    const BOUND: Duration = Duration::from_secs(3);

    #[derive(Default)]
    struct Mock {
        get_me_entered: Notify,
        resume_get_me: Notify,
        hold_get_me: bool,
        webhook_entered: Notify,
        hold_webhook: bool,
        updates: AtomicUsize,
        update_handling: Notify,
        resume_update: Notify,
        processed: AtomicUsize,
    }

    async fn api(State(state): State<Arc<Mock>>, request: Request) -> Json<Value> {
        let method = request
            .uri()
            .path()
            .rsplit('/')
            .next()
            .unwrap()
            .to_ascii_lowercase();
        let result = match method.as_str() {
            "getwebhookinfo" => {
                state.webhook_entered.notify_one();
                if state.hold_webhook {
                    std::future::pending::<()>().await;
                }
                json!({"url":"", "has_custom_certificate":false, "pending_update_count":0})
            }
            "getme" => {
                state.get_me_entered.notify_one();
                if state.hold_get_me {
                    state.resume_get_me.notified().await;
                }
                json!({"id":123,"is_bot":true,"first_name":"fixture","username":"fixture_bot","can_join_groups":true,"can_read_all_group_messages":true,"supports_inline_queries":false,"needs_inline_query_location":false,"can_connect_to_business":false,"supports_guest_queries":false,"supports_join_request_queries":false,"has_topics_enabled":false,"allows_users_to_create_topics":false,"has_topic_sidebar":false,"can_manage_bots":false,"has_main_web_app":false})
            }
            "getupdates" => {
                let n = state.updates.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json!([{"update_id":1,"message":{"message_id":1,"date":1700000000,"chat":{"id":123,"type":"private","first_name":"fixture"},"from":{"id":321,"is_bot":false,"first_name":"fixture"},"text":"fixture"}}])
                } else {
                    // A long-poll reply can be slow; the shutdown poll itself
                    // completes immediately. No real Telegram or database.
                    let bytes = axum::body::to_bytes(request.into_body(), 4096)
                        .await
                        .unwrap();
                    let params: Value = serde_json::from_slice(&bytes).unwrap();
                    if params.get("timeout").and_then(Value::as_u64) != Some(0) {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    json!([])
                }
            }
            _ => panic!("unexpected mock method {method}"),
        };
        Json(json!({"ok":true,"result":result}))
    }

    async fn fixture(state: Arc<Mock>) -> (Bot, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().fallback(api).with_state(state);
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let bot =
            Bot::new("fixture-token").set_api_url(format!("http://{address}/").parse().unwrap());
        (bot, server)
    }

    fn dispatcher(
        bot: Bot,
        state: Arc<Mock>,
    ) -> Dispatcher<Bot, teloxide::RequestError, teloxide::dispatching::DefaultKey> {
        Dispatcher::builder(
            bot,
            Update::filter_message().endpoint(move || {
                let state = Arc::clone(&state);
                async move {
                    state.update_handling.notify_one();
                    state.resume_update.notified().await;
                    state.processed.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), teloxide::RequestError>(())
                }
            }),
        )
        .build()
    }

    #[tokio::test]
    async fn stop_during_dispatch_setup_never_begins_polling() {
        let state = Arc::new(Mock {
            hold_get_me: true,
            ..Mock::default()
        });
        let (bot, server) = fixture(Arc::clone(&state)).await;
        let mut dispatcher = dispatcher(bot, Arc::clone(&state));
        let token = dispatcher.shutdown_token();
        let (send, receive) = oneshot::channel();
        let task = tokio::spawn(async move {
            dispatch_until_stop(dispatcher.dispatch(), token, async {
                receive.await.unwrap();
            })
            .await;
        });
        tokio::time::timeout(BOUND, state.get_me_entered.notified())
            .await
            .unwrap();
        send.send(()).unwrap();
        // A stop while the setup response is withheld must finish without
        // waiting for Telegram or needing a second stop request.
        tokio::time::timeout(BOUND, task)
            .await
            .expect("single stop must finish while setup is pending")
            .unwrap();
        state.resume_get_me.notify_one();
        assert_eq!(state.updates.load(Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn stop_during_webhook_setup_never_begins_polling() {
        let state = Arc::new(Mock {
            hold_webhook: true,
            ..Mock::default()
        });
        let (bot, server) = fixture(Arc::clone(&state)).await;
        let mut dispatcher = dispatcher(bot, Arc::clone(&state));
        let token = dispatcher.shutdown_token();
        let (send, receive) = oneshot::channel();
        let task = tokio::spawn(async move {
            dispatch_until_stop(dispatcher.dispatch(), token, async {
                receive.await.unwrap();
            })
            .await;
        });
        tokio::time::timeout(BOUND, state.webhook_entered.notified())
            .await
            .unwrap();
        send.send(()).unwrap();
        tokio::time::timeout(BOUND, task)
            .await
            .expect("single stop must finish while webhook setup is pending")
            .unwrap();
        assert_eq!(state.updates.load(Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn already_requested_stop_does_not_poll_dispatch() {
        let state = Arc::new(Mock::default());
        let (bot, server) = fixture(Arc::clone(&state)).await;
        let mut dispatcher = dispatcher(bot, Arc::clone(&state));
        let token = dispatcher.shutdown_token();
        let entered = Arc::new(AtomicUsize::new(0));
        let entered_probe = Arc::clone(&entered);
        dispatch_until_stop(
            async move {
                entered_probe.fetch_add(1, Ordering::SeqCst);
                dispatcher.dispatch().await;
            },
            token,
            std::future::ready(()),
        )
        .await;
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        assert_eq!(state.updates.load(Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn stop_after_polling_drains_the_accepted_handler() {
        let state = Arc::new(Mock::default());
        let (bot, server) = fixture(Arc::clone(&state)).await;
        let mut dispatcher = dispatcher(bot, Arc::clone(&state));
        let token = dispatcher.shutdown_token();
        let (send, receive) = oneshot::channel();
        let mut task = tokio::spawn(async move {
            dispatch_until_stop(dispatcher.dispatch(), token, async {
                receive.await.unwrap();
            })
            .await;
        });
        tokio::time::timeout(BOUND, state.update_handling.notified())
            .await
            .unwrap();
        send.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut task)
                .await
                .is_err(),
            "running dispatch must not cancel an admitted handler"
        );
        state.resume_update.notify_one();
        tokio::time::timeout(BOUND, task)
            .await
            .expect("running dispatch must drain")
            .unwrap();
        assert_eq!(state.processed.load(Ordering::SeqCst), 1);
        assert!(state.updates.load(Ordering::SeqCst) >= 1);
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "started by the parent signal regression in a dedicated child"]
    async fn process_stop_child() {
        assert_eq!(std::env::var("ANATASE_TEST_STOP_CHILD").as_deref(), Ok("1"));
        let state = Arc::new(Mock {
            hold_get_me: true,
            ..Mock::default()
        });
        let (bot, server) = fixture(Arc::clone(&state)).await;
        let mut dispatcher = dispatcher(bot, Arc::clone(&state));
        let token = dispatcher.shutdown_token();
        let task = tokio::spawn(async move {
            dispatch_until_stop(dispatcher.dispatch(), token, process_stop()).await;
        });
        tokio::time::timeout(BOUND, state.get_me_entered.notified())
            .await
            .unwrap();
        println!("STOP_FIXTURE_READY");
        std::io::Write::flush(&mut std::io::stdout()).unwrap();
        tokio::time::timeout(BOUND, task)
            .await
            .expect("single OS signal must cancel setup")
            .unwrap();
        assert_eq!(state.updates.load(Ordering::SeqCst), 0);
        println!("STOP_FIXTURE_DRAINED");
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn live_process_signals_stop_pending_dispatch_setup() {
        use std::process::Stdio;
        use tokio::{
            io::{AsyncBufReadExt, BufReader},
            process::Command,
        };

        for signal in ["TERM", "INT"] {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "app::shutdown::tests::process_stop_child",
                    "--ignored",
                    "--exact",
                    "--nocapture",
                ])
                .env("ANATASE_TEST_STOP_CHILD", "1")
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let pid = child.id().unwrap();
            let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
            tokio::time::timeout(BOUND, async {
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.contains("STOP_FIXTURE_READY") {
                        return;
                    }
                }
                panic!("child exited before setup barrier");
            })
            .await
            .unwrap();
            // Signal only the dedicated child created by this test, after it
            // confirms the loopback getMe barrier and signal registration.
            assert!(
                Command::new("kill")
                    .args(["-s", signal, &pid.to_string()])
                    .status()
                    .await
                    .unwrap()
                    .success()
            );
            let drained = tokio::time::timeout(BOUND, async {
                let mut drained = false;
                while let Some(line) = lines.next_line().await.unwrap() {
                    drained |= line.contains("STOP_FIXTURE_DRAINED");
                }
                drained
            })
            .await
            .unwrap();
            let status = tokio::time::timeout(BOUND, child.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(
                status.success() && drained,
                "{signal}: child did not exit cleanly after one signal"
            );
        }
    }
}
