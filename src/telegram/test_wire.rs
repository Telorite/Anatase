//! Strict local test-only Bot API request decoder.
use axum::http::HeaderMap;
use serde_json::Value;

// These local rich-message fixtures have no uploaded files. Strict fixture parser
// preserves textual multipart fields and their structured JSON values.
pub(crate) fn wire_body(headers: &HeaderMap, body: &[u8]) -> Value {
    let ty = headers.get("content-type").unwrap().to_str().unwrap();
    if ty.starts_with("application/json") {
        return serde_json::from_slice(body).unwrap();
    }
    let boundary = ty
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap()
        .trim_matches('"');
    let marker = format!("--{boundary}");
    let mut parts = std::str::from_utf8(body).unwrap().split(&marker);
    assert_eq!(parts.next(), Some(""));
    let mut fields = serde_json::Map::new();
    for p in parts {
        if p == "--\r\n" || p == "--" {
            break;
        }
        let (h, v) = p
            .strip_prefix("\r\n")
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap();
        assert!(!h.contains("filename="));
        let name = h
            .split_once("name=\"")
            .unwrap()
            .1
            .split_once('"')
            .unwrap()
            .0;
        let v = v.strip_suffix("\r\n").unwrap();
        let value = if matches!(
            name,
            "chat_id" | "rich_message" | "reply_markup" | "reply_parameters"
        ) {
            serde_json::from_str(v).unwrap()
        } else {
            Value::String(v.to_owned())
        };
        assert!(fields.insert(name.to_owned(), value).is_none());
    }
    Value::Object(fields)
}

/// The local fixture's non-destructive getUpdates queue. Bot API confirms
/// an update when a later request is received whose offset exceeds its ID,
/// not when a response is sent or processed. Returning a batch therefore
/// retains its rows until another request acknowledges them. No negative
/// offset, wall clock, network or real Telegram state is implemented here.
pub(crate) fn retaining_poll_batch(
    pending: &mut Vec<Value>,
    offset: i64,
    limit: usize,
) -> Vec<Value> {
    assert!(offset >= 0 && (1..=100).contains(&limit));
    let id = |update: &Value| {
        let id = update["update_id"].as_i64().expect("synthetic update ID");
        assert!((1..=i64::from(u32::MAX)).contains(&id));
        id
    };
    pending.retain(|update| id(update) >= offset);
    pending.iter().take(limit).cloned().collect()
}

/// Test-only witness for detached HTTP request tasks. Axum/Hyper may turn
/// a handler panic into a failed request while the application worker keeps
/// running. Record and rethrow the original unwind; never swallow it.
#[derive(Clone, Default)]
pub(crate) struct MockRequestProbe {
    requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    panics: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    not_found: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl MockRequestProbe {
    pub(crate) fn instrument(app: axum::Router) -> (axum::Router, Self) {
        use futures_util::FutureExt;
        use std::{panic::AssertUnwindSafe, sync::atomic::Ordering};
        let probe = Self::default();
        let wire = probe.clone();
        let app = app.layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let wire = wire.clone();
                async move {
                    wire.requests.fetch_add(1, Ordering::SeqCst);
                    match AssertUnwindSafe(next.run(request)).catch_unwind().await {
                        Ok(response) => {
                            if response.status() == axum::http::StatusCode::NOT_FOUND {
                                wire.not_found.fetch_add(1, Ordering::SeqCst);
                            }
                            response
                        }
                        Err(payload) => {
                            wire.panics.fetch_add(1, Ordering::SeqCst);
                            std::panic::resume_unwind(payload)
                        }
                    }
                }
            },
        ));
        (app, probe)
    }
    pub(crate) fn assert_clean(&self) {
        use std::sync::atomic::Ordering;
        assert_eq!(
            self.panics.load(Ordering::SeqCst),
            0,
            "local mock handler panicked"
        );
        assert_eq!(
            self.not_found.load(Ordering::SeqCst),
            0,
            "local mock unexpected 404"
        );
    }
    pub(crate) fn requests(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[tokio::test]
async fn mock_probe_rethrows_handler_unwind_and_records_404() {
    use axum::{Router, body::Body, http::Request, routing::get};
    use futures_util::FutureExt;
    use std::{panic::AssertUnwindSafe, sync::atomic::Ordering};
    use tower::ServiceExt;
    async fn panicking() -> &'static str {
        panic!("expected mock probe test panic")
    }
    let (router, probe) =
        MockRequestProbe::instrument(Router::new().route("/panic", get(panicking)));
    let request = |path| Request::builder().uri(path).body(Body::empty()).unwrap();
    let result = AssertUnwindSafe(router.clone().oneshot(request("/panic")))
        .catch_unwind()
        .await;
    assert!(result.is_err());
    assert_eq!(probe.panics.load(Ordering::SeqCst), 1);
    // Explicit 404 response so the middleware is on the matched route.
    let (router, unknown) = MockRequestProbe::instrument(Router::new().route(
        "/missing",
        get(|| async { axum::http::StatusCode::NOT_FOUND }),
    ));
    let response = router.oneshot(request("/missing")).await.unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
    assert_eq!(unknown.not_found.load(Ordering::SeqCst), 1);
    assert_eq!(probe.requests(), 1);
    assert_eq!(unknown.requests(), 1);
}

mod polling_queue_tests {
    use super::*;
    use serde_json::json;

    fn updates(ids: &[i64]) -> Vec<Value> {
        ids.iter().map(|id| json!({"update_id": id})).collect()
    }

    #[test]
    fn mock_poll_received_ack_retains_unacknowledged_response_on_retry() {
        let mut pending = updates(&[2, 5, 9]);
        let response = retaining_poll_batch(&mut pending, 0, 2);
        assert_eq!(response, updates(&[2, 5]));
        assert_eq!(pending, updates(&[2, 5, 9]));
        // Suppose the first gapped batch is durably accepted. A following
        // request acknowledges those IDs even if its response is lost.
        let lost = retaining_poll_batch(&mut pending, 6, 100);
        assert_eq!(lost, updates(&[9]));
        assert_eq!(pending, updates(&[9]));
        drop(lost);
        assert_eq!(retaining_poll_batch(&mut pending, 6, 100), updates(&[9]));
        // A fresh restart with no positive offset still sees the previously
        // unacknowledged update, not the acknowledged earlier IDs. This is
        // server queue behavior, not an actual handler deduplication proof.
        assert_eq!(retaining_poll_batch(&mut pending, 0, 100), updates(&[9]));
        // Final ACK request uses limit=1. A newer returned item remains
        // pending even if a stopping listener discards that response.
        pending.extend(updates(&[12]));
        assert_eq!(retaining_poll_batch(&mut pending, 10, 1), updates(&[12]));
        assert_eq!(pending, updates(&[12]));
        assert_eq!(retaining_poll_batch(&mut pending, 0, 100), updates(&[12]));
        assert!(retaining_poll_batch(&mut pending, 13, 1).is_empty());
        assert!(pending.is_empty());
    }

    #[test]
    fn mock_poll_epoch_reset_stale_offset_discards_before_response_validation() {
        // Telegram may choose a new update ID after a week without updates.
        // These synthetic lower IDs model the *possibility* of a new epoch;
        // the fixture does not assert Telegram must choose a lower value.
        let mut reset = updates(&[3]);
        let mut fresh = reset.clone();
        // A returned batch cannot reveal a row that was already confirmed
        // by receipt of a stale positive offset. Rejecting that response or
        // retrying a fresh offset does not restore the discarded row.
        assert!(retaining_poll_batch(&mut reset, 20, 1).is_empty());
        assert!(reset.is_empty());
        assert!(retaining_poll_batch(&mut reset, 0, 100).is_empty());
        // Control: a conservative fresh request before crossing an unknown
        // epoch sees the row and does not acknowledge it yet. The actual
        // listener policy to maintain this invariant remains unqualified.
        assert_eq!(retaining_poll_batch(&mut fresh, 0, 100), updates(&[3]));
        assert_eq!(fresh, updates(&[3]));
    }
}
