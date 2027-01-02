//! Shared test-only text request decoding for the local Telegram wire fixtures.
use axum::http::HeaderMap;
use serde_json::{Value, json};

// Text-only Telegram fixture; the real client selects multipart for
// editMessageText because its payload type includes rich-media variants.
// Validate exact framing, reject uploaded files, preserve nested JSON fields.
pub(crate) fn fixture_request(headers: &HeaderMap, body: &[u8]) -> Value {
    if body.is_empty() {
        return json!({});
    }
    let content_type = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .expect("fixture request content type");
    if content_type.starts_with("application/json") {
        return serde_json::from_slice(body).expect("fixture Telegram JSON");
    }
    let text = std::str::from_utf8(body).expect("fixture text form");
    let mut fields = serde_json::Map::new();
    let mut store = |name: &str, value: &str| {
        let value = match name {
            "chat_id" | "message_id" | "user_id" | "reply_parameters" | "reply_markup" => {
                serde_json::from_str(value).expect("fixture structured field")
            }
            _ => Value::String(value.to_owned()),
        };
        assert!(fields.insert(name.to_owned(), value).is_none());
    };
    if content_type.starts_with("application/x-www-form-urlencoded") {
        for (name, value) in url::form_urlencoded::parse(body) {
            store(&name, &value);
        }
    } else {
        let boundary = content_type
            .strip_prefix("multipart/form-data; boundary=")
            .expect("fixture text multipart content type")
            .trim_matches('"');
        let marker = format!("--{boundary}");
        let mut parts = text.split(&marker);
        assert_eq!(parts.next(), Some(""));
        for part in parts {
            if part == "--\r\n" || part == "--" {
                break;
            }
            let (header, value) = part
                .strip_prefix("\r\n")
                .unwrap()
                .split_once("\r\n\r\n")
                .unwrap();
            assert!(!header.contains("filename="));
            let name = header
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-disposition")
                        .then(|| value.split_once("name=\"")?.1.split_once('"').map(|x| x.0))?
                })
                .expect("fixture form field name");
            store(name, value.strip_suffix("\r\n").unwrap());
        }
    }
    Value::Object(fields)
}
