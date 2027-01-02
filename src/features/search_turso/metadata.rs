//! Reviewed public-message facts from the audited source snapshot. Never store
//! raw Telegram JSON, provider responses, ASR raw transcripts, file IDs, or
//! private notes. The capability is pinned separately from the legacy index.
use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use turso::Connection;

use crate::features::chat_read_api::{service, types::MessageSearchRequest};

pub(crate) const CAPABILITY: &str = "offline_public_metadata_v1";
// The stored bits are false for deleted/spam/unowned tombstones. A visible
// textless message has no searchable bit but still retains author/flags.
// Keep this identical at every native public read boundary.
pub(super) const PUBLIC_VISIBLE: &str = "(?INCLUDE OR NOT (public_is_forwarded=1 OR public_is_automatic_forward=1)) AND (public_ordinary_author=1 OR (?INCLUDE AND (public_is_forwarded=1 OR public_is_automatic_forward=1)))";
/// Media flag order is exactly `service::media_flags` (photo through live photo).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublicFacts {
    pub searchable: bool,
    pub ordinary_author: bool,
    pub forwarded: bool,
    pub automatic_forward: bool,
    pub has_links: bool,
    pub media: [bool; 9],
    pub original_text: Option<String>,
    pub transcript: Option<String>,
    pub username: Option<String>,
    pub via_bot_id: Option<i64>,
    pub forwarded_from: Option<String>,
}

impl PublicFacts {
    pub(super) fn matches_filters(&self, request: &MessageSearchRequest) -> bool {
        self.matches_visibility_and_filters(request, true)
    }

    pub(super) fn matches_visibility_and_filters(
        &self,
        request: &MessageSearchRequest,
        require_searchable: bool,
    ) -> bool {
        let flags = [
            (request.is_forwarded, self.forwarded),
            (request.is_automatic_forward, self.automatic_forward),
            (request.has_links, self.has_links),
            (request.has_media, self.media.iter().any(|flag| *flag)),
            (request.has_photo, self.media[0]),
            (request.has_video, self.media[1]),
            (request.has_document, self.media[2]),
            (request.has_audio, self.media[3]),
            (request.has_voice, self.media[4]),
            (request.has_sticker, self.media[5]),
            (request.has_animation, self.media[6]),
            (request.has_video_note, self.media[7]),
            (request.has_live_photo, self.media[8]),
        ];
        (!require_searchable || self.searchable)
            && (self.ordinary_author
                || (request.include_forwards && (self.forwarded || self.automatic_forward)))
            && (request.include_forwards || !(self.forwarded || self.automatic_forward))
            && flags
                .iter()
                .all(|(expected, actual)| expected.is_none_or(|value| value == *actual))
    }

    pub(super) fn body(&self) -> String {
        // Match PostgreSQL concat_ws(' ', m.text, transcript.cleaned_text):
        // absent differs from empty; only null values are skipped.
        [self.original_text.as_deref(), self.transcript.as_deref()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(" ")
    }

    pub(super) async fn insert(
        &self,
        conn: &Connection,
        logical_key: &str,
        source_seq: i64,
    ) -> anyhow::Result<()> {
        let changed=conn.execute("UPDATE docs SET public_source_seq=?2,public_searchable=?3,public_ordinary_author=?4,public_is_forwarded=?5,public_is_automatic_forward=?6,public_facts=?7 WHERE logical_key=?1 AND source_seq=?2",
            (logical_key,source_seq,i64::from(self.searchable),i64::from(self.ordinary_author),i64::from(self.forwarded),i64::from(self.automatic_forward),serde_json::to_string(self)?)).await?;
        ensure!(
            changed == 1,
            "public metadata doc missing or version mismatch"
        );
        Ok(())
    }
}

pub(super) fn derived_raw_facts(raw: Option<&str>) -> anyhow::Result<([bool; 2], Option<String>)> {
    let value = raw
        .map(serde_json::from_str::<Value>)
        .transpose()
        .context("invalid Telegram raw JSON for reviewed facts")?
        .unwrap_or(Value::Null);
    // Match the reviewed mcp_public.telegram_messages view. Arbitrary
    // fields are never copied. Reject malformed non-scalar author labels.
    let label = |pointer: &str| -> anyhow::Result<Option<String>> {
        match value.pointer(pointer) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(Value::Number(n)) if pointer == "/forwarded_from_id" => Ok(Some(n.to_string())),
            _ => anyhow::bail!("non-scalar Telegram forward author label"),
        }
    };
    let nonempty = |value: Option<String>| value.filter(|s| !s.is_empty());
    let sender_name = [
        label("/forward_origin/sender_user/first_name")?,
        label("/forward_origin/sender_user/last_name")?,
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(" ");
    let labels = [
        label("/forward_origin/sender_user/username")?,
        Some(sender_name),
        label("/forward_origin/sender_chat/username")?,
        label("/forward_origin/sender_chat/title")?,
        label("/forward_origin/chat/username")?,
        label("/forward_origin/chat/title")?,
        label("/forwarded_from")?,
        label("/forwarded_from_id")?,
    ];
    let forwarded_from = labels.into_iter().find_map(nonempty);
    Ok((
        [
            value.get("video_note").is_some_and(Value::is_object),
            value.get("live_photo").is_some_and(Value::is_object),
        ],
        forwarded_from,
    ))
}

pub(super) async fn capability(conn: &Connection) -> anyhow::Result<bool> {
    let mut rows = conn
        .query("SELECT value FROM meta WHERE key=?1", (CAPABILITY,))
        .await?;
    match rows.next().await? {
        None => Ok(false),
        Some(row) => {
            ensure!(
                row.get::<String>(0)? == "1",
                "unsupported public metadata capability version"
            );
            Ok(true)
        }
    }
}

pub(super) async fn gemma2_model(conn: &Connection) -> anyhow::Result<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT value FROM meta WHERE key='offline_gemma2_model'",
            (),
        )
        .await?;
    match rows.next().await? {
        None => Ok(None),
        Some(row) => {
            let model: String = row.get(0)?;
            ensure!(!model.is_empty(), "empty pinned Gemma2 model");
            Ok(Some(model))
        }
    }
}

pub(super) async fn verify(
    conn: &Connection,
    scope_chat_id: i64,
    expected: bool,
) -> anyhow::Result<()> {
    ensure!(
        capability(conn).await? == expected,
        "public metadata capability pin mismatch"
    );
    if expected {
        let mut rows=conn.query("SELECT count(*) FROM docs WHERE chat_id<>?1 OR public_facts IS NULL OR public_source_seq IS NULL OR public_source_seq<>source_seq",(scope_chat_id,)).await?;
        ensure!(
            rows.next()
                .await?
                .context("missing metadata audit count")?
                .get::<i64>(0)?
                == 0,
            "incomplete or foreign public metadata generation"
        );
    }
    Ok(())
}

pub(super) fn preview_text(facts: &PublicFacts) -> String {
    anatase_engine_api::first_chars(
        facts
            .original_text
            .as_deref()
            .unwrap_or("[медиа без текста]"),
        service::MAX_MESSAGE_PREVIEW_CHARS,
    )
}
