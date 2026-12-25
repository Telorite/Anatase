use super::super::answer_store::embedded::ensure_foreign_keys;
use super::super::inbox_store::embedded::Transaction;
use super::*;
use crate::db::turso_time::canonical_timestamp;

/// The archive owns the message table. Initialize the private option event
/// relation only after validating required parent projection columns.
pub async fn init(conn: &turso::Connection) -> Result<()> {
    super::super::answer_store::embedded::init(conn).await?;
    super::super::inbox_store::embedded::init(conn).await?;
    let mut rows = conn
        .query(
            "SELECT poll_options,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at,
        text,updated_at FROM telegram_messages LIMIT 0",
            (),
        )
        .await?;
    anyhow::ensure!(
        rows.next().await?.is_none(),
        "unexpected archive projection shape"
    );
    drop(rows);
    conn.execute("CREATE TABLE IF NOT EXISTS telegram_poll_option_events (
        chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,persistent_id TEXT NOT NULL,service_id INTEGER NOT NULL,
        update_id INTEGER,option_data TEXT,PRIMARY KEY(chat_id,message_id,persistent_id),
        FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
    )",()).await?;
    let expected = [
        ("chat_id", "INTEGER", 1, 1),
        ("message_id", "INTEGER", 1, 2),
        ("persistent_id", "TEXT", 1, 3),
        ("service_id", "INTEGER", 1, 0),
        ("update_id", "INTEGER", 0, 0),
        ("option_data", "TEXT", 0, 0),
    ];
    let mut rows = conn
        .query("PRAGMA table_info(telegram_poll_option_events)", ())
        .await?;
    for (name, ty, notnull, pk) in expected {
        let r = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("incompatible poll option schema"))?;
        anyhow::ensure!(
            r.get::<String>(1)? == name
                && r.get::<String>(2)?.eq_ignore_ascii_case(ty)
                && r.get::<i64>(3)? == notnull
                && r.get::<i64>(5)? == pk,
            "incompatible poll option schema"
        );
    }
    anyhow::ensure!(
        rows.next().await?.is_none(),
        "incompatible poll option schema"
    );
    drop(rows);
    let mut links = Vec::new();
    let mut rows = conn
        .query("PRAGMA foreign_key_list(telegram_poll_option_events)", ())
        .await?;
    while let Some(r) = rows.next().await? {
        links.push((
            r.get::<i64>(0)?,
            r.get::<String>(2)?,
            r.get::<String>(3)?,
            r.get::<String>(4)?,
            r.get::<String>(6)?,
        ));
    }
    links.sort();
    anyhow::ensure!(
        links
            == vec![
                (
                    0,
                    "telegram_messages".into(),
                    "chat_id".into(),
                    "chat_id".into(),
                    "CASCADE".into()
                ),
                (
                    0,
                    "telegram_messages".into(),
                    "message_id".into(),
                    "message_id".into(),
                    "CASCADE".into()
                )
            ],
        "poll option foreign key missing or incompatible"
    );
    drop(rows);
    let mut rows = conn
        .query("PRAGMA foreign_key_check(telegram_poll_option_events)", ())
        .await?;
    anyhow::ensure!(
        rows.next().await?.is_none(),
        "poll option foreign key violation"
    );
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT option_data FROM telegram_poll_option_events WHERE option_data IS NOT NULL",
            (),
        )
        .await?;
    while let Some(r) = rows.next().await? {
        serde_json::from_str::<Value>(&r.get::<String>(0)?)?;
    }
    Ok(())
}

fn original_options(poll: &Value) -> &[Value] {
    poll.get("options")
        .and_then(Value::as_array)
        .or_else(|| poll.get("answers").and_then(Value::as_array))
        .map_or(&[], Vec::as_slice)
}
fn field_text(value: &Value, key: &str) -> Option<String> {
    match value.get(key)? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}
/// Mirrors public.telegram_poll_text: nullable question/description/option
/// elements are skipped; an explicitly empty string remains an element.
pub(crate) fn poll_text(poll: &Value, overlay: Option<&Value>) -> String {
    let options = overlay
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_else(|| original_options(poll));
    let mut parts: Vec<String> = [
        field_text(poll, "question"),
        field_text(poll, "description"),
    ]
    .into_iter()
    .flatten()
    .collect();
    let texts: Vec<_> = options
        .iter()
        .filter_map(|o| field_text(o, "text").or_else(|| field_text(o, "option")))
        .collect();
    if !texts.is_empty() {
        parts.push(texts.join("\n"));
    }
    parts.join("\n")
}

/// Keep the wire snapshot's original order and data, remove tombstones,
/// append only new identities in service-message order. Never synthesize
/// voter_count; answer deltas don't touch the snapshot.
fn overlay(poll: &Value, events: Vec<(String, Option<Value>)>) -> Value {
    let old = original_options(poll);
    let mut merged = Vec::new();
    for item in old {
        let removed = field_text(item, "persistent_id").is_some_and(|id| {
            events
                .iter()
                .any(|(key, data)| key == &id && data.is_none())
        });
        if !removed {
            merged.push(item.clone());
        }
    }
    for (id, data) in events {
        if let Some(data) = data {
            if !old
                .iter()
                .any(|item| field_text(item, "persistent_id").as_deref() == Some(id.as_str()))
            {
                merged.push(data);
            }
        }
    }
    Value::Array(merged)
}

async fn parent_raw(
    store: &Transaction<'_, '_>,
    chat: i64,
    message: i32,
) -> Result<(Value, Option<Value>)> {
    let mut rows=store.conn.query("SELECT raw_json,poll_options FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
        turso::params![chat,i64::from(message)]).await?;
    let r = rows
        .next()
        .await?
        .ok_or_else(|| anyhow::anyhow!("stored poll parent missing"))?;
    let raw = serde_json::from_str(&r.get::<String>(0)?)?;
    let opts = r
        .get::<Option<String>>(1)?
        .map(|s| serde_json::from_str(&s))
        .transpose()?;
    Ok((raw, opts))
}
async fn refresh_options(store: &Transaction<'_, '_>, chat: i64, message: i32) -> Result<()> {
    let (raw, _) = parent_raw(store, chat, message).await?;
    let poll = raw
        .get("poll")
        .ok_or_else(|| anyhow::anyhow!("stored poll projection missing"))?;
    let mut rows = store
        .conn
        .query(
            "SELECT persistent_id,option_data FROM telegram_poll_option_events
        WHERE chat_id=?1 AND message_id=?2 ORDER BY service_id,persistent_id",
            turso::params![chat, i64::from(message)],
        )
        .await?;
    let mut events = vec![];
    while let Some(r) = rows.next().await? {
        events.push((
            r.get::<String>(0)?,
            r.get::<Option<String>>(1)?
                .map(|s| serde_json::from_str(&s))
                .transpose()?,
        ));
    }
    drop(rows);
    let options = overlay(poll, events);
    let decision_source = store.before_decision_message_change(chat, message).await?;
    let now = canonical_timestamp(store.now);
    let personal_change =
        crate::db::personal_words::before(store.conn, store.personal_words, chat, message).await?;
    store
        .conn
        .execute(
            "UPDATE telegram_messages SET poll_options=?3,poll_delta_at=?4,text=?5,updated_at=?4
        WHERE chat_id=?1 AND message_id=?2",
            turso::params![
                chat,
                i64::from(message),
                serde_json::to_string(&options)?,
                now,
                poll_text(poll, Some(&options))
            ],
        )
        .await?;
    crate::db::personal_words::after(store.conn, personal_change).await?;
    crate::features::decision_audit::repo::embedded::revocation::after_message_change(
        store.conn,
        decision_source,
        store.now,
    )
    .await?;
    Ok(())
}

impl PollProjectionStore for Transaction<'_, '_> {
    async fn snapshot_targets(&mut self, poll_id: &str) -> Result<Vec<(i64, i32, Option<i64>)>> {
        let mut rows = self
            .conn
            .query(
                "SELECT chat_id,message_id,poll_update_id FROM telegram_messages
            WHERE CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?1 AND deleted_by_bot_at IS NULL
            AND spam_marked_at IS NULL AND NOT is_forwarded ORDER BY chat_id,message_id",
                turso::params![poll_id],
            )
            .await?;
        let mut result = vec![];
        while let Some(r) = rows.next().await? {
            result.push((r.get(0)?, i32::try_from(r.get::<i64>(1)?)?, r.get(2)?));
        }
        Ok(result)
    }
    async fn option_target(
        &mut self,
        chat: i64,
        message: i32,
    ) -> Result<Option<(String, Option<i64>)>> {
        let mut rows=self.conn.query("SELECT CAST(json_extract(raw_json,'$.poll.id') AS TEXT),poll_update_id
            FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND json_extract(raw_json,'$.poll.id') IS NOT NULL
            AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL AND NOT is_forwarded",
            turso::params![chat,i64::from(message)]).await?;
        Ok(rows
            .next()
            .await?
            .map(|r| -> turso::Result<_> { Ok((r.get(0)?, r.get(1)?)) })
            .transpose()?)
    }
    async fn parent_snapshot_is_new(&mut self, chat: i64, message: i32, seq: i64) -> Result<bool> {
        let mut rows = self
            .conn
            .query(
                "SELECT poll_update_id IS NULL OR poll_update_id<?3 FROM telegram_messages
            WHERE chat_id=?1 AND message_id=?2",
                turso::params![chat, i64::from(message), seq],
            )
            .await?;
        Ok(rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("stored poll parent missing"))?
            .get::<i64>(0)?
            != 0)
    }
    async fn lock_option(&mut self, _key: &str) -> Result<()> {
        Ok(())
    } // BEGIN IMMEDIATE serializes writes.
    async fn set_parent_projection(&mut self, chat: i64, message: i32, origin: &str) -> Result<()> {
        let (raw, opt) = parent_raw(self, chat, message).await?;
        let text = poll_text(
            raw.get("poll")
                .ok_or_else(|| anyhow::anyhow!("stored poll projection missing"))?,
            opt.as_ref(),
        );
        let personal_change =
            crate::db::personal_words::before(self.conn, self.personal_words, chat, message)
                .await?;
        self.conn
            .execute(
                "UPDATE telegram_messages SET poll_origin=coalesce(poll_origin,?3),
            poll_snapshot_at=CASE WHEN poll_update_id IS NULL THEN ?4 ELSE poll_snapshot_at END,
            text=?5 WHERE chat_id=?1 AND message_id=?2",
                turso::params![
                    chat,
                    i64::from(message),
                    origin,
                    canonical_timestamp(self.now),
                    text
                ],
            )
            .await?;
        crate::db::personal_words::after(self.conn, personal_change).await?;
        Ok(())
    }
    async fn write_snapshot(
        &mut self,
        chat: i64,
        message: i32,
        seq: i64,
        poll: &Poll,
    ) -> Result<()> {
        ensure_foreign_keys(self.conn).await?;
        let (mut raw, _) = parent_raw(self, chat, message).await?;
        let p = serde_json::to_value(poll)?;
        raw.as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("stored poll raw_json is not object"))?
            .insert("poll".into(), p.clone());
        self.conn.execute("DELETE FROM telegram_poll_option_events WHERE chat_id=?1 AND message_id=?2 AND (update_id IS NULL OR update_id<=?3)",
            turso::params![chat,i64::from(message),seq]).await?;
        let mut rows=self.conn.query("SELECT EXISTS(SELECT 1 FROM telegram_poll_option_events WHERE chat_id=?1 AND message_id=?2)",
            turso::params![chat,i64::from(message)]).await?;
        let pending = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing option existence row"))?
            .get::<i64>(0)?
            != 0;
        drop(rows);
        let decision_source = self.before_decision_message_change(chat, message).await?;
        let personal_change =
            crate::db::personal_words::before(self.conn, self.personal_words, chat, message)
                .await?;
        self.conn.execute("UPDATE telegram_messages SET raw_json=?3,text=?4,poll_options=NULL,poll_update_id=?5,
            poll_snapshot_at=?6,updated_at=?6,poll_delta_at=CASE WHEN EXISTS(
            SELECT 1 FROM telegram_poll_answers WHERE chat_id=?1 AND message_id=?2 AND update_id>?5
            ) THEN poll_delta_at END WHERE chat_id=?1 AND message_id=?2",
            turso::params![chat,i64::from(message),serde_json::to_string(&raw)?,poll_text(&p,None),seq,canonical_timestamp(self.now)]).await?;
        crate::db::personal_words::after(self.conn, personal_change).await?;
        crate::features::decision_audit::repo::embedded::revocation::after_message_change(
            self.conn,
            decision_source,
            self.now,
        )
        .await?;
        if pending {
            refresh_options(self, chat, message).await?;
        }
        Ok(())
    }
    async fn write_option(&mut self, change: OptionChange<'_>) -> Result<()> {
        ensure_foreign_keys(self.conn).await?;
        let data = change.data.map(|v| serde_json::to_string(&v)).transpose()?;
        let changed=self.conn.execute("INSERT INTO telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,update_id,option_data)
            VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(chat_id,message_id,persistent_id) DO UPDATE SET
            service_id=excluded.service_id,update_id=excluded.update_id,option_data=excluded.option_data
            WHERE telegram_poll_option_events.service_id<excluded.service_id",
            turso::params![change.chat,i64::from(change.message),change.persistent_id,i64::from(change.service_id),change.update_id,data]).await?;
        if changed != 0 {
            refresh_options(self, change.chat, change.message).await?;
        }
        Ok(())
    }
}

pub use super::ReplayProgress;

/// Full ordered replay for the exact eligible parent within caller's
/// BEGIN IMMEDIATE transaction. Invalid payloads are quarantined. A storage
/// failure rolls the item back and leaves current/later rows for retry; if
/// savepoint rollback fails, surface the error so caller rolls back parent.
pub async fn replay(
    store: &mut Transaction<'_, '_>,
    msg: &Message,
    allowed: impl Fn(i64) -> bool,
) -> Result<ReplayProgress> {
    let Some(poll) = msg.poll() else {
        return Ok(ReplayProgress::default());
    };
    let (chat, mid) = (msg.chat.id.0, msg.id.0);
    if msg.chat.is_private()
        || msg.forward_origin().is_some()
        || !allowed(chat)
        || store
            .option_target(chat, mid)
            .await?
            .is_none_or(|(pid, _)| pid != poll.id.0)
    {
        return Ok(ReplayProgress::default());
    }
    let keys = [
        format!("poll:{}", poll.id.0),
        format!("option:{chat}:{mid}"),
    ];
    let mut progress = ReplayProgress::default();
    for StagedPollEvent {
        target,
        seq,
        bot_id,
        event,
        expired,
    } in store.pending(&keys).await?
    {
        if expired {
            store.consume(&target, seq).await?;
            progress.consumed += 1;
            continue;
        }
        let action = match decode_action(msg, poll, seq, bot_id, event) {
            Ok(action) => action,
            Err(_) => {
                store.quarantine(&target, seq).await?;
                progress.quarantined += 1;
                continue;
            }
        };
        store
            .conn
            .execute("SAVEPOINT anatase_poll_replay_item", ())
            .await?;
        match apply_action(store, msg, seq, action).await {
            Ok(()) => {
                store
                    .conn
                    .execute("RELEASE anatase_poll_replay_item", ())
                    .await?;
                store.consume(&target, seq).await?;
                progress.consumed += 1;
            }
            Err(err) => {
                store
                    .conn
                    .execute("ROLLBACK TO anatase_poll_replay_item", ())
                    .await?;
                store
                    .conn
                    .execute("RELEASE anatase_poll_replay_item", ())
                    .await?;
                if matches!(
                    err.downcast_ref::<turso::Error>(),
                    Some(turso::Error::Constraint(_) | turso::Error::Mismatch(_))
                ) {
                    store.quarantine(&target, seq).await?;
                    progress.quarantined += 1;
                } else {
                    progress.deferred = true;
                    return Ok(progress);
                }
            }
        }
    }
    Ok(progress)
}

/// Equivalent archive callback once the message row has been persisted by
/// the archive adapter. Scope remains caller-owned; absent/denied parents
/// do not replay work and no commit occurs here.
pub async fn on_message(
    store: &mut Transaction<'_, '_>,
    msg: &Message,
    outgoing: bool,
    update: Option<i64>,
    allowed: impl Fn(i64) -> bool,
) -> Result<ReplayProgress> {
    if !allowed(msg.chat.id.0) {
        return Ok(ReplayProgress::default());
    }
    if msg.poll().is_some() {
        store
            .set_parent_projection(msg.chat.id.0, msg.id.0, origin(msg, outgoing))
            .await?;
        replay(store, msg, allowed).await
    } else {
        apply_option(store, msg, update).await?;
        Ok(ReplayProgress::default())
    }
}
