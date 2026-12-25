//! Generated-only receipt preservation/refusal proof. This module does not
//! admit any PG rollback, interpret private real data, send or replay updates.
use super::*;

const BOT: i64 = 123456;
const CHAT: i64 = -1004242;
const ACTOR: i64 = 900001;
const NOW: &str = "2026-01-01 00:00:00+00:00";
const NEXT: &str = "2026-01-01 00:01:00+00:00";
const INTENT: &str = include_str!("../../../../src/features/stats/native_topword_schema.sql");
const BATCH: &str = include_str!("../../../../src/features/stats/native_topword_page_batch.sql");
const PAGE: &str = include_str!("../../../../src/features/stats/native_topword_pages.sql");
const CANONICAL: &str = include_str!("../../real-schema/composite_voice_v3_native.sql");
const INBOX_COLUMNS: &[&str] = &[
    "bot_id",
    "update_id",
    "kind",
    "payload",
    "status",
    "attempts",
    "last_error",
    "received_at",
    "processed_at",
];
const ARCHIVE_COLUMNS: &[&str] = &["chat_id", "message_id", "user_id"];
const INTENT_COLUMNS: &[&str] = &[
    "bot_id",
    "update_id",
    "chat_id",
    "message_id",
    "requester_user_id",
    "request_sha256",
    "state",
    "attempts",
    "next_attempt_at",
    "started_at",
    "completed_at",
    "telegram_message_id",
    "error_kind",
];
const BATCH_COLUMNS: &[&str] = &["bot_id", "update_id", "page_count", "vector_sha256"];
const PAGE_COLUMNS: &[&str] = &[
    "bot_id",
    "update_id",
    "ordinal",
    "html",
    "payload_sha256",
    "state",
    "attempts",
    "next_attempt_at",
    "started_at",
    "completed_at",
    "telegram_message_id",
    "error_kind",
];

#[derive(Debug, PartialEq, Eq)]
enum ReceiptOnlyDecision {
    /// A narrow observation, NOT authorization to restart fallback.
    NoNativeStatsReceipts,
    /// No authoritative PG mapping; latest native owner/evidence must survive.
    PreserveNativeAuthority,
}
#[derive(Debug, PartialEq)]
struct ReceiptSnapshot {
    inbox: Vec<Vec<Value>>,
    archive_facts: Vec<Vec<Value>>,
    intents: Vec<Vec<Value>>,
    batches: Vec<Vec<Value>>,
    pages: Vec<Vec<Value>>,
}
impl ReceiptSnapshot {
    fn decision(&self) -> ReceiptOnlyDecision {
        if self.intents.is_empty() && self.batches.is_empty() && self.pages.is_empty() {
            ReceiptOnlyDecision::NoNativeStatsReceipts
        } else {
            ReceiptOnlyDecision::PreserveNativeAuthority
        }
    }
}

async fn rows(
    conn: &Connection,
    table: &str,
    columns: &[&str],
    order: &str,
) -> Result<Vec<Vec<Value>>> {
    // Fixed fixture table/column specs only; unknown layout is rejected by
    // exact inventory and column comparison before reading values.
    let mut schema = conn
        .query(
            &format!("PRAGMA table_info({})", quote_identifier(table)?),
            (),
        )
        .await?;
    let mut actual = Vec::new();
    while let Some(row) = schema.next().await? {
        actual.push(row.get::<String>(1)?);
    }
    ensure!(
        actual
            .iter()
            .map(String::as_str)
            .eq(columns.iter().copied()),
        "receipt fixture column drift"
    );
    drop(schema);
    let mut rows = conn
        .query(
            &format!(
                "SELECT * FROM {} ORDER BY {order}",
                quote_identifier(table)?
            ),
            (),
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let values = (0..columns.len())
            .map(|i| row.get_value(i))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        ensure!(
            values
                .iter()
                .all(|v| matches!(v, Value::Null | Value::Integer(_) | Value::Text(_))),
            "unexpected receipt storage class"
        );
        out.push(values);
    }
    Ok(out)
}

async fn capture(conn: &Connection) -> Result<ReceiptSnapshot> {
    let mut schema = conn
        .query("SELECT name FROM sqlite_schema WHERE type='table'", ())
        .await?;
    let mut actual = BTreeSet::new();
    while let Some(row) = schema.next().await? {
        actual.insert(row.get::<String>(0)?);
    }
    let expected = [
        "telegram_update_inbox",
        "telegram_messages",
        "native_topword_reply_intents",
        "native_stats_reply_batches",
        "native_stats_reply_pages",
    ]
    .map(str::to_owned)
    .into_iter()
    .collect::<BTreeSet<_>>();
    ensure!(
        actual == expected,
        "unknown or missing native receipt layout; preserve original authority"
    );
    drop(schema);
    let mut fk = conn.query("PRAGMA foreign_key_check", ()).await?;
    ensure!(fk.next().await?.is_none(), "detached receipt relation");
    drop(fk);
    Ok(ReceiptSnapshot {
        inbox: rows(
            conn,
            "telegram_update_inbox",
            INBOX_COLUMNS,
            "bot_id,update_id",
        )
        .await?,
        archive_facts: rows(
            conn,
            "telegram_messages",
            ARCHIVE_COLUMNS,
            "chat_id,message_id",
        )
        .await?,
        intents: rows(
            conn,
            "native_topword_reply_intents",
            INTENT_COLUMNS,
            "bot_id,update_id",
        )
        .await?,
        batches: rows(
            conn,
            "native_stats_reply_batches",
            BATCH_COLUMNS,
            "bot_id,update_id",
        )
        .await?,
        pages: rows(
            conn,
            "native_stats_reply_pages",
            PAGE_COLUMNS,
            "bot_id,update_id,ordinal",
        )
        .await?,
    })
}

fn text_hash(s: &str) -> String {
    crate::model::hex_encode(&sha2::Sha256::digest(s.as_bytes()))
}
fn request_hash(text: &str) -> Result<String> {
    // Exact current personal command digest domain (no reply/sender_chat),
    // not the original group-only text hash. No real command is dispatched.
    Ok(crate::model::hex_encode(&sha2::Sha256::digest(
        serde_json::to_vec(&(
            "native-personal-request-v1",
            text,
            Option::<i32>::None,
            Option::<i64>::None,
            false,
        ))?,
    )))
}
fn vector_hash(pages: &[&str]) -> String {
    let mut hash = sha2::Sha256::new();
    for (ordinal, html) in pages.iter().enumerate() {
        hash.update((ordinal as u64).to_le_bytes());
        hash.update((html.len() as u64).to_le_bytes());
        hash.update(html.as_bytes());
    }
    crate::model::hex_encode(&hash.finalize())
}
use sha2::Digest;

#[derive(Clone, Copy)]
enum State {
    Prepared,
    Sending,
    Confirmed(i64),
    Unknown,
    Rejected,
    AcceptedUnaddressable,
    RetryPrepared,
}
impl State {
    fn name(self) -> &'static str {
        match self {
            Self::Prepared | Self::RetryPrepared => "prepared",
            Self::Sending => "sending",
            Self::Confirmed(_) => "confirmed",
            Self::Unknown => "unknown",
            Self::Rejected => "rejected",
            Self::AcceptedUnaddressable => "accepted_unaddressable",
        }
    }
    fn inbox(self) -> &'static str {
        match self {
            Self::Prepared | Self::RetryPrepared | Self::Sending => "pending",
            Self::Confirmed(_) => "done",
            _ => "dead",
        }
    }
    fn attempts(self) -> i64 {
        if matches!(self, Self::Prepared) {
            0
        } else {
            1
        }
    }
    fn address(self) -> Option<i64> {
        if let Self::Confirmed(id) = self {
            Some(id)
        } else {
            None
        }
    }
    fn error(self) -> Option<&'static str> {
        match self {
            Self::Unknown => Some("native_topword_delivery_unknown"),
            Self::Rejected => Some("native_topword_rejected"),
            Self::AcceptedUnaddressable => Some("native_topword_address_missing"),
            Self::RetryPrepared => Some("telegram_retry_after"),
            _ => None,
        }
    }
    fn started(self) -> Option<&'static str> {
        if matches!(self, Self::Prepared | Self::RetryPrepared) {
            None
        } else {
            Some(NOW)
        }
    }
    fn completed(self) -> Option<&'static str> {
        (self.inbox() != "pending").then_some(NOW)
    }
    fn next(self) -> &'static str {
        if matches!(self, Self::RetryPrepared) {
            NEXT
        } else {
            NOW
        }
    }
}

async fn layout(conn: &Connection) -> Result<()> {
    let (_, tail) = CANONICAL
        .split_once("CREATE TABLE telegram_update_inbox (")
        .context("source inbox DDL missing")?;
    let (definition, _) = tail.split_once(';').context("source inbox end missing")?;
    conn.execute_batch(&format!(
        "CREATE TABLE telegram_update_inbox ({definition};"
    ))
    .await?;
    // Minimal generated canonical archive fact projection: only the columns
    // used by page address validation. Not a complete source archive schema.
    conn.execute_batch("CREATE TABLE telegram_messages(chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,user_id INTEGER,PRIMARY KEY(chat_id,message_id));").await?;
    for ddl in [INTENT, BATCH, PAGE] {
        conn.execute_batch(ddl).await?;
    }
    Ok(())
}

async fn insert_intent(conn: &Connection, id: i64, text: &str, state: State) -> Result<()> {
    let payload = serde_json::to_string(
        &json!({"update_id":id,"message":{"message_id":id,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"synthetic"},"from":{"id":ACTOR,"is_bot":false,"first_name":"fixture"},"text":text}}),
    )?;
    // Initial inbox first claim attempt zero; the per-address attempt is
    // a separate generation. Only terminal state/error alters this inbox.
    conn.execute(
        "INSERT INTO telegram_update_inbox VALUES(?1,?2,'message',?3,?4,0,?5,?6,?7)",
        turso::params![
            BOT,
            id,
            payload,
            state.inbox(),
            if state.inbox() == "pending" {
                None
            } else {
                state.error()
            },
            NOW,
            state.completed()
        ],
    )
    .await?;
    conn.execute("INSERT INTO native_topword_reply_intents VALUES(?1,?2,?3,?2,?4,?5,?6,?7,?8,?9,?10,?11,?12)",turso::params![BOT,id,CHAT,ACTOR,request_hash(text)?,state.name(),state.attempts(),state.next(),state.started(),state.completed(),state.address(),state.error()]).await?;
    Ok(())
}
async fn insert_batch(conn: &Connection, id: i64, parent: State, pages: [State; 3]) -> Result<()> {
    insert_intent(conn, id, "/topreact -p", parent).await?;
    let html = [
        "<b>fixture first</b>",
        "<b>fixture second</b>",
        "<b>fixture third</b>",
    ];
    conn.execute(
        "INSERT INTO native_stats_reply_batches VALUES(?1,?2,3,?3)",
        (BOT, id, vector_hash(&html)),
    )
    .await?;
    for (i, (page, state)) in html.iter().zip(pages).enumerate() {
        conn.execute(
            "INSERT INTO native_stats_reply_pages VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            turso::params![
                BOT,
                id,
                i64::try_from(i)?,
                *page,
                text_hash(page),
                state.name(),
                state.attempts(),
                state.next(),
                state.started(),
                state.completed(),
                state.address(),
                state.error()
            ],
        )
        .await?;
    }
    Ok(())
}

async fn populate(conn: &Connection, alternate: bool) -> Result<()> {
    // Include both possible positive addresses in BOTH canonical projections.
    // Neither raw archive membership nor inbox state binds which one belongs
    // to the specific receipt or whether the next page was actually started.
    for id in [301, 302, 701, 702, 801, 901, 902, 903] {
        conn.execute(
            "INSERT INTO telegram_messages VALUES(?1,?2,?3)",
            (CHAT, id, BOT),
        )
        .await?;
    }
    let states = [
        if alternate {
            State::Prepared
        } else {
            State::Sending
        },
        State::Sending,
        State::Confirmed(if alternate { 302 } else { 301 }),
        State::Unknown,
        State::Rejected,
        State::AcceptedUnaddressable,
        State::RetryPrepared,
    ];
    for (i, state) in states.into_iter().enumerate() {
        insert_intent(conn, 1 + i64::try_from(i)?, "/topword fixture", state).await?;
    }
    // A prepared aggregate parent + a confirmed first page; alternative
    // child phase and address association are invisible in canonical inbox.
    insert_batch(
        conn,
        10,
        State::Prepared,
        [
            State::Confirmed(if alternate { 702 } else { 701 }),
            if alternate {
                State::Prepared
            } else {
                State::Sending
            },
            State::Prepared,
        ],
    )
    .await?;
    // A terminal aggregate parent and confirmed prefix followed by unknown;
    // last page has never started, not eligible after uncertain acceptance.
    insert_batch(
        conn,
        11,
        State::Unknown,
        [State::Confirmed(801), State::Unknown, State::Prepared],
    )
    .await?;
    insert_batch(
        conn,
        12,
        State::Confirmed(903),
        [
            State::Confirmed(901),
            State::Confirmed(902),
            State::Confirmed(903),
        ],
    )
    .await?;
    Ok(())
}

fn wal(path: &Path) -> std::path::PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push("-wal");
    s.into()
}
fn clone_closed(source: &Path, target: &Path) -> Result<()> {
    ensure!(
        !target.exists() && !wal(target).exists(),
        "fixture target already exists"
    );
    // Only closed, generated fixture files. Preserve WAL if present, never
    // assume main-only is complete. Compare exact bytes on copy; no serving.
    let main = digest(source)?;
    std::fs::copy(source, target)?;
    ensure!(
        digest(target)? == main && digest(source)? == main,
        "fixture main copy mismatch"
    );
    let a = wal(source);
    let b = wal(target);
    if a.exists() {
        let hash = digest(&a)?;
        std::fs::copy(&a, &b)?;
        ensure!(
            digest(&b)? == hash && digest(&a)? == hash,
            "fixture WAL copy mismatch"
        );
    }
    Ok(())
}

#[tokio::test]
async fn populated_stats_receipts_are_not_recoverable_from_canonical_inbox_or_archive_facts(
) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("source.db");
    let alternate = tmp.path().join("alternate.db");
    let copy = tmp.path().join("copy.db");
    let source_db = open_target(source.to_str().context("source path")?, true).await?;
    layout(&source_db.conn).await?;
    ensure!(
        capture(&source_db.conn).await?.decision() == ReceiptOnlyDecision::NoNativeStatsReceipts,
        "empty fixture observation drift"
    );
    populate(&source_db.conn, false).await?;
    let original = capture(&source_db.conn).await?;
    ensure!(
        original.intents.len() == 10 && original.batches.len() == 3 && original.pages.len() == 9,
        "receipt census drift"
    );
    ensure!(
        original.decision() == ReceiptOnlyDecision::PreserveNativeAuthority,
        "populated receipt fixture admitted"
    );
    drop(source_db);
    clone_closed(&source, &copy)?;
    let restored = open_target(copy.to_str().context("copy path")?, false).await?;
    ensure!(
        capture(&restored.conn).await? == original,
        "exact independent receipt recovery mismatch"
    );
    let other = open_target(alternate.to_str().context("alternate path")?, true).await?;
    layout(&other.conn).await?;
    populate(&other.conn, true).await?;
    let alternate_snapshot = capture(&other.conn).await?;
    ensure!(
        alternate_snapshot.inbox == original.inbox
            && alternate_snapshot.archive_facts == original.archive_facts,
        "canonical projection differs"
    );
    ensure!(
        alternate_snapshot.intents != original.intents
            && alternate_snapshot.pages != original.pages
            && alternate_snapshot.batches == original.batches,
        "noninjective receipt evidence not demonstrated"
    );
    ensure!(
        alternate_snapshot.decision() == ReceiptOnlyDecision::PreserveNativeAuthority,
        "alternate populated receipt fixture admitted"
    );
    // Extra owner-specific provenance is not inferred from observed names,
    // even if empty; never read unknown rows or silently drop unknown table.
    other
        .conn
        .execute(
            "CREATE TABLE native_unqualified_owner_receipt(id INTEGER PRIMARY KEY)",
            (),
        )
        .await?;
    ensure!(
        capture(&other.conn).await.is_err(),
        "unknown owner receipt was ignored"
    );
    ensure!(
        capture(&restored.conn).await? == original,
        "refusal changed preserved receipt copy"
    );
    eprintln!("synthetic stats receipts: 10 intents, 3 batches, 9 pages; equal canonical inbox/archive facts but distinct receipt phases/addresses; closed-file copy exact, populated/unknown layout refuse PG admission");
    Ok(())
}
