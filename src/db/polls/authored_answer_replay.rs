//! Closed held reducer for the distinct authored full66 PollAnswer recipe.
//! No receipt/ACK, activation, owner, public route or independent commit.
//! The caller must independently verify the new immutable original's source
//! identity, exact recipe and physical bytes before reading this witness.
//! It must publish the ordinary expiry transaction conclusively before the
//! separate replay transaction; these held results are not durable receipts.
use super::{
    Candidate,
    embedded::{candidates_on, eligible_parent_on},
};
use crate::db::{
    polls::{
        PollInbox,
        answer_store::authorized_answer,
        inbox_store::embedded::Transaction,
        projection_store::embedded::{poll_text, replay},
    },
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use teloxide::types::{MaybeAnonymousUser, Update, UpdateKind};
use turso::{Connection, Value};

const BOT: i64 = 123456;
const CHAT: i64 = -1004242;
const PARENT: i32 = 9811;
const VOTER: i64 = 7002;
const SNAPSHOT: i64 = 981000;
const PRIOR: i64 = 981001;
const ANSWER: i64 = 981002;
const ORPHAN: i64 = 981003;
const POLL: &str = "authored-full66-poll-answer-v1";
const ORPHAN_POLL: &str = "authored-full66-poll-answer-orphan-v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct InboxRow {
    target: String,
    seq: i64,
    bot: Option<i64>,
    event: String,
    expires_at: String,
    rejected_at: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct AnswerRow {
    chat: i64,
    message: i32,
    kind: String,
    actor: i64,
    seq: i64,
    options: String,
    persistent: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct OptionRow {
    chat: i64,
    message: i32,
    persistent: String,
    service: i64,
    seq: Option<i64>,
    data: Option<String>,
}
#[derive(Serialize)]
enum Cell<'a> {
    Null,
    Integer(i64),
    Real(u64),
    Text(&'a str),
    Blob(&'a [u8]),
}
fn cells(values: &[Value]) -> Vec<Cell<'_>> {
    values
        .iter()
        .map(|value| match value {
            Value::Null => Cell::Null,
            Value::Integer(v) => Cell::Integer(*v),
            Value::Real(v) => Cell::Real(v.to_bits()),
            Value::Text(v) => Cell::Text(v),
            Value::Blob(v) => Cell::Blob(v),
        })
        .collect()
}
#[derive(Clone, Debug, PartialEq)]
struct Facts {
    inbox: Vec<InboxRow>,
    answers: Vec<AnswerRow>,
    options: Vec<OptionRow>,
    parent: Vec<Value>,
    delta_column: usize,
}
impl Facts {
    async fn read(conn: &Connection) -> Result<Self> {
        let mut rows=conn.query("SELECT target,seq,bot_id,event,expires_at,rejected_at FROM telegram_poll_inbox ORDER BY target,seq LIMIT 5",()).await?;
        let mut inbox = vec![];
        while let Some(r) = rows.next().await? {
            inbox.push(InboxRow {
                target: r.get(0)?,
                seq: r.get(1)?,
                bot: r.get(2)?,
                event: r.get(3)?,
                expires_at: r.get(4)?,
                rejected_at: r.get(5)?,
            });
        }
        ensure!(inbox.len() <= 4, "authored answer inbox rows exceed bound");
        drop(rows);
        let mut rows=conn.query("SELECT chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids FROM telegram_poll_answers ORDER BY chat_id,message_id,actor_kind,actor_id LIMIT 4",()).await?;
        let mut answers = vec![];
        while let Some(r) = rows.next().await? {
            answers.push(AnswerRow {
                chat: r.get(0)?,
                message: i32::try_from(r.get::<i64>(1)?)?,
                kind: r.get(2)?,
                actor: r.get(3)?,
                seq: r.get(4)?,
                options: r.get(5)?,
                persistent: r.get(6)?,
            });
        }
        ensure!(answers.len() == 3, "authored answer rows differ");
        drop(rows);
        let mut rows=conn.query("SELECT chat_id,message_id,persistent_id,service_id,update_id,option_data FROM telegram_poll_option_events ORDER BY chat_id,message_id,persistent_id LIMIT 3",()).await?;
        let mut options = vec![];
        while let Some(r) = rows.next().await? {
            options.push(OptionRow {
                chat: r.get(0)?,
                message: i32::try_from(r.get::<i64>(1)?)?,
                persistent: r.get(2)?,
                service: r.get(3)?,
                seq: r.get(4)?,
                data: r.get(5)?,
            });
        }
        ensure!(options.len() == 2, "authored answer option rows differ");
        drop(rows);
        // Full parent cells, not a read-side reconstruction of only the
        // text/raw JSON. The verified full66 schema binds column order.
        let mut cols = conn
            .query("PRAGMA table_info(telegram_messages)", ())
            .await?;
        let mut delta_column = None;
        let mut width = 0usize;
        while let Some(r) = cols.next().await? {
            let cid = usize::try_from(r.get::<i64>(0)?)?;
            ensure!(
                cid == width && width < 128,
                "authored parent column layout differs"
            );
            if r.get::<String>(1)? == "poll_delta_at" {
                ensure!(
                    delta_column.replace(cid).is_none(),
                    "duplicate parent delta column"
                );
            }
            width += 1;
        }
        drop(cols);
        let delta_column = delta_column.context("missing authored parent delta column")?;
        let mut rows = conn
            .query(
                "SELECT * FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
                turso::params![CHAT, i64::from(PARENT)],
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("missing authored scoped parent")?;
        ensure!(row.column_count() == width, "authored parent width differs");
        let parent = (0..width)
            .map(|i| row.get_value(i))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        ensure!(
            rows.next().await?.is_none(),
            "duplicate authored scoped parent"
        );
        Ok(Self {
            inbox,
            answers,
            options,
            parent,
            delta_column,
        })
    }
    fn digest(&self) -> Result<[u8; 32]> {
        let mut hash = Sha256::new();
        hash.update(b"anatase-authored-poll-answer-bag-v1\0");
        hash.update(serde_json::to_vec(&(
            &self.inbox,
            &self.answers,
            &self.options,
            cells(&self.parent),
            self.delta_column,
        ))?);
        Ok(hash.finalize().into())
    }
    fn row(&self, seq: i64) -> Result<&InboxRow> {
        let mut rows = self.inbox.iter().filter(|r| r.seq == seq);
        let row = rows.next().context("missing authored inbox sequence")?;
        ensure!(rows.next().is_none(), "ambiguous authored inbox sequence");
        Ok(row)
    }
    fn vote_index(&self) -> Result<usize> {
        let mut indices = self.answers.iter().enumerate().filter(|(_, r)| {
            r.chat == CHAT && r.message == PARENT && r.kind == "user" && r.actor == VOTER
        });
        let (index, _) = indices.next().context("missing authored prior vote")?;
        ensure!(indices.next().is_none(), "ambiguous authored vote");
        Ok(index)
    }
    fn after_prune(&self) -> Self {
        let mut next = self.clone();
        next.inbox.retain(|row| row.seq != 31 && row.seq != 32);
        next
    }
    fn after_answer(&self, cutoff: &str) -> Result<Self> {
        let mut next = self.after_prune();
        next.inbox.retain(|row| row.seq != ANSWER);
        let idx = next.vote_index()?;
        next.answers[idx].seq = ANSWER;
        next.answers[idx].options = serde_json::to_string(&[1])?;
        next.answers[idx].persistent = serde_json::to_string(&["authored-b"])?;
        next.parent[next.delta_column] = Value::Text(cutoff.into());
        Ok(next)
    }
}

fn answer_wire(poll: &str, seq: i64, option: i32, persistent: &str) -> Json {
    json!({"update_id":seq,"poll_answer":{"poll_id":poll,"user":{"id":VOTER,"is_bot":false,"first_name":"Authored voter"},"option_ids":[option],"option_persistent_ids":[persistent]}})
}
fn parent_wire(created: DateTime<Utc>) -> Json {
    json!({"message_id":PARENT,"date":created.timestamp(),"chat":{"id":CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":BOT,"is_bot":true,"first_name":"Authored bot"},"poll":{
        "id":POLL,"question":"Synthetic vote replay question","description":"Synthetic vote replay description",
        "options":[{"persistent_id":"authored-a","text":"First option","voter_count":1},{"persistent_id":"authored-b","text":"Second option","voter_count":0}],
        "total_voter_count":1,"is_closed":false,"is_anonymous":false,"type":"regular","allows_multiple_answers":false,"allows_revoting":true}})
}
fn require_inbox(
    row: &InboxRow,
    target: &str,
    bot: Option<i64>,
    event: Json,
    expires: &str,
    rejected: Option<&str>,
) -> Result<()> {
    ensure!(
        row.target == target
            && row.bot == bot
            && serde_json::from_str::<Json>(&row.event)? == event
            && row.expires_at == expires
            && row.rejected_at.as_deref() == rejected,
        "authored poll inbox recipe differs"
    );
    Ok(())
}
fn require_old_expired(facts: &Facts) -> Result<()> {
    require_inbox(
        facts.row(31)?,
        "poll:fixture",
        Some(7001),
        json!({"kind":"answer","option_ids":[0]}),
        "2026-01-03 00:00:00.000001+00:00",
        None,
    )?;
    require_inbox(
        facts.row(32)?,
        "message:-1004242:101",
        None,
        json!({"kind":"option_added","option_data":{"text":"синтетика"}}),
        "2026-01-04 00:00:00+00:00",
        Some("2026-01-02 00:00:00.100001+00:00"),
    )
}

async fn require_recipe(
    conn: &Connection,
    facts: &Facts,
    source_clock: DateTime<Utc>,
) -> Result<()> {
    // Independent source clock must arrive from the exact externally
    // approved new source recipe, never inferred from staged expiry.
    let sample = DateTime::<Utc>::from_timestamp_micros(source_clock.timestamp_micros())
        .context("invalid authored source clock")?;
    ensure!(
        sample == source_clock && facts.inbox.len() == 4,
        "authored source clock or inbox census differs"
    );
    let expiry = sample
        .checked_add_signed(TimeDelta::hours(24))
        .context("authored expiry overflow")?;
    let created = DateTime::<Utc>::from_timestamp(sample.timestamp(), 0)
        .context("invalid source creation")?
        .checked_sub_signed(TimeDelta::minutes(1))
        .context("source creation underflow")?;
    let delta = sample
        .checked_sub_signed(TimeDelta::seconds(30))
        .context("source delta underflow")?;
    require_old_expired(facts)?;
    require_inbox(
        facts.row(ANSWER)?,
        &format!("poll:{POLL}"),
        Some(BOT),
        answer_wire(POLL, ANSWER, 1, "authored-b"),
        &canonical_timestamp(expiry),
        None,
    )?;
    require_inbox(
        facts.row(ORPHAN)?,
        &format!("poll:{ORPHAN_POLL}"),
        Some(BOT),
        answer_wire(ORPHAN_POLL, ORPHAN, 0, "authored-answer-orphan-option"),
        &canonical_timestamp(expiry),
        None,
    )?;
    let vote = &facts.answers[facts.vote_index()?];
    ensure!(
        vote.seq == PRIOR
            && serde_json::from_str::<Json>(&vote.options)? == json!([0])
            && serde_json::from_str::<Json>(&vote.persistent)? == json!(["authored-a"])
            && facts.options.iter().all(|row| row.message != PARENT),
        "authored prior vote or options differ"
    );
    let expected = parent_wire(created);
    let mut rows=conn.query("SELECT user_id,text,raw_json,created_at,updated_at,poll_options,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at,is_forwarded,deleted_by_bot_at,spam_marked_at FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",turso::params![CHAT,i64::from(PARENT)]).await?;
    let row = rows
        .next()
        .await?
        .context("missing authored poll parent recipe")?;
    let stamp = canonical_timestamp(created);
    ensure!(
        row.get::<i64>(0)? == BOT
            && row.get::<String>(1)? == poll_text(&expected["poll"], None)
            && serde_json::from_str::<Json>(&row.get::<String>(2)?)? == expected
            && row.get::<String>(3)? == stamp
            && row.get::<String>(4)? == stamp
            && matches!(row.get_value(5)?, Value::Null)
            && row.get::<String>(6)? == stamp
            && row.get::<i64>(7)? == SNAPSHOT
            && row.get::<String>(8)? == "own_bot"
            && row.get::<String>(9)? == canonical_timestamp(delta)
            && row.get::<i64>(10)? == 0
            && matches!(row.get_value(11)?, Value::Null)
            && matches!(row.get_value(12)?, Value::Null)
            && rows.next().await?.is_none(),
        "authored poll parent fields differ"
    );
    drop(rows);
    // The unmatched fresh orphan is intentionally retained.
    let mut rows=conn.query("SELECT COUNT(*) FROM telegram_messages WHERE CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?1",(ORPHAN_POLL,)).await?;
    ensure!(
        rows.next()
            .await?
            .context("missing orphan census")?
            .get::<i64>(0)?
            == 0,
        "authored orphan parent exists"
    );
    Ok(())
}

/// Opaque independently read source bag, not a stage-derived pin. Caller
/// owns exact source artifact identity, approved recipe identity and clock.
pub(crate) struct AuthoredAnswerSource {
    facts: Facts,
    source_clock: DateTime<Utc>,
}
impl AuthoredAnswerSource {
    pub(crate) fn prior_bag_sha256(&self) -> Result<[u8; 32]> {
        self.facts.digest()
    }
    pub(crate) fn post_prune_bag_sha256(&self) -> Result<[u8; 32]> {
        self.facts.after_prune().digest()
    }
    fn check_clock(&self, now: DateTime<Utc>) -> Result<()> {
        let fresh = self
            .source_clock
            .checked_add_signed(TimeDelta::hours(24))
            .context("authored answer expiry overflow")?;
        let cutoff = canonical_timestamp(now);
        ensure!(
            now >= self.source_clock
                && now < fresh
                && [31, 32].into_iter().all(|seq| self
                    .facts
                    .row(seq)
                    .is_ok_and(|r| r.expires_at.as_str() <= cutoff.as_str())),
            "authored answer source/fresh cutoff differs"
        );
        Ok(())
    }
}
pub(crate) async fn read_authored_answer_source_on(
    conn: &Connection,
    independently_sampled_source_clock: DateTime<Utc>,
) -> Result<AuthoredAnswerSource> {
    let facts = Facts::read(conn).await?;
    require_recipe(conn, &facts, independently_sampled_source_clock).await?;
    Ok(AuthoredAnswerSource {
        facts,
        source_clock: independently_sampled_source_clock,
    })
}

#[must_use]
pub(crate) struct HeldAuthoredAnswerPrune {
    post: Facts,
    prior_sha256: [u8; 32],
    cutoff: String,
}
impl HeldAuthoredAnswerPrune {
    pub(crate) fn prior_bag_sha256(&self) -> &[u8; 32] {
        &self.prior_sha256
    }
    pub(crate) fn post_bag_sha256(&self) -> Result<[u8; 32]> {
        self.post.digest()
    }
    pub(crate) fn cutoff(&self) -> &str {
        &self.cutoff
    }
    pub(crate) async fn verify_postimage_on(&self, conn: &Connection) -> Result<()> {
        ensure!(
            Facts::read(conn).await? == self.post,
            "authored answer prune postimage differs"
        );
        Ok(())
    }
}
/// First separate ordinary bounded expiry transaction. Caller must publish
/// its conclusive commit independently before beginning replay.
pub(crate) async fn prune_authored_answer_expired_on(
    tx: &turso::transaction::Transaction<'_>,
    now: DateTime<Utc>,
    source: &AuthoredAnswerSource,
) -> Result<HeldAuthoredAnswerPrune> {
    crate::db::polls::answer_store::embedded::ensure_foreign_keys(tx).await?;
    let mut store = Transaction::new(tx, now)?;
    source.check_clock(store.now)?;
    ensure!(
        Facts::read(tx).await? == source.facts,
        "authored answer prune preimage differs"
    );
    ensure!(
        store.prune_expired().await? == 2,
        "authored answer expiry count differs"
    );
    let post = source.facts.after_prune();
    ensure!(
        Facts::read(tx).await? == post,
        "authored answer expiry changed fresh or parent state"
    );
    Ok(HeldAuthoredAnswerPrune {
        post,
        prior_sha256: source.prior_bag_sha256()?,
        cutoff: canonical_timestamp(store.now),
    })
}

#[must_use]
pub(crate) struct HeldAuthoredAnswerReplay {
    post: Facts,
    prior_sha256: [u8; 32],
    cutoff: String,
}
impl HeldAuthoredAnswerReplay {
    pub(crate) fn prior_bag_sha256(&self) -> &[u8; 32] {
        &self.prior_sha256
    }
    pub(crate) fn post_bag_sha256(&self) -> Result<[u8; 32]> {
        self.post.digest()
    }
    pub(crate) fn cutoff(&self) -> &str {
        &self.cutoff
    }
    pub(crate) async fn verify_postimage_on(&self, conn: &Connection) -> Result<()> {
        ensure!(
            Facts::read(conn).await? == self.post,
            "authored answer replay postimage differs"
        );
        let when =
            parse_canonical_timestamp(&self.cutoff).context("authored answer cutoff invalid")?;
        ensure!(
            candidates_on(conn, &[CHAT], when).await?.is_empty(),
            "authored orphan unexpectedly selected"
        );
        Ok(())
    }
}
/// The exact actual maintenance candidate and parent recheck, and full
/// savepoint replay. The committed expiry receipt is separately retained by
/// the caller; this function compares its independently expected digest
/// against the read-only original's derived post-prune bag. No generic update
/// receipt or arbitrary event/parent escape.
pub(crate) async fn replay_authored_answer_on(
    tx: &turso::transaction::Transaction<'_>,
    now: DateTime<Utc>,
    source: &AuthoredAnswerSource,
    committed_prune_bag_sha256: &[u8; 32],
) -> Result<HeldAuthoredAnswerReplay> {
    crate::db::polls::answer_store::embedded::ensure_foreign_keys(tx).await?;
    let mut store = Transaction::new(tx, now)?;
    source.check_clock(store.now)?;
    let expected = source.facts.after_prune();
    ensure!(
        expected.digest()? == *committed_prune_bag_sha256 && Facts::read(tx).await? == expected,
        "authored answer requires exact independent post-prune bag"
    );
    let candidate = Candidate {
        chat: CHAT,
        message: PARENT,
        poll_id: POLL.into(),
    };
    ensure!(
        candidates_on(tx, &[CHAT], store.now).await? == [candidate.clone()],
        "authored answer maintenance candidate differs"
    );
    let msg = eligible_parent_on(tx, &candidate)
        .await?
        .context("authored answer parent not eligible")?;
    let poll = msg
        .poll()
        .context("authored answer parent lost typed poll")?;
    // Check exactly what full replay would iterate, before allowing its
    // savepoint calls. Other event kinds, wrong bot/target/order, rejected
    // or expired rows are never passed to the snapshot/option dispatcher.
    let keys = [format!("poll:{POLL}"), format!("option:{CHAT}:{PARENT}")];
    let pending = store.pending(&keys).await?;
    ensure!(
        pending.len() == 1,
        "authored answer relevant pending count differs"
    );
    let row = &pending[0];
    let update: Update = serde_json::from_value(row.event.clone())?;
    let UpdateKind::PollAnswer(answer) = &update.kind else {
        anyhow::bail!("authored replay event is not answer")
    };
    ensure!(
        row.target == keys[0]
            && row.seq == ANSWER
            && !row.expired
            && row.bot_id == Some(BOT)
            && i64::from(update.id.0) == ANSWER
            && authorized_answer(&msg, poll, BOT, answer)
            && matches!(&answer.voter,MaybeAnonymousUser::User(user) if i64::try_from(user.id.0)==Ok(VOTER)&&!user.is_bot)
            && serde_json::to_value(&update)?
                == serde_json::to_value(serde_json::from_value::<Update>(answer_wire(
                    POLL,
                    ANSWER,
                    1,
                    "authored-b"
                ))?)?,
        "authored answer typed route differs"
    );
    let progress = replay(&mut store, &msg, |chat| chat == CHAT).await?;
    ensure!(
        progress.consumed == 1 && progress.quarantined == 0 && !progress.deferred,
        "authored answer replay not conclusively consumed"
    );
    let cutoff = canonical_timestamp(store.now);
    let proof = HeldAuthoredAnswerReplay {
        post: source.facts.after_answer(&cutoff)?,
        prior_sha256: expected.digest()?,
        cutoff,
    };
    proof.verify_postimage_on(tx).await?;
    Ok(proof)
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::transaction::TransactionBehavior;

    fn timestamp(value: &str) -> DateTime<Utc> {
        parse_canonical_timestamp(value).expect("authored fixed clock")
    }
    const SAMPLE: &str = "2026-12-25 12:00:00.123456+00:00";
    const CUTOFF: &str = "2026-12-25 12:01:00.123456+00:00";

    // Independently authored local focused poll schema and recipe values.
    // No claim of full66 owner/catalogue/production lineage in these tests.
    async fn fixture(conn: &Connection) -> Result<()> {
        conn.execute("CREATE TABLE telegram_messages(chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,user_id INTEGER,
            text TEXT,raw_json TEXT NOT NULL,created_at TEXT,updated_at TEXT,poll_options TEXT,poll_snapshot_at TEXT,
            poll_update_id INTEGER,poll_origin TEXT,poll_delta_at TEXT,is_forwarded INTEGER NOT NULL DEFAULT 0,
            deleted_by_bot_at TEXT,spam_marked_at TEXT,PRIMARY KEY(chat_id,message_id))",()).await?;
        crate::db::polls::projection_store::embedded::init(conn).await?;
        conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,raw_json) VALUES(-1004242,101,7001,'{}')",()).await?;
        conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at)
            VALUES(-1004242,9811,123456,?1,?2,?3,?3,?3,981000,'own_bot',?4)",turso::params![
            "Synthetic vote replay question\nSynthetic vote replay description\nFirst option\nSecond option",
            r#"{"message_id":9811,"date":1798199940,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":123456,"is_bot":true,"first_name":"Authored bot"},"poll":{"id":"authored-full66-poll-answer-v1","question":"Synthetic vote replay question","description":"Synthetic vote replay description","options":[{"persistent_id":"authored-a","text":"First option","voter_count":1},{"persistent_id":"authored-b","text":"Second option","voter_count":0}],"total_voter_count":1,"is_closed":false,"is_anonymous":false,"type":"regular","allows_multiple_answers":false,"allows_revoting":true}}"#,
            "2026-12-25 11:59:00+00:00","2026-12-25 11:59:30.123456+00:00"]).await?;
        conn.execute("INSERT INTO telegram_poll_answers VALUES(-1004242,101,'user',7002,33,'[0]','[\"p1\"]'),(-1004242,101,'user',7003,34,'[]','[]'),(-1004242,9811,'user',7002,981001,'[0]','[\"authored-a\"]')",()).await?;
        conn.execute("INSERT INTO telegram_poll_option_events VALUES(-1004242,101,'p2',110,35,'{\"persistent_id\":\"p2\",\"text\":\"добавлено\"}'),(-1004242,101,'p3',111,NULL,NULL)",()).await?;
        conn.execute("INSERT INTO telegram_poll_inbox VALUES ('poll:fixture',31,7001,?1,'2026-01-03 00:00:00.000001+00:00',NULL),
            ('message:-1004242:101',32,NULL,?2,'2026-01-04 00:00:00+00:00','2026-01-02 00:00:00.100001+00:00'),
            ('poll:authored-full66-poll-answer-v1',981002,123456,?3,'2026-12-26 12:00:00.123456+00:00',NULL),
            ('poll:authored-full66-poll-answer-orphan-v1',981003,123456,?4,'2026-12-26 12:00:00.123456+00:00',NULL)",turso::params![
            r#"{"kind":"answer","option_ids":[0]}"#,
            r#"{"kind":"option_added","option_data":{"text":"синтетика"}}"#,
            r#"{"update_id":981002,"poll_answer":{"poll_id":"authored-full66-poll-answer-v1","user":{"id":7002,"is_bot":false,"first_name":"Authored voter"},"option_ids":[1],"option_persistent_ids":["authored-b"]}}"#,
            r#"{"update_id":981003,"poll_answer":{"poll_id":"authored-full66-poll-answer-orphan-v1","user":{"id":7002,"is_bot":false,"first_name":"Authored voter"},"option_ids":[0],"option_persistent_ids":["authored-answer-orphan-option"]}}"#]).await?;
        Ok(())
    }

    #[tokio::test]
    async fn held_answer_prune_then_full_replay_and_commit_readback() -> Result<()> {
        let immutable = turso::Builder::new_local(":memory:").build().await?;
        let source_conn = immutable.connect()?;
        fixture(&source_conn).await?;
        let source = read_authored_answer_source_on(&source_conn, timestamp(SAMPLE)).await?;
        let stage = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = stage.connect()?;
        fixture(&conn).await?;
        let cutoff = timestamp(CUTOFF);
        let post_prune = source.post_prune_bag_sha256()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            replay_authored_answer_on(&tx, cutoff, &source, &post_prune)
                .await
                .is_err()
        );
        assert_eq!(Facts::read(&tx).await?, source.facts);
        let held = prune_authored_answer_expired_on(&tx, cutoff, &source).await?;
        assert_eq!(held.prior_bag_sha256(), &source.prior_bag_sha256()?);
        assert_eq!(held.post_bag_sha256()?, post_prune);
        assert_eq!(held.cutoff(), CUTOFF);
        held.verify_postimage_on(&tx).await?;
        tx.rollback().await?;
        assert!(held.verify_postimage_on(&conn).await.is_err());
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let held = prune_authored_answer_expired_on(&tx, cutoff, &source).await?;
        tx.commit().await?;
        held.verify_postimage_on(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            replay_authored_answer_on(&tx, cutoff, &source, &[0; 32])
                .await
                .is_err()
        );
        assert_eq!(Facts::read(&tx).await?, source.facts.after_prune());
        let held = replay_authored_answer_on(&tx, cutoff, &source, &post_prune).await?;
        assert_eq!(held.prior_bag_sha256(), &post_prune);
        assert_eq!(held.cutoff(), CUTOFF);
        held.verify_postimage_on(&tx).await?;
        tx.rollback().await?;
        assert!(held.verify_postimage_on(&conn).await.is_err());
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let held = replay_authored_answer_on(&tx, cutoff, &source, &post_prune).await?;
        tx.commit().await?;
        held.verify_postimage_on(&conn).await?;
        assert_ne!(held.post_bag_sha256()?, post_prune);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            replay_authored_answer_on(&tx, cutoff, &source, &post_prune)
                .await
                .is_err()
        );
        tx.rollback().await?;
        held.verify_postimage_on(&conn).await?;
        assert_eq!(Facts::read(&source_conn).await?, source.facts);
        Ok(())
    }

    #[tokio::test]
    async fn held_answer_changed_foreign_rejected_or_expired_refuse_without_adoption() -> Result<()>
    {
        let immutable = turso::Builder::new_local(":memory:").build().await?;
        let original = immutable.connect()?;
        fixture(&original).await?;
        let source = read_authored_answer_source_on(&original, timestamp(SAMPLE)).await?;
        assert!(
            read_authored_answer_source_on(&original, timestamp(CUTOFF))
                .await
                .is_err()
        );
        let mut conn = turso::Builder::new_local(":memory:")
            .build()
            .await?
            .connect()?;
        fixture(&conn).await?;
        let cutoff = timestamp(CUTOFF);
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            prune_authored_answer_expired_on(
                &tx,
                timestamp("2026-12-26 12:00:00.123456+00:00"),
                &source
            )
            .await
            .is_err()
        );
        assert_eq!(Facts::read(&tx).await?, source.facts);
        tx.rollback().await?;
        for sql in [
            "UPDATE telegram_poll_inbox SET bot_id=123457 WHERE seq=981002",
            "UPDATE telegram_poll_inbox SET rejected_at='2026-12-25 12:00:00.123456+00:00' WHERE seq=981002",
            "UPDATE telegram_poll_inbox SET event='{}' WHERE seq=981002",
            "UPDATE telegram_messages SET user_id=123457 WHERE message_id=9811",
            "UPDATE telegram_messages SET is_forwarded=1 WHERE message_id=9811",
        ] {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute(sql, ()).await?;
            let changed = Facts::read(&tx).await?;
            assert!(
                read_authored_answer_source_on(&tx, timestamp(SAMPLE))
                    .await
                    .is_err()
            );
            assert!(
                prune_authored_answer_expired_on(&tx, cutoff, &source)
                    .await
                    .is_err()
            );
            assert_eq!(Facts::read(&tx).await?, changed);
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        prune_authored_answer_expired_on(&tx, cutoff, &source)
            .await?
            .verify_postimage_on(&tx)
            .await?;
        tx.commit().await?;
        for sql in [
            "UPDATE telegram_poll_inbox SET bot_id=123457 WHERE seq=981002",
            "UPDATE telegram_poll_inbox SET rejected_at='2026-12-25 12:00:00.123456+00:00' WHERE seq=981002",
            "UPDATE telegram_poll_inbox SET event='{}' WHERE seq=981003",
            "UPDATE telegram_poll_answers SET update_id=981002 WHERE message_id=9811",
            "UPDATE telegram_messages SET poll_delta_at='2026-12-25 12:01:00.123456+00:00' WHERE message_id=9811",
        ] {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute(sql, ()).await?;
            let changed = Facts::read(&tx).await?;
            assert!(
                replay_authored_answer_on(&tx, cutoff, &source, &source.post_prune_bag_sha256()?)
                    .await
                    .is_err()
            );
            assert_eq!(Facts::read(&tx).await?, changed);
            tx.rollback().await?;
        }
        assert_eq!(Facts::read(&original).await?, source.facts);
        Ok(())
    }
}
