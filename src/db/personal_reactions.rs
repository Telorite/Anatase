//! Explicit V5 reaction component of the personal owner program.
//! Exact source facts and reversible per-actor counts, independent of current
//! bot status. Activation binds canonical objects and the shared source/applied
//! epoch fence; no production selector is introduced.
use crate::features::stats::{repo::TELEGRAM_SERVICE_USER_ID, turso::reaction_event_additions};
use anyhow::{Context, ensure};
use std::collections::BTreeMap;
use turso::{Connection, Value};

// The source fold is checked i64. Preserve positive totals above that range
// so removing a later snapshot can restore the fast path without rebuilding.
// A negative/malformed snapshot or event is a fallback marker, not a value.
// Decimal i128 is exact and canonical; never let SQL promote a sum to REAL.
pub(super) const DDL: &str = "CREATE TABLE native_personal_reaction_totals(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,received TEXT NOT NULL,given TEXT NOT NULL,bad_received INTEGER NOT NULL CHECK(typeof(bad_received)='integer' AND bad_received>=0),bad_given INTEGER NOT NULL CHECK(typeof(bad_given)='integer' AND bad_given>=0),PRIMARY KEY(chat_id,user_id))";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Counts {
    received: i128,
    given: i128,
    bad_received: i64,
    bad_given: i64,
}
impl Counts {
    fn add(self, delta: Self) -> anyhow::Result<Self> {
        Ok(Self {
            received: self
                .received
                .checked_add(delta.received)
                .context("received overflow")?,
            given: self
                .given
                .checked_add(delta.given)
                .context("given overflow")?,
            bad_received: self
                .bad_received
                .checked_add(delta.bad_received)
                .context("bad received overflow")?,
            bad_given: self
                .bad_given
                .checked_add(delta.bad_given)
                .context("bad given overflow")?,
        })
    }
    fn negated(self) -> anyhow::Result<Self> {
        Ok(Self {
            received: self
                .received
                .checked_neg()
                .context("received delta overflow")?,
            given: self.given.checked_neg().context("given delta overflow")?,
            bad_received: self
                .bad_received
                .checked_neg()
                .context("bad received delta overflow")?,
            bad_given: self
                .bad_given
                .checked_neg()
                .context("bad given delta overflow")?,
        })
    }
    fn validate(self) -> anyhow::Result<Self> {
        ensure!(
            self.received >= 0 && self.given >= 0 && self.bad_received >= 0 && self.bad_given >= 0,
            "reaction aggregate underflow"
        );
        Ok(self)
    }
    /// None means execute the original checked fold in the same read snapshot.
    fn fast(self) -> Option<(i64, i64)> {
        if self.bad_received != 0 || self.bad_given != 0 {
            return None;
        }
        Some((self.received.try_into().ok()?, self.given.try_into().ok()?))
    }
}

pub(super) type Fact = (i64, Counts);
pub(super) type Deltas = BTreeMap<i64, Counts>;

fn snapshot_fact(user: i64, raw: Value) -> Option<Fact> {
    if user == TELEGRAM_SERVICE_USER_ID {
        return None;
    }
    let counts = match raw {
        Value::Null => Counts::default(), // same COALESCE as the source fold
        Value::Integer(n) if n >= 0 => Counts {
            received: i128::from(n),
            ..Counts::default()
        },
        _ => Counts {
            bad_received: 1,
            ..Counts::default()
        },
    };
    (counts != Counts::default()).then_some((user, counts))
}
fn event_fact(user: i64, old: Value, new: Value) -> Option<Fact> {
    if user == TELEGRAM_SERVICE_USER_ID {
        return None;
    }
    let count = match (old, new) {
        (Value::Text(old), Value::Text(new)) => reaction_event_additions(&old, &new).ok(),
        _ => None,
    };
    let counts = match count {
        Some(n) => Counts {
            given: i128::from(n),
            ..Counts::default()
        },
        None => Counts {
            bad_given: 1,
            ..Counts::default()
        },
    };
    (counts != Counts::default()).then_some((user, counts))
}
pub(super) fn transition(
    deltas: &mut Deltas,
    old: Option<Fact>,
    new: Option<Fact>,
) -> anyhow::Result<()> {
    for (fact, remove) in [(old, true), (new, false)] {
        if let Some((actor, counts)) = fact {
            let dst = deltas.entry(actor).or_default();
            *dst = dst.add(if remove { counts.negated()? } else { counts })?;
        }
    }
    Ok(())
}

// Called before AND after either message mutation or snapshot mutation,
// inside the same immediate owner transaction. A snapshot can precede its
// message. A message can move author/channel or disappear; no parent FK.
// Current bot eligibility is deliberately independent of archived facts.
pub(super) async fn capture_snapshot(
    conn: &Connection,
    chat: i64,
    message: i64,
) -> anyhow::Result<Option<Fact>> {
    let mut rows = conn.query("SELECT m.user_id,rc.total_count FROM telegram_messages m JOIN telegram_message_reaction_counts rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id WHERE m.chat_id=?1 AND m.message_id=?2 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL", (chat,message)).await?;
    let fact = match rows.next().await? {
        Some(row) => snapshot_fact(row.get(0)?, row.get_value(1)?),
        None => None,
    };
    ensure!(
        rows.next().await?.is_none(),
        "nonunique reaction snapshot fact"
    );
    Ok(fact)
}
// One definition of the canonical totals, shared by the old test fixture
// view and the direct-final imported table reader. The imported profile
// intentionally owns tables and indexes only; it need not install a view.
#[cfg(test)]
const ORDERED_TOTALS_SELECT: &str = "
 SELECT chat_id,message_id,
 coalesce(max(CASE WHEN actor_kind=0 THEN total_count END),sum(CASE WHEN actor_kind!=0 THEN total_count END)) AS total_count,
 max(CASE WHEN actor_kind=0 THEN 1 ELSE 0 END) AS has_aggregate
 FROM telegram_message_reaction_state";

#[cfg(test)]
pub(crate) fn ordered_reaction_totals_relation(single_message: bool) -> String {
    let predicate = if single_message {
        "chat_id=?1 AND message_id=?2"
    } else {
        "chat_id=?1"
    };
    format!("({ORDERED_TOTALS_SELECT} WHERE {predicate} GROUP BY chat_id,message_id)")
}

#[cfg(test)]
pub(super) fn ordered_reaction_totals_view_ddl() -> String {
    format!(
        "CREATE VIEW telegram_message_reaction_totals AS{ORDERED_TOTALS_SELECT} GROUP BY chat_id,message_id"
    )
}

/// Experimental ordered epoch only. The canonical current relation is
/// authoritative, including its zero aggregate and actor-only totals. Keep
/// source receipt/activation distinct from the existing personal V5 program.
#[cfg(test)]
pub(super) async fn capture_state_v2(
    conn: &Connection,
    chat: i64,
    message: i64,
) -> anyhow::Result<Option<Fact>> {
    let relation = ordered_reaction_totals_relation(true);
    let sql = format!(
        "SELECT m.user_id,rc.total_count FROM telegram_messages m
         JOIN {relation} rc ON rc.chat_id=m.chat_id AND rc.message_id=m.message_id
         WHERE m.chat_id=?1 AND m.message_id=?2
           AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL"
    );
    let mut rows = conn.query(&sql, (chat, message)).await?;
    let fact = match rows.next().await? {
        Some(row) => snapshot_fact(row.get(0)?, row.get_value(1)?),
        None => None,
    };
    ensure!(
        rows.next().await?.is_none(),
        "nonunique canonical reaction total"
    );
    Ok(fact)
}

/// Only the isolated ordered fixture may materialize these facts; the old
/// Activation/source epoch and exact receipt layout are intentionally untouched.
#[cfg(test)]
pub(super) async fn bootstrap_state_v2_fixture(conn: &Connection, chat: i64) -> anyhow::Result<()> {
    let mut existing = conn
        .query(
            "SELECT 1 FROM native_personal_reaction_totals WHERE chat_id=?1 LIMIT 1",
            (chat,),
        )
        .await?;
    ensure!(
        existing.next().await?.is_none(),
        "ordered fixture already materialized"
    );
    drop(existing);
    let mut facts = Deltas::new();
    let relation = ordered_reaction_totals_relation(false);
    let sql = format!(
        "SELECT m.user_id,rc.total_count FROM {relation} rc
         JOIN telegram_messages m ON m.chat_id=rc.chat_id AND m.message_id=rc.message_id
         WHERE rc.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL"
    );
    let mut rows = conn.query(&sql, (chat,)).await?;
    while let Some(row) = rows.next().await? {
        transition(
            &mut facts,
            None,
            snapshot_fact(row.get(0)?, row.get_value(1)?),
        )?;
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT user_id,old_reactions,new_reactions FROM telegram_message_reactions
         WHERE chat_id=?1 AND user_id IS NOT NULL",
            (chat,),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        transition(
            &mut facts,
            None,
            event_fact(row.get(0)?, row.get_value(1)?, row.get_value(2)?),
        )?;
    }
    drop(rows);
    apply(conn, chat, facts).await
}

// Event rows have independent authored meaning (no required message parent).
// Duplicate suppression must use actual inserted id, never incoming payload.
pub(super) async fn capture_event(
    conn: &Connection,
    chat: i64,
    id: i64,
) -> anyhow::Result<Option<Fact>> {
    let mut rows=conn.query("SELECT user_id,old_reactions,new_reactions FROM telegram_message_reactions WHERE chat_id=?1 AND id=?2 AND user_id IS NOT NULL",(chat,id)).await?;
    let fact = match rows.next().await? {
        Some(row) => event_fact(row.get(0)?, row.get_value(1)?, row.get_value(2)?),
        None => None,
    };
    ensure!(
        rows.next().await?.is_none(),
        "nonunique archived reaction event"
    );
    Ok(fact)
}
fn decimal(value: &str) -> anyhow::Result<i128> {
    let n: i128 = value.parse().context("invalid exact reaction total")?;
    ensure!(n.to_string() == value, "noncanonical exact reaction total");
    Ok(n)
}
/// Decode a joined V5 actor row. Ranking only consumes received snapshots;
/// unsafe event additions are irrelevant, but corrupted persisted fields
/// remain a hard error. Valid legacy negative/overflow asks for source fold.
pub(super) fn rank_received(row: &turso::Row, offset: usize) -> anyhow::Result<Option<i64>> {
    let counts = Counts {
        received: decimal(&row.get::<String>(offset)?)?,
        given: decimal(&row.get::<String>(offset + 1)?)?,
        bad_received: row.get(offset + 2)?,
        bad_given: row.get(offset + 3)?,
    }
    .validate()?;
    Ok(if counts.bad_received == 0 {
        counts.received.try_into().ok()
    } else {
        None
    })
}
async fn stored(conn: &Connection, chat: i64, actor: i64) -> anyhow::Result<Option<Counts>> {
    let mut rows=conn.query("SELECT received,given,bad_received,bad_given FROM native_personal_reaction_totals WHERE chat_id=?1 AND user_id=?2",(chat,actor)).await?;
    let value = match rows.next().await? {
        Some(row) => Some(
            Counts {
                received: decimal(&row.get::<String>(0)?)?,
                given: decimal(&row.get::<String>(1)?)?,
                bad_received: row.get(2)?,
                bad_given: row.get(3)?,
            }
            .validate()?,
        ),
        None => None,
    };
    ensure!(
        rows.next().await?.is_none(),
        "nonunique reaction aggregate actor"
    );
    Ok(value)
}
pub(super) async fn apply(conn: &Connection, chat: i64, deltas: Deltas) -> anyhow::Result<()> {
    for (actor, delta) in deltas {
        if delta == Counts::default() {
            continue;
        }
        let old = stored(conn, chat, actor).await?;
        let new = old.unwrap_or_default().add(delta)?.validate()?;
        if new == Counts::default() {
            ensure!(old.is_some() && conn.execute("DELETE FROM native_personal_reaction_totals WHERE chat_id=?1 AND user_id=?2",(chat,actor)).await?==1,"reaction aggregate delete lost");
        } else {
            ensure!(conn.execute("INSERT INTO native_personal_reaction_totals VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(chat_id,user_id) DO UPDATE SET received=excluded.received,given=excluded.given,bad_received=excluded.bad_received,bad_given=excluded.bad_given",turso::params![chat,actor,new.received.to_string(),new.given.to_string(),new.bad_received,new.bad_given]).await?==1,"reaction aggregate write lost");
        }
    }
    Ok(())
}

// Distinct generation's source triggers do not change the V1/V2 programs.
// Track raw relevant fields even if effective facts are equal (e.g. -1→-2).
pub(super) fn add_objects(objects: &mut super::personal_words::Objects) {
    const TABLE: &str = "native_personal_reaction_totals";
    const STATE: &str = "native_personal_word_state";
    objects.insert(("table".into(), TABLE.into()), (TABLE.into(), DDL.into()));
    for (table, prefix, columns) in [
        (
            "telegram_message_reaction_counts",
            "snapshot",
            &["chat_id", "message_id", "total_count"][..],
        ),
        (
            "telegram_message_reactions",
            "event",
            &[
                "id",
                "chat_id",
                "message_id",
                "user_id",
                "old_reactions",
                "new_reactions",
            ][..],
        ),
    ] {
        let changed = columns
            .iter()
            .map(|column| format!("OLD.{column} IS NOT NEW.{column}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        for (verb, event, condition) in [
            (
                "insert",
                "INSERT".to_owned(),
                "NEW.chat_id=chat_id".to_owned(),
            ),
            (
                "delete",
                "DELETE".to_owned(),
                "OLD.chat_id=chat_id".to_owned(),
            ),
            (
                "update",
                format!("UPDATE OF {}", columns.join(",")),
                format!("(OLD.chat_id=chat_id OR NEW.chat_id=chat_id) AND ({changed})"),
            ),
        ] {
            let name = format!("native_personal_reaction_{prefix}_{verb}");
            let ddl = format!(
                "CREATE TRIGGER {name} AFTER {event} ON {table} BEGIN SELECT RAISE(ROLLBACK,'native personal reaction state unavailable') WHERE (SELECT count(*) FROM {STATE})<>1; SELECT RAISE(ROLLBACK,'native personal reaction epoch exhausted') WHERE EXISTS(SELECT 1 FROM {STATE} WHERE ({condition}) AND source_epoch>=9223372036854775807); UPDATE {STATE} SET source_epoch=source_epoch+1 WHERE ({condition}); END"
            );
            objects.insert(("trigger".into(), name), (table.into(), ddl));
        }
    }
    for (verb, condition) in [
        ("INSERT", "NEW.chat_id=chat_id"),
        ("DELETE", "OLD.chat_id=chat_id"),
        (
            "UPDATE",
            "NEW.chat_id=chat_id AND OLD.chat_id=chat_id AND OLD.user_id=NEW.user_id",
        ),
    ] {
        let name = format!(
            "native_personal_reaction_total_{}",
            verb.to_ascii_lowercase()
        );
        let ddl = format!(
            "CREATE TRIGGER {name} BEFORE {verb} ON {TABLE} BEGIN SELECT RAISE(ROLLBACK,'native personal reaction write without pending source') WHERE NOT EXISTS(SELECT 1 FROM {STATE} WHERE ({condition}) AND source_epoch=applied_epoch+1); END"
        );
        objects.insert(("trigger".into(), name), (TABLE.into(), ddl));
    }
}

// Snapshot key is immutable in the typed writer. Raw count (including
// impossible legacy/null values) determines whether a source trigger fired.
// An orphan snapshot still advances source epoch but has no actor fact.
pub(super) async fn raw_snapshot(
    conn: &Connection,
    chat: i64,
    message: i64,
) -> anyhow::Result<Option<Value>> {
    let mut rows=conn.query("SELECT total_count FROM telegram_message_reaction_counts WHERE chat_id=?1 AND message_id=?2",(chat,message)).await?;
    let raw = rows.next().await?.map(|row| row.get_value(0)).transpose()?;
    ensure!(
        rows.next().await?.is_none(),
        "nonunique raw reaction snapshot"
    );
    Ok(raw)
}

// Bootstrap exact actor facts before source-write guards are installed.
// Verify every stored aggregate against the canonical source fold in this
// same immediate transaction. Return a deterministic materialization digest.
async fn source_facts(conn: &Connection, chat: i64) -> anyhow::Result<Deltas> {
    let mut facts = Deltas::new();
    let mut rows=conn.query("SELECT m.user_id,rc.total_count FROM telegram_message_reaction_counts rc JOIN telegram_messages m ON m.chat_id=rc.chat_id AND m.message_id=rc.message_id WHERE rc.chat_id=?1 AND m.user_id IS NOT NULL AND m.source_channel_id IS NULL",(chat,)).await?;
    while let Some(row) = rows.next().await? {
        transition(
            &mut facts,
            None,
            snapshot_fact(row.get(0)?, row.get_value(1)?),
        )?;
    }
    drop(rows);
    let mut rows=conn.query("SELECT user_id,old_reactions,new_reactions FROM telegram_message_reactions WHERE chat_id=?1 AND user_id IS NOT NULL",(chat,)).await?;
    while let Some(row) = rows.next().await? {
        transition(
            &mut facts,
            None,
            event_fact(row.get(0)?, row.get_value(1)?, row.get_value(2)?),
        )?;
    }
    drop(rows);
    Ok(facts)
}
pub(super) async fn backfill(conn: &Connection, chat: i64) -> anyhow::Result<String> {
    let facts = source_facts(conn, chat).await?;
    apply(conn, chat, facts.clone()).await?;
    verify_facts(conn, chat, &facts).await
}
#[cfg(test)]
pub(super) async fn verify_backfill(conn: &Connection, chat: i64) -> anyhow::Result<String> {
    verify_facts(conn, chat, &source_facts(conn, chat).await?).await
}
async fn verify_facts(conn: &Connection, chat: i64, facts: &Deltas) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};
    let mut rows=conn.query("SELECT user_id,received,given,bad_received,bad_given FROM native_personal_reaction_totals WHERE chat_id=?1 ORDER BY user_id",(chat,)).await?;
    let mut digest = Sha256::new();
    for (&actor, expected) in facts {
        let row = rows
            .next()
            .await?
            .context("missing backfilled reaction actor")?;
        let actual = Counts {
            received: decimal(&row.get::<String>(1)?)?,
            given: decimal(&row.get::<String>(2)?)?,
            bad_received: row.get(3)?,
            bad_given: row.get(4)?,
        }
        .validate()?;
        ensure!(
            row.get::<i64>(0)? == actor && actual == *expected,
            "backfilled reaction actor mismatch"
        );
        digest.update(actor.to_le_bytes());
        digest.update(actual.received.to_le_bytes());
        digest.update(actual.given.to_le_bytes());
        digest.update(actual.bad_received.to_le_bytes());
        digest.update(actual.bad_given.to_le_bytes());
    }
    ensure!(
        rows.next().await?.is_none(),
        "unexpected backfilled reaction actor"
    );
    Ok(digest
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Current bot flag is looked up in the caller's validated SQL snapshot.
/// None requests the original source fold for legacy values or i64 overflow.
pub(super) async fn read_fast(
    conn: &Connection,
    chat: i64,
    actor: i64,
) -> anyhow::Result<Option<(i64, i64)>> {
    let mut rows=conn.query("SELECT 1 WHERE ?1<>?2 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?1),0)=0",(actor,TELEGRAM_SERVICE_USER_ID)).await?;
    let eligible = rows.next().await?.is_some();
    ensure!(
        rows.next().await?.is_none(),
        "reaction actor eligibility not scalar"
    );
    drop(rows);
    if !eligible {
        return Ok(Some((0, 0)));
    }
    Ok(stored(conn, chat, actor).await?.unwrap_or_default().fast())
}

pub(super) async fn validate_scope(conn: &Connection, chat: i64) -> anyhow::Result<()> {
    for sql in [
        "SELECT 1 FROM native_personal_reaction_totals WHERE chat_id<?1 LIMIT 1",
        "SELECT 1 FROM native_personal_reaction_totals WHERE chat_id>?1 LIMIT 1",
    ] {
        let mut rows = conn.query(sql, (chat,)).await?;
        ensure!(
            rows.next().await?.is_none(),
            "foreign scope in personal reaction aggregate"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reversible_wide_overflow_and_bad_source_markers() -> anyhow::Result<()> {
        let max = snapshot_fact(42, Value::Integer(i64::MAX)).unwrap().1;
        let one = snapshot_fact(42, Value::Integer(1)).unwrap().1;
        let bad = snapshot_fact(42, Value::Integer(-1)).unwrap().1;
        let wide = max.add(one)?.validate()?;
        assert_eq!(wide.fast(), None);
        assert_eq!(wide.add(one.negated()?)?.fast(), Some((i64::MAX, 0)));
        assert_eq!(max.add(bad)?.fast(), None);
        assert_eq!(
            max.add(bad)?.add(bad.negated()?)?.fast(),
            Some((i64::MAX, 0))
        );
        assert!(Counts::default().add(one.negated()?)?.validate().is_err());
        assert!(decimal("001").is_err());
        assert!(decimal("-0").is_err());
        assert_eq!(
            snapshot_fact(42, Value::Real(2.0)).unwrap().1.bad_received,
            1
        );
        assert!(snapshot_fact(42, Value::Null).is_none());
        assert!(snapshot_fact(TELEGRAM_SERVICE_USER_ID, Value::Integer(100)).is_none());
        Ok(())
    }
    #[test]
    fn event_semantics_duplicate_and_malformed() {
        let old = Value::Text(r#"[{"type":"emoji","emoji":"👍"}]"#.into());
        let new = Value::Text(
            r#"[{"type":"emoji","emoji":"👍"},{"type":"paid"},{"type":"paid"}]"#.into(),
        );
        assert_eq!(
            event_fact(42, old.clone(), new).unwrap().1.fast(),
            Some((0, 2))
        );
        assert!(event_fact(42, old.clone(), old.clone()).is_none());
        assert_eq!(
            event_fact(
                42,
                old,
                Value::Text(r#"[{"type":"paid","unknown":true}]"#.into())
            )
            .unwrap()
            .1
            .fast(),
            None
        );
    }
    #[tokio::test]
    async fn staged_reaction_capture_lifecycle() -> anyhow::Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        for sql in [
            DDL,
            "CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,PRIMARY KEY(chat_id,message_id))",
            "CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER,PRIMARY KEY(chat_id,message_id))",
            "CREATE TABLE telegram_message_reactions(id INTEGER PRIMARY KEY,chat_id INTEGER,user_id INTEGER,old_reactions TEXT,new_reactions TEXT)",
            "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,is_bot INTEGER)",
        ] {
            conn.execute(sql, ()).await?;
        }
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        async fn change(conn: &Connection, sql: &str) -> anyhow::Result<()> {
            let old = capture_snapshot(conn, -42, 7).await?;
            conn.execute(sql, ()).await?;
            let new = capture_snapshot(conn, -42, 7).await?;
            let mut deltas = Deltas::new();
            transition(&mut deltas, old, new)?;
            apply(conn, -42, deltas).await
        }
        change(
            &tx,
            "INSERT INTO telegram_message_reaction_counts VALUES(-42,7,9)",
        )
        .await?;
        assert!(stored(&tx, -42, 100).await?.is_none());
        change(&tx, "INSERT INTO telegram_messages VALUES(-42,7,100,NULL)").await?;
        assert_eq!(stored(&tx, -42, 100).await?.unwrap().fast(), Some((9, 0)));
        change(
            &tx,
            "UPDATE telegram_message_reaction_counts SET total_count=4",
        )
        .await?;
        change(
            &tx,
            "UPDATE telegram_message_reaction_counts SET total_count=4",
        )
        .await?;
        assert_eq!(stored(&tx, -42, 100).await?.unwrap().fast(), Some((4, 0)));
        change(&tx, "UPDATE telegram_messages SET user_id=101").await?;
        assert!(stored(&tx, -42, 100).await?.is_none());
        assert_eq!(stored(&tx, -42, 101).await?.unwrap().fast(), Some((4, 0)));
        change(&tx, "UPDATE telegram_messages SET source_channel_id=-99").await?;
        assert!(stored(&tx, -42, 101).await?.is_none());
        change(&tx, "UPDATE telegram_messages SET source_channel_id=NULL").await?;
        change(&tx, "DELETE FROM telegram_messages").await?;
        assert!(stored(&tx, -42, 101).await?.is_none());
        change(&tx, "INSERT INTO telegram_messages VALUES(-42,7,101,NULL)").await?;
        tx.execute("INSERT INTO telegram_message_reactions VALUES(1,-42,101,'[]','[{\"type\":\"paid\"},{\"type\":\"paid\"}]')",()).await?;
        let mut d = Deltas::new();
        transition(&mut d, None, capture_event(&tx, -42, 1).await?)?;
        apply(&tx, -42, d).await?;
        assert_eq!(stored(&tx, -42, 101).await?.unwrap().fast(), Some((4, 2)));
        assert_eq!(read_fast(&tx, -42, 101).await?, Some((4, 2)));
        tx.execute("INSERT INTO telegram_user_profiles VALUES(101,1)", ())
            .await?;
        assert_eq!(read_fast(&tx, -42, 101).await?, Some((0, 0)));
        tx.execute(
            "UPDATE telegram_user_profiles SET is_bot=0 WHERE telegram_user_id=101",
            (),
        )
        .await?;
        assert_eq!(read_fast(&tx, -42, 101).await?, Some((4, 2)));
        assert_eq!(read_fast(&tx, -43, 101).await?, Some((0, 0)));
        // Independent source facts: count snapshot removal doesn't remove additions.
        change(&tx, "DELETE FROM telegram_message_reaction_counts").await?;
        assert_eq!(stored(&tx, -42, 101).await?.unwrap().fast(), Some((0, 2)));
        tx.rollback().await?;
        assert!(stored(&conn, -42, 101).await?.is_none());
        assert!(capture_event(&conn, -42, 1).await?.is_none());
        Ok(())
    }
}
