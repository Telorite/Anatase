//! Held expiry-only reducer for the exact authored terminal-legacy fixture.
//! No owner, replay, commit, checkpoint, transport or request authority.
//! The future caller must independently verify the full66 source identity,
//! current retained owner/clock, canonical schema and held IMMEDIATE write
//! transaction, then verify every unchanged owner invariant before commit.
use super::{PollInbox, embedded::Transaction};
use crate::db::turso_time::canonical_timestamp;
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Row {
    target: String,
    seq: i64,
    bot_id: Option<i64>,
    event: String,
    expires_at: String,
    rejected_at: Option<String>,
}

async fn read_fixture_bag(conn: &turso::Connection) -> Result<Vec<Row>> {
    // This is an exact authored-two-row precondition, not a maintenance
    // candidate limit. Any third row refuses the whole operation.
    let mut rows = conn.query("SELECT target,seq,bot_id,event,expires_at,rejected_at FROM telegram_poll_inbox ORDER BY target,seq LIMIT 3", ()).await?;
    let mut bag = Vec::new();
    while let Some(row) = rows.next().await? {
        bag.push(Row {
            target: row.get(0)?,
            seq: row.get(1)?,
            bot_id: row.get(2)?,
            event: row.get(3)?,
            expires_at: row.get(4)?,
            rejected_at: row.get(5)?,
        });
    }
    ensure!(bag.len() <= 2, "unexpected authored poll inbox rows");
    Ok(bag)
}

fn bag_digest(bag: &[Row]) -> Result<[u8; 32]> {
    let mut sha = Sha256::new();
    sha.update(b"anatase-authored-poll-expiry-bag-v1\0");
    // The raw payload string, not a reserialized parsed value, is bound
    // together with all six stored fields in canonical key order.
    sha.update(serde_json::to_vec(bag)?);
    Ok(sha.finalize().into())
}

fn verify_fixture_preimage(bag: &[Row]) -> Result<()> {
    let expected = [
        (
            "message:-1004242:101",
            32,
            None,
            json!({"kind":"option_added","option_data":{"text":"синтетика"}}),
            "2026-01-04 00:00:00+00:00",
            Some("2026-01-02 00:00:00.100001+00:00"),
        ),
        (
            "poll:fixture",
            31,
            Some(7001),
            json!({"kind":"answer","option_ids":[0]}),
            "2026-01-03 00:00:00.000001+00:00",
            None,
        ),
    ];
    ensure!(
        bag.len() == expected.len(),
        "authored poll inbox size differs"
    );
    for (row, (target, seq, bot, value, expires, rejected)) in bag.iter().zip(expected) {
        ensure!(
            row.target == target
                && row.seq == seq
                && row.bot_id == bot
                && serde_json::from_str::<Value>(&row.event)? == value
                && row.expires_at == expires
                && row.rejected_at.as_deref() == rejected,
            "authored poll inbox preimage differs"
        );
    }
    Ok(())
}

/// Read-only comparison on the separately verified immutable authored
/// source. The caller must retain its independent source identity/pins and
/// pass this digest unchanged to the stage transaction. Never self-pin from
/// the mutable staged database as a substitute for that comparison.
pub(crate) async fn authored_expiry_source_digest_on(conn: &turso::Connection) -> Result<[u8; 32]> {
    let bag = read_fixture_bag(conn).await?;
    verify_fixture_preimage(&bag)?;
    bag_digest(&bag)
}

/// The exact held transaction result. This cannot prove a durable commit;
/// the real owner must commit conclusively, read back under retained locks,
/// and publish an independent checkpoint. Never turn this into an ACK permit.
#[must_use]
pub(crate) struct HeldAuthoredExpiryPrune {
    prior_bag_sha256: [u8; 32],
    post_bag_sha256: [u8; 32],
    cutoff: String,
    removed: u64,
}
impl HeldAuthoredExpiryPrune {
    pub(crate) fn prior_bag_sha256(&self) -> &[u8; 32] {
        &self.prior_bag_sha256
    }
    pub(crate) fn post_bag_sha256(&self) -> &[u8; 32] {
        &self.post_bag_sha256
    }
    pub(crate) fn cutoff(&self) -> &str {
        &self.cutoff
    }
    pub(crate) fn removed(&self) -> u64 {
        self.removed
    }

    pub(crate) async fn verify_postimage_on(&self, conn: &turso::Connection) -> Result<()> {
        let bag = read_fixture_bag(conn).await?;
        ensure!(
            bag.is_empty() && bag_digest(&bag)? == self.post_bag_sha256 && self.removed == 2,
            "authored expiry prune postimage differs"
        );
        Ok(())
    }
}

/// Reuse the ordinary embedded bounded expiry reducer verbatim. No parent
/// decoding, replay, quarantine, receipt, lexical or derived mutation here.
/// Any error requires rollback by the independently verified held owner.
pub(crate) async fn prune_authored_expired_on(
    tx: &turso::transaction::Transaction<'_>,
    now: DateTime<Utc>,
    independently_pinned_prior: &[u8; 32],
) -> Result<HeldAuthoredExpiryPrune> {
    let mut store = Transaction::new(tx, now)?;
    let cutoff = canonical_timestamp(store.now);
    let before = read_fixture_bag(tx).await?;
    verify_fixture_preimage(&before)?;
    let prior_bag_sha256 = bag_digest(&before)?;
    ensure!(
        &prior_bag_sha256 == independently_pinned_prior,
        "authored poll inbox differs from independently pinned source"
    );
    ensure!(
        before
            .iter()
            .all(|row| row.expires_at.as_str() <= cutoff.as_str()),
        "authored poll inbox not yet expired"
    );
    // Shared production maintenance reducer selects the bounded expired key
    // set and deletes it under this same held write transaction.
    let removed = store.prune_expired().await?;
    let after = read_fixture_bag(tx).await?;
    ensure!(
        removed == 2 && after.is_empty(),
        "authored expiry prune did not remove exactly two rows"
    );
    Ok(HeldAuthoredExpiryPrune {
        prior_bag_sha256,
        post_bag_sha256: bag_digest(&after)?,
        cutoff,
        removed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::turso_time::parse_canonical_timestamp;
    use turso::transaction::TransactionBehavior;

    async fn fixture(conn: &turso::Connection) -> Result<()> {
        super::super::embedded::init(conn).await?;
        // Independent source facts from tools/turso-migration/real-schema/
        // unified_source_fixture.sql, not generated from the validator.
        conn.execute(
            "INSERT INTO telegram_poll_inbox VALUES(?1,31,7001,?2,?3,NULL)",
            (
                "poll:fixture",
                r#"{"kind":"answer","option_ids":[0]}"#,
                "2026-01-03 00:00:00.000001+00:00",
            ),
        )
        .await?;
        conn.execute(
            "INSERT INTO telegram_poll_inbox VALUES(?1,32,NULL,?2,?3,?4)",
            (
                "message:-1004242:101",
                r#"{"kind":"option_added","option_data":{"text":"синтетика"}}"#,
                "2026-01-04 00:00:00+00:00",
                "2026-01-02 00:00:00.100001+00:00",
            ),
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn exact_expiry_held_rollback_commit_and_repeat_refusal() -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        fixture(&conn).await?;
        let before = read_fixture_bag(&conn).await?;
        let source_pin = authored_expiry_source_digest_on(&conn).await?;
        let cutoff = parse_canonical_timestamp("2026-01-04 00:00:00+00:00").unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let proof = prune_authored_expired_on(&tx, cutoff, &source_pin).await?;
        assert_eq!(proof.removed(), 2);
        assert_eq!(proof.cutoff(), "2026-01-04 00:00:00+00:00");
        assert_eq!(proof.prior_bag_sha256(), &bag_digest(&before)?);
        assert_eq!(proof.post_bag_sha256(), &bag_digest(&[])?);
        proof.verify_postimage_on(&tx).await?;
        tx.rollback().await?;
        assert_eq!(read_fixture_bag(&conn).await?, before);
        assert!(proof.verify_postimage_on(&conn).await.is_err());
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let proof = prune_authored_expired_on(&tx, cutoff, &source_pin).await?;
        tx.commit().await?;
        proof.verify_postimage_on(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            prune_authored_expired_on(&tx, cutoff, &source_pin)
                .await
                .is_err()
        );
        tx.rollback().await?;
        proof.verify_postimage_on(&conn).await?;
        Ok(())
    }

    #[tokio::test]
    async fn nonexpired_and_changed_fixture_refuse_before_delete() -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        fixture(&conn).await?;
        let before = read_fixture_bag(&conn).await?;
        let source_pin = authored_expiry_source_digest_on(&conn).await?;
        let too_early = parse_canonical_timestamp("2026-01-03 23:59:59.999999+00:00").unwrap();
        let cutoff = parse_canonical_timestamp("2026-01-04 00:00:00+00:00").unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(
            prune_authored_expired_on(&tx, too_early, &source_pin)
                .await
                .is_err()
        );
        assert_eq!(read_fixture_bag(&tx).await?, before);
        assert!(
            prune_authored_expired_on(&tx, cutoff, &[0; 32])
                .await
                .is_err()
        );
        assert_eq!(read_fixture_bag(&tx).await?, before);
        tx.rollback().await?;
        for sql in [
            "UPDATE telegram_poll_inbox SET bot_id=123456 WHERE seq=31",
            "UPDATE telegram_poll_inbox SET event='{}' WHERE seq=31",
            "UPDATE telegram_poll_inbox SET event=' { \"kind\": \"answer\", \"option_ids\": [0] } ' WHERE seq=31",
            "UPDATE telegram_poll_inbox SET expires_at='2026-01-03 00:00:00+00:00' WHERE seq=31",
            "UPDATE telegram_poll_inbox SET rejected_at=NULL WHERE seq=32",
            "DELETE FROM telegram_poll_inbox WHERE seq=31",
        ] {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute(sql, ()).await?;
            let changed = read_fixture_bag(&tx).await?;
            assert!(
                prune_authored_expired_on(&tx, cutoff, &source_pin)
                    .await
                    .is_err()
            );
            assert_eq!(read_fixture_bag(&tx).await?, changed);
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("INSERT INTO telegram_poll_inbox VALUES ('poll:extra',33,NULL,'{}','2026-01-02 00:00:00+00:00',NULL)", ()).await?;
        assert!(
            prune_authored_expired_on(&tx, cutoff, &source_pin)
                .await
                .is_err()
        );
        let mut rows = tx
            .query("SELECT COUNT(*) FROM telegram_poll_inbox", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
        drop(rows);
        tx.rollback().await?;
        assert_eq!(read_fixture_bag(&conn).await?, before);
        Ok(())
    }
}
