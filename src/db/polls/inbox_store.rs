//! Transaction-local operations of the actual poll inbox. The caller must
//! hold the parent transaction (PG advisory locks, or Turso BEGIN IMMEDIATE).
//! This seam does not yet port parent resolution or mutation of poll answers.
use anyhow::Result;
use serde_json::Value;
use std::future::Future;

#[derive(Debug, PartialEq, Eq)]
pub struct StagedPollEvent {
    pub target: String,
    pub seq: i64,
    pub bot_id: Option<i64>,
    pub event: Value,
    pub expired: bool,
}

pub trait PollInbox {
    fn stage(
        &mut self,
        target: &str,
        seq: i64,
        bot_id: Option<i64>,
        event: Value,
    ) -> impl Future<Output = Result<()>> + Send;
    fn pending(
        &mut self,
        targets: &[String; 2],
    ) -> impl Future<Output = Result<Vec<StagedPollEvent>>> + Send;
    fn consume(&mut self, target: &str, seq: i64) -> impl Future<Output = Result<()>> + Send;
    fn quarantine(&mut self, target: &str, seq: i64) -> impl Future<Output = Result<()>> + Send;
    fn prune_expired(&mut self) -> impl Future<Output = Result<u64>> + Send;
}

impl PollInbox for sqlx::PgConnection {
    async fn stage(
        &mut self,
        target: &str,
        seq: i64,
        bot_id: Option<i64>,
        event: Value,
    ) -> Result<()> {
        sqlx::query(
            "insert into telegram_poll_inbox(target,seq,bot_id,event) values($1,$2,$3,$4)
                 on conflict(target,seq) do nothing",
        )
        .bind(target)
        .bind(seq)
        .bind(bot_id)
        .bind(event)
        .execute(self)
        .await?;
        Ok(())
    }
    async fn pending(&mut self, targets: &[String; 2]) -> Result<Vec<StagedPollEvent>> {
        let rows = sqlx::query_as::<_, (String, i64, Option<i64>, Value, bool)>(
            "select target,seq,bot_id,event,expires_at<=now() from telegram_poll_inbox
             where target=any($1) and rejected_at is null order by seq,target limit 256 for update",
        )
        .bind(&targets[..])
        .fetch_all(self)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(target, seq, bot_id, event, expired)| StagedPollEvent {
                target,
                seq,
                bot_id,
                event,
                expired,
            })
            .collect())
    }
    async fn consume(&mut self, target: &str, seq: i64) -> Result<()> {
        sqlx::query("delete from telegram_poll_inbox where target=$1 and seq=$2")
            .bind(target)
            .bind(seq)
            .execute(self)
            .await?;
        Ok(())
    }
    async fn quarantine(&mut self, target: &str, seq: i64) -> Result<()> {
        sqlx::query("update telegram_poll_inbox set rejected_at=now() where target=$1 and seq=$2")
            .bind(target)
            .bind(seq)
            .execute(self)
            .await?;
        Ok(())
    }
    async fn prune_expired(&mut self) -> Result<u64> {
        Ok(sqlx::query("delete from telegram_poll_inbox where ctid in (
            select ctid from telegram_poll_inbox where expires_at<=now() order by expires_at limit 128 for update skip locked)")
            .execute(self).await?.rows_affected())
    }
}

#[cfg(feature = "turso-origin-audit")]
#[path = "authored_expiry_prune.rs"]
pub(crate) mod authored_expiry_prune;

#[cfg(feature = "turso-ops")]
pub mod embedded {
    use super::*;
    use crate::db::turso_time::{canonical_imported_timestamp, canonical_timestamp};
    use chrono::Datelike;

    /// Target schema matches canonical imported PostgreSQL timestamp text.
    pub async fn init(conn: &turso::Connection) -> Result<()> {
        conn.execute(
            "CREATE TABLE IF NOT EXISTS telegram_poll_inbox (
            target TEXT NOT NULL, seq INTEGER NOT NULL, bot_id INTEGER,
            event TEXT NOT NULL CHECK(json_valid(event)),
            expires_at TEXT NOT NULL, rejected_at TEXT,
            PRIMARY KEY(target,seq))",
            (),
        )
        .await?;
        // Generic snapshots use canonical TEXT timestamps. Reject other
        // column representations even on empty tables.
        let mut rows = conn
            .query("PRAGMA table_info(telegram_poll_inbox)", ())
            .await?;
        let expected = [
            ("target", "TEXT", 1, 1),
            ("seq", "INTEGER", 1, 2),
            ("bot_id", "INTEGER", 0, 0),
            ("event", "TEXT", 1, 0),
            ("expires_at", "TEXT", 1, 0),
            ("rejected_at", "TEXT", 0, 0),
        ];
        for (name, ty, not_null, primary_key) in expected {
            let row = rows
                .next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("incompatible poll inbox schema"))?;
            anyhow::ensure!(
                row.get::<String>(1)? == name
                    && row.get::<String>(2)?.eq_ignore_ascii_case(ty)
                    && row.get::<i64>(3)? == not_null
                    && row.get::<i64>(5)? == primary_key,
                "incompatible poll inbox schema: require typed timestamp conversion and keys",
            );
        }
        anyhow::ensure!(
            rows.next().await?.is_none(),
            "incompatible poll inbox schema"
        );
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT expires_at,rejected_at,event FROM telegram_poll_inbox",
                (),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let expires: String = row.get(0)?;
            let rejected: Option<String> = row.get(1)?;
            let event: String = row.get(2)?;
            anyhow::ensure!(
                canonical_imported_timestamp(&expires)
                    && rejected.as_deref().is_none_or(canonical_imported_timestamp),
                "invalid imported poll inbox timestamp",
            );
            serde_json::from_str::<Value>(&event)?;
        }
        drop(rows);
        conn.execute(
            "CREATE INDEX IF NOT EXISTS telegram_poll_inbox_expiry
                      ON telegram_poll_inbox(expires_at)",
            (),
        )
        .await?;
        Ok(())
    }

    /// The transaction clock is fixed, like PostgreSQL NOW(). The caller
    /// must keep the connection inside BEGIN IMMEDIATE until all associated
    /// parent changes and inbox consumption commit or roll back together.
    pub struct Transaction<'a, 'conn> {
        pub(in crate::db::polls) conn: &'a turso::transaction::Transaction<'conn>,
        pub(in crate::db::polls) now: chrono::DateTime<chrono::Utc>,
        pub(in crate::db::polls) personal_words: Option<&'a crate::db::personal_words::Activation>,
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        decision_revision: Option<&'a crate::features::search_turso::native_revision::RevisionGate>,
    }
    impl<'a, 'conn> Transaction<'a, 'conn> {
        pub fn new(
            conn: &'a turso::transaction::Transaction<'conn>,
            now: chrono::DateTime<chrono::Utc>,
        ) -> Result<Self> {
            // PostgreSQL timestamptz is microsecond resolution.
            let now = chrono::DateTime::from_timestamp_micros(now.timestamp_micros())
                .ok_or_else(|| anyhow::anyhow!("invalid poll transaction time"))?;
            anyhow::ensure!(
                (0..=9999).contains(&now.year()),
                "invalid poll transaction time"
            );
            Ok(Self {
                conn,
                now,
                personal_words: None,
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                decision_revision: None,
            })
        }
        /// No ordinary caller selects this. A future complete synthetic
        /// owner must bind the same transaction/scope gate before either
        /// parent mutation. Current selected22/25 lack closure and refuse.
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        pub(crate) async fn with_decision_revision_for_test(
            mut self,
            chat: i64,
            gate: &'a crate::features::search_turso::native_revision::RevisionGate,
        ) -> Result<Self> {
            crate::db::native_decision_change::require_revision_closure_for_test(
                self.conn, chat, gate,
            )
            .await?;
            self.decision_revision = Some(gate);
            Ok(self)
        }
        pub(in crate::db::polls) async fn before_decision_message_change(
            &self,
            chat: i64,
            message: i32,
        ) -> Result<Option<crate::db::native_decision_change::OldMessageSource>> {
            use crate::db::native_decision_change as revocation;
            #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
            if let Some(gate) = self.decision_revision {
                return revocation::before_revision_message_change_for_test(
                    self.conn, chat, message, gate,
                )
                .await;
            }
            revocation::before_message_change(self.conn, chat, message).await
        }
        pub(crate) fn with_personal_words(
            mut self,
            activation: Option<&'a crate::db::personal_words::Activation>,
        ) -> Self {
            self.personal_words = activation;
            self
        }
    }

    impl PollInbox for Transaction<'_, '_> {
        async fn stage(
            &mut self,
            target: &str,
            seq: i64,
            bot_id: Option<i64>,
            event: Value,
        ) -> Result<()> {
            let expires = self
                .now
                .checked_add_signed(chrono::Duration::days(1))
                .ok_or_else(|| anyhow::anyhow!("poll inbox expiry overflow"))?;
            anyhow::ensure!(
                (0..=9999).contains(&expires.year()),
                "poll inbox expiry out of range"
            );
            self.conn
                .execute(
                    "INSERT INTO telegram_poll_inbox(target,seq,bot_id,event,expires_at)
                VALUES(?1,?2,?3,?4,?5) ON CONFLICT(target,seq) DO NOTHING",
                    turso::params![
                        target,
                        seq,
                        bot_id,
                        serde_json::to_string(&event)?,
                        canonical_timestamp(expires)
                    ],
                )
                .await?;
            Ok(())
        }
        async fn pending(&mut self, targets: &[String; 2]) -> Result<Vec<StagedPollEvent>> {
            let mut rows = self
                .conn
                .query(
                    "SELECT target,seq,bot_id,event,expires_at<=?3 FROM telegram_poll_inbox
                WHERE target IN (?1,?2) AND rejected_at IS NULL ORDER BY seq,target LIMIT 256",
                    turso::params![
                        targets[0].as_str(),
                        targets[1].as_str(),
                        canonical_timestamp(self.now)
                    ],
                )
                .await?;
            let mut result = Vec::new();
            while let Some(row) = rows.next().await? {
                result.push(StagedPollEvent {
                    target: row.get(0)?,
                    seq: row.get(1)?,
                    bot_id: row.get(2)?,
                    event: serde_json::from_str(&row.get::<String>(3)?)?,
                    expired: row.get::<i64>(4)? != 0,
                });
            }
            Ok(result)
        }
        async fn consume(&mut self, target: &str, seq: i64) -> Result<()> {
            self.conn
                .execute(
                    "DELETE FROM telegram_poll_inbox WHERE target=?1 AND seq=?2",
                    turso::params![target, seq],
                )
                .await?;
            Ok(())
        }
        async fn quarantine(&mut self, target: &str, seq: i64) -> Result<()> {
            self.conn
                .execute(
                    "UPDATE telegram_poll_inbox SET rejected_at=?3 WHERE target=?1 AND seq=?2",
                    turso::params![target, seq, canonical_timestamp(self.now)],
                )
                .await?;
            Ok(())
        }
        async fn prune_expired(&mut self) -> Result<u64> {
            // Fixed bounded key set under caller's write transaction. Avoid
            // re-evaluation of a LIMIT subquery while deleting rows.
            let mut rows = self
                .conn
                .query(
                    "SELECT target,seq FROM telegram_poll_inbox
                WHERE expires_at<=?1 ORDER BY expires_at,target,seq LIMIT 128",
                    turso::params![canonical_timestamp(self.now)],
                )
                .await?;
            let mut keys = Vec::new();
            while let Some(row) = rows.next().await? {
                keys.push((row.get::<String>(0)?, row.get::<i64>(1)?));
            }
            drop(rows);
            for (target, seq) in &keys {
                self.consume(target, *seq).await?;
            }
            Ok(keys.len() as u64)
        }
    }
}
