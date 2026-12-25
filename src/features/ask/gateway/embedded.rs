//! Staged, already-authorized instance/chat gateway lease store. No live I/O.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use std::{path::Path, sync::Arc, time::Duration};
use turso::Connection;
use uuid::Uuid;

use crate::db::{
    turso_native::norm_ddl,
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};

pub const GATEWAY_DDL: &str = "CREATE TABLE ask_gateway_invocations (
 instance_id TEXT NOT NULL, chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer'),
 message_id INTEGER NOT NULL CHECK(typeof(message_id)='integer' AND message_id BETWEEN -2147483648 AND 2147483647),
 claim_token TEXT NOT NULL CHECK(length(claim_token)=36), lease_until TEXT NOT NULL,
 completed_at TEXT, created_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,chat_id,message_id))";
pub const GATEWAY_INDEX: &str = "CREATE INDEX ask_gateway_invocations_expired_lease_idx ON ask_gateway_invocations(lease_until) WHERE completed_at IS NULL";

pub struct TursoAskGateway {
    db: turso::Database,
    instance: String,
    chat_id: i64,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl TursoAskGateway {
    pub async fn open_with_clock(
        path: &Path,
        instance: &str,
        chat_id: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(path.is_file(), "native gateway must be prepared offline");
        let db = turso::Builder::new_local(path.to_str().context("native gateway path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, instance, chat_id, clock).await
    }
    pub async fn from_database(
        db: turso::Database,
        instance: &str,
        chat_id: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            !instance.is_empty() && chat_id != 0,
            "invalid gateway scope"
        );
        let gateway = Self {
            db,
            instance: instance.into(),
            chat_id,
            clock: Arc::new(clock),
        };
        let c = gateway.connect()?;
        for (name, kind, ddl) in [
            ("ask_gateway_invocations", "table", GATEWAY_DDL),
            (
                "ask_gateway_invocations_expired_lease_idx",
                "index",
                GATEWAY_INDEX,
            ),
        ] {
            let mut rows = c
                .query(
                    "SELECT sql FROM sqlite_schema WHERE name=? AND type=?",
                    (name, kind),
                )
                .await?;
            let actual = rows
                .next()
                .await?
                .context("missing gateway schema")?
                .get::<String>(0)?;
            ensure!(
                rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
                "invalid gateway schema"
            );
        }
        let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE tbl_name='ask_gateway_invocations' AND (type='trigger' OR (type='index' AND sql IS NOT NULL AND name<>'ask_gateway_invocations_expired_lease_idx')) LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected gateway schema object"
        );
        drop(rows);
        let mut rows=c.query("SELECT claim_token,lease_until,created_at,completed_at FROM ask_gateway_invocations",()).await?;
        while let Some(row) = rows.next().await? {
            let token = row.get::<String>(0)?;
            ensure!(
                Uuid::parse_str(&token).is_ok_and(|v| v.to_string() == token),
                "invalid gateway claim identity"
            );
            for idx in [1, 2] {
                ensure!(
                    parse_canonical_timestamp(&row.get::<String>(idx)?).is_some(),
                    "invalid gateway timestamp"
                );
            }
            if let Some(value) = row.get::<Option<String>>(3)? {
                ensure!(
                    parse_canonical_timestamp(&value).is_some(),
                    "invalid gateway completion timestamp"
                );
            }
        }
        Ok(gateway)
    }
    fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(Duration::from_secs(5))?;
        Ok(c)
    }
    fn now(&self) -> Result<DateTime<Utc>> {
        DateTime::from_timestamp_micros((self.clock)().timestamp_micros())
            .context("gateway clock range")
    }
    fn stamp(value: DateTime<Utc>) -> Result<String> {
        let s = canonical_timestamp(value);
        ensure!(
            parse_canonical_timestamp(&s).is_some(),
            "unsupported gateway timestamp"
        );
        Ok(s)
    }
    /// Same 15-minute claim/replacement rule as PG. The opportunistic
    /// prune is scoped; a future authorized housekeeping worker must cover
    /// inactive chats rather than use this bound store as an unscoped API.
    pub async fn claim_update(&self, message_id: i32) -> Result<Option<Uuid>> {
        let c = self.connect()?;
        let now = self.now()?;
        let cutoff = Self::stamp(
            now.checked_sub_signed(TimeDelta::days(1))
                .context("gateway cutoff")?,
        )?;
        c.execute("DELETE FROM ask_gateway_invocations WHERE instance_id=?1 AND chat_id=?2 AND completed_at IS NULL AND lease_until<?3",
          turso::params![self.instance.as_str(),self.chat_id,cutoff]).await?;
        let id = Uuid::new_v4();
        let lease = Self::stamp(
            now.checked_add_signed(TimeDelta::minutes(15))
                .context("gateway lease")?,
        )?;
        let mut rows=c.query("INSERT INTO ask_gateway_invocations(instance_id,chat_id,message_id,claim_token,lease_until,created_at)
          VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(instance_id,chat_id,message_id) DO UPDATE SET
          claim_token=excluded.claim_token,lease_until=excluded.lease_until
          WHERE ask_gateway_invocations.completed_at IS NULL AND ask_gateway_invocations.lease_until<=?6 RETURNING claim_token",
          turso::params![self.instance.as_str(),self.chat_id,i64::from(message_id),id.to_string(),lease,Self::stamp(now)?]).await?;
        if let Some(row) = rows.next().await? {
            ensure!(
                row.get::<String>(0)? == id.to_string() && rows.next().await?.is_none(),
                "unexpected gateway claim result"
            );
            Ok(Some(id))
        } else {
            Ok(None)
        }
    }
    pub async fn complete_update(&self, message_id: i32, token: Uuid) -> Result<()> {
        self.connect()?.execute("UPDATE ask_gateway_invocations SET completed_at=?5 WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND completed_at IS NULL",
          turso::params![self.instance.as_str(),self.chat_id,i64::from(message_id),token.to_string(),Self::stamp(self.now()?)?]).await?;
        Ok(())
    }
    pub async fn renew_update(&self, message_id: i32, token: Uuid) -> Result<bool> {
        let lease = Self::stamp(
            self.now()?
                .checked_add_signed(TimeDelta::minutes(15))
                .context("gateway lease")?,
        )?;
        Ok(self.connect()?.execute("UPDATE ask_gateway_invocations SET lease_until=?5 WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND completed_at IS NULL",
          turso::params![self.instance.as_str(),self.chat_id,i64::from(message_id),token.to_string(),lease]).await?==1)
    }
    pub async fn release_update(&self, message_id: i32, token: Uuid) -> Result<()> {
        self.connect()?.execute("DELETE FROM ask_gateway_invocations WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND completed_at IS NULL",
          turso::params![self.instance.as_str(),self.chat_id,i64::from(message_id),token.to_string()]).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn scoped_claim_replacement_and_terminal_reopen() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("gateway.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        c.execute(GATEWAY_DDL, ()).await?;
        c.execute(GATEWAY_INDEX, ()).await?;
        drop(c);
        let now = Arc::new(std::sync::Mutex::new(Utc::now()));
        let clock = now.clone();
        let one = TursoAskGateway::from_database(db.clone(), "fixture", -1001, move || {
            *clock.lock().unwrap()
        })
        .await?;
        let two = TursoAskGateway::from_database(db, "other", -1001, Utc::now).await?;
        let first = one.claim_update(1).await?.context("first claim")?;
        let other = two
            .claim_update(1)
            .await?
            .context("scope-separated claim")?;
        assert!(one.claim_update(1).await?.is_none());
        assert!(!one.renew_update(1, other).await?);
        *now.lock().unwrap() += TimeDelta::minutes(15);
        let second = one.claim_update(1).await?.context("expired replacement")?;
        assert_ne!(first, second);
        assert!(!one.renew_update(1, first).await?);
        one.complete_update(1, first).await?;
        one.release_update(1, first).await?;
        assert!(one.renew_update(1, second).await?);
        one.complete_update(1, second).await?;
        assert!(!one.renew_update(1, second).await?);
        one.release_update(1, second).await?;
        assert!(two.renew_update(1, other).await?);
        let retry = one.claim_update(2).await?.context("second update")?;
        one.release_update(2, retry).await?;
        assert!(one.claim_update(2).await?.is_some());
        *now.lock().unwrap() += TimeDelta::days(2);
        // A completed invocation remains terminal even far beyond claim TTL.
        assert!(one.claim_update(1).await?.is_none());
        drop(one);
        drop(two);
        let clock = now.clone();
        let reopened = TursoAskGateway::open_with_clock(&path, "fixture", -1001, move || {
            *clock.lock().unwrap()
        })
        .await?;
        assert!(reopened.claim_update(1).await?.is_none());
        assert!(reopened.claim_update(2).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires fresh disposable loopback PostgreSQL ask_gateway_fixture"]
    async fn postgres_gateway_fencing_oracle() -> Result<()> {
        let dsn = std::env::var("TEST_ASK_GATEWAY_DATABASE_URL")
            .context("missing isolated fixture DSN")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_gateway_fixture",
            "not an isolated gateway fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_gateway_fixture",
            "wrong fixture database"
        );
        sqlx::raw_sql(include_str!(
            "../../../../migrations/20261108130000_ask_gateway_invocations.sql"
        ))
        .execute(&pool)
        .await?;
        let instance = format!("fixture-{}", Uuid::new_v4());
        let chat = -700001;
        let temp = tempfile::tempdir()?;
        let db = turso::Builder::new_local(temp.path().join("gateway.db").to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        c.execute(GATEWAY_DDL, ()).await?;
        c.execute(GATEWAY_INDEX, ()).await?;
        drop(c);
        let now = Arc::new(std::sync::Mutex::new(Utc::now()));
        let clock = now.clone();
        let repo =
            TursoAskGateway::from_database(db, &instance, chat, move || *clock.lock().unwrap())
                .await?;
        let pg_first = super::super::claim_update(&pool, &instance, chat, 1)
            .await?
            .context("PG initial claim")?;
        let first = repo
            .claim_update(1)
            .await?
            .context("native initial claim")?;
        assert_eq!(
            super::super::claim_update(&pool, &instance, chat, 1)
                .await?
                .is_none(),
            repo.claim_update(1).await?.is_none()
        );
        sqlx::query("UPDATE ask_gateway_invocations SET lease_until=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=1")
            .bind(&instance).bind(chat).execute(&pool).await?;
        *now.lock().unwrap() += TimeDelta::minutes(15);
        let pg_new = super::super::claim_update(&pool, &instance, chat, 1)
            .await?
            .context("PG replacement")?;
        let new = repo.claim_update(1).await?.context("native replacement")?;
        assert_ne!(pg_first, pg_new);
        assert_ne!(first, new);
        assert_eq!(
            super::super::renew_update(&pool, &instance, chat, 1, pg_first).await?,
            repo.renew_update(1, first).await?
        );
        super::super::complete_update(&pool, &instance, chat, 1, pg_first).await?;
        repo.complete_update(1, first).await?;
        super::super::release_update(&pool, &instance, chat, 1, pg_first).await?;
        repo.release_update(1, first).await?;
        assert_eq!(
            super::super::renew_update(&pool, &instance, chat, 1, pg_new).await?,
            repo.renew_update(1, new).await?
        );
        super::super::complete_update(&pool, &instance, chat, 1, pg_new).await?;
        repo.complete_update(1, new).await?;
        super::super::release_update(&pool, &instance, chat, 1, pg_new).await?;
        repo.release_update(1, new).await?;
        assert!(
            super::super::claim_update(&pool, &instance, chat, 1)
                .await?
                .is_none()
        );
        assert!(repo.claim_update(1).await?.is_none());
        Ok(())
    }
}
