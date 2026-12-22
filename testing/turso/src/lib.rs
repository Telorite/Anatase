//! Isolated read model for authorized snapshots. One immutable generation per
//! (file, instance, chat). Rollback selects the previous file, never mutates PG.
use anatase_engine_api::Cohorts;
use anyhow::{Context, Result, ensure};
mod spool;
pub use spool::Snapshot;
use turso::{Builder, Database, params, transaction::TransactionBehavior};

#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub message: i64,
    pub at: i64,
    /// Already filtered by the same human eligibility policy as PostgreSQL.
    pub human: Option<i64>,
    /// Public text plus cleaned transcript. None and empty remain distinct.
    pub text: Option<String>,
    pub vector: Option<Vec<f32>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub instance: String,
    pub chat: i64,
}

fn vector_bytes(v: &[f32]) -> Result<Vec<u8>> {
    ensure!(
        v.len() == 512 && v.iter().all(|n| n.is_finite()) && v.iter().any(|n| *n != 0.),
        "invalid embedding"
    );
    Ok(v.iter().flat_map(|x| x.to_le_bytes()).collect())
}

pub const SCHEMA: &str = "create table snapshots(instance text not null, chat integer not null, digest blob not null, cutoff integer not null, progress integer not null, total integer not null, primary key(instance,chat));
            create table facts(instance text not null,chat integer not null,message integer not null,at integer not null,human integer,body text,folded text,embedding blob,primary key(instance,chat,message));
            create index facts_time on facts(instance,chat,at);";
pub const FTS: &str =
    "create index facts_fts on facts using fts(folded) with (tokenizer = 'ru_stem')";
pub const SCHEMA_VERSION: i64 = 2;
pub const VERSION_SQL: &str = "pragma user_version=2";

#[derive(Default)]
pub struct Timings {
    pub reconcile: std::time::Duration,
    pub commit: std::time::Duration,
}

pub struct Archive {
    db: Database,
    scope: Scope,
}
pub enum Mode<'a> {
    Literal,
    FullText,
    Vector(&'a [f32]),
    Hybrid(Option<&'a [f32]>),
}

pub const HUMAN_DAYS_SQL: &str = "select human,at from facts where instance=?1 and chat=?2 and at<?3 and human is not null order by human,at";

pub fn search_sql(mode: Mode<'_>) -> Result<(String, Option<Vec<u8>>)> {
    let (predicate, order, vector) = match mode {
        Mode::Literal | Mode::Hybrid(None) => ("instr(folded,?5)>0", "at desc", None),
        Mode::FullText => ("fts_match(folded,?5)", "at desc", None),
        Mode::Vector(v) => (
            "body is not null and embedding is not null and ?5 is not null",
            "vector_distance_cos(embedding,?7)",
            Some(vector_bytes(v)?),
        ),
        Mode::Hybrid(Some(v)) => (
            "instr(folded,?5)>0 or (body is not null and embedding is not null)",
            "case when instr(folded,?5)>0 then 0 else 1 end,case when embedding is null then 3.0 else vector_distance_cos(embedding,?7) end",
            Some(vector_bytes(v)?),
        ),
    };
    let sql = format!(
        "select message from facts where instance=?1 and chat=?2 and at>=?3 and at<?4 and ({predicate}) order by {order},message desc limit ?6"
    );

    Ok((sql, vector))
}

impl Archive {
    pub async fn open(file: &str, scope: Scope) -> Result<Self> {
        let db = Builder::new_local(file)
            .experimental_index_method(true)
            .build()
            .await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let version: i64 = tx
            .prepare("pragma user_version")
            .await?
            .query_row(())
            .await?
            .get(0)?;
        if version == 0 {
            let count: i64 = tx
                .prepare("select count(*) from sqlite_schema where type='table'")
                .await?
                .query_row(())
                .await?
                .get(0)?;
            ensure!(count == 0, "refusing unversioned schema");
            tx.execute_batch(SCHEMA).await?;
            tx.execute_batch(FTS).await?;
            tx.execute_batch(VERSION_SQL).await?;
        } else {
            ensure!(
                (1..=SCHEMA_VERSION).contains(&version),
                "unsupported schema"
            )
        }
        tx.commit().await?;
        Ok(Self { db, scope })
    }

    /// The checkpoint and records are committed together. A lost commit
    /// acknowledgement can be recovered by reapplying the same snapshot.
    pub async fn import(&self, s: &Snapshot, batch: usize) -> Result<bool> {
        self.import_measured(s, batch, &mut Timings::default())
            .await
    }

    pub async fn import_measured(
        &self,
        s: &Snapshot,
        batch: usize,
        timings: &mut Timings,
    ) -> Result<bool> {
        ensure!(
            self.scope == s.scope && (1..=4096).contains(&batch),
            "invalid scope or batch"
        );
        let mut conn = self.db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let (instance, chat) = (self.scope.instance.as_str(), self.scope.chat);
        tx.execute(
            "insert into snapshots values(?1,?2,?3,?4,0,?5) on conflict(instance,chat) do nothing",
            params![
                instance,
                chat,
                s.digest.as_slice(),
                s.cutoff,
                s.total as i64
            ],
        )
        .await?;
        let row = tx
            .prepare(
                "select digest,progress,total,cutoff from snapshots where instance=?1 and chat=?2",
            )
            .await?
            .query_row(params![instance, chat])
            .await?;
        let start = usize::try_from(row.get::<i64>(1)?)?;
        ensure!(
            row.get::<Vec<u8>>(0)? == s.digest
                && row.get::<i64>(2)? == s.total as i64
                && row.get::<i64>(3)? == s.cutoff
                && start <= s.total,
            "source changed"
        );
        let end = (start + batch).min(s.total);
        {
            let mut insert = tx
                .prepare("insert into facts values(?1,?2,?3,?4,?5,?6,?7,?8)")
                .await?;
            for r in s.rows(start, end)? {
                let r = r?;
                let vector = r.vector.as_deref().map(vector_bytes).transpose()?;
                let folded = r.text.as_deref().map(str::to_lowercase);
                insert
                    .execute(params![
                        instance, chat, r.message, r.at, r.human, r.text, folded, vector
                    ])
                    .await?;
            }
        }
        let changed = tx
            .execute(
                "update snapshots set progress=?3 where instance=?1 and chat=?2 and progress=?4",
                params![instance, chat, end as i64, start as i64],
            )
            .await?;
        ensure!(changed == 1, "checkpoint changed");
        if end == s.total {
            let start = std::time::Instant::now();
            let mut rows=tx.query("select message,at,human,body,folded,embedding from facts where instance=?1 and chat=?2 order by message",params![instance,chat]).await?;
            for expected in s.rows(0, s.total)? {
                let expected = expected?;
                let row = rows.next().await?.context("missing record")?;
                ensure!(
                    row.get::<i64>(0)? == expected.message
                        && row.get::<i64>(1)? == expected.at
                        && row.get::<Option<i64>>(2)? == expected.human
                        && row.get::<Option<String>>(3)? == expected.text
                        && row.get::<Option<String>>(4)?
                            == expected.text.as_deref().map(str::to_lowercase)
                        && row.get::<Option<Vec<u8>>>(5)?
                            == expected.vector.as_deref().map(vector_bytes).transpose()?,
                    "reconciliation failed"
                );
            }
            ensure!(rows.next().await?.is_none(), "unexpected record");
            timings.reconcile += start.elapsed();
        }
        let start = std::time::Instant::now();
        tx.commit().await?;
        timings.commit += start.elapsed();
        Ok(end == s.total)
    }

    async fn reader(&self, cutoff: i64) -> Result<turso::Connection> {
        let conn = self.db.connect()?;
        let row = conn
            .prepare(
                "select cutoff from snapshots where instance=?1 and chat=?2 and progress=total",
            )
            .await?
            .query_row(params![self.scope.instance.as_str(), self.scope.chat])
            .await?;
        ensure!(row.get::<i64>(0)? >= cutoff, "cutoff beyond snapshot");
        Ok(conn)
    }

    /// Deterministic candidate ranking. Missing query vectors use literal
    /// retrieval in hybrid mode. No provider requests occur on the read path.
    pub async fn search(
        &self,
        query: &str,
        mode: Mode<'_>,
        since: i64,
        cutoff: i64,
        limit: i64,
    ) -> Result<Vec<i64>> {
        ensure!(
            (1..=100).contains(&limit) && since < cutoff,
            "invalid read window"
        );
        let q = anatase_engine_api::normalized_query(query)
            .context("empty query")?
            .to_lowercase();
        ensure!(!q.is_empty() && q.len() <= 4096, "invalid query");
        let conn = self.reader(cutoff).await?;
        let (sql, vector) = search_sql(mode)?;
        let mut stmt = conn.prepare(sql.as_str()).await?;
        let mut rows = if let Some(v) = vector {
            stmt.query(params![
                self.scope.instance.as_str(),
                self.scope.chat,
                since,
                cutoff,
                q,
                limit,
                v
            ])
            .await?
        } else {
            stmt.query(params![
                self.scope.instance.as_str(),
                self.scope.chat,
                since,
                cutoff,
                q,
                limit
            ])
            .await?
        };
        let mut result = vec![];
        while let Some(row) = rows.next().await? {
            result.push(row.get(0)?)
        }
        Ok(result)
    }
}

impl Cohorts<i64> for Archive {
    type Error = anyhow::Error;
    async fn human_days(&self, since: i64, cutoff: i64) -> Result<Vec<(i64, i64)>> {
        let conn = self.reader(cutoff).await?;
        let mut rows = conn
            .query(
                HUMAN_DAYS_SQL,
                params![self.scope.instance.as_str(), self.scope.chat, cutoff],
            )
            .await?;
        let mut out = vec![];
        let mut last = None;
        let mut eligible = false;
        while let Some(row) = rows.next().await? {
            let user = row.get::<i64>(0)?;
            let at = row.get::<i64>(1)?;
            if last != Some(user) {
                last = Some(user);
                eligible = at >= since;
            }
            // Telegram dates postdate the last Moscow offset change.
            let pair = (user, (at - 7200).div_euclid(86400));
            if eligible && out.last() != Some(&pair) {
                out.push(pair)
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn conflicting_row_rolls_back_first_insert_and_checkpoint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let scope = Scope {
            instance: "fixture".into(),
            chat: 1,
        };
        let archive = Archive::open(
            dir.path().join("rollback.db").to_str().unwrap(),
            scope.clone(),
        )
        .await?;
        let db = archive.db.connect()?;
        db.execute(
            "insert into facts(instance,chat,message,at) values('fixture',1,2,1)",
            (),
        )
        .await?;
        let snapshot = Snapshot::new(
            scope,
            100,
            (1..=2).map(|message| Fact {
                message,
                at: 1,
                human: None,
                text: None,
                vector: None,
            }),
        )?;
        assert!(archive.import(&snapshot, 2).await.is_err());
        let row=db.prepare("select (select count(*) from snapshots),(select count(*) from facts where message=1)").await?.query_row(()).await?;
        assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (0, 0));
        Ok(())
    }
}
