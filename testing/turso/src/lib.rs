//! Isolated read model for authorized snapshots. One immutable generation per
//! (file, instance, chat). Rollback selects the previous file, never mutates PG.
use anatase_engine_api::Cohorts;
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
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

pub struct Snapshot {
    scope: Scope,
    cutoff: i64,
    rows: Vec<Fact>,
    digest: Vec<u8>,
}

fn vector_literal(v: &[f32]) -> Result<String> {
    ensure!(
        v.len() == 512 && v.iter().all(|n| n.is_finite()) && v.iter().any(|n| *n != 0.),
        "invalid embedding"
    );
    Ok(format!("{v:?}"))
}

impl Snapshot {
    pub fn new(scope: Scope, cutoff: i64, facts: impl IntoIterator<Item = Fact>) -> Result<Self> {
        ensure!(
            !scope.instance.is_empty() && scope.instance.len() <= 256,
            "invalid instance"
        );
        let mut unique = BTreeMap::new();
        for row in facts {
            ensure!(
                row.message > 0 && row.at < cutoff && row.at >= 0,
                "invalid source bounds"
            );
            if let Some(v) = &row.vector {
                vector_literal(v)?;
            }
            if let Some(old) = unique.get(&row.message) {
                ensure!(old == &row, "conflicting source identity")
            } else {
                unique.insert(row.message, row);
            }
        }
        let rows: Vec<_> = unique.into_values().collect();
        let mut hash = Sha256::new();
        hash.update(cutoff.to_le_bytes());
        for row in &rows {
            hash.update(row.message.to_le_bytes());
            hash.update(row.at.to_le_bytes());
            hash.update([
                row.human.is_some() as u8,
                row.text.is_some() as u8,
                row.vector.is_some() as u8,
            ]);
            hash.update(row.human.unwrap_or_default().to_le_bytes());
            if let Some(t) = &row.text {
                hash.update((t.len() as u64).to_le_bytes());
                hash.update(t.as_bytes());
            }
            if let Some(v) = &row.vector {
                for n in v {
                    hash.update(n.to_le_bytes());
                }
            }
        }
        Ok(Self {
            scope,
            cutoff,
            rows,
            digest: hash.finalize().to_vec(),
        })
    }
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
            tx.execute_batch("create table snapshots(instance text not null, chat integer not null, digest blob not null, cutoff integer not null, progress integer not null, total integer not null, primary key(instance,chat));
            create table facts(instance text not null,chat integer not null,message integer not null,at integer not null,human integer,body text,folded text,embedding blob,primary key(instance,chat,message));
            create index facts_time on facts(instance,chat,at);
            create index facts_fts on facts using fts(folded);
            pragma user_version=1;").await?;
        } else {
            ensure!(version == 1, "unsupported schema")
        }
        tx.commit().await?;
        Ok(Self { db, scope })
    }

    /// The checkpoint and records are committed together. A lost commit
    /// acknowledgement can be recovered by reapplying the same snapshot.
    pub async fn import(&self, s: &Snapshot, batch: usize) -> Result<bool> {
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
                s.rows.len() as i64
            ],
        )
        .await?;
        let row = tx
            .prepare("select digest,progress,total from snapshots where instance=?1 and chat=?2")
            .await?
            .query_row(params![instance, chat])
            .await?;
        let start = usize::try_from(row.get::<i64>(1)?)?;
        ensure!(
            row.get::<Vec<u8>>(0)? == s.digest
                && row.get::<i64>(2)? == s.rows.len() as i64
                && start <= s.rows.len(),
            "source changed"
        );
        let end = (start + batch).min(s.rows.len());
        for r in &s.rows[start..end] {
            let vector = r.vector.as_deref().map(vector_literal).transpose()?;
            tx.execute("insert into facts values(?1,?2,?3,?4,?5,?6,?7,case when ?8 is null then null else vector32(?8) end)",params![instance,chat,r.message,r.at,r.human,r.text.clone(),r.text.as_deref().map(str::to_lowercase),vector]).await?;
        }
        let changed = tx
            .execute(
                "update snapshots set progress=?3 where instance=?1 and chat=?2 and progress=?4",
                params![instance, chat, end as i64, start as i64],
            )
            .await?;
        ensure!(changed == 1, "checkpoint changed");
        if end == s.rows.len() {
            let mut rows=tx.query("select message,at,human,body from facts where instance=?1 and chat=?2 order by message",params![instance,chat]).await?;
            for expected in &s.rows {
                let row = rows.next().await?.context("missing record")?;
                ensure!(
                    row.get::<i64>(0)? == expected.message
                        && row.get::<i64>(1)? == expected.at
                        && row.get::<Option<i64>>(2)? == expected.human
                        && row.get::<Option<String>>(3)? == expected.text,
                    "reconciliation failed"
                );
            }
            ensure!(rows.next().await?.is_none(), "unexpected record");
        }
        tx.commit().await?;
        Ok(end == s.rows.len())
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
        let (predicate, order, vector) = match mode {
            Mode::Literal | Mode::Hybrid(None) => ("instr(folded,?5)>0", "at desc", None),
            Mode::FullText => ("fts_match(folded,?5)", "at desc", None),
            Mode::Vector(v) => (
                "body is not null and embedding is not null and ?5 is not null",
                "vector_distance_cos(embedding,vector32(?7))",
                Some(vector_literal(v)?),
            ),
            Mode::Hybrid(Some(v)) => (
                "instr(folded,?5)>0 or (body is not null and embedding is not null)",
                "case when instr(folded,?5)>0 then 0 else 1 end,case when embedding is null then 3.0 else vector_distance_cos(embedding,vector32(?7)) end",
                Some(vector_literal(v)?),
            ),
        };
        let sql = format!(
            "select message from facts where instance=?1 and chat=?2 and at>=?3 and at<?4 and ({predicate}) order by {order},message desc limit ?6"
        );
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
        let mut rows=conn.query("select human,at from facts where instance=?1 and chat=?2 and at<?3 and human is not null order by human,at",params![self.scope.instance.as_str(),self.scope.chat,cutoff]).await?;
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
