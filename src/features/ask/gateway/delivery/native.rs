//! Same-handle native revision, not an automatic migration of a legacy file.
use super::*;
use crate::db::{turso_native::norm_ddl, turso_time::canonical_timestamp};
use chrono::{DateTime, TimeDelta, Utc};
use turso::{Connection, Database};
const NATIVE_DDL: &str =
    include_str!("../../../../../tools/turso-migration/real-schema/ask_delivery_fence_native.sql");
const KEY_NATIVE: &str =
    "instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND requester_user_id=?5";
/// Explicitly qualified new schema only. Existing native files are not
/// changed, and callers cannot open a second independent WAL engine here.
pub(crate) struct NativeDelivery {
    db: Database,
}
impl NativeDelivery {
    pub(crate) async fn new(db: Database) -> Result<Self> {
        let this = Self { db };
        let c = this.connect().await?;
        let mut rows = c
            .query(
                "SELECT sql FROM sqlite_schema WHERE name='ask_gateway_delivery' AND type='table'",
                (),
            )
            .await?;
        let actual: String = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing native delivery ledger"))?
            .get(0)?;
        ensure!(
            rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(NATIVE_DDL),
            "unqualified native delivery schema"
        );
        drop(rows);
        let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE tbl_name='ask_gateway_delivery' AND (type='trigger' OR (type='index' AND sql IS NOT NULL))",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected delivery schema object"
        );
        Ok(this)
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = c.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .ok_or_else(|| anyhow::anyhow!("native FK mode absent"))?
                .get::<i64>(0)?
                == 1,
            "native delivery requires FK mode"
        );
        drop(rows);
        Ok(c)
    }
    async fn done<T>(c: &Connection, result: Result<T>) -> Result<T> {
        let end = c
            .execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
            .await;
        let output = result?;
        end?;
        Ok(output)
    }
    pub(crate) async fn begin_preview(
        &self,
        key: &Key,
        mode: PreviewMode,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        key.verify()?;
        let now = canonical_timestamp(now);
        let c = self.connect().await?;
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let r=async{let affected=c.execute("UPDATE ask_gateway_invocations SET completed_at=?5 WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND completed_at IS NULL AND lease_until>?5",turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),now.as_str()]).await?;if affected==0{return Ok(false)}ensure!(affected==1,"ambiguous native preview claim");c.execute("INSERT INTO ask_gateway_delivery(instance_id,chat_id,message_id,claim_token,requester_user_id,preview_mode,preview_state,preview_started_at) VALUES(?1,?2,?3,?4,?5,?6,'sending',?7)",turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,mode.sql(),now]).await?;Ok(true)}.await;
        Self::done(&c, r).await
    }
    pub(crate) async fn preview_receipt(
        &self,
        key: &Key,
        receipt: PreviewReceipt,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        key.verify()?;
        let (state, id) = receipt.sql()?;
        let sql = format!(
            "UPDATE ask_gateway_delivery SET preview_state=?6,preview_message_id=?7,preview_finished_at=?8 WHERE {KEY_NATIVE} AND preview_state='sending'"
        );
        Ok(self
            .connect()
            .await?
            .execute(
                &sql,
                turso::params![
                    key.instance.as_str(),
                    key.chat,
                    i64::from(key.command),
                    key.token.to_string(),
                    key.actor,
                    state,
                    id.map(i64::from),
                    canonical_timestamp(now)
                ],
            )
            .await?
            == 1)
    }
    pub(crate) async fn renew_preview(&self, key: &Key, now: DateTime<Utc>) -> Result<bool> {
        key.verify()?;
        let lease = canonical_timestamp(
            now.checked_add_signed(TimeDelta::minutes(15))
                .ok_or_else(|| anyhow::anyhow!("delivery lease overflow"))?,
        );
        Ok(self.connect().await?.execute("UPDATE ask_gateway_invocations SET lease_until=?6 WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3 AND claim_token=?4 AND completed_at IS NOT NULL AND lease_until>?7 AND EXISTS(SELECT 1 FROM ask_gateway_delivery d WHERE d.instance_id=?1 AND d.chat_id=?2 AND d.message_id=?3 AND d.claim_token=?4 AND d.requester_user_id=?5 AND d.rich_state IS NULL AND d.preview_state IN ('sending','private_acknowledged','public_addressable','rejected','not_attempted'))",turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,lease,canonical_timestamp(now)]).await?==1)
    }
    pub(crate) async fn begin_rich(
        &self,
        key: &Key,
        audit: AuditTarget,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        key.verify()?;
        let (run, prior, done) = audit.sql()?;
        let now = canonical_timestamp(now);
        let c = self.connect().await?;
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let r=async{let sql=format!("UPDATE ask_gateway_delivery SET ask_run_id=?6,answer_status=?7,rich_state='sending',rich_started_at=?8 WHERE {KEY_NATIVE} AND rich_state IS NULL AND {FINAL_PREVIEW_ADMISSION} AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=?1 AND g.chat_id=?2 AND g.message_id=?3 AND g.claim_token=?4 AND g.completed_at IS NOT NULL AND g.lease_until>?8)");let n=c.execute(&sql,turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,run,done,now.as_str()]).await?;if n==0{return Ok(false)}
            if let Some(run)=run{let n=c.execute("UPDATE ask_runs SET delivery_outcome='delivery_started',delivery_certainty=NULL WHERE id=?1 AND chat_id=?2 AND command_message_id=?3 AND requester_user_id=?4 AND status=?5 AND delivery_outcome IS NULL",turso::params![run,key.chat,i64::from(key.command),key.actor,prior]).await?;ensure!(n==1,"native Ask audit/claim mismatch");}Ok(true)}.await;
        Self::done(&c, r).await
    }
    pub(crate) async fn begin_fallback(&self, key: &Key, now: DateTime<Utc>) -> Result<bool> {
        key.verify()?;
        let now = canonical_timestamp(now);
        let c = self.connect().await?;
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let result=async{let sql=format!("UPDATE ask_gateway_delivery SET fallback_state='sending',fallback_started_at=?6 WHERE {KEY_NATIVE} AND rich_state IN ('rejected','not_attempted') AND fallback_state IS NULL AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=?1 AND g.chat_id=?2 AND g.message_id=?3 AND g.claim_token=?4 AND g.lease_until>?6) RETURNING ask_run_id");let mut rows=c.query(&sql,turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,now]).await?;let Some(row)=rows.next().await? else{return Ok(false)};let run=row.get::<Option<i64>>(0)?;ensure!(rows.next().await?.is_none(),"ambiguous fallback intent");drop(rows);if let Some(run)=run{let n=c.execute("UPDATE ask_runs SET delivery_outcome='fallback_delivery_started',delivery_certainty=NULL WHERE id=?1 AND chat_id=?2 AND command_message_id=?3 AND requester_user_id=?4 AND delivery_outcome IN ('rich_rejected','rich_not_attempted')",turso::params![run,key.chat,i64::from(key.command),key.actor]).await?;ensure!(n==1,"native fallback audit mismatch");}Ok(true)}.await;
        Self::done(&c, result).await
    }
    pub(crate) async fn receipt(
        &self,
        key: &Key,
        attempt: Attempt,
        receipt: Receipt,
        archive_committed: bool,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        key.verify()?;
        let (state, id, certainty) = receipt.sql()?;
        let now = canonical_timestamp(now);
        let c = self.connect().await?;
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let r=async{let (column,id_col,finish)=match attempt{Attempt::Rich=>("rich_state","rich_message_id","rich_finished_at"),Attempt::Fallback=>("fallback_state","fallback_message_id","fallback_finished_at")};let sql=format!("UPDATE ask_gateway_delivery SET {column}=?6,{id_col}=?7,{finish}=?8 WHERE {KEY_NATIVE} AND {column}='sending' RETURNING ask_run_id,answer_status");let mut rows=c.query(&sql,turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,state,id.map(i64::from),now.as_str()]).await?;let Some(row)=rows.next().await? else{return Ok(false)};let run=row.get::<Option<i64>>(0)?;let answer=row.get::<String>(1)?;ensure!(rows.next().await?.is_none(),"ambiguous native delivery receipt");drop(rows);let (status,outcome)=audit_receipt(attempt,receipt,&answer,archive_committed);if let Some(run)=run{let n=c.execute("UPDATE ask_runs SET status=?5,delivery_outcome=?6,delivery_certainty=?7,completed_at=?8 WHERE id=?1 AND chat_id=?2 AND command_message_id=?3 AND requester_user_id=?4 AND delivery_outcome=?9",turso::params![run,key.chat,i64::from(key.command),key.actor,status,outcome,certainty,now,match attempt {Attempt::Rich=>"delivery_started",Attempt::Fallback=>"fallback_delivery_started"}]).await?;ensure!(n==1,"native receipt audit mismatch");}Ok(true)}.await;
        Self::done(&c, r).await
    }
    pub(crate) async fn reconcile_expired(&self, key: &Key, now: DateTime<Utc>) -> Result<bool> {
        key.verify()?;
        let now = canonical_timestamp(now);
        let c = self.connect().await?;
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let result=async {let sql=format!("UPDATE ask_gateway_delivery SET preview_finished_at=CASE WHEN preview_state='sending' THEN ?6 ELSE preview_finished_at END,preview_state=CASE WHEN preview_state='sending' THEN 'unknown' ELSE preview_state END,rich_finished_at=CASE WHEN rich_state='sending' THEN ?6 ELSE rich_finished_at END,rich_state=CASE WHEN rich_state='sending' THEN 'unknown' ELSE rich_state END,fallback_finished_at=CASE WHEN fallback_state='sending' THEN ?6 ELSE fallback_finished_at END,fallback_state=CASE WHEN fallback_state='sending' THEN 'unknown' ELSE fallback_state END WHERE {KEY_NATIVE} AND (preview_state='sending' OR rich_state='sending' OR fallback_state='sending') AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=?1 AND g.chat_id=?2 AND g.message_id=?3 AND g.claim_token=?4 AND g.completed_at IS NOT NULL AND g.lease_until<=?6) RETURNING ask_run_id,rich_state,fallback_state");
            let mut rows=c.query(&sql,turso::params![key.instance.as_str(),key.chat,i64::from(key.command),key.token.to_string(),key.actor,now.as_str()]).await?;
            let Some(row)=rows.next().await? else{return Ok(false)};let run=row.get::<Option<i64>>(0)?;let rich=row.get::<Option<String>>(1)?;let fallback=row.get::<Option<String>>(2)?;ensure!(rows.next().await?.is_none(),"ambiguous native reconciliation");drop(rows);
            if let Some(run)=run{let outcome=if fallback.as_deref()==Some("unknown"){"fallback_delivery_unknown"}else{ensure!(rich.as_deref()==Some("unknown"),"unexpected final reconciliation");"rich_delivery_unknown"};let n=c.execute("UPDATE ask_runs SET status='failed',delivery_outcome=?5,delivery_certainty='unknown',completed_at=?6 WHERE id=?1 AND chat_id=?2 AND command_message_id=?3 AND requester_user_id=?4",turso::params![run,key.chat,i64::from(key.command),key.actor,outcome,now]).await?;ensure!(n==1,"native reconciliation audit mismatch");}Ok(true)
        }.await;
        Self::done(&c, result).await
    }
}
