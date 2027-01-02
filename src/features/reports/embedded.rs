//! Native staged manual report repository. No callback/action admission,
//! periodic statistics, provider integration, or default backend selection.
use super::*;
use crate::db::{
    telegram::{NATIVE_CHAT_USERS_DDL, NATIVE_USER_PROFILES_DDL},
    turso_native::{norm_ddl, require_native_identity},
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};
use anyhow::{Result, ensure};
use chrono::{Datelike, Duration};
use std::{collections::BTreeSet, path::Path, sync::Arc};
use tokio::sync::Mutex;
use turso::{Connection, transaction::TransactionBehavior};

pub const NATIVE_REPORT_SCHEMA: &str = include_str!("native_schema.sql");

/// Already-authorized public discussion chat and delivery recipient set;
/// this type does not itself decide which users are administrators.
pub struct TursoReportRepository {
    db: turso::Database,
    chat: i64,
    admins: BTreeSet<i64>,
    scope_json: String,
    identity_floor: i64,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    gate: Mutex<()>,
}
impl TursoReportRepository {
    pub async fn open_with_clock(
        path: &Path,
        chat: i64,
        admins: &[i64],
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            path.is_file(),
            "native report file must be prepared/verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 native report path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database_with_clock(db, chat, admins, identity_floor, clock).await
    }
    pub(crate) async fn from_database_with_clock(
        db: turso::Database,
        chat: i64,
        admins: &[i64],
        identity_floor: i64,
        clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static,
    ) -> Result<Self> {
        ensure!(
            chat < 0,
            "native report stage requires one public discussion chat"
        );
        let admins = admins.iter().copied().collect::<BTreeSet<_>>();
        ensure!(
            !admins.is_empty() && admins.iter().all(|id| *id > 0),
            "native report stage requires explicit positive recipient IDs"
        );
        let scope_json = serde_json::to_string(&admins)?;
        let repo = Self {
            db,
            chat,
            admins,
            scope_json,
            identity_floor,
            clock: Arc::new(clock),
            gate: Mutex::new(()),
        };
        let c = repo.connect().await?;
        repo.require_layout(&c).await?;
        validate_rows(&c).await?;
        Ok(repo)
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = c.query("PRAGMA foreign_keys", ()).await?;
        ensure!(
            rows.next()
                .await?
                .context("report FK mode missing")?
                .get::<i64>(0)?
                == 1,
            "report FK mode not enabled"
        );
        drop(rows);
        Ok(c)
    }
    fn now(&self) -> Result<DateTime<Utc>> {
        checked_time((self.clock)())
    }
    fn check_admin(&self, admin: i64) -> Result<()> {
        ensure!(
            self.admins.contains(&admin),
            "report delivery recipient outside explicit scope"
        );
        Ok(())
    }
    async fn require_layout(&self, c: &Connection) -> Result<()> {
        for ddl in NATIVE_REPORT_SCHEMA
            .split(';')
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            let tokens = norm_ddl(ddl);
            let name = &tokens[2];
            if tokens[1] == "table" && name == "telegram_reports" {
                require_native_identity(c, name, ddl, self.identity_floor).await?;
            } else {
                exact_object(c, &tokens[1], name, ddl).await?;
                if tokens[1] == "table" {
                    no_trigger(c, name).await?;
                }
            }
        }
        let mut indexes=c.query("SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name IN('telegram_reports','telegram_report_deliveries') AND sql IS NOT NULL",()).await?;
        let mut installed = BTreeSet::new();
        while let Some(row) = indexes.next().await? {
            installed.insert(row.get::<String>(0)?);
        }
        ensure!(
            installed
                == [
                    "telegram_report_deliveries_claim_idx",
                    "telegram_reports_reporter_created_idx",
                    "telegram_reports_status_idx"
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            "unexpected native report index set"
        );
        drop(indexes);
        // Read-only card context must retain the exact authoritative
        // typed columns and unique audit/profile keys.
        for (name, ddl) in [
            ("telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
            ("telegram_chat_users", NATIVE_CHAT_USERS_DDL),
            ("telegram_new_user_profile_audits", audit_ddl()?),
        ] {
            exact_object(c, "table", name, ddl).await?;
        }
        let mut rows = c
            .query("PRAGMA foreign_key_check(telegram_report_deliveries)", ())
            .await?;
        ensure!(rows.next().await?.is_none(), "orphaned report delivery");
        Ok(())
    }
    /// Explicit staged caller supplies already-authorized report target
    /// and recipient list. Production report command is not wired.
    pub async fn create_report(
        &self,
        target: &ReportTarget,
        admin_ids: &[i64],
    ) -> Result<ReportCreation> {
        self.create(target, admin_ids).await
    }
    pub async fn load_report(&self, id: i64) -> Result<ReportCard> {
        self.load(id).await
    }
    /// Explicit staged caller supplies an already authorized repository and
    /// owns supervisor lifecycle. No application selector registers this.
    #[allow(dead_code)] // Explicit staged caller only; no application registration.
    pub(crate) fn spawn_staged_delivery_worker(
        self: Arc<Self>,
        supervisor: &mut WorkerSupervisor,
        bot: Bot,
    ) {
        spawn_delivery_worker_with_repo(supervisor, bot, self);
    }
    /// Single iteration of the actual shared renderer and delivery contract.
    pub async fn process_next_staged_delivery(&self, bot: &Bot) -> Result<bool> {
        process_next_delivery_with_repo(bot, self).await
    }
}
fn checked_time(t: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let t =
        DateTime::from_timestamp_micros(t.timestamp_micros()).context("report time overflow")?;
    ensure!(
        (0..=9999).contains(&t.year()),
        "report time outside canonical range"
    );
    Ok(t)
}
fn timestamp(t: DateTime<Utc>) -> Result<String> {
    Ok(canonical_timestamp(checked_time(t)?))
}
fn after(t: DateTime<Utc>, seconds: i64) -> Result<String> {
    timestamp(
        t.checked_add_signed(Duration::seconds(seconds))
            .context("report deadline overflow")?,
    )
}
fn audit_ddl() -> Result<&'static str> {
    let source =
        include_str!("../../../tools/turso-migration/real-schema/unified_snapshot_native.sql");
    let start = source
        .find("CREATE TABLE telegram_new_user_profile_audits (")
        .context("audit source DDL missing")?;
    let tail = &source[start..];
    let end = tail.find("\n);").context("audit source DDL end missing")? + 3;
    Ok(&tail[..end])
}
async fn exact_object(c: &Connection, kind: &str, name: &str, ddl: &str) -> Result<()> {
    let mut rs = c
        .query(
            "SELECT sql FROM sqlite_schema WHERE type=?1 AND name=?2",
            (kind, name),
        )
        .await?;
    let actual = rs
        .next()
        .await?
        .with_context(|| format!("missing native report object {kind}:{name}"))?
        .get::<String>(0)?;
    ensure!(
        rs.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
        "incompatible native report object {name}"
    );
    Ok(())
}
async fn no_trigger(c: &Connection, name: &str) -> Result<()> {
    let mut rs = c
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1",
            (name,),
        )
        .await?;
    ensure!(
        rs.next().await?.is_none(),
        "unexpected report runtime trigger"
    );
    Ok(())
}
async fn validate_rows(c: &Connection) -> Result<()> {
    for sql in [
        "SELECT target_created_at,created_at,updated_at,resolved_at FROM telegram_reports",
        "SELECT next_attempt_at,created_at,updated_at,lease_expires_at FROM telegram_report_deliveries",
    ] {
        let mut rs = c.query(sql, ()).await?;
        while let Some(row) = rs.next().await? {
            for i in 0..3 {
                ensure!(
                    parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                    "invalid native report time"
                );
            }
            ensure!(
                row.get::<Option<String>>(3)?
                    .as_deref()
                    .is_none_or(|v| parse_canonical_timestamp(v).is_some()),
                "invalid optional native report time"
            );
        }
    }
    Ok(())
}
macro_rules! write_tx {
    ($repo:expr, |$tx:ident,$instant:ident,$now:ident| $body:block) => {{
        let _guard=$repo.gate.lock().await;
        let mut c=$repo.connect().await?;
        let $tx=c.transaction_with_behavior(TransactionBehavior::Immediate).await?;
        $repo.require_layout(&$tx).await?;
        let $instant=$repo.now()?;let $now=canonical_timestamp($instant);
        let result:Result<_>=(async $body).await;
        match result{Ok(v)=>{$tx.commit().await?;Ok(v)},Err(e)=>{
            if let Err(rollback)=$tx.rollback().await{return Err(e.context(format!("report rollback failed: {rollback}")));}
            Err(e)
        }}
    }};
}
fn opt_i32(row: &turso::Row, i: usize) -> Result<Option<i32>> {
    Ok(row.get::<Option<i64>>(i)?.map(i32::try_from).transpose()?)
}
fn opt_time(row: &turso::Row, i: usize) -> Result<Option<DateTime<Utc>>> {
    row.get::<Option<String>>(i)?
        .map(|s| parse_canonical_timestamp(&s).context("invalid report card UTC timestamp"))
        .transpose()
}
fn opt_bool(row: &turso::Row, i: usize) -> Result<Option<bool>> {
    row.get::<Option<i64>>(i)?
        .map(|v| match v {
            0 => Ok(false),
            1 => Ok(true),
            _ => anyhow::bail!("invalid report Boolean"),
        })
        .transpose()
}
fn opt_json(row: &turso::Row, i: usize) -> Result<Option<Value>> {
    row.get::<Option<String>>(i)?
        .map(|v| serde_json::from_str(&v).map_err(Into::into))
        .transpose()
}
fn report_card(row: &turso::Row) -> Result<ReportCard> {
    let resolution = match row.get::<String>(12)?.as_str() {
        "accepted" => ReportResolution::Accepted,
        "rejected" => ReportResolution::Rejected,
        "pending" => ReportResolution::Pending,
        _ => anyhow::bail!("invalid report resolution"),
    };
    Ok(ReportCard {
        id: row.get(0)?,
        chat_id: row.get(1)?,
        message_id: i32::try_from(row.get::<i64>(2)?)?,
        reporter_user_id: row.get(3)?,
        reported_user_id: row.get(4)?,
        reason: row.get(5)?,
        target_text: row.get(6)?,
        target_media: row.get(7)?,
        target_reply_to_message_id: opt_i32(row, 8)?,
        target_created_at: parse_canonical_timestamp(&row.get::<String>(9)?)
            .context("report target time invalid")?,
        reporter_snapshot: serde_json::from_str(&row.get::<String>(10)?)?,
        target_snapshot: serde_json::from_str(&row.get::<String>(11)?)?,
        resolution,
        profile_username: row.get(13)?,
        profile_photo_file_id: row.get(14)?,
        profile_first_name: row.get(15)?,
        profile_last_name: row.get(16)?,
        profile_is_bot: opt_bool(row, 17)?,
        profile_is_premium: opt_bool(row, 18)?,
        profile_language_code: row.get(19)?,
        profile_bio: row.get(20)?,
        personal_channel_title: row.get(21)?,
        personal_channel_username: row.get(22)?,
        personal_channel_has_adult_links: opt_bool(row, 23)?,
        first_seen_at: opt_time(row, 24)?,
        last_seen_at: opt_time(row, 25)?,
        message_count: row.get(26)?,
        reply_count: row.get(27)?,
        link_count: row.get(28)?,
        media_count: row.get(29)?,
        is_spammer: opt_bool(row, 30)?,
        spam_score: opt_i32(row, 31)?,
        spam_type: row.get(32)?,
        spam_reason: row.get(33)?,
        spam_types: opt_json(row, 34)?,
        spam_profile_labels: opt_json(row, 35)?,
        member_status: row.get(36)?,
        is_admin: opt_bool(row, 37)?,
        is_present: opt_bool(row, 38)?,
        member_observed_at: opt_time(row, 39)?,
        audit_analyzed_at: opt_time(row, 40)?,
        audit_risk_score: opt_i32(row, 41)?,
        audit_risk_level: row.get(42)?,
        audit_primary_risk_class: row.get(43)?,
        audit_risk_labels: opt_json(row, 44)?,
        audit_risk_reasons: opt_json(row, 45)?,
    })
}

impl ReportDeliveryRepository for TursoReportRepository {
    async fn create(&self, target: &ReportTarget, admins: &[i64]) -> Result<ReportCreation> {
        ensure!(
            target.chat_id == self.chat
                && target.message_id > 0
                && target.reporter_user_id > 0
                && target.reported_user_id > 0,
            "report target outside staged scope"
        );
        for admin in admins {
            self.check_admin(*admin)?;
        }
        let reporter_snapshot = serde_json::to_string(&target.reporter_snapshot)?;
        let target_snapshot = serde_json::to_string(&target.target_snapshot)?;
        let created = timestamp(target.target_created_at)?;
        write_tx!(self, |tx, instant, now| {
            let mut rows = tx
                .query(
                    "SELECT id FROM telegram_reports WHERE chat_id=?1 AND message_id=?2",
                    turso::params![self.chat, i64::from(target.message_id)],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                return Ok(ReportCreation::AlreadyExists(row.get(0)?));
            }
            drop(rows);
            let mut rows=tx.query("SELECT count(*) FROM telegram_reports WHERE reporter_user_id=?1 AND created_at>=?2",(target.reporter_user_id,after(instant,-REPORT_WINDOW_MINUTES*60)?)).await?;
            let recent = rows
                .next()
                .await?
                .context("report count missing")?
                .get::<i64>(0)?;
            drop(rows);
            if recent >= MAX_REPORTS_PER_WINDOW {
                return Ok(ReportCreation::RateLimited);
            }
            let mut rows=tx.query("INSERT INTO telegram_reports(chat_id,message_id,reporter_user_id,reported_user_id,reason,target_text,target_media,target_reply_to_message_id,target_created_at,reporter_snapshot,target_snapshot,created_at,updated_at)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12) RETURNING id",
                turso::params![target.chat_id,i64::from(target.message_id),target.reporter_user_id,target.reported_user_id,target.reason.as_str(),target.target_text.as_deref(),target.target_media.as_str(),target.target_reply_to_message_id.map(i64::from),created,reporter_snapshot,target_snapshot,now.as_str()]).await?;
            let id = rows
                .next()
                .await?
                .context("report insert missing ID")?
                .get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "multiple report rows inserted"
            );
            drop(rows);
            for admin in admins {
                tx.execute("INSERT INTO telegram_report_deliveries(report_id,admin_user_id,next_attempt_at,created_at,updated_at) VALUES(?1,?2,?3,?3,?3)",turso::params![id,*admin,now.as_str()]).await?;
            }
            if admins.is_empty() {
                tx.execute(
                    "UPDATE telegram_reports SET status='failed',updated_at=?2 WHERE id=?1",
                    turso::params![id, now],
                )
                .await?;
            }
            Ok(ReportCreation::Created(id))
        })
    }
    async fn claim(&self) -> Result<Option<ReportDelivery>> {
        write_tx!(self, |tx, instant, now| {
            let mut recovery=tx.query("UPDATE telegram_report_deliveries SET status=CASE WHEN status='sending' THEN 'delivery_unknown' ELSE 'unreachable' END,error_kind=CASE WHEN status='sending' THEN 'telegram_delivery_unknown' ELSE 'telegram_retry_exhausted' END,lease_expires_at=NULL,updated_at=?1 WHERE (report_id,admin_user_id)=(SELECT d.report_id,d.admin_user_id FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id WHERE r.chat_id=?2 AND d.admin_user_id IN(SELECT value FROM json_each(?3)) AND d.lease_expires_at<=?1 AND (d.status='sending' OR (d.status='processing' AND d.attempt_count>=?4)) ORDER BY d.lease_expires_at,d.report_id,d.admin_user_id LIMIT 1) RETURNING report_id",turso::params![now.as_str(),self.chat,self.scope_json.as_str(),i64::from(MAX_DELIVERY_ATTEMPTS)]).await?;
            let recovered = recovery
                .next()
                .await?
                .map(|row| row.get::<i64>(0))
                .transpose()?;
            ensure!(
                recovery.next().await?.is_none(),
                "multiple report recovery candidates"
            );
            drop(recovery);
            if let Some(id) = recovered {
                update_native_status(&tx, id, self.chat, &now).await?;
            }
            let mut rows=tx.query("SELECT d.report_id,d.admin_user_id FROM telegram_report_deliveries d JOIN telegram_reports r ON r.id=d.report_id WHERE r.chat_id=?1 AND d.admin_user_id IN(SELECT value FROM json_each(?2))
                AND d.attempt_count<?3 AND ((d.status IN('pending','failed') AND d.next_attempt_at<=?4) OR(d.status='processing' AND d.lease_expires_at<=?4)) AND r.resolution='pending' ORDER BY d.next_attempt_at,d.report_id,d.admin_user_id LIMIT 1",
                turso::params![self.chat,self.scope_json.as_str(),i64::from(MAX_DELIVERY_ATTEMPTS),now.as_str()]).await?;
            let id = rows
                .next()
                .await?
                .map(|r| -> Result<_> { Ok((r.get::<i64>(0)?, r.get::<i64>(1)?)) })
                .transpose()?;
            drop(rows);
            let Some((report_id, admin_user_id)) = id else {
                return Ok(None);
            };
            let mut rows=tx.query("UPDATE telegram_report_deliveries SET status='processing',attempt_count=attempt_count+1,lease_expires_at=?3,updated_at=?4 WHERE report_id=?1 AND admin_user_id=?2 RETURNING attempt_count",turso::params![report_id,admin_user_id,after(instant,DELIVERY_LEASE_SECONDS)?,now]).await?;
            let attempt_count = i32::try_from(
                rows.next()
                    .await?
                    .context("report claim lost under writer lock")?
                    .get::<i64>(0)?,
            )?;
            ensure!(
                rows.next().await?.is_none(),
                "multiple report deliveries claimed"
            );
            Ok(Some(ReportDelivery {
                report_id,
                admin_user_id,
                attempt_count,
            }))
        })
    }
    async fn load(&self, id: i64) -> Result<ReportCard> {
        let c = self.connect().await?;
        self.require_layout(&c).await?;
        let sql = format!(
            "SELECT {} FROM telegram_reports report LEFT JOIN telegram_user_profiles profile ON profile.telegram_user_id=report.reported_user_id LEFT JOIN telegram_chat_users chat_user ON chat_user.chat_id=report.chat_id AND chat_user.telegram_user_id=report.reported_user_id LEFT JOIN telegram_new_user_profile_audits audit ON audit.chat_id=report.chat_id AND audit.telegram_user_id=report.reported_user_id WHERE report.id=?1 AND report.chat_id=?2",
            repo::REPORT_CARD_COLUMNS
        );
        let mut rows = c.query(&sql, (id, self.chat)).await?;
        let row = rows.next().await?.context("missing scoped native report")?;
        let card = report_card(&row)?;
        ensure!(rows.next().await?.is_none(), "nonunique native report card");
        Ok(card)
    }
    async fn begin_sending(&self, delivery: &ReportDelivery) -> Result<bool> {
        self.check_admin(delivery.admin_user_id)?;
        write_tx!(self, |tx, instant, now| {
            let changed=tx.execute("UPDATE telegram_report_deliveries SET status='sending',lease_expires_at=?5,updated_at=?4 WHERE report_id=?1 AND admin_user_id=?2 AND attempt_count=?3 AND status='processing' AND lease_expires_at>?4 AND EXISTS(SELECT 1 FROM telegram_reports WHERE id=?1 AND chat_id=?6 AND resolution='pending')",turso::params![delivery.report_id,delivery.admin_user_id,i64::from(delivery.attempt_count),now,after(instant,DELIVERY_LEASE_SECONDS)?,self.chat]).await?;
            Ok(changed == 1)
        })
    }
    async fn mark_sent(&self, delivery: &ReportDelivery, message_id: i32) -> Result<()> {
        self.check_admin(delivery.admin_user_id)?;
        ensure!(message_id >= 0, "invalid report receipt ID");
        write_tx!(self, |tx, _instant, now| {
            let (status, address, error) = if message_id == 0 {
                (
                    "accepted_unaddressable",
                    None,
                    Some("telegram_report_address_missing"),
                )
            } else {
                ("sent", Some(i64::from(message_id)), None)
            };
            let changed=tx.execute("UPDATE telegram_report_deliveries SET status=?7,telegram_message_id=?3,lease_expires_at=NULL,error_kind=?8,updated_at=?5 WHERE report_id=?1 AND admin_user_id=?2 AND status='sending' AND attempt_count=?4 AND EXISTS(SELECT 1 FROM telegram_reports WHERE id=?1 AND chat_id=?6)",turso::params![delivery.report_id,delivery.admin_user_id,address,i64::from(delivery.attempt_count),now.as_str(),self.chat,status,error]).await?;
            ensure!(
                changed == 1,
                "report delivery lease lost before sent was recorded"
            );
            update_native_status(&tx, delivery.report_id, self.chat, &now).await?;
            Ok(())
        })
    }
    async fn mark_failed(&self, delivery: &ReportDelivery, failure: DeliveryFailure) -> Result<()> {
        self.check_admin(delivery.admin_user_id)?;
        write_tx!(self, |tx, instant, now| {
            let changed=tx.execute("UPDATE telegram_report_deliveries SET status=?3,next_attempt_at=?4,lease_expires_at=NULL,error_kind=?5,updated_at=?7 WHERE report_id=?1 AND admin_user_id=?2 AND status='sending' AND attempt_count=?6 AND EXISTS(SELECT 1 FROM telegram_reports WHERE id=?1 AND chat_id=?8)",turso::params![delivery.report_id,delivery.admin_user_id,terminal_failure_status(failure),after(instant,failure.delay_seconds)?,failure.error_kind,i64::from(delivery.attempt_count),now.as_str(),self.chat]).await?;
            if changed == 1 {
                update_native_status(&tx, delivery.report_id, self.chat, &now).await?;
            } else {
                tracing::warn!(
                    report_id = delivery.report_id,
                    "native report delivery mark-failed lost lease fence"
                );
            }
            Ok(())
        })
    }
}
async fn update_native_status(tx: &Connection, id: i64, chat: i64, now: &str) -> Result<()> {
    tx.execute("UPDATE telegram_reports SET status=(SELECT CASE WHEN count(*)=sum(CASE WHEN status='sent' THEN 1 ELSE 0 END) THEN 'sent' WHEN sum(CASE WHEN status='sent' THEN 1 ELSE 0 END)>0 THEN 'partial' WHEN sum(CASE WHEN status IN('pending','processing','sending','failed') THEN 1 ELSE 0 END)>0 THEN 'pending' ELSE 'failed' END FROM telegram_report_deliveries WHERE report_id=?1),updated_at=?2 WHERE id=?1 AND chat_id=?3 AND EXISTS(SELECT 1 FROM telegram_report_deliveries WHERE report_id=?1)",turso::params![id,now,chat]).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
