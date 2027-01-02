//! Private native review worker slice for the deterministic Telegram loopback
//! fixture only. Source storage is verified; runtime journal is an explicit
//! additive native contract. Existing imported cards lack destination evidence
//! and must not be edited or acted on. No production worker routing.
use super::*;
use crate::{
    config::Config,
    db::{
        telegram::{NATIVE_CHAT_USERS_DDL, NATIVE_MESSAGES_DDL, NATIVE_USER_PROFILES_DDL},
        turso_native::require_native_identity,
        turso_time::{canonical_timestamp, parse_canonical_timestamp},
    },
    features::{
        decision_audit::repo::embedded::{
            profile_staged::integer_json, require_definition, revocation::has_closure,
        },
        labels::native_staged::ScopedWriter,
        permissions::{
            self, Action, AuthenticatedSubject, LiveAdminStatus, PolicyFacts, Resource, Scope,
        },
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, Utc};
use std::{net::SocketAddr, path::Path};
use turso::{
    Connection,
    transaction::{Transaction, TransactionBehavior},
};

// Native-only provenance, installed explicitly by the local fixture. No
// source sequence/default/shape is altered and no imported receipt is adopted.
const NATIVE_DISPATCH_DDL:&str="CREATE TABLE native_review_dispatches (
 request_id INTEGER PRIMARY KEY REFERENCES spam_review_requests(id) ON DELETE CASCADE,
 instance_id TEXT NOT NULL,source_chat_id INTEGER NOT NULL,destination_chat_id INTEGER NOT NULL,
 attempt INTEGER NOT NULL CHECK(attempt>0),phase TEXT NOT NULL CHECK(phase IN ('prepared','sending','acknowledged','unknown')),
 message_id INTEGER CHECK(message_id>0 AND message_id<=2147483647),
 CHECK(phase<>'acknowledged' OR message_id IS NOT NULL)
)";
const REVIEW_DDL: &str = include_str!("../decision_audit/repo/embedded/spam_review_native.sql");

#[derive(Clone, Copy)]
struct Floors {
    messages: i64,
    review: i64,
    labels: i64,
}
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Idle,
    Blocked,
    Prepared,
    Sent,
    Retry,
    Unknown,
    Stale,
}
#[derive(Debug, PartialEq, Eq)]
enum DecisionOutcome {
    Applied,
    Denied,
    Stale,
}
struct Claim {
    review: SpamReview,
    user: i64,
}
struct AttemptRow {
    score: i32,
    signals: Value,
    threshold: i32,
    lease: Option<DateTime<Utc>>,
}
struct ReviewRepo<'a> {
    db: turso::Database,
    config: &'a Config,
    scopes: String,
    destination: i64,
    floors: Floors,
}

fn parse_time(s: &str) -> Result<DateTime<Utc>> {
    parse_canonical_timestamp(s).context("noncanonical review timestamp")
}
fn plus(now: DateTime<Utc>, seconds: i64) -> Result<String> {
    Ok(canonical_timestamp(
        now.checked_add_signed(Duration::seconds(seconds))
            .context("review clock overflow")?,
    ))
}
async fn install_test_journal(c: &Connection) -> Result<()> {
    c.execute(NATIVE_DISPATCH_DDL, ()).await?;
    Ok(())
}

impl<'a> ReviewRepo<'a> {
    async fn open(path: &Path, config: &'a Config, floors: Floors) -> Result<Self> {
        ensure!(
            path.is_file() && review_delivery_enabled(&config.community.moderation),
            "native review disabled or missing fixture"
        );
        let destination = config
            .community
            .moderation
            .review_chat
            .as_deref()
            .and_then(|key| config.chat_by_key(key))
            .filter(|r| r.config.review_destination)
            .context("explicit configured review destination required")?
            .config
            .id;
        let chats: Vec<_> = config
            .managed_chat_ids()
            .filter(|id| config.chat_allows(*id, |c| c.ingest && c.moderation))
            .collect();
        ensure!(
            !chats.is_empty() && !config.community.instance.id.is_empty(),
            "empty native review scope"
        );
        let db = turso::Builder::new_local(
            path.to_str()
                .context("non-UTF8 native review fixture path")?,
        )
        .experimental_multiprocess_wal(false)
        .build()
        .await?;
        let repo = Self {
            db,
            config,
            scopes: serde_json::to_string(&chats)?,
            destination,
            floors,
        };
        let c = repo.connect().await?;
        repo.require(&c).await?;
        Ok(repo)
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        Ok(c)
    }
    async fn require(&self, c: &Connection) -> Result<()> {
        ensure!(
            has_closure(c).await?,
            "native review requires complete source Decision closure"
        );
        require_native_identity(c, "spam_review_requests", REVIEW_DDL, self.floors.review).await?;
        require_native_identity(
            c,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.floors.messages,
        )
        .await?;
        require_definition(c, "table", "telegram_chat_users", NATIVE_CHAT_USERS_DDL).await?;
        require_definition(
            c,
            "table",
            "telegram_user_profiles",
            NATIVE_USER_PROFILES_DDL,
        )
        .await?;
        require_definition(c, "table", "native_review_dispatches", NATIVE_DISPATCH_DDL).await?;
        let mut r=c.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('spam_review_requests','native_review_dispatches') LIMIT 1",()).await?;
        ensure!(
            r.next().await?.is_none(),
            "unexpected native review trigger"
        );
        Ok(())
    }
    fn instance(&self) -> &str {
        &self.config.community.instance.id
    }
    async fn recover_unknown(&self, tx: &Transaction<'_>, now: DateTime<Utc>) -> Result<bool> {
        // Unlike PG's expired processing reclaim, a dispatched first send
        // with no receipt cannot be retried safely. Do not invent delivery.
        let t = canonical_timestamp(now);
        let mut rows=tx.query("SELECT r.id FROM spam_review_requests r JOIN native_review_dispatches d ON d.request_id=r.id AND d.attempt=r.notification_attempts WHERE r.chat_id IN (SELECT value FROM json_each(?1)) AND d.instance_id=?2 AND d.source_chat_id=r.chat_id AND d.destination_chat_id=?3 AND r.status='pending' AND r.notification_status='processing' AND r.notification_lease_expires_at<=?4 AND r.notification_message_id IS NULL AND d.phase='sending' AND d.message_id IS NULL",turso::params![self.scopes.as_str(),self.instance(),self.destination,t.as_str()]).await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.get::<i64>(0)?);
        }
        drop(rows);
        for id in &ids {
            ensure!(tx.execute("UPDATE spam_review_requests SET notification_status='failed',notification_error_kind='telegram_delivery_unknown',notification_processing_started_at=NULL,notification_lease_expires_at=NULL WHERE id=? AND notification_status='processing'",(*id,)).await?==1,"native ambiguous review changed");
            ensure!(tx.execute("UPDATE native_review_dispatches SET phase='unknown' WHERE request_id=? AND phase='sending'",(*id,)).await?==1,"native ambiguous dispatch changed");
        }
        Ok(!ids.is_empty())
    }
    async fn claim(&self, now: DateTime<Utc>) -> Result<(Outcome, Option<Claim>)> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require(&tx).await?;
        let recovered = self.recover_unknown(&tx, now).await?;
        let t = canonical_timestamp(now);
        let cutoff = plus(now, -FIRST_MESSAGE_REVIEW_MAX_AGE_SECONDS)?;
        // Only source-scope due requests with current first message and
        // either a genuinely new unsent row or exact native route receipt.
        let mut rows=tx.query("SELECT r.id,r.chat_id,r.telegram_user_id,r.risk_score,r.risk_signals,r.notification_message_id,r.notification_attempts,r.notification_consecutive_failures,r.review_threshold,r.notification_status,cu.first_message_id,p.first_name,p.last_name,p.username
          FROM spam_review_requests r LEFT JOIN native_review_dispatches d ON d.request_id=r.id
          LEFT JOIN telegram_chat_users cu ON cu.chat_id=r.chat_id AND cu.telegram_user_id=r.telegram_user_id LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=r.telegram_user_id
          WHERE r.status='pending' AND r.risk_score>=r.review_threshold AND r.chat_id IN (SELECT value FROM json_each(?1)) AND ((r.notification_status IN ('pending','retry_wait') AND r.notification_next_attempt_at<=?4) OR (r.notification_status='processing' AND r.notification_lease_expires_at<=?4))
          AND (NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits a WHERE a.chat_id=r.chat_id AND a.telegram_user_id=r.telegram_user_id AND a.first_message_id IS NOT NULL) OR EXISTS(SELECT 1 FROM telegram_new_user_profile_audits a JOIN telegram_messages m ON m.chat_id=a.chat_id AND m.message_id=a.first_message_id WHERE a.chat_id=r.chat_id AND a.telegram_user_id=r.telegram_user_id AND m.user_id=a.telegram_user_id AND m.source_channel_id IS NULL AND m.created_at>=?5))
          AND ((d.request_id IS NULL AND r.notification_message_id IS NULL AND r.notification_status<>'processing') OR (d.instance_id=?2 AND d.source_chat_id=r.chat_id AND d.destination_chat_id=?3 AND d.attempt=r.notification_attempts AND d.message_id IS r.notification_message_id AND d.phase<>'unknown' AND (d.phase<>'sending' OR d.message_id IS NOT NULL)))
          ORDER BY r.notification_next_attempt_at,r.id LIMIT 1",turso::params![self.scopes.as_str(),self.instance(),self.destination,t.as_str(),cutoff]).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            let mut r=tx.query("SELECT 1 FROM spam_review_requests r LEFT JOIN native_review_dispatches d ON d.request_id=r.id WHERE r.status='pending' AND r.chat_id IN (SELECT value FROM json_each(?1)) AND r.risk_score>=r.review_threshold AND ((r.notification_status IN ('pending','retry_wait') AND r.notification_next_attempt_at<=?2) OR (r.notification_status='processing' AND r.notification_lease_expires_at<=?2)) AND ((d.request_id IS NULL AND (r.notification_message_id IS NOT NULL OR r.notification_status='processing')) OR (d.request_id IS NOT NULL AND (d.instance_id<>?3 OR d.source_chat_id<>r.chat_id OR d.destination_chat_id<>?4 OR d.attempt<>r.notification_attempts OR d.message_id IS NOT r.notification_message_id OR d.phase='unknown'))) LIMIT 1",turso::params![self.scopes.as_str(),t.as_str(),self.instance(),self.destination]).await?;
            let blocked = r.next().await?.is_some();
            drop(r);
            tx.commit().await?;
            return Ok((
                if recovered {
                    Outcome::Unknown
                } else if blocked {
                    Outcome::Blocked
                } else {
                    Outcome::Idle
                },
                None,
            ));
        };
        let id: i64 = row.get(0)?;
        let chat: i64 = row.get(1)?;
        let user: i64 = row.get(2)?;
        let risk = i32::try_from(row.get::<i64>(3)?)?;
        let signals: Value = serde_json::from_str(&row.get::<String>(4)?)?;
        ensure!(
            integer_json(&signals),
            "native review JSON numeric equality requires exact float codec"
        );
        let message_id = row.get::<Option<i64>>(5)?.map(i32::try_from).transpose()?;
        ensure!(
            message_id.is_none_or(|id| id > 0),
            "invalid native review message identity"
        );
        let previous = i32::try_from(row.get::<i64>(6)?)?;
        let attempts = previous
            .checked_add(1)
            .context("native review attempt overflow")?;
        let failures = i32::try_from(row.get::<i64>(7)?)?;
        ensure!(
            (0..i32::MAX).contains(&failures),
            "invalid native review retry counter"
        );
        let threshold = i32::try_from(row.get::<i64>(8)?)?;
        let old_status: String = row.get(9)?;
        let first = row.get::<Option<i64>>(10)?.map(i32::try_from).transpose()?;
        let first_name = row.get::<Option<String>>(11)?;
        let last_name = row.get::<Option<String>>(12)?;
        let username = row.get::<Option<String>>(13)?;
        drop(rows);
        let name = [first_name, last_name]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(" ");
        let name = name.trim_matches(' ');
        let name = if name.is_empty() {
            "Без имени"
        } else {
            name
        };
        let text = render_review_text(name, username, user, risk, &signals);
        ensure!(tx.execute("UPDATE spam_review_requests SET notification_status='processing',notification_attempts=?2,notification_lease_reclaim_count=notification_lease_reclaim_count+?3,notification_processing_started_at=?4,notification_lease_expires_at=?5,notification_delivery_risk_score=risk_score,notification_delivery_risk_signals=risk_signals,notification_delivery_review_threshold=review_threshold,notification_error_kind=NULL WHERE id=?1 AND notification_attempts=?6 AND status='pending'",turso::params![id,i64::from(attempts),i64::from(old_status=="processing"),t,plus(now,DELIVERY_LEASE_SECONDS)?,i64::from(previous)]).await?==1,"native review claim lost");
        ensure!(tx.execute("INSERT INTO native_review_dispatches(request_id,instance_id,source_chat_id,destination_chat_id,attempt,phase,message_id) VALUES(?1,?2,?3,?4,?5,'prepared',?6) ON CONFLICT(request_id) DO UPDATE SET attempt=excluded.attempt,phase='prepared' WHERE instance_id=excluded.instance_id AND source_chat_id=excluded.source_chat_id AND destination_chat_id=excluded.destination_chat_id AND message_id IS excluded.message_id",turso::params![id,self.instance(),chat,self.destination,i64::from(attempts),message_id.map(i64::from)]).await?==1,"native route provenance claim lost");
        // Keep the exact stored payload; no implicit equivalence for floats.
        tx.commit().await?;
        Ok((
            Outcome::Prepared,
            Some(Claim {
                user,
                review: SpamReview {
                    id,
                    chat_id: chat,
                    destination_chat_id: self.destination,
                    first_message_id: first,
                    notification_message_id: message_id,
                    notification_attempts: attempts,
                    notification_consecutive_failures: failures,
                    risk_score: risk,
                    review_threshold: threshold,
                    risk_signals: signals,
                    text,
                },
            }),
        ))
    }

    async fn attempt_row(
        &self,
        tx: &Transaction<'_>,
        claim: &Claim,
        phase: &str,
    ) -> Result<Option<AttemptRow>> {
        let review = &claim.review;
        let mut r=tx.query("SELECT r.risk_score,r.risk_signals,r.review_threshold,r.notification_lease_expires_at,r.notification_delivery_risk_score,r.notification_delivery_risk_signals,r.notification_delivery_review_threshold FROM spam_review_requests r JOIN native_review_dispatches d ON d.request_id=r.id AND d.attempt=r.notification_attempts WHERE r.id=?1 AND r.chat_id=?2 AND r.telegram_user_id=?3 AND r.notification_attempts=?4 AND r.status='pending' AND r.notification_status='processing' AND d.instance_id=?5 AND d.source_chat_id=r.chat_id AND d.destination_chat_id=?6 AND d.phase=?7 AND d.message_id IS r.notification_message_id AND d.message_id IS ?8",turso::params![review.id,review.chat_id,claim.user,i64::from(review.notification_attempts),self.instance(),self.destination,phase,review.notification_message_id.map(i64::from)]).await?;
        let Some(row) = r.next().await? else {
            return Ok(None);
        };
        let delivered_score = row.get::<Option<i64>>(4)?;
        let delivered_signals = row
            .get::<Option<String>>(5)?
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?;
        let delivered_threshold = row.get::<Option<i64>>(6)?;
        if delivered_score != Some(i64::from(review.risk_score))
            || delivered_threshold != Some(i64::from(review.review_threshold))
            || delivered_signals.as_ref() != Some(&review.risk_signals)
        {
            return Ok(None);
        }
        let risk = i32::try_from(row.get::<i64>(0)?)?;
        let signals: Value = serde_json::from_str(&row.get::<String>(1)?)?;
        ensure!(
            integer_json(&signals),
            "native review JSON numeric equality requires exact float codec"
        );
        let threshold = i32::try_from(row.get::<i64>(2)?)?;
        let lease = row
            .get::<Option<String>>(3)?
            .map(|x| parse_time(&x))
            .transpose()?;
        Ok(Some(AttemptRow {
            score: risk,
            signals,
            threshold,
            lease,
        }))
    }
    async fn confirm(&self, claim: &Claim, now: DateTime<Utc>) -> Result<bool> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require(&tx).await?;
        let Some(AttemptRow {
            score,
            signals,
            threshold,
            lease,
        }) = self.attempt_row(&tx, claim, "prepared").await?
        else {
            return Ok(false);
        };
        let review = &claim.review;
        if score != review.risk_score
            || signals != review.risk_signals
            || threshold != review.review_threshold
        {
            // Same source PG stale payload release; no send boundary crossed.
            let status = if score >= threshold {
                "retry_wait"
            } else {
                "pending"
            };
            ensure!(tx.execute("UPDATE spam_review_requests SET notification_status=?1,notification_next_attempt_at=?2,notification_processing_started_at=NULL,notification_lease_expires_at=NULL,notification_error_kind=NULL WHERE id=?3 AND notification_attempts=?4",turso::params![status,canonical_timestamp(now),review.id,i64::from(review.notification_attempts)]).await?==1,"native stale review release lost");
            tx.commit().await?;
            return Ok(false);
        }
        if !lease.is_some_and(|l| l > now) || score < threshold {
            return Ok(false);
        }
        ensure!(tx.execute("UPDATE spam_review_requests SET notification_lease_expires_at=?1 WHERE id=?2 AND notification_attempts=?3",turso::params![plus(now,DELIVERY_LEASE_SECONDS)?,review.id,i64::from(review.notification_attempts)]).await?==1,"native confirm lost review");
        ensure!(tx.execute("UPDATE native_review_dispatches SET phase='sending' WHERE request_id=? AND attempt=? AND phase='prepared'",(review.id,i64::from(review.notification_attempts))).await?==1,"native confirm lost dispatch");
        tx.commit().await?;
        Ok(true)
    }
    async fn success(&self, claim: &Claim, message: i32, now: DateTime<Utc>) -> Result<Outcome> {
        if message <= 0
            || claim
                .review
                .notification_message_id
                .is_some_and(|id| id != message)
        {
            return self
                .failure(
                    claim,
                    DeliveryFailure::Terminal("telegram_delivery_unknown"),
                    now,
                )
                .await;
        }
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require(&tx).await?;
        let Some(AttemptRow {
            score,
            signals,
            threshold,
            ..
        }) = self.attempt_row(&tx, claim, "sending").await?
        else {
            return Ok(Outcome::Stale);
        };
        let review = &claim.review;
        let changed = score != review.risk_score
            || signals != review.risk_signals
            || threshold != review.review_threshold;
        let t = canonical_timestamp(now);
        ensure!(tx.execute("UPDATE spam_review_requests SET notification_status=CASE WHEN ?1=1 THEN 'retry_wait' ELSE 'sent' END,notified_at=?2,notification_message_id=?3,notified_risk_score=?4,notified_risk_signals=?5,notification_next_attempt_at=CASE WHEN ?1=1 THEN ?2 ELSE notification_next_attempt_at END,notification_processing_started_at=NULL,notification_lease_expires_at=NULL,notification_error_kind=NULL,notification_consecutive_failures=0 WHERE id=?6 AND notification_attempts=?7",turso::params![i64::from(changed),t,i64::from(message),i64::from(review.risk_score),serde_json::to_string(&review.risk_signals)?,review.id,i64::from(review.notification_attempts)]).await?==1,"native review ack lost");
        ensure!(tx.execute("UPDATE native_review_dispatches SET phase='acknowledged',message_id=?1 WHERE request_id=?2 AND attempt=?3 AND phase='sending'",turso::params![i64::from(message),review.id,i64::from(review.notification_attempts)]).await?==1,"native review receipt lost");
        tx.commit().await?;
        Ok(if changed {
            Outcome::Retry
        } else {
            Outcome::Sent
        })
    }
    async fn failure(
        &self,
        claim: &Claim,
        failure: DeliveryFailure,
        now: DateTime<Utc>,
    ) -> Result<Outcome> {
        let review = &claim.review;
        let failure = if failure == DeliveryFailure::AlreadyApplied {
            DeliveryFailure::Terminal("telegram_delivery_unknown")
        } else {
            failure
        };
        let (status, error_kind, clear_message_id, delay, increment) =
            delivery_failure_plan(failure, review.notification_consecutive_failures)?;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require(&tx).await?;
        let Some(AttemptRow {
            score,
            signals,
            threshold,
            ..
        }) = self.attempt_row(&tx, claim, "sending").await?
        else {
            return Ok(Outcome::Stale);
        };
        let unknown =
            error_kind == "telegram_delivery_unknown" && review.notification_message_id.is_none();
        // If a definitive outcome was superseded, preserve the current row
        // for its normal claim policy; unknown first sends never retry.
        if !unknown
            && (score != review.risk_score
                || signals != review.risk_signals
                || threshold != review.review_threshold)
        {
            return Ok(Outcome::Stale);
        }
        ensure!(tx.execute("UPDATE spam_review_requests SET notification_status=?1,notification_next_attempt_at=?2,notification_message_id=CASE WHEN ?3=1 THEN NULL ELSE notification_message_id END,notification_processing_started_at=NULL,notification_lease_expires_at=NULL,notification_error_kind=?4,notification_consecutive_failures=notification_consecutive_failures+?5 WHERE id=?6 AND notification_attempts=?7",turso::params![status,plus(now,delay.unwrap_or(0))?,i64::from(clear_message_id),error_kind,i64::from(increment),review.id,i64::from(review.notification_attempts)]).await?==1,"native failed review lost");
        let phase = if unknown { "unknown" } else { "prepared" };
        ensure!(tx.execute("UPDATE native_review_dispatches SET phase=?1,message_id=CASE WHEN ?2=1 THEN NULL ELSE message_id END WHERE request_id=?3 AND attempt=?4 AND phase='sending'",turso::params![phase,i64::from(clear_message_id),review.id,i64::from(review.notification_attempts)]).await?==1,"native failed dispatch lost");
        tx.commit().await?;
        Ok(if unknown {
            Outcome::Unknown
        } else if status == "retry_wait" {
            Outcome::Retry
        } else {
            Outcome::Blocked
        })
    }
    async fn bound_card(
        &self,
        c: &Connection,
        request: i64,
        chat: i64,
        message: i32,
    ) -> Result<Option<(i64, i64, Value)>> {
        if chat != self.destination || request <= 0 || message <= 0 {
            return Ok(None);
        }
        let mut r=c.query("SELECT r.chat_id,r.telegram_user_id,r.risk_signals,r.risk_score,r.review_threshold,r.notified_risk_score,r.notified_risk_signals,r.notification_delivery_review_threshold FROM spam_review_requests r JOIN native_review_dispatches d ON d.request_id=r.id AND d.attempt=r.notification_attempts WHERE r.id=?1 AND r.chat_id IN (SELECT value FROM json_each(?2)) AND d.instance_id=?3 AND d.source_chat_id=r.chat_id AND d.destination_chat_id=?4 AND d.phase='acknowledged' AND d.message_id=?5 AND r.notification_message_id=?5 AND r.status='pending' AND r.notification_status='sent'",turso::params![request,self.scopes.as_str(),self.instance(),chat,i64::from(message)]).await?;
        let Some(row) = r.next().await? else {
            return Ok(None);
        };
        let signals: Value = serde_json::from_str(&row.get::<String>(2)?)?;
        ensure!(
            integer_json(&signals),
            "native review callback JSON numeric equality requires exact float codec"
        );
        let score: i64 = row.get(3)?;
        let threshold: i64 = row.get(4)?;
        let notified_score = row.get::<Option<i64>>(5)?;
        let notified_signals = row
            .get::<Option<String>>(6)?
            .map(|s| serde_json::from_str::<Value>(&s))
            .transpose()?;
        let notified_threshold = row.get::<Option<i64>>(7)?;
        if score < threshold
            || Some(score) != notified_score
            || notified_signals.as_ref() != Some(&signals)
            || Some(threshold) != notified_threshold
        {
            return Ok(None);
        }
        Ok(Some((row.get(0)?, row.get(1)?, signals)))
    }
}

/// The only transport constructor in this test-staged module accepts a
/// literal loopback socket and synthetic token. It cannot reach real Telegram.
struct MockReviewWorker<'a> {
    repo: ReviewRepo<'a>,
    bot: Bot,
    bot_id: i64,
}
impl<'a> MockReviewWorker<'a> {
    fn new(repo: ReviewRepo<'a>, address: SocketAddr, bot_id: i64) -> Result<Self> {
        ensure!(
            address.ip().is_loopback() && bot_id > 0,
            "review test transport must be loopback"
        );
        Ok(Self {
            repo,
            bot: Bot::new("synthetic-review-token")
                .set_api_url(url::Url::parse(&format!("http://{address}/"))?),
            bot_id,
        })
    }
    async fn step(&self, now: DateTime<Utc>) -> Result<Outcome> {
        let (outcome, claim) = self.repo.claim(now).await?;
        let Some(claim) = claim else {
            return Ok(outcome);
        };
        if !self.repo.confirm(&claim, now).await? {
            return Ok(Outcome::Stale);
        }
        match send_review_message_receipt(&self.bot, &claim.review).await {
            Ok(sent) => {
                if sent.chat.id.0 != claim.review.destination_chat_id
                    || sent.ephemeral_message_id.is_some()
                    || !sent.from.as_ref().is_some_and(|u| {
                        u.is_bot && i64::try_from(u.id.0).ok() == Some(self.bot_id)
                    })
                {
                    return self
                        .repo
                        .failure(
                            &claim,
                            DeliveryFailure::Terminal("telegram_delivery_unknown"),
                            now,
                        )
                        .await;
                }
                self.repo.success(&claim, sent.id.0, now).await
            }
            Err(err) => {
                let failure =
                    classify_delivery_error(&err, claim.review.notification_message_id.is_some());
                if failure == DeliveryFailure::AlreadyApplied
                    && let Some(message) = claim.review.notification_message_id
                {
                    return self.repo.success(&claim, message, now).await;
                }
                self.repo.failure(&claim, failure, now).await
            }
        }
    }
    async fn callback(
        &self,
        query: &teloxide::types::CallbackQuery,
        now: DateTime<Utc>,
    ) -> Result<DecisionOutcome> {
        let Some((request, decision)) = query.data.as_deref().and_then(parse_callback) else {
            return Ok(DecisionOutcome::Denied);
        };
        if !matches!(decision, "spam" | "normal") {
            return Ok(DecisionOutcome::Denied);
        }
        let Some(card) = query.regular_message() else {
            return Ok(DecisionOutcome::Denied);
        };
        if !card
            .from
            .as_ref()
            .is_some_and(|u| u.is_bot && i64::try_from(u.id.0).ok() == Some(self.bot_id))
        {
            return Ok(DecisionOutcome::Denied);
        }
        let chat = card.chat.id.0;
        let message = card.id.0;
        let c = self.repo.connect().await?;
        self.repo.require(&c).await?;
        if self
            .repo
            .bound_card(&c, request, chat, message)
            .await?
            .is_none()
        {
            return Ok(DecisionOutcome::Stale);
        }
        drop(c);
        let actor = i64::try_from(query.from.id.0).context("invalid native review actor ID")?;
        let subject = AuthenticatedSubject::TelegramUser {
            user_id: actor,
            is_bot: query.from.is_bot,
        };
        let resource = Resource::SpamReviewRequest { id: request };
        let scope = Scope::Chat { chat_id: chat };
        let facts = |live| PolicyFacts {
            owner_id: self.repo.config.owner_telegram_id,
            reviewer_ids: self.repo.config.reviewer_user_ids(),
            live_admin: live,
        };
        let mut auth = permissions::decide(
            subject,
            Action::DecideSpamReview,
            &resource,
            &scope,
            &facts(LiveAdminStatus::NotFetched),
        );
        if !auth.is_allow() && auth.evidence_unavailable() {
            let live = match is_chat_admin(&self.bot, chat, actor).await {
                Ok(true) => LiveAdminStatus::Admin,
                Ok(false) => LiveAdminStatus::NotAdmin,
                Err(_) => LiveAdminStatus::Unavailable,
            };
            auth = permissions::decide(
                subject,
                Action::DecideSpamReview,
                &resource,
                &scope,
                &facts(live),
            );
        }
        if !auth.is_allow() {
            return Ok(DecisionOutcome::Denied);
        }
        let mut c = self.repo.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.repo.require(&tx).await?;
        let Some((source, user, signals)) =
            self.repo.bound_card(&tx, request, chat, message).await?
        else {
            return Ok(DecisionOutcome::Stale);
        };
        let writer = ScopedWriter {
            config: self.repo.config,
            chat: source,
            user,
            message_floor: self.repo.floors.messages,
            label_floor: self.repo.floors.labels,
            now,
        };
        let status = if decision == "spam" {
            "confirmed_spam"
        } else {
            "confirmed_not_spam"
        };
        ensure!(tx.execute("UPDATE spam_review_requests SET status=?1,reviewed_at=?2,reviewed_by_user_id=?3 WHERE id=?4 AND status='pending'",turso::params![status,canonical_timestamp(now),actor,request]).await?==1,"native review decision lost");
        if decision == "spam" {
            let label = SpamLabel {
                subtype: owner_review_spam_subtype(&signals).into(),
                source: LabelSource::OwnerReview,
                reason: "Owner-confirmed spammer".into(),
                evidence: serde_json::json!({"review_id":request}),
                operator_id: Some(actor),
            };
            writer
                .spam(&tx, &label, self.repo.config.avatar_embeddings_enabled)
                .await?;
        } else {
            writer
                .normal(
                    &tx,
                    "Owner rejected spam review",
                    &serde_json::json!({"review_id":request}),
                    Some(actor),
                )
                .await?;
        }
        // Durable decision and provenance only; no card deletion, ban,
        // restrict, notification callback I/O, or real sanctions.
        tx.commit().await?;
        Ok(DecisionOutcome::Applied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        body::Bytes,
        extract::{Path as AxumPath, State},
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::post,
    };
    use serde_json::json;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    const CHAT: i64 = -1004242;
    const DEST: i64 = -1004299;
    const BOT_ID: i64 = 777001;
    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-01T00:01:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn config() -> Config {
        let mut c = crate::config::test_config();
        let mut destination = c.community.chats["main"].clone();
        destination.id = DEST;
        destination.ingest = false;
        destination.moderation = false;
        destination.review_destination = true;
        let main = c.community.chats.get_mut("main").unwrap();
        main.id = CHAT;
        main.ingest = true;
        main.moderation = true;
        main.review_destination = false;
        c.community
            .chats
            .insert("review-fixture".into(), destination);
        c.chat_registry = crate::community::ChatRegistry::new(&c.community).unwrap();
        c.community.moderation.enabled = true;
        c.community.moderation.review_delivery_enabled = true;
        c.community.moderation.review_chat = Some("review-fixture".into());
        c.community.moderation.reviewer_user_ids = vec![42];
        c.owner_telegram_id = Some(901);
        c.avatar_embeddings_enabled = false;
        c
    }
    #[derive(Debug, Clone, Copy)]
    enum Reply {
        Ack(i32),
        WrongChat,
        Unknown,
        RateLimit,
        NotModified,
        MissingEdit,
    }
    #[derive(Default)]
    struct Wire {
        calls: Vec<(String, Value)>,
        responses: VecDeque<Reply>,
    }
    struct Local {
        address: SocketAddr,
        wire: Arc<Mutex<Wire>>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Local {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    impl Local {
        async fn start() -> Self {
            let wire = Arc::new(Mutex::new(Wire::default()));
            let app = Router::new()
                .route("/{*path}", post(telegram))
                .with_state(wire.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                address,
                wire,
                task,
            }
        }
        fn queue(&self, response: Reply) {
            self.wire.lock().unwrap().responses.push_back(response);
        }
        fn writes(&self) -> usize {
            self.wire
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|(method, _)| matches!(method.as_str(), "sendmessage" | "editmessagetext"))
                .count()
        }
        fn admin_lookups(&self) -> usize {
            self.wire
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|(method, _)| method == "getchatmember")
                .count()
        }
    }
    async fn telegram(
        AxumPath(path): AxumPath<String>,
        State(wire): State<Arc<Mutex<Wire>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let request = crate::telegram_fixture::fixture_request(&headers, &body);
        let method = path.rsplit('/').next().unwrap().to_ascii_lowercase();
        let mut wire = wire.lock().unwrap();
        wire.calls.push((method.clone(), request.clone()));
        assert_eq!(request["chat_id"], DEST);
        if method == "getchatmember" {
            let id = request["user_id"].as_i64().unwrap();
            let member = if id == 99 {
                json!({"user":{"id":id,"is_bot":false,"first_name":"synthetic admin"},"status":"administrator","can_be_edited":false,"is_anonymous":false,"can_manage_chat":true,"can_change_info":false,"can_delete_messages":false,"can_manage_video_chats":false,"can_invite_users":false,"can_restrict_members":false,"can_promote_members":false})
            } else {
                json!({"user":{"id":id,"is_bot":false,"first_name":"synthetic member"},"status":"member"})
            };
            return Json(json!({"ok":true,"result":member})).into_response();
        }
        assert!(
            matches!(method.as_str(), "sendmessage" | "editmessagetext"),
            "unexpected loopback method"
        );
        assert!(
            request["text"]
                .as_str()
                .unwrap()
                .contains("Проверка нового участника")
        );
        assert!(
            request["reply_parameters"].is_null(),
            "no source-chat reply into reviewer destination"
        );
        let response = wire
            .responses
            .pop_front()
            .expect("unexpected mock send/edit");
        match response{
            Reply::Ack(_)|Reply::WrongChat=>{let (message_id,chat)=match response{Reply::Ack(id)=>(id,DEST),_=>(9301,DEST-1)};Json(json!({"ok":true,"result":{"message_id":message_id,"date":1700000000,"chat":{"id":chat,"type":"supergroup","title":"Synthetic reviewer destination"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"synthetic bot"},"text":"synthetic review"}})).into_response()},
            Reply::Unknown=>(StatusCode::OK,"{invalid-json").into_response(),
            Reply::RateLimit=>(StatusCode::TOO_MANY_REQUESTS,Json(json!({"ok":false,"error_code":429,"description":"Too Many Requests: retry after 120","parameters":{"retry_after":120}}))).into_response(),
            Reply::NotModified=>(StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}))).into_response(),
            Reply::MissingEdit=>(StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}))).into_response(),
        }
    }
    fn callback(
        request: i64,
        actor: i64,
        chat: i64,
        message: i32,
        bot: i64,
        decision: &str,
    ) -> teloxide::types::CallbackQuery {
        serde_json::from_value(json!({"id":"synthetic-callback","from":{"id":actor,"is_bot":false,"first_name":"synthetic actor"},"message":{"message_id":message,"date":1700000000,"chat":{"id":chat,"type":"supergroup","title":"synthetic review"},"from":{"id":bot,"is_bot":true,"first_name":"synthetic bot"},"text":"synthetic review"},"chat_instance":"synthetic","data":format!("spam_review:{request}:{decision}")})).unwrap()
    }
    async fn new_request(c: &Connection, chat: i64, user: i64, at: DateTime<Utc>) -> i64 {
        let t = canonical_timestamp(at);
        let mut r=c.query("INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,review_threshold,risk_signals,notified_at,notification_next_attempt_at) VALUES(?1,?2,80,70,'[]',?3,?3) RETURNING id",turso::params![chat,user,t]).await.unwrap();
        r.next().await.unwrap().unwrap().get(0).unwrap()
    }
    async fn row_state(c: &Connection, id: i64) -> (String, Option<i64>, i64, Option<String>) {
        let mut r=c.query("SELECT notification_status,notification_message_id,notification_attempts,notification_error_kind FROM spam_review_requests WHERE id=?",(id,)).await.unwrap();
        let row = r.next().await.unwrap().unwrap();
        (
            row.get(0).unwrap(),
            row.get(1).unwrap(),
            row.get(2).unwrap(),
            row.get(3).unwrap(),
        )
    }

    #[tokio::test]
    #[ignore = "actual combined32 imported artifact; independent PG16 source witness; synthetic loopback only"]
    async fn actual_native_review_worker_with_pg_old_reclaim_witness() {
        let original = std::env::var("ANATASE_TEST_DECISION_COMBINED32_DB").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("review-worker.db");
        std::fs::copy(&original, &path).unwrap();
        std::fs::copy(
            format!("{original}-wal"),
            dir.path().join("review-worker.db-wal"),
        )
        .unwrap();
        let c = config();
        let floors = Floors {
            messages: 11,
            review: 6,
            labels: 9,
        };
        // Independent source witness: old PG really reclaims an expired
        // first-send processing row with no message receipt. This does not
        // send Telegram; it proves the ambiguity native deliberately tightens.
        let pg = crate::features::labels::native_staged::combined32_pg_fixture()
            .await
            .unwrap();
        sqlx::query("UPDATE spam_review_requests SET notification_next_attempt_at=now()+interval '1 day',notification_lease_expires_at=now()+interval '1 day' WHERE status='pending'").execute(&pg).await.unwrap();
        let pg_id:i64=sqlx::query_scalar("INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,review_threshold,risk_signals,notification_status,notification_attempts,notification_lease_expires_at,notification_delivery_risk_score,notification_delivery_risk_signals,notification_delivery_review_threshold) VALUES($1,7101,80,70,'[]','processing',1,now()-interval '1 second',80,'[]',70) RETURNING id").bind(CHAT).fetch_one(&pg).await.unwrap();
        let pg_claim = claim_next_review_delivery_with_config(&pg, &c)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                pg_claim.id,
                pg_claim.notification_attempts,
                pg_claim.notification_message_id
            ),
            (pg_id, 2, None)
        );
        // Native opening without the independently installed runtime
        // provenance table must refuse; do not silently create it.
        assert!(ReviewRepo::open(&path, &c, floors).await.is_err());
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .experimental_multiprocess_wal(false)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        install_test_journal(&conn).await.unwrap();
        conn.execute("UPDATE spam_review_requests SET notification_next_attempt_at=?1,notification_lease_expires_at=?1 WHERE status='pending'",(plus(now(),86400).unwrap(),)).await.unwrap();
        // Imported existing card has no route receipt. Even when eligible,
        // native worker must not attempt an edit or accept its callback.
        conn.execute("UPDATE spam_review_requests SET risk_score=90,notification_status='retry_wait',notification_next_attempt_at=?1 WHERE id=2",(canonical_timestamp(now()),)).await.unwrap();
        drop(conn);
        drop(db);
        let local = Local::start().await;
        let worker = MockReviewWorker::new(
            ReviewRepo::open(&path, &c, floors).await.unwrap(),
            local.address,
            BOT_ID,
        )
        .unwrap();
        let conn = worker.repo.connect().await.unwrap();
        assert_eq!(worker.step(now()).await.unwrap(), Outcome::Blocked);
        assert_eq!(local.writes(), 0);
        assert_eq!(
            worker
                .callback(&callback(2, 901, DEST, 9202, BOT_ID, "spam"), now())
                .await
                .unwrap(),
            DecisionOutcome::Stale
        );
        let off_scope = new_request(&conn, CHAT - 1, 7001, now()).await;
        let id = new_request(&conn, CHAT, 7101, now()).await;
        local.queue(Reply::Ack(9301));
        assert_eq!(worker.step(now()).await.unwrap(), Outcome::Sent);
        assert_eq!(
            row_state(&conn, id).await,
            ("sent".into(), Some(9301), 1, None)
        );
        assert_eq!(local.writes(), 1);
        assert_eq!(row_state(&conn, off_scope).await.0, "pending");
        // Current payload changes; stale card cannot decide. Edit only the
        // native-proven destination/message, retain already-applied result.
        conn.execute("UPDATE spam_review_requests SET risk_score=85,notification_status='retry_wait',notification_next_attempt_at=?1 WHERE id=?2",turso::params![canonical_timestamp(now()),id]).await.unwrap();
        assert_eq!(
            worker
                .callback(&callback(id, 901, DEST, 9301, BOT_ID, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Stale
        );
        local.queue(Reply::NotModified);
        assert_eq!(worker.step(now()).await.unwrap(), Outcome::Sent);
        assert_eq!(
            row_state(&conn, id).await,
            ("sent".into(), Some(9301), 2, None)
        );
        assert_eq!(
            worker
                .callback(&callback(id, 901, CHAT, 9301, BOT_ID, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Stale
        );
        assert_eq!(
            worker
                .callback(&callback(id, 901, DEST, 9999, BOT_ID, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Stale
        );
        assert_eq!(
            worker
                .callback(&callback(id, 901, DEST, 9301, BOT_ID + 1, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Denied
        );
        assert_eq!(
            worker
                .callback(&callback(id, 100, DEST, 9301, BOT_ID, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Denied
        );
        assert_eq!(local.admin_lookups(), 1);
        assert_eq!(
            worker
                .callback(&callback(id, 42, DEST, 9301, BOT_ID, "normal"), now())
                .await
                .unwrap(),
            DecisionOutcome::Applied
        );
        assert_eq!(
            local.admin_lookups(),
            1,
            "configured reviewer must short-circuit live lookup"
        );
        assert_eq!(
            worker
                .callback(&callback(id, 42, DEST, 9301, BOT_ID, "spam"), now())
                .await
                .unwrap(),
            DecisionOutcome::Stale
        );
        let mut r=conn.query("SELECT count(*) FROM spam_label_events WHERE chat_id=? AND telegram_user_id=7101 AND label='not_spam' AND operator_telegram_user_id=42",(CHAT,)).await.unwrap();
        assert_eq!(r.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
        drop(r);
        // Safe definitive rate limit, then successful first send and live
        // admin role via the actual shared Telegram member lookup mock.
        let id2 = new_request(&conn, CHAT, 7102, now()).await;
        local.queue(Reply::RateLimit);
        assert_eq!(worker.step(now()).await.unwrap(), Outcome::Retry);
        assert_eq!(row_state(&conn, id2).await.0, "retry_wait");
        assert_eq!(worker.step(now()).await.unwrap(), Outcome::Blocked);
        let later = now() + Duration::seconds(121);
        local.queue(Reply::Ack(9302));
        assert_eq!(worker.step(later).await.unwrap(), Outcome::Sent);
        assert_eq!(
            worker
                .callback(&callback(id2, 99, DEST, 9302, BOT_ID, "spam"), later)
                .await
                .unwrap(),
            DecisionOutcome::Applied
        );
        assert_eq!(local.admin_lookups(), 2);
        // Crash before crossing durable I/O boundary is reclaimable.
        let prepared = new_request(&conn, CHAT, 7103, later).await;
        let (_, claim) = worker.repo.claim(later).await.unwrap();
        assert_eq!(claim.unwrap().review.id, prepared);
        let recovered = later + Duration::seconds(DELIVERY_LEASE_SECONDS + 1);
        local.queue(Reply::Ack(9303));
        assert_eq!(worker.step(recovered).await.unwrap(), Outcome::Sent);
        assert_eq!(row_state(&conn, prepared).await.2, 2);
        // Once the first-send boundary is crossed, expiry is ambiguous: no
        // second network request, no successful receipt, terminal unknown.
        let ambiguous = new_request(&conn, CHAT, 7104, recovered).await;
        let (_, claim) = worker.repo.claim(recovered).await.unwrap();
        let claim = claim.unwrap();
        assert_eq!(claim.review.id, ambiguous);
        assert!(worker.repo.confirm(&claim, recovered).await.unwrap());
        let before = local.writes();
        let expired = recovered + Duration::seconds(DELIVERY_LEASE_SECONDS + 1);
        drop(claim);
        drop(conn);
        drop(worker);
        let worker = MockReviewWorker::new(
            ReviewRepo::open(&path, &c, floors).await.unwrap(),
            local.address,
            BOT_ID,
        )
        .unwrap();
        let conn = worker.repo.connect().await.unwrap();
        assert_eq!(worker.step(expired).await.unwrap(), Outcome::Unknown);
        assert_eq!(local.writes(), before);
        assert_eq!(
            row_state(&conn, ambiguous).await,
            (
                "failed".into(),
                None,
                1,
                Some("telegram_delivery_unknown".into())
            )
        );
        // Reset only a synthetic row to exercise invalid addressable receipt
        // and malformed/wrong chat responses without creating new users.
        // Receipt cannot be adopted/reset by this runtime after Unknown: use
        // two new synthetic review subjects with no source profile dependency.
        for (u, response) in [
            (7201, Reply::Ack(0)),
            (7202, Reply::WrongChat),
            (7203, Reply::Unknown),
        ] {
            let request = new_request(&conn, CHAT, u, expired).await;
            local.queue(response);
            assert_eq!(worker.step(expired).await.unwrap(), Outcome::Unknown);
            assert_eq!(
                row_state(&conn, request).await,
                (
                    "failed".into(),
                    None,
                    1,
                    Some("telegram_delivery_unknown".into())
                )
            );
        }
        let stale = new_request(&conn, CHAT, 7204, expired).await;
        let (_, claim) = worker.repo.claim(expired).await.unwrap();
        let claim = claim.unwrap();
        assert_eq!(claim.review.id, stale);
        conn.execute(
            "UPDATE spam_review_requests SET review_threshold=90 WHERE id=?",
            (stale,),
        )
        .await
        .unwrap();
        let before = local.writes();
        assert!(!worker.repo.confirm(&claim, expired).await.unwrap());
        assert_eq!(local.writes(), before);
        assert_eq!(row_state(&conn, stale).await.0, "pending");
        // Explicit missing edit response is definitive; a known native card
        // may be replaced in the same bound destination, unlike an imported card.
        conn.execute("UPDATE spam_review_requests SET risk_score=90,notification_status='retry_wait',notification_next_attempt_at=?1 WHERE id=?2",turso::params![canonical_timestamp(expired),prepared]).await.unwrap();
        local.queue(Reply::MissingEdit);
        assert_eq!(worker.step(expired).await.unwrap(), Outcome::Retry);
        assert_eq!(row_state(&conn, prepared).await.1, None);
        local.queue(Reply::Ack(9401));
        assert_eq!(worker.step(expired).await.unwrap(), Outcome::Sent);
        assert_eq!(row_state(&conn, off_scope).await.0, "pending");
        assert!(local.wire.lock().unwrap().responses.is_empty());
        // Import artifact is never opened writable, and all Telegram API
        // traffic above is synthetic loopback with no actual moderation.
    }
}
