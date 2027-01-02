//! Explicit additive staged HTML page ledger, reusing the v1 command parent,
//! exact receipt transition calculation, and atomic terminal inbox fence.
//! No production schema migration or new worker. Each page is one address.
use super::*;
use crate::features::stats::receipt_validation::require_confirmed_address;
use sha2::{Digest, Sha256};
use teloxide::utils::command::BotCommands;

pub(crate) const BATCH_DDL: &str = include_str!("native_topword_page_batch.sql");
pub(crate) const PAGE_DDL: &str = include_str!("native_topword_pages.sql");

pub(crate) enum PageClaim {
    Send {
        ordinal: i64,
        attempt: i64,
        html: String,
    },
    Deferred,
    Terminal,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PageFinish {
    Continue,
    Complete,
    Stopped,
}
struct Page {
    ordinal: i64,
    html: String,
    state: String,
    attempts: i64,
    next: String,
    started: Option<String>,
    completed: Option<String>,
    address: Option<i64>,
    error: Option<String>,
}
fn vector_digest<'a>(pages: impl IntoIterator<Item = &'a str>) -> String {
    let mut hash = Sha256::new();
    for (ordinal, html) in pages.into_iter().enumerate() {
        hash.update((ordinal as u64).to_le_bytes());
        hash.update((html.len() as u64).to_le_bytes());
        hash.update(html.as_bytes());
    }
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}
fn stored_html_topreact(payload: &str, key: &Key) -> Result<()> {
    verify_payload(payload, key)?;
    let update: teloxide::types::Update = serde_json::from_str(payload)?;
    let teloxide::types::UpdateKind::Message(raw) = update.kind else {
        anyhow::bail!("invalid page batch origin kind")
    };
    let text = raw.text().context("missing page batch command text")?;
    // Startup need only check shape and digest. Actual dispatch revalidates
    // against verified bot aliases before claiming the page for transport.
    let username = text
        .split_whitespace()
        .next()
        .and_then(|v| v.split_once('@').map(|(_, u)| u))
        .unwrap_or("");
    ensure!(
        matches!(Command::parse(text,username),Ok(Command::TopReact(a)) if !a.ephemeral && a.render==anatase_commands::StatsRender::Html),
        "page batch origin route mismatch"
    );
    Ok(())
}
impl NativeTopWordStage {
    pub(super) async fn batch_exists(&self, c: &Connection, key: &Key) -> Result<bool> {
        let mut rows = c
            .query(
                "SELECT 1 FROM native_stats_reply_batches WHERE bot_id=? AND update_id=?",
                (key.bot, key.update),
            )
            .await?;
        let exists = rows.next().await?.is_some();
        ensure!(rows.next().await?.is_none(), "duplicate stats page batch");
        Ok(exists)
    }
    async fn load_batch(&self, c: &Connection, key: &Key) -> Result<Vec<Page>> {
        let (parent, attempts, _) = self.check_key(c, key).await?;
        let mut r=c.query("SELECT b.page_count,b.vector_sha256,p.telegram_message_id,u.payload,p.error_kind FROM native_stats_reply_batches b JOIN native_topword_reply_intents p USING(bot_id,update_id) JOIN telegram_update_inbox u USING(bot_id,update_id) WHERE b.bot_id=? AND b.update_id=?",(key.bot,key.update)).await?;
        let row = r.next().await?.context("missing stats page batch")?;
        let count = row.get::<i64>(0)?;
        let digest = row.get::<String>(1)?;
        let address = row.get::<Option<i64>>(2)?;
        stored_html_topreact(&row.get::<String>(3)?, key)?;
        let parent_error = row.get::<Option<String>>(4)?;
        ensure!(
            r.next().await?.is_none(),
            "duplicate stats page batch parent"
        );
        drop(r);
        ensure!(
            (1..=super::super::service::STATS_TOP_LIMIT).contains(&count),
            "invalid stats page count"
        );
        let mut rows=c.query("SELECT ordinal,html,payload_sha256,state,attempts,next_attempt_at,started_at,completed_at,telegram_message_id,error_kind FROM native_stats_reply_pages WHERE bot_id=? AND update_id=? ORDER BY ordinal",(key.bot,key.update)).await?;
        let mut pages = Vec::new();
        let mut nonconfirmed = false;
        let mut seen = std::collections::BTreeSet::new();
        while let Some(row) = rows.next().await? {
            let page = Page {
                ordinal: row.get(0)?,
                html: row.get(1)?,
                state: row.get(3)?,
                attempts: row.get(4)?,
                next: row.get(5)?,
                started: row.get(6)?,
                completed: row.get(7)?,
                address: row.get(8)?,
                error: row.get(9)?,
            };
            ensure!(
                page.ordinal == i64::try_from(pages.len())?
                    && page.ordinal < count
                    && !page.html.is_empty()
                    && text_digest(&page.html) == row.get::<String>(2)?,
                "stats page identity/content mismatch"
            );
            ensure!(
                (0..=i64::from(MAX_INBOX_ATTEMPTS)).contains(&page.attempts)
                    && parse_canonical_timestamp(&page.next).is_some()
                    && page
                        .started
                        .as_deref()
                        .is_none_or(|v| parse_canonical_timestamp(v).is_some())
                    && page
                        .completed
                        .as_deref()
                        .is_none_or(|v| parse_canonical_timestamp(v).is_some()),
                "invalid stats page time/attempt state"
            );
            match page.state.as_str() {
                "prepared" => ensure!(
                    page.address.is_none()
                        && page.completed.is_none()
                        && page.started.is_none()
                        && page.attempts < i64::from(MAX_INBOX_ATTEMPTS)
                        && if page.attempts == 0 {
                            page.error.is_none()
                        } else {
                            page.error.as_deref() == Some("telegram_retry_after")
                        },
                    "invalid prepared page"
                ),
                "sending" => ensure!(
                    page.address.is_none()
                        && page.completed.is_none()
                        && page.started.is_some()
                        && page.attempts > 0
                        && page.error.is_none(),
                    "invalid sending page"
                ),
                "confirmed" => ensure!(
                    page.address.is_some_and(|id| id > 0 && seen.insert(id))
                        && page.completed.is_some()
                        && page.started.is_some()
                        && page.attempts > 0
                        && page.error.is_none(),
                    "invalid confirmed page"
                ),
                "unknown" | "rejected" | "accepted_unaddressable" => ensure!(
                    page.address.is_none()
                        && page.completed.is_some()
                        && page.started.is_some()
                        && page.attempts > 0
                        && page.error.is_some(),
                    "invalid terminal failed page"
                ),
                _ => anyhow::bail!("unknown stats page state"),
            }
            if nonconfirmed {
                ensure!(
                    page.state == "prepared" && page.attempts == 0,
                    "later page started before previous confirmation"
                );
            }
            if page.state != "confirmed" {
                nonconfirmed = true;
            }
            pages.push(page);
        }
        ensure!(
            i64::try_from(pages.len())? == count
                && vector_digest(pages.iter().map(|p| p.html.as_str())) == digest,
            "stats page vector mismatch"
        );
        // Each durable confirmed address refers to an actual public bot
        // archive row in the same scope. Never certify a detached receipt
        // after corrupt restore or hard deletion.
        for page in &pages {
            if let Some(id) = page.address {
                require_confirmed_address(c, self.bot, key.chat, id).await?;
            }
        }
        let next = pages.iter().find(|p| p.state != "confirmed");
        match (parent.as_str(), next) {
            ("prepared", Some(p)) => ensure!(
                attempts == 0
                    && address.is_none()
                    && parent_error.is_none()
                    && matches!(p.state.as_str(), "prepared" | "sending"),
                "invalid pending stats page parent"
            ),
            ("confirmed", None) => ensure!(
                attempts == 1 && address == pages.last().unwrap().address && parent_error.is_none(),
                "invalid completed stats page parent"
            ),
            ("unknown" | "rejected" | "accepted_unaddressable", Some(p)) => ensure!(
                attempts == 1 && address.is_none() && parent == p.state && parent_error == p.error,
                "invalid failed stats page parent"
            ),
            _ => anyhow::bail!("inconsistent stats page parent/child state"),
        }
        Ok(pages)
    }
    pub(super) async fn validate_page_batches(&self, c: &Connection) -> Result<()> {
        for table in ["native_stats_reply_batches", "native_stats_reply_pages"] {
            let mut rows = c
                .query(&format!("PRAGMA foreign_key_check({table})"), ())
                .await?;
            ensure!(rows.next().await?.is_none(), "orphan stats page record");
        }
        let mut rows=c.query("SELECT p.bot_id,p.update_id,p.chat_id,p.message_id,p.requester_user_id,p.request_sha256 FROM native_stats_reply_batches b JOIN native_topword_reply_intents p USING(bot_id,update_id)",()).await?;
        let mut keys = Vec::new();
        while let Some(r) = rows.next().await? {
            keys.push(Key {
                bot: r.get(0)?,
                update: r.get(1)?,
                chat: r.get(2)?,
                message: i32::try_from(r.get::<i64>(3)?)?,
                actor: r.get(4)?,
                digest: r.get(5)?,
                personal: self.supports_personal_reports(),
                ping: false,
                #[cfg(all(test, feature = "search-turso", feature = "voice", feature = "ask"))]
                owner: None,
            });
        }
        drop(rows);
        for key in keys {
            self.load_batch(c, &key).await?;
        }
        Ok(())
    }
    pub(crate) async fn has_frozen_pages(&self, key: &Key) -> Result<bool> {
        ensure!(
            self.supports_stats_pages(),
            "page receipt layout not selected"
        );
        let c = self.connect().await?;
        c.execute("BEGIN", ()).await?;
        self.validate_projection(&c).await?;
        self.require_stats_ownership(&c, key).await?;
        pending_inbox(&c, key).await?;
        self.check_key(&c, key).await?;
        let exists = self.batch_exists(&c, key).await?;
        if exists {
            self.load_batch(&c, key).await?;
        }
        c.execute("COMMIT", ()).await?;
        Ok(exists)
    }
    pub(crate) async fn freeze_pages(&self, key: &Key, pages: Vec<String>) -> Result<()> {
        ensure!(
            self.supports_stats_pages()
                && !pages.is_empty()
                && i64::try_from(pages.len())? <= super::super::service::STATS_TOP_LIMIT
                && pages.iter().all(|p| !p.is_empty()),
            "unqualified rendered stats page vector"
        );
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        let (parent, attempts, _) = self.check_key(&tx, key).await?;
        ensure!(
            parent == "prepared" && attempts == 0 && !self.batch_exists(&tx, key).await?,
            "stats page vector already frozen or attempted"
        );
        let count = i64::try_from(pages.len())?;
        let digest = vector_digest(pages.iter().map(String::as_str));
        tx.execute("INSERT INTO native_stats_reply_batches(bot_id,update_id,page_count,vector_sha256) VALUES(?,?,?,?)",(key.bot,key.update,count,digest)).await?;
        let now = canonical_timestamp((self.clock)());
        for (i, p) in pages.iter().enumerate() {
            tx.execute("INSERT INTO native_stats_reply_pages(bot_id,update_id,ordinal,html,payload_sha256,state,attempts,next_attempt_at) VALUES(?1,?2,?3,?4,?5,'prepared',0,?6)",turso::params![key.bot,key.update,i64::try_from(i)?,p.clone(),text_digest(p),now.clone()]).await?;
        }
        self.load_batch(&tx, key).await?;
        tx.commit().await?;
        Ok(())
    }
    pub(crate) async fn next_page(&self, key: &Key) -> Result<PageClaim> {
        ensure!(
            self.supports_stats_pages(),
            "page receipt layout not selected"
        );
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        let pages = self.load_batch(&tx, key).await?;
        let page = pages
            .iter()
            .find(|p| p.state != "confirmed")
            .context("stats page batch already complete")?;
        let now = canonical_timestamp((self.clock)());
        let result = if page.state == "sending" {
            // Durable sending on recovery is uncertainty; never claim it a
            // second time or continue later pages.
            self.finish_page_in_tx(&tx, key, &pages, page, Receipt::Unknown, (self.clock)())
                .await?;
            PageClaim::Terminal
        } else {
            ensure!(page.state == "prepared", "stats page batch already failed");
            if page.next > now {
                PageClaim::Deferred
            } else {
                let attempt = page
                    .attempts
                    .checked_add(1)
                    .context("stats page attempt overflow")?;
                ensure!(tx.execute("UPDATE native_stats_reply_pages SET state='sending',attempts=?4,started_at=?5,error_kind=NULL WHERE bot_id=?1 AND update_id=?2 AND ordinal=?3 AND state='prepared' AND attempts=?6",turso::params![key.bot,key.update,page.ordinal,attempt,now,page.attempts]).await?==1,"stats page claim lost fence");
                PageClaim::Send {
                    ordinal: page.ordinal,
                    attempt,
                    html: page.html.clone(),
                }
            }
        };
        tx.commit().await?;
        Ok(result)
    }
    /// Complete only for fully confirmed last page; Stopped for failure or
    /// known retry. No later page is sent after an uncertain receipt.
    pub(crate) async fn finish_page(
        &self,
        key: &Key,
        ordinal: i64,
        attempt: i64,
        receipt: Receipt,
    ) -> Result<PageFinish> {
        ensure!(
            self.supports_stats_pages(),
            "page receipt layout not selected"
        );
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.validate_projection(&tx).await?;
        self.require_stats_ownership(&tx, key).await?;
        pending_inbox(&tx, key).await?;
        let pages = self.load_batch(&tx, key).await?;
        let page = pages
            .iter()
            .find(|p| p.state != "confirmed")
            .context("stats page batch already complete")?;
        ensure!(
            page.ordinal == ordinal && page.attempts == attempt && page.state == "sending",
            "stats page receipt lost ordinal/generation fence"
        );
        let done = self
            .finish_page_in_tx(&tx, key, &pages, page, receipt, (self.clock)())
            .await?;
        tx.commit().await?;
        Ok(done)
    }
    async fn finish_page_in_tx(
        &self,
        tx: &Connection,
        key: &Key,
        pages: &[Page],
        page: &Page,
        mut receipt: Receipt,
        time: DateTime<Utc>,
    ) -> Result<PageFinish> {
        let now = canonical_timestamp(time);
        if matches!(receipt,Receipt::Confirmed(id) if pages.iter().any(|p|p.address==Some(i64::from(id))))
        {
            receipt = Receipt::Unknown;
        }
        match receipt_transition(receipt, page.attempts, time)? {
            ReceiptTransition::Retry(next) => {
                ensure!(tx.execute("UPDATE native_stats_reply_pages SET state='prepared',next_attempt_at=?5,started_at=NULL,error_kind='telegram_retry_after' WHERE bot_id=?1 AND update_id=?2 AND ordinal=?3 AND state='sending' AND attempts=?4",turso::params![key.bot,key.update,page.ordinal,page.attempts,next]).await?==1,"stats page retry lost fence");
                Ok(PageFinish::Stopped)
            }
            ReceiptTransition::Terminal { state, id, error } => {
                ensure!(tx.execute("UPDATE native_stats_reply_pages SET state=?5,telegram_message_id=?6,error_kind=?7,completed_at=?8 WHERE bot_id=?1 AND update_id=?2 AND ordinal=?3 AND state='sending' AND attempts=?4",turso::params![key.bot,key.update,page.ordinal,page.attempts,state,id,error,now.as_str()]).await?==1,"stats page terminal receipt lost fence");
                let done = state == "confirmed" && page.ordinal + 1 == i64::try_from(pages.len())?;
                if state != "confirmed" || done {
                    // Parent is reserved/aggregate only; the child ordinal
                    // carries actual attempt generations. Use original
                    // parent+inbox terminal transaction (one aggregate CAS).
                    ensure!(tx.execute("UPDATE native_topword_reply_intents SET state='sending',attempts=1,started_at=?3 WHERE bot_id=?1 AND update_id=?2 AND state='prepared' AND attempts=0",turso::params![key.bot,key.update,now.as_str()]).await?==1,"stats page aggregate lost parent fence");
                    terminal(tx, key, 1, state, id, error, &now).await?;
                }
                Ok(if done {
                    PageFinish::Complete
                } else if state == "confirmed" {
                    PageFinish::Continue
                } else {
                    PageFinish::Stopped
                })
            }
        }
    }
}
