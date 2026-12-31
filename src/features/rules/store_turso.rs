//! Embedded Turso implementation of [`RuleStore`].
//!
//! Same SQLite-dialect schema (`embedded.sql`) and the same transactional
//! contract as the PostgreSQL/SQLite stores: optimistic read-set checks,
//! event dedup, timer generation fencing, awards ledger, timer plans and
//! outbox rows commit atomically, and a send claim pre-marks the row
//! `unknown` so a crash can never cause a blind resend.
//!
//! The worker is single-connection per operation over an
//! [`std::sync::Arc<turso::Database>`]; Turso itself serializes writers.

use super::plan::{CommitOutcome, PlanRejection, RuleAction, VersionedValue};
use super::store::{
    AuditEntry, CommitRequest, DeliveryInfo, DueTimer, OutboxRow, RevisionInfo, RuleStore,
    StoreError, StoredRevision,
};
use serde_json::Value;
use turso::params;
use turso::transaction::TransactionBehavior;

fn err(e: impl std::fmt::Display) -> StoreError {
    // Mirrors store.rs `sys_err`: database/serde failures are system errors.
    StoreError::System(e.to_string())
}

#[derive(Clone)]
pub struct TursoRuleStore {
    db: std::sync::Arc<turso::Database>,
    layout: super::embedded_schema::Layout,
}

impl TursoRuleStore {
    /// Opens (creating if needed) the embedded database at `path`
    /// (`":memory:"` for a private in-memory database) and applies the
    /// rules schema.
    pub async fn open(path: &str) -> Result<Self, StoreError> {
        let db = turso::Builder::new_local(path).build().await.map_err(err)?;
        let layout = Self::initialize(&db).await?;
        Ok(Self {
            db: std::sync::Arc::new(db),
            layout,
        })
    }

    pub async fn in_memory() -> Result<Self, StoreError> {
        Self::open(":memory:").await
    }

    async fn initialize(
        db: &turso::Database,
    ) -> Result<super::embedded_schema::Layout, StoreError> {
        use super::embedded_schema::{Layout, TABLE_CLOCKS};
        let mut conn = Self::connection(db).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(err)?;
        let (mut tables, mut clocks) = (0, 0);
        for (table, expected) in TABLE_CLOCKS {
            let mut rows = tx.query(*table, ()).await.map_err(err)?;
            let mut exists = false;
            while let Some(row) = rows.next().await.map_err(err)? {
                exists = true;
                let name = row.get::<String>(1).map_err(err)?;
                if expected.contains(&name.as_str()) {
                    let ty = row.get::<String>(2).map_err(err)?;
                    let required = row.get::<i64>(3).map_err(err)?;
                    if !ty.eq_ignore_ascii_case("TEXT") || required != 1 {
                        return Err(StoreError::System(
                            "invalid rules clock column shape".into(),
                        ));
                    }
                    clocks += 1;
                }
            }
            if exists {
                tables += 1;
            }
        }
        let layout = Layout::classify(tables, clocks)?;
        for s in include_str!("embedded.sql")
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            tx.execute(s, ()).await.map_err(err)?;
        }
        tx.commit().await.map_err(err)?;
        Ok(layout.after_migrate())
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        if Self::initialize(&self.db).await? != self.layout {
            return Err(StoreError::System(
                "rules clock layout changed; reopen store".into(),
            ));
        }
        Ok(())
    }

    async fn connection(db: &turso::Database) -> Result<turso::Connection, StoreError> {
        let conn = db.connect().map_err(err)?;
        // Turso defaults to foreign_keys=OFF per new connection. The reward
        // ledger self-reference must be enforced on every operation.
        conn.execute("PRAGMA foreign_keys=ON", ())
            .await
            .map_err(err)?;
        {
            let mut rows = conn.query("PRAGMA foreign_keys", ()).await.map_err(err)?;
            let mode = rows
                .next()
                .await
                .map_err(err)?
                .ok_or_else(|| StoreError::System("missing foreign key mode".into()))?;
            if mode.get::<i64>(0).map_err(err)? != 1 || rows.next().await.map_err(err)?.is_some() {
                return Err(StoreError::System("rules foreign keys not enabled".into()));
            }
        }
        Ok(conn)
    }

    async fn conn(&self) -> Result<turso::Connection, StoreError> {
        Self::connection(&self.db).await
    }

    // These are the existing scoped read queries, not a new RuleStore,
    // a source/owner verifier, or an authorization boundary. The caller
    // must supply its already admitted rule schema and authorized scope;
    // a borrowed transaction dereferences to the same Connection. None
    // of the kernels opens, initializes, commits or rolls back a database.
    pub(crate) async fn revision_on(
        conn: &turso::Connection,
        bot: i64,
        chat: i64,
        revision: i64,
    ) -> Result<(String, Value), StoreError> {
        let row = Self::one_row(
            conn,
            "select content_hash,cast(snapshot_json as text) from rule_revisions \
             where bot_id=? and chat_id=? and revision_id=?",
            params![bot, chat, revision],
        )
        .await?
        .ok_or_else(|| StoreError::System("revision not found".into()))?;
        let json = g_str(&row, 1)?;
        Ok((g_str(&row, 0)?, serde_json::from_str(&json).map_err(err)?))
    }

    pub(crate) async fn read_state_on(
        conn: &turso::Connection,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        key: &str,
    ) -> Result<VersionedValue, StoreError> {
        let row = Self::one_row(
            conn,
            "select value_json, version from rule_scope_state \
             where bot_id = ? and chat_id = ? and rule_id = ? and state_key = ?",
            params![bot_id, chat_id, rule_id, key],
        )
        .await?;
        Ok(match row {
            Some(row) => {
                let version = g_i64(&row, 1)?;
                let value = match g_opt_str(&row, 0)? {
                    Some(v) => Some(serde_json::from_str(&v).map_err(err)?),
                    None => None,
                };
                VersionedValue {
                    key: key.to_owned(),
                    value,
                    version,
                }
            }
            None => VersionedValue {
                key: key.to_owned(),
                value: None,
                version: 0,
            },
        })
    }

    pub(crate) async fn reward_balance_on(
        conn: &turso::Connection,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
    ) -> Result<i64, StoreError> {
        let row = Self::one_row(
            conn,
            "select coalesce(sum(delta), 0) from rule_rewards \
             where bot_id = ? and chat_id = ? and user_id = ?",
            params![bot_id, chat_id, user_id],
        )
        .await?
        .ok_or_else(|| StoreError::System("reward balance missing".into()))?;
        g_i64(&row, 0)
    }

    pub(crate) async fn flood_count_24h_on(
        conn: &turso::Connection,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        now: i64,
    ) -> Result<i64, StoreError> {
        let lower = now.saturating_sub(86_400);
        let row = Self::one_row(
            conn,
            "select count(*) from rule_flood_events \
             where bot_id = ? and chat_id = ? and user_id = ? and occurred_at > ? and occurred_at <= ?",
            params![bot_id, chat_id, user_id, lower, now],
        )
        .await?
        .ok_or_else(|| StoreError::System("flood count missing".into()))?;
        g_i64(&row, 0)
    }

    pub(crate) async fn load_active_revision_on(
        conn: &turso::Connection,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Option<StoredRevision>, StoreError> {
        let row = Self::one_row(
            conn,
            "select revision_id, content_hash, snapshot_json, is_pinned, is_active \
             from rule_revisions where bot_id = ? and chat_id = ? and is_active = 1 \
             order by revision_id desc limit 1",
            params![bot_id, chat_id],
        )
        .await?;
        match row {
            Some(row) => {
                let snap = g_str(&row, 2)?;
                Ok(Some(StoredRevision {
                    revision_id: g_i64(&row, 0)?,
                    content_hash: g_str(&row, 1)?,
                    snapshot_json: serde_json::from_str(&snap).map_err(err)?,
                    is_pinned: g_i64(&row, 3)? != 0,
                    is_active: g_i64(&row, 4)? != 0,
                }))
            }
            None => Ok(None),
        }
    }

    /// The existing pin query on an already admitted rules connection.
    /// A caller must supply its independently authorized bot/chat/event scope
    /// and qualified schema. This is not a new owner or receipt admission API;
    /// no connection is opened and no caller transaction is begun or closed.
    /// Restrict write-kernel visibility to the rules module.
    pub(super) async fn pin_event_on(
        conn: &turso::Connection,
        bot: i64,
        chat: i64,
        event: &str,
        revision: i64,
    ) -> Result<(i64, bool), StoreError> {
        let row = Self::one_row(
            conn,
            "insert into rule_event_progress(bot_id,chat_id,event_id,revision_id,status) \
             values(?,?,?,?,'running') \
             on conflict(bot_id,chat_id,event_id) do update set event_id=excluded.event_id \
             returning revision_id,status",
            params![bot, chat, event, revision],
        )
        .await?
        .ok_or_else(|| StoreError::System("pin_event returned no row".into()))?;
        Ok((g_i64(&row, 0)?, g_str(&row, 1)? == "completed"))
    }

    async fn all_rows(
        conn: &turso::Connection,
        sql: &str,
        params: impl turso::IntoParams,
    ) -> Result<Vec<turso::Row>, StoreError> {
        let mut rows = conn.query(sql, params).await.map_err(err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(err)? {
            out.push(row);
        }
        Ok(out)
    }

    async fn one_row(
        conn: &turso::Connection,
        sql: &str,
        params: impl turso::IntoParams,
    ) -> Result<Option<turso::Row>, StoreError> {
        let mut rows = conn.query(sql, params).await.map_err(err)?;
        rows.next().await.map_err(err)
    }
}

fn g_i64(row: &turso::Row, idx: usize) -> Result<i64, StoreError> {
    row.get::<i64>(idx).map_err(err)
}
fn g_str(row: &turso::Row, idx: usize) -> Result<String, StoreError> {
    row.get::<String>(idx).map_err(err)
}
fn g_opt_str(row: &turso::Row, idx: usize) -> Result<Option<String>, StoreError> {
    row.get::<Option<String>>(idx).map_err(err)
}
fn g_opt_i64(row: &turso::Row, idx: usize) -> Result<Option<i64>, StoreError> {
    row.get::<Option<i64>>(idx).map_err(err)
}

#[async_trait::async_trait]
impl RuleStore for TursoRuleStore {
    async fn revision_info(
        &self,
        bot: i64,
        chat: i64,
        limit: i64,
    ) -> Result<Vec<RevisionInfo>, StoreError> {
        let conn = self.conn().await?;
        let rows = Self::all_rows(
            &conn,
            "select revision_id,content_hash,is_active,is_pinned from rule_revisions \
             where bot_id=? and chat_id=? order by revision_id desc limit ?",
            params![bot, chat, limit.clamp(1, 1024)],
        )
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            out.push(RevisionInfo {
                revision_id: g_i64(row, 0)?,
                content_hash: g_str(row, 1)?,
                is_active: g_i64(row, 2)? != 0,
                is_pinned: g_i64(row, 3)? != 0,
            });
        }
        Ok(out)
    }

    async fn diagnostics(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
    ) -> Result<(Vec<AuditEntry>, Vec<DeliveryInfo>), StoreError> {
        let conn = self.conn().await?;
        let mut audit = Vec::new();
        for row in Self::all_rows(
            &conn,
            "select event_id, rule_id, revision_id, outcome, reason, trace_json, fuel_used, \
             duration_us from rule_audit_log where bot_id = ? and chat_id = ? and event_id = ? \
             order by id limit 1024",
            params![bot, chat, event],
        )
        .await?
        {
            audit.push(parse_audit(&row)?);
        }
        let mut delivery = Vec::new();
        for row in Self::all_rows(
            &conn,
            "select rule_id,revision_id,action_index,effect_kind,status,attempts,last_error_kind \
             from rule_outbox where bot_id=? and chat_id=? and event_id=? order by id limit 1024",
            params![bot, chat, event],
        )
        .await?
        {
            delivery.push(DeliveryInfo {
                rule_id: g_str(&row, 0)?,
                revision_id: g_i64(&row, 1)?,
                action_index: g_i64(&row, 2)? as i32,
                effect_kind: g_str(&row, 3)?,
                status: g_str(&row, 4)?,
                attempts: g_i64(&row, 5)? as i32,
                last_error_kind: g_opt_str(&row, 6)?,
            });
        }
        Ok((audit, delivery))
    }

    async fn pin_event(
        &self,
        bot: i64,
        chat: i64,
        event: &str,
        revision: i64,
    ) -> Result<(i64, bool), StoreError> {
        let conn = self.conn().await?;
        Self::pin_event_on(&conn, bot, chat, event, revision).await
    }

    async fn revision(
        &self,
        bot: i64,
        chat: i64,
        revision: i64,
    ) -> Result<(String, Value), StoreError> {
        let conn = self.conn().await?;
        Self::revision_on(&conn, bot, chat, revision).await
    }

    async fn claim_send(&self, row: &OutboxRow, now: i64) -> Result<bool, StoreError> {
        // Pre-mark unknown: a crash/cancellation after this CAS can never cause a blind resend.
        let conn = self.conn().await?;
        let changed = conn
            .execute(
                "update rule_outbox set status='unknown',attempts=attempts+1,\
                 last_error_kind='attempt_started' \
                 where id=? and attempts=? and next_attempt_at<=? \
                 and bot_id=? and chat_id=? and status in ('pending','retry_wait')",
                params![row.id, row.attempts as i64, now, row.bot_id, row.chat_id],
            )
            .await
            .map_err(err)?;
        Ok(changed == 1)
    }

    async fn read_state(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        key: &str,
    ) -> Result<VersionedValue, StoreError> {
        let conn = self.conn().await?;
        Self::read_state_on(&conn, bot_id, chat_id, rule_id, key).await
    }

    async fn commit_plan(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError> {
        let bot_id = req.policy.bot_id;
        let chat_id = req.policy.chat_id;

        if let Err(rejection) = req.validate() {
            return Ok(CommitOutcome::Rejected(rejection));
        }

        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(err)?;

        tx.execute(
            "insert or ignore into rule_event_progress \
             (bot_id, chat_id, event_id, revision_id, status) values (?, ?, ?, ?, 'running')",
            params![bot_id, chat_id, req.event_id, req.revision_id],
        )
        .await
        .map_err(err)?;

        let already = Self::one_row(
            &tx,
            "select 1 from rule_event_dedup \
             where bot_id = ? and chat_id = ? and event_id = ? and rule_id = ?",
            params![bot_id, chat_id, req.event_id, req.rule_id],
        )
        .await?;
        if already.is_some() {
            tx.rollback().await.map_err(err)?;
            return Ok(CommitOutcome::Duplicate);
        }

        let stopped_by = Self::one_row(
            &tx,
            "select stopped_by_rule_id from rule_event_progress \
             where bot_id = ? and chat_id = ? and event_id = ?",
            params![bot_id, chat_id, req.event_id],
        )
        .await?;
        if let Some(Some(rule)) = stopped_by.as_ref().map(|r| g_opt_str(r, 0)).transpose()? {
            tx.rollback().await.map_err(err)?;
            return Ok(CommitOutcome::SkippedAfterStop { stopped_by: rule });
        }

        let progress = Self::one_row(
            &tx,
            "select revision_id,status from rule_event_progress \
             where bot_id=? and chat_id=? and event_id=?",
            params![bot_id, chat_id, req.event_id],
        )
        .await?
        .ok_or_else(|| StoreError::System("event progress missing".into()))?;
        if g_i64(&progress, 0)? != req.revision_id || g_str(&progress, 1)? == "completed" {
            tx.rollback().await.map_err(err)?;
            return Ok(CommitOutcome::Duplicate);
        }
        if req.plan.iter().any(|a| {
            matches!(
                a,
                RuleAction::Schedule { .. }
                    | RuleAction::Cancel { .. }
                    | RuleAction::Mute { .. }
                    | RuleAction::Delete { .. }
            )
        }) {
            let active = Self::one_row(
                &tx,
                "select revision_id from rule_revisions where bot_id=? and chat_id=? and is_active",
                params![bot_id, chat_id],
            )
            .await?;
            if active.is_some_and(|r| g_i64(&r, 0).unwrap_or(-1) != req.revision_id) {
                tx.rollback().await.map_err(err)?;
                return Ok(CommitOutcome::Rejected(PlanRejection::InvalidAction(
                    "stale sanction".into(),
                )));
            }
        }
        if let (Some(key), Some(generation)) = (req.timer_job_key, req.timer_generation) {
            let fired = tx
                .execute(
                    "update rule_timers set status='fired' \
                     where bot_id=? and chat_id=? and rule_id=? and job_key=? and generation=? \
                     and rule_revision=? and status='pending' and due_at<=?",
                    params![
                        bot_id,
                        chat_id,
                        req.rule_id,
                        key,
                        generation,
                        req.revision_id,
                        req.now
                    ],
                )
                .await
                .map_err(err)?;
            if fired != 1 {
                tx.rollback().await.map_err(err)?;
                return Ok(CommitOutcome::Duplicate);
            }
        }
        for (key, expected_ver) in req.read_set {
            let current = Self::one_row(
                &tx,
                "select version from rule_scope_state \
                 where bot_id = ? and chat_id = ? and rule_id = ? and state_key = ?",
                params![bot_id, chat_id, req.rule_id, key.as_str()],
            )
            .await?;
            let current_ver = current
                .as_ref()
                .map(|r| g_i64(r, 0))
                .transpose()?
                .unwrap_or(0);
            if current_ver != *expected_ver {
                tx.rollback().await.map_err(err)?;
                return Err(StoreError::Conflict);
            }
        }

        let mut outbox_ids = Vec::new();
        for (idx, action) in req.plan.iter().enumerate() {
            match action {
                RuleAction::ClaimFirst {
                    user_id,
                    message_id,
                } => {
                    let claimed = tx
                        .execute(
                            "insert into rule_first_text_claims(bot_id,chat_id,user_id,message_id,claimed_at) \
                             values(?,?,?,?,?) on conflict do nothing",
                            params![bot_id, chat_id, user_id.as_str(), message_id, req.now],
                        )
                        .await
                        .map_err(err)?;
                    if claimed == 0 {
                        tx.rollback().await.map_err(err)?;
                        return Ok(CommitOutcome::Duplicate);
                    }
                }
                RuleAction::StatePut { key, value } => {
                    let v = serde_json::to_string(value).map_err(err)?;
                    tx.execute(
                        self.layout.queries().state_put,
                        params![bot_id, chat_id, req.rule_id, key.as_str(), v],
                    )
                    .await
                    .map_err(err)?;
                }
                RuleAction::Points {
                    user_id,
                    delta,
                    business_key,
                    reason,
                } => {
                    tx.execute(
                        "insert or ignore into rule_rewards \
                         (bot_id, chat_id, rule_id, user_id, delta, business_key, reason) \
                         values (?, ?, ?, ?, ?, ?, ?)",
                        params![
                            bot_id,
                            chat_id,
                            req.rule_id,
                            user_id.as_str(),
                            *delta,
                            business_key.as_str(),
                            reason.as_str()
                        ],
                    )
                    .await
                    .map_err(err)?;
                }
                RuleAction::PointsCompensate {
                    original_business_key,
                    reason,
                } => {
                    let orig = Self::one_row(
                        &tx,
                        "select id, user_id, delta, rule_id from rule_rewards \
                         where bot_id = ? and chat_id = ? and business_key = ?",
                        params![bot_id, chat_id, original_business_key.as_str()],
                    )
                    .await?;
                    if let Some(orig) = orig {
                        let (orig_id, user_id, delta, rule_id) = (
                            g_i64(&orig, 0)?,
                            g_str(&orig, 1)?,
                            g_i64(&orig, 2)?,
                            g_str(&orig, 3)?,
                        );
                        let comp_key = format!("compensate:{original_business_key}");
                        tx.execute(
                            "insert or ignore into rule_rewards \
                             (bot_id, chat_id, rule_id, user_id, delta, business_key, reason, compensates_id) \
                             values (?, ?, ?, ?, ?, ?, ?, ?)",
                            params![
                                bot_id,
                                chat_id,
                                rule_id,
                                user_id.as_str(),
                                -delta,
                                comp_key,
                                reason.as_str(),
                                orig_id
                            ],
                        )
                        .await
                        .map_err(err)?;
                    }
                }
                RuleAction::Schedule {
                    job_key,
                    after_seconds,
                    payload,
                } => {
                    let due_at = req.now.saturating_add(*after_seconds);
                    let p = serde_json::to_string(payload).map_err(err)?;
                    tx.execute(
                        self.layout.queries().timer_schedule,
                        params![
                            bot_id,
                            chat_id,
                            req.rule_id,
                            job_key.as_str(),
                            req.revision_id,
                            due_at,
                            p
                        ],
                    )
                    .await
                    .map_err(err)?;
                }
                RuleAction::Cancel { job_key } => {
                    tx.execute(
                        self.layout.queries().timer_cancel,
                        params![bot_id, chat_id, req.rule_id, job_key.as_str()],
                    )
                    .await
                    .map_err(err)?;
                }
                external if external.is_external() => {
                    let idem =
                        serde_json::to_string(&(req.event_id, req.rule_id, idx)).map_err(err)?;
                    let p = serde_json::to_string(external).map_err(err)?;
                    let inserted = tx
                        .execute(
                            "insert or ignore into rule_outbox \
                             (bot_id, chat_id, rule_id, revision_id, event_id, action_index, idempotency_key, \
                              effect_kind, payload_json, timer_job_key, timer_generation, next_attempt_at) \
                             values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            params![
                                bot_id,
                                chat_id,
                                req.rule_id,
                                req.revision_id,
                                req.event_id,
                                idx as i64,
                                idem,
                                external.required_grant().as_str(),
                                p,
                                req.timer_job_key,
                                req.timer_generation,
                                req.now
                            ],
                        )
                        .await
                        .map_err(err)?;
                    if inserted > 0 {
                        let rowid_row =
                            Self::one_row(&tx, "select last_insert_rowid()", params![]).await?;
                        if let Some(r) = rowid_row {
                            outbox_ids.push(g_i64(&r, 0)?);
                        }
                    }
                }
                _ => {}
            }
        }

        tx.execute(
            "insert into rule_event_dedup (bot_id, chat_id, event_id, rule_id, revision_id, outcome) \
             values (?, ?, ?, ?, ?, 'committed')",
            params![bot_id, chat_id, req.event_id, req.rule_id, req.revision_id],
        )
        .await
        .map_err(err)?;

        if req.is_stop {
            tx.execute(
                self.layout.queries().stop_event,
                params![req.rule_id, bot_id, chat_id, req.event_id],
            )
            .await
            .map_err(err)?;
        }

        if !req.policy.authorized() {
            tx.rollback().await.map_err(err)?;
            return Ok(CommitOutcome::Rejected(
                PlanRejection::DisabledOrUnconfirmed,
            ));
        }
        tx.commit().await.map_err(err)?;
        Ok(CommitOutcome::Committed { outbox_ids })
    }

    async fn mark_event_completed(
        &self,
        bot_id: i64,
        chat_id: i64,
        event_id: &str,
        revision_id: i64,
    ) -> Result<(), StoreError> {
        let conn = self.conn().await?;
        conn.execute(
            self.layout.queries().complete_event,
            params![bot_id, chat_id, event_id, revision_id],
        )
        .await
        .map_err(err)?;
        Ok(())
    }

    async fn timer_is_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
        job_key: &str,
        generation: i64,
    ) -> Result<bool, StoreError> {
        let conn = self.conn().await?;
        let row = Self::one_row(
            &conn,
            "select 1 from rule_timers \
             where bot_id = ? and chat_id = ? and rule_id = ? and job_key = ? \
             and generation = ? and status in ('pending','fired')",
            params![bot_id, chat_id, rule_id, job_key, generation],
        )
        .await?;
        Ok(row.is_some())
    }

    async fn cancel_timers_for_rule(
        &self,
        bot_id: i64,
        chat_id: i64,
        rule_id: &str,
    ) -> Result<u64, StoreError> {
        let conn = self.conn().await?;
        conn.execute(
            self.layout.queries().cancel_rule_timers,
            params![bot_id, chat_id, rule_id],
        )
        .await
        .map_err(err)
    }

    async fn due_timers(
        &self,
        bot: i64,
        chat: i64,
        now: i64,
        limit: i64,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let conn = self.conn().await?;
        let rows = Self::all_rows(
            &conn,
            "select bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_json \
             from rule_timers where bot_id=? and chat_id=? and status = 'pending' and due_at <= ? \
             order by due_at, job_key limit ?",
            params![bot, chat, now, limit.clamp(1, 1024)],
        )
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let payload_s = g_str(row, 7)?;
            out.push(DueTimer {
                bot_id: g_i64(row, 0)?,
                chat_id: g_i64(row, 1)?,
                rule_id: g_str(row, 2)?,
                job_key: g_str(row, 3)?,
                generation: g_i64(row, 4)?,
                rule_revision: g_i64(row, 5)?,
                due_at: g_i64(row, 6)?,
                payload: serde_json::from_str(&payload_s).map_err(err)?,
            });
        }
        Ok(out)
    }

    async fn pending_outbox(&self, now: i64, limit: i64) -> Result<Vec<OutboxRow>, StoreError> {
        let conn = self.conn().await?;
        let rows = Self::all_rows(
            &conn,
            "select id, bot_id, chat_id, rule_id, revision_id, event_id, action_index, \
             idempotency_key, payload_json, timer_job_key, timer_generation, attempts, status \
             from rule_outbox where status in ('pending','retry_wait') and next_attempt_at <= ? \
             order by next_attempt_at, id limit ?",
            params![now, limit.clamp(1, 1024)],
        )
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let p = g_str(row, 8)?;
            // A corrupt/schema-evolved payload quarantines its own row
            // instead of aborting the whole drain (head-of-line poison).
            let action = match serde_json::from_str::<RuleAction>(&p) {
                Ok(action) => action,
                Err(_) => {
                    tracing::warn!("rule outbox payload undecodable; quarantined");
                    let id = g_i64(row, 0)?;
                    let _ = conn
                        .execute(
                            "update rule_outbox set status='unknown',last_error_kind='payload_decode' \
                             where id=? and status in ('pending','retry_wait')",
                            params![id],
                        )
                        .await;
                    continue;
                }
            };
            out.push(OutboxRow {
                id: g_i64(row, 0)?,
                bot_id: g_i64(row, 1)?,
                chat_id: g_i64(row, 2)?,
                rule_id: g_str(row, 3)?,
                revision_id: g_i64(row, 4)?,
                event_id: g_str(row, 5)?,
                action_index: g_i64(row, 6)? as i32,
                idempotency_key: g_str(row, 7)?,
                action,
                timer_job_key: g_opt_str(row, 9)?,
                timer_generation: g_opt_i64(row, 10)?,
                attempts: g_i64(row, 11)? as i32,
                status: g_str(row, 12)?,
            });
        }
        Ok(out)
    }

    async fn update_outbox_status(
        &self,
        id: i64,
        status: &str,
        next_attempt_at: i64,
        error_kind: Option<&str>,
        fence: i32,
    ) -> Result<(), StoreError> {
        let conn = self.conn().await?;
        let changed = conn
            .execute(
                "update rule_outbox set status=?,next_attempt_at=?,last_error_kind=? \
                 where id=? and attempts=? and status='unknown' and last_error_kind='attempt_started'",
                params![status, next_attempt_at, error_kind, id, fence as i64],
            )
            .await
            .map_err(err)?;
        if changed != 1 {
            return Err(StoreError::Conflict);
        }
        Ok(())
    }

    async fn reward_balance(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
    ) -> Result<i64, StoreError> {
        let conn = self.conn().await?;
        Self::reward_balance_on(&conn, bot_id, chat_id, user_id).await
    }

    async fn apply_reaction(
        &self,
        bot_id: i64,
        chat_id: i64,
        message_id: i64,
        user_id: &str,
        liked: bool,
        event_id: &str,
    ) -> Result<i64, StoreError> {
        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(err)?;
        let fresh = tx
            .execute(
                "insert into rule_reaction_events(bot_id,chat_id,event_id) values(?,?,?) \
                 on conflict do nothing",
                params![bot_id, chat_id, event_id],
            )
            .await
            .map_err(err)?;
        if fresh > 0 {
            if liked {
                tx.execute(
                    "insert or ignore into rule_message_likes (bot_id, chat_id, message_id, user_id) \
                     values (?, ?, ?, ?)",
                    params![bot_id, chat_id, message_id, user_id],
                )
                .await
                .map_err(err)?;
            } else {
                tx.execute(
                    "delete from rule_message_likes \
                     where bot_id = ? and chat_id = ? and message_id = ? and user_id = ?",
                    params![bot_id, chat_id, message_id, user_id],
                )
                .await
                .map_err(err)?;
            }
        }
        let row = Self::one_row(
            &tx,
            "select count(*) from rule_message_likes \
             where bot_id = ? and chat_id = ? and message_id = ?",
            params![bot_id, chat_id, message_id],
        )
        .await?
        .ok_or_else(|| StoreError::System("like count missing".into()))?;
        let count = g_i64(&row, 0)?;
        tx.commit().await.map_err(err)?;
        Ok(count)
    }

    async fn record_flood_message(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        message_id: i64,
        occurred_at: i64,
    ) -> Result<(), StoreError> {
        let conn = self.conn().await?;
        conn.execute(
            "insert or ignore into rule_flood_events (bot_id, chat_id, user_id, message_id, occurred_at) \
             values (?, ?, ?, ?, ?)",
            params![bot_id, chat_id, user_id, message_id, occurred_at],
        )
        .await
        .map_err(err)?;
        // Retention uses this scope only: another bot/chat has its own event clock.
        conn.execute(
            "delete from rule_flood_events where bot_id=? and chat_id=? and occurred_at <= ?",
            params![bot_id, chat_id, occurred_at.saturating_sub(172_800)],
        )
        .await
        .map_err(err)?;
        Ok(())
    }

    async fn flood_count_24h(
        &self,
        bot_id: i64,
        chat_id: i64,
        user_id: &str,
        now: i64,
    ) -> Result<i64, StoreError> {
        let conn = self.conn().await?;
        Self::flood_count_24h_on(&conn, bot_id, chat_id, user_id, now).await
    }

    async fn save_revision_if_current(
        &self,
        bot_id: i64,
        chat_id: i64,
        expected_active: Option<(i64, bool)>,
        revision_id: i64,
        content_hash: &str,
        snapshot_json: &Value,
        pin: bool,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(err)?;
        let current = Self::one_row(
            &tx,
            "select revision_id,is_pinned from rule_revisions where bot_id=? and chat_id=? and is_active=1 order by revision_id desc limit 1",
            params![bot_id, chat_id],
        ).await?.as_ref().map(|row| Ok::<_,StoreError>((g_i64(row,0)?,g_i64(row,1)?!=0))).transpose()?;
        if current != expected_active || current.is_some_and(|(id, _)| revision_id <= id) {
            tx.rollback().await.map_err(err)?;
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "update rule_timers set status='cancelled',generation=generation+1 \
             where bot_id=? and chat_id=? and status in ('pending','fired') and rule_revision<>?",
            params![bot_id, chat_id, revision_id],
        )
        .await
        .map_err(err)?;
        tx.execute(
            "update rule_scope_state set value_json=null,version=version+1 \
             where bot_id=? and chat_id=? and rule_id='game' and state_key like 'pending/%'",
            params![bot_id, chat_id],
        )
        .await
        .map_err(err)?;
        tx.execute(
            "update rule_revisions set is_active = 0 where bot_id = ? and chat_id = ?",
            params![bot_id, chat_id],
        )
        .await
        .map_err(err)?;
        let snap = serde_json::to_string(snapshot_json).map_err(err)?;
        tx.execute(
            "insert into rule_revisions \
             (bot_id, chat_id, revision_id, content_hash, snapshot_json, is_pinned, is_active) \
             values (?, ?, ?, ?, ?, ?, 1)",
            params![
                bot_id,
                chat_id,
                revision_id,
                content_hash,
                snap,
                if pin { 1i64 } else { 0i64 }
            ],
        )
        .await
        .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(())
    }

    async fn load_active_revision(
        &self,
        bot_id: i64,
        chat_id: i64,
    ) -> Result<Option<StoredRevision>, StoreError> {
        let conn = self.conn().await?;
        Self::load_active_revision_on(&conn, bot_id, chat_id).await
    }

    async fn append_audit(
        &self,
        bot_id: i64,
        chat_id: i64,
        entry: &AuditEntry,
    ) -> Result<(), StoreError> {
        let trace_s = serde_json::to_string(&entry.trace_json).map_err(err)?;
        let conn = self.conn().await?;
        conn.execute(
            "insert into rule_audit_log \
             (bot_id, chat_id, event_id, rule_id, revision_id, outcome, reason, trace_json, fuel_used, duration_us) \
             values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                bot_id,
                chat_id,
                entry.event_id.as_str(),
                entry.rule_id.as_str(),
                entry.revision_id,
                entry.outcome.as_str(),
                entry.reason.as_deref(),
                trace_s,
                entry.fuel_used,
                entry.duration_us
            ],
        )
        .await
        .map_err(err)?;
        Ok(())
    }
}

fn parse_audit(row: &turso::Row) -> Result<AuditEntry, StoreError> {
    let trace_s = g_str(row, 5)?;
    Ok(AuditEntry {
        event_id: g_str(row, 0)?,
        rule_id: g_str(row, 1)?,
        revision_id: g_i64(row, 2)?,
        outcome: g_str(row, 3)?,
        reason: g_opt_str(row, 4)?,
        trace_json: serde_json::from_str(&trace_s).map_err(err)?,
        fuel_used: g_opt_i64(row, 6)?,
        duration_us: g_opt_i64(row, 7)?,
    })
}

#[cfg(test)]
mod embedded_connection_tests {
    use super::*;

    // Use the ordinary standalone store fixture to obtain an initialized
    // real embedded database; the caller owns this transaction.
    async fn seed_shared_read_fixture(conn: &turso::Connection) {
        conn.execute(
            "insert into rule_revisions(bot_id,chat_id,revision_id,content_hash,snapshot_json,is_pinned,is_active)
             values(11,-22,101,'old','{}',0,0),(11,-22,102,'new','{\"x\":[null]}',1,1),
                   (12,-22,102,'other bot','{}',1,1),(11,-23,102,'other chat','{}',1,1)",
            (),
        ).await.unwrap();
        conn.execute(
            "insert into rule_scope_state(bot_id,chat_id,rule_id,state_key,value_json,version)
             values(11,-22,'r','sql',NULL,3),(11,-22,'r','json','null',4),
                   (12,-22,'r','missing','1',5),(11,-23,'r','missing','2',5),
                   (11,-22,'other','missing','3',5)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "insert into rule_rewards(bot_id,chat_id,rule_id,user_id,delta,business_key,reason)
             values(11,-22,'r','u',7,'a','synthetic'),(11,-22,'r','u',-2,'b','synthetic'),
                   (12,-22,'r','u',99,'a','synthetic'),(11,-23,'r','u',99,'a','synthetic'),
                   (11,-22,'r','other',99,'c','synthetic')",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "insert into rule_flood_events(bot_id,chat_id,user_id,message_id,occurred_at)
             values(11,-22,'u',1,100),(11,-22,'u',2,101),(11,-22,'u',3,86500),
                   (11,-22,'u',4,86501),(12,-22,'u',2,101),
                   (11,-23,'u',2,101),(11,-22,'other',5,101),
                   (11,-22,'lower',10,100),(11,-22,'after-lower',11,101),
                   (11,-22,'upper',12,86500),(11,-22,'after-upper',13,86501)",
            (),
        )
        .await
        .unwrap();
    }

    async fn check_shared_read_fixture(conn: &turso::Connection) {
        let old = TursoRuleStore::revision_on(conn, 11, -22, 101)
            .await
            .unwrap();
        assert_eq!(old, ("old".to_owned(), serde_json::json!({})));
        let active = TursoRuleStore::load_active_revision_on(conn, 11, -22)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                active.revision_id,
                active.content_hash,
                active.snapshot_json,
                active.is_pinned,
                active.is_active
            ),
            (
                102,
                "new".to_owned(),
                serde_json::json!({"x":[null]}),
                true,
                true
            )
        );
        assert!(
            TursoRuleStore::revision_on(conn, 11, -24, 102)
                .await
                .is_err()
        );
        assert!(
            TursoRuleStore::load_active_revision_on(conn, 11, -24)
                .await
                .unwrap()
                .is_none()
        );
        let sql = TursoRuleStore::read_state_on(conn, 11, -22, "r", "sql")
            .await
            .unwrap();
        let json = TursoRuleStore::read_state_on(conn, 11, -22, "r", "json")
            .await
            .unwrap();
        let missing = TursoRuleStore::read_state_on(conn, 11, -22, "r", "missing")
            .await
            .unwrap();
        assert_eq!((sql.key.as_str(), sql.value, sql.version), ("sql", None, 3));
        assert_eq!(
            (json.key.as_str(), json.value, json.version),
            ("json", Some(Value::Null), 4)
        );
        assert_eq!(
            (missing.key.as_str(), missing.value, missing.version),
            ("missing", None, 0)
        );
        assert_eq!(
            TursoRuleStore::reward_balance_on(conn, 11, -22, "u")
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            TursoRuleStore::reward_balance_on(conn, 11, -22, "absent")
                .await
                .unwrap(),
            0
        );
        // Same actor, exact open lower/closed upper bounds, no future or other scope.
        assert_eq!(
            TursoRuleStore::flood_count_24h_on(conn, 11, -22, "u", 86_500)
                .await
                .unwrap(),
            2
        );
        // Count alone is insufficient: swapping the inclusivity of both
        // endpoints leaves the aggregate above unchanged. Isolate each witness.
        for (actor, expected) in [
            ("lower", 0),
            ("after-lower", 1),
            ("upper", 1),
            ("after-upper", 0),
            ("absent", 0),
        ] {
            assert_eq!(
                TursoRuleStore::flood_count_24h_on(conn, 11, -22, actor, 86_500)
                    .await
                    .unwrap(),
                expected,
                "24h window membership for {actor}"
            );
        }
    }

    #[tokio::test]
    async fn supplied_connection_rule_reads_share_uncommitted_state_and_rollback() {
        let db = TursoRuleStore::in_memory().await.unwrap();
        let mut conn = db.conn().await.unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        seed_shared_read_fixture(&tx).await;
        check_shared_read_fixture(&tx).await;
        assert!(
            !tx.is_autocommit().unwrap(),
            "read kernels must not close caller transaction"
        );
        tx.rollback().await.unwrap();
        assert!(db.load_active_revision(11, -22).await.unwrap().is_none());
        assert!(db.revision(11, -22, 101).await.is_err());
        assert_eq!(
            db.read_state(11, -22, "r", "json").await.unwrap().version,
            0
        );
        assert_eq!(db.reward_balance(11, -22, "u").await.unwrap(), 0);
        assert_eq!(db.flood_count_24h(11, -22, "u", 86_500).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn supplied_connection_rule_reads_match_standalone_after_caller_commit() {
        let db = TursoRuleStore::in_memory().await.unwrap();
        let mut conn = db.conn().await.unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        seed_shared_read_fixture(&tx).await;
        check_shared_read_fixture(&tx).await;
        assert!(!tx.is_autocommit().unwrap());
        tx.commit().await.unwrap();
        for key in ["sql", "json", "missing"] {
            assert_eq!(
                db.read_state(11, -22, "r", key).await.unwrap(),
                TursoRuleStore::read_state_on(&conn, 11, -22, "r", key)
                    .await
                    .unwrap()
            );
        }
        let active = db.load_active_revision(11, -22).await.unwrap().unwrap();
        let direct = TursoRuleStore::load_active_revision_on(&conn, 11, -22)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                active.revision_id,
                active.content_hash,
                active.snapshot_json,
                active.is_pinned,
                active.is_active
            ),
            (
                direct.revision_id,
                direct.content_hash,
                direct.snapshot_json,
                direct.is_pinned,
                direct.is_active
            )
        );
        assert_eq!(
            db.revision(11, -22, 101).await.unwrap(),
            TursoRuleStore::revision_on(&conn, 11, -22, 101)
                .await
                .unwrap()
        );
        assert_eq!(
            db.reward_balance(11, -22, "u").await.unwrap(),
            TursoRuleStore::reward_balance_on(&conn, 11, -22, "u")
                .await
                .unwrap()
        );
        assert_eq!(
            db.flood_count_24h(11, -22, "u", 86_500).await.unwrap(),
            TursoRuleStore::flood_count_24h_on(&conn, 11, -22, "u", 86_500)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn supplied_connection_rule_pin_preserves_scope_clock_and_transaction() {
        let db = TursoRuleStore::in_memory().await.unwrap();
        let mut conn = db.conn().await.unwrap();
        seed_shared_read_fixture(&conn).await;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            TursoRuleStore::pin_event_on(&tx, 11, -22, "rolled-back", 101)
                .await
                .unwrap(),
            (101, false)
        );
        assert_eq!(
            TursoRuleStore::pin_event_on(&tx, 11, -22, "rolled-back", 102)
                .await
                .unwrap(),
            (101, false)
        );
        assert!(!tx.is_autocommit().unwrap());
        tx.rollback().await.unwrap();
        // Retry through the existing public store after caller rollback:
        // no revision from the aborted operation survived.
        assert_eq!(
            db.pin_event(11, -22, "rolled-back", 102).await.unwrap(),
            (102, false)
        );

        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        for (bot, chat, revision) in [(11_i64, -22_i64, 101_i64), (12, -22, 102), (11, -23, 102)] {
            assert_eq!(
                TursoRuleStore::pin_event_on(&tx, bot, chat, "same-event", revision)
                    .await
                    .unwrap(),
                (revision, false)
            );
        }
        // Use a distinct old clock so an accidental conflict touch cannot be
        // hidden by two operations in the same SQLite clock tick.
        tx.execute("update rule_event_progress set status='halted',stopped_by_rule_id='fixture-stop',updated_at='2000-01-01 00:00:00+00:00' where bot_id=11 and chat_id=-22 and event_id='same-event'",()).await.unwrap();
        assert_eq!(
            TursoRuleStore::pin_event_on(&tx, 11, -22, "same-event", 102)
                .await
                .unwrap(),
            (101, false)
        );
        let row= TursoRuleStore::one_row(&tx,"select status,stopped_by_rule_id,updated_at from rule_event_progress where bot_id=11 and chat_id=-22 and event_id='same-event'",()).await.unwrap().unwrap();
        assert_eq!(
            (
                g_str(&row, 0).unwrap().as_str(),
                g_str(&row, 1).unwrap().as_str(),
                g_str(&row, 2).unwrap().as_str()
            ),
            ("halted", "fixture-stop", "2000-01-01 00:00:00+00:00")
        );
        assert!(!tx.is_autocommit().unwrap());
        tx.commit().await.unwrap();
        assert_eq!(
            db.pin_event(11, -22, "same-event", 102).await.unwrap(),
            (101, false)
        );
        assert_eq!(
            db.pin_event(12, -22, "same-event", 102).await.unwrap(),
            (102, false)
        );
        assert_eq!(
            db.pin_event(11, -23, "same-event", 102).await.unwrap(),
            (102, false)
        );
        db.mark_event_completed(11, -22, "same-event", 101)
            .await
            .unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        assert_eq!(
            TursoRuleStore::pin_event_on(&tx, 11, -22, "same-event", 102)
                .await
                .unwrap(),
            (101, true)
        );
        assert!(!tx.is_autocommit().unwrap());
        tx.rollback().await.unwrap();
        assert_eq!(
            db.pin_event(11, -22, "same-event", 102).await.unwrap(),
            (101, true)
        );
    }

    #[tokio::test]
    async fn supplied_connection_rule_reads_reject_malformed_legacy_json() {
        // Historical schema fixture predates JSON checks. Exercise its decoder
        // directly, without opening it as an initialized current RuleStore.
        let raw = turso::Builder::new_local(":memory:").build().await.unwrap();
        let conn = raw.connect().unwrap();
        conn.execute_batch(include_str!("embedded_legacy_fixture.sql"))
            .await
            .unwrap();
        conn.execute(
            "insert into rule_scope_state(bot_id,chat_id,rule_id,state_key,value_json,version)
             values(11,-22,'r','bad','{',7),(11,-22,'r','good','null',8)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "insert into rule_revisions(bot_id,chat_id,revision_id,content_hash,snapshot_json,is_pinned,is_active)
             values(11,-22,101,'bad','{',1,1),(11,-22,102,'good','{}',0,0)",
            (),
        )
        .await
        .unwrap();
        assert!(matches!(
            TursoRuleStore::read_state_on(&conn, 11, -22, "r", "bad").await,
            Err(StoreError::System(_))
        ));
        assert!(matches!(
            TursoRuleStore::revision_on(&conn, 11, -22, 101).await,
            Err(StoreError::System(_))
        ));
        assert!(matches!(
            TursoRuleStore::load_active_revision_on(&conn, 11, -22).await,
            Err(StoreError::System(_))
        ));
        let good = TursoRuleStore::read_state_on(&conn, 11, -22, "r", "good")
            .await
            .unwrap();
        assert_eq!((good.value, good.version), (Some(Value::Null), 8));
        assert_eq!(
            TursoRuleStore::revision_on(&conn, 11, -22, 102)
                .await
                .unwrap(),
            ("good".to_owned(), serde_json::json!({}))
        );
    }

    #[tokio::test]
    async fn clocked_reward_reference_is_enforced_on_each_connection() {
        let db = TursoRuleStore::in_memory().await.unwrap();
        for index in 1..=2i64 {
            let conn = db.conn().await.unwrap();
            let id = index * 10;
            assert!(conn.execute(
                "insert into rule_rewards(id,bot_id,chat_id,rule_id,user_id,delta,business_key,reason,compensates_id)
                 values(?,1,-1,'r','u',1,?,'synthetic',?)", params![id,format!("bad-{id}"),999i64]
            ).await.is_err());
            let mut rows = conn
                .query("select count(*) from rule_rewards where id=?", params![id])
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                0
            );
            drop(rows);
            conn.execute("insert into rule_rewards(id,bot_id,chat_id,rule_id,user_id,delta,business_key,reason)
                 values(?,1,-1,'r','u',2,?,'synthetic')",params![id,format!("parent-{id}")]).await.unwrap();
            conn.execute("insert into rule_rewards(id,bot_id,chat_id,rule_id,user_id,delta,business_key,reason,compensates_id)
                 values(?,1,-1,'r','u',-2,?,'synthetic',?)",params![id+1,format!("child-{id}"),id]).await.unwrap();
        }
        assert_eq!(db.reward_balance(1, -1, "u").await.unwrap(), 0);
    }
}
