//! Isolated staging for one explicitly identified member restriction and undo.
//! No dispatcher routing or external effect API; the only effect port here is
//! the synthetic member ledger exercised by the test. Imported work is never
//! resumed: source authorization at historical claim time is not proof now.
use super::*;
use crate::{
    config::Config,
    db::{
        telegram::NATIVE_MESSAGES_DDL, turso_native::require_native_identity,
        turso_time::canonical_timestamp,
    },
    features::decision_audit::repo::embedded::require_definition,
};
use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use serde_json::Value;
use std::{path::Path, sync::Mutex};
use teloxide_moderation::{
    ActionStatus, ClaimedUndo, EffectOutcome, Error, PreviousAction, SanctionKind,
    TelegramEffectPort, UndoClaimSnapshot, UndoExecutionOutcome, UndoStore, decide_undo_claim,
    execute_undo_claimed,
};
use turso::{Connection, transaction::TransactionBehavior};

const DDL: &str = include_str!(
    "../../../tools/turso-migration/real-schema/manual_moderation_snapshot_native.sql"
);
const TABLES: [(&str, i64); 5] = [
    ("manual_moderation_batches", 7),
    ("manual_moderation_actions", 9),
    ("manual_moderation_events", 6),
    ("manual_moderation_operations", 6),
    ("manual_sender_chat_operations", 6),
];

async fn scalar(c: &Connection, sql: &str, params: impl turso::params::IntoParams) -> Result<i64> {
    let mut r = c.query(sql, params).await?;
    let id = r.next().await?.context("missing moderation row")?.get(0)?;
    ensure!(r.next().await?.is_none(), "ambiguous moderation row");
    Ok(id)
}

/// The fixture supplies the independently migrated identity floors; never
/// derive them from surviving rows. All table/index DDL and trigger absence
/// are checked before any write. Cross-chat source IDs are composite keys.
async fn require_layout(c: &Connection) -> Result<()> {
    for (name, floor) in TABLES {
        let prefix = format!("CREATE TABLE {name} (");
        let definition = DDL
            .split(';')
            .find_map(|s| s.find(&prefix).map(|p| s[p..].trim()))
            .context("missing reviewed table")?;
        require_native_identity(c, name, definition, floor).await?;
    }
    for definition in DDL
        .split(';')
        .map(str::trim)
        .filter(|s| s.starts_with("CREATE INDEX") || s.starts_with("CREATE UNIQUE INDEX"))
    {
        let name = definition
            .split_whitespace()
            .nth(if definition.starts_with("CREATE UNIQUE") {
                3
            } else {
                2
            })
            .context("missing index name")?;
        require_definition(c, "index", name, definition).await?;
    }
    require_native_identity(c, "telegram_messages", NATIVE_MESSAGES_DDL, 11).await?;
    ensure!(scalar(c,"SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('manual_moderation_batches','manual_moderation_actions','manual_moderation_events','manual_moderation_operations','manual_sender_chat_operations')",()).await?==0,"unexpected moderation triggers");
    Ok(())
}

#[derive(Clone, Debug)]
struct CommandSource {
    message: Message,
    raw: Value,
}
impl CommandSource {
    fn actor(&self) -> Result<i64> {
        ensure!(
            self.message.sender_chat.is_none() && self.message.id.0 > 0,
            "personal source required"
        );
        let user = self
            .message
            .from
            .as_ref()
            .filter(|u| !u.is_bot)
            .context("human source required")?;
        let id = i64::try_from(user.id.0)?;
        ensure!(id > 0, "positive user required");
        Ok(id)
    }
    fn snapshot(&self, kind: CommandKind) -> Result<BatchRequestSnapshot> {
        let text = self.message.text().context("missing source text")?;
        let prefix = match kind {
            CommandKind::Ban => "/ban ",
            CommandKind::Undo => "/undo",
            _ => anyhow::bail!("unsupported staged command"),
        };
        let args = text.strip_prefix(prefix).context("wrong command source")?;
        ensure!(
            kind != CommandKind::Undo || args.is_empty(),
            "invalid undo source"
        );
        let parsed = parse_command(kind, args).map_err(anyhow::Error::msg)?;
        let targets = if kind == CommandKind::Ban {
            ensure!(
                parsed.targets.len() == 1 && parsed.duration.is_none(),
                "only one explicit permanent numeric target in staged slice"
            );
            let target: i64 = parsed.targets[0].parse()?;
            ensure!(target > 0 && target != self.actor()?, "invalid target");
            vec![BatchTarget::numeric(target)]
        } else {
            vec![]
        };
        Ok(BatchRequestSnapshot::from_parsed(&parsed, targets))
    }
}
struct Scope<'a> {
    config: &'a Config,
    chat: i64,
    actor: i64,
    target: i64,
}
impl Scope<'_> {
    fn validate(
        &self,
        source: &CommandSource,
        world: &MockWorld,
        kind: CommandKind,
    ) -> Result<BatchRequestSnapshot> {
        ensure!(
            self.config.community.moderation.enabled
                && self
                    .config
                    .chat_allows(self.chat, |c| c.ingest && c.moderation)
                && self.chat < 0
                && source.message.chat.id.0 == self.chat
                && source.actor()? == self.actor,
            "source outside configured scope"
        );
        let facts = world.state.lock().unwrap();
        ensure!(
            world.chat == self.chat && world.actor == self.actor && world.target == self.target,
            "wrong synthetic live observation"
        );
        ensure!(
            actor_rights_allow_action(
                facts.actor_admin,
                facts.actor_can_restrict,
                facts.bot_can_restrict,
                true
            ) && !facts.target_privileged
                && !facts.target_bot,
            "current authority refused"
        );
        let request = source.snapshot(kind)?;
        if kind == CommandKind::Ban {
            ensure!(
                request.target_user_ids == [self.target],
                "target outside scope"
            );
        }
        let observed = if facts.banned {
            ObservedRestriction::Banned
        } else {
            ObservedRestriction::None
        };
        validate_observed_restriction(
            observed,
            if kind == CommandKind::Undo {
                Some("ban")
            } else {
                None
            },
            self.target,
        )?;
        ensure!(
            facts.banned == (kind == CommandKind::Undo),
            "stale target observation"
        );
        Ok(request)
    }
    async fn archive(&self, c: &Connection, s: &CommandSource) -> Result<()> {
        let mut r=c.query("SELECT raw_json,text FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND user_id=?3 AND sender_chat_id IS NULL AND edited_at IS NULL AND deleted_by_bot_at IS NULL AND is_forwarded=0 AND is_automatic_forward=0 AND via_bot_id IS NULL",(self.chat,s.message.id.0,self.actor)).await?;
        let row = r
            .next()
            .await?
            .context("current archive authority missing")?;
        let raw: Value = serde_json::from_str(&row.get::<String>(0)?)?;
        ensure!(
            raw == s.raw
                && row.get::<Option<String>>(1)?.as_deref() == s.message.text()
                && r.next().await?.is_none(),
            "source changed"
        );
        Ok(())
    }
    async fn new_batch(
        &self,
        c: &Connection,
        s: &CommandSource,
        kind: CommandKind,
        request: &BatchRequestSnapshot,
        now: &str,
    ) -> Result<i64> {
        self.archive(c, s).await?;
        ensure!(scalar(c,"SELECT count(*) FROM manual_sender_chat_operations WHERE chat_id=?1 AND command_message_id=?2",(self.chat,s.message.id.0)).await?==0,"source is a channel command");
        // Intentional narrower staging than PG: never resume historical batches,
        // even if accepted/pending; exact source replay returns no new effect.
        ensure!(scalar(c,"SELECT count(*) FROM manual_moderation_batches WHERE chat_id=?1 AND source_message_id=?2",(self.chat,s.message.id.0)).await?==0,"source already registered");
        scalar(c,"INSERT INTO manual_moderation_batches(chat_id,actor_user_id,source_message_id,command,created_at,updated_at,request_json,status) VALUES(?1,?2,?3,?4,?5,?5,?6,'running') RETURNING id",turso::params![self.chat,self.actor,s.message.id.0,kind.as_str(),now,serde_json::to_string(request)?]).await
    }
    async fn event(
        &self,
        c: &Connection,
        batch: i64,
        action: i64,
        event: &str,
        detail: Option<&str>,
        now: &str,
    ) -> Result<()> {
        c.execute("INSERT INTO manual_moderation_events(batch_id,action_id,chat_id,target_user_id,actor_user_id,event,reason,details,created_at) VALUES(?1,?2,?3,?4,?5,?6,(SELECT reason FROM manual_moderation_actions WHERE id=?2),?7,?8)",turso::params![batch,action,self.chat,self.target,self.actor,event,detail,now]).await?;
        Ok(())
    }
}
struct Native<'a> {
    db: turso::Database,
    scope: Scope<'a>,
}
impl<'a> Native<'a> {
    async fn open(path: &Path, scope: Scope<'a>) -> Result<Self> {
        ensure!(path.is_file(), "missing disposable fixture");
        let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let repo = Self { db, scope };
        require_layout(&repo.connect().await?).await?;
        Ok(repo)
    }
    async fn connect(&self) -> Result<Connection> {
        let c = self.db.connect()?;
        c.execute("PRAGMA foreign_keys=ON", ()).await?;
        c.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(c)
    }
    async fn prepare(
        &self,
        source: &CommandSource,
        world: &MockWorld,
        now: DateTime<Utc>,
    ) -> Result<(i64, i64)> {
        let request = self.scope.validate(source, world, CommandKind::Ban)?;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.scope.archive(&tx, source).await?;
        // Refuse *all* older target history for the narrow first restriction.
        // No guessed supersession, expiry, warning or legacy reconciliation.
        ensure!(scalar(&tx,"SELECT (SELECT count(*) FROM manual_moderation_actions WHERE chat_id=?1 AND target_user_id=?2)+(SELECT count(*) FROM manual_moderation_operations WHERE chat_id=?1 AND target_user_id=?2)",(self.scope.chat,self.scope.target)).await?==0,"prior moderation state unsupported");
        let now = canonical_timestamp(now);
        let batch = self
            .scope
            .new_batch(&tx, source, CommandKind::Ban, &request, &now)
            .await?;
        let action=scalar(&tx,"INSERT INTO manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at,reason,automatic) VALUES(?1,?2,?3,?4,'ban','pending',?5,?6,0) RETURNING id",turso::params![batch,self.scope.chat,self.scope.target,self.scope.actor,now.as_str(),request.reason]).await?;
        tx.execute("INSERT INTO manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'apply','pending',?6,?6)",turso::params![batch,action,self.scope.chat,self.scope.target,self.scope.actor,now.as_str()]).await?;
        self.scope
            .event(&tx, batch, action, "requested", None, &now)
            .await?;
        tx.commit().await?;
        Ok((batch, action))
    }
    async fn start(
        &self,
        batch: i64,
        action: i64,
        source: &CommandSource,
        world: &MockWorld,
        kind: CommandKind,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let request = source.snapshot(kind)?;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.scope.archive(&tx, source).await?;
        let op = if kind == CommandKind::Ban {
            "apply"
        } else {
            "undo"
        };
        let expected = if kind == CommandKind::Ban {
            "pending"
        } else {
            "applied"
        };
        let owned=scalar(&tx,"SELECT count(*) FROM manual_moderation_batches b JOIN manual_moderation_actions a ON a.id=?2 JOIN manual_moderation_operations o ON o.batch_id=b.id AND o.action_id=a.id WHERE b.id=?1 AND b.chat_id=?3 AND b.actor_user_id=?4 AND b.source_message_id=?5 AND b.command=?6 AND b.request_json=?7 AND b.status='running' AND a.chat_id=b.chat_id AND a.actor_user_id=b.actor_user_id AND a.target_user_id=?8 AND a.action='ban' AND a.status=?9 AND a.supersedes_action_id IS NULL AND a.automatic=0 AND a.expires_at IS NULL AND o.chat_id=a.chat_id AND o.actor_user_id=b.actor_user_id AND o.target_user_id=a.target_user_id AND o.operation_kind=?10 AND o.status='pending' AND (o.operation_kind='undo' OR a.batch_id=b.id)",turso::params![batch,action,self.scope.chat,self.scope.actor,source.message.id.0,kind.as_str(),serde_json::to_string(&request)?,self.scope.target,expected,op]).await?;
        if owned != 1 {
            return Ok(false);
        }
        self.scope.validate(source, world, kind)?;
        let time = canonical_timestamp(now);
        let lease = canonical_timestamp(now + ChronoDuration::minutes(2));
        ensure!(tx.execute("UPDATE manual_moderation_operations SET status='processing',lease_expires_at=?1,updated_at=?2 WHERE batch_id=?3 AND action_id=?4 AND operation_kind=?5 AND status='pending'",turso::params![lease.as_str(),time.as_str(),batch,action,op]).await?==1,"operation changed");
        if kind == CommandKind::Ban {
            ensure!(tx.execute("UPDATE manual_moderation_actions SET status='processing',processing_lease_expires_at=?1 WHERE id=?2 AND batch_id=?3 AND status='pending'",turso::params![lease,action,batch]).await?==1,"action changed");
        }
        tx.execute("UPDATE manual_moderation_batches SET processing_lease_expires_at=?1,updated_at=?2 WHERE id=?3",turso::params![canonical_timestamp(now+ChronoDuration::minutes(5)),time,batch]).await?;
        tx.commit().await?;
        Ok(true)
    }
    async fn finish(
        &self,
        batch: i64,
        action: i64,
        kind: CommandKind,
        outcome: EffectOutcome,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let op = if kind == CommandKind::Ban {
            "apply"
        } else {
            "undo"
        };
        let expected = if kind == CommandKind::Ban {
            "processing"
        } else {
            "applied"
        };
        let (op_status, action_status, event) = match (kind, outcome) {
            (CommandKind::Ban, EffectOutcome::Applied) => ("succeeded", "applied", "applied"),
            (CommandKind::Undo, EffectOutcome::Applied) => ("succeeded", "revoked", "revoked"),
            (CommandKind::Ban, EffectOutcome::Rejected) => ("failed", "failed", "failed"),
            (CommandKind::Undo, EffectOutcome::Rejected) => ("failed", "applied", "undo_skipped"),
            (_, EffectOutcome::Unknown) => ("unknown", "unknown", "unknown"),
            _ => anyhow::bail!("unsupported outcome"),
        };
        let now = canonical_timestamp(now);
        ensure!(tx.execute("UPDATE manual_moderation_operations SET status=?1,lease_expires_at=NULL,updated_at=?2 WHERE batch_id=?3 AND action_id=?4 AND chat_id=?5 AND target_user_id=?6 AND actor_user_id=?7 AND operation_kind=?8 AND status='processing' AND lease_expires_at>?2",turso::params![op_status,now.as_str(),batch,action,self.scope.chat,self.scope.target,self.scope.actor,op]).await?==1,"lost moderation operation fence");
        ensure!(tx.execute("UPDATE manual_moderation_actions SET status=?1,processing_lease_expires_at=NULL WHERE id=?2 AND chat_id=?3 AND target_user_id=?4 AND actor_user_id=?5 AND status=?6 AND supersedes_action_id IS NULL",turso::params![action_status,action,self.scope.chat,self.scope.target,self.scope.actor,expected]).await?==1,"lost action fence");
        self.scope
            .event(&tx, batch, action, event, None, &now)
            .await?;
        ensure!(tx.execute("UPDATE manual_moderation_batches SET status=?1,processing_lease_expires_at=NULL,updated_at=?2 WHERE id=?3 AND chat_id=?4 AND actor_user_id=?5 AND status='running'",turso::params![if op_status=="unknown"{"unknown"}else{"completed"},now,batch,self.scope.chat,self.scope.actor]).await?==1,"lost batch fence");
        tx.commit().await?;
        Ok(())
    }
    async fn claim_undo(
        &self,
        original: &CommandSource,
        source: &CommandSource,
        world: &MockWorld,
        action: i64,
        now: DateTime<Utc>,
    ) -> Result<i64> {
        let request = self.scope.validate(source, world, CommandKind::Undo)?;
        let mut c = self.connect().await?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.scope.archive(&tx, original).await?;
        let original_request = original.snapshot(CommandKind::Ban)?;
        ensure!(
            original.actor()? == self.scope.actor
                && original.message.chat.id.0 == self.scope.chat
                && original_request.target_user_ids == [self.scope.target],
            "original source authority changed"
        );
        let old=scalar(&tx,"SELECT a.batch_id FROM manual_moderation_actions a JOIN manual_moderation_batches b ON b.id=a.batch_id WHERE a.id=?1 AND a.chat_id=?2 AND a.target_user_id=?3 AND a.actor_user_id=?4 AND a.action='ban' AND a.status='applied' AND a.supersedes_action_id IS NULL AND a.automatic=0 AND a.expires_at IS NULL AND b.chat_id=a.chat_id AND b.actor_user_id=a.actor_user_id AND b.command='ban' AND b.status='completed' AND b.source_message_id=?5 AND b.request_json=?6 AND EXISTS(SELECT 1 FROM manual_moderation_operations o WHERE o.action_id=a.id AND o.batch_id=b.id AND o.operation_kind='apply' AND o.status='succeeded' AND o.chat_id=a.chat_id AND o.actor_user_id=a.actor_user_id AND o.target_user_id=a.target_user_id)",turso::params![action,self.scope.chat,self.scope.target,self.scope.actor,original.message.id.0,serde_json::to_string(&original_request)?]).await?;
        ensure!(scalar(&tx,"SELECT b.id FROM manual_moderation_batches b WHERE b.chat_id=?1 AND b.actor_user_id=?2 AND b.command IN ('mute','ban','warn','unmute','unban','unwarn') AND EXISTS(SELECT 1 FROM manual_moderation_events e WHERE e.batch_id=b.id AND e.action_id IS NOT NULL AND e.event IN ('applied','revoked')) ORDER BY b.created_at DESC,b.id DESC LIMIT 1",(self.scope.chat,self.scope.actor)).await?==old,"not latest actor batch");
        let inflight=scalar(&tx,"SELECT count(*) FROM manual_moderation_operations WHERE chat_id=?1 AND target_user_id=?2 AND status IN ('pending','processing','unknown')",(self.scope.chat,self.scope.target)).await?>0;
        let decision = decide_undo_claim(&UndoClaimSnapshot {
            expired: false,
            already_undone: false,
            status: Some(ActionStatus::from_db_str("applied").context("known status")?),
            action_kind: Some(SanctionKind::from_db_str("ban").context("known action")?),
            was_revoked_by_target_batch: false,
            existing_operation_present: false,
            existing_operation_kind: None,
            existing_operation_status: None,
            inflight,
            active_restriction_exists: true,
            is_latest_active: true,
        });
        ensure!(
            decision == UndoClaim::RestrictionClaimed,
            "shared undo decision refused"
        );
        // An imported exact old receipt is not accepted. The only candidate is
        // the synthetic new action with a current source snapshot in this slice.
        ensure!(
            old > TABLES[0].1 && action > TABLES[1].1,
            "imported action authority unavailable"
        );
        let now = canonical_timestamp(now);
        let batch = self
            .scope
            .new_batch(&tx, source, CommandKind::Undo, &request, &now)
            .await?;
        tx.execute("INSERT INTO manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'undo','pending',?6,?6)",turso::params![batch,action,self.scope.chat,self.scope.target,self.scope.actor,now.as_str()]).await?;
        self.scope
            .event(
                &tx,
                batch,
                action,
                "requested",
                Some("undo requested"),
                &now,
            )
            .await?;
        tx.commit().await?;
        Ok(batch)
    }
}

/// Shared executor consumes this store only in synthetic fixture. The
/// source/target/authority is revalidated by start, not inferred from claim.
struct NativeUndo<'a, 'b> {
    repo: &'a Native<'b>,
    source: &'a CommandSource,
    world: &'a MockWorld,
    action: i64,
    batch: i64,
    now: DateTime<Utc>,
}
fn store_error(e: anyhow::Error) -> Error {
    Error::Store(e.to_string())
}
#[async_trait::async_trait]
impl UndoStore for NativeUndo<'_, '_> {
    async fn previous_action(
        &self,
        action_id: i64,
    ) -> std::result::Result<Option<PreviousAction>, Error> {
        if action_id != self.action {
            return Err(Error::Store("wrong synthetic action".into()));
        }
        Ok(None)
    }
    async fn start_undo(&self, batch: i64, action: i64) -> std::result::Result<bool, Error> {
        if (batch, action) != (self.batch, self.action) {
            return Ok(false);
        }
        self.repo
            .start(
                batch,
                action,
                self.source,
                self.world,
                CommandKind::Undo,
                self.now,
            )
            .await
            .map_err(store_error)
    }
    async fn finish_undo(
        &self,
        batch: i64,
        action: i64,
        actor: i64,
        succeeded: bool,
        unknown: bool,
        reapply: bool,
    ) -> std::result::Result<(), Error> {
        if (batch, action, actor) != (self.batch, self.action, self.repo.scope.actor) || reapply {
            return Err(Error::Store("wrong synthetic undo fence".into()));
        }
        self.repo
            .finish(
                batch,
                action,
                CommandKind::Undo,
                if unknown {
                    EffectOutcome::Unknown
                } else if succeeded {
                    EffectOutcome::Applied
                } else {
                    EffectOutcome::Rejected
                },
                self.now,
            )
            .await
            .map_err(store_error)
    }
}

/// Test-only deterministic Telegram state. No networking, no client,
/// credentials, or real sanctions. The shared executor calls this port.
struct MockWorld {
    chat: i64,
    actor: i64,
    target: i64,
    state: Mutex<MockState>,
}
struct MockState {
    actor_admin: bool,
    actor_can_restrict: bool,
    bot_can_restrict: bool,
    target_privileged: bool,
    target_bot: bool,
    banned: bool,
    calls: Vec<&'static str>,
    next: EffectOutcome,
}
#[async_trait::async_trait]
impl TelegramEffectPort for MockWorld {
    async fn apply_mute(&self, _: i64, _: Option<DateTime<Utc>>) -> EffectOutcome {
        panic!("unexpected mock mute")
    }
    async fn apply_ban(&self, target: i64, expires: Option<DateTime<Utc>>) -> EffectOutcome {
        assert_eq!(target, self.target);
        assert!(expires.is_none());
        let mut s = self.state.lock().unwrap();
        assert!(!s.banned);
        s.calls.push("apply");
        let outcome = s.next;
        if outcome == EffectOutcome::Applied {
            s.banned = true
        }
        outcome
    }
    async fn restore_restriction(
        &self,
        target: i64,
        action: &str,
        previous: Option<&PreviousAction>,
    ) -> EffectOutcome {
        assert_eq!(target, self.target);
        assert_eq!(action, "ban");
        assert!(previous.is_none());
        let mut s = self.state.lock().unwrap();
        assert!(s.banned);
        s.calls.push("undo");
        let outcome = s.next;
        if outcome == EffectOutcome::Applied {
            s.banned = false
        }
        outcome
    }
}

#[tokio::test]
#[ignore = "requires independently migrated disposable unified native fixture"]
async fn actual_native_manual_moderation_mock_and_undo() {
    use serde_json::json;
    fn command(chat: i64, actor: i64, id: i32, text: &str) -> CommandSource {
        let raw = json!({"message_id":id,"date":1700000000,"chat":{"id":chat,"type":"supergroup","title":"Synthetic moderation"},"from":{"id":actor,"is_bot":false,"first_name":"fixture"},"text":text});
        CommandSource {
            message: serde_json::from_value(raw.clone()).unwrap(),
            raw,
        }
    }
    async fn archive(c: &Connection, s: &CommandSource, now: DateTime<Utc>) {
        c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,is_automatic_forward,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,edit_count) VALUES(?1,?2,?3,?4,?5,?6,?6,0,0,0,0,0,0,0,0,0,0,0)",turso::params![s.message.chat.id.0,s.message.id.0,s.actor().unwrap(),s.message.text(),s.raw.to_string(),canonical_timestamp(now)]).await.unwrap();
    }
    let source = std::env::var("ANATASE_TEST_MANUAL_UNIFIED_DB")
        .expect("verified unified synthetic archive and floor fixture");
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("manual.db");
    std::fs::copy(&source, &target).unwrap();
    std::fs::copy(format!("{source}-wal"), dir.path().join("manual.db-wal")).unwrap();
    let chat = -1004242;
    let actor = 9002;
    let user = 7301;
    let mut config = crate::config::test_config();
    config.community.moderation.enabled = true;
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat;
    main.ingest = true;
    main.moderation = true;
    config.chat_registry = crate::community::ChatRegistry::new(&config.community).unwrap();
    let scope = Scope {
        config: &config,
        chat,
        actor,
        target: user,
    };
    let repo = Native::open(&target, scope).await.unwrap();
    let world = MockWorld {
        chat,
        actor,
        target: user,
        state: Mutex::new(MockState {
            actor_admin: true,
            actor_can_restrict: true,
            bot_can_restrict: true,
            target_privileged: false,
            target_bot: false,
            banned: false,
            calls: vec![],
            next: EffectOutcome::Applied,
        }),
    };
    let now = DateTime::parse_from_rfc3339("2026-02-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let c = repo.connect().await.unwrap();
    let ban = command(chat, actor, 800, "/ban 7301");
    let undo = command(chat, actor, 801, "/undo");
    for s in [&ban, &undo] {
        archive(&c, s, now).await;
    }
    assert!(
        repo.prepare(&command(chat - 1, actor, 800, "/ban 7301"), &world, now)
            .await
            .is_err()
    );
    assert!(
        repo.prepare(&command(chat, actor + 1, 800, "/ban 7301"), &world, now)
            .await
            .is_err()
    );
    for i in 0..5 {
        {
            let mut s = world.state.lock().unwrap();
            match i {
                0 => s.actor_admin = false,
                1 => s.actor_can_restrict = false,
                2 => s.bot_can_restrict = false,
                3 => s.target_privileged = true,
                _ => s.target_bot = true,
            }
        }
        assert!(repo.prepare(&ban, &world, now).await.is_err());
        {
            let mut s = world.state.lock().unwrap();
            s.actor_admin = true;
            s.actor_can_restrict = true;
            s.bot_can_restrict = true;
            s.target_privileged = false;
            s.target_bot = false;
        }
    }
    assert!(world.state.lock().unwrap().calls.is_empty());
    let (b, a) = repo.prepare(&ban, &world, now).await.unwrap();
    assert!(b > 7 && a > 9);
    assert!(repo.prepare(&ban, &world, now).await.is_err());
    c.execute(
        "UPDATE telegram_messages SET edited_at=updated_at WHERE chat_id=?1 AND message_id=800",
        (chat,),
    )
    .await
    .unwrap();
    assert!(
        repo.start(b, a, &ban, &world, CommandKind::Ban, now)
            .await
            .is_err()
    );
    c.execute(
        "UPDATE telegram_messages SET edited_at=NULL WHERE chat_id=?1 AND message_id=800",
        (chat,),
    )
    .await
    .unwrap();
    assert!(world.state.lock().unwrap().calls.is_empty());
    assert!(
        repo.start(b, a, &ban, &world, CommandKind::Ban, now)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .start(b, a, &ban, &world, CommandKind::Ban, now)
            .await
            .unwrap()
    );
    let result = world.apply_ban(user, None).await;
    repo.finish(b, a, CommandKind::Ban, result, now)
        .await
        .unwrap();
    assert!(
        repo.finish(b, a, CommandKind::Ban, result, now)
            .await
            .is_err()
    );
    let undo_batch = repo
        .claim_undo(&ban, &undo, &world, a, now + ChronoDuration::seconds(1))
        .await
        .unwrap();
    let store = NativeUndo {
        repo: &repo,
        source: &undo,
        world: &world,
        action: a,
        batch: undo_batch,
        now: now + ChronoDuration::seconds(1),
    };
    let claim = ClaimedUndo {
        action_id: a,
        user_id: user,
        action: "ban".into(),
        expires_at: None,
        reapply: false,
    };
    assert_eq!(
        execute_undo_claimed(
            &store,
            &world,
            undo_batch,
            actor,
            std::slice::from_ref(&claim)
        )
        .await
        .unwrap(),
        vec![UndoExecutionOutcome::Restored {
            user_id: user,
            previous_action: None
        }]
    );
    // Duplicate command/state cannot issue another mock effect.
    assert_eq!(
        execute_undo_claimed(&store, &world, undo_batch, actor, &[claim])
            .await
            .unwrap(),
        vec![UndoExecutionOutcome::AlreadyRunning { user_id: user }]
    );
    {
        let s = world.state.lock().unwrap();
        assert_eq!(s.calls, ["apply", "undo"]);
        assert!(!s.banned);
    }
    assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_actions WHERE id=?1 AND status='revoked' AND supersedes_action_id IS NULL",(a,)).await.unwrap(),1);
    assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_operations WHERE action_id=?1 AND status='succeeded'",(a,)).await.unwrap(),2);
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM manual_moderation_events WHERE action_id=?1",
            (a,)
        )
        .await
        .unwrap(),
        4
    );
    assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_actions WHERE (id=1 AND supersedes_action_id=2) OR (id=2 AND supersedes_action_id=1) OR (id=6 AND supersedes_action_id=6)",()).await.unwrap(),3);
    // No imported operation or sender status was altered.
    assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_operations WHERE (id=1 AND status='unknown') OR (id=2 AND status='processing') OR (id=4 AND status='pending')",()).await.unwrap(),3);
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM manual_sender_chat_operations WHERE id<=4",
            ()
        )
        .await
        .unwrap(),
        4
    );
    let target2 = 7302;
    let repo2 = Native {
        db: repo.db.clone(),
        scope: Scope {
            config: &config,
            chat,
            actor,
            target: target2,
        },
    };
    let source2 = command(chat, actor, 802, "/ban 7302");
    archive(&c, &source2, now).await;
    let world2 = MockWorld {
        chat,
        actor,
        target: target2,
        state: Mutex::new(MockState {
            actor_admin: true,
            actor_can_restrict: true,
            bot_can_restrict: true,
            target_privileged: false,
            target_bot: false,
            banned: false,
            calls: vec![],
            next: EffectOutcome::Unknown,
        }),
    };
    let (b2, a2) = repo2.prepare(&source2, &world2, now).await.unwrap();
    assert!(
        repo2
            .start(b2, a2, &source2, &world2, CommandKind::Ban, now)
            .await
            .unwrap()
    );
    repo2
        .finish(
            b2,
            a2,
            CommandKind::Ban,
            world2.apply_ban(target2, None).await,
            now,
        )
        .await
        .unwrap();
    assert!(repo2.prepare(&source2, &world2, now).await.is_err());
    assert!(
        !repo2
            .start(b2, a2, &source2, &world2, CommandKind::Ban, now)
            .await
            .unwrap()
    );
    assert_eq!(scalar(&c,"SELECT count(*) FROM manual_moderation_operations WHERE action_id=?1 AND status='unknown'",(a2,)).await.unwrap(),1);
    assert_eq!(
        scalar(
            &c,
            "SELECT count(*) FROM manual_moderation_actions WHERE id=?1 AND status='unknown'",
            (a2,)
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(world2.state.lock().unwrap().calls, ["apply"]);

    // Independent existing PG repository + shared executor on a fresh synthetic
    // database. Exact semantic state, not timestamp/result text equivalence.
    let pg_url =
        std::env::var("ANATASE_TEST_MANUAL_UNIFIED_PG_URL").expect("disposable PG16 fixture");
    let options: sqlx::postgres::PgConnectOptions = pg_url.parse().unwrap();
    assert_eq!(options.get_host(), "127.0.0.1");
    assert_eq!(options.get_database(), Some("manual_native_fixture"));
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .unwrap();
    let request = ban.snapshot(CommandKind::Ban).unwrap();
    let pg_batch =
        manual_moderation::create_batch_with_request(&pool, chat, actor, 800, "ban", &request)
            .await
            .unwrap();
    assert_eq!(
        manual_moderation::claim_batch(&pool, pg_batch.id)
            .await
            .unwrap(),
        manual_moderation::BatchClaim::Claimed
    );
    let prepared = manual_moderation::prepare_actions_batch(
        &pool,
        &[manual_moderation::ActionPreparation {
            batch_id: pg_batch.id,
            chat_id: chat,
            target_user_id: user,
            actor_user_id: actor,
            action: "ban",
            reason: None,
            expires_at: None,
            automatic: false,
        }],
    )
    .await
    .unwrap();
    let pg_action = prepared[0].as_ref().unwrap().id;
    assert!(
        manual_moderation::start_prepared_action(&pool, pg_action)
            .await
            .unwrap()
    );
    let pg_world = MockWorld {
        chat,
        actor,
        target: user,
        state: Mutex::new(MockState {
            actor_admin: true,
            actor_can_restrict: true,
            bot_can_restrict: true,
            target_privileged: false,
            target_bot: false,
            banned: false,
            calls: vec![],
            next: EffectOutcome::Applied,
        }),
    };
    assert_eq!(pg_world.apply_ban(user, None).await, EffectOutcome::Applied);
    manual_moderation::mark_action_succeeded(&pool, pg_action)
        .await
        .unwrap();
    assert_eq!(
        manual_moderation::finish_batch(&pool, pg_batch.id, "synthetic outcome")
            .await
            .unwrap(),
        "completed"
    );
    let undo_request = undo.snapshot(CommandKind::Undo).unwrap();
    let pg_undo = manual_moderation::create_batch_with_request(
        &pool,
        chat,
        actor,
        801,
        "undo",
        &undo_request,
    )
    .await
    .unwrap();
    assert_eq!(
        manual_moderation::claim_batch(&pool, pg_undo.id)
            .await
            .unwrap(),
        manual_moderation::BatchClaim::Claimed
    );
    assert_eq!(
        manual_moderation::claim_undo_action(&pool, pg_undo.id, pg_batch.id, pg_action, actor)
            .await
            .unwrap(),
        UndoClaim::RestrictionClaimed
    );
    let pg_store = manual_moderation::PgUndoStore(&pool);
    assert_eq!(
        execute_undo_claimed(
            &pg_store,
            &pg_world,
            pg_undo.id,
            actor,
            &[ClaimedUndo {
                action_id: pg_action,
                user_id: user,
                action: "ban".into(),
                expires_at: None,
                reapply: false
            }]
        )
        .await
        .unwrap(),
        vec![UndoExecutionOutcome::Restored {
            user_id: user,
            previous_action: None
        }]
    );
    assert_eq!(
        manual_moderation::finish_batch(&pool, pg_undo.id, "synthetic outcome")
            .await
            .unwrap(),
        "completed"
    );
    let pg_status: String =
        sqlx::query_scalar("SELECT status FROM manual_moderation_actions WHERE id=$1")
            .bind(pg_action)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pg_status, "revoked");
    let pg_ops:Vec<(String,String)>=sqlx::query_as("SELECT operation_kind,status FROM manual_moderation_operations WHERE action_id=$1 ORDER BY id").bind(pg_action).fetch_all(&pool).await.unwrap();
    assert_eq!(
        pg_ops,
        vec![
            ("apply".into(), "succeeded".into()),
            ("undo".into(), "succeeded".into())
        ]
    );
    let pg_events: Vec<String> = sqlx::query_scalar(
        "SELECT event FROM manual_moderation_events WHERE action_id=$1 ORDER BY id",
    )
    .bind(pg_action)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        pg_events,
        vec!["requested", "applied", "requested", "revoked"]
    );
    let mut native_events = c
        .query(
            "SELECT event FROM manual_moderation_events WHERE action_id=?1 ORDER BY id",
            (a,),
        )
        .await
        .unwrap();
    let mut native = Vec::<String>::new();
    while let Some(row) = native_events.next().await.unwrap() {
        native.push(row.get(0).unwrap());
    }
    assert_eq!(native, pg_events);
    assert_eq!(pg_world.state.lock().unwrap().calls, ["apply", "undo"]);
    pool.close().await;
}
