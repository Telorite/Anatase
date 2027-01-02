//! Bounded maintenance for archived polls which did not drain their inbox
//! in the parent write transaction. The exact PostgreSQL worker delegates
//! here; embedded maintenance is still an explicit staged call.
use super::{PollInbox, lock, replay};
use anyhow::Result;
use serde_json::Value;
use sqlx::PgPool;
use teloxide::types::Message;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Candidate {
    chat: i64,
    message: i32,
    poll_id: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MaintenanceReport {
    pub expired: u64,
    pub candidates: usize,
    pub valid_parents: usize,
    pub consumed: usize,
    pub quarantined: usize,
    pub deferred_parents: usize,
}
impl MaintenanceReport {
    fn record(&mut self, progress: super::projection_store::ReplayProgress) {
        self.valid_parents += 1;
        self.consumed += progress.consumed;
        self.quarantined += progress.quarantined;
        self.deferred_parents += usize::from(progress.deferred);
    }
}
fn decode_parent(candidate: &Candidate, raw: Value) -> Option<Message> {
    let msg = crate::telegram::entities::deserialize_stored_message(raw).ok()?;
    if msg.chat.id.0 != candidate.chat
        || msg.id.0 != candidate.message
        || msg.chat.is_private()
        || msg.forward_origin().is_some()
        || msg.poll().is_none_or(|p| p.id.0 != candidate.poll_id)
    {
        return None;
    }
    Some(msg)
}

pub async fn maintain_scoped_pg(pool: &PgPool, chats: &[i64]) -> Result<MaintenanceReport> {
    let expired = {
        let mut connection = pool.acquire().await?;
        connection.prune_expired().await?
    };
    let mut report = MaintenanceReport {
        expired,
        ..MaintenanceReport::default()
    };
    if expired > 0 {
        tracing::warn!(expired, "unmatched poll updates expired");
    }
    if chats.is_empty() || !sqlx::query_scalar::<_,bool>(
        "select exists(select from telegram_poll_inbox where rejected_at is null and expires_at>now())")
        .fetch_one(pool).await? {return Ok(report);}
    let parents=sqlx::query_as::<_,(i64,i32,String)>(
        "with keys as materialized (select distinct target from telegram_poll_inbox where rejected_at is null and expires_at>now()
          -- Range-guard option targets before any cast: the regex alone
          -- admits values beyond bigint/integer range, and one corrupt
          -- row must not abort the whole maintainer pass.
          and (target not like 'option:%' or (target ~ '^option:-?[0-9]+:-?[0-9]+$'
               and length(split_part(target,':',2)) <= 18
               and length(split_part(target,':',3)) <= 10))),
        candidates as (
          select m.chat_id,m.message_id,m.raw_json#>>'{poll,id}' as pid from keys k join telegram_messages m
          on m.raw_json#>>'{poll,id}'=substr(k.target,6) where k.target like 'poll:%' and m.raw_json ? 'poll'
          union
          select m.chat_id,m.message_id,m.raw_json#>>'{poll,id}' from keys k join telegram_messages m
          on m.chat_id=case when k.target like 'option:%' then split_part(k.target,':',2)::bigint end
          and m.message_id::bigint=case when k.target like 'option:%' then split_part(k.target,':',3)::bigint end
          where k.target like 'option:%' and m.raw_json ? 'poll')
        select c.* from candidates c join telegram_messages m using(chat_id,message_id)
        where c.chat_id=any($1) and c.pid is not null and not m.is_forwarded
        and m.deleted_by_bot_at is null and m.spam_marked_at is null order by c.chat_id,c.message_id limit 32")
        .bind(chats).fetch_all(pool).await?;
    report.candidates = parents.len();
    for (chat, message, poll_id) in parents {
        let candidate = Candidate {
            chat,
            message,
            poll_id,
        };
        let mut tx = pool.begin().await?;
        lock(&mut tx, &format!("poll:{}", candidate.poll_id)).await?;
        lock(&mut tx, &format!("option:{chat}:{message}")).await?;
        let raw=sqlx::query_scalar::<_,Value>("select raw_json from telegram_messages where chat_id=$1 and message_id=$2
            and raw_json#>>'{poll,id}'=$3 and not is_forwarded and deleted_by_bot_at is null and spam_marked_at is null for update")
            .bind(chat).bind(message).bind(&candidate.poll_id).fetch_optional(&mut *tx).await?;
        if let Some(msg) = raw.and_then(|raw| decode_parent(&candidate, raw)) {
            let progress =
                replay(&mut tx, &msg, msg.poll().expect("checked by decode_parent")).await?;
            tx.commit().await?;
            report.record(progress);
        } else {
            tx.commit().await?;
        }
    }
    Ok(report)
}

#[cfg(feature = "turso-origin-audit")]
#[path = "authored_answer_replay.rs"]
pub(crate) mod authored_answer_replay;

#[cfg(feature = "turso-ops")]
pub mod embedded {
    use super::super::inbox_store::embedded::Transaction;
    use super::super::projection_store::embedded::replay;
    use super::*;
    use crate::db::turso_time::canonical_timestamp;
    use crate::{
        config::Config,
        db::turso_native::{require_native_definition, require_native_identity},
    };
    use anyhow::{Context, ensure};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    // Exact current offline payload schema, not a generic or selected writer.
    const NATIVE79_SCHEMA: &str = include_str!(
        "../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
    );

    /// Ordinary maintenance of already stored poll projections. This does
    /// not receive Telegram updates, send Telegram requests or authorize an
    /// archive owner. No personal/revision projection is admitted here.
    #[allow(dead_code)]
    pub(crate) struct OrdinaryPollMaintenance {
        db: turso::Database,
        chat: i64,
        instance: String,
        message_floor: i64,
        registered: AtomicBool,
    }

    impl OrdinaryPollMaintenance {
        #[allow(dead_code)]
        pub(crate) async fn bind(
            db: turso::Database,
            config: &Config,
            message_floor: i64,
        ) -> Result<Self> {
            let store = Self {
                db,
                chat: config.discussion_chat_id,
                instance: config.community.instance.id.clone(),
                message_floor,
                registered: AtomicBool::new(false),
            };
            store.require_config(config)?;
            let mut conn = store.connect().await?;
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
                .await?;
            store.require_layout(&tx).await?;
            tx.commit().await?;
            Ok(store)
        }
        fn require_config(&self, config: &Config) -> Result<()> {
            ensure!(
                !self.instance.is_empty()
                    && self.instance == config.community.instance.id
                    && self.chat == config.discussion_chat_id
                    && config.managed_chat_ids().eq(std::iter::once(self.chat))
                    && config.chat_allows(self.chat, |c| c.ingest),
                "ordinary poll maintenance scope mismatch"
            );
            Ok(())
        }
        async fn connect(&self) -> Result<turso::Connection> {
            let conn = self.db.connect()?;
            conn.busy_timeout(std::time::Duration::from_secs(5))?;
            crate::db::telegram::enable_archive_fk(&conn).await?;
            Ok(conn)
        }
        async fn require_layout(&self, conn: &turso::Connection) -> Result<()> {
            require_native_identity(
                conn,
                "telegram_messages",
                crate::db::telegram::NATIVE_MESSAGES_DDL,
                self.message_floor,
            )
            .await?;
            for name in [
                "telegram_poll_inbox",
                "telegram_poll_answers",
                "telegram_poll_option_events",
            ] {
                let prefix = format!("CREATE TABLE {name} (");
                let (_, tail) = NATIVE79_SCHEMA
                    .split_once(&prefix)
                    .context("missing authored poll schema")?;
                let (ddl, _) = tail
                    .split_once(";\n")
                    .context("unterminated authored poll schema")?;
                require_native_definition(conn, "table", name, &format!("{prefix}{ddl}")).await?;
            }
            // No trigger or materialized personal projection may be silently
            // ignored when a stored poll changes its parent message.
            let mut rows = conn.query("SELECT 1 FROM sqlite_schema WHERE (type='trigger' AND tbl_name IN ('telegram_messages','telegram_poll_inbox','telegram_poll_answers','telegram_poll_option_events')) OR name GLOB 'native_personal_*' LIMIT 1", ()).await?;
            ensure!(
                rows.next().await?.is_none(),
                "ordinary poll maintenance refuses additional projection or trigger"
            );
            drop(rows);
            // Require the existing ordinary Decision closure check before
            // starting/replaying any data work, including feature-disabled builds.
            crate::db::native_decision_change::has_closure(conn).await?;
            let mut fk = conn.query("PRAGMA foreign_keys", ()).await?;
            ensure!(
                fk.next()
                    .await?
                    .context("missing foreign key mode")?
                    .get::<i64>(0)?
                    == 1,
                "ordinary poll maintenance requires foreign keys"
            );
            Ok(())
        }
        #[allow(dead_code)]
        pub(crate) async fn pass(
            &self,
            config: &Config,
            now: chrono::DateTime<chrono::Utc>,
        ) -> Result<MaintenanceReport> {
            self.require_config(config)?;
            let mut conn = self.connect().await?;
            maintain_inner(
                &mut conn,
                &[self.chat],
                now,
                None,
                Some(self),
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                None,
            )
            .await
        }
        #[allow(dead_code)]
        pub(crate) fn register(
            self: Arc<Self>,
            workers: &mut crate::features::jobs::worker::WorkerSupervisor,
            config: Arc<Config>,
        ) -> Result<()> {
            use crate::features::jobs::worker::WorkerId;
            self.require_config(&config)?;
            ensure!(
                workers.registered_count(WorkerId::PollInbox) == 0
                    && self
                        .registered
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok(),
                "duplicate ordinary poll maintenance registration"
            );
            crate::db::polls::spawn_maintenance(workers, move || {
                let store = self.clone();
                let config = config.clone();
                async move { store.pass(&config, chrono::Utc::now()).await.map(|_| ()) }
            });
            Ok(())
        }
    }

    /// Deterministic staged maintenance. One committed prune of <=128 rows
    /// and one candidate scan of <=32 parents, then one BEGIN IMMEDIATE
    /// transaction per candidate. Scope is applied before the parent limit.
    /// No transaction commits a partial replay item: the replay layer uses
    /// savepoints and returns a deferral for recoverable storage failures.
    pub async fn maintain(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<MaintenanceReport> {
        maintain_with_personal_words(conn, chats, now, None).await
    }
    pub(crate) async fn maintain_with_personal_words(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        personal_words: Option<&crate::db::personal_words::Activation>,
    ) -> Result<MaintenanceReport> {
        maintain_inner(
            conn,
            chats,
            now,
            personal_words,
            None,
            #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
    pub(crate) async fn maintain_with_revision_for_test(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        gate: &crate::features::search_turso::native_revision::RevisionGate,
    ) -> Result<MaintenanceReport> {
        anyhow::ensure!(
            chats.len() == 1
                && gate
                    .audited_shadow_plan_for_test()?
                    .shadow_observation_retention,
            "selected32 poll maintenance scope mismatch"
        );
        gate.require_audited_shadow_scope_for_test(chats[0])?;
        maintain_inner(conn, chats, now, None, None, Some(gate)).await
    }

    pub(super) async fn candidates_on(
        conn: &turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Candidate>> {
        let cutoff = canonical_timestamp(now);
        // Parse only canonical numeric keys. SQLite integer casts saturate
        // or coerce malformed values to zero, so round-trip validation and
        // length guards are required before looking up an archive parent.
        // A noncanonical key could never match replay's canonical key anyway.
        let mut rows=conn.query(
            "WITH keys AS (
                SELECT DISTINCT target FROM telegram_poll_inbox WHERE rejected_at IS NULL AND expires_at>?1
            ), option_parts AS (
                SELECT substr(target,8,instr(substr(target,8),':')-1) AS chat_text,
                       substr(target,8+instr(substr(target,8),':')) AS mid_text
                FROM keys WHERE substr(target,1,7)='option:' AND instr(substr(target,8),':')>0
            ), valid_options AS (
                SELECT CAST(chat_text AS INTEGER) AS chat, CAST(mid_text AS INTEGER) AS mid FROM option_parts
                WHERE length(chat_text) BETWEEN 1 AND 18 AND length(mid_text) BETWEEN 1 AND 10
                AND CAST(CAST(chat_text AS INTEGER) AS TEXT)=chat_text
                AND CAST(CAST(mid_text AS INTEGER) AS TEXT)=mid_text
            ), candidates AS (
                SELECT m.chat_id,m.message_id,CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT) AS pid
                FROM keys k JOIN telegram_messages m ON CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT)=substr(k.target,6)
                WHERE substr(k.target,1,5)='poll:'
                UNION
                SELECT m.chat_id,m.message_id,CAST(json_extract(m.raw_json,'$.poll.id') AS TEXT)
                FROM valid_options k JOIN telegram_messages m ON m.chat_id=k.chat AND m.message_id=k.mid
            )
            SELECT c.chat_id,c.message_id,c.pid FROM candidates c JOIN telegram_messages m
              ON m.chat_id=c.chat_id AND m.message_id=c.message_id
            WHERE c.chat_id IN (SELECT value FROM json_each(?2))
            AND c.pid IS NOT NULL AND NOT m.is_forwarded
            AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL
            ORDER BY c.chat_id,c.message_id LIMIT 32",
            turso::params![cutoff,serde_json::to_string(chats)?]).await?;
        let mut parents = vec![];
        while let Some(r) = rows.next().await? {
            parents.push(Candidate {
                chat: r.get(0)?,
                message: i32::try_from(r.get::<i64>(1)?)?,
                poll_id: r.get(2)?,
            });
        }
        drop(rows);
        Ok(parents)
    }

    pub(super) async fn eligible_parent_on(
        tx: &turso::transaction::Transaction<'_>,
        candidate: &Candidate,
    ) -> Result<Option<Message>> {
        let mut rows = tx
            .query(
                "SELECT raw_json FROM telegram_messages WHERE chat_id=?1 AND message_id=?2
                AND CAST(json_extract(raw_json,'$.poll.id') AS TEXT)=?3 AND NOT is_forwarded
                AND deleted_by_bot_at IS NULL AND spam_marked_at IS NULL",
                turso::params![
                    candidate.chat,
                    i64::from(candidate.message),
                    candidate.poll_id.as_str()
                ],
            )
            .await?;
        let raw = rows
            .next()
            .await?
            .map(|r| -> Result<Value> { Ok(serde_json::from_str(&r.get::<String>(0)?)?) })
            .transpose()?;
        drop(rows);
        Ok(raw.and_then(|raw| decode_parent(candidate, raw)))
    }

    async fn maintain_inner(
        conn: &mut turso::Connection,
        chats: &[i64],
        now: chrono::DateTime<chrono::Utc>,
        personal_words: Option<&crate::db::personal_words::Activation>,
        ordinary: Option<&OrdinaryPollMaintenance>,
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))] revision: Option<
            &crate::features::search_turso::native_revision::RevisionGate,
        >,
    ) -> Result<MaintenanceReport> {
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        if let Some(ordinary) = ordinary {
            ordinary.require_layout(&tx).await?;
        }
        if let Some(activation) = personal_words {
            activation.validate(&tx).await?;
        }
        let mut store = Transaction::new(&tx, now)?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        if let Some(gate) = revision {
            store = store
                .with_decision_revision_for_test(chats[0], gate)
                .await?;
        }
        let expired = store.prune_expired().await?;
        let now = store.now;
        crate::db::personal_words::ensure_current(&tx, personal_words).await?;
        tx.commit().await?;
        let mut report = MaintenanceReport {
            expired,
            ..MaintenanceReport::default()
        };
        if chats.is_empty() {
            return Ok(report);
        }
        let parents = candidates_on(conn, chats, now).await?;
        report.candidates = parents.len();
        for candidate in parents {
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            if let Some(ordinary) = ordinary {
                ordinary.require_layout(&tx).await?;
            }
            if let Some(msg) = eligible_parent_on(&tx, &candidate).await? {
                if let Some(activation) = personal_words {
                    activation.validate(&tx).await?;
                }
                let mut store = Transaction::new(&tx, now)?.with_personal_words(personal_words);
                #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
                if let Some(gate) = revision {
                    store = store
                        .with_decision_revision_for_test(candidate.chat, gate)
                        .await?;
                }
                let progress = replay(&mut store, &msg, |id| chats.contains(&id)).await?;
                crate::db::personal_words::ensure_current(&tx, personal_words).await?;
                tx.commit().await?;
                report.record(progress);
            } else {
                crate::db::personal_words::ensure_current(&tx, personal_words).await?;
                tx.commit().await?;
            }
        }
        Ok(report)
    }

    #[cfg(all(test, feature = "moderation"))]
    mod ordinary_tests {
        use super::*;
        use chrono::{Duration, Utc};
        use serde_json::json;

        #[tokio::test]
        async fn ordinary_native79_poll_maintenance_replays_stored_projection_once() -> Result<()> {
            let tmp = tempfile::tempdir()?;
            let db = turso::Builder::new_local(tmp.path().join("poll.db").to_str().unwrap())
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute_batch(NATIVE79_SCHEMA).await?;
            let mut cfg = crate::config::test_config();
            let chat = -1004242i64;
            let bot = 123456i64;
            cfg.discussion_chat_id = chat;
            cfg.community.chats.get_mut("main").unwrap().id = chat;
            cfg.community.chats.get_mut("main").unwrap().ingest = true;
            cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community)?;
            let now = Utc::now();
            let time = canonical_timestamp(now);
            let poll = |count| json!({"id":"stored-poll-fixture","question":"Synthetic","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":count,"options":[{"persistent_id":"a","text":"A","voter_count":0},{"persistent_id":"b","text":"B","voter_count":0}]});
            let raw = json!({"message_id":70,"date":1700000000,"chat":{"id":chat,"type":"supergroup"},"from":{"id":bot,"is_bot":true,"first_name":"Fixture"},"poll":poll(0)}).to_string();
            conn.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count,poll_origin) VALUES(?1,70,?2,0,?3,0,0,0,0,0,0,0,0,0,?4,?4,0,'bot')",turso::params![chat,bot,raw,time.as_str()]).await?;
            let event = json!({"update_id":60,"poll":poll(9)}).to_string();
            let expiry = canonical_timestamp(now + Duration::hours(1));
            conn.execute("INSERT INTO telegram_poll_inbox(target,seq,bot_id,event,expires_at) VALUES('poll:stored-poll-fixture',60,?1,?2,?3)",turso::params![bot,event,expiry]).await?;
            let store = OrdinaryPollMaintenance::bind(db.clone(), &cfg, 1).await?;
            let mut wrong_cfg = cfg.clone();
            wrong_cfg.discussion_chat_id -= 1;
            assert!(store.pass(&wrong_cfg, now).await.is_err());
            let report = store.pass(&cfg, now).await?;
            assert_eq!(
                (
                    report.valid_parents,
                    report.consumed,
                    report.deferred_parents
                ),
                (1, 1, 0)
            );
            assert_eq!(store.pass(&cfg, now).await?.consumed, 0);
            let mut rows = conn.query("SELECT CAST(json_extract(raw_json,'$.poll.total_voter_count') AS INTEGER),poll_update_id FROM telegram_messages WHERE chat_id=?1 AND message_id=70",(chat,)).await?;
            let row = rows.next().await?.unwrap();
            assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (9, 60));
            drop(rows);
            conn.execute(
                "CREATE TABLE native_personal_word_state(chat_id INTEGER PRIMARY KEY)",
                (),
            )
            .await?;
            assert!(store.pass(&cfg, now).await.is_err());
            Ok(())
        }
    }
}
