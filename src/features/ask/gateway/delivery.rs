//! Versioned delivery intent ledger, deliberately not selected by the legacy
//! handler until the full preview/final/fallback mock gate has passed. A
//! completed gateway claim is non-reclaimable; it is not a delivery receipt.
use anyhow::{Result, ensure};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PreviewMode {
    PublicEdit,
    PrivateDraft,
}
impl PreviewMode {
    fn sql(self) -> &'static str {
        match self {
            Self::PublicEdit => "public_edit",
            Self::PrivateDraft => "private_draft",
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PreviewReceipt {
    PrivateAcknowledged,
    PublicAddressable(i32),
    AcceptedWithoutId,
    Unknown,
    Rejected,
    NotAttempted,
}
impl PreviewReceipt {
    fn sql(self) -> Result<(&'static str, Option<i32>)> {
        Ok(match self {
            Self::PrivateAcknowledged => ("private_acknowledged", None),
            Self::PublicAddressable(id) => {
                ensure!(id > 0, "preview receipt requires positive ID");
                ("public_addressable", Some(id))
            }
            Self::AcceptedWithoutId => ("accepted_without_id", None),
            Self::Unknown => ("unknown", None),
            Self::Rejected => ("rejected", None),
            Self::NotAttempted => ("not_attempted", None),
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Attempt {
    Rich,
    Fallback,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Receipt {
    Confirmed(i32),
    AcceptedWithoutId,
    Unknown,
    Rejected,
    NotAttempted,
}
impl Receipt {
    fn sql(self) -> Result<(&'static str, Option<i32>, Option<&'static str>)> {
        Ok(match self {
            Self::Confirmed(id) => {
                ensure!(id > 0, "confirmed delivery requires positive Telegram ID");
                ("confirmed", Some(id), None)
            }
            Self::AcceptedWithoutId => ("accepted_without_id", None, Some("unknown")),
            Self::Unknown => ("unknown", None, Some("unknown")),
            Self::Rejected => ("rejected", None, Some("rejected")),
            Self::NotAttempted => ("not_attempted", None, Some("not_attempted")),
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AuditTarget {
    Answer(i64),
    Failure(Option<i64>),
}
impl AuditTarget {
    fn sql(self) -> Result<(Option<i64>, &'static str, &'static str)> {
        let (id, prior, done) = match self {
            Self::Answer(id) => (Some(id), "delivery_pending", "completed"),
            Self::Failure(id) => (id, "failed", "failed"),
        };
        ensure!(id.is_none_or(|id| id > 0), "invalid Ask audit ID");
        Ok((id, prior, done))
    }
}
/// Construct only from an already-admitted actor and exact live gateway claim.
#[derive(Clone, Debug)]
pub(crate) struct Key {
    pub instance: String,
    pub chat: i64,
    pub command: i32,
    pub token: Uuid,
    pub actor: i64,
}
impl Key {
    fn verify(&self) -> Result<()> {
        ensure!(
            !self.instance.is_empty() && self.actor > 0 && self.chat != 0,
            "invalid gateway delivery key"
        );
        Ok(())
    }
}

const FINAL_PREVIEW_ADMISSION: &str =
    "preview_state IN ('public_addressable','private_acknowledged','rejected','not_attempted')";
const KEY: &str =
    "instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5";

/// Fence before *any* preview I/O. Both the historic allocator and claimant
/// see the terminal completed_at of this row, including after process death.
/// No receipt is created by this transaction: the state is `sending`.
pub(crate) async fn pg_begin_preview(pool: &PgPool, key: &Key, mode: PreviewMode) -> Result<bool> {
    key.verify()?;
    let mut tx = pool.begin().await?;
    let changed=sqlx::query("UPDATE ask_gateway_invocations SET completed_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND completed_at IS NULL AND lease_until>now()")
        .bind(&key.instance).bind(key.chat).bind(key.command).bind(key.token).execute(&mut *tx).await?.rows_affected();
    if changed == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    ensure!(changed == 1, "ambiguous preview claim");
    sqlx::query("INSERT INTO ask_gateway_delivery(instance_id,chat_id,message_id,claim_token,requester_user_id,preview_mode,preview_state,preview_started_at) VALUES($1,$2,$3,$4,$5,$6,'sending',now())")
        .bind(&key.instance).bind(key.chat).bind(key.command).bind(key.token).bind(key.actor).bind(mode.sql()).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}
pub(crate) async fn pg_preview_receipt(
    pool: &PgPool,
    key: &Key,
    receipt: PreviewReceipt,
) -> Result<bool> {
    key.verify()?;
    let (state, id) = receipt.sql()?;
    let sql = "UPDATE ask_gateway_delivery SET preview_state=$6,preview_message_id=$7,preview_finished_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND preview_state='sending'";
    Ok(sqlx::query(sql)
        .bind(&key.instance)
        .bind(key.chat)
        .bind(key.command)
        .bind(key.token)
        .bind(key.actor)
        .bind(state)
        .bind(id)
        .execute(pool)
        .await?
        .rows_affected()
        == 1)
}
/// Renewal only for the exact owner of the deferred terminal marker, while
/// preparing a final send (never extends an already-finalized ledger).
pub(crate) async fn pg_renew_preview(pool: &PgPool, key: &Key) -> Result<bool> {
    key.verify()?;
    Ok(sqlx::query("UPDATE ask_gateway_invocations g SET lease_until=now()+interval '15 minutes' WHERE g.instance_id=$1 AND g.chat_id=$2 AND g.message_id=$3 AND g.claim_token=$4 AND completed_at IS NOT NULL AND lease_until>now() AND EXISTS(SELECT 1 FROM ask_gateway_delivery d WHERE d.instance_id=g.instance_id AND d.chat_id=g.chat_id AND d.message_id=g.message_id AND d.claim_token=g.claim_token AND d.requester_user_id=$5 AND d.rich_state IS NULL AND d.preview_state IN ('sending','private_acknowledged','public_addressable','rejected','not_attempted'))")
        .bind(&key.instance).bind(key.chat).bind(key.command).bind(key.token).bind(key.actor).execute(pool).await?.rows_affected()==1)
}
/// Atomically bind exact admitted command, actor, claim and audit to final
/// intent. Never write `completed`/delivered before an actual positive ack.
pub(crate) async fn pg_begin_rich(pool: &PgPool, key: &Key, audit: AuditTarget) -> Result<bool> {
    key.verify()?;
    let (run, prior, done) = audit.sql()?;
    let mut tx = pool.begin().await?;
    let sql = "UPDATE ask_gateway_delivery d SET ask_run_id=$6,answer_status=$7,rich_state='sending',rich_started_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND rich_state IS NULL AND preview_state IN ('public_addressable','private_acknowledged','rejected','not_attempted') AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=d.instance_id AND g.chat_id=d.chat_id AND g.message_id=d.message_id AND g.claim_token=d.claim_token AND g.completed_at IS NOT NULL AND g.lease_until>now())";
    let n = sqlx::query(sql)
        .bind(&key.instance)
        .bind(key.chat)
        .bind(key.command)
        .bind(key.token)
        .bind(key.actor)
        .bind(run)
        .bind(done)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if n == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    if let Some(run) = run {
        let n=sqlx::query("UPDATE ask_runs SET delivery_outcome='delivery_started',delivery_certainty=NULL WHERE id=$1 AND chat_id=$2 AND command_message_id=$3 AND requester_user_id=$4 AND status=$5 AND delivery_outcome IS NULL").bind(run).bind(key.chat).bind(key.command).bind(key.actor).bind(prior).execute(&mut *tx).await?.rows_affected();
        ensure!(n == 1, "Ask audit/claim mismatch");
    }
    tx.commit().await?;
    Ok(true)
}
/// Only a positive known non-delivery of the rich attempt permits the single
/// fallback attempt. Both attempt states remain durable and inspectable.
pub(crate) async fn pg_begin_fallback(pool: &PgPool, key: &Key) -> Result<bool> {
    key.verify()?;
    let mut tx = pool.begin().await?;
    let sql = "UPDATE ask_gateway_delivery d SET fallback_state='sending',fallback_started_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND rich_state IN ('rejected','not_attempted') AND fallback_state IS NULL AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=d.instance_id AND g.chat_id=d.chat_id AND g.message_id=d.message_id AND g.claim_token=d.claim_token AND g.lease_until>now()) RETURNING ask_run_id";
    let row = sqlx::query_scalar::<_, Option<i64>>(sql)
        .bind(&key.instance)
        .bind(key.chat)
        .bind(key.command)
        .bind(key.token)
        .bind(key.actor)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(run) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    if let Some(run) = run {
        let n=sqlx::query("UPDATE ask_runs SET delivery_outcome='fallback_delivery_started',delivery_certainty=NULL WHERE id=$1 AND chat_id=$2 AND command_message_id=$3 AND requester_user_id=$4 AND delivery_outcome IN ('rich_rejected','rich_not_attempted')").bind(run).bind(key.chat).bind(key.command).bind(key.actor).execute(&mut *tx).await?.rows_affected();
        ensure!(n == 1, "fallback audit mismatch");
    }
    tx.commit().await?;
    Ok(true)
}
/// Complete only the exact attempt still `sending`. Audit and receipt share
/// one transaction. A positive ack may also need archive reconciliation.
pub(crate) async fn pg_receipt(
    pool: &PgPool,
    key: &Key,
    attempt: Attempt,
    receipt: Receipt,
    archive_committed: bool,
) -> Result<bool> {
    key.verify()?;
    let (state, id, certainty) = receipt.sql()?;
    let mut tx = pool.begin().await?;
    let sql = match attempt {
        Attempt::Rich => {
            "UPDATE ask_gateway_delivery SET rich_state=$6,rich_message_id=$7,rich_finished_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND rich_state='sending' RETURNING ask_run_id,answer_status"
        }
        Attempt::Fallback => {
            "UPDATE ask_gateway_delivery SET fallback_state=$6,fallback_message_id=$7,fallback_finished_at=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND fallback_state='sending' RETURNING ask_run_id,answer_status"
        }
    };
    let row = sqlx::query_as::<_, (Option<i64>, String)>(sql)
        .bind(&key.instance)
        .bind(key.chat)
        .bind(key.command)
        .bind(key.token)
        .bind(key.actor)
        .bind(state)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((run, answer_status)) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    let (status, outcome) = audit_receipt(attempt, receipt, &answer_status, archive_committed);
    if let Some(run) = run {
        let n=sqlx::query("UPDATE ask_runs SET status=$5,delivery_outcome=$6,delivery_certainty=$7,completed_at=now() WHERE id=$1 AND chat_id=$2 AND command_message_id=$3 AND requester_user_id=$4 AND delivery_outcome=$8").bind(run).bind(key.chat).bind(key.command).bind(key.actor).bind(status).bind(outcome).bind(certainty).bind(match attempt {Attempt::Rich=>"delivery_started",Attempt::Fallback=>"fallback_delivery_started"}).execute(&mut *tx).await?.rows_affected();
        ensure!(n == 1, "Ask receipt audit mismatch");
    }
    tx.commit().await?;
    Ok(true)
}
fn audit_receipt<'a>(
    attempt: Attempt,
    receipt: Receipt,
    answer_status: &'a str,
    archive_committed: bool,
) -> (&'a str, &'static str) {
    match receipt {
        Receipt::Confirmed(_) => (
            answer_status,
            if !archive_committed {
                "delivered_archive_failed"
            } else {
                match (attempt, answer_status) {
                    (Attempt::Rich, "failed") => "failure_message_delivered",
                    (Attempt::Rich, _) => "rich_delivered",
                    (Attempt::Fallback, _) => "fallback_delivered",
                }
            },
        ),
        Receipt::AcceptedWithoutId => ("failed", "accepted_without_id"),
        Receipt::Unknown => (
            "failed",
            match attempt {
                Attempt::Rich => "rich_delivery_unknown",
                Attempt::Fallback => "fallback_delivery_unknown",
            },
        ),
        Receipt::Rejected => (
            "failed",
            match attempt {
                Attempt::Rich => "rich_rejected",
                Attempt::Fallback => "fallback_rejected",
            },
        ),
        Receipt::NotAttempted => (
            "failed",
            match attempt {
                Attempt::Rich => "rich_not_attempted",
                Attempt::Fallback => "fallback_not_attempted",
            },
        ),
    }
}

#[cfg(feature = "turso-ops")]
pub(crate) mod native;

/// Explicit expired-intent reconciliation. The original gateway remains
/// non-reclaimable. Nothing here performs Telegram I/O or infers acceptance.
pub(crate) async fn pg_reconcile_expired(pool: &PgPool, key: &Key) -> Result<bool> {
    key.verify()?;
    let mut tx = pool.begin().await?;
    let sql = "UPDATE ask_gateway_delivery d SET preview_finished_at=CASE WHEN preview_state='sending' THEN now() ELSE preview_finished_at END,preview_state=CASE WHEN preview_state='sending' THEN 'unknown' ELSE preview_state END,rich_finished_at=CASE WHEN rich_state='sending' THEN now() ELSE rich_finished_at END,rich_state=CASE WHEN rich_state='sending' THEN 'unknown' ELSE rich_state END,fallback_finished_at=CASE WHEN fallback_state='sending' THEN now() ELSE fallback_finished_at END,fallback_state=CASE WHEN fallback_state='sending' THEN 'unknown' ELSE fallback_state END WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3 AND claim_token=$4 AND requester_user_id=$5 AND (preview_state='sending' OR rich_state='sending' OR fallback_state='sending') AND EXISTS(SELECT 1 FROM ask_gateway_invocations g WHERE g.instance_id=d.instance_id AND g.chat_id=d.chat_id AND g.message_id=d.message_id AND g.claim_token=d.claim_token AND g.completed_at IS NOT NULL AND g.lease_until<=now()) RETURNING ask_run_id,rich_state,fallback_state";
    let row = sqlx::query_as::<_, (Option<i64>, Option<String>, Option<String>)>(sql)
        .bind(&key.instance)
        .bind(key.chat)
        .bind(key.command)
        .bind(key.token)
        .bind(key.actor)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((run, rich, fallback)) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    if let Some(run) = run {
        let outcome = if fallback.as_deref() == Some("unknown") {
            "fallback_delivery_unknown"
        } else {
            ensure!(
                rich.as_deref() == Some("unknown"),
                "unexpected final reconciliation"
            );
            "rich_delivery_unknown"
        };
        let n=sqlx::query("UPDATE ask_runs SET status='failed',delivery_outcome=$5,delivery_certainty='unknown',completed_at=now() WHERE id=$1 AND chat_id=$2 AND command_message_id=$3 AND requester_user_id=$4").bind(run).bind(key.chat).bind(key.command).bind(key.actor).bind(outcome).execute(&mut *tx).await?.rows_affected();
        ensure!(n == 1, "reconciliation audit mismatch");
    }
    tx.commit().await?;
    Ok(true)
}

#[cfg(all(test, feature = "turso-ops"))]
mod tests {
    use super::*;
    use crate::features::ask::{gateway, repo, types::AskRunStatus};
    use chrono::{TimeDelta, Utc};
    #[tokio::test]
    #[ignore = "requires fresh synthetic migrated PG16 loopback ask_worker_fixture; no Telegram or external provider"]
    async fn pg_native_delivery_intent_oracle() -> Result<()> {
        let dsn = std::env::var("TEST_ASK_WORKER_ADMIN_URL")?;
        let parsed = url::Url::parse(&dsn)?;
        ensure!(
            parsed.host_str() == Some("127.0.0.1") && parsed.path() == "/ask_worker_fixture",
            "not disposable fixture"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await?;
        ensure!(
            sqlx::query_scalar::<_, String>("SELECT current_database()")
                .fetch_one(&pool)
                .await?
                == "ask_worker_fixture",
            "wrong DB"
        );
        sqlx::raw_sql(include_str!(
            "../../../../migrations/20261222190000_ask_gateway_delivery_fence.sql"
        ))
        .execute(&pool)
        .await?;
        let temp = tempfile::tempdir()?;
        let db = turso::Builder::new_local(temp.path().join("native.db").to_str().unwrap())
            .build()
            .await?;
        let c = db.connect()?;
        for ddl in [
            gateway::embedded::GATEWAY_DDL,
            gateway::embedded::GATEWAY_INDEX,
            crate::features::ask::notes::embedded::ASK_RUNS_DDL,
            crate::features::ask::notes::embedded::ASK_RUNS_INDEX,
            crate::features::ask::repo::embedded::ASK_TOOL_CALLS_DDL,
            crate::features::ask::repo::embedded::ASK_TOOL_CALLS_INDEX,
            include_str!(
                "../../../../tools/turso-migration/real-schema/ask_delivery_fence_native.sql"
            ),
        ] {
            c.execute(ddl, ()).await?;
        }
        let instance = format!("fence-{}", Uuid::new_v4());
        let chat = -1002;
        let actor = 710001;
        let stamp = Utc::now();
        let native_gateway = gateway::embedded::TursoAskGateway::from_database(
            db.clone(),
            &instance,
            chat,
            move || stamp,
        )
        .await?;
        let native = native::NativeDelivery::new(db.clone()).await?;
        let native_audit = repo::embedded::TursoAskAudit::from_database(
            db.clone(),
            chat,
            actor,
            repo::embedded::AuditIdentityFloors {
                ask_runs: 0,
                tool_calls: 0,
            },
            move || stamp,
        )
        .await?;

        for (command, preview, receipt, expected_fallback) in [
            (720001, PreviewReceipt::AcceptedWithoutId, None, false),
            (
                720002,
                PreviewReceipt::PublicAddressable(720003),
                Some(Receipt::Confirmed(720003)),
                false,
            ),
            (
                720004,
                PreviewReceipt::PublicAddressable(720005),
                Some(Receipt::Unknown),
                false,
            ),
            (
                720006,
                PreviewReceipt::PrivateAcknowledged,
                Some(Receipt::Rejected),
                true,
            ),
        ] {
            let pg = Key {
                instance: instance.clone(),
                chat,
                command,
                token: gateway::claim_update(&pool, &instance, chat, command)
                    .await?
                    .unwrap(),
                actor,
            };
            let n = Key {
                token: native_gateway.claim_update(command).await?.unwrap(),
                ..pg.clone()
            };
            let mode = if preview == PreviewReceipt::PrivateAcknowledged {
                PreviewMode::PrivateDraft
            } else {
                PreviewMode::PublicEdit
            };
            assert!(pg_begin_preview(&pool, &pg, mode).await?);
            assert!(native.begin_preview(&n, mode, stamp).await?);
            assert!(!pg_begin_preview(&pool, &pg, mode).await?);
            assert!(!native.begin_preview(&n, mode, stamp).await?);
            assert!(pg_preview_receipt(&pool, &pg, preview).await?);
            assert!(native.preview_receipt(&n, preview, stamp).await?);
            let pgrun = repo::create_run(
                &pool,
                repo::CreateAskRunParams {
                    chat_id: chat,
                    command_message_id: command,
                    requester_user_id: actor,
                    question: "synthetic",
                    reply_to_message_id: None,
                    provider: "fixture",
                    model: None,
                },
            )
            .await?;
            repo::finish_run(
                &pool,
                pgrun,
                AskRunStatus::DeliveryPending,
                Some("synthetic"),
                repo::RenderAudit::default(),
                None,
            )
            .await?;
            let nr = native_audit
                .create_run(repo::CreateAskRunParams {
                    chat_id: chat,
                    command_message_id: command,
                    requester_user_id: actor,
                    question: "synthetic",
                    reply_to_message_id: None,
                    provider: "fixture",
                    model: None,
                })
                .await?;
            native_audit
                .finish_run(
                    nr,
                    AskRunStatus::DeliveryPending,
                    Some("synthetic"),
                    repo::RenderAudit::default(),
                    None,
                )
                .await?;
            let p = pg_begin_rich(&pool, &pg, AuditTarget::Answer(pgrun)).await?;
            let t = native
                .begin_rich(&n, AuditTarget::Answer(nr), stamp)
                .await?;
            assert_eq!(p, receipt.is_some());
            assert_eq!(p, t);
            if let Some(receipt) = receipt {
                assert!(pg_receipt(&pool, &pg, Attempt::Rich, receipt, true).await?);
                assert!(
                    native
                        .receipt(&n, Attempt::Rich, receipt, true, stamp)
                        .await?
                );
                assert!(!pg_receipt(&pool, &pg, Attempt::Rich, Receipt::Confirmed(1), true).await?);
                assert!(
                    !native
                        .receipt(&n, Attempt::Rich, Receipt::Confirmed(1), true, stamp)
                        .await?
                );
            }
            assert_eq!(pg_begin_fallback(&pool, &pg).await?, expected_fallback);
            assert_eq!(native.begin_fallback(&n, stamp).await?, expected_fallback);
            if expected_fallback {
                assert!(
                    pg_receipt(
                        &pool,
                        &pg,
                        Attempt::Fallback,
                        Receipt::Confirmed(720007),
                        true
                    )
                    .await?
                );
                assert!(
                    native
                        .receipt(
                            &n,
                            Attempt::Fallback,
                            Receipt::Confirmed(720007),
                            true,
                            stamp
                        )
                        .await?
                );
            }
            assert!(
                gateway::claim_update(&pool, &instance, chat, command)
                    .await?
                    .is_none()
            );
            assert!(native_gateway.claim_update(command).await?.is_none());
            let observed=sqlx::query_as::<_,(String,Option<String>,Option<String>)>("SELECT preview_state,rich_state,fallback_state FROM ask_gateway_delivery WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3").bind(&instance).bind(chat).bind(command).fetch_one(&pool).await?;
            let mut rows=c.query("SELECT preview_state,rich_state,fallback_state FROM ask_gateway_delivery WHERE instance_id=?1 AND chat_id=?2 AND message_id=?3",turso::params![instance.as_str(),chat,i64::from(command)]).await?;
            let row = rows.next().await?.unwrap();
            assert_eq!(observed, (row.get(0)?, row.get(1)?, row.get(2)?));
            drop(rows);
        }
        // Crash before preview receipt; terminal marker survives expiry and is
        // reconciled to explicit uncertainty, never reclaimable.
        let command = 720009;
        let pg = Key {
            instance: instance.clone(),
            chat,
            command,
            token: gateway::claim_update(&pool, &instance, chat, command)
                .await?
                .unwrap(),
            actor,
        };
        let n = Key {
            token: native_gateway.claim_update(command).await?.unwrap(),
            ..pg.clone()
        };
        assert!(pg_begin_preview(&pool, &pg, PreviewMode::PublicEdit).await?);
        assert!(
            native
                .begin_preview(&n, PreviewMode::PublicEdit, stamp)
                .await?
        );
        assert!(!pg_reconcile_expired(&pool, &pg).await?);
        assert!(!native.reconcile_expired(&n, stamp).await?);
        sqlx::query("UPDATE ask_gateway_invocations SET lease_until=now() WHERE instance_id=$1 AND chat_id=$2 AND message_id=$3").bind(&instance).bind(chat).bind(command).execute(&pool).await?;
        assert!(pg_reconcile_expired(&pool, &pg).await?);
        assert!(
            native
                .reconcile_expired(&n, stamp + TimeDelta::minutes(16))
                .await?
        );
        assert!(
            gateway::claim_update(&pool, &instance, chat, command)
                .await?
                .is_none()
        );
        assert!(native_gateway.claim_update(command).await?.is_none());
        Ok(())
    }
}

/// Bind all operations to the same admitted gateway actor and revision. The
/// production selector intentionally has no config switch; callers may bind
/// this only in an explicitly qualified local stage.
#[derive(Clone)]
pub(crate) struct Session {
    store: Store,
    key: Key,
}
#[derive(Clone)]
enum Store {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Native(std::sync::Arc<native::NativeDelivery>),
}
impl Session {
    pub(crate) async fn postgres(pool: &PgPool, key: Key) -> Result<Self> {
        key.verify()?;
        ensure!(
            sqlx::query_scalar::<_, bool>(
                "SELECT to_regclass('public.ask_gateway_delivery') IS NOT NULL"
            )
            .fetch_one(pool)
            .await?,
            "Ask delivery revision is not installed"
        );
        Ok(Self {
            store: Store::Postgres(pool.clone()),
            key,
        })
    }
    #[cfg(feature = "turso-ops")]
    pub(crate) async fn native(db: turso::Database, key: Key) -> Result<Self> {
        key.verify()?;
        Ok(Self {
            store: Store::Native(std::sync::Arc::new(native::NativeDelivery::new(db).await?)),
            key,
        })
    }
    pub(crate) async fn begin_preview(&self, mode: PreviewMode) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_begin_preview(pool, &self.key, mode).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => {
                repo.begin_preview(&self.key, mode, chrono::Utc::now())
                    .await
            }
        }
    }
    pub(crate) async fn preview_receipt(&self, receipt: PreviewReceipt) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_preview_receipt(pool, &self.key, receipt).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => {
                repo.preview_receipt(&self.key, receipt, chrono::Utc::now())
                    .await
            }
        }
    }
    pub(crate) async fn renew_preview(&self) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_renew_preview(pool, &self.key).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => repo.renew_preview(&self.key, chrono::Utc::now()).await,
        }
    }
    pub(crate) async fn begin_rich(&self, audit: AuditTarget) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_begin_rich(pool, &self.key, audit).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => repo.begin_rich(&self.key, audit, chrono::Utc::now()).await,
        }
    }
    pub(crate) async fn begin_fallback(&self) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_begin_fallback(pool, &self.key).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => repo.begin_fallback(&self.key, chrono::Utc::now()).await,
        }
    }
    pub(crate) async fn receipt(
        &self,
        attempt: Attempt,
        receipt: Receipt,
        archive_committed: bool,
    ) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => {
                pg_receipt(pool, &self.key, attempt, receipt, archive_committed).await
            }
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => {
                repo.receipt(
                    &self.key,
                    attempt,
                    receipt,
                    archive_committed,
                    chrono::Utc::now(),
                )
                .await
            }
        }
    }
    pub(crate) async fn reconcile_expired(&self) -> Result<bool> {
        match &self.store {
            Store::Postgres(pool) => pg_reconcile_expired(pool, &self.key).await,
            #[cfg(feature = "turso-ops")]
            Store::Native(repo) => repo.reconcile_expired(&self.key, chrono::Utc::now()).await,
        }
    }
}
