//! Bounded, read-only health observations for a selected Native79 database.
//! This does not select a runtime backend or authorize serving. The caller
//! supplies the already selected database and effective instance config.
use super::*;
use crate::{
    db::{turso_native::require_native_definition, turso_time::canonical_pg_timestamp},
    features::jobs::observability::load_native_job_lifecycle_snapshot,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use turso::Connection;

const SCHEMA: &str = include_str!(
    "../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
);
const IDS: &[&str] = &["turso", "queues", "ask", "voice", "moderation", "qr"];
type Sample = (&'static str, HealthStatus, String);

async fn schema(conn: &Connection, tables: &[&str]) -> Result<()> {
    for name in tables {
        let marker = format!("CREATE TABLE {name} (");
        let (_, definition) = SCHEMA
            .split_once(&marker)
            .context("missing health schema definition")?;
        let (definition, _) = definition
            .split_once(";\n")
            .context("unterminated health schema definition")?;
        require_native_definition(conn, "table", name, &format!("{marker}{definition}")).await?;
    }
    Ok(())
}

async fn counts<const N: usize>(
    conn: &Connection,
    sql: &str,
    params: impl turso::IntoParams,
) -> Result<[i64; N]> {
    let mut rows = conn.query(sql, params).await?;
    let row = rows
        .next()
        .await?
        .context("missing native health aggregate")?;
    let mut values = [0; N];
    for (i, value) in values.iter_mut().enumerate() {
        *value = row.get::<i64>(i)?;
        ensure!(*value >= 0, "negative native health aggregate");
    }
    ensure!(
        rows.next().await?.is_none(),
        "multiple native health aggregates"
    );
    Ok(values)
}

async fn ask(conn: &Connection, chat: i64, now: DateTime<Utc>) -> Result<(HealthStatus, String)> {
    schema(conn, &["ask_runs"]).await?;
    let cutoff = canonical_pg_timestamp(
        now.checked_sub_signed(chrono::TimeDelta::hours(1))
            .context("health cutoff overflow")?,
    )?;
    let [done, failed, pending] = counts(conn,
        "select count(*) filter (where status='completed'), count(*) filter (where status='failed'), count(*) filter (where status='delivery_pending') from ask_runs where chat_id=?1 and created_at>?2",
        (chat, cutoff)).await?;
    Ok(ask_summary((done, failed, pending)))
}

async fn voice(conn: &Connection, now: &str) -> Result<(HealthStatus, String)> {
    schema(conn, &["voice_transcription_jobs"]).await?;
    // The existing PG probe is instance-wide, including all persisted chats.
    let [ready, failed, unknown] = counts(conn,
        "select count(*) filter (where status in ('pending','retry_wait') and next_attempt_at<=?1), count(*) filter (where status='failed'), count(*) filter (where status='delivery_unknown') from voice_transcription_jobs",
        (now,)).await?;
    Ok(voice_summary((ready, failed, unknown)))
}

async fn moderation(
    conn: &Connection,
    instance: &str,
    chat: i64,
    now: &str,
) -> Result<(HealthStatus, String)> {
    schema(conn, &["moderation_decision_jobs", "new_user_audit_jobs"]).await?;
    let [decision, new_users] = counts(conn,
        "select (select count(*) from moderation_decision_jobs where instance_id=?1 and status in ('pending','retry_wait') and next_attempt_at<=?3), (select count(*) from new_user_audit_jobs where chat_id=?2 and status in ('pending','retry_wait') and next_attempt_at<=?3)",
        (instance, chat, now)).await?;
    Ok(moderation_summary((decision, new_users)))
}

async fn qr(
    conn: &Connection,
    instance: &str,
    chat: i64,
    now: &str,
) -> Result<(HealthStatus, String)> {
    schema(
        conn,
        &["telegram_qr_scan_jobs", "telegram_url_shadow_refresh_jobs"],
    )
    .await?;
    let [qr, shadow] = counts(conn,
        "select (select count(*) from telegram_qr_scan_jobs where chat_id=?1 and status='pending' and retry_at<=?3), (select count(*) from telegram_url_shadow_refresh_jobs where instance_id=?2 and status='pending' and retry_at<=?3)",
        (chat, instance, now)).await?;
    Ok(qr_summary((qr, shadow)))
}

async fn queues(conn: &Connection, now: DateTime<Utc>) -> Result<(HealthStatus, String)> {
    schema(
        conn,
        &[
            "post_comment_jobs",
            "telegram_message_embeddings_gemma2",
            "post_history_entries",
            "spam_review_requests",
        ],
    )
    .await?;
    Ok(queue_summary(
        load_native_job_lifecycle_snapshot(conn, now).await?,
    ))
}

fn sample(id: &'static str, result: Result<(HealthStatus, String)>) -> Sample {
    let (status, detail) = result.unwrap_or_else(|_| {
        (
            HealthStatus::Unavailable,
            format!("{id} metrics unavailable"),
        )
    });
    (id, status, detail)
}

async fn collect(db: &turso::Database, config: &Config, now: DateTime<Utc>) -> Result<Vec<Sample>> {
    let mut conn = db.connect()?;
    let tx = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    let [one] = counts(&tx, "select 1", ()).await?;
    ensure!(one == 1, "invalid native health probe");
    let cutoff = canonical_pg_timestamp(now)?;
    let chat = config.discussion_chat_id;
    let instance = &config.community.instance.id;
    let samples = vec![
        (
            "turso",
            HealthStatus::Healthy,
            "local database query OK".to_owned(),
        ),
        sample("queues", queues(&tx, now).await),
        sample("ask", ask(&tx, chat, now).await),
        sample("voice", voice(&tx, &cutoff).await),
        sample("moderation", moderation(&tx, instance, chat, &cutoff).await),
        sample("qr", qr(&tx, instance, chat, &cutoff).await),
    ];
    tx.commit().await?;
    Ok(samples)
}

/// A reserved refresh owns the busy flag even before its future is polled.
/// Dropping an in-flight check cannot leave the registry stuck on Checking.
struct NativeRefresh {
    registry: Arc<HealthRegistry>,
    complete: bool,
}

impl NativeRefresh {
    fn reserve(registry: &Arc<HealthRegistry>) -> Option<Self> {
        registry.begin_refresh(IDS).then(|| Self {
            registry: Arc::clone(registry),
            complete: false,
        })
    }

    async fn run(mut self, db: turso::Database, config: Arc<Config>) {
        let started = Instant::now();
        let result =
            tokio::time::timeout(Duration::from_secs(5), collect(&db, &config, Utc::now())).await;
        let ms = Some(milliseconds(started.elapsed()));
        match result {
            Ok(Ok(samples)) => {
                for (id, status, detail) in samples {
                    self.registry.set_check(id, status, detail, ms);
                }
            }
            Ok(Err(_)) => {
                for &id in IDS {
                    self.registry.set_check(
                        id,
                        HealthStatus::Unavailable,
                        "native health snapshot unavailable",
                        ms,
                    );
                }
            }
            Err(_) => {
                for &id in IDS {
                    self.registry.set_check(
                        id,
                        HealthStatus::TimedOut,
                        "native health deadline exceeded",
                        ms,
                    );
                }
            }
        }
        self.complete = true;
    }
}

impl Drop for NativeRefresh {
    fn drop(&mut self) {
        if !self.complete {
            for &id in IDS {
                self.registry.set_check(
                    id,
                    HealthStatus::Unavailable,
                    "native health refresh cancelled",
                    None,
                );
            }
        }
        self.registry.finish_refresh();
    }
}

/// Read-only diagnostics retain the exact database/config and registry
/// used for ordinary native startup. Clones share cooldown and collection.
/// Neither construction nor a healthy sample confers serving permission.
#[derive(Clone)]
#[allow(dead_code)]
pub(crate) struct NativeHealthReader {
    db: turso::Database,
    config: Arc<Config>,
    registry: Arc<HealthRegistry>,
}

#[allow(dead_code)]
impl NativeHealthReader {
    pub(crate) fn new(
        db: turso::Database,
        config: Arc<Config>,
        registry: Arc<HealthRegistry>,
    ) -> Self {
        Self {
            db,
            config,
            registry,
        }
    }
    pub(crate) async fn refresh_once(&self) {
        self.registry
            .refresh_native_once(self.db.clone(), self.config.clone())
            .await;
    }
    pub(crate) fn refresh(&self) {
        self.registry
            .refresh_native(self.db.clone(), self.config.clone());
    }
}

impl HealthRegistry {
    /// Refresh the same operational checks as the PG collector, on the bound
    /// local native database. A healthy sample is not serving/owner readiness.
    /// No new connections to other databases and no provider probe.
    pub fn refresh_native(self: &Arc<Self>, db: turso::Database, config: Arc<Config>) {
        if let Some(refresh) = NativeRefresh::reserve(self) {
            tokio::spawn(refresh.run(db, config));
        }
    }

    /// Await the bounded read-only check as part of the composed background
    /// startup, rather than leaving a detached probe outside its lifetime.
    pub(crate) async fn refresh_native_once(
        self: &Arc<Self>,
        db: turso::Database,
        config: Arc<Config>,
    ) {
        if let Some(refresh) = NativeRefresh::reserve(self) {
            refresh.run(db, config).await;
        }
    }
}

#[cfg(test)]
mod tests;
