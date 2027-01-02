//! Explicit staged native worker repository over the same archive file.
//! No provider/download/worker scheduling is enabled here. The QR result
//! and its real downstream shadow-refresh enqueue commit atomically.
use super::*;
use crate::db::url_evidence::{
    MAX_URL_SHADOW_REFRESH_ATTEMPTS, QrScanJob, QrUrlEvidence, URL_EVIDENCE_PARSER_VERSION,
    UrlShadowRefreshJob, qr_media_candidate,
};

#[cfg(all(test, feature = "moderation"))]
pub(super) mod shadow_materialization_fixture;

fn now_micros() -> anyhow::Result<DateTime<Utc>> {
    DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
        .context("invalid native worker timestamp")
}
fn after(now: DateTime<Utc>, seconds: i64) -> anyhow::Result<String> {
    let next = now
        .checked_add_signed(chrono::Duration::seconds(seconds))
        .context("native worker deadline overflow")?;
    Ok(time_text(next))
}

fn validate_shadow_instance(instance_id: &str) -> anyhow::Result<()> {
    ensure!(
        (1..=96).contains(&instance_id.chars().count()),
        "invalid native shadow refresh instance"
    );
    Ok(())
}

fn validate_shadow_identity(
    id: i64,
    user: i64,
    revision: &str,
    attempts: i32,
    generation: i32,
) -> anyhow::Result<()> {
    ensure!(
        id > 0
            && user > 0
            && revision.len() == 64
            && revision.bytes().all(|b| b.is_ascii_hexdigit())
            && attempts >= 0
            && generation >= 0,
        "invalid native shadow queue identity"
    );
    Ok(())
}

/// The exact PG timestamps are typed. The native stage uses canonical UTC
/// text ordering and must not silently skip a malformed imported due/lease
/// value. This is a conservative scoped staged precondition, not a new
/// production scan or a global owner admission rule.
async fn validate_shadow_queue_scope(
    conn: &Connection,
    instance_id: &str,
    chat_id: i64,
) -> anyhow::Result<()> {
    let mut rows = conn.query("SELECT id,telegram_user_id,evidence_revision,attempts,lease_generation,retry_at,created_at,updated_at,lease_expires_at FROM telegram_url_shadow_refresh_jobs WHERE instance_id=?1 AND chat_id=?2", (instance_id, chat_id)).await?;
    while let Some(row) = rows.next().await? {
        validate_shadow_identity(
            row.get::<i64>(0)?,
            row.get::<i64>(1)?,
            &row.get::<String>(2)?,
            i32::try_from(row.get::<i64>(3)?)?,
            i32::try_from(row.get::<i64>(4)?)?,
        )?;
        for col in 5..=7 {
            parse_time(&row.get::<String>(col)?)?;
        }
        if let Some(value) = row.get::<Option<String>>(8)? {
            parse_time(&value)?;
        }
    }
    Ok(())
}

/// Source-backed first input of the real PG URL-shadow refresh. The PG
/// grouping always has a nonempty target array (inner join, nonnull hash),
/// and returns its first group ordered by created_at DESC, message_id DESC.
/// Read within the caller's existing owner transaction, never a proof that
/// the other relationship/context inputs are materialized or that a job
/// may be acknowledged. `now` is the same transaction cutoff used by a
/// future complete source loader.
// Keep the read kernel available in the private data layer. The validated
// repository wrapper and materialization/queue mutation remain test-only.
#[cfg(feature = "moderation")]
#[allow(dead_code)] // Future qualified same-owner caller, not selected at startup.
pub(super) async fn latest_shadow_link_evidence(
    conn: &Connection,
    chat_id: i64,
    user_id: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<(i32, Option<String>)>> {
    ensure!(user_id > 0, "invalid native URL shadow source user");
    let cutoff = now
        .checked_sub_signed(chrono::Duration::hours(24))
        .context("native URL shadow cutoff overflow")?;
    // Validate typed native time before lexical comparisons can silently
    // exclude malformed imported rows. Only the exact qualifying source
    // relation and current evidence parser version are scanned.
    let mut candidates = conn.query("SELECT message.message_id,message.text,message.created_at FROM telegram_messages message WHERE message.chat_id=?1 AND message.user_id=?2 AND message.source_channel_id IS NULL AND EXISTS (SELECT 1 FROM telegram_message_url_evidence evidence WHERE evidence.chat_id=message.chat_id AND evidence.message_id=message.message_id AND evidence.parser_version=?3 AND evidence.kind='url')",(chat_id,user_id,i64::from(URL_EVIDENCE_PARSER_VERSION))).await?;
    let mut latest: Option<(DateTime<Utc>, i32, Option<String>)> = None;
    while let Some(row) = candidates.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?)?;
        let created = parse_time(&row.get::<String>(2)?)?;
        if created < cutoff {
            continue;
        }
        if latest
            .as_ref()
            .is_none_or(|(time, message_id, _)| (created, id) > (*time, *message_id))
        {
            latest = Some((created, id, row.get::<Option<String>>(1)?));
        }
    }
    drop(candidates);
    let Some((_, message_id, text)) = latest else {
        return Ok(None);
    };
    let mut rows = conn.query("SELECT target_sha256 FROM telegram_message_url_evidence WHERE chat_id=?1 AND message_id=?2 AND parser_version=?3 AND kind='url' ORDER BY source,item_index",(chat_id,i64::from(message_id),i64::from(URL_EVIDENCE_PARSER_VERSION))).await?;
    let mut targets = Vec::new();
    while let Some(row) = rows.next().await? {
        let digest = row.get::<String>(0)?;
        ensure!(
            digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid native URL evidence digest"
        );
        targets.push(digest);
    }
    ensure!(
        !targets.is_empty(),
        "native URL shadow source changed within transaction"
    );
    Ok(Some((
        message_id,
        Some(crate::features::new_user_analysis::link_target_fingerprint(
            text.as_deref(),
            targets,
        )),
    )))
}

/// A diagnostic projection of the current held source snapshot, not an
/// observation receipt, write permission, or moderation action.
#[cfg(feature = "moderation")]
#[allow(dead_code)] // Not yet selected by the native runtime; tested through the real PG projection.
pub(crate) struct NativeLinkShadowProjection {
    pub(crate) observation: crate::features::new_user_analysis::LinkShadowObservation,
    pub(crate) relationships: serde_json::Value,
}

#[cfg(feature = "moderation")]
async fn read_link_shadow_on(
    conn: &Connection,
    config: &Config,
    chat: i64,
    user: i64,
    feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    now: DateTime<Utc>,
) -> anyhow::Result<NativeLinkShadowProjection> {
    use crate::features::new_user_analysis::{
        project_link_shadow_observation, shadow_context_native,
    };
    // Both source loaders verify their exact inputs and do not accept a
    // caller-provided feature vector. Read the fingerprint only after the
    // message/evidence layouts have been verified in this same transaction.
    let relationships = crate::features::url_relations::native_link_relationship_summary_on(
        conn, now, config, chat, user, feed,
    )
    .await?;
    let promotional = shadow_context_native::native_inputs(conn, chat, user, now)
        .await?
        .is_some_and(|p| p.promotional_content());
    let latest = latest_shadow_link_evidence(conn, chat, user, now).await?;
    let observation = project_link_shadow_observation(&latest, &relationships, promotional)?;
    Ok(NativeLinkShadowProjection {
        observation,
        relationships,
    })
}

/// The independent test-stage writer retains its entire existing admission,
/// receipt, lease and transaction boundary. Only its read projection is shared.
#[cfg(all(test, feature = "moderation"))]
async fn materialize_link_shadow_in_transaction(
    conn: &Connection,
    config: &Config,
    chat: i64,
    user: i64,
    feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let NativeLinkShadowProjection {
        observation: projected,
        relationships,
    } = read_link_shadow_on(conn, config, chat, user, feed, now).await?;
    let evidence = serde_json::to_string(
        &serde_json::json!({"relationships":relationships,"analysis":projected.analysis}),
    )?;
    let timestamp = time_text(now);
    let changed=conn.execute("INSERT INTO telegram_url_shadow_observations(chat_id,telegram_user_id,source_fingerprint,observed_at,shadow_score,evidence) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET source_fingerprint=excluded.source_fingerprint,observed_at=excluded.observed_at,shadow_score=excluded.shadow_score,evidence=excluded.evidence",(chat,user,projected.source_fingerprint,timestamp.as_str(),i64::from(projected.shadow_score),evidence)).await?;
    ensure!(changed == 1, "shadow observation upsert failed");
    Ok(())
}

/// Shared exact claimed-job fence. Call only while holding admitted owner
/// transaction after validating its full scope/typed token. The historical
/// evidence_revision is a wakeup key, not the current source fingerprint.
#[cfg(all(test, feature = "moderation"))]
async fn require_current_shadow_lease_in_transaction(
    conn: &Connection,
    job: &UrlShadowRefreshJob,
) -> anyhow::Result<()> {
    let mut lease=conn.query("SELECT 1 FROM telegram_url_shadow_refresh_jobs WHERE id=?1 AND instance_id=?2 AND chat_id=?3 AND telegram_user_id=?4 AND evidence_revision=?5 AND attempts=?6 AND lease_generation=?7 AND status='leased'",params_from_iter(vec![Value::Integer(job.id),text_value(&job.instance_id),Value::Integer(job.chat_id),Value::Integer(job.telegram_user_id),text_value(&job.evidence_revision),Value::Integer(i64::from(job.attempts)),Value::Integer(i64::from(job.lease_generation))])).await?;
    ensure!(
        lease.next().await?.is_some() && lease.next().await?.is_none(),
        "URL shadow refresh lease was superseded"
    );
    Ok(())
}

/// No direct refresh invokes this CAS. It must follow a successful current
/// source observation upsert in the same transaction, before commit.
#[cfg(all(test, feature = "moderation"))]
async fn complete_shadow_lease_in_transaction(
    conn: &Connection,
    job: &UrlShadowRefreshJob,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let timestamp = time_text(now);
    let changed=conn.execute("UPDATE telegram_url_shadow_refresh_jobs SET status='completed',error_kind=NULL,lease_expires_at=NULL,updated_at=?8 WHERE id=?1 AND instance_id=?2 AND chat_id=?3 AND telegram_user_id=?4 AND evidence_revision=?5 AND attempts=?6 AND lease_generation=?7 AND status='leased'",params_from_iter(vec![Value::Integer(job.id),text_value(&job.instance_id),Value::Integer(job.chat_id),Value::Integer(job.telegram_user_id),text_value(&job.evidence_revision),Value::Integer(i64::from(job.attempts)),Value::Integer(i64::from(job.lease_generation)),text_value(&timestamp)])).await?;
    ensure!(changed == 1, "URL shadow refresh lease was superseded");
    Ok(())
}

#[allow(dead_code)] // Not selected by app startup. Staged repository + tests only.
impl TursoArchiveRepository {
    /// Narrow source census for a future complete same-owner materializer.
    /// The caller cannot supply an evidence payload or a cutoff. No queue
    /// status or observation is changed by this read.
    #[cfg(all(test, feature = "moderation"))]
    pub(crate) async fn staged_latest_shadow_link_evidence(
        &self,
        telegram_user_id: i64,
    ) -> anyhow::Result<Option<(i32, Option<String>)>> {
        self.require_qr_worker()?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            gate.require_audited_shadow_scope_for_test(self.chat_id)?;
            gate.require_writer_tables(
                &tx,
                &["telegram_messages", "telegram_message_url_evidence"],
            )
            .await?;
        }
        let value =
            latest_shadow_link_evidence(&tx, self.chat_id, telegram_user_id, now_micros()?).await?;
        tx.rollback().await?;
        Ok(value)
    }

    /// Second actual source input, using the existing scoped owner and one
    /// read transaction for every relation/alias/label/feed source fact.
    #[cfg(all(test, feature = "moderation"))]
    pub(crate) async fn staged_shadow_relationship_summary(
        &self,
        config: &Config,
        telegram_user_id: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    ) -> anyhow::Result<serde_json::Value> {
        self.require_qr_worker()?;
        ensure!(
            config.chat_by_id(self.chat_id).is_some(),
            "unconfigured native relationship chat"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            let value =
                crate::features::url_relations::staged_revision_link_relationship_summary_for_test(
                    &tx,
                    now_micros()?,
                    config,
                    self.chat_id,
                    telegram_user_id,
                    feed,
                    gate,
                )
                .await?;
            tx.rollback().await?;
            return Ok(value);
        }
        let value = crate::features::url_relations::native_link_relationship_summary_on(
            &tx,
            now_micros()?,
            config,
            self.chat_id,
            telegram_user_id,
            feed,
        )
        .await?;
        tx.rollback().await?;
        Ok(value)
    }

    /// Third exact input, same scoped owner/read transaction. The output is
    /// internal synthetic source evidence, never queue completion authority.
    #[cfg(all(test, feature = "moderation"))]
    pub(crate) async fn staged_shadow_promo_inputs(
        &self,
        config: &Config,
        telegram_user_id: i64,
    ) -> anyhow::Result<
        Option<crate::features::new_user_analysis::shadow_context_native::ShadowPromoInputs>,
    > {
        self.require_qr_worker()?;
        ensure!(
            config.chat_by_id(self.chat_id).is_some(),
            "unconfigured native promotional chat"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            let value = crate::features::new_user_analysis::shadow_context_native::native_inputs_for_revision_test(&tx,self.chat_id,telegram_user_id,now_micros()?,gate).await?;
            tx.rollback().await?;
            return Ok(value);
        }
        let value = crate::features::new_user_analysis::shadow_context_native::native_inputs(
            &tx,
            self.chat_id,
            telegram_user_id,
            now_micros()?,
        )
        .await?;
        tx.rollback().await?;
        Ok(value)
    }

    /// Compute the existing advisory URL projection using the already
    /// bound archive's chat and one consistent read transaction. No queue
    /// transition, observation write, side effect or runtime admission.
    #[cfg(feature = "moderation")]
    pub(crate) async fn native_link_shadow_projection(
        &self,
        config: &Config,
        chat_id: i64,
        telegram_user_id: i64,
        feed: Option<&crate::features::url_feeds::FeedSnapshot>,
    ) -> anyhow::Result<NativeLinkShadowProjection> {
        ensure!(
            chat_id == self.chat_id
                && telegram_user_id > 0
                && config.community.moderation.qr_evidence_enabled
                && config.chat_by_id(chat_id).is_some(),
            "native link shadow scope mismatch"
        );
        self.require_qr_worker()?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        let result =
            read_link_shadow_on(&tx, config, chat_id, telegram_user_id, feed, now_micros()?)
                .await?;
        tx.rollback().await?;
        Ok(result)
    }

    /// One scoped current-source read for QR classification. The same
    /// existing repository owns its queue and media, and completion still
    /// rechecks the claimed media/lease atomically. No admission here.
    #[cfg(feature = "moderation")]
    pub(crate) async fn classify_qr_scan_urls(
        &self,
        config: &Config,
        chat_id: i64,
        targets: &[String],
    ) -> anyhow::Result<Vec<crate::db::url_evidence::QrUrlRelation>> {
        ensure!(
            chat_id == self.chat_id
                && config.community.moderation.qr_evidence_enabled
                && config.chat_by_id(chat_id).is_some(),
            "native QR classification scope mismatch"
        );
        self.require_qr_worker()?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        let relations = crate::features::url_relations::classify_native_qr_urls_on(
            &tx,
            config,
            chat_id,
            targets,
            now_micros()?,
        )
        .await?;
        tx.rollback().await?;
        Ok(relations)
    }

    #[cfg(feature = "moderation")]
    pub(crate) async fn validate_qr_scan_profile(&self, config: &Config) -> anyhow::Result<()> {
        self.classify_qr_scan_urls(config, self.chat_id, &[])
            .await?;
        Ok(())
    }

    /// Scoped archive media lookup for an already admitted QR command.
    /// No access to other chats, no download, and no new route selector.
    #[cfg(feature = "moderation")]
    pub(crate) async fn qr_media_snapshot_raw(
        &self,
        chat_id: i64,
        message_id: i32,
    ) -> anyhow::Result<Option<serde_json::Value>> {
        ensure!(
            chat_id == self.chat_id && message_id > 0,
            "native QR media scope mismatch"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.require_layout(&tx).await?;
        let mut rows = tx
            .query(
                "SELECT raw_json FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (chat_id, i64::from(message_id)),
            )
            .await?;
        let raw = match rows.next().await? {
            Some(row) => Some(serde_json::from_str(&row.get::<String>(0)?)?),
            None => None,
        };
        ensure!(
            rows.next().await?.is_none(),
            "ambiguous native QR media snapshot"
        );
        drop(rows);
        tx.rollback().await?;
        Ok(raw)
    }

    fn require_qr_worker(&self) -> anyhow::Result<()> {
        ensure!(
            self.derived
                .as_ref()
                .is_some_and(|d| d.supports_qr_worker()),
            "native QR completion requires the real shadow refresh queue"
        );
        Ok(())
    }

    pub(crate) async fn claim_qr_scan_job(&self) -> anyhow::Result<Option<QrScanJob>> {
        self.require_qr_worker()?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        ensure!(
            self.shadow_retention_gate_for_test()?.is_none(),
            "selected32 QR worker is explicitly disabled"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = now_micros()?;
        let timestamp = time_text(now);
        // Same PG terminal/reclaim rule, restricted to this native chat.
        tx.execute("UPDATE telegram_qr_scan_jobs SET status='failed',lease_expires_at=NULL,error_kind='lease_exhausted',updated_at=?2 WHERE chat_id=?1 AND status='leased' AND lease_expires_at<=?2 AND attempts>=5",(self.chat_id,timestamp.as_str())).await?;
        let mut rows=tx.query("SELECT id,message_id,file_id,file_unique_id,attempts,lease_generation FROM telegram_qr_scan_jobs WHERE chat_id=?1 AND attempts<5 AND retry_at<=?2 AND (status='pending' OR (status='leased' AND lease_expires_at<=?2)) ORDER BY retry_at,id LIMIT 1",(self.chat_id,timestamp.as_str())).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.commit().await?;
            return Ok(None);
        };
        let job = QrScanJob {
            id: row.get::<i64>(0)?,
            chat_id: self.chat_id,
            message_id: i32::try_from(row.get::<i64>(1)?)?,
            file_id: row.get::<String>(2)?,
            file_unique_id: row.get::<String>(3)?,
            attempts: i32::try_from(row.get::<i64>(4)?)?
                .checked_add(1)
                .context("QR attempts overflow")?,
            lease_generation: i32::try_from(row.get::<i64>(5)?)?
                .checked_add(1)
                .context("QR generation overflow")?,
        };
        ensure!(
            job.id > 0
                && job.message_id > 0
                && (1..=5).contains(&job.attempts)
                && job.lease_generation > 0,
            "invalid native QR claim identity"
        );
        ensure!(
            rows.next().await?.is_none(),
            "multiple native QR candidates"
        );
        drop(rows);
        let changed=tx.execute("UPDATE telegram_qr_scan_jobs SET status='leased',attempts=?,lease_generation=?,lease_expires_at=?,updated_at=? WHERE chat_id=? AND id=?",(i64::from(job.attempts),i64::from(job.lease_generation),after(now,600)?,timestamp,self.chat_id,job.id)).await?;
        ensure!(changed == 1, "native QR claim lost candidate");
        tx.commit().await?;
        Ok(Some(job))
    }

    /// Only unsuccessful finish is exposed independently. A successful QR
    /// job must use complete_qr_scan_job so evidence and shadow work cannot
    /// be lost behind an apparently successful status.
    pub(crate) async fn fail_qr_scan_job(
        &self,
        job: &QrScanJob,
        error_kind: &str,
    ) -> anyhow::Result<()> {
        self.require_qr_worker()?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        ensure!(
            self.shadow_retention_gate_for_test()?.is_none(),
            "selected32 QR worker is explicitly disabled"
        );
        ensure!(
            job.chat_id == self.chat_id
                && (1..=5).contains(&job.attempts)
                && job.lease_generation > 0,
            "invalid native QR lease token"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = now_micros()?;
        let terminal = job.attempts >= 5;
        let delay = 5_i64.saturating_mul(1_i64 << job.attempts.min(10));
        let changed=tx.execute("UPDATE telegram_qr_scan_jobs SET status=?1,error_kind=?2,retry_at=CASE WHEN ?3=1 THEN retry_at ELSE ?4 END,lease_expires_at=NULL,updated_at=?5 WHERE id=?6 AND chat_id=?7 AND message_id=?8 AND file_unique_id=?9 AND status='leased' AND lease_generation=?10 AND attempts=?11",
            params_from_iter(vec![text_value(if terminal{"failed"}else{"pending"}),text_value(error_kind),Value::Integer(i64::from(terminal)),text_value(&after(now,delay)?),text_value(&time_text(now)),Value::Integer(job.id),Value::Integer(job.chat_id),Value::Integer(i64::from(job.message_id)),text_value(&job.file_unique_id),Value::Integer(i64::from(job.lease_generation)),Value::Integer(i64::from(job.attempts))])).await?;
        ensure!(changed == 1, "QR scan lease was superseded");
        tx.commit().await?;
        Ok(())
    }

    /// Staged URL refresh lease lifecycle, only on the already admitted QR
    /// worker repository which owns the exact shadow queue. The PG claimer
    /// is instance-wide; this selected owner is explicitly one chat, never
    /// a way to acquire another chat's retained jobs.
    pub(crate) async fn claim_url_shadow_refresh_job(
        &self,
        instance_id: &str,
    ) -> anyhow::Result<Option<UrlShadowRefreshJob>> {
        self.require_qr_worker()?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        ensure!(
            self.shadow_retention_gate_for_test()?.is_none(),
            "selected32 QR worker is explicitly disabled"
        );
        validate_shadow_instance(instance_id)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        validate_shadow_queue_scope(&tx, instance_id, self.chat_id).await?;
        let now = now_micros()?;
        let timestamp = time_text(now);
        let max_attempts = i64::from(MAX_URL_SHADOW_REFRESH_ATTEMPTS);
        // Same PG cleanup: only expired leased terminal jobs, not pending
        // exhausted rows or arbitrary foreign instance/chat jobs.
        tx.execute("UPDATE telegram_url_shadow_refresh_jobs SET status='failed',lease_expires_at=NULL,error_kind='lease_exhausted',updated_at=?3 WHERE instance_id=?1 AND chat_id=?2 AND status='leased' AND lease_expires_at<=?3 AND attempts>=?4",(instance_id,self.chat_id,timestamp.as_str(),max_attempts)).await?;
        let mut rows=tx.query("SELECT id,telegram_user_id,evidence_revision,attempts,lease_generation FROM telegram_url_shadow_refresh_jobs WHERE instance_id=?1 AND chat_id=?2 AND attempts<?4 AND retry_at<=?3 AND (status='pending' OR (status='leased' AND lease_expires_at<=?3)) ORDER BY retry_at,id LIMIT 1",(instance_id,self.chat_id,timestamp.as_str(),max_attempts)).await?;
        let Some(row) = rows.next().await? else {
            drop(rows);
            tx.commit().await?;
            return Ok(None);
        };
        let attempts = i32::try_from(row.get::<i64>(3)?)?;
        let generation = i32::try_from(row.get::<i64>(4)?)?;
        let job = UrlShadowRefreshJob {
            id: row.get::<i64>(0)?,
            instance_id: instance_id.to_owned(),
            chat_id: self.chat_id,
            telegram_user_id: row.get::<i64>(1)?,
            evidence_revision: row.get::<String>(2)?,
            attempts: attempts
                .checked_add(1)
                .context("shadow refresh attempts overflow")?,
            lease_generation: generation
                .checked_add(1)
                .context("shadow refresh generation overflow")?,
        };
        validate_shadow_identity(
            job.id,
            job.telegram_user_id,
            &job.evidence_revision,
            job.attempts,
            job.lease_generation,
        )?;
        ensure!(
            (1..=MAX_URL_SHADOW_REFRESH_ATTEMPTS).contains(&job.attempts)
                && job.lease_generation > 0
                && rows.next().await?.is_none(),
            "invalid native shadow refresh claim"
        );
        drop(rows);
        let changed=tx.execute("UPDATE telegram_url_shadow_refresh_jobs SET status='leased',attempts=?1,lease_generation=?2,lease_expires_at=?3,updated_at=?4 WHERE instance_id=?5 AND chat_id=?6 AND id=?7 AND telegram_user_id=?8 AND evidence_revision=?9 AND attempts=?10 AND lease_generation=?11 AND retry_at<=?4 AND (status='pending' OR (status='leased' AND lease_expires_at<=?4))",params_from_iter(vec![Value::Integer(i64::from(job.attempts)),Value::Integer(i64::from(job.lease_generation)),text_value(&after(now,120)?),text_value(&timestamp),text_value(instance_id),Value::Integer(self.chat_id),Value::Integer(job.id),Value::Integer(job.telegram_user_id),text_value(&job.evidence_revision),Value::Integer(i64::from(attempts)),Value::Integer(i64::from(generation))])).await?;
        ensure!(changed == 1, "native shadow refresh claim lost candidate");
        tx.commit().await?;
        Ok(Some(job))
    }

    /// Failure/retry only. Successful completion cannot be claimed without
    /// the actual native observation materializer and fresh source fence.
    /// A failed/expired job may be retried exactly as the PG queue does;
    /// stale generation or different immutable job identity is rejected.
    pub(crate) async fn fail_url_shadow_refresh_job(
        &self,
        instance_id: &str,
        job: &UrlShadowRefreshJob,
        error_kind: &str,
    ) -> anyhow::Result<()> {
        self.require_qr_worker()?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        ensure!(
            self.shadow_retention_gate_for_test()?.is_none(),
            "selected32 QR worker is explicitly disabled"
        );
        validate_shadow_instance(instance_id)?;
        validate_shadow_identity(
            job.id,
            job.telegram_user_id,
            &job.evidence_revision,
            job.attempts,
            job.lease_generation,
        )?;
        ensure!(
            job.instance_id == instance_id
                && job.chat_id == self.chat_id
                && (1..=MAX_URL_SHADOW_REFRESH_ATTEMPTS).contains(&job.attempts)
                && job.lease_generation > 0,
            "invalid native shadow refresh lease token"
        );
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        validate_shadow_queue_scope(&tx, instance_id, self.chat_id).await?;
        let now = now_micros()?;
        let terminal = job.attempts >= MAX_URL_SHADOW_REFRESH_ATTEMPTS;
        let delay = 5_i64.saturating_mul(1_i64 << job.attempts.min(10));
        let changed=tx.execute("UPDATE telegram_url_shadow_refresh_jobs SET status=?1,error_kind=?2,retry_at=CASE WHEN ?3=1 THEN retry_at ELSE ?4 END,lease_expires_at=NULL,updated_at=?5 WHERE id=?6 AND instance_id=?7 AND chat_id=?8 AND telegram_user_id=?9 AND evidence_revision=?10 AND status='leased' AND lease_generation=?11 AND attempts=?12",params_from_iter(vec![text_value(if terminal {"failed"} else {"pending"}),text_value(error_kind),Value::Integer(i64::from(terminal)),text_value(&after(now,delay)?),text_value(&time_text(now)),Value::Integer(job.id),text_value(instance_id),Value::Integer(self.chat_id),Value::Integer(job.telegram_user_id),text_value(&job.evidence_revision),Value::Integer(i64::from(job.lease_generation)),Value::Integer(i64::from(job.attempts))])).await?;
        ensure!(changed == 1, "URL shadow refresh lease was superseded");
        tx.commit().await?;
        Ok(())
    }

    /// Actual current media/lease fence and one atomic URL evidence + real
    /// downstream shadow queue + successful QR job completion transaction.
    pub(crate) async fn complete_qr_scan_job(
        &self,
        instance_id: &str,
        job: &QrScanJob,
        qr_urls: &[QrUrlEvidence],
    ) -> anyhow::Result<Option<usize>> {
        self.require_qr_worker()?;
        #[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
        ensure!(
            self.shadow_retention_gate_for_test()?.is_none(),
            "selected32 QR worker is explicitly disabled"
        );
        ensure!(
            job.chat_id == self.chat_id
                && job.message_id > 0
                && job.lease_generation > 0
                && (1..=5).contains(&job.attempts),
            "invalid native QR lease token"
        );
        validate_shadow_instance(instance_id)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let now = now_micros()?;
        let timestamp = time_text(now);
        let mut message_rows = tx
            .query(
                "SELECT raw_json,user_id FROM telegram_messages WHERE chat_id=? AND message_id=?",
                (job.chat_id, i64::from(job.message_id)),
            )
            .await?;
        let Some(row) = message_rows.next().await? else {
            drop(message_rows);
            tx.rollback().await?;
            return Ok(None);
        };
        let raw: serde_json::Value = serde_json::from_str(&row.get::<String>(0)?)?;
        let user_id = match row.get_value(1)? {
            Value::Null => None,
            Value::Integer(id) => Some(id),
            _ => anyhow::bail!("invalid native QR message user"),
        };
        ensure!(
            message_rows.next().await?.is_none(),
            "ambiguous native QR message"
        );
        drop(message_rows);
        let mut lease=tx.query("SELECT file_unique_id FROM telegram_qr_scan_jobs WHERE id=? AND chat_id=? AND message_id=? AND status='leased' AND lease_generation=? AND attempts=?",(job.id,job.chat_id,i64::from(job.message_id),i64::from(job.lease_generation),i64::from(job.attempts))).await?;
        let current = match lease.next().await? {
            Some(row) => Some(row.get::<String>(0)?),
            None => None,
        };
        ensure!(lease.next().await?.is_none(), "ambiguous native QR lease");
        drop(lease);
        if current.as_deref() != Some(job.file_unique_id.as_str()) {
            tx.rollback().await?;
            return Ok(None);
        }
        let message = crate::telegram::entities::deserialize_stored_message(raw)?;
        ensure!(
            message.chat.id.0 == job.chat_id && message.id.0 == job.message_id,
            "native QR archive payload identity mismatch"
        );
        if qr_media_candidate(&message)
            .map(|p| p.file_unique_id)
            .as_deref()
            != Some(job.file_unique_id.as_str())
        {
            let changed=tx.execute("UPDATE telegram_qr_scan_jobs SET status='failed',error_kind='message_media_superseded',lease_generation=lease_generation+1,lease_expires_at=NULL,updated_at=? WHERE id=? AND chat_id=? AND status='leased' AND lease_generation=?",(timestamp,job.id,job.chat_id,i64::from(job.lease_generation))).await?;
            ensure!(changed == 1, "native QR lease was superseded");
            tx.commit().await?;
            return Ok(None);
        }
        let total =
            crate::db::url_evidence::embedded::materialize(&tx, &message, Some(qr_urls), now)
                .await?;
        if let Some(user_id) = user_id {
            let mut run=tx.query("SELECT source_fingerprint FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=? AND parser_version=?",(job.chat_id,i64::from(job.message_id),i64::from(URL_EVIDENCE_PARSER_VERSION))).await?;
            let revision = run
                .next()
                .await?
                .context("native QR evidence revision absent")?
                .get::<String>(0)?;
            ensure!(
                run.next().await?.is_none(),
                "ambiguous native QR evidence revision"
            );
            drop(run);
            tx.execute("INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision,retry_at,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?5,?5) ON CONFLICT(instance_id,chat_id,telegram_user_id,evidence_revision) DO NOTHING",(instance_id,job.chat_id,user_id,revision,timestamp.as_str())).await?;
        }
        let count = i64::try_from(total)?;
        ensure!(
            (0..=64).contains(&count),
            "QR scan reference count exceeds source job contract"
        );
        let changed=tx.execute("UPDATE telegram_qr_scan_jobs SET status='succeeded',reference_count=?,error_kind=NULL,lease_expires_at=NULL,updated_at=? WHERE id=? AND chat_id=? AND status='leased' AND lease_generation=?",(count,timestamp,job.id,job.chat_id,i64::from(job.lease_generation))).await?;
        ensure!(changed == 1, "QR scan lease was superseded");
        tx.commit().await?;
        Ok(Some(total))
    }
}

use crate::features::{
    chat_retrieval::EmbeddingJob,
    jobs::{
        claim::CasResult,
        policy::{CHAT_EMBEDDING_LEASE, CHAT_EMBEDDING_RETRY},
    },
    memory::embedding::{CHAT_EMBEDDING_DIMENSIONS, pgvector_literal_for_dimensions},
};

struct EmbeddingCandidate {
    message_id: i32,
    attempts: i32,
    reclaims: i32,
    was_processing: bool,
    eligible: bool,
    text: Option<String>,
    raw: String,
    edited_at: Option<DateTime<Utc>>,
}
fn optional_text(row: &turso::Row, index: usize) -> anyhow::Result<Option<String>> {
    match row.get_value(index)? {
        Value::Null => Ok(None),
        Value::Text(v) => Ok(Some(v)),
        _ => anyhow::bail!("invalid native Gemma2 source text"),
    }
}
fn eligibility(row: &turso::Row, index: usize) -> anyhow::Result<bool> {
    let value = row.get::<i64>(index)?;
    ensure!(matches!(value, 0 | 1), "invalid native Gemma2 eligibility");
    Ok(value == 1)
}

#[allow(dead_code)] // Dedicated staged repository; worker dispatch not selected.
impl TursoArchiveRepository {
    fn require_gemma2_worker(&self) -> anyhow::Result<()> {
        ensure!(
            self.derived
                .as_ref()
                .is_some_and(|d| d.supports_gemma2_worker()),
            "native Gemma2 worker requires exact durable generation clock"
        );
        Ok(())
    }

    /// Ordinary document component may accept only the already supplied
    /// independent archive repository, never a selected revision/owner.
    /// Existing layout and generation checks remain mandatory on every claim.
    pub(crate) fn require_ordinary_gemma2_scope(&self, chat_id: i64) -> anyhow::Result<()> {
        ensure!(
            self.chat_id == chat_id && self.personal_words.is_none(),
            "native document repository scope or owner mismatch"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "selected revision requires its original document worker gate"
        );
        self.require_gemma2_worker()
    }

    pub(crate) async fn claim_gemma2_jobs(
        &self,
        batch_size: usize,
    ) -> anyhow::Result<Vec<EmbeddingJob>> {
        self.require_gemma2_worker()?;
        let pending = self.claim_gemma2_matching(batch_size, false).await?;
        if !pending.is_empty() {
            return Ok(pending);
        }
        self.claim_gemma2_matching(batch_size, true).await
    }
    async fn claim_gemma2_matching(
        &self,
        batch_size: usize,
        expired: bool,
    ) -> anyhow::Result<Vec<EmbeddingJob>> {
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let (jobs, _) =
            Self::claim_gemma2_matching_on(self.chat_id, &tx, batch_size, expired).await?;
        tx.commit().await?;
        Ok(jobs)
    }

    /// The exact existing selection/update kernel under a caller-held
    /// immediate writer transaction. The selected wrapper keeps its old
    /// commit (including ignored rows) and separate expired fallback.
    /// Count all changed candidates, not only returned eligible jobs.
    async fn claim_gemma2_matching_on(
        chat_id: i64,
        tx: &turso::transaction::Transaction<'_>,
        batch_size: usize,
        expired: bool,
    ) -> anyhow::Result<(Vec<EmbeddingJob>, usize)> {
        let now = now_micros()?;
        let timestamp = time_text(now);
        // Same pending-first / expired fallback and batch clamp as source.
        // SQLite writer transaction replaces PG row locks/skip-locked.
        let sql = if expired {
            "SELECT e.message_id,e.attempts,e.lease_reclaim_count,e.status,m.text,m.raw_json,m.edited_at,CASE WHEN NULLIF(trim(m.text),'') IS NOT NULL AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.is_automatic_forward=0 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL THEN 1 ELSE 0 END FROM telegram_message_embeddings_gemma2 e JOIN telegram_messages m ON m.chat_id=e.chat_id AND m.message_id=e.message_id LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE e.chat_id=? AND e.status='processing' AND e.lease_expires_at<=? ORDER BY e.lease_expires_at,e.created_at,e.message_id LIMIT ?"
        } else {
            "SELECT e.message_id,e.attempts,e.lease_reclaim_count,e.status,m.text,m.raw_json,m.edited_at,CASE WHEN NULLIF(trim(m.text),'') IS NOT NULL AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.is_automatic_forward=0 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL THEN 1 ELSE 0 END FROM telegram_message_embeddings_gemma2 e JOIN telegram_messages m ON m.chat_id=e.chat_id AND m.message_id=e.message_id LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE e.chat_id=? AND e.status IN ('pending','retry_wait') AND e.next_attempt_at<=? ORDER BY e.next_attempt_at,e.created_at,e.message_id LIMIT ?"
        };
        let mut rows = tx
            .query(
                sql,
                (chat_id, timestamp.as_str(), batch_size.clamp(1, 64) as i64),
            )
            .await?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await? {
            let edited_at = optional_text(&row, 6)?
                .map(|v| parse_time(&v))
                .transpose()?;
            candidates.push(EmbeddingCandidate {
                message_id: i32::try_from(row.get::<i64>(0)?)?,
                attempts: i32::try_from(row.get::<i64>(1)?)?,
                reclaims: i32::try_from(row.get::<i64>(2)?)?,
                was_processing: row.get::<String>(3)? == "processing",
                eligible: eligibility(&row, 7)?,
                text: optional_text(&row, 4)?,
                raw: row.get::<String>(5)?,
                edited_at,
            });
        }
        drop(rows);
        let selected = candidates.len();
        if candidates.is_empty() {
            return Ok((Vec::new(), selected));
        }
        let count = i64::try_from(selected)?;
        let changed=tx.execute("UPDATE telegram_gemma2_claim_clock SET generation=generation+?1 WHERE singleton=1 AND generation<=9223372036854775807-?1",(count,)).await?;
        ensure!(changed == 1, "native Gemma2 clock missing or exhausted");
        let mut clock = tx
            .query(
                "SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1",
                (),
            )
            .await?;
        let end = clock
            .next()
            .await?
            .context("native Gemma2 clock row absent")?
            .get::<i64>(0)?;
        ensure!(
            clock.next().await?.is_none(),
            "duplicate native Gemma2 clock"
        );
        drop(clock);
        let base = end
            .checked_sub(count)
            .filter(|v| *v >= 0)
            .context("native Gemma2 clock underflow")?;
        let lease = after(now, CHAT_EMBEDDING_LEASE.seconds())?;
        let mut jobs = Vec::new();
        for (index, candidate) in candidates.into_iter().enumerate() {
            // Retry attempt resets are independent of durable claim ownership.
            let generation = base
                .checked_add(i64::try_from(index + 1)?)
                .context("native Gemma2 generation overflow")?;
            let attempts = if candidate.eligible {
                candidate
                    .attempts
                    .checked_add(1)
                    .context("native Gemma2 attempts overflow")?
            } else {
                candidate.attempts
            };
            let reclaims = if candidate.was_processing {
                candidate
                    .reclaims
                    .checked_add(1)
                    .context("native Gemma2 reclaim count overflow")?
            } else {
                candidate.reclaims
            };
            ensure!(
                generation > 0 && candidate.message_id > 0 && reclaims >= 0,
                "invalid native Gemma2 claim identity"
            );
            let changed=tx.execute("UPDATE telegram_message_embeddings_gemma2 SET claim_generation=?,status=?,attempts=?,lease_reclaim_count=?,processing_started_at=?,lease_expires_at=?,updated_at=? WHERE chat_id=? AND message_id=?",params_from_iter(vec![Value::Integer(generation),text_value(if candidate.eligible{"processing"}else{"ignored"}),Value::Integer(i64::from(attempts)),Value::Integer(i64::from(reclaims)),nullable_text(candidate.eligible.then_some(timestamp.as_str())),nullable_text(candidate.eligible.then_some(lease.as_str())),text_value(&timestamp),Value::Integer(chat_id),Value::Integer(i64::from(candidate.message_id))])).await?;
            ensure!(changed == 1, "native Gemma2 claim lost candidate");
            if candidate.eligible {
                jobs.push(EmbeddingJob {
                    chat_id,
                    message_id: candidate.message_id,
                    text: candidate
                        .text
                        .context("missing eligible native Gemma2 source text")?,
                    attempts,
                    claim_generation: generation,
                    revision_raw: candidate.raw,
                    revision_edited_at: candidate.edited_at,
                });
            }
        }
        Ok((jobs, selected))
    }

    pub(crate) async fn mark_gemma2_ready(
        &self,
        job: &EmbeddingJob,
        values: &[f32],
        model: &str,
    ) -> anyhow::Result<CasResult> {
        let embedding = pgvector_literal_for_dimensions(values, CHAT_EMBEDDING_DIMENSIONS)?;
        self.finalize_gemma2(job, Some(embedding), Some(model), None)
            .await
    }
    pub(crate) async fn mark_gemma2_failed(
        &self,
        job: &EmbeddingJob,
        error_kind: &str,
    ) -> anyhow::Result<CasResult> {
        self.finalize_gemma2(job, None, None, Some(error_kind))
            .await
    }
    async fn finalize_gemma2(
        &self,
        job: &EmbeddingJob,
        embedding: Option<String>,
        model: Option<&str>,
        failure: Option<&str>,
    ) -> anyhow::Result<CasResult> {
        self.require_gemma2_worker()?;
        ensure!(
            job.chat_id == self.chat_id,
            "foreign native Gemma2 lease scope"
        );
        if job.claim_generation <= 0 {
            return Ok(CasResult::LeaseLost);
        }
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        enable_archive_fk(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        let result = Self::finalize_gemma2_on(&tx, job, embedding, model, failure).await?;
        if result == CasResult::LeaseLost {
            tx.rollback().await?;
        } else {
            tx.commit().await?;
        }
        Ok(result)
    }

    /// The same claim-generation/attempt/parent revision CAS, with the
    /// surrounding immediate transaction and commit owned by the caller.
    async fn finalize_gemma2_on(
        tx: &turso::transaction::Transaction<'_>,
        job: &EmbeddingJob,
        embedding: Option<String>,
        model: Option<&str>,
        failure: Option<&str>,
    ) -> anyhow::Result<CasResult> {
        let now = now_micros()?;
        let timestamp = time_text(now);
        let mut owned=tx.query("SELECT 1 FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=? AND status='processing' AND attempts=? AND claim_generation=?",(job.chat_id,i64::from(job.message_id),i64::from(job.attempts),job.claim_generation)).await?;
        if owned.next().await?.is_none() {
            drop(owned);
            return Ok(CasResult::LeaseLost);
        }
        ensure!(
            owned.next().await?.is_none(),
            "ambiguous native Gemma2 claim"
        );
        drop(owned);
        let mut rows=tx.query("SELECT m.text,m.raw_json,m.edited_at,CASE WHEN NULLIF(trim(m.text),'') IS NOT NULL AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.is_automatic_forward=0 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL THEN 1 ELSE 0 END FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=? AND m.message_id=?",(job.chat_id,i64::from(job.message_id))).await?;
        let row = rows
            .next()
            .await?
            .context("owned native Gemma2 claim lacks parent")?;
        let current = eligibility(&row, 3)?
            && optional_text(&row, 0)?.as_deref() == Some(job.text.as_str())
            && row.get::<String>(1)? == job.revision_raw
            && optional_text(&row, 2)?
                .map(|v| parse_time(&v))
                .transpose()?
                == job.revision_edited_at;
        let eligible = eligibility(&row, 3)?;
        ensure!(
            rows.next().await?.is_none(),
            "ambiguous native Gemma2 parent"
        );
        drop(rows);
        let succeeded = current && embedding.is_some();
        let (status, retry_at) = if !eligible {
            ("ignored", Some(timestamp.clone()))
        } else if !current {
            ("pending", Some(timestamp.clone()))
        } else if succeeded {
            ("ready", None)
        } else {
            let (status, delay) = CHAT_EMBEDDING_RETRY
                .delay_seconds(job.attempts, None)
                .map(|d| ("retry_wait", d))
                .unwrap_or(("failed", 0));
            (status, Some(after(now, delay)?))
        };
        let changed=tx.execute("UPDATE telegram_message_embeddings_gemma2 SET embedding=?1,embedding_model=?2,status=?3,error_kind=?4,next_attempt_at=COALESCE(?5,next_attempt_at),processing_started_at=NULL,lease_expires_at=NULL,updated_at=?6 WHERE chat_id=?7 AND message_id=?8 AND attempts=?9 AND claim_generation=?10 AND status='processing'",params_from_iter(vec![if succeeded{embedding.map_or(Value::Null,Value::Text)}else{Value::Null},nullable_text(if succeeded{model}else{None}),text_value(status),nullable_text(if current&&!succeeded{failure}else{None}),nullable_text(retry_at.as_deref()),text_value(&timestamp),Value::Integer(job.chat_id),Value::Integer(i64::from(job.message_id)),Value::Integer(i64::from(job.attempts)),Value::Integer(job.claim_generation)])).await?;
        ensure!(
            changed == 1,
            "native Gemma2 generation unexpectedly lost inside writer transaction"
        );
        Ok(if current {
            CasResult::Applied
        } else {
            CasResult::Stale
        })
    }

    /// Create exactly the same ephemeral full66 repository for one real
    /// synthetic worker transition. The controller owns the active worker
    /// phase, the same DB's immediate transaction, and subsequent conclusive
    /// checkpoint. No generic worker repository or provider escapes.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    async fn actual_v4_gemma_repository_on(
        owner: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        config: &Config,
    ) -> anyhow::Result<Self> {
        owner.require_worker_transition()?;
        let floors = owner.require_plain_text_archive_config(config)?;
        ensure!(
            personal.matches_actual_v4(owner)
                && revision.matches_actual_v4(owner)
                && personal.chat() == floors.0
                && config.chat_retrieval_embedding_model
                    == crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID,
            "actual v4 Gemma2 worker owner/model mismatch"
        );
        let repo = Self::actual_full66_ephemeral_repository(owner.db(), floors, personal, revision);
        repo.require_gemma2_worker()?;
        repo.require_layout(tx).await?;
        Ok(repo)
    }

    /// Exactly one eligible actual synthetic claim, using existing pending
    /// then expired ordering. The actual first worker transition cannot
    /// publish an ignored-row mutation as an eligible job or silently skip
    /// an earlier candidate. If selected is ineligible, caller rolls back.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn claim_actual_v4_gemma_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        config: &Config,
    ) -> anyhow::Result<Vec<EmbeddingJob>> {
        let repo =
            Self::actual_v4_gemma_repository_on(&owner, personal, revision, tx, config).await?;
        let (mut jobs, mut selected) =
            Self::claim_gemma2_matching_on(repo.chat_id, tx, 1, false).await?;
        if selected == 0 {
            (jobs, selected) = Self::claim_gemma2_matching_on(repo.chat_id, tx, 1, true).await?;
        }
        ensure!(
            selected == 1 && jobs.len() == 1,
            "actual v4 Gemma2 claim requires one eligible existing queue candidate"
        );
        owner.require_worker_transition()?;
        Ok(jobs)
    }

    /// Deterministic vector preparation occurs outside this writer
    /// transaction after the separately published claim. The caller retains
    /// the exact opaque claim token and validates ready outcome/readback;
    /// this adapter never creates a provider or publishes a checkpoint.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn finalize_actual_v4_gemma_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        personal: crate::db::personal_words::Activation,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        config: &Config,
        job: &EmbeddingJob,
        values: &[f32],
        model: &str,
    ) -> anyhow::Result<CasResult> {
        ensure!(
            model == crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID
                && config.chat_retrieval_embedding_model == model,
            "actual v4 Gemma2 ready model mismatch"
        );
        let embedding = pgvector_literal_for_dimensions(values, CHAT_EMBEDDING_DIMENSIONS)?;
        let repo =
            Self::actual_v4_gemma_repository_on(&owner, personal, revision, tx, config).await?;
        ensure!(
            job.chat_id == repo.chat_id,
            "foreign native Gemma2 lease scope"
        );
        if job.claim_generation <= 0 {
            return Ok(CasResult::LeaseLost);
        }
        let result = Self::finalize_gemma2_on(tx, job, Some(embedding), Some(model), None).await?;
        owner.require_worker_transition()?;
        Ok(result)
    }
}

#[cfg(all(test, feature = "moderation"))]
mod native79_source_fixture {
    use super::*;
    use sha2::{Digest, Sha256};

    /// Existing exact dense import, not a selected archive owner or a new
    /// URL-shadow worker. Only the private read kernel is exercised here.
    #[tokio::test]
    #[ignore = "requires exact generated dense native79 post-floor pair"]
    async fn native79_latest_link_evidence_read_only() -> anyhow::Result<()> {
        let source =
            std::path::PathBuf::from(std::env::var("ANATASE_TEST_NATIVE79_DENSE_RUNTIME_DIR")?);
        let copy = tempfile::tempdir()?;
        let pins = [
            (
                "target.db",
                "f5b623197555c7b1de34cee6d294517b7c13e8bc21dabc532a1f5e009134ca13",
                1691648,
            ),
            (
                "target.db-wal",
                "5274ba9a61fcf9cf25015bb19b406541662fdb3c4504efbfaab9750baac8b53b",
                1268992,
            ),
        ];
        let digest = |bytes: &[u8]| {
            Sha256::digest(bytes)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        for (name, expected, size) in pins {
            let path = source.join(name);
            let metadata = std::fs::symlink_metadata(&path)?;
            ensure!(
                metadata.file_type().is_file() && metadata.len() == size,
                "synthetic dense fixture only"
            );
            let bytes = std::fs::read(path)?;
            ensure!(digest(&bytes) == expected, "synthetic dense fixture only");
            std::fs::write(copy.path().join(name), bytes)?;
        }
        let path = copy.path().join("target.db");
        let db = turso::Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        // Both existing URL source tables in Rules79 match the already authored
        // repository layout. This does not qualify the shadow/derived owner.
        assert!(crate::db::url_evidence::embedded::validate_optional(&conn).await?);
        crate::db::url_evidence::embedded::validate_foreign_keys(&conn).await?;
        let now = DateTime::parse_from_rfc3339("2026-01-02T00:00:00.123456Z")?.with_timezone(&Utc);
        const CHAT: i64 = -1004242;
        // Independent source facts: 201 by 7001, text 'see this', distinct
        // materialized digests a*64 and b*64, current parser2, same exact
        // archive microsecond as the inclusive 24h cutoff. Hash authored
        // independently from those values, not from the return of this fn.
        assert_eq!(latest_shadow_link_evidence(&conn, CHAT, 7001, now).await?, Some((201, Some("url-evidence-v2:5d9db45263c1804c1669dd574d04e79a2f65e752ac601690c5e8c097e581cdbf".into()))));
        assert!(
            latest_shadow_link_evidence(&conn, CHAT, 7001, now + chrono::Duration::microseconds(1))
                .await?
                .is_none()
        );
        // User7002 has a later message202 with a zero-target run, not a URL;
        // neither the compatibility run nor another scope may supply evidence.
        assert!(
            latest_shadow_link_evidence(&conn, CHAT, 7002, now)
                .await?
                .is_none()
        );
        assert!(
            latest_shadow_link_evidence(&conn, CHAT - 1, 7001, now)
                .await?
                .is_none()
        );
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        for (name, expected, _) in pins {
            ensure!(
                digest(&std::fs::read(source.join(name))?) == expected,
                "source fixture changed"
            );
        }
        Ok(())
    }
}

/// Ordinary document queue component, bound to an existing native database.
/// Neither opens another file nor provides archive ingress or serving authority.
#[allow(dead_code)]
pub(crate) struct OrdinaryGemma2QueueData {
    db: turso::Database,
    instance: String,
    chat: i64,
    message_floor: i64,
    generation_floor: i64,
    registered: std::sync::atomic::AtomicBool,
}

#[allow(dead_code)]
impl OrdinaryGemma2QueueData {
    pub(crate) async fn bind(
        db: turso::Database,
        config: &Config,
        message_floor: i64,
        generation_floor: i64,
    ) -> anyhow::Result<Self> {
        let store = Self {
            db,
            instance: config.community.instance.id.clone(),
            chat: config.discussion_chat_id,
            message_floor,
            generation_floor,
            registered: false.into(),
        };
        store.require_config(config)?;
        let mut conn = store.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        store.guard(&tx).await?;
        tx.commit().await?;
        Ok(store)
    }
    pub(crate) fn require_config(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            !self.instance.is_empty()
                && self.instance == config.community.instance.id
                && self.chat == config.discussion_chat_id
                && config.managed_chat_ids().eq(std::iter::once(self.chat))
                && config.chat_allows(self.chat, |c| c.ingest)
                && config.chat_retrieval_embeddings_enabled
                && self.message_floor >= 0
                && self.generation_floor >= 0,
            "native document queue scope mismatch"
        );
        Ok(())
    }
    pub(crate) fn claim_registration(&self, config: &Config) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        self.require_config(config)?;
        ensure!(
            self.registered
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "native document worker already registered"
        );
        Ok(())
    }
    async fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        enable_archive_fk(&conn).await?;
        Ok(conn)
    }
    async fn guard(&self, conn: &Connection) -> anyhow::Result<()> {
        use crate::db::turso_native::{require_native_definition, require_native_identity};
        require_native_identity(
            conn,
            "telegram_messages",
            NATIVE_MESSAGES_DDL,
            self.message_floor,
        )
        .await?;
        for (kind, name, ddl) in [
            ("table", "telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
            (
                "table",
                "telegram_message_embeddings_gemma2",
                derived::NATIVE_GEMMA2_V2_DDL,
            ),
            (
                "table",
                "telegram_gemma2_claim_clock",
                derived::NATIVE_GEMMA2_CLOCK_DDL,
            ),
            (
                "index",
                "telegram_message_embeddings_gemma2_claim_idx",
                "CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait')",
            ),
        ] {
            require_native_definition(conn, kind, name, ddl).await?;
        }
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_user_profiles','telegram_message_embeddings_gemma2','telegram_gemma2_claim_clock') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected native document queue trigger"
        );
        drop(triggers);
        let mut fk = conn
            .query(
                "PRAGMA foreign_key_check(telegram_message_embeddings_gemma2)",
                (),
            )
            .await?;
        ensure!(
            fk.next().await?.is_none(),
            "orphaned native document queue row"
        );
        drop(fk);
        let mut clock=conn.query("SELECT singleton,generation,(SELECT COALESCE(MAX(claim_generation),0) FROM telegram_message_embeddings_gemma2) FROM telegram_gemma2_claim_clock",()).await?;
        let row = clock
            .next()
            .await?
            .context("missing native document claim clock")?;
        let generation = row.get::<i64>(1)?;
        ensure!(
            row.get::<i64>(0)? == 1
                && generation >= self.generation_floor
                && generation >= row.get::<i64>(2)?
                && clock.next().await?.is_none(),
            "invalid native document claim clock"
        );
        Ok(())
    }
    pub(crate) async fn claim_gemma2_jobs(
        &self,
        batch: usize,
    ) -> anyhow::Result<Vec<EmbeddingJob>> {
        for expired in [false, true] {
            let mut conn = self.connect().await?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            self.guard(&tx).await?;
            let (jobs, _) =
                TursoArchiveRepository::claim_gemma2_matching_on(self.chat, &tx, batch, expired)
                    .await?;
            tx.commit().await?;
            if !jobs.is_empty() || expired {
                return Ok(jobs);
            }
        }
        Ok(Vec::new())
    }
    async fn finalize(
        &self,
        job: &EmbeddingJob,
        embedding: Option<String>,
        model: Option<&str>,
        failure: Option<&str>,
    ) -> anyhow::Result<CasResult> {
        ensure!(
            job.chat_id == self.chat,
            "foreign native document queue job"
        );
        if job.claim_generation <= 0 {
            return Ok(CasResult::LeaseLost);
        }
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.guard(&tx).await?;
        let result =
            TursoArchiveRepository::finalize_gemma2_on(&tx, job, embedding, model, failure).await?;
        if result == CasResult::LeaseLost {
            tx.rollback().await?;
        } else {
            tx.commit().await?;
        }
        Ok(result)
    }
    pub(crate) async fn mark_gemma2_ready(
        &self,
        job: &EmbeddingJob,
        values: &[f32],
        model: &str,
    ) -> anyhow::Result<CasResult> {
        let embedding = pgvector_literal_for_dimensions(values, CHAT_EMBEDDING_DIMENSIONS)?;
        self.finalize(job, Some(embedding), Some(model), None).await
    }
    pub(crate) async fn mark_gemma2_failed(
        &self,
        job: &EmbeddingJob,
        error_kind: &str,
    ) -> anyhow::Result<CasResult> {
        self.finalize(job, None, None, Some(error_kind)).await
    }
}
