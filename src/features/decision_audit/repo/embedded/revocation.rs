//! Shared native equivalent of the three source triggers, intended to run
//! inside the archive/label writer's existing transaction. No action worker.
use super::{
    risk::{RiskComponent, RiskProjection, merge_decision_risk_metrics},
    *,
};

const SCHEMA: &str = include_str!("revocation_schema.sql");

/// The exact verified combined source/action layout is required once *any*
/// Decision-related state exists. Archive-only snapshots retain their ordinary
/// writer semantics; a partial closure must never silently skip revocation.
pub(crate) async fn has_closure(c: &Connection) -> Result<bool> {
    if !has_closure_layout(c).await? {
        return Ok(false);
    }
    let mut rows=c.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','spam_label_events','telegram_new_user_profile_audits','telegram_risk_captcha_challenges') LIMIT 1",()).await?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected native Decision revocation trigger"
    );
    Ok(true)
}

// Same exact layout verification for both the standalone ordinary path and
// private revision-bound seam. Never accept a partially installed closure.
async fn has_closure_layout(c: &Connection) -> Result<bool> {
    let mut rows=c.query("SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('moderation_decision_jobs','spam_label_events','telegram_new_user_profile_audits','telegram_risk_captcha_challenges')",()).await?;
    let mut found = BTreeSet::new();
    while let Some(row) = rows.next().await? {
        found.insert(row.get::<String>(0)?);
    }
    drop(rows);
    if found.is_empty() {
        return Ok(false);
    }
    ensure!(
        found.len() == 4,
        "incomplete native Decision revocation closure"
    );
    let schema = SCHEMA
        .lines()
        .filter(|x| !x.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for ddl in schema.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let name = ddl
            .split_whitespace()
            .nth(2)
            .context("invalid native revocation DDL")?;
        require_definition(c, "table", name, ddl).await?;
    }
    let decision = NATIVE_DECISION_SCHEMA
        .lines()
        .filter(|x| !x.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let ddl = decision
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE moderation_decision_jobs "))
        .context("missing native Decision job DDL")?;
    require_definition(c, "table", "moderation_decision_jobs", ddl).await?;
    require_definition(
        c,
        "table",
        "spam_label_events",
        source::NATIVE_SPAM_LABEL_EVENTS_DDL,
    )
    .await?;
    Ok(true)
}

/// Private synthetic seam: only exact existing RevisionGate authority can
/// qualify the authored search triggers in a future complete owner; unlike
/// ordinary archive-only layout, missing Decision closure is a refusal.
#[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
pub(crate) async fn require_revision_closure_for_test(
    c: &Connection,
    chat: i64,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) -> Result<()> {
    gate.require_audited_shadow_scope_for_test(chat)?;
    ensure!(
        has_closure_layout(c).await?,
        "missing exact revision-bound Decision closure"
    );
    gate.require_writer_tables(
        c,
        &[
            "telegram_messages",
            "spam_label_events",
            "telegram_new_user_profile_audits",
            "telegram_risk_captcha_challenges",
            "moderation_decision_jobs",
        ],
    )
    .await
}

/// Captured before modifying text/edit time; not a public write/authorization.
#[derive(Debug)]
pub(crate) struct OldMessageSource {
    chat: i64,
    message: i32,
    user: Option<i64>,
    text: Option<String>,
    edited: Option<DateTime<Utc>>,
}

/// Capture exactly the OLD fields consumed by the PostgreSQL UPDATE/DELETE
/// trigger. Call in the same writer transaction, not in an independent read.
pub(crate) async fn before_message_change(
    c: &Connection,
    chat: i64,
    message: i32,
) -> Result<Option<OldMessageSource>> {
    if !has_closure(c).await? {
        return Ok(None);
    }
    capture_old_message_source(c, chat, message).await
}

#[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
pub(crate) async fn before_revision_message_change_for_test(
    c: &Connection,
    chat: i64,
    message: i32,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) -> Result<Option<OldMessageSource>> {
    require_revision_closure_for_test(c, chat, gate).await?;
    capture_old_message_source(c, chat, message).await
}

async fn capture_old_message_source(
    c: &Connection,
    chat: i64,
    message: i32,
) -> Result<Option<OldMessageSource>> {
    let mut rows = c
        .query(
            "SELECT user_id,text,edited_at FROM telegram_messages WHERE chat_id=? AND message_id=?",
            (chat, i64::from(message)),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let source = OldMessageSource {
        chat,
        message,
        user: row.get(0)?,
        text: row.get(1)?,
        edited: optional_time(&row, 2)?,
    };
    ensure!(
        rows.next().await?.is_none(),
        "ambiguous native old message source"
    );
    Ok(Some(source))
}

/// Apply the source invalidation after UPDATE/DELETE but before commit. No
/// change to raw-only edits or no-op revisions; status recheck is storage
/// bookkeeping only. Does not issue/restore/delete/challenge anything.
pub(crate) async fn after_message_change(
    c: &Connection,
    old: Option<OldMessageSource>,
    now: DateTime<Utc>,
) -> Result<()> {
    let Some(old) = old else { return Ok(()) };
    let mut rows = c
        .query(
            "SELECT text,edited_at FROM telegram_messages WHERE chat_id=? AND message_id=?",
            (old.chat, i64::from(old.message)),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        if row.get::<Option<String>>(0)? == old.text && optional_time(&row, 1)? == old.edited {
            return Ok(());
        }
    }
    drop(rows);
    let Some(user) = old.user else { return Ok(()) };
    clear_profile(c, old.chat, user, Some(old.message)).await?;
    c.execute("UPDATE telegram_risk_captcha_challenges SET status=CASE WHEN status='failed' THEN 'pending' ELSE status END,setup_next_attempt_at=?1,setup_error_kind='decision_recheck' WHERE chat_id=?2 AND telegram_user_id=?3 AND decision_job_id IN (SELECT id FROM moderation_decision_jobs WHERE chat_id=?2 AND user_id=?3 AND message_id=?4) AND status IN ('pending','failed','preparing')",turso::params![canonical_timestamp(now),old.chat,user,i64::from(old.message)]).await?;
    Ok(())
}

/// Hook for the eventual shared label journal writer. It accepts a just
/// inserted scoped event identity, not a caller-supplied label/user string.
/// The event insert, account label materialization and this hook must share
/// one transaction. Calling with a historical event is not a supported API.
#[cfg(test)] // The actual native label writer remains absent; test-only hook until then.
pub(crate) async fn after_label_insert(
    c: &Connection,
    event_id: i64,
    now: DateTime<Utc>,
) -> Result<()> {
    ensure!(
        has_closure(c).await?,
        "native label revocation closure required"
    );
    let mut rows = c
        .query(
            "SELECT chat_id,telegram_user_id,label FROM spam_label_events WHERE id=?",
            (event_id,),
        )
        .await?;
    let row = rows.next().await?.context("inserted label event absent")?;
    let (chat, user, label) = (
        row.get::<i64>(0)?,
        row.get::<i64>(1)?,
        row.get::<String>(2)?,
    );
    ensure!(rows.next().await?.is_none(), "ambiguous native label event");
    drop(rows);
    if label != "not_spam" {
        return Ok(());
    }
    clear_profile(c, chat, user, None).await?;
    c.execute("UPDATE telegram_risk_captcha_challenges SET setup_next_attempt_at=?1,status=CASE WHEN status='failed' THEN 'pending' ELSE status END,setup_error_kind='decision_recheck' WHERE chat_id=?2 AND telegram_user_id=?3 AND decision_job_id IS NOT NULL AND status IN ('pending','failed','preparing')",turso::params![canonical_timestamp(now),chat,user]).await?;
    Ok(())
}

async fn clear_profile(c: &Connection, chat: i64, user: i64, message: Option<i32>) -> Result<()> {
    let mut rows=c.query("SELECT risk_decision_score,risk_contact_score,risk_score,risk_level,risk_signal_breakdown,risk_baseline_score,risk_baseline_signals,risk_first_message_score,risk_first_message_signals,risk_avatar_score,risk_avatar_signals,risk_personal_channel_score,risk_personal_channel_signals,risk_external_score,risk_external_signals FROM telegram_new_user_profile_audits WHERE chat_id=?1 AND telegram_user_id=?2 AND (?3 IS NULL OR risk_decision_message_id=?3)",turso::params![chat,user,message.map(i64::from)]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let old_decision = i32::try_from(row.get::<i64>(0)?)?;
    let old_contact = i32::try_from(row.get::<i64>(1)?)?;
    let active = old_decision > 0 || old_contact > 0;
    let merge = if active {
        let component = |index: usize| -> Result<RiskComponent> {
            Ok(RiskComponent {
                score: i32::try_from(row.get::<i64>(index)?)?,
                signals: serde_json::from_str(&row.get::<String>(index + 1)?)?,
            })
        };
        let old = RiskProjection {
            baseline: component(5)?,
            first_message: component(7)?,
            avatar: component(9)?,
            personal_channel: component(11)?,
            external: component(13)?,
            decision: RiskComponent {
                score: old_decision,
                signals: vec![],
            },
            contact: RiskComponent {
                score: old_contact,
                signals: vec![],
            },
            score: i32::try_from(row.get::<i64>(2)?)?,
            level: row.get(3)?,
            breakdown: serde_json::from_str(&row.get::<String>(4)?)?,
        };
        let mut new = old.clone();
        new.decision.score = 0;
        new.contact.score = 0;
        merge_decision_risk_metrics(Some(&old), &mut new)?;
        Some((new.score, new.level, serde_json::to_string(&new.breakdown)?))
    } else {
        None
    };
    ensure!(
        rows.next().await?.is_none(),
        "ambiguous native profile projection"
    );
    drop(rows);
    let changed = if let Some((score, level, breakdown)) = merge {
        c.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=NULL,risk_decision_message_id=NULL,risk_decision_score=0,risk_decision_signals='[]',risk_contact_score=0,risk_contact_signals='[]',risk_score=?1,risk_level=?2,risk_signal_breakdown=?3 WHERE chat_id=?4 AND telegram_user_id=?5",turso::params![i64::from(score),level,breakdown,chat,user]).await?
    } else {
        c.execute("UPDATE telegram_new_user_profile_audits SET risk_decision_job_id=NULL,risk_decision_message_id=NULL,risk_decision_score=0,risk_decision_signals='[]',risk_contact_score=0,risk_contact_signals='[]' WHERE chat_id=?1 AND telegram_user_id=?2",(chat,user)).await?
    };
    changed_one(changed)
}

/// Install only the existing exact revocation complement into a new synthetic
/// fixture. Never called by application startup or admission.
#[cfg(test)]
pub(crate) async fn prepare_revocation_fixture(c: &Connection) -> Result<()> {
    let decision = NATIVE_DECISION_SCHEMA
        .lines()
        .filter(|x| !x.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let ddl = decision
        .split(';')
        .map(str::trim)
        .find(|s| s.starts_with("CREATE TABLE moderation_decision_jobs "))
        .context("missing native Decision job DDL")?;
    c.execute(ddl, ()).await?;
    c.execute(source::NATIVE_SPAM_LABEL_EVENTS_DDL, ()).await?;
    let schema = SCHEMA
        .lines()
        .filter(|x| !x.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for ddl in schema.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        c.execute(ddl, ()).await?;
    }
    ensure!(
        has_closure(c).await?,
        "missing synthetic revocation closure"
    );
    Ok(())
}
