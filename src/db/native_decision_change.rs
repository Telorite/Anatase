//! Keep the existing Decision revocation boundary available to native
//! archive/poll writers without widening the opt-in moderation feature.
//! A build without the model cannot safely mutate a Decision closure.

#[cfg(all(test, feature = "moderation"))]
pub(crate) use crate::features::decision_audit::repo::embedded::revocation::has_closure;
#[cfg(feature = "moderation")]
pub(crate) use crate::features::decision_audit::repo::embedded::revocation::{
    OldMessageSource, after_message_change, before_message_change,
};
#[cfg(all(test, feature = "moderation", feature = "search-turso"))]
pub(crate) use crate::features::decision_audit::repo::embedded::revocation::{
    before_revision_message_change_for_test, require_revision_closure_for_test,
};

#[cfg(not(feature = "moderation"))]
mod disabled {
    use anyhow::{Result, ensure};
    use chrono::{DateTime, Utc};
    use turso::Connection;

    /// Unconstructable by ordinary callers; no revocation facts can exist
    /// when the compiled feature cannot validate the source closure.
    pub(crate) struct OldMessageSource {
        _private: (),
    }

    /// The moderation-enabled implementation has the same four sentinel
    /// names and validates the whole closure if any exists. Here we can
    /// only prove absence, never admit partial or complete Decision state.
    pub(crate) async fn has_closure(conn: &Connection) -> Result<bool> {
        let mut rows = conn.query("SELECT 1 FROM sqlite_schema WHERE lower(name) IN ('moderation_decision_jobs','spam_label_events','telegram_new_user_profile_audits','telegram_risk_captcha_challenges') LIMIT 1", ()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "native Decision closure requires the moderation feature"
        );
        Ok(false)
    }

    pub(crate) async fn before_message_change(
        conn: &Connection,
        _chat: i64,
        _message: i32,
    ) -> Result<Option<OldMessageSource>> {
        has_closure(conn).await?;
        Ok(None)
    }

    pub(crate) async fn after_message_change(
        conn: &Connection,
        old: Option<OldMessageSource>,
        _now: DateTime<Utc>,
    ) -> Result<()> {
        ensure!(
            old.is_none(),
            "native Decision facts unavailable without moderation"
        );
        has_closure(conn).await?;
        Ok(())
    }

    // These are synthetic test seams only. No fallback may infer an exact
    // revision-bound Decision closure from the presence of its tables.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn require_revision_closure_for_test<G>(
        _conn: &Connection,
        _chat: i64,
        _gate: &G,
    ) -> Result<()> {
        anyhow::bail!("native revision Decision closure requires the moderation feature")
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn before_revision_message_change_for_test<G>(
        conn: &Connection,
        chat: i64,
        _message: i32,
        gate: &G,
    ) -> Result<Option<OldMessageSource>> {
        require_revision_closure_for_test(conn, chat, gate).await?;
        Ok(None)
    }
}

#[cfg(not(feature = "moderation"))]
pub(crate) use disabled::*;
