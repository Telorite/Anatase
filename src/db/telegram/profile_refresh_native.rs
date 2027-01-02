//! Shared transactional profile reducers. Ordinary, selected and actual-v4
//! callers independently qualify their own scope/schema. This module does
//! not provide AppState admission, queue registration or a wire client.
use super::{ProfileIdentityObservation, UserProfileDetails, normalize_telegram_username};
use crate::db::{turso_native::norm_ddl, turso_time::canonical_pg_timestamp};
use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use turso::{Connection, Value, params_from_iter, transaction::Transaction};
#[cfg(all(test, feature = "search-turso"))]
use turso::{Database, transaction::TransactionBehavior};
#[path = "../../../tools/turso-migration/src/core_observation.rs"]
mod core_observation;

#[cfg(any(
    all(test, feature = "search-turso"),
    all(feature = "turso-origin-audit", unix)
))]
const SCHEMA: &str =
    include_str!("../../../tools/turso-migration/real-schema/composite_voice_v3_native.sql");
const ORDINARY_SCHEMA: &str = include_str!(
    "../../../tools/turso-migration/real-schema/unified_ordered_rules_avatar_claim_v2_native.sql"
);
const TABLES: &[&str] = &[
    "telegram_user_profiles",
    "telegram_username_aliases",
    "telegram_profile_identity_observations",
    "telegram_messages",
];
const OBSERVATIONS: &str = "telegram_profile_identity_observations";

/// Receipt provenance admitted only by the independent exact-copy fixture.
/// This is intentionally not accepted by the V8 projection/owner.
#[cfg(all(test, feature = "search-turso"))]
pub(crate) struct AuditedProfileProbe {
    db: Database,
    chat: i64,
    schema_cookie: i64,
    imported_max: i64,
    queue_claimed: std::sync::atomic::AtomicBool,
    composed: Option<(
        std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        crate::db::native_stage::NativeProjectionPlan,
    )>,
}
pub(crate) struct RefreshToken {
    user: i64,
    row: Vec<Value>,
    failure_count: i32,
}
/// The same typed freshness decoder is used by direct begin and the selected
/// persisted-author recovery scan; no SQL lexical timestamp approximation.
fn freshness(row: &turso::Row, offset: usize, now: DateTime<Utc>) -> anyhow::Result<(bool, i32)> {
    let (facts, failure_count) = super::profile_freshness::native_facts(row, offset)?;
    Ok((facts.due(now), failure_count))
}

async fn scalar(conn: &Connection, sql: &str) -> anyhow::Result<i64> {
    let mut rs = conn.query(sql, ()).await?;
    let value = rs
        .next()
        .await?
        .context("missing profile scalar")?
        .get::<i64>(0)?;
    ensure!(rs.next().await?.is_none(), "multiple profile scalars");
    Ok(value)
}
#[cfg(any(
    all(test, feature = "search-turso"),
    all(feature = "turso-origin-audit", unix)
))]
async fn require_layout(conn: &Connection, composed: bool) -> anyhow::Result<()> {
    require_profile_layout(conn, SCHEMA, composed).await
}

async fn require_profile_layout(
    conn: &Connection,
    schema: &str,
    composed: bool,
) -> anyhow::Result<()> {
    for table in TABLES {
        let prefix = format!("CREATE TABLE {table} (");
        let expected = schema
            .split(';')
            .map(str::trim)
            .find(|s| s.starts_with(&prefix))
            .context("missing authored profile dependency")?;
        let mut rs = conn
            .query(
                "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?1",
                (*table,),
            )
            .await?;
        let actual = rs
            .next()
            .await?
            .context("missing profile table")?
            .get::<String>(0)?;
        ensure!(
            norm_ddl(&actual) == norm_ddl(expected) && rs.next().await?.is_none(),
            "incompatible profile table {table}"
        );
        drop(rs);
        if !composed {
            let mut rs = conn
                .query(
                    "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1",
                    (*table,),
                )
                .await?;
            ensure!(
                rs.next().await?.is_none(),
                "unsupported independent profile trigger"
            );
        }
    }
    // Exact authored observation indexes, including the public ID uniqueness
    // and natural composite key. No broad observed-schema acceptance.
    let expected: std::collections::BTreeSet<_> = schema
        .split(';')
        .map(str::trim)
        .filter(|s| s.starts_with("CREATE INDEX ") || s.starts_with("CREATE UNIQUE INDEX "))
        .filter(|s| s.contains(" ON telegram_profile_identity_observations("))
        .map(norm_ddl)
        .collect();
    ensure!(
        expected.len() == 4,
        "authored profile observation index set"
    );
    let mut rs = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type='index' AND tbl_name=?1 AND sql IS NOT NULL",
            (OBSERVATIONS,),
        )
        .await?;
    let mut actual = std::collections::BTreeSet::new();
    while let Some(row) = rs.next().await? {
        actual.insert(norm_ddl(&row.get::<String>(0)?));
    }
    ensure!(actual == expected, "profile observation index drift");
    ensure!(
        scalar(conn, "PRAGMA foreign_keys").await? == 1,
        "profile FK enforcement disabled"
    );
    let _resolved = conn
        .prepare("SELECT nextval('anatase_profile_observation_ids')")
        .await?;
    Ok(())
}
/// Independent ordinary profile storage preflight, under the archive's
/// own transaction. The supplied source floor is an independent migration
/// input, not inferred from retained observation IDs.
pub(super) async fn ordinary_profile_preflight(
    tx: &Transaction<'_>,
    floor: i64,
) -> anyhow::Result<(i64, i64)> {
    require_profile_layout(tx, ORDINARY_SCHEMA, false).await?;
    let highest = observation_high_water_on(tx, floor).await?;
    let cookie = scalar(tx, "PRAGMA schema_version").await?;
    Ok((cookie, highest))
}

#[cfg(all(test, feature = "search-turso"))]
impl AuditedProfileProbe {
    /// Caller must authenticate the complete independent immutable fixture
    /// receipt and copy before opening; source floor5, retained max50.
    pub(crate) async fn from_exact_empty_rag_fixture(
        db: Database,
        chat: i64,
    ) -> anyhow::Result<Self> {
        ensure!(
            chat == -1004242,
            "independent profile fixture scope mismatch"
        );
        let conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        require_layout(&conn, false).await?;
        ensure!(
            scalar(
                &conn,
                "SELECT count(*) FROM telegram_profile_identity_observations"
            )
            .await?
                == 3,
            "profile fixture row count changed"
        );
        ensure!(
            scalar(
                &conn,
                "SELECT max(observation_id) FROM telegram_profile_identity_observations"
            )
            .await?
                == 50,
            "profile fixture high-water changed"
        );
        let cookie = scalar(&conn, "PRAGMA schema_version").await?;
        Ok(Self {
            db,
            chat,
            schema_cookie: cookie,
            imported_max: 50,
            queue_claimed: std::sync::atomic::AtomicBool::new(false),
            composed: None,
        })
    }
    pub(crate) async fn from_revision_writer(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        let chat = writer.scope_chat_id();
        let activation = gate
            .personal_activation()
            .context("missing composed profile owner")?;
        let plan = activation.base_plan()?;
        ensure!(
            activation.is_composed() && plan.profile_observation_floor == Some(51),
            "missing distinct composed profile observation plan"
        );
        let db = gate.database();
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        gate.require_writer_tables(&tx, TABLES).await?;
        require_layout(&tx, true).await?;
        plan.validate_profile_observation_floor(&tx, false).await?;
        let schema_cookie = scalar(&tx, "PRAGMA schema_version").await?;
        tx.commit().await?;
        drop(conn);
        Ok(Self {
            db,
            chat,
            schema_cookie,
            imported_max: 50,
            queue_claimed: std::sync::atomic::AtomicBool::new(false),
            composed: Some((gate, plan)),
        })
    }
    pub(crate) fn claim_selected_queue(&self) -> anyhow::Result<()> {
        ensure!(
            self.composed.is_some()
                && self
                    .queue_claimed
                    .compare_exchange(
                        false,
                        true,
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire
                    )
                    .is_ok(),
            "selected profile queue already registered or unqualified owner"
        );
        Ok(())
    }
    pub(crate) fn scope_chat(&self) -> i64 {
        self.chat
    }

    async fn guard(&self, conn: &Connection) -> anyhow::Result<()> {
        ensure!(
            scalar(conn, "PRAGMA schema_version").await? == self.schema_cookie,
            "independent profile schema changed"
        );
        if let Some((gate, plan)) = &self.composed {
            gate.require_writer_tables(conn, TABLES).await?;
            plan.validate_profile_observation_floor(conn, false).await?;
        }
        require_layout(conn, self.composed.is_some()).await
    }
    /// Exact PG eligibility for already archived authors. No missing-row
    /// insert and no bot/global-only lookup in this independent probe.
    pub(crate) async fn begin(
        &self,
        user: i64,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Option<RefreshToken>> {
        let mut conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.guard(&tx).await?;
        let token = begin_profile_on(&tx, self.chat, user, now).await?;
        tx.commit().await?;
        Ok(token)
    }
    /// One bounded, ordered page of actual scoped archived profile rows.
    /// A due decision uses exact `begin` semantics in this same verified
    /// read snapshot; the worker rechecks with begin before any network I/O.
    pub(crate) async fn recovery_page(
        &self,
        after: i64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> anyhow::Result<Vec<(i64, bool)>> {
        ensure!(
            self.composed.is_some() && after >= 0 && (1..=256).contains(&limit),
            "unqualified profile recovery page"
        );
        let mut conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.guard(&tx).await?;
        let result = recovery_page_on(&tx, self.chat, after, limit, now).await?;
        tx.commit().await?;
        Ok(result)
    }

    /// Commit partial-success details and the actual public observation and
    /// aliases atomically. Stale source token refuses before any writes.
    pub(crate) async fn finish(
        &self,
        token: RefreshToken,
        details: UserProfileDetails,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.finish_inner(token, details, now, false).await
    }
    /// Fixture-only failure after all effects, before external observation.
    pub(crate) async fn finish_with_rollback_probe(
        &self,
        token: RefreshToken,
        details: UserProfileDetails,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.finish_inner(token, details, now, true).await
    }
    async fn finish_inner(
        &self,
        token: RefreshToken,
        details: UserProfileDetails,
        now: DateTime<Utc>,
        rollback_probe: bool,
    ) -> anyhow::Result<()> {
        ensure!(
            details.telegram_user_id == token.user,
            "profile response identity mismatch"
        );
        let mut conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.guard(&tx).await?;
        finish_profile_on(&tx, self.chat, self.imported_max, token, details, now).await?;
        // The pinned sequence engine compacts its backing B-tree at
        // COMMIT; only the pre-mutation snapshot can require one row.
        // nextval + the natural-key upsert remain in this same transaction.
        if rollback_probe {
            tx.rollback().await?;
            anyhow::bail!("fixture profile transaction rolled back before commit");
        }
        tx.commit().await?;
        Ok(())
    }
    pub(crate) async fn fail(
        &self,
        token: RefreshToken,
        error: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let mut conn = self.db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.guard(&tx).await?;
        fail_profile_on(&tx, self.chat, token, error, now).await?;
        tx.commit().await?;
        Ok(())
    }
}
// These are the existing selected profile reducers, running only inside a
// caller-held transaction. The wrapper owns admission, commit and rollback.
async fn scoped_profile_row(conn: &Connection, chat: i64, user: i64) -> anyhow::Result<Vec<Value>> {
    ensure!(user > 0, "invalid refresh user");
    let mut rs=conn.query("SELECT p.* FROM telegram_user_profiles p WHERE p.telegram_user_id=?1 AND EXISTS(SELECT 1 FROM telegram_messages m WHERE m.user_id=p.telegram_user_id AND m.chat_id=?2)",(user,chat)).await?;
    let row = rs.next().await?.context("no scoped archived profile")?;
    let raw = (0..row.column_count())
        .map(|i| row.get_value(i))
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(rs.next().await?.is_none(), "duplicate profile");
    Ok(raw)
}

pub(super) async fn begin_profile_on(
    tx: &Transaction<'_>,
    chat: i64,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<RefreshToken>> {
    let raw = scoped_profile_row(tx, chat, user).await?;
    let mut rows=tx.query("SELECT is_bot,profile_refreshed_at,personal_channel_refreshed_at,profile_refresh_error,profile_refresh_retry_at,profile_refresh_failure_count FROM telegram_user_profiles WHERE telegram_user_id=?1",(user,)).await?;
    let row = rows.next().await?.context("profile freshness missing")?;
    let (due, failure_count) = freshness(&row, 0, now)?;
    ensure!(rows.next().await?.is_none(), "duplicate profile freshness");
    drop(rows);
    Ok(due.then_some(RefreshToken {
        user,
        row: raw,
        failure_count,
    }))
}

#[cfg(any(
    all(test, feature = "search-turso"),
    all(feature = "turso-origin-audit", unix)
))]
async fn recovery_page_on(
    tx: &Transaction<'_>,
    chat: i64,
    after: i64,
    limit: usize,
    now: DateTime<Utc>,
) -> anyhow::Result<Vec<(i64, bool)>> {
    ensure!(
        after >= 0 && (1..=256).contains(&limit),
        "invalid profile recovery page"
    );
    let mut rows=tx.query("SELECT p.telegram_user_id,p.is_bot,p.profile_refreshed_at,p.personal_channel_refreshed_at,p.profile_refresh_error,p.profile_refresh_retry_at,p.profile_refresh_failure_count FROM telegram_user_profiles p WHERE p.telegram_user_id>?1 AND EXISTS(SELECT 1 FROM telegram_messages m WHERE m.user_id=p.telegram_user_id AND m.chat_id=?2) ORDER BY p.telegram_user_id LIMIT ?3",(after,chat,i64::try_from(limit)?)).await?;
    let mut result = Vec::new();
    let mut previous = after;
    while let Some(row) = rows.next().await? {
        let user = row.get::<i64>(0)?;
        ensure!(
            user > previous && result.len() < limit,
            "invalid profile recovery page ordering"
        );
        let (due, _) = freshness(&row, 1, now)?;
        result.push((user, due));
        previous = user;
    }
    drop(rows);
    Ok(result)
}

pub(super) async fn finish_profile_on(
    tx: &Transaction<'_>,
    chat: i64,
    imported_max: i64,
    token: RefreshToken,
    details: UserProfileDetails,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    ensure!(
        details.telegram_user_id == token.user,
        "profile response identity mismatch"
    );
    ensure!(
        scoped_profile_row(tx, chat, token.user).await? == token.row,
        "stale profile observation"
    );
    let clock = canonical_pg_timestamp(now)?;
    let retry = retry_at(now, token.failure_count)?;
    if !details.chat_fetched && details.profile_refresh_error.is_some() {
        token
            .failure_count
            .checked_add(1)
            .context("profile failure counter exhausted")?;
    }
    let observation = ProfileIdentityObservation::from_details(&details);
    let usernames = details
        .active_usernames
        .as_deref()
        .unwrap_or_default()
        .iter()
        .chain(details.username.iter())
        .filter_map(|u| normalize_telegram_username(u))
        .collect::<std::collections::BTreeSet<_>>();
    let text = |v: Option<String>| v.map_or(Value::Null, Value::Text);
    let optnum = |v: Option<i64>| v.map_or(Value::Null, Value::Integer);
    let opttime = |v: Option<DateTime<Utc>>| -> anyhow::Result<Value> {
        Ok(text(v.map(canonical_pg_timestamp).transpose()?))
    };
    let args = vec![
        Value::Integer(token.user),
        text(details.username),
        text(details.first_name),
        text(details.last_name),
        text(details.bio),
        text(details.small_photo_file_id),
        text(details.small_photo_file_unique_id),
        text(details.big_photo_file_id),
        text(details.big_photo_file_unique_id),
        text(details.profile_photo_file_id),
        text(details.profile_photo_file_unique_id),
        optnum(details.profile_photo_width.map(i64::from)),
        optnum(details.profile_photo_height.map(i64::from)),
        optnum(details.profile_photo_count.map(i64::from)),
        text(details.emoji_status_custom_emoji_id),
        optnum(details.profile_accent_color_id.map(i64::from)),
        optnum(details.personal_channel_chat_id),
        text(details.personal_channel_title),
        text(details.personal_channel_username),
        optnum(details.personal_channel_message_count.map(i64::from)),
        optnum(details.personal_channel_last_message_id.map(i64::from)),
        opttime(details.personal_channel_last_message_at)?,
        text(details.personal_channel_last_text),
        Value::Integer(i64::from(details.personal_channel_has_adult_links)),
        text(
            details
                .personal_channel_raw_json
                .map(|v| serde_json::to_string(&v))
                .transpose()?,
        ),
        opttime(details.personal_channel_refreshed_at)?,
        text(details.personal_channel_fetch_error),
        Value::Text(serde_json::to_string(&details.raw_json)?),
        Value::Integer(i64::from(details.chat_fetched)),
        text(details.profile_refresh_error),
        Value::Integer(i64::from(details.photos_fetched)),
        Value::Text(clock.clone()),
        Value::Text(retry),
    ];
    ensure!(
        tx.execute(DETAILS_SQL, params_from_iter(args)).await? == 1,
        "profile update lost"
    );
    if details.chat_fetched {
        let public_id = core_observation::upsert_core_observation_in_transaction(
            tx,
            &core_observation::CoreObservation {
                telegram_user_id: observation.telegram_user_id,
                snapshot_key: &observation.snapshot_key,
                username_normalized: observation.username_normalized.as_deref(),
                display_name_normalized: observation.display_name_normalized.as_deref(),
                profile_photo_file_unique_id: observation.profile_photo_file_unique_id.as_deref(),
            },
            &clock,
            None,
        )
        .await?;
        ensure!(public_id > 0, "invalid profile public identity");
        ensure!(
            scalar(
                tx,
                "SELECT max(observation_id) FROM telegram_profile_identity_observations"
            )
            .await?
                >= imported_max,
            "profile imported high-water lost"
        );
        tx.execute("UPDATE telegram_username_aliases SET is_active=0 WHERE telegram_peer_id=?1 AND peer_type='user'",(token.user,)).await?;
        for username in usernames {
            tx.execute("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES(?1,?2,'user','profile_refresh',?3,1) ON CONFLICT(username_normalized,telegram_peer_id,peer_type,source) DO UPDATE SET observed_at=excluded.observed_at,is_active=1",(username.as_str(),token.user,clock.as_str())).await?;
        }
    }
    Ok(())
}

pub(super) async fn fail_profile_on(
    tx: &Transaction<'_>,
    chat: i64,
    token: RefreshToken,
    error: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    ensure!(
        scoped_profile_row(tx, chat, token.user).await? == token.row,
        "stale failed profile observation"
    );
    let failures = token
        .failure_count
        .checked_add(1)
        .context("profile failure counter exhausted")?;
    ensure!(tx.execute("UPDATE telegram_user_profiles SET profile_refresh_error=?2,profile_refresh_failure_count=?3,profile_refresh_retry_at=?4,updated_at=?5 WHERE telegram_user_id=?1",(token.user,error,failures,retry_at(now,token.failure_count)?,canonical_pg_timestamp(now)?)).await?==1,"profile failure update lost");
    Ok(())
}

#[cfg(all(feature = "turso-origin-audit", unix))]
use crate::{
    db::{ActualProfileOperation, ActualSyntheticRuntimeOwner},
    features::search_turso::native_revision::RevisionGate,
};
#[cfg(all(feature = "turso-origin-audit", unix))]
use std::sync::Arc;

/// Opaque one-use token ties the exact pre-fetch profile row to this same
/// admitted owner and chat. It is not a storage or publication capability.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualV4RefreshToken {
    owner: Arc<ActualSyntheticRuntimeOwner>,
    chat: i64,
    inner: RefreshToken,
}

#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualV4RefreshToken {
    pub(crate) fn user(&self) -> i64 {
        self.inner.user
    }
    fn require_owner(
        &self,
        owner: &Arc<ActualSyntheticRuntimeOwner>,
        chat: i64,
    ) -> anyhow::Result<()> {
        ensure!(
            Arc::ptr_eq(&self.owner, owner) && self.chat == chat,
            "actual profile token owner/scope mismatch"
        );
        Ok(())
    }
}

/// The controller checks the exact same typed observation fields as the
/// real reducer, rather than inventing a second normalization policy.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) fn actual_profile_observation_fields(
    details: &UserProfileDetails,
) -> (String, Option<String>, Option<String>, Option<String>) {
    let observation = ProfileIdentityObservation::from_details(details);
    (
        observation.snapshot_key,
        observation.username_normalized,
        observation.display_name_normalized,
        observation.profile_photo_file_unique_id,
    )
}

/// Read-only named allocator state on the same held transaction. The first
/// candidate is independently verified source evidence, never inferred
/// from the retained maximum. Source sequence gaps and empty history are
/// valid; an allocation may skip on natural-key conflict.
async fn observation_high_water_on(tx: &Transaction<'_>, floor: i64) -> anyhow::Result<i64> {
    ensure!(
        (1..i64::MAX).contains(&floor),
        "invalid actual observation floor"
    );
    let mut rows = tx.query("SELECT value,is_called,start,inc,min,max,cycle FROM __turso_internal_seq_anatase_profile_observation_ids", ()).await?;
    let row = rows
        .next()
        .await?
        .context("missing actual named observation allocator")?;
    let value = row.get::<i64>(0)?;
    let called = row.get::<i64>(1)?;
    ensure!(
        rows.next().await?.is_none()
            && row.get::<i64>(2)? == floor
            && row.get::<i64>(3)? == 1
            && row.get::<i64>(4)? == 1
            && row.get::<i64>(5)? == i64::MAX
            && row.get::<i64>(6)? == 0
            && (floor..i64::MAX).contains(&value)
            && matches!(called, 0 | 1)
            && (called != 0 || value == floor),
        "actual observation allocator metadata/watermark mismatch"
    );
    drop(rows);
    let mut rows = tx
        .query(
            "SELECT max(observation_id) FROM telegram_profile_identity_observations",
            (),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .context("missing actual observation maximum")?;
    let highest = match row.get_value(0)? {
        Value::Null => 0,
        Value::Integer(value) => value,
        _ => anyhow::bail!("noninteger actual observation maximum"),
    };
    ensure!(
        rows.next().await?.is_none()
            && (if called == 0 {
                highest < value
            } else {
                highest <= value
            }),
        "actual observation allocator below retained IDs"
    );
    Ok(highest)
}

#[cfg(all(feature = "turso-origin-audit", unix))]
async fn require_actual_profile_on(
    owner: &Arc<ActualSyntheticRuntimeOwner>,
    revision: &RevisionGate,
    tx: &Transaction<'_>,
    op: ActualProfileOperation,
) -> anyhow::Result<(i64, i64)> {
    owner.require_profile_transition(op)?;
    let (chat, floor) = owner.profile_observation_floor()?;
    ensure!(
        revision.matches_actual_v4(owner),
        "actual profile revision owner mismatch"
    );
    revision.require_writer_tables(tx, TABLES).await?;
    require_layout(tx, true).await?;
    let highest = observation_high_water_on(tx, floor).await?;
    Ok((chat, highest))
}

#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_v4_recovery_page_on(
    owner: &Arc<ActualSyntheticRuntimeOwner>,
    revision: &RevisionGate,
    tx: &Transaction<'_>,
    after: i64,
    limit: usize,
    now: DateTime<Utc>,
) -> anyhow::Result<Vec<(i64, bool)>> {
    let (chat, _) =
        require_actual_profile_on(owner, revision, tx, ActualProfileOperation::Select).await?;
    let page = recovery_page_on(tx, chat, after, limit, now).await?;
    owner.require_profile_transition(ActualProfileOperation::Select)?;
    Ok(page)
}

#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn begin_actual_v4_profile_on(
    owner: &Arc<ActualSyntheticRuntimeOwner>,
    revision: &RevisionGate,
    tx: &Transaction<'_>,
    user: i64,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<ActualV4RefreshToken>> {
    let (chat, _) =
        require_actual_profile_on(owner, revision, tx, ActualProfileOperation::Select).await?;
    let inner = begin_profile_on(tx, chat, user, now).await?;
    owner.require_profile_transition(ActualProfileOperation::Select)?;
    Ok(inner.map(|inner| ActualV4RefreshToken {
        owner: owner.clone(),
        chat,
        inner,
    }))
}

/// The controller owns the immediate transaction, independent checkpoint,
/// effect verification and publication. No provider or observer can run here.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn finish_actual_v4_profile_on(
    owner: &Arc<ActualSyntheticRuntimeOwner>,
    revision: &RevisionGate,
    tx: &Transaction<'_>,
    token: ActualV4RefreshToken,
    details: UserProfileDetails,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    ensure!(
        details.telegram_user_id == token.user(),
        "profile response identity mismatch"
    );
    // Only the authored all-success synthetic path is qualified here.
    // The existing selected wrapper retains its partial-result semantics.
    ensure!(
        details.chat_fetched
            && details.photos_fetched
            && details.personal_channel_refreshed_at.is_some()
            && details.profile_refresh_error.is_none()
            && details.personal_channel_fetch_error.is_none(),
        "unqualified actual partial profile response"
    );
    let (chat, highest) =
        require_actual_profile_on(owner, revision, tx, ActualProfileOperation::Finish).await?;
    token.require_owner(owner, chat)?;
    finish_profile_on(tx, chat, highest, token.inner, details, now).await?;
    // The pinned sequence engine compacts its backing B-tree at commit;
    // do not inspect the uncommitted physical sequence representation.
    owner.require_profile_transition(ActualProfileOperation::Finish)
}

#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn fail_actual_v4_profile_on(
    owner: &Arc<ActualSyntheticRuntimeOwner>,
    revision: &RevisionGate,
    tx: &Transaction<'_>,
    token: ActualV4RefreshToken,
    error: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    ensure!(
        error == "synthetic_profile_fetch_failed",
        "unqualified actual profile failure category"
    );
    let (chat, _) =
        require_actual_profile_on(owner, revision, tx, ActualProfileOperation::Finish).await?;
    token.require_owner(owner, chat)?;
    fail_profile_on(tx, chat, token.inner, error, now).await?;
    owner.require_profile_transition(ActualProfileOperation::Finish)
}

/// Exact existing retry schedule for independent controller readback.
/// A malformed count must not reach the existing nonnegative retry reducer.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) fn actual_profile_retry_at(now: DateTime<Utc>, failures: i32) -> anyhow::Result<String> {
    ensure!(failures >= 0, "negative profile failure count");
    retry_at(now, failures)
}

fn retry_at(now: DateTime<Utc>, failures: i32) -> anyhow::Result<String> {
    canonical_pg_timestamp(
        now.checked_add_signed(chrono::Duration::seconds(
            (60_i64 << failures.min(9)).min(21600),
        ))
        .context("profile retry overflow")?,
    )
}

// Existing PG conflict update conditions, translated to the native
// existing-row update and canonical clock/JSON representation.
const DETAILS_SQL: &str = r#"UPDATE telegram_user_profiles SET
            username = case when ?29 then ?2 else telegram_user_profiles.username end,
            first_name = case
                when ?29 then coalesce(?3, telegram_user_profiles.first_name)
                else telegram_user_profiles.first_name
            end,
            last_name = case
                when ?29 then coalesce(?4, telegram_user_profiles.last_name)
                else telegram_user_profiles.last_name
            end,
            bio = case when ?29 then ?5 else telegram_user_profiles.bio end,
            profile_photo_small_file_id = case
                when ?29 then ?6
                else telegram_user_profiles.profile_photo_small_file_id
            end,
            profile_photo_small_file_unique_id = case
                when ?29 then ?7
                else telegram_user_profiles.profile_photo_small_file_unique_id
            end,
            profile_photo_big_file_id = case
                when ?29 then ?8
                else telegram_user_profiles.profile_photo_big_file_id
            end,
            profile_photo_big_file_unique_id = case
                when ?29 then ?9
                else telegram_user_profiles.profile_photo_big_file_unique_id
            end,
            profile_photo_file_id = case
                when ?31 then ?10
                else telegram_user_profiles.profile_photo_file_id
            end,
            profile_photo_file_unique_id = case
                when ?31 then ?11
                else telegram_user_profiles.profile_photo_file_unique_id
            end,
            profile_photo_width = case
                when ?31 then ?12
                else telegram_user_profiles.profile_photo_width
            end,
            profile_photo_height = case
                when ?31 then ?13
                else telegram_user_profiles.profile_photo_height
            end,
            profile_photo_count = case
                when ?31 then ?14
                else telegram_user_profiles.profile_photo_count
            end,
            emoji_status_custom_emoji_id = case
                when ?29 then ?15
                else telegram_user_profiles.emoji_status_custom_emoji_id
            end,
            profile_accent_color_id = case
                when ?29 then ?16
                else telegram_user_profiles.profile_accent_color_id
            end,
            personal_channel_chat_id = case
                when ?26 is not null
                then ?17
                else telegram_user_profiles.personal_channel_chat_id
            end,
            personal_channel_title = case
                when ?26 is not null
                then ?18
                else telegram_user_profiles.personal_channel_title
            end,
            personal_channel_username = case
                when ?26 is not null
                then ?19
                else telegram_user_profiles.personal_channel_username
            end,
            personal_channel_message_count = case
                when ?26 is not null
                then ?20
                else telegram_user_profiles.personal_channel_message_count
            end,
            personal_channel_last_message_id = case
                when ?26 is not null
                then ?21
                else telegram_user_profiles.personal_channel_last_message_id
            end,
            personal_channel_last_message_at = case
                when ?26 is not null
                then ?22
                else telegram_user_profiles.personal_channel_last_message_at
            end,
            personal_channel_last_text = case
                when ?26 is not null
                then ?23
                else telegram_user_profiles.personal_channel_last_text
            end,
            personal_channel_has_adult_links = case
                when ?26 is not null
                then ?24
                else telegram_user_profiles.personal_channel_has_adult_links
            end,
            personal_channel_raw_json = case
                when ?26 is not null
                then ?25
                else telegram_user_profiles.personal_channel_raw_json
            end,
            personal_channel_refreshed_at = ?26,
            personal_channel_fetch_error = ?27,
            profile_raw_json = case
                when ?29 then ?28
                else telegram_user_profiles.profile_raw_json
            end,
            profile_refreshed_at = case
                when ?29 then ?32
                else telegram_user_profiles.profile_refreshed_at
            end,
            profile_refresh_error = case
                when ?29 then null
                when ?30 is not null then ?30
                else telegram_user_profiles.profile_refresh_error
            end,
            profile_refresh_failure_count = case
                when ?29 then 0
                when ?30 is not null then telegram_user_profiles.profile_refresh_failure_count + 1
                else telegram_user_profiles.profile_refresh_failure_count
            end,
            profile_refresh_retry_at = case
                when ?29 then null
                when ?30 is not null then ?33
                else telegram_user_profiles.profile_refresh_retry_at
            end,
            updated_at = ?32 WHERE telegram_user_id=?1"#;
