//! Non-authorizing cursor facts in the actual-only owner singleton.
//! Only the explicit verified local genesis entry may initialize an owner.
//! No runtime cursor mutation, lease, poller or ACK here.
//! The future receipt transaction must supply independently verified current
//! control/freeze and receive-order evidence, not infer either from these rows.
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use sha2::{Digest, Sha256};
use teloxide::types::{Update, UpdateId, UpdateKind};
use turso::{Value, transaction::Transaction};

use crate::db::inbox::Preadmission;

// Locked telorite-core 0.17.0 UpdateId is u32; as_offset is i64(id)+1.
// Zero is explicit non-acknowledging discovery; no negative/drop offset.
const MAX_OFFSET: i64 = u32::MAX as i64 + 1;
// Conservative local freshness ceiling, *not* an independent freeze or
// network-arrival proof. External expiry may be much earlier. A stale
// positive cursor must refuse, never automatically reset to zero.
const MAX_POSITIVE_AGE_SECS: i64 = 24 * 60 * 60;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct CursorIdentity {
    pub(super) bot: i64,
    pub(super) chat: i64,
    pub(super) generation: i64,
    pub(super) profile_digest: [u8; 32],
    pub(super) source_binding_digest: [u8; 32],
    pub(super) domain: [u8; 32],
    pub(super) epoch: String,
    pub(super) freeze: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct CursorState {
    identity: CursorIdentity,
    next_offset: i64,
    serial: i64,
    observed_at: Option<i64>,
}

/// Independently expected current cursor/predecessor context for a single
/// operation. The digest must come from the trusted current control state,
/// not from readback of the offered owner row. Time is supplied separately
/// by that caller; checking these facts is not proof of a persisted CAS.
pub(super) struct ExpectedCursor<'a> {
    pub(super) identity: &'a CursorIdentity,
    pub(super) checkpoint_sha256: [u8; 32],
    pub(super) not_before: i64,
    pub(super) expires_at: i64,
}

fn blob32(value: Value) -> Result<[u8; 32]> {
    let Value::Blob(bytes) = value else {
        anyhow::bail!("actual cursor missing or malformed blob");
    };
    bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("actual cursor blob width mismatch"))
}

impl CursorState {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.identity.bot > 0
                && self.identity.chat < 0
                && self.identity.generation > 0
                && self.identity.epoch.len() == 32
                && self
                    .identity
                    .epoch
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
                && (0..=MAX_OFFSET).contains(&self.next_offset)
                && self.serial >= 0
                && match (self.next_offset, self.serial, self.observed_at) {
                    (0, 0, None) => true,
                    (n, s, Some(t)) => n > 0 && s > 0 && t > 0,
                    _ => false,
                },
            "actual cursor identity or state shape mismatch"
        );
        Ok(())
    }

    fn digest(&self) -> Result<[u8; 32]> {
        self.validate()?;
        let mut h = Sha256::new();
        h.update(b"anatase-actual-ingress-cursor-checkpoint-v1");
        h.update(serde_json::to_vec(self)?);
        Ok(h.finalize().into())
    }

    fn require_current(&self, expected: &ExpectedCursor<'_>, now: i64) -> Result<()> {
        ensure!(
            self.identity == *expected.identity
                && self.digest()? == expected.checkpoint_sha256
                && expected.not_before > 0
                && expected.not_before <= now
                && now < expected.expires_at,
            "actual cursor expected checkpoint/fence mismatch"
        );
        if let Some(observed) = self.observed_at {
            ensure!(
                observed <= now
                    && now
                        .checked_sub(observed)
                        .is_some_and(|age| age < MAX_POSITIVE_AGE_SECS)
                    && observed
                        .checked_add(MAX_POSITIVE_AGE_SECS)
                        .is_some_and(|deadline| expected.expires_at <= deadline),
                "actual cursor positive offset freshness mismatch"
            );
        }
        Ok(())
    }
}

/// Reuse the canonical cursor digest for the independently pinned external
/// runtime checkpoint. This validates data shape only, never reads or adopts
/// a database cursor and never grants any polling authority.
pub(super) fn cursor_checkpoint_digest(
    identity: &CursorIdentity,
    next_offset: i64,
    serial: i64,
    observed_at: Option<i64>,
) -> Result<[u8; 32]> {
    CursorState {
        identity: identity.clone(),
        next_offset,
        serial,
        observed_at,
    }
    .digest()
}

/// Apply the same existing bounded freshness and independent checkpoint
/// policy without opening any storage or returning a request permission.
pub(super) fn require_independent_cursor_fields(
    expected: &ExpectedCursor<'_>,
    next_offset: i64,
    serial: i64,
    observed_at: Option<i64>,
    now: i64,
) -> Result<()> {
    CursorState {
        identity: expected.identity.clone(),
        next_offset,
        serial,
        observed_at,
    }
    .require_current(expected, now)
}

/// Read the exact current bound owner in the caller's held immediate
/// transaction. The old unbound owner shape is deliberately refused, not
/// interpreted as offset zero. No write handle is returned.
async fn read_on(tx: &turso::Connection) -> Result<CursorState> {
    let mut rows = tx.query("SELECT bot_id,scope_chat,generation,profile_digest,source_binding_digest,cursor_domain,cursor_epoch,cursor_freeze,cursor_next_offset,cursor_serial,cursor_observed_at FROM telegram_ingress_owner LIMIT 2", ()).await?;
    let row = rows.next().await?.context("actual cursor owner missing")?;
    let state = CursorState {
        identity: CursorIdentity {
            bot: row.get(0)?,
            chat: row.get(1)?,
            generation: row.get(2)?,
            profile_digest: blob32(row.get_value(3)?)?,
            source_binding_digest: blob32(row.get_value(4)?)?,
            domain: blob32(row.get_value(5)?)?,
            epoch: row.get(6)?,
            freeze: blob32(row.get_value(7)?)?,
        },
        next_offset: row.get(8)?,
        serial: row.get(9)?,
        observed_at: row.get(10)?,
    };
    ensure!(
        rows.next().await?.is_none(),
        "multiple actual cursor owners"
    );
    state.validate()?;
    Ok(state)
}

/// Row-level inputs only, deliberately private to this module. The future
/// actual admission entry must obtain these from the independently approved
/// current control/freeze/domain, exact scoped full66 Prepared+index proof,
/// and immutable terminal legacy evidence under the same retained locks.
/// Offline receipts alone cannot create this; the explicit locked local
/// initializer is the only non-test caller.
#[derive(Clone)]
pub(super) struct GenesisOwnerFacts {
    identity: CursorIdentity,
    legacy_count: i64,
    legacy_digest: [u8; 32],
    started_at: chrono::DateTime<chrono::Utc>,
    expected_cursor_sha256: [u8; 32],
}

/// Private row kernel for first-native genesis only. The future reviewed
/// outer initializer must re-verify the complete prepared logical/source/
/// allocator/index pins and independently current stopped-poller fence in
/// this same held immediate transaction before calling it, then commit,
/// close and independently qualify the resulting image. This function does
/// not acquire a lock, start a transaction, commit or authorize any request.
async fn insert_discovery_owner_on(
    tx: &Transaction<'_>,
    facts: &GenesisOwnerFacts,
) -> Result<[u8; 32]> {
    let id = &facts.identity;
    let initial = CursorState {
        identity: id.clone(),
        next_offset: 0,
        serial: 0,
        observed_at: None,
    };
    let digest = initial.digest()?;
    ensure!(
        id.generation == 1
            && facts.legacy_count >= 0
            && facts.started_at.timestamp() > 0
            && digest == facts.expected_cursor_sha256,
        "actual genesis initial facts mismatch"
    );
    let started_at = crate::db::turso_time::canonical_pg_timestamp(facts.started_at)?;
    ensure!(
        crate::db::turso_time::parse_canonical_timestamp(&started_at).is_some(),
        "actual genesis timestamp mismatch"
    );
    // Independently rendered schema, never an old selected-v12 layout or
    // observed self-pinned table definition. Full imported schema and all
    // materialized objects are additionally verified by the outer caller.
    let canonical = super::actual_receipt_schema::canonical_objects().await?;
    for ((kind, name), (table, sql)) in canonical {
        let mut rows = tx
            .query(
                "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?",
                (name.as_str(),),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("actual genesis schema missing")?;
        ensure!(
            row.get::<String>(0)? == kind
                && row.get::<String>(1)? == table
                && crate::db::turso_native::norm_ddl(&row.get::<String>(2)?)
                    == crate::db::turso_native::norm_ddl(&sql)
                && rows.next().await?.is_none(),
            "actual genesis schema mismatch"
        );
    }
    let guard = super::actual_legacy_guard::canonical_objects().await?;
    super::actual_legacy_guard::validate(tx, &guard).await?;
    // The full canonical overlay forbids all unrelated triggers. Also
    // explicitly deny an owner trigger here before the single insert.
    let mut triggers = tx.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='telegram_ingress_owner' LIMIT 1", ()).await?;
    ensure!(
        triggers.next().await?.is_none(),
        "actual genesis owner trigger mismatch"
    );
    drop(triggers);
    for table in [
        "telegram_ingress_owner",
        "telegram_ingress_receipt",
        "native_topword_reply_intents",
        "native_stats_reply_batches",
        "native_stats_reply_pages",
    ] {
        let mut rows = tx
            .query(&format!("SELECT count(*) FROM {table}"), ())
            .await?;
        ensure!(
            rows.next()
                .await?
                .context("actual genesis census missing")?
                .get::<i64>(0)?
                == 0
                && rows.next().await?.is_none(),
            "actual genesis owner/receipt state not pristine"
        );
    }
    // A cold typed digest comparison against borrowed scoped source proof
    // is required outside this row kernel. This extra census is only a
    // check that no pending/orphan was introduced before initialization.
    let mut rows = tx.query("SELECT count(*), count(CASE WHEN status IN ('done','dead') THEN 1 END) FROM telegram_update_inbox", ()).await?;
    let row = rows
        .next()
        .await?
        .context("actual genesis legacy census missing")?;
    ensure!(
        row.get::<i64>(0)? == facts.legacy_count
            && row.get::<i64>(1)? == facts.legacy_count
            && rows.next().await?.is_none(),
        "actual genesis legacy census mismatch"
    );
    drop(rows);
    ensure!(tx.execute("INSERT INTO telegram_ingress_owner(bot_id,generation,profile_digest,parser_version,admission_version,started_at,scope_chat,source_binding_digest,legacy_count,legacy_digest,cursor_domain,cursor_epoch,cursor_freeze,cursor_next_offset,cursor_serial,cursor_observed_at) VALUES(?,?,?,1,12,?,?,?,?,?,?,?,?,0,0,NULL)",turso::params![id.bot,id.generation,id.profile_digest.to_vec(),started_at.as_str(),id.chat,id.source_binding_digest.to_vec(),facts.legacy_count,facts.legacy_digest.to_vec(),id.domain.to_vec(),id.epoch.as_str(),id.freeze.to_vec()]).await? == 1,"actual genesis owner insert lost");
    verify_discovery_owner_on(tx, facts).await
}

pub(super) async fn verify_discovery_owner_on(
    tx: &turso::Connection,
    facts: &GenesisOwnerFacts,
) -> Result<[u8; 32]> {
    let initial = CursorState {
        identity: facts.identity.clone(),
        next_offset: 0,
        serial: 0,
        observed_at: None,
    };
    let digest = initial.digest()?;
    ensure!(
        digest == facts.expected_cursor_sha256 && facts.identity.generation == 1,
        "actual genesis expected cursor mismatch"
    );
    ensure!(
        read_on(tx).await? == initial,
        "actual genesis cursor readback mismatch"
    );
    verify_immutable_genesis_owner_on(tx, facts).await?;
    Ok(digest)
}
async fn verify_immutable_genesis_owner_on(
    tx: &turso::Connection,
    facts: &GenesisOwnerFacts,
) -> Result<()> {
    ensure!(
        read_on(tx).await?.identity == facts.identity,
        "actual owner identity changed"
    );
    let started_at = crate::db::turso_time::canonical_pg_timestamp(facts.started_at)?;
    let mut rows = tx.query("SELECT parser_version,admission_version,started_at,legacy_count,legacy_digest FROM telegram_ingress_owner", ()).await?;
    let row = rows
        .next()
        .await?
        .context("actual genesis owner readback missing")?;
    ensure!(
        row.get::<i64>(0)? == 1
            && row.get::<i64>(1)? == 12
            && row.get::<String>(2)? == started_at
            && row.get::<i64>(3)? == facts.legacy_count
            && blob32(row.get_value(4)?)? == facts.legacy_digest
            && rows.next().await?.is_none(),
        "actual genesis owner readback mismatch"
    );
    Ok(())
}

/// Verify immutable initialized owner and separately retained current cursor,
/// never adopt state from DB or reset discovery. Pending same-held receipt
/// does not represent cold restart evidence.
#[cfg(unix)]
pub(super) async fn verify_immutable_and_current_owner_on(
    conn: &turso::Connection,
    facts: &GenesisOwnerFacts,
    expected: &ExpectedCursor<'_>,
    now: i64,
) -> Result<()> {
    verify_immutable_genesis_owner_on(conn, facts).await?;
    ensure!(
        &facts.identity == expected.identity,
        "actual retained owner identity differs"
    );
    read_on(conn).await?.require_current(expected, now)
}

// The only non-test bridge to the row kernel consumes a private verified
// input made by the locked actual admission entry, not by Prepared/index.
#[cfg(unix)]
pub(super) fn verified_genesis_facts(
    verified: &super::staging_reservation::actual_prepare_entry::owner_genesis::VerifiedDiscovery,
) -> GenesisOwnerFacts {
    let (identity, legacy_count, legacy_digest, started_at, expected_cursor_sha256) =
        verified.row_facts();
    GenesisOwnerFacts {
        identity,
        legacy_count,
        legacy_digest,
        started_at,
        expected_cursor_sha256,
    }
}
#[cfg(unix)]
pub(super) async fn initialize_verified_discovery_on(
    tx: &Transaction<'_>,
    verified: &super::staging_reservation::actual_prepare_entry::owner_genesis::VerifiedDiscovery,
) -> Result<[u8; 32]> {
    insert_discovery_owner_on(tx, &verified_genesis_facts(verified)).await
}
#[cfg(unix)]
pub(super) async fn verify_initialized_discovery_on(
    tx: &Transaction<'_>,
    verified: &super::staging_reservation::actual_prepare_entry::owner_genesis::VerifiedDiscovery,
) -> Result<[u8; 32]> {
    verify_discovery_owner_on(tx, &verified_genesis_facts(verified)).await
}

/// Exact offset and bounded time comparison before a future local guarded
/// Polling permit. This result is not authority to transport a request; the
/// caller must independently own the witness/fence and ensure no old poller.
pub(super) async fn compare_request_on(
    tx: &Transaction<'_>,
    expected: &ExpectedCursor<'_>,
    now: i64,
    offset: i64,
    timeout_secs: u32,
) -> Result<()> {
    let state = read_on(tx).await?;
    state.require_current(expected, now)?;
    ensure!(
        state.next_offset == offset
            && now
                .checked_add(i64::from(timeout_secs))
                .is_some_and(|end| end < expected.expires_at),
        "actual cursor request offset or deadline mismatch"
    );
    Ok(())
}

/// Non-authorizing proposed CAS values. Future existing receipt kernel
/// must update this exact owner identity/prior digest/serial under the same
/// immediate transaction, check row count, commit conclusively, then
/// requalify the current cursor and external checkpoint before ACK.
#[derive(Debug)]
pub(super) struct CursorAdvance {
    pub(super) old_checkpoint_sha256: [u8; 32],
    pub(super) old_offset: i64,
    pub(super) old_serial: i64,
    pub(super) next_checkpoint_sha256: [u8; 32],
    pub(super) next_offset: i64,
    pub(super) next_serial: i64,
    pub(super) observed_at: i64,
}

fn propose(
    current: &CursorState,
    expected: &ExpectedCursor<'_>,
    now: i64,
    observed_at: i64,
    id: UpdateId,
    outcome: Preadmission,
) -> Result<Option<CursorAdvance>> {
    current.require_current(expected, now)?;
    let next_offset = id.as_offset();
    if outcome != Preadmission::InsertedPending {
        // Only a matching previously admitted prefix may replay without
        // advancement. An existing receipt ahead of the cursor is an
        // unresolved gap, not authorization to skip updates.
        ensure!(
            next_offset <= current.next_offset,
            "actual cursor replay ahead of checkpoint"
        );
        return Ok(None);
    }
    ensure!(
        next_offset > current.next_offset,
        "actual cursor new update behind checkpoint"
    );
    ensure!(
        observed_at >= expected.not_before
            && observed_at <= now
            && current
                .observed_at
                .is_none_or(|previous| observed_at >= previous)
            && now
                .checked_sub(observed_at)
                .is_some_and(|age| age < MAX_POSITIVE_AGE_SECS),
        "actual cursor fresh receive observation mismatch"
    );
    let next = CursorState {
        identity: current.identity.clone(),
        next_offset,
        serial: current
            .serial
            .checked_add(1)
            .context("actual cursor serial overflow")?,
        observed_at: Some(observed_at),
    };
    Ok(Some(CursorAdvance {
        old_checkpoint_sha256: current.digest()?,
        old_offset: current.next_offset,
        old_serial: current.serial,
        next_checkpoint_sha256: next.digest()?,
        next_offset: next.next_offset,
        next_serial: next.serial,
        observed_at,
    }))
}

/// Receipt comparison only. The caller must reuse the existing scoped
/// route/shape preadmission and actual canonical serialization before this
/// check, in its held transaction. No arbitrary legacy adoption, raw
/// receipt claims, handler/effect execution or generic inbox fallback.
/// observed_at is independently witnessed receive time, not the later
/// processing/commit time; neither is inferred from this readback.
pub(super) async fn compare_preadmitted_on(
    tx: &Transaction<'_>,
    expected: &ExpectedCursor<'_>,
    now: i64,
    observed_at: i64,
    update: &Update,
    route: &str,
    outcome: Preadmission,
) -> Result<Option<CursorAdvance>> {
    let current = read_on(tx).await?;
    current.require_current(expected, now)?;
    // The existing stats intent/pages validator is still selected-fixture
    // specific. Receipt+inbox alone cannot establish full stats admission.
    // Refuse rather than duplicate or bypass that validator.
    ensure!(
        route != "command_stats",
        "actual cursor stats intent not qualified"
    );
    let kind = match &update.kind {
        UpdateKind::Message(_) => "message",
        UpdateKind::EditedMessage(_) => "edited_message",
        UpdateKind::MessageReaction(_) => "message_reaction",
        UpdateKind::MessageReactionCount(_) => "message_reaction_count",
        UpdateKind::ChatMember(_) => "chat_member",
        _ => anyhow::bail!("actual cursor unsupported update"),
    };
    ensure!(
        update
            .chat()
            .is_some_and(|chat| chat.id.0 == current.identity.chat && !chat.is_private())
            && route == kind,
        "actual cursor update scope or route mismatch"
    );
    let id = i64::from(update.id.0);
    let mut rows = tx.query(
        "SELECT r.profile_digest,r.scope_chat,r.route,r.mode,r.phase,i.kind,i.payload,i.status,i.attempts
         FROM telegram_ingress_receipt r JOIN telegram_update_inbox i
         ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update
         WHERE r.bot_id=? AND r.update_id=? AND r.inbox_bot=r.bot_id AND r.inbox_update=r.update_id",
        (current.identity.bot,id)
    ).await?;
    let row = rows
        .next()
        .await?
        .context("actual cursor scoped receipt missing")?;
    let canonical: serde_json::Value = serde_json::from_str(&row.get::<String>(6)?)?;
    let mode: String = row.get(3)?;
    let phase: String = row.get(4)?;
    let status: String = row.get(7)?;
    let attempts: i64 = row.get(8)?;
    ensure!(
        blob32(row.get_value(0)?)? == current.identity.profile_digest
            && row.get::<i64>(1)? == current.identity.chat
            && row.get::<String>(2)? == route
            && row.get::<String>(5)? == kind
            && canonical == serde_json::to_value(update)?
            && mode == "inbox"
            && match outcome {
                Preadmission::InsertedPending =>
                    status == "pending" && attempts == 0 && phase == "admitted",
                Preadmission::ExistingPending =>
                    status == "pending"
                        && attempts >= 0
                        && matches!(phase.as_str(), "admitted" | "claimed"),
                Preadmission::ExistingTerminal => phase == "applied" && status == "done",
            },
        "actual cursor canonical receipt mismatch"
    );
    ensure!(
        rows.next().await?.is_none(),
        "multiple actual cursor receipts"
    );
    propose(&current, expected, now, observed_at, update.id, outcome)
}

/// Read-only terminal resolution of the independently expected next *single*
/// stats update against the exact prior cursor. The caller must pass the
/// existing classifier/key's verified facts and retained ordered received
/// update (not values derived from the offered rows). There is not yet a
/// qualified actual retained-order owner or a way to consume this check:
/// no CursorAdvance, request permit, ACK, claim, retry or wire effect is
/// produced. The preadmission entry above still refuses command_stats.
/// Page/batch origin and all multi-address routes remain unqualified.
pub(super) async fn compare_terminal_stats_on(
    tx: &Transaction<'_>,
    expected: &ExpectedCursor<'_>,
    now: i64,
    observed_at: i64,
    update: &Update,
    key: &crate::features::stats::receipt_validation::StatsKeyFacts<'_>,
) -> Result<()> {
    use crate::features::stats::receipt_validation::{
        actual_dead_error_matches, check_intent_key, require_confirmed_address, stats_marker_on,
        validate_intent_state, verify_payload_facts,
    };
    let current = read_on(tx).await?;
    current.require_current(expected, now)?;
    ensure!(
        key.bot == current.identity.bot
            && key.chat == current.identity.chat
            && key.update == i64::from(update.id.0)
            && update.id.as_offset() > current.next_offset
            && !key.ping
            && key.actor > 0
            && key.message > 0
            && observed_at >= expected.not_before
            && observed_at <= now
            && now
                .checked_sub(observed_at)
                .is_some_and(|age| age < MAX_POSITIVE_AGE_SECS)
            && current
                .observed_at
                .is_none_or(|previous| observed_at >= previous),
        "actual cursor stats expected ordered key mismatch"
    );
    let UpdateKind::Message(msg) = &update.kind else {
        anyhow::bail!("actual cursor stats requires message");
    };
    ensure!(
        msg.chat.id.0 == key.chat
            && !msg.chat.is_private()
            && msg.id.0 == key.message
            && msg.sender_chat.is_none()
            && msg.ephemeral_message_id.is_none()
            && !msg.is_automatic_forward()
            && msg
                .from
                .as_ref()
                .filter(|user| !user.is_bot)
                .and_then(|user| i64::try_from(user.id.0).ok())
                == Some(key.actor),
        "actual cursor stats human actor or scope mismatch"
    );
    let canonical = serde_json::to_value(update)?;
    verify_payload_facts(&serde_json::to_string(&canonical)?, key)?;
    let marker = stats_marker_on(
        tx,
        key.bot,
        key.chat,
        &current.identity.profile_digest,
        key.update,
    )
    .await?
    .context("actual cursor stats marker missing")?;
    ensure!(
        marker.canonical == canonical
            && matches!(marker.phase, "applied" | "dead")
            && marker.completed.is_some(),
        "actual cursor stats not conclusively terminal"
    );
    let (state, attempts, next) = check_intent_key(tx, key).await?;
    ensure!(state == marker.state, "actual cursor stats intent changed");
    // A single report cannot be resolved through a batch or orphan page.
    for table in ["native_stats_reply_batches", "native_stats_reply_pages"] {
        let mut rows = tx
            .query(
                &format!("SELECT 1 FROM {table} WHERE bot_id=? AND update_id=? LIMIT 1"),
                (key.bot, key.update),
            )
            .await?;
        ensure!(
            rows.next().await?.is_none(),
            "actual cursor stats pages not qualified"
        );
    }
    let mut rows = tx.query(
        "SELECT p.started_at,p.completed_at,p.telegram_message_id,p.error_kind,i.last_error FROM native_topword_reply_intents p JOIN telegram_update_inbox i USING(bot_id,update_id) WHERE p.bot_id=? AND p.update_id=?",
        (key.bot,key.update)
    ).await?;
    let row = rows
        .next()
        .await?
        .context("actual cursor stats intent missing")?;
    let started: Option<String> = row.get(0)?;
    let completed: Option<String> = row.get(1)?;
    let address: Option<i64> = row.get(2)?;
    let error: Option<String> = row.get(3)?;
    ensure!(
        row.get::<Option<String>>(4)? == error,
        "actual cursor stats terminal error mismatch"
    );
    ensure!(
        rows.next().await?.is_none(),
        "duplicate actual cursor stats intent"
    );
    drop(rows);
    validate_intent_state(
        &state,
        attempts,
        marker.status,
        &next,
        started.as_deref(),
        completed.as_deref(),
    )?;
    ensure!(
        attempts > 0
            && started.is_some()
            && completed == marker.completed
            && completed
                .as_ref()
                .zip(started.as_ref())
                .is_some_and(|(end, start)| end >= start),
        "actual cursor stats terminal intent time mismatch"
    );
    match state.as_str() {
        "confirmed" => {
            ensure!(
                marker.phase == "applied" && error.is_none(),
                "actual cursor stats confirmation mismatch"
            );
            let address = address
                .filter(|id| *id > 0 && i32::try_from(*id).is_ok())
                .context("actual cursor stats confirmed address absent")?;
            require_confirmed_address(tx, key.bot, key.chat, address).await?;
        }
        "unknown" | "rejected" | "accepted_unaddressable" => {
            ensure!(
                marker.phase == "dead"
                    && address.is_none()
                    && actual_dead_error_matches(&state, attempts, error.as_deref()),
                "actual cursor stats dead receipt mismatch"
            );
        }
        _ => anyhow::bail!("actual cursor stats nonterminal state"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::transaction::TransactionBehavior;

    fn identity() -> CursorIdentity {
        CursorIdentity {
            bot: 1,
            chat: -100,
            generation: 1,
            profile_digest: [1; 32],
            source_binding_digest: [2; 32],
            domain: [3; 32],
            epoch: "4".repeat(32),
            freeze: [5; 32],
        }
    }

    fn expect<'a>(id: &'a CursorIdentity, state: &CursorState) -> Result<ExpectedCursor<'a>> {
        Ok(ExpectedCursor {
            identity: id,
            checkpoint_sha256: state.digest()?,
            not_before: 100,
            expires_at: 1000,
        })
    }

    #[tokio::test]
    async fn private_first_native_genesis_inserts_discovery_once_and_rolls_back() -> Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        super::super::actual_receipt_schema::create_reference_schema(&conn).await?;
        for ddl in [
            include_str!("../../features/stats/native_topword_schema.sql"),
            include_str!("../../features/stats/native_topword_page_batch.sql"),
            include_str!("../../features/stats/native_topword_pages.sql"),
        ] {
            conn.execute(ddl, ()).await?;
        }
        // Two independent terminal composite keys, including the numeric
        // maximum. Neither historical ID can select the discovery offset.
        for (bot, update, status) in [(1i64, MAX_OFFSET - 1, "done"), (2, 7, "dead")] {
            conn.execute("INSERT INTO telegram_update_inbox VALUES(?,?,'message','opaque',?,0,NULL,'fixture','fixture')", (bot,update,status)).await?;
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            super::super::actual_legacy_guard::prepare(&tx).await?;
            tx.commit().await?;
        }
        let id = identity();
        let initial = CursorState {
            identity: id.clone(),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        };
        // Scratch-only supplied facts exercise the row kernel, NOT an
        // externally witnessed owner, full66 proof or index receipt.
        let mut facts = GenesisOwnerFacts {
            identity: id.clone(),
            legacy_count: 2,
            legacy_digest: [6; 32],
            started_at: chrono::DateTime::from_timestamp(100, 0).unwrap(),
            expected_cursor_sha256: initial.digest()?,
        };
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            facts.expected_cursor_sha256 = [0; 32];
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            facts.expected_cursor_sha256 = initial.digest()?;
            facts.identity.generation = 2;
            facts.expected_cursor_sha256 = CursorState {
                identity: facts.identity.clone(),
                ..initial.clone()
            }
            .digest()?;
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            facts.identity = id.clone();
            facts.expected_cursor_sha256 = initial.digest()?;
            facts.legacy_count = 1;
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            facts.legacy_count = 2;
            assert!(read_on(&tx).await.is_err());
            tx.rollback().await?;
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("DROP TRIGGER native_actual_ingress_inbox_delete", ())
                .await?;
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            assert!(read_on(&tx).await.is_err());
            tx.rollback().await?;
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("INSERT INTO telegram_update_inbox VALUES(1,8,'message','opaque','pending',0,NULL,'fixture',NULL)", ()).await?;
            facts.legacy_count = 3;
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            facts.legacy_count = 2;
            assert!(read_on(&tx).await.is_err());
            tx.rollback().await?;
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            tx.execute("INSERT INTO native_topword_reply_intents(bot_id,update_id,chat_id,message_id,requester_user_id,request_sha256,state,attempts,next_attempt_at) VALUES(1,?,-100,1,2,?,'prepared',0,'fixture')", (MAX_OFFSET-1, "a".repeat(64))).await?;
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            assert!(read_on(&tx).await.is_err());
            tx.rollback().await?;
        }
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            assert_eq!(
                insert_discovery_owner_on(&tx, &facts).await?,
                initial.digest()?
            );
            assert_eq!(read_on(&tx).await?, initial);
            // No override even for an equivalent retry; caller must use an
            // independently qualified future reopen protocol, not genesis.
            assert!(insert_discovery_owner_on(&tx, &facts).await.is_err());
            assert_eq!(read_on(&tx).await?, initial);
            tx.rollback().await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(read_on(&tx).await.is_err());
        let mut rows = tx
            .query(
                "SELECT bot_id,update_id,status,payload FROM telegram_update_inbox ORDER BY bot_id",
                (),
            )
            .await?;
        for (bot, update, status) in [(1i64, MAX_OFFSET - 1, "done"), (2, 7, "dead")] {
            let row = rows.next().await?.context("legacy row lost")?;
            assert_eq!(
                (
                    row.get::<i64>(0)?,
                    row.get::<i64>(1)?,
                    row.get::<String>(2)?,
                    row.get::<String>(3)?
                ),
                (bot, update, status.to_owned(), "opaque".to_owned())
            );
        }
        assert!(rows.next().await?.is_none());
        drop(rows);
        assert_eq!(
            insert_discovery_owner_on(&tx, &facts).await?,
            initial.digest()?
        );
        tx.rollback().await?;
        Ok(())
    }

    #[test]
    fn cursor_cas_uses_exact_domain_generation_and_locked_offset_range() -> Result<()> {
        let id = identity();
        let initial = CursorState {
            identity: id.clone(),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        };
        let expected = expect(&id, &initial)?;
        let advance = propose(
            &initial,
            &expected,
            100,
            100,
            UpdateId(u32::MAX),
            Preadmission::InsertedPending,
        )?
        .unwrap();
        assert_eq!(advance.next_offset, UpdateId(u32::MAX).as_offset());
        assert_eq!(advance.next_offset, MAX_OFFSET);
        assert_eq!(advance.old_offset, 0);
        assert_eq!(advance.old_serial, 0);
        assert_eq!(advance.next_serial, 1);
        assert_eq!(advance.observed_at, 100);
        assert_eq!(advance.old_checkpoint_sha256, expected.checkpoint_sha256);
        let after = CursorState {
            identity: id.clone(),
            next_offset: advance.next_offset,
            serial: advance.next_serial,
            observed_at: Some(advance.observed_at),
        };
        assert_eq!(after.digest()?, advance.next_checkpoint_sha256);
        let now_expected = expect(&id, &after)?;
        assert!(
            propose(
                &after,
                &now_expected,
                101,
                100,
                UpdateId(u32::MAX),
                Preadmission::ExistingTerminal
            )?
            .is_none()
        );
        assert!(
            propose(
                &after,
                &now_expected,
                101,
                100,
                UpdateId(2),
                Preadmission::InsertedPending
            )
            .is_err()
        );
        assert!(
            propose(
                &initial,
                &expected,
                100,
                100,
                UpdateId(2),
                Preadmission::ExistingPending
            )
            .is_err()
        );
        assert!(
            propose(
                &initial,
                &expected,
                100,
                101,
                UpdateId(2),
                Preadmission::InsertedPending
            )
            .is_err()
        );
        assert!(
            propose(
                &initial,
                &expected,
                100,
                99,
                UpdateId(2),
                Preadmission::InsertedPending
            )
            .is_err()
        );
        assert!(after.require_current(&expected, 101).is_err()); // stale digest
        assert!(after.require_current(&now_expected, 99).is_err()); // clock rollback
        assert!(after.require_current(&now_expected, 1000).is_err()); // expiry
        let mut malformed = after.clone();
        malformed.next_offset = -1;
        assert!(malformed.digest().is_err());
        malformed.next_offset = MAX_OFFSET + 1;
        assert!(malformed.digest().is_err());
        malformed.next_offset = 0;
        assert!(malformed.digest().is_err());
        malformed = after.clone();
        malformed.serial = 0;
        assert!(malformed.digest().is_err());
        // Even a raw expected digest of the malformed values cannot
        // substitute for validating the discovery/advance invariant.
        let mut h = Sha256::new();
        h.update(b"anatase-actual-ingress-cursor-checkpoint-v1");
        h.update(serde_json::to_vec(&malformed)?);
        let invalid_self_match = ExpectedCursor {
            identity: &id,
            checkpoint_sha256: h.finalize().into(),
            not_before: 100,
            expires_at: 1000,
        };
        assert!(malformed.require_current(&invalid_self_match, 101).is_err());
        malformed = after.clone();
        malformed.serial = i64::MAX;
        malformed.next_offset = 1;
        assert!(
            propose(
                &malformed,
                &expect(&id, &malformed)?,
                101,
                100,
                UpdateId(2),
                Preadmission::InsertedPending
            )
            .is_err()
        );
        for field in 0..8 {
            let mut other = id.clone();
            match field {
                0 => other.bot += 1,
                1 => other.chat -= 1,
                2 => other.generation += 1,
                3 => other.profile_digest[0] ^= 1,
                4 => other.source_binding_digest[0] ^= 1,
                5 => other.domain[0] ^= 1,
                6 => other.epoch = "6".repeat(32),
                _ => other.freeze[0] ^= 1,
            }
            assert!(
                after
                    .require_current(&expect(&other, &after)?, 101)
                    .is_err()
            );
        }
        let expired = ExpectedCursor {
            expires_at: 100 + MAX_POSITIVE_AGE_SECS + 1,
            ..now_expected
        };
        assert!(after.require_current(&expired, 101).is_err());
        Ok(())
    }

    fn message(id: u32, chat: i64, text: &str) -> Result<Update> {
        Ok(serde_json::from_value(serde_json::json!({
            "update_id": id,
            "message": {"message_id": 91, "date": 1767225600, "chat": {"id": chat, "type":"supergroup", "title":"fixture"}, "text":text}
        }))?)
    }

    #[tokio::test]
    async fn actual_cursor_schema_and_canonical_receipt_proposal_are_non_authorizing() -> Result<()>
    {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        super::super::actual_receipt_schema::create_reference_schema(&conn).await?;
        let id = identity();
        conn.execute("INSERT INTO telegram_ingress_owner(bot_id,generation,profile_digest,parser_version,admission_version,started_at,scope_chat,source_binding_digest,legacy_count,legacy_digest) VALUES(1,1,?,1,12,'fixture',-100,?,0,?)",(id.profile_digest.to_vec(),id.source_binding_digest.to_vec(),vec![0u8;32])).await?;
        let initial = CursorState {
            identity: id.clone(),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        };
        let expected = expect(&id, &initial)?;
        // An unpublished synthetic owner row with no cursor is not
        // implicitly discovery and cannot pass request comparison.
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            assert!(compare_request_on(&tx, &expected, 100, 0, 0).await.is_err());
            tx.rollback().await?;
        }
        assert!(
            conn.execute(
                "UPDATE telegram_ingress_owner SET cursor_domain=?",
                (id.domain.to_vec(),)
            )
            .await
            .is_err()
        );
        assert!(conn.execute("UPDATE telegram_ingress_owner SET cursor_domain=?,cursor_epoch=?,cursor_freeze=?,cursor_next_offset=-1,cursor_serial=0",(id.domain.to_vec(),id.epoch.as_str(),id.freeze.to_vec())).await.is_err());
        assert!(conn.execute("UPDATE telegram_ingress_owner SET cursor_domain=?,cursor_epoch=?,cursor_freeze=?,cursor_next_offset=1,cursor_serial=0,cursor_observed_at=100",(id.domain.to_vec(),id.epoch.as_str(),id.freeze.to_vec())).await.is_err());
        // Test-only scratch population, NOT actual initialization or
        // authority. The held transaction is rolled back after checks.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("UPDATE telegram_ingress_owner SET cursor_domain=?,cursor_epoch=?,cursor_freeze=?,cursor_next_offset=0,cursor_serial=0",(id.domain.to_vec(),id.epoch.as_str(),id.freeze.to_vec())).await?;
        compare_request_on(&tx, &expected, 100, 0, 0).await?;
        assert!(compare_request_on(&tx, &expected, 100, 1, 0).await.is_err());
        assert!(
            compare_request_on(&tx, &expected, 100, 0, 900)
                .await
                .is_err()
        );
        let update = message(7, -100, "fixture text")?;
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &update,
                "message",
                Preadmission::InsertedPending
            )
            .await
            .is_err()
        );
        tx.execute("INSERT INTO telegram_update_inbox VALUES(1,7,'message',?,'pending',0,NULL,'fixture',NULL)",(serde_json::to_string(&update)?,)).await?;
        tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,7,?,'message','inbox',-100,1,7,0,0,0,'admitted','fixture')",(id.profile_digest.to_vec(),)).await?;
        let advance = compare_preadmitted_on(
            &tx,
            &expected,
            100,
            100,
            &update,
            "message",
            Preadmission::InsertedPending,
        )
        .await?
        .unwrap();
        assert_eq!(
            (advance.old_offset, advance.next_offset, advance.next_serial),
            (0, 8, 1)
        );
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &message(7, -100, "wrong text")?,
                "message",
                Preadmission::InsertedPending
            )
            .await
            .is_err()
        );
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &message(7, -101, "fixture text")?,
                "message",
                Preadmission::InsertedPending
            )
            .await
            .is_err()
        );
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &update,
                "command_stats",
                Preadmission::InsertedPending
            )
            .await
            .is_err()
        );
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &update,
                "message",
                Preadmission::ExistingPending
            )
            .await
            .is_err()
        );
        // Proposal must not mutate either cursor or receipt.
        assert_eq!(read_on(&tx).await?, initial);
        // Model the future exact CAS in scratch only, to test replay
        // equivalence and stale checkpoint refusal. No production SQL API.
        assert_eq!(tx.execute("UPDATE telegram_ingress_owner SET cursor_next_offset=?,cursor_serial=?,cursor_observed_at=? WHERE bot_id=1 AND generation=1 AND cursor_next_offset=0 AND cursor_serial=0",(advance.next_offset,advance.next_serial,advance.observed_at)).await?,1);
        let after = read_on(&tx).await?;
        assert_eq!(after.digest()?, advance.next_checkpoint_sha256);
        let after_expected = expect(&id, &after)?;
        assert!(compare_request_on(&tx, &expected, 101, 0, 0).await.is_err());
        compare_request_on(&tx, &after_expected, 101, 8, 0).await?;
        assert!(
            compare_preadmitted_on(
                &tx,
                &after_expected,
                101,
                100,
                &update,
                "message",
                Preadmission::ExistingPending
            )
            .await?
            .is_none()
        );
        tx.rollback().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(read_on(&tx).await.is_err());
        let mut rows = tx
            .query("SELECT count(*) FROM telegram_ingress_receipt", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
        drop(rows);
        tx.rollback().await?;
        Ok(())
    }
    #[tokio::test]
    async fn terminal_stats_resolution_never_advances_and_refuses_unresolved_or_detached()
    -> Result<()> {
        use crate::features::stats::receipt_validation::{StatsKeyFacts, command_digest};
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        super::super::actual_receipt_schema::create_reference_schema(&conn).await?;
        for ddl in [
            include_str!("../../features/stats/native_topword_schema.sql"),
            include_str!("../../features/stats/native_topword_page_batch.sql"),
            include_str!("../../features/stats/native_topword_pages.sql"),
            // Minimal scratch address relation, not the actual archive DDL.
            "CREATE TABLE telegram_messages(chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,user_id INTEGER,PRIMARY KEY(chat_id,message_id))",
        ] {
            conn.execute(ddl, ()).await?;
        }
        let id = identity();
        let initial = CursorState {
            identity: id.clone(),
            next_offset: 0,
            serial: 0,
            observed_at: None,
        };
        let expected = expect(&id, &initial)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("INSERT INTO telegram_ingress_owner(bot_id,generation,profile_digest,parser_version,admission_version,started_at,scope_chat,source_binding_digest,legacy_count,legacy_digest,cursor_domain,cursor_epoch,cursor_freeze,cursor_next_offset,cursor_serial) VALUES(1,1,?,1,12,'fixture',-100,?,0,?,?,?, ?,0,0)",turso::params![id.profile_digest.to_vec(),id.source_binding_digest.to_vec(),vec![0u8;32],id.domain.to_vec(),id.epoch.clone(),id.freeze.to_vec()]).await?;
        let update: Update = serde_json::from_value(serde_json::json!({
            "update_id":7,"message":{"message_id":91,"date":1767225600,"chat":{"id":-100,"type":"supergroup","title":"fixture"},"from":{"id":2,"is_bot":false,"first_name":"fixture"},"text":"/topword fixture"}
        }))?;
        let UpdateKind::Message(msg) = &update.kind else {
            panic!("fixture message");
        };
        let digest = command_digest(msg, true, false)?;
        let key = StatsKeyFacts {
            bot: 1,
            update: 7,
            chat: -100,
            message: 91,
            actor: 2,
            digest: &digest,
            personal: true,
            ping: false,
        };
        let time = "2026-01-01 00:00:00+00:00";
        tx.execute("INSERT INTO telegram_update_inbox VALUES(1,7,'message',?,'pending',0,NULL,'fixture',NULL)",(serde_json::to_string(&update)?,)).await?;
        tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(1,7,?,'command_stats','stats',-100,1,7,0,0,0,'delegated',?)",(id.profile_digest.to_vec(),time)).await?;
        tx.execute("INSERT INTO native_topword_reply_intents(bot_id,update_id,chat_id,message_id,requester_user_id,request_sha256,state,attempts,next_attempt_at) VALUES(1,7,-100,91,2,?,'prepared',0,?)",(digest.as_str(),time)).await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute(
            "UPDATE native_topword_reply_intents SET state='sending',attempts=1,started_at=?",
            (time,),
        )
        .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("UPDATE native_topword_reply_intents SET state='prepared',started_at=NULL,error_kind='telegram_retry_after'",()).await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("UPDATE native_topword_reply_intents SET state='confirmed',attempts=2,started_at=?,completed_at=?,telegram_message_id=123,error_kind=NULL",(time,time)).await?;
        tx.execute(
            "UPDATE telegram_update_inbox SET status='done',processed_at=?",
            (time,),
        )
        .await?;
        tx.execute(
            "UPDATE telegram_ingress_receipt SET phase='applied',completed_at=?",
            (time,),
        )
        .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("INSERT INTO telegram_messages VALUES(-100,123,9)", ())
            .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("UPDATE telegram_messages SET user_id=1", ())
            .await?;
        compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key).await?;
        let bad_key = StatsKeyFacts {
            digest: "wrong",
            ..key
        };
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &bad_key)
                .await
                .is_err()
        );
        tx.execute(
            "INSERT INTO native_stats_reply_batches VALUES(1,7,1,?)",
            ("0".repeat(64),),
        )
        .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("DELETE FROM native_stats_reply_batches", ())
            .await?;
        // Simulate already resolved unknown delivery, not a send or
        // production transition. Terminal dead is checked, never resent.
        tx.execute("UPDATE native_topword_reply_intents SET state='unknown',telegram_message_id=NULL,error_kind='native_topword_delivery_unknown'",()).await?;
        tx.execute("UPDATE telegram_update_inbox SET status='dead',last_error='native_topword_delivery_unknown'",()).await?;
        tx.execute("UPDATE telegram_ingress_receipt SET phase='dead'", ())
            .await?;
        compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key).await?;
        // A matching arbitrary error in both rows is not a known
        // terminal outcome. Retry exhaustion must actually exhaust budget.
        tx.execute(
            "UPDATE native_topword_reply_intents SET error_kind='wrong reason'",
            (),
        )
        .await?;
        tx.execute(
            "UPDATE telegram_update_inbox SET last_error='wrong reason'",
            (),
        )
        .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute("UPDATE native_topword_reply_intents SET state='rejected',error_kind='telegram_retry_exhausted'",()).await?;
        tx.execute(
            "UPDATE telegram_update_inbox SET last_error='telegram_retry_exhausted'",
            (),
        )
        .await?;
        assert!(
            compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key)
                .await
                .is_err()
        );
        tx.execute(
            "UPDATE native_topword_reply_intents SET attempts=?",
            (i64::from(crate::db::inbox::MAX_INBOX_ATTEMPTS),),
        )
        .await?;
        compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key).await?;
        tx.execute("UPDATE native_topword_reply_intents SET attempts=2,error_kind='native_topword_rejected'",()).await?;
        tx.execute(
            "UPDATE telegram_update_inbox SET last_error='native_topword_rejected'",
            (),
        )
        .await?;
        compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key).await?;
        tx.execute("UPDATE native_topword_reply_intents SET state='accepted_unaddressable',error_kind='native_topword_address_missing'",()).await?;
        tx.execute(
            "UPDATE telegram_update_inbox SET last_error='native_topword_address_missing'",
            (),
        )
        .await?;
        compare_terminal_stats_on(&tx, &expected, 100, 100, &update, &key).await?;
        // Even a valid terminal resolution cannot mint the cursor advance.
        assert!(
            compare_preadmitted_on(
                &tx,
                &expected,
                100,
                100,
                &update,
                "command_stats",
                Preadmission::ExistingTerminal
            )
            .await
            .is_err()
        );
        assert_eq!(read_on(&tx).await?, initial);
        tx.rollback().await?;
        Ok(())
    }
}

#[path = "actual_plain_text_intake.rs"]
mod plain_text_intake;
#[cfg(unix)]
pub(crate) use plain_text_intake::apply_v4_plain_text;
#[cfg(all(test, unix))]
pub(super) use plain_text_intake::verify_v4_test_effects_on;
#[cfg(unix)]
pub(super) use plain_text_intake::{
    CommittedPlainText, apply_mock_plain_text, authored_v4_plain_update,
    verify_v4_terminal_digests_on,
};
